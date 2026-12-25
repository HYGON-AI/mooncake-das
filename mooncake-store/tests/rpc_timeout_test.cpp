// Tests for the client->master and store->store RPC timeout overrides.
//
// Covers:
//   1. The ErrorCode::RPC_TIMEOUT enum value and its toString() mapping.
//   2. End-to-end: MC_RPC_TIMEOUT_MS shortens the per-request deadline so that
//      an unresponsive master surfaces ErrorCode::RPC_TIMEOUT (not RPC_FAIL),
//      and it does so within the configured budget rather than the 30s default.
//   3. The offload requester honors the same timeout and error mapping.
//   4. MasterClient does not add its own retry delay around a failed leader
//      connection; the HA monitor owns that retry schedule.
//   5. HA MasterClient bounds failed leader connections while non-HA clients
//      retain the default initial-connection retry policy.
//   6. HA MasterClient bounds control-plane probes without changing the
//      foreground RPC retry policy.
//
// The end-to-end test points a MasterClient at a "black hole" TCP listener: a
// socket that accepts the connection (so connect() succeeds) but never sends a
// response. The first RPC issued by Connect() (ServiceReady) therefore blocks
// until the request timeout fires.

#include <gtest/gtest.h>
#include <glog/logging.h>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <future>
#include <thread>
#include <vector>
#include <optional>
#include <string>

#include "master_client.h"
#include "pyclient.h"
#include "test_server_helpers.h"
#include "types.h"
#include "version.h"

namespace mooncake {

class MasterClientTestPeer {
   public:
    static void InstallRoute(MasterClient& client, const std::string& address) {
        client.client_accessor_->GetOrCreateClientPool(address);
    }

    static auto Pools(const MasterClient& client) {
        return std::make_pair(
            client.client_accessor_->GetClientPool(),
            client.client_accessor_->GetDedicatedClientPool());
    }
};

namespace {

struct CandidateMaster {
    std::string version = GetMooncakeStoreVersion();
    explicit CandidateMaster(uint16_t port = 0)
        : server(1, port, "127.0.0.1") {}

    UUID epoch = generate_uuid();
    std::atomic<int> epoch_calls{0};
    ErrorCode epoch_error = ErrorCode::OK;
    std::chrono::milliseconds epoch_delay{0};
    std::atomic<int> batch_calls{0};
    std::chrono::milliseconds batch_delay{0};
    coro_rpc::coro_rpc_server server;

    tl::expected<UUID, ErrorCode> Epoch() {
        ++epoch_calls;
        std::this_thread::sleep_for(epoch_delay);
        if (epoch_error != ErrorCode::OK) {
            return tl::make_unexpected(epoch_error);
        }
        return epoch;
    }

    tl::expected<std::string, ErrorCode> Ready() { return version; }

    std::vector<tl::expected<bool, ErrorCode>> Exist(
        const std::vector<std::string>&, const std::string&) {
        ++batch_calls;
        std::this_thread::sleep_for(batch_delay);
        return {true, tl::make_unexpected(ErrorCode::RPC_TIMEOUT), false};
    }

    std::vector<tl::expected<void, ErrorCode>> Revoke(
        const UUID& id, const std::vector<RevokeObjectMetaV2>& items,
        ReplicaType type, const std::string& tenant, const UUID& owner) {
        ++batch_calls;
        if (items.size() != 1 || owner != epoch || type != ReplicaType::DFS ||
            items.front().key != tenant ||
            id != UUID{items.front().dfs_generation, 42}) {
            return {tl::make_unexpected(ErrorCode::INVALID_PARAMS)};
        }
        return {tl::expected<void, ErrorCode>{}};
    }

    bool Start() {
        const auto revoke_id =
            coro_rpc::func_id<&WrappedMasterService::BatchPutRevokeV2>();
        server.register_handler<&CandidateMaster::Revoke>(this, revoke_id);
        server.register_handler<&CandidateMaster::Exist>(
            this, coro_rpc::func_id<&WrappedMasterService::BatchExistKey>());
        server.register_handler<&CandidateMaster::Ready>(
            this, coro_rpc::func_id<&WrappedMasterService::ServiceReady>());
        server.register_handler<&CandidateMaster::Epoch>(
            this,
            coro_rpc::func_id<&WrappedMasterService::GetDfsMasterEpoch>());
        return !server.async_start().hasResult();
    }

    std::string address() {
        return "127.0.0.1:" + std::to_string(server.port());
    }
};

class RpcTimeoutEnvTest : public ::testing::Test {
   protected:
    void SetUp() override {
        for (int i = 0; i < 5; ++i) {
            if (const char* value = std::getenv(names_[i])) {
                original_[i] = value;
            }
        }
        // These integration tests use TCP regardless of the ambient protocol.
        for (const char* name : names_) {
            ASSERT_EQ(unsetenv(name), 0);
        }
    }

    void TearDown() override {
        for (int i = 0; i < 5; ++i) {
            if (original_[i].has_value()) {
                EXPECT_EQ(setenv(names_[i], original_[i]->c_str(), 1), 0);
            } else {
                EXPECT_EQ(unsetenv(names_[i]), 0);
            }
        }
    }

    static constexpr const char* names_[] = {
        "MC_RPC_TIMEOUT_MS", "MC_RPC_CONNECT_TIMEOUT_MS", "MC_RPC_PROTOCOL",
        "MC_RPC_CONNECT_RETRY_COUNT", "MC_RPC_RECONNECT_WAIT_MS"};
    std::optional<std::string> original_[5];
};

// A TCP listener on 127.0.0.1 that accepts connections but never replies.
// The kernel completes the TCP handshake for backlogged connections, so a
// client's connect() succeeds; any subsequent request simply never gets a
// response, which is exactly what we need to exercise the request timeout.
class BlackHoleServer {
   public:
    BlackHoleServer() {
        fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
        EXPECT_GE(fd_, 0) << "failed to create socket";
        int opt = 1;
        ::setsockopt(fd_, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_addr.s_addr = ::inet_addr("127.0.0.1");
        addr.sin_port = 0;  // ephemeral port
        EXPECT_EQ(::bind(fd_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)),
                  0)
            << "bind failed";

        socklen_t len = sizeof(addr);
        EXPECT_EQ(::getsockname(fd_, reinterpret_cast<sockaddr*>(&addr), &len),
                  0);
        port_ = ntohs(addr.sin_port);

        // Backlog large enough that the kernel handshakes our single client.
        EXPECT_EQ(::listen(fd_, 16), 0) << "listen failed";
    }

    ~BlackHoleServer() {
        if (fd_ >= 0) {
            ::close(fd_);
        }
    }

    std::string address() const { return "127.0.0.1:" + std::to_string(port_); }

   private:
    int fd_ = -1;
    uint16_t port_ = 0;
};

}  // namespace

// Change #1 and #2: the new error code exists with the documented value and a
// matching human-readable string.
TEST(RpcTimeoutTest, ErrorCodeValueAndString) {
    EXPECT_EQ(static_cast<int32_t>(ErrorCode::RPC_TIMEOUT), -901);
    EXPECT_EQ(toString(ErrorCode::RPC_TIMEOUT), "RPC_TIMEOUT");
    // Distinct from the generic RPC failure code.
    EXPECT_NE(ErrorCode::RPC_TIMEOUT, ErrorCode::RPC_FAIL);
}

// End-to-end: a small MC_RPC_TIMEOUT_MS must be honored by every RPC and turn
// an unanswered call into ErrorCode::RPC_TIMEOUT well before the 30s default.
TEST_F(RpcTimeoutEnvTest, RpcTimesOutAgainstUnresponsiveMaster) {
    constexpr int kTimeoutMs = 500;

    // The constructor reads MC_RPC_TIMEOUT_MS, so it must be set beforehand.
    ASSERT_EQ(::setenv("MC_RPC_TIMEOUT_MS", std::to_string(kTimeoutMs).c_str(),
                       /*overwrite=*/1),
              0);

    BlackHoleServer server;

    MasterClient client(generate_uuid());

    const auto start = std::chrono::steady_clock::now();
    ErrorCode rc = client.Connect(server.address());
    const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
                             std::chrono::steady_clock::now() - start)
                             .count();

    // The unanswered ServiceReady RPC must be reported as a timeout, not as a
    // generic RPC failure.
    EXPECT_EQ(rc, ErrorCode::RPC_TIMEOUT)
        << "expected RPC_TIMEOUT, got " << toString(rc);

    // It must give up around the configured budget, proving the env override
    // took effect (the built-in default would be ~30s).
    EXPECT_GE(elapsed, kTimeoutMs - 100)
        << "returned too early to be the configured timeout";
    EXPECT_LT(elapsed, 5000) << "did not honor MC_RPC_TIMEOUT_MS (default 30s "
                                "timeout still active?)";
}

TEST_F(RpcTimeoutEnvTest, BatchTimeoutExpandsToEveryInputOnce) {
    ASSERT_EQ(setenv("MC_RPC_TIMEOUT_MS", "300", 1), 0);
    CandidateMaster master;
    master.batch_delay = std::chrono::milliseconds(700);
    ASSERT_TRUE(master.Start());
    MasterClientMetric metrics;
    MasterClient client(generate_uuid(), &metrics);
    ASSERT_EQ(client.Connect(master.address()), ErrorCode::OK);

    auto reply = client.BatchExistKey({"a", "b"});
    ASSERT_EQ(reply.size(), 2u);
    for (const auto& item : reply) {
        ASSERT_FALSE(item);
        EXPECT_EQ(item.error(), ErrorCode::RPC_TIMEOUT);
    }
    EXPECT_EQ(master.batch_calls.load(), 1);
    EXPECT_EQ(metrics.rpc_count.value({"BatchExistKey"}), 1);
    for (const auto& bucket : metrics.rpc_latency.get_bucket_counts()) {
        EXPECT_EQ(bucket->value({"BatchExistKey"}), 0);
    }
}

TEST_F(RpcTimeoutEnvTest, BatchItemErrorIsStillASuccessfulRpc) {
    CandidateMaster master;
    ASSERT_TRUE(master.Start());
    MasterClientMetric metrics;
    MasterClient client(generate_uuid(), &metrics);
    ASSERT_EQ(client.Connect(master.address()), ErrorCode::OK);

    auto reply = client.BatchExistKey({"a", "b", "c"});
    ASSERT_EQ(reply.size(), 3u);
    ASSERT_TRUE(reply[0]);
    EXPECT_TRUE(*reply[0]);
    ASSERT_FALSE(reply[1]);
    EXPECT_EQ(reply[1].error(), ErrorCode::RPC_TIMEOUT);
    ASSERT_TRUE(reply[2]);
    EXPECT_FALSE(*reply[2]);
    EXPECT_EQ(master.batch_calls.load(), 1);
    EXPECT_EQ(metrics.rpc_count.value({"BatchExistKey"}), 1);
    int64_t observations = 0;
    for (const auto& bucket : metrics.rpc_latency.get_bucket_counts()) {
        observations += bucket->value({"BatchExistKey"});
    }
    EXPECT_EQ(observations, 1);
}

TEST_F(RpcTimeoutEnvTest, SharedBatchPoolKeepsCallerIdentity) {
    CandidateMaster master;
    ASSERT_TRUE(master.Start());
    MasterClient first({1, 42}, nullptr, "tenant-a");
    MasterClient second({2, 42}, nullptr, "tenant-b");
    ASSERT_EQ(first.Connect(master.address()), ErrorCode::OK);
    ASSERT_EQ(second.Connect(master.address()), ErrorCode::OK);
    ASSERT_EQ(MasterClientTestPeer::Pools(first).first,
              MasterClientTestPeer::Pools(second).first);

    // Encode the expected tenant and client number in each test item.
    auto pending = std::async(std::launch::async, [&] {
        return first.BatchPutRevokeV2({{"tenant-a", 1}}, ReplicaType::DFS,
                                      master.epoch);
    });
    auto b = second.BatchPutRevokeV2({{"tenant-b", 2}}, ReplicaType::DFS,
                                     master.epoch);
    auto a = pending.get();
    ASSERT_EQ(a.size(), 1u);
    ASSERT_EQ(b.size(), 1u);
    EXPECT_TRUE(a.front());
    EXPECT_TRUE(b.front());
    EXPECT_EQ(master.batch_calls.load(), 2);
}

TEST_F(RpcTimeoutEnvTest, UnpublishedPoolsFailSingleBatchAndPing) {
    ASSERT_EQ(setenv("MC_RPC_TIMEOUT_MS", "300", 1), 0);
    BlackHoleServer server;
    MasterClient client(generate_uuid());
    auto check_unpublished = [&] {
        const auto [primary, epoch] = MasterClientTestPeer::Pools(client);
        EXPECT_FALSE(primary);
        EXPECT_FALSE(epoch);
        const auto single = client.ExistKey("key");
        ASSERT_FALSE(single);
        EXPECT_EQ(single.error(), ErrorCode::RPC_FAIL);
        const auto batch = client.BatchExistKey({"a", "b"});
        ASSERT_EQ(batch.size(), 2u);
        for (const auto& item : batch) {
            ASSERT_FALSE(item);
            EXPECT_EQ(item.error(), ErrorCode::RPC_FAIL);
        }
        const auto ping = client.Ping();
        ASSERT_FALSE(ping);
        EXPECT_EQ(ping.error(), ErrorCode::RPC_FAIL);
    };
    check_unpublished();
    ASSERT_EQ(client.Connect(server.address()), ErrorCode::RPC_TIMEOUT);
    check_unpublished();
    client.EnableHaConnectionPolicy();
    check_unpublished();
}

TEST_F(RpcTimeoutEnvTest, FirstEpochQueryAfterSameAddressRestart) {
    MasterClient client(generate_uuid());
    const auto query = client.MakeDfsMasterEpochProvider();
    uint16_t port;
    {
        CandidateMaster first;
        ASSERT_TRUE(first.Start());
        port = first.server.port();
        ASSERT_EQ(client.Connect(first.address()), ErrorCode::OK);
        const auto before = query();
        ASSERT_TRUE(before);
        ASSERT_EQ(*before, first.epoch);
    }

    // Keep the original route and its idle epoch connection across restart.
    CandidateMaster restarted(port);
    ASSERT_TRUE(restarted.Start());
    const auto after = query();
    ASSERT_TRUE(after);
    EXPECT_EQ(*after, restarted.epoch);
}

TEST_F(RpcTimeoutEnvTest, EpochDoesNotRetryApplicationFailureOrTimeout) {
    for (bool timeout : {false, true}) {
        SCOPED_TRACE(timeout);
        CandidateMaster master;
        if (timeout) {
            master.epoch_delay = std::chrono::milliseconds(2200);
        } else {
            master.epoch_error = ErrorCode::RPC_FAIL;
        }
        ASSERT_TRUE(master.Start());
        MasterClient client(generate_uuid());
        ASSERT_EQ(client.Connect(master.address()), ErrorCode::OK);
        const auto result = client.MakeDfsMasterEpochProvider()();
        ASSERT_FALSE(result);
        EXPECT_EQ(result.error(),
                  timeout ? ErrorCode::RPC_TIMEOUT : ErrorCode::RPC_FAIL);
        EXPECT_EQ(master.epoch_calls.load(), 1);
    }
}

TEST_F(RpcTimeoutEnvTest, OnlyReadyCandidatesReplaceBothPools) {
    ASSERT_EQ(setenv("MC_RPC_TIMEOUT_MS", "500", 1), 0);
    CandidateMaster first, second, incompatible;
    incompatible.version = "incompatible";
    ASSERT_TRUE(first.Start());
    ASSERT_TRUE(second.Start());
    ASSERT_TRUE(incompatible.Start());
    BlackHoleServer slow;
    const auto ports = getFreeTcpPorts(1);
    ASSERT_EQ(ports.size(), 1u);
    const auto refused = "127.0.0.1:" + std::to_string(ports.front());

    for (bool ha : {false, true}) {
        SCOPED_TRACE(ha);
        MasterClient client(generate_uuid());
        if (ha) client.EnableHaConnectionPolicy();
        ASSERT_EQ(client.Connect(first.address()), ErrorCode::OK);
        const auto original = MasterClientTestPeer::Pools(client);
        ASSERT_TRUE(original.first);
        ASSERT_TRUE(original.second);
        EXPECT_NE(original.first, original.second);
        EXPECT_EQ(client.Connect(refused), ErrorCode::RPC_FAIL);
        EXPECT_EQ(MasterClientTestPeer::Pools(client), original);
        EXPECT_EQ(client.Connect(slow.address()), ErrorCode::RPC_TIMEOUT);
        EXPECT_EQ(MasterClientTestPeer::Pools(client), original);
        EXPECT_EQ(client.Connect(incompatible.address()),
                  ErrorCode::INVALID_VERSION);
        EXPECT_EQ(MasterClientTestPeer::Pools(client), original);
        ASSERT_EQ(client.Connect(second.address()), ErrorCode::OK);
        const auto next = MasterClientTestPeer::Pools(client);
        ASSERT_TRUE(next.first);
        ASSERT_TRUE(next.second);
        EXPECT_NE(next.first, original.first);
        EXPECT_NE(next.second, original.second);
        EXPECT_NE(next.first, next.second);
    }
}

// #3909: tearing a client down while timeout-backed requests are in flight
// used to release the pool under suspended coroutines (intermittent segfault).
// The destructor now drains first; this loop used to crash within a few rounds
// when the race lost, and must run clean with the guard.
TEST_F(RpcTimeoutEnvTest, TeardownDrainsInFlightTimeoutRequests) {
    // Long request timeout so teardown lands squarely inside the call window.
    ASSERT_EQ(::setenv("MC_RPC_TIMEOUT_MS", "3000", /*overwrite=*/1), 0);
    ASSERT_EQ(::setenv("MC_RPC_CONNECT_TIMEOUT_MS", "100", /*overwrite=*/1), 0);

    BlackHoleServer server;

    for (int round = 0; round < 10; ++round) {
        auto client = std::make_unique<MasterClient>(generate_uuid());
        // A failed readiness probe does not publish a pool. Install the
        // black hole explicitly so the calls really enter the transport.
        MasterClientTestPeer::InstallRoute(*client, server.address());

        // Each worker issues exactly one ExistKey and never touches the
        // client again, which is the owner's actual shape: a torn-down client
        // is never invoked after teardown. `entered` plus the 500ms sleep put
        // every call squarely inside its 3s timeout window at reset time.
        std::atomic<int> entered{0};
        std::vector<std::thread> workers;
        for (int i = 0; i < 16; ++i) {
            workers.emplace_back([&] {
                entered.fetch_add(1);
                (void)client->ExistKey("never-there");
            });
        }
        while (entered.load() < 16) {
            std::this_thread::yield();
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(500));
        client.reset();  // teardown with 16 requests suspended mid-flight
        for (auto& w : workers) {
            w.join();
        }
    }
}

// During failover the heartbeat can still be connecting to the deleted
// leader's pod IP. It must return promptly so the HA loop can use the newly
// published view instead of spending the default retry budget on a stale
// peer. Bind an ephemeral loopback port without listening on it so connection
// attempts are rejected deterministically while the port remains reserved by
// this test.
TEST_F(RpcTimeoutEnvTest, AllMasterPoolsUseBoundedConnectionPolicy) {
    int probe_fd = ::socket(AF_INET, SOCK_STREAM, 0);
    ASSERT_GE(probe_fd, 0) << "failed to create probe socket";

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = ::inet_addr("127.0.0.1");
    addr.sin_port = 0;
    ASSERT_EQ(
        ::bind(probe_fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)), 0)
        << "failed to reserve loopback port";

    socklen_t len = sizeof(addr);
    ASSERT_EQ(::getsockname(probe_fd, reinterpret_cast<sockaddr*>(&addr), &len),
              0);
    const auto port = ntohs(addr.sin_port);
    ASSERT_GT(port, 0);

    ASSERT_EQ(::setenv("MC_RPC_CONNECT_TIMEOUT_MS", "100", 1), 0);

    MasterClient client(generate_uuid());

    // All Master pools default to fast-fail. The outer recovery loops own
    // retries, including before HA mode is enabled.
    const auto initial_start = std::chrono::steady_clock::now();
    const auto initial_rc = client.Connect("127.0.0.1:" + std::to_string(port));
    const auto initial_elapsed =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - initial_start)
            .count();

    // Keep exercising a real foreground connection after failed probes.
    MasterClientTestPeer::InstallRoute(client,
                                       "127.0.0.1:" + std::to_string(port));

    // HA runtime uses a separate fast-fail pool for leader readiness probes.
    client.EnableHaConnectionPolicy();
    const auto start = std::chrono::steady_clock::now();
    const auto rc = client.Connect("127.0.0.1:" + std::to_string(port));
    const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
                             std::chrono::steady_clock::now() - start)
                             .count();

    // The foreground pool remains separate and uses the same bounded default
    // after the HA control policy has been enabled.
    const auto foreground_start = std::chrono::steady_clock::now();
    const auto foreground_rc = client.GetStorageConfig();
    const auto foreground_elapsed =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - foreground_start)
            .count();

    ::unsetenv("MC_RPC_CONNECT_TIMEOUT_MS");
    EXPECT_EQ(::close(probe_fd), 0);

    EXPECT_EQ(initial_rc, ErrorCode::RPC_FAIL);
    EXPECT_LT(initial_elapsed, 750)
        << "initial connection retried internally for " << initial_elapsed << "ms";
    EXPECT_EQ(rc, ErrorCode::RPC_FAIL);
    EXPECT_LT(elapsed, 750)
        << "HA readiness probe retried a failed leader internally for "
        << elapsed << "ms";
    ASSERT_FALSE(foreground_rc.has_value());
    EXPECT_EQ(foreground_rc.error(), ErrorCode::RPC_FAIL);
    EXPECT_LT(foreground_elapsed, 750)
        << "foreground RPC retried internally for " << foreground_elapsed << "ms";
}

TEST_F(RpcTimeoutEnvTest, FailedCandidateProbeDoesNotRetargetHeartbeat) {
    testing::InProcMaster confirmed_leader;
    ASSERT_TRUE(confirmed_leader.Start(InProcMasterConfigBuilder().build()));

    int probe_fd = ::socket(AF_INET, SOCK_STREAM, 0);
    ASSERT_GE(probe_fd, 0);
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = ::inet_addr("127.0.0.1");
    addr.sin_port = 0;
    ASSERT_EQ(
        ::bind(probe_fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)), 0);
    socklen_t len = sizeof(addr);
    ASSERT_EQ(::getsockname(probe_fd, reinterpret_cast<sockaddr*>(&addr), &len),
              0);
    const std::string candidate_address =
        "127.0.0.1:" + std::to_string(ntohs(addr.sin_port));

    ASSERT_EQ(::setenv("MC_RPC_CONNECT_TIMEOUT_MS", "100", 1), 0);
    MasterClient client(generate_uuid());
    ASSERT_EQ(ErrorCode::OK, client.Connect(confirmed_leader.master_address()));
    client.EnableHaConnectionPolicy();

    EXPECT_EQ(ErrorCode::RPC_FAIL, client.Connect(candidate_address));
    auto heartbeat = client.Ping();

    ::unsetenv("MC_RPC_CONNECT_TIMEOUT_MS");
    EXPECT_EQ(::close(probe_fd), 0);
    ASSERT_TRUE(heartbeat.has_value());
}

// The offload data path (store->store) builds its own client pool, separate
// from the master pool, and used to ignore these variables entirely: its
// connect timeout stayed at the built-in 30s, so a read that picked a peer
// which had gone away blocked for connect_retry_count * 30s plus the waits
// between retries with no way to configure it down. Both pools now go through
// one helper, so cover the helper itself: an unset variable must leave the
// built-in default alone, and a set one must be applied.
TEST_F(RpcTimeoutEnvTest, TimeoutEnvOverridesAreOptIn) {
    struct StubClientConfig {
        std::chrono::milliseconds request_timeout_duration{
            std::chrono::seconds(30)};
        std::chrono::milliseconds connect_timeout_duration{
            std::chrono::seconds(30)};
    };

    // Absent overrides preserve the offload caller's policy, while every
    // Master pool uses the selected L4 bounded connection defaults.
    StubClientConfig defaults;
    detail::ApplyRpcTimeoutOverrides(defaults,
                                     RpcTimeoutConfig::FromEnvironment());
    EXPECT_EQ(defaults.request_timeout_duration, std::chrono::seconds(30));
    EXPECT_EQ(defaults.connect_timeout_duration, std::chrono::seconds(30));

    const auto original_master_config = detail::MakeMasterRpcClientPoolConfig();
    auto master_config = original_master_config;
    EXPECT_EQ(master_config.connect_retry_count, 0u);
    EXPECT_EQ(master_config.reconnect_wait_time, std::chrono::milliseconds(0));
    EXPECT_EQ(master_config.client_config.connect_timeout_duration,
              std::chrono::seconds(1));
    EXPECT_EQ(master_config.client_config.request_timeout_duration,
              std::chrono::seconds(30));
    auto ha_config = detail::MakeMasterRpcClientPoolConfig(/*ha_enabled=*/true);
    EXPECT_EQ(ha_config.connect_retry_count, 0u);
    EXPECT_EQ(ha_config.reconnect_wait_time, std::chrono::milliseconds(0));
    EXPECT_EQ(ha_config.client_config.connect_timeout_duration,
              std::chrono::seconds(1));
    EXPECT_EQ(ha_config.client_config.request_timeout_duration,
              std::chrono::seconds(30));

    ASSERT_EQ(setenv("MC_RPC_CONNECT_RETRY_COUNT", "3", 1), 0);
    ASSERT_EQ(setenv("MC_RPC_RECONNECT_WAIT_MS", "250", 1), 0);
    master_config = detail::MakeMasterRpcClientPoolConfig();
    EXPECT_EQ(master_config.connect_retry_count, 3u);
    EXPECT_EQ(master_config.reconnect_wait_time, std::chrono::milliseconds(250));
    auto ha_overridden_config =
        detail::MakeMasterRpcClientPoolConfig(/*ha_enabled=*/true);
    EXPECT_EQ(ha_overridden_config.connect_retry_count, 3u);
    EXPECT_EQ(ha_overridden_config.reconnect_wait_time,
              std::chrono::milliseconds(250));

    ASSERT_EQ(setenv("MC_RPC_TIMEOUT_MS", "1500", 1), 0);
    ASSERT_EQ(setenv("MC_RPC_CONNECT_TIMEOUT_MS", "1000", 1), 0);
    StubClientConfig overridden;
    detail::ApplyRpcTimeoutOverrides(overridden,
                                     RpcTimeoutConfig::FromEnvironment());
    EXPECT_EQ(overridden.request_timeout_duration,
              std::chrono::milliseconds(1500));
    EXPECT_EQ(overridden.connect_timeout_duration,
              std::chrono::milliseconds(1000));
    master_config = detail::MakeMasterRpcClientPoolConfig();
    EXPECT_EQ(master_config.client_config.request_timeout_duration,
              std::chrono::milliseconds(1500));
    EXPECT_EQ(master_config.client_config.connect_timeout_duration,
              std::chrono::milliseconds(1000));
    EXPECT_EQ(master_config.connect_retry_count, 3u);
    EXPECT_EQ(master_config.reconnect_wait_time, std::chrono::milliseconds(250));
    ha_overridden_config =
        detail::MakeMasterRpcClientPoolConfig(/*ha_enabled=*/true);
    EXPECT_EQ(ha_overridden_config.client_config.request_timeout_duration,
              std::chrono::milliseconds(1500));
    EXPECT_EQ(ha_overridden_config.client_config.connect_timeout_duration,
              std::chrono::milliseconds(1000));
    EXPECT_EQ(original_master_config.client_config.request_timeout_duration,
              std::chrono::seconds(30));
    EXPECT_EQ(original_master_config.client_config.connect_timeout_duration,
              std::chrono::seconds(1));
}


TEST_F(RpcTimeoutEnvTest, OverridesPreserveCallerPolicyAndUseResolvedValues) {
    struct StubClientConfig {
        std::chrono::milliseconds request_timeout_duration{7000};
        std::chrono::milliseconds connect_timeout_duration{1000};
    };
    StubClientConfig defaults;
    detail::ApplyRpcTimeoutOverrides(defaults,
                                     RpcTimeoutConfig::FromEnvironment());
    EXPECT_EQ(defaults.request_timeout_duration,
              std::chrono::milliseconds(7000));
    EXPECT_EQ(defaults.connect_timeout_duration,
              std::chrono::milliseconds(1000));
    // The helper must apply this snapshot, not re-read the environment.
    ASSERT_EQ(setenv("MC_RPC_TIMEOUT_MS", "9999", 1), 0);
    ASSERT_EQ(setenv("MC_RPC_CONNECT_TIMEOUT_MS", "9999", 1), 0);
    for (const int timeout_ms : {0, -1, 1500}) {
        SCOPED_TRACE(timeout_ms);
        RpcTimeoutConfig config;
        config.request_timeout = std::chrono::milliseconds(timeout_ms);
        StubClientConfig request_only;
        detail::ApplyRpcTimeoutOverrides(request_only, config);
        EXPECT_EQ(request_only.request_timeout_duration,
                  std::chrono::milliseconds(timeout_ms));
        EXPECT_EQ(request_only.connect_timeout_duration,
                  std::chrono::milliseconds(1000));

        config.request_timeout.reset();
        config.connect_timeout = std::chrono::milliseconds(timeout_ms);
        StubClientConfig connect_only;
        detail::ApplyRpcTimeoutOverrides(connect_only, config);
        EXPECT_EQ(connect_only.request_timeout_duration,
                  std::chrono::milliseconds(7000));
        EXPECT_EQ(connect_only.connect_timeout_duration,
                  std::chrono::milliseconds(timeout_ms));
    }
}

TEST_F(RpcTimeoutEnvTest, RpcTimesOutAgainstUnresponsiveOffloadPeer) {
    constexpr int kTimeoutMs = 500;
    ASSERT_EQ(setenv("MC_RPC_TIMEOUT_MS", "500", 1), 0);
    BlackHoleServer server;
    ClientRequester requester;

    const auto start = std::chrono::steady_clock::now();
    const auto result =
        requester.batch_get_offload_object(server.address(), {"key"}, {1});
    const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
                             std::chrono::steady_clock::now() - start)
                             .count();

    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::RPC_TIMEOUT);
    EXPECT_GE(elapsed, kTimeoutMs - 100);
    EXPECT_LT(elapsed, 5000);
}

}  // namespace mooncake
