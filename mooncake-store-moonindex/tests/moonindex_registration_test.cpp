#include <gtest/gtest.h>
#include <libetcd_wrapper.h>

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>

#include "moonindex/etcd_gc_backend.h"
#include "moonindex/etcd_registration.h"
#include "moonindex/rpc_server.h"

namespace mooncake::moonindex {
namespace {

using Clock = ServerLifecycle::Clock;
using Stage = ServerLifecycle::Stage;
using Result = ServerLifecycle::Result;
using namespace std::chrono_literals;

TEST(RegistrationAddress, RejectsWildcardsAndNormalizesIpv6) {
    for (const auto& ip : {"0.0.0.0", "::", "::ffff:127.0.0.1", "localhost"}) {
        EXPECT_THROW(CanonicalListenIp(ip), std::invalid_argument);
    }
    EXPECT_EQ(CanonicalListenIp("127.0.0.1"), "127.0.0.1");
    EXPECT_EQ(CanonicalListenIp("0:0:0:0:0:0:0:1"), "::1");
}

class RegistrationTest : public ::testing::Test {
   protected:
    ServerConfig config{.bucket_capacity = 8192,
                        .rpc_io_threads = 1,
                        .read_pool_threads = 1,
                        .write_end_pool_threads = 1,
                        .server_lease_ttl_ms = 2000,
                        .keepalive_interval_ms = 100,
                        .lease_safety_margin_ms = 1000,
                        .gc_lease_renew_timeout_ms = 400};
    ServerEpoch epoch = GenerateServerEpoch();
    std::string uuid = *FormatServerEpoch(epoch);
    std::string cluster = "registration-" + uuid;
    std::string prefix = "/moonindex/" + cluster + "/";
    std::string owner = prefix + "epochs/" + uuid;
    std::string address, server;
    RpcServer rpc{config, epoch, {"127.0.0.1", 0}};
    std::unique_ptr<EtcdRegistration> registration;
    ServerLifecycle::Hooks hooks;

    void SetUp() override {
        const auto* endpoints = std::getenv("MOONINDEX_TEST_ETCD_ENDPOINTS");
        if (!endpoints) GTEST_SKIP() << "Requires an isolated etcd";
        registration = std::make_unique<EtcdRegistration>(config, epoch,
                                                          cluster, endpoints);
        hooks = registration->Hooks(rpc);
        ASSERT_EQ(rpc.Start(false), ErrorCode::OK);
        address = "127.0.0.1:" + std::to_string(rpc.port());
        server = prefix + "servers/" + address;
    }

    Result Write(Stage stage) {
        return hooks.register_state(stage, Clock::now() + 3s);
    }

    Result Check(Stage stage) {
        return hooks.verify_registration(stage, Clock::now() + 3s);
    }

    std::string Read(std::string key) {
        char* value = nullptr;
        char* error = nullptr;
        GoInt64 revision = 0;
        int size = 0;
        const auto rc = EtcdStoreGetWrapper(key.data(), key.size(), &value,
                                            &size, &revision, &error);
        EXPECT_TRUE(rc == 0 || rc == -2);
        std::string result;
        if (rc == 0 && value) result.assign(value, size);
        std::free(value);
        std::free(error);
        return result;
    }

    // Emulate a different owner replacing a key, even with identical bytes.
    void Replace(std::string key, std::string data) {
        char* error = nullptr;
        int rc = EtcdStorePutWrapper(key.data(), key.size(), data.data(),
                                     data.size(), &error);
        std::free(error);
        ASSERT_EQ(rc, 0);
    }
};

TEST_F(RegistrationTest, ReleasingGcLeaseKeepsServerRegistered) {
    ASSERT_EQ(Write(Stage::ClaimEpoch), Result::Confirmed);
    ASSERT_EQ(Write(Stage::Ready), Result::Confirmed);
    EtcdGcBackend backend(config, cluster);
    const auto first = backend.TryAcquireLeader(address, epoch);
    ASSERT_TRUE(first);
    EXPECT_EQ(first->ttl, 2s);
    ASSERT_TRUE(backend.RenewLeader(first->term));
    backend.ReleaseLeader();
    EXPECT_TRUE(Read(prefix + "gc_leader").empty());
    EXPECT_EQ(Read(owner), address);
    EXPECT_FALSE(Read(server).empty());
    const auto next = backend.TryAcquireLeader(address, epoch);
    ASSERT_TRUE(next);
    EXPECT_GT(next->term, first->term);
    EXPECT_FALSE(backend.RenewLeader(first->term));
    EXPECT_TRUE(backend.RenewLeader(next->term));
}

TEST_F(RegistrationTest, GcRenewalRejectsSameValueWithDifferentLease) {
    EtcdGcBackend leader(config, cluster);
    const auto lease = leader.TryAcquireLeader(address, epoch);
    ASSERT_TRUE(lease);
    const auto key = prefix + "gc_leader";
    const auto value = Read(key);
    ASSERT_FALSE(value.empty());
    // The old lease can still be renewed after another writer takes the key.
    Replace(key, value);
    EXPECT_FALSE(leader.RenewLeader(lease->term));
    leader.ReleaseLeader();
    EXPECT_EQ(Read(key), value);
}

TEST_F(RegistrationTest, RepeatedPeerCallsRecheckPolicyAuthorization) {
    std::atomic<int> attempts{0};
    RpcServiceHandlers handlers;
    handlers.report_bucket_summary = [](const auto&, const auto& req) {
        return ReportBucketSummaryResponse{ErrorCode::OK, req.leader_term};
    };
    handlers.apply_eviction_policy = [&](const auto&, const auto&) {
        ++attempts;
        return ApplyEvictionPolicyResponse{ErrorCode::OK};
    };
    RpcServer peer(config, epoch, {"127.0.0.1", 0}, std::move(handlers));
    ASSERT_EQ(peer.Start(true), ErrorCode::OK);
    EtcdGcBackend backend(config, cluster);
    const auto target = "127.0.0.1:" + std::to_string(peer.port());
    HeatSummary report{.leader_term = 1,
                       .target_epoch = epoch,
                       .server_id = address,
                       .server_epoch = GenerateServerEpoch(),
                       .group_size = config.group_size};
    for (uint64_t seq = 1; seq <= 160; ++seq) {
        report.report_seq = seq;
        ASSERT_EQ(backend.SendReportRpc(target, report).status, ErrorCode::OK);
    }
    const ApplyEvictionPolicyRequest policy{
        1, 1, epoch, 1, 15000, OrdinaryMode::ALL, std::nullopt};
    EXPECT_EQ(
        backend.SendPolicyRpc(target, policy, [] { return false; }).status,
        ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    EXPECT_EQ(attempts, 0);
    auto reply = backend.SendPolicyRpc(target, policy, [] { return true; });
    EXPECT_EQ(reply.status, ErrorCode::OK);
    EXPECT_EQ(attempts, 1);
}

TEST_F(RegistrationTest, PeerTimeoutDoesNotRetrySlowPolicy) {
    config.gc_peer_timeout_ms = 200;
    std::atomic<int> attempts{0};
    RpcServiceHandlers handlers;
    handlers.apply_eviction_policy = [&](const auto&, const auto&) {
        ++attempts;
        std::this_thread::sleep_for(500ms);
        return ApplyEvictionPolicyResponse{ErrorCode::OK};
    };
    RpcServer peer(config, epoch, {"127.0.0.1", 0}, std::move(handlers));
    ASSERT_EQ(peer.Start(true), ErrorCode::OK);
    EtcdGcBackend backend(config, cluster);
    const auto target = "127.0.0.1:" + std::to_string(peer.port());
    const ApplyEvictionPolicyRequest policy{
        1, 1, epoch, 1, 15000, OrdinaryMode::ALL, std::nullopt};
    EXPECT_EQ(
        backend.SendPolicyRpc(target, policy, [] { return false; }).status,
        ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    const auto reply =
        backend.SendPolicyRpc(target, policy, [] { return true; });
    EXPECT_EQ(reply.status, ErrorCode::DFS_NETWORK_TIMEOUT);
    peer.Stop();
    EXPECT_EQ(attempts, 1);
}

TEST_F(RegistrationTest, RegistersRenewsDrainsAndRevokesOnlyOnce) {
    EXPECT_FALSE(registration->Lost());
    EXPECT_FALSE(hooks.lease_valid());
    EXPECT_EQ(Write(Stage::Ready), Result::Rejected);
    ASSERT_EQ(Write(Stage::ClaimEpoch), Result::Confirmed);
    ASSERT_EQ(Read(owner), address);
    EXPECT_TRUE(Read(server).empty());
    EXPECT_EQ(Check(Stage::ClaimEpoch), Result::Confirmed);
    ASSERT_EQ(Write(Stage::Ready), Result::Confirmed);
    const auto json = "{\"server_epoch\":\"" + uuid + "\",\"state\":\"";
    EXPECT_EQ(Read(server), json + "READY\"}");
    EXPECT_EQ(Check(Stage::Ready), Result::Confirmed);
    // Cross the initial local safety deadline before the next transition.
    std::this_thread::sleep_for(1250ms);
    ASSERT_TRUE(hooks.lease_valid());
    ASSERT_EQ(Write(Stage::Draining), Result::Confirmed);
    EXPECT_EQ(Read(server), json + "DRAINING\"}");
    EXPECT_EQ(Check(Stage::Draining), Result::Confirmed);
    ASSERT_EQ(Write(Stage::Unregister), Result::Confirmed);
    EXPECT_TRUE(Read(owner).empty());
    EXPECT_TRUE(Read(server).empty());
    ASSERT_EQ(Write(Stage::Revoke), Result::Confirmed);
    EXPECT_FALSE(hooks.lease_valid());
    EXPECT_FALSE(registration->Lost());
    EXPECT_EQ(Write(Stage::ClaimEpoch), Result::Rejected);
}

TEST_F(RegistrationTest, OccupiedEpochCannotBeOverwritten) {
    Replace(owner, "other");
    EXPECT_EQ(Write(Stage::ClaimEpoch), Result::Rejected);
    EXPECT_EQ(Read(owner), "other");
    EXPECT_TRUE(Read(server).empty());
    EXPECT_FALSE(hooks.lease_valid());
}

TEST_F(RegistrationTest, ExistingAddressCannotBeOverwritten) {
    Replace(server, "someone else");
    ASSERT_EQ(Write(Stage::ClaimEpoch), Result::Confirmed);
    EXPECT_EQ(Write(Stage::Ready), Result::Rejected);
    EXPECT_EQ(Read(server), "someone else");
    EXPECT_TRUE(registration->Lost());
}

TEST_F(RegistrationTest, SameEpochBytesWithWrongLeaseRejectPublication) {
    ASSERT_EQ(Write(Stage::ClaimEpoch), Result::Confirmed);
    Replace(owner, address);
    EXPECT_EQ(Write(Stage::Ready), Result::Rejected);
    EXPECT_TRUE(Read(server).empty());
    EXPECT_TRUE(registration->Lost());
}

TEST_F(RegistrationTest, OwnershipLossFencesServingWithoutClientTraffic) {
    ASSERT_EQ(Write(Stage::ClaimEpoch), Result::Confirmed);
    ASSERT_EQ(Write(Stage::Ready), Result::Confirmed);
    auto original = Read(server);
    ASSERT_FALSE(original.empty());
    Replace(server, original);
    const auto deadline = Clock::now() + 3s;
    while (!registration->Lost() && Clock::now() < deadline) {
        std::this_thread::sleep_for(10ms);
    }
    EXPECT_TRUE(registration->Lost());
    EXPECT_FALSE(hooks.lease_valid());
    EXPECT_EQ(Write(Stage::Draining), Result::Rejected);
    EXPECT_EQ(Read(server), original);
}

TEST_F(RegistrationTest, ConditionalDeleteCannotRemoveReplacedKeys) {
    ASSERT_EQ(Write(Stage::ClaimEpoch), Result::Confirmed);
    ASSERT_EQ(Write(Stage::Ready), Result::Confirmed);
    ASSERT_EQ(Write(Stage::Draining), Result::Confirmed);
    auto draining = Read(server);
    ASSERT_FALSE(draining.empty());
    Replace(server, draining);
    EXPECT_EQ(Write(Stage::Unregister), Result::Rejected);
    EXPECT_TRUE(registration->Lost());
    EXPECT_EQ(Read(owner), address);
    EXPECT_EQ(Read(server), draining);
    EXPECT_EQ(Write(Stage::Revoke), Result::Rejected);
}

}  // namespace
}  // namespace mooncake::moonindex
