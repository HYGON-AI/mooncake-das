#include <gtest/gtest.h>
#include <sys/resource.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <async_simple/coro/SyncAwait.h>
#include <ylt/coro_rpc/coro_rpc_client.hpp>
#include <filesystem>
#include <fstream>
#include <future>
#include <memory>

#include "file_storage.h"
#include "real_client.h"
#include "storage/distributed/dfs_root_identity.h"
#include "storage/distributed/distributed_storage_backend.h"
#include "test_server_helpers.h"
#include "uds_transport.h"

namespace mooncake {
#ifdef MOONCAKE_TEST_WRAP_UNREGISTER
namespace {
std::atomic<void*> failed_unregister_address{nullptr};
}
extern "C" tl::expected<void, ErrorCode>
__real__ZN8mooncake6Client21unregisterLocalMemoryEPvb(Client*, void*, bool);
extern "C" tl::expected<void, ErrorCode>
__wrap__ZN8mooncake6Client21unregisterLocalMemoryEPvb(Client* client,
                                                      void* addr, bool update) {
    if (addr == failed_unregister_address.load())
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    return __real__ZN8mooncake6Client21unregisterLocalMemoryEPvb(client, addr,
                                                                 update);
}
#endif
class FileStorageShutdownTestPeer {
   public:
    static auto Allocator(FileStorage& s) {
        return std::weak_ptr<ClientBufferAllocator>(s.client_buffer_allocator_);
    }
    static auto Register(FileStorage& s) { return s.RegisterLocalMemory(); }
    static void* Staging(FileStorage& s) {
        return s.client_buffer_allocator_->getBase();
    }
    static void SetBackend(FileStorage& s,
                           std::shared_ptr<StorageBackendInterface> backend) {
        s.storage_backend_ = std::move(backend);
    }
    static void SetRescan(FileStorage& storage, std::future<void> future) {
        storage.rescan_future_ = std::move(future);
    }
    static void StartSnapshots(
        FileStorage& storage,
        std::shared_ptr<DistributedStorageBackend> backend) {
        storage.distributed_backend_ = std::move(backend);
        storage.dfs_snapshot_worker_.Start();
    }
    static void Submit(FileStorage& storage, DfsBucketSnapshotResponse snapshot) {
        storage.SubmitDfsSnapshot(std::move(snapshot));
    }
    static uint64_t AppliedVersion(FileStorage& storage) {
        std::lock_guard lock(storage.dfs_snapshot_mutex_);
        return storage.dfs_snapshot_version_;
    }
    static uint64_t PendingVersion(FileStorage& storage) {
        std::lock_guard lock(storage.dfs_snapshot_mutex_);
        return storage.pending_dfs_snapshot_
                   ? storage.pending_dfs_snapshot_->version
                   : 0;
    }
    static bool WaitForVersion(FileStorage& storage, uint64_t version) {
        std::unique_lock lock(storage.dfs_snapshot_mutex_);
        return storage.dfs_snapshot_cv_.wait_for(
            lock, std::chrono::seconds(5),
            [&] { return storage.dfs_snapshot_version_ == version; });
    }
    static void StopSnapshots(FileStorage& storage) {
        storage.dfs_snapshot_worker_.Stop();
    }
    static void SetHeartbeatRunning(FileStorage& storage, bool running) {
        {
            std::lock_guard lock(storage.dfs_snapshot_mutex_);
            storage.dfs_heartbeat_running_ = running;
        }
        storage.dfs_snapshot_cv_.notify_all();
    }
    static void SetHeartbeatInterval(FileStorage& storage, uint32_t seconds) {
        storage.UpdateDfsHeartbeatInterval(seconds);
    }
    static uint32_t HeartbeatInterval(FileStorage& storage) {
        return storage.dfs_heartbeat_interval_seconds_.load();
    }
    static bool WaitForHeartbeat(
        FileStorage& storage,
        std::chrono::steady_clock::time_point last_heartbeat) {
        return storage.WaitForDfsHeartbeat(last_heartbeat);
    }
    static void BlockHeartbeatJoin(FileStorage& storage,
                                   std::shared_future<void> release) {
        storage.heartbeat_thread_ =
            std::thread([release] { release.wait(); });
    }
    static bool WaitForSnapshotStop(FileStorage& storage) {
        std::unique_lock lock(storage.dfs_snapshot_mutex_);
        return storage.dfs_snapshot_cv_.wait_for(
            lock, std::chrono::seconds(5),
            [&] { return storage.dfs_snapshot_stopping_; });
    }
};
class RealClientShutdownTestPeer {
   public:
    static std::unique_ptr<RpcDrainGuard::ScopedCall> Enter(RealClient& c) {
        return std::make_unique<RpcDrainGuard::ScopedCall>(
            c.offload_rpc_drain_);
    }
};
namespace {
using namespace std::chrono_literals;

class RealClientShutdownTest : public ::testing::Test {
   protected:
    void SetUp() override {
        ASSERT_TRUE(master.Start(InProcMasterConfigBuilder().build()));
        client = RealClient::create();
        config = {
            {CONFIG_KEY_LOCAL_HOSTNAME, "127.0.0.1"},
            {CONFIG_KEY_METADATA_SERVER, "P2PHANDSHAKE"},
            {CONFIG_KEY_GLOBAL_SEGMENT_SIZE, "16777216"},
            {CONFIG_KEY_LOCAL_BUFFER_SIZE, "16777216"},
            {CONFIG_KEY_PROTOCOL, "tcp"},
            {CONFIG_KEY_MASTER_SERVER_ADDR, master.master_address()},
        };
        ASSERT_TRUE(client->setup_internal(config));
        path = std::filesystem::temp_directory_path() /
               ("mooncake_shutdown_" + std::to_string(getFreeTcpPort()));
        std::filesystem::create_directories(path);
        FileStorageConfig storage_config = FileStorageConfig::FromEnvironment();
        storage_config.storage_filepath = path.string();
        storage_config.local_buffer_size = 1024 * 1024;
        client->file_storage_ = std::make_shared<FileStorage>(
            storage_config, client->client_, "127.0.0.1:0");
        client->offload_rpc_server_ =
            std::make_unique<coro_rpc::coro_rpc_server>(1, 0, "127.0.0.1");
        client->offload_rpc_server_
            ->register_handler<&RealClient::release_offload_buffer>(
                client.get());
        client->offload_rpc_server_->async_start();
    }
    void TearDown() override {
        client.reset();
        master.Stop();
        std::filesystem::remove_all(path);
    }
    std::shared_ptr<DistributedStorageBackend> MakeDfsBackend() {
        const auto identity =
            SerializeDfsRootIdentity("snapshot_shutdown_test", UUID{1, 2});
        std::ofstream(path / kDfsRootIdentityFileName) << identity;
        DfsOptions options;
        options.storage_backend_type = StorageBackendType::kDistributed;
        options.distributed_storage_config.fsdir = path.string();
        options.distributed_storage_config.fs_adapter_type = "posix";
        options.distributed_storage_config.allocator_type =
            DfsAllocatorType::BUCKET;
        options.local_buffer_size = 1024 * 1024;
        options.unified_buffer_size = 0;
        auto created = CreateStorageBackend(options.BuildFileStorageConfig(),
                                           identity);
        if (!created) return nullptr;
        auto backend =
            std::dynamic_pointer_cast<DistributedStorageBackend>(*created);
        if (!backend || !backend->Init()) return nullptr;
        if (!backend->UpdateDfsRootBinding({identity, {9, 1}})) return nullptr;
        return backend;
    }
    static DfsBucketSnapshotResponse Snapshot(uint64_t version) {
        DfsBucketSnapshotResponse snapshot;
        snapshot.epoch = {9, 1};
        snapshot.version = version;
        snapshot.heartbeat_interval_seconds = 1;
        snapshot.batch_timeout_fixed_ms = version;
        return snapshot;
    }
    testing::InProcMaster master;
    std::shared_ptr<RealClient> client;
    std::filesystem::path path;
    ConfigDict config;
};

TEST_F(RealClientShutdownTest, ExplicitCloseReleasesStorageAndClientOwners) {
    std::weak_ptr<Client> backend = client->client_;
    std::weak_ptr<FileStorage> storage = client->file_storage_;
    ASSERT_NE(client->offload_rpc_server_, nullptr);
    EXPECT_EQ(client->tearDownAll(), 0);
    EXPECT_EQ(client->offload_rpc_server_, nullptr);
    EXPECT_TRUE(storage.expired());
    EXPECT_TRUE(backend.expired());
    EXPECT_EQ(client->tearDownAll(), 0);
}

#ifdef __linux__
TEST_F(RealClientShutdownTest, IpcAddressConflictExitsWithoutAborting) {
    const auto port = std::to_string(getFreeTcpPort());
    const auto socket_name = "@mooncake_client_" + port + ".sock";
    UdsAcceptor owner(socket_name);
    owner.registerHandler([](UdsConnection&) {});
    ASSERT_TRUE(owner.start());
    const auto master_address = master.master_address();
    const auto segments_before = testing::GetAllSegments(master);
    ASSERT_TRUE(segments_before);
    const rlimit core_limit{0, 0};

    ASSERT_EXIT(
        {
            // Keep the regression safe when run against the old FATAL path.
            if (setrlimit(RLIMIT_CORE, &core_limit) != 0) _exit(126);
            alarm(30);
            execl(MOONCAKE_CLIENT_PATH, MOONCAKE_CLIENT_PATH,
                  "--host=127.0.0.1", "--protocol=tcp",
                  "--metadata_server=P2PHANDSHAKE",
                  "--global_segment_size=16MB", "--local_buffer_size=0",
                  "--enable_offload=false", "--master_server_address",
                  master_address.c_str(), "--port", port.c_str(),
                  static_cast<char*>(nullptr));
            _exit(127);
        },
        ::testing::ExitedWithCode(EXIT_FAILURE),
        "Failed to setup client: INTERNAL_ERROR");

    auto connection = UdsConnector(socket_name).connect();
    EXPECT_TRUE(connection);
    const auto segments_after = testing::GetAllSegments(master);
    ASSERT_TRUE(segments_after);
    EXPECT_EQ(*segments_after, *segments_before);
}
#endif

TEST_F(RealClientShutdownTest, ConcurrentCloseWaitsForStorageRescan) {
    std::promise<void> release;
    FileStorageShutdownTestPeer::SetRescan(*client->file_storage_,
                                           release.get_future());
    std::promise<void> started;
    auto first = std::async(std::launch::async, [&] {
        started.set_value();
        return client->tearDownAll();
    });
    started.get_future().wait();
    auto second =
        std::async(std::launch::async, [&] { return client->tearDownAll(); });
    auto first_status = first.wait_for(100ms);
    auto second_status = second.wait_for(100ms);
    release.set_value();  // Always release before any assertion or future
                          // destruction.
    EXPECT_EQ(first.get(), 0);
    EXPECT_EQ(second.get(), 0);
    EXPECT_EQ(first_status, std::future_status::timeout);
    EXPECT_EQ(second_status, std::future_status::timeout);
}

TEST_F(RealClientShutdownTest, BlockedEpochConfirmationDoesNotBlockNewSnapshots) {
    auto backend = MakeDfsBackend();
    ASSERT_NE(backend, nullptr);
    std::promise<void> entered;
    std::promise<void> release;
    auto released = release.get_future().share();
    backend->SetMasterEpochProvider([&]() -> tl::expected<UUID, ErrorCode> {
        entered.set_value();
        released.wait();
        return UUID{9, 1};
    });
    auto& storage = *client->file_storage_;
    FileStorageShutdownTestPeer::StartSnapshots(storage, backend);
    FileStorageShutdownTestPeer::Submit(storage, Snapshot(1));
    const auto started = entered.get_future().wait_for(5s);
    if (started != std::future_status::ready) {
        release.set_value();
        FileStorageShutdownTestPeer::StopSnapshots(storage);
        FAIL() << "Snapshot did not reach epoch confirmation";
    }
    auto submit = std::async(std::launch::async, [&] {
        FileStorageShutdownTestPeer::Submit(storage, Snapshot(2));
        FileStorageShutdownTestPeer::Submit(storage, Snapshot(3));
        return FileStorageShutdownTestPeer::PendingVersion(storage) == 3 &&
               FileStorageShutdownTestPeer::AppliedVersion(storage) == 0;
    });
    const auto status = submit.wait_for(100ms);
    release.set_value();  // Release even when submission unexpectedly blocks.
    EXPECT_EQ(status, std::future_status::ready);
    EXPECT_TRUE(submit.get());
    EXPECT_TRUE(FileStorageShutdownTestPeer::WaitForVersion(storage, 3));
    FileStorageShutdownTestPeer::StopSnapshots(storage);
    EXPECT_EQ(client->client_->GetDfsBatchTimeoutFixedMs(), 3u);
    // Direct queue submissions bypass heartbeat configuration updates. Even
    // completed older maintenance must not overwrite the producer's period.
    EXPECT_EQ(FileStorageShutdownTestPeer::HeartbeatInterval(storage), 30u);
}

TEST_F(RealClientShutdownTest, FailedEpochConfirmationDoesNotAdvanceSnapshotCursor) {
    auto backend = MakeDfsBackend();
    ASSERT_NE(backend, nullptr);
    std::promise<void> entered;
    backend->SetMasterEpochProvider([&]() -> tl::expected<UUID, ErrorCode> {
        entered.set_value();
        return tl::unexpected(ErrorCode::RPC_FAIL);
    });
    auto& storage = *client->file_storage_;
    FileStorageShutdownTestPeer::StartSnapshots(storage, backend);
    FileStorageShutdownTestPeer::Submit(storage, Snapshot(1));
    EXPECT_EQ(entered.get_future().wait_for(5s), std::future_status::ready);
    FileStorageShutdownTestPeer::StopSnapshots(storage);
    EXPECT_EQ(FileStorageShutdownTestPeer::AppliedVersion(storage), 0u);

    backend->SetMasterEpochProvider([]() -> tl::expected<UUID, ErrorCode> {
        return UUID{9, 1};
    });
    // The previous transient failure is cached for one second by the backend.
    std::this_thread::sleep_for(1100ms);
    FileStorageShutdownTestPeer::StartSnapshots(storage, backend);
    FileStorageShutdownTestPeer::Submit(storage, Snapshot(1));
    EXPECT_TRUE(FileStorageShutdownTestPeer::WaitForVersion(storage, 1));
    FileStorageShutdownTestPeer::StopSnapshots(storage);
}

TEST_F(RealClientShutdownTest, CloseWaitsForActiveSnapshotBeforeReleasingStorage) {
    auto backend = MakeDfsBackend();
    ASSERT_NE(backend, nullptr);
    std::promise<void> entered;
    std::promise<void> release;
    auto released = release.get_future().share();
    backend->SetMasterEpochProvider([&]() -> tl::expected<UUID, ErrorCode> {
        entered.set_value();
        released.wait();
        return UUID{9, 1};
    });
    FileStorageShutdownTestPeer::StartSnapshots(*client->file_storage_, backend);
    FileStorageShutdownTestPeer::Submit(*client->file_storage_, Snapshot(1));
    if (entered.get_future().wait_for(5s) != std::future_status::ready) {
        release.set_value();
        FileStorageShutdownTestPeer::StopSnapshots(*client->file_storage_);
        FAIL() << "Snapshot did not reach epoch confirmation";
    }
    auto closed =
        std::async(std::launch::async, [&] { return client->tearDownAll(); });
    const auto status = closed.wait_for(100ms);
    release.set_value();
    EXPECT_EQ(closed.get(), 0);
    EXPECT_EQ(status, std::future_status::timeout);
    EXPECT_EQ(client->file_storage_, nullptr);
}

TEST_F(RealClientShutdownTest, ShorterHeartbeatPeriodWakesCurrentWait) {
    auto& storage = *client->file_storage_;
    FileStorageShutdownTestPeer::SetHeartbeatRunning(storage, true);
    FileStorageShutdownTestPeer::SetHeartbeatInterval(storage, 30);
    const auto last = std::chrono::steady_clock::now() - 2s;
    auto waiting = std::async(std::launch::async, [&] {
        return FileStorageShutdownTestPeer::WaitForHeartbeat(storage, last);
    });
    const auto before = waiting.wait_for(100ms);
    FileStorageShutdownTestPeer::SetHeartbeatInterval(storage, 1);
    const auto after = waiting.wait_for(1s);
    // Ensure a failed wakeup assertion cannot leave the test waiting 30s.
    FileStorageShutdownTestPeer::SetHeartbeatRunning(storage, false);
    EXPECT_EQ(before, std::future_status::timeout);
    EXPECT_EQ(after, std::future_status::ready);
    EXPECT_FALSE(waiting.get());
}

TEST_F(RealClientShutdownTest, LongerHeartbeatPeriodExtendsCurrentWait) {
    auto& storage = *client->file_storage_;
    FileStorageShutdownTestPeer::SetHeartbeatRunning(storage, true);
    FileStorageShutdownTestPeer::SetHeartbeatInterval(storage, 1);
    const auto last = std::chrono::steady_clock::now();
    auto waiting = std::async(std::launch::async, [&] {
        return FileStorageShutdownTestPeer::WaitForHeartbeat(storage, last);
    });
    const auto before = waiting.wait_for(100ms);
    FileStorageShutdownTestPeer::SetHeartbeatInterval(storage, 30);
    const auto after = waiting.wait_for(1100ms);
    FileStorageShutdownTestPeer::SetHeartbeatRunning(storage, false);
    EXPECT_EQ(before, std::future_status::timeout);
    EXPECT_EQ(after, std::future_status::timeout);
    EXPECT_TRUE(waiting.get());
}

TEST_F(RealClientShutdownTest, CloseDropsQueuedSnapshotsBeforeOtherJoins) {
    auto backend = MakeDfsBackend();
    ASSERT_NE(backend, nullptr);
    std::promise<void> entered;
    std::promise<void> release_snapshot;
    auto released = release_snapshot.get_future().share();
    backend->SetMasterEpochProvider([&]() -> tl::expected<UUID, ErrorCode> {
        entered.set_value();
        released.wait();
        return UUID{9, 1};
    });
    auto storage = client->file_storage_;
    FileStorageShutdownTestPeer::StartSnapshots(*storage, backend);
    FileStorageShutdownTestPeer::Submit(*storage, Snapshot(1));
    if (entered.get_future().wait_for(5s) != std::future_status::ready) {
        release_snapshot.set_value();
        FileStorageShutdownTestPeer::StopSnapshots(*storage);
        FAIL() << "Snapshot did not reach epoch confirmation";
    }
    FileStorageShutdownTestPeer::Submit(*storage, Snapshot(2));
    // Hold Shutdown before worker.Stop(), reproducing the old window where
    // an active callback could finish and pick up the queued snapshot.
    std::promise<void> release_join;
    FileStorageShutdownTestPeer::BlockHeartbeatJoin(
        *storage, release_join.get_future().share());
    auto closed = std::async(std::launch::async,
                             [&] { return storage->Shutdown(); });
    const bool stopped =
        FileStorageShutdownTestPeer::WaitForSnapshotStop(*storage);
    const auto queued = FileStorageShutdownTestPeer::PendingVersion(*storage);
    FileStorageShutdownTestPeer::Submit(*storage, Snapshot(3));
    const auto late = FileStorageShutdownTestPeer::PendingVersion(*storage);
    release_snapshot.set_value();
    const bool applied =
        FileStorageShutdownTestPeer::WaitForVersion(*storage, 1);
    release_join.set_value();
    EXPECT_TRUE(closed.get());
    EXPECT_TRUE(stopped);
    EXPECT_EQ(queued, 0u);
    EXPECT_EQ(late, 0u);
    EXPECT_TRUE(applied);
    EXPECT_EQ(FileStorageShutdownTestPeer::AppliedVersion(*storage), 1u);
}

#ifdef MOONCAKE_TEST_WRAP_UNREGISTER
TEST_F(RealClientShutdownTest,
       FailedStagingUnregisterRetainsOnlyItsArenaAndReportsFailure) {
    ASSERT_TRUE(FileStorageShutdownTestPeer::Register(*client->file_storage_));
    auto allocator =
        FileStorageShutdownTestPeer::Allocator(*client->file_storage_);
    std::weak_ptr<Client> backend = client->client_;
    failed_unregister_address =
        FileStorageShutdownTestPeer::Staging(*client->file_storage_);
    const auto result = client->tearDownAll();
    failed_unregister_address = nullptr;
    EXPECT_EQ(result, static_cast<int>(ErrorCode::INVALID_PARAMS));
    EXPECT_TRUE(backend.expired());
    EXPECT_EQ(client->file_storage_, nullptr);
    EXPECT_FALSE(allocator.expired());
    EXPECT_EQ(client->tearDownAll(), result);
}
#endif

class BlockedReadBackend : public BucketStorageBackend {
   public:
    BlockedReadBackend(const FileStorageConfig& config,
                       std::shared_future<void> release)
        : BucketStorageBackend(config, BucketBackendConfig{}),
          release_(std::move(release)) {}
    tl::expected<void, ErrorCode> BatchLoad(
        std::unordered_map<std::string, Slice>&) override {
        return Wait();
    }
    tl::expected<void, ErrorCode> BatchLoadSpans(
        std::unordered_map<std::string, StorageValueSpan>&) override {
        return Wait();
    }
    std::promise<void> entered;

   private:
    tl::expected<void, ErrorCode> Wait() {
        entered.set_value();
        release_.wait();
        return tl::unexpected(ErrorCode::FILE_READ_FAIL);
    }
    std::shared_future<void> release_;
};

TEST_F(RealClientShutdownTest, CloseDrainsOffloadCallsBeforeStoppingExecutor) {
    std::promise<void> release;
    auto backend = std::make_shared<BlockedReadBackend>(
        client->file_storage_->config_, release.get_future().share());
    FileStorageShutdownTestPeer::SetBackend(*client->file_storage_, backend);
    const std::vector<std::string> keys{"blocked"};
    const std::vector<int64_t> sizes{64};
    auto read = std::async(std::launch::async, [&] {
        return async_simple::coro::syncAwait(
            client->batch_get_offload_object(keys, sizes));
    });
    auto entered = backend->entered.get_future().wait_for(5s);
    if (entered != std::future_status::ready) {
        release.set_value();
        read.wait();
        FAIL() << "Read did not reach the backend gate";
    }
    const auto port = client->offload_rpc_server_->port();
    auto closed =
        std::async(std::launch::async, [&] { return client->tearDownAll(); });
    const auto status = closed.wait_for(100ms);
    // The server must still run continuations while posted SSD work drains.
    coro_rpc::coro_rpc_client probe;
    auto connected = async_simple::coro::syncAwait(
        probe.connect("127.0.0.1", std::to_string(port)));
    auto response = async_simple::coro::syncAwait(
        probe.call<&RealClient::release_offload_buffer>(uint64_t{0}));
    release.set_value();
    EXPECT_FALSE(read.get().has_value());
    EXPECT_EQ(closed.get(), 0);
    EXPECT_EQ(status, std::future_status::timeout);
    EXPECT_FALSE(connected);
    EXPECT_TRUE(response.has_value());
}

TEST_F(RealClientShutdownTest, ReinitializationAcceptsOffloadCalls) {
    ASSERT_EQ(client->tearDownAll(), 0);
    ASSERT_TRUE(client->setup_internal(config));
    auto inflight = RealClientShutdownTestPeer::Enter(*client);
    EXPECT_TRUE(inflight->ok());
}

class ExternalRpcShutdownTest : public RealClientShutdownTest,
                                public ::testing::WithParamInterface<bool> {};

TEST_P(ExternalRpcShutdownTest, StopWaitsForPostedReadAndResponse) {
    std::promise<void> release;
    auto backend = std::make_shared<BlockedReadBackend>(
        client->file_storage_->config_, release.get_future().share());
    FileStorageShutdownTestPeer::SetBackend(*client->file_storage_, backend);
    // Exercise the standalone server, not RealClient's internal server or a
    // direct syncAwait call: only a real RPC runs YLT's completion callback.
    coro_rpc::coro_rpc_server server(1, 0, "127.0.0.1");
    server.register_handler<&RealClient::batch_get_offload_object>(
        client.get());
    server.register_handler<&RealClient::batch_get_offload_object_ranges>(
        client.get());
    auto started = server.async_start();
    ASSERT_FALSE(started.hasResult());
    coro_rpc::coro_rpc_client reader;
    ASSERT_FALSE(async_simple::coro::syncAwait(
        reader.connect("127.0.0.1", std::to_string(server.port()))));
    auto read = std::async(std::launch::async, [&] {
        const std::vector<std::string> keys{"blocked"};
        const std::vector<int64_t> sizes{64};
        if (GetParam()) {
            return async_simple::coro::syncAwait(
                reader.call<&RealClient::batch_get_offload_object_ranges>(
                    keys, std::vector<int64_t>{0}, sizes, sizes));
        }
        return async_simple::coro::syncAwait(
            reader.call<&RealClient::batch_get_offload_object>(keys, sizes));
    });
    if (backend->entered.get_future().wait_for(5s) !=
        std::future_status::ready) {
        release.set_value();
        server.stop();
        read.wait();
        FAIL() << "RPC did not reach the backend gate";
    }
    auto stopped = std::async(std::launch::async, [&] { server.stop(); });
    // Observing the closed connection proves stop() has started, avoiding a
    // false pass caused only by the shutdown thread being scheduled late.
    const auto connection_closed = read.wait_for(5s);
    const auto while_blocked = stopped.wait_for(100ms);
    // Always unblock before an assertion can return from the test.
    release.set_value();
    stopped.get();
    read.get();  // The connection is closed by stop; no response is required.
    EXPECT_EQ(connection_closed, std::future_status::ready);
    EXPECT_EQ(while_blocked, std::future_status::timeout);
    // The RPC executor and router remain alive through explicit client
    // teardown, just as they do on both standalone main exit paths.
    client.reset();
}

INSTANTIATE_TEST_SUITE_P(OffloadReads, ExternalRpcShutdownTest,
                         ::testing::Bool());

TEST(FileStorageShutdownTest, UnregistersStagingWithAnExternalTransferEngine) {
    testing::InProcMaster master;
    ASSERT_TRUE(master.Start(InProcMasterConfigBuilder().build()));
    auto engine = std::make_shared<TransferEngine>(false);
    const auto endpoint = "127.0.0.1:" + std::to_string(getFreeTcpPort());
    ASSERT_EQ(engine->init("P2PHANDSHAKE", endpoint), 0);
    ASSERT_NE(engine->installTransport("tcp", nullptr), nullptr);
    auto created = Client::Create(endpoint, "P2PHANDSHAKE", "tcp", std::nullopt,
                                  master.master_address(), engine);
    ASSERT_TRUE(created);
    auto client = *created;
    FileStorageConfig config = FileStorageConfig::FromEnvironment();
    config.local_buffer_size = 1024 * 1024;
    const auto path = std::filesystem::temp_directory_path() /
                      ("mooncake_staging_" + std::to_string(getFreeTcpPort()));
    config.storage_filepath = path.string();
    std::filesystem::create_directories(path);
    FileStorage storage(config, client, endpoint);
    const auto addr = reinterpret_cast<uint64_t>(
        FileStorageShutdownTestPeer::Staging(storage));
    ASSERT_TRUE(FileStorageShutdownTestPeer::Register(storage));
    auto contains = [&] {
        auto desc = engine->getMetadata()->getSegmentDescByID(LOCAL_SEGMENT_ID);
        return desc && std::any_of(desc->buffers.begin(), desc->buffers.end(),
                                   [&](const auto& buffer) {
                                       return buffer.addr == addr;
                                   });
    };
    ASSERT_TRUE(contains());
    EXPECT_TRUE(storage.Shutdown());
    EXPECT_FALSE(contains());
    EXPECT_TRUE(storage.Shutdown());
    client.reset();
    created.reset();
    engine.reset();
    master.Stop();
    std::filesystem::remove_all(path);
}
}  // namespace
}  // namespace mooncake
