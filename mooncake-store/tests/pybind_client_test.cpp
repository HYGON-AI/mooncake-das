#include <gflags/gflags.h>
#include <glog/logging.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <barrier>
#include <chrono>
#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <functional>
#include <future>
#include <fcntl.h>
#include <algorithm>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <random>
#include <string>
#include <thread>
#include <unistd.h>

#ifdef MOONCAKE_TEST_CUDA_H2D
#include <cuda_runtime_api.h>
#endif

#ifdef MOONCAKE_TEST_XPU_H2D
#include <sycl/sycl.hpp>
#endif

#include "bool_parser.h"
#include "config.h"
#include "ext/ahe_loader.h"
#include "ext/dfe_loader.h"
#include "master_metric_manager.h"
#include "read_plan.h"
#include "pinned_buffer_pool.h"
#include "real_client.h"
#include "storage/distributed/distributed_storage_backend.h"
#include "storage/distributed/posix_fs_adapter.h"
#include "storage/distributed/dfs_filesystem.h"
#include "storage/distributed/shard_allocator.h"
#include "nof/dma_buffer_allocator.h"
#include "nof/nvmeof_initiator.h"
#include "tenant_id.h"
#include "test_server_helpers.h"

DEFINE_string(protocol, "tcp", "Transfer protocol: rdma|tcp");
DEFINE_string(device_name, "", "Device name to use, valid if protocol=rdma");

namespace mooncake {
namespace testing {

// Helper class to temporarily mute glog output by setting log level to FATAL
class GLogMuter {
   public:
    GLogMuter() : original_log_level_(FLAGS_minloglevel) {
        FLAGS_minloglevel = google::GLOG_FATAL;
    }

    ~GLogMuter() { FLAGS_minloglevel = original_log_level_; }

   private:
    int original_log_level_;
};

class ScopedEnvVar {
   public:
    ScopedEnvVar(const char* name, const char* value = nullptr) : name_(name) {
        if (const char* previous = getenv(name)) previous_ = previous;
        if (value) {
            setenv(name, value, 1);
        } else {
            unsetenv(name);
        }
    }

    ~ScopedEnvVar() {
        if (previous_) {
            setenv(name_.c_str(), previous_->c_str(), 1);
        } else {
            unsetenv(name_.c_str());
        }
    }

   private:
    std::string name_;
    std::optional<std::string> previous_;
};

class ScopedEnv {
   public:
    explicit ScopedEnv(const char* name) : name_(name) {
        if (const char* value = std::getenv(name)) {
            old_value_ = value;
        }
    }

    ~ScopedEnv() {
        if (old_value_) {
            setenv(name_.c_str(), old_value_->c_str(), 1);
        } else {
            unsetenv(name_.c_str());
        }
    }

   private:
    std::string name_;
    std::optional<std::string> old_value_;
};

class ScopedMaxMrSize {
   public:
    explicit ScopedMaxMrSize(size_t max_mr_size)
        : old_max_mr_size_(globalConfig().max_mr_size) {
        globalConfig().max_mr_size = max_mr_size;
    }

    ~ScopedMaxMrSize() { globalConfig().max_mr_size = old_max_mr_size_; }

   private:
    size_t old_max_mr_size_;
};

TEST(TransportRegistrationLimitTest, ClassifiesProtocols) {
    constexpr size_t kMaxMrSize = 64 * 1024 * 1024;
    ScopedMaxMrSize limit(kMaxMrSize);

    EXPECT_EQ(GetTransportRegistrationLimit("rdma"), std::nullopt);
    EXPECT_EQ(GetTransportRegistrationLimit("tcp"), std::nullopt);
    EXPECT_EQ(GetTransportRegistrationLimit("efa"), kMaxMrSize);
    EXPECT_EQ(GetTransportRegistrationLimit("cxi"), kMaxMrSize);
    EXPECT_TRUE(GetTransportRegistrationLimit("ub").has_value());
}

TEST(LeaseErrorCodeTest, StageValuesAndStringsRemainDistinct) {
    const std::vector<std::pair<ErrorCode, std::string>> stages{
        {ErrorCode::BATCH_GET_LEASE_EXPIRED, "BATCH_GET_LEASE_EXPIRED"},
        {ErrorCode::SESSION_START_LEASE_EXPIRED, "SESSION_START_LEASE_EXPIRED"},
        {ErrorCode::SESSION_REFRESH_QUERY_LEASE_EXPIRED,
         "SESSION_REFRESH_QUERY_LEASE_EXPIRED"},
        {ErrorCode::SESSION_REFRESH_COMMIT_LEASE_EXPIRED,
         "SESSION_REFRESH_COMMIT_LEASE_EXPIRED"},
        {ErrorCode::SESSION_PREFETCH_LEASE_EXPIRED,
         "SESSION_PREFETCH_LEASE_EXPIRED"},
        {ErrorCode::SESSION_RANGE_LEASE_EXPIRED, "SESSION_RANGE_LEASE_EXPIRED"},
        {ErrorCode::SESSION_MEMORY_TRANSFER_LEASE_EXPIRED,
         "SESSION_MEMORY_TRANSFER_LEASE_EXPIRED"}};
    EXPECT_EQ(toInt(ErrorCode::PROMOTION_ALREADY_EXISTS), -715);
    EXPECT_EQ(toString(ErrorCode::PROMOTION_ALREADY_EXISTS),
              "PROMOTION_ALREADY_EXISTS");
    EXPECT_EQ(toInt(ErrorCode::LEASE_EXPIRED), -707);
    EXPECT_EQ(toString(ErrorCode::LEASE_EXPIRED), "LEASE_EXPIRED");
    for (size_t i = 0; i < stages.size(); ++i) {
        EXPECT_EQ(toInt(stages[i].first), -70701 - static_cast<int>(i));
        EXPECT_EQ(toString(stages[i].first), stages[i].second);
    }
}

bool PinnedPrefetchMemorySupported(size_t required_bytes);

class RealClientTest : public ::testing::Test {
   protected:
    static void SetUpTestSuite() {
        google::InitGoogleLogging("RealClientTest");
        FLAGS_logtostderr = 1;
    }

    static void TearDownTestSuite() { google::ShutdownGoogleLogging(); }

    void SetUp() override {
        // Override flags from environment variables if present
        if (getenv("PROTOCOL")) FLAGS_protocol = getenv("PROTOCOL");
        if (getenv("DEVICE_NAME")) FLAGS_device_name = getenv("DEVICE_NAME");

        LOG(INFO) << "Protocol: " << FLAGS_protocol
                  << ", Device name: " << FLAGS_device_name
                  << ", Metadata: P2PHANDSHAKE";

        py_client_ = RealClient::create();
    }

    void TearDown() override {
        if (py_client_) {
            py_client_->tearDownAll();
            if (!ssd_path_.empty()) py_client_.reset();
        }

        master_.Stop();
        if (!ssd_path_.empty()) std::filesystem::remove_all(ssd_path_);
    }

    std::shared_ptr<RealClient> py_client_;

    // In-proc master for tests
    mooncake::testing::InProcMaster master_;
    std::string master_address_;
    std::string ssd_path_;

    void RequirePinnedUnifiedBuffer(size_t required_bytes) {
        const char* unified_buffer =
            std::getenv("MC_STORE_DFS_UNIFIED_BUFFER_SIZE_BYTES");
        if (unified_buffer && std::string(unified_buffer) == "0") return;
        if (!PinnedPrefetchMemorySupported(required_bytes)) {
            GTEST_SKIP() << "pinned host memory is unavailable for unified "
                            "buffer; set MC_STORE_DFS_UNIFIED_BUFFER_SIZE_BYTES=0 "
                            "to disable it";
        }
    }

    void StartMasterAndSetupClient() {
        ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()))
            << "Failed to start in-proc master";
        master_address_ = master_.master_address();

        const std::string rdma_devices = (FLAGS_protocol == std::string("rdma"))
                                             ? FLAGS_device_name
                                             : std::string("");
        ASSERT_EQ(py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                                         16 * 1024 * 1024, 16 * 1024 * 1024,
                                         FLAGS_protocol, rdma_devices,
                                         master_address_),
                  0);
    }

    ConfigDict MakeConfigDict(const std::string& local_hostname,
                              const std::string& global_segment_size,
                              const std::string& local_buffer_size) const {
        const std::string rdma_devices = (FLAGS_protocol == std::string("rdma"))
                                             ? FLAGS_device_name
                                             : std::string("");
        ConfigDict config;
        config[CONFIG_KEY_LOCAL_HOSTNAME] = local_hostname;
        config[CONFIG_KEY_METADATA_SERVER] = "P2PHANDSHAKE";
        config[CONFIG_KEY_GLOBAL_SEGMENT_SIZE] = global_segment_size;
        config[CONFIG_KEY_LOCAL_BUFFER_SIZE] = local_buffer_size;
        config[CONFIG_KEY_PROTOCOL] = FLAGS_protocol;
        config[CONFIG_KEY_RDMA_DEVICES] = rdma_devices;
        config[CONFIG_KEY_MASTER_SERVER_ADDR] = master_address_;
        return config;
    }

    std::string CreateTempSegmentFile(size_t size) {
        std::string path = "/tmp/mooncake_real_client_segment_XXXXXX";
        int fd = mkstemp(path.data());
        EXPECT_GE(fd, 0) << "Failed to create temp segment file";
        if (fd < 0) {
            return "";
        }
        EXPECT_EQ(ftruncate(fd, size), 0)
            << "Failed to resize temp segment file";
        close(fd);
        return path;
    }
};

TEST_F(RealClientTest, BatchGetIntoUsesSelectedLocalDiskEndpoint) {
    StartMasterAndSetupClient();

    constexpr size_t object_size = 16;
    auto make_local_disk = [object_size](const std::string& endpoint,
                                         ReplicaStatus status) {
        Replica::Descriptor replica;
        LocalDiskDescriptor descriptor;
        descriptor.client_id = generate_uuid();
        descriptor.object_size = object_size;
        descriptor.transport_endpoint = endpoint;
        replica.descriptor_variant = std::move(descriptor);
        replica.status = status;
        return replica;
    };

    struct TestCase {
        std::string name;
        std::vector<Replica::Descriptor> replicas;
        std::string expected_endpoint;
    };
    std::vector<TestCase> test_cases;
    // SelectBestReplica currently chooses the last COMPLETE LOCAL_DISK
    // descriptor. Both list orders make a first-vs-last mismatch observable.
    test_cases.push_back(
        {.name = "a_then_b",
         .replicas = {make_local_disk("endpoint-a", ReplicaStatus::COMPLETE),
                      make_local_disk("endpoint-b", ReplicaStatus::COMPLETE)},
         .expected_endpoint = "endpoint-b"});
    test_cases.push_back(
        {.name = "b_then_a",
         .replicas = {make_local_disk("endpoint-b", ReplicaStatus::COMPLETE),
                      make_local_disk("endpoint-a", ReplicaStatus::COMPLETE)},
         .expected_endpoint = "endpoint-a"});
    test_cases.push_back(
        {.name = "not_ready_then_complete",
         .replicas = {make_local_disk("endpoint-not-ready",
                                      ReplicaStatus::PROCESSING),
                      make_local_disk("endpoint-complete",
                                      ReplicaStatus::COMPLETE)},
         .expected_endpoint = "endpoint-complete"});

    for (auto& test_case : test_cases) {
        SCOPED_TRACE(test_case.name);
        std::vector<tl::expected<QueryResult, ErrorCode>> query_results;
        query_results.emplace_back(QueryResult(
            std::move(test_case.replicas),
            std::chrono::steady_clock::now() + std::chrono::minutes(1)));

        std::vector<char> destination(object_size);
        std::string visited_endpoint;
        // Stop at the offload RPC boundary after recording its destination.
        // The injected error also prevents checksum verification of the
        // intentionally untouched destination buffer.
        auto local_disk_reader = [&visited_endpoint](
                                     const std::string& endpoint,
                                     RealClient::LocalDiskOffloadObjects&)
            -> tl::expected<void, ErrorCode> {
            visited_endpoint = endpoint;
            return tl::make_unexpected(ErrorCode::RPC_FAIL);
        };

        std::vector<tl::expected<int64_t, ErrorCode>> results;
        {
            GLogMuter muter;
            results = py_client_->batch_get_into_internal(
                {"endpoint-selection-key"}, {destination.data()},
                {destination.size()}, query_results, local_disk_reader);
        }

        EXPECT_EQ(visited_endpoint, test_case.expected_endpoint);
        ASSERT_EQ(results.size(), 1);
        ASSERT_FALSE(results[0].has_value());
        EXPECT_EQ(results[0].error(), ErrorCode::RPC_FAIL);
    }
}

TEST_F(RealClientTest, DfsOnlySessionStartDoesNotLeaseMemoryReplica) {
    ASSERT_NO_FATAL_FAILURE(StartMasterAndSetupClient());
    const std::string key = "dfs_only_denied_memory";
    ASSERT_EQ(py_client_->put(key, std::string(128, 'M')), 0);
    const auto result = py_client_->batch_get_session_start_with_policy(
        {key}, ReadSourcePolicy::DFS_ONLY);
    EXPECT_EQ(result.codes,
              std::vector<int>{toInt(ErrorCode::REPLICA_IS_NOT_READY)});
    EXPECT_TRUE(py_client_->get_sessions_.empty());
    EXPECT_TRUE(master_.service()->Remove(key, false, "default"));
}

TEST_F(RealClientTest, DefaultDfsSessionFailsWithoutReselectingMemory) {
    ASSERT_NO_FATAL_FAILURE(StartMasterAndSetupClient());
    const std::string key = "default_dfs_disabled";
    const std::string value(4096, 'M');
    ASSERT_EQ(py_client_->put(key, value), 0);

    Replica::Descriptor replica;
    DistributedFSDescriptor dfs;
    dfs.file_path = "/unused-default-session.data";
    dfs.object_size = value.size();
    dfs.aligned_size = value.size();
    replica.descriptor_variant = dfs;
    replica.status = ReplicaStatus::COMPLETE;
    py_client_->get_sessions_.emplace(
        key, QueryResult(
                 std::vector<Replica::Descriptor>{replica},
                 std::chrono::steady_clock::now() + std::chrono::minutes(1)));
    py_client_->client_->SetDfsAccessPolicy(false, true);

    std::string destination(value.size(), '?');
    ASSERT_EQ(
        py_client_->register_buffer(destination.data(), destination.size()), 0);
    EXPECT_EQ(py_client_->batch_get_into_multi_buffer_ranges(
                  {key}, {{destination.data()}}, {{destination.size()}}, {{0}}),
              std::vector<int>{toInt(ErrorCode::DFS_SERVICE_UNAVAILABLE)});
    EXPECT_EQ(destination, std::string(value.size(), '?'));
    ASSERT_EQ(py_client_->get_sessions_.count(key), 1u);
    EXPECT_TRUE(
        py_client_->get_sessions_.at(key).replicas.front().is_dfs_replica());
    EXPECT_EQ(py_client_->batch_get_session_end({key}), 0);
    EXPECT_EQ(py_client_->unregister_buffer(destination.data()), 0);
}

TEST_F(RealClientTest, SessionStartRejectsRemovedReadPolicy) {
    ASSERT_NO_FATAL_FAILURE(StartMasterAndSetupClient());
    const auto result = py_client_->batch_get_session_start_with_policy(
        {"removed_policy"}, static_cast<ReadSourcePolicy>(3));
    EXPECT_EQ(result.codes, std::vector<int>{toInt(ErrorCode::INVALID_PARAMS)});
    EXPECT_TRUE(py_client_->get_sessions_.empty());
}

TEST_F(RealClientTest, SessionRefreshFiltersBeforeGrantingLease) {
    ASSERT_NO_FATAL_FAILURE(StartMasterAndSetupClient());
    const std::string denied = "refresh_dfs_denied_memory";
    const std::string allowed = "refresh_memory_allowed";
    for (const auto& key : {denied, allowed}) {
        ASSERT_EQ(py_client_->put(key, std::string(128, 'M')), 0);
        auto query = py_client_->client_->QueryReadOnly(key);
        ASSERT_TRUE(query);
        py_client_->get_sessions_.emplace(key, *query);
    }
    EXPECT_EQ(py_client_->batch_get_session_refresh({denied, denied},
                                                    ReadSourcePolicy::DFS_ONLY),
              (std::vector<int>{toInt(ErrorCode::REPLICA_IS_NOT_READY),
                                toInt(ErrorCode::REPLICA_IS_NOT_READY)}));
    EXPECT_EQ(py_client_->batch_get_session_refresh(
                  {allowed}, ReadSourcePolicy::MEMORY_ONLY),
              std::vector<int>{0});
    EXPECT_TRUE(master_.service()->Remove(denied, false, "default"));
    const auto removal = master_.service()->Remove(allowed, false, "default");
    ASSERT_FALSE(removal);
    EXPECT_EQ(removal.error(), ErrorCode::OBJECT_HAS_LEASE);
}

TEST_F(RealClientTest, SessionRefreshUsesCallersSourcePolicy) {
    ASSERT_NO_FATAL_FAILURE(StartMasterAndSetupClient());
    const std::string key = "refresh_explicit_policy";
    ASSERT_EQ(py_client_->put(key, std::string(128, 'M')), 0);
    ASSERT_EQ(py_client_
                  ->batch_get_session_start_with_policy(
                      {key}, ReadSourcePolicy::MEMORY_ONLY)
                  .codes,
              std::vector<int>{0});
    EXPECT_EQ(py_client_->batch_get_session_refresh({key},
                                                    ReadSourcePolicy::DFS_ONLY),
              std::vector<int>{toInt(ErrorCode::REPLICA_IS_NOT_READY)});
    EXPECT_TRUE(py_client_->get_sessions_.empty());
    ASSERT_EQ(py_client_->batch_get_session_start({key}), std::vector<int>{0});
    EXPECT_EQ(py_client_->batch_get_session_refresh(
                  {key}, ReadSourcePolicy::MEMORY_ONLY),
              std::vector<int>{0});
    EXPECT_EQ(py_client_->batch_get_session_refresh(
                  {key}, static_cast<ReadSourcePolicy>(3)),
              std::vector<int>{toInt(ErrorCode::INVALID_PARAMS)});
    EXPECT_EQ(py_client_->get_sessions_.count(key), 1u);
    EXPECT_EQ(py_client_->batch_get_session_refresh({key}),
              std::vector<int>{0});
    EXPECT_EQ(py_client_->batch_get_session_end({key}), 0);
}

TEST_F(RealClientTest, ExistOptionsReadPolicyAlignsWithSessionStart) {
    ASSERT_NO_FATAL_FAILURE(StartMasterAndSetupClient());
    const std::string key = "exist_mem_only";
    ASSERT_EQ(py_client_->put(key, std::string(128, 'M')), 0);

    ExistOptions mem_opts;
    mem_opts.read_policy = ReadSourcePolicy::MEMORY_ONLY;
    EXPECT_EQ(py_client_->isExist(key, mem_opts), 1);
    EXPECT_EQ(py_client_->batchIsExist({key, "missing"}, mem_opts),
              (std::vector<int>{1, 0}));

    ExistOptions dfs_opts;
    dfs_opts.read_policy = ReadSourcePolicy::DFS_ONLY;
    EXPECT_EQ(py_client_->isExist(key, dfs_opts), 0);
    EXPECT_EQ(py_client_->batchIsExist({key}, dfs_opts), std::vector<int>{0});
    EXPECT_EQ(
        py_client_->batch_get_session_start_with_policy(
            {key}, ReadSourcePolicy::DFS_ONLY)
            .codes,
        std::vector<int>{toInt(ErrorCode::REPLICA_IS_NOT_READY)});

    ExistOptions invalid_opts;
    invalid_opts.read_policy = static_cast<ReadSourcePolicy>(3);
    EXPECT_EQ(py_client_->isExist(key, invalid_opts),
              toInt(ErrorCode::INVALID_PARAMS));
    EXPECT_EQ(py_client_->batchIsExist({key}, invalid_opts),
              std::vector<int>{toInt(ErrorCode::INVALID_PARAMS)});

    // When DFS reads are tripped on the client, DFS_ONLY returns 0 without
    // RPC, while DEFAULT falls back to MEMORY_ONLY and grants a read lease.
    py_client_->client_->SetDfsAccessPolicy(false, true);
    EXPECT_EQ(py_client_->batchIsExist({key}, dfs_opts), std::vector<int>{0});
    EXPECT_EQ(py_client_->batchIsExist({key}, ExistOptions{}),
              std::vector<int>{1});
    const auto removal = master_.service()->Remove(key, false, "default");
    ASSERT_FALSE(removal);
    EXPECT_EQ(removal.error(), ErrorCode::OBJECT_HAS_LEASE);
}

TEST_F(RealClientTest, SessionRangesReadDfs) {
    ScopedEnvVar unified_buffer(
        "MC_STORE_DFS_UNIFIED_BUFFER_SIZE_BYTES", "8589934592");
    ScopedEnvVar enable_dfs("MOONCAKE_ENABLE_DFS", "1");
    ScopedEnvVar storage_backend("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR",
                                 "distributed_storage_backend");
    ScopedEnvVar local_buffer("MOONCAKE_OFFLOAD_LOCAL_BUFFER_SIZE_BYTES",
                              "16777216");
    ScopedEnvVar dfs_adapter("MOONCAKE_DFS_FS_ADAPTER", "posix");
    ScopedEnvVar dfs_allocator("MOONCAKE_DFS_ALLOCATOR_TYPE", "bucket");
    ScopedEnvVar dfs_shards("MOONCAKE_DFS_SHARD_COUNT", "1");
    ScopedEnvVar dfs_capacity("MOONCAKE_DFS_SHARD_CAPACITY", "16777216");
    ScopedEnvVar dfs_alignment("MOONCAKE_DFS_ALIGNMENT", "4096");
    ScopedEnvVar dfs_eviction("MOONCAKE_DFS_EVICTION_ENABLED", "0");
    ScopedEnvVar dfs_deferred_free("MOONCAKE_DFS_DEFERRED_FREE_SECONDS", "0");
    ScopedEnvVar dfs_single_tenant("MOONCAKE_DFS_SINGLE_TENANT", "true");

    RequirePinnedUnifiedBuffer(8ULL * 1024 * 1024 * 1024);
    if (IsSkipped()) return;
    char path[] = "/tmp/mooncake_session_dfs_XXXXXX";
    const char* created = mkdtemp(path);
    ASSERT_NE(created, nullptr);
    ssd_path_ = created;
    ScopedEnvVar dfs_root("MOONCAKE_DFS_ROOT_DIR", ssd_path_.c_str());

    ASSERT_TRUE(master_.Start(
        InProcMasterConfigBuilder().set_default_kv_lease_ttl(1000).build()));
    master_address_ = master_.master_address();
    constexpr char kClientAddress[] = "localhost:17824";
    ASSERT_EQ(
        py_client_->setup_real(kClientAddress, "P2PHANDSHAKE", 16 * 1024 * 1024,
                               16 * 1024 * 1024, "tcp", "", master_address_,
                               nullptr, "", true, ssd_path_),
        0);

    constexpr size_t kObjectSize = 4096;
    const std::string key = "session_dfs";
    std::string source(kObjectSize, '\0');
    for (size_t i = 0; i < source.size(); ++i) {
        source[i] = static_cast<char>((i * 7) % 251);
    }
    ReplicateConfig config;
    config.replica_num = 1;
    config.dfs_replica_num = 1;
    ASSERT_EQ(py_client_->put(key, source, config), 0);
    ASSERT_EQ(py_client_->batch_replica_clear({key}, kClientAddress).size(), 1);

    const auto replicas = py_client_->get_replica_desc(key);
    ASSERT_EQ(replicas.size(), 1);
    ASSERT_TRUE(replicas.front().is_dfs_replica());

    std::string first(512, '\0');
    std::string second(777, '\0');
    ASSERT_EQ(py_client_->register_buffer(first.data(), first.size()), 0);
    ASSERT_EQ(py_client_->register_buffer(second.data(), second.size()), 0);
    ASSERT_EQ(py_client_->batch_get_session_start({key}), std::vector<int>{0});

    auto results = py_client_->batch_get_into_multi_buffer_ranges(
        {key}, {{first.data(), second.data()}}, {{first.size(), second.size()}},
        {{127, 2048}});
    ASSERT_EQ(results,
              std::vector<int>{static_cast<int>(first.size() + second.size())});
    EXPECT_EQ(first, source.substr(127, first.size()));
    EXPECT_EQ(second, source.substr(2048, second.size()));

    // Closing the DFS read policy after session admission must invalidate the
    // captured DFS choice. The final range-read boundary re-queries replicas;
    // this DFS-only object therefore fails closed instead of entering DFS.
    ASSERT_EQ(py_client_->set_dfs_access_policy(false, true), 0);
    results = py_client_->batch_get_into_multi_buffer_ranges(
        {key}, {{first.data(), second.data()}}, {{first.size(), second.size()}},
        {{127, 2048}});
    EXPECT_EQ(results,
              std::vector<int>{
                  static_cast<int>(toInt(ErrorCode::INVALID_REPLICA))});

    EXPECT_EQ(py_client_->batch_get_session_end({key}), 0);
    EXPECT_EQ(py_client_->unregister_buffer(first.data()), 0);
    EXPECT_EQ(py_client_->unregister_buffer(second.data()), 0);
}

TEST_F(RealClientTest, SessionRangesReadDfsAndPropagateShortRead) {
    ScopedEnvVar unified_buffer("MC_STORE_DFS_UNIFIED_BUFFER_SIZE_BYTES", "8589934592");
    ScopedEnvVar enable_dfs("MOONCAKE_ENABLE_DFS", "1");
    ScopedEnvVar storage_backend("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR",
                                 "distributed_storage_backend");
    ScopedEnvVar local_buffer("MOONCAKE_OFFLOAD_LOCAL_BUFFER_SIZE_BYTES",
                              "16777216");
    ScopedEnvVar dfs_adapter("MOONCAKE_DFS_FS_ADAPTER", "posix");
    ScopedEnvVar dfs_allocator("MOONCAKE_DFS_ALLOCATOR_TYPE", "bucket");
    ScopedEnvVar dfs_shards("MOONCAKE_DFS_SHARD_COUNT", "1");
    ScopedEnvVar dfs_capacity("MOONCAKE_DFS_SHARD_CAPACITY", "16777216");
    ScopedEnvVar dfs_alignment("MOONCAKE_DFS_ALIGNMENT", "4096");
    ScopedEnvVar dfs_eviction("MOONCAKE_DFS_EVICTION_ENABLED", "0");
    ScopedEnvVar dfs_deferred_free("MOONCAKE_DFS_DEFERRED_FREE_SECONDS", "0");
    ScopedEnvVar dfs_single_tenant("MOONCAKE_DFS_SINGLE_TENANT", "true");

    RequirePinnedUnifiedBuffer(8ULL * 1024 * 1024 * 1024);
    if (IsSkipped()) return;
    char path[] = "/tmp/mooncake_session_dfs_XXXXXX";
    const char* created = mkdtemp(path);
    ASSERT_NE(created, nullptr);
    ssd_path_ = created;
    ScopedEnvVar dfs_root("MOONCAKE_DFS_ROOT_DIR", ssd_path_.c_str());

    ASSERT_TRUE(master_.Start(
        InProcMasterConfigBuilder().set_default_kv_lease_ttl(1000).build()));
    master_address_ = master_.master_address();
    constexpr char kClientAddress[] = "localhost:17824";
    ASSERT_EQ(
        py_client_->setup_real(kClientAddress, "P2PHANDSHAKE", 16 * 1024 * 1024,
                               16 * 1024 * 1024, "tcp", "", master_address_,
                               nullptr, "", true, ssd_path_),
        0);

    constexpr size_t kObjectSize = 4096;
    const std::string key = "session_dfs";
    std::string source(kObjectSize, '\0');
    for (size_t i = 0; i < source.size(); ++i) {
        source[i] = static_cast<char>((i * 7) % 251);
    }
    ReplicateConfig config;
    config.replica_num = 1;
    config.dfs_replica_num = 1;
    ASSERT_EQ(py_client_->put(key, source, config), 0);
    ASSERT_EQ(py_client_->batch_replica_clear({key}, kClientAddress).size(), 1);

    const auto replicas = py_client_->get_replica_desc(key);
    ASSERT_EQ(replicas.size(), 1);
    ASSERT_TRUE(replicas.front().is_dfs_replica());
    const auto dfs_descriptor = replicas.front().get_dfs_descriptor();

    std::string first(512, '\0');
    std::string second(777, '\0');
    ASSERT_EQ(py_client_->register_buffer(first.data(), first.size()), 0);
    ASSERT_EQ(py_client_->register_buffer(second.data(), second.size()), 0);
    ASSERT_EQ(py_client_->batch_get_session_start({key}), std::vector<int>{0});

    auto results = py_client_->batch_get_into_multi_buffer_ranges(
        {key}, {{first.data(), second.data()}}, {{first.size(), second.size()}},
        {{127, 2048}});
    ASSERT_EQ(results,
              std::vector<int>{static_cast<int>(first.size() + second.size())});
    EXPECT_EQ(first, source.substr(127, first.size()));
    EXPECT_EQ(second, source.substr(2048, second.size()));

    const std::string shard_path =
        ssd_path_ + "/dfs_shard_" +
        ShardAllocator::FormatShardIdx(dfs_descriptor.shard_idx, 0) + ".data";
    std::filesystem::resize_file(shard_path,
                                 dfs_descriptor.offset + kObjectSize / 2);
    results = py_client_->batch_get_into_multi_buffer_ranges(
        {key}, {{first.data()}}, {{first.size()}}, {{0}});
    ASSERT_EQ(results.size(), 1);
    EXPECT_EQ(results[0], static_cast<int>(toInt(ErrorCode::FILE_READ_FAIL)));

    EXPECT_EQ(py_client_->batch_get_session_end({key}), 0);
    EXPECT_EQ(py_client_->unregister_buffer(first.data()), 0);
    EXPECT_EQ(py_client_->unregister_buffer(second.data()), 0);
}

// DFS-only objects for the waiting-queue prefetch tests. The variables stay
// set so cached reads use the unified DFS buffer.
struct DfsPrefetchTestEnv {
    ScopedEnvVar local_memcpy{"MC_STORE_MEMCPY", "1"};
    ScopedEnvVar read_chunk{"MC_STORE_DFS_READ_CHUNK_SIZE_BYTES", "4096"};
    ScopedEnvVar write_chunk{"MC_STORE_DFS_WRITE_CHUNK_SIZE_BYTES", "4096"};
    ScopedEnvVar use_uring{"MOONCAKE_OFFLOAD_USE_URING", "0"};
    ScopedEnvVar legacy_use_uring{"MOONCAKE_USE_URING", "0"};
    ScopedEnvVar enable_dfs{"MOONCAKE_ENABLE_DFS", "1"};
    ScopedEnvVar storage_backend{"MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR",
                                 "distributed_storage_backend"};
    ScopedEnvVar local_buffer{"MOONCAKE_OFFLOAD_LOCAL_BUFFER_SIZE_BYTES",
                              "16777216"};
    ScopedEnvVar dfs_adapter{"MOONCAKE_DFS_FS_ADAPTER", "posix"};
    ScopedEnvVar dfs_allocator{"MOONCAKE_DFS_ALLOCATOR_TYPE", "bucket"};
    ScopedEnvVar dfs_shards{"MOONCAKE_DFS_SHARD_COUNT", "1"};
    ScopedEnvVar dfs_capacity{"MOONCAKE_DFS_SHARD_CAPACITY", "16777216"};
    ScopedEnvVar dfs_alignment{"MOONCAKE_DFS_ALIGNMENT", "4096"};
    ScopedEnvVar dfs_eviction{"MOONCAKE_DFS_EVICTION_ENABLED", "0"};
    ScopedEnvVar dfs_deferred_free{"MOONCAKE_DFS_DEFERRED_FREE_SECONDS", "0"};
    ScopedEnvVar dfs_single_tenant{"MOONCAKE_DFS_SINGLE_TENANT", "true"};
};

constexpr size_t kDfsPrefetchObjectSize = 4096;

// Read merging defaults to off and only an explicit enabled value turns it on.
// A loaded provider alone does not collapse calls, so the call-count contracts
// below must key off this flag rather than off DfeProvider::available().
bool DfsReadMergingConfigured() {
    const char* raw = std::getenv("MOONCAKE_DFS_BATCH_READ_MERGE_ENABLED");
    if (raw == nullptr) return false;
    const auto parsed = TryParseBool(raw);
    return parsed.has_value() && *parsed;
}

std::string DfsPrefetchSource(size_t seed) {
    std::string source(kDfsPrefetchObjectSize, '\0');
    for (size_t i = 0; i < source.size(); ++i) {
        source[i] = static_cast<char>((i * 7 + seed * 13) % 251);
    }
    return source;
}

// Whether this machine can provide the pinned (and, on HIP, mapped) host
// memory the prefetch arena needs. Only this hardware capability may skip
// the arena success tests; an unavailable arena is otherwise a failure.
bool PinnedPrefetchMemorySupported(size_t required_bytes) {
#if defined(USE_HIP)
    // The unified buffer keeps its mapped requirement only when the extension
    // supplies mapped memory; otherwise FileStorage asks for plain pinned
    // memory (see UseMappedPinnedRestoreArena), so probe the same way.
    const bool kMappedRequired =
        ext::AheProvider::Instance().mapped_available();
#else
    constexpr bool kMappedRequired = false;
#endif
    auto probe = PinnedBufferPool::AllocatePinned(required_bytes,
                                                  kMappedRequired);
    return probe.pinned_host.addr != nullptr &&
           (!kMappedRequired || probe.device_data != nullptr);
}

class CompletionReadAdapter : public PosixFsAdapter {
   public:
    std::function<void()> after_read;
    std::optional<ErrorCode> read_error;
    tl::expected<size_t, ErrorCode> DirectReadAt(int fd, iovec* iov, int iovcnt,
                                                 int64_t offset) override {
        auto result =
            read_error ? tl::expected<size_t, ErrorCode>{tl::make_unexpected(
                             *read_error)}
                       : PosixFsAdapter::DirectReadAt(fd, iov, iovcnt, offset);
        if (after_read) after_read();
        return result;
    }
};

class RealClientDfsPrefetchTest : public RealClientTest {
   protected:
    // Starts the in-proc master and a DFS-backed client whose DFS root is a
    // fresh temporary directory, then stores DFS-only objects for keys.
    void StartDfsClientWithObjects(const char* client_address,
                                   const std::vector<std::string>& keys,
                                   bool enable_dfs_prefetch = true) {
        const char* unified_buffer =
            std::getenv("MC_STORE_DFS_UNIFIED_BUFFER_SIZE_BYTES");
        constexpr size_t kDefaultUnifiedBufferSize = 8ULL * 1024 * 1024 * 1024;
        size_t required_bytes = kDefaultUnifiedBufferSize;
        bool explicitly_disabled = unified_buffer &&
                                   std::string(unified_buffer) == "0";
        if (unified_buffer && !explicitly_disabled) {
            char* end = nullptr;
            errno = 0;
            const auto parsed = std::strtoull(unified_buffer, &end, 10);
            if (end != unified_buffer && *end == '\0' && errno == 0 &&
                parsed <= std::numeric_limits<size_t>::max()) {
                required_bytes = static_cast<size_t>(parsed);
            }
        }
        if (!explicitly_disabled &&
            !PinnedPrefetchMemorySupported(required_bytes)) {
            GTEST_SKIP() << "pinned host memory is unavailable on this machine; "
                            "set MC_STORE_DFS_UNIFIED_BUFFER_SIZE_BYTES=0 to "
                            "disable the unified DFS buffer";
        }
        char path[] = "/tmp/mooncake_dfs_prefetch_XXXXXX";
        const char* created = mkdtemp(path);
        ASSERT_NE(created, nullptr);
        ssd_path_ = created;
        dfs_root_.emplace("MOONCAKE_DFS_ROOT_DIR", ssd_path_.c_str());
        dfs_allowed_fs_types_.emplace("MOONCAKE_DFS_ALLOWED_FS_TYPES",
                                      ReadDfsFilesystemType(ssd_path_).c_str());

        ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder()
                                      .set_default_kv_lease_ttl(1000)
                                      .build()));
        master_address_ = master_.master_address();
        ASSERT_EQ(py_client_->setup_real(client_address, "P2PHANDSHAKE",
                                         16 * 1024 * 1024, 16 * 1024 * 1024,
                                         "tcp", "", master_address_, nullptr,
                                         "", true, ssd_path_, "default", false,
                                         DEFAULT_CLIENT_HTTP_PORT,
                                         enable_dfs_prefetch),
                  0);

        ReplicateConfig config;
        config.replica_num = 1;
        config.dfs_replica_num = 1;
        std::chrono::steady_clock::time_point read_lease_deadline{};
        for (size_t i = 0; i < keys.size(); ++i) {
            sources_.push_back(DfsPrefetchSource(i + 1));
            ASSERT_EQ(py_client_->put(keys[i], sources_[i], config), 0);
            const auto deadline =
                std::chrono::steady_clock::now() + std::chrono::seconds(5);
            bool complete = false;
            do {
                const auto query = py_client_->client_->Query(keys[i]);
                if (query)
                    read_lease_deadline = std::chrono::steady_clock::now() +
                                          std::chrono::seconds(1);
                complete =
                    query &&
                    std::any_of(query->replicas.begin(), query->replicas.end(),
                                [](const auto& replica) {
                                    return replica.is_dfs_replica() &&
                                           replica.status ==
                                               ReplicaStatus::COMPLETE;
                                });
                if (!complete)
                    std::this_thread::sleep_for(std::chrono::milliseconds(10));
            } while (!complete && std::chrono::steady_clock::now() < deadline);
            ASSERT_TRUE(complete);
        }
        // Polling async BUCKET publication grants a read lease; clear after it.
        std::this_thread::sleep_until(read_lease_deadline +
                                      std::chrono::milliseconds(1));
        ASSERT_EQ(py_client_->batch_replica_clear(keys, client_address).size(),
                  keys.size());
        for (const auto& key : keys) {
            const auto replicas = py_client_->get_replica_desc(key);
            ASSERT_EQ(replicas.size(), 1);
            ASSERT_TRUE(replicas.front().is_dfs_replica());
        }
    }

    // Requires a usable prefetch arena on machines that support pinned
    // memory; skips only when the hardware capability is missing.
    void RequirePrefetchArena() {
        if (!PinnedPrefetchMemorySupported(4096)) {
            GTEST_SKIP() << "pinned host memory is unavailable on this machine";
        }
        ASSERT_TRUE(py_client_->dfs_prefetch_arena_available())
            << py_client_->dfs_prefetch_arena_status();
        EXPECT_EQ(py_client_->dfs_prefetch_arena_status(), "ready");
    }

    // Admission tests must not depend on private-only policy environment knobs.
    void SetPrefetchLimit(size_t bytes) {
        auto tracker = py_client_->file_storage_->UnifiedBufferUsageTracker();
        ASSERT_NE(tracker, nullptr);
        const auto current = tracker->AdmissionLimits();
        const auto configured = tracker->ConfigureAdmission(
            current.read_min_protection_bytes,
            current.write_min_protection_bytes, bytes);
        ASSERT_EQ(configured.prefetch_limit_bytes, bytes);
    }

    // Reads [offset, offset + size) of key into a registered host buffer.
    // With cache_only, the general staging allocator is removed for the
    // read, so success proves the bytes came from the prefetch arena.
    void ExpectRead(const std::string& key, size_t source_index, size_t offset,
                    bool cache_only) {
        std::string destination(1024, '\0');
        ASSERT_EQ(
            py_client_->register_buffer(destination.data(), destination.size()),
            0);
        std::shared_ptr<ClientBufferAllocator> fallback_allocator;
        std::optional<BufferHandle> unified_fallback_block;
        if (cache_only) {
            fallback_allocator =
                std::move(py_client_->client_buffer_allocator_);
            if (py_client_->file_storage_) {
                const auto report =
                    py_client_->file_storage_->UnifiedBufferReport();
                if (report.largestFreeRegion > 0) {
                    unified_fallback_block =
                        py_client_->file_storage_->AllocatePinnedStagingBuffer(
                            report.largestFreeRegion, 1);
                }
            }
        }
        auto results = py_client_->batch_get_into_multi_buffer_ranges(
            {key}, {{destination.data()}}, {{destination.size()}}, {{offset}});
        if (cache_only) {
            py_client_->client_buffer_allocator_ =
                std::move(fallback_allocator);
        }
        EXPECT_EQ(results,
                  std::vector<int>{static_cast<int>(destination.size())});
        EXPECT_EQ(destination,
                  sources_[source_index].substr(offset, destination.size()));
        EXPECT_EQ(py_client_->unregister_buffer(destination.data()), 0);
    }

    static int NoAvailableHandle() {
        return static_cast<int>(toInt(ErrorCode::NO_AVAILABLE_HANDLE));
    }

    void InstallBucketReadHook(std::function<void()> hook,
                               uint64_t read_timeout_ms = 10000,
                               std::optional<ErrorCode> read_error = {}) {
        FileStorageConfig file_config;
        file_config.storage_backend_type = StorageBackendType::kDistributed;
        file_config.storage_filepath = ssd_path_;
        DistributedStorageConfig config;
        config.fsdir = ssd_path_;
        config.allocator_type = DfsAllocatorType::BUCKET;
        config.fs_adapter_type = "posix";
        config.batch_get_timeout_ms = read_timeout_ms;
        config.batch_timeout_fixed_ms = 0;
        auto adapter = std::make_unique<CompletionReadAdapter>();
        adapter->after_read = std::move(hook);
        adapter->read_error = read_error;
        auto backend = std::make_shared<DistributedStorageBackend>(
            file_config, config, std::move(adapter),
            py_client_->client_->GetDfsRootIdentity());
        ASSERT_TRUE(backend->Init());
        py_client_->client_->SetDfsStorageBackend(std::move(backend));
    }

    void SetSessionDeadline(const std::string& key,
                            std::chrono::steady_clock::time_point deadline) {
        std::lock_guard<std::mutex> lock(py_client_->session_mutex_);
        const auto snapshot = py_client_->get_sessions_.at(key);
        const auto& query_result = snapshot;
        py_client_->get_sessions_.erase(key);
        py_client_->get_sessions_.emplace(
            key,
            QueryResult(std::vector(snapshot.replicas), deadline,
                        snapshot.object_checksum, snapshot.resolved_tenant_id));
    }

    void ExpectArenaReleased() {
        // Timed DFS workers can briefly retain an owner after signaling
        // success.
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(1);
        const auto capacity =
            py_client_->file_storage_->UnifiedBufferCapacity();
        while (py_client_->file_storage_->UnifiedBufferReport()
                       .totalFreeSpace != capacity &&
               std::chrono::steady_clock::now() < deadline) {
            std::this_thread::yield();
        }
        EXPECT_EQ(py_client_->file_storage_->UnifiedBufferReport()
                      .totalFreeSpace,
                  capacity);
    }

    std::optional<ScopedEnvVar> dfs_root_;
    std::optional<ScopedEnvVar> dfs_allowed_fs_types_;
    std::vector<std::string> sources_;
};

// CPU tests exercise ownership and host copies; this does not simulate DMA.
class CpuPrefetchDevice : public device::AcceleratorDevice {
   public:
    bool enabled = false;
    device::AcceleratorVendor Vendor() const override {
        return device::AcceleratorVendor::kSunrise;
    }
    bool Available(bool = false) const override { return enabled; }
    device::PointerInfo QueryPointer(const void*) const override {
        return {device::MemoryKind::kHost, -1};
    }
    int32_t CurrentDeviceId() const override { return -1; }
    void SetContext(int32_t) const override {}
    bool Copy(void* dst, const void* src, size_t size,
              device::CopyDirection) const override {
        std::memcpy(dst, src, size);
        return true;
    }
    PinnedHostBuffer AllocatePinnedHost(size_t size) const override {
        void* ptr = nullptr;
        if (posix_memalign(&ptr, 4096, size) != 0) return {};
        return {ptr, size, std::free};
    }
    PinnedHostBuffer AllocateMappedPinnedHost(size_t size) const override {
        auto buffer = AllocatePinnedHost(size);
        buffer.device_addr = buffer.addr;  // CPU simulation never submits DMA.
        return buffer;
    }
};
CpuPrefetchDevice cpu_prefetch_device;

class RealClientLeasePrefetchTest : public RealClientDfsPrefetchTest {
   protected:
    void SetUp() override {
        if (!PinnedPrefetchMemorySupported(4096)) {
            previous_device_ = device::GetAcceleratorRegistry().GetDevice(
                device::AcceleratorVendor::kSunrise);
            cpu_prefetch_device.enabled = true;
            device::AcceleratorDeviceRegistrar registration(
                cpu_prefetch_device);
            device::GetAcceleratorRegistry().RuntimeAccelerators(true);
            simulated_ = true;
        }
        RealClientDfsPrefetchTest::SetUp();
    }
    void TearDown() override {
        RealClientDfsPrefetchTest::TearDown();
        if (simulated_) {
            cpu_prefetch_device.enabled = false;
            if (previous_device_) {
                device::AcceleratorDeviceRegistrar registration(
                    *previous_device_);
            }
            device::GetAcceleratorRegistry().RuntimeAccelerators(true);
        }
    }
    bool simulated_ = false;
    const device::AcceleratorDevice* previous_device_ = nullptr;
};

TEST_F(RealClientLeasePrefetchTest,
       BucketPrefetchKeepsCacheAcrossLeaseDeadline) {
    DfsPrefetchTestEnv dfs_env;
    ScopedEnvVar bucket_mode("MOONCAKE_DFS_ALLOCATOR_TYPE", "bucket");
    ScopedEnvVar prefetch_arena("MC_STORE_DFS_UNIFIED_BUFFER_SIZE_BYTES",
                                "24576");
    const std::vector<std::string> keys{"prefetch_crosses_lease"};
    ASSERT_NO_FATAL_FAILURE(StartDfsClientWithObjects("localhost:17835", keys));
    ASSERT_NO_FATAL_FAILURE(RequirePrefetchArena());
    if (IsSkipped()) return;
    ASSERT_EQ(py_client_->batch_get_session_start(keys), std::vector<int>{0});
    SetSessionDeadline(keys[0], std::chrono::steady_clock::time_point::max());
    ASSERT_NO_FATAL_FAILURE(InstallBucketReadHook([this, key = keys[0]] {
        // Entry validation has already succeeded. Expire the session at the
        // read-completion boundary without relying on a scheduling window.
        SetSessionDeadline(key, std::chrono::steady_clock::now());
    }));
    EXPECT_EQ(py_client_->batch_get_session_prefetch(keys),
              std::vector<int>{0});
    ASSERT_EQ(py_client_->get_sessions_.count(keys[0]), 1u);
    EXPECT_TRUE(py_client_->get_sessions_.at(keys[0]).IsLeaseExpired());
    ASSERT_EQ(py_client_->get_session_prefetch_cache_.count(keys[0]), 1u);
    auto handle =
        py_client_->get_session_prefetch_cache_.at(keys[0]).buffer_handle;
    ASSERT_TRUE(handle && handle->ptr());
    EXPECT_EQ(
        std::memcmp(handle->ptr(), sources_[0].data(), sources_[0].size()), 0);

    // Existing range-entry expiry remains enforced; refresh first to reuse
    // bytes.
    ASSERT_EQ(py_client_->batch_get_session_refresh(keys), std::vector<int>{0});
    EXPECT_EQ(py_client_->get_session_prefetch_cache_.at(keys[0]).buffer_handle,
              handle);
    ExpectRead(keys[0], 0, 128, /*cache_only=*/true);
    handle.reset();
    EXPECT_EQ(py_client_->batch_get_session_end(keys), 0);
    EXPECT_TRUE(py_client_->get_session_prefetch_cache_.empty());
    ExpectArenaReleased();
}

TEST_F(RealClientLeasePrefetchTest,
       BucketPrefetchRejectsRetiredOrChangedSession) {
    DfsPrefetchTestEnv dfs_env;
    ScopedEnvVar bucket_mode("MOONCAKE_DFS_ALLOCATOR_TYPE", "bucket");
    ScopedEnvVar prefetch_arena("MC_STORE_DFS_UNIFIED_BUFFER_SIZE_BYTES",
                                "24576");
    const std::vector<std::string> keys{"prefetch_invalid_session"};
    ASSERT_NO_FATAL_FAILURE(StartDfsClientWithObjects("localhost:17836", keys));
    ASSERT_NO_FATAL_FAILURE(RequirePrefetchArena());
    if (IsSkipped()) return;
    for (bool retire : {true, false}) {
        SCOPED_TRACE(retire);
        ASSERT_EQ(py_client_->batch_get_session_start(keys),
                  std::vector<int>{0});
        ASSERT_NO_FATAL_FAILURE(InstallBucketReadHook([&, retire] {
            if (retire) {
                py_client_->batch_get_session_end(keys);
            } else {
                std::lock_guard<std::mutex> lock(py_client_->session_mutex_);
                const auto snapshot = py_client_->get_sessions_.at(keys[0]);
                const auto& query_result = snapshot;
                auto replicas = query_result.replicas;
                replicas[0].get_dfs_descriptor().offset += 4096;
                py_client_->get_sessions_.erase(keys[0]);
                py_client_->get_sessions_.emplace(
                    keys[0],
                    QueryResult(std::move(replicas), query_result.lease_timeout,
                                query_result.object_checksum,
                                query_result.resolved_tenant_id));
            }
        }));
        EXPECT_EQ(py_client_->batch_get_session_prefetch(keys),
                  std::vector<int>{toInt(retire ? ErrorCode::INVALID_PARAMS
                                                : ErrorCode::INVALID_REPLICA)});
        EXPECT_TRUE(py_client_->get_session_prefetch_cache_.empty());
        EXPECT_EQ(py_client_->batch_get_session_end(keys), 0);
        ExpectArenaReleased();
    }
}

TEST_F(RealClientLeasePrefetchTest,
       PrefetchEntryRejectsExpiredLeaseAndInvalidBuffer) {
    DfsPrefetchTestEnv dfs_env;
    ScopedEnvVar prefetch_arena("MC_STORE_DFS_UNIFIED_BUFFER_SIZE_BYTES",
                                "24576");
    const std::vector<std::string> keys{"prefetch_expired_entry"};
    ASSERT_NO_FATAL_FAILURE(StartDfsClientWithObjects("localhost:17837", keys));
    ASSERT_NO_FATAL_FAILURE(RequirePrefetchArena());
    if (IsSkipped()) return;
    ASSERT_EQ(py_client_->batch_get_session_start(keys), std::vector<int>{0});
    ASSERT_EQ(py_client_->batch_get_session_prefetch(keys),
              std::vector<int>{0});
    SetSessionDeadline(keys[0], std::chrono::steady_clock::now());
    EXPECT_EQ(
        py_client_->batch_get_session_prefetch(keys),
        std::vector<int>{toInt(ErrorCode::SESSION_PREFETCH_LEASE_EXPIRED)});
    EXPECT_TRUE(py_client_->get_sessions_.empty());
    EXPECT_TRUE(py_client_->get_session_prefetch_cache_.empty());
    ExpectArenaReleased();

    ASSERT_EQ(py_client_->batch_get_session_start(keys), std::vector<int>{0});
    auto invalid = py_client_->AllocatePrefetchArenaRegion(1024, 4096);
    ASSERT_TRUE(invalid);
    py_client_->get_session_prefetch_cache_.emplace(
        keys[0], PrefetchedSessionBuffer{std::move(invalid), 4096});
    EXPECT_EQ(py_client_->batch_get_session_prefetch(keys),
              std::vector<int>{NoAvailableHandle()});
    EXPECT_TRUE(py_client_->get_session_prefetch_cache_.empty());
    EXPECT_EQ(py_client_->batch_get_session_end(keys), 0);
}

TEST_F(RealClientDfsPrefetchTest, DfsBatchGetIntoPreservesDuplicateTargets) {
    DfsPrefetchTestEnv dfs_env;
    ScopedEnvVar bucket_mode("MOONCAKE_DFS_ALLOCATOR_TYPE", "bucket");
    ScopedEnvVar prefetch_arena("MC_STORE_DFS_UNIFIED_BUFFER_SIZE_BYTES", "0");
    const std::vector<std::string> keys{"dfs_into_duplicates"};
    ASSERT_NO_FATAL_FAILURE(StartDfsClientWithObjects("localhost:17838", keys));
    std::vector<std::string> outputs(2, std::string(sources_[0].size(), '?'));
    for (auto& output : outputs) {
        ASSERT_EQ(py_client_->register_buffer(output.data(), output.size()), 0);
    }
    const auto results = py_client_->batch_get_into(
        {keys[0], keys[0]}, {outputs[0].data(), outputs[1].data()},
        {outputs[0].size(), outputs[1].size()});
    EXPECT_EQ(results, std::vector<int64_t>(2, sources_[0].size()));
    EXPECT_EQ(outputs[0], sources_[0]);
    EXPECT_EQ(outputs[1], sources_[0]);
    for (auto& output : outputs) {
        EXPECT_EQ(py_client_->unregister_buffer(output.data()), 0);
    }
}

TEST_F(RealClientDfsPrefetchTest, DfsSessionRangesPreserveDuplicateRequests) {
    DfsPrefetchTestEnv dfs_env;
    ScopedEnvVar bucket_mode("MOONCAKE_DFS_ALLOCATOR_TYPE", "bucket");
    ScopedEnvVar prefetch_arena("MC_STORE_DFS_UNIFIED_BUFFER_SIZE_BYTES", "0");
    const std::vector<std::string> keys{"dfs_range_duplicates"};
    ASSERT_NO_FATAL_FAILURE(StartDfsClientWithObjects("localhost:17839", keys));
    ASSERT_EQ(py_client_->batch_get_session_start(keys), std::vector<int>{0});
    SetSessionDeadline(keys[0], std::chrono::steady_clock::time_point::max());
    std::vector<std::string> outputs{std::string(512, '?'),
                                     std::string(333, '?'),
                                     std::string(777, '?')};
    for (auto& output : outputs) {
        ASSERT_EQ(py_client_->register_buffer(output.data(), output.size()), 0);
    }
    // The invalid middle operation must not shift the two valid requests.
    const auto results = py_client_->batch_get_into_multi_buffer_ranges(
        {keys[0], keys[0], keys[0]},
        {{outputs[0].data()}, {outputs[1].data()}, {outputs[2].data()}},
        {{outputs[0].size()}, {outputs[1].size()}, {outputs[2].size()}},
        {{127}, {sources_[0].size()}, {2048}});
    EXPECT_EQ(results,
              (std::vector<int>{512, toInt(ErrorCode::INVALID_PARAMS), 777}));
    EXPECT_EQ(outputs[0], sources_[0].substr(127, 512));
    EXPECT_EQ(outputs[1], std::string(333, '?'));
    EXPECT_EQ(outputs[2], sources_[0].substr(2048, 777));
    EXPECT_EQ(py_client_->batch_get_session_end(keys), 0);
    for (auto& output : outputs) {
        EXPECT_EQ(py_client_->unregister_buffer(output.data()), 0);
    }
}

TEST_F(RealClientDfsPrefetchTest, DuplicateDfsTimeoutKeepsTemporaryBuffersAlive) {
    DfsPrefetchTestEnv dfs_env;
    ScopedEnvVar bucket_mode("MOONCAKE_DFS_ALLOCATOR_TYPE", "bucket");
    ScopedEnvVar prefetch_arena("MC_STORE_DFS_UNIFIED_BUFFER_SIZE_BYTES", "0");
    ScopedEnvVar timeout("MOONCAKE_DFS_BATCH_GET_TIMEOUT_MS", "100");
    ScopedEnvVar fixed_timeout("MOONCAKE_DFS_BATCH_TIMEOUT_FIXED_MS", "0");
    const std::vector<std::string> keys{"dfs_duplicate_timeout"};
    ASSERT_NO_FATAL_FAILURE(StartDfsClientWithObjects("localhost:17840", keys));
    // Ordinary reads, duplicate ranges in one chunk, then one range per chunk.
    for (int chunk_size : {0, 8192, 4096}) {
        SCOPED_TRACE(chunk_size);
        const auto chunk_bytes =
            std::to_string(chunk_size == 0 ? 8192 : chunk_size);
        py_client_->SetDfsReadChunkSize(
            static_cast<size_t>(std::stoull(chunk_bytes)));
        std::vector<std::string> outputs(2, std::string(sources_[0].size(), '?'));
        for (auto& output : outputs) {
            ASSERT_EQ(py_client_->register_buffer(output.data(), output.size()),
                      0);
        }
        // A destroyed promise also wakes wait(), so a fatal assertion cannot
        // strand the worker and deadlock fixture teardown.
        std::promise<void> release;
        auto released = release.get_future().share();
        auto reads = std::make_shared<std::atomic<size_t>>(0);
        ASSERT_NO_FATAL_FAILURE(InstallBucketReadHook(
            [released, reads] {
                ++*reads;
                released.wait();
            },
            100));
        const auto free_before =
            py_client_->client_buffer_allocator_->storageReport().totalFreeSpace;
        std::vector<int64_t> results;
        if (chunk_size != 0) {
            ASSERT_EQ(py_client_->batch_get_session_start(keys),
                      std::vector<int>{0});
            SetSessionDeadline(keys[0],
                               std::chrono::steady_clock::time_point::max());
            auto range_results = py_client_->batch_get_into_multi_buffer_ranges(
                {keys[0], keys[0]}, {{outputs[0].data()}, {outputs[1].data()}},
                {{outputs[0].size()}, {outputs[1].size()}}, {{0}, {0}});
            results.assign(range_results.begin(), range_results.end());
        } else {
            results = py_client_->batch_get_into(
                {keys[0], keys[0]}, {outputs[0].data(), outputs[1].data()},
                {outputs[0].size(), outputs[1].size()});
        }
        EXPECT_EQ(results, std::vector<int64_t>(
                               2, toInt(ErrorCode::DFS_BATCH_GET_TIMEOUT)));
        EXPECT_GE(reads->load(), 1u);
        const size_t live_objects = chunk_size == 8192 ? 2 : 1;
        EXPECT_LE(py_client_->client_buffer_allocator_->storageReport()
                      .totalFreeSpace,
                  free_before - live_objects * sources_[0].size());
        release.set_value();
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (py_client_->client_buffer_allocator_->storageReport()
                       .totalFreeSpace != free_before &&
               std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        EXPECT_EQ(py_client_->client_buffer_allocator_->storageReport()
                      .totalFreeSpace,
                  free_before);
        if (chunk_size == 4096) {
            // A timeout in the first chunk must skip the remaining chunk.
            EXPECT_EQ(reads->load(), 1u);
        }
        EXPECT_EQ(py_client_->batch_get_session_end(keys), 0);
        for (auto& output : outputs) {
            EXPECT_EQ(output, std::string(sources_[0].size(), '?'));
            EXPECT_EQ(py_client_->unregister_buffer(output.data()), 0);
        }
    }
}

TEST_F(RealClientDfsPrefetchTest, FailsWithoutArenaAndOrdinaryReadWorks) {
    DfsPrefetchTestEnv dfs_env;
    ScopedEnvVar prefetch_arena("MC_STORE_DFS_UNIFIED_BUFFER_SIZE_BYTES", "0");
    const std::vector<std::string> keys = {"dfs_prefetch_no_arena"};
    ASSERT_NO_FATAL_FAILURE(StartDfsClientWithObjects("localhost:17826", keys));
    if (IsSkipped()) return;

    EXPECT_FALSE(py_client_->dfs_prefetch_arena_available());
    EXPECT_EQ(py_client_->dfs_prefetch_arena_status(),
              "unavailable: unified DFS buffer is not initialized");
    ASSERT_EQ(py_client_->batch_get_session_start(keys), std::vector<int>{0});

    // No dedicated arena: the prefetch fails instead of allocating pinned
    // memory at runtime or borrowing the restore arena.
    EXPECT_EQ(py_client_->batch_get_session_prefetch(keys),
              std::vector<int>{NoAvailableHandle()});
    ExpectRead(keys[0], 0, 512, /*cache_only=*/false);
    EXPECT_EQ(py_client_->batch_get_session_end(keys), 0);
}

TEST_F(RealClientDfsPrefetchTest, DisabledPrefetchKeepsOrdinaryReadWorking) {
    DfsPrefetchTestEnv dfs_env;
    ScopedEnvVar prefetch_arena("MC_STORE_DFS_UNIFIED_BUFFER_SIZE_BYTES",
                                "24576");
    const std::vector<std::string> keys = {"dfs_prefetch_disabled_read"};
    ASSERT_NO_FATAL_FAILURE(StartDfsClientWithObjects(
        "localhost:17830", keys, /*enable_dfs_prefetch=*/false));
    if (IsSkipped()) return;

    EXPECT_FALSE(py_client_->dfs_prefetch_arena_available());
    EXPECT_EQ(py_client_->dfs_prefetch_arena_status(), "disabled");
    ASSERT_EQ(py_client_->batch_get_session_start(keys), std::vector<int>{0});
    EXPECT_EQ(py_client_->batch_get_session_prefetch(keys),
              std::vector<int>{NoAvailableHandle()});

    ExpectRead(keys[0], 0, 512, /*cache_only=*/false);

    // Keep the ordinary allocator available: an exhausted unified buffer must
    // reject the read instead of silently borrowing from that allocator.
    const auto report = py_client_->file_storage_->UnifiedBufferReport();
    auto occupied = py_client_->file_storage_->AllocatePinnedStagingBuffer(
        report.largestFreeRegion, 1);
    ASSERT_TRUE(occupied.has_value());
    std::string destination(1024, '?');
    ASSERT_EQ(
        py_client_->register_buffer(destination.data(), destination.size()), 0);
    const auto exhausted = py_client_->batch_get_into_multi_buffer_ranges(
        {keys[0]}, {{destination.data()}}, {{destination.size()}}, {{512}});
    EXPECT_EQ(exhausted, std::vector<int>{NoAvailableHandle()});
    EXPECT_EQ(destination, std::string(destination.size(), '?'));
    EXPECT_EQ(py_client_->unregister_buffer(destination.data()), 0);
    occupied.reset();
    ExpectRead(keys[0], 0, 512, /*cache_only=*/false);

    EXPECT_EQ(py_client_->batch_get_session_end(keys), 0);
}

TEST_F(RealClientDfsPrefetchTest, StartupDisableKeepsUnifiedArenaForOtherUsers) {
    DfsPrefetchTestEnv dfs_env;
    ScopedEnvVar prefetch_arena("MC_STORE_DFS_UNIFIED_BUFFER_SIZE_BYTES",
                                "24576");
    const std::vector<std::string> keys = {"dfs_prefetch_startup_disable"};
    ASSERT_NO_FATAL_FAILURE(StartDfsClientWithObjects("localhost:17831", keys));
    ASSERT_NO_FATAL_FAILURE(RequirePrefetchArena());
    if (IsSkipped()) return;

    ASSERT_NE(py_client_->file_storage_, nullptr);
    const size_t capacity =
        py_client_->file_storage_->UnifiedBufferCapacity();
    ASSERT_EQ(capacity, 24576);
    EXPECT_EQ(
        py_client_->file_storage_->UnifiedBufferReport().totalFreeSpace,
        capacity);

    auto borrowed = py_client_->file_storage_->AllocatePinnedPrefetchBuffer(
        512, 64);
    ASSERT_TRUE(borrowed.has_value());
    EXPECT_TRUE(py_client_->disable_dfs_prefetch());
    EXPECT_FALSE(py_client_->dfs_prefetch_arena_available());
    EXPECT_EQ(py_client_->dfs_prefetch_arena_status(), "disabled");
    EXPECT_EQ(py_client_->file_storage_->UnifiedBufferCapacity(), capacity);
    EXPECT_LT(py_client_->file_storage_->UnifiedBufferReport().totalFreeSpace,
              capacity);
}

TEST_F(RealClientDfsPrefetchTest, StartupDisableRefusesActiveSession) {
    DfsPrefetchTestEnv dfs_env;
    ScopedEnvVar prefetch_arena("MC_STORE_DFS_UNIFIED_BUFFER_SIZE_BYTES",
                                "24576");
    const std::vector<std::string> keys = {"dfs_prefetch_disable_active"};
    ASSERT_NO_FATAL_FAILURE(StartDfsClientWithObjects("localhost:17832", keys));
    ASSERT_NO_FATAL_FAILURE(RequirePrefetchArena());
    if (IsSkipped()) return;

    ASSERT_EQ(py_client_->batch_get_session_start(keys), std::vector<int>{0});
    EXPECT_FALSE(py_client_->disable_dfs_prefetch());
    EXPECT_TRUE(py_client_->dfs_prefetch_arena_available());
    EXPECT_EQ(py_client_->file_storage_->UnifiedBufferCapacity(), 24576);
    EXPECT_EQ(py_client_->batch_get_session_end(keys), 0);
}

TEST_F(RealClientDfsPrefetchTest,
       RestoreReadsAreChunkedAndOversizedEntryFailsIndividually) {
    DfsPrefetchTestEnv dfs_env;
    ScopedEnvVar unified_buffer("MC_STORE_DFS_UNIFIED_BUFFER_SIZE_BYTES",
                                "24576");
    ScopedEnvVar restore_chunk("MC_STORE_DFS_READ_CHUNK_SIZE_BYTES",
                               "4096");
    if (!PinnedPrefetchMemorySupported(4096)) {
        GTEST_SKIP() << "pinned host memory is unavailable on this machine";
    }

    const std::vector<std::string> keys = {
        "dfs_restore_chunk_first", "dfs_restore_chunk_oversized",
        "dfs_restore_chunk_third", "dfs_restore_chunk_fourth"};
    ASSERT_NO_FATAL_FAILURE(StartDfsClientWithObjects(
        "localhost:17834", {keys[0], keys[2], keys[3]}));
    ASSERT_TRUE(py_client_->file_storage_);
    ASSERT_TRUE(py_client_->file_storage_->HasPinnedRestoreArena());

    std::string oversized_source(2 * kDfsPrefetchObjectSize, 'x');
    for (size_t i = 0; i < oversized_source.size(); ++i) {
        oversized_source[i] = static_cast<char>((i * 11 + 9) % 251);
    }
    sources_.insert(sources_.begin() + 1, oversized_source);
    ReplicateConfig config;
    config.replica_num = 1;
    config.dfs_replica_num = 1;
    ASSERT_EQ(py_client_->put(keys[1], oversized_source, config), 0);
    ASSERT_EQ(py_client_->batch_replica_clear({keys[1]}, "localhost:17834")
                  .size(),
              1);
    const auto oversized_replicas = py_client_->get_replica_desc(keys[1]);
    ASSERT_EQ(oversized_replicas.size(), 1);
    ASSERT_TRUE(oversized_replicas.front().is_dfs_replica());

    std::vector<std::string> destinations;
    std::vector<std::vector<void *>> buffers;
    std::vector<std::vector<size_t>> sizes;
    std::vector<std::vector<size_t>> offsets;
    destinations.reserve(keys.size());
    buffers.reserve(keys.size());
    sizes.reserve(keys.size());
    offsets.reserve(keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        destinations.emplace_back(sources_[i].size(), '\0');
        ASSERT_EQ(py_client_->register_buffer(destinations.back().data(),
                                              destinations.back().size()),
                  0);
        buffers.push_back({destinations.back().data()});
        sizes.push_back({destinations.back().size()});
        offsets.push_back({0});
    }

    ASSERT_EQ(py_client_->batch_get_session_start(keys),
              std::vector<int>(keys.size(), 0));
    auto fallback_allocator = std::move(py_client_->client_buffer_allocator_);
    const auto results = py_client_->batch_get_into_multi_buffer_ranges(
        keys, buffers, sizes, offsets);
    py_client_->client_buffer_allocator_ = std::move(fallback_allocator);

    EXPECT_EQ(results,
              (std::vector<int>{static_cast<int>(kDfsPrefetchObjectSize),
                                NoAvailableHandle(),
                                static_cast<int>(kDfsPrefetchObjectSize),
                                static_cast<int>(kDfsPrefetchObjectSize)}));
    EXPECT_EQ(destinations[0], sources_[0]);
    EXPECT_EQ(destinations[2], sources_[2]);
    EXPECT_EQ(destinations[3], sources_[3]);
    EXPECT_EQ(destinations[1], std::string(oversized_source.size(), '\0'));

    EXPECT_EQ(py_client_->batch_get_session_end(keys), 0);
    for (auto &destination : destinations) {
        EXPECT_EQ(py_client_->unregister_buffer(destination.data()), 0);
    }
}

TEST_F(RealClientTest, DfsPrefetchArenaUnavailableWithoutFileStorage) {
    StartMasterAndSetupClient();
    EXPECT_FALSE(py_client_->dfs_prefetch_arena_available());
    EXPECT_EQ(py_client_->dfs_prefetch_arena_status(),
              "unavailable: no FileStorage (SSD offload disabled)");

    // Memory replicas never need DFS staging and still succeed.
    const std::string key = "dfs_prefetch_no_file_storage";
    ASSERT_EQ(py_client_->put(key, std::string(4096, 'm')), 0);
    ASSERT_EQ(py_client_->batch_get_session_start({key}), std::vector<int>{0});
    EXPECT_EQ(py_client_->batch_get_session_prefetch({key}),
              std::vector<int>{0});
    EXPECT_EQ(py_client_->batch_get_session_end({key}), 0);
}

TEST_F(RealClientDfsPrefetchTest, UsesDedicatedArenaAndFailsPerKeyWhenFull) {
    DfsPrefetchTestEnv dfs_env;
    // 32 KiB buffer, 4 KiB chunks. With the baseline admission policy two
    // aligned read chunks are held back (2 x 8 KiB = 16 KiB) and one write
    // chunk is carved out (8 KiB), leaving an 8 KiB prefetch budget. That holds
    // one staged object but not two.
    ScopedEnvVar prefetch_arena("MC_STORE_DFS_UNIFIED_BUFFER_SIZE_BYTES",
                                "32768");
    const std::vector<std::string> keys = {"dfs_prefetch_cached",
                                           "dfs_prefetch_overflow"};
    ASSERT_NO_FATAL_FAILURE(StartDfsClientWithObjects("localhost:17827", keys));
    ASSERT_NO_FATAL_FAILURE(RequirePrefetchArena());
    if (IsSkipped()) return;
    // Pin the premise of the size arithmetic above. If the admission limits
    // ever change, this fails here instead of looking like an arena bug.
    ASSERT_NE(py_client_->file_storage_, nullptr);
    ASSERT_EQ(py_client_->file_storage_->UnifiedPrefetchLimitBytes(),
              size_t{8192});
    const std::string endpoint = "198.51.100.88:45305";
    ASSERT_EQ(py_client_->client_->SetServiceEndpoint(endpoint), 0);
    ASSERT_EQ(py_client_->batch_get_session_start(keys),
              std::vector<int>(keys.size(), 0));

    ASSERT_EQ(py_client_->batch_get_session_prefetch({keys[0]}),
              std::vector<int>{0});
    // The two objects only fit one at a time if each lands on a 4 KiB boundary;
    // otherwise each would need a padded 8 KiB allocation and the first
    // prefetch below would already fail. Assert the assumption so a misaligned
    // base is reported as such.
    const auto& first_handle =
        py_client_->get_session_prefetch_cache_.at(keys[0]).buffer_handle;
    ASSERT_TRUE(first_handle && first_handle->ptr());
    ASSERT_EQ(reinterpret_cast<uintptr_t>(first_handle->ptr()) % 4096,
              uintptr_t{0});
    EXPECT_EQ(first_handle->allocation_size(), size_t{4096});
    // keys[0] is served from the prefetch cache; keys[1] needs a new region
    // and fails on its own because the arena is full.
    EXPECT_EQ(py_client_->batch_get_session_prefetch(keys),
              (std::vector<int>{0, NoAvailableHandle()}));

    ExpectRead(keys[0], 0, 100, /*cache_only=*/true);
    // The ordinary read path is unaffected by the full prefetch arena.
    ExpectRead(keys[1], 1, 300, /*cache_only=*/false);

    EXPECT_EQ(py_client_->batch_get_session_end(keys), 0);
    // Ending the session returns the region: a new prefetch fits again.
    ASSERT_EQ(py_client_->batch_get_session_start({keys[1]}),
              std::vector<int>{0});
    EXPECT_EQ(py_client_->batch_get_session_prefetch({keys[1]}),
              std::vector<int>{0});
    EXPECT_EQ(py_client_->batch_get_session_end({keys[1]}), 0);

    // Flush the real range-read observations, including consumption of a
    // prefetched buffer, through the client -> master reporting path.
    ASSERT_EQ(py_client_->tearDownAll(), 0);
    py_client_.reset();
    const auto metrics = MasterMetricManager::instance().serialize_metrics();
    const std::string label = "{service_endpoint=\"" + endpoint + "\",mode=\"";
    EXPECT_NE(metrics.find("mooncake_master_service_l4_read_operations_total" +
                           label + "prefetch\",result=\"success\"} 2\n"),
              std::string::npos);
    EXPECT_NE(metrics.find("mooncake_master_service_l4_read_operations_total" +
                           label + "on_demand\",result=\"success\"} 1\n"),
              std::string::npos);
    EXPECT_NE(metrics.find("mooncake_master_service_l4_restore_bytes_total" +
                           label + "prefetched\"} 1024\n"),
              std::string::npos);
    EXPECT_NE(metrics.find("mooncake_master_service_l4_restore_bytes_total" +
                           label + "on_demand\"} 1024\n"),
              std::string::npos);
}

TEST_F(RealClientDfsPrefetchTest, SharedRootRegionIsReleasedAfterLastKey) {
    DfsPrefetchTestEnv dfs_env;
    // Room for exactly the two objects read by one prefetch call. The budget
    // is what is left after the read and write protections (four read chunks
    // and one write chunk by default), so the buffer has to be 48 KiB to leave
    // 16 KiB of prefetch.
    ScopedEnvVar prefetch_arena("MC_STORE_DFS_UNIFIED_BUFFER_SIZE_BYTES",
                                "49152");
    const std::vector<std::string> keys = {
        "dfs_prefetch_root_a", "dfs_prefetch_root_b", "dfs_prefetch_root_c"};
    ASSERT_NO_FATAL_FAILURE(StartDfsClientWithObjects("localhost:17828", keys));
    ASSERT_NO_FATAL_FAILURE(RequirePrefetchArena());
    if (IsSkipped()) return;
    ASSERT_EQ(py_client_->batch_get_session_start(keys),
              std::vector<int>(keys.size(), 0));

    // keys[0] and keys[1] share one root region that fills the arena.
    ASSERT_EQ(py_client_->batch_get_session_prefetch({keys[0], keys[1]}),
              (std::vector<int>{0, 0}));
    EXPECT_EQ(py_client_->batch_get_session_prefetch({keys[2]}),
              std::vector<int>{NoAvailableHandle()});

    // Ending the first key's session keeps the root alive for keys[1].
    ASSERT_EQ(py_client_->batch_get_session_end({keys[0]}), 0);
    EXPECT_EQ(py_client_->batch_get_session_prefetch({keys[2]}),
              std::vector<int>{NoAvailableHandle()});
    ExpectRead(keys[1], 1, 2048, /*cache_only=*/true);

    // The last view returns the whole region to the arena.
    ASSERT_EQ(py_client_->batch_get_session_end({keys[1]}), 0);
    EXPECT_EQ(py_client_->batch_get_session_prefetch({keys[2]}),
              std::vector<int>{0});
    ExpectRead(keys[2], 2, 0, /*cache_only=*/true);
    EXPECT_EQ(py_client_->batch_get_session_end({keys[2]}), 0);
}

TEST_F(RealClientLeasePrefetchTest, BatchPrefetchReleasesEachRequestArena) {
    DfsPrefetchTestEnv dfs_env;
    ScopedEnvVar bucket_mode("MOONCAKE_DFS_ALLOCATOR_TYPE", "bucket");
    ScopedEnvVar prefetch_arena("MC_STORE_DFS_UNIFIED_BUFFER_SIZE_BYTES",
                                "131072");
    const std::vector<std::string> keys{"batch_release_a", "batch_release_b"};
    ASSERT_NO_FATAL_FAILURE(StartDfsClientWithObjects("localhost:17991", keys));
    ASSERT_NO_FATAL_FAILURE(RequirePrefetchArena());
    if (IsSkipped()) return;
    ASSERT_EQ(py_client_->batch_get_session_start(keys),
              std::vector<int>(2, 0));
    ASSERT_EQ(
        py_client_->batch_get_session_prefetch_batch({{keys[0]}, {keys[1]}}),
        (std::vector<std::vector<int>>{{0}, {0}}));
    const auto before =
        py_client_->file_storage_->UnifiedBufferReport().totalFreeSpace;
    ASSERT_EQ(py_client_->batch_get_session_end({keys[0]}), 0);
    // The other request from the same read batch must not retain this arena.
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(1);
    while (py_client_->file_storage_->UnifiedBufferReport().totalFreeSpace <=
               before &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::yield();
    }
    EXPECT_GT(py_client_->file_storage_->UnifiedBufferReport().totalFreeSpace,
              before);
    ExpectRead(keys[1], 1, 0, /*cache_only=*/true);
    EXPECT_EQ(py_client_->batch_get_session_end({keys[1]}), 0);
    ExpectArenaReleased();
}

TEST_F(RealClientLeasePrefetchTest, BatchPrefetchMapsSharedAndMissingKeys) {
    DfsPrefetchTestEnv dfs_env;
    ScopedEnvVar prefetch_arena("MC_STORE_DFS_UNIFIED_BUFFER_SIZE_BYTES",
                                "131072");
    const std::vector<std::string> keys{"batch_map_a", "batch_map_b"};
    ASSERT_NO_FATAL_FAILURE(StartDfsClientWithObjects("localhost:17992", keys));
    ASSERT_NO_FATAL_FAILURE(RequirePrefetchArena());
    if (IsSkipped()) return;
    ASSERT_EQ(py_client_->batch_get_session_start(keys),
              std::vector<int>(2, 0));
    EXPECT_EQ(py_client_->batch_get_session_prefetch_batch(
                  {{keys[0], keys[0]}, {"no_session"}, {keys[1], keys[0]}, {}}),
              (std::vector<std::vector<int>>{
                  {0, 0}, {toInt(ErrorCode::INVALID_PARAMS)}, {0, 0}, {}}));
    ExpectRead(keys[0], 0, 0, /*cache_only=*/true);
    ExpectRead(keys[1], 1, 0, /*cache_only=*/true);
    EXPECT_EQ(py_client_->batch_get_session_end(keys), 0);
    ExpectArenaReleased();
}

TEST_F(RealClientLeasePrefetchTest, BatchPrefetchAllocationFailsPerRequest) {
    DfsPrefetchTestEnv dfs_env;
    ScopedEnvVar bucket_mode("MOONCAKE_DFS_ALLOCATOR_TYPE", "bucket");
    ScopedEnvVar prefetch_arena("MC_STORE_DFS_UNIFIED_BUFFER_SIZE_BYTES",
                                "65536");
    const std::vector<std::string> keys{"batch_full_a", "batch_full_b",
                                        "batch_full_c", "batch_ok"};
    ASSERT_NO_FATAL_FAILURE(StartDfsClientWithObjects("localhost:17993", keys));
    ASSERT_NO_FATAL_FAILURE(RequirePrefetchArena());
    if (IsSkipped()) return;
    ASSERT_NO_FATAL_FAILURE(SetPrefetchLimit(8192));
    ASSERT_EQ(py_client_->batch_get_session_start(keys),
              std::vector<int>(4, 0));
    EXPECT_EQ(
        py_client_->batch_get_session_prefetch_batch(
            {{keys[0], keys[1], keys[2]}, {keys[3]}}),
        (std::vector<std::vector<int>>{
            {NoAvailableHandle(), NoAvailableHandle(), NoAvailableHandle()},
            {0}}));
    ExpectRead(keys[3], 3, 0, /*cache_only=*/true);
    EXPECT_EQ(py_client_->batch_get_session_end(keys), 0);
    ExpectArenaReleased();
}

TEST_F(RealClientLeasePrefetchTest,
       BatchPrefetchSharedKeySurvivesPeerArenaFailure) {
    DfsPrefetchTestEnv dfs_env;
    ScopedEnvVar bucket_mode("MOONCAKE_DFS_ALLOCATOR_TYPE", "bucket");
    ScopedEnvVar prefetch_arena("MC_STORE_DFS_UNIFIED_BUFFER_SIZE_BYTES",
                                "65536");
    const std::vector<std::string> keys{"batch_shared", "batch_shared_a",
                                        "batch_shared_b"};
    ASSERT_NO_FATAL_FAILURE(StartDfsClientWithObjects("localhost:17994", keys));
    ASSERT_NO_FATAL_FAILURE(RequirePrefetchArena());
    if (IsSkipped()) return;
    ASSERT_NO_FATAL_FAILURE(SetPrefetchLimit(8192));
    ASSERT_EQ(py_client_->file_storage_->UnifiedPrefetchLimitBytes(), 8192u);

    const std::vector<std::string> oversized{keys[0], keys[1], keys[2],
                                             keys[0]};
    const std::vector<std::string> fitting{keys[0], keys[0]};
    for (bool reverse : {false, true}) {
        SCOPED_TRACE(reverse ? "fitting first" : "oversized first");
        ASSERT_EQ(py_client_->batch_get_session_start(keys),
                  std::vector<int>(keys.size(), 0));
        for (const auto& key : keys) {
            SetSessionDeadline(key,
                               std::chrono::steady_clock::time_point::max());
        }
        // Three unique 4 KiB objects exceed the 8 KiB arena budget;
        // duplicates must neither consume space nor inherit the peer failure.
        const std::vector<std::vector<std::string>> requests =
            reverse ? std::vector<std::vector<std::string>>{fitting, oversized}
                    : std::vector<std::vector<std::string>>{oversized, fitting};
        auto expected = std::vector<std::vector<int>>{
            {0, NoAvailableHandle(), NoAvailableHandle(), 0}, {0, 0}};
        if (reverse) std::reverse(expected.begin(), expected.end());
        EXPECT_EQ(py_client_->batch_get_session_prefetch_batch(requests),
                  expected);
        EXPECT_EQ(py_client_->get_sessions_.size(), keys.size());
        ASSERT_EQ(py_client_->get_session_prefetch_cache_.size(), 1u);
        ASSERT_EQ(py_client_->get_session_prefetch_cache_.count(keys[0]), 1u);
        EXPECT_EQ(py_client_->batch_get_session_end({keys[1], keys[2]}), 0);
        for (size_t offset = 0; offset < kDfsPrefetchObjectSize;
             offset += 1024) {
            ExpectRead(keys[0], 0, offset, /*cache_only=*/true);
        }
        EXPECT_EQ(py_client_->batch_get_session_end({keys[0]}), 0);
        EXPECT_TRUE(py_client_->get_session_prefetch_cache_.empty());
        ExpectArenaReleased();
    }
}

TEST_F(RealClientLeasePrefetchTest,
       BatchPrefetchSharedPrefixPrivateSuffixAllocatesCompletePeer) {
    DfsPrefetchTestEnv dfs_env;
    ScopedEnvVar bucket_mode("MOONCAKE_DFS_ALLOCATOR_TYPE", "bucket");
    ScopedEnvVar unified("MC_STORE_DFS_UNIFIED_BUFFER_SIZE_BYTES", "65536");
    ScopedEnvVar admission("MOONCAKE_DFS_BATCH_GET_MAX_INFLIGHT_BYTES",
                           "65536");
    const std::vector<std::string> keys{"batch_prefix_s", "batch_prefix_a",
                                        "batch_prefix_b", "batch_prefix_c",
                                        "batch_prefix_d"};
    ASSERT_NO_FATAL_FAILURE(StartDfsClientWithObjects("localhost:18001", keys));
    ASSERT_NO_FATAL_FAILURE(RequirePrefetchArena());
    if (IsSkipped()) return;
    ASSERT_NO_FATAL_FAILURE(SetPrefetchLimit(8192));
    ASSERT_EQ(py_client_->file_storage_->UnifiedPrefetchLimitBytes(), 8192u);

    for (bool reverse : {false, true}) {
        for (bool duplicate : {false, true}) {
            SCOPED_TRACE(reverse ? "fitting first" : "oversized first");
            SCOPED_TRACE(duplicate ? "duplicate keys" : "unique keys");
            ASSERT_EQ(py_client_->batch_get_session_start(keys),
                      std::vector<int>(keys.size(), 0));
            for (const auto& key : keys) {
                SetSessionDeadline(
                    key, std::chrono::steady_clock::time_point::max());
            }
            std::vector<std::vector<std::string>> requests{
                {keys[0], keys[1], keys[2]},
                {keys[0], keys[3]},
                {keys[0], keys[4]}};
            const int full = NoAvailableHandle();
            auto expected = std::vector<std::vector<int>>{
                {0, full, full}, {0, 0}, {0, full}};
            if (reverse) {
                std::reverse(requests.begin(), requests.end());
                expected = {{0, 0}, {0, full}, {0, full, full}};
            }
            if (duplicate) {
                for (size_t i = 0; i < requests.size(); ++i) {
                    requests[i].push_back(requests[i].front());
                    expected[i].push_back(0);
                }
            }
            // The failed 12 KiB group must not strand the shared prefix;
            // the first fitting peer needs both it and its private suffix.
            ASSERT_EQ(py_client_->batch_get_session_prefetch_batch(requests),
                      expected);
            ASSERT_EQ(py_client_->get_session_prefetch_cache_.size(), 2u);
            const size_t successful_suffix = reverse ? 4 : 3;
            const size_t failed_suffix = reverse ? 3 : 4;
            // Native sessions are keyed by unique key, not request refcounts.
            ASSERT_EQ(py_client_->batch_get_session_end(
                          {keys[1], keys[2], keys[failed_suffix]}),
                      0);
            for (size_t offset = 0; offset < kDfsPrefetchObjectSize;
                 offset += 1024) {
                ExpectRead(keys[0], 0, offset, /*cache_only=*/true);
                ExpectRead(keys[successful_suffix], successful_suffix, offset,
                           /*cache_only=*/true);
            }
            EXPECT_EQ(py_client_->batch_get_session_end(
                          {keys[0], keys[successful_suffix]}),
                      0);
            EXPECT_TRUE(py_client_->get_session_prefetch_cache_.empty());
            ExpectArenaReleased();
        }
    }
}

TEST_F(RealClientLeasePrefetchTest,
       BatchPrefetchSubmittedReadFailureDoesNotRetrySharedKeys) {
    if (ext::DfeProvider::Instance().available()) {
        GTEST_SKIP() << "Provider changes injected adapter error semantics; "
                        "covered without the provider";
    }
    DfsPrefetchTestEnv dfs_env;
    ScopedEnvVar bucket_mode("MOONCAKE_DFS_ALLOCATOR_TYPE", "bucket");
    ScopedEnvVar unified("MC_STORE_DFS_UNIFIED_BUFFER_SIZE_BYTES", "65536");
    const std::vector<std::string> keys{
        "batch_io_s", "batch_io_a", "batch_io_b", "batch_io_c", "batch_io_d"};
    ASSERT_NO_FATAL_FAILURE(StartDfsClientWithObjects("localhost:18002", keys));
    ASSERT_NO_FATAL_FAILURE(RequirePrefetchArena());
    if (IsSkipped()) return;
    ASSERT_NO_FATAL_FAILURE(SetPrefetchLimit(8192));
    for (const auto error :
         {ErrorCode::FILE_READ_FAIL, ErrorCode::NO_AVAILABLE_HANDLE}) {
        SCOPED_TRACE(toInt(error));
        ASSERT_EQ(py_client_->batch_get_session_start(keys),
                  std::vector<int>(keys.size(), 0));
        for (const auto& key : keys) {
            SetSessionDeadline(key,
                               std::chrono::steady_clock::time_point::max());
        }
        auto reads = std::make_shared<std::atomic<size_t>>(0);
        ASSERT_NO_FATAL_FAILURE(InstallBucketReadHook(
            [reads] { reads->fetch_add(1); }, 10000, error));
        const int failed = toInt(error);
        const int full = NoAvailableHandle();
        EXPECT_EQ(py_client_->batch_get_session_prefetch_batch(
                      {{keys[0], keys[1], keys[2]},
                       {keys[0], keys[3]},
                       {keys[0], keys[4]}}),
                  (std::vector<std::vector<int>>{
                      {failed, full, full}, {failed, failed}, {failed, full}}));
        // These count submitted positional reads, not BatchGet calls. Even
        // NO_AVAILABLE_HANDLE from I/O must not trigger another rescue pass.
        EXPECT_EQ(reads->load(), 2u);
        EXPECT_TRUE(py_client_->get_session_prefetch_cache_.empty());
        EXPECT_EQ(py_client_->batch_get_session_end(keys), 0);
        ExpectArenaReleased();
    }
}

TEST_F(RealClientLeasePrefetchTest,
       BatchPrefetchExpiredSharedKeyDoesNotRetryOrRead) {
    DfsPrefetchTestEnv dfs_env;
    ScopedEnvVar bucket_mode("MOONCAKE_DFS_ALLOCATOR_TYPE", "bucket");
    ScopedEnvVar unified("MC_STORE_DFS_UNIFIED_BUFFER_SIZE_BYTES", "131072");
    const std::vector<std::string> keys{"batch_expired_s", "batch_expired_a"};
    ASSERT_NO_FATAL_FAILURE(StartDfsClientWithObjects("localhost:18003", keys));
    ASSERT_NO_FATAL_FAILURE(RequirePrefetchArena());
    if (IsSkipped()) return;
    ASSERT_EQ(py_client_->batch_get_session_start(keys),
              std::vector<int>(keys.size(), 0));
    SetSessionDeadline(keys[0], std::chrono::steady_clock::now());
    SetSessionDeadline(keys[1], std::chrono::steady_clock::time_point::max());
    auto reads = std::make_shared<std::atomic<size_t>>(0);
    ASSERT_NO_FATAL_FAILURE(
        InstallBucketReadHook([reads] { reads->fetch_add(1); }));
    const int expired = toInt(ErrorCode::SESSION_PREFETCH_LEASE_EXPIRED);
    EXPECT_EQ(py_client_->batch_get_session_prefetch_batch(
                  {{keys[0], keys[1]}, {keys[0], keys[0]}, {keys[0], keys[1]}}),
              (std::vector<std::vector<int>>{
                  {expired, 0}, {expired, expired}, {expired, 0}}));
    EXPECT_EQ(reads->load(), 1u);
    EXPECT_EQ(py_client_->get_sessions_.count(keys[0]), 0u);
    EXPECT_EQ(py_client_->get_session_prefetch_cache_.count(keys[0]), 0u);
    ExpectRead(keys[1], 1, 1024, /*cache_only=*/true);
    EXPECT_EQ(reads->load(), 1u);
    EXPECT_EQ(py_client_->batch_get_session_end(keys), 0);
    ExpectArenaReleased();
}

TEST_F(RealClientLeasePrefetchTest,
       BatchPrefetchCoalescesReadsAndReusesCachedSharedKeys) {
    if (ext::DfeProvider::Instance().available() && DfsReadMergingConfigured()) {
        GTEST_SKIP() << "DFS read merging is enabled, so the merged runs "
                        "collapse the per-object call count asserted below; "
                        "run with MOONCAKE_DFS_BATCH_READ_MERGE_ENABLED=0 to "
                        "exercise the per-object contract";
    }
    DfsPrefetchTestEnv dfs_env;
    ScopedEnvVar bucket_mode("MOONCAKE_DFS_ALLOCATOR_TYPE", "bucket");
    ScopedEnvVar unified("MC_STORE_DFS_UNIFIED_BUFFER_SIZE_BYTES", "131072");
    ScopedEnvVar metrics_env("MC_STORE_CLIENT_METRIC", "1");
    const std::vector<std::string> keys{"batch_once_s", "batch_once_a",
                                        "batch_once_b"};
    ASSERT_NO_FATAL_FAILURE(StartDfsClientWithObjects("localhost:18004", keys));
    ASSERT_NO_FATAL_FAILURE(RequirePrefetchArena());
    if (IsSkipped()) return;
    ASSERT_EQ(py_client_->batch_get_session_start(keys),
              std::vector<int>(keys.size(), 0));
    for (const auto& key : keys) {
        SetSessionDeadline(key, std::chrono::steady_clock::time_point::max());
    }
    auto reads = std::make_shared<std::atomic<size_t>>(0);
    ASSERT_NO_FATAL_FAILURE(
        InstallBucketReadHook([reads] { reads->fetch_add(1); }));
    auto* metrics = py_client_->client_->GetDfsMetricPtr();
    ASSERT_NE(metrics, nullptr);
    const auto read_batches = [metrics] {
        uint64_t count = 0;
        for (const auto& bucket :
             metrics->dfs_read_latency_us.get_bucket_counts()) {
            count += bucket->value();
        }
        return count;
    };
    const auto before_batches = read_batches();
    const auto before_keys = metrics->dfs_read_ops.value();
    const auto before_bytes = metrics->dfs_read_bytes.value();
    const std::vector<std::vector<std::string>> requests{
        {keys[0], keys[1]}, {keys[0], keys[2]}, {keys[0], keys[0]}};
    const std::vector<std::vector<int>> expected{{0, 0}, {0, 0}, {0, 0}};
    ASSERT_EQ(py_client_->batch_get_session_prefetch_batch(requests), expected);
    EXPECT_EQ(reads->load(), 3u);
    // This histogram observes once per successful Client::BatchGet DFS batch;
    // positional reads above count unique objects, not batches.
    EXPECT_EQ(read_batches() - before_batches, 1u);
    EXPECT_EQ(metrics->dfs_read_ops.value() - before_keys, 3);
    EXPECT_EQ(metrics->dfs_read_bytes.value() - before_bytes,
              3 * kDfsPrefetchObjectSize);
    ASSERT_EQ(py_client_->get_session_prefetch_cache_.size(), 3u);
    const auto free_before_reuse =
        py_client_->file_storage_->UnifiedBufferReport().totalFreeSpace;
    EXPECT_EQ(py_client_->batch_get_session_prefetch_batch(requests), expected);
    for (size_t i = 0; i < keys.size(); ++i) {
        ExpectRead(keys[i], i, 2048, /*cache_only=*/true);
    }
    EXPECT_EQ(reads->load(), 3u);
    EXPECT_EQ(read_batches() - before_batches, 1u);
    EXPECT_EQ(py_client_->file_storage_->UnifiedBufferReport().totalFreeSpace,
              free_before_reuse);
    // Retain the cached shared prefix while a private suffix becomes a miss.
    ASSERT_EQ(py_client_->batch_get_session_end({keys[2]}), 0);
    ASSERT_EQ(py_client_->batch_get_session_start({keys[2]}),
              std::vector<int>{0});
    SetSessionDeadline(keys[2], std::chrono::steady_clock::time_point::max());
    EXPECT_EQ(py_client_->batch_get_session_prefetch_batch(requests), expected);
    EXPECT_EQ(reads->load(), 4u);
    EXPECT_EQ(read_batches() - before_batches, 2u);
    EXPECT_EQ(metrics->dfs_read_ops.value() - before_keys, 4);
    for (size_t i = 0; i < keys.size(); ++i) {
        ExpectRead(keys[i], i, 1024, /*cache_only=*/true);
    }
    EXPECT_EQ(py_client_->batch_get_session_end(keys), 0);
    ExpectArenaReleased();
}

TEST_F(RealClientLeasePrefetchTest,
       BatchPrefetchSharedKeySurvivesOversizedAdmissionPeer) {
    DfsPrefetchTestEnv dfs_env;
    ScopedEnvVar bucket_mode("MOONCAKE_DFS_ALLOCATOR_TYPE", "bucket");
    ScopedEnvVar unified("MC_STORE_DFS_UNIFIED_BUFFER_SIZE_BYTES", "262144");
    ScopedEnvVar admission("MOONCAKE_DFS_BATCH_GET_MAX_INFLIGHT_BYTES", "8192");
    const std::vector<std::string> keys{
        "batch_admission_shared", "batch_admission_a", "batch_admission_b"};
    ASSERT_NO_FATAL_FAILURE(StartDfsClientWithObjects("localhost:17998", keys));
    ASSERT_NO_FATAL_FAILURE(RequirePrefetchArena());
    if (IsSkipped()) return;
    const int rejected = toInt(ErrorCode::DFS_BATCH_GET_ADMISSION_TIMEOUT);
    for (bool reverse : {false, true}) {
        SCOPED_TRACE(reverse ? "fitting first" : "oversized first");
        ASSERT_EQ(py_client_->batch_get_session_start(keys),
                  std::vector<int>(keys.size(), 0));
        for (const auto& key : keys) {
            SetSessionDeadline(key,
                               std::chrono::steady_clock::time_point::max());
        }
        const std::vector<std::string> oversized{keys[0], keys[1], keys[2],
                                                 keys[0]};
        const std::vector<std::string> fitting{keys[0], keys[0]};
        const std::vector<std::vector<std::string>> requests =
            reverse ? std::vector<std::vector<std::string>>{fitting, oversized}
                    : std::vector<std::vector<std::string>>{oversized, fitting};
        const auto results =
            py_client_->batch_get_session_prefetch_batch(requests);
        const size_t small = reverse ? 0 : 1;
        EXPECT_EQ(results[small], (std::vector<int>{0, 0}));
        EXPECT_EQ(results[1 - small],
                  reverse ? std::vector<int>(4, 0)
                          : std::vector<int>({0, rejected, rejected, 0}));
        for (size_t offset : {0u, 1024u, 3072u}) {
            ExpectRead(keys[0], 0, offset, /*cache_only=*/true);
        }
        EXPECT_EQ(py_client_->batch_get_session_end(keys), 0);
        ExpectArenaReleased();
    }
}

TEST_F(RealClientLeasePrefetchTest,
       BatchPrefetchSharedKeySurvivesOversizedRescue) {
    DfsPrefetchTestEnv dfs_env;
    ScopedEnvVar bucket_mode("MOONCAKE_DFS_ALLOCATOR_TYPE", "bucket");
    ScopedEnvVar unified("MC_STORE_DFS_UNIFIED_BUFFER_SIZE_BYTES", "262144");
    ScopedEnvVar admission("MOONCAKE_DFS_BATCH_GET_MAX_INFLIGHT_BYTES", "8192");
    const std::vector<std::string> keys{"batch_rescue_shared", "batch_rescue_a",
                                        "batch_rescue_b", "batch_rescue_c"};
    ASSERT_NO_FATAL_FAILURE(StartDfsClientWithObjects("localhost:18000", keys));
    ASSERT_NO_FATAL_FAILURE(RequirePrefetchArena());
    if (IsSkipped()) return;
    const int rejected = toInt(ErrorCode::DFS_BATCH_GET_ADMISSION_TIMEOUT);
    const std::vector<std::string> middle{keys[0], keys[0], keys[1], keys[2]};
    const std::vector<std::string> fitting{keys[0], keys[0]};
    for (bool small_first : {false, true}) {
        SCOPED_TRACE(small_first ? "small rescue first"
                                 : "oversized rescue first");
        ASSERT_EQ(py_client_->batch_get_session_start(keys),
                  std::vector<int>(keys.size(), 0));
        for (const auto& key : keys) {
            SetSessionDeadline(key,
                               std::chrono::steady_clock::time_point::max());
        }
        // The middle rescue exceeds 8 KiB even after deduplication. Its
        // duplicate shared key must remain rescuable by the 4 KiB request.
        const auto results = py_client_->batch_get_session_prefetch_batch(
            small_first
                ? std::vector<std::vector<std::string>>{keys, fitting, middle}
                : std::vector<std::vector<std::string>>{keys, middle, fitting});
        const auto expected =
            small_first ? std::vector<std::vector<int>>{{0, 0, 0, rejected},
                                                        {0, 0},
                                                        {0, 0, 0, 0}}
                        : std::vector<std::vector<int>>{
                              {0, rejected, rejected, rejected},
                              {0, 0, rejected, rejected},
                              {0, 0}};
        EXPECT_EQ(results, expected);
        ExpectRead(keys[0], 0, 1024, /*cache_only=*/true);
        EXPECT_EQ(py_client_->batch_get_session_end(keys), 0);
        ExpectArenaReleased();
    }
}

TEST_F(RealClientLeasePrefetchTest,
       BatchPrefetchOversizedAdmissionPeerDoesNotReserveArena) {
    DfsPrefetchTestEnv dfs_env;
    ScopedEnvVar bucket_mode("MOONCAKE_DFS_ALLOCATOR_TYPE", "bucket");
    ScopedEnvVar unified("MC_STORE_DFS_UNIFIED_BUFFER_SIZE_BYTES", "65536");
    ScopedEnvVar admission("MOONCAKE_DFS_BATCH_GET_MAX_INFLIGHT_BYTES",
                           "16384");
    const std::vector<std::string> keys{
        "batch_reservation_0",     "batch_reservation_1",
        "batch_reservation_2",     "batch_reservation_3",
        "batch_reservation_4",     "batch_reservation_peer_0",
        "batch_reservation_peer_1"};
    ASSERT_NO_FATAL_FAILURE(StartDfsClientWithObjects("localhost:17999", keys));
    ASSERT_NO_FATAL_FAILURE(RequirePrefetchArena());
    if (IsSkipped()) return;
    ASSERT_NO_FATAL_FAILURE(SetPrefetchLimit(24576));
    ASSERT_EQ(py_client_->file_storage_->UnifiedPrefetchLimitBytes(), 24576u);
    const std::vector<std::string> oversized(keys.begin(), keys.begin() + 5);
    const std::vector<std::string> fitting(keys.begin() + 5, keys.end());
    const int rejected = toInt(ErrorCode::DFS_BATCH_GET_ADMISSION_TIMEOUT);
    for (bool reverse : {false, true}) {
        SCOPED_TRACE(reverse ? "fitting first" : "oversized first");
        ASSERT_EQ(py_client_->batch_get_session_start(keys),
                  std::vector<int>(keys.size(), 0));
        for (const auto& key : keys) {
            SetSessionDeadline(key,
                               std::chrono::steady_clock::time_point::max());
        }
        auto expected = std::vector<std::vector<int>>{
            std::vector<int>(5, rejected), std::vector<int>(2, 0)};
        if (reverse) std::reverse(expected.begin(), expected.end());
        EXPECT_EQ(py_client_->batch_get_session_prefetch_batch(
                      reverse ? std::vector<std::vector<std::string>>{fitting,
                                                                      oversized}
                              : std::vector<std::vector<std::string>>{oversized,
                                                                      fitting}),
                  expected);
        EXPECT_EQ(py_client_->get_session_prefetch_cache_.size(), 2u);
        ExpectRead(keys[5], 5, 1024, /*cache_only=*/true);
        ExpectRead(keys[6], 6, 2048, /*cache_only=*/true);
        EXPECT_EQ(py_client_->batch_get_session_end(keys), 0);
        ExpectArenaReleased();
    }
}

TEST_F(RealClientLeasePrefetchTest,
       BatchPrefetchSharedKeyRescuePreservesAdmissionFailure) {
    DfsPrefetchTestEnv dfs_env;
    ScopedEnvVar bucket_mode("MOONCAKE_DFS_ALLOCATOR_TYPE", "bucket");
    ScopedEnvVar unified("MC_STORE_DFS_UNIFIED_BUFFER_SIZE_BYTES", "65536");
    const std::vector<std::string> keys{"batch_rescue_s", "batch_rescue_a",
                                        "batch_rescue_b"};
    ASSERT_NO_FATAL_FAILURE(StartDfsClientWithObjects("localhost:17997", keys));
    ASSERT_NO_FATAL_FAILURE(RequirePrefetchArena());
    if (IsSkipped()) return;
    ASSERT_NO_FATAL_FAILURE(SetPrefetchLimit(8192));
    FileStorageConfig file_config;
    file_config.storage_backend_type = StorageBackendType::kDistributed;
    file_config.storage_filepath = ssd_path_;
    auto config = DistributedStorageConfig::FromEnvironment();
    config.fsdir = ssd_path_;
    config.batch_get_max_inflight_bytes = 2048;
    auto backend = std::make_shared<DistributedStorageBackend>(
        file_config, config, std::make_unique<PosixFsAdapter>(),
        py_client_->client_->GetDfsRootIdentity());
    ASSERT_TRUE(backend->Init());
    py_client_->client_->SetDfsStorageBackend(std::move(backend));
    ASSERT_EQ(py_client_->batch_get_session_start(keys),
              std::vector<int>(3, 0));
    for (const auto& key : keys) {
        SetSessionDeadline(key, std::chrono::steady_clock::time_point::max());
    }
    const int rejected = toInt(ErrorCode::DFS_BATCH_GET_ADMISSION_TIMEOUT);
    EXPECT_EQ(py_client_->batch_get_session_prefetch_batch(
                  {keys, {keys[0]}, {keys[0]}}),
              (std::vector<std::vector<int>>{
                  {rejected, rejected, rejected}, {rejected}, {rejected}}));
    EXPECT_TRUE(py_client_->get_session_prefetch_cache_.empty());
    EXPECT_EQ(py_client_->batch_get_session_end(keys), 0);
    ExpectArenaReleased();
}

TEST_F(RealClientLeasePrefetchTest,
       BatchPrefetchPreservesRequestsAtAndAboveAggregateAdmissionCap) {
    DfsPrefetchTestEnv dfs_env;
    ScopedEnvVar bucket_mode("MOONCAKE_DFS_ALLOCATOR_TYPE", "bucket");
    ScopedEnvVar prefetch_arena("MC_STORE_DFS_UNIFIED_BUFFER_SIZE_BYTES",
                                "262144");
    ScopedEnvVar admission("MOONCAKE_DFS_BATCH_GET_MAX_INFLIGHT_BYTES",
                           "16384");
    const std::vector<std::string> keys{"batch_cap_0", "batch_cap_1",
                                        "batch_cap_2", "batch_cap_3",
                                        "batch_cap_4", "batch_cap_5"};
    ASSERT_NO_FATAL_FAILURE(StartDfsClientWithObjects("localhost:17995", keys));
    ASSERT_NO_FATAL_FAILURE(RequirePrefetchArena());
    if (IsSkipped()) return;

    // A scalar control proves each 12 KiB request fits the 16 KiB backend cap.
    ASSERT_EQ(py_client_->batch_get_session_start(keys),
              std::vector<int>(keys.size(), 0));
    for (const auto& key : keys) {
        SetSessionDeadline(key, std::chrono::steady_clock::time_point::max());
    }
    ASSERT_EQ(
        py_client_->batch_get_session_prefetch({keys[0], keys[1], keys[2]}),
        std::vector<int>(3, 0));
    ASSERT_EQ(
        py_client_->batch_get_session_prefetch({keys[3], keys[4], keys[5]}),
        std::vector<int>(3, 0));
    ASSERT_EQ(py_client_->batch_get_session_end(keys), 0);
    ExpectArenaReleased();

    for (size_t per_request : {2u, 3u}) {
        SCOPED_TRACE(per_request);
        ASSERT_EQ(py_client_->batch_get_session_start(keys),
                  std::vector<int>(keys.size(), 0));
        for (const auto& key : keys) {
            SetSessionDeadline(key,
                               std::chrono::steady_clock::time_point::max());
        }
        const std::vector<std::string> first(keys.begin(),
                                             keys.begin() + per_request);
        const std::vector<std::string> second(keys.begin() + per_request,
                                              keys.begin() + 2 * per_request);
        // Aggregate bytes are exactly 16 KiB, then 24 KiB; neither request
        // individually exceeds admission and both must complete.
        EXPECT_EQ(
            py_client_->batch_get_session_prefetch_batch({first, second}),
            std::vector<std::vector<int>>(2, std::vector<int>(per_request, 0)));
        EXPECT_EQ(py_client_->get_session_prefetch_cache_.size(),
                  2 * per_request);
        for (size_t i = 0; i < 2 * per_request; ++i) {
            ExpectRead(keys[i], i, 1024, /*cache_only=*/true);
        }
        EXPECT_EQ(py_client_->batch_get_session_end(keys), 0);
        EXPECT_TRUE(py_client_->get_session_prefetch_cache_.empty());
        ExpectArenaReleased();
    }
}

TEST_F(RealClientLeasePrefetchTest,
       BatchPrefetchAdmissionRejectsOnlyOversizedRequest) {
    DfsPrefetchTestEnv dfs_env;
    ScopedEnvVar bucket_mode("MOONCAKE_DFS_ALLOCATOR_TYPE", "bucket");
    ScopedEnvVar prefetch_arena("MC_STORE_DFS_UNIFIED_BUFFER_SIZE_BYTES",
                                "262144");
    ScopedEnvVar admission("MOONCAKE_DFS_BATCH_GET_MAX_INFLIGHT_BYTES",
                           "16384");
    const std::vector<std::string> keys{
        "batch_over_cap_0", "batch_over_cap_1", "batch_over_cap_2",
        "batch_over_cap_3", "batch_over_cap_4", "batch_over_cap_peer"};
    ASSERT_NO_FATAL_FAILURE(StartDfsClientWithObjects("localhost:17996", keys));
    ASSERT_NO_FATAL_FAILURE(RequirePrefetchArena());
    if (IsSkipped()) return;
    const std::vector<std::string> oversized(keys.begin(), keys.end() - 1);
    const int rejected = toInt(ErrorCode::DFS_BATCH_GET_ADMISSION_TIMEOUT);
    for (bool reverse : {false, true}) {
        SCOPED_TRACE(reverse ? "fitting first" : "oversized first");
        ASSERT_EQ(py_client_->batch_get_session_start(keys),
                  std::vector<int>(keys.size(), 0));
        for (const auto& key : keys) {
            SetSessionDeadline(key,
                               std::chrono::steady_clock::time_point::max());
        }
        const std::vector<std::vector<std::string>> requests =
            reverse ? std::vector<std::vector<std::string>>{{keys.back()},
                                                            oversized}
                    : std::vector<std::vector<std::string>>{oversized,
                                                            {keys.back()}};
        auto expected = std::vector<std::vector<int>>{
            std::vector<int>(oversized.size(), rejected), {0}};
        if (reverse) std::reverse(expected.begin(), expected.end());
        EXPECT_EQ(py_client_->batch_get_session_prefetch_batch(requests),
                  expected);
        EXPECT_EQ(py_client_->get_sessions_.size(), keys.size());
        ASSERT_EQ(py_client_->get_session_prefetch_cache_.size(), 1u);
        EXPECT_EQ(py_client_->batch_get_session_end(oversized), 0);
        ExpectRead(keys.back(), keys.size() - 1, 2048, /*cache_only=*/true);
        EXPECT_EQ(py_client_->batch_get_session_end({keys.back()}), 0);
        EXPECT_TRUE(py_client_->get_session_prefetch_cache_.empty());
        ExpectArenaReleased();
    }
}

TEST_F(RealClientDfsPrefetchTest, TearDownWithLivePrefetchedBuffers) {
    DfsPrefetchTestEnv dfs_env;
    // Two live prefetched objects need 16 KiB of prefetch budget, which a
    // 48 KiB buffer leaves after the read and write protections.
    ScopedEnvVar prefetch_arena("MC_STORE_DFS_UNIFIED_BUFFER_SIZE_BYTES",
                                "49152");
    const std::vector<std::string> keys = {"dfs_prefetch_teardown_a",
                                           "dfs_prefetch_teardown_b"};
    ASSERT_NO_FATAL_FAILURE(StartDfsClientWithObjects("localhost:17829", keys));
    ASSERT_NO_FATAL_FAILURE(RequirePrefetchArena());
    if (IsSkipped()) return;
    ASSERT_EQ(py_client_->batch_get_session_start(keys),
              std::vector<int>(keys.size(), 0));
    ASSERT_EQ(py_client_->batch_get_session_prefetch(keys),
              (std::vector<int>{0, 0}));

    // Sessions and their prefetched region are still live. Teardown must
    // release them before FileStorage and stay idempotent; the fixture
    // tears down and destroys the client again afterwards.
    EXPECT_EQ(py_client_->tearDownAll(), 0);
    EXPECT_EQ(py_client_->tearDownAll(), 0);
}

#ifdef MOONCAKE_TEST_CUDA_H2D
TEST_F(RealClientTest, LastHitOnlyGpuCheckpointRoundTrip) {
    int device_count = 0;
    if (cudaGetDeviceCount(&device_count) != cudaSuccess || device_count == 0) {
        GTEST_SKIP() << "CUDA device is unavailable";
    }

    ScopedEnvVar local_memcpy("MC_STORE_MEMCPY", "1");
    StartMasterAndSetupClient();
    ASSERT_FALSE(HasFatalFailure());

    // Three synthetic TP8 checkpoints, each with two state components per
    // rank. The last checkpoint is missing one component.
    constexpr size_t kCandidateSize = 16;
    constexpr size_t kKeyCount = 3 * kCandidateSize;
    constexpr size_t kPartSize = 4096;
    constexpr size_t kPayloadSize = kKeyCount * kPartSize;
    std::vector<char> source(kPayloadSize);
    for (size_t i = 0; i < source.size(); ++i) {
        source[i] = static_cast<char>(i % 251);
    }
    void* allocation = nullptr;
    ASSERT_EQ(cudaMalloc(&allocation, 2 * kPayloadSize), cudaSuccess);
    bool registered = false;
    auto cleanup = [this, &registered](void* ptr) {
        if (registered) EXPECT_EQ(py_client_->unregister_buffer(ptr), 0);
        EXPECT_EQ(cudaFree(ptr), cudaSuccess);
    };
    std::unique_ptr<void, decltype(cleanup)> gpu_owner(allocation, cleanup);
    ASSERT_EQ(cudaMemcpy(allocation, source.data(), kPayloadSize,
                         cudaMemcpyHostToDevice),
              cudaSuccess);
    ASSERT_EQ(py_client_->register_buffer(allocation, 2 * kPayloadSize), 0);
    registered = true;

    std::vector<std::string> keys;
    std::vector<void*> buffers;
    for (size_t i = 0; i < kKeyCount; ++i) {
        keys.push_back("gpu-probe-" + std::to_string(i));
        if (i + 1 < kKeyCount) {
            buffers.push_back(static_cast<char*>(allocation) + i * kPartSize);
        }
    }
    const std::vector<std::string> present(keys.begin(), keys.end() - 1);
    ASSERT_EQ(
        py_client_->batch_put_from(
            present, buffers, std::vector<size_t>(present.size(), kPartSize),
            {.replica_num = 1}),
        std::vector<int>(present.size(), 0));

    auto expected = std::vector<int>(kKeyCount, 1);
    expected.back() = 0;
    EXPECT_EQ(py_client_->batchProbeKey(keys), expected);
    ASSERT_EQ(py_client_->batchProbeKey(
                  keys, {ProbeLeaseMode::LastHitOnly, kCandidateSize}),
              expected);

    const std::vector<std::string> selected(keys.begin() + kCandidateSize,
                                            keys.begin() + 2 * kCandidateSize);
    for (const auto& key : selected) {
        EXPECT_EQ(py_client_->remove(key), toInt(ErrorCode::OBJECT_HAS_LEASE));
    }
    // Existence results remain true for unselected keys without leasing them.
    EXPECT_EQ(py_client_->remove(keys.front()), 0);
    EXPECT_EQ(py_client_->remove(keys[kKeyCount - 2]), 0);

    auto* destination = static_cast<char*>(allocation) + kPayloadSize;
    ASSERT_EQ(cudaMemset(destination, 0, kCandidateSize * kPartSize),
              cudaSuccess);
    buffers.clear();
    for (size_t i = 0; i < kCandidateSize; ++i) {
        buffers.push_back(destination + i * kPartSize);
    }
    ASSERT_EQ(
        py_client_->batch_get_into(
            selected, buffers, std::vector<size_t>(kCandidateSize, kPartSize)),
        std::vector<int64_t>(kCandidateSize, kPartSize));
    std::vector<char> actual(kCandidateSize * kPartSize);
    ASSERT_EQ(cudaMemcpy(actual.data(), destination, actual.size(),
                         cudaMemcpyDeviceToHost),
              cudaSuccess);
    EXPECT_TRUE(std::equal(actual.begin(), actual.end(),
                           source.begin() + kCandidateSize * kPartSize));
}

TEST_F(RealClientTest, SessionRangesReadDfsIntoGpuUsesPinnedArena) {
    int device_count = 0;
    if (cudaGetDeviceCount(&device_count) != cudaSuccess || device_count == 0) {
        GTEST_SKIP() << "CUDA device is unavailable";
    }

    ScopedEnvVar local_memcpy("MC_STORE_MEMCPY", "1");
    ScopedEnvVar pinned_restore_arena(
        "MC_STORE_DFS_UNIFIED_BUFFER_SIZE_BYTES", "1048576");
    ScopedEnvVar read_chunk("MC_STORE_DFS_READ_CHUNK_SIZE_BYTES", "4096");
    ScopedEnvVar write_chunk("MC_STORE_DFS_WRITE_CHUNK_SIZE_BYTES", "4096");
    ScopedEnvVar enable_dfs("MOONCAKE_ENABLE_DFS", "1");
    ScopedEnvVar storage_backend("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR",
                                 "distributed_storage_backend");
    ScopedEnvVar local_buffer("MOONCAKE_OFFLOAD_LOCAL_BUFFER_SIZE_BYTES",
                              "16777216");
    ScopedEnvVar dfs_adapter("MOONCAKE_DFS_FS_ADAPTER", "posix");
    ScopedEnvVar dfs_allocator("MOONCAKE_DFS_ALLOCATOR_TYPE", "bucket");
    ScopedEnvVar dfs_shards("MOONCAKE_DFS_SHARD_COUNT", "1");
    ScopedEnvVar dfs_capacity("MOONCAKE_DFS_SHARD_CAPACITY", "16777216");
    ScopedEnvVar dfs_alignment("MOONCAKE_DFS_ALIGNMENT", "4096");
    ScopedEnvVar dfs_eviction("MOONCAKE_DFS_EVICTION_ENABLED", "0");
    ScopedEnvVar dfs_deferred_free("MOONCAKE_DFS_DEFERRED_FREE_SECONDS", "0");
    ScopedEnvVar dfs_single_tenant("MOONCAKE_DFS_SINGLE_TENANT", "true");
    RequirePinnedUnifiedBuffer(1ULL * 1024 * 1024);
    if (IsSkipped()) return;

    char path[] = "/tmp/mooncake_session_dfs_gpu_XXXXXX";
    const char* created = mkdtemp(path);
    ASSERT_NE(created, nullptr);
    ssd_path_ = created;
    ScopedEnvVar dfs_root("MOONCAKE_DFS_ROOT_DIR", ssd_path_.c_str());

    ASSERT_TRUE(master_.Start(
        InProcMasterConfigBuilder().set_default_kv_lease_ttl(1000).build()));
    master_address_ = master_.master_address();
    constexpr char kClientAddress[] = "localhost:17825";
    ASSERT_EQ(
        py_client_->setup_real(kClientAddress, "P2PHANDSHAKE", 16 * 1024 * 1024,
                               16 * 1024 * 1024, "tcp", "", master_address_,
                               nullptr, "", true, ssd_path_),
        0);

    constexpr size_t kObjectSize = 4096;
    constexpr size_t kSourceOffset = 257;
    constexpr size_t kRangeSize = 1024;
    const std::string key = "session_dfs_gpu";
    std::vector<char> source(kObjectSize);
    for (size_t i = 0; i < source.size(); ++i) {
        source[i] = static_cast<char>(i % 251);
    }
    ReplicateConfig config;
    config.replica_num = 1;
    config.dfs_replica_num = 1;
    ASSERT_EQ(py_client_->put(key, source, config), 0);
    ASSERT_EQ(py_client_->batch_replica_clear({key}, kClientAddress).size(), 1);
    const auto replicas = py_client_->get_replica_desc(key);
    ASSERT_EQ(replicas.size(), 1);
    ASSERT_TRUE(replicas.front().is_dfs_replica());
    ASSERT_EQ(py_client_->batch_get_session_start({key}), std::vector<int>{0});

    void* gpu_destination = nullptr;
    ASSERT_EQ(cudaMalloc(&gpu_destination, kRangeSize), cudaSuccess);
    bool registered = false;
    auto cleanup = [this, &registered](void* ptr) {
        if (registered) EXPECT_EQ(py_client_->unregister_buffer(ptr), 0);
        EXPECT_EQ(cudaFree(ptr), cudaSuccess);
    };
    std::unique_ptr<void, decltype(cleanup)> gpu_owner(gpu_destination,
                                                       cleanup);
    ASSERT_EQ(py_client_->register_buffer(gpu_destination, kRangeSize), 0);
    registered = true;

    // With the general fallback allocator removed, success proves that DFS
    // staging was sub-allocated from FileStorage's pinned restore arena.
    auto fallback_allocator = std::move(py_client_->client_buffer_allocator_);
    auto results = py_client_->batch_get_into_multi_buffer_ranges(
        {key}, {{gpu_destination}}, {{kRangeSize}}, {{kSourceOffset}});
    py_client_->client_buffer_allocator_ = std::move(fallback_allocator);

    ASSERT_EQ(results, std::vector<int>{static_cast<int>(kRangeSize)});
    std::vector<char> actual(kRangeSize);
    ASSERT_EQ(cudaMemcpy(actual.data(), gpu_destination, kRangeSize,
                         cudaMemcpyDeviceToHost),
              cudaSuccess);
    EXPECT_TRUE(std::equal(actual.begin(), actual.end(),
                           source.begin() + kSourceOffset));
    EXPECT_EQ(py_client_->batch_get_session_end({key}), 0);
}

TEST_F(RealClientTest, RangedSnapshotGpuReadBypassesNewerHotCacheValue) {
    int device_count = 0;
    if (cudaGetDeviceCount(&device_count) != cudaSuccess || device_count == 0) {
        GTEST_SKIP() << "CUDA device is unavailable";
    }

    ScopedEnvVar local_memcpy("MC_STORE_MEMCPY", "1");
    ScopedEnvVar cache_size("MC_STORE_LOCAL_HOT_CACHE_SIZE", "1048576");
    ScopedEnvVar block_size("MC_STORE_LOCAL_HOT_BLOCK_SIZE", "4096");
    ScopedEnvVar shared_cache("MC_STORE_LOCAL_HOT_CACHE_USE_SHM", "1");
    ScopedEnvVar admission("MC_STORE_LOCAL_HOT_ADMISSION_THRESHOLD", "1");
    StartMasterAndSetupClient();
    const std::string key = "snapshot_gpu_hot_cache";
    const std::string original(32, 'A');
    const std::string replacement(32, 'B');
    ASSERT_EQ(py_client_->put(key, std::span<const char>(original)), 0);
    auto queries = py_client_->batch_query({key});
    ASSERT_EQ(queries.size(), 1);
    ASSERT_TRUE(queries[0].has_value());
    PyClient::QueryResultCache snapshot;
    snapshot.emplace(key, std::move(queries[0]));
    ASSERT_EQ(py_client_->upsert(key, std::span<const char>(replacement)), 0);

    // Populate the key-based cache with the new value after taking the old
    // snapshot. Keep the read buffer alive until the async cache fill
    // completes.
    auto current = py_client_->get_buffer(key);
    ASSERT_NE(current, nullptr);
    ASSERT_EQ(std::string(static_cast<char*>(current->ptr()), current->size()),
              replacement);
    bool cache_ready = false;
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (std::chrono::steady_clock::now() < deadline) {
        if (py_client_->acquire_hot_cache(key).has_value()) {
            ASSERT_TRUE(py_client_->release_hot_cache(key).has_value());
            cache_ready = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    ASSERT_TRUE(cache_ready);

    void* destination = nullptr;
    ASSERT_EQ(cudaMalloc(&destination, original.size()), cudaSuccess);
    bool registered = false;
    auto cleanup = [this, &registered](void* ptr) {
        if (registered) EXPECT_EQ(py_client_->unregister_buffer(ptr), 0);
        EXPECT_EQ(cudaFree(ptr), cudaSuccess);
    };
    std::unique_ptr<void, decltype(cleanup)> owner(destination, cleanup);
    ASSERT_EQ(py_client_->register_buffer(destination, original.size()), 0);
    registered = true;
    EXPECT_EQ(py_client_->get_into_ranges_from_snapshot(
                  {destination}, {{key}}, {{{0}}}, {{{0}}},
                  {{{original.size()}}}, snapshot),
              (std::vector<std::vector<std::vector<int64_t>>>{{{32}}}));
    std::string actual(original.size(), '\0');
    ASSERT_EQ(cudaMemcpy(actual.data(), destination, actual.size(),
                         cudaMemcpyDeviceToHost),
              cudaSuccess);
    EXPECT_EQ(actual, original);
}

TEST_F(RealClientTest, PinnedSsdRestoreReadsNonTailRangeIntoGpu) {
    int device_count = 0;
    if (cudaGetDeviceCount(&device_count) != cudaSuccess || device_count == 0) {
        GTEST_SKIP() << "CUDA device is unavailable";
    }

    ScopedEnvVar local_memcpy("MC_STORE_MEMCPY", "1");
    ScopedEnvVar heartbeat("MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS", "1");
    ScopedEnvVar pinned_restore_arena(
        "MC_STORE_DFS_UNIFIED_BUFFER_SIZE_BYTES", "1048576");
    ScopedEnvVar read_chunk("MC_STORE_DFS_READ_CHUNK_SIZE_BYTES", "4096");
    ScopedEnvVar write_chunk("MC_STORE_DFS_WRITE_CHUNK_SIZE_BYTES", "4096");
    ScopedEnvVar storage_backend("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR",
                                 "bucket_storage_backend");
    ScopedEnvVar bucket_keys("MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT", "1");
    RequirePinnedUnifiedBuffer(1048576);
    if (IsSkipped()) return;

    char path[] = "/tmp/mooncake_ssd_pinned_restore_XXXXXX";
    const char* created = mkdtemp(path);
    ASSERT_NE(created, nullptr);
    ssd_path_ = created;

    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder()
                                  .set_enable_offload(true)
                                  .set_default_kv_lease_ttl(10)
                                  .build()));
    master_address_ = master_.master_address();
    ASSERT_EQ(
        py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024, "tcp", "",
                               master_address_, nullptr, "", true, ssd_path_),
        0);

    constexpr size_t kObjectSize = 64 * 1024;
    constexpr size_t kSourceOffset = 8 * 1024;
    constexpr size_t kRangeSize = 16 * 1024;
    static_assert(kSourceOffset + kRangeSize < kObjectSize);
    std::vector<char> source(kObjectSize);
    for (size_t i = 0; i < source.size(); ++i) {
        source[i] = static_cast<char>(i % 251);
    }
    const std::string key = "pinned_ssd_non_tail_range";
    ASSERT_EQ(py_client_->put(key, source), 0);

    bool disk_ready = false;
    const auto offload_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (std::chrono::steady_clock::now() < offload_deadline && !disk_ready) {
        for (const auto& replica : py_client_->get_replica_desc(key)) {
            if (replica.is_local_disk_replica()) {
                disk_ready = true;
            }
        }
        if (!disk_ready)
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    ASSERT_TRUE(disk_ready);

    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    const auto clear_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    bool memory_cleared = false;
    while (std::chrono::steady_clock::now() < clear_deadline) {
        if (py_client_->batch_replica_clear({key}, "localhost:17813").size() ==
            1) {
            memory_cleared = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    ASSERT_TRUE(memory_cleared);

    auto replicas = py_client_->get_replica_desc(key);
    ASSERT_EQ(replicas.size(), 1);
    ASSERT_TRUE(replicas.front().is_local_disk_replica());

    void* gpu_destination = nullptr;
    ASSERT_EQ(cudaMalloc(&gpu_destination, kRangeSize), cudaSuccess);
    bool registered = false;
    auto cleanup = [this, &registered](void* ptr) {
        if (registered) {
            EXPECT_EQ(py_client_->unregister_buffer(ptr), 0);
        }
        EXPECT_EQ(cudaFree(ptr), cudaSuccess);
    };
    std::unique_ptr<void, decltype(cleanup)> gpu_owner(gpu_destination,
                                                       cleanup);
    ASSERT_EQ(py_client_->register_buffer(gpu_destination, kRangeSize), 0);
    registered = true;

    const auto reads_before = py_client_->get_offload_rpc_read_count();
    auto results =
        py_client_->get_into_ranges({gpu_destination}, {{key}}, {{{0}}},
                                    {{{kSourceOffset}}}, {{{kRangeSize}}});
    ASSERT_EQ(results.size(), 1);
    ASSERT_EQ(results[0].size(), 1);
    ASSERT_EQ(results[0][0].size(), 1);
    EXPECT_EQ(results[0][0][0], static_cast<int64_t>(kRangeSize));
    EXPECT_EQ(py_client_->get_offload_rpc_read_count(), reads_before + 1);

    std::vector<char> actual(kRangeSize);
    ASSERT_EQ(cudaMemcpy(actual.data(), gpu_destination, kRangeSize,
                         cudaMemcpyDeviceToHost),
              cudaSuccess);
    EXPECT_TRUE(std::equal(actual.begin(), actual.end(),
                           source.begin() + kSourceOffset));
}
#endif

#ifdef MOONCAKE_TEST_XPU_H2D
// Acceptance for XPU store staging: an object written straight from Intel GPU
// USM (allocated the way PyTorch does, outside the Store) round-trips
// byte-equal through the Store back into a second GPU buffer, with the VRAM
// <-> host staging handled by the XPU accelerator device and TENT.
TEST_F(RealClientTest, XpuDeviceBufferPutGetRoundTrips) {
    std::optional<sycl::device> gpu;
    for (const auto& d : sycl::device::get_devices()) {
        if (d.is_gpu() && d.has(sycl::aspect::usm_device_allocations)) {
            gpu = d;
            break;
        }
    }
    if (!gpu) GTEST_SKIP() << "XPU device is unavailable";
    sycl::context ctx = gpu->get_platform().ext_oneapi_get_default_context();
    sycl::queue queue(ctx, *gpu);

    StartMasterAndSetupClient();

    constexpr size_t kSize = 1 << 20;
    std::vector<char> source(kSize);
    std::mt19937 rng(7);
    for (auto& byte : source) byte = static_cast<char>(rng());

    auto* gpu_source =
        static_cast<char*>(sycl::malloc_device(kSize, *gpu, ctx));
    auto* gpu_destination =
        static_cast<char*>(sycl::malloc_device(kSize, *gpu, ctx));
    ASSERT_NE(gpu_source, nullptr);
    ASSERT_NE(gpu_destination, nullptr);
    queue.memcpy(gpu_source, source.data(), kSize).wait();
    queue.memset(gpu_destination, 0, kSize).wait();

    ASSERT_EQ(py_client_->register_buffer(gpu_source, kSize), 0);
    ASSERT_EQ(py_client_->register_buffer(gpu_destination, kSize), 0);

    const std::string key = "xpu_roundtrip";
    ReplicateConfig config;
    config.replica_num = 1;
    EXPECT_EQ(py_client_->put_from(key, gpu_source, kSize, config), 0);

    // Host-side view of the stored object must equal the GPU source.
    auto handle = py_client_->get_buffer(key);
    ASSERT_NE(handle, nullptr);
    ASSERT_EQ(handle->size(), kSize);
    EXPECT_EQ(std::memcmp(handle->ptr(), source.data(), kSize), 0);

    EXPECT_EQ(py_client_->get_into(key, gpu_destination, kSize),
              static_cast<int64_t>(kSize));
    std::vector<char> actual(kSize);
    queue.memcpy(actual.data(), gpu_destination, kSize).wait();
    EXPECT_EQ(actual, source);

    EXPECT_EQ(py_client_->unregister_buffer(gpu_source), 0);
    EXPECT_EQ(py_client_->unregister_buffer(gpu_destination), 0);
    sycl::free(gpu_source, ctx);
    sycl::free(gpu_destination, ctx);
}
#endif

TEST_F(RealClientTest, AllocateAndMountSegmentAlignsAndUnmounts) {
    StartMasterAndSetupClient();

    const size_t slab_size = facebook::cachelib::Slab::kSize;
    std::vector<std::string> segment_ids;
    size_t allocated_size = 0;

    ASSERT_EQ(py_client_->allocateAndMountSegment(1, FLAGS_protocol, "",
                                                  segment_ids, &allocated_size),
              0);
    EXPECT_EQ(allocated_size, slab_size);
    ASSERT_FALSE(segment_ids.empty());
    EXPECT_EQ(py_client_->unmountAndFreeSegment(segment_ids), 0);

    segment_ids.clear();
    allocated_size = 0;
    ASSERT_EQ(
        py_client_->allocateAndMountSegment(slab_size + 1, FLAGS_protocol, "",
                                            segment_ids, &allocated_size),
        0);
    EXPECT_EQ(allocated_size, slab_size * 2);
    ASSERT_FALSE(segment_ids.empty());
    EXPECT_EQ(py_client_->unmountAndFreeSegment(segment_ids), 0);
}

TEST_F(RealClientTest, TcpSetupDoesNotSplitAtMaxMrSize) {
    const size_t slab_size = facebook::cachelib::Slab::kSize;
    ScopedMaxMrSize limit(2 * slab_size);

    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));
    master_address_ = master_.master_address();
    ASSERT_EQ(
        py_client_->setup_real("localhost:17814", "P2PHANDSHAKE", 6 * slab_size,
                               0, "tcp", "", master_address_),
        0);

    auto details = master_.service()->GetSegmentsDetailForAdmin();
    ASSERT_TRUE(details.has_value());
    ASSERT_EQ(details->size(), 1u);
    EXPECT_EQ(details->front().size_bytes, 6 * slab_size);
}

TEST_F(RealClientTest, DynamicMountApisBalanceLimitedSegments) {
    const size_t slab_size = facebook::cachelib::Slab::kSize;
    ScopedMaxMrSize limit(4 * slab_size);
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));
    master_address_ = master_.master_address();
    ASSERT_EQ(py_client_->setup_real("localhost:17815", "P2PHANDSHAKE", 0, 0,
                                     "tcp", "", master_address_),
              0);

    std::vector<std::string> allocated_ids;
    size_t allocated_size = 0;
    ASSERT_EQ(py_client_->allocateAndMountSegment(
                  6 * slab_size, "efa", "", allocated_ids, &allocated_size),
              0);
    ASSERT_EQ(allocated_ids.size(), 2u);

    const std::string path = CreateTempSegmentFile(6 * slab_size);
    ASSERT_FALSE(path.empty());
    std::vector<std::string> mounted_ids;
    ASSERT_EQ(py_client_->mountSegment(path, 0, 6 * slab_size, "efa", "",
                                       mounted_ids),
              0);
    ASSERT_EQ(mounted_ids.size(), 2u);

    auto details = master_.service()->GetSegmentsDetailForAdmin();
    ASSERT_TRUE(details.has_value());
    ASSERT_EQ(details->size(), 4u);
    for (const auto& detail : *details) {
        EXPECT_EQ(detail.size_bytes, 3 * slab_size);
    }

    EXPECT_EQ(py_client_->unmountAndFreeSegment(allocated_ids), 0);
    EXPECT_EQ(py_client_->unmountSegment(mounted_ids), 0);
    EXPECT_EQ(std::remove(path.c_str()), 0);
}

TEST_F(RealClientTest, DynamicMountApisDoNotSplitRdma) {
    const size_t slab_size = facebook::cachelib::Slab::kSize;
    ScopedMaxMrSize limit(4 * slab_size);
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));
    master_address_ = master_.master_address();
    ASSERT_EQ(py_client_->setup_real("localhost:17816", "P2PHANDSHAKE", 0, 0,
                                     "tcp", "", master_address_),
              0);

    std::vector<std::string> allocated_ids;
    size_t allocated_size = 0;
    ASSERT_EQ(py_client_->allocateAndMountSegment(
                  6 * slab_size, "rdma", "", allocated_ids, &allocated_size),
              0);
    ASSERT_EQ(allocated_ids.size(), 1u);

    const std::string path = CreateTempSegmentFile(6 * slab_size);
    ASSERT_FALSE(path.empty());
    std::vector<std::string> mounted_ids;
    ASSERT_EQ(py_client_->mountSegment(path, 0, 6 * slab_size, "rdma", "",
                                       mounted_ids),
              0);
    ASSERT_EQ(mounted_ids.size(), 1u);

    auto details = master_.service()->GetSegmentsDetailForAdmin();
    ASSERT_TRUE(details.has_value());
    ASSERT_EQ(details->size(), 2u);
    for (const auto& detail : *details) {
        EXPECT_EQ(detail.size_bytes, 6 * slab_size);
    }

    EXPECT_EQ(py_client_->unmountAndFreeSegment(allocated_ids), 0);
    EXPECT_EQ(py_client_->unmountSegment(mounted_ids), 0);
    EXPECT_EQ(std::remove(path.c_str()), 0);
}

TEST_F(RealClientTest, AllocateAndMountSegmentRejectsOverflowSize) {
    StartMasterAndSetupClient();

    std::vector<std::string> segment_ids;
    size_t allocated_size = 0;

    EXPECT_NE(py_client_->allocateAndMountSegment(
                  std::numeric_limits<size_t>::max(), FLAGS_protocol, "",
                  segment_ids, &allocated_size),
              0);
    EXPECT_TRUE(segment_ids.empty());
    EXPECT_EQ(allocated_size, 0);
}

TEST_F(RealClientTest, AllocateAndMountSegmentFreesOnTearDown) {
    StartMasterAndSetupClient();

    std::vector<std::string> segment_ids;
    size_t allocated_size = 0;
    ASSERT_EQ(py_client_->allocateAndMountSegment(1, FLAGS_protocol, "",
                                                  segment_ids, &allocated_size),
              0);
    ASSERT_FALSE(segment_ids.empty());
    EXPECT_GT(allocated_size, 0);

    EXPECT_EQ(py_client_->tearDownAll(), 0);

    GLogMuter muter;
    EXPECT_NE(py_client_->unmountAndFreeSegment(segment_ids), 0);
}

TEST_F(RealClientTest, MountAndAllocateUnmountApisRejectForeignSegments) {
    StartMasterAndSetupClient();

    const size_t slab_size = facebook::cachelib::Slab::kSize;
    std::vector<std::string> allocated_segment_ids;
    size_t allocated_size = 0;

    ASSERT_EQ(
        py_client_->allocateAndMountSegment(
            1, FLAGS_protocol, "", allocated_segment_ids, &allocated_size),
        0);
    ASSERT_FALSE(allocated_segment_ids.empty());
    EXPECT_NE(py_client_->unmountSegment(allocated_segment_ids), 0);
    EXPECT_EQ(py_client_->unmountAndFreeSegment(allocated_segment_ids), 0);

    std::string path = CreateTempSegmentFile(slab_size);
    ASSERT_FALSE(path.empty());

    std::vector<std::string> mounted_segment_ids;
    ASSERT_EQ(py_client_->mountSegment(path, 0, slab_size, FLAGS_protocol, "",
                                       mounted_segment_ids),
              0);
    ASSERT_FALSE(mounted_segment_ids.empty());
    EXPECT_NE(py_client_->unmountAndFreeSegment(mounted_segment_ids), 0);
    EXPECT_EQ(py_client_->unmountSegment(mounted_segment_ids), 0);

    EXPECT_EQ(std::remove(path.c_str()), 0);
}

TEST_F(RealClientTest, MountAndAllocateUnmountApisAcceptGracePeriod) {
    StartMasterAndSetupClient();

    const size_t slab_size = facebook::cachelib::Slab::kSize;
    std::vector<std::string> allocated_segment_ids;
    size_t allocated_size = 0;
    ASSERT_EQ(
        py_client_->allocateAndMountSegment(
            1, FLAGS_protocol, "", allocated_segment_ids, &allocated_size),
        0);
    ASSERT_FALSE(allocated_segment_ids.empty());
    EXPECT_EQ(py_client_->unmountAndFreeSegment(allocated_segment_ids, 1), 0);

    std::string path = CreateTempSegmentFile(slab_size);
    ASSERT_FALSE(path.empty());

    std::vector<std::string> mounted_segment_ids;
    ASSERT_EQ(py_client_->mountSegment(path, 0, slab_size, FLAGS_protocol, "",
                                       mounted_segment_ids),
              0);
    ASSERT_FALSE(mounted_segment_ids.empty());
    EXPECT_EQ(py_client_->unmountSegment(mounted_segment_ids, 1), 0);

    EXPECT_EQ(py_client_->tearDownAll(), 0);
    EXPECT_EQ(std::remove(path.c_str()), 0);
}

// Test basic Put and Get operations
TEST_F(RealClientTest, BasicPutGetOperations) {
    // Start in-proc master
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()))
        << "Failed to start in-proc master";
    master_address_ = master_.master_address();
    LOG(INFO) << "Started in-proc master at " << master_address_;

    // Setup the client
    const std::string rdma_devices = (FLAGS_protocol == std::string("rdma"))
                                         ? FLAGS_device_name
                                         : std::string("");
    ASSERT_EQ(
        py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024,
                               FLAGS_protocol, rdma_devices, master_address_),
        0);

    const std::string test_data = "Hello, RealClient!";
    const std::string key = "test_key_realclient";

    // Test Put operation using span
    std::span<const char> data_span(test_data.data(), test_data.size());
    ReplicateConfig config;
    config.replica_num = 1;

    int put_result = py_client_->put(key, data_span, config);
    EXPECT_EQ(put_result, 0) << "Put operation should succeed";

    // Test Get operation using buffer handle
    auto buffer_handle = py_client_->get_buffer(key);
    ASSERT_TRUE(buffer_handle != nullptr) << "Get buffer should succeed";
    EXPECT_EQ(buffer_handle->size(), test_data.size())
        << "Buffer size should match";

    // Verify the data
    std::string retrieved_data(static_cast<const char*>(buffer_handle->ptr()),
                               buffer_handle->size());
    EXPECT_EQ(retrieved_data, test_data)
        << "Retrieved data should match original";

    // Test isExist
    int exist_result = py_client_->isExist(key);
    EXPECT_EQ(exist_result, 1) << "Key should exist";
}

TEST_F(RealClientTest, GetIntoAcceptsSubrangeOfLocalRegisteredBuffer) {
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()))
        << "Failed to start in-proc master";
    master_address_ = master_.master_address();

    const std::string rdma_devices = (FLAGS_protocol == std::string("rdma"))
                                         ? FLAGS_device_name
                                         : std::string("");
    ASSERT_EQ(
        py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024,
                               FLAGS_protocol, rdma_devices, master_address_),
        0);

    const std::string key = "local_buffer_subrange_key";
    const std::string test_data = "shared-local-buffer-read";
    std::span<const char> data_span(test_data.data(), test_data.size());
    ReplicateConfig config;
    config.replica_num = 1;
    ASSERT_EQ(py_client_->put(key, data_span, config), 0);

    auto local_alloc =
        py_client_->client_buffer_allocator_->allocate(test_data.size() + 32);
    ASSERT_TRUE(local_alloc.has_value());
    BufferHandle handle = std::move(*local_alloc);
    auto* dst = static_cast<char*>(handle.ptr()) + 16;
    std::memset(handle.ptr(), 0, handle.size());

    auto bytes_read = py_client_->get_into(key, dst, test_data.size());
    ASSERT_EQ(bytes_read, static_cast<int64_t>(test_data.size()));
    EXPECT_EQ(std::string(dst, test_data.size()), test_data);
}

TEST_F(RealClientTest, RangedSnapshotPreservesPayloadAcrossSameSizeUpsert) {
    StartMasterAndSetupClient();
    const std::string key = "ranged_snapshot_upsert";
    const std::string original(32, 'A');
    const std::string replacement(32, 'B');
    ASSERT_EQ(py_client_->put(key, std::span<const char>(original)), 0);
    auto queries = py_client_->batch_query({key});
    ASSERT_EQ(queries.size(), 1);
    ASSERT_TRUE(queries[0].has_value());
    PyClient::QueryResultCache snapshot;
    // Two candidates exercise fragment splitting when affinity is enabled.
    auto replicas = queries[0]->replicas;
    auto alias = replicas.front();
    ++alias.id;
    replicas.push_back(std::move(alias));
    snapshot.emplace(key,
                     QueryResult(std::move(replicas), queries[0]->lease_timeout,
                                 queries[0]->object_checksum));
    auto destination = py_client_->allocate_client_buffer(original.size());
    ASSERT_TRUE(destination.has_value());
    auto read = [&](size_t offset, size_t size) {
        return py_client_->get_into_ranges_from_snapshot(
            {destination->ptr()}, {{key}}, {{{offset}}}, {{{offset}}},
            {{{size}}}, snapshot);
    };

    // Pause between prefix and payload, then replace the same-size object.
    EXPECT_EQ(read(0, 4),
              (std::vector<std::vector<std::vector<int64_t>>>{{{4}}}));
    ASSERT_EQ(py_client_->upsert(key, std::span<const char>(replacement)), 0);
    EXPECT_EQ(py_client_->get_into_ranges_from_snapshot(
                  {destination->ptr()}, {{key}}, {{{4, 12}}}, {{{4, 12}}},
                  {{{8, 20}}}, snapshot),
              (std::vector<std::vector<std::vector<int64_t>>>{{{8, 20}}}));
    EXPECT_EQ(std::string(static_cast<char*>(destination->ptr()), 32),
              original);
    auto current = py_client_->get_buffer(key);
    ASSERT_NE(current, nullptr);
    EXPECT_EQ(std::string(static_cast<char*>(current->ptr()), current->size()),
              replacement);
}

TEST_F(RealClientTest, RangedSnapshotDoesNotRefreshExpiredOrMissingEntries) {
    StartMasterAndSetupClient();
    const std::string key = "ranged_snapshot_expired";
    const std::string data(32, 'A');
    ASSERT_EQ(py_client_->put(key, std::span<const char>(data)), 0);
    auto queries = py_client_->batch_query({key});
    ASSERT_EQ(queries.size(), 1);
    ASSERT_TRUE(queries[0].has_value());
    PyClient::QueryResultCache snapshot;
    snapshot.emplace(
        key, QueryResult(
                 std::vector<Replica::Descriptor>(queries[0]->replicas),
                 std::chrono::steady_clock::now() - std::chrono::seconds(1)));
    auto destination = py_client_->allocate_client_buffer(data.size());
    ASSERT_TRUE(destination.has_value());
    auto read = [&]() {
        return py_client_->get_into_ranges_from_snapshot(
            {destination->ptr()}, {{key}}, {{{0}}}, {{{4}}}, {{{4}}}, snapshot);
    };
    EXPECT_EQ(read(), (std::vector<std::vector<std::vector<int64_t>>>{
                          {{toInt(ErrorCode::LEASE_EXPIRED)}}}));
    // The existing cache API still allows refresh for independent reads.
    EXPECT_EQ(py_client_->get_into_ranges({destination->ptr()}, {{key}},
                                          {{{0}}}, {{{4}}}, {{{4}}}, &snapshot),
              (std::vector<std::vector<std::vector<int64_t>>>{{{4}}}));
    snapshot.clear();
    EXPECT_EQ(read(), (std::vector<std::vector<std::vector<int64_t>>>{
                          {{toInt(ErrorCode::INVALID_PARAMS)}}}));
    snapshot.emplace(key, tl::unexpected(ErrorCode::OBJECT_NOT_FOUND));
    EXPECT_EQ(read(), (std::vector<std::vector<std::vector<int64_t>>>{
                          {{toInt(ErrorCode::OBJECT_NOT_FOUND)}}}));
}

// Test Get Operation will fail if the lease has expired.
// Set the lease time to 1ms and use large data size to ensure the lease will
// expire.
TEST_F(RealClientTest, GetWithLeaseTimeOut) {
    // Start in-proc master
    const uint64_t kv_lease_ttl_ = 1;
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder()
                                  .set_default_kv_lease_ttl(kv_lease_ttl_)
                                  .build()))
        << "Failed to start in-proc master";
    master_address_ = master_.master_address();

    // Setup the client
    const std::string rdma_devices = (FLAGS_protocol == std::string("rdma"))
                                         ? FLAGS_device_name
                                         : std::string("");
    ASSERT_EQ(
        py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                               512 * 1024 * 1024, 512 * 1024 * 1024,
                               FLAGS_protocol, rdma_devices, master_address_),
        0);

    const size_t data_size = 256 * 1024 * 1024;  // 256MB
    std::string test_data(data_size, 'A');       // Fill with 'A' characters
    // Register buffers for zero-copy operations
    int reg_result =
        py_client_->register_buffer(test_data.data(), test_data.size());
    EXPECT_EQ(reg_result, 0) << "Buffer registration should succeed";

    // Test Single Get Operation
    {
        const std::string key = "test_key_realclient";

        // Put the data
        std::span<const char> data_span(test_data.data(), test_data.size());
        ReplicateConfig config;
        config.replica_num = 1;

        int put_result = py_client_->put(key, data_span, config);
        EXPECT_EQ(put_result, 0) << "Put operation should succeed";

        // Test Get operation using buffer handle
        auto buffer_handle = py_client_->get_buffer(key);
        ASSERT_TRUE(buffer_handle == nullptr) << "Get buffer should fail";

        // Test Get operation using buffer handle
        auto bytes_read =
            py_client_->get_into(key, test_data.data(), test_data.size());
        ASSERT_TRUE(bytes_read < 0) << "Get into should fail";

        // Clear the data for the next test
        std::this_thread::sleep_for(std::chrono::milliseconds(kv_lease_ttl_));
        ASSERT_EQ(py_client_->remove(key), 0)
            << "Remove operation should succeed";
    }

    // Test Batch Get Operation
    {
        const size_t num_slices = 128;
        const size_t slice_size = data_size / num_slices;
        const std::string key_prefix = "batch_test_key_";

        // Prepare batch data
        std::vector<std::string> keys;
        std::vector<std::span<const char>> data_spans;
        std::vector<void*> buffers;
        std::vector<size_t> sizes;

        for (size_t i = 0; i < num_slices; ++i) {
            const std::string key = key_prefix + std::to_string(i);
            keys.push_back(key);

            const char* slice_data = test_data.data() + (i * slice_size);
            data_spans.emplace_back(slice_data, slice_size);
            buffers.push_back(const_cast<char*>(slice_data));
            sizes.push_back(slice_size);
        }

        // Batch Put operation
        ReplicateConfig config;
        config.replica_num = 1;
        int batch_put_result = py_client_->put_batch(keys, data_spans, config);
        EXPECT_EQ(batch_put_result, 0) << "Batch put operation should succeed";

        // Test Batch Get operation using batch_get_buffer
        std::vector<std::shared_ptr<BufferHandle>> buffer_handles;
        {
            GLogMuter muter;
            buffer_handles = py_client_->batch_get_buffer(keys);
        }
        ASSERT_EQ(buffer_handles.size(), num_slices)
            << "Should return handles for all keys";
        int fail_count = 0;
        for (size_t i = 0; i < buffer_handles.size(); ++i) {
            if (buffer_handles[i] == nullptr) {
                fail_count++;
            }
        }

        LOG(INFO) << "Batch get buffer " << fail_count << " out of "
                  << num_slices << " keys failed";
        ASSERT_NE(fail_count, 0) << "Should fail for some keys";

        // Test Batch Get operation using batch_get_into
        std::vector<int64_t> bytes_read_results;
        {
            GLogMuter muter;
            bytes_read_results =
                py_client_->batch_get_into(keys, buffers, sizes);
        }
        ASSERT_EQ(bytes_read_results.size(), num_slices)
            << "Should return results for all keys";
        fail_count = 0;
        for (size_t i = 0; i < bytes_read_results.size(); ++i) {
            if (bytes_read_results[i] < 0) {
                fail_count++;
            }
        }
        LOG(INFO) << "Batch get into " << fail_count << " out of " << num_slices
                  << " keys failed";
        ASSERT_NE(fail_count, 0) << "Should fail for some keys";

        // Clear the data for the next test
        std::this_thread::sleep_for(std::chrono::milliseconds(kv_lease_ttl_));
        ASSERT_EQ(py_client_->removeAll(), num_slices)
            << "Remove operation should succeed";
    }

    // Unregister buffers
    int unreg_result = py_client_->unregister_buffer(test_data.data());
    EXPECT_EQ(unreg_result, 0) << "Buffer unregistration should succeed";
}

// Concurrent Put and Get and check if will get wrong data.
TEST_F(RealClientTest, ConcurrentPutGetWithLeaseTimeOut) {
    // Start in-proc master
    const uint64_t kv_lease_ttl_ = 1;
    const size_t segment_size = 16 * 1024 * 1024;
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder()
                                  .set_default_kv_lease_ttl(kv_lease_ttl_)
                                  .build()))
        << "Failed to start in-proc master";
    master_address_ = master_.master_address();

    // Setup the client
    const std::string rdma_devices = (FLAGS_protocol == std::string("rdma"))
                                         ? FLAGS_device_name
                                         : std::string("");
    ASSERT_EQ(py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                                     segment_size, segment_size, FLAGS_protocol,
                                     rdma_devices, master_address_),
              0);

    // Test Single Get Operation with Concurrent Put
    {
        const int num_threads = 4;
        std::vector<std::thread> threads;
        std::barrier sync_barrier(num_threads);

        GLogMuter muter;

        // Start num_threads threads, each repeatedly putting their slice
        for (int thread_idx = 0; thread_idx < num_threads; ++thread_idx) {
            threads.emplace_back([this, thread_idx, kv_lease_ttl_,
                                  &sync_barrier]() {
                const int num_iterations = 100;
                const size_t slice_size =
                    segment_size / num_threads +
                    1024;  // Ensure total size larger than segment size
                const std::string key =
                    "concurrent_test_key_" + std::to_string(thread_idx);

                std::random_device rd;
                std::mt19937 gen(rd());
                std::uniform_int_distribution<> dis_2(0, 1);
                std::uniform_int_distribution<> dis_26(0, 26);

                std::vector<char> put_data(slice_size);
                for (size_t i = 0; i < slice_size; ++i) {
                    put_data[i] = 'a' + dis_26(gen);
                }
                std::span<const char> data_span(put_data.data(),
                                                put_data.size());
                ReplicateConfig config;
                config.replica_num = 1;

                std::vector<char> get_data(slice_size);
                auto reg_result = py_client_->register_buffer(get_data.data(),
                                                              get_data.size());
                ASSERT_EQ(reg_result, 0)
                    << "Buffer registration should succeed";

                // Wait for all threads to be ready before starting iterations
                sync_barrier.arrive_and_wait();

                for (int iter = 0; iter < num_iterations; ++iter) {
                    py_client_->put(key, data_span, config);

                    // Randomly choose between get_buffer and get_into
                    if (dis_2(gen) == 0) {
                        auto buffer_handle = py_client_->get_buffer(key);
                        if (buffer_handle != nullptr) {
                            // Verify the retrieved data matches the put data
                            ASSERT_EQ(buffer_handle->size(), slice_size)
                                << "Buffer size should match for thread "
                                << thread_idx;
                            for (size_t i = 0; i < slice_size; ++i) {
                                ASSERT_EQ(static_cast<const char*>(
                                              buffer_handle->ptr())[i],
                                          put_data[i])
                                    << "Retrieved data should match put data "
                                       "for thread "
                                    << thread_idx;
                            }
                        }
                    } else {
                        auto bytes_read = py_client_->get_into(
                            key, get_data.data(), slice_size);
                        if (bytes_read > 0) {
                            // Verify the retrieved data matches the put data
                            ASSERT_EQ(bytes_read,
                                      static_cast<int64_t>(slice_size))
                                << "Bytes read should match slice size for "
                                   "thread "
                                << thread_idx;
                            for (size_t i = 0; i < slice_size; ++i) {
                                ASSERT_EQ(static_cast<const char*>(
                                              get_data.data())[i],
                                          put_data[i])
                                    << "Retrieved data should match put data "
                                       "for thread "
                                    << thread_idx;
                            }
                        }
                    }

                    // Small delay to allow lease timeout to occur
                    std::this_thread::sleep_for(
                        std::chrono::microseconds(kv_lease_ttl_));
                }

                auto unreg_result =
                    py_client_->unregister_buffer(get_data.data());
                ASSERT_EQ(unreg_result, 0)
                    << "Buffer unregistration should succeed";
            });
        }

        // Wait for all threads to complete
        for (auto& thread : threads) {
            thread.join();
        }

        // Clear the data for the next test
        std::this_thread::sleep_for(std::chrono::milliseconds(kv_lease_ttl_));
        py_client_->removeAll();
    }

    // Test Batch Get Operation with Concurrent Put
    {
        const int num_threads = 4;
        std::vector<std::thread> threads;
        std::barrier sync_barrier(num_threads);

        GLogMuter muter;

        // Start num_threads threads, each putting multiple slices
        for (int thread_idx = 0; thread_idx < num_threads; ++thread_idx) {
            threads.emplace_back([this, thread_idx, kv_lease_ttl_,
                                  &sync_barrier]() {
                const int num_slices = 32;
                const size_t slice_size =
                    segment_size / (num_threads * num_slices) + 1024;
                const size_t data_size = num_slices * slice_size;
                const int num_iterations = 100;

                std::random_device rd;
                std::mt19937 gen(rd());
                std::uniform_int_distribution<> dis_2(0, 1);
                std::uniform_int_distribution<> dis_26(0, 26);

                // Prepare put data for this thread
                ReplicateConfig config;
                config.replica_num = 1;
                std::vector<char> put_data(data_size);
                for (size_t i = 0; i < data_size; ++i) {
                    put_data[i] = 'a' + dis_26(gen);
                }
                std::span<const char> data_span(put_data.data(), data_size);
                std::vector<std::string> keys;
                std::vector<std::span<const char>> data_spans;
                std::vector<size_t> sizes;

                for (int slice_idx = 0; slice_idx < num_slices; ++slice_idx) {
                    const std::string key = "batch_concurrent_key_" +
                                            std::to_string(thread_idx) + "_" +
                                            std::to_string(slice_idx);
                    keys.push_back(key);

                    data_spans.emplace_back(
                        put_data.data() + slice_idx * slice_size, slice_size);
                    sizes.push_back(slice_size);
                }

                // Prepare get data for this thread
                std::vector<char> get_data(data_size);
                auto reg_result = py_client_->register_buffer(get_data.data(),
                                                              get_data.size());
                ASSERT_EQ(reg_result, 0)
                    << "Buffer registration should succeed";
                std::vector<void*> get_buffers(num_slices);
                for (size_t i = 0; i < num_slices; ++i) {
                    get_buffers[i] = get_data.data() + i * slice_size;
                }

                // Wait for all threads to be ready
                sync_barrier.arrive_and_wait();

                for (int iter = 0; iter < num_iterations; ++iter) {
                    py_client_->put_batch(keys, data_spans, config);

                    if (dis_2(gen) == 0) {
                        // Test Batch Get operation using batch_get_buffer
                        auto buffer_handles =
                            py_client_->batch_get_buffer(keys);
                        for (size_t i = 0; i < buffer_handles.size(); ++i) {
                            if (buffer_handles[i] != nullptr) {
                                ASSERT_EQ(buffer_handles[i]->size(), slice_size)
                                    << "Buffer size should match put data size";
                                for (size_t j = 0; j < slice_size; ++j) {
                                    ASSERT_EQ(static_cast<const char*>(
                                                  buffer_handles[i]->ptr())[j],
                                              put_data[i * slice_size + j])
                                        << "Retrieved data should match put "
                                           "data";
                                }
                            }
                        }
                    } else {
                        // Test Batch Get operation using batch_get_into
                        auto get_results = py_client_->batch_get_into(
                            keys, get_buffers, sizes);
                        for (size_t i = 0; i < get_results.size(); ++i) {
                            if (get_results[i] > 0) {
                                ASSERT_EQ(get_results[i], slice_size)
                                    << "Buffer size should match put data size";
                                for (size_t j = 0; j < slice_size; ++j) {
                                    ASSERT_EQ(static_cast<const char*>(
                                                  get_buffers[i])[j],
                                              put_data[i * slice_size + j])
                                        << "Retrieved data should match put "
                                           "data";
                                }
                            }
                        }
                    }

                    std::this_thread::sleep_for(
                        std::chrono::microseconds(kv_lease_ttl_));
                }

                // Unregister buffers
                auto unreg_result =
                    py_client_->unregister_buffer(get_data.data());
                ASSERT_EQ(unreg_result, 0)
                    << "Buffer unregistration should succeed";
            });
        }

        // Wait for all threads to complete
        for (auto& thread : threads) {
            thread.join();
        }

        // Clear the data for the next test
        std::this_thread::sleep_for(std::chrono::milliseconds(kv_lease_ttl_));
        py_client_->removeAll();
    }
}

TEST_F(RealClientTest, TestSetupExistTransferEngine) {
    // Start in-proc master
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()))
        << "Failed to start in-proc master";
    master_address_ = master_.master_address();
    LOG(INFO) << "Started in-proc master at " << master_address_;

    // Setup the client
    const std::string rdma_devices = (FLAGS_protocol == std::string("rdma"))
                                         ? FLAGS_device_name
                                         : std::string("");
    auto transfer_engine = std::make_shared<TransferEngine>("P2PHANDSHAKE");

    // The auto discover has some problems in GitHub CI, so disable it here.
    transfer_engine->setAutoDiscover(false);
    auto init_ret = transfer_engine->init("P2PHANDSHAKE", "localhost:17813");
    ASSERT_EQ(init_ret, 0) << "Transfer engine initialization should succeed";
    if (FLAGS_protocol == "tcp") {
        auto transport = transfer_engine->installTransport("tcp", nullptr);
        ASSERT_NE(transport, nullptr) << "Install transport should succeed";
    } else {
        ASSERT_TRUE(false) << "Unsupported protocol: " << FLAGS_protocol;
    }
    ASSERT_EQ(py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                                     16 * 1024 * 1024, 16 * 1024 * 1024,
                                     FLAGS_protocol, rdma_devices,
                                     master_address_, transfer_engine),
              0);

    const std::string test_data = "Hello, RealClient!";
    const std::string key = "test_key_realclient";

    // Test Put operation using span
    std::span<const char> data_span(test_data.data(), test_data.size());
    ReplicateConfig config;
    config.replica_num = 1;

    int put_result = py_client_->put(key, data_span, config);
    EXPECT_EQ(put_result, 0) << "Put operation should succeed";
}

TEST_F(RealClientTest, TestBatchPutAndGetMultiBuffers) {
    // Start in-proc master
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()))
        << "Failed to start in-proc master";
    master_address_ = master_.master_address();
    LOG(INFO) << "Started in-proc master at " << master_address_;

    // Setup the client
    const std::string rdma_devices = (FLAGS_protocol == std::string("rdma"))
                                         ? FLAGS_device_name
                                         : std::string("");
    ASSERT_EQ(
        py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024,
                               FLAGS_protocol, rdma_devices, master_address_),
        0);

    std::string test_data(1000, '1');
    std::string upsert_data(1000, '2');
    std::string dst_data(1000, '0');

    // Register buffers for zero-copy operations
    int reg_result_test =
        py_client_->register_buffer(test_data.data(), test_data.size());
    ASSERT_EQ(reg_result_test, 0)
        << "Test data buffer registration should succeed";
    int reg_result_dst =
        py_client_->register_buffer(dst_data.data(), dst_data.size());
    ASSERT_EQ(reg_result_dst, 0)
        << "Dst data buffer registration should succeed";
    int reg_result_upsert =
        py_client_->register_buffer(upsert_data.data(), upsert_data.size());
    ASSERT_EQ(reg_result_upsert, 0)
        << "Upsert data buffer registration should succeed";

    std::vector<std::string> keys;
    std::vector<std::vector<void*>> all_ptrs;
    std::vector<std::vector<void*>> all_upsert_ptrs;
    std::vector<std::vector<void*>> all_dst_ptrs;
    std::vector<std::vector<size_t>> all_sizes;
    auto ptr = test_data.data();
    auto upsert_ptr = upsert_data.data();
    auto dst_ptr = dst_data.data();
    for (size_t i = 0; i < 10; i++) {
        keys.emplace_back("test_key_" + std::to_string(i));
        std::vector<void*> ptrs;
        std::vector<void*> upsert_ptrs;
        std::vector<void*> dst_ptrs;
        std::vector<size_t> sizes;
        for (size_t j = 0; j < 10; j++) {
            ptrs.emplace_back(ptr);
            upsert_ptrs.emplace_back(upsert_ptr);
            dst_ptrs.emplace_back(dst_ptr);
            sizes.emplace_back(10);
            ptr += 10;
            upsert_ptr += 10;
            dst_ptr += 10;
        }
        all_ptrs.emplace_back(ptrs);
        all_upsert_ptrs.emplace_back(upsert_ptrs);
        all_dst_ptrs.emplace_back(dst_ptrs);
        all_sizes.emplace_back(sizes);
    }

    ReplicateConfig config;
    config.prefer_alloc_in_same_node = true;
    std::vector<int> results = py_client_->batch_put_from_multi_buffers(
        keys, all_ptrs, all_sizes, config);
    for (auto result : results) {
        EXPECT_EQ(result, 0) << "Put operation should succeed";
    }
    std::vector<int> get_results = py_client_->batch_get_into_multi_buffers(
        keys, all_dst_ptrs, all_sizes, true);
    for (auto result : get_results) {
        EXPECT_EQ(result, 100) << "Get operation should succeed";
    }
    EXPECT_EQ(dst_data, test_data) << "Retrieved data should match original";

    std::vector<int> upsert_results =
        py_client_->batch_upsert_from_multi_buffers(keys, all_upsert_ptrs,
                                                    all_sizes, config);
    for (auto result : upsert_results) {
        EXPECT_EQ(result, 0) << "Upsert operation should succeed";
    }
    std::fill(dst_data.begin(), dst_data.end(), '0');
    get_results = py_client_->batch_get_into_multi_buffers(keys, all_dst_ptrs,
                                                           all_sizes, true);
    for (auto result : get_results) {
        EXPECT_EQ(result, 100) << "Get after upsert should succeed";
    }
    EXPECT_EQ(dst_data, upsert_data)
        << "Retrieved data should match upserted data";

    // Unregister buffers
    int unreg_result_test = py_client_->unregister_buffer(test_data.data());
    ASSERT_EQ(unreg_result_test, 0)
        << "Test data buffer unregistration should succeed";
    int unreg_result_dst = py_client_->unregister_buffer(dst_data.data());
    ASSERT_EQ(unreg_result_dst, 0)
        << "Dst data buffer unregistration should succeed";
    int unreg_result_upsert = py_client_->unregister_buffer(upsert_data.data());
    ASSERT_EQ(unreg_result_upsert, 0)
        << "Upsert data buffer unregistration should succeed";
}

// group_by_target reads exact-size memory replicas on one segment in one
// transfer. A destination larger than its object stays on the per-key path
// and fails alone.
TEST_F(RealClientTest, TestBatchMultiBuffersGroupedByTarget) {
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()))
        << "Failed to start in-proc master";
    master_address_ = master_.master_address();

    const std::string rdma_devices = (FLAGS_protocol == std::string("rdma"))
                                         ? FLAGS_device_name
                                         : std::string("");
    ASSERT_EQ(
        py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024,
                               FLAGS_protocol, rdma_devices, master_address_),
        0);

    constexpr size_t kKeyCount = 10;
    constexpr size_t kSlicesPerKey = 10;
    constexpr size_t kSliceSize = 10;
    constexpr size_t kKeyBytes = kSlicesPerKey * kSliceSize;
    std::string src_data(kKeyCount * kKeyBytes, '\0');
    for (size_t i = 0; i < src_data.size(); ++i) {
        src_data[i] = static_cast<char>('a' + i % 26);
    }
    // One spare slice past the end for the oversized read below.
    std::string dst_data(kKeyCount * kKeyBytes + kSliceSize, '0');
    ASSERT_EQ(py_client_->register_buffer(src_data.data(), src_data.size()), 0);
    ASSERT_EQ(py_client_->register_buffer(dst_data.data(), dst_data.size()), 0);

    std::vector<std::string> keys;
    std::vector<std::vector<void*>> src_ptrs;
    std::vector<std::vector<void*>> dst_ptrs;
    std::vector<std::vector<size_t>> sizes;
    for (size_t i = 0; i < kKeyCount; ++i) {
        keys.emplace_back("grouped_key_" + std::to_string(i));
        src_ptrs.emplace_back();
        dst_ptrs.emplace_back();
        sizes.emplace_back();
        for (size_t j = 0; j < kSlicesPerKey; ++j) {
            const size_t offset = i * kKeyBytes + j * kSliceSize;
            src_ptrs.back().push_back(src_data.data() + offset);
            dst_ptrs.back().push_back(dst_data.data() + offset);
            sizes.back().push_back(kSliceSize);
        }
    }

    ReplicateConfig config;
    auto put_results =
        py_client_->batch_put_from_multi_buffers(keys, src_ptrs, sizes, config);
    for (auto result : put_results) {
        EXPECT_EQ(result, 0) << "Grouped put should succeed";
    }

    auto get_results =
        py_client_->batch_get_into_multi_buffers(keys, dst_ptrs, sizes, true);
    for (auto result : get_results) {
        EXPECT_EQ(result, static_cast<int>(kKeyBytes))
            << "Grouped get should succeed";
    }
    EXPECT_EQ(dst_data.substr(0, src_data.size()), src_data);

    // A destination larger than its object cannot be read; it must fail on
    // its own and leave the other keys on the same target intact.
    std::fill(dst_data.begin(), dst_data.end(), '0');
    dst_ptrs.back().push_back(dst_data.data() + kKeyCount * kKeyBytes);
    sizes.back().push_back(kSliceSize);
    get_results =
        py_client_->batch_get_into_multi_buffers(keys, dst_ptrs, sizes, true);
    ASSERT_EQ(get_results.size(), kKeyCount);
    for (size_t i = 0; i + 1 < kKeyCount; ++i) {
        EXPECT_EQ(get_results[i], static_cast<int>(kKeyBytes))
            << "Key " << i << " should not fail with the oversized key";
    }
    EXPECT_LT(get_results.back(), 0) << "Oversized key should fail";
    const size_t intact_bytes = (kKeyCount - 1) * kKeyBytes;
    EXPECT_EQ(dst_data.substr(0, intact_bytes),
              src_data.substr(0, intact_bytes));

    ASSERT_EQ(py_client_->unregister_buffer(src_data.data()), 0);
    ASSERT_EQ(py_client_->unregister_buffer(dst_data.data()), 0);
}

TEST_F(RealClientTest, TestPutGetSessionRanges) {
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()))
        << "Failed to start in-proc master";
    master_address_ = master_.master_address();

    const std::string rdma_devices = (FLAGS_protocol == std::string("rdma"))
                                         ? FLAGS_device_name
                                         : std::string("");
    ASSERT_EQ(
        py_client_->setup_real("localhost:17814", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024,
                               FLAGS_protocol, rdma_devices, master_address_),
        0);

    constexpr size_t kNumLayers = 4;
    constexpr size_t kPageSize = 64;
    constexpr size_t kObjectSize = kPageSize * kNumLayers;
    constexpr size_t kNumKeys = 3;

    std::string src_data(kObjectSize * kNumKeys, 'A');
    std::string dst_data(kObjectSize * kNumKeys, 'B');
    for (size_t i = 0; i < src_data.size(); ++i) {
        src_data[i] = static_cast<char>('a' + (i % 26));
    }

    ASSERT_EQ(py_client_->register_buffer(src_data.data(), src_data.size()), 0);
    ASSERT_EQ(py_client_->register_buffer(dst_data.data(), dst_data.size()), 0);

    std::vector<std::string> keys;
    std::vector<size_t> object_sizes;
    keys.reserve(kNumKeys);
    object_sizes.reserve(kNumKeys);
    for (size_t i = 0; i < kNumKeys; ++i) {
        keys.push_back("session_key_" + std::to_string(i));
        object_sizes.push_back(kObjectSize);
    }

    auto put_start_rcs =
        py_client_->batch_put_session_start(keys, object_sizes);
    ASSERT_EQ(put_start_rcs.size(), kNumKeys);
    for (auto rc : put_start_rcs) {
        EXPECT_EQ(rc, 0) << "batch_put_session_start should succeed";
    }

    for (size_t layer = 0; layer < kNumLayers; ++layer) {
        std::vector<std::vector<void*>> all_buffers(kNumKeys);
        std::vector<std::vector<size_t>> all_sizes(kNumKeys);
        std::vector<std::vector<size_t>> all_dst_offsets(kNumKeys);
        for (size_t i = 0; i < kNumKeys; ++i) {
            char* layer_ptr =
                src_data.data() + i * kObjectSize + layer * kPageSize;
            all_buffers[i] = {layer_ptr};
            all_sizes[i] = {kPageSize};
            all_dst_offsets[i] = {layer * kPageSize};
        }
        auto put_rcs = py_client_->batch_put_from_multi_buffer_ranges(
            keys, all_buffers, all_sizes, all_dst_offsets);
        ASSERT_EQ(put_rcs.size(), kNumKeys);
        for (auto rc : put_rcs) {
            EXPECT_EQ(rc, static_cast<int>(kPageSize));
        }
    }

    auto put_end_rcs = py_client_->batch_put_session_end(keys);
    ASSERT_EQ(put_end_rcs.size(), kNumKeys);
    for (auto rc : put_end_rcs) {
        EXPECT_EQ(rc, 0) << "batch_put_session_end should succeed";
    }

    auto get_start_rcs = py_client_->batch_get_session_start(keys);
    ASSERT_EQ(get_start_rcs.size(), kNumKeys);
    for (auto rc : get_start_rcs) {
        EXPECT_EQ(rc, 0) << "batch_get_session_start should succeed";
    }

    auto prefetch_rcs = py_client_->batch_get_session_prefetch(keys);
    ASSERT_EQ(prefetch_rcs.size(), kNumKeys);
    for (auto rc : prefetch_rcs) {
        EXPECT_EQ(rc, 0)
            << "non-DFS sessions remain available for ordinary range-get";
    }

    for (size_t layer = 0; layer < kNumLayers; ++layer) {
        std::vector<std::vector<void*>> all_buffers(kNumKeys);
        std::vector<std::vector<size_t>> all_sizes(kNumKeys);
        std::vector<std::vector<size_t>> all_src_offsets(kNumKeys);
        for (size_t i = 0; i < kNumKeys; ++i) {
            char* layer_ptr =
                dst_data.data() + i * kObjectSize + layer * kPageSize;
            all_buffers[i] = {layer_ptr};
            all_sizes[i] = {kPageSize};
            all_src_offsets[i] = {layer * kPageSize};
        }
        auto get_rcs = py_client_->batch_get_into_multi_buffer_ranges(
            keys, all_buffers, all_sizes, all_src_offsets);
        ASSERT_EQ(get_rcs.size(), kNumKeys);
        for (auto rc : get_rcs) {
            EXPECT_EQ(rc, static_cast<int>(kPageSize));
        }
    }

    EXPECT_EQ(py_client_->batch_get_session_end(keys), 0);
    EXPECT_EQ(dst_data, src_data);

    // Revoke path: start then revoke without end.
    std::vector<std::string> revoke_keys = {"session_revoke_0"};
    std::vector<size_t> revoke_sizes = {kObjectSize};
    auto revoke_start =
        py_client_->batch_put_session_start(revoke_keys, revoke_sizes);
    ASSERT_EQ(revoke_start.size(), 1);
    EXPECT_EQ(revoke_start[0], 0);
    auto revoke_rcs = py_client_->batch_put_session_revoke(revoke_keys);
    ASSERT_EQ(revoke_rcs.size(), 1);
    EXPECT_EQ(revoke_rcs[0], 0);
    auto missing = py_client_->batch_get_session_start(revoke_keys);
    ASSERT_EQ(missing.size(), 1);
    EXPECT_LT(missing[0], 0);

    ASSERT_EQ(py_client_->unregister_buffer(src_data.data()), 0);
    ASSERT_EQ(py_client_->unregister_buffer(dst_data.data()), 0);
}

TEST_F(RealClientTest, ExplicitWriteRecordsSuccessfulBytesPerCall) {
    ScopedEnvVar memcpy_disabled("MC_STORE_MEMCPY", "0");
    ScopedEnvVar metrics_enabled("MC_STORE_CLIENT_METRIC", "1");
    ASSERT_NO_FATAL_FAILURE(StartMasterAndSetupClient());
    std::string source(8, 'W');
    std::string destination(source.size(), '?');
    ASSERT_EQ(py_client_->register_buffer(source.data(), source.size()), 0);
    ASSERT_EQ(
        py_client_->register_buffer(destination.data(), destination.size()), 0);
    ReplicateConfig config;
    config.replica_num = 1;
    config.dfs_replica_num = 0;
    const auto first =
        py_client_->batch_put_from_multi_buffers_with_policy(
            {"policy_present"}, {{source.data()}}, {{source.size()}}, config);
    ASSERT_EQ(first, (std::vector<int>{0}));
    const auto second =
        py_client_->batch_put_from_multi_buffers_with_policy(
            {"policy_present", "policy_new"},
            {{source.data()}, {source.data()}},
            {{source.size()}, {source.size()}}, config);
    ASSERT_EQ(second, (std::vector<int>{0, 0}));
    EXPECT_EQ(py_client_->batch_get_into_multi_buffers(
                  {"policy_new"}, {{destination.data()}},
                  {{destination.size()}}, false),
              (std::vector<int>{static_cast<int>(source.size())}));
    EXPECT_EQ(destination, source);
    auto metrics = py_client_->client_->SerializeMetrics();
    ASSERT_TRUE(metrics);
    const auto value = [&](const std::string& name) {
        size_t pos = metrics->find(name + "{");
        while (pos != std::string::npos) {
            const auto line =
                metrics->substr(pos, metrics->find('\n', pos) - pos);
            if (line.find("op_name=\"batch_put_from_multi_buffers_with_"
                          "policy\"") != std::string::npos) {
                return std::stod(line.substr(line.rfind('}') + 1));
            }
            pos = metrics->find(name + "{", pos + 1);
        }
        return -1.0;
    };
    EXPECT_DOUBLE_EQ(value("mooncake_transfer_write_operation_count"), 2.0);
    EXPECT_DOUBLE_EQ(value("mooncake_transfer_write_operation_bytes"), 24.0);
    EXPECT_EQ(py_client_->unregister_buffer(source.data()), 0);
    EXPECT_EQ(py_client_->unregister_buffer(destination.data()), 0);
}

TEST_F(RealClientTest, ExplicitReadPlanFlagsOverrideEnvironment) {
    ScopedEnvVar adaptive_env("MOONCAKE_READ_PLAN_ADAPTIVE_SOURCE", "0");
    ScopedEnvVar pipeline_env("MOONCAKE_READ_PLAN_PIPELINE", "1");
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));
    ASSERT_EQ(py_client_->setup_real("localhost:17817", "P2PHANDSHAKE",
                                     16 * 1024 * 1024, 16 * 1024 * 1024, "tcp",
                                     "", master_.master_address()),
              0);
    const std::string key = "explicit_read_plan";
    const std::string source = "abcdefgh";
    std::string destination(source.size(), '?');
    ASSERT_EQ(py_client_->put(key, source), 0);
    ASSERT_EQ(
        py_client_->register_buffer(destination.data(), destination.size()), 0);
    ASSERT_EQ(py_client_->batch_get_session_start({key})[0], 0);
    const auto make_layouts = [&] {
        return std::vector<ReadLayout>{ReadLayout{
            std::vector<std::string>{key}, std::vector<size_t>{0}, true,
            std::vector<std::vector<ReadComponent>>{
                {{reinterpret_cast<size_t>(destination.data()), 0, 4, 0}},
                {{reinterpret_cast<size_t>(destination.data()) + 4, 0, 4,
                  4}}}}};
    };
    for (bool adaptive : {true, false}) {
        setenv("MOONCAKE_READ_PLAN_ADAPTIVE_SOURCE", adaptive ? "0" : "1", 1);
        std::fill(destination.begin(), destination.end(), '?');
        ReadPlan plan(py_client_, make_layouts(), 2, false, true, true,
                      adaptive, false);
        ASSERT_NO_THROW(plan.run());
        EXPECT_EQ(destination, source);
        EXPECT_EQ(plan.stats()[0], adaptive ? 2u : 1u);
    }
    setenv("MOONCAKE_READ_PLAN_ADAPTIVE_SOURCE", "0", 1);
    std::fill(destination.begin(), destination.end(), '?');
    ReadPlan defaults(py_client_, make_layouts(), 2, false, true, true);
    ASSERT_NO_THROW(defaults.run());
    EXPECT_EQ(destination, source);
    EXPECT_EQ(defaults.stats()[0], 2u);
    EXPECT_EQ(py_client_->batch_get_session_end({key}), 0);
    EXPECT_EQ(py_client_->unregister_buffer(destination.data()), 0);
}

TEST_F(RealClientTest, ReadPlanBorrowsGetSession) {
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));
    master_address_ = master_.master_address();
    const std::string rdma_devices = (FLAGS_protocol == std::string("rdma"))
                                         ? FLAGS_device_name
                                         : std::string("");
    ASSERT_EQ(py_client_->setup_real("localhost:17816", "P2PHANDSHAKE",
                                     16 * 1024 * 1024, 16 * 1024 * 1024,
                                     FLAGS_protocol, rdma_devices,
                                     master_address_),
              0);

    const std::string key = "read_plan_borrowed_session";
    std::string source = "borrowed-session-data";
    std::string destination(source.size(), '?');
    ASSERT_EQ(py_client_->put(key, source), 0);
    ASSERT_EQ(py_client_->register_buffer(destination.data(),
                                          destination.size()),
              0);
    ASSERT_EQ(py_client_->batch_get_session_start({key})[0], 0);

    std::vector<ReadLayout> layouts;
    layouts.emplace_back(
        std::vector<std::string>{key}, std::vector<size_t>{0}, true,
        std::vector<std::vector<ReadComponent>>{{ReadComponent{
            reinterpret_cast<size_t>(destination.data()), 0,
            destination.size(), 0}}});
    ReadPlan plan(py_client_, std::move(layouts), 1, false, false, true);
    EXPECT_NO_THROW(plan.run());
    EXPECT_EQ(destination, source);

    // The caller-owned session survives the plan and can service another read.
    std::fill(destination.begin(), destination.end(), '?');
    auto result = py_client_->batch_get_into_multi_buffer_ranges(
        {key}, {{destination.data()}}, {{destination.size()}}, {{0}});
    ASSERT_EQ(result.size(), 1);
    EXPECT_EQ(result[0], static_cast<int>(destination.size()));
    EXPECT_EQ(destination, source);
    EXPECT_EQ(py_client_->batch_get_session_end({key}), 0);
    EXPECT_EQ(py_client_->unregister_buffer(destination.data()), 0);
}

// Issue #3658: read SSD-only keys through a separate TCP client.
TEST_F(RealClientTest, TestGetSessionRangesFromSsdOffload) {
    ScopedEnvVar heartbeat("MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS", "1");
    ScopedEnvVar storage_backend("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR",
                                 "bucket_storage_backend");
    ScopedEnvVar bucket_keys("MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT", "1");
    char path[] = "/tmp/mooncake_ssd_session_XXXXXX";
    ASSERT_NE(mkdtemp(path), nullptr);
    ssd_path_ = path;
    constexpr int kLeaseMs = 1000;
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder()
                                  .set_enable_offload(true)
                                  .set_default_kv_lease_ttl(kLeaseMs)
                                  .build()));
    master_address_ = master_.master_address();
    const std::string owner = "localhost:17822";
    ASSERT_EQ(py_client_->setup_real(
                  owner, "P2PHANDSHAKE", 16 * 1024 * 1024, 16 * 1024 * 1024,
                  "tcp", "", master_address_, nullptr, "", true, ssd_path_),
              0);
    auto reader = RealClient::create();
    ASSERT_EQ(reader->setup_real("localhost:17823", "P2PHANDSHAKE", 0, 0, "tcp",
                                 "", master_address_),
              0);

    constexpr size_t kPageSize = 64;
    constexpr size_t kObjectSize = 4 * kPageSize;
    const std::vector<std::string> keys = {"session_ssd_0", "session_ssd_1",
                                           "session_memory"};
    std::string src(kObjectSize * keys.size(), '\0');
    std::string dst(src.size(), 'Z');
    for (size_t i = 0; i < src.size(); ++i) {
        src[i] = static_cast<char>(i % 251);
    }
    ASSERT_EQ(reader->register_buffer(dst.data(), dst.size()), 0);
    for (size_t i = 0; i < keys.size(); ++i) {
        ASSERT_EQ(py_client_->put(
                      keys[i], std::span<const char>(
                                   src.data() + i * kObjectSize, kObjectSize)),
                  0);
    }

    const std::vector<std::string> ssd_keys(keys.begin(), keys.begin() + 2);
    for (const auto& key : ssd_keys) {
        bool ready = false;
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(10);
        while (!ready && std::chrono::steady_clock::now() < deadline) {
            for (const auto& replica : py_client_->get_replica_desc(key)) {
                ready |= replica.is_local_disk_replica() &&
                         replica.status == ReplicaStatus::COMPLETE;
            }
            if (!ready)
                std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
        ASSERT_TRUE(ready) << key;
    }
    // Querying above granted a lease; wait for it before clearing MEMORY.
    std::this_thread::sleep_for(std::chrono::milliseconds(kLeaseMs + 50));
    ASSERT_EQ(py_client_->batch_replica_clear(ssd_keys, owner).size(),
              ssd_keys.size());
    for (const auto& key : ssd_keys) {
        const auto replicas = py_client_->get_replica_desc(key);
        ASSERT_EQ(replicas.size(), 1u);
        ASSERT_TRUE(replicas.front().is_local_disk_replica());
    }
    ASSERT_EQ(reader->batch_get_session_start(keys), std::vector<int>(3, 0));

    auto read_ranges = [&](const std::vector<size_t>& offsets,
                           const std::vector<size_t>& sizes) {
        std::fill(dst.begin(), dst.end(), 'Z');
        std::string expected(dst);
        std::vector<std::vector<void*>> buffers(keys.size());
        size_t total = 0;
        for (size_t j = 0; j < sizes.size(); ++j) {
            for (size_t i = 0; i < keys.size(); ++i) {
                buffers[i].push_back(dst.data() + i * kObjectSize + total);
                expected.replace(i * kObjectSize + total, sizes[j], src,
                                 i * kObjectSize + offsets[j], sizes[j]);
            }
            total += sizes[j];
        }
        const auto before = reader->get_offload_rpc_read_count();
        EXPECT_EQ(reader->batch_get_into_multi_buffer_ranges(
                      keys, buffers,
                      std::vector<std::vector<size_t>>(keys.size(), sizes),
                      std::vector<std::vector<size_t>>(keys.size(), offsets)),
                  std::vector<int>(keys.size(), total));
        EXPECT_EQ(reader->get_offload_rpc_read_count(), before + 1);
        EXPECT_EQ(dst, expected);
    };
    read_ranges({0, kPageSize, 2 * kPageSize, 3 * kPageSize},
                {kPageSize, kPageSize, kPageSize, kPageSize});
    read_ranges({kPageSize}, {kPageSize});            // Non-tail partial read.
    read_ranges({2 * kPageSize, 7, 9}, {16, 16, 8});  // Unordered, overlapping.

    // Repeated SSD keys must fill each destination without duplicate reads.
    const auto before_duplicate = reader->get_offload_rpc_read_count();
    EXPECT_EQ(reader->batch_get_into_multi_buffer_ranges(
                  {keys[0], keys[0]}, {{dst.data()}, {dst.data() + kPageSize}},
                  {{kPageSize}, {kPageSize}}, {{0}, {2 * kPageSize}}),
              std::vector<int>(2, kPageSize));
    EXPECT_EQ(reader->get_offload_rpc_read_count(), before_duplicate + 1);
    EXPECT_EQ(dst.substr(0, kPageSize), src.substr(0, kPageSize));
    EXPECT_EQ(dst.substr(kPageSize, kPageSize),
              src.substr(2 * kPageSize, kPageSize));

    // Invalid entries must not prevent valid entries in the batch from reading.
    const int invalid = static_cast<int>(toInt(ErrorCode::INVALID_PARAMS));
    EXPECT_EQ(
        reader->batch_get_into_multi_buffer_ranges(
            keys, {{dst.data()}, {dst.data()}, {dst.data() + kObjectSize}},
            {{kPageSize}, {kPageSize}, {kPageSize}},
            {{std::numeric_limits<size_t>::max()}, {0}, {kObjectSize}}),
        (std::vector<int>{invalid, kPageSize, invalid}));
    const auto before_empty = reader->get_offload_rpc_read_count();
    EXPECT_EQ(reader->batch_get_into_multi_buffer_ranges(
                  {keys[0], keys[1]}, {{}, {nullptr}}, {{}, {1}}, {{}, {0}}),
              (std::vector<int>{0, invalid}));
    EXPECT_EQ(reader->get_offload_rpc_read_count(), before_empty);

    std::this_thread::sleep_for(std::chrono::milliseconds(kLeaseMs + 50));
    EXPECT_EQ(
        reader->batch_get_into_multi_buffer_ranges({keys[0]}, {{dst.data()}},
                                                   {{1}}, {{0}}),
        (std::vector<int>{static_cast<int>(toInt(ErrorCode::SESSION_RANGE_LEASE_EXPIRED))}));
    EXPECT_EQ(reader->batch_get_session_end(keys), 0);
    EXPECT_EQ(reader->batch_get_into_multi_buffer_ranges(
                  {keys[1]}, {{dst.data()}}, {{1}}, {{0}}),
              (std::vector<int>{invalid}));
    ASSERT_EQ(reader->unregister_buffer(dst.data()), 0);
    EXPECT_EQ(reader->tearDownAll(), 0);
}

// Abnormal put/get session cases. See check table in PR / review notes.
TEST_F(RealClientTest, TestPutGetSessionAbnormal) {
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()))
        << "Failed to start in-proc master";
    master_address_ = master_.master_address();

    const std::string rdma_devices = (FLAGS_protocol == std::string("rdma"))
                                         ? FLAGS_device_name
                                         : std::string("");
    ASSERT_EQ(
        py_client_->setup_real("localhost:17815", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024,
                               FLAGS_protocol, rdma_devices, master_address_),
        0);

    constexpr size_t kPage = 64;
    constexpr size_t kObjectSize = kPage * 2;
    const int kInvalidParams =
        static_cast<int>(toInt(ErrorCode::INVALID_PARAMS));

    std::string buf(kObjectSize, 'x');
    ASSERT_EQ(py_client_->register_buffer(buf.data(), buf.size()), 0);

    EXPECT_TRUE(py_client_->batch_get_session_start({}).empty());
    EXPECT_TRUE(
        py_client_->batch_get_into_multi_buffer_ranges({}, {}, {}, {}).empty());
    EXPECT_EQ(py_client_->batch_get_session_end({}), 0);
    EXPECT_EQ(py_client_->batch_get_into_multi_buffer_ranges(
                  {"outer_arity_get"}, {}, {}, {}),
              std::vector<int>{kInvalidParams});

    // --- Put: ranges/end/revoke without start ---
    {
        std::vector<std::string> keys = {"no_put_session"};
        auto ranges = py_client_->batch_put_from_multi_buffer_ranges(
            keys, {{buf.data()}}, {{kPage}}, {{0}});
        ASSERT_EQ(ranges.size(), 1);
        EXPECT_EQ(ranges[0], kInvalidParams);

        auto end_rcs = py_client_->batch_put_session_end(keys);
        ASSERT_EQ(end_rcs.size(), 1);
        EXPECT_EQ(end_rcs[0], kInvalidParams);

        auto revoke_rcs = py_client_->batch_put_session_revoke(keys);
        ASSERT_EQ(revoke_rcs.size(), 1);
        EXPECT_EQ(revoke_rcs[0], kInvalidParams);
    }

    // --- Put: keys/sizes mismatch ---
    {
        auto rcs =
            py_client_->batch_put_session_start({"a", "b"}, {kObjectSize});
        ASSERT_EQ(rcs.size(), 2);
        EXPECT_EQ(rcs[0], kInvalidParams);
        EXPECT_EQ(rcs[1], kInvalidParams);
    }

    // --- Put: duplicate start ---
    {
        std::vector<std::string> keys = {"dup_put"};
        auto first = py_client_->batch_put_session_start(keys, {kObjectSize});
        ASSERT_EQ(first.size(), 1);
        EXPECT_EQ(first[0], 0);
        auto second = py_client_->batch_put_session_start(keys, {kObjectSize});
        ASSERT_EQ(second.size(), 1);
        EXPECT_EQ(second[0], kInvalidParams);
        EXPECT_EQ(py_client_->batch_put_session_revoke(keys)[0], 0);
    }

    // --- Put: range overflow past object_size ---
    {
        std::vector<std::string> keys = {"overflow_put"};
        ASSERT_EQ(py_client_->batch_put_session_start(keys, {kObjectSize})[0],
                  0);
        auto overflow = py_client_->batch_put_from_multi_buffer_ranges(
            keys, {{buf.data()}}, {{kPage}},
            {{kObjectSize}});  // offset == size
        ASSERT_EQ(overflow.size(), 1);
        EXPECT_EQ(overflow[0], kInvalidParams);
        EXPECT_EQ(py_client_->batch_put_session_revoke(keys)[0], 0);
    }

    // --- Put: buffer/size/offset arity mismatch ---
    {
        std::vector<std::string> keys = {"arity_put"};
        ASSERT_EQ(py_client_->batch_put_session_start(keys, {kObjectSize})[0],
                  0);
        auto bad = py_client_->batch_put_from_multi_buffer_ranges(
            keys, {{buf.data(), buf.data() + kPage}}, {{kPage}}, {{0}});
        ASSERT_EQ(bad.size(), 1);
        EXPECT_EQ(bad[0], kInvalidParams);
        EXPECT_EQ(py_client_->batch_put_session_revoke(keys)[0], 0);
    }

    // --- Put: end clears session; second end fails ---
    {
        std::vector<std::string> keys = {"put_end_once"};
        ASSERT_EQ(py_client_->batch_put_session_start(keys, {kObjectSize})[0],
                  0);
        ASSERT_EQ(py_client_->batch_put_from_multi_buffer_ranges(
                      keys, {{buf.data()}}, {{kObjectSize}}, {{0}})[0],
                  static_cast<int>(kObjectSize));
        EXPECT_EQ(py_client_->batch_put_session_end(keys)[0], 0);
        EXPECT_EQ(py_client_->batch_put_session_end(keys)[0], kInvalidParams);
        // ranges after end also fail
        EXPECT_EQ(py_client_->batch_put_from_multi_buffer_ranges(
                      keys, {{buf.data()}}, {{kPage}}, {{0}})[0],
                  kInvalidParams);
    }

    // --- Get: ranges without start ---
    {
        std::vector<std::string> keys = {"no_get_session"};
        auto ranges = py_client_->batch_get_into_multi_buffer_ranges(
            keys, {{buf.data()}}, {{kPage}}, {{0}});
        ASSERT_EQ(ranges.size(), 1);
        EXPECT_EQ(ranges[0], kInvalidParams);
        auto prefetch = py_client_->batch_get_session_prefetch(keys);
        ASSERT_EQ(prefetch.size(), 1);
        EXPECT_EQ(prefetch[0], kInvalidParams);
    }

    // --- Get: start on missing object ---
    {
        auto rcs = py_client_->batch_get_session_start({"missing_obj"});
        ASSERT_EQ(rcs.size(), 1);
        EXPECT_LT(rcs[0], 0);
    }

    // --- Get: end clears session; ranges after end fail ---
    {
        std::vector<std::string> keys = {"put_end_once"};  // exists from above
        auto start = py_client_->batch_get_session_start(keys);
        ASSERT_EQ(start.size(), 1);
        EXPECT_EQ(start[0], 0);
        EXPECT_EQ(py_client_->batch_get_session_end(keys), 0);
        auto after_end = py_client_->batch_get_into_multi_buffer_ranges(
            keys, {{buf.data()}}, {{kPage}}, {{0}});
        ASSERT_EQ(after_end.size(), 1);
        EXPECT_EQ(after_end[0], kInvalidParams);
    }

    // --- Get: arity mismatch while session exists ---
    {
        std::vector<std::string> keys = {"put_end_once"};
        ASSERT_EQ(py_client_->batch_get_session_start(keys)[0], 0);
        auto bad = py_client_->batch_get_into_multi_buffer_ranges(
            keys, {{buf.data()}}, {{kPage, kPage}}, {{0}});
        ASSERT_EQ(bad.size(), 1);
        EXPECT_EQ(bad[0], kInvalidParams);
        EXPECT_EQ(py_client_->batch_get_session_end(keys), 0);
    }

    // --- Get: session range path propagates a local disk RPC failure ---
    {
        const std::string key = "unreachable_local_disk_session";
        Replica::Descriptor replica;
        LocalDiskDescriptor local_disk;
        local_disk.object_size = kObjectSize;
        local_disk.transport_endpoint = "unused-test-endpoint";
        replica.descriptor_variant = std::move(local_disk);
        replica.status = ReplicaStatus::COMPLETE;
        std::vector<Replica::Descriptor> replicas;
        replicas.push_back(std::move(replica));
        py_client_->get_sessions_.emplace(
            key,
            QueryResult(std::move(replicas), std::chrono::steady_clock::now() +
                                                 std::chrono::minutes(1)));

        const auto unsupported = py_client_->batch_get_into_multi_buffer_ranges(
            {key}, {{buf.data()}}, {{kPage}}, {{0}});
        ASSERT_EQ(unsupported.size(), 1);
        EXPECT_EQ(unsupported[0], static_cast<int>(toInt(ErrorCode::RPC_FAIL)));
        EXPECT_EQ(py_client_->batch_get_session_end({key}), 0);
    }

    ASSERT_EQ(py_client_->unregister_buffer(buf.data()), 0);
}

// Put session must survive BatchPutEnd failure so caller can retry end/revoke.
TEST_F(RealClientTest, TestPutSessionKeptAfterEndFailure) {
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()))
        << "Failed to start in-proc master";
    master_address_ = master_.master_address();

    const std::string rdma_devices = (FLAGS_protocol == std::string("rdma"))
                                         ? FLAGS_device_name
                                         : std::string("");
    ASSERT_EQ(
        py_client_->setup_real("localhost:17817", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024,
                               FLAGS_protocol, rdma_devices, master_address_),
        0);

    constexpr size_t kSize = 128;
    const int kObjectNotFound =
        static_cast<int>(toInt(ErrorCode::OBJECT_NOT_FOUND));
    const int kInvalidParams =
        static_cast<int>(toInt(ErrorCode::INVALID_PARAMS));

    std::vector<std::string> keys = {"session_end_fail_keep"};
    ASSERT_EQ(py_client_->batch_put_session_start(keys, {kSize})[0], 0);

    // Drop Master reservation while keeping the local put session.
    ASSERT_NE(py_client_->client_, nullptr);
    auto revoked = py_client_->client_->BatchPutRevoke(keys, ReplicaType::ALL);
    ASSERT_EQ(revoked.size(), 1u);
    ASSERT_TRUE(revoked[0].has_value());

    auto end1 = py_client_->batch_put_session_end(keys);
    ASSERT_EQ(end1.size(), 1u);
    EXPECT_EQ(end1[0], kObjectNotFound)
        << "end should surface Master OBJECT_NOT_FOUND";

    // Session must still exist: second end is not INVALID_PARAMS.
    auto end2 = py_client_->batch_put_session_end(keys);
    ASSERT_EQ(end2.size(), 1u);
    EXPECT_EQ(end2[0], kObjectNotFound)
        << "put session should be kept after end failure";

    // Revoke clears the local session even when Master object is already gone.
    auto revoke_rcs = py_client_->batch_put_session_revoke(keys);
    ASSERT_EQ(revoke_rcs.size(), 1u);
    EXPECT_EQ(revoke_rcs[0], 0);
    EXPECT_EQ(py_client_->batch_put_session_end(keys)[0], kInvalidParams);
    EXPECT_EQ(py_client_->batch_put_session_revoke(keys)[0], kInvalidParams);
}

// Reliable NoF configs cannot be finalized by the session put path.
TEST_F(RealClientTest, TestPutSessionStartRejectsReliableNofConfig) {
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()))
        << "Failed to start in-proc master";
    master_address_ = master_.master_address();

    const std::string rdma_devices = (FLAGS_protocol == std::string("rdma"))
                                         ? FLAGS_device_name
                                         : std::string("");
    ASSERT_EQ(
        py_client_->setup_real("localhost:17819", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024,
                               FLAGS_protocol, rdma_devices, master_address_),
        0);

    const int kInvalidParams =
        static_cast<int>(toInt(ErrorCode::INVALID_PARAMS));
    ReplicateConfig config;
    config.replica_num = 1;
    config.nof_replica_num = 2;  // RELIABLE_MULTI_REPLICA

    auto rcs =
        py_client_->batch_put_session_start({"reliable_nof"}, {128}, config);
    ASSERT_EQ(rcs.size(), 1u);
    EXPECT_EQ(rcs[0], kInvalidParams);
}

// Session put never writes DFS, so DFS configs must not reserve anything.
TEST_F(RealClientTest, TestPutSessionStartRejectsDfsConfig) {
    // Enable DFS so the master would accept the DFS reservation if the client
    // forwarded it.
    ScopedEnvVar enable_dfs("MOONCAKE_ENABLE_DFS", "1");
    ScopedEnvVar storage_backend("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR",
                                 "distributed_storage_backend");
    ScopedEnvVar local_buffer("MOONCAKE_OFFLOAD_LOCAL_BUFFER_SIZE_BYTES",
                              "16777216");
    ScopedEnvVar unified_buffer("MC_STORE_DFS_UNIFIED_BUFFER_SIZE_BYTES", "0");
    ScopedEnvVar dfs_adapter("MOONCAKE_DFS_FS_ADAPTER", "posix");
    ScopedEnvVar dfs_allocator("MOONCAKE_DFS_ALLOCATOR_TYPE", "bucket");
    ScopedEnvVar dfs_shards("MOONCAKE_DFS_SHARD_COUNT", "1");
    ScopedEnvVar dfs_capacity("MOONCAKE_DFS_SHARD_CAPACITY", "16777216");
    ScopedEnvVar dfs_alignment("MOONCAKE_DFS_ALIGNMENT", "4096");
    ScopedEnvVar dfs_eviction("MOONCAKE_DFS_EVICTION_ENABLED", "0");
    ScopedEnvVar dfs_deferred_free("MOONCAKE_DFS_DEFERRED_FREE_SECONDS", "0");
    ScopedEnvVar dfs_single_tenant("MOONCAKE_DFS_SINGLE_TENANT", "true");

    char path[] = "/tmp/mooncake_session_dfs_reject_XXXXXX";
    const char* created = mkdtemp(path);
    ASSERT_NE(created, nullptr);
    ssd_path_ = created;
    ScopedEnvVar dfs_root("MOONCAKE_DFS_ROOT_DIR", ssd_path_.c_str());
    ScopedEnvVar dfs_allowed_fs_types("MOONCAKE_DFS_ALLOWED_FS_TYPES",
                                      ReadDfsFilesystemType(ssd_path_).c_str());

    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()))
        << "Failed to start in-proc master";
    master_address_ = master_.master_address();
    ASSERT_EQ(
        py_client_->setup_real("localhost:17825", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024, "tcp", "",
                               master_address_, nullptr, "", true, ssd_path_),
        0);

    const int kInvalidParams =
        static_cast<int>(toInt(ErrorCode::INVALID_PARAMS));
    struct TestCase {
        std::string name;
        size_t replica_num;
    };
    const std::vector<TestCase> test_cases = {
        {.name = "memory_and_dfs", .replica_num = 1},
        {.name = "dfs_only", .replica_num = 0},
    };
    for (const auto& test_case : test_cases) {
        SCOPED_TRACE(test_case.name);
        const std::string key = "session_dfs_" + test_case.name;
        ReplicateConfig config;
        config.replica_num = test_case.replica_num;
        config.dfs_replica_num = 1;

        auto rcs = py_client_->batch_put_session_start({key}, {128}, config);
        ASSERT_EQ(rcs.size(), 1u);
        EXPECT_EQ(rcs[0], kInvalidParams);
        // Rejected before PutStart: no local session to revoke.
        EXPECT_EQ(py_client_->batch_put_session_revoke({key})[0],
                  kInvalidParams);
        EXPECT_EQ(py_client_->isExist(key), 0);
    }

    // A leftover PutStart reservation would make this start fail with
    // OBJECT_ALREADY_EXISTS until the discard timeout.
    const std::string key = "session_dfs_memory_and_dfs";
    std::string src(128, 'D');
    ASSERT_EQ(py_client_->register_buffer(src.data(), src.size()), 0);
    ASSERT_EQ(py_client_->batch_put_session_start({key}, {src.size()})[0], 0);
    ASSERT_EQ(py_client_->batch_put_from_multi_buffer_ranges(
                  {key}, {{src.data()}}, {{src.size()}}, {{0}})[0],
              static_cast<int>(src.size()));
    ASSERT_EQ(py_client_->batch_put_session_end({key})[0], 0);
    EXPECT_EQ(py_client_->isExist(key), 1);
    ASSERT_EQ(py_client_->unregister_buffer(src.data()), 0);
}

// Skip existing sessions while keeping every per-key field aligned.
TEST_F(RealClientTest, TestPutSessionStartFiltersSessionGroupAndHcaHints) {
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()))
        << "Failed to start in-proc master";
    master_address_ = master_.master_address();

    const std::string rdma_devices = (FLAGS_protocol == std::string("rdma"))
                                         ? FLAGS_device_name
                                         : std::string("");
    ASSERT_EQ(
        py_client_->setup_real("localhost:17820", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024,
                               FLAGS_protocol, rdma_devices, master_address_),
        0);

    constexpr size_t kSize = 128;
    const int kInvalidParams =
        static_cast<int>(toInt(ErrorCode::INVALID_PARAMS));

    ReplicateConfig first_config;
    first_config.group_ids = std::vector<std::string>{"group_a"};
    first_config.session_ids = std::vector<std::string>{"session_a"};
    first_config.per_key_preferred_hca_names =
        std::vector<std::vector<std::string>>{{"mlx5_0"}};
    ASSERT_EQ(py_client_->batch_put_session_start({"group_key_a"}, {kSize},
                                                  first_config)[0],
              0);

    ReplicateConfig batch_config;
    batch_config.group_ids = std::vector<std::string>{"group_a", "group_b"};
    batch_config.session_ids =
        std::vector<std::string>{"session_a", "session_b"};
    batch_config.per_key_preferred_hca_names =
        std::vector<std::vector<std::string>>{{"mlx5_0"}, {"mlx5_1"}};
    auto rcs = py_client_->batch_put_session_start(
        {"group_key_a", "group_key_b"}, {kSize, kSize}, batch_config);
    ASSERT_EQ(rcs.size(), 2u);
    EXPECT_EQ(rcs[0], kInvalidParams) << "existing session should be skipped";
    EXPECT_EQ(rcs[1], 0) << "filtered metadata must match remaining keys";

    auto revoke_rcs =
        py_client_->batch_put_session_revoke({"group_key_a", "group_key_b"});
    ASSERT_EQ(revoke_rcs.size(), 2u);
    EXPECT_EQ(revoke_rcs[0], 0);
    EXPECT_EQ(revoke_rcs[1], 0);
}

// Session put finalizes MEMORY only; complete object must be readable.
TEST_F(RealClientTest, TestPutSessionEndCompletesMemoryReplica) {
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()))
        << "Failed to start in-proc master";
    master_address_ = master_.master_address();

    const std::string rdma_devices = (FLAGS_protocol == std::string("rdma"))
                                         ? FLAGS_device_name
                                         : std::string("");
    ASSERT_EQ(
        py_client_->setup_real("localhost:17818", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024,
                               FLAGS_protocol, rdma_devices, master_address_),
        0);

    constexpr size_t kSize = 256;
    std::string src(kSize, 'P');
    std::string dst(kSize, 'Q');
    ASSERT_EQ(py_client_->register_buffer(src.data(), src.size()), 0);
    ASSERT_EQ(py_client_->register_buffer(dst.data(), dst.size()), 0);

    std::vector<std::string> keys = {"session_memory_end"};
    ASSERT_EQ(py_client_->batch_put_session_start(keys, {kSize})[0], 0);
    ASSERT_EQ(py_client_->batch_put_from_multi_buffer_ranges(
                  keys, {{src.data()}}, {{kSize}}, {{0}})[0],
              static_cast<int>(kSize));
    ASSERT_EQ(py_client_->batch_put_session_end(keys)[0], 0);

    auto descs = py_client_->get_replica_desc(keys[0]);
    ASSERT_EQ(descs.size(), 1u);
    EXPECT_TRUE(descs[0].is_memory_replica());
    EXPECT_EQ(descs[0].status, ReplicaStatus::COMPLETE);

    ASSERT_EQ(py_client_->batch_get_session_start(keys)[0], 0);
    ASSERT_EQ(py_client_->batch_get_into_multi_buffer_ranges(
                  keys, {{dst.data()}}, {{kSize}}, {{0}})[0],
              static_cast<int>(kSize));
    EXPECT_EQ(py_client_->batch_get_session_end(keys), 0);
    EXPECT_EQ(dst, src);

    ASSERT_EQ(py_client_->unregister_buffer(src.data()), 0);
    ASSERT_EQ(py_client_->unregister_buffer(dst.data()), 0);
}

TEST_F(RealClientTest, SessionStartAndRefreshReportTheirLeaseStages) {
    ASSERT_TRUE(master_.Start(
        InProcMasterConfigBuilder().set_default_kv_lease_ttl(0).build()));
    ASSERT_EQ(py_client_->setup_real("localhost:17838", "P2PHANDSHAKE",
                                     16 * 1024 * 1024, 16 * 1024 * 1024, "tcp",
                                     "", master_.master_address()),
              0);
    const std::string key = "session_stage_expiry";
    ASSERT_EQ(py_client_->put(key, std::string(128, 'S')), 0);
    EXPECT_EQ(py_client_->batch_get_session_start({key}),
              std::vector<int>{toInt(ErrorCode::SESSION_START_LEASE_EXPIRED)});
    EXPECT_TRUE(py_client_->get_sessions_.empty());

    auto query = py_client_->client_->Query(key);
    ASSERT_TRUE(query);
    py_client_->get_sessions_.emplace(key, *query);
    EXPECT_EQ(py_client_->batch_get_session_refresh({key}),
              std::vector<int>{
                  toInt(ErrorCode::SESSION_REFRESH_QUERY_LEASE_EXPIRED)});
    EXPECT_TRUE(py_client_->get_sessions_.empty());
}

TEST_F(RealClientTest, SessionMemoryCompletionStillExpiresAndRecordsFailure) {
    ScopedEnvVar metrics("MC_STORE_CLIENT_METRIC", "1");
    StartMasterAndSetupClient();
    const std::string key = "session_memory_completion_expiry";
    const std::string source(128, 'M');
    std::string destination(source.size(), '\0');
    ASSERT_EQ(py_client_->put(key, source), 0);
    ASSERT_EQ(
        py_client_->register_buffer(destination.data(), destination.size()), 0);
    ASSERT_EQ(py_client_->batch_get_session_start({key}), std::vector<int>{0});
    std::vector<int> results{0};
    SessionRangeReadContext context;
    context.record_access = true;
    auto requests = py_client_->prepare_session_range_read_requests(
        {key}, {{destination.data()}}, {{destination.size()}}, {{0}}, results,
        context);
    ASSERT_EQ(requests.size(), 1u);
    requests[0].lease_deadline = std::chrono::steady_clock::now();
    py_client_->execute_session_memory_range_reads(requests, results);
    EXPECT_EQ(results, std::vector<int>{toInt(
                           ErrorCode::SESSION_MEMORY_TRANSFER_LEASE_EXPIRED)});
    EXPECT_EQ(destination, source);
    EXPECT_TRUE(py_client_->get_sessions_.empty());
    py_client_->record_session_range_accesses({key}, {{destination.data()}},
                                              {{destination.size()}}, {{0}},
                                              results, context);
    ASSERT_EQ(py_client_->get_session_access_records_.count(key), 1u);
    EXPECT_FALSE(py_client_->get_session_access_records_.at(key).success);
    EXPECT_EQ(py_client_->batch_get_session_end({key}), 0);
    EXPECT_EQ(py_client_->unregister_buffer(destination.data()), 0);
}

// Lease expire on get ranges must drop the cached get session.
TEST_F(RealClientTest, TestGetSessionLeaseExpiredDropsSession) {
    ScopedEnv metrics_env("MC_STORE_CLIENT_METRIC");
    setenv("MC_STORE_CLIENT_METRIC", "1", 1);
    constexpr uint64_t kLeaseTtlMs = 50;
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder()
                                  .set_default_kv_lease_ttl(kLeaseTtlMs)
                                  .build()))
        << "Failed to start in-proc master";
    master_address_ = master_.master_address();

    const std::string rdma_devices = (FLAGS_protocol == std::string("rdma"))
                                         ? FLAGS_device_name
                                         : std::string("");
    ASSERT_EQ(
        py_client_->setup_real("localhost:17816", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024,
                               FLAGS_protocol, rdma_devices, master_address_),
        0);

    constexpr size_t kSize = 128;
    const int kLeaseExpired =
        static_cast<int>(toInt(ErrorCode::SESSION_RANGE_LEASE_EXPIRED));
    const int kInvalidParams =
        static_cast<int>(toInt(ErrorCode::INVALID_PARAMS));

    std::string src(kSize, 'S');
    std::string dst(kSize, 'D');
    ASSERT_EQ(py_client_->register_buffer(src.data(), src.size()), 0);
    ASSERT_EQ(py_client_->register_buffer(dst.data(), dst.size()), 0);

    std::vector<std::string> keys = {"lease_session_key"};
    ASSERT_EQ(py_client_->batch_put_session_start(keys, {kSize})[0], 0);
    ASSERT_EQ(py_client_->batch_put_from_multi_buffer_ranges(
                  keys, {{src.data()}}, {{kSize}}, {{0}})[0],
              static_cast<int>(kSize));
    ASSERT_EQ(py_client_->batch_put_session_end(keys)[0], 0);

    ASSERT_EQ(py_client_->batch_get_session_start(keys)[0], 0);

    // Wait past cached lease_deadline (client-local check; no Master query).
    std::this_thread::sleep_for(std::chrono::milliseconds(kLeaseTtlMs + 50));

    auto expired = py_client_->batch_get_into_multi_buffer_ranges(
        keys, {{dst.data()}}, {{kSize}}, {{0}});
    ASSERT_EQ(expired.size(), 1);
    EXPECT_EQ(expired[0], kLeaseExpired)
        << "get ranges after lease ttl should return "
           "SESSION_RANGE_LEASE_EXPIRED";

    // Session must have been erased: next ranges sees no session.
    auto again = py_client_->batch_get_into_multi_buffer_ranges(
        keys, {{dst.data()}}, {{kSize}}, {{0}});
    ASSERT_EQ(again.size(), 1);
    EXPECT_EQ(again[0], kInvalidParams)
        << "get session should be dropped after LEASE_EXPIRED";

    // get_end is still safe (idempotent erase).
    EXPECT_EQ(py_client_->batch_get_session_end(keys), 0);

    auto metrics = py_client_->client_->SerializeMetrics();
    ASSERT_TRUE(metrics.has_value());
    EXPECT_NE(metrics.value().find(
                  "mooncake_direct_access_total{client_mode=\"real\",source="
                  "\"memory\",result=\"failure\"}"),
              std::string::npos)
        << "the first range lease expiry must be counted as a direct access "
           "failure";

    ASSERT_EQ(py_client_->unregister_buffer(src.data()), 0);
    ASSERT_EQ(py_client_->unregister_buffer(dst.data()), 0);
}

TEST_F(RealClientTest, TestGetSessionRefreshRenewsLease) {
    constexpr uint64_t kLeaseTtlMs = 300;
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder()
                                  .set_default_kv_lease_ttl(kLeaseTtlMs)
                                  .build()));
    master_address_ = master_.master_address();

    const std::string rdma_devices = (FLAGS_protocol == std::string("rdma"))
                                         ? FLAGS_device_name
                                         : std::string("");
    ASSERT_EQ(
        py_client_->setup_real("localhost:17820", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024,
                               FLAGS_protocol, rdma_devices, master_address_),
        0);

    constexpr size_t kSize = 128;
    const int kInvalidParams =
        static_cast<int>(toInt(ErrorCode::INVALID_PARAMS));
    std::string src(kSize, 'R');
    std::string dst(kSize, '?');
    ASSERT_EQ(py_client_->register_buffer(src.data(), src.size()), 0);
    ASSERT_EQ(py_client_->register_buffer(dst.data(), dst.size()), 0);

    const std::vector<std::string> keys = {"refresh_get_session_key"};
    ASSERT_EQ(py_client_->batch_put_session_start(keys, {kSize})[0], 0);
    ASSERT_EQ(py_client_->batch_put_from_multi_buffer_ranges(
                  keys, {{src.data()}}, {{kSize}}, {{0}})[0],
              static_cast<int>(kSize));
    ASSERT_EQ(py_client_->batch_put_session_end(keys)[0], 0);
    ASSERT_EQ(py_client_->batch_get_session_start(keys)[0], 0);
    const auto original_session_start_returned =
        std::chrono::steady_clock::now();
    std::this_thread::sleep_until(
        original_session_start_returned + std::chrono::milliseconds(200));
    auto refresh_rcs = py_client_->batch_get_session_refresh(keys);
    ASSERT_EQ(refresh_rcs.size(), 1u);
    ASSERT_EQ(refresh_rcs[0], 0);
    const auto refresh_completed = std::chrono::steady_clock::now();
    ASSERT_LT(refresh_completed,
              original_session_start_returned +
                  std::chrono::milliseconds(kLeaseTtlMs));

    // Read after the original lease deadline but within the renewed lease.
    std::this_thread::sleep_until(
        original_session_start_returned +
        std::chrono::milliseconds(kLeaseTtlMs + 25));
    EXPECT_GT(std::chrono::steady_clock::now(),
              original_session_start_returned +
                  std::chrono::milliseconds(kLeaseTtlMs));
    auto get_rcs = py_client_->batch_get_into_multi_buffer_ranges(
        keys, {{dst.data()}}, {{kSize}}, {{0}});
    ASSERT_EQ(get_rcs.size(), 1u);
    EXPECT_EQ(get_rcs[0], static_cast<int>(kSize));
    EXPECT_EQ(dst, src);

    EXPECT_EQ(py_client_->batch_get_session_end(keys), 0);
    EXPECT_EQ(py_client_->batch_get_session_refresh(keys)[0], kInvalidParams);
    ASSERT_EQ(py_client_->unregister_buffer(src.data()), 0);
    ASSERT_EQ(py_client_->unregister_buffer(dst.data()), 0);
}

TEST_F(RealClientTest, TestGetSessionDoesNotRecordWhenMetricsDisabled) {
    ScopedEnv metrics_env("MC_STORE_CLIENT_METRIC");
    setenv("MC_STORE_CLIENT_METRIC", "0", 1);
    StartMasterAndSetupClient();
    ASSERT_FALSE(py_client_->client_->MetricsEnabled());

    constexpr size_t kSize = 64;
    std::string src(kSize, 'S');
    std::string dst(kSize, 'D');
    const std::vector<std::string> keys = {"disabled_direct_metrics"};
    ASSERT_EQ(py_client_->register_buffer(src.data(), src.size()), 0);
    ASSERT_EQ(py_client_->register_buffer(dst.data(), dst.size()), 0);
    ASSERT_EQ(py_client_->batch_put_session_start(keys, {kSize})[0], 0);
    ASSERT_EQ(py_client_->batch_put_from_multi_buffer_ranges(
                  keys, {{src.data()}}, {{kSize}}, {{0}})[0],
              static_cast<int>(kSize));
    ASSERT_EQ(py_client_->batch_put_session_end(keys)[0], 0);
    ASSERT_EQ(py_client_->batch_get_session_start(keys)[0], 0);
    ASSERT_EQ(py_client_->batch_get_into_multi_buffer_ranges(
                  keys, {{dst.data()}}, {{kSize}}, {{0}})[0],
              static_cast<int>(kSize));
    EXPECT_EQ(py_client_->batch_get_session_end(keys), 0);
    EXPECT_FALSE(py_client_->client_->SerializeMetrics().has_value());
    EXPECT_EQ(dst, src);
    ASSERT_EQ(py_client_->unregister_buffer(src.data()), 0);
    ASSERT_EQ(py_client_->unregister_buffer(dst.data()), 0);
}

TEST_F(RealClientTest, TestBatchAndNormalGetReplicaDesc) {
    // Start in-proc master
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()))
        << "Failed to start in-proc master";
    master_address_ = master_.master_address();
    LOG(INFO) << "Started in-proc master at " << master_address_;

    // Setup the client
    const std::string rdma_devices = (FLAGS_protocol == std::string("rdma"))
                                         ? FLAGS_device_name
                                         : std::string("");
    ASSERT_EQ(
        py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024,
                               FLAGS_protocol, rdma_devices, master_address_),
        0);

    const std::string test_data =
        "It's a test data for get_allocated_buffer_desc.";
    const std::string key = "mooncake_key";
    // put test_data with replica_config
    std::span<const char> data_span(test_data.data(), test_data.size());
    ReplicateConfig config;
    config.replica_num = 1;
    py_client_->put(key, data_span, config);
    // test get_replica_desc
    std::vector<Replica::Descriptor> desc = py_client_->get_replica_desc(key);
    EXPECT_EQ(desc.size(), 1) << "get_replica_desc should return 1 desc";
    EXPECT_EQ(desc[0].is_memory_replica(), true)
        << "get_replica_desc should return memory replica";

    // test batch_get_replica_desc
    std::vector<std::string> keys = {key};
    std::map<std::string, std::vector<Replica::Descriptor>> desc_map =
        py_client_->batch_get_replica_desc(keys);
    EXPECT_EQ(desc_map[key].size(), 1)
        << "batch_get_replica_desc should return 1 desc";
    EXPECT_EQ(desc_map[key][0].is_memory_replica(), true)
        << "batch_get_replica_desc should return memory replica";

    // test batch_get_replica_desc with error keys
    std::vector<std::string> keys1 = {"test_key_1"};
    std::map<std::string, std::vector<Replica::Descriptor>> desc_map1 =
        py_client_->batch_get_replica_desc(keys1);
    EXPECT_EQ(desc_map1.size(), 0)
        << "batch_get_replica_desc should return empty map when all "
           "keys is invalid";
}

TEST_F(RealClientTest, TestCopyMoveQueryTask) {
    // Start in-proc master
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()))
        << "Failed to start in-proc master";
    master_address_ = master_.master_address();

    const std::string rdma_devices = (FLAGS_protocol == std::string("rdma"))
                                         ? FLAGS_device_name
                                         : std::string("");

    // Setup client 1
    const std::string client1_addr = "localhost:17813";
    ASSERT_EQ(
        py_client_->setup_real(client1_addr, "P2PHANDSHAKE", 16 * 1024 * 1024,
                               16 * 1024 * 1024, FLAGS_protocol, rdma_devices,
                               master_address_),
        0);

    // Setup client 2
    auto py_client2 = RealClient::create();
    const std::string client2_addr = "localhost:17814";
    ASSERT_EQ(
        py_client2->setup_real(client2_addr, "P2PHANDSHAKE", 16 * 1024 * 1024,
                               16 * 1024 * 1024, FLAGS_protocol, rdma_devices,
                               master_address_),
        0);

    const std::string test_data = "Hello, CopyMoveQueryTask!";
    const std::string key = "test_key_copymove";

    // Put data on client 1
    std::span<const char> data_span(test_data.data(), test_data.size());
    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segment = client1_addr;
    ASSERT_EQ(py_client_->put(key, data_span, config), 0);

    auto wait_for_task = [this](const UUID& task_id) {
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(10);
        while (std::chrono::steady_clock::now() < deadline) {
            auto query_res = py_client_->query_task(task_id);
            if (query_res.has_value() &&
                is_finished_status(query_res->status)) {
                return query_res;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
        return py_client_->query_task(task_id);
    };

    // Test create copy task from client 1 to client 2
    auto copy_res = py_client_->create_copy_task(key, {client2_addr});
    ASSERT_TRUE(copy_res.has_value()) << "Copy should return a task ID";
    UUID copy_task_id = copy_res.value();

    auto query_copy_res = wait_for_task(copy_task_id);
    ASSERT_TRUE(query_copy_res.has_value()) << "QueryTask should succeed";
    EXPECT_EQ(query_copy_res->id, copy_task_id);
    EXPECT_EQ(query_copy_res->type, TaskType::REPLICA_COPY);
    EXPECT_EQ(query_copy_res->status, TaskStatus::SUCCESS)
        << query_copy_res->message;

    // Test create move task from client 1 to client 2
    auto move_res =
        py_client_->create_move_task(key, client1_addr, client2_addr);
    ASSERT_TRUE(move_res.has_value()) << "Move should return a task ID";
    UUID move_task_id = move_res.value();

    auto query_move_res = wait_for_task(move_task_id);
    ASSERT_TRUE(query_move_res.has_value()) << "QueryTask should succeed";
    EXPECT_EQ(query_move_res->id, move_task_id);
    EXPECT_EQ(query_move_res->type, TaskType::REPLICA_MOVE);
    EXPECT_EQ(query_move_res->status, TaskStatus::SUCCESS)
        << query_move_res->message;

    py_client2->tearDownAll();
}

TEST_F(RealClientTest, SetupWithConfigDict) {
    // Start in-proc master
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()))
        << "Failed to start in-proc master";
    master_address_ = master_.master_address();
    LOG(INFO) << "Started in-proc master at " << master_address_;

    ConfigDict config;
    auto result = py_client_->setup_internal(config);
    ASSERT_FALSE(result.has_value()) << "Setup with empty config should fail";

    config = MakeConfigDict("localhost:17813", std::to_string(16 * 1024 * 1024),
                            std::to_string(16 * 1024 * 1024));

    result = py_client_->setup_internal(config);
    ASSERT_TRUE(result.has_value()) << "Setup with ConfigDict should succeed";

    const std::string test_data = "Hello, ConfigDict!";
    const std::string key = "test_key_configdict";

    // Test Put operation
    std::span<const char> data_span(test_data.data(), test_data.size());
    ReplicateConfig rep_config;
    rep_config.replica_num = 1;

    int put_result = py_client_->put(key, data_span, rep_config);
    EXPECT_EQ(put_result, 0) << "Put operation should succeed";

    // Test Get operation
    auto buffer_handle = py_client_->get_buffer(key);
    ASSERT_TRUE(buffer_handle != nullptr) << "Get buffer should succeed";

    std::string retrieved_data(static_cast<const char*>(buffer_handle->ptr()),
                               buffer_handle->size());
    EXPECT_EQ(retrieved_data, test_data) << "Retrieved data should match";
}

TEST_F(RealClientTest, SetupWithConfigDictHumanReadableSizes) {
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()))
        << "Failed to start in-proc master";
    master_address_ = master_.master_address();

    ConfigDict config = MakeConfigDict("localhost:17814", "16MB", "16 MB");
    auto result = py_client_->setup_internal(config);
    ASSERT_TRUE(result.has_value())
        << "Setup should accept human-readable size strings";
}

TEST_F(RealClientTest, SetupWithConfigDictAllowsZeroSizes) {
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()))
        << "Failed to start in-proc master";
    master_address_ = master_.master_address();

    ConfigDict config = MakeConfigDict("localhost:17815", "0", "0");
    auto result = py_client_->setup_internal(config);
    ASSERT_TRUE(result.has_value())
        << "Setup should preserve zero-size pure client/server semantics";
}

TEST_F(RealClientTest, NvlinkConfigHonorsDiscoveryOverride) {
    ScopedEnvVar auto_discover("MC_MS_AUTO_DISC", "1");
    ScopedEnvVar force_tcp("MC_FORCE_TCP", "1");
    // TENT selection tests variable presence, not its value.
    ScopedEnvVar use_tent("MC_USE_TENT");
    ScopedEnvVar use_tev1("MC_USE_TEV1");
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));
    master_address_ = master_.master_address();

    for (const auto& hostname :
         {"localhost:" + std::to_string(getFreeTcpPort()),
          std::string("localhost")}) {
        SCOPED_TRACE(hostname);
        for (const auto* local_buffer_size : {"0", "16MB"}) {
            SCOPED_TRACE(local_buffer_size);
            auto client = RealClient::create();
            ConfigDict config =
                MakeConfigDict(hostname, "0", local_buffer_size);
            config[CONFIG_KEY_PROTOCOL] = "nvlink";
            config[CONFIG_KEY_RDMA_DEVICES] = "";
            config[CONFIG_KEY_ENABLE_EGM_STORE_POOL] = "false";
            config[CONFIG_KEY_EGM_NUMA_NODES] = "invalid";

            // Disabled EGM ignores its node selection, and the explicit
            // discovery override still permits TCP for the requested nvlink
            // protocol.
            ASSERT_TRUE(client->setup_internal(config).has_value());
            ASSERT_NE(client->client_, nullptr);
            ASSERT_NE(client->client_buffer_allocator_, nullptr);
            EXPECT_EQ(
                client->client_buffer_allocator_->size(),
                std::string(local_buffer_size) == "0" ? 0 : 16 * 1024 * 1024);
            EXPECT_TRUE(hasExplicitPort(client->get_hostname()));
            auto details = master_.service()->GetSegmentsDetailForAdmin();
            ASSERT_TRUE(details.has_value());
            EXPECT_TRUE(details->empty());
            EXPECT_EQ(client->tearDownAll(), 0);
        }
    }
}

TEST_F(RealClientTest, EgmConfigRejectsDiscoveredTcpBeforeAllocating) {
    ScopedEnvVar auto_discover("MC_MS_AUTO_DISC", "1");
    ScopedEnvVar force_tcp("MC_FORCE_TCP", "1");
    ScopedEnvVar use_tent("MC_USE_TENT");
    ScopedEnvVar use_tev1("MC_USE_TEV1");
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));
    master_address_ = master_.master_address();

    const char* node_options[] = {nullptr, "auto", "0,1"};
    for (const auto* nodes : node_options) {
        SCOPED_TRACE(nodes ? nodes : "<unset>");
        for (const auto& hostname :
             {"localhost:" + std::to_string(getFreeTcpPort()),
              std::string("localhost")}) {
            SCOPED_TRACE(hostname);
            for (const auto* local_buffer_size : {"0", "16MB"}) {
                SCOPED_TRACE(local_buffer_size);
                auto client = RealClient::create();
                ConfigDict config =
                    MakeConfigDict(hostname, "16MB", local_buffer_size);
                config[CONFIG_KEY_PROTOCOL] = "nvlink";
                config[CONFIG_KEY_RDMA_DEVICES] = "";
                config[CONFIG_KEY_ENABLE_EGM_STORE_POOL] = "true";
                if (nodes) config[CONFIG_KEY_EGM_NUMA_NODES] = nodes;

                ::testing::internal::CaptureStderr();
                auto result = client->setup_internal(config);
                const std::string logs =
                    ::testing::internal::GetCapturedStderr();

                ASSERT_FALSE(result.has_value());
                EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
                EXPECT_NE(
                    logs.find(
                        "EGM Store requires the classic NVLink transport"),
                    std::string::npos)
                    << logs;
                // Failed EGM setup must leave neither a live client nor
                // host-backed capacity behind.
                EXPECT_EQ(client->client_, nullptr);
                EXPECT_EQ(client->client_buffer_allocator_, nullptr);
                EXPECT_TRUE(client->segment_ptrs_.empty());
                EXPECT_TRUE(client->hugepage_segment_ptrs_.empty());
                auto details = master_.service()->GetSegmentsDetailForAdmin();
                ASSERT_TRUE(details.has_value());
                EXPECT_TRUE(details->empty());
                EXPECT_EQ(client->tearDownAll(), 0);
            }
        }
    }
}

TEST_F(RealClientTest, EgmConfigWithEmbeddedMasterRejectsDiscoveredTcp) {
    ScopedEnvVar auto_discover("MC_MS_AUTO_DISC", "1");
    ScopedEnvVar force_tcp("MC_FORCE_TCP", "1");
    ScopedEnvVar use_tent("MC_USE_TENT");
    ScopedEnvVar use_tev1("MC_USE_TEV1");
    ScopedEnvVar embedded_master("MOONCAKE_ENABLE_EMBEDDED_MASTER");

    for (const auto& hostname :
         {"localhost:" + std::to_string(getFreeTcpPort()),
          std::string("localhost")}) {
        SCOPED_TRACE(hostname);
        auto client = RealClient::create();
        ConfigDict config = MakeConfigDict(hostname, "16MB", "0");
        config.erase(CONFIG_KEY_METADATA_SERVER);
        config.erase(CONFIG_KEY_MASTER_SERVER_ADDR);
        config[CONFIG_KEY_ENABLE_EMBEDDED_MASTER] = "true";
        config[CONFIG_KEY_PROTOCOL] = "nvlink";
        config[CONFIG_KEY_RDMA_DEVICES] = "";
        config[CONFIG_KEY_ENABLE_EGM_STORE_POOL] = "true";

        // The embedded-master flag must reach the EGM setup overload. The
        // resulting real Client must then be rejected before EGM allocation.
        ::testing::internal::CaptureStderr();
        auto result = client->setup_internal(config);
        const std::string logs = ::testing::internal::GetCapturedStderr();

        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
        EXPECT_NE(logs.find("EGM Store requires the classic NVLink transport"),
                  std::string::npos)
            << logs;
        EXPECT_EQ(client->client_, nullptr);
        EXPECT_EQ(client->client_buffer_allocator_, nullptr);
        EXPECT_EQ(client->tearDownAll(), 0);
    }
}

#ifndef USE_MNNVL
TEST_F(RealClientTest, EgmConfigCannotFallbackWithoutMnnvl) {
    ScopedEnvVar auto_discover("MC_MS_AUTO_DISC", "0");
    ScopedEnvVar use_tent("MC_USE_TENT");
    ScopedEnvVar use_tev1("MC_USE_TEV1");
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));
    master_address_ = master_.master_address();

    ConfigDict config = MakeConfigDict(
        "localhost:" + std::to_string(getFreeTcpPort()), "16MB", "0");
    config[CONFIG_KEY_PROTOCOL] = "nvlink";
    config[CONFIG_KEY_RDMA_DEVICES] = "";
    config[CONFIG_KEY_ENABLE_EGM_STORE_POOL] = "true";
    config[CONFIG_KEY_EGM_NUMA_NODES] = "auto";

    auto result = py_client_->setup_internal(config);
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(py_client_->client_buffer_allocator_, nullptr);
    EXPECT_TRUE(py_client_->segment_ptrs_.empty());
    EXPECT_TRUE(py_client_->hugepage_segment_ptrs_.empty());
    auto details = master_.service()->GetSegmentsDetailForAdmin();
    ASSERT_TRUE(details.has_value());
    EXPECT_TRUE(details->empty());
}
#endif

TEST_F(RealClientTest,
       ConfigDictGlobalSegmentSizeAboveMaxPassesSizeValidation) {
    ConfigDict config = MakeConfigDict(
        "localhost:17816", std::to_string(MAX_SEGMENT_SIZE + 1), "0");
    config[CONFIG_KEY_PROTOCOL] = "tcp";
    config[CONFIG_KEY_MASTER_SERVER_ADDR] = "127.0.0.1:1";

    ::testing::internal::CaptureStderr();
    auto result = py_client_->setup_internal(config);
    const std::string logs = ::testing::internal::GetCapturedStderr();

    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(logs.find("Invalid global_segment_size"), std::string::npos)
        << "global_segment_size above MAX_SEGMENT_SIZE should be accepted as "
           "total capacity by ConfigDict validation";
}

TEST_F(RealClientTest, ErrSetupWithInvalidConfigDictSize) {
    GLogMuter muter;
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()))
        << "Failed to start in-proc master";
    master_address_ = master_.master_address();

    struct InvalidSizeCase {
        std::string local_hostname;
        std::string global_segment_size;
        std::string local_buffer_size;
    };

    const InvalidSizeCase invalid_size_cases[] = {
        {"localhost:17816", "50%", "16MB"},
        {"localhost:17817", "16MB", "16XB"},
        {"localhost:17818", "-5", "16MB"},
        {"localhost:17819", "0", std::to_string(MAX_SEGMENT_SIZE + 1)},
    };

    for (const auto& test_case : invalid_size_cases) {
        ConfigDict config = MakeConfigDict(test_case.local_hostname,
                                           test_case.global_segment_size,
                                           test_case.local_buffer_size);
        auto result = py_client_->setup_internal(config);
        EXPECT_FALSE(result.has_value())
            << "Invalid explicit size values should fail instead of being "
               "partially parsed or silently defaulted";
    }
}

TEST_F(RealClientTest, ErrSetupWithInvalidArgument) {
    GLogMuter muter;
    // Case 1: Setup with unreachable master address
    const std::string rdma_devices = (FLAGS_protocol == std::string("rdma"))
                                         ? FLAGS_device_name
                                         : std::string("");
    int result = py_client_->setup_real(
        "localhost:17813", "P2PHANDSHAKE", 16 * 1024 * 1024, 16 * 1024 * 1024,
        FLAGS_protocol, rdma_devices, "192.0.2.1:1");
    EXPECT_NE(result, 0) << "Setup with unreachable master should fail";

    // Case 2: Setup with invalid protocol
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));
    master_address_ = master_.master_address();

    result = py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                                    16 * 1024 * 1024, 16 * 1024 * 1024,
                                    "invalid_protocol", "", master_address_);
    EXPECT_NE(result, 0) << "Setup with invalid protocol should fail";

    // Case 3: Setup with empty hostname
    result = py_client_->setup_real("", "P2PHANDSHAKE", 16 * 1024 * 1024,
                                    16 * 1024 * 1024, FLAGS_protocol,
                                    rdma_devices, master_address_);
    EXPECT_NE(result, 0) << "Setup with empty hostname should fail";
}

// Operations on uninitialized client (before setup_real)
TEST_F(RealClientTest, ErrOperationsBeforeSetup) {
    const std::string key = "before_setup_key";
    const std::string data = "test_data";
    std::span<const char> data_span(data.data(), data.size());
    ReplicateConfig config;
    config.replica_num = 1;

    GLogMuter muter;
    EXPECT_NE(py_client_->put(key, data_span, config), 0)
        << "Put before setup should fail";

    EXPECT_EQ(py_client_->get_buffer(key), nullptr)
        << "get_buffer before setup should return nullptr";

    EXPECT_LT(py_client_->isExist(key), 0)
        << "isExist before setup should return negative";

    EXPECT_NE(py_client_->remove(key), 0) << "remove before setup should fail";

    EXPECT_LT(py_client_->getSize(key), 0)
        << "getSize before setup should return negative";

    EXPECT_NE(py_client_->removeAll(), 0)
        << "removeAll before setup should fail";
    // tearDownAll should be idempotent even before setup
    EXPECT_EQ(py_client_->tearDownAll(), 0)
        << "tearDownAll before setup should succeed (no-op)";
}

// Get / query non-existent keys after proper setup
TEST_F(RealClientTest, ErrGetNonExistentKey) {
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));
    master_address_ = master_.master_address();

    const std::string rdma_devices = (FLAGS_protocol == std::string("rdma"))
                                         ? FLAGS_device_name
                                         : std::string("");
    ASSERT_EQ(
        py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024,
                               FLAGS_protocol, rdma_devices, master_address_),
        0);

    GLogMuter muter;

    // isExist should return 0 (not found)
    EXPECT_EQ(py_client_->isExist("nonexistent_key"), 0)
        << "isExist for missing key should return 0";

    EXPECT_EQ(py_client_->get_buffer("nonexistent_key"), nullptr)
        << "get_buffer for missing key should return nullptr";

    EXPECT_LT(py_client_->getSize("nonexistent_key"), 0)
        << "getSize for missing key should return negative";

    // get_into should return error
    char buf[64];
    int reg = py_client_->register_buffer(buf, sizeof(buf));
    EXPECT_EQ(reg, 0) << "Buffer registration should succeed";
    EXPECT_LT(py_client_->get_into("nonexistent_key", buf, sizeof(buf)), 0)
        << "get_into for missing key should return negative";
    EXPECT_EQ(py_client_->unregister_buffer(buf), 0);

    // batch_get_buffer should return vector of nullptrs
    auto handles =
        py_client_->batch_get_buffer({"no_key_1", "no_key_2", "no_key_3"});
    ASSERT_EQ(handles.size(), 3u);
    for (size_t i = 0; i < handles.size(); ++i) {
        EXPECT_EQ(handles[i], nullptr)
            << "batch_get_buffer[" << i << "] should be nullptr";
    }
}

// Get after remove
TEST_F(RealClientTest, ErrGetAfterRemove) {
    const uint64_t kv_lease_ttl_ = 1;
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder()
                                  .set_default_kv_lease_ttl(kv_lease_ttl_)
                                  .build()));
    master_address_ = master_.master_address();

    const std::string rdma_devices = (FLAGS_protocol == std::string("rdma"))
                                         ? FLAGS_device_name
                                         : std::string("");
    ASSERT_EQ(
        py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024,
                               FLAGS_protocol, rdma_devices, master_address_),
        0);

    const std::string key = "remove_then_get_key";
    const std::string data = "some_data_to_remove";
    std::span<const char> data_span(data.data(), data.size());
    ReplicateConfig config;
    config.replica_num = 1;

    // Put and verify existence
    ASSERT_EQ(py_client_->put(key, data_span, config), 0);
    EXPECT_EQ(py_client_->isExist(key), 1) << "Key should exist after put";

    // Remove
    std::this_thread::sleep_for(std::chrono::milliseconds(kv_lease_ttl_));
    EXPECT_EQ(py_client_->remove(key), 0) << "Remove should succeed";

    // Verify key is gone
    EXPECT_EQ(py_client_->isExist(key), 0)
        << "Key should not exist after remove";
    GLogMuter muter;
    EXPECT_EQ(py_client_->get_buffer(key), nullptr)
        << "get_buffer should return nullptr after remove";

    // Second remove should not crash (may return 0 or error)
    py_client_->remove(key);
}

// Duplicate put with same key
TEST_F(RealClientTest, ErrDuplicatePutSameKey) {
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));
    master_address_ = master_.master_address();

    const std::string rdma_devices = (FLAGS_protocol == std::string("rdma"))
                                         ? FLAGS_device_name
                                         : std::string("");
    ASSERT_EQ(
        py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024,
                               FLAGS_protocol, rdma_devices, master_address_),
        0);

    const std::string key = "duplicate_put_key";
    const std::string data1 = "first_value";
    const std::string data2 = "second_value_longer";
    ReplicateConfig config;
    config.replica_num = 1;

    // First put
    std::span<const char> span1(data1.data(), data1.size());
    ASSERT_EQ(py_client_->put(key, span1, config), 0)
        << "First put should succeed";
    EXPECT_EQ(py_client_->isExist(key), 1);

    // Second put with different data on the same key
    std::span<const char> span2(data2.data(), data2.size());
    EXPECT_EQ(0, py_client_->put(key, span2, config));

    // If the second put succeeds, verify we get the original data
    auto buf = py_client_->get_buffer(key);
    ASSERT_NE(buf, nullptr) << "get_buffer should succeed";
    EXPECT_EQ(buf->size(), data1.size())
        << "Buffer size should match original data from the first put";
    std::string retrieved(static_cast<const char*>(buf->ptr()), buf->size());
    EXPECT_EQ(retrieved, data1)
        << "Retrieved data should match original data from the first put";
}

// Buffer registration edge cases
TEST_F(RealClientTest, ErrBufferRegistrationErrors) {
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));
    master_address_ = master_.master_address();

    const std::string rdma_devices = (FLAGS_protocol == std::string("rdma"))
                                         ? FLAGS_device_name
                                         : std::string("");
    ASSERT_EQ(
        py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024,
                               FLAGS_protocol, rdma_devices, master_address_),
        0);

    // Unregister a buffer that was never registered
    {
        char unregistered_buf[64];
        GLogMuter muter;
        int result = py_client_->unregister_buffer(unregistered_buf);
        EXPECT_NE(result, 0) << "Unregistering unknown buffer should fail";
    }

    // Normal register then duplicate register
    {
        char buf[1024];
        EXPECT_EQ(py_client_->register_buffer(buf, sizeof(buf)), 0)
            << "First registration should succeed";

        // Second registration of the same memory
        {
            GLogMuter muter;
            EXPECT_NE(py_client_->register_buffer(buf, sizeof(buf)), 0)
                << "Duplicate registration of the same buffer should fail.";
        }

        // Cleanup
        EXPECT_EQ(py_client_->unregister_buffer(buf), 0)
            << "Unregistration should succeed";
    }
}

// ===================== Upsert Interface Tests =====================

// Test upsert(key, span) — copy semantics, single key
TEST_F(RealClientTest, UpsertBasic) {
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));
    master_address_ = master_.master_address();

    const std::string rdma_devices = (FLAGS_protocol == std::string("rdma"))
                                         ? FLAGS_device_name
                                         : std::string("");
    ASSERT_EQ(
        py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024,
                               FLAGS_protocol, rdma_devices, master_address_),
        0);

    ReplicateConfig config;
    config.replica_num = 1;

    // Case A: upsert a new key
    const std::string data_v1 = "upsert_basic_v1!";
    const std::string key = "upsert_basic_key";
    std::span<const char> span_v1(data_v1.data(), data_v1.size());
    EXPECT_EQ(py_client_->upsert(key, span_v1, config), 0);

    auto buf = py_client_->get_buffer(key);
    ASSERT_NE(buf, nullptr);
    EXPECT_EQ(std::string(static_cast<const char*>(buf->ptr()), buf->size()),
              data_v1);

    // Case B: upsert same size — in-place update
    const std::string data_v2 = "upsert_basic_v2!";
    std::span<const char> span_v2(data_v2.data(), data_v2.size());
    EXPECT_EQ(py_client_->upsert(key, span_v2, config), 0);

    buf = py_client_->get_buffer(key);
    ASSERT_NE(buf, nullptr);
    EXPECT_EQ(std::string(static_cast<const char*>(buf->ptr()), buf->size()),
              data_v2);
}

// Test upsert_from(key, buffer, size) — zero-copy, single key
TEST_F(RealClientTest, UpsertFrom) {
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));
    master_address_ = master_.master_address();

    const std::string rdma_devices = (FLAGS_protocol == std::string("rdma"))
                                         ? FLAGS_device_name
                                         : std::string("");
    ASSERT_EQ(
        py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024,
                               FLAGS_protocol, rdma_devices, master_address_),
        0);

    ReplicateConfig config;
    config.replica_num = 1;
    const std::string key = "upsert_from_key";

    // Put initial data
    std::string data_v1(64, 'A');
    EXPECT_EQ(py_client_->register_buffer(data_v1.data(), data_v1.size()), 0);
    EXPECT_EQ(
        py_client_->upsert_from(key, data_v1.data(), data_v1.size(), config),
        0);

    auto buf = py_client_->get_buffer(key);
    ASSERT_NE(buf, nullptr);
    EXPECT_EQ(std::string(static_cast<const char*>(buf->ptr()), buf->size()),
              data_v1);

    // Upsert same size with different content
    std::string data_v2(64, 'B');
    EXPECT_EQ(py_client_->register_buffer(data_v2.data(), data_v2.size()), 0);
    EXPECT_EQ(
        py_client_->upsert_from(key, data_v2.data(), data_v2.size(), config),
        0);

    buf = py_client_->get_buffer(key);
    ASSERT_NE(buf, nullptr);
    EXPECT_EQ(std::string(static_cast<const char*>(buf->ptr()), buf->size()),
              data_v2);

    py_client_->unregister_buffer(data_v1.data());
    py_client_->unregister_buffer(data_v2.data());
}

// Test upsert_parts(key, spans) — multi-part copy, single key
TEST_F(RealClientTest, UpsertParts) {
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));
    master_address_ = master_.master_address();

    const std::string rdma_devices = (FLAGS_protocol == std::string("rdma"))
                                         ? FLAGS_device_name
                                         : std::string("");
    ASSERT_EQ(
        py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024,
                               FLAGS_protocol, rdma_devices, master_address_),
        0);

    ReplicateConfig config;
    config.replica_num = 1;
    const std::string key = "upsert_parts_key";

    // Upsert from multiple parts
    const std::string part1 = "Hello, ";
    const std::string part2 = "World!";
    const std::string expected = part1 + part2;
    std::vector<std::span<const char>> parts;
    parts.emplace_back(part1.data(), part1.size());
    parts.emplace_back(part2.data(), part2.size());

    EXPECT_EQ(py_client_->upsert_parts(key, parts, config), 0);

    auto buf = py_client_->get_buffer(key);
    ASSERT_NE(buf, nullptr);
    EXPECT_EQ(buf->size(), expected.size());
    EXPECT_EQ(std::string(static_cast<const char*>(buf->ptr()), buf->size()),
              expected);

    // Upsert again with different parts, same total size
    const std::string part3 = "Goodbye";
    const std::string part4 = "Moon!!";
    const std::string expected2 = part3 + part4;
    ASSERT_EQ(expected2.size(), expected.size());
    std::vector<std::span<const char>> parts2;
    parts2.emplace_back(part3.data(), part3.size());
    parts2.emplace_back(part4.data(), part4.size());

    EXPECT_EQ(py_client_->upsert_parts(key, parts2, config), 0);

    buf = py_client_->get_buffer(key);
    ASSERT_NE(buf, nullptr);
    EXPECT_EQ(std::string(static_cast<const char*>(buf->ptr()), buf->size()),
              expected2);
}

// Test batch_upsert_from(keys, buffers, sizes) — zero-copy, batch
TEST_F(RealClientTest, BatchUpsertFrom) {
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));
    master_address_ = master_.master_address();

    const std::string rdma_devices = (FLAGS_protocol == std::string("rdma"))
                                         ? FLAGS_device_name
                                         : std::string("");
    ASSERT_EQ(
        py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024,
                               FLAGS_protocol, rdma_devices, master_address_),
        0);

    ReplicateConfig config;
    config.replica_num = 1;

    // Prepare 3 keys with registered buffers
    std::string data0(32, 'X');
    std::string data1(32, 'Y');
    std::string data2(32, 'Z');
    EXPECT_EQ(py_client_->register_buffer(data0.data(), data0.size()), 0);
    EXPECT_EQ(py_client_->register_buffer(data1.data(), data1.size()), 0);
    EXPECT_EQ(py_client_->register_buffer(data2.data(), data2.size()), 0);

    std::vector<std::string> keys = {"batch_upsert_0", "batch_upsert_1",
                                     "batch_upsert_2"};
    std::vector<void*> buffers = {data0.data(), data1.data(), data2.data()};
    std::vector<size_t> sizes = {data0.size(), data1.size(), data2.size()};

    auto results = py_client_->batch_upsert_from(keys, buffers, sizes, config);
    ASSERT_EQ(results.size(), 3);
    for (size_t i = 0; i < results.size(); ++i) {
        EXPECT_EQ(results[i], 0)
            << "batch_upsert_from failed for key " << keys[i];
    }

    // Verify each key
    std::vector<std::string*> expected = {&data0, &data1, &data2};
    for (size_t i = 0; i < keys.size(); ++i) {
        auto buf = py_client_->get_buffer(keys[i]);
        ASSERT_NE(buf, nullptr) << "get_buffer failed for " << keys[i];
        EXPECT_EQ(
            std::string(static_cast<const char*>(buf->ptr()), buf->size()),
            *expected[i]);
    }

    py_client_->unregister_buffer(data0.data());
    py_client_->unregister_buffer(data1.data());
    py_client_->unregister_buffer(data2.data());
}

// Test upsert_batch(keys, spans) — copy semantics, batch
TEST_F(RealClientTest, UpsertBatch) {
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));
    master_address_ = master_.master_address();

    const std::string rdma_devices = (FLAGS_protocol == std::string("rdma"))
                                         ? FLAGS_device_name
                                         : std::string("");
    ASSERT_EQ(
        py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024,
                               FLAGS_protocol, rdma_devices, master_address_),
        0);

    ReplicateConfig config;
    config.replica_num = 1;

    std::vector<std::string> keys = {"upsert_batch_0", "upsert_batch_1",
                                     "upsert_batch_2"};
    std::string val0 = "value_for_key_0!";
    std::string val1 = "value_for_key_1!";
    std::string val2 = "value_for_key_2!";
    std::vector<std::span<const char>> values;
    values.emplace_back(val0.data(), val0.size());
    values.emplace_back(val1.data(), val1.size());
    values.emplace_back(val2.data(), val2.size());

    EXPECT_EQ(py_client_->upsert_batch(keys, values, config), 0);

    // Verify each key
    std::vector<std::string*> expected = {&val0, &val1, &val2};
    for (size_t i = 0; i < keys.size(); ++i) {
        auto buf = py_client_->get_buffer(keys[i]);
        ASSERT_NE(buf, nullptr) << "get_buffer failed for " << keys[i];
        EXPECT_EQ(
            std::string(static_cast<const char*>(buf->ptr()), buf->size()),
            *expected[i]);
    }
}

// ===================== Batch Existence Tests =====================

TEST_F(RealClientTest, BatchIsExistMixed) {
    StartMasterAndSetupClient();

    ReplicateConfig config;
    config.replica_num = 1;

    const std::string data = "batch_exist_data";
    std::span<const char> data_span(data.data(), data.size());
    ASSERT_EQ(py_client_->put("exist_key_1", data_span, config), 0);
    ASSERT_EQ(py_client_->put("exist_key_2", data_span, config), 0);

    std::vector<std::string> keys = {"exist_key_1", "missing_key",
                                     "exist_key_2", "also_missing"};
    auto results = py_client_->batchIsExist(keys);
    ASSERT_EQ(results.size(), 4u);
    EXPECT_EQ(results[0], 1) << "exist_key_1 should exist";
    EXPECT_EQ(results[1], 0) << "missing_key should not exist";
    EXPECT_EQ(results[2], 1) << "exist_key_2 should exist";
    EXPECT_EQ(results[3], 0) << "also_missing should not exist";
}

TEST_F(RealClientTest, BatchIsExistMemoryOnlyGrantsLeaseWithoutReadMetrics) {
    constexpr char kClientAddress[] = "localhost:17813";
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder()
                                  .set_default_kv_lease_ttl(60000)
                                  .build()));
    master_address_ = master_.master_address();
    const std::string rdma_devices = FLAGS_protocol == "rdma"
                                         ? FLAGS_device_name
                                         : std::string("");
    ASSERT_EQ(py_client_->setup_real(kClientAddress, "P2PHANDSHAKE",
                                     16 * 1024 * 1024, 16 * 1024 * 1024,
                                     FLAGS_protocol, rdma_devices,
                                     master_address_),
              0);
    ASSERT_EQ(py_client_->set_dfs_access_policy(false, false), 0);

    ReplicateConfig grouped_config;
    grouped_config.replica_num = 1;
    grouped_config.group_ids =
        std::vector<std::string>{"pybind_batch_exist_group"};
    const std::string first_key = "pybind_batch_exist_group_a";
    const std::string second_key = "pybind_batch_exist_group_b";
    const std::string data = "batch existence without a read lease";
    ASSERT_EQ(py_client_->put(first_key, data, grouped_config), 0);
    ASSERT_EQ(py_client_->put(second_key, data, grouped_config), 0);

    auto& metrics = MasterMetricManager::instance();
    const auto read_counter = [&](const std::string& name) -> int64_t {
        const std::string serialized = metrics.serialize_metrics();
        const std::string prefix = name + " ";
        size_t line_start = 0;
        while (line_start < serialized.size()) {
            const size_t line_end = serialized.find('\n', line_start);
            if (serialized.compare(line_start, prefix.size(), prefix) == 0) {
                const size_t value_start = line_start + prefix.size();
                return static_cast<int64_t>(std::stoll(serialized.substr(
                    value_start, line_end == std::string::npos
                                     ? std::string::npos
                                     : line_end - value_start)));
            }
            if (line_end == std::string::npos) {
                break;
            }
            line_start = line_end + 1;
        }
        ADD_FAILURE() << "missing metric " << name;
        return int64_t{-1};
    };
    struct ReadMetrics {
        int64_t memory_hits;
        int64_t valid_gets;
        int64_t total_gets;
    };
    const auto capture_metrics = [&]() {
        return ReadMetrics{.memory_hits = read_counter("mem_cache_hit_nums_"),
                           .valid_gets = read_counter("valid_get_nums_"),
                           .total_gets = read_counter("total_get_nums_")};
    };

    const ReadMetrics before_exist = capture_metrics();
    ASSERT_NE(before_exist.memory_hits, -1);
    ASSERT_NE(before_exist.valid_gets, -1);
    ASSERT_NE(before_exist.total_gets, -1);
    const std::vector<std::string> keys = {first_key, "pybind_batch_missing",
                                           second_key, first_key};
    const auto results = py_client_->batchIsExist(keys);
    ASSERT_EQ(results.size(), keys.size());
    EXPECT_EQ(results[0], 1);
    EXPECT_EQ(results[1], 0);
    EXPECT_EQ(results[2], 1);
    EXPECT_EQ(results[3], 1);
    const ReadMetrics after_exist = capture_metrics();
    EXPECT_EQ(after_exist.memory_hits, before_exist.memory_hits);
    EXPECT_EQ(after_exist.valid_gets, before_exist.valid_gets);
    EXPECT_EQ(after_exist.total_gets, before_exist.total_gets);

    const auto cleared =
        py_client_->batch_replica_clear({first_key, second_key}, kClientAddress);
    EXPECT_TRUE(cleared.empty())
        << "memory-only existence must still lease grouped objects";

    ReplicateConfig normal_config;
    normal_config.replica_num = 1;
    const std::string normal_key = "pybind_batch_exist_normal_get";
    ASSERT_EQ(py_client_->put(normal_key, data, normal_config), 0);
    const ReadMetrics before_read = capture_metrics();
    const auto replicas = py_client_->get_replica_desc(normal_key);
    ASSERT_EQ(replicas.size(), 1u);
    ASSERT_TRUE(replicas.front().is_memory_replica());
    const ReadMetrics after_read = capture_metrics();
    EXPECT_EQ(after_read.memory_hits, before_read.memory_hits + 1);
    EXPECT_EQ(after_read.valid_gets, before_read.valid_gets + 1);
    EXPECT_EQ(after_read.total_gets, before_read.total_gets + 1);
    EXPECT_TRUE(py_client_->batch_replica_clear({normal_key}, kClientAddress)
                    .empty())
        << "a normal replica-list read must continue granting a lease";
}

TEST_F(RealClientTest, ErrBatchIsExistBeforeSetup) {
    GLogMuter muter;
    std::vector<std::string> keys = {"k1", "k2"};
    auto results = py_client_->batchIsExist(keys);
    ASSERT_EQ(results.size(), 2u);
    for (size_t i = 0; i < results.size(); ++i) {
        EXPECT_LT(results[i], 0)
            << "batchIsExist[" << i << "] before setup should return negative";
    }
}

// ===================== GetSize Tests =====================

TEST_F(RealClientTest, GetSizeBasic) {
    StartMasterAndSetupClient();

    const std::string data = "getsize_payload_123";
    const std::string key = "getsize_key";
    std::span<const char> data_span(data.data(), data.size());
    ReplicateConfig config;
    config.replica_num = 1;

    ASSERT_EQ(py_client_->put(key, data_span, config), 0);
    int64_t size = py_client_->getSize(key);
    EXPECT_EQ(size, static_cast<int64_t>(data.size()))
        << "getSize should return exact data length";
}

TEST_F(RealClientTest, ErrGetSizeBeforeSetup) {
    GLogMuter muter;
    EXPECT_LT(py_client_->getSize("any_key"), 0)
        << "getSize before setup should return negative";
}

// ===================== RemoveByRegex Tests =====================

TEST_F(RealClientTest, RemoveByRegexBasic) {
    StartMasterAndSetupClient();

    ReplicateConfig config;
    config.replica_num = 1;
    const std::string data = "regex_data";
    std::span<const char> data_span(data.data(), data.size());

    ASSERT_EQ(py_client_->put("prefix_alpha", data_span, config), 0);
    ASSERT_EQ(py_client_->put("prefix_beta", data_span, config), 0);
    ASSERT_EQ(py_client_->put("other_key", data_span, config), 0);

    long removed = py_client_->removeByRegex("^prefix_.*");
    EXPECT_EQ(removed, 2) << "Should remove exactly the two prefix_ keys";

    EXPECT_EQ(py_client_->isExist("prefix_alpha"), 0);
    EXPECT_EQ(py_client_->isExist("prefix_beta"), 0);
    EXPECT_EQ(py_client_->isExist("other_key"), 1)
        << "Non-matching key should survive";
}

TEST_F(RealClientTest, RemoveByRegexNoMatch) {
    StartMasterAndSetupClient();

    ReplicateConfig config;
    config.replica_num = 1;
    const std::string data = "no_match_data";
    std::span<const char> data_span(data.data(), data.size());
    ASSERT_EQ(py_client_->put("some_key", data_span, config), 0);

    long removed = py_client_->removeByRegex("^nonexistent_pattern_.*");
    EXPECT_EQ(removed, 0) << "No keys should match";
    EXPECT_EQ(py_client_->isExist("some_key"), 1)
        << "Existing key should remain";
}

TEST_F(RealClientTest, ErrRemoveByRegexBeforeSetup) {
    GLogMuter muter;
    long result = py_client_->removeByRegex(".*");
    EXPECT_LT(result, 0) << "removeByRegex before setup should return negative";
}

// ===================== RemoveAll Edge Cases =====================

TEST_F(RealClientTest, RemoveAllOnEmptyStore) {
    StartMasterAndSetupClient();
    long removed = py_client_->removeAll();
    EXPECT_EQ(removed, 0) << "removeAll on empty store should return 0";
}

// ===================== BatchRemove Tests =====================

TEST_F(RealClientTest, BatchRemoveBasic) {
    StartMasterAndSetupClient();

    ReplicateConfig config;
    config.replica_num = 1;
    const std::string data = "batch_rm_data";
    std::span<const char> data_span(data.data(), data.size());

    ASSERT_EQ(py_client_->put("brm_1", data_span, config), 0);
    ASSERT_EQ(py_client_->put("brm_2", data_span, config), 0);
    ASSERT_EQ(py_client_->put("brm_3", data_span, config), 0);

    std::vector<std::string> keys_to_remove = {"brm_1", "brm_3"};
    auto results = py_client_->batchRemove(keys_to_remove);
    ASSERT_EQ(results.size(), 2u);
    for (size_t i = 0; i < results.size(); ++i) {
        EXPECT_EQ(results[i], 0) << "batchRemove[" << i << "] should succeed";
    }

    EXPECT_EQ(py_client_->isExist("brm_1"), 0);
    EXPECT_EQ(py_client_->isExist("brm_2"), 1) << "brm_2 should survive";
    EXPECT_EQ(py_client_->isExist("brm_3"), 0);
}

TEST_F(RealClientTest, BatchRemoveNonExistentKeys) {
    StartMasterAndSetupClient();

    GLogMuter muter;
    std::vector<std::string> keys = {"never_existed_1", "never_existed_2"};
    auto results = py_client_->batchRemove(keys);
    ASSERT_EQ(results.size(), 2u);
}

TEST_F(RealClientTest, ErrBatchRemoveBeforeSetup) {
    GLogMuter muter;
    std::vector<std::string> keys = {"k1", "k2"};
    auto results = py_client_->batchRemove(keys);
    ASSERT_EQ(results.size(), 2u);
    for (size_t i = 0; i < results.size(); ++i) {
        EXPECT_NE(results[i], 0)
            << "batchRemove[" << i << "] before setup should fail";
    }
}

// ===================== PutParts Tests =====================

TEST_F(RealClientTest, PutPartsBasic) {
    StartMasterAndSetupClient();

    ReplicateConfig config;
    config.replica_num = 1;
    const std::string key = "put_parts_key";

    const std::string part1 = "Hello, ";
    const std::string part2 = "Parts!";
    const std::string expected = part1 + part2;
    std::vector<std::span<const char>> parts;
    parts.emplace_back(part1.data(), part1.size());
    parts.emplace_back(part2.data(), part2.size());

    EXPECT_EQ(py_client_->put_parts(key, parts, config), 0);

    auto buf = py_client_->get_buffer(key);
    ASSERT_NE(buf, nullptr);
    EXPECT_EQ(buf->size(), expected.size());
    EXPECT_EQ(std::string(static_cast<const char*>(buf->ptr()), buf->size()),
              expected);
}

TEST_F(RealClientTest, ErrPutPartsBeforeSetup) {
    GLogMuter muter;
    const std::string part = "data";
    std::vector<std::span<const char>> parts;
    parts.emplace_back(part.data(), part.size());
    ReplicateConfig config;
    config.replica_num = 1;
    EXPECT_NE(py_client_->put_parts("key", parts, config), 0)
        << "put_parts before setup should fail";
}

// ===================== PutBatch and GetBatch Tests =====================

TEST_F(RealClientTest, PutBatchThenBatchGetBuffer) {
    StartMasterAndSetupClient();

    ReplicateConfig config;
    config.replica_num = 1;

    std::vector<std::string> keys = {"batch_kv_0", "batch_kv_1", "batch_kv_2"};
    std::string val0 = "value_zero";
    std::string val1 = "value_one!";
    std::string val2 = "value_two!";
    std::vector<std::span<const char>> values;
    values.emplace_back(val0.data(), val0.size());
    values.emplace_back(val1.data(), val1.size());
    values.emplace_back(val2.data(), val2.size());

    ASSERT_EQ(py_client_->put_batch(keys, values, config), 0);

    auto handles = py_client_->batch_get_buffer(keys);
    ASSERT_EQ(handles.size(), 3u);

    std::vector<std::string*> expected = {&val0, &val1, &val2};
    for (size_t i = 0; i < handles.size(); ++i) {
        ASSERT_NE(handles[i], nullptr)
            << "Handle " << i << " should not be null";
        EXPECT_EQ(std::string(static_cast<const char*>(handles[i]->ptr()),
                              handles[i]->size()),
                  *expected[i])
            << "Data mismatch for key " << keys[i];
    }
}

TEST_F(RealClientTest, BatchGetBufferSupportsDuplicateKeys) {
    StartMasterAndSetupClient();

    const std::string key = "batch_get_duplicate_key";
    const std::string value = "duplicate-key-value";
    ReplicateConfig config;
    config.replica_num = 1;
    ASSERT_EQ(py_client_->put(
                  key, std::span<const char>(value.data(), value.size()),
                  config),
              0);

    auto handles = py_client_->batch_get_buffer({key, key});
    ASSERT_EQ(handles.size(), 2u);
    ASSERT_NE(handles[0], nullptr);
    ASSERT_NE(handles[1], nullptr);
    EXPECT_NE(handles[0]->ptr(), handles[1]->ptr());
    for (const auto &handle : handles) {
        EXPECT_EQ(std::string(static_cast<const char *>(handle->ptr()),
                              handle->size()),
                  value);
    }
}

TEST_F(RealClientTest, BatchGetIntoSupportsDuplicateKeys) {
    StartMasterAndSetupClient();

    const std::string key = "batch_get_into_duplicate_key";
    const std::string value = "duplicate-key-into-value";
    ReplicateConfig config;
    config.replica_num = 1;
    ASSERT_EQ(py_client_->put(
                  key, std::span<const char>(value.data(), value.size()),
                  config),
              0);

    auto first_result =
        py_client_->client_buffer_allocator_->allocate(value.size());
    auto second_result =
        py_client_->client_buffer_allocator_->allocate(value.size());
    ASSERT_TRUE(first_result.has_value());
    ASSERT_TRUE(second_result.has_value());
    BufferHandle first = std::move(*first_result);
    BufferHandle second = std::move(*second_result);
    std::memset(first.ptr(), 0, first.size());
    std::memset(second.ptr(), 0, second.size());

    auto results = py_client_->batch_get_into(
        {key, key}, {first.ptr(), second.ptr()}, {first.size(), second.size()});
    ASSERT_EQ(results.size(), 2u);
    EXPECT_EQ(results[0], static_cast<int64_t>(value.size()));
    EXPECT_EQ(results[1], static_cast<int64_t>(value.size()));
    EXPECT_EQ(std::string(static_cast<const char *>(first.ptr()), first.size()),
              value);
    EXPECT_EQ(
        std::string(static_cast<const char *>(second.ptr()), second.size()),
        value);
}

// ===================== HealthCheck Tests =====================

TEST_F(RealClientTest, HealthCheckAfterSetup) {
    StartMasterAndSetupClient();
    EXPECT_EQ(py_client_->health_check(), HC_HEALTHY)
        << "health_check should return HEALTHY after setup";
}

TEST_F(RealClientTest, HealthCheckBeforeSetup) {
    int result = py_client_->health_check();
    EXPECT_EQ(result, HC_NOT_INITIALIZED)
        << "health_check before setup should return NOT_INITIALIZED";
}

// ===================== GetHostname Tests =====================

TEST_F(RealClientTest, GetHostnameAfterSetup) {
    StartMasterAndSetupClient();
    std::string hostname = py_client_->get_hostname();
    EXPECT_FALSE(hostname.empty()) << "get_hostname should return non-empty";
    EXPECT_EQ(hostname, "localhost:17813")
        << "get_hostname should match the configured hostname";
}

// ===================== Double TearDown Tests =====================

TEST_F(RealClientTest, DoubleTearDownIsIdempotent) {
    StartMasterAndSetupClient();

    EXPECT_EQ(py_client_->tearDownAll(), 0) << "First teardown should succeed";
    EXPECT_EQ(py_client_->tearDownAll(), 0)
        << "Second teardown should also succeed (idempotent)";
}

// ===================== Empty Batch Operations =====================

TEST_F(RealClientTest, EmptyBatchOperations) {
    StartMasterAndSetupClient();

    std::vector<std::string> empty_keys;
    std::vector<std::span<const char>> empty_values;
    ReplicateConfig config;
    config.replica_num = 1;

    EXPECT_EQ(py_client_->put_batch(empty_keys, empty_values, config), 0)
        << "put_batch with empty input should succeed";

    auto handles = py_client_->batch_get_buffer(empty_keys);
    EXPECT_TRUE(handles.empty())
        << "batch_get_buffer with empty input should return empty";

    auto exist_results = py_client_->batchIsExist(empty_keys);
    EXPECT_TRUE(exist_results.empty())
        << "batchIsExist with empty input should return empty";

    auto remove_results = py_client_->batchRemove(empty_keys);
    EXPECT_TRUE(remove_results.empty())
        << "batchRemove with empty input should return empty";
}

// ===================== Mount Segment Edge Cases =====================

TEST_F(RealClientTest, ErrMountNonExistentFile) {
    StartMasterAndSetupClient();

    GLogMuter muter;
    std::vector<std::string> segment_ids;
    int ret =
        py_client_->mountSegment("/tmp/mooncake_nonexistent_file_12345", 0,
                                 4096, FLAGS_protocol, "", segment_ids);
    EXPECT_NE(ret, 0) << "Mounting non-existent file should fail";
    EXPECT_TRUE(segment_ids.empty());
}

TEST_F(RealClientTest, ErrUnmountInvalidSegmentIds) {
    StartMasterAndSetupClient();

    GLogMuter muter;
    std::vector<std::string> bogus_ids = {
        "00000000-0000-0000-0000-000000000000"};
    int ret = py_client_->unmountSegment(bogus_ids);
    EXPECT_NE(ret, 0) << "Unmounting non-existent segment ids should fail";
}

TEST_F(RealClientTest, ErrUnmountAndFreeInvalidSegmentIds) {
    StartMasterAndSetupClient();

    GLogMuter muter;
    std::vector<std::string> bogus_ids = {
        "00000000-0000-0000-0000-000000000000"};
    int ret = py_client_->unmountAndFreeSegment(bogus_ids);
    EXPECT_NE(ret, 0)
        << "Unmount-and-free of non-existent segment ids should fail";
}

#if defined(USE_SUNRISE)
TEST_F(RealClientTest, SetupWithConfigDictAcceptsSunriseLink) {
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()))
        << "Failed to start in-proc master";
    master_address_ = master_.master_address();

    ConfigDict config;
    config[CONFIG_KEY_LOCAL_HOSTNAME] = "localhost:17813";
    config[CONFIG_KEY_METADATA_SERVER] = "P2PHANDSHAKE";
    config[CONFIG_KEY_GLOBAL_SEGMENT_SIZE] = std::to_string(16 * 1024 * 1024);
    config[CONFIG_KEY_LOCAL_BUFFER_SIZE] = std::to_string(16 * 1024 * 1024);
    config[CONFIG_KEY_PROTOCOL] = "sunrise_link";
    config[CONFIG_KEY_MASTER_SERVER_ADDR] = master_address_;

    auto result = py_client_->setup_internal(config);
    ASSERT_TRUE(result.has_value())
        << "setup_internal(ConfigDict) should accept sunrise_link protocol";
}

TEST_F(RealClientTest, SetupAcceptsSunriseLink) {
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));
    master_address_ = master_.master_address();

    int result = py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                                        16 * 1024 * 1024, 16 * 1024 * 1024,
                                        "sunrise_link", "", master_address_);
    EXPECT_EQ(result, 0) << "sunrise_link should work with Classic TE";
}

TEST_F(RealClientTest, SunriseLinkHostPutGetRemove) {
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));
    master_address_ = master_.master_address();

    ASSERT_EQ(py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                                     16 * 1024 * 1024, 16 * 1024 * 1024,
                                     "sunrise_link", "", master_address_),
              0);

    const std::string key = "sunrise_link_host_key";
    const std::string value = "sunrise_link_host_value";
    std::span<const char> data_span(value.data(), value.size());
    ReplicateConfig config;
    config.replica_num = 1;

    ASSERT_EQ(py_client_->put(key, data_span, config), 0);

    {
        auto buffer_handle = py_client_->get_buffer(key);
        ASSERT_NE(buffer_handle, nullptr);
        std::string actual(static_cast<const char*>(buffer_handle->ptr()),
                           buffer_handle->size());
        EXPECT_EQ(actual, value);
    }

    EXPECT_EQ(py_client_->remove(key, true), 0);
    EXPECT_EQ(py_client_->isExist(key), 0);
}
#endif

namespace {

// Records RegisterMemory/UnregisterMemory calls so tests can assert on the
// client-side NoF registration lifecycle without SPDK.
class RecordingNofInitiator : public NVMeoFInitiator {
   public:
    NofSegmentHandle* OpenSegment(const std::string&) override {
        return nullptr;
    }
    bool ProbeSegment(const std::string&, uint32_t, std::string*) override {
        return false;
    }
    uint32_t GetBlockSize(const NofSegmentHandle*) override {
        return kInvalidBlockSize;
    }
    int SubmitIO(NofSegmentHandle*, void*, uint64_t, uint64_t, NofIOOp,
                 NofIOAdaptor*) override {
        return -EINVAL;
    }
    int64_t PollCompletion(NofSegmentHandle*, uint32_t) override { return 0; }

    ErrorCode RegisterMemory(void* ptr, size_t size) override {
        std::lock_guard<std::mutex> lock(mu_);
        ++register_calls_;
        if (register_result_ != ErrorCode::OK) {
            return register_result_;
        }
        registered_[ptr] = size;
        return ErrorCode::OK;
    }

    ErrorCode UnregisterMemory(void* ptr) override {
        std::lock_guard<std::mutex> lock(mu_);
        ++unregister_calls_;
        if (unregister_result_ != ErrorCode::OK) {
            return unregister_result_;
        }
        unregistered_.push_back(ptr);
        return ErrorCode::OK;
    }

    NofCapabilities GetCapabilities() const override { return {}; }

    bool WasUnregistered(void* ptr) const {
        std::lock_guard<std::mutex> lock(mu_);
        return std::find(unregistered_.begin(), unregistered_.end(), ptr) !=
               unregistered_.end();
    }

    mutable std::mutex mu_;
    int register_calls_ = 0;
    int unregister_calls_ = 0;
    ErrorCode register_result_ = ErrorCode::OK;
    ErrorCode unregister_result_ = ErrorCode::OK;
    std::map<void*, size_t> registered_;
    std::vector<void*> unregistered_;
};

// Clears the NoF runtime factory seam even when the test body fails.
struct NofFactoryGuard {
    ~NofFactoryGuard() { RealClient::SetNofRuntimeFactoryForTesting(nullptr); }
};

// Clears the TE unregister hook even when the test body fails.
struct TeUnregisterHookGuard {
    ~TeUnregisterHookGuard() {
        RealClient::SetTeUnregisterHookForTesting(nullptr);
    }
};

}  // namespace

// Regression test: closing a client without manually unregistering every
// buffer must still release its SPDK registrations (they live in the
// process-global page registry, so orphaned entries would outlive the client
// and a reopened client could reuse stale translation state).
TEST_F(RealClientTest, TearDownWithoutUnregisterReleasesNofRegistrations) {
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));
    master_address_ = master_.master_address();

    NofFactoryGuard guard;
    auto initiator = std::make_shared<RecordingNofInitiator>();
    RealClient::SetNofRuntimeFactoryForTesting([initiator]() {
        return NofRuntime{initiator, std::make_shared<SystemDmaAllocator>()};
    });

    ASSERT_EQ(py_client_->setup_real("localhost:17931", "P2PHANDSHAKE",
                                     16 * 1024 * 1024, 16 * 1024 * 1024, "tcp",
                                     "", master_address_),
              0);

    std::vector<char> buffer(1 << 20);
    ASSERT_EQ(py_client_->register_buffer(buffer.data(), buffer.size()), 0);
    EXPECT_EQ(initiator->register_calls_, 1);

    // Close WITHOUT unregister_buffer: teardown must release the
    // registration anyway.
    ASSERT_EQ(py_client_->tearDownAll(), 0);
    EXPECT_EQ(initiator->unregister_calls_, 1);
    EXPECT_TRUE(initiator->WasUnregistered(buffer.data()));

    // Reopen: a new client with a fresh initiator registers the same buffer
    // cleanly, with no stale state carried over.
    auto initiator2 = std::make_shared<RecordingNofInitiator>();
    RealClient::SetNofRuntimeFactoryForTesting([initiator2]() {
        return NofRuntime{initiator2, std::make_shared<SystemDmaAllocator>()};
    });
    py_client_ = RealClient::create();
    ASSERT_EQ(py_client_->setup_real("localhost:17932", "P2PHANDSHAKE",
                                     16 * 1024 * 1024, 16 * 1024 * 1024, "tcp",
                                     "", master_address_),
              0);
    ASSERT_EQ(py_client_->register_buffer(buffer.data(), buffer.size()), 0);
    EXPECT_EQ(initiator2->register_calls_, 1);
    EXPECT_EQ(initiator->register_calls_, 1);  // old initiator untouched

    ASSERT_EQ(py_client_->tearDownAll(), 0);
    EXPECT_TRUE(initiator2->WasUnregistered(buffer.data()));
}

// Regression test: a failed NoF registration must NOT fail register_buffer
// as a whole; the buffer remains usable for non-NoF transfers.
TEST_F(RealClientTest, RegisterBufferSucceedsWhenNofRegistrationFails) {
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));
    master_address_ = master_.master_address();

    NofFactoryGuard guard;
    auto initiator = std::make_shared<RecordingNofInitiator>();
    initiator->register_result_ = ErrorCode::INTERNAL_ERROR;
    RealClient::SetNofRuntimeFactoryForTesting([initiator]() {
        return NofRuntime{initiator, std::make_shared<SystemDmaAllocator>()};
    });

    ASSERT_EQ(py_client_->setup_real("localhost:17933", "P2PHANDSHAKE",
                                     16 * 1024 * 1024, 16 * 1024 * 1024, "tcp",
                                     "", master_address_),
              0);

    std::vector<char> buffer(1 << 20);
    // The NoF registration is attempted and fails, but the TE registration —
    // and therefore register_buffer — succeeds.
    ASSERT_EQ(py_client_->register_buffer(buffer.data(), buffer.size()), 0);
    EXPECT_EQ(initiator->register_calls_, 1);

    // unregister_buffer works; the NoF unregister is an idempotent no-op for
    // a buffer the initiator never registered.
    ASSERT_EQ(py_client_->unregister_buffer(buffer.data()), 0);
    EXPECT_EQ(initiator->unregister_calls_, 1);
}

// A failed NoF cleanup must not be reported as a successful
// unregister_buffer: the API propagates the error and keeps the buffer
// recorded so teardown retries the cleanup after TE is unregistered.
TEST_F(RealClientTest, UnregisterBufferPropagatesNofCleanupFailure) {
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));
    master_address_ = master_.master_address();

    NofFactoryGuard guard;
    auto initiator = std::make_shared<RecordingNofInitiator>();
    RealClient::SetNofRuntimeFactoryForTesting([initiator]() {
        return NofRuntime{initiator, std::make_shared<SystemDmaAllocator>()};
    });

    ASSERT_EQ(py_client_->setup_real("localhost:17934", "P2PHANDSHAKE",
                                     16 * 1024 * 1024, 16 * 1024 * 1024, "tcp",
                                     "", master_address_),
              0);

    std::vector<char> buffer(1 << 20);
    ASSERT_EQ(py_client_->register_buffer(buffer.data(), buffer.size()), 0);

    // Backend cleanup fails: unregister_buffer must fail and must NOT drop
    // the buffer record.
    initiator->unregister_result_ = ErrorCode::INTERNAL_ERROR;
    EXPECT_NE(py_client_->unregister_buffer(buffer.data()), 0);
    EXPECT_EQ(initiator->unregister_calls_, 1);

    // Backend recovers: teardown retries the pending cleanup even though TE
    // was already unregistered.
    initiator->unregister_result_ = ErrorCode::OK;
    ASSERT_EQ(py_client_->tearDownAll(), 0);
    EXPECT_EQ(initiator->unregister_calls_, 2);
    EXPECT_TRUE(initiator->WasUnregistered(buffer.data()));
}

// A second unregister_buffer must reach the NoF cleanup even after the first
// attempt already unregistered TE (TE then reports the buffer as
// unregistered and would otherwise return early).
TEST_F(RealClientTest, UnregisterBufferRetryReachesNofCleanup) {
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));
    master_address_ = master_.master_address();

    NofFactoryGuard guard;
    auto initiator = std::make_shared<RecordingNofInitiator>();
    RealClient::SetNofRuntimeFactoryForTesting([initiator]() {
        return NofRuntime{initiator, std::make_shared<SystemDmaAllocator>()};
    });

    ASSERT_EQ(py_client_->setup_real("localhost:17935", "P2PHANDSHAKE",
                                     16 * 1024 * 1024, 16 * 1024 * 1024, "tcp",
                                     "", master_address_),
              0);

    std::vector<char> buffer(1 << 20);
    ASSERT_EQ(py_client_->register_buffer(buffer.data(), buffer.size()), 0);

    initiator->unregister_result_ = ErrorCode::INTERNAL_ERROR;
    EXPECT_NE(py_client_->unregister_buffer(buffer.data()), 0);
    EXPECT_EQ(initiator->unregister_calls_, 1);

    // Without closing the client: the retry reaches the NoF cleanup.
    initiator->unregister_result_ = ErrorCode::OK;
    EXPECT_EQ(py_client_->unregister_buffer(buffer.data()), 0);
    EXPECT_EQ(initiator->unregister_calls_, 2);
    EXPECT_TRUE(initiator->WasUnregistered(buffer.data()));

    // Fully unregistered now: a third call has no record left and returns
    // the TE error without touching the NoF side.
    EXPECT_NE(py_client_->unregister_buffer(buffer.data()), 0);
    EXPECT_EQ(initiator->unregister_calls_, 2);

    ASSERT_EQ(py_client_->tearDownAll(), 0);
}

// Regression test: teardown must NOT report success when a NoF cleanup
// fails — caller-owned buffers may still be DMA-translated, so the failure
// must surface (and the buffer stays recorded). A repeated teardown must
// keep reporting the failure instead of decaying into success, and must
// heal once the backend recovers.
TEST_F(RealClientTest, TearDownReportsNofCleanupFailure) {
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));
    master_address_ = master_.master_address();

    NofFactoryGuard guard;
    auto initiator = std::make_shared<RecordingNofInitiator>();
    RealClient::SetNofRuntimeFactoryForTesting([initiator]() {
        return NofRuntime{initiator, std::make_shared<SystemDmaAllocator>()};
    });

    ASSERT_EQ(py_client_->setup_real("localhost:17943", "P2PHANDSHAKE",
                                     16 * 1024 * 1024, 16 * 1024 * 1024, "tcp",
                                     "", master_address_),
              0);

    std::vector<char> buffer(1 << 20);
    ASSERT_EQ(py_client_->register_buffer(buffer.data(), buffer.size()), 0);

    initiator->unregister_result_ = ErrorCode::INTERNAL_ERROR;
    EXPECT_NE(py_client_->tearDownAll(), 0);
    EXPECT_EQ(initiator->unregister_calls_, 1);

    // The first teardown latched closed_, but the failure is terminal until
    // the cleanup actually succeeds: a second call retries the cleanup walk
    // and must still report the failure.
    EXPECT_NE(py_client_->tearDownAll(), 0);
    EXPECT_EQ(initiator->unregister_calls_, 2);

    // The backend recovers: the retry heals and teardown reports success.
    initiator->unregister_result_ = ErrorCode::OK;
    EXPECT_EQ(py_client_->tearDownAll(), 0);
    EXPECT_EQ(initiator->unregister_calls_, 3);
    EXPECT_TRUE(initiator->WasUnregistered(buffer.data()));
}

// Regression test for a partially failed TE deregistration: the first
// unregister_buffer attempt fails inside TE (e.g. ibv_dereg_mr), and the
// retry sees NOT_REGISTERED because TE metadata was already removed. The
// store must still reach the NoF cleanup on the retry and must not report
// success before every layer is clean.
TEST_F(RealClientTest, UnregisterBufferRecoversAfterTePartialFailure) {
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));
    master_address_ = master_.master_address();

    NofFactoryGuard guard;
    auto initiator = std::make_shared<RecordingNofInitiator>();
    RealClient::SetNofRuntimeFactoryForTesting([initiator]() {
        return NofRuntime{initiator, std::make_shared<SystemDmaAllocator>()};
    });

    ASSERT_EQ(py_client_->setup_real("localhost:17944", "P2PHANDSHAKE",
                                     16 * 1024 * 1024, 16 * 1024 * 1024, "tcp",
                                     "", master_address_),
              0);

    std::vector<char> buffer(1 << 20);
    ASSERT_EQ(py_client_->register_buffer(buffer.data(), buffer.size()), 0);
    EXPECT_EQ(initiator->unregister_calls_, 0);

    // Replay the TE failure sequence: the first call fails as a partial
    // deregistration, the second reports NOT_REGISTERED (TE metadata was
    // removed before the MR deregistration failed).
    TeUnregisterHookGuard hook_guard;
    int hook_calls = 0;
    RealClient::SetTeUnregisterHookForTesting(
        [&hook_calls](void*) -> tl::expected<void, ErrorCode> {
            ++hook_calls;
            if (hook_calls == 1) {
                return tl::unexpected(ErrorCode::INTERNAL_ERROR);
            }
            return tl::unexpected(ErrorCode::NOT_REGISTERED);
        });

    // First attempt: real TE failure propagates, record kept, NoF untouched.
    EXPECT_NE(py_client_->unregister_buffer(buffer.data()), 0);
    EXPECT_EQ(initiator->unregister_calls_, 0);

    // Retry: NOT_REGISTERED is a truthful "TE clean" (the TE side retries a
    // stuck MR deregistration before reporting it), so the store proceeds to
    // the NoF cleanup and completes.
    EXPECT_EQ(py_client_->unregister_buffer(buffer.data()), 0);
    EXPECT_EQ(initiator->unregister_calls_, 1);
    EXPECT_TRUE(initiator->WasUnregistered(buffer.data()));

    // Fully cleaned: a third call has no record and fails without touching
    // the NoF side.
    EXPECT_NE(py_client_->unregister_buffer(buffer.data()), 0);
    EXPECT_EQ(initiator->unregister_calls_, 1);

    ASSERT_EQ(py_client_->tearDownAll(), 0);
}

// Regression for the read-side half of the dangling-replica problem: a
// COMPLETE LOCAL_DISK replica whose backing file physically disappeared
// used to make every read return empty bytes forever while the master kept
// advertising the key. The batch get path must now heal it like the Put
// path does: prove the file gone, evict the replica, and stop advertising
// the key instead of returning a silent empty value.
TEST_F(RealClientTest, BatchGetBufferHealsDanglingLocalDiskReplica) {
    ScopedEnvVar local_memcpy("MC_STORE_MEMCPY", "1");
    ScopedEnvVar heartbeat("MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS", "1");
    ScopedEnvVar storage_backend("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR",
                                 "bucket_storage_backend");
    ScopedEnvVar bucket_keys("MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT", "1");

    char path[] = "/tmp/mooncake_ssd_dangling_heal_XXXXXX";
    const char* created = mkdtemp(path);
    ASSERT_NE(created, nullptr);
    ssd_path_ = created;

    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder()
                                  .set_enable_offload(true)
                                  .set_default_kv_lease_ttl(10)
                                  .build()));
    master_address_ = master_.master_address();
    ASSERT_EQ(
        py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024, "tcp", "",
                               master_address_, nullptr, "", true, ssd_path_),
        0);

    constexpr size_t kSize = 64 * 1024;
    std::vector<char> source(kSize);
    for (size_t i = 0; i < source.size(); ++i) {
        source[i] = static_cast<char>((i * 31 + 7) & 0xFF);
    }
    const std::string key = "dangling_local_disk_heal";
    ASSERT_EQ(py_client_->put(key, source), 0);

    bool disk_ready = false;
    const auto offload_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (std::chrono::steady_clock::now() < offload_deadline && !disk_ready) {
        for (const auto& replica : py_client_->get_replica_desc(key)) {
            if (replica.is_local_disk_replica()) {
                disk_ready = true;
            }
        }
        if (!disk_ready) {
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
    }
    ASSERT_TRUE(disk_ready);

    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    const auto clear_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    bool memory_cleared = false;
    while (std::chrono::steady_clock::now() < clear_deadline) {
        if (py_client_->batch_replica_clear({key}, "localhost:17813").size() ==
            1) {
            memory_cleared = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    ASSERT_TRUE(memory_cleared);
    ASSERT_EQ(py_client_->get_replica_desc(key).size(), 1u);
    ASSERT_TRUE(
        py_client_->get_replica_desc(key).front().is_local_disk_replica());

    // The disk-only read works before the wipe, so the later failure comes
    // from the missing file, not from a setup mistake.
    auto before = py_client_->batch_get_buffer({key});
    ASSERT_EQ(before.size(), 1u);
    ASSERT_NE(before[0], nullptr);

    // The #3709 shape: the backing files are wiped while the master keeps
    // the completed replica in metadata.
    std::error_code ec;
    for (const auto& entry : std::filesystem::directory_iterator(ssd_path_)) {
        std::filesystem::remove_all(entry.path(), ec);
        ASSERT_FALSE(ec) << ec.message();
    }

    auto after = py_client_->batch_get_buffer({key});
    ASSERT_EQ(after.size(), 1u);
    EXPECT_EQ(after[0], nullptr);
    // The dead replica must be evicted: the master stops advertising the
    // key instead of letting every later read come back empty.
    EXPECT_TRUE(py_client_->get_replica_desc(key).empty());
}

// fcczzz's race on #3889: a reader fails on replica R1, and before its
// verify reaches the owner a remove + re-put replaces R1 with a fresh
// record on the same owner. The conditional eviction must compare the
// reader's replica id against the master's current record atomically under
// the shard write lock and refuse when they differ, leaving the replacement
// untouched.
TEST_F(RealClientTest, ConditionalEvictLeavesReplacedReplicaUntouched) {
    ScopedEnvVar local_memcpy("MC_STORE_MEMCPY", "1");
    ScopedEnvVar heartbeat("MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS", "1");
    ScopedEnvVar storage_backend("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR",
                                 "bucket_storage_backend");
    ScopedEnvVar bucket_keys("MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT", "1");

    char path[] = "/tmp/mooncake_ssd_conditional_evict_XXXXXX";
    const char* created = mkdtemp(path);
    ASSERT_NE(created, nullptr);
    ssd_path_ = created;

    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder()
                                  .set_enable_offload(true)
                                  .set_default_kv_lease_ttl(10)
                                  .build()));
    master_address_ = master_.master_address();
    ASSERT_EQ(
        py_client_->setup_real("localhost:17814", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024, "tcp", "",
                               master_address_, nullptr, "", true, ssd_path_),
        0);

    constexpr size_t kSize = 64 * 1024;
    std::vector<char> source(kSize);
    for (size_t i = 0; i < source.size(); ++i) {
        source[i] = static_cast<char>((i * 31 + 7) & 0xFF);
    }
    const std::string key = "conditional_evict_replace_race";
    ASSERT_EQ(py_client_->put(key, source), 0);

    Replica::Descriptor r1;
    {
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(10);
        while (std::chrono::steady_clock::now() < deadline) {
            for (const auto& replica : py_client_->get_replica_desc(key)) {
                if (replica.is_local_disk_replica()) {
                    r1 = replica;
                    break;
                }
            }
            if (r1.is_local_disk_replica()) {
                break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
        ASSERT_TRUE(r1.is_local_disk_replica())
            << "no local disk replica advertised";
    }
    const UUID owner_id = r1.get_local_disk_descriptor().client_id;

    // The id the reader carries no longer matches the current record: the
    // eviction is refused and R1 stays.
    auto stale = master_.service()->EvictDiskReplicaIfCurrent(
        owner_id, key, std::string(TenantId::kDefaultValue),
        ReplicaType::LOCAL_DISK, r1.id + 1000);
    ASSERT_TRUE(stale.has_value());
    EXPECT_FALSE(*stale) << "an id that is not current must not evict";
    bool r1_survives = false;
    for (const auto& replica : py_client_->get_replica_desc(key)) {
        if (replica.is_local_disk_replica() && replica.id == r1.id) {
            r1_survives = true;
        }
    }
    EXPECT_TRUE(r1_survives);

    // The same call with the current id is the positive control: it evicts.
    auto current = master_.service()->EvictDiskReplicaIfCurrent(
        owner_id, key, std::string(TenantId::kDefaultValue),
        ReplicaType::LOCAL_DISK, r1.id);
    ASSERT_TRUE(current.has_value());
    EXPECT_TRUE(*current);
    for (const auto& replica : py_client_->get_replica_desc(key)) {
        EXPECT_FALSE(replica.is_local_disk_replica());
    }

    // Now the remove + re-put half of the race. The fresh object comes back
    // memory-only here: the bucket backend dedupes the re-offload against
    // its persisted entry (a separate quirk, not what this test pins down).
    // The stale verify carrying R1's id must still be refused and must not
    // disturb the replacement.
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    const auto remove_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (py_client_->remove(key) != 0) {
        ASSERT_LT(std::chrono::steady_clock::now(), remove_deadline)
            << "remove never succeeded";
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    ASSERT_EQ(py_client_->put(key, source), 0);

    Replica::Descriptor fresh;
    {
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(2);
        while (std::chrono::steady_clock::now() < deadline) {
            for (const auto& replica : py_client_->get_replica_desc(key)) {
                if (replica.is_memory_replica() && replica.id != r1.id) {
                    fresh = replica;
                    break;
                }
            }
            if (fresh.is_memory_replica()) {
                break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
        ASSERT_TRUE(fresh.is_memory_replica())
            << "re-put did not advertise a fresh memory replica";
    }

    auto after_reput = master_.service()->EvictDiskReplicaIfCurrent(
        owner_id, key, std::string(TenantId::kDefaultValue),
        ReplicaType::LOCAL_DISK, r1.id);
    ASSERT_TRUE(after_reput.has_value());
    EXPECT_FALSE(*after_reput)
        << "the replaced record must not answer a stale eviction";
    bool fresh_survives = false;
    for (const auto& replica : py_client_->get_replica_desc(key)) {
        if (replica.id == fresh.id) {
            fresh_survives = true;
        }
    }
    EXPECT_TRUE(fresh_survives);
}

// fcczzz's counterexample on #3889: two disk-only keys in separate bucket
// files on one owner, only A's file wiped. A failed batch must heal A while
// leaving the healthy B alone — the probe used to answer "gone" for B too,
// because it asked the raw object key against tenant-scoped storage keys
// and never checked the physical file.
TEST_F(RealClientTest, BatchGetBufferWipedSiblingPreservesHealthyReplica) {
    ScopedEnvVar local_memcpy("MC_STORE_MEMCPY", "1");
    ScopedEnvVar heartbeat("MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS", "1");
    ScopedEnvVar storage_backend("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR",
                                 "bucket_storage_backend");
    ScopedEnvVar bucket_keys("MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT", "1");

    char path[] = "/tmp/mooncake_ssd_mixed_heal_XXXXXX";
    const char* created = mkdtemp(path);
    ASSERT_NE(created, nullptr);
    ssd_path_ = created;

    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder()
                                  .set_enable_offload(true)
                                  .set_default_kv_lease_ttl(10)
                                  .build()));
    master_address_ = master_.master_address();
    ASSERT_EQ(
        py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024, "tcp", "",
                               master_address_, nullptr, "", true, ssd_path_),
        0);

    constexpr size_t kSize = 64 * 1024;
    std::vector<char> source(kSize);
    for (size_t i = 0; i < source.size(); ++i) {
        source[i] = static_cast<char>((i * 31 + 7) & 0xFF);
    }
    const std::string key_a = "mixed_heal_missing";
    const std::string key_b = "mixed_heal_healthy";
    ASSERT_EQ(py_client_->put(key_a, source), 0);

    auto wait_disk_replica = [&](const std::string& k) {
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(10);
        while (std::chrono::steady_clock::now() < deadline) {
            for (const auto& replica : py_client_->get_replica_desc(k)) {
                if (replica.is_local_disk_replica()) {
                    return true;
                }
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
        return false;
    };
    auto clear_memory_replica = [&](const std::string& k) {
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(2);
        while (std::chrono::steady_clock::now() < deadline) {
            if (py_client_->batch_replica_clear({k}, "localhost:17813")
                    .size() == 1) {
                return true;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
        return false;
    };
    ASSERT_TRUE(wait_disk_replica(key_a));
    ASSERT_TRUE(clear_memory_replica(key_a));

    // Everything in the offload dir right now belongs to A's bucket. B gets
    // its own bucket file later, so this snapshot is how we wipe only A.
    std::vector<std::filesystem::path> files_a;
    for (const auto& entry : std::filesystem::directory_iterator(ssd_path_)) {
        files_a.push_back(entry.path());
    }
    ASSERT_FALSE(files_a.empty());

    ASSERT_EQ(py_client_->put(key_b, source), 0);
    ASSERT_TRUE(wait_disk_replica(key_b));
    ASSERT_TRUE(clear_memory_replica(key_b));

    // Both disk-only reads work before the wipe, so the later failure comes
    // from the missing file, not from a setup mistake.
    auto before = py_client_->batch_get_buffer({key_a, key_b});
    ASSERT_EQ(before.size(), 2u);
    ASSERT_NE(before[0], nullptr);
    ASSERT_NE(before[1], nullptr);

    std::error_code ec;
    for (const auto& file : files_a) {
        std::filesystem::remove_all(file, ec);
        ASSERT_FALSE(ec) << ec.message();
    }

    auto after = py_client_->batch_get_buffer({key_a, key_b});
    ASSERT_EQ(after.size(), 2u);
    // A's backing file is proven gone: its replica is evicted and the read
    // surfaces a real miss.
    EXPECT_EQ(after[0], nullptr);
    EXPECT_TRUE(py_client_->get_replica_desc(key_a).empty());
    // B's file is byte-for-byte intact: no eviction, and the read must
    // still return its data.
    ASSERT_NE(after[1], nullptr);
    EXPECT_EQ(py_client_->get_replica_desc(key_b).size(), 1u);
}

// fcczzz's second counterexample on #3889: request {A, B, B} with A's
// bucket file wiped and B healthy on the same owner. The batch dies
// wholesale, B's standalone retry succeeds, but the healed status used to
// stay an error, so the duplicate fan-out skipped the copy and the second B
// came back null.
TEST_F(RealClientTest, BatchGetBufferHealedKeyFeedsDuplicateFanOut) {
    ScopedEnvVar local_memcpy("MC_STORE_MEMCPY", "1");
    ScopedEnvVar heartbeat("MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS", "1");
    ScopedEnvVar storage_backend("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR",
                                 "bucket_storage_backend");
    ScopedEnvVar bucket_keys("MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT", "1");

    char path[] = "/tmp/mooncake_ssd_dup_heal_XXXXXX";
    const char* created = mkdtemp(path);
    ASSERT_NE(created, nullptr);
    ssd_path_ = created;

    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder()
                                  .set_enable_offload(true)
                                  .set_default_kv_lease_ttl(10)
                                  .build()));
    master_address_ = master_.master_address();
    ASSERT_EQ(
        py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024, "tcp", "",
                               master_address_, nullptr, "", true, ssd_path_),
        0);

    constexpr size_t kSize = 64 * 1024;
    std::vector<char> source(kSize);
    for (size_t i = 0; i < source.size(); ++i) {
        source[i] = static_cast<char>((i * 31 + 7) & 0xFF);
    }
    const std::string key_a = "dup_heal_missing";
    const std::string key_b = "dup_heal_healthy";
    ASSERT_EQ(py_client_->put(key_a, source), 0);

    auto wait_disk_replica = [&](const std::string& k) {
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(10);
        while (std::chrono::steady_clock::now() < deadline) {
            for (const auto& replica : py_client_->get_replica_desc(k)) {
                if (replica.is_local_disk_replica()) {
                    return true;
                }
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
        return false;
    };
    auto clear_memory_replica = [&](const std::string& k) {
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(2);
        while (std::chrono::steady_clock::now() < deadline) {
            if (py_client_->batch_replica_clear({k}, "localhost:17813")
                    .size() == 1) {
                return true;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
        return false;
    };
    ASSERT_TRUE(wait_disk_replica(key_a));
    ASSERT_TRUE(clear_memory_replica(key_a));

    // Everything in the offload dir right now belongs to A's bucket.
    std::vector<std::filesystem::path> files_a;
    for (const auto& entry : std::filesystem::directory_iterator(ssd_path_)) {
        files_a.push_back(entry.path());
    }
    ASSERT_FALSE(files_a.empty());

    ASSERT_EQ(py_client_->put(key_b, source), 0);
    ASSERT_TRUE(wait_disk_replica(key_b));
    ASSERT_TRUE(clear_memory_replica(key_b));

    std::error_code ec;
    for (const auto& file : files_a) {
        std::filesystem::remove_all(file, ec);
        ASSERT_FALSE(ec) << ec.message();
    }

    auto after = py_client_->batch_get_buffer({key_a, key_b, key_b});
    ASSERT_EQ(after.size(), 3u);
    EXPECT_EQ(after[0], nullptr);
    EXPECT_TRUE(py_client_->get_replica_desc(key_a).empty());
    // Both B entries must carry the healed data: the primary is repopulated
    // by the bounded retry, the duplicate is served by the fan-out copy.
    ASSERT_NE(after[1], nullptr);
    ASSERT_NE(after[2], nullptr);
    EXPECT_EQ(std::memcmp(after[1]->ptr(), source.data(), kSize), 0);
    EXPECT_EQ(std::memcmp(after[2]->ptr(), source.data(), kSize), 0);
    EXPECT_EQ(py_client_->get_replica_desc(key_b).size(), 1u);
}

// fcczzz's first counterexample on #3889: a truncated bucket file keeps the
// existence probe at kPresent while every read fails. The retry used to
// recurse with healing enabled, burning one arena buffer per level until
// allocation or the stack gave out; now it runs exactly once with healing
// off and surfaces the error. The file exists, so the replica must stay.
TEST_F(RealClientTest, BatchGetBufferTruncatedBucketFileSurfacesMiss) {
    ScopedEnvVar local_memcpy("MC_STORE_MEMCPY", "1");
    ScopedEnvVar heartbeat("MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS", "1");
    ScopedEnvVar storage_backend("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR",
                                 "bucket_storage_backend");
    ScopedEnvVar bucket_keys("MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT", "1");

    char path[] = "/tmp/mooncake_ssd_trunc_heal_XXXXXX";
    const char* created = mkdtemp(path);
    ASSERT_NE(created, nullptr);
    ssd_path_ = created;

    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder()
                                  .set_enable_offload(true)
                                  .set_default_kv_lease_ttl(10)
                                  .build()));
    master_address_ = master_.master_address();
    ASSERT_EQ(
        py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024, "tcp", "",
                               master_address_, nullptr, "", true, ssd_path_),
        0);

    constexpr size_t kSize = 64 * 1024;
    std::vector<char> source(kSize);
    for (size_t i = 0; i < source.size(); ++i) {
        source[i] = static_cast<char>((i * 31 + 7) & 0xFF);
    }
    const std::string key = "trunc_heal_missing";
    ASSERT_EQ(py_client_->put(key, source), 0);

    auto wait_disk_replica = [&]() {
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(10);
        while (std::chrono::steady_clock::now() < deadline) {
            for (const auto& replica : py_client_->get_replica_desc(key)) {
                if (replica.is_local_disk_replica()) {
                    return true;
                }
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
        return false;
    };
    ASSERT_TRUE(wait_disk_replica());
    const auto clear_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    bool memory_cleared = false;
    while (std::chrono::steady_clock::now() < clear_deadline) {
        if (py_client_->batch_replica_clear({key}, "localhost:17813").size() ==
            1) {
            memory_cleared = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    ASSERT_TRUE(memory_cleared);

    auto before = py_client_->batch_get_buffer({key});
    ASSERT_EQ(before.size(), 1u);
    ASSERT_NE(before[0], nullptr);

    // Truncate every bucket file: the physical file still exists, so the
    // heal probe keeps answering kPresent, but no read can succeed.
    std::error_code ec;
    for (const auto& entry : std::filesystem::directory_iterator(ssd_path_)) {
        if (std::filesystem::is_regular_file(entry.path(), ec)) {
            std::filesystem::resize_file(entry.path(), 1024, ec);
            ASSERT_FALSE(ec) << ec.message();
        }
    }

    auto after = py_client_->batch_get_buffer({key});
    ASSERT_EQ(after.size(), 1u);
    EXPECT_EQ(after[0], nullptr);
    // kPresent means no eviction: the key stays advertised even though this
    // read could not be served.
    EXPECT_EQ(py_client_->get_replica_desc(key).size(), 1u);
}

// fcczzz's review on #3889: the heal used to live only in the batch path
// and refused to act unless every COMPLETE replica was the caller's own
// LOCAL_DISK, so a remote reader could never evict the owner's dangling
// replica. A second client with no SSD of its own reads the owner's wiped
// replica through the single-key get path: the read misses, and the probe
// to the owner must still evict the dead replica.
TEST_F(RealClientTest,
       GetBufferRemoteReaderHealsOwnersDanglingLocalDiskReplica) {
    ScopedEnvVar local_memcpy("MC_STORE_MEMCPY", "1");
    ScopedEnvVar heartbeat("MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS", "1");
    ScopedEnvVar storage_backend("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR",
                                 "bucket_storage_backend");
    ScopedEnvVar bucket_keys("MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT", "1");

    char path[] = "/tmp/mooncake_ssd_remote_get_heal_XXXXXX";
    const char* created = mkdtemp(path);
    ASSERT_NE(created, nullptr);
    ssd_path_ = created;

    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder()
                                  .set_enable_offload(true)
                                  .set_default_kv_lease_ttl(10)
                                  .build()));
    master_address_ = master_.master_address();
    // The owner holds the SSD offload; the reader has no disk of its own
    // and can only reach the replica over the owner's offload RPC. The
    // reader joins after the offload completes, the way a second node
    // would.
    ASSERT_EQ(
        py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024, "tcp", "",
                               master_address_, nullptr, "", true, ssd_path_),
        0);

    constexpr size_t kSize = 64 * 1024;
    std::vector<char> source(kSize);
    for (size_t i = 0; i < source.size(); ++i) {
        source[i] = static_cast<char>((i * 31 + 7) & 0xFF);
    }
    const std::string key = "remote_reader_get_heal";
    ASSERT_EQ(py_client_->put(key, source), 0);

    const auto disk_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(10);
    bool disk_ready = false;
    while (std::chrono::steady_clock::now() < disk_deadline && !disk_ready) {
        for (const auto& replica : py_client_->get_replica_desc(key)) {
            if (replica.is_local_disk_replica()) disk_ready = true;
        }
        if (!disk_ready) {
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
    }
    ASSERT_TRUE(disk_ready);
    const auto clear_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    bool memory_cleared = false;
    while (std::chrono::steady_clock::now() < clear_deadline) {
        if (py_client_->batch_replica_clear({key}, "localhost:17813").size() ==
            1) {
            memory_cleared = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    ASSERT_TRUE(memory_cleared);

    auto reader = RealClient::create();
    ASSERT_EQ(
        reader->setup_real("localhost:17814", "P2PHANDSHAKE", 16 * 1024 * 1024,
                           16 * 1024 * 1024, "tcp", "", master_address_),
        0);

    // Sanity: the remote single-key read works while the file is there.
    ASSERT_NE(reader->get_buffer(key), nullptr);

    std::error_code ec;
    for (const auto& entry : std::filesystem::directory_iterator(ssd_path_)) {
        std::filesystem::remove_all(entry.path(), ec);
        ASSERT_FALSE(ec) << ec.message();
    }

    // Nothing about the wiped replica belongs to the reader, yet its miss
    // must still get the dead replica evicted.
    EXPECT_EQ(reader->get_buffer(key), nullptr);
    EXPECT_TRUE(py_client_->get_replica_desc(key).empty());

    reader->tearDownAll();
}

// Same remote-reader shape through the batch path: the reader's failed
// batch read must find the failed replica by the endpoint it actually read
// from and have the owner evict it.
TEST_F(RealClientTest,
       BatchGetBufferRemoteReaderHealsOwnersDanglingLocalDiskReplica) {
    ScopedEnvVar local_memcpy("MC_STORE_MEMCPY", "1");
    ScopedEnvVar heartbeat("MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS", "1");
    ScopedEnvVar storage_backend("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR",
                                 "bucket_storage_backend");
    ScopedEnvVar bucket_keys("MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT", "1");

    char path[] = "/tmp/mooncake_ssd_remote_batch_heal_XXXXXX";
    const char* created = mkdtemp(path);
    ASSERT_NE(created, nullptr);
    ssd_path_ = created;

    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder()
                                  .set_enable_offload(true)
                                  .set_default_kv_lease_ttl(10)
                                  .build()));
    master_address_ = master_.master_address();
    ASSERT_EQ(
        py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024, "tcp", "",
                               master_address_, nullptr, "", true, ssd_path_),
        0);

    constexpr size_t kSize = 64 * 1024;
    std::vector<char> source(kSize);
    for (size_t i = 0; i < source.size(); ++i) {
        source[i] = static_cast<char>((i * 31 + 7) & 0xFF);
    }
    const std::string key = "remote_reader_batch_heal";
    ASSERT_EQ(py_client_->put(key, source), 0);

    const auto disk_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(10);
    bool disk_ready = false;
    while (std::chrono::steady_clock::now() < disk_deadline && !disk_ready) {
        for (const auto& replica : py_client_->get_replica_desc(key)) {
            if (replica.is_local_disk_replica()) disk_ready = true;
        }
        if (!disk_ready) {
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
    }
    ASSERT_TRUE(disk_ready);
    const auto clear_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    bool memory_cleared = false;
    while (std::chrono::steady_clock::now() < clear_deadline) {
        if (py_client_->batch_replica_clear({key}, "localhost:17813").size() ==
            1) {
            memory_cleared = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    ASSERT_TRUE(memory_cleared);

    // The reader joins after the offload completed, like a second node
    // would.
    auto reader = RealClient::create();
    ASSERT_EQ(
        reader->setup_real("localhost:17814", "P2PHANDSHAKE", 16 * 1024 * 1024,
                           16 * 1024 * 1024, "tcp", "", master_address_),
        0);

    auto before = reader->batch_get_buffer({key});
    ASSERT_EQ(before.size(), 1u);
    ASSERT_NE(before[0], nullptr);

    std::error_code ec;
    for (const auto& entry : std::filesystem::directory_iterator(ssd_path_)) {
        std::filesystem::remove_all(entry.path(), ec);
        ASSERT_FALSE(ec) << ec.message();
    }

    auto after = reader->batch_get_buffer({key});
    ASSERT_EQ(after.size(), 1u);
    EXPECT_EQ(after[0], nullptr);
    EXPECT_TRUE(py_client_->get_replica_desc(key).empty());

    reader->tearDownAll();
}

// fcczzz's review on #3889: an SSD owner can hold objects recorded under a
// different tenant than its own. The verify handler used to probe the
// scoped file and emit the eviction under the owner's own tenant, so the
// probe missed the tenant-scoped file and the eviction went to a master
// record that does not exist (OBJECT_NOT_FOUND, swallowed as success),
// leaving the dangling replica advertised. The verify request now carries
// the reader's tenant, which always matches the tenant the write path
// scoped the file with, and both the probe and the eviction go through it.
//
// The owner is the cross-tenant side here: it runs on tenant-a while the
// object and its callers stay on default, which also keeps the memory
// replica clearable through the default-scoped batch_replica_clear RPC.
TEST_F(RealClientTest, GetBufferHealUsesReaderTenantForCrossTenantReplica) {
    ScopedEnvVar local_memcpy("MC_STORE_MEMCPY", "1");
    ScopedEnvVar heartbeat("MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS", "1");
    ScopedEnvVar storage_backend("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR",
                                 "bucket_storage_backend");
    ScopedEnvVar bucket_keys("MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT", "1");

    char path[] = "/tmp/mooncake_ssd_cross_tenant_heal_XXXXXX";
    const char* created = mkdtemp(path);
    ASSERT_NE(created, nullptr);
    ssd_path_ = created;

    // Tenant isolation has to be on for the mismatch to exist: with it off
    // the master resolves every tenant to default and the owner's tenant
    // can never differ from the object's.
    char quota_path[] = "/tmp/mooncake_tenant_quota_heal_XXXXXX.yaml";
    const int quota_fd = mkstemps(quota_path, 5);
    ASSERT_NE(quota_fd, -1);
    const char quota_yaml[] =
        "version: 1\n\ntenants:\n"
        "  - name: \"default\"\n    quota: 1073741824\n"
        "  - name: \"tenant-a\"\n    quota: 1073741824\n";
    ASSERT_EQ(::write(quota_fd, quota_yaml, sizeof(quota_yaml) - 1),
              (ssize_t)(sizeof(quota_yaml) - 1));
    ::close(quota_fd);

    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder()
                                  .set_enable_offload(true)
                                  .set_default_kv_lease_ttl(10)
                                  .set_enable_multi_tenants(true)
                                  .set_tenant_quota_connector_uri(quota_path)
                                  .build()));
    master_address_ = master_.master_address();
    // The SSD owner runs on tenant-a. The object and its caller stay on the
    // default tenant, so the offload file is written under the default
    // scope while the owner's own tenant is wrong for both the probe and
    // the eviction.
    ASSERT_EQ(py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                                     16 * 1024 * 1024, 16 * 1024 * 1024, "tcp",
                                     "", master_address_, nullptr, "", true,
                                     ssd_path_, "tenant-a"),
              0);

    // The caller mounts no segment of its own, so the put allocates on the
    // owner's segment and the offload task lands on the owner.
    auto caller = RealClient::create();
    ASSERT_EQ(caller->setup_real("localhost:17815", "P2PHANDSHAKE", 0,
                                 16 * 1024 * 1024, "tcp", "", master_address_),
              0);

    constexpr size_t kSize = 64 * 1024;
    std::vector<char> source(kSize);
    for (size_t i = 0; i < source.size(); ++i) {
        source[i] = static_cast<char>((i * 31 + 7) & 0xFF);
    }
    const std::string key = "cross_tenant_heal";
    ASSERT_EQ(caller->put(key, source), 0);

    const auto disk_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(10);
    bool disk_ready = false;
    while (std::chrono::steady_clock::now() < disk_deadline && !disk_ready) {
        for (const auto& replica : caller->get_replica_desc(key)) {
            if (replica.is_local_disk_replica()) disk_ready = true;
        }
        if (!disk_ready) {
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
    }
    ASSERT_TRUE(disk_ready);
    const auto clear_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    bool memory_cleared = false;
    while (std::chrono::steady_clock::now() < clear_deadline) {
        if (caller->batch_replica_clear({key}, "localhost:17813").size() == 1) {
            memory_cleared = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    ASSERT_TRUE(memory_cleared);

    // Sanity: the cross-tenant remote read works while the file is there.
    ASSERT_NE(caller->get_buffer(key), nullptr);

    std::error_code ec;
    for (const auto& entry : std::filesystem::directory_iterator(ssd_path_)) {
        std::filesystem::remove_all(entry.path(), ec);
        ASSERT_FALSE(ec) << ec.message();
    }

    // The probe must look under the caller's (default) tenant and the
    // eviction must hit the default master record; going out with the
    // owner's tenant-a leaves the dangling replica advertised here.
    EXPECT_EQ(caller->get_buffer(key), nullptr);
    EXPECT_TRUE(caller->get_replica_desc(key).empty());

    caller->tearDownAll();
    std::remove(quota_path);
}

// fcczzz's review on #3889 (isolation-off follow-up): with tenant isolation
// disabled the master resolves every request to "default", so the offload
// file is written under the default scope no matter what tenant a reader is
// configured with. A tenant-a reader's verify then probed the tenant-a
// scope, reported the healthy default-scoped file missing, and the master
// normalized the follow-up eviction to "default" and deleted that healthy
// replica. On a scoped miss the handler now also probes the default scope
// and answers undetermined instead of evicting on the ambiguity.
TEST_F(RealClientTest,
       GetBufferHealDoesNotEvictHealthyReplicaWhenTenancyIsOff) {
    ScopedEnvVar local_memcpy("MC_STORE_MEMCPY", "1");
    ScopedEnvVar heartbeat("MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS", "1");
    ScopedEnvVar storage_backend("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR",
                                 "bucket_storage_backend");
    ScopedEnvVar bucket_keys("MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT", "1");

    char path[] = "/tmp/mooncake_ssd_tenancy_off_heal_XXXXXX";
    const char* created = mkdtemp(path);
    ASSERT_NE(created, nullptr);
    ssd_path_ = created;

    // No enable_multi_tenants: the master resolves everything to "default".
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder()
                                  .set_enable_offload(true)
                                  .set_default_kv_lease_ttl(10)
                                  .build()));
    master_address_ = master_.master_address();
    ASSERT_EQ(
        py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024, "tcp", "",
                               master_address_, nullptr, "", true, ssd_path_),
        0);

    constexpr size_t kSize = 64 * 1024;
    std::vector<char> source(kSize);
    for (size_t i = 0; i < source.size(); ++i) {
        source[i] = static_cast<char>((i * 31 + 7) & 0xFF);
    }
    const std::string key = "tenancy_off_heal";
    ASSERT_EQ(py_client_->put(key, source), 0);

    const auto disk_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(10);
    bool disk_ready = false;
    while (std::chrono::steady_clock::now() < disk_deadline && !disk_ready) {
        for (const auto& replica : py_client_->get_replica_desc(key)) {
            if (replica.is_local_disk_replica()) disk_ready = true;
        }
        if (!disk_ready) {
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
    }
    ASSERT_TRUE(disk_ready);
    const auto clear_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    bool memory_cleared = false;
    while (std::chrono::steady_clock::now() < clear_deadline) {
        if (py_client_->batch_replica_clear({key}, "localhost:17813").size() ==
            1) {
            memory_cleared = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    ASSERT_TRUE(memory_cleared);

    // A reader configured for tenant-a still sees the replica (the master
    // resolves its query to "default"), but its storage read is scoped with
    // its own tenant and misses. Its verify must NOT evict the healthy
    // default replica.
    auto reader = RealClient::create();
    ASSERT_EQ(
        reader->setup_real("localhost:17814", "P2PHANDSHAKE", 16 * 1024 * 1024,
                           16 * 1024 * 1024, "tcp", "", master_address_,
                           nullptr, "", false, "", "tenant-a"),
        0);

    EXPECT_EQ(reader->get_buffer(key), nullptr);
    bool disk_replica_survives = false;
    for (const auto& replica : py_client_->get_replica_desc(key)) {
        if (replica.is_local_disk_replica()) disk_replica_survives = true;
    }
    EXPECT_TRUE(disk_replica_survives);

    reader->tearDownAll();
}

// fcczzz's review on #3889 (second round): with tenant isolation on, a
// tenant-scoped object whose backing file is gone must still be evicted
// even when a healthy same-named object sits under the default scope on the
// same owner. Probing the default scope on a tenant-scoped miss made the
// healthy default object shield the dangling tenant one: the verify
// answered undetermined forever and the dangling replica kept being
// advertised. The master now stamps the query's resolved tenant on
// GetReplicaListResponse, the reader forwards it in the verify request, and
// the owner probes and evicts under that exact scope instead of guessing.
TEST_F(RealClientTest,
       GetBufferHealEvictsTenantReplicaDespiteHealthyDefaultScope) {
    ScopedEnvVar local_memcpy("MC_STORE_MEMCPY", "1");
    ScopedEnvVar heartbeat("MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS", "1");
    ScopedEnvVar storage_backend("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR",
                                 "bucket_storage_backend");
    ScopedEnvVar bucket_keys("MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT", "1");

    char path[] = "/tmp/mooncake_ssd_tenant_scope_heal_XXXXXX";
    const char* created = mkdtemp(path);
    ASSERT_NE(created, nullptr);
    ssd_path_ = created;

    char quota_path[] = "/tmp/mooncake_tenant_quota_scope_heal_XXXXXX.yaml";
    const int quota_fd = mkstemps(quota_path, 5);
    ASSERT_NE(quota_fd, -1);
    const char quota_yaml[] =
        "version: 1\n\ntenants:\n"
        "  - name: \"default\"\n    quota: 1073741824\n"
        "  - name: \"tenant-a\"\n    quota: 1073741824\n";
    ASSERT_EQ(::write(quota_fd, quota_yaml, sizeof(quota_yaml) - 1),
              (ssize_t)(sizeof(quota_yaml) - 1));
    ::close(quota_fd);

    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder()
                                  .set_enable_offload(true)
                                  .set_default_kv_lease_ttl(10)
                                  .set_enable_multi_tenants(true)
                                  .set_tenant_quota_connector_uri(quota_path)
                                  .build()));
    master_address_ = master_.master_address();
    // One SSD owner holds both scopes: it runs on tenant-a, and both the
    // tenant-a object and the default object offload onto its disk.
    ASSERT_EQ(py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                                     16 * 1024 * 1024, 16 * 1024 * 1024, "tcp",
                                     "", master_address_, nullptr, "", true,
                                     ssd_path_, "tenant-a"),
              0);

    auto tenant_caller = RealClient::create();
    ASSERT_EQ(tenant_caller->setup_real(
                  "localhost:17814", "P2PHANDSHAKE", 0, 16 * 1024 * 1024, "tcp",
                  "", master_address_, nullptr, "", false, "", "tenant-a"),
              0);
    auto default_caller = RealClient::create();
    ASSERT_EQ(default_caller->setup_real("localhost:17815", "P2PHANDSHAKE", 0,
                                         16 * 1024 * 1024, "tcp", "",
                                         master_address_),
              0);

    constexpr size_t kSize = 64 * 1024;
    std::vector<char> source(kSize);
    for (size_t i = 0; i < source.size(); ++i) {
        source[i] = static_cast<char>((i * 31 + 7) & 0xFF);
    }
    const std::string key = "tenant_scope_heal";

    auto wait_disk_ready = [&](RealClient* c) {
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(10);
        while (std::chrono::steady_clock::now() < deadline) {
            for (const auto& replica : c->get_replica_desc(key)) {
                if (replica.is_local_disk_replica()) return true;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
        return false;
    };
    auto clear_memory = [&](RealClient* c) {
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(2);
        while (std::chrono::steady_clock::now() < deadline) {
            if (c->batch_replica_clear({key}, "localhost:17813").size() == 1) {
                return true;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
        return false;
    };

    // tenant-a's object first, then wipe the disk so its backing file is
    // gone while the master still advertises the replica.
    ASSERT_EQ(tenant_caller->put(key, source), 0);
    ASSERT_TRUE(wait_disk_ready(tenant_caller.get()));
    ASSERT_TRUE(clear_memory(tenant_caller.get()));
    std::error_code ec;
    for (const auto& entry : std::filesystem::directory_iterator(ssd_path_)) {
        std::filesystem::remove_all(entry.path(), ec);
        ASSERT_FALSE(ec) << ec.message();
    }

    // A healthy same-named object under the default scope on the same
    // owner.
    ASSERT_EQ(default_caller->put(key, source), 0);
    ASSERT_TRUE(wait_disk_ready(default_caller.get()));
    ASSERT_TRUE(clear_memory(default_caller.get()));

    // The tenant-a read misses on disk, the verify must probe the tenant-a
    // scope alone (the master resolved the query to tenant-a), prove the
    // file gone, and evict the dangling replica. The healthy default-scoped
    // object must not shield it and must not be touched.
    EXPECT_EQ(tenant_caller->get_buffer(key), nullptr);
    EXPECT_TRUE(tenant_caller->get_replica_desc(key).empty());
    EXPECT_NE(default_caller->get_buffer(key), nullptr);

    tenant_caller->tearDownAll();
    default_caller->tearDownAll();
    std::remove(quota_path);
}

}  // namespace testing

}  // namespace mooncake

int main(int argc, char** argv) {
    ::testing::InitGoogleTest(&argc, argv);
    gflags::ParseCommandLineFlags(&argc, &argv, false);
    return RUN_ALL_TESTS();
}
