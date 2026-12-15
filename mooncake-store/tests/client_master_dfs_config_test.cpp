#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <optional>
#include <string>
#include <thread>
#include <unordered_map>

#include "client_service.h"
#include "embedded_master.h"
#include "real_client.h"
#include "storage/distributed/dfs_filesystem.h"
#include "storage/distributed/dfs_root_identity.h"
#include "storage/distributed/immutable_bucket_allocator.h"

namespace mooncake {
namespace {

class DfsConfigTest : public ::testing::Test {
   protected:
    void SetUp() override {
        char name[] = "/tmp/mooncake-master-dfs-XXXXXX";
        auto* dir = ::mkdtemp(name);
        ASSERT_NE(dir, nullptr);
        root_ = dir;
        SetEnv("MC_NOF_BACKEND", "none");
        SetEnv("MOONCAKE_DFS_FS_ADAPTER", "posix");
        SetEnv("MOONCAKE_DFS_ALLOCATOR_TYPE", "bucket");
        SetEnv("MOONCAKE_DFS_BUCKET_CAPACITY", "1048576");
        SetEnv("MOONCAKE_DFS_MAX_BUCKET_COUNT", "16");
        SetEnv("MOONCAKE_DFS_READY_BUCKET_COUNT", "0");
        SetEnv("MOONCAKE_DFS_EVICTION_ENABLED", "0");
        SetEnv("MOONCAKE_DFS_SINGLE_TENANT", "true");
    }
    void TearDown() override {
        for (const auto& [name, value] : original_) {
            if (value)
                ::setenv(name.c_str(), value->c_str(), 1);
            else
                ::unsetenv(name.c_str());
        }
        std::error_code ec;
        std::filesystem::remove_all(root_, ec);
    }
    void SetEnv(const std::string& name, const std::string& value) {
        if (!original_.contains(name)) {
            const char* old = ::getenv(name.c_str());
            original_[name] =
                old ? std::optional<std::string>(old) : std::nullopt;
        }
        ::setenv(name.c_str(), value.c_str(), 1);
    }
    void Configure(const std::string& root, const std::string& alignment) {
        std::filesystem::create_directories(root);
        SetEnv("MOONCAKE_ENABLE_DFS", "1");
        SetEnv("MOONCAKE_DFS_FS_ADAPTER", "posix");
        SetEnv("MOONCAKE_DFS_ROOT_DIR", root);
        SetEnv("MOONCAKE_DFS_ALLOWED_FS_TYPES", ReadDfsFilesystemType(root));
        SetEnv("MOONCAKE_DFS_ALIGNMENT", alignment);
    }
    std::optional<std::shared_ptr<Client>> Create(const EmbeddedMaster& master,
                                                  const DfsOptions& options) {
        return Client::Create("127.0.0.1:1", "", "rpc_only", std::nullopt,
                              master.master_address(), nullptr, {}, "default",
                              nullptr, "", options);
    }
    std::string root_;
    std::unordered_map<std::string, std::optional<std::string>> original_;
};

TEST(DfsInfoTest, RpcSerializationPreservesAllFields) {
    const DfsInfo original{0, true, "/local/dfs", "posix"};
    const auto encoded = struct_pack::serialize(original);
    auto decoded = struct_pack::deserialize<DfsInfo>(encoded);
    ASSERT_TRUE(decoded.has_value());
    EXPECT_EQ(decoded->error_code, 0);
    EXPECT_TRUE(decoded->enabled);
    EXPECT_EQ(decoded->root, "/local/dfs");
    EXPECT_EQ(decoded->fs_adapter, "posix");
    const DfsInfo failure{toInt(ErrorCode::INVALID_PARAMS), false, {}, {}};
    decoded =
        struct_pack::deserialize<DfsInfo>(struct_pack::serialize(failure));
    ASSERT_TRUE(decoded.has_value());
    EXPECT_EQ(decoded->error_code, toInt(ErrorCode::INVALID_PARAMS));
    EXPECT_FALSE(decoded->enabled);
    EXPECT_TRUE(decoded->root.empty());
    EXPECT_TRUE(decoded->fs_adapter.empty());
}

TEST_F(DfsConfigTest, L3OnlyIgnoresDistributedLocalSelection) {
    SetEnv("MOONCAKE_ENABLE_DFS", "0");
    EmbeddedMaster master;
    ASSERT_TRUE(master.Start(InProcMasterConfigBuilder().build()));
    DfsOptions local;
    local.storage_backend_type = StorageBackendType::kDistributed;
    local.distributed_storage_config.fsdir = root_ + "/unrelated";
    auto client = Create(master, local);
    ASSERT_TRUE(client.has_value());
    EXPECT_FALSE((*client)->IsDfsEnabled());
    EXPECT_TRUE((*client)->GetDfsRootIdentity().empty());
    EXPECT_FALSE(std::filesystem::exists(root_ + "/unrelated"));
}

TEST_F(DfsConfigTest, DisabledDfsWithOffloadFlagKeepsL3Only) {
    SetEnv("MOONCAKE_ENABLE_DFS", "0");
    EmbeddedMaster master;
    ASSERT_TRUE(master.Start(InProcMasterConfigBuilder().build()));
    DfsOptions options;
    options.storage_backend_type = StorageBackendType::kDistributed;
    options.distributed_storage_config.fsdir = root_ + "/unrelated";
    options.local_buffer_size = 16 * 1024 * 1024;
    options.unified_buffer_size = 0;
    auto client = RealClient::create();
    EXPECT_LT(client->get_dfs_info().error_code, 0);
    ASSERT_TRUE(client->setup_internal(
        "127.0.0.1", "P2PHANDSHAKE", 16 * 1024 * 1024, 16 * 1024 * 1024, "tcp",
        "", master.master_address(), nullptr, "", 0, true, true,
        root_ + "/offload", "default", false, 0, false, false, "", options));
    const auto info = client->get_dfs_info();
    EXPECT_EQ(info.error_code, 0);
    EXPECT_FALSE(info.enabled);
    EXPECT_TRUE(info.root.empty());
    EXPECT_TRUE(info.fs_adapter.empty());
    const std::string value(4096, 'M');
    ASSERT_EQ(client->put("l3-with-disabled-dfs", value), 0);
    std::string output(value.size(), '\0');
    ASSERT_EQ(client->register_buffer(output.data(), output.size()), 0);
    EXPECT_EQ(
        client->get_into("l3-with-disabled-dfs", output.data(), output.size()),
        static_cast<int64_t>(output.size()));
    EXPECT_EQ(output, value);
    EXPECT_EQ(client->unregister_buffer(output.data()), 0);
    EXPECT_FALSE(std::filesystem::exists(root_ + "/unrelated"));
    EXPECT_FALSE(std::filesystem::exists(root_ + "/offload"));
}

TEST_F(DfsConfigTest, DfsInfoRejectsPartiallyFailedSetup) {
    SetEnv("MOONCAKE_ENABLE_DFS", "0");
    EmbeddedMaster master;
    ASSERT_TRUE(master.Start(InProcMasterConfigBuilder().build()));
    DfsOptions options;
    options.local_buffer_size = 16 * 1024 * 1024;
    options.unified_buffer_size = 0;
    auto client = RealClient::create();
    // HTTP validation is reached after the underlying Client is created.
    EXPECT_FALSE(client->setup_internal(
        "127.0.0.1", "P2PHANDSHAKE", 16 * 1024 * 1024, 16 * 1024 * 1024, "tcp",
        "", master.master_address(), nullptr, "", 0, false, true, "", "default",
        true, 65536, false, false, "", options));
    EXPECT_LT(client->get_dfs_info().error_code, 0);
}

TEST_F(DfsConfigTest, DfsInfoAndCloseCanRunConcurrently) {
    SetEnv("MOONCAKE_ENABLE_DFS", "0");
    EmbeddedMaster master;
    ASSERT_TRUE(master.Start(InProcMasterConfigBuilder().build()));
    DfsOptions options;
    options.local_buffer_size = 16 * 1024 * 1024;
    options.unified_buffer_size = 0;
    auto client = RealClient::create();
    ASSERT_TRUE(client->setup_internal(
        "127.0.0.1", "P2PHANDSHAKE", 16 * 1024 * 1024, 16 * 1024 * 1024, "tcp",
        "", master.master_address(), nullptr, "", 0, false, true, "", "default",
        false, 0, false, false, "", options));
    std::atomic<bool> stop{false};
    std::atomic<bool> started{false};
    std::atomic<bool> valid{true};
    std::thread reader([&] {
        while (!stop.load()) {
            const auto info = client->get_dfs_info();
            if (info.error_code > 0 || info.enabled || !info.root.empty() ||
                !info.fs_adapter.empty())
                valid = false;
            started = true;
        }
    });
    while (!started.load()) std::this_thread::yield();
    client->tearDownAll();
    stop = true;
    reader.join();
    EXPECT_TRUE(valid.load());
    EXPECT_LT(client->get_dfs_info().error_code, 0);
}

TEST_F(DfsConfigTest, TwoMastersBindIsolatedSnapshotsDespiteLocalConflict) {
    const auto root_a = root_ + "/a";
    const auto root_b = root_ + "/b";
    Configure(root_a, "4096");
    EmbeddedMaster master_a;
    ASSERT_TRUE(master_a.Start(InProcMasterConfigBuilder().build()));
    Configure(root_b, "8192");
    EmbeddedMaster master_b;
    ASSERT_TRUE(master_b.Start(InProcMasterConfigBuilder().build()));

    DfsOptions local;
    local.storage_backend_type = StorageBackendType::kBucket;
    local.distributed_storage_config.fsdir = root_ + "/wrong";
    local.distributed_storage_config.fs_adapter_type = "s3";
    local.distributed_storage_config.allocator_type = DfsAllocatorType::SHARD;
    local.distributed_storage_config.alignment = 512;
    local.distributed_storage_config.bucket_capacity = 512;
    local.dfs_batch_timeout_fixed_ms = 321;
    local.distributed_storage_config.batch_timeout_fixed_ms = 999;
    // In-process Master RPC reads process env at query time.
    Configure(root_a, "4096");
    auto a = Create(master_a, local);
    ASSERT_TRUE(a.has_value());
    Configure(root_b, "8192");
    auto b = Create(master_b, local);
    ASSERT_TRUE(b.has_value());
    ASSERT_TRUE((*a)->GetEffectiveDfsConfig());
    ASSERT_TRUE((*b)->GetEffectiveDfsConfig());
    const auto& sa = *(*a)->GetEffectiveDfsConfig();
    const auto& sb = *(*b)->GetEffectiveDfsConfig();
    EXPECT_EQ(sa.distributed_storage_config.fsdir, root_a);
    EXPECT_EQ(sb.distributed_storage_config.fsdir, root_b);
    EXPECT_EQ(sa.distributed_storage_config.fs_adapter_type, "posix");
    EXPECT_EQ(sb.distributed_storage_config.allocator_type,
              DfsAllocatorType::BUCKET);
    EXPECT_EQ(sa.distributed_storage_config.alignment, 4096);
    EXPECT_EQ(sb.distributed_storage_config.alignment, 8192);
    EXPECT_EQ(sa.distributed_storage_config.batch_timeout_fixed_ms, 321);
    EXPECT_EQ(sb.distributed_storage_config.batch_timeout_fixed_ms, 321);
    EXPECT_EQ((*a)->GetInputDfsOptions().distributed_storage_config.fsdir,
              root_ + "/wrong");
    EXPECT_EQ(
        (*b)->GetInputDfsOptions().distributed_storage_config.allocator_type,
        DfsAllocatorType::SHARD);
    EXPECT_EQ((*a)->GetInputDfsOptions().storage_backend_type,
              StorageBackendType::kBucket);
    EXPECT_EQ((*a)->BuildFileStorageConfig()
                  .distributed_storage_config->batch_timeout_fixed_ms,
              321u);
    EXPECT_EQ((*b)->BuildFileStorageConfig()
                  .distributed_storage_config->batch_timeout_fixed_ms,
              321u);
    EXPECT_EQ((*a)->GetDfsWriteAlignment(), 4096);
    EXPECT_EQ((*b)->GetDfsWriteAlignment(), 8192);
    EXPECT_FALSE(sa.root_identity.empty());
    EXPECT_NE(sa.root_identity, sb.root_identity);
    EXPECT_FALSE(std::filesystem::exists(root_ + "/wrong"));

    local.descriptor_root_dir = root_b;
    local.distributed_storage_config.fsdir = root_ + "/wrong";
    Configure(root_a, "4096");
    EXPECT_FALSE(Create(master_a, local).has_value());
}

TEST_F(DfsConfigTest, MasterOverridesLegacyEnvironmentSnapshot) {
    const auto master_root = root_ + "/master";
    const auto local_root = root_ + "/old-client-root";
    SetEnv("MOONCAKE_DFS_ROOT_DIR", local_root);
    SetEnv("MOONCAKE_DFS_FS_ADAPTER", "hf3fs");
    SetEnv("MOONCAKE_DFS_ALLOCATOR_TYPE", "shard");
    SetEnv("MOONCAKE_DFS_ALIGNMENT", "512");
    const auto local = DfsOptions::FromEnvironment();
    EXPECT_EQ(local.distributed_storage_config.fsdir, local_root);
    EXPECT_EQ(local.distributed_storage_config.fs_adapter_type, "hf3fs");
    EXPECT_EQ(local.distributed_storage_config.allocator_type,
              DfsAllocatorType::SHARD);
    EXPECT_EQ(local.distributed_storage_config.alignment, 512);

    Configure(master_root, "8192");
    SetEnv("MOONCAKE_DFS_FS_ADAPTER", "posix");
    SetEnv("MOONCAKE_DFS_ALLOCATOR_TYPE", "bucket");
    EmbeddedMaster master;
    ASSERT_TRUE(master.Start(InProcMasterConfigBuilder().build()));
    auto client = Create(master, local);
    ASSERT_TRUE(client.has_value());
    ASSERT_TRUE((*client)->GetEffectiveDfsConfig());
    const auto& effective = *(*client)->GetEffectiveDfsConfig();
    EXPECT_EQ(effective.distributed_storage_config.fsdir, master_root);
    EXPECT_EQ(effective.distributed_storage_config.fs_adapter_type, "posix");
    EXPECT_EQ(effective.distributed_storage_config.allocator_type,
              DfsAllocatorType::BUCKET);
    EXPECT_EQ(effective.distributed_storage_config.alignment, 8192);
    EXPECT_EQ((*client)->GetDfsRootIdentity(), effective.root_identity);
    EXPECT_EQ(effective.descriptor_root_dir, master_root);
    FileStorageConfig base;
    base.total_keys_limit = 123;
    const auto file_config = (*client)->BuildFileStorageConfig(base);
    EXPECT_EQ(file_config.total_keys_limit, 123);
    ASSERT_TRUE(file_config.distributed_storage_config);
    EXPECT_EQ(file_config.distributed_storage_config->fsdir, master_root);
}

TEST_F(DfsConfigTest,
       ExplicitMappingDegradesForWrongOrMissingGuardWithoutModification) {
    const auto root = root_ + "/master";
    const auto mount = root_ + "/local";
    Configure(root, "4096");
    EmbeddedMaster master;
    ASSERT_TRUE(master.Start(InProcMasterConfigBuilder().build()));
    std::filesystem::create_directories(mount);
    const auto guard = std::filesystem::path(mount) / kDfsRootIdentityFileName;
    const std::string wrong = "not-the-master-identity\n";
    {
        std::ofstream out(guard, std::ios::binary);
        out << wrong;
    }
    DfsOptions local;
    local.storage_backend_type = StorageBackendType::kDistributed;
    local.descriptor_root_dir = root;
    local.distributed_storage_config.fsdir = mount;
    local.unified_buffer_size = 0;
    auto client = RealClient::create();
    auto result = client->setup_internal(
        "127.0.0.1", "P2PHANDSHAKE", 16 * 1024 * 1024, 16 * 1024 * 1024, "tcp",
        "", master.master_address(), nullptr, "", 0, false, false, "",
        "default", false, 0, false, false, "", local);
    ASSERT_TRUE(result.has_value());
    const auto info = client->get_dfs_info();
    EXPECT_EQ(info.error_code, 0);
    EXPECT_TRUE(info.enabled);
    EXPECT_EQ(info.root, mount);
    EXPECT_EQ(info.fs_adapter, "posix");
    EXPECT_NE(client->probe_dfs_write(), 0);
    std::ifstream in(guard, std::ios::binary);
    EXPECT_EQ(std::string(std::istreambuf_iterator<char>(in), {}), wrong);
    size_t entries = 0;
    for (const auto& entry : std::filesystem::directory_iterator(mount)) {
        (void)entry;
        ++entries;
    }
    EXPECT_EQ(entries, 1);

    client.reset();
    ASSERT_TRUE(std::filesystem::remove(guard));
    auto missing_guard_client = RealClient::create();
    auto missing_guard_result = missing_guard_client->setup_internal(
        "127.0.0.1", "P2PHANDSHAKE", 16 * 1024 * 1024, 16 * 1024 * 1024, "tcp",
        "", master.master_address(), nullptr, "", 0, false, false, "",
        "default", false, 0, false, false, "", local);
    ASSERT_TRUE(missing_guard_result.has_value());
    EXPECT_TRUE(std::filesystem::is_empty(mount));
    EXPECT_NE(missing_guard_client->probe_dfs_write(), 0);

    const std::string value(4096, 'M');
    ASSERT_EQ(missing_guard_client->put("l3-with-missing-dfs-mount", value), 0);
    std::string output(value.size(), '\0');
    ASSERT_EQ(
        missing_guard_client->register_buffer(output.data(), output.size()), 0);
    EXPECT_EQ(missing_guard_client->get_into("l3-with-missing-dfs-mount",
                                             output.data(), output.size()),
              static_cast<int64_t>(output.size()));
    EXPECT_EQ(output, value);
    EXPECT_EQ(missing_guard_client->unregister_buffer(output.data()), 0);
    EXPECT_TRUE(std::filesystem::is_empty(mount));
}

// The embedded Master reads process env at RPC time, so change these fields
// after its valid initialization to exercise Client-side response validation.
TEST_F(DfsConfigTest, RejectsInvalidLayoutAndMissingMasterIdentity) {
    const auto root = root_ + "/invalid";
    Configure(root, "4096");
    EmbeddedMaster master;
    ASSERT_TRUE(master.Start(InProcMasterConfigBuilder().build()));
    DfsOptions local;
    SetEnv("MOONCAKE_DFS_ALIGNMENT", "3");
    EXPECT_FALSE(Create(master, local).has_value());
    SetEnv("MOONCAKE_DFS_ALIGNMENT", "4096");
    SetEnv("MOONCAKE_DFS_ALLOCATOR_TYPE", "shard");
    EXPECT_FALSE(Create(master, local).has_value());

    SetEnv("MOONCAKE_ENABLE_DFS", "0");
    SetEnv("MOONCAKE_DFS_ALLOCATOR_TYPE", "bucket");
    EmbeddedMaster l3_master;
    ASSERT_TRUE(l3_master.Start(InProcMasterConfigBuilder().build()));
    SetEnv("MOONCAKE_ENABLE_DFS", "1");
    EXPECT_FALSE(Create(l3_master, local).has_value());
}

TEST_F(DfsConfigTest, RealClientWritesAndReadsMasterConfiguredDfs) {
    const auto root = root_ + "/io";
    Configure(root, "4096");
    EmbeddedMaster master;
    ASSERT_TRUE(master.Start(
        InProcMasterConfigBuilder().set_default_kv_lease_ttl(1000).build()));
    DfsOptions local;
    local.storage_backend_type = StorageBackendType::kDistributed;
    local.distributed_storage_config.fsdir = root_ + "/wrong";
    local.distributed_storage_config.fs_adapter_type = "s3";
    local.distributed_storage_config.allocator_type = DfsAllocatorType::SHARD;
    local.distributed_storage_config.alignment = 512;
    local.local_buffer_size = 16 * 1024 * 1024;
    local.unified_buffer_size = 0;
    auto client = RealClient::create();
    auto setup = client->setup_internal(
        "127.0.0.1", "P2PHANDSHAKE", 0, 16 * 1024 * 1024, "tcp", "",
        master.master_address(), nullptr, "", 0, false, false, "", "default",
        false, 0, false, false, "", local);
    ASSERT_TRUE(setup.has_value());

    std::string value(65573, '\0');
    for (size_t i = 0; i < value.size(); ++i)
        value[i] = static_cast<char>((i * 17) % 251);
    ReplicateConfig config;
    config.replica_num = 0;
    config.dfs_replica_num = 1;
    ASSERT_EQ(client->put("master-config-io", value, config), 0);
    auto replicas = client->get_replica_desc("master-config-io");
    ASSERT_EQ(replicas.size(), 1);
    ASSERT_TRUE(replicas[0].is_dfs_replica());
    const auto bucket_path =
        root + "/bucket_" +
        ImmutableBucketAllocator::FormatBucketId(
            replicas[0].get_dfs_descriptor().shard_idx) +
        ".data";
    EXPECT_TRUE(std::filesystem::exists(bucket_path));
    std::string output(value.size(), '\0');
    ASSERT_EQ(client->register_buffer(output.data(), output.size()), 0);
    EXPECT_EQ(
        client->get_into("master-config-io", output.data(), output.size()),
        static_cast<int64_t>(output.size()));
    EXPECT_EQ(output, value);
    EXPECT_EQ(client->unregister_buffer(output.data()), 0);
    EXPECT_FALSE(std::filesystem::exists(root_ + "/wrong"));
}

TEST_F(DfsConfigTest, MasterDfsOverridesSelectedLocalBucket) {
    const auto dfs_root = root_ + "/dfs";
    const auto local_root = root_ + "/local-bucket";
    Configure(dfs_root, "4096");
    std::filesystem::create_directories(local_root);
    SetEnv("MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT", "1");
    EmbeddedMaster master;
    ASSERT_TRUE(master.Start(InProcMasterConfigBuilder()
                                 .set_enable_offload(true)
                                 .set_default_kv_lease_ttl(1000)
                                 .build()));
    DfsOptions options;
    options.storage_backend_type = StorageBackendType::kBucket;
    options.local_buffer_size = 16 * 1024 * 1024;
    options.unified_buffer_size = 0;
    auto probe = Create(master, options);
    ASSERT_TRUE(probe.has_value());
    ASSERT_TRUE((*probe)->IsDfsEnabled());
    EXPECT_EQ((*probe)->BuildFileStorageConfig().storage_backend_type,
              StorageBackendType::kDistributed);
    EXPECT_EQ(
        (*probe)->GetEffectiveDfsConfig()->distributed_storage_config.fsdir,
        dfs_root);
    probe.reset();

    auto client = RealClient::create();
    auto setup = client->setup_internal(
        "127.0.0.1", "P2PHANDSHAKE", 16 * 1024 * 1024, 16 * 1024 * 1024, "tcp",
        "", master.master_address(), nullptr, "", 0, true, true, local_root,
        "default", false, 0, false, false, "", options);
    ASSERT_TRUE(setup.has_value());
    const std::string value(4096, 'S');
    ReplicateConfig replication;
    replication.replica_num = 0;
    replication.dfs_replica_num = 1;
    ASSERT_EQ(client->put("local-bucket-with-master-dfs", value, replication),
              0);
    const auto replicas =
        client->get_replica_desc("local-bucket-with-master-dfs");
    ASSERT_EQ(replicas.size(), 1);
    ASSERT_TRUE(replicas[0].is_dfs_replica());
    const auto bucket_path =
        dfs_root + "/bucket_" +
        ImmutableBucketAllocator::FormatBucketId(
            replicas[0].get_dfs_descriptor().shard_idx) +
        ".data";
    EXPECT_TRUE(std::filesystem::exists(bucket_path));
    bool local_file = false;
    for (const auto& entry :
         std::filesystem::recursive_directory_iterator(local_root)) {
        if (entry.is_regular_file()) local_file = true;
    }
    EXPECT_FALSE(local_file);
}

TEST_F(DfsConfigTest, ClientOptionsPreserveMetricEnvironmentDefaults) {
    Configure(root_ + "/runtime", "4096");
    EmbeddedMaster master;
    ASSERT_TRUE(master.Start(InProcMasterConfigBuilder().build()));
    DfsOptions dfs;
    ClientOptions options;
    SetEnv("MC_STORE_CLIENT_METRIC", "0");
    auto first = Client::Create("localhost:17990", "P2PHANDSHAKE", "rpc_only",
                                std::nullopt, master.master_address(), nullptr,
                                {{"client", "off"}}, "default", nullptr, "",
                                dfs, options);
    ASSERT_TRUE(first);
    EXPECT_FALSE((*first)->MetricsEnabled());
    SetEnv("MC_STORE_CLIENT_METRIC", "1");
    auto second = Client::Create("localhost:17991", "P2PHANDSHAKE", "rpc_only",
                                 std::nullopt, master.master_address(), nullptr,
                                 {{"client", "on"}}, "default", nullptr, "",
                                 dfs, options);
    ASSERT_TRUE(second);
    EXPECT_TRUE((*second)->MetricsEnabled());
    EXPECT_FALSE((*first)->MetricsEnabled());
}

}  // namespace
}  // namespace mooncake
