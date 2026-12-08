#include <gtest/gtest.h>

#include <cstdlib>
#include <filesystem>
#include <memory>
#include <unordered_set>
#include <optional>
#include <string>
#include <vector>

#include "master_client.h"
#include "rpc_types.h"
#include "storage/distributed/dfs_filesystem.h"
#include "test_server_helpers.h"

namespace mooncake::test {
namespace {

struct LegacyStorageConfig {
    std::string fsdir;
    bool enable_disk_eviction;
    uint64_t quota_bytes;
    std::string dfs_fsdir;
    std::string dfs_root_identity;
};
YLT_REFL(LegacyStorageConfig, fsdir, enable_disk_eviction, quota_bytes,
         dfs_fsdir, dfs_root_identity);

TEST(DfsConfigWireTest, ReadsBothWireVersions) {
    const LegacyStorageConfig legacy{"local", false, 123, "dfs", "identity"};
    auto current = struct_pack::deserialize<GetStorageConfigResponse>(
        struct_pack::serialize(legacy));
    ASSERT_TRUE(current);
    EXPECT_FALSE(current->dfs_config);
    EXPECT_EQ(current->fsdir, legacy.fsdir);
    EXPECT_EQ(current->enable_disk_eviction, legacy.enable_disk_eviction);
    EXPECT_EQ(current->quota_bytes, legacy.quota_bytes);
    EXPECT_EQ(current->dfs_fsdir, legacy.dfs_fsdir);
    EXPECT_EQ(current->dfs_root_identity, legacy.dfs_root_identity);

    EXPECT_FALSE(GetStorageConfigResponse(legacy.fsdir,
                                          legacy.enable_disk_eviction,
                                          legacy.quota_bytes, legacy.dfs_fsdir,
                                          legacy.dfs_root_identity)
                     .dfs_config);

    DfsConfig config;
    config.enabled = true;
    config.fsdir = "/dfs/new";
    config.allocator_type = DfsAllocatorType::BUCKET;
    config.bucket_capacity = 8192;
    *current = GetStorageConfigResponse(
        legacy.fsdir, legacy.enable_disk_eviction, legacy.quota_bytes,
        legacy.dfs_fsdir, legacy.dfs_root_identity, config);
    auto old_reader = struct_pack::deserialize<LegacyStorageConfig>(
        struct_pack::serialize(*current));
    ASSERT_TRUE(old_reader);
    EXPECT_EQ(old_reader->fsdir, legacy.fsdir);
    EXPECT_EQ(old_reader->enable_disk_eviction, legacy.enable_disk_eviction);
    EXPECT_EQ(old_reader->quota_bytes, legacy.quota_bytes);
    EXPECT_EQ(old_reader->dfs_fsdir, legacy.dfs_fsdir);
    EXPECT_EQ(old_reader->dfs_root_identity, legacy.dfs_root_identity);
    auto new_reader = struct_pack::deserialize<GetStorageConfigResponse>(
        struct_pack::serialize(*current));
    ASSERT_TRUE(new_reader);
    ASSERT_TRUE(new_reader->dfs_config);
    EXPECT_EQ(new_reader->dfs_config->fsdir, "/dfs/new");
    EXPECT_EQ(new_reader->dfs_config->allocator_type, DfsAllocatorType::BUCKET);
    EXPECT_EQ(new_reader->dfs_config->bucket_capacity, 8192u);
}

class ScopedEnv {
   public:
    ScopedEnv(const char* name, const std::string& value) : name_(name) {
        if (const char* prior = std::getenv(name)) prior_ = prior;
        EXPECT_EQ(setenv(name, value.c_str(), 1), 0);
    }
    ~ScopedEnv() {
        if (prior_) {
            setenv(name_.c_str(), prior_->c_str(), 1);
        } else {
            unsetenv(name_.c_str());
        }
    }

   private:
    std::string name_;
    std::optional<std::string> prior_;
};

class DfsConfigRpcTest : public ::testing::Test {
   protected:
    void SetUp() override {
        std::string path = (std::filesystem::temp_directory_path() /
                            "master_dfs_config_rpc_XXXXXX")
                               .string();
        char* dir = mkdtemp(path.data());
        ASSERT_NE(dir, nullptr);
        root_ = dir;
        Set("MOONCAKE_ENABLE_DFS", "1");
        Set("MOONCAKE_DFS_FS_ADAPTER", "posix");
        Set("MOONCAKE_DFS_ROOT_DIR", root_);
        Set("MOONCAKE_DFS_ALLOWED_FS_TYPES", ReadDfsFilesystemType(root_));
        Set("MOONCAKE_DFS_ALLOCATOR_TYPE", "bucket");
        Set("MOONCAKE_DFS_ALIGNMENT", "4096");
        Set("MOONCAKE_DFS_BUCKET_CAPACITY", "1048576");
        Set("MOONCAKE_DFS_MAX_BUCKET_COUNT", "16");
        Set("MOONCAKE_DFS_SINGLE_TENANT", "true");
        Set("MOONCAKE_DFS_EVICTION_ENABLED", "false");
    }
    void TearDown() override {
        env_.clear();
        std::filesystem::remove_all(root_);
    }
    void Set(const char* name, const std::string& value) {
        if (names_.insert(name).second) {
            env_.emplace_back(std::make_unique<ScopedEnv>(name, value));
        } else {
            EXPECT_EQ(setenv(name, value.c_str(), 1), 0);
        }
    }
    std::string root_;
    std::vector<std::unique_ptr<ScopedEnv>> env_;
    std::unordered_set<std::string> names_;
};

TEST_F(DfsConfigRpcTest, ReturnsMasterEnvironmentThroughRpc) {
    testing::InProcMaster server;
    ASSERT_TRUE(server.Start(InProcMasterConfigBuilder().build()));
    MasterClient client(generate_uuid());
    ASSERT_EQ(client.Connect(server.master_address()), ErrorCode::OK);
    auto result = client.GetStorageConfig();
    ASSERT_TRUE(result);
    ASSERT_TRUE(result->dfs_config);
    const auto& config = *result->dfs_config;
    EXPECT_TRUE(config.enabled);
    EXPECT_EQ(config.fsdir, root_);
    EXPECT_FALSE(config.root_identity.empty());
    EXPECT_EQ(config.root_identity, result->dfs_root_identity);
    EXPECT_EQ(config.fs_adapter_type, "posix");
    EXPECT_EQ(config.allocator_type, DfsAllocatorType::BUCKET);
    EXPECT_EQ(config.alignment, 4096u);
    EXPECT_EQ(config.bucket_capacity, 1048576u);
    EXPECT_EQ(config.max_bucket_count, 16);
    EXPECT_TRUE(config.single_tenant);
}

TEST_F(DfsConfigRpcTest, DisabledAndUnreadyRemainDistinct) {
    Set("MOONCAKE_ENABLE_DFS", "false");
    testing::InProcMaster disabled;
    ASSERT_TRUE(disabled.Start(InProcMasterConfigBuilder().build()));
    MasterClient disabled_client(generate_uuid());
    ASSERT_EQ(disabled_client.Connect(disabled.master_address()),
              ErrorCode::OK);
    auto disabled_result = disabled_client.GetStorageConfig();
    ASSERT_TRUE(disabled_result);
    ASSERT_TRUE(disabled_result->dfs_config);
    EXPECT_FALSE(disabled_result->dfs_config->enabled);
    EXPECT_TRUE(disabled_result->dfs_config->root_identity.empty());

    // KVCS and CMX imply configuration even without MOONCAKE_ENABLE_DFS. The
    // response reads the environment at request time, as production does.
    Set("MOONCAKE_DFS_FS_ADAPTER", "kvcs-lowlevel");
    auto kvcs_result = disabled_client.GetStorageConfig();
    ASSERT_TRUE(kvcs_result);
    ASSERT_TRUE(kvcs_result->dfs_config);
    EXPECT_TRUE(kvcs_result->dfs_config->enabled);
    EXPECT_EQ(kvcs_result->dfs_config->fs_adapter_type, "kvcs-lowlevel");
    Set("MOONCAKE_DFS_FS_ADAPTER", "cmx");
    auto cmx_result = disabled_client.GetStorageConfig();
    ASSERT_TRUE(cmx_result);
    ASSERT_TRUE(cmx_result->dfs_config);
    EXPECT_TRUE(cmx_result->dfs_config->enabled);
    EXPECT_EQ(cmx_result->dfs_config->fs_adapter_type, "cmx");
    Set("MOONCAKE_DFS_FS_ADAPTER", "posix");
    disabled.Stop();

    Set("MOONCAKE_ENABLE_DFS", "true");
    Set("MOONCAKE_DFS_SINGLE_TENANT", "false");
    Set("MOONCAKE_DFS_ALLOCATOR_TYPE", "shard");
    testing::InProcMaster unready;
    ASSERT_TRUE(unready.Start(InProcMasterConfigBuilder().build()));
    MasterClient unready_client(generate_uuid());
    ASSERT_EQ(unready_client.Connect(unready.master_address()), ErrorCode::OK);
    auto unready_result = unready_client.GetStorageConfig();
    ASSERT_TRUE(unready_result);
    ASSERT_TRUE(unready_result->dfs_config);
    EXPECT_TRUE(unready_result->dfs_config->enabled);
    EXPECT_TRUE(unready_result->dfs_config->root_identity.empty());
    EXPECT_EQ(unready_result->dfs_config->fsdir, root_);
    EXPECT_EQ(unready_result->dfs_config->allocator_type,
              DfsAllocatorType::SHARD);
}

}  // namespace
}  // namespace mooncake::test
