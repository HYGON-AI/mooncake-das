#include <gtest/gtest.h>
#include <sys/stat.h>

#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <mutex>
#include <optional>
#include <string>
#include <thread>

#include "dfs_filesystem.h"
#include "moonindex/server_mount.h"
#include "scoped_temp_dir.h"

namespace mooncake::moonindex {

class ServerMountTestPeer {
   public:
    static void ShortenPeriod(ServerMount& mount) {
        mount.period_ = std::chrono::milliseconds(20);
        mount.max_age_ = std::chrono::milliseconds(500);
    }

    static auto BlockRefresh(ServerMount& mount) {
        return std::unique_lock(mount.mutex_);
    }
};

namespace {

namespace fs = std::filesystem;
using namespace std::chrono_literals;
constexpr auto kAllowed = "MOONCAKE_DFS_ALLOWED_FS_TYPES";
constexpr auto kCluster = "test-1";
constexpr auto kMarker = ".mooncake_dfs_root_identity";
constexpr auto kValue = "mooncake-dfs-root-identity-v1\ntest-1\n11-22\n";

bool WaitFor(const ServerMount& mount, bool healthy) {
    const auto deadline = std::chrono::steady_clock::now() + 3s;
    while (std::chrono::steady_clock::now() < deadline) {
        if (mount.Healthy() == healthy) return true;
        std::this_thread::sleep_for(5ms);
    }
    return false;
}

class ServerMountTest : public ::testing::Test {
   protected:
    ScopedTempDir temp;
    fs::path root = temp.path() / "buckets";
    fs::path marker = root / kMarker;
    std::optional<std::string> previous;

    void SetUp() override {
        if (auto* env = std::getenv(kAllowed)) previous = env;
        ASSERT_FALSE(temp.path().empty());
        ASSERT_TRUE(fs::create_directory(root));
        const auto type = ReadDfsFilesystemType(root.string());
        ASSERT_FALSE(type.empty());
        ASSERT_EQ(::setenv(kAllowed, type.c_str(), 1), 0);
    }

    void TearDown() override {
        if (previous) {
            EXPECT_EQ(::setenv(kAllowed, previous->c_str(), 1), 0);
        } else {
            EXPECT_EQ(::unsetenv(kAllowed), 0);
        }
    }
};

TEST_F(ServerMountTest, RequiresExistingAllowedMountAndMarker) {
    const auto missing = root / "missing";
    EXPECT_FALSE(ServerMount(missing.string(), kCluster).Start());
    EXPECT_FALSE(fs::exists(missing));
    EXPECT_FALSE(ServerMount(root.string(), kCluster).Start());
    EXPECT_TRUE(fs::is_empty(root));
    std::ofstream(marker) << kValue;
    ASSERT_EQ(::setenv(kAllowed, "unrelated", 1), 0);
    EXPECT_FALSE(ServerMount(root.string(), kCluster).Start());
    EXPECT_EQ(fs::file_size(marker), std::string(kValue).size());
}

TEST_F(ServerMountTest, RequiresCanonicalNonzeroTokenForExpectedCluster) {
    const std::string prefix = "mooncake-dfs-root-identity-v1\ntest-1\n";
    for (auto token : {"0-0\n", "01-2\n", "+1-2\n", "1--2\n", "1-2",
                       "1-2\n3-4\n", "18446744073709551616-2\n"}) {
        SCOPED_TRACE(token);
        std::ofstream(marker) << prefix << token;
        EXPECT_FALSE(ServerMount(root.string(), kCluster).Start());
    }
    std::ofstream(marker) << std::string(257, 'x');
    EXPECT_FALSE(ServerMount(root.string(), kCluster).Start());
    std::ofstream(marker) << prefix << "0-18446744073709551615\n";
    EXPECT_FALSE(ServerMount(root.string(), "other").Start());
    EXPECT_TRUE(ServerMount(root.string() + "/", kCluster).Start());
}

TEST_F(ServerMountTest, RefusesSymlinksAndSpecialFiles) {
    std::ofstream(marker) << kValue;
    const auto alias = temp.path() / "alias";
    fs::create_directory_symlink(temp.path(), alias);
    EXPECT_FALSE(ServerMount((alias / "buckets").string(), kCluster).Start());
    const auto dir = temp.path() / "dir";
    fs::create_directory_symlink(root, dir);
    EXPECT_FALSE(ServerMount(dir.string(), kCluster).Start());
    const auto file = temp.path() / "file";
    fs::rename(marker, file);
    fs::create_symlink(file, marker);
    EXPECT_FALSE(ServerMount(root.string(), kCluster).Start());
    ASSERT_TRUE(fs::remove(marker));
    ASSERT_EQ(::mkfifo(marker.c_str(), 0600), 0);
    EXPECT_FALSE(ServerMount(root.string(), kCluster).Start());
}

TEST_F(ServerMountTest, OnlyOriginalDirectoryAndMarkerCanRecover) {
    std::ofstream(marker) << kValue;
    ServerMount mount(root.string(), kCluster);
    ServerMountTestPeer::ShortenPeriod(mount);
    EXPECT_FALSE(mount.Healthy());
    ASSERT_TRUE(mount.Start());
    ASSERT_TRUE(mount.Healthy());

    const auto original = temp.path() / "original";
    fs::rename(root, original);
    ASSERT_TRUE(fs::create_directory(root));
    std::ofstream(marker) << kValue;
    ASSERT_TRUE(WaitFor(mount, false));
    EXPECT_FALSE(mount.Start());
    ASSERT_TRUE(fs::remove(marker));
    ASSERT_TRUE(fs::remove(root));
    fs::rename(original, root);
    ASSERT_TRUE(WaitFor(mount, true));

    std::ofstream(marker) << "mooncake-dfs-root-identity-v1\ntest-1\n11-23\n";
    ASSERT_TRUE(WaitFor(mount, false));
    std::ofstream(marker) << kValue;
    ASSERT_TRUE(WaitFor(mount, true));
    mount.Stop();
    EXPECT_FALSE(mount.Healthy());
    EXPECT_FALSE(mount.Start());
}

TEST_F(ServerMountTest, SnapshotExpiresEvenIfRefreshCannotProgress) {
    std::ofstream(marker) << kValue;
    ServerMount mount(root.string(), kCluster);
    ServerMountTestPeer::ShortenPeriod(mount);
    ASSERT_TRUE(mount.Start());
    {
        auto lock = ServerMountTestPeer::BlockRefresh(mount);
        ASSERT_TRUE(mount.Healthy());
        EXPECT_TRUE(WaitFor(mount, false));
    }
    ASSERT_TRUE(WaitFor(mount, true));
}

}  // namespace
}  // namespace mooncake::moonindex
