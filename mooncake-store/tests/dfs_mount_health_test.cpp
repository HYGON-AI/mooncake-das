#include "storage/distributed/dfs_mount_health.h"
#include "storage/distributed/dfs_filesystem.h"

#include <gtest/gtest.h>

#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <optional>

namespace mooncake::test {
namespace {
namespace fs = std::filesystem;

class DfsMountHealthTest : public ::testing::Test {
   protected:
    void SetUp() override {
        char pattern[] = "/tmp/mooncake_mount_health_XXXXXX";
        const char* created = ::mkdtemp(pattern);
        ASSERT_NE(created, nullptr);
        root_ = created;
        if (const char* value = std::getenv("MOONCAKE_DFS_ALLOWED_FS_TYPES"))
            saved_types_ = value;
        ::unsetenv("MOONCAKE_DFS_ALLOWED_FS_TYPES");
        fs::create_directory(root_ + "/storage");
        Mounts("highP_paraCache01 /dfs storage rw 0 0\n");
        Source("123", "paraCache01", "highP\n");
    }

    void TearDown() override {
        if (saved_types_)
            ::setenv("MOONCAKE_DFS_ALLOWED_FS_TYPES", saved_types_->c_str(), 1);
        else
            ::unsetenv("MOONCAKE_DFS_ALLOWED_FS_TYPES");
        std::error_code ec;
        fs::remove_all(root_, ec);
    }

    void Mounts(const std::string& contents) {
        std::ofstream(root_ + "/mounts") << contents;
    }

    void Source(const std::string& number, const std::string& cache,
                const std::string& sysname) {
        const auto directory = root_ + "/storage/" + number + "/" + cache;
        fs::create_directories(directory);
        std::ofstream(directory + "/sysname") << sysname;
    }

    DfsMountCheckResult Check(const std::string& root = "/dfs/path/child",
                             int fd = -1) {
        return CheckDfsMount(root, fd, root_ + "/mounts", root_ + "/storage");
    }

    std::string root_;
    std::optional<std::string> saved_types_;
};

TEST_F(DfsMountHealthTest, EveryVendorTypeAndAncestor) {
    for (const auto* type : {"parastor", "storage", "kingstorage", "hdcfs",
                             "storage_uni"}) {
        for (const auto* point : {"/dfs", "/dfs/path", "/dfs/path/child"}) {
            Mounts(std::string("highP_paraCache01 ") + point + " " + type +
                   " rw 0 0\n");
            EXPECT_EQ(Check().status, DfsMountStatus::kPresent)
                << type << point;
        }
    }
}

TEST_F(DfsMountHealthTest, LocalChildMountCannotBorrowVendorEvidence) {
    for (const auto* type : {"ext4", "tmpfs"}) {
        // The parent appears later: depth takes precedence over record order.
        Mounts(std::string("/dev/local /dfs/path ") + type +
               " rw 0 0\nhighP_paraCache01 /dfs storage rw 0 0\n");
        EXPECT_EQ(Check().status, DfsMountStatus::kMissing) << type;
    }
}

TEST_F(DfsMountHealthTest, AllowedNfsChildIgnoresMissingVendorParentEvidence) {
    Mounts("highP_paraCache01 /dfs storage rw 0 0\n"
           "server:/export /dfs/path nfs4 rw 0 0\n");
    fs::remove(root_ + "/storage/123/paraCache01/sysname");
    ::setenv("MOONCAKE_DFS_ALLOWED_FS_TYPES", "nfs4", 1);
    EXPECT_EQ(Check().status, DfsMountStatus::kPresent);
    ::setenv("MOONCAKE_DFS_ALLOWED_FS_TYPES", "storage", 1);
    EXPECT_EQ(Check().status, DfsMountStatus::kMissing);
}

TEST_F(DfsMountHealthTest, VendorChildRequiresItsOwnSource) {
    Mounts("highP_paraCache01 /dfs storage rw 0 0\n"
           "inner_cache /dfs/path kingstorage rw 0 0\n");
    EXPECT_EQ(Check().status, DfsMountStatus::kMissing);
    Source("124", "cache", "inner");
    EXPECT_EQ(Check().status, DfsMountStatus::kPresent);
    fs::remove(root_ + "/storage/123/paraCache01/sysname");
    EXPECT_EQ(Check().status, DfsMountStatus::kPresent);
}

TEST_F(DfsMountHealthTest, LastRecordAtSameMountPointWins) {
    const std::string vendor = "highP_paraCache01 /dfs storage rw 0 0\n";
    const std::string local = "/dev/local /dfs ext4 rw 0 0\n";
    Mounts(vendor + local);
    EXPECT_EQ(Check().status, DfsMountStatus::kMissing);
    Mounts(local + vendor);
    EXPECT_EQ(Check().status, DfsMountStatus::kPresent);
    Mounts(vendor + "inner_cache /dfs storage rw 0 0\n");
    EXPECT_EQ(Check().status, DfsMountStatus::kMissing);
}

TEST_F(DfsMountHealthTest, FilesystemRootIsAnAncestorMount) {
    Mounts("highP_paraCache01 / storage rw 0 0\n");
    EXPECT_EQ(Check().status, DfsMountStatus::kPresent);
    EXPECT_EQ(Check("/").status, DfsMountStatus::kPresent);
}

TEST_F(DfsMountHealthTest, DescriptorCannotBorrowPathAncestorEvidence) {
    const int fd = ::open(root_.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    ASSERT_GE(fd, 0);
    // The synthetic pathname has healthy vendor evidence; the real fd does not.
    EXPECT_EQ(Check("/dfs/path/child", fd).status, DfsMountStatus::kMissing);
    const auto actual = ReadDfsFilesystemType(fd);
    ASSERT_FALSE(actual.empty());
    ::setenv("MOONCAKE_DFS_ALLOWED_FS_TYPES", actual.c_str(), 1);
    EXPECT_EQ(Check("/dfs/path/child", fd).status, DfsMountStatus::kPresent);
    // Descriptor inspection does not depend on the pathname mount table.
    Mounts("malformed\n");
    EXPECT_EQ(Check("/dfs/path/child", fd).status, DfsMountStatus::kPresent);
    ::close(fd);
}

TEST_F(DfsMountHealthTest, DeepDfsRootMatchesMountedAncestor) {
    constexpr const char* root = "/mnt/dir1/dir2/dir3";
    for (const auto* type : {"parastor", "storage", "kingstorage", "hdcfs",
                             "storage_uni"}) {
        Mounts(std::string("highP_paraCache01 /mnt/dir1 ") + type +
               " rw 0 0\n");
        EXPECT_EQ(Check(root).status, DfsMountStatus::kPresent) << type;
        // Parent mount still listed, but its proc source evidence is gone.
        fs::remove(root_ + "/storage/123/paraCache01/sysname");
        EXPECT_EQ(Check(root).status, DfsMountStatus::kMissing) << type;
        Source("123", "paraCache01", "highP\n");
        EXPECT_EQ(Check(root).status, DfsMountStatus::kPresent) << type;
    }
    // A similar path prefix must not count as an ancestor mount.
    Mounts("highP_paraCache01 /mnt/dir10 storage rw 0 0\n");
    EXPECT_EQ(Check(root).status, DfsMountStatus::kMissing);
}

TEST_F(DfsMountHealthTest, EscapesDuplicatesAndLexicalNormalization) {
    Mounts("highP_paraCache01 /dfs\\040path storage rw 0 0\n"
           "highP_paraCache01 /dfs\\040path storage rw 0 0\n");
    EXPECT_EQ(Check("//dfs path//other/../child/").status,
              DfsMountStatus::kPresent);
    for (const auto* point : {"/df", "/dfs/path2"}) {
        Mounts(std::string("highP_paraCache01 ") + point + " storage rw 0 0\n");
        EXPECT_EQ(Check().status, DfsMountStatus::kMissing);
    }
}

TEST_F(DfsMountHealthTest, FreshSourcesLossAndRecovery) {
    EXPECT_EQ(Check().status, DfsMountStatus::kPresent);
    fs::remove(root_ + "/storage/123/paraCache01/sysname");
    EXPECT_EQ(Check().status, DfsMountStatus::kMissing);
    Mounts("new_system_new_cache /dfs hdcfs rw 0 0\n");
    Source("999", "new_cache", "new_system\n");
    EXPECT_EQ(Check().status, DfsMountStatus::kPresent);
    fs::rename(root_ + "/storage", root_ + "/old_storage");
    EXPECT_EQ(Check().status, DfsMountStatus::kMissing);
}

TEST_F(DfsMountHealthTest, ExclusionsNumericDirectoriesAndExactSource) {
    for (const auto* cache : {"dcache", "icache", "param", "pgcache"}) {
        Mounts(std::string("highP_") + cache + " /dfs storage rw 0 0\n");
        Source("123", cache, "highP");
        EXPECT_EQ(Check().status, DfsMountStatus::kMissing);
    }
    Mounts("highP_other /dfs storage rw 0 0\n");
    Source("not123", "other", "highP");
    EXPECT_EQ(Check().status, DfsMountStatus::kMissing);
    Source("124", "other", "HighP");
    EXPECT_EQ(Check().status, DfsMountStatus::kMissing);
    Source("124", "other", " \thighP\n");
    EXPECT_EQ(Check().status, DfsMountStatus::kPresent);
}

TEST_F(DfsMountHealthTest, UnreadableOrEmptySysnameIsSkipped) {
    const auto sysname = root_ + "/storage/123/paraCache01/sysname";
    fs::remove(sysname);
    fs::create_directory(sysname);
    EXPECT_EQ(Check().status, DfsMountStatus::kMissing);
    Source("124", "paraCache01", "\n");
    EXPECT_EQ(Check().status, DfsMountStatus::kMissing);
    Source("125", "paraCache01", "highP");
    EXPECT_EQ(Check().status, DfsMountStatus::kPresent);
}

TEST_F(DfsMountHealthTest, MalformedInputsAreErrors) {
    Mounts("malformed\n");
    EXPECT_EQ(Check().status, DfsMountStatus::kError);
    fs::remove(root_ + "/mounts");
    EXPECT_EQ(Check().status, DfsMountStatus::kError);
    EXPECT_EQ(Check("").status, DfsMountStatus::kError);
    EXPECT_EQ(Check("relative/path").status, DfsMountStatus::kError);
}

TEST_F(DfsMountHealthTest, OtherFilesystemsUseExactConfiguredAllowlistAndFd) {
    const auto actual = ReadDfsFilesystemType(root_);
    ASSERT_FALSE(actual.empty());
    Mounts("local / " + actual + " rw 0 0\n");
    EXPECT_EQ(Check(root_).status, DfsMountStatus::kMissing);
    const auto allowed = "bad, \t" + actual + "\r\n,another";
    ::setenv("MOONCAKE_DFS_ALLOWED_FS_TYPES", allowed.c_str(), 1);
    EXPECT_EQ(Check(root_).status, DfsMountStatus::kPresent);
    const int fd = ::open(root_.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    ASSERT_GE(fd, 0);
    EXPECT_EQ(Check("/nonexistent-dfs-test-root", fd).status,
              DfsMountStatus::kPresent);
    ::close(fd);
    ::setenv("MOONCAKE_DFS_ALLOWED_FS_TYPES", (actual + "_suffix").c_str(), 1);
    EXPECT_EQ(Check(root_).status, DfsMountStatus::kMissing);
    ::setenv("MOONCAKE_DFS_ALLOWED_FS_TYPES", "", 1);
    EXPECT_EQ(Check(root_).status, DfsMountStatus::kMissing);
}

TEST_F(DfsMountHealthTest, NfsOnlyAllowlistRejectsEveryVendorType) {
    ::setenv("MOONCAKE_DFS_ALLOWED_FS_TYPES", "nfs", 1);
    for (const auto* type : {"parastor", "storage", "kingstorage", "hdcfs",
                             "storage_uni"}) {
        Mounts(std::string("highP_paraCache01 /dfs ") + type + " rw 0 0\n");
        const auto result = Check();
        EXPECT_EQ(result.status, DfsMountStatus::kMissing) << type;
        EXPECT_NE(result.reason.find("filesystem is not allowed"),
                  std::string::npos);
    }
    Mounts("server:/export /dfs nfs rw 0 0\n");
    EXPECT_EQ(Check().status, DfsMountStatus::kPresent);
    Mounts("server:/export /dfs nfs4 rw 0 0\n");
    EXPECT_EQ(Check().status, DfsMountStatus::kMissing);
}

TEST_F(DfsMountHealthTest, VendorAllowlistRequiresExactNonemptyMatch) {
    for (const auto* allowed : {"", "storage_suffix", "Storage"}) {
        ::setenv("MOONCAKE_DFS_ALLOWED_FS_TYPES", allowed, 1);
        EXPECT_EQ(Check().status, DfsMountStatus::kMissing) << allowed;
    }
    ::setenv("MOONCAKE_DFS_ALLOWED_FS_TYPES", "nfs, \tstorage\r\n", 1);
    EXPECT_EQ(Check().status, DfsMountStatus::kPresent);
    // A denied filesystem must be rejected before touching proc storage.
    ::setenv("MOONCAKE_DFS_ALLOWED_FS_TYPES", "nfs", 1);
    const auto result = CheckDfsMount("/dfs/path/child", -1, root_ + "/mounts",
                                      root_ + "/mounts");
    EXPECT_EQ(result.status, DfsMountStatus::kMissing);
    EXPECT_NE(result.reason.find("filesystem is not allowed"),
              std::string::npos);
}

TEST_F(DfsMountHealthTest, AllowlistCannotBypassVendorSourceEvidence) {
    ::setenv("MOONCAKE_DFS_ALLOWED_FS_TYPES", "storage", 1);
    fs::remove(root_ + "/storage/123/paraCache01/sysname");
    EXPECT_EQ(Check().status, DfsMountStatus::kMissing);
}

}  // namespace
}  // namespace mooncake::test
