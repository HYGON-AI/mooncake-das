#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <map>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <unordered_set>
#include <vector>

#include "moonindex/bucket_file.h"
#include "moonindex/config.h"
#include "moonindex/directory_reconciler.h"
#include "moonindex/types.h"

#ifdef __linux__
#include "dfs_filesystem.h"
#include "moonindex/server_mount.h"
#include "scoped_temp_dir.h"
#endif

namespace mooncake::moonindex {
namespace {

using namespace std::chrono_literals;
using Clock = DirectoryReconciler::Clock;

constexpr uint64_t kBucketCapacity = 64 * 1024;
constexpr uint64_t kAlignment = 4096;

ServerEpoch MakeEpoch(const char* text) {
    auto parsed = ParseServerEpoch(text);
    EXPECT_TRUE(parsed.has_value());
    return parsed.value_or(ServerEpoch{});
}

const ServerEpoch kLeaderEpoch =
    MakeEpoch("11111111-1111-4111-8111-111111111111");
const ServerEpoch kSlowStartEpoch =
    MakeEpoch("22222222-2222-4222-8222-222222222222");
const ServerEpoch kDeadEpoch =
    MakeEpoch("33333333-3333-4333-8333-333333333333");

ServerConfig MakeTestConfig() {
    ServerConfig config;
    config.bucket_capacity = kBucketCapacity;
    config.alignment = kAlignment;
    config.offline_epoch_grace_period_ms = 30000;
    config.online_reconcile_orphan_cooldown_ms = 1800000;
    config.online_reconcile_max_actions_per_round = 32;
    return config;
}

class FakeClock {
   public:
    Clock::time_point Now() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return now_;
    }

    void Advance(std::chrono::milliseconds delta) {
        std::lock_guard<std::mutex> lock(mutex_);
        now_ += delta;
    }

   private:
    mutable std::mutex mutex_;
    Clock::time_point now_{Clock::time_point(4000s)};
};

TEST(DirectoryReconcilerTest, StrictNamingWhitelistParsers) {
    EXPECT_EQ(ParseEpochDirName("epoch_11111111-1111-4111-8111-111111111111"),
              std::optional<ServerEpoch>(kLeaderEpoch));
    EXPECT_FALSE(
        ParseEpochDirName("epoch_11111111-1111-4111-8111-111111111111/"));
    EXPECT_FALSE(
        ParseEpochDirName("epoch_11111111-1111-4111-8111-111111111111_tmp"));
    EXPECT_FALSE(
        ParseEpochDirName("epoch_11111111-1111-4111-8111-11111111111A"));
    EXPECT_FALSE(ParseEpochDirName(".mooncake_dfs_root_identity"));

    EXPECT_EQ(ParseBucketFileName("bucket_000001.data"),
              std::optional<uint32_t>(1));
    EXPECT_EQ(ParseBucketFileName("bucket_1234567.data"),
              std::optional<uint32_t>(1234567));
    EXPECT_FALSE(ParseBucketFileName("bucket_000000.data"));
    EXPECT_FALSE(ParseBucketFileName("bucket_1.data"));
    EXPECT_FALSE(ParseBucketFileName("bucket_0000001.data"));
    EXPECT_FALSE(ParseBucketFileName("bucket_000001.data.tmp"));
    EXPECT_FALSE(ParseBucketFileName("bucket_2147483648.data"));
}

TEST(DirectoryReconcilerTest,
     Layer1OfflineSweepGracePeriodLeadershipResetSlowStartAndEtcdTrust) {
    FakeClock clock;
    std::atomic<bool> leader{true};
    std::atomic<uint64_t> term{1};
    std::atomic<bool> mount_ok{true};
    bool etcd_ok = true;

    std::unordered_set<ServerEpoch> live_epochs = {kLeaderEpoch,
                                                   kSlowStartEpoch};
    std::map<ServerEpoch, std::set<uint32_t>> disk;
    disk[kLeaderEpoch] = {1, 2};
    disk[kSlowStartEpoch] = {1};  // Slow-start process already in epochs/.
    for (uint32_t i = 1; i <= 100; ++i) {
        disk[kDeadEpoch].insert(i);  // 100 files (> 5% of online) -> no fuse!
    }

    DirectoryReconciler::Hooks hooks;
    hooks.is_leader = [&] { return leader.load(); };
    hooks.leader_term = [&] { return term.load(); };
    hooks.verify_mount_and_root = [&] { return mount_ok.load(); };
    hooks.scan_top_level_epochs = [&](std::vector<ServerEpoch>& out) {
        out.clear();
        for (const auto& [ep, _] : disk) {
            out.push_back(ep);
        }
        return true;
    };
    hooks.scan_epoch_bucket_files = [&](const ServerEpoch& ep,
                                        std::vector<uint32_t>& out) {
        out.clear();
        auto it = disk.find(ep);
        if (it == disk.end()) return true;
        out.assign(it->second.begin(), it->second.end());
        return true;
    };
    hooks.unlink_bucket_file = [&](const BucketKey& key) {
        auto it = disk.find(key.server_epoch);
        if (it != disk.end()) {
            it->second.erase(key.bucket_id);
        }
        return BucketUnlinkResult::kUnlinked;
    };
    hooks.remove_offline_epoch_dir = [&](const ServerEpoch& ep) {
        auto it = disk.find(ep);
        if (it != disk.end() && it->second.empty()) {
            disk.erase(it);
            return true;
        }
        return false;
    };
    hooks.list_online_epochs = [&](std::unordered_set<ServerEpoch>& out) {
        if (!etcd_ok) return false;
        out = live_epochs;
        return true;
    };
    hooks.check_epoch_exists = [&](const ServerEpoch& ep, bool& exists) {
        if (!etcd_ok) return false;
        exists = live_epochs.contains(ep);
        return true;
    };
    hooks.now_mono = [&] { return clock.Now(); };
    hooks.offline_max_files_per_sweep = 60;

    DirectoryReconciler rec(MakeTestConfig(), kLeaderEpoch, std::move(hooks));

    // Untrusted etcd read (error or missing self UUID) aborts with 0 deletes.
    etcd_ok = false;
    EXPECT_FALSE(rec.RunOfflineSweepOnce());
    etcd_ok = true;
    live_epochs.erase(kLeaderEpoch);
    EXPECT_FALSE(rec.RunOfflineSweepOnce());
    live_epochs.insert(kLeaderEpoch);
    EXPECT_EQ(rec.MetricsSnapshot().offline_aborts_untrusted_etcd_total, 2u);
    EXPECT_EQ(disk[kDeadEpoch].size(), 100u);

    // First trustworthy observation records t0; at +20s still protected.
    ASSERT_TRUE(rec.RunOfflineSweepOnce());
    clock.Advance(20000ms);
    ASSERT_TRUE(rec.RunOfflineSweepOnce());
    EXPECT_EQ(disk[kDeadEpoch].size(), 100u);

    // Leadership change resets 30s countdown -> must wait full 30s again!
    rec.ResetOfflineTimers();
    term.store(2);
    ASSERT_TRUE(rec.RunOfflineSweepOnce());  // Records fresh t1.
    clock.Advance(29999ms);
    ASSERT_TRUE(rec.RunOfflineSweepOnce());
    EXPECT_EQ(disk[kDeadEpoch].size(), 100u);

    // At +30000ms from fresh t1: deletes 60 files (rate limit), no 5% fuse.
    clock.Advance(1ms);
    ASSERT_TRUE(rec.RunOfflineSweepOnce());
    EXPECT_EQ(disk[kDeadEpoch].size(), 40u);
    EXPECT_EQ(disk[kSlowStartEpoch].size(), 1u);
    EXPECT_EQ(disk[kLeaderEpoch].size(), 2u);

    // Next sweep deletes remaining 40 files and rmdirs the offline epoch dir.
    ASSERT_TRUE(rec.RunOfflineSweepOnce());
    EXPECT_EQ(disk.count(kDeadEpoch), 0u);
    EXPECT_EQ(disk[kSlowStartEpoch].size(), 1u);
    EXPECT_EQ(disk[kLeaderEpoch].size(), 2u);

    const auto m = rec.MetricsSnapshot();
    EXPECT_EQ(m.offline_epochs_cleaned_total, 1u);
    EXPECT_EQ(m.offline_files_unlinked_total, 100u);
}

TEST(DirectoryReconcilerTest,
     Layer2OnlineProtectsPrecreatedAppliesBreakerAndRepairs) {
    FakeClock clock;
    std::atomic<bool> mount_ok{true};

    std::set<uint32_t> disk_files = {1, 2, 3, 4, 10, 11};
    // 1, 2: active/sealed (2 missing from disk? we'll add 99 below).
    // 3: PRECREATED (must be 100% excluded from orphan diff!).
    // 4: RETIRING/CLEANING (must be 100% excluded from orphan diff!).
    // 10, 11: real online orphans.
    OnlineOwnerBucketInventory inv;
    inv.server_epoch = kLeaderEpoch;
    inv.active_or_sealed = {1, 2, 99};  // 99 is missing on disk.
    inv.precreated = {3};
    inv.reclaiming = {4};

    std::vector<uint32_t> unlinked;
    std::vector<uint32_t> retired;

    DirectoryReconciler::Hooks hooks;
    hooks.is_leader = [] { return true; };
    hooks.leader_term = [] { return 1u; };
    hooks.verify_mount_and_root = [&] { return mount_ok.load(); };
    hooks.scan_epoch_bucket_files = [&](const ServerEpoch&,
                                        std::vector<uint32_t>& out) {
        out.assign(disk_files.begin(), disk_files.end());
        return true;
    };
    hooks.probe_bucket_file = [&](const BucketKey& key) {
        return disk_files.contains(key.bucket_id)
                   ? BucketFileProbeStatus::kExists
                   : BucketFileProbeStatus::kMissing;
    };
    hooks.unlink_bucket_file = [&](const BucketKey& key) {
        disk_files.erase(key.bucket_id);
        unlinked.push_back(key.bucket_id);
        return BucketUnlinkResult::kUnlinked;
    };
    hooks.fetch_online_inventories =
        [&](std::vector<OnlineOwnerBucketInventory>& out) {
            out = {inv};
            return true;
        };
    hooks.retire_missing_bucket = [&](const ServerEpoch&, uint32_t id) {
        inv.active_or_sealed.erase(id);
        retired.push_back(id);
        return true;
    };
    hooks.now_mono = [&] { return clock.Now(); };

    DirectoryReconciler rec(MakeTestConfig(), kLeaderEpoch, std::move(hooks));

    // Mount failure aborts Layer 2 immediately.
    mount_ok.store(false);
    EXPECT_FALSE(rec.RunOnlineReconcileOnce());
    mount_ok.store(true);
    EXPECT_EQ(rec.MetricsSnapshot().online_aborts_mount_total, 1u);

    // Round 1: detects 2 orphans (10, 11) and 1 missing (99); PRECREATED (3)
    // and reclaiming (4) are NOT touched. Missing 99 is retired immediately;
    // orphans wait 30min cooldown.
    ASSERT_TRUE(rec.RunOnlineReconcileOnce());
    EXPECT_EQ(retired, (std::vector<uint32_t>{99}));
    EXPECT_TRUE(unlinked.empty());
    EXPECT_TRUE(disk_files.contains(3));
    EXPECT_TRUE(disk_files.contains(4));

    // Advance 30min -> mature orphans (10, 11) are unlinked; 3 & 4 untouched.
    clock.Advance(1800000ms);
    ASSERT_TRUE(rec.RunOnlineReconcileOnce());
    EXPECT_EQ(unlinked, (std::vector<uint32_t>{10, 11}));
    EXPECT_TRUE(disk_files.contains(3));
    EXPECT_TRUE(disk_files.contains(4));

    // Circuit breaker test: add 60 sudden orphans (> max(50, 5%)).
    for (uint32_t id = 1000; id < 1060; ++id) {
        disk_files.insert(id);
    }
    EXPECT_FALSE(rec.RunOnlineReconcileOnce());
    EXPECT_EQ(rec.MetricsSnapshot().online_circuit_breaker_tripped_total, 1u);
    EXPECT_EQ(unlinked.size(), 2u);
}

#ifdef __linux__
namespace fs = std::filesystem;

constexpr auto kAllowedEnv = "MOONCAKE_DFS_ALLOWED_FS_TYPES";
constexpr auto kCluster = "test-w5";
constexpr auto kMarkerFile = ".mooncake_dfs_root_identity";
constexpr auto kMarkerBody = "mooncake-dfs-root-identity-v1\ntest-w5\n11-22\n";

TEST(DirectoryReconcilerPosixTest, ServerMountScansWhitelistAndCleansOffline) {
    ScopedTempDir temp;
    ASSERT_FALSE(temp.path().empty());
    const fs::path root = temp.path() / "buckets";
    ASSERT_TRUE(fs::create_directory(root));
    std::optional<std::string> prev_allowed;
    if (auto* env = std::getenv(kAllowedEnv)) {
        prev_allowed = env;
    }
    const auto fs_type = ReadDfsFilesystemType(root.string());
    ASSERT_FALSE(fs_type.empty());
    ASSERT_EQ(::setenv(kAllowedEnv, fs_type.c_str(), 1), 0);
    struct EnvRestore {
        std::optional<std::string> prev;
        ~EnvRestore() {
            if (prev) {
                ::setenv(kAllowedEnv, prev->c_str(), 1);
            } else {
                ::unsetenv(kAllowedEnv);
            }
        }
    } restore{prev_allowed};

    std::ofstream(root / kMarkerFile) << kMarkerBody;
    ServerMount mount(root.string(), kCluster);
    ASSERT_TRUE(mount.Start());

    const auto live_dir = root / EpochDirName(kLeaderEpoch).value();
    const auto dead_dir = root / EpochDirName(kDeadEpoch).value();
    ASSERT_TRUE(fs::create_directory(live_dir));
    ASSERT_TRUE(fs::create_directory(dead_dir));
    ASSERT_TRUE(fs::create_directory(root / "not_an_epoch"));
    std::ofstream(dead_dir / BucketFileName(1).value()) << "b1";
    std::ofstream(dead_dir / "ignored.tmp") << "tmp";

    std::vector<ServerEpoch> found_epochs;
    ASSERT_TRUE(mount.ScanTopLevelEpochs(found_epochs));
    EXPECT_EQ(found_epochs.size(), 2u);

    std::vector<uint32_t> dead_files;
    ASSERT_TRUE(mount.ScanEpochBucketFiles(kDeadEpoch, dead_files));
    EXPECT_EQ(dead_files, (std::vector<uint32_t>{1}));

    // Unlink canonical file; directory still contains ignored.tmp so rmdir
    // safely fails until non-whitelist file is absent, then succeeds cleanly.
    EXPECT_EQ(mount.UnlinkBucketFile({kDeadEpoch, 1}),
              BucketUnlinkResult::kUnlinked);
    EXPECT_FALSE(mount.RemoveOfflineEpochDir(kDeadEpoch));
    ASSERT_TRUE(fs::remove(dead_dir / "ignored.tmp"));
    EXPECT_TRUE(mount.RemoveOfflineEpochDir(kDeadEpoch));
    EXPECT_FALSE(fs::exists(dead_dir));

    mount.Stop();
}
#endif

}  // namespace
}  // namespace mooncake::moonindex
