#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <map>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <thread>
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
    return config;
}

class FakeClock {
   public:
    Clock::time_point Now() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return now_;
    }

    void AdvanceTo(Clock::time_point deadline) {
        std::lock_guard lock(mutex_);
        if (deadline > now_) now_ = deadline;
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

    std::set<ServerEpoch> live_epochs = {kLeaderEpoch, kSlowStartEpoch};
    std::map<ServerEpoch, std::set<uint32_t>> disk;
    disk[kLeaderEpoch] = {1, 2};
    disk[kSlowStartEpoch] = {1};  // Slow-start process already in epochs/.
    std::mutex disk_mutex;
    for (uint32_t i = 1; i <= 4097; ++i) {
        disk[kDeadEpoch].insert(i);
    }

    DirectoryReconciler::Hooks hooks;
    hooks.is_leader_term_valid = [&](uint64_t t) {
        return leader.load() && t == term.load();
    };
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
    hooks.unlink_bucket_file = [&](const BucketKey& key, const auto& guard) {
        std::lock_guard lock(disk_mutex);
        EXPECT_TRUE(guard());
        auto it = disk.find(key.server_epoch);
        if (it != disk.end()) {
            it->second.erase(key.bucket_id);
        }
        return BucketUnlinkResult::kUnlinked;
    };
    hooks.remove_offline_epoch_dir = [&](const auto& ep, const auto& guard) {
        EXPECT_TRUE(guard());
        auto it = disk.find(ep);
        if (it != disk.end() && it->second.empty()) {
            disk.erase(it);
            return true;
        }
        return false;
    };
    hooks.list_online_epochs = [&](std::set<ServerEpoch>& out) {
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
    hooks.wait_until = [&](auto deadline) { clock.AdvanceTo(deadline); };

    DirectoryReconciler rec(MakeTestConfig(), kLeaderEpoch, std::move(hooks));

    // Untrusted etcd read (error or missing self UUID) aborts with 0 deletes.
    etcd_ok = false;
    EXPECT_FALSE(rec.RunOfflineSweepOnce());
    etcd_ok = true;
    live_epochs.erase(kLeaderEpoch);
    EXPECT_FALSE(rec.RunOfflineSweepOnce());
    live_epochs.insert(kLeaderEpoch);
    EXPECT_EQ(rec.MetricsSnapshot().offline_aborts_untrusted_etcd_total, 2u);
    EXPECT_EQ(disk[kDeadEpoch].size(), 4097u);

    // First trustworthy observation records t0; at +20s still protected.
    ASSERT_TRUE(rec.RunOfflineSweepOnce());
    EXPECT_EQ(rec.OfflineUncleanedBuckets(), 4097u);
    clock.Advance(20000ms);
    ASSERT_TRUE(rec.RunOfflineSweepOnce());
    EXPECT_EQ(disk[kDeadEpoch].size(), 4097u);
    EXPECT_EQ(rec.OfflineUncleanedBuckets(), 4097u);

    // Leadership change resets 30s countdown -> must wait full 30s again!
    rec.ResetOfflineTimers();
    EXPECT_EQ(rec.OfflineUncleanedBuckets(), 0u);
    term.store(2);
    ASSERT_TRUE(rec.RunOfflineSweepOnce());  // Records fresh t1.
    EXPECT_EQ(rec.OfflineUncleanedBuckets(), 4097u);
    clock.Advance(29999ms);
    ASSERT_TRUE(rec.RunOfflineSweepOnce());
    EXPECT_EQ(disk[kDeadEpoch].size(), 4097u);
    EXPECT_EQ(rec.OfflineUncleanedBuckets(), 4097u);

    // All 4097 files in one sweep. Exactly two seconds of simulated
    // pacing before the final file, with eight initial permits.
    clock.Advance(1ms);
    const auto start = clock.Now();
    ASSERT_TRUE(rec.RunOfflineSweepOnce());
    EXPECT_EQ(clock.Now() - start, 2s);
    EXPECT_EQ(disk.count(kDeadEpoch), 0u);
    EXPECT_EQ(rec.OfflineUncleanedBuckets(), 0u);
    EXPECT_EQ(disk[kSlowStartEpoch].size(), 1u);
    EXPECT_EQ(disk[kLeaderEpoch].size(), 2u);

    const auto m = rec.MetricsSnapshot();
    EXPECT_EQ(m.offline_epochs_cleaned_total, 1u);
    EXPECT_EQ(m.offline_files_unlinked_total, 4097u);
    EXPECT_EQ(m.offline_uncleaned_buckets, 0u);
}

TEST(DirectoryReconcilerTest,
     OfflineUncleanedCountRetainsFailedUnlinksUntilConfirmedDeleted) {
    FakeClock clock;
    std::mutex disk_mutex;
    std::set<ServerEpoch> live_epochs = {kLeaderEpoch};
    std::map<ServerEpoch, std::set<uint32_t>> disk;
    disk[kLeaderEpoch] = {1};
    disk[kDeadEpoch] = {1, 2, 3};
    std::atomic<bool> fail_unlink{true};

    DirectoryReconciler::Hooks hooks;
    hooks.is_leader_term_valid = [](uint64_t t) { return t == 1u; };
    hooks.leader_term = [] { return 1u; };
    hooks.verify_mount_and_root = [] { return true; };
    hooks.scan_top_level_epochs = [&](std::vector<ServerEpoch>& out) {
        std::lock_guard lock(disk_mutex);
        out.clear();
        for (const auto& [ep, _] : disk) out.push_back(ep);
        return true;
    };
    hooks.scan_epoch_bucket_files = [&](const ServerEpoch& ep,
                                        std::vector<uint32_t>& out) {
        std::lock_guard lock(disk_mutex);
        out.clear();
        if (auto it = disk.find(ep); it != disk.end()) {
            out.assign(it->second.begin(), it->second.end());
        }
        return true;
    };
    hooks.unlink_bucket_file =
        [&](const BucketKey& key,
            const DirectoryReconciler::DeleteGuard& guard) {
            if (!guard()) return BucketUnlinkResult::kIoError;
            if (fail_unlink.load() && key.bucket_id != 1) {
                return BucketUnlinkResult::kIoError;
            }
            std::lock_guard lock(disk_mutex);
            if (auto it = disk.find(key.server_epoch); it != disk.end()) {
                it->second.erase(key.bucket_id);
            }
            return BucketUnlinkResult::kUnlinked;
        };
    hooks.remove_offline_epoch_dir =
        [&](const ServerEpoch& ep,
            const DirectoryReconciler::DeleteGuard& guard) {
            if (!guard()) return EpochRemoval{false, false};
            std::lock_guard lock(disk_mutex);
            auto it = disk.find(ep);
            if (it == disk.end()) return EpochRemoval{true, false};
            if (!it->second.empty()) return EpochRemoval{false, true};
            disk.erase(it);
            return EpochRemoval{true, false};
        };
    hooks.list_online_epochs = [&](std::set<ServerEpoch>& out) {
        out = live_epochs;
        return true;
    };
    hooks.check_epoch_exists = [&](const ServerEpoch& ep, bool& exists) {
        exists = live_epochs.contains(ep);
        return true;
    };
    hooks.now_mono = [&] { return clock.Now(); };
    hooks.wait_until = [&](Clock::time_point due) { clock.AdvanceTo(due); };

    DirectoryReconciler rec(MakeTestConfig(), kLeaderEpoch, std::move(hooks));
    ASSERT_TRUE(rec.RunOfflineSweepOnce());
    EXPECT_EQ(rec.OfflineUncleanedBuckets(), 3u);

    // Past grace period: bucket 1 unlinks, buckets 2 & 3 fail with IO error ->
    // 2 buckets remain counted until deletion succeeds.
    clock.Advance(30000ms);
    ASSERT_TRUE(rec.RunOfflineSweepOnce());
    EXPECT_EQ(disk[kDeadEpoch].size(), 2u);
    EXPECT_EQ(rec.OfflineUncleanedBuckets(), 2u);

    // Once IO recovers and deletion succeeds, count drops to 0.
    fail_unlink.store(false);
    ASSERT_TRUE(rec.RunOfflineSweepOnce());
    EXPECT_EQ(disk.count(kDeadEpoch), 0u);
    EXPECT_EQ(rec.OfflineUncleanedBuckets(), 0u);
}

struct OfflineSweep {
    FakeClock clock;
    std::atomic<uint64_t> term{1};
    std::atomic<bool> healthy{true};
    std::atomic<unsigned> attempts{0};
    std::atomic<unsigned> removed{0};
    std::vector<ServerEpoch> dirs{kDeadEpoch};
    uint32_t files = 16;

    DirectoryReconciler::Hooks Hooks() {
        DirectoryReconciler::Hooks hooks;
        hooks.is_leader_term_valid = [this](uint64_t t) { return term == t; };
        hooks.leader_term = [this] { return term.load(); };
        hooks.verify_mount_and_root = [this] { return healthy.load(); };
        hooks.scan_top_level_epochs = [this](auto& out) {
            out = dirs;
            return true;
        };
        hooks.list_online_epochs = [](auto& out) {
            out = {kLeaderEpoch};
            return true;
        };
        hooks.check_epoch_exists = [](const auto&, bool& found) {
            found = false;
            return true;
        };
        hooks.scan_epoch_bucket_files = [this](const auto&, auto& out) {
            for (uint32_t i = 1; i <= files; ++i) out.push_back(i);
            return true;
        };
        hooks.unlink_bucket_file = [this](const auto&, const auto& guard) {
            if (!guard()) return BucketUnlinkResult::kIoError;
            ++attempts;
            return BucketUnlinkResult::kUnlinked;
        };
        hooks.remove_offline_epoch_dir = [this](const auto&,
                                                const auto& guard) {
            if (!guard()) return false;
            ++removed;
            return true;
        };
        hooks.now_mono = [this] { return clock.Now(); };
        hooks.wait_until = [this](auto t) { clock.AdvanceTo(t); };
        return hooks;
    }
};

TEST(DirectoryReconcilerTest, LiveThrottleKeepsHistoryWhenResizingWorkers) {
    OfflineSweep env;
    env.files = 5;
    auto config = MakeTestConfig();
    config.offline_delete_concurrency = 1;
    config.runtime = std::make_shared<RuntimeConfig>(config);
    auto hooks = env.Hooks();
    std::mutex mutex;
    std::set<uint32_t> seen;
    std::vector<Clock::time_point> times;
    hooks.wait_until = [&](auto deadline) {
        std::lock_guard lock(mutex);
        env.clock.AdvanceTo(deadline);
    };
    hooks.unlink_bucket_file = [&](const auto& key, const auto& guard) {
        std::lock_guard lock(mutex);
        EXPECT_TRUE(guard());
        EXPECT_TRUE(seen.insert(key.bucket_id).second);
        times.push_back(env.clock.Now());
        auto next = config.Current();
        next.offline_deletes_per_second = times.size() == 1 ? 2 : 1;
        next.offline_delete_concurrency = times.size() == 1 ? 3 : 1;
        config.runtime->Publish(std::make_shared<const ServerConfig>(next));
        return BucketUnlinkResult::kUnlinked;
    };
    DirectoryReconciler rec(config, kLeaderEpoch, std::move(hooks));
    ASSERT_TRUE(rec.RunOfflineSweepOnce());
    env.clock.Advance(30s);
    ASSERT_TRUE(rec.RunOfflineSweepOnce());
    ASSERT_EQ(times.size(), env.files);
    EXPECT_EQ(times[1], times[0]);
    for (size_t i = 2; i < times.size(); ++i) {
        EXPECT_GE(times[i] - times[i - 1], 1s);
    }
    EXPECT_EQ(env.removed, 1u);
}

TEST(DirectoryReconcilerTest, EightDeletesInFlightAndJoinBeforeRmdir) {
    OfflineSweep env;
    auto hooks = env.Hooks();
    std::mutex mutex;
    std::condition_variable cv;
    unsigned active = 0;
    unsigned peak = 0;
    bool release = false;
    hooks.unlink_bucket_file = [&](const auto&, const auto& guard) {
        std::unique_lock lock(mutex);
        ++active;
        if (active > peak) peak = active;
        cv.notify_all();
        if (!cv.wait_for(lock, 5s, [&] { return release; })) {
            ADD_FAILURE() << "Timed out waiting for concurrent deletes";
        }
        --active;
        EXPECT_TRUE(guard());
        return BucketUnlinkResult::kUnlinked;
    };
    hooks.remove_offline_epoch_dir = [&](const auto&, const auto& guard) {
        std::lock_guard lock(mutex);
        EXPECT_EQ(active, 0u);
        ++env.removed;
        return guard();
    };
    DirectoryReconciler rec(MakeTestConfig(), kLeaderEpoch, std::move(hooks));
    ASSERT_TRUE(rec.RunOfflineSweepOnce());
    env.clock.Advance(30s);
    auto sweep = std::async(std::launch::async,
                            [&] { return rec.RunOfflineSweepOnce(); });
    {
        std::unique_lock lock(mutex);
        EXPECT_TRUE(cv.wait_for(lock, 3s, [&] { return active >= 8; }));
        EXPECT_EQ(env.removed, 0u);
        EXPECT_FALSE(rec.RunOfflineSweepOnce());
        release = true;
    }
    cv.notify_all();
    EXPECT_TRUE(sweep.get());
    EXPECT_EQ(peak, 8u);
    EXPECT_EQ(env.removed, 1u);
    EXPECT_EQ(rec.MetricsSnapshot().offline_files_unlinked_total, env.files);
}

TEST(DirectoryReconcilerTest, SharedPacingIncludesFailuresAcrossSweeps) {
    OfflineSweep env;
    env.dirs.push_back(kSlowStartEpoch);
    env.files = 1024;
    auto hooks = env.Hooks();
    bool retry = false;
    hooks.unlink_bucket_file = [&](const auto&, const auto& guard) {
        EXPECT_TRUE(guard());
        ++env.attempts;
        return retry ? BucketUnlinkResult::kUnlinked
                     : BucketUnlinkResult::kIoError;
    };
    DirectoryReconciler rec(MakeTestConfig(), kLeaderEpoch, std::move(hooks));
    ASSERT_TRUE(rec.RunOfflineSweepOnce());
    env.clock.Advance(30s);
    const auto start = env.clock.Now();
    ASSERT_TRUE(rec.RunOfflineSweepOnce());
    EXPECT_EQ(env.attempts, 2048u);
    EXPECT_EQ(env.removed, 0u);
    EXPECT_EQ(rec.MetricsSnapshot().offline_files_unlinked_total, 0u);
    EXPECT_EQ(env.clock.Now() - start, 1s - 3906250ns);

    // A retry starts immediately, without a new allowance.
    retry = true;
    env.files = 1;
    ASSERT_TRUE(rec.RunOfflineSweepOnce());
    EXPECT_EQ(env.clock.Now() - start, 1s);
    EXPECT_EQ(env.attempts, 2050u);
    EXPECT_EQ(env.removed, 2u);
}

TEST(DirectoryReconcilerTest, RealClockPacesMoreThanOneSecondOfDeletes) {
    OfflineSweep env;
    env.files = 2049;
    auto hooks = env.Hooks();
    hooks.wait_until = {};
    DirectoryReconciler rec(MakeTestConfig(), kLeaderEpoch, std::move(hooks));
    ASSERT_TRUE(rec.RunOfflineSweepOnce());
    env.clock.Advance(30s);
    const auto start = Clock::now();
    ASSERT_TRUE(rec.RunOfflineSweepOnce());
    EXPECT_GE(Clock::now() - start, 1s);
    EXPECT_EQ(env.attempts, 2049u);
    EXPECT_EQ(env.removed, 1u);
}

TEST(DirectoryReconcilerTest, LosingTermOrMountWhileThrottledAbortsSweep) {
    for (bool lose_term : {false, true}) {
        OfflineSweep env;
        auto hooks = env.Hooks();
        hooks.wait_until = [&](auto deadline) {
            if (lose_term) {
                env.term = 2;
            } else {
                env.healthy = false;
            }
            env.clock.AdvanceTo(deadline);
        };
        DirectoryReconciler rec(MakeTestConfig(), kLeaderEpoch,
                                std::move(hooks));
        ASSERT_TRUE(rec.RunOfflineSweepOnce());
        env.clock.Advance(30s);
        EXPECT_FALSE(rec.RunOfflineSweepOnce());
        EXPECT_LE(env.attempts.load(), 8u);
        EXPECT_EQ(env.removed, 0u);
        if (!lose_term) {
            EXPECT_EQ(rec.MetricsSnapshot().offline_aborts_mount_total, 1u);
        }
    }
}

TEST(DirectoryReconcilerTest, RecheckAfterScanAndAtUnlink) {
    OfflineSweep env;
    bool exists = false;
    auto hooks = env.Hooks();
    hooks.scan_epoch_bucket_files = [&](const auto&, auto& ids) {
        exists = true;
        ids = {1};
        return true;
    };
    hooks.check_epoch_exists = [&](const auto&, bool& found) {
        found = exists;
        return true;
    };
    DirectoryReconciler rec(MakeTestConfig(), kLeaderEpoch, std::move(hooks));
    ASSERT_TRUE(rec.RunOfflineSweepOnce());
    env.clock.Advance(30s);
    EXPECT_TRUE(rec.RunOfflineSweepOnce());
    EXPECT_EQ(env.attempts, 0u);
    EXPECT_EQ(env.removed, 0u);

    auto delayed = env.Hooks();
    env.files = 1;
    delayed.unlink_bucket_file = [&](const auto&, const auto& guard) {
        env.term = 2;
        if (guard()) ++env.attempts;
        return BucketUnlinkResult::kIoError;
    };
    const auto config = MakeTestConfig();
    DirectoryReconciler old(config, kLeaderEpoch, std::move(delayed));
    ASSERT_TRUE(old.RunOfflineSweepOnce());
    env.clock.Advance(30s);
    EXPECT_FALSE(old.RunOfflineSweepOnce());
    EXPECT_EQ(env.term, 2u);
    EXPECT_EQ(env.attempts, 0u);
    EXPECT_EQ(env.removed, 0u);
}

TEST(DirectoryReconcilerTest, ReappearingEpochPreventsDirectoryRemoval) {
    OfflineSweep env;
    auto hooks = env.Hooks();
    hooks.check_epoch_exists = [&](const auto&, bool& exists) {
        exists = env.attempts != 0;
        return true;
    };
    DirectoryReconciler rec(MakeTestConfig(), kLeaderEpoch, std::move(hooks));
    ASSERT_TRUE(rec.RunOfflineSweepOnce());
    env.clock.Advance(30s);
    EXPECT_TRUE(rec.RunOfflineSweepOnce());
    EXPECT_EQ(env.attempts, env.files);
    EXPECT_EQ(env.removed, 0u);
    EXPECT_TRUE(rec.RunOfflineSweepOnce());
    EXPECT_EQ(env.attempts, env.files);
}

TEST(DirectoryReconcilerTest, OnlineRunsDuringCleanupAndStopFencesWorkers) {
    OfflineSweep env;
    auto config = MakeTestConfig();
    config.eviction_check_interval_ms = 5;
    config.online_reconcile_interval_ms = 5;
    auto hooks = env.Hooks();
    std::atomic<bool> blocked{false};
    std::promise<void> online;
    std::atomic<bool> notified{false};
    hooks.unlink_bucket_file = [&](const auto&, const auto& guard) {
        blocked = true;
        const auto end = Clock::now() + 5s;
        while (guard() && Clock::now() < end) {
            std::this_thread::sleep_for(1ms);
        }
        if (guard()) ++env.attempts;
        return BucketUnlinkResult::kIoError;
    };
    hooks.online_ready = [] { return true; };
    hooks.snapshot_pool = [] { return BucketPool::ReconcileSnapshot{1, {}}; };
    hooks.snapshot_table = [&] {
        if (blocked && !notified.exchange(true)) online.set_value();
        return std::vector<BucketMetaSnapshot>{};
    };
    hooks.verify_local_missing = [](uint32_t) { return false; };
    hooks.unlink_local_orphan = [](uint32_t) {
        return BucketUnlinkResult::kIoError;
    };
    DirectoryReconciler rec(config, kLeaderEpoch, std::move(hooks));
    ASSERT_TRUE(rec.RunOfflineSweepOnce());
    env.clock.Advance(30s);
    ASSERT_EQ(rec.Start(), ErrorCode::OK);
    EXPECT_EQ(online.get_future().wait_for(3s), std::future_status::ready);
    rec.Stop();
    EXPECT_TRUE(blocked);
    EXPECT_EQ(env.attempts, 0u);
    EXPECT_EQ(env.removed, 0u);
    EXPECT_GE(rec.MetricsSnapshot().online_scans_total, 1u);
}

TEST(DirectoryReconcilerTest, OldScanCannotRestartTimersAfterLoss) {
    FakeClock clock;
    uint64_t term = 1;
    unsigned removed = 0;
    DirectoryReconciler::Hooks hooks;
    hooks.is_leader_term_valid = [&](uint64_t t) { return term == t; };
    hooks.leader_term = [&] { return term; };
    hooks.verify_mount_and_root = [] { return true; };
    hooks.scan_top_level_epochs = [](auto& out) {
        out = {kDeadEpoch};
        return true;
    };
    hooks.list_online_epochs = [&](auto& out) {
        out = {kLeaderEpoch};
        if (term == 1) term = 2;
        return true;
    };
    hooks.check_epoch_exists = [](const auto&, bool& found) {
        found = false;
        return true;
    };
    hooks.scan_epoch_bucket_files = [](const auto&, auto&) { return true; };
    hooks.unlink_bucket_file = [](const auto&, const auto&) {
        return BucketUnlinkResult::kUnlinked;
    };
    hooks.remove_offline_epoch_dir = [&](const auto&, const auto& guard) {
        EXPECT_TRUE(guard());
        EXPECT_EQ(term, 2u);
        ++removed;
        return true;
    };
    hooks.now_mono = [&] { return clock.Now(); };
    DirectoryReconciler rec(MakeTestConfig(), kLeaderEpoch, std::move(hooks));
    EXPECT_FALSE(rec.RunOfflineSweepOnce());
    clock.Advance(30s);
    ASSERT_TRUE(rec.RunOfflineSweepOnce());
    clock.Advance(20s);
    ASSERT_TRUE(rec.RunOfflineSweepOnce());
    EXPECT_EQ(removed, 0u);
    clock.Advance(10s);
    ASSERT_TRUE(rec.RunOfflineSweepOnce());
    EXPECT_EQ(removed, 1u);
}

// Each instance owns a separate epoch, table and clock. No election
// or peer hooks are installed, even for the server that used to be Leader.
struct OnlineNode {
    using State = LocalBucketState;
    FakeClock clock;
    bool serving = true;
    bool lease = true;
    bool mounted = true;
    bool complete = true;
    bool fail = false;
    unsigned scans = 0;
    BucketPool::ReconcileSnapshot pool{10000, {}};
    std::set<uint32_t> disk;
    std::map<uint32_t, State> table;
    std::vector<uint32_t> checks;
    std::set<uint32_t> deletes;
    std::function<void()> during_scan;
    std::function<void()> during_check;

    DirectoryReconciler::Hooks Hooks(ServerEpoch self) {
        DirectoryReconciler::Hooks hooks;
        hooks.online_ready = [this] { return serving && lease; };
        hooks.now_mono = [this] { return clock.Now(); };
        hooks.verify_mount_and_root = [this] { return mounted; };
        hooks.snapshot_pool = [this] { return pool; };
        hooks.scan_epoch_bucket_files =
            [this, self](const ServerEpoch& ep, std::vector<uint32_t>& out) {
                EXPECT_EQ(ep, self);
                ++scans;
                out.assign(disk.begin(), disk.end());
                if (during_scan) during_scan();
                return complete;
            };
        hooks.snapshot_table = [this] {
            std::vector<BucketMetaSnapshot> out;
            for (const auto& [id, state] : table) {
                out.push_back({.bucket_id = id, .state = state});
            }
            return out;
        };
        hooks.unlink_local_orphan = [this](uint32_t id) {
            deletes.insert(id);
            if (fail) return BucketUnlinkResult::kIoError;
            disk.erase(id);
            return BucketUnlinkResult::kUnlinked;
        };
        hooks.verify_local_missing = [this](uint32_t id) {
            checks.push_back(id);
            if (during_check) during_check();
            return !fail && lease && serving && table.erase(id) == 1;
        };
        return hooks;
    }
};

TEST(DirectoryReconcilerTest, LocalCooldownSurvivesLeadershipChange) {
    OnlineNode node;
    using State = LocalBucketState;
    node.disk = {1, 3, 4, 5, 6, 8, 9, 10};
    node.table = {{1, State::ACTIVE},     {2, State::SEALED},
                  {3, State::PRECREATED}, {4, State::RETIRING},
                  {5, State::CLEANING},   {7, State::PRECREATED}};
    node.pool = {11, {6, 8}};
    node.during_scan = [&] {
        node.table[8] = State::ACTIVE;
        node.pool.protected_ids.erase(8);
        node.table[11] = State::ACTIVE;
        ++node.pool.next_id;
        node.disk.insert(11);
    };
    DirectoryReconciler rec(MakeTestConfig(), kSlowStartEpoch,
                            node.Hooks(kSlowStartEpoch));
    EXPECT_FALSE(rec.RunOfflineSweepOnce());
    ASSERT_TRUE(rec.RunOnlineReconcileOnce());
    EXPECT_EQ(node.checks, (std::vector<uint32_t>{2}));
    EXPECT_EQ(rec.MetricsSnapshot().online_diff_orphans_total, 2u);
    EXPECT_EQ(rec.MetricsSnapshot().online_diff_missing_total, 1u);
    node.during_scan = {};
    node.table[9] = State::ACTIVE;
    node.clock.Advance(30min - 1ms);
    rec.ResetOfflineTimers();
    ASSERT_TRUE(rec.RunOnlineReconcileOnce());
    EXPECT_TRUE(node.deletes.empty());
    node.clock.Advance(1ms);
    ASSERT_TRUE(rec.RunOnlineReconcileOnce());
    EXPECT_EQ(node.deletes, (std::set<uint32_t>{10}));
    EXPECT_EQ(rec.MetricsSnapshot().online_orphans_unlinked_total, 1u);
    EXPECT_EQ(rec.MetricsSnapshot().online_missing_retired_total, 1u);

    // Reappearance as an orphan starts a new cooldown.
    node.table.erase(9);
    ASSERT_TRUE(rec.RunOnlineReconcileOnce());
    EXPECT_TRUE(node.disk.contains(9));
}

TEST(DirectoryReconcilerTest, AllConfirmedLocalDifferencesAreProcessed) {
    OnlineNode a, b;
    DirectoryReconciler first(MakeTestConfig(), kLeaderEpoch,
                              a.Hooks(kLeaderEpoch));
    DirectoryReconciler second(MakeTestConfig(), kSlowStartEpoch,
                               b.Hooks(kSlowStartEpoch));
    for (uint32_t id = 1001; id <= 1100; ++id) {
        a.disk.insert(id);
        b.disk.insert(id);
        b.table[id] = LocalBucketState::ACTIVE;
    }
    ASSERT_TRUE(first.RunOnlineReconcileOnce());
    ASSERT_TRUE(second.RunOnlineReconcileOnce());
    EXPECT_TRUE(a.deletes.empty());
    a.clock.Advance(30min);
    b.clock.Advance(30min);
    for (uint32_t id = 1; id <= 1000; ++id) {
        a.table[id] = LocalBucketState::SEALED;
        if (id > 100) a.disk.insert(id);
        b.table[id] = LocalBucketState::ACTIVE;
        b.disk.insert(id);
    }
    ASSERT_TRUE(first.RunOnlineReconcileOnce());
    ASSERT_TRUE(second.RunOnlineReconcileOnce());
    EXPECT_EQ(a.checks.size(), 100u);
    EXPECT_EQ(a.deletes.size(), 100u);
    EXPECT_EQ(a.table.size(), 900u);
    EXPECT_EQ(first.MetricsSnapshot().online_missing_retired_total, 100u);
    EXPECT_EQ(first.MetricsSnapshot().online_orphans_unlinked_total, 100u);
    EXPECT_TRUE(b.checks.empty());
    EXPECT_TRUE(b.deletes.empty());
    EXPECT_EQ(b.disk.size(), 1100u);
}

TEST(DirectoryReconcilerTest, FailedRepairsRemainForRecheck) {
    OnlineNode node;
    DirectoryReconciler rec(MakeTestConfig(), kSlowStartEpoch,
                            node.Hooks(kSlowStartEpoch));
    node.disk = {1};
    ASSERT_TRUE(rec.RunOnlineReconcileOnce());
    node.clock.Advance(30min);
    node.table[2] = LocalBucketState::SEALED;
    node.fail = true;
    ASSERT_TRUE(rec.RunOnlineReconcileOnce());
    EXPECT_EQ(rec.MetricsSnapshot().online_orphans_unlinked_total, 0u);
    EXPECT_EQ(rec.MetricsSnapshot().online_missing_retired_total, 0u);
    node.fail = false;
    ASSERT_TRUE(rec.RunOnlineReconcileOnce());
    EXPECT_EQ(rec.MetricsSnapshot().online_orphans_unlinked_total, 1u);
    EXPECT_EQ(rec.MetricsSnapshot().online_missing_retired_total, 1u);
}

TEST(DirectoryReconcilerTest, AbortsUntrustedLocalScansAndStopsOnLeaseLoss) {
    OnlineNode node;
    node.disk = {3};
    DirectoryReconciler rec(MakeTestConfig(), kSlowStartEpoch,
                            node.Hooks(kSlowStartEpoch));
    node.serving = false;
    EXPECT_FALSE(rec.RunOnlineReconcileOnce());
    EXPECT_EQ(node.scans, 0u);
    node.serving = true;
    ASSERT_TRUE(rec.RunOnlineReconcileOnce());
    node.clock.Advance(30min);
    node.table[1] = node.table[2] = LocalBucketState::ACTIVE;
    node.complete = false;
    EXPECT_FALSE(rec.RunOnlineReconcileOnce());
    node.complete = true;
    node.during_scan = [&] { node.mounted = false; };
    EXPECT_FALSE(rec.RunOnlineReconcileOnce());
    EXPECT_EQ(rec.MetricsSnapshot().online_aborts_mount_total, 2u);
    node.mounted = true;
    node.during_scan = [&] { node.serving = false; };
    EXPECT_FALSE(rec.RunOnlineReconcileOnce());
    EXPECT_TRUE(node.checks.empty());
    EXPECT_TRUE(node.deletes.empty());

    node.serving = true;
    node.during_scan = {};
    node.during_check = [&] { node.lease = false; };
    EXPECT_FALSE(rec.RunOnlineReconcileOnce());
    EXPECT_EQ(node.checks.size(), 1u);
    EXPECT_EQ(node.table.size(), 2u);
    EXPECT_TRUE(node.deletes.empty());
    EXPECT_FALSE(rec.RunOnlineReconcileOnce());
    EXPECT_EQ(node.checks.size(), 1u);
}

#ifdef __linux__
namespace fs = std::filesystem;

constexpr auto kAllowedEnv = "MOONCAKE_DFS_ALLOWED_FS_TYPES";
constexpr auto kCluster = "test-w5";
constexpr auto kMarkerFile = ".mooncake_dfs_root_identity";
constexpr auto kMarkerBody = "mooncake-dfs-root-identity-v1\ntest-w5\n11-22\n";

class SharedDirectoryTest : public ::testing::Test {
   protected:
    fs::path root;

    void SetUp() override {
        const auto* parent = std::getenv("MOONINDEX_TEST_DFS_PARENT");
        if (!parent || !*parent) GTEST_SKIP() << "Shared DFS not configured";
        auto pattern = (fs::path(parent) / "reconcile-XXXXXX").string();
        ASSERT_NE(::mkdtemp(pattern.data()), nullptr);
        root = pattern;
        std::ofstream(root / kMarkerFile) << kMarkerBody;
    }

    void TearDown() override {
        if (root.empty()) return;
        std::error_code ec;
        fs::remove_all(root, ec);
        EXPECT_FALSE(ec) << ec.message();
    }
};

TEST_F(SharedDirectoryTest, OfflineSweepRemovesOnlyDeadEpochFiles) {
    const auto live = root / EpochDirName(kLeaderEpoch).value();
    const auto dead = root / EpochDirName(kDeadEpoch).value();
    ASSERT_TRUE(fs::create_directory(live));
    ASSERT_TRUE(fs::create_directory(dead));
    const auto active = live / BucketFileName(1).value();
    std::ofstream(active) << "live";
    for (uint32_t id = 1; id <= 17; ++id) {
        ASSERT_TRUE(std::ofstream(dead / BucketFileName(id).value()).good());
    }
    const auto keep = dead / "unknown.tmp";
    std::ofstream(keep) << "unrecognized";

    ServerMount mount(root.string(), kCluster);
    ASSERT_TRUE(mount.Start());
    OfflineSweep env;
    auto hooks = env.Hooks();
    hooks.verify_mount_and_root = [&] { return mount.VerifyNow(); };
    hooks.scan_top_level_epochs = [&](auto& out) {
        return mount.ScanTopLevelEpochs(out);
    };
    hooks.scan_epoch_bucket_files = [&](const auto& ep, auto& out) {
        return mount.ScanEpochBucketFiles(ep, out);
    };
    hooks.unlink_bucket_file = [&](const auto& key, const auto& guard) {
        return mount.UnlinkBucketFile(key, guard);
    };
    hooks.remove_offline_epoch_dir = [&](const auto& ep, const auto& guard) {
        return mount.RemoveOfflineEpochDir(ep, guard);
    };
    DirectoryReconciler rec(MakeTestConfig(), kLeaderEpoch, std::move(hooks));
    ASSERT_TRUE(rec.RunOfflineSweepOnce());
    env.clock.Advance(30s);
    ASSERT_TRUE(rec.RunOfflineSweepOnce());
    EXPECT_EQ(rec.MetricsSnapshot().offline_files_unlinked_total, 17u);
    EXPECT_EQ(rec.MetricsSnapshot().offline_epochs_cleaned_total, 0u);
    EXPECT_TRUE(fs::exists(active));
    ASSERT_TRUE(fs::remove(keep));
    ASSERT_TRUE(rec.RunOfflineSweepOnce());
    EXPECT_EQ(rec.MetricsSnapshot().offline_epochs_cleaned_total, 1u);
    EXPECT_FALSE(fs::exists(dead));
    EXPECT_TRUE(fs::exists(active));
}

TEST_F(SharedDirectoryTest, SharedEpochMustMatchOriginalDirectory) {
    const auto dir = root / EpochDirName(kLeaderEpoch).value();
    const auto file = dir / BucketFileName(1).value();
    ASSERT_TRUE(fs::create_directory(dir));
    std::ofstream(file) << "bucket";
    ServerMount mount(root.string(), kCluster);
    ASSERT_TRUE(mount.Start());
    ASSERT_TRUE(mount.BindOnlineEpoch(kLeaderEpoch));
    std::vector<uint32_t> ids;
    ASSERT_TRUE(mount.ScanEpochBucketFiles(kLeaderEpoch, ids, true));
    EXPECT_EQ(ids, (std::vector<uint32_t>{1}));
    const auto allow = [] { return true; };
    const BucketKey key{kLeaderEpoch, 1};
    const auto exists = BucketFileProbeStatus::kExists;
    EXPECT_EQ(mount.ProbeBucketFile(key, true), exists);
    EXPECT_EQ(mount.UnlinkBucketFile(
                  key, [] { return false; }, true),
              BucketUnlinkResult::kIoError);
    EXPECT_TRUE(fs::exists(file));

    const auto original = root / "saved";
    fs::rename(dir, original);
    EXPECT_EQ(mount.ProbeBucketFile(key, true),
              BucketFileProbeStatus::kUnavailable);
    ASSERT_TRUE(fs::create_directory(dir));
    EXPECT_FALSE(mount.BindOnlineEpoch(kLeaderEpoch));
    EXPECT_FALSE(mount.ScanEpochBucketFiles(kLeaderEpoch, ids, true));
    EXPECT_EQ(mount.ProbeBucketFile(key, true),
              BucketFileProbeStatus::kUnavailable);
    std::ofstream(file) << "replacement";
    EXPECT_EQ(mount.UnlinkBucketFile(key, allow, true),
              BucketUnlinkResult::kMountUnhealthy);
    EXPECT_TRUE(fs::exists(file));

    fs::rename(dir, root / "replacement");
    fs::rename(original, dir);
    std::ofstream(root / kMarkerFile) << "wrong root";
    EXPECT_FALSE(mount.ScanEpochBucketFiles(kLeaderEpoch, ids, true));
    EXPECT_EQ(mount.ProbeBucketFile(key, true),
              BucketFileProbeStatus::kUnavailable);
    std::ofstream(root / kMarkerFile) << kMarkerBody;
    EXPECT_EQ(mount.UnlinkBucketFile(key, allow, true),
              BucketUnlinkResult::kUnlinked);
    EXPECT_EQ(mount.ProbeBucketFile(key, true),
              BucketFileProbeStatus::kMissing);
}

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
    EXPECT_FALSE(mount.ScanEpochBucketFiles(kSlowStartEpoch, dead_files,
                                            /*online_reconcile=*/true));
    EXPECT_EQ(mount.ProbeBucketFile({kSlowStartEpoch, 1}, true),
              BucketFileProbeStatus::kUnavailable);

    // /tmp is allowed for local tests. It cannot authorize online repairs.
    EXPECT_FALSE(mount.BindOnlineEpoch(kDeadEpoch));
    EXPECT_FALSE(mount.ScanEpochBucketFiles(kDeadEpoch, dead_files, true));
    EXPECT_EQ(mount.ProbeBucketFile({kDeadEpoch, 2}, true),
              BucketFileProbeStatus::kUnavailable);
    EXPECT_EQ(mount.UnlinkBucketFile(
                  {kDeadEpoch, 1}, [] { return true; },
                  /*online_reconcile=*/true),
              BucketUnlinkResult::kMountUnhealthy);

    const auto link = live_dir / BucketFileName(1).value();
    fs::create_symlink(dead_dir / BucketFileName(1).value(), link);
    ASSERT_TRUE(mount.ScanEpochBucketFiles(kLeaderEpoch, dead_files));
    EXPECT_TRUE(dead_files.empty());
    EXPECT_NE(mount.UnlinkBucketFile({kLeaderEpoch, 1}, [] { return true; }),
              BucketUnlinkResult::kUnlinked);
    EXPECT_TRUE(fs::is_symlink(link));

    EXPECT_NE(mount.UnlinkBucketFile({kDeadEpoch, 1}, [] { return false; }),
              BucketUnlinkResult::kUnlinked);
    EXPECT_TRUE(fs::exists(dead_dir / BucketFileName(1).value()));

    // Unlink canonical file; directory still contains ignored.tmp so rmdir
    // safely fails until non-whitelist file is absent, then succeeds cleanly.
    EXPECT_EQ(mount.UnlinkBucketFile({kDeadEpoch, 1}),
              BucketUnlinkResult::kUnlinked);
    EXPECT_FALSE(mount.RemoveOfflineEpochDir(kDeadEpoch));
    ASSERT_TRUE(fs::remove(dead_dir / "ignored.tmp"));
    const auto lost = [] { return false; };
    EXPECT_FALSE(mount.RemoveOfflineEpochDir(kDeadEpoch, lost));
    EXPECT_TRUE(fs::exists(dead_dir));
    EXPECT_TRUE(mount.RemoveOfflineEpochDir(kDeadEpoch));
    EXPECT_FALSE(fs::exists(dead_dir));

    mount.Stop();
}
#endif

}  // namespace
}  // namespace mooncake::moonindex
