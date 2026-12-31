#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "moonindex/allocation_lane.h"
#include "moonindex/bucket_arena.h"
#include "moonindex/config.h"
#include "moonindex/local_bucket_table.h"
#include "moonindex/local_reclaim_executor.h"
#include "moonindex/missing_bucket_verifier.h"
#include "moonindex/object_index.h"
#include "moonindex/types.h"

#ifdef __linux__
#include "dfs_filesystem.h"
#include "moonindex/server_mount.h"
#include "scoped_temp_dir.h"
#endif

namespace mooncake::moonindex {
namespace {

using namespace std::chrono_literals;
using Clock = LocalReclaimExecutor::Clock;

constexpr uint64_t kBucketCapacity = 256 * 1024;
constexpr uint64_t kAlignment = 4096;

ServerEpoch MakeEpoch(const char* text) {
    auto parsed = ParseServerEpoch(text);
    EXPECT_TRUE(parsed.has_value());
    return parsed.value_or(ServerEpoch{});
}

const ServerEpoch kLocalEpoch =
    MakeEpoch("33333333-3333-4333-8333-333333333333");

ServerConfig MakeTestConfig() {
    ServerConfig config;
    config.bucket_capacity = kBucketCapacity;
    config.alignment = kAlignment;
    config.write_lanes_per_server = 1;
    config.object_index_shards = 16;
    config.worker_reclaim_concurrency = 2;
    config.gc_retire_grace_period_ms = 30000;
    config.cleaning_retry_min_ms = 5000;
    config.cleaning_retry_max_ms = 300000;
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
    Clock::time_point now_{Clock::time_point(5000s)};
};

template <typename Pred>
bool WaitUntil(Pred&& pred, std::chrono::milliseconds timeout = 5000ms) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        if (pred()) {
            return true;
        }
        std::this_thread::sleep_for(2ms);
    }
    return pred();
}

void PutAndCommit(ObjectIndex& index,
                  const std::shared_ptr<LocalBucket>& bucket,
                  const std::string& key, uint64_t now_s) {
    auto res = index.ReservePending(key, 128, kAlignment, now_s, 30000, bucket);
    ASSERT_EQ(res.status, ReserveStatus::kOk);
    BatchPutEndItem item;
    item.key = key;
    item.server_epoch = kLocalEpoch;
    item.bucket_id = res.bucket_id;
    item.offset = res.offset;
    item.action = PutAction::END;
    item.object_checksum = 7u;
    ASSERT_EQ(index.CompletePending(item), ErrorCode::OK);
}

TEST(LocalReclaimExecutorTest,
     DualPathReclaimWaits30sAndRemovesBucketOnlyWhenBothDone) {
    BucketSlabPool slabs(
        BucketSlabPool::Options{.max_cached_slabs = 0});
    LocalBucketTable table(slabs);
    ObjectIndex index(table, 16);
    FakeClock clock;

    auto b1 = table.RegisterActive(1, kBucketCapacity, 100);
    ASSERT_NE(b1, nullptr);
    PutAndCommit(index, b1, "k1", 100);
    PutAndCommit(index, b1, "k2", 100);
    ASSERT_TRUE(table.Seal(1, 101, clock.Now(), /*low_utilization=*/false));
    ASSERT_GT(b1->Arena().SlabBytes(), 0u);

    std::atomic<int> unlink_calls{0};
    LocalReclaimExecutor executor(
        MakeTestConfig(), kLocalEpoch, table, index,
        {.unlink_bucket_file =
             [&](const BucketKey& key) {
                 EXPECT_EQ(key.server_epoch, kLocalEpoch);
                 EXPECT_EQ(key.bucket_id, 1u);
                 ++unlink_calls;
                 return BucketUnlinkResult::kUnlinked;
             },
         .now_mono = [&] { return clock.Now(); }});
    ASSERT_EQ(executor.Start(), ErrorCode::OK);

    clock.Advance(33000ms);
    RetireRequest req;
    req.now_mono = clock.Now();
    ASSERT_EQ(executor.RetireAndReclaim(1, req, ReclaimTrigger::kGlobalPolicy,
                                        {.round_id = 7}),
              RetireResult::kRetired);

    // Path A finishes immediately and releases all slabs, while the bucket
    // entry stays in LocalBucketTable until Path B finishes after 30s.
    ASSERT_TRUE(WaitUntil([&] {
        return executor.MetricsSnapshot().arena_cleaned_total == 1u;
    }));
    EXPECT_EQ(index.EntryCount(), 0u);
    EXPECT_EQ(b1->Arena().SlabBytes(), 0u);
    EXPECT_NE(table.Find(1), nullptr);
    EXPECT_TRUE(table.Find(1)->Snapshot().arena_cleaned);
    EXPECT_FALSE(table.Find(1)->Snapshot().disk_unlinked);
    EXPECT_EQ(unlink_calls.load(), 0);

    // At 29999 ms still within 30s unlink grace window.
    clock.Advance(29999ms);
    executor.NotifyClockChanged();
    std::this_thread::sleep_for(25ms);
    EXPECT_EQ(unlink_calls.load(), 0);
    EXPECT_NE(table.Find(1), nullptr);

    // At 30000 ms Path B unlinks and removes the bucket record.
    clock.Advance(1ms);
    executor.NotifyClockChanged();
    ASSERT_TRUE(WaitUntil([&] { return table.Find(1) == nullptr; }));
    EXPECT_EQ(unlink_calls.load(), 1);

    const auto m = executor.MetricsSnapshot();
    EXPECT_EQ(m.retired_total, 1u);
    EXPECT_EQ(m.retired_global_policy_total, 1u);
    EXPECT_EQ(m.arena_cleaned_total, 1u);
    EXPECT_EQ(m.entries_removed_total, 2u);
    EXPECT_EQ(m.disk_unlinked_total, 1u);
    EXPECT_EQ(m.buckets_removed_total, 1u);
    EXPECT_GT(m.slab_reclaimed_bytes_total, 0u);

    executor.Stop();
}

TEST(LocalReclaimExecutorTest,
     SupersededSameNameKeyProtectedUnderConcurrentReadWriteAndRetire) {
    BucketSlabPool slabs(
        BucketSlabPool::Options{.max_cached_slabs = 0});
    LocalBucketTable table(slabs);
    ObjectIndex index(table, 16);
    FakeClock clock;

    auto b1 = table.RegisterActive(1, kBucketCapacity, 100);
    auto b2 = table.RegisterActive(2, kBucketCapacity, 100);
    ASSERT_NE(b1, nullptr);
    ASSERT_NE(b2, nullptr);

    PutAndCommit(index, b1, "shared_key", 100);
    PutAndCommit(index, b1, "old_only", 100);
    ASSERT_TRUE(table.Seal(1, 101, clock.Now(), /*low_utilization=*/false));

    // Retire bucket 1 first, then immediately overwrite shared_key into bucket
    // 2 before Path A starts running.
    clock.Advance(33000ms);
    RetireRequest req;
    req.now_mono = clock.Now();
    Clock::time_point retired_at{};
    ASSERT_EQ(table.TryRetire(1, req, &retired_at), RetireResult::kRetired);

    PutAndCommit(index, b2, "shared_key", 200);
    ASSERT_TRUE(index.Lookup("shared_key", 200).has_value());
    EXPECT_EQ(index.Lookup("shared_key", 200)->bucket_id, 2u);

    LocalReclaimExecutor executor(
        MakeTestConfig(), kLocalEpoch, table, index,
        {.unlink_bucket_file =
             [](const BucketKey&) { return BucketUnlinkResult::kUnlinked; },
         .now_mono = [&] { return clock.Now(); }});
    ASSERT_EQ(executor.Start(), ErrorCode::OK);

    // Concurrent readers hit ObjectIndex while Path A cleans bucket 1 and
    // unmaps its slabs immediately (max_cached_slabs = 0).
    std::atomic<bool> stop_readers{false};
    std::vector<std::thread> readers;
    for (int t = 0; t < 4; ++t) {
        readers.emplace_back([&] {
            while (!stop_readers.load(std::memory_order_relaxed)) {
                auto hit = index.Lookup("shared_key", 201);
                if (hit.has_value()) {
                    EXPECT_EQ(hit->bucket_id, 2u);
                }
                EXPECT_FALSE(index.Exists("old_only"));
            }
        });
    }

    ASSERT_TRUE(executor.SubmitAlreadyRetired(1, clock.Now(),
                                              ReclaimTrigger::kGlobalPolicy));
    ASSERT_TRUE(WaitUntil([&] {
        return executor.MetricsSnapshot().arena_cleaned_total == 1u;
    }));
    stop_readers.store(true, std::memory_order_relaxed);
    for (auto& r : readers) {
        r.join();
    }

    // Old-only key is removed; rewritten shared_key in bucket 2 survives 100%.
    EXPECT_FALSE(index.Exists("old_only"));
    const auto survived = index.Lookup("shared_key", 202);
    ASSERT_TRUE(survived.has_value());
    EXPECT_EQ(survived->bucket_id, 2u);

    const auto m = executor.MetricsSnapshot();
    EXPECT_EQ(m.entries_removed_total, 1u);
    EXPECT_EQ(m.entries_skipped_superseded_total, 1u);

    clock.Advance(30000ms);
    executor.NotifyClockChanged();
    ASSERT_TRUE(WaitUntil([&] { return table.Find(1) == nullptr; }));
    executor.Stop();
}

TEST(LocalReclaimExecutorTest,
     UnlinkFailureEntersCleaningWith5sTo300sExponentialBackoff) {
    BucketSlabPool slabs;
    LocalBucketTable table(slabs);
    ObjectIndex index(table, 16);
    FakeClock clock;

    auto b1 = table.RegisterActive(1, kBucketCapacity, 100);
    ASSERT_NE(b1, nullptr);
    ASSERT_TRUE(table.Seal(1, 101, clock.Now(), /*low_utilization=*/false));

    std::atomic<int> attempt{0};
    LocalReclaimExecutor executor(
        MakeTestConfig(), kLocalEpoch, table, index,
        {.unlink_bucket_file =
             [&](const BucketKey&) {
                 const int n = attempt.fetch_add(1) + 1;
                 if (n == 1) return BucketUnlinkResult::kMountUnhealthy;
                 if (n <= 8) return BucketUnlinkResult::kIoError;
                 return BucketUnlinkResult::kUnlinked;
             },
         .now_mono = [&] { return clock.Now(); }});
    ASSERT_EQ(executor.Start(), ErrorCode::OK);

    clock.Advance(33000ms);
    RetireRequest req;
    req.now_mono = clock.Now();
    ASSERT_EQ(
        executor.RetireAndReclaim(1, req, ReclaimTrigger::kLocalSelfEvict),
        RetireResult::kRetired);

    // Attempt 1 at +30s -> mount failure -> enters CLEANING.
    clock.Advance(30000ms);
    executor.NotifyClockChanged();
    ASSERT_TRUE(WaitUntil([&] {
        return executor.MetricsSnapshot().unlink_failures_mount_total == 1u;
    }));
    EXPECT_EQ(table.Find(1)->State(), LocalBucketState::CLEANING);
    EXPECT_EQ(executor.MetricsSnapshot().cleaning_backlog, 1u);

    // Expected backoff sequence: 5s, 10s, 20s, 40s, 80s, 160s, 300s, 300s.
    const std::vector<int> expected_delays_ms = {5000,  10000,  20000,  40000,
                                                 80000, 160000, 300000, 300000};
    for (size_t i = 0; i < expected_delays_ms.size(); ++i) {
        const int target_attempt = static_cast<int>(i) + 2;
        clock.Advance(std::chrono::milliseconds(expected_delays_ms[i] - 1));
        executor.NotifyClockChanged();
        std::this_thread::sleep_for(15ms);
        EXPECT_EQ(attempt.load(), target_attempt - 1) << "step=" << i;

        clock.Advance(1ms);
        executor.NotifyClockChanged();
        if (target_attempt <= 8) {
            const uint64_t expected_io_fails =
                static_cast<uint64_t>(target_attempt - 1);
            ASSERT_TRUE(WaitUntil([&] {
                return executor.MetricsSnapshot().unlink_failures_io_total ==
                       expected_io_fails;
            })) << "step=" << i;
        } else {
            ASSERT_TRUE(WaitUntil([&] {
                return attempt.load() == target_attempt;
            })) << "step=" << i;
        }
    }

    // Attempt 9 succeeded -> CLEANING backlog returns to 0 and bucket removed.
    ASSERT_TRUE(WaitUntil([&] { return table.Find(1) == nullptr; }));
    const auto m = executor.MetricsSnapshot();
    EXPECT_EQ(m.cleaning_backlog, 0u);
    EXPECT_EQ(m.unlink_failures_mount_total, 1u);
    EXPECT_EQ(m.unlink_failures_io_total, 7u);
    EXPECT_EQ(m.disk_unlinked_total, 1u);
    EXPECT_EQ(m.buckets_removed_total, 1u);
    executor.Stop();
}

TEST(LocalReclaimExecutorTest,
     MissingBucketSkipUnlinkDropsActiveLaneAndReclaimsImmediately) {
    BucketSlabPool slabs(
        BucketSlabPool::Options{.max_cached_slabs = 0});
    LocalBucketTable table(slabs);
    ObjectIndex index(table, 16);
    FakeClock clock;

    std::atomic<uint32_t> next_id{1};
    AllocationLane lane(
        MakeTestConfig(), kLocalEpoch, table, index,
        {.acquire_bucket =
             [&](AllocationLane::Clock::time_point, BucketKey& out) {
                 out = BucketKey{kLocalEpoch, next_id.fetch_add(1)};
                 return ErrorCode::OK;
             },
         .now_mono = [&] { return clock.Now(); }});
    ASSERT_EQ(lane.ActivateInitialBucket(), ErrorCode::OK);
    ASSERT_EQ(lane.ActiveBucketId(), 1u);

    auto start1 = lane.BatchPutStart({"c1", {{"k1", 128}}, 5000});
    ASSERT_EQ(start1.status, ErrorCode::OK);
    ASSERT_EQ(start1.allocated_items.size(), 1u);
    ASSERT_EQ(start1.allocated_items[0].shard_idx, 1);

    std::atomic<int> unlink_calls{0};
    LocalReclaimExecutor executor(
        MakeTestConfig(), kLocalEpoch, table, index,
        {.unlink_bucket_file =
             [&](const BucketKey&) {
                 ++unlink_calls;
                 return BucketUnlinkResult::kUnlinked;
             },
         .on_bucket_retired =
             [&](uint32_t bucket_id) {
                 lane.DropRetiredActiveBucket(bucket_id);
             },
         .now_mono = [&] { return clock.Now(); }});
    ASSERT_EQ(executor.Start(), ErrorCode::OK);

    MissingBucketVerifier verifier(
        MakeTestConfig(), kLocalEpoch, table,
        {.probe_bucket_file =
             [](const BucketKey&) { return BucketFileProbeStatus::kMissing; },
         .on_bucket_retired =
             [&](uint32_t bucket_id, Clock::time_point retired_at) {
                 executor.SubmitAlreadyRetired(
                     bucket_id, retired_at, ReclaimTrigger::kMissingBucket, {},
                     /*skip_disk_unlink=*/true);
             },
         .now_mono = [&] { return clock.Now(); }});

    auto inv = verifier.HandleBatch(
        RpcCallContext{}, {"c1", {{kLocalEpoch, 1}}, "dfs_read_missing"});
    ASSERT_EQ(inv.status, ErrorCode::OK);
    EXPECT_EQ(inv.results,
              (std::vector<MissingBucketVerifyStatus>{
                  MissingBucketVerifyStatus::MARKED_CLEANING}));

    // Active lane dropped bucket 1 immediately; Path A cleans and removes it
    // without calling unlink (file was already confirmed ENOENT).
    EXPECT_EQ(lane.ActiveBucketId(), 0u);
    ASSERT_TRUE(WaitUntil([&] { return table.Find(1) == nullptr; }));
    EXPECT_EQ(unlink_calls.load(), 0);
    EXPECT_EQ(index.EntryCount(), 0u);

    // Next write seamlessly rolls over to bucket 2.
    auto start2 = lane.BatchPutStart({"c1", {{"k2", 128}}, 5000});
    ASSERT_EQ(start2.status, ErrorCode::OK);
    ASSERT_EQ(start2.allocated_items.size(), 1u);
    EXPECT_EQ(start2.allocated_items[0].shard_idx, 2);

    // A locally discovered missing bucket follows the same index cleanup.
    unsigned probes = 0;
    const MissingBucketVerifier::Hooks local{
        .lease_valid = [] { return true; },
        .probe_bucket_file =
            [&](const BucketKey&) {
                ++probes;
                return BucketFileProbeStatus::kMissing;
            },
        .on_bucket_retired =
            [&](uint32_t id, Clock::time_point retired_at) {
                EXPECT_TRUE(executor.SubmitAlreadyRetired(
                    id, retired_at, ReclaimTrigger::kOnlineReconcile, {},
                    /*skip_disk_unlink=*/true));
            }};
    ASSERT_TRUE(verifier.VerifyLocalMissing(2, local));
    EXPECT_EQ(probes, 2u);
    EXPECT_EQ(lane.ActiveBucketId(), 0u);
    ASSERT_TRUE(WaitUntil([&] { return table.Find(2) == nullptr; }));
    EXPECT_EQ(index.EntryCount(), 0u);
    EXPECT_EQ(unlink_calls.load(), 0);
    EXPECT_EQ(executor.MetricsSnapshot().disk_unlinked_total, 0u);
    EXPECT_EQ(executor.MetricsSnapshot().already_missing_total, 2u);
    executor.Stop();
}

TEST(LocalReclaimExecutorTest,
     StopDrainsQueuedArenaCleanupsAndRejectsLateSubmissions) {
    BucketSlabPool slabs(BucketSlabPool::Options{.max_cached_slabs = 0});
    LocalBucketTable table(slabs);
    ObjectIndex index(table, 16);
    FakeClock clock;

    constexpr uint32_t kCount = 16;
    for (uint32_t id = 1; id <= kCount; ++id) {
        auto b = table.RegisterActive(id, kBucketCapacity, 100);
        ASSERT_NE(b, nullptr);
        for (int k = 0; k < 8; ++k) {
            PutAndCommit(index, b,
                         "drain-" + std::to_string(id) + "-" +
                             std::to_string(k),
                         100);
        }
        ASSERT_TRUE(table.Seal(id, 101, clock.Now(), false));
    }
    auto late = table.RegisterActive(kCount + 1, kBucketCapacity, 100);
    ASSERT_NE(late, nullptr);
    ASSERT_TRUE(table.Seal(kCount + 1, 101, clock.Now(), false));

    LocalReclaimExecutor executor(
        MakeTestConfig(), kLocalEpoch, table, index,
        {.unlink_bucket_file =
             [](const BucketKey&) { return BucketUnlinkResult::kUnlinked; },
         .now_mono = [&] { return clock.Now(); }});
    ASSERT_EQ(executor.Start(), ErrorCode::OK);

    clock.Advance(33000ms);
    RetireRequest req;
    req.now_mono = clock.Now();
    for (uint32_t id = 1; id <= kCount; ++id) {
        ASSERT_EQ(
            executor.RetireAndReclaim(id, req, ReclaimTrigger::kGlobalPolicy),
            RetireResult::kRetired);
    }

    // Immediately Stop() without polling first: all queued Path A arena
    // cleanups must drain cleanly before Stop() returns.
    executor.Stop();

    const auto m = executor.MetricsSnapshot();
    EXPECT_EQ(m.arena_cleaned_total, kCount);
    EXPECT_EQ(m.entries_removed_total, kCount * 8u);
    EXPECT_EQ(m.arena_backlog, 0u);
    EXPECT_EQ(index.EntryCount(), 0u);
    EXPECT_EQ(slabs.ActiveSlabBytes(), 0u);
    for (uint32_t id = 1; id <= kCount; ++id) {
        auto b = table.Find(id);
        ASSERT_NE(b, nullptr);
        EXPECT_TRUE(b->Snapshot().arena_cleaned);
        EXPECT_EQ(b->Arena().SlabBytes(), 0u);
    }

    // Late submissions after Stop() must be rejected without leaking tasks.
    ASSERT_EQ(table.TryRetire(kCount + 1, req), RetireResult::kRetired);
    EXPECT_FALSE(executor.SubmitAlreadyRetired(kCount + 1, clock.Now(),
                                               ReclaimTrigger::kGlobalPolicy));
    EXPECT_EQ(executor.MetricsSnapshot().arena_backlog, 0u);
}

TEST(LocalReclaimExecutorTest,
     ConcurrentReadRewriteAndAsyncCleanupStressZeroUaf) {
    // max_cached_slabs = 0 triggers immediate munmap in ReleaseAll().
    BucketSlabPool slabs(BucketSlabPool::Options{.max_cached_slabs = 0});
    LocalBucketTable table(slabs, 16);
    ObjectIndex index(table, 16);
    FakeClock clock;

    LocalReclaimExecutor executor(
        MakeTestConfig(), kLocalEpoch, table, index,
        {.unlink_bucket_file =
             [](const BucketKey&) { return BucketUnlinkResult::kUnlinked; },
         .now_mono = [&] { return clock.Now(); }});
    ASSERT_EQ(executor.Start(), ErrorCode::OK);

    constexpr int kKeySpace = 48;
    std::atomic<bool> stop{false};
    std::atomic<bool> corrupted{false};
    std::atomic<uint64_t> logical_sec{1000};
    std::atomic<uint64_t> read_hits{0};

    std::vector<std::thread> readers;
    for (int r = 0; r < 4; ++r) {
        readers.emplace_back([&, r] {
            uint64_t iter = 0;
            while (!stop.load(std::memory_order_relaxed)) {
                const int k = static_cast<int>((iter++ + r * 7) % kKeySpace);
                const std::string key = "stress-k-" + std::to_string(k);
                const auto hit = index.Lookup(key, logical_sec.load());
                if (hit.has_value()) {
                    if (!IsValidBucketId(hit->bucket_id) ||
                        hit->object_size != 128u || hit->checksum != 7u) {
                        corrupted.store(true, std::memory_order_relaxed);
                    }
                    read_hits.fetch_add(1, std::memory_order_relaxed);
                }
                (void)index.Exists(key);
            }
        });
    }

    uint32_t next_id = 1;
    for (int round = 0; round < 20; ++round) {
        const uint32_t id = next_id++;
        const uint64_t ts = logical_sec.fetch_add(1);
        auto b = table.RegisterActive(id, kBucketCapacity, ts);
        ASSERT_NE(b, nullptr);
        for (int i = 0; i < 16; ++i) {
            const int k = (round * 11 + i) % kKeySpace;
            const std::string key = "stress-k-" + std::to_string(k);
            auto res = index.ReservePending(key, 128, kAlignment, ts, 30000, b);
            if (res.status == ReserveStatus::kOk) {
                ASSERT_EQ(
                    index.CompletePending(BatchPutEndItem{
                        key, kLocalEpoch, res.bucket_id, res.offset,
                        PutAction::END, 7u}),
                    ErrorCode::OK);
            }
        }
        ASSERT_TRUE(table.Seal(id, ts, clock.Now(), false));
        clock.Advance(33000ms);

        // Retire asynchronously without blocking on CleanupRetiredBucket, then
        // immediately rewrite overlapping keys in the next round.
        RetireRequest req;
        req.now_mono = clock.Now();
        req.check_submission_protection = true;
        const auto rr = executor.RetireAndReclaim(
            id, req, ReclaimTrigger::kGlobalPolicy,
            GcRoundContext{1, static_cast<uint64_t>(round + 1), 1},
            /*skip_disk_unlink=*/true);
        ASSERT_EQ(rr, RetireResult::kRetired);
    }

    stop.store(true, std::memory_order_release);
    for (auto& r : readers) {
        r.join();
    }

    executor.Stop();
    EXPECT_FALSE(corrupted.load());
    EXPECT_GT(read_hits.load(), 0u);
    const auto m = executor.MetricsSnapshot();
    EXPECT_EQ(m.arena_cleaned_total, 20u);
    EXPECT_GT(m.entries_removed_total, 0u);
    EXPECT_EQ(index.EntryCount(), 0u);
    EXPECT_EQ(slabs.ActiveSlabBytes(), 0u);
    EXPECT_EQ(table.Size(), 0u);
}

TEST(LocalReclaimExecutorTest,
     ConcurrentArenaWorkersDrainAndProtectRewrittenKeys) {
    BucketSlabPool slabs(BucketSlabPool::Options{.max_cached_slabs = 0});
    LocalBucketTable table(slabs, 16);
    ObjectIndex index(table, 16);
    FakeClock clock;

    auto config = MakeTestConfig();
    config.arena_reclaim_concurrency = 2;

    std::mutex event_mutex;
    std::condition_variable event_cv;
    int arrived = 0;
    int in_flight = 0;
    int max_in_flight = 0;

    LocalReclaimExecutor executor(
        config, kLocalEpoch, table, index,
        {.unlink_bucket_file =
             [](const BucketKey&) { return BucketUnlinkResult::kUnlinked; },
         .on_event =
             [&](const ReclaimEvent& ev) {
                 if (ev.stage != ReclaimEventStage::kArenaCleaned) {
                     return;
                 }
                 std::unique_lock<std::mutex> lock(event_mutex);
                 ++arrived;
                 ++in_flight;
                 if (in_flight > max_in_flight) {
                     max_in_flight = in_flight;
                 }
                 event_cv.notify_all();
                 event_cv.wait_for(lock, 5000ms, [&] { return arrived >= 2; });
                 --in_flight;
             },
         .now_mono = [&] { return clock.Now(); }});
    ASSERT_EQ(executor.Start(), ErrorCode::OK);

    constexpr uint32_t kRetiredBuckets = 8;
    for (uint32_t id = 1; id <= kRetiredBuckets; ++id) {
        auto b = table.RegisterActive(id, kBucketCapacity, 100);
        ASSERT_NE(b, nullptr);
        if (id <= 2) {
            PutAndCommit(index, b, "shared-" + std::to_string(id % 2), 100);
        }
        PutAndCommit(index, b, "old-" + std::to_string(id), 100);
        ASSERT_TRUE(table.Seal(id, 101, clock.Now(), false));
    }

    clock.Advance(33000ms);
    RetireRequest req;
    req.now_mono = clock.Now();
    for (uint32_t id = 1; id <= kRetiredBuckets; ++id) {
        ASSERT_EQ(table.TryRetire(id, req), RetireResult::kRetired);
    }
    auto survivor = table.RegisterActive(100, kBucketCapacity, 200);
    ASSERT_NE(survivor, nullptr);
    PutAndCommit(index, survivor, "shared-0", 200);
    PutAndCommit(index, survivor, "shared-1", 200);

    for (uint32_t id = 1; id <= kRetiredBuckets; ++id) {
        ASSERT_TRUE(executor.SubmitAlreadyRetired(
            id, clock.Now(), ReclaimTrigger::kGlobalPolicy, {},
            /*skip_disk_unlink=*/true));
    }

    executor.Stop();

    EXPECT_GE(max_in_flight, 2);
    const auto m = executor.MetricsSnapshot();
    EXPECT_EQ(m.arena_cleaned_total, kRetiredBuckets);
    EXPECT_EQ(m.entries_removed_total, kRetiredBuckets);
    EXPECT_EQ(m.entries_skipped_superseded_total, 2u);
    EXPECT_EQ(m.arena_backlog, 0u);
    EXPECT_EQ(index.EntryCount(), 2u);
    const auto s0 = index.Lookup("shared-0", 201);
    const auto s1 = index.Lookup("shared-1", 201);
    ASSERT_TRUE(s0.has_value());
    ASSERT_TRUE(s1.has_value());
    EXPECT_EQ(s0->bucket_id, 100u);
    EXPECT_EQ(s1->bucket_id, 100u);
    EXPECT_EQ(slabs.ActiveSlabBytes(), survivor->Arena().SlabBytes());
    EXPECT_EQ(table.Size(), 1u);
}

#ifdef __linux__
namespace fs = std::filesystem;

constexpr auto kAllowedEnv = "MOONCAKE_DFS_ALLOWED_FS_TYPES";
constexpr auto kCluster = "test-w2";
constexpr auto kMarkerFile = ".mooncake_dfs_root_identity";
constexpr auto kMarkerBody = "mooncake-dfs-root-identity-v1\ntest-w2\n11-22\n";

TEST(LocalReclaimExecutorPosixTest,
     ServerMountUnlinkIdempotentOnEnoentAndGuardsMount) {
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

    const fs::path marker = root / kMarkerFile;
    std::ofstream(marker) << kMarkerBody;
    ServerMount mount(root.string(), kCluster);
    ASSERT_TRUE(mount.Start());

    const auto epoch_dir = root / EpochDirName(kLocalEpoch).value();
    ASSERT_TRUE(fs::create_directory(epoch_dir));
    const auto file1 = epoch_dir / BucketFileName(1).value();
    const auto file2 = epoch_dir / BucketFileName(2).value();
    std::ofstream(file1) << "bucket1";
    std::ofstream(file2) << "bucket2";

    // Normal unlink removes file; repeated unlink treats ENOENT idempotently.
    EXPECT_EQ(mount.UnlinkBucketFile({kLocalEpoch, 1}),
              BucketUnlinkResult::kUnlinked);
    EXPECT_FALSE(fs::exists(file1));
    EXPECT_EQ(mount.UnlinkBucketFile({kLocalEpoch, 1}),
              BucketUnlinkResult::kAlreadyMissing);

    // Tampered root identity blocks unlink and preserves file2.
    std::ofstream(marker) << "mooncake-dfs-root-identity-v1\ntest-w2\n99-99\n";
    EXPECT_EQ(mount.UnlinkBucketFile({kLocalEpoch, 2}),
              BucketUnlinkResult::kMountUnhealthy);
    EXPECT_TRUE(fs::exists(file2));

    // Restore identity -> unlink succeeds.
    std::ofstream(marker) << kMarkerBody;
    EXPECT_EQ(mount.UnlinkBucketFile({kLocalEpoch, 2}),
              BucketUnlinkResult::kUnlinked);
    EXPECT_FALSE(fs::exists(file2));

    mount.Stop();
}
#endif

}  // namespace
}  // namespace mooncake::moonindex
