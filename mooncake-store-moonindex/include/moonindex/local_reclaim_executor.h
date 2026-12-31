#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <queue>
#include <string>
#include <thread>
#include <unordered_set>
#include <vector>

#include "moonindex/bucket_file.h"
#include "moonindex/config.h"
#include "moonindex/error_code.h"
#include "moonindex/local_bucket_table.h"
#include "moonindex/object_index.h"
#include "moonindex/types.h"

namespace mooncake::moonindex {

enum class ReclaimTrigger : uint8_t {
    kLowUtilization = 0,
    kGlobalPolicy = 1,
    kLocalSelfEvict = 2,
    kMissingBucket = 3,
    kOnlineReconcile = 4,
};

enum class ReclaimEventStage : uint8_t {
    kRetired = 0,
    kArenaCleaned = 1,
    kDiskUnlinked = 2,
    kUnlinkFailed = 3,
    kBucketRemoved = 4,
    kAlreadyMissing = 5,
};

// Captured at selection, kept by value until both cleanup paths finish.
// Local self-protection and missing-file hints have no global round.
struct GcRoundContext {
    uint64_t leader_term = 0;
    uint64_t round_id = 0;
    uint64_t report_seq = 0;
};

struct ReclaimEvent {
    uint32_t bucket_id = 0;
    ReclaimTrigger trigger = ReclaimTrigger::kGlobalPolicy;
    GcRoundContext round{};
    ReclaimEventStage stage = ReclaimEventStage::kRetired;
    uint64_t removed_entries = 0;
    uint64_t skipped_superseded = 0;
    uint64_t slab_reclaimed_bytes = 0;
};

struct LocalReclaimMetrics {
    uint64_t retired_total = 0;
    uint64_t retired_low_util_total = 0;
    uint64_t retired_global_policy_total = 0;
    uint64_t retired_self_evict_total = 0;
    uint64_t retired_missing_bucket_total = 0;
    uint64_t retired_online_reconcile_total = 0;
    uint64_t arena_cleaned_total = 0;
    uint64_t entries_removed_total = 0;
    uint64_t entries_skipped_superseded_total = 0;
    uint64_t slab_reclaimed_bytes_total = 0;
    uint64_t disk_unlinked_total = 0;
    uint64_t already_missing_total = 0;
    uint64_t unlink_failures_mount_total = 0;
    uint64_t unlink_failures_io_total = 0;
    uint64_t buckets_removed_total = 0;
    uint64_t arena_backlog = 0;
    uint64_t disk_pending_backlog = 0;
    uint64_t cleaning_backlog = 0;
};

// Dual-path local reclaim executor shared by GC policy, local memory self-
// protection, missing-bucket verification, and online reconciliation.
//
// After a bucket transitions irreversibly to RETIRING and drains in-flight
// foreground admissions:
// - Path A asynchronously scans BucketArena without holding any bucket lock,
//   erases only matching slot pointers in ObjectIndex, and releases all slabs.
// - Path B waits gc_retire_grace_period_ms (30s) on the local monotonic clock,
//   unlinks the bucket file with bounded concurrency, and retries non-ENOENT
//   errors in CLEANING state with 5s..300s exponential backoff.
// - The bucket record is removed from LocalBucketTable only after both Path A
//   and Path B complete.
class LocalReclaimExecutor {
   public:
    using Clock = std::chrono::steady_clock;

    struct Hooks {
        // Optional nonblocking local 12s lease check; defaults to valid.
        std::function<bool()> lease_valid = {};
        // Required for normal unlink (Path B): verifies mount/root and unlinks.
        std::function<BucketUnlinkResult(const BucketKey&)> unlink_bucket_file =
            {};
        // Only retired ACTIVE buckets may have a Lane reference.
        std::function<void(uint32_t bucket_id)> on_bucket_retired = {};
        // Optional structured event sink for observability (W6).
        std::function<void(const ReclaimEvent&)> on_event = {};
        // Optional monotonic clock for deterministic tests.
        std::function<Clock::time_point()> now_mono = {};
    };

    LocalReclaimExecutor(const ServerConfig& config,
                         const ServerEpoch& local_epoch,
                         LocalBucketTable& bucket_table,
                         ObjectIndex& object_index, Hooks hooks);
    ~LocalReclaimExecutor();

    LocalReclaimExecutor(const LocalReclaimExecutor&) = delete;
    LocalReclaimExecutor& operator=(const LocalReclaimExecutor&) = delete;

    ErrorCode Start();
    void Stop();

    // Transitions a bucket to RETIRING via LocalBucketTable::TryRetire and, if
    // retired, schedules Path A and Path B reclaim.
    RetireResult RetireAndReclaim(uint32_t bucket_id,
                                  const RetireRequest& request,
                                  ReclaimTrigger trigger,
                                  GcRoundContext gc = {},
                                  bool skip_disk_unlink = false);

    // Schedules Path A and Path B reclaim for a bucket already transitioned to
    // RETIRING (e.g., from MissingBucketVerifier). Idempotent per bucket_id.
    bool SubmitAlreadyRetired(uint32_t bucket_id, Clock::time_point retired_at,
                              ReclaimTrigger trigger, GcRoundContext gc = {},
                              bool skip_disk_unlink = false);

    // Wakes the Path B delay workers after advancing an injected fake clock.
    void NotifyClockChanged();

    LocalReclaimMetrics MetricsSnapshot() const;

   private:
    struct ArenaTask {
        std::shared_ptr<LocalBucket> bucket;
        ReclaimTrigger trigger = ReclaimTrigger::kGlobalPolicy;
        GcRoundContext round{};
    };

    struct DiskTask {
        Clock::time_point due_at{};
        uint32_t bucket_id = 0;
        uint32_t retry_delay_ms = 0;
        ReclaimTrigger trigger = ReclaimTrigger::kGlobalPolicy;
        GcRoundContext round{};
        bool in_cleaning = false;
    };

    struct DiskTaskGreater {
        bool operator()(const DiskTask& a, const DiskTask& b) const {
            return a.due_at > b.due_at;
        }
    };

    bool LeaseValid() const;
    Clock::time_point NowMono() const;
    void RecordTrigger(ReclaimTrigger trigger);
    void EmitEvent(const ReclaimEvent& event);
    void FinishBucketRemoval(const LocalBucket& bucket, ReclaimTrigger trigger,
                             GcRoundContext round);
    void ArenaWorkerLoop();
    void DiskWorkerLoop();

    const ServerConfig config_;
    const ServerEpoch local_epoch_;
    std::string local_epoch_str_;
    bool valid_init_ = false;
    LocalBucketTable& bucket_table_;
    ObjectIndex& object_index_;
    Hooks hooks_;

    mutable std::mutex lifecycle_mutex_;
    bool started_ = false;
    bool stopping_ = false;

    std::mutex submit_mutex_;
    std::unordered_set<uint32_t> submitted_buckets_;

    std::mutex arena_mutex_;
    std::condition_variable arena_cv_;
    std::deque<ArenaTask> arena_queue_;
    std::vector<std::thread> arena_workers_;

    std::mutex disk_mutex_;
    std::condition_variable disk_cv_;
    std::priority_queue<DiskTask, std::vector<DiskTask>, DiskTaskGreater>
        delay_heap_;
    std::vector<std::thread> disk_workers_;

    std::atomic<uint64_t> retired_total_{0};
    std::atomic<uint64_t> retired_low_util_total_{0};
    std::atomic<uint64_t> retired_global_policy_total_{0};
    std::atomic<uint64_t> retired_self_evict_total_{0};
    std::atomic<uint64_t> retired_missing_bucket_total_{0};
    std::atomic<uint64_t> retired_online_reconcile_total_{0};
    std::atomic<uint64_t> arena_cleaned_total_{0};
    std::atomic<uint64_t> entries_removed_total_{0};
    std::atomic<uint64_t> entries_skipped_superseded_total_{0};
    std::atomic<uint64_t> slab_reclaimed_bytes_total_{0};
    std::atomic<uint64_t> disk_unlinked_total_{0};
    std::atomic<uint64_t> already_missing_total_{0};
    std::atomic<uint64_t> unlink_failures_mount_total_{0};
    std::atomic<uint64_t> unlink_failures_io_total_{0};
    std::atomic<uint64_t> buckets_removed_total_{0};
    std::atomic<uint64_t> arena_backlog_{0};
    std::atomic<uint64_t> disk_pending_backlog_{0};
    std::atomic<uint64_t> cleaning_backlog_{0};
};

}  // namespace mooncake::moonindex
