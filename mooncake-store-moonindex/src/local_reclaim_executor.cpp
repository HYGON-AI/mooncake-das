#include "moonindex/local_reclaim_executor.h"

#include <algorithm>
#include <system_error>
#include <utility>

#include <glog/logging.h>

namespace mooncake::moonindex {

LocalReclaimExecutor::LocalReclaimExecutor(const ServerConfig& config,
                                           const ServerEpoch& local_epoch,
                                           LocalBucketTable& bucket_table,
                                           ObjectIndex& object_index,
                                           Hooks hooks)
    : config_(config),
      local_epoch_(local_epoch),
      bucket_table_(bucket_table),
      object_index_(object_index),
      hooks_(std::move(hooks)) {
    const auto formatted = FormatServerEpoch(local_epoch_);
    if (formatted.has_value()) {
        local_epoch_str_ = *formatted;
    }
    valid_init_ = config_.Validate() && !local_epoch_str_.empty() &&
                  static_cast<bool>(hooks_.unlink_bucket_file);
}

LocalReclaimExecutor::~LocalReclaimExecutor() { Stop(); }

bool LocalReclaimExecutor::LeaseValid() const {
    return !hooks_.lease_valid || hooks_.lease_valid();
}

LocalReclaimExecutor::Clock::time_point LocalReclaimExecutor::NowMono() const {
    return hooks_.now_mono ? hooks_.now_mono() : Clock::now();
}

void LocalReclaimExecutor::RecordTrigger(ReclaimTrigger trigger) {
    retired_total_.fetch_add(1, std::memory_order_relaxed);
    switch (trigger) {
        case ReclaimTrigger::kLowUtilization:
            retired_low_util_total_.fetch_add(1, std::memory_order_relaxed);
            break;
        case ReclaimTrigger::kGlobalPolicy:
            retired_global_policy_total_.fetch_add(1,
                                                   std::memory_order_relaxed);
            break;
        case ReclaimTrigger::kLocalSelfEvict:
            retired_self_evict_total_.fetch_add(1, std::memory_order_relaxed);
            break;
        case ReclaimTrigger::kMissingBucket:
            retired_missing_bucket_total_.fetch_add(1,
                                                    std::memory_order_relaxed);
            break;
        case ReclaimTrigger::kOnlineReconcile:
            retired_online_reconcile_total_.fetch_add(
                1, std::memory_order_relaxed);
            break;
    }
}

void LocalReclaimExecutor::EmitEvent(const ReclaimEvent& event) {
    if (hooks_.on_event) {
        hooks_.on_event(event);
    }
}

void LocalReclaimExecutor::FinishBucketRemoval(const LocalBucket& bucket,
                                               ReclaimTrigger trigger,
                                               GcRoundContext round) {
    const auto bucket_id = bucket.BucketId();
    if (bucket_table_.Remove(bucket_id)) {
        if (auto* m = object_index_.Metrics()) {
            constexpr auto order = std::memory_order_relaxed;
            m->released_bytes.fetch_add(bucket.AppendTail(), order);
            m->released_payload_bytes.fetch_add(bucket.ValidBytes(), order);
        }
        buckets_removed_total_.fetch_add(1, std::memory_order_relaxed);
        EmitEvent(ReclaimEvent{
            .bucket_id = bucket_id,
            .trigger = trigger,
            .round = round,
            .stage = ReclaimEventStage::kBucketRemoved,
        });
    }
    std::lock_guard<std::mutex> lock(submit_mutex_);
    submitted_buckets_.erase(bucket_id);
}

ErrorCode LocalReclaimExecutor::Start() {
    std::lock_guard<std::mutex> lock(lifecycle_mutex_);
    if (!valid_init_) {
        return ErrorCode::INVALID_PARAMS;
    }
    if (started_) {
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }
    stopping_ = false;
    try {
        arena_workers_.reserve(config_.arena_reclaim_concurrency);
        for (uint32_t i = 0; i < config_.arena_reclaim_concurrency; ++i) {
            arena_workers_.emplace_back(&LocalReclaimExecutor::ArenaWorkerLoop,
                                        this);
        }
        disk_workers_.reserve(config_.worker_reclaim_concurrency);
        for (uint32_t i = 0; i < config_.worker_reclaim_concurrency; ++i) {
            disk_workers_.emplace_back(&LocalReclaimExecutor::DiskWorkerLoop,
                                       this);
        }
    } catch (const std::exception& e) {
        LOG(ERROR) << "Failed to start LocalReclaimExecutor threads: "
                   << e.what();
        {
            std::scoped_lock workers(arena_mutex_, disk_mutex_);
            stopping_ = true;
        }
        arena_cv_.notify_all();
        disk_cv_.notify_all();
        for (auto& w : arena_workers_) {
            if (w.joinable()) {
                w.join();
            }
        }
        arena_workers_.clear();
        for (auto& w : disk_workers_) {
            if (w.joinable()) {
                w.join();
            }
        }
        disk_workers_.clear();
        return ErrorCode::INTERNAL_ERROR;
    }
    started_ = true;
    return ErrorCode::OK;
}

void LocalReclaimExecutor::Stop() {
    std::vector<std::thread> arena_to_join;
    std::vector<std::thread> disk_to_join;
    {
        std::lock_guard<std::mutex> lock(lifecycle_mutex_);
        if (!started_) {
            return;
        }
        {
            std::lock_guard<std::mutex> a_lock(arena_mutex_);
            std::lock_guard<std::mutex> d_lock(disk_mutex_);
            stopping_ = true;
        }
        arena_to_join.swap(arena_workers_);
        disk_to_join.swap(disk_workers_);
        started_ = false;
    }
    arena_cv_.notify_all();
    disk_cv_.notify_all();
    for (auto& w : arena_to_join) {
        if (w.joinable()) {
            w.join();
        }
    }
    for (auto& w : disk_to_join) {
        if (w.joinable()) {
            w.join();
        }
    }
}

RetireResult LocalReclaimExecutor::RetireAndReclaim(
    uint32_t bucket_id, const RetireRequest& request, ReclaimTrigger trigger,
    GcRoundContext round, bool skip_disk_unlink) {
    if (!valid_init_ || !LeaseValid()) {
        return RetireResult::kNotEligible;
    }
    Clock::time_point retired_at{};
    const RetireResult rr =
        bucket_table_.TryRetire(bucket_id, request, &retired_at);
    if (rr == RetireResult::kRetired) {
        const auto effective_retired_at =
            hooks_.now_mono ? NowMono() : retired_at;
        SubmitAlreadyRetired(bucket_id, effective_retired_at, trigger, round,
                             skip_disk_unlink);
    }
    return rr;
}

bool LocalReclaimExecutor::SubmitAlreadyRetired(uint32_t bucket_id,
                                                Clock::time_point retired_at,
                                                ReclaimTrigger trigger,
                                                GcRoundContext round,
                                                bool skip_disk_unlink) {
    if (!valid_init_ || !IsValidBucketId(bucket_id)) {
        return false;
    }
    auto bucket = bucket_table_.Find(bucket_id);
    if (!bucket) {
        return false;
    }
    const LocalBucketState state = bucket->State();
    if (state != LocalBucketState::RETIRING &&
        state != LocalBucketState::CLEANING) {
        return false;
    }
    auto rollback_submitted = [&] {
        std::lock_guard<std::mutex> lock(submit_mutex_);
        submitted_buckets_.erase(bucket_id);
    };
    {
        std::lock_guard<std::mutex> lock(submit_mutex_);
        if (!submitted_buckets_.insert(bucket_id).second) {
            return false;
        }
    }

    // Reject late submissions once Stop() has closed the cleanup queue.
    bool is_stopping = false;
    {
        std::lock_guard<std::mutex> lock(arena_mutex_);
        is_stopping = stopping_;
    }
    if (is_stopping) {
        rollback_submitted();
        return false;
    }

    RecordTrigger(trigger);
    EmitEvent(ReclaimEvent{
        .bucket_id = bucket_id,
        .trigger = trigger,
        .round = round,
        .stage = ReclaimEventStage::kRetired,
    });
    if (hooks_.on_bucket_retired && bucket->RetiredFromActive()) {
        hooks_.on_bucket_retired(bucket_id);
    }

    // Path A: enqueue shared_ptr<LocalBucket> so the background worker cleans
    // ObjectIndex, releases slabs, and marks arena_cleaned off the caller loop.
    bool enqueued = false;
    {
        std::lock_guard<std::mutex> lock(arena_mutex_);
        if (!stopping_) {
            arena_queue_.push_back(ArenaTask{bucket, trigger, round});
            arena_backlog_.store(arena_queue_.size(),
                                 std::memory_order_relaxed);
            enqueued = true;
        }
    }
    if (!enqueued) {
        rollback_submitted();
        return false;
    }
    arena_cv_.notify_one();

    // Path B: either mark disk already unlinked (confirmed ENOENT) or enqueue
    // 30s delayed unlink on the local monotonic clock.
    if (skip_disk_unlink) {
        ++already_missing_total_;
        EmitEvent(ReclaimEvent{
            .bucket_id = bucket_id,
            .trigger = trigger,
            .round = round,
            .stage = ReclaimEventStage::kAlreadyMissing,
        });
        if (bucket->MarkDiskUnlinked()) {
            FinishBucketRemoval(*bucket, trigger, round);
        }
        return true;
    }

    {
        const auto due_at =
            retired_at +
            std::chrono::milliseconds(config_.gc_retire_grace_period_ms);
        std::lock_guard<std::mutex> lock(disk_mutex_);
        if (!stopping_) {
            delay_heap_.push(DiskTask{
                .due_at = due_at,
                .bucket_id = bucket_id,
                .retry_delay_ms = config_.Current().cleaning_retry_min_ms,
                .trigger = trigger,
                .round = round,
                .in_cleaning = false,
            });
            ++disk_pending_backlog_;
        }
    }
    disk_cv_.notify_all();
    return true;
}

void LocalReclaimExecutor::NotifyClockChanged() {
    {
        std::lock_guard<std::mutex> lock(disk_mutex_);
    }
    disk_cv_.notify_all();
}

void LocalReclaimExecutor::ArenaWorkerLoop() {
    for (;;) {
        ArenaTask task;
        {
            std::unique_lock<std::mutex> lock(arena_mutex_);
            arena_cv_.wait(lock,
                           [&] { return stopping_ || !arena_queue_.empty(); });
            if (stopping_ && arena_queue_.empty()) {
                return;
            }
            task = std::move(arena_queue_.front());
            arena_queue_.pop_front();
            arena_backlog_.store(arena_queue_.size(),
                                 std::memory_order_relaxed);
        }

        if (!task.bucket) {
            continue;
        }
        const uint32_t bucket_id = task.bucket->BucketId();
        const BucketCleanupStats stats =
            object_index_.CleanupRetiredBucket(*task.bucket);
        if (!stats.valid_state) {
            continue;
        }
        if (stats.scanned != stats.removed + stats.skipped_superseded) {
            LOG(ERROR) << "CleanupRetiredBucket accounting mismatch, "
                          "bucket_id="
                       << bucket_id << " scanned=" << stats.scanned
                       << " removed=" << stats.removed
                       << " skipped=" << stats.skipped_superseded;
        }
        const uint64_t freed_bytes = task.bucket->Arena().ReleaseAll();
        arena_cleaned_total_.fetch_add(1, std::memory_order_relaxed);
        entries_removed_total_.fetch_add(stats.removed,
                                         std::memory_order_relaxed);
        entries_skipped_superseded_total_.fetch_add(stats.skipped_superseded,
                                                    std::memory_order_relaxed);
        slab_reclaimed_bytes_total_.fetch_add(freed_bytes,
                                              std::memory_order_relaxed);
        EmitEvent(ReclaimEvent{
            .bucket_id = bucket_id,
            .trigger = task.trigger,
            .round = task.round,
            .stage = ReclaimEventStage::kArenaCleaned,
            .removed_entries = stats.removed,
            .skipped_superseded = stats.skipped_superseded,
            .slab_reclaimed_bytes = freed_bytes,
        });
        if (task.bucket->MarkArenaCleaned()) {
            FinishBucketRemoval(*task.bucket, task.trigger, task.round);
        }
    }
}

void LocalReclaimExecutor::DiskWorkerLoop() {
    for (;;) {
        DiskTask task;
        {
            std::unique_lock<std::mutex> lock(disk_mutex_);
            for (;;) {
                if (stopping_) {
                    return;
                }
                if (delay_heap_.empty()) {
                    disk_cv_.wait(lock);
                    continue;
                }
                const auto now = NowMono();
                const auto due = delay_heap_.top().due_at;
                if (now >= due) {
                    task = delay_heap_.top();
                    delay_heap_.pop();
                    if (!task.in_cleaning) --disk_pending_backlog_;
                    break;
                }
                if (hooks_.now_mono) {
                    disk_cv_.wait(lock);
                } else {
                    disk_cv_.wait_until(lock, due);
                }
            }
        }

        auto bucket = bucket_table_.Find(task.bucket_id);
        if (!bucket) {
            if (task.in_cleaning) {
                cleaning_backlog_.fetch_sub(1, std::memory_order_relaxed);
            }
            std::lock_guard<std::mutex> lock(submit_mutex_);
            submitted_buckets_.erase(task.bucket_id);
            continue;
        }

        if (!LeaseValid()) {
            // Stop unlinking on lost lease; GC Leader's 30s offline epoch
            // sweep will reclaim the entire epoch directory safely.
            if (task.in_cleaning) {
                cleaning_backlog_.fetch_sub(1, std::memory_order_relaxed);
            }
            continue;
        }

        const BucketUnlinkResult res =
            hooks_.unlink_bucket_file(BucketKey{local_epoch_, task.bucket_id});
        const bool absent = res == BucketUnlinkResult::kAlreadyMissing;
        if (absent || res == BucketUnlinkResult::kUnlinked) {
            if (task.in_cleaning) {
                cleaning_backlog_.fetch_sub(1, std::memory_order_relaxed);
            }
            if (absent) {
                ++already_missing_total_;
            } else {
                ++disk_unlinked_total_;
            }
            EmitEvent(ReclaimEvent{
                .bucket_id = task.bucket_id,
                .trigger = task.trigger,
                .round = task.round,
                .stage = absent ? ReclaimEventStage::kAlreadyMissing
                                : ReclaimEventStage::kDiskUnlinked,
            });
            if (bucket->MarkDiskUnlinked()) {
                FinishBucketRemoval(*bucket, task.trigger, task.round);
            }
            continue;
        }

        if (!task.in_cleaning) {
            (void)bucket->MarkCleaning();
            task.in_cleaning = true;
            cleaning_backlog_.fetch_add(1, std::memory_order_relaxed);
        }

        const auto tuning = config_.Current();
        const auto delay_ms =
            std::clamp(task.retry_delay_ms, tuning.cleaning_retry_min_ms,
                       tuning.cleaning_retry_max_ms);
        const uint64_t doubled = uint64_t{delay_ms} * 2;
        task.retry_delay_ms = static_cast<uint32_t>(
            std::min<uint64_t>(doubled, tuning.cleaning_retry_max_ms));
        task.due_at = NowMono() + std::chrono::milliseconds(delay_ms);

        {
            std::lock_guard<std::mutex> lock(disk_mutex_);
            if (stopping_) {
                cleaning_backlog_.fetch_sub(1, std::memory_order_relaxed);
                return;
            }
            delay_heap_.push(task);
        }
        if (res == BucketUnlinkResult::kMountUnhealthy) {
            unlink_failures_mount_total_.fetch_add(1,
                                                   std::memory_order_relaxed);
        } else {
            unlink_failures_io_total_.fetch_add(1, std::memory_order_relaxed);
        }
        EmitEvent(ReclaimEvent{
            .bucket_id = task.bucket_id,
            .trigger = task.trigger,
            .round = task.round,
            .stage = ReclaimEventStage::kUnlinkFailed,
        });
        LOG(WARNING) << "Bucket unlink failed, scheduling CLEANING retry, "
                        "epoch="
                     << local_epoch_str_ << " bucket_id=" << task.bucket_id
                     << " retry_ms=" << delay_ms;
        disk_cv_.notify_all();
    }
}

LocalReclaimMetrics LocalReclaimExecutor::MetricsSnapshot() const {
    return LocalReclaimMetrics{
        .retired_total = retired_total_.load(std::memory_order_relaxed),
        .retired_low_util_total =
            retired_low_util_total_.load(std::memory_order_relaxed),
        .retired_global_policy_total =
            retired_global_policy_total_.load(std::memory_order_relaxed),
        .retired_self_evict_total =
            retired_self_evict_total_.load(std::memory_order_relaxed),
        .retired_missing_bucket_total =
            retired_missing_bucket_total_.load(std::memory_order_relaxed),
        .retired_online_reconcile_total =
            retired_online_reconcile_total_.load(std::memory_order_relaxed),
        .arena_cleaned_total =
            arena_cleaned_total_.load(std::memory_order_relaxed),
        .entries_removed_total =
            entries_removed_total_.load(std::memory_order_relaxed),
        .entries_skipped_superseded_total =
            entries_skipped_superseded_total_.load(std::memory_order_relaxed),
        .slab_reclaimed_bytes_total =
            slab_reclaimed_bytes_total_.load(std::memory_order_relaxed),
        .disk_unlinked_total =
            disk_unlinked_total_.load(std::memory_order_relaxed),
        .already_missing_total = already_missing_total_.load(),
        .unlink_failures_mount_total =
            unlink_failures_mount_total_.load(std::memory_order_relaxed),
        .unlink_failures_io_total =
            unlink_failures_io_total_.load(std::memory_order_relaxed),
        .buckets_removed_total =
            buckets_removed_total_.load(std::memory_order_relaxed),
        .arena_backlog = arena_backlog_.load(std::memory_order_relaxed),
        .disk_pending_backlog =
            disk_pending_backlog_.load(std::memory_order_relaxed),
        .cleaning_backlog = cleaning_backlog_.load(std::memory_order_relaxed),
    };
}

}  // namespace mooncake::moonindex
