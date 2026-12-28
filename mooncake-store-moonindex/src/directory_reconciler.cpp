#include "moonindex/directory_reconciler.h"

#include <algorithm>
#include <system_error>
#include <utility>

#include <glog/logging.h>

namespace mooncake::moonindex {

DirectoryReconciler::DirectoryReconciler(const ServerConfig& config,
                                         const ServerEpoch& local_epoch,
                                         Hooks hooks)
    : config_(config), local_epoch_(local_epoch), hooks_(std::move(hooks)) {
    const auto formatted = FormatServerEpoch(local_epoch_);
    if (formatted.has_value()) {
        local_epoch_str_ = *formatted;
    }
    valid_init_ = config_.Validate() && !local_epoch_str_.empty();
}

DirectoryReconciler::~DirectoryReconciler() { Stop(); }

uint64_t DirectoryReconciler::OnlineCircuitBreakerThreshold(
    uint64_t online_bucket_count) {
    const uint64_t five_pct = (online_bucket_count * 5 + 99) / 100;
    return std::max<uint64_t>(50, five_pct);
}

bool DirectoryReconciler::IsStillLeader(uint64_t expected_term) const {
    if (expected_term == 0 || !hooks_.is_leader || !hooks_.leader_term) {
        return false;
    }
    return hooks_.is_leader() && hooks_.leader_term() == expected_term;
}

DirectoryReconciler::Clock::time_point DirectoryReconciler::NowMono() const {
    return hooks_.now_mono ? hooks_.now_mono() : Clock::now();
}

void DirectoryReconciler::ResetOfflineTimers() {
    std::lock_guard<std::mutex> lock(state_mutex_);
    offline_first_seen_.clear();
    orphan_first_seen_.clear();
}

ErrorCode DirectoryReconciler::Start() {
    std::lock_guard<std::mutex> lock(lifecycle_mutex_);
    if (!valid_init_) {
        return ErrorCode::INVALID_PARAMS;
    }
    if (started_) {
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }
    stopping_ = false;
    try {
        worker_ = std::thread(&DirectoryReconciler::BackgroundLoop, this);
    } catch (const std::system_error& e) {
        LOG(ERROR) << "Failed to start DirectoryReconciler thread: "
                   << e.what();
        return ErrorCode::INTERNAL_ERROR;
    }
    started_ = true;
    return ErrorCode::OK;
}

void DirectoryReconciler::Stop() {
    std::thread to_join;
    {
        std::lock_guard<std::mutex> lock(lifecycle_mutex_);
        if (!started_) {
            return;
        }
        stopping_ = true;
        to_join = std::move(worker_);
        started_ = false;
    }
    wake_cv_.notify_all();
    if (to_join.joinable()) {
        to_join.join();
    }
}

bool DirectoryReconciler::RunOfflineSweepOnce() {
    if (!valid_init_ || !hooks_.is_leader || !hooks_.leader_term ||
        !hooks_.verify_mount_and_root || !hooks_.scan_top_level_epochs ||
        !hooks_.scan_epoch_bucket_files || !hooks_.unlink_bucket_file ||
        !hooks_.remove_offline_epoch_dir || !hooks_.list_online_epochs ||
        !hooks_.check_epoch_exists) {
        return false;
    }

    const uint64_t term = hooks_.leader_term();
    if (!IsStillLeader(term)) {
        return false;
    }
    offline_scans_total_.fetch_add(1, std::memory_order_relaxed);

    if (!hooks_.verify_mount_and_root()) {
        offline_aborts_mount_total_.fetch_add(1, std::memory_order_relaxed);
        LOG(ERROR) << "P0: Layer 1 offline epoch sweep aborted: DFS mount or "
                      "root identity check failed, leader_epoch="
                   << local_epoch_str_;
        return false;
    }

    // Step 1: scan top-level canonical epoch_* dirs BEFORE reading etcd.
    std::vector<ServerEpoch> disk_epochs;
    if (!hooks_.scan_top_level_epochs(disk_epochs)) {
        offline_aborts_mount_total_.fetch_add(1, std::memory_order_relaxed);
        LOG(ERROR) << "P0: Layer 1 top-level epoch scan failed";
        return false;
    }

    // Step 2: linearizable etcd epochs/ prefix read with strong trust check.
    std::unordered_set<ServerEpoch> live_epochs;
    if (!hooks_.list_online_epochs(live_epochs) || live_epochs.empty() ||
        !live_epochs.contains(local_epoch_)) {
        offline_aborts_untrusted_etcd_total_.fetch_add(
            1, std::memory_order_relaxed);
        LOG(ERROR) << "P0: Layer 1 offline sweep aborted: untrusted etcd "
                      "epochs/ read (empty or missing leader self UUID="
                   << local_epoch_str_ << ")";
        return false;
    }

    const auto now = NowMono();
    const auto grace =
        std::chrono::milliseconds(config_.offline_epoch_grace_period_ms);

    std::vector<ServerEpoch> ready_offline;
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        // Prune epochs that are live or no longer present on disk.
        std::unordered_set<ServerEpoch> disk_set(disk_epochs.begin(),
                                                 disk_epochs.end());
        for (auto it = offline_first_seen_.begin();
             it != offline_first_seen_.end();) {
            if (live_epochs.contains(it->first) ||
                !disk_set.contains(it->first)) {
                it = offline_first_seen_.erase(it);
            } else {
                ++it;
            }
        }

        for (const auto& ep : disk_epochs) {
            if (live_epochs.contains(ep)) {
                continue;
            }
            auto [it, inserted] = offline_first_seen_.emplace(ep, now);
            if (!inserted && now >= it->second && now - it->second >= grace) {
                ready_offline.push_back(ep);
            }
        }
    }

    // Step 3: rate-limited deletion without 5% circuit breaker (G6).
    uint32_t files_deleted_this_sweep = 0;
    const uint32_t max_files =
        std::max<uint32_t>(1, hooks_.offline_max_files_per_sweep);

    for (const auto& ep : ready_offline) {
        if (!IsStillLeader(term) || !hooks_.verify_mount_and_root()) {
            return false;
        }
        bool still_online = true;
        if (!hooks_.check_epoch_exists(ep, still_online) || still_online) {
            if (still_online) {
                std::lock_guard<std::mutex> lock(state_mutex_);
                offline_first_seen_.erase(ep);
            }
            continue;
        }

        std::vector<uint32_t> bucket_ids;
        if (!hooks_.scan_epoch_bucket_files(ep, bucket_ids)) {
            continue;
        }

        bool all_removed = true;
        for (uint32_t bucket_id : bucket_ids) {
            if (files_deleted_this_sweep >= max_files) {
                all_removed = false;
                break;
            }
            if (!IsStillLeader(term) || !hooks_.verify_mount_and_root()) {
                return false;
            }
            const auto res =
                hooks_.unlink_bucket_file(BucketKey{ep, bucket_id});
            if (res == BucketUnlinkResult::kUnlinked) {
                ++files_deleted_this_sweep;
                offline_files_unlinked_total_.fetch_add(
                    1, std::memory_order_relaxed);
            } else {
                all_removed = false;
                if (res == BucketUnlinkResult::kMountUnhealthy) {
                    offline_aborts_mount_total_.fetch_add(
                        1, std::memory_order_relaxed);
                    return false;
                }
            }
        }

        if (all_removed && IsStillLeader(term) &&
            hooks_.verify_mount_and_root()) {
            if (hooks_.remove_offline_epoch_dir(ep)) {
                offline_epochs_cleaned_total_.fetch_add(
                    1, std::memory_order_relaxed);
                std::lock_guard<std::mutex> lock(state_mutex_);
                offline_first_seen_.erase(ep);
            }
        }

        if (files_deleted_this_sweep >= max_files) {
            break;
        }
    }
    return true;
}

bool DirectoryReconciler::RunOnlineReconcileOnce() {
    if (!valid_init_ || !hooks_.is_leader || !hooks_.leader_term ||
        !hooks_.verify_mount_and_root || !hooks_.scan_epoch_bucket_files ||
        !hooks_.probe_bucket_file || !hooks_.unlink_bucket_file ||
        !hooks_.fetch_online_inventories || !hooks_.retire_missing_bucket) {
        return false;
    }

    const uint64_t term = hooks_.leader_term();
    if (!IsStillLeader(term)) {
        return false;
    }
    online_scans_total_.fetch_add(1, std::memory_order_relaxed);

    if (!hooks_.verify_mount_and_root()) {
        online_aborts_mount_total_.fetch_add(1, std::memory_order_relaxed);
        LOG(ERROR) << "P0: Layer 2 online reconcile aborted: DFS mount or root "
                      "identity check failed";
        return false;
    }

    std::vector<OnlineOwnerBucketInventory> inventories;
    if (!hooks_.fetch_online_inventories(inventories)) {
        return false;
    }

    uint64_t total_online_buckets = 0;
    std::vector<BucketKey> orphans;
    std::vector<BucketKey> missing;

    for (const auto& inv : inventories) {
        if (!IsStillLeader(term) || !hooks_.verify_mount_and_root()) {
            online_aborts_mount_total_.fetch_add(1, std::memory_order_relaxed);
            return false;
        }
        std::vector<uint32_t> disk_ids;
        if (!hooks_.scan_epoch_bucket_files(inv.server_epoch, disk_ids)) {
            continue;
        }
        const std::unordered_set<uint32_t> disk_set(disk_ids.begin(),
                                                    disk_ids.end());
        total_online_buckets += inv.active_or_sealed.size();

        // 100% exclude PRECREATED and RETIRING/CLEANING buckets (G7).
        for (uint32_t id : disk_ids) {
            if (inv.active_or_sealed.contains(id) ||
                inv.precreated.contains(id) || inv.reclaiming.contains(id)) {
                continue;
            }
            orphans.push_back(BucketKey{inv.server_epoch, id});
        }
        for (uint32_t id : inv.active_or_sealed) {
            if (!disk_set.contains(id)) {
                missing.push_back(BucketKey{inv.server_epoch, id});
            }
        }
    }

    online_diff_orphans_total_.fetch_add(orphans.size(),
                                         std::memory_order_relaxed);
    online_diff_missing_total_.fetch_add(missing.size(),
                                         std::memory_order_relaxed);

    const uint64_t total_diff = orphans.size() + missing.size();
    const uint64_t breaker =
        OnlineCircuitBreakerThreshold(total_online_buckets);
    if (total_diff > breaker) {
        online_circuit_breaker_tripped_total_.fetch_add(
            1, std::memory_order_relaxed);
        LOG(ERROR) << "P0: Layer 2 online reconcile circuit breaker tripped: "
                      "orphans="
                   << orphans.size() << " missing=" << missing.size()
                   << " threshold=" << breaker
                   << " online_buckets=" << total_online_buckets
                   << " (alert-only, zero deletions)";
        return false;
    }

    const auto now = NowMono();
    const auto cooldown =
        std::chrono::milliseconds(config_.online_reconcile_orphan_cooldown_ms);
    const uint32_t max_actions = config_.online_reconcile_max_actions_per_round;
    uint32_t actions_taken = 0;

    std::vector<BucketKey> mature_orphans;
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        std::map<BucketKey, bool> current_orphans;
        for (const auto& k : orphans) {
            current_orphans.emplace(k, true);
            auto [it, inserted] = orphan_first_seen_.emplace(k, now);
            if (!inserted && now >= it->second &&
                now - it->second >= cooldown) {
                mature_orphans.push_back(k);
            }
        }
        for (auto it = orphan_first_seen_.begin();
             it != orphan_first_seen_.end();) {
            if (current_orphans.find(it->first) == current_orphans.end()) {
                it = orphan_first_seen_.erase(it);
            } else {
                ++it;
            }
        }
    }

    for (const auto& key : mature_orphans) {
        if (actions_taken >= max_actions || !IsStillLeader(term) ||
            !hooks_.verify_mount_and_root()) {
            break;
        }
        if (hooks_.unlink_bucket_file(key) == BucketUnlinkResult::kUnlinked) {
            ++actions_taken;
            online_orphans_unlinked_total_.fetch_add(1,
                                                     std::memory_order_relaxed);
            std::lock_guard<std::mutex> lock(state_mutex_);
            orphan_first_seen_.erase(key);
        }
    }

    for (const auto& key : missing) {
        if (actions_taken >= max_actions || !IsStillLeader(term) ||
            !hooks_.verify_mount_and_root()) {
            break;
        }
        // Double-check ENOENT on healthy verified mount before retiring.
        if (hooks_.probe_bucket_file(key) != BucketFileProbeStatus::kMissing) {
            continue;
        }
        if (hooks_.retire_missing_bucket(key.server_epoch, key.bucket_id)) {
            ++actions_taken;
            online_missing_retired_total_.fetch_add(1,
                                                    std::memory_order_relaxed);
        }
    }
    return true;
}

void DirectoryReconciler::BackgroundLoop() {
    const auto offline_period =
        std::chrono::milliseconds(config_.eviction_check_interval_ms);
    const auto online_period =
        std::chrono::milliseconds(config_.online_reconcile_interval_ms);

    auto next_offline = NowMono() + offline_period;
    auto next_online = NowMono() + online_period;

    std::unique_lock<std::mutex> lock(lifecycle_mutex_);
    while (!stopping_) {
        const auto now = NowMono();
        const bool do_offline = now >= next_offline;
        const bool do_online = now >= next_online;
        lock.unlock();

        if (do_offline) {
            RunOfflineSweepOnce();
            next_offline = NowMono() + offline_period;
        }
        if (do_online) {
            RunOnlineReconcileOnce();
            next_online = NowMono() + online_period;
        }

        const auto next_wake = std::min(next_offline, next_online);
        lock.lock();
        if (stopping_) {
            break;
        }
        wake_cv_.wait_until(lock, next_wake, [&] { return stopping_; });
    }
}

DirectoryReconcilerMetrics DirectoryReconciler::MetricsSnapshot() const {
    return DirectoryReconcilerMetrics{
        .offline_scans_total =
            offline_scans_total_.load(std::memory_order_relaxed),
        .offline_aborts_mount_total =
            offline_aborts_mount_total_.load(std::memory_order_relaxed),
        .offline_aborts_untrusted_etcd_total =
            offline_aborts_untrusted_etcd_total_.load(
                std::memory_order_relaxed),
        .offline_epochs_cleaned_total =
            offline_epochs_cleaned_total_.load(std::memory_order_relaxed),
        .offline_files_unlinked_total =
            offline_files_unlinked_total_.load(std::memory_order_relaxed),
        .online_scans_total =
            online_scans_total_.load(std::memory_order_relaxed),
        .online_aborts_mount_total =
            online_aborts_mount_total_.load(std::memory_order_relaxed),
        .online_diff_orphans_total =
            online_diff_orphans_total_.load(std::memory_order_relaxed),
        .online_diff_missing_total =
            online_diff_missing_total_.load(std::memory_order_relaxed),
        .online_circuit_breaker_tripped_total =
            online_circuit_breaker_tripped_total_.load(
                std::memory_order_relaxed),
        .online_orphans_unlinked_total =
            online_orphans_unlinked_total_.load(std::memory_order_relaxed),
        .online_missing_retired_total =
            online_missing_retired_total_.load(std::memory_order_relaxed),
    };
}

}  // namespace mooncake::moonindex
