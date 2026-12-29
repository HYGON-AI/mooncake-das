#include "moonindex/directory_reconciler.h"

#include <algorithm>
#include <system_error>
#include <unordered_set>
#include <utility>

#include <glog/logging.h>

namespace mooncake::moonindex {
namespace {
uint32_t DeleteWorkers(const ServerConfig& config) {
    return std::min(config.offline_delete_concurrency,
                    config.offline_deletes_per_second);
}

uint64_t UnixSeconds() {
    using namespace std::chrono;
    return duration_cast<seconds>(system_clock::now().time_since_epoch())
        .count();
}
}  // namespace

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

bool DirectoryReconciler::IsStillLeader(uint64_t expected_term) const {
    return !stopping_ && expected_term && hooks_.is_leader_term_valid &&
           hooks_.is_leader_term_valid(expected_term);
}

DirectoryReconciler::Clock::time_point DirectoryReconciler::NowMono() const {
    return hooks_.now_mono ? hooks_.now_mono() : Clock::now();
}

bool DirectoryReconciler::CheckTimersLocked(uint64_t term) {
    if (!IsStillLeader(term)) return false;
    if (timers_term_ != term) {
        offline_first_seen_.clear();
        timers_term_ = term;
    }
    return true;
}

void DirectoryReconciler::ResetOfflineTimers() {
    {
        std::lock_guard lock(state_mutex_);
        offline_first_seen_.clear();
        timers_term_ = 0;
    }
    offline_uncleaned_buckets_.store(0, std::memory_order_release);
    wake_cv_.notify_all();
}

ErrorCode DirectoryReconciler::Start() {
    std::lock_guard<std::mutex> lock(lifecycle_mutex_);
    if (!valid_init_) {
        return ErrorCode::INVALID_PARAMS;
    }
    if (offline_worker_.joinable()) {
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }
    stopping_ = false;
    try {
        offline_worker_ = std::thread([this] { BackgroundLoop(false); });
        online_worker_ = std::thread([this] { BackgroundLoop(true); });
    } catch (const std::system_error& e) {
        StopWorkers();
        LOG(ERROR) << "Failed to start DirectoryReconciler thread: "
                   << e.what();
        return ErrorCode::INTERNAL_ERROR;
    }
    return ErrorCode::OK;
}

void DirectoryReconciler::RequestStop() {
    {
        std::lock_guard lock(wait_mutex_);
        stopping_ = true;
    }
    wake_cv_.notify_all();
}

void DirectoryReconciler::StopWorkers() {
    RequestStop();
    if (offline_worker_.joinable()) offline_worker_.join();
    if (online_worker_.joinable()) online_worker_.join();
}

void DirectoryReconciler::Stop() {
    std::lock_guard lock(lifecycle_mutex_);
    StopWorkers();
}

bool DirectoryReconciler::ReserveDeleteSlot(const DeleteGuard& allowed,
                                            DeleteBatch& batch, size_t& id) {
    using namespace std::chrono;
    std::unique_lock lock(wait_mutex_);
    while (batch.cursor < batch.total && allowed()) {
        const auto tuning = config_.Current();
        if (batch.concurrency != DeleteWorkers(tuning)) {
            // Drain the old workers before changing the fan-out. A file
            // is only claimed when its reservation actually succeeds.
            return false;
        }
        const auto rate = tuning.offline_deletes_per_second;
        const auto width = batch.concurrency;
        const auto now = hooks_.wait_until ? NowMono() : Clock::now();
        while (!attempts_.empty() && now - attempts_.front() >= seconds(1)) {
            attempts_.pop_front();
        }
        // Keep a rolling second across rate changes, plus the same smooth
        // spacing as the original eight slots at the default settings.
        const auto used = attempts_.size() + reserved_;
        auto due = now;
        if (used >= rate) {
            due = std::max(due, attempts_[used - rate] + seconds(1));
        }
        if (used >= width) {
            const auto spacing =
                nanoseconds((1000000000ULL * width + rate - 1) / rate);
            due = std::max(due, attempts_[used - width] + spacing);
        }
        if (now >= due) {
            id = batch.cursor++;
            ++reserved_;
            return true;
        }
        if (!hooks_.wait_until) {
            wake_cv_.wait_until(lock, due);
        } else if (reserved_) {
            wake_cv_.wait(lock);
        } else {
            lock.unlock();
            hooks_.wait_until(due);
            lock.lock();
        }
    }
    return false;
}

void DirectoryReconciler::ChargeDeleteSlot() {
    // Reservations are interchangeable. Charge just before unlinkat.
    std::lock_guard lock(wait_mutex_);
    attempts_.push_back(hooks_.wait_until ? NowMono() : Clock::now());
    --reserved_;
    if (hooks_.wait_until) wake_cv_.notify_all();
}

DirectoryReconciler::DeleteStatus DirectoryReconciler::DeleteOfflineFiles(
    const ServerEpoch& ep, uint64_t term, const std::vector<uint32_t>& ids,
    uint64_t* remaining_out) {
    if (remaining_out) *remaining_out = 0;
    if (ids.empty()) return DeleteStatus::Complete;
    DeleteBatch batch{ids.size()};
    std::atomic<uint64_t> removed{0};
    std::atomic<bool> failed{false};
    std::atomic<bool> aborted{false};
    const DeleteGuard allowed = [&] {
        return !aborted.load() && IsStillLeader(term);
    };
    const auto remove = [&] {
        size_t i;
        while (ReserveDeleteSlot(allowed, batch, i)) {
            bool charged = false;
            const auto admit = [&] {
                if (!charged) {
                    ChargeDeleteSlot();
                    charged = true;
                }
                return allowed();
            };
            // Never sleep between verifying the file and unlinkat.
            if (!hooks_.verify_mount_and_root()) aborted = true;
            if (!allowed()) {
                ChargeDeleteSlot();
                return;
            }
            const auto result = hooks_.unlink_bucket_file({ep, ids[i]}, admit);
            if (!charged) ChargeDeleteSlot();  // Failed before unlinkat.
            if (result == BucketUnlinkResult::kMountUnhealthy) {
                aborted = true;
                return;
            }
            if (result == BucketUnlinkResult::kUnlinked) {
                ++offline_files_unlinked_total_;
                removed.fetch_add(1, std::memory_order_relaxed);
            } else if (result == BucketUnlinkResult::kAlreadyMissing) {
                removed.fetch_add(1, std::memory_order_relaxed);
            } else {
                if (allowed()) ++offline_unlink_failures_total_;
                failed = true;
            }
        }
    };

    // The sweep thread participates. Helpers share the scanned IDs and
    // finish before rmdir, so no task queue can outlive this epoch.
    while (batch.cursor < batch.total && allowed()) {
        batch.concurrency = DeleteWorkers(config_.Current());
        std::vector<std::jthread> helpers;
        try {
            const auto left = batch.total - batch.cursor;
            const auto count = std::min<size_t>(left, batch.concurrency);
            for (size_t i = 1; i < count; ++i) helpers.emplace_back(remove);
        } catch (const std::system_error& e) {
            LOG(WARNING) << "Fewer offline workers: " << e.what();
        }
        remove();
    }
    if (aborted) {
        ++offline_aborts_mount_total_;
        return DeleteStatus::Abort;
    }
    if (!IsStillLeader(term)) return DeleteStatus::Abort;
    if (remaining_out) {
        const uint64_t done = removed.load(std::memory_order_relaxed);
        *remaining_out = ids.size() > done ? ids.size() - done : 0;
    }
    return failed ? DeleteStatus::Retry : DeleteStatus::Complete;
}

bool DirectoryReconciler::RunOfflineSweepOnce() {
    std::unique_lock sweep(sweep_mutex_, std::try_to_lock);
    if (!sweep || !valid_init_ || !hooks_.is_leader_term_valid ||
        !hooks_.leader_term || !hooks_.verify_mount_and_root ||
        !hooks_.scan_top_level_epochs || !hooks_.scan_epoch_bucket_files ||
        !hooks_.unlink_bucket_file || !hooks_.remove_offline_epoch_dir ||
        !hooks_.list_online_epochs || !hooks_.check_epoch_exists) {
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
    std::set<ServerEpoch> live_epochs;
    const bool listed = hooks_.list_online_epochs(live_epochs);
    if (!listed || !live_epochs.contains(local_epoch_)) {
        if (listed && IsStillLeader(term) && hooks_.check_self_registration) {
            hooks_.check_self_registration();
        }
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

    std::vector<ServerEpoch> grace_offline;
    std::vector<ServerEpoch> ready_offline;
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        if (!CheckTimersLocked(term)) return false;
        // Prune epochs that are live or no longer present on disk.
        std::set<ServerEpoch> disk_set(disk_epochs.begin(), disk_epochs.end());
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
            } else {
                grace_offline.push_back(ep);
            }
        }
    }

    bool complete = true;
    const auto trusted = [&] {
        if (hooks_.verify_mount_and_root()) return true;
        ++offline_aborts_mount_total_;
        return false;
    };
    // Step 3: one complete directory at a time, no per-sweep file cap.
    const DeleteGuard allowed = [this, term] { return IsStillLeader(term); };

    uint64_t remaining_offline_buckets = 0;
    for (const auto& ep : grace_offline) {
        if (!allowed() || !trusted()) {
            return false;
        }
        std::vector<uint32_t> bucket_ids;
        if (hooks_.scan_epoch_bucket_files(ep, bucket_ids)) {
            remaining_offline_buckets += bucket_ids.size();
        }
    }
    for (const auto& ep : ready_offline) {
        // An untrusted directory must not lend its elapsed grace period
        // to a replacement at the same path on the next sweep.
        const auto forget = [&] {
            std::lock_guard lock(state_mutex_);
            if (CheckTimersLocked(term)) offline_first_seen_.erase(ep);
        };
        if (!allowed() || !trusted()) {
            forget();
            return false;
        }
        const auto confirmed_offline = [&] {
            bool exists = true;
            if (!hooks_.check_epoch_exists(ep, exists)) {
                ++offline_epoch_check_failures_total_;
                complete = false;
            } else if (!exists) {
                return allowed();
            }
            forget();
            return false;
        };
        std::vector<uint32_t> bucket_ids;
        if (!hooks_.scan_epoch_bucket_files(ep, bucket_ids)) {
            forget();
            complete = false;
            ++offline_scan_failures_total_;
            continue;
        }
        // A full directory walk can be slow. Point-read after it.
        if (!allowed()) return false;
        if (!confirmed_offline()) continue;
        uint64_t remaining_in_ep = 0;
        const auto status =
            DeleteOfflineFiles(ep, term, bucket_ids, &remaining_in_ep);
        if (status == DeleteStatus::Abort) {
            forget();
            return false;
        }
        if (status == DeleteStatus::Retry) {
            remaining_offline_buckets += remaining_in_ep;
            complete = false;
            continue;
        }

        // A large sweep can take minutes. Recheck the epoch before rmdir.
        if (!allowed() || !trusted()) {
            forget();
            return false;
        }
        if (!confirmed_offline()) continue;
        const auto removal = hooks_.remove_offline_epoch_dir(ep, allowed);
        if (removal.nonempty) {
            ++offline_nonempty_total_;
        } else if (!removal.removed) {
            // The final identity check can detect a late replacement.
            forget();
            if (!allowed()) return false;
            ++offline_rmdir_failures_total_;
            complete = false;
        } else {
            ++offline_epochs_cleaned_total_;
            forget();
        }
    }
    if (!allowed()) return false;
    offline_uncleaned_buckets_.store(remaining_offline_buckets,
                                     std::memory_order_release);
    if (complete) offline_last_success_timestamp_seconds_ = UnixSeconds();
    return true;
}

bool DirectoryReconciler::RunOnlineReconcileOnce() {
    if (stopping_ || !valid_init_ || !hooks_.online_ready ||
        !hooks_.snapshot_pool || !hooks_.verify_mount_and_root ||
        !hooks_.scan_epoch_bucket_files || !hooks_.snapshot_table ||
        !hooks_.unlink_local_orphan || !hooks_.verify_local_missing ||
        !hooks_.online_ready()) {
        return false;
    }
    ++online_scans_total_;
    const auto ready = [&] {
        if (stopping_ || !hooks_.online_ready()) return false;
        if (!hooks_.verify_mount_and_root()) {
            ++online_aborts_mount_total_;
            LOG(ERROR) << "Online reconcile lost DFS mount/root, epoch="
                       << local_epoch_str_;
            return false;
        }
        return hooks_.online_ready();
    };
    if (!ready()) return false;

    // Freeze the pool first. A Lane publishing its bucket during the walk
    // remains protected, as do all IDs allocated after this snapshot.
    const auto pool = hooks_.snapshot_pool();
    std::vector<uint32_t> files;
    for (unsigned attempt = 0;; ++attempt) {
        if (hooks_.scan_epoch_bucket_files(local_epoch_, files)) break;
        if (hooks_.scan_changed && hooks_.scan_changed()) {
            ++online_scan_changes_total_;
            if (attempt >= 2 || !ready()) return false;
            files.clear();
            continue;
        }
        ++online_aborts_mount_total_;
        LOG(WARNING) << "Incomplete local directory scan, epoch="
                     << local_epoch_str_;
        return false;
    }
    if (!ready()) return false;
    std::unordered_set<uint32_t> orphans;
    for (uint32_t id : files) {
        if (pool.CanCheck(id)) orphans.insert(id);
    }
    std::vector<uint32_t> missing;
    for (const auto& bucket : hooks_.snapshot_table()) {
        const auto id = bucket.bucket_id;
        if (!pool.CanCheck(id)) continue;
        const bool present = orphans.erase(id) != 0;
        if (bucket.state != LocalBucketState::ACTIVE &&
            bucket.state != LocalBucketState::SEALED) {
            continue;
        }
        if (!present) missing.push_back(id);
    }

    online_diff_orphans_total_ += orphans.size();
    online_diff_missing_total_ += missing.size();

    const auto now = NowMono();
    const auto cooldown = std::chrono::milliseconds(
        config_.Current().online_reconcile_orphan_cooldown_ms);
    std::vector<uint32_t> mature;
    {
        std::lock_guard lock(state_mutex_);
        std::erase_if(orphan_first_seen_, [&](const auto& entry) {
            return !orphans.contains(entry.first);
        });
        for (auto id : orphans) {
            const auto [it, first] = orphan_first_seen_.emplace(id, now);
            if (!first && now - it->second >= cooldown) mature.push_back(id);
        }
    }

    // Process all trusted differences, rechecking before each mutation.
    bool complete = true;
    for (auto id : missing) {
        if (!ready()) return false;
        const auto result = hooks_.verify_local_missing(id);
        if (result.retired) {
            ++online_missing_retired_total_;
        } else if (result.unavailable && hooks_.online_ready()) {
            ++online_verify_failures_total_;
            complete = false;
        }
    }
    for (auto id : mature) {
        if (!ready()) return false;
        const auto result = hooks_.unlink_local_orphan(id);
        if (result == BucketUnlinkResult::kMountUnhealthy) {
            ++online_aborts_mount_total_;
            return false;
        }
        if (result == BucketUnlinkResult::kIoError) {
            complete = false;
            ++online_unlink_failures_total_;
            continue;
        }
        if (result == BucketUnlinkResult::kUnlinked) {
            ++online_orphans_unlinked_total_;
        }
        {
            std::lock_guard lock(state_mutex_);
            orphan_first_seen_.erase(id);
        }
    }
    if (!hooks_.online_ready()) return false;
    if (complete) online_last_success_timestamp_seconds_ = UnixSeconds();
    return true;
}

void DirectoryReconciler::BackgroundLoop(bool online) {
    const auto period = online ? &ServerConfig::online_reconcile_interval_ms
                               : &ServerConfig::eviction_check_interval_ms;
    std::unique_lock lock(wait_mutex_);
    const auto stopped = [this] { return stopping_.load(); };
    while (WaitForInterval(config_, period, Clock::now(), wake_cv_, lock,
                           stopped)) {
        lock.unlock();
        if (online) {
            RunOnlineReconcileOnce();
        } else {
            RunOfflineSweepOnce();
        }
        lock.lock();
    }
}

DirectoryReconcilerMetrics DirectoryReconciler::MetricsSnapshot() const {
    return DirectoryReconcilerMetrics{
        .offline_epoch_check_failures_total =
            offline_epoch_check_failures_total_.load(),
        .offline_rmdir_failures_total = offline_rmdir_failures_total_.load(),
        .offline_nonempty_total = offline_nonempty_total_.load(),
        .online_scan_changes_total = online_scan_changes_total_.load(),
        .online_verify_failures_total = online_verify_failures_total_.load(),
        .online_last_success_timestamp_seconds =
            online_last_success_timestamp_seconds_.load(),
        .offline_last_success_timestamp_seconds =
            offline_last_success_timestamp_seconds_.load(),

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
        .offline_unlink_failures_total = offline_unlink_failures_total_.load(),
        .offline_scan_failures_total = offline_scan_failures_total_.load(),
        .offline_uncleaned_buckets =
            offline_uncleaned_buckets_.load(std::memory_order_relaxed),
        .online_scans_total =
            online_scans_total_.load(std::memory_order_relaxed),
        .online_aborts_mount_total =
            online_aborts_mount_total_.load(std::memory_order_relaxed),
        .online_diff_orphans_total =
            online_diff_orphans_total_.load(std::memory_order_relaxed),
        .online_diff_missing_total =
            online_diff_missing_total_.load(std::memory_order_relaxed),
        .online_orphans_unlinked_total =
            online_orphans_unlinked_total_.load(std::memory_order_relaxed),
        .online_missing_retired_total =
            online_missing_retired_total_.load(std::memory_order_relaxed),
        .online_unlink_failures_total = online_unlink_failures_total_.load(),
    };
}

}  // namespace mooncake::moonindex
