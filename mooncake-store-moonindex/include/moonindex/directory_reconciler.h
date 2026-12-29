#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <map>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "moonindex/bucket_file.h"
#include "moonindex/bucket_pool.h"
#include "moonindex/config.h"
#include "moonindex/error_code.h"
#include "moonindex/local_bucket_table.h"
#include "moonindex/types.h"

namespace mooncake::moonindex {

struct DirectoryReconcilerMetrics {
    uint64_t offline_epoch_check_failures_total = 0;
    uint64_t offline_rmdir_failures_total = 0;
    uint64_t offline_nonempty_total = 0;
    uint64_t online_scan_changes_total = 0;
    uint64_t online_verify_failures_total = 0;
    uint64_t online_last_success_timestamp_seconds = 0;
    uint64_t offline_last_success_timestamp_seconds = 0;

    uint64_t offline_scans_total = 0;
    uint64_t offline_aborts_mount_total = 0;
    uint64_t offline_aborts_untrusted_etcd_total = 0;
    uint64_t offline_epochs_cleaned_total = 0;
    uint64_t offline_files_unlinked_total = 0;
    uint64_t offline_unlink_failures_total = 0;
    uint64_t offline_scan_failures_total = 0;
    uint64_t offline_uncleaned_buckets = 0;
    uint64_t online_scans_total = 0;
    uint64_t online_aborts_mount_total = 0;
    uint64_t online_diff_orphans_total = 0;
    uint64_t online_diff_missing_total = 0;
    uint64_t online_orphans_unlinked_total = 0;
    uint64_t online_missing_retired_total = 0;
    uint64_t online_unlink_failures_total = 0;
};

// Layer 1: the GC Leader sweeps offline epochs after a 30s grace period.
// Layer 2: every READY server checks all differences in its own epoch.
// Local orphan cooldowns are independent of GC terms.
class DirectoryReconciler {
   public:
    using Clock = std::chrono::steady_clock;

    // The filesystem calls this immediately before unlinkat.
    using DeleteGuard = std::function<bool()>;

    struct Verification {
        bool retired;
        bool unavailable;
        Verification(bool ok) : retired(ok), unavailable(!ok) {}
        Verification(bool ok, bool err) : retired(ok), unavailable(err) {}
    };

    struct Hooks {
        // Leadership and term guards for offline sweeps only.
        std::function<bool(uint64_t)> is_leader_term_valid = {};
        std::function<uint64_t()> leader_term = {};

        // Pre-flight fresh mount + root-identity verification.
        std::function<bool()> verify_mount_and_root = {};

        // Filesystem scan / probe / delete hooks.
        std::function<bool(std::vector<ServerEpoch>& out)>
            scan_top_level_epochs = {};
        std::function<bool(const ServerEpoch& epoch,
                           std::vector<uint32_t>& out)>
            scan_epoch_bucket_files = {};
        // File deletions can run concurrently. Guards are synchronous.
        std::function<BucketUnlinkResult(const BucketKey&, const DeleteGuard&)>
            unlink_bucket_file = {};
        std::function<EpochRemoval(const ServerEpoch&, const DeleteGuard&)>
            remove_offline_epoch_dir = {};

        // Linearizable etcd hooks.
        std::function<bool(std::set<ServerEpoch>& out)> list_online_epochs = {};
        std::function<bool(const ServerEpoch& epoch, bool& exists_out)>
            check_epoch_exists = {};

        std::function<void()> check_self_registration = {};

        // Layer 2: local operations only. Recheck READY and registration
        // inside the repair hooks at the point of mutation.
        std::function<bool()> online_ready = {};
        std::function<BucketPool::ReconcileSnapshot()> snapshot_pool = {};
        std::function<std::vector<BucketMetaSnapshot>()> snapshot_table = {};
        std::function<BucketUnlinkResult(uint32_t)> unlink_local_orphan = {};
        std::function<Verification(uint32_t)> verify_local_missing = {};

        // True only when a file disappeared during the last local scan.
        std::function<bool()> scan_changed = {};

        // Test clock. The optional wait advances it without sleeping.
        std::function<Clock::time_point()> now_mono = {};
        std::function<void(Clock::time_point)> wait_until = {};
    };

    DirectoryReconciler(const ServerConfig& config,
                        const ServerEpoch& local_epoch, Hooks hooks);
    ~DirectoryReconciler();

    DirectoryReconciler(const DirectoryReconciler&) = delete;
    DirectoryReconciler& operator=(const DirectoryReconciler&) = delete;

    ErrorCode Start();
    void RequestStop();
    void Stop();

    // Clear only offline timers on leadership acquisition
    // or loss so a new Leader always restarts the 30s offline countdown.
    void ResetOfflineTimers();

    // Deterministic single-pass drivers for unit tests and background loop.
    bool RunOfflineSweepOnce();
    bool RunOnlineReconcileOnce();

    // Returns the latest count of uncleaned bucket files across offline epochs.
    uint64_t OfflineUncleanedBuckets() const noexcept {
        return offline_uncleaned_buckets_.load(std::memory_order_acquire);
    }

    DirectoryReconcilerMetrics MetricsSnapshot() const;

   private:
    bool IsStillLeader(uint64_t expected_term) const;
    bool CheckTimersLocked(uint64_t term);
    Clock::time_point NowMono() const;
    void BackgroundLoop(bool online);
    void StopWorkers();
    struct DeleteBatch {
        size_t total;
        size_t cursor = 0;
        uint32_t concurrency = 0;
    };
    bool ReserveDeleteSlot(const DeleteGuard& allowed, DeleteBatch& batch,
                           size_t& index);
    void ChargeDeleteSlot();
    enum class DeleteStatus { Complete, Retry, Abort };
    DeleteStatus DeleteOfflineFiles(const ServerEpoch& ep, uint64_t term,
                                    const std::vector<uint32_t>& ids,
                                    uint64_t* remaining_out = nullptr);

    const ServerConfig config_;
    const ServerEpoch local_epoch_;
    std::string local_epoch_str_;
    bool valid_init_ = false;
    Hooks hooks_;

    mutable std::mutex state_mutex_;
    uint64_t timers_term_ = 0;
    std::map<ServerEpoch, Clock::time_point> offline_first_seen_;
    std::map<uint32_t, Clock::time_point> orphan_first_seen_;

    std::mutex lifecycle_mutex_;
    std::mutex wait_mutex_;
    std::condition_variable wake_cv_;
    std::atomic<bool> stopping_{false};
    std::thread offline_worker_;
    std::thread online_worker_;

    // All offline directories and sweeps share the same admission history.
    std::mutex sweep_mutex_;
    std::deque<Clock::time_point> attempts_;
    size_t reserved_ = 0;

    std::atomic<uint64_t> offline_epoch_check_failures_total_{0};
    std::atomic<uint64_t> offline_rmdir_failures_total_{0};
    std::atomic<uint64_t> offline_nonempty_total_{0};
    std::atomic<uint64_t> online_scan_changes_total_{0};
    std::atomic<uint64_t> online_verify_failures_total_{0};
    std::atomic<uint64_t> online_last_success_timestamp_seconds_{0};
    std::atomic<uint64_t> offline_last_success_timestamp_seconds_{0};
    std::atomic<uint64_t> offline_scans_total_{0};
    std::atomic<uint64_t> offline_aborts_mount_total_{0};
    std::atomic<uint64_t> offline_aborts_untrusted_etcd_total_{0};
    std::atomic<uint64_t> offline_epochs_cleaned_total_{0};
    std::atomic<uint64_t> offline_files_unlinked_total_{0};
    std::atomic<uint64_t> offline_unlink_failures_total_{0};
    std::atomic<uint64_t> offline_scan_failures_total_{0};
    std::atomic<uint64_t> offline_uncleaned_buckets_{0};
    std::atomic<uint64_t> online_unlink_failures_total_{0};
    std::atomic<uint64_t> online_scans_total_{0};
    std::atomic<uint64_t> online_aborts_mount_total_{0};
    std::atomic<uint64_t> online_diff_orphans_total_{0};
    std::atomic<uint64_t> online_diff_missing_total_{0};
    std::atomic<uint64_t> online_orphans_unlinked_total_{0};
    std::atomic<uint64_t> online_missing_retired_total_{0};
};

}  // namespace mooncake::moonindex
