#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <map>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_set>
#include <vector>

#include "moonindex/bucket_file.h"
#include "moonindex/config.h"
#include "moonindex/error_code.h"
#include "moonindex/types.h"

namespace mooncake::moonindex {

struct OnlineOwnerBucketInventory {
    ServerEpoch server_epoch{};
    std::unordered_set<uint32_t> active_or_sealed;
    std::unordered_set<uint32_t> precreated;
    std::unordered_set<uint32_t> reclaiming;  // RETIRING or CLEANING.
};

struct DirectoryReconcilerMetrics {
    uint64_t offline_scans_total = 0;
    uint64_t offline_aborts_mount_total = 0;
    uint64_t offline_aborts_untrusted_etcd_total = 0;
    uint64_t offline_epochs_cleaned_total = 0;
    uint64_t offline_files_unlinked_total = 0;
    uint64_t online_scans_total = 0;
    uint64_t online_aborts_mount_total = 0;
    uint64_t online_diff_orphans_total = 0;
    uint64_t online_diff_missing_total = 0;
    uint64_t online_circuit_breaker_tripped_total = 0;
    uint64_t online_orphans_unlinked_total = 0;
    uint64_t online_missing_retired_total = 0;
};

// Two-tier GC Leader directory reconciler (eviction.md section 6):
// - Layer 1 (every 30s): scans canonical top-level epoch_* dirs, compares
//   against a linearizable etcd epochs/ read (requiring non-empty + own UUID),
//   enforces a 30s monotonic grace period reset on leadership change, and
//   rate-limit deletes offline epoch dirs WITHOUT a 5% circuit breaker.
// - Layer 2 (every 30min): reconciles online epoch_*/ bucket files against
//   owner inventories, 100% excluding PRECREATED and RETIRING/CLEANING buckets,
//   with a max(50, ceil(5% * online_buckets)) circuit breaker, 30min orphan
//   cooldown, and 32 actions/round rate limit.
class DirectoryReconciler {
   public:
    using Clock = std::chrono::steady_clock;

    static constexpr uint32_t kDefaultOfflineMaxFilesPerSweep = 256;

    struct Hooks {
        // Leadership and term guards.
        std::function<bool()> is_leader = {};
        std::function<uint64_t()> leader_term = {};

        // Pre-flight fresh mount + root-identity verification.
        std::function<bool()> verify_mount_and_root = {};

        // Filesystem scan / probe / delete hooks.
        std::function<bool(std::vector<ServerEpoch>& out)>
            scan_top_level_epochs = {};
        std::function<bool(const ServerEpoch& epoch,
                           std::vector<uint32_t>& out)>
            scan_epoch_bucket_files = {};
        std::function<BucketFileProbeStatus(const BucketKey& key)>
            probe_bucket_file = {};
        std::function<BucketUnlinkResult(const BucketKey& key)>
            unlink_bucket_file = {};
        std::function<bool(const ServerEpoch& epoch)>
            remove_offline_epoch_dir = {};

        // Linearizable etcd hooks.
        std::function<bool(std::unordered_set<ServerEpoch>& out)>
            list_online_epochs = {};
        std::function<bool(const ServerEpoch& epoch, bool& exists_out)>
            check_epoch_exists = {};

        // Layer 2 online owner inventory & missing-bucket retire hooks.
        std::function<bool(std::vector<OnlineOwnerBucketInventory>& out)>
            fetch_online_inventories = {};
        std::function<bool(const ServerEpoch& epoch, uint32_t bucket_id)>
            retire_missing_bucket = {};

        // Optional monotonic clock & offline rate-limit override for tests.
        std::function<Clock::time_point()> now_mono = {};
        uint32_t offline_max_files_per_sweep = kDefaultOfflineMaxFilesPerSweep;
    };

    DirectoryReconciler(const ServerConfig& config,
                        const ServerEpoch& local_epoch, Hooks hooks);
    ~DirectoryReconciler();

    DirectoryReconciler(const DirectoryReconciler&) = delete;
    DirectoryReconciler& operator=(const DirectoryReconciler&) = delete;

    ErrorCode Start();
    void Stop();

    // Clears all first-seen timers; must be called on leadership acquisition
    // or loss so a new Leader always restarts the 30s offline countdown.
    void ResetOfflineTimers();

    // Deterministic single-pass drivers for unit tests and background loop.
    bool RunOfflineSweepOnce();
    bool RunOnlineReconcileOnce();

    // Returns max(50, ceil(5% * online_bucket_count)).
    static uint64_t OnlineCircuitBreakerThreshold(uint64_t online_bucket_count);

    DirectoryReconcilerMetrics MetricsSnapshot() const;

   private:
    bool IsStillLeader(uint64_t expected_term) const;
    Clock::time_point NowMono() const;
    void BackgroundLoop();

    const ServerConfig config_;
    const ServerEpoch local_epoch_;
    std::string local_epoch_str_;
    bool valid_init_ = false;
    Hooks hooks_;

    mutable std::mutex state_mutex_;
    std::map<ServerEpoch, Clock::time_point> offline_first_seen_;
    std::map<BucketKey, Clock::time_point> orphan_first_seen_;

    std::mutex lifecycle_mutex_;
    std::condition_variable wake_cv_;
    bool started_ = false;
    bool stopping_ = false;
    std::thread worker_;

    std::atomic<uint64_t> offline_scans_total_{0};
    std::atomic<uint64_t> offline_aborts_mount_total_{0};
    std::atomic<uint64_t> offline_aborts_untrusted_etcd_total_{0};
    std::atomic<uint64_t> offline_epochs_cleaned_total_{0};
    std::atomic<uint64_t> offline_files_unlinked_total_{0};
    std::atomic<uint64_t> online_scans_total_{0};
    std::atomic<uint64_t> online_aborts_mount_total_{0};
    std::atomic<uint64_t> online_diff_orphans_total_{0};
    std::atomic<uint64_t> online_diff_missing_total_{0};
    std::atomic<uint64_t> online_circuit_breaker_tripped_total_{0};
    std::atomic<uint64_t> online_orphans_unlinked_total_{0};
    std::atomic<uint64_t> online_missing_retired_total_{0};
};

}  // namespace mooncake::moonindex
