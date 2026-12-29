#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <functional>
#include <utility>
#include <mutex>
#include <string>
#include <unordered_map>
#include <unordered_set>

#include "moonindex/bucket_file.h"
#include "moonindex/config.h"
#include "moonindex/local_bucket_table.h"
#include "moonindex/rpc_dispatcher.h"
#include "moonindex/rpc_types.h"
#include "moonindex/types.h"

namespace mooncake::moonindex {

struct MissingBucketVerifierMetrics {
    uint64_t marked_cleaning_total = 0;
    uint64_t already_cleaning_or_deleted_total = 0;
    uint64_t still_exists_total = 0;
    uint64_t verify_unavailable_total = 0;
    uint64_t cooldown_hits_total = 0;
    uint64_t disk_probes_total = 0;
};

// Owner-side verification for client reports and local reconciliation.
// Enforces local-epoch validation, in-memory bucket-state short-circuiting,
// per-bucket 10s cooldown and concurrent single-flight deduplication, fresh
// mount/root/stat(ENOENT) probing, and immediate RETIRING transition.
class MissingBucketVerifier {
   public:
    using Clock = std::chrono::steady_clock;

    struct Hooks {
        // Optional nonblocking 12s local lease check; defaults to valid.
        std::function<bool()> lease_valid = {};
        // Required: fresh mount + root identity + bucket file stat probe.
        std::function<BucketFileProbeStatus(const BucketKey&)>
            probe_bucket_file = {};
        // Optional hook notified after a bucket transitions to RETIRING.
        std::function<void(uint32_t bucket_id, Clock::time_point retired_at)>
            on_bucket_retired = {};
        // Optional monotonic clock for deterministic cooldown tests.
        std::function<Clock::time_point()> now_mono = {};
    };

    MissingBucketVerifier(const ServerConfig& config,
                          const ServerEpoch& local_epoch,
                          LocalBucketTable& bucket_table, Hooks hooks);
    ~MissingBucketVerifier() = default;

    MissingBucketVerifier(const MissingBucketVerifier&) = delete;
    MissingBucketVerifier& operator=(const MissingBucketVerifier&) = delete;

    BatchInvalidateDfsBucketsResponse HandleBatch(
        const RpcCallContext& ctx,
        const BatchInvalidateDfsBucketsRequest& request);

    // Share cooldown and in-flight work with client reports. Require two
    // fresh ENOENTs, a nonblocking READY/lease guard and local cleanup.
    bool VerifyLocalMissing(uint32_t bucket_id, const Hooks& local,
                            bool* unavailable = nullptr);

    MissingBucketVerifierMetrics MetricsSnapshot() const;

   private:
    struct CooldownEntry {
        Clock::time_point expires_at{};
        MissingBucketVerifyStatus status =
            MissingBucketVerifyStatus::VERIFY_UNAVAILABLE;
    };

    bool LeaseValid() const;
    Clock::time_point NowMono() const;
    ErrorCode VerifySingleBucket(uint32_t bucket_id,
                                 const std::string& client_id,
                                 const std::string& reason,
                                 MissingBucketVerifyStatus* status_out,
                                 const Hooks* local = nullptr);
    void RecordOutcome(MissingBucketVerifyStatus status);
    void PruneExpiredCooldownLocked(Clock::time_point now);

    const ServerConfig config_;
    const ServerEpoch local_epoch_;
    std::string local_epoch_str_;
    bool valid_init_ = false;
    LocalBucketTable& bucket_table_;
    Hooks hooks_;

    std::mutex cooldown_mutex_;
    std::condition_variable in_flight_cv_;
    std::unordered_set<uint32_t> in_flight_buckets_;
    std::unordered_map<uint32_t, CooldownEntry> cooldown_map_;
    std::deque<std::pair<Clock::time_point, uint32_t>> expirations_;

    std::atomic<uint64_t> marked_cleaning_total_{0};
    std::atomic<uint64_t> already_cleaning_or_deleted_total_{0};
    std::atomic<uint64_t> still_exists_total_{0};
    std::atomic<uint64_t> verify_unavailable_total_{0};
    std::atomic<uint64_t> cooldown_hits_total_{0};
    std::atomic<uint64_t> disk_probes_total_{0};
};

}  // namespace mooncake::moonindex
