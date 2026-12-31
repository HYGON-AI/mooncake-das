#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <string>

#include "moonindex/config.h"
#include "moonindex/error_code.h"
#include "moonindex/local_bucket_table.h"
#include "moonindex/object_index.h"
#include "moonindex/rpc_types.h"
#include "moonindex/types.h"

namespace mooncake::moonindex {

class BucketPool;

// Lightweight single-owner write lane owning one ACTIVE bucket at a time.
// Bucket acquisition is injected via a hook so unit tests can use a stub pool
// while production binds directly to BucketPool::Acquire.
class AllocationLane {
   public:
    using Clock = std::chrono::steady_clock;
    using BucketAcquireFn =
        std::function<ErrorCode(Clock::time_point rpc_deadline, BucketKey&)>;

    struct Hooks {
        // Required: acquires a fresh local bucket for this epoch.
        BucketAcquireFn acquire_bucket = {};
        // Optional nonblocking 12s local lease check; defaults to valid.
        std::function<bool()> lease_valid = {};
        // Optional clocks for deterministic testing.
        std::function<uint64_t()> now_unix_s = {};
        std::function<Clock::time_point()> now_mono = {};
        // Optional placement for the first new entry per batch and bucket.
        BatchPlacementFn place_batch = nullptr;
    };

    // The shared pool supplies the layout, epoch, lease and rollover budget.
    // It must outlive the lane, as must the table and index.
    AllocationLane(BucketPool& pool, LocalBucketTable& table,
                   ObjectIndex& index);
    AllocationLane(const ServerConfig& config, const ServerEpoch& local_epoch,
                   LocalBucketTable& bucket_table, ObjectIndex& object_index,
                   Hooks hooks);
    ~AllocationLane() = default;

    AllocationLane(const AllocationLane&) = delete;
    AllocationLane& operator=(const AllocationLane&) = delete;

    // Pre-activates the lane's initial ACTIVE bucket during startup before the
    // server publishes READY.
    ErrorCode ActivateInitialBucket(
        Clock::time_point deadline = Clock::time_point::max());

    // Processes a flattened BatchPutStart sub-batch on this lane: in-batch
    // dedup (-703), existing/unexpired pending dedup (-705), 30s pending
    // overwrite, automatic bucket seal+rollover, prefix truncation on fatal
    // allocation errors, and pre-reply lease recheck.
    template <class Request = BatchPutStartRequest>
    BatchPutStartResponse BatchPutStart(
        const Request& request,
        Clock::time_point rpc_deadline = Clock::time_point::max());

    // Seals the lane's current ACTIVE bucket (e.g., during DRAINING shutdown)
    // and releases the lane's reference.
    bool SealActiveBucket();

    // Drops the lane's reference if its active bucket matches bucket_id and
    // has already transitioned out of ACTIVE (e.g., missing-bucket RETIRING).
    bool DropRetiredActiveBucket(uint32_t bucket_id);

    uint32_t ActiveBucketId() const;
    bool UsesPool(const BucketPool& pool) const { return pool_ == &pool; }
    bool UsesIndex(const ObjectIndex& index) const {
        return &object_index_ == &index;
    }
    uint64_t RolloverCount() const {
        return rollover_count_.load(std::memory_order_relaxed);
    }

   private:
    bool LeaseValid() const;
    uint64_t NowUnixSec() const;
    Clock::time_point NowMono() const;
    ErrorCode AcquireAndActivateLocked(Clock::time_point deadline,
                                       uint64_t now_s);

    BucketPool* pool_ = nullptr;
    const ServerConfig config_;
    const ServerEpoch local_epoch_;
    std::string local_epoch_str_;
    bool valid_init_ = false;
    LocalBucketTable& bucket_table_;
    ObjectIndex& object_index_;
    Hooks hooks_;

    mutable std::mutex lane_mutex_;
    std::shared_ptr<LocalBucket> active_bucket_;
    // Set only by a space-driven seal. Survives failed pool handoffs.
    bool rollover_pending_ = false;
    std::atomic<uint64_t> rollover_count_{0};
};

// Executes V2 BatchPutEnd (END / REVOKE) after enforcing strict local-epoch
// verification and per-item offset/alignment checks.
template <class Request = BatchPutEndRequest>
BatchPutEndResponse HandleBatchPutEnd(
    const ServerConfig& config, const ServerEpoch& local_epoch,
    ObjectIndex& object_index, const Request& request,
    const std::function<bool()>& lease_valid = {});

}  // namespace mooncake::moonindex
