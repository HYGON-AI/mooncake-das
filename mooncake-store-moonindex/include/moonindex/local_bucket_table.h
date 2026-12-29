#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <unordered_map>
#include <vector>

#include "moonindex/bucket_arena.h"
#include "moonindex/types.h"

namespace mooncake::moonindex {

constexpr size_t kDefaultBucketTableShards = 64;

enum class BucketAdmissionMode : uint8_t {
    // Only ACTIVE buckets admit new AllocationLane appends.
    kActiveOnly = 0,
    // ACTIVE and SEALED buckets admit read lookups, BatchPutEnd, and old-slot
    // liveness checks.
    kActiveOrSealed = 1,
};

enum class RetireResult : uint8_t {
    kRetired = 0,
    kAlreadyRetiring = 1,
    kNotEligible = 2,
    kHeatedUp = 3,
    kNotFound = 4,
    kUnauthorized = 5,
};

// True iff threshold_pct > 0, capacity > 0
// and valid_bytes / capacity < threshold_pct / 100.
bool IsLowUtilizationBucket(uint64_t valid_bytes, uint64_t capacity,
                            uint8_t threshold_pct);

struct RetireRequest {
    using Clock = std::chrono::steady_clock;

    // Missing-bucket ENOENT verification allows retiring ACTIVE or SEALED
    // immediately without submission protection or heat rechecks.
    bool allow_active = false;
    bool check_submission_protection = true;
    std::chrono::milliseconds submission_protection{33000};
    Clock::time_point now_mono = Clock::now();
    // If set, skip retirement when current last_hit_sec > *max_last_hit_sec.
    std::optional<uint64_t> max_last_hit_sec = std::nullopt;
    std::optional<bool> expected_low = std::nullopt;
    uint8_t low_threshold_pct = 0;
    std::chrono::milliseconds skip_cooldown{0};
    // Nonblocking local admission check, repeated under the bucket lock.
    std::function<bool()> can_retire = {};
    // Only global GC needs this guard. Never perform I/O in this callback.
    std::function<std::unique_lock<std::mutex>()> lock_authorization = {};
};

// Pure value snapshot of a local bucket's metadata; holds no arena pointers.
struct BucketMetaSnapshot {
    using Clock = std::chrono::steady_clock;

    uint32_t bucket_id = 0;
    LocalBucketState state = LocalBucketState::PRECREATED;
    uint64_t capacity = 0;
    uint64_t append_tail = 0;
    uint64_t valid_bytes = 0;
    uint64_t activated_at_s = 0;
    uint64_t sealed_at_s = 0;
    Clock::time_point sealed_at_mono{};
    Clock::time_point retired_at_mono{};
    Clock::time_point cooling_until{};
    uint64_t last_hit_sec = 0;
    bool low_utilization = false;
    bool arena_cleaned = false;
    bool disk_unlinked = false;
    uint64_t arena_record_count = 0;
    uint64_t arena_used_bytes = 0;
    uint64_t arena_slab_bytes = 0;
};

class LocalBucket;

// RAII shared admission guard for foreground bucket access. Keeps the bucket
// alive and prevents TryRetire from completing drain until Release() or
// destruction. Never acquires any table shard lock or key stripe lock.
class BucketAdmissionGuard {
   public:
    BucketAdmissionGuard() = default;
    ~BucketAdmissionGuard();

    BucketAdmissionGuard(const BucketAdmissionGuard&) = delete;
    BucketAdmissionGuard& operator=(const BucketAdmissionGuard&) = delete;

    BucketAdmissionGuard(BucketAdmissionGuard&& other) noexcept;
    BucketAdmissionGuard& operator=(BucketAdmissionGuard&& other) noexcept;

    static BucketAdmissionGuard Acquire(std::shared_ptr<LocalBucket> bucket,
                                        BucketAdmissionMode mode);

    explicit operator bool() const { return bucket_ != nullptr; }
    LocalBucket* Bucket() const { return bucket_.get(); }
    LocalBucket* operator->() const { return bucket_.get(); }
    LocalBucketState ObservedState() const { return observed_state_; }

    void Release();

   private:
    friend class LocalBucket;
    friend class LocalBucketTable;

    BucketAdmissionGuard(std::shared_ptr<LocalBucket> bucket,
                         LocalBucketState observed_state);

    std::shared_ptr<LocalBucket> bucket_;
    LocalBucketState observed_state_ = LocalBucketState::PRECREATED;
};

// Per-bucket metadata, state machine, shared admission gate, and BucketArena.
// Lock order invariant: foreground paths hold key stripe -> bucket shared
// admission (lock-free atomic gate_). Retirement holds only state_mutex_ (no
// shard lock, no key stripe lock) and drains in-flight admissions.
class LocalBucket {
   public:
    using Clock = std::chrono::steady_clock;

    LocalBucket(uint32_t bucket_id, uint64_t capacity,
                BucketSlabPool& slab_pool);
    ~LocalBucket() = default;

    LocalBucket(const LocalBucket&) = delete;
    LocalBucket& operator=(const LocalBucket&) = delete;

    uint32_t BucketId() const { return bucket_id_; }
    uint64_t Capacity() const { return capacity_; }
    LocalBucketState State() const {
        return DecodeState(gate_.load(std::memory_order_acquire));
    }
    uint64_t InFlightCount() const {
        return DecodeInFlight(gate_.load(std::memory_order_acquire));
    }

    uint64_t AppendTail() const {
        return append_tail_.load(std::memory_order_acquire);
    }
    // Enforces monotonic non-decreasing tail within [0, capacity_].
    bool AdvanceAppendTail(uint64_t new_tail);

    uint64_t ValidBytes() const {
        return valid_bytes_.load(std::memory_order_relaxed);
    }
    void AddValidBytes(uint64_t bytes) {
        valid_bytes_.fetch_add(bytes, std::memory_order_relaxed);
    }

    uint64_t LastHitSec() const {
        return last_hit_sec_.load(std::memory_order_acquire);
    }
    // Atomic monotonic max: last_hit_sec = max(last_hit_sec, now_s).
    uint64_t TouchHit(uint64_t now_s);

    BucketArena& Arena() { return arena_; }
    const BucketArena& Arena() const { return arena_; }

    bool Activate(uint64_t now_s);
    bool Seal(uint64_t now_s, Clock::time_point now_mono, bool low_utilization);
    bool SetLowUtilization(bool low_utilization);
    RetireResult TryRetire(const RetireRequest& request,
                           Clock::time_point* retired_at_out = nullptr);
    bool MarkCleaning();
    bool RetiredFromActive() const {
        return retired_from_active_.load(std::memory_order_acquire);
    }

    // Dual-path reclaim completion tracking (Path A arena cleanup & Path B
    // disk unlink). Returns true once both paths have completed.
    bool MarkArenaCleaned();
    bool MarkDiskUnlinked();

    BucketMetaSnapshot Snapshot() const;

   private:
    friend class BucketAdmissionGuard;
    friend class LocalBucketTable;

    static constexpr uint32_t kStateShift = 61;
    static constexpr uint64_t kChecking = uint64_t{1} << 60;
    static constexpr uint64_t kInFlightMask = kChecking - 1;

    static constexpr uint64_t EncodeGate(LocalBucketState state,
                                         uint64_t in_flight = 0) {
        return (static_cast<uint64_t>(state) << kStateShift) |
               (in_flight & kInFlightMask);
    }
    static constexpr LocalBucketState DecodeState(uint64_t gate) {
        return static_cast<LocalBucketState>(gate >> kStateShift);
    }
    static constexpr uint64_t DecodeInFlight(uint64_t gate) {
        return gate & kInFlightMask;
    }

    bool TryEnterAdmission(BucketAdmissionMode mode,
                           LocalBucketState* observed_out);
    void ReleaseAdmission();
    bool TransitionGateStateLocked(LocalBucketState expected,
                                   LocalBucketState next);
    uint64_t GateRaw() const { return gate_.load(std::memory_order_acquire); }

    const uint32_t bucket_id_;
    const uint64_t capacity_;

    // Encodes [3-bit state | 1-bit final check | 60-bit in_flight].
    alignas(64) std::atomic<uint64_t> gate_{
        EncodeGate(LocalBucketState::PRECREATED)};
    std::atomic<uint64_t> append_tail_{0};
    std::atomic<uint64_t> valid_bytes_{0};
    std::atomic<uint64_t> last_hit_sec_{0};

    mutable std::mutex state_mutex_;
    std::condition_variable drain_cv_;
    uint64_t activated_at_s_ = 0;
    uint64_t sealed_at_s_ = 0;
    Clock::time_point sealed_at_mono_{};
    Clock::time_point retired_at_mono_{};
    Clock::time_point cooling_until_{};
    std::atomic<bool> retired_from_active_{false};
    bool low_utilization_ = false;
    bool arena_cleaned_ = false;
    bool disk_unlinked_ = false;

    BucketArena arena_;
};

// Registered arenas only. Unused tails exclude records awaiting reclamation.
struct BucketArenaUsage {
    uint64_t states[5]{};
    uint64_t used_bytes = 0;
    uint64_t fragmentation_bytes = 0;
};

// Sharded table of buckets created by the current server epoch. Shard locks
// are never held while acquiring LocalBucket::state_mutex_ or draining.
class LocalBucketTable {
   public:
    using Clock = LocalBucket::Clock;

    explicit LocalBucketTable(BucketSlabPool& slab_pool,
                              size_t shard_count = kDefaultBucketTableShards);
    ~LocalBucketTable() = default;

    LocalBucketTable(const LocalBucketTable&) = delete;
    LocalBucketTable& operator=(const LocalBucketTable&) = delete;

    size_t ShardCount() const { return shard_count_; }
    size_t Size() const { return size_.load(std::memory_order_relaxed); }

    std::shared_ptr<LocalBucket> RegisterPrecreated(uint32_t bucket_id,
                                                    uint64_t capacity);
    std::shared_ptr<LocalBucket> RegisterActive(uint32_t bucket_id,
                                                uint64_t capacity,
                                                uint64_t now_s);

    bool Activate(uint32_t bucket_id, uint64_t now_s);
    bool Seal(uint32_t bucket_id, uint64_t now_s, Clock::time_point now_mono,
              bool low_utilization);
    bool SetLowUtilization(uint32_t bucket_id, bool low_utilization);
    RetireResult TryRetire(uint32_t bucket_id, const RetireRequest& request,
                           Clock::time_point* retired_at_out = nullptr);
    bool MarkCleaning(uint32_t bucket_id);

    std::shared_ptr<LocalBucket> Find(uint32_t bucket_id) const;
    BucketAdmissionGuard AcquireAdmission(uint32_t bucket_id,
                                          BucketAdmissionMode mode) const;

    // Removes a PRECREATED bucket or a drained RETIRING/CLEANING bucket.
    bool Remove(uint32_t bucket_id);

    std::vector<BucketMetaSnapshot> SnapshotAll() const;
    std::optional<BucketArenaUsage> TryArenaUsage() const;

   private:
    struct alignas(64) Shard {
        mutable std::shared_mutex mutex;
        std::unordered_map<uint32_t, std::shared_ptr<LocalBucket>> buckets;
    };

    static size_t NormalizeShardCount(size_t requested);
    size_t ShardIndex(uint32_t bucket_id) const {
        return static_cast<size_t>(bucket_id) & shard_mask_;
    }

    BucketSlabPool& slab_pool_;
    const size_t shard_count_;
    const size_t shard_mask_;
    std::unique_ptr<Shard[]> shards_;
    std::atomic<size_t> size_{0};
};

}  // namespace mooncake::moonindex
