#pragma once

#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <functional>
#include <list>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include <ylt/util/tl/expected.hpp>

#include "common/dfs_hash_stripe_count.h"
#include "common/shrink_buckets.h"
#include "common/transparent_string_hash.h"
#include "storage/distributed/bucket_entry_layout.h"
#include "storage/distributed/fs_adapter.h"
#include "storage/distributed/dfs_allocator_interface.h"
#include "types.h"

namespace mooncake {

struct DistributedStorageConfig;
namespace test {
class ImmutableBucketAllocatorTestPeer;
}

/**
 * @brief Persisted state of one entry inside a bucket.
 *
 * `entry_offset` is both the aligned start of the entry and the value offset;

 * * the data file stores no key header.
 */
struct PersistedBucketEntry {
    std::string key;
    uint64_t entry_offset = 0;
    uint64_t key_size = 0;
    uint64_t value_size = 0;
    uint64_t reserved_size = 0;
    uint64_t generation = 0;
    // 0 = PENDING (space reserved, data not known to be durable)
    // 1 = COMMITTED (data fully written; safe to recover)
    // 2 = TOMBSTONE (freed/removed; must not be revived on restart)
    int32_t state = 0;
    YLT_REFL(PersistedBucketEntry, key, entry_offset, key_size, value_size,
             reserved_size, generation, state);
};

/**
 * @brief On-disk `.meta` snapshot of one bucket.
 *
 * A CRC-32C over the serialized payload (with `checksum` zeroed) detects torn
 * or corrupt metadata; `version` rejects formats this build cannot parse.
 *
 * There is exactly one `.meta` file per bucket, holding the bucket's full state
 * at the moment it was written. It is written when the bucket stops being the
 * active one (it is sealed) and rewritten only when the sealed bucket's state
 * changed afterwards, never once per key.
 */
struct PersistedBucketMetadata {
    uint32_t version = 0;
    uint32_t checksum = 0;
    int64_t bucket_id = 0;
    uint64_t capacity = 0;
    uint64_t alignment = 0;
    uint64_t append_offset = 0;
    // Legacy marker: new writes leave this false, but recovery still discards
    // buckets marked for eviction by older versions.
    bool evicting = false;
    std::vector<PersistedBucketEntry> entries;
    YLT_REFL(PersistedBucketMetadata, version, checksum, bucket_id, capacity,
             alignment, append_offset, evicting, entries);
};

// Bump when the layout of PersistedBucketMetadata changes incompatibly.
// Version 5 removes the bucket-level identity counter and describes data files
// whose entries contain only object bytes followed by padding. Older versions
// are rejected.
inline constexpr uint32_t kBucketMetadataVersion = 5;

enum class BucketEntryState : int32_t {
    PENDING = 0,
    COMMITTED = 1,
    TOMBSTONE = 2,
};

/**
 * @brief Append-only, bucket-based DFS space allocator.
 *
 * Space is handed out by appending into the currently active bucket file. Each
 * bucket has a fixed capacity; when a request no longer fits, a new bucket is
 * created. Buckets carry persisted metadata so committed entries can be
 * recovered after a master restart, and eviction works at whole-bucket
 * granularity through a two-phase protocol driven by the master.
 *
 * Metadata durability
 * -------------------
 * Each bucket owns exactly two files:
 *
 *   bucket_NNNNNN.data     preallocated data file
 *   bucket_NNNNNN.meta     the bucket's single full metadata snapshot
 *
 * The active bucket keeps its metadata in memory only. The `.meta` file is
 * written when the bucket is sealed, i.e. when allocation moves on to a new
 * bucket, and rewritten afterwards only if the sealed bucket's state changed
 * (a tail reservation committing, or an entry being freed). Rewrites happen in
 * place: the hot path never writes metadata, never renames and never appends to
 * a log, so storing a key costs no metadata I/O at all.
 *
 * `FlushDirtyMetadata()` performs the deferred writes for every bucket marked
 * dirty. It runs on the master's DFS maintenance tick and at shutdown.
 * Preparing and committing eviction do not persist a marker or flush metadata.
 * If deletion is interrupted and both files survive, recovery may restore the
 * cached entries; they can be evicted again after restart.
 *
 * The accepted failure mode: if the master dies before a bucket is sealed, that
 * bucket has no `.meta` file and recovery deletes its `.data` file, so at most
 * the newest bucket's contents are lost. Because an in-place rewrite that is
 * torn destroys both the old and the new content, a crash during a rewrite has
 * the same effect for that one bucket.
 *
 * Lock ownership and order
 * ------------------------
 * Locks are partitioned into six strictly ordered levels. A thread may only
 * acquire locks moving downward (from smaller to larger level numbers) and
 * never holds two `BucketState::mutex` locks simultaneously:
 *   1. `metadata_io_root_mutex_` -> `metadata_io_stripes_[i]`
 *   2. `pool_mutex_` (pool queues, creation/deletion in-flight state,
 *      `active_bucket_id_` writes, runtime tuning)
 *   3. `buckets_mutex_` (`std::shared_mutex`, guards `buckets_` map; readers
 *      take `shared_lock`, copy `BucketPtr`, and unlock immediately)
 *   4. `BucketState::mutex` (per-bucket `std::shared_mutex`, guards `entries`
 *      map structure and non-atomic per-bucket fields)
 *   5. `ShardedKeyIndex::Shard::lock` (one `std::shared_mutex` per shard;
 *      multi-key operations sort by shard index ascending)
 *   6. `lru_mutex_` (leaf lock for `lru_list_` / `low_utilization_buckets_`;
 *      acquires no other lock)
 *
 * Slow DFS I/O (preallocation, metadata writes, deletes) is always performed
 * with pool/buckets/bucket/index/lru locks released. Bucket destruction is
 * performed outside `buckets_mutex_` and `pool_mutex_` by transferring the
 * `BucketPtr` to a local variable and resetting it after unlocking.
 */
class ImmutableBucketAllocator final : public DfsAllocatorInterface {
    struct BucketState;
    using BucketPtr = std::shared_ptr<BucketState>;

   public:
    // Request-local reuse only: no allocator lock survives a key operation.
    // Checkpoint/Flush must be called with no Master key accessor held.
    class BatchScope {
       public:
        explicit BatchScope(ImmutableBucketAllocator* allocator);
        ~BatchScope();
        BatchScope(const BatchScope&) = delete;
        BatchScope& operator=(const BatchScope&) = delete;
        void Checkpoint();
        void Flush();

       private:
        friend class ImmutableBucketAllocator;
        friend class test::ImmutableBucketAllocatorTestPeer;
        static constexpr size_t kMaxEntries = 128;
        struct Access {
            std::string key;
            DistributedFSDescriptor descriptor;
        };
        ImmutableBucketAllocator* allocator_;
        BatchScope* previous_;
        std::unordered_map<int64_t, BucketPtr> buckets_;
        std::unordered_map<int64_t, BucketPtr> sparse_;
        std::vector<Access> accesses_;
        size_t operations_ = 0;
    };

    // Bounded background work; never performs filesystem or network I/O.
    void MaintainKeyIndex();

    ImmutableBucketAllocator() = default;
    ~ImmutableBucketAllocator() override;

    ImmutableBucketAllocator(const ImmutableBucketAllocator&) = delete;
    ImmutableBucketAllocator& operator=(const ImmutableBucketAllocator&) = delete;

    DfsAllocatorType Type() const override { return DfsAllocatorType::BUCKET; }

    tl::expected<void, ErrorCode> Init(
        const DistributedStorageConfig& config) override;

    // Stop this allocator after the configured DFS root was replaced and
    // return a fresh, uninitialized allocator whose bucket ids and entry
    // generations continue this allocator's sequence. The retired allocator
    // performs no filesystem cleanup: paths in the replacement root may
    // already belong to the new storage generation.
    //
    // The caller must stop publishing new DFS allocations before calling this
    // method. Other operations may still hold a borrowed pointer to this
    // allocator; bucket contents are detached under the allocator locks while
    // the stopped state and in-flight bookkeeping remain latched until those
    // operations drain. The caller keeps the retired object alive meanwhile.
    std::unique_ptr<ImmutableBucketAllocator>
    RetireAndCreateReplacementAllocator();

    bool IsInitialized() const override {
        return initialized_.load(std::memory_order_acquire);
    }

    tl::expected<DistributedFSDescriptor, ErrorCode> Allocate(
        const std::string& key, uint64_t size) override;

    std::vector<BatchAllocateResult> BatchAllocate(
        const std::vector<BatchAllocateRequest>& requests) override;

    void Free(const std::string& key,
              const DistributedFSDescriptor& descriptor) override;

    void UpdateAccess(const std::string& key,
                      const DistributedFSDescriptor& descriptor) override;

    bool IsEvictionEnabled() const override { return eviction_enabled_; }

    std::chrono::seconds GetEvictionCheckInterval() const override {
        return std::chrono::seconds(
            eviction_check_interval_seconds_.load(std::memory_order_acquire));
    }

    uint64_t GetTotalCapacity() const override;

    uint64_t GetUsedBytes() const override;

    uint64_t GetFileCount() const override;

    std::string ResolveFilePath(int shard_idx) const override;

    /**
     * @brief Dynamically change the maximum number of buckets at runtime.
     *
     * A value of 0 means unlimited. The new limit takes effect on the next
     * allocation: no new bucket is created once the count is reached. If the
     * existing bucket count exceeds a reduced limit, only excess ready buckets
     * are detached for deletion; the ready target does not cause trimming.
     *
     * @return the previous max_bucket_count and any ready bucket IDs detached
     * for deletion. The files must be deleted after releasing allocator locks.
     */
    struct MaxBucketCountResult {
        int64_t previous;
        std::vector<int64_t> removed_ready_bucket_ids;
    };

    tl::expected<MaxBucketCountResult, ErrorCode> SetMaxBucketCount(
        int64_t new_max_bucket_count);

    /** Delete files detached by SetMaxBucketCount, outside allocator locks. */
    void DeleteBucketFilesForRuntimeTuning(int64_t bucket_id);

    /** Runtime update; an unset field keeps its current value. */
    struct RuntimeTuningUpdate {
        std::optional<int64_t> ready_bucket_target;
        std::optional<int64_t> bucket_allocation_timeout_ms;
        std::optional<double> eviction_high_watermark;
        std::optional<double> eviction_low_watermark;
        std::optional<int64_t> eviction_check_interval_seconds;
    };

    /** Complete runtime tuning snapshot, read under pool_mutex_. */
    struct RuntimeTuning {
        int64_t ready_bucket_target = 0;
        int64_t bucket_allocation_timeout_ms = 0;
        double eviction_high_watermark = 0.0;
        double eviction_low_watermark = 0.0;
        int64_t eviction_check_interval_seconds = 0;
    };

    /** Current values, read under pool_mutex_. */
    RuntimeTuning GetRuntimeTuning() const;

    struct RuntimeTuningResult {
        RuntimeTuning previous;
        RuntimeTuning current;
    };

    /**
     * @brief Apply a partial runtime tuning update.
     *
     * Unset fields keep their current value; when nothing is validated or
     * applied the call is a no-op that still returns the previous values.
     *
     * Rejected with INVALID_PARAMS when a supplied field is out of range, or
     * when the merged watermarks do not satisfy 0 <= low < high <= 1 — the
     * merge is what makes a request touching only one side safe.
     * Rejected with UNAVAILABLE_IN_CURRENT_MODE when ready_bucket_target would
     * be positive while no creation workers exist, or with
     * UNAVAILABLE_IN_CURRENT_STATUS while the allocator is not initialized:
     * nothing would refill the ready pool and every allocation would wait out
     * its deadline.
     *
     * On any rejection nothing is applied.
     */
    tl::expected<RuntimeTuningResult, ErrorCode> ApplyRuntimeTuning(
        const RuntimeTuningUpdate& update, std::string* error_message = nullptr);

    /** True when background bucket creation workers exist. */
    bool HasBucketCreateWorkers() const {
        return bucket_create_worker_count_.load(std::memory_order_acquire) > 0;
    }

    /**
     * @brief Mark a reservation as durable so restart recovery may revive it.
     *
     * Called by the master once the client reports the DFS data write finished
     * (PutEnd). A mismatching descriptor or generation is ignored, so a late
     * completion from a superseded operation cannot commit the allocation that
     * replaced it.
     *
     * @return true when the entry is COMMITTED and that fact is durable.
     */
    bool MarkCommitted(const std::string& key,
                       const DistributedFSDescriptor& descriptor);

    /**
     * @brief All committed entries recovered from disk at Init() time.
     *
     * The master re-registers these as COMPLETE DFS replicas so recovered
     * objects are queryable and readable, then clears the list.
     */
    struct RecoveredReplica {
        std::string key;
        DistributedFSDescriptor descriptor;
    };
    std::vector<RecoveredReplica> TakeRecoveredReplicas();

    /**
     * @brief Bucket-granular eviction transaction.
     *
     * Prepare() freezes one non-active bucket and lists its live entries. The
     * master validates every candidate without mutating metadata; only if all
     * are acceptable does it Commit(), which removes the replicas and then
     * deletes the bucket files. Any rejection leads to Abort(), which restores
     * the bucket untouched.
     *
     * Move-only, and Commit/Abort are each idempotent: whichever runs first
     * wins and the destructor aborts an unresolved transaction.
     */
    class PendingEviction {
       public:
        PendingEviction() = default;
        ~PendingEviction();

        PendingEviction(const PendingEviction&) = delete;
        PendingEviction& operator=(const PendingEviction&) = delete;
        PendingEviction(PendingEviction&& other) noexcept;
        PendingEviction& operator=(PendingEviction&& other) noexcept;

        bool Empty() const { return candidates_.empty(); }
        int64_t bucket_id() const { return bucket_id_; }
        const std::vector<EvictionCandidate>& Candidates() const {
            return candidates_;
        }

       private:
        friend class ImmutableBucketAllocator;

        ImmutableBucketAllocator* owner_ = nullptr;
        int64_t bucket_id_ = -1;
        bool invalidation_ = false;
        bool force_one_ = false;
        // Keeps the exact BucketState captured by PrepareEviction alive. The
        // allocator compares pointer identity before Commit/Abort can act.
        std::shared_ptr<void> bucket_identity_;
        std::vector<EvictionCandidate> candidates_;
    };

    /**
     * @brief Freeze an eligible bucket and return its live entries.
     *
     * Watermark eviction selects the coldest eligible bucket. The dedicated
     * low-utilization entry point restricts selection to sparse buckets.
     * Returns an empty transaction when nothing can be evicted.
     */
    PendingEviction PrepareEviction();

    /**
     * @brief Prepare one cold bucket regardless of byte watermarks.
     *
     * Used only after allocation reports that the bucket-count limit has been
     * reached. It allows the master to reclaim one bucket and retry without
     * turning low-utilization bucket tails into a permanent allocation
     * deadlock.
     */
    PendingEviction PrepareEvictionForAllocationFailure();

    /**
     * @brief Freeze one non-active bucket whose live utilization is below the
     * supplied threshold.
     *
     * The caller must still validate the returned candidates with the master
     * before committing the eviction.
     */
    PendingEviction PrepareEvictionForLowUtilization(double threshold);

    /**
     * @brief Freeze one specific bucket after its data file is confirmed missing.
     */
    PendingEviction PrepareInvalidation(int64_t bucket_id);

    bool HasBucket(int64_t bucket_id) const;
    bool IsBucketEvicting(int64_t bucket_id) const;

    /**
     * @brief Check whether the bucket data file exists on the master's DFS.
     *
     * The error result is preserved so callers can ask the client to retry
     * instead of treating an inconclusive check as a missing file.
     */
    tl::expected<bool, ErrorCode> IsBucketDataFilePresent(
        int64_t bucket_id) const;

    class EvictedBucket {
       public:
        EvictedBucket() = default;
        EvictedBucket(const EvictedBucket&) = delete;
        EvictedBucket& operator=(const EvictedBucket&) = delete;
        EvictedBucket(EvictedBucket&&) = default;
        EvictedBucket& operator=(EvictedBucket&&) = default;

       private:
        friend class ImmutableBucketAllocator;
        friend class test::ImmutableBucketAllocatorTestPeer;
        int64_t bucket_id_ = -1;
        std::shared_ptr<void> identity_;
    };

    // Logical commit does no I/O and keeps the quota reserved. The caller then
    // removes matching replicas and transfers the token to deletion or
    // deferral.
    tl::expected<EvictedBucket, ErrorCode> CommitEvictionLogical(
        PendingEviction&& pending);
    tl::expected<void, ErrorCode> DeleteEvictedBucket(EvictedBucket&& bucket);
    tl::expected<void, ErrorCode> EnqueueDeleteEvictedBucket(
        EvictedBucket&& bucket);
    bool WaitForAnyAsyncDeleteCompletion(std::chrono::milliseconds timeout);
    void DeferDeletion(EvictedBucket&& bucket,
                       std::chrono::system_clock::time_point not_before);
    size_t RetryFailedEvictions();

    // Convenience for callers with no external metadata or outstanding leases.
    // Returns true only after physical deletion releases the quota.
    bool CommitEviction(PendingEviction&& pending);

    /**
     * @brief Reject the eviction and return the bucket to service unchanged.
     *
     * Used when the master declined the candidates. The bucket goes back at the
     * warm end of the LRU so the next round can reach a different candidate
     * instead of re-offering this one forever.
     */
    void AbortEviction(PendingEviction&& pending);

    /**
     * @brief Write the `.meta` file of every bucket whose state is dirty.
     *
     * The hot paths - BatchAllocate, MarkCommitted, Free - only update memory
     * and mark the bucket dirty, because the master calls `Free()` while
     * holding a metadata shard lock and DFS I/O must never happen under that
     * lock. This method performs the deferred writes, so it must be called with
     * no master lock held: the master's DFS maintenance tick drives it, and the
     * destructor runs it once more so a clean shutdown leaves no unwritten
     * metadata.
     *
     * @return the number of buckets whose metadata was made durable.
     */
    size_t FlushDirtyMetadata();

    // True when this allocator can refresh sealed bucket mtimes. Flushing is
    // already gated on bucket recovery, so this only encodes whether the
    // private provider is present and the write-context switch is on.
    bool MtimeRefreshOnSeal() const {
        return provider_seal_notification_enabled_.load(
            std::memory_order_acquire);
    }

    /**
     * @brief Number of buckets currently tracked (test/metrics helper).
     */
    size_t GetBucketCount() const;

    struct BucketIdSnapshot {
        uint64_t version = 0;
        std::vector<int64_t> bucket_ids;
    };
    std::shared_ptr<const BucketIdSnapshot> GetBucketIdSnapshot() const;

    /**
     * @brief Stop tracking a bucket whose data file is already missing, but
     * only if it still has no live allocations.
     *
     * @return True when the bucket was empty and removed, or was already no
     * longer tracked. False when it currently contains live data.
     */
    bool DiscardMissingBucketIfEmpty(int64_t bucket_id);

    /**
     * @brief Bucket id an existing key currently lives in, if any.
     */
    std::optional<int64_t> GetBucketIdForKey(const std::string& key) const;

    // Test-only synchronization point for exercising retirement while a
    // synchronous bucket creation is outside pool_mutex_. Install before
    // starting the allocating thread and do not replace it concurrently.
    void SetBeforeBucketPreallocateHookForTesting(std::function<void()> hook) {
        before_bucket_preallocate_hook_for_testing_ = std::move(hook);
    }

    static std::string FormatBucketId(int64_t bucket_id);

   private:
    friend class PendingEviction;
    friend class test::ImmutableBucketAllocatorTestPeer;

    void PublishBucketIdSnapshotLocked();

    // Shared implementation for watermark-driven and allocation-failure-driven
    // eviction. The latter bypasses only the watermark gate and still observes
    // active/frozen state plus the master's full validation protocol.
    PendingEviction PrepareEvictionInternal(
        bool force_one, double low_utilization_threshold = -1.0);
    PendingEviction PrepareInvalidationInternal(int64_t bucket_id);
    bool DeleteFailureBacklogFull(bool force_one = false) const;

    // Shared implementation of AbortEviction. `demote` distinguishes an
    // explicit master rejection (return the bucket at the warm end so the scan
    // can move on) from a transaction dropped without a verdict by the
    // destructor or move assignment (restore its cold position).
    void AbortEviction(PendingEviction&& pending, bool demote);

    struct BucketEntry {
        BucketEntry() = default;
        BucketEntry(uint64_t entry_offset_in, uint64_t key_size_in,
                    uint64_t value_size_in, uint64_t reserved_size_in,
                    uint64_t generation_in, BucketEntryState state_in) noexcept
            : entry_offset(entry_offset_in),
              key_size(key_size_in),
              value_size(value_size_in),
              reserved_size(reserved_size_in),
              generation(generation_in),
              state(static_cast<int32_t>(state_in)) {}

        uint64_t entry_offset = 0;
        uint64_t key_size = 0;
        uint64_t value_size = 0;
        uint64_t reserved_size = 0;
        uint64_t generation = 0;
        std::atomic<int32_t> state{
            static_cast<int32_t>(BucketEntryState::PENDING)};
    };

    struct BucketState {
        int64_t bucket_id = 0;
        uint64_t capacity = 0;
        mutable std::shared_mutex mutex;
        // Irreversible membership gate for request-local cached references.
        std::atomic<bool> detached{false};
        std::atomic<uint64_t> append_offset{0};
        // Bytes reserved by entries that are still live (PENDING or
        // COMMITTED). A failed PutStart must Free() its PENDING entry before
        // this value can represent reclaimable live capacity.
        std::atomic<uint64_t> live_bytes{0};
        std::atomic<uint64_t> pending_entries{0};
        std::atomic<int64_t> last_access_ns{0};
        std::atomic<int64_t> last_lru_touch_ns{0};
        // Set between PrepareEviction and Commit/Abort. A frozen bucket
        // accepts no new allocations and cannot be selected again.
        std::atomic<bool> frozen{false};
        // Logical eviction is irreversible; keep this state in buckets_ until
        // both files are deleted. An unset deadline awaits the master's
        // verdict.
        std::atomic<bool> evicting{false};
        std::atomic<bool> delete_in_flight{false};
        std::optional<std::chrono::system_clock::time_point> delete_after;
        std::chrono::steady_clock::time_point delete_retry_after{};
        uint8_t delete_failures = 0;
        // A ready bucket owns a fully preallocated data file but has never
        // accepted an allocation. Ready buckets are absent from the LRU.
        std::atomic<bool> ready{false};
        // True once the bucket has been sealed (it is no longer the active
        // bucket), which is when its `.meta` file starts to exist.
        std::atomic<bool> sealed{false};
        // Set when the in-memory state differs from what the `.meta` file
        // holds, cleared once the file has been rewritten. Only meaningful for
        // a sealed bucket: an unsealed one is deliberately not persisted at
        // all.
        std::atomic<bool> meta_dirty{false};
        // Set when a sealed bucket needs provider finalization.
        std::atomic<bool> mtime_dirty{false};
        // Tombstoned entries, kept for eviction bookkeeping.
        std::atomic<uint64_t> tombstones{0};
        // Must remain a node-based std::unordered_map so rehashes never move
        // std::string keys (including <=15B SSO strings) referenced by
        // key_index_.
        std::unordered_map<std::string, BucketEntry> entries;
    };

    struct BucketCreationReservation {
        int64_t bucket_id = -1;
    };

    // --- helpers ---

    std::string BucketDataPath(int64_t bucket_id) const;
    std::string BucketMetaPath(int64_t bucket_id) const;

    // Copies the `BucketPtr` for `bucket_id` under `shared_lock(buckets_mutex_)`
    // and releases `buckets_mutex_` immediately.
    BucketPtr FindBucket(int64_t bucket_id) const;
    BucketPtr FindRequestBucket(int64_t bucket_id);
    bool UpdateAccessImmediate(const std::string& key,
                               const DistributedFSDescriptor& descriptor);
    static thread_local BatchScope* batch_scope_;

    // Serializes `bucket` into a PersistedBucketMetadata snapshot. Taken under
    // `shared_lock(bucket.mutex)`; the file write happens outside it.
    PersistedBucketMetadata SnapshotLocked(const BucketState& bucket) const;

    // Overwrites `bucket_id`'s single `.meta` file in place and syncs it.
    tl::expected<void, ErrorCode> PersistMetadata(
        const PersistedBucketMetadata& snapshot);

    // Marks `bucket` as needing its `.meta` file (re)written. A bucket that is
    // still active is never persisted, so the flag is only set once sealed.
    void MarkMetaDirty(BucketState& bucket) const;

    // Seals the currently active bucket - it stops accepting allocations - and
    // marks it for persistence. Requires `pool_mutex_`, without `buckets_mutex_`
    // or any `BucketState::mutex`.
    void SealActiveBucketLocked();

    // Synchronous compatibility path used only when ready_bucket_target_ is 0.
    // Reserves identity under `pool_mutex_`, preallocates outside it, then
    // publishes the bucket as active without rolling back the monotonic id.
    tl::expected<BucketPtr, ErrorCode> CreateBucketUnlocked(
        std::unique_lock<std::mutex>& pool_lock);

    bool CanReserveBucketCreationLocked() const;
    std::optional<BucketCreationReservation> ReserveBucketCreationLocked();
    void FinishBucketCreationLocked(bool synchronous);
    void RollbackBucketPublicationLocked(int64_t bucket_id,
                                         const BucketPtr& bucket);
    size_t EffectiveReadyTargetLocked() const;
    BucketPtr PromoteReadyBucketLocked();
    bool ActiveBucketHasSpaceLocked(uint64_t required,
                                    BucketPtr* bucket = nullptr,
                                    uint64_t allocation_alignment = 0) const;
    bool BucketHasSpaceLocked(const BucketState& bucket, uint64_t required,
                              uint64_t allocation_alignment = 0) const;
    void RequestRefillLocked();
    void RecordBucketCreationFailureLocked(ErrorCode error);
    void BucketCreateWorker();
    void BucketDeleteWorker();
    void WaitForPendingAsyncDeletes();
    void StopBucketWorkers();
    std::mutex& MetadataIoStripe(int64_t bucket_id);

    // One-shot background sweep that reclaims the bucket files recorded by the
    // disabled-recovery scan. Their ids are all below `next_bucket_id_`, so no
    // bucket this process creates reuses a name in the list. Joined by
    // StopBucketWorkers() before the fs adapter shuts down.
    void LegacyCleanupWorker(std::vector<int64_t> bucket_ids);
    std::vector<int64_t> DetachReadyBucketsLocked();
    void UpdateBucketPoolMetricsLocked() const;

    // Ensures an active bucket exists with at least `required` bytes free.
    // Pool waits share the batch deadline. Synchronous filesystem creation and
    // metadata flushes are not interrupted by this deadline. `batch_timeout_ms`
    // is the budget BatchAllocate snapshotted when it computed `deadline`; the
    // timeout log reports it so the message matches the wait that actually
    // happened, even if the tunable value changed mid-batch.
    // Acquires `pool_mutex_` internally and returns with no locks held.
    tl::expected<BucketPtr, ErrorCode> EnsureActiveBucket(
        uint64_t required, std::chrono::steady_clock::time_point deadline,
        uint64_t allocation_alignment, int64_t batch_timeout_ms);

    // Asks the private DFS extension where this batch should start and applies
    // the answer while holding `bucket_lock` (`unique_lock(bucket->mutex)`).
    // If placement requires rolling over to a replacement bucket, releases
    // `bucket_lock`, acquires the replacement via `EnsureActiveBucket`, and
    // locks the replacement exclusively.
    tl::expected<BucketPtr, ErrorCode> ApplyBatchPlacement(
        BucketPtr bucket, std::unique_lock<std::shared_mutex>& bucket_lock,
        uint64_t object_size, std::chrono::steady_clock::time_point deadline,
        int64_t batch_timeout_ms);

    // A boundary ActiveBucketHasSpaceLocked can honor: a power of two at least
    // as large as the entry alignment, no larger than the bucket, and an exact
    // divisor of the bucket capacity. Any other value would make the active
    // bucket look permanently full.
    bool IsUsableBatchAlignment(uint64_t placement_alignment) const;

    /**
     * Record what the extension reported, once per process.
     */
    void ReportBatchAlignment(uint64_t reported_alignment, bool applied);

    void TouchLru(int64_t bucket_id, int64_t now_ns,
                  const BucketState* bucket = nullptr);
    void TouchLruLocked(int64_t bucket_id, int64_t now_ns,
                        const BucketState* bucket = nullptr);
    void RemoveFromLru(int64_t bucket_id);
    void RemoveFromLruLocked(int64_t bucket_id);
    bool IsLowUtilization(const BucketState& bucket, double threshold) const;
    void TrackLowUtilization(const BucketState& bucket, bool front = false);
    void TrackLowUtilizationLocked(const BucketState& bucket,
                                   bool front = false);
    void RemoveFromLowUtilization(int64_t bucket_id);
    void RemoveFromLowUtilizationLocked(int64_t bucket_id);

    // Applies one reservation to `bucket` under `unique_lock(bucket.mutex)`.
    tl::expected<DistributedFSDescriptor, ErrorCode> ReserveInBucketLocked(
        BucketState& bucket, const std::string& key, uint64_t size);

    // Rolls a reservation back out of `bucket` under `unique_lock(bucket.mutex)`.
    void UnreserveInBucketLocked(BucketState& bucket, const std::string& key,
                                 const DistributedFSDescriptor& descriptor);

    // Matches `descriptor` against the entry for `key` inside `bucket` under
    // `shared_lock(bucket.mutex)` (or `unique_lock`). Returns nullptr when stale.
    BucketEntry* FindMatchingEntryInBucketLocked(
        BucketState& bucket, const std::string& key,
        const DistributedFSDescriptor& desc, bool verify_key_index = true);

    tl::expected<void, ErrorCode> RecoverFromDisk(bool recover_metadata);

    void DeleteBucketFiles(int64_t bucket_id);

    uint64_t UsedBytesLocked() const;

    std::string fsdir_;
    std::string fs_adapter_type_;
    std::unique_ptr<FileSystemAdapter> fs_adapter_;

    uint64_t bucket_capacity_ = 0;
    uint64_t alignment_ = 4096;
    // One-shot report for the batch boundary: the first non-zero boundary the
    // extension reports is logged, either as applied or as unusable. A busy
    // master does not repeat it.
    std::atomic<bool> batch_alignment_logged_{false};
    // Written under pool_mutex_ and read lock-free by GetTotalCapacity().
    std::atomic<int64_t> max_bucket_count_{0};
    size_t ready_bucket_target_ = 4;
    size_t bucket_create_concurrency_ = 2;
    size_t bucket_delete_concurrency_ = 8;
    // Snapshotted at the start of each BatchAllocate so an in-flight batch
    // keeps one deadline; updates are applied under pool_mutex_.
    std::atomic<int64_t> bucket_allocation_timeout_ms_{25000};

    bool eviction_enabled_ = true;
    double eviction_high_watermark_ = 0.9;
    double eviction_low_watermark_ = 0.7;
    double low_utilization_threshold_ = 0.0;
    // The getter is lock-free; updates themselves are applied under pool_mutex_.
    std::atomic<int64_t> eviction_check_interval_seconds_{5};
    // Number of bucket creation workers started at Init(). Zero means the
    // synchronous creation path is the only one available, so
    // ready_bucket_target cannot be re-enabled at runtime.
    std::atomic<size_t> bucket_create_worker_count_{0};
    std::atomic<bool> provider_seal_notification_enabled_{false};
    bool bucket_recovery_enabled_ = false;
    // Level 1: Serializes `.meta` writes and eviction deletion per bucket stripe
    // while allowing retirement to take an exclusive root barrier.
    static constexpr size_t kMetadataIoStripeCount = 64;
    std::shared_mutex metadata_io_root_mutex_;
    std::array<std::mutex, kMetadataIoStripeCount> metadata_io_stripes_;
    // Level 2: Pool and lifecycle mutex.
    mutable std::mutex pool_mutex_;
    std::deque<int64_t> ready_bucket_ids_;
    std::deque<EvictedBucket> delete_queue_;
    size_t bucket_creations_in_flight_ = 0;
    size_t async_deletes_in_flight_ = 0;
    std::atomic<uint64_t> async_delete_bytes_{0};
    uint64_t async_delete_completion_seq_ = 0;
    size_t waiting_allocators_ = 0;
    bool synchronous_creation_in_flight_ = false;
    bool stop_bucket_workers_ = false;
    size_t initialization_creations_remaining_ = 0;
    uint64_t bucket_creation_failure_sequence_ = 0;
    ErrorCode last_bucket_creation_error_ = ErrorCode::OK;
    std::chrono::steady_clock::time_point bucket_creation_retry_after_{};
    std::chrono::seconds bucket_creation_retry_delay_{1};
    std::condition_variable bucket_pool_cv_;
    std::condition_variable delete_cv_;
    std::vector<std::thread> bucket_create_workers_;
    std::vector<std::thread> bucket_delete_workers_;
    // One-shot sweep of legacy bucket files, spawned only when metadata
    // recovery is disabled. Joined by StopBucketWorkers().
    std::thread legacy_cleanup_worker_;
    std::function<void()> before_bucket_preallocate_hook_for_testing_;

    enum class RetirementAllocation { kRetiredKeyShards, kReplacement };
    using RetirementAllocationHook = std::function<void(RetirementAllocation)>;
    // The test owns the hook and keeps it alive until recovery has stopped.
    std::atomic<const RetirementAllocationHook*>
        retirement_allocation_hook_for_testing_{nullptr};

    // Level 5: Key index with a shared_mutex per shard. It uses the same
    // build-time shard count as the master metadata route.
    class ShardedKeyIndex {
        friend class test::ImmutableBucketAllocatorTestPeer;

       public:
        static constexpr size_t kShards = kDefaultDfsHashStripeCount;
        static_assert(kShards > 0 && (kShards & (kShards - 1)) == 0,
                      "kShards must be a positive power of two");

        using ShardMap = std::unordered_map<std::string_view, int64_t,
                                            TransparentStringHash,
                                            std::equal_to<>>;

        struct Shard {
            mutable std::shared_mutex lock;
            ShardMap map;
            std::atomic<bool> shrink_pending{false};
        };

        template <typename Apply>
        bool EraseIfMatchesAndApply(std::string_view key, int64_t bucket_id,
                                    Apply&& apply) {
            // The caller holds the bucket lock; apply must not acquire LRU or
            // any earlier-level lock, and must not perform I/O.
            auto& shard = shards_[ShardIndex(key)];
            std::unique_lock<std::shared_mutex> lock(shard.lock);
            auto it = shard.map.find(key);
            if (it == shard.map.end() || it->second != bucket_id || !apply()) {
                return false;
            }
            shard.map.erase(it);
            RequestShrink(shard);
            return true;
        }

        void ShrinkPending() {
            size_t processed = 0;
            for (size_t scanned = 0; scanned < kShards && processed < 8;
                 ++scanned) {
                auto& shard = shards_[shrink_cursor_.fetch_add(
                                          1, std::memory_order_relaxed) %
                                      kShards];
                if (!shard.shrink_pending.exchange(false,
                                                   std::memory_order_acq_rel))
                    continue;
                std::unique_lock<std::shared_mutex> lock(shard.lock);
                ShrinkBucketsIfSparse(shard.map);
                ++processed;
            }
        }

        void Clear() {
            for (auto& shard : shards_) {
                std::unique_lock<std::shared_mutex> lock(shard.lock);
                shard.map.clear();
            }
        }

        void SwapOut(std::vector<ShardMap>& out) {
            for (size_t i = 0; i < kShards; ++i) {
                std::unique_lock<std::shared_mutex> lock(shards_[i].lock);
                out[i].swap(shards_[i].map);
            }
        }

        std::optional<int64_t> FindBucket(std::string_view key) const {
            const auto& shard = shards_[ShardIndex(key)];
            std::shared_lock<std::shared_mutex> lock(shard.lock);
            auto it = shard.map.find(key);
            if (it == shard.map.end()) return std::nullopt;
            return it->second;
        }

        bool Contains(std::string_view key) const {
            const auto& shard = shards_[ShardIndex(key)];
            std::shared_lock<std::shared_mutex> lock(shard.lock);
            return shard.map.find(key) != shard.map.end();
        }

        void InsertOrAssign(std::string_view key, int64_t bucket_id) {
            auto& shard = shards_[ShardIndex(key)];
            std::unique_lock<std::shared_mutex> lock(shard.lock);
            shard.map.insert_or_assign(key, bucket_id);
        }

        // Atomically claims `key` for `bucket_id` only if absent from the
        // index. Returns std::nullopt when claimed, or the existing owner's
        // bucket_id without overwriting when already present.
        std::optional<int64_t> TryClaim(std::string_view key,
                                        int64_t bucket_id) {
            auto& shard = shards_[ShardIndex(key)];
            std::unique_lock<std::shared_mutex> lock(shard.lock);
            auto [it, inserted] = shard.map.try_emplace(key, bucket_id);
            if (inserted) return std::nullopt;
            return it->second;
        }

        bool EraseIfMatches(std::string_view key, int64_t bucket_id) {
            auto& shard = shards_[ShardIndex(key)];
            std::unique_lock<std::shared_mutex> lock(shard.lock);
            auto it = shard.map.find(key);
            if (it == shard.map.end() || it->second != bucket_id) {
                return false;
            }
            shard.map.erase(it);
            ShrinkBucketsIfSparse(shard.map);
            return true;
        }

        void BatchEraseIfMatches(
            int64_t bucket_id,
            const std::vector<EvictionCandidate>& candidates) {
            if (candidates.empty()) return;
            std::vector<std::pair<size_t, std::string_view>> grouped;
            grouped.reserve(candidates.size());
            for (const auto& candidate : candidates) {
                grouped.emplace_back(ShardIndex(candidate.key),
                                     std::string_view(candidate.key));
            }
            std::sort(grouped.begin(), grouped.end(),
                      [](const auto& lhs, const auto& rhs) {
                          return lhs.first < rhs.first;
                      });
            size_t pos = 0;
            while (pos < grouped.size()) {
                const size_t shard_idx = grouped[pos].first;
                size_t end = pos + 1;
                while (end < grouped.size() &&
                       grouped[end].first == shard_idx) {
                    ++end;
                }
                auto& shard = shards_[shard_idx];
                std::unique_lock<std::shared_mutex> lock(shard.lock);
                bool erased_any = false;
                for (size_t i = pos; i < end; ++i) {
                    auto it = shard.map.find(grouped[i].second);
                    if (it != shard.map.end() && it->second == bucket_id) {
                        shard.map.erase(it);
                        erased_any = true;
                    }
                }
                if (erased_any) RequestShrink(shard);
                pos = end;
            }
        }

       private:
        static void RequestShrink(Shard& shard) {
            if (shard.map.bucket_count() > kShrinkMinBucketCount &&
                shard.map.size() < shard.map.bucket_count() / 4) {
                shard.shrink_pending.store(true, std::memory_order_release);
            }
        }

        static size_t ShardIndex(std::string_view key) noexcept {
            return TransparentStringHash{}(key) & (kShards - 1);
        }

        std::vector<Shard> shards_ = std::vector<Shard>(kShards);
        std::atomic<size_t> shrink_cursor_{0};
    };

    void SyncBucketCountLocked() noexcept {
        bucket_count_.store(buckets_.size(), std::memory_order_release);
    }

    void AddUsedBytes(uint64_t bytes) noexcept {
        total_used_bytes_.fetch_add(bytes, std::memory_order_acq_rel);
    }

    void SubUsedBytes(uint64_t bytes) noexcept {
        total_used_bytes_.fetch_sub(bytes, std::memory_order_acq_rel);
    }

    // Level 3: Guards `buckets_` map and snapshot publication.
    mutable std::shared_mutex buckets_mutex_;
    std::unordered_map<int64_t, BucketPtr> buckets_;
    std::atomic<size_t> bucket_count_{0};
    // Non-owning views into BucketState::entries keys; must stay declared
    // after buckets_ so key_index_ is destroyed before the owning nodes.
    ShardedKeyIndex key_index_;
    int64_t next_bucket_id_ = 0;
    // Written under pool_mutex_; read lock-free in UpdateAccess fast path.
    std::atomic<int64_t> active_bucket_id_{-1};
    std::atomic<uint64_t> next_generation_{1};
    std::atomic<uint64_t> total_used_bytes_{0};
    std::atomic<size_t> evicting_bucket_count_{0};
    std::atomic<size_t> failed_delete_bucket_count_{0};
    // Once the high watermark is crossed, keep evicting until usage falls
    // below the low watermark; protected buckets may make that span several
    // prepare/resolve rounds. Guarded by pool_mutex_.
    bool eviction_active_ = false;

    // Level 6: Pure leaf lock guarding LRU and low-utilization lists/indices.
    mutable std::mutex lru_mutex_;
    std::list<int64_t> lru_list_;
    std::unordered_map<int64_t, std::list<int64_t>::iterator> lru_index_;
    std::optional<int64_t> lru_scan_next_;
    std::optional<int64_t> low_utilization_scan_next_;
    // Sealed, non-frozen, non-evicting buckets below low_utilization_threshold_.
    // Scanned from the front; newly sparse and rejected (demoted) buckets join
    // the back so rejected candidates do not starve other sparse buckets.
    std::list<int64_t> low_utilization_buckets_;
    std::unordered_map<int64_t, std::list<int64_t>::iterator>
        low_utilization_index_;

    std::vector<RecoveredReplica> recovered_replicas_;

    std::shared_ptr<const BucketIdSnapshot> bucket_id_snapshot_;
    std::atomic<uint64_t> bucket_snapshot_version_{0};

    std::atomic<bool> initialized_{false};
};

}  // namespace mooncake
