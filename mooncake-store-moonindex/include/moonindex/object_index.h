#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <shared_mutex>
#include <string_view>

#include "moonindex/bucket_arena.h"
#include "moonindex/config.h"
#include "moonindex/error_code.h"
#include "moonindex/local_bucket_table.h"
#include "moonindex/rpc_types.h"

namespace mooncake::moonindex {

// Pure value snapshot copied out inside the key stripe lock; no raw
// BucketRecordHeader pointer ever escapes ObjectIndex.
struct ObjectValueSnapshot {
    uint32_t bucket_id = 0;
    uint64_t offset = 0;
    uint32_t object_size = 0;
    std::optional<uint32_t> checksum;

    bool operator==(const ObjectValueSnapshot&) const = default;
};

enum class ReserveStatus : uint8_t {
    kOk = 0,
    kAlreadyExists = 1,
    kNeedBucket = 2,
    kInvalidParams = 3,
    kArenaAllocFailed = 4,
};

struct ReservePendingResult {
    ReserveStatus status = ReserveStatus::kInvalidParams;
    uint32_t bucket_id = 0;
    uint64_t offset = 0;
    uint32_t object_size = 0;
    uint64_t aligned_size = 0;
    uint64_t put_start_time_s = 0;
};

struct BucketCleanupStats {
    uint64_t scanned = 0;
    uint64_t removed = 0;
    uint64_t skipped_superseded = 0;
    bool valid_state = false;
};

// Optional cumulative observations, updated once per batch or drained bucket.
struct IndexMetrics {
    std::atomic<uint64_t> lookup_batches{0};
    std::atomic<uint64_t> lookup_keys{0};
    std::atomic<uint64_t> lookup_ns{0};
    std::atomic<uint64_t> cleanup_batches{0};
    std::atomic<uint64_t> cleanup_scanned{0};
    std::atomic<uint64_t> cleanup_removed{0};
    std::atomic<uint64_t> cleanup_ns{0};
};

// Sharded concurrent in-memory directory mapping full ObjectKeys to stable
// BucketRecordHeader slots inside per-bucket BucketArenas.
//
// Concurrency invariants:
// 1. All raw BucketRecordHeader* dereferences happen strictly inside the key
//    stripe lock; foreground calls copy out value fields before unlocking.
// 2. Unidirectional lock order: foreground paths acquire
//    key stripe lock -> bucket shared admission (never two buckets at once).
// 3. Path A cleanup (CleanupRetiredBucket) never acquires any bucket lock or
//    admission and removes an entry only when the slot pointer still matches.
class ObjectIndex {
   public:
    // The optional metrics sink must outlive the index.
    // Throws std::invalid_argument on invalid initial_slots_per_shard or
    // std::bad_alloc if pre-reservation allocation fails.
    explicit ObjectIndex(LocalBucketTable& bucket_table,
                         size_t shard_count = kDefaultObjectIndexShards,
                         IndexMetrics* metrics = nullptr,
                         size_t initial_slots_per_shard = 0);
    ~ObjectIndex() = default;

    ObjectIndex(const ObjectIndex&) = delete;
    ObjectIndex& operator=(const ObjectIndex&) = delete;

    static bool IsValidShardCount(size_t shard_count);
    static bool IsValidInitialSlotsPerShard(size_t slots_per_shard);
    static uint64_t HashKey64(std::string_view key);

    size_t ShardCount() const { return shard_count_; }
    IndexMetrics* Metrics() const { return metrics_; }
    uint64_t EntryCount() const {
        return entry_count_.load(std::memory_order_relaxed);
    }
    uint64_t DirectoryBytes() const {
        return shard_count_ * sizeof(Shard) +
               directory_bytes_.load(std::memory_order_relaxed);
    }

    // Checks existing conflict under the key stripe lock and, if eligible,
    // appends a PENDING record into active_bucket's BucketArena and advances
    // its append_tail. Returns kNeedBucket without holding any lock if the
    // caller needs to seal/roll over active_bucket.
    ReservePendingResult ReservePending(
        std::string_view key, uint64_t object_size, uint64_t alignment,
        uint64_t now_s, uint32_t pending_ttl_ms,
        const std::shared_ptr<LocalBucket>& active_bucket);

    // Executes V2 END or REVOKE under the key stripe lock after verifying
    // PENDING state, exact (bucket_id, offset), and non-RETIRING bucket state.
    ErrorCode CompletePending(const BatchPutEndItem& item);

    // Single-hop read lookup. Copies metadata by value inside the stripe lock
    // and atomically refreshes the owning bucket's last_hit_sec on COMMITTED
    // hit in an ACTIVE/SEALED bucket.
    std::optional<ObjectValueSnapshot> Lookup(std::string_view key,
                                              uint64_t now_s) const;

    // Existence check for COMMITTED objects in ACTIVE/SEALED buckets. Never
    // updates bucket heat.
    bool Exists(std::string_view key) const;

    // Path A cleanup for a drained RETIRING/CLEANING bucket. Holds no bucket
    // lock; removes only pointers still referencing slots in bucket's Arena.
    // Callers may invoke bucket.Arena().ReleaseAll() once this returns with
    // valid_state == true.
    BucketCleanupStats CleanupRetiredBucket(const LocalBucket& bucket);

   private:
    // Compact open-addressing hash table storing only 8 B pointers plus 1 B
    // non-zero pre-filter tags (9 B/slot) with backward-shift deletion.
    class FlatSlotTable {
       public:
        static constexpr size_t kMinCapacity =
            kMinObjectIndexInitialSlotsPerShard;
        static constexpr size_t kMaxCapacity =
            kMaxObjectIndexInitialSlotsPerShard;
        static_assert(sizeof(BucketRecordHeader*) + sizeof(uint8_t) ==
                      kObjectIndexSlotBytes);

        bool InitSize(size_t initial_capacity, int64_t* delta_bytes_out);
        BucketRecordHeader* Find(uint32_t hash_tag, std::string_view key) const;
        bool EnsureInsertCapacity(int64_t* delta_bytes_out);
        bool UpsertNoThrow(uint32_t hash_tag, std::string_view key,
                           BucketRecordHeader* record);
        bool EraseExact(uint32_t hash_tag, const BucketRecordHeader* expected,
                        int64_t* delta_bytes_out);

        size_t AllocatedBytes() const {
            return capacity_ * (sizeof(BucketRecordHeader*) + sizeof(uint8_t));
        }

       private:
        static uint8_t MakeTag(uint32_t hash_tag) {
            const uint8_t tag = static_cast<uint8_t>(hash_tag >> 24);
            return tag == 0 ? uint8_t{1} : tag;
        }
        bool Rehash(size_t new_capacity, int64_t* delta_bytes_out);
        void MaybeShrink(int64_t* delta_bytes_out);

        std::unique_ptr<BucketRecordHeader*[]> slots_;
        std::unique_ptr<uint8_t[]> tags_;
        size_t capacity_ = 0;
        size_t size_ = 0;
    };

    struct alignas(64) Shard {
        mutable std::shared_mutex mutex;
        FlatSlotTable table;
    };

    static size_t NormalizeShardCount(size_t requested);
    size_t ShardIndex(uint64_t hash64) const {
        return static_cast<size_t>(hash64 >> 32) & shard_mask_;
    }
    static uint32_t HashTag(uint64_t hash64) {
        return static_cast<uint32_t>(hash64);
    }
    void AdjustDirectoryBytes(int64_t delta);

    LocalBucketTable& bucket_table_;
    IndexMetrics* const metrics_;
    const size_t shard_count_;
    const size_t shard_mask_;
    std::unique_ptr<Shard[]> shards_;
    std::atomic<uint64_t> entry_count_{0};
    std::atomic<uint64_t> directory_bytes_{0};
};

}  // namespace mooncake::moonindex
