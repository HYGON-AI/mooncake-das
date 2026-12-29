#pragma once

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <new>
#include <optional>
#include <shared_mutex>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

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

struct BatchPlacement {
    uint64_t offset = 0;
    uint64_t alignment = 0;  // Zero keeps compact placement.
    bool fits = false;
};

// Pure geometry under the key stripe lock, after checking for duplicates.
using BatchPlacementFn = BatchPlacement (*)(uint64_t tail, uint64_t capacity,
                                            uint64_t aligned_size);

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
        const std::shared_ptr<LocalBucket>& active_bucket,
        BatchPlacementFn place_batch = nullptr);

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

    // Batch read that validates and deduplicates keys, stages COMMITTED value
    // snapshots under shard shared locks without retaining pointers, then
    // reuses per-bucket admission decisions within the batch. Never exposes an
    // unadmitted snapshot. When now_s is set (Get semantics), fetches full
    // metadata and refreshes bucket last_hit_sec on admitted hits; when
    // std::nullopt (Exist semantics), checks existence without touching heat.
    // Preserves per-key lookup semantics (no whole-batch atomic snapshot).
    template <typename Item, typename Consume>
    ErrorCode ReadBatch(const std::vector<ObjectKey>& keys,
                        std::optional<uint64_t> now_s,
                        std::vector<Item>& out, Consume&& consume) const {
        return ReadBatchImpl(keys, now_s, out, std::forward<Consume>(consume),
                             [] {});
    }

    // Path A cleanup for a drained RETIRING/CLEANING bucket. Holds no bucket
    // lock; removes only pointers still referencing slots in bucket's Arena.
    // Callers may invoke bucket.Arena().ReleaseAll() once this returns with
    // valid_state == true.
    BucketCleanupStats CleanupRetiredBucket(const LocalBucket& bucket);

   private:
    friend class ObjectIndexTestPeer;

    // Copies COMMITTED value fields under the shard shared lock without
    // retaining pointers or locks. Zero bucket_id denotes miss. Never expose
    // staged snapshots before AdmitRead succeeds for their bucket_id.
    ObjectValueSnapshot StageRead(std::string_view key, uint64_t hash64,
                                  bool fetch_value) const;
    bool AdmitRead(uint32_t bucket_id, std::optional<uint64_t> now_s) const;

    template <typename Item, typename Consume, typename AfterStage>
    ErrorCode ReadBatchImpl(const std::vector<ObjectKey>& keys,
                            std::optional<uint64_t> now_s,
                            std::vector<Item>& out, Consume&& consume,
                            AfterStage&& after_stage) const {
        const size_t n = keys.size();
        if (n == 0) {
            return ErrorCode::INVALID_PARAMS;
        }
        // Gather immutable committed values before any admission. Within one
        // server epoch bucket IDs are never reused, and committed records
        // cannot be modified or independently deleted before bucket retirement.
        constexpr size_t kInlineRows = 128;
        constexpr size_t kInlineDedupMaxKeys = 512;
        constexpr size_t kInlineDedupSlots = 1024;
        struct StagedRow {
            ObjectValueSnapshot value;
            size_t first = 0;
        };
        StagedRow local_rows[kInlineRows];
        std::unique_ptr<StagedRow[]> heap_rows;
        StagedRow* rows = local_rows;
        if (n > kInlineRows) {
            heap_rows.reset(new (std::nothrow) StagedRow[n]);
            if (!heap_rows) {
                return ErrorCode::INTERNAL_ERROR;
            }
            rows = heap_rows.get();
        }

        const bool fetch_value = now_s.has_value();
        if (n <= kInlineDedupMaxKeys) {
            std::array<uint16_t, kInlineDedupSlots> positions{};
            for (size_t i = 0; i < n; ++i) {
                const auto& key = keys[i];
                if (key.empty() || key.size() > kMaxObjectKeyLength) {
                    return ErrorCode::INVALID_PARAMS;
                }
                const uint64_t h64 = HashKey64(key);
                size_t pos = static_cast<size_t>(h64) & (kInlineDedupSlots - 1);
                while (positions[pos] != 0 && keys[positions[pos] - 1] != key) {
                    pos = (pos + 1) & (kInlineDedupSlots - 1);
                }
                if (positions[pos] != 0) {
                    rows[i].first = positions[pos] - 1;
                    continue;
                }
                positions[pos] = static_cast<uint16_t>(i + 1);
                rows[i].first = i;
                rows[i].value = StageRead(key, h64, fetch_value);
            }
        } else {
            std::unordered_map<std::string_view, size_t> first;
            first.reserve(n);
            for (size_t i = 0; i < n; ++i) {
                const auto& key = keys[i];
                if (key.empty() || key.size() > kMaxObjectKeyLength) {
                    return ErrorCode::INVALID_PARAMS;
                }
                const auto [it, inserted] = first.try_emplace(key, i);
                rows[i].first = it->second;
                if (inserted) {
                    rows[i].value = StageRead(key, HashKey64(key), fetch_value);
                }
            }
        }

        after_stage();

        // Cache bucket admission strictly for this completed gather. Bounded
        // space; slot collisions trigger a fresh AdmitRead and overwrite,
        // never producing a false hit.
        constexpr size_t kDecisionSlots = 8;
        struct Decision {
            uint32_t bucket_id = 0;
            bool admitted = false;
        };
        Decision decisions[kDecisionSlots]{};

        const size_t base = out.size();
        out.reserve(base + n);
        for (size_t i = 0; i < n; ++i) {
            const StagedRow& row = rows[i];
            if (row.first != i) {
                out.push_back(out[base + row.first]);
                continue;
            }
            const uint32_t bucket_id = row.value.bucket_id;
            bool hit = false;
            if (bucket_id != 0) {
                Decision& slot = decisions[bucket_id & (kDecisionSlots - 1)];
                if (slot.bucket_id != bucket_id) {
                    slot.bucket_id = bucket_id;
                    slot.admitted = AdmitRead(bucket_id, now_s);
                }
                hit = slot.admitted;
            }
            const ErrorCode status =
                consume(hit ? &row.value : nullptr, out.emplace_back());
            if (status != ErrorCode::OK) {
                return status;
            }
        }
        return ErrorCode::OK;
    }

    static constexpr size_t kDefaultCleanupMaxOpsPerShardLock = 64;

    struct CleanupOptions {
        size_t max_workspace_bytes = 0;  // 0 uses allocator limit.
        size_t max_ops_per_lock = kDefaultCleanupMaxOpsPerShardLock;
    };

    struct CleanupCounters {
        bool used_fallback = false;
        size_t shards_visited = 0;
        size_t shard_lock_acquisitions = 0;
    };

    BucketCleanupStats CleanupRetiredBucketImpl(
        const LocalBucket& bucket, const CleanupOptions& options,
        CleanupCounters* counters = nullptr);
    void CleanupRetiredBucketPerRecord(const LocalBucket& bucket,
                                       BucketCleanupStats& stats,
                                       CleanupCounters* counters);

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
        size_t min_capacity_ = kMinCapacity;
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
