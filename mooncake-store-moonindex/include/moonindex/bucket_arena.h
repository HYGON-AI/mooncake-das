#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <optional>
#include <string_view>
#include <type_traits>
#include <vector>

#include "moonindex/types.h"

namespace mooncake::moonindex {

constexpr uint8_t kRecordFlagHasChecksum = 0x01;
constexpr size_t kBucketRecordAlignment = 8;

// Compact 32-byte naturally aligned record header stored in BucketArena,
// immediately followed by key_len bytes of the full ObjectKey.
struct alignas(8) BucketRecordHeader {
    uint64_t offset = 0;
    union TimeOrCrc {
        uint64_t put_start_time_s;
        uint32_t crc32c;
    } time_or_crc{0};
    uint32_t bucket_id = 0;
    uint32_t object_size = 0;
    uint16_t key_len = 0;
    uint8_t state = static_cast<uint8_t>(BucketEntryState::PENDING);
    uint8_t flags = 0;
    uint32_t hash_tag = 0;

    BucketEntryState State() const {
        return static_cast<BucketEntryState>(state);
    }
    bool IsPending() const { return State() == BucketEntryState::PENDING; }
    bool IsCommitted() const { return State() == BucketEntryState::COMMITTED; }

    uint64_t PutStartTimeSec() const { return time_or_crc.put_start_time_s; }

    bool HasChecksum() const { return (flags & kRecordFlagHasChecksum) != 0; }
    std::optional<uint32_t> Checksum() const {
        if (!HasChecksum()) {
            return std::nullopt;
        }
        return time_or_crc.crc32c;
    }

    // Must be called while holding the key stripe lock.
    void MarkCommitted(std::optional<uint32_t> checksum) {
        state = static_cast<uint8_t>(BucketEntryState::COMMITTED);
        time_or_crc.put_start_time_s = 0;
        if (checksum.has_value()) {
            time_or_crc.crc32c = *checksum;
            flags |= kRecordFlagHasChecksum;
        } else {
            flags &= static_cast<uint8_t>(~kRecordFlagHasChecksum);
        }
    }

    std::string_view KeyView() const {
        return std::string_view(
            reinterpret_cast<const char*>(this) + sizeof(BucketRecordHeader),
            key_len);
    }
};

static_assert(sizeof(BucketRecordHeader) == 32);
static_assert(alignof(BucketRecordHeader) == 8);
static_assert(std::is_standard_layout_v<BucketRecordHeader>);
static_assert(std::is_trivially_copyable_v<BucketRecordHeader>);
static_assert(offsetof(BucketRecordHeader, offset) == 0);
static_assert(offsetof(BucketRecordHeader, time_or_crc) == 8);
static_assert(offsetof(BucketRecordHeader, bucket_id) == 16);
static_assert(offsetof(BucketRecordHeader, object_size) == 20);
static_assert(offsetof(BucketRecordHeader, key_len) == 24);
static_assert(offsetof(BucketRecordHeader, state) == 26);
static_assert(offsetof(BucketRecordHeader, flags) == 27);
static_assert(offsetof(BucketRecordHeader, hash_tag) == 28);

constexpr size_t BucketRecordStride(size_t key_len) {
    return (sizeof(BucketRecordHeader) + key_len +
            (kBucketRecordAlignment - 1)) &
           ~(kBucketRecordAlignment - 1);
}

constexpr size_t kMinBucketSlabSize = BucketRecordStride(kMaxObjectKeyLength);
constexpr size_t kDefaultBucketSlabSize = 2ULL * 1024 * 1024;
constexpr size_t kDefaultMaxCachedSlabs = 64;

struct BucketSlabPoolStats {
    size_t slab_size = 0;
    uint64_t active_slabs = 0;
    uint64_t cached_slabs = 0;
    uint64_t active_bytes = 0;
    uint64_t cached_bytes = 0;
    uint64_t total_bytes = 0;
    uint64_t os_allocated_slabs_total = 0;
    uint64_t os_unmapped_slabs_total = 0;
    uint64_t reclaimed_bytes_total = 0;
};

// Thread-safe fixed-size Slab allocator backed by OS virtual memory (mmap/
// munmap on POSIX) with a bounded free-list cache to prevent heap
// fragmentation and ensure RSS returns promptly after bucket retirement.
class BucketSlabPool {
   public:
    struct Options {
        size_t slab_size = kDefaultBucketSlabSize;
        size_t max_cached_slabs = kDefaultMaxCachedSlabs;
    };

    BucketSlabPool();
    explicit BucketSlabPool(Options options);
    ~BucketSlabPool();

    BucketSlabPool(const BucketSlabPool&) = delete;
    BucketSlabPool& operator=(const BucketSlabPool&) = delete;

    static size_t SystemPageSize();
    static bool IsValidSlabSize(size_t slab_size);

    bool IsValid() const { return valid_; }
    size_t SlabSize() const { return slab_size_; }
    size_t MaxCachedSlabs() const { return max_cached_slabs_; }

    std::byte* Acquire();
    void ReleaseBatch(std::vector<std::byte*>& slabs);
    size_t TrimCache(size_t target_cached_slabs = 0);

    uint64_t ActiveSlabBytes() const {
        return active_slabs_.load(std::memory_order_relaxed) * slab_size_;
    }
    uint64_t CachedSlabBytes() const {
        return cached_slabs_.load(std::memory_order_relaxed) * slab_size_;
    }
    uint64_t TotalSlabBytes() const {
        return ActiveSlabBytes() + CachedSlabBytes();
    }
    uint64_t ReclaimedBytesTotal() const {
        return reclaimed_bytes_total_.load(std::memory_order_relaxed);
    }
    BucketSlabPoolStats Stats() const;

   private:
    std::byte* AllocateRawSlab() const;
    void FreeRawSlab(std::byte* slab) const;

    const size_t slab_size_;
    const size_t max_cached_slabs_;
    const bool valid_;

    mutable std::mutex mutex_;
    std::vector<std::byte*> free_slabs_;

    std::atomic<uint64_t> active_slabs_{0};
    std::atomic<uint64_t> cached_slabs_{0};
    std::atomic<uint64_t> os_allocated_slabs_total_{0};
    std::atomic<uint64_t> os_unmapped_slabs_total_{0};
    std::atomic<uint64_t> reclaimed_bytes_total_{0};
};

// Per-bucket append-only arena storing 32 B headers + full keys in fixed-size
// Slabs. Appends are serialized by the owning AllocationLane while the bucket
// is ACTIVE; returned record pointers stay stable until ReleaseAll().
class BucketArena {
   public:
    explicit BucketArena(BucketSlabPool& pool);
    ~BucketArena();

    BucketArena(const BucketArena&) = delete;
    BucketArena& operator=(const BucketArena&) = delete;

    // Appends a PENDING record and returns a stable pointer until ReleaseAll().
    // Returns nullptr on invalid input or slab allocation failure.
    BucketRecordHeader* AppendPending(uint32_t bucket_id, uint64_t offset,
                                      uint32_t object_size,
                                      uint64_t put_start_time_s,
                                      uint32_t hash_tag, std::string_view key);

    // Iterates all records in append order. Callers must only invoke this
    // after the owning bucket has transitioned to RETIRING and drained all
    // in-flight admissions (or under exclusive ownership).
    template <typename Fn>
    void ForEachRecord(Fn&& fn) const {
        for (const auto& slab : slabs_) {
            size_t pos = 0;
            while (pos < slab.used) {
                const auto* header =
                    reinterpret_cast<const BucketRecordHeader*>(slab.base +
                                                                pos);
                fn(header);
                pos += BucketRecordStride(header->key_len);
            }
        }
    }

    // Returns all Slabs to the pool in one batch. Idempotent. Must only run
    // after every ObjectIndex reference to this arena has been removed.
    uint64_t ReleaseAll();

    uint64_t RecordCount() const {
        return record_count_.load(std::memory_order_relaxed);
    }
    uint64_t UsedBytes() const {
        return used_bytes_.load(std::memory_order_relaxed);
    }
    uint64_t SlabBytes() const {
        return slab_bytes_.load(std::memory_order_relaxed);
    }
    size_t SlabCount() const {
        return slab_count_.load(std::memory_order_relaxed);
    }

   private:
    struct Slab {
        std::byte* base = nullptr;
        size_t used = 0;
    };

    BucketSlabPool& pool_;
    std::vector<Slab> slabs_;

    std::atomic<uint64_t> record_count_{0};
    std::atomic<uint64_t> used_bytes_{0};
    std::atomic<uint64_t> slab_bytes_{0};
    std::atomic<size_t> slab_count_{0};
};

}  // namespace mooncake::moonindex
