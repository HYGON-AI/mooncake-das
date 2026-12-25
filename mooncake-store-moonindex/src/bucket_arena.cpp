#include "moonindex/bucket_arena.h"

#include <cstring>
#include <new>
#include <utility>

#include <glog/logging.h>

#if defined(__linux__) || defined(__unix__)
#include <sys/mman.h>
#include <unistd.h>
#endif

namespace mooncake::moonindex {

namespace {

constexpr size_t kFallbackPageSize = 4096;

}  // namespace

size_t BucketSlabPool::SystemPageSize() {
#if defined(__linux__) || defined(__unix__)
    const long page_size = ::sysconf(_SC_PAGESIZE);
    if (page_size > 0) {
        return static_cast<size_t>(page_size);
    }
#endif
    return kFallbackPageSize;
}

bool BucketSlabPool::IsValidSlabSize(size_t slab_size) {
    const size_t page_size = SystemPageSize();
    return slab_size >= kMinBucketSlabSize && slab_size % page_size == 0;
}

BucketSlabPool::BucketSlabPool() : BucketSlabPool(Options{}) {}

BucketSlabPool::BucketSlabPool(Options options)
    : slab_size_(options.slab_size),
      max_cached_slabs_(options.max_cached_slabs),
      valid_(IsValidSlabSize(options.slab_size)) {
    if (!valid_) {
        LOG(ERROR) << "Invalid BucketSlabPool slab_size=" << slab_size_
                   << " (min=" << kMinBucketSlabSize
                   << ", page_size=" << SystemPageSize() << ")";
    }
}

BucketSlabPool::~BucketSlabPool() {
    TrimCache(0);
    const uint64_t leaked = active_slabs_.load(std::memory_order_relaxed);
    if (leaked != 0) {
        LOG(WARNING) << "BucketSlabPool destroyed with active_slabs=" << leaked;
    }
}

std::byte* BucketSlabPool::AllocateRawSlab() const {
#if defined(__linux__) || defined(__unix__)
    void* ptr = ::mmap(nullptr, slab_size_, PROT_READ | PROT_WRITE,
                       MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    if (ptr == MAP_FAILED) {
        return nullptr;
    }
    return static_cast<std::byte*>(ptr);
#else
    return static_cast<std::byte*>(
        ::operator new(slab_size_, std::align_val_t{SystemPageSize()},
                       std::nothrow));
#endif
}

void BucketSlabPool::FreeRawSlab(std::byte* slab) const {
    if (slab == nullptr) {
        return;
    }
#if defined(__linux__) || defined(__unix__)
    if (::munmap(slab, slab_size_) != 0) {
        PLOG(ERROR) << "munmap failed for BucketSlabPool slab_size="
                    << slab_size_;
    }
#else
    ::operator delete(slab, std::align_val_t{SystemPageSize()});
#endif
}

std::byte* BucketSlabPool::Acquire() {
    if (!valid_) {
        return nullptr;
    }
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (!free_slabs_.empty()) {
            std::byte* slab = free_slabs_.back();
            free_slabs_.pop_back();
            cached_slabs_.store(free_slabs_.size(), std::memory_order_relaxed);
            active_slabs_.fetch_add(1, std::memory_order_relaxed);
            return slab;
        }
    }
    std::byte* slab = AllocateRawSlab();
    if (slab == nullptr) {
        return nullptr;
    }
    os_allocated_slabs_total_.fetch_add(1, std::memory_order_relaxed);
    active_slabs_.fetch_add(1, std::memory_order_relaxed);
    return slab;
}

void BucketSlabPool::ReleaseBatch(std::vector<std::byte*>& slabs) {
    if (slabs.empty()) {
        return;
    }
    std::vector<std::byte*> to_unmap;
    uint64_t released_count = 0;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        for (std::byte* slab : slabs) {
            if (slab == nullptr) {
                continue;
            }
            ++released_count;
            if (free_slabs_.size() < max_cached_slabs_) {
                free_slabs_.push_back(slab);
            } else {
                to_unmap.push_back(slab);
            }
        }
        cached_slabs_.store(free_slabs_.size(), std::memory_order_relaxed);
        if (released_count > 0) {
            active_slabs_.fetch_sub(released_count, std::memory_order_relaxed);
            reclaimed_bytes_total_.fetch_add(released_count * slab_size_,
                                             std::memory_order_relaxed);
        }
    }
    slabs.clear();

    for (std::byte* slab : to_unmap) {
        FreeRawSlab(slab);
    }
    if (!to_unmap.empty()) {
        os_unmapped_slabs_total_.fetch_add(to_unmap.size(),
                                           std::memory_order_relaxed);
    }
}

size_t BucketSlabPool::TrimCache(size_t target_cached_slabs) {
    std::vector<std::byte*> to_unmap;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        while (free_slabs_.size() > target_cached_slabs) {
            to_unmap.push_back(free_slabs_.back());
            free_slabs_.pop_back();
        }
        cached_slabs_.store(free_slabs_.size(), std::memory_order_relaxed);
    }
    for (std::byte* slab : to_unmap) {
        FreeRawSlab(slab);
    }
    if (!to_unmap.empty()) {
        os_unmapped_slabs_total_.fetch_add(to_unmap.size(),
                                           std::memory_order_relaxed);
    }
    return to_unmap.size();
}

BucketSlabPoolStats BucketSlabPool::Stats() const {
    const uint64_t active = active_slabs_.load(std::memory_order_relaxed);
    const uint64_t cached = cached_slabs_.load(std::memory_order_relaxed);
    return BucketSlabPoolStats{
        .slab_size = slab_size_,
        .active_slabs = active,
        .cached_slabs = cached,
        .active_bytes = active * slab_size_,
        .cached_bytes = cached * slab_size_,
        .total_bytes = (active + cached) * slab_size_,
        .os_allocated_slabs_total =
            os_allocated_slabs_total_.load(std::memory_order_relaxed),
        .os_unmapped_slabs_total =
            os_unmapped_slabs_total_.load(std::memory_order_relaxed),
        .reclaimed_bytes_total =
            reclaimed_bytes_total_.load(std::memory_order_relaxed),
    };
}

BucketArena::BucketArena(BucketSlabPool& pool) : pool_(pool) {}

BucketArena::~BucketArena() { ReleaseAll(); }

BucketRecordHeader* BucketArena::AppendPending(
    uint32_t bucket_id, uint64_t offset, uint32_t object_size,
    uint64_t put_start_time_s, uint32_t hash_tag, std::string_view key) {
    if (!IsValidBucketId(bucket_id) || object_size == 0 || key.empty() ||
        key.size() > kMaxObjectKeyLength) {
        return nullptr;
    }
    const size_t stride = BucketRecordStride(key.size());
    if (!pool_.IsValid() || stride > pool_.SlabSize()) {
        return nullptr;
    }
    if (slabs_.empty() || pool_.SlabSize() - slabs_.back().used < stride) {
        std::byte* slab_mem = pool_.Acquire();
        if (slab_mem == nullptr) {
            return nullptr;
        }
        slabs_.push_back(Slab{slab_mem, 0});
        slab_count_.store(slabs_.size(), std::memory_order_relaxed);
        slab_bytes_.fetch_add(pool_.SlabSize(), std::memory_order_relaxed);
    }

    Slab& current = slabs_.back();
    std::byte* slot_mem = current.base + current.used;
    auto* header = new (slot_mem) BucketRecordHeader{};
    header->offset = offset;
    header->time_or_crc.put_start_time_s = put_start_time_s;
    header->bucket_id = bucket_id;
    header->object_size = object_size;
    header->key_len = static_cast<uint16_t>(key.size());
    header->state = static_cast<uint8_t>(BucketEntryState::PENDING);
    header->flags = 0;
    header->hash_tag = hash_tag;

    std::memcpy(slot_mem + sizeof(BucketRecordHeader), key.data(), key.size());
    const size_t raw_size = sizeof(BucketRecordHeader) + key.size();
    if (stride > raw_size) {
        std::memset(slot_mem + raw_size, 0, stride - raw_size);
    }

    current.used += stride;
    record_count_.fetch_add(1, std::memory_order_relaxed);
    used_bytes_.fetch_add(stride, std::memory_order_relaxed);
    return header;
}

uint64_t BucketArena::ReleaseAll() {
    if (slabs_.empty()) {
        return 0;
    }
    std::vector<std::byte*> raw_slabs;
    raw_slabs.reserve(slabs_.size());
    for (const auto& slab : slabs_) {
        raw_slabs.push_back(slab.base);
    }
    const uint64_t released_bytes = raw_slabs.size() * pool_.SlabSize();
    slabs_.clear();
    record_count_.store(0, std::memory_order_relaxed);
    used_bytes_.store(0, std::memory_order_relaxed);
    slab_bytes_.store(0, std::memory_order_relaxed);
    slab_count_.store(0, std::memory_order_relaxed);
    pool_.ReleaseBatch(raw_slabs);
    return released_bytes;
}

}  // namespace mooncake::moonindex
