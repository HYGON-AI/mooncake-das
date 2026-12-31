#include "moonindex/object_index.h"

#include <algorithm>
#include <bit>
#include <chrono>
#include <cstring>
#include <limits>
#include <new>
#include <stdexcept>
#include <utility>

#include "moonindex/bucket_entry_layout.h"

namespace mooncake::moonindex {
namespace {

struct CleanupLink {
    const BucketRecordHeader* record = nullptr;
    uint32_t next = 0;
};

struct CleanupScratch {
    static constexpr uint32_t kNoLink = std::numeric_limits<uint32_t>::max();

    std::vector<uint32_t> head;
    std::vector<uint32_t> touched_shards;
    std::vector<CleanupLink> links;

    void ResetTouched() noexcept {
        for (uint32_t shard_id : touched_shards) {
            head[shard_id] = kNoLink;
        }
        touched_shards.clear();
        links.clear();
    }
};

struct CleanupScratchGuard {
    CleanupScratch& scratch;
    ~CleanupScratchGuard() { scratch.ResetTouched(); }
};

bool PrepareCleanupScratch(CleanupScratch& scratch, size_t shard_count,
                           uint64_t expected_records,
                           size_t max_workspace_bytes) {
    if (shard_count == 0 || shard_count > CleanupScratch::kNoLink ||
        expected_records >= CleanupScratch::kNoLink) {
        return false;
    }
    const size_t records = static_cast<size_t>(expected_records);
    const size_t max_touched = std::min(shard_count, records);
    const size_t max_size = std::numeric_limits<size_t>::max();
    if (shard_count > max_size / sizeof(uint32_t) ||
        records > max_size / sizeof(CleanupLink)) {
        return false;
    }
    const size_t head_bytes = shard_count * sizeof(uint32_t);
    const size_t touched_bytes = max_touched * sizeof(uint32_t);
    const size_t links_bytes = records * sizeof(CleanupLink);
    if (head_bytes > max_size - touched_bytes ||
        head_bytes + touched_bytes > max_size - links_bytes) {
        return false;
    }
    const size_t needed_bytes = head_bytes + touched_bytes + links_bytes;
    if (max_workspace_bytes > 0 && needed_bytes > max_workspace_bytes) {
        return false;
    }
    try {
        if (scratch.head.size() < shard_count) {
            scratch.head.resize(shard_count, CleanupScratch::kNoLink);
        }
        scratch.touched_shards.clear();
        if (scratch.touched_shards.capacity() < max_touched) {
            scratch.touched_shards.reserve(max_touched);
        }
        scratch.links.clear();
        if (scratch.links.capacity() < records) {
            scratch.links.reserve(records);
        }
    } catch (const std::bad_alloc&) {
        return false;
    }
    return true;
}

}  // namespace

bool ObjectIndex::FlatSlotTable::InitSize(size_t initial_capacity,
                                          int64_t* delta_bytes_out) {
    if (capacity_ != 0 || size_ != 0 || initial_capacity < kMinCapacity ||
        initial_capacity > kMaxCapacity ||
        !std::has_single_bit(initial_capacity)) {
        return false;
    }
    if (!Rehash(initial_capacity, delta_bytes_out)) {
        return false;
    }
    min_capacity_ = initial_capacity;
    return true;
}

BucketRecordHeader* ObjectIndex::FlatSlotTable::Find(
    uint32_t hash_tag, std::string_view key) const {
    if (capacity_ == 0) {
        return nullptr;
    }
    const size_t mask = capacity_ - 1;
    const uint8_t tag = MakeTag(hash_tag);
    size_t pos = static_cast<size_t>(hash_tag) & mask;
    while (tags_[pos] != 0) {
        if (tags_[pos] == tag) {
            BucketRecordHeader* record = slots_[pos];
            if (record->hash_tag == hash_tag && record->KeyView() == key) {
                return record;
            }
        }
        pos = (pos + 1) & mask;
    }
    return nullptr;
}

bool ObjectIndex::FlatSlotTable::Rehash(size_t new_capacity,
                                        int64_t* delta_bytes_out) {
    if (new_capacity == 0 ||
        new_capacity > std::numeric_limits<size_t>::max() /
                           sizeof(BucketRecordHeader*)) {
        return false;
    }
    std::unique_ptr<BucketRecordHeader*[]> new_slots(
        new (std::nothrow) BucketRecordHeader*[new_capacity]());
    std::unique_ptr<uint8_t[]> new_tags(new (std::nothrow)
                                            uint8_t[new_capacity]());
    if (!new_slots || !new_tags) {
        return false;
    }

    const int64_t old_bytes = static_cast<int64_t>(AllocatedBytes());
    const size_t new_mask = new_capacity - 1;
    for (size_t i = 0; i < capacity_; ++i) {
        if (tags_[i] == 0) {
            continue;
        }
        BucketRecordHeader* record = slots_[i];
        size_t pos = static_cast<size_t>(record->hash_tag) & new_mask;
        while (new_tags[pos] != 0) {
            pos = (pos + 1) & new_mask;
        }
        new_slots[pos] = record;
        new_tags[pos] = tags_[i];
    }

    slots_ = std::move(new_slots);
    tags_ = std::move(new_tags);
    capacity_ = new_capacity;
    if (delta_bytes_out != nullptr) {
        *delta_bytes_out += static_cast<int64_t>(AllocatedBytes()) - old_bytes;
    }
    return true;
}

void ObjectIndex::FlatSlotTable::MaybeShrink(int64_t* delta_bytes_out) {
    if (capacity_ <= min_capacity_ || size_ * 8 >= capacity_) {
        return;
    }
    const size_t desired = std::max(
        min_capacity_, std::bit_ceil(std::max<size_t>(1, size_ * 2)));
    if (desired < capacity_) {
        (void)Rehash(desired, delta_bytes_out);
    }
}

bool ObjectIndex::FlatSlotTable::EnsureInsertCapacity(
    int64_t* delta_bytes_out) {
    if (capacity_ == 0) {
        return Rehash(kMinCapacity, delta_bytes_out);
    }
    if ((size_ + 1) * 4 <= capacity_ * 3) {
        return true;
    }
    if (capacity_ >= kMaxCapacity) {
        return false;
    }
    return Rehash(capacity_ * 2, delta_bytes_out);
}

bool ObjectIndex::FlatSlotTable::UpsertNoThrow(uint32_t hash_tag,
                                               std::string_view key,
                                               BucketRecordHeader* record) {
    const size_t mask = capacity_ - 1;
    const uint8_t tag = MakeTag(hash_tag);
    size_t pos = static_cast<size_t>(hash_tag) & mask;
    while (tags_[pos] != 0) {
        if (tags_[pos] == tag) {
            BucketRecordHeader* cur = slots_[pos];
            if (cur->hash_tag == hash_tag && cur->KeyView() == key) {
                slots_[pos] = record;
                return false;
            }
        }
        pos = (pos + 1) & mask;
    }
    slots_[pos] = record;
    tags_[pos] = tag;
    ++size_;
    return true;
}

bool ObjectIndex::FlatSlotTable::EraseExact(uint32_t hash_tag,
                                            const BucketRecordHeader* expected,
                                            int64_t* delta_bytes_out) {
    if (capacity_ == 0 || expected == nullptr) {
        return false;
    }
    const size_t mask = capacity_ - 1;
    size_t hole = static_cast<size_t>(hash_tag) & mask;
    while (tags_[hole] != 0) {
        if (slots_[hole] == expected) {
            break;
        }
        hole = (hole + 1) & mask;
    }
    if (tags_[hole] == 0) {
        return false;
    }

    // Backward-shift subsequent displaced entries so no tombstones accumulate.
    size_t curr = (hole + 1) & mask;
    while (tags_[curr] != 0) {
        const size_t home = static_cast<size_t>(slots_[curr]->hash_tag) & mask;
        if (((hole - home) & mask) < ((curr - home) & mask)) {
            slots_[hole] = slots_[curr];
            tags_[hole] = tags_[curr];
            hole = curr;
        }
        curr = (curr + 1) & mask;
    }
    slots_[hole] = nullptr;
    tags_[hole] = 0;
    --size_;
    MaybeShrink(delta_bytes_out);
    return true;
}

bool ObjectIndex::IsValidShardCount(size_t shard_count) {
    return shard_count >= 1 && shard_count <= kMaxObjectIndexShards &&
           std::has_single_bit(shard_count);
}

bool ObjectIndex::IsValidInitialSlotsPerShard(size_t slots_per_shard) {
    return slots_per_shard == 0 ||
           (slots_per_shard >= FlatSlotTable::kMinCapacity &&
            slots_per_shard <= FlatSlotTable::kMaxCapacity &&
            std::has_single_bit(slots_per_shard));
}

size_t ObjectIndex::NormalizeShardCount(size_t requested) {
    if (requested == 0) {
        return kDefaultObjectIndexShards;
    }
    const size_t clamped =
        std::clamp<size_t>(requested, 1, kMaxObjectIndexShards);
    return std::bit_ceil(clamped);
}

uint64_t ObjectIndex::HashKey64(std::string_view key) {
    constexpr uint64_t kMul = 0xc6a4a7935bd1e995ULL;
    constexpr int kShift = 47;
    constexpr uint64_t kSeed = 0x9e3779b97f4a7c15ULL;

    uint64_t h = kSeed ^ (static_cast<uint64_t>(key.size()) * kMul);
    if (!key.empty()) {
        const char* data = key.data();
        const size_t blocks = key.size() / sizeof(uint64_t);
        for (size_t i = 0; i < blocks; ++i) {
            uint64_t k = 0;
            std::memcpy(&k, data + i * sizeof(uint64_t), sizeof(uint64_t));
            k *= kMul;
            k ^= k >> kShift;
            k *= kMul;
            h ^= k;
            h *= kMul;
        }
        const auto* tail = reinterpret_cast<const unsigned char*>(
            data + blocks * sizeof(uint64_t));
        switch (key.size() & 7u) {
            case 7:
                h ^= static_cast<uint64_t>(tail[6]) << 48;
                [[fallthrough]];
            case 6:
                h ^= static_cast<uint64_t>(tail[5]) << 40;
                [[fallthrough]];
            case 5:
                h ^= static_cast<uint64_t>(tail[4]) << 32;
                [[fallthrough]];
            case 4:
                h ^= static_cast<uint64_t>(tail[3]) << 24;
                [[fallthrough]];
            case 3:
                h ^= static_cast<uint64_t>(tail[2]) << 16;
                [[fallthrough]];
            case 2:
                h ^= static_cast<uint64_t>(tail[1]) << 8;
                [[fallthrough]];
            case 1:
                h ^= static_cast<uint64_t>(tail[0]);
                h *= kMul;
                break;
            default:
                break;
        }
    }
    h ^= h >> kShift;
    h *= kMul;
    h ^= h >> kShift;
    return h;
}

ObjectIndex::ObjectIndex(LocalBucketTable& bucket_table, size_t shard_count,
                         IndexMetrics* metrics, size_t initial_slots_per_shard)
    : bucket_table_(bucket_table),
      metrics_(metrics),
      shard_count_(NormalizeShardCount(shard_count)),
      shard_mask_(shard_count_ - 1),
      shards_(std::make_unique<Shard[]>(shard_count_)) {
    if (initial_slots_per_shard == 0) {
        return;
    }
    if (!IsValidInitialSlotsPerShard(initial_slots_per_shard)) {
        throw std::invalid_argument(
            "Invalid ObjectIndex initial_slots_per_shard");
    }
    for (size_t i = 0; i < shard_count_; ++i) {
        int64_t delta_bytes = 0;
        if (!shards_[i].table.InitSize(initial_slots_per_shard, &delta_bytes)) {
            throw std::bad_alloc();
        }
        AdjustDirectoryBytes(delta_bytes);
    }
}

void ObjectIndex::AdjustDirectoryBytes(int64_t delta) {
    if (delta > 0) {
        directory_bytes_.fetch_add(static_cast<uint64_t>(delta),
                                   std::memory_order_relaxed);
    } else if (delta < 0) {
        directory_bytes_.fetch_sub(static_cast<uint64_t>(-delta),
                                   std::memory_order_relaxed);
    }
}

ReservePendingResult ObjectIndex::ReservePending(
    std::string_view key, uint64_t object_size, uint64_t alignment,
    uint64_t now_s, uint32_t pending_ttl_ms,
    const std::shared_ptr<LocalBucket>& active_bucket,
    BatchPlacementFn place_batch) {
    if (key.empty() || key.size() > kMaxObjectKeyLength || object_size == 0 ||
        object_size > kMaxObjectSize || !IsValidBucketAlignment(alignment)) {
        return ReservePendingResult{.status = ReserveStatus::kInvalidParams};
    }
    const auto base_layout =
        ComputeBucketEntryLayout(0, object_size, alignment);
    if (!base_layout) {
        return ReservePendingResult{.status = ReserveStatus::kInvalidParams};
    }
    if (active_bucket != nullptr &&
        !FitsInBucket(*base_layout, active_bucket->Capacity())) {
        return ReservePendingResult{.status = ReserveStatus::kInvalidParams};
    }

    const uint64_t h64 = HashKey64(key);
    const uint32_t hash_tag = HashTag(h64);
    Shard& shard = shards_[ShardIndex(h64)];
    const uint64_t pending_ttl_s = (uint64_t{pending_ttl_ms} + 999ULL) / 1000;
    uint32_t expired_size = 0;

    std::unique_lock<std::shared_mutex> lock(shard.mutex);
    if (BucketRecordHeader* existing = shard.table.Find(hash_tag, key);
        existing != nullptr) {
        BucketAdmissionGuard existing_guard = bucket_table_.AcquireAdmission(
            existing->bucket_id, BucketAdmissionMode::kActiveOrSealed);
        if (existing_guard) {
            if (existing->IsCommitted()) {
                return ReservePendingResult{
                    .status = ReserveStatus::kAlreadyExists};
            }
            const uint64_t started_at = existing->PutStartTimeSec();
            // Never overwrite when wall clock moves backwards.
            const bool expired =
                now_s >= started_at && (now_s - started_at) >= pending_ttl_s;
            if (!expired) {
                return ReservePendingResult{
                    .status = ReserveStatus::kAlreadyExists};
            }
            // Expiry only allows replacement. Account it after the new
            // reservation succeeds, never on a failed or retried attempt.
            expired_size = existing->object_size;
        }
        // Release old bucket admission before acquiring target bucket admission
        // so at most one bucket admission is held at a time.
        existing_guard.Release();
    }

    if (!active_bucket) {
        return ReservePendingResult{.status = ReserveStatus::kNeedBucket};
    }
    BucketAdmissionGuard active_guard = BucketAdmissionGuard::Acquire(
        active_bucket, BucketAdmissionMode::kActiveOnly);
    if (!active_guard) {
        return ReservePendingResult{.status = ReserveStatus::kNeedBucket};
    }
    const auto tail = active_bucket->AppendTail();
    const auto capacity = active_bucket->Capacity();
    auto layout = ComputeBucketEntryLayout(tail, object_size, alignment);
    if (!layout || !FitsInBucket(*layout, capacity)) {
        return ReservePendingResult{.status = ReserveStatus::kNeedBucket};
    }
    if (place_batch) {
        const auto hint = place_batch(tail, capacity, layout->aligned_size);
        if (IsValidBucketAlignment(hint.alignment) &&
            hint.alignment >= alignment && hint.alignment <= capacity &&
            capacity % hint.alignment == 0) {
            // A fresh bucket already fits at zero. Ignore a contradictory
            // no-space response instead of repeatedly rolling it over.
            if (!hint.fits && tail != 0) {
                return {.status = ReserveStatus::kNeedBucket};
            }
            if (hint.fits && hint.offset >= tail &&
                hint.offset % alignment == 0 &&
                hint.offset <= capacity - layout->aligned_size) {
                layout->offset = hint.offset;
            }
        }
    }

    // Grow directory before mutating BucketArena or append_tail so OOM leaves
    // bucket state untouched.
    int64_t delta_bytes = 0;
    const bool has_room = shard.table.EnsureInsertCapacity(&delta_bytes);
    AdjustDirectoryBytes(delta_bytes);
    if (!has_room) {
        return ReservePendingResult{.status = ReserveStatus::kArenaAllocFailed};
    }

    BucketRecordHeader* slot = active_bucket->Arena().AppendPending(
        active_bucket->BucketId(), layout->offset,
        static_cast<uint32_t>(object_size), now_s, hash_tag, key);
    if (slot == nullptr) {
        return ReservePendingResult{.status = ReserveStatus::kArenaAllocFailed};
    }
    if (!active_bucket->AdvanceAppendTail(layout->end())) {
        return ReservePendingResult{.status = ReserveStatus::kArenaAllocFailed};
    }

    if (shard.table.UpsertNoThrow(hash_tag, key, slot)) {
        entry_count_.fetch_add(1, std::memory_order_relaxed);
    }
    return ReservePendingResult{
        .status = ReserveStatus::kOk,
        .bucket_id = slot->bucket_id,
        .offset = slot->offset,
        .object_size = slot->object_size,
        .expired_object_size = expired_size,
        .aligned_size = layout->aligned_size,
        .put_start_time_s = now_s,
        .batch_gap = layout->offset - tail,
    };
}

template <class Item>
ErrorCode ObjectIndex::CompletePending(const Item& item,
                                       uint32_t* changed_size) {
    if (changed_size) *changed_size = 0;
    if (item.key.empty() || item.key.size() > kMaxObjectKeyLength ||
        !IsValidBucketId(item.bucket_id)) {
        return ErrorCode::INVALID_PARAMS;
    }
    std::optional<uint32_t> crc32;
    if (item.action == PutAction::END) {
        if (item.object_checksum.has_value()) {
            if (*item.object_checksum > std::numeric_limits<uint32_t>::max()) {
                return ErrorCode::INVALID_PARAMS;
            }
            crc32 = static_cast<uint32_t>(*item.object_checksum);
        }
    } else if (item.action != PutAction::REVOKE) {
        return ErrorCode::INVALID_PARAMS;
    }

    const uint64_t h64 = HashKey64(item.key);
    const uint32_t hash_tag = HashTag(h64);
    Shard& shard = shards_[ShardIndex(h64)];

    std::unique_lock<std::shared_mutex> lock(shard.mutex);
    BucketRecordHeader* slot = shard.table.Find(hash_tag, item.key);
    if (slot == nullptr) {
        return ErrorCode::INVALID_WRITE;
    }
    const ErrorCode check =
        item.CheckPending(slot->State(), slot->bucket_id, slot->offset);
    if (check != ErrorCode::OK) {
        return check;
    }
    BucketAdmissionGuard guard = bucket_table_.AcquireAdmission(
        slot->bucket_id, BucketAdmissionMode::kActiveOrSealed);
    if (!guard) {
        return ErrorCode::INVALID_WRITE;
    }

    if (item.action == PutAction::END) {
        slot->MarkCommitted(crc32);
        guard->AddValidBytes(slot->object_size);
        if (changed_size) *changed_size = slot->object_size;
        return ErrorCode::OK;
    }
    int64_t delta_bytes = 0;
    if (shard.table.EraseExact(slot->hash_tag, slot, &delta_bytes)) {
        if (changed_size) *changed_size = slot->object_size;
        entry_count_.fetch_sub(1, std::memory_order_relaxed);
        AdjustDirectoryBytes(delta_bytes);
    }
    return ErrorCode::OK;
}

ObjectValueSnapshot ObjectIndex::StageRead(
    std::string_view key, uint64_t hash64, bool fetch_value,
    IndexMetrics::ReadOutcome& outcome) const {
    const Shard& shard = shards_[ShardIndex(hash64)];
    std::shared_lock<std::shared_mutex> lock(shard.mutex);
    const BucketRecordHeader* slot = shard.table.Find(HashTag(hash64), key);
    if (slot == nullptr) return {};
    if (!slot->IsCommitted()) {
        outcome = IndexMetrics::Pending;
        return {};
    }
    if (!fetch_value) {
        return ObjectValueSnapshot{.bucket_id = slot->bucket_id};
    }
    return ObjectValueSnapshot{
        .bucket_id = slot->bucket_id,
        .offset = slot->offset,
        .object_size = slot->object_size,
        .checksum = slot->Checksum(),
    };
}

bool ObjectIndex::AdmitRead(uint32_t bucket_id,
                            std::optional<uint64_t> now_s) const {
    BucketAdmissionGuard guard = bucket_table_.AcquireAdmission(
        bucket_id, BucketAdmissionMode::kActiveOrSealed);
    if (!guard) {
        return false;
    }
    if (now_s.has_value()) {
        guard->TouchHit(*now_s);
    }
    return true;
}

std::optional<ObjectValueSnapshot> ObjectIndex::Lookup(std::string_view key,
                                                       uint64_t now_s) const {
    if (key.empty() || key.size() > kMaxObjectKeyLength) {
        return std::nullopt;
    }
    const uint64_t h64 = HashKey64(key);
    const uint32_t hash_tag = HashTag(h64);
    const Shard& shard = shards_[ShardIndex(h64)];

    std::shared_lock<std::shared_mutex> lock(shard.mutex);
    const BucketRecordHeader* slot = shard.table.Find(hash_tag, key);
    if (slot == nullptr || !slot->IsCommitted()) {
        return std::nullopt;
    }
    BucketAdmissionGuard guard = bucket_table_.AcquireAdmission(
        slot->bucket_id, BucketAdmissionMode::kActiveOrSealed);
    if (!guard) {
        return std::nullopt;
    }
    ObjectValueSnapshot snapshot{
        .bucket_id = slot->bucket_id,
        .offset = slot->offset,
        .object_size = slot->object_size,
        .checksum = slot->Checksum(),
    };
    guard->TouchHit(now_s);
    return snapshot;
}

bool ObjectIndex::Exists(std::string_view key) const {
    if (key.empty() || key.size() > kMaxObjectKeyLength) {
        return false;
    }
    const uint64_t h64 = HashKey64(key);
    const uint32_t hash_tag = HashTag(h64);
    const Shard& shard = shards_[ShardIndex(h64)];

    std::shared_lock<std::shared_mutex> lock(shard.mutex);
    const BucketRecordHeader* slot = shard.table.Find(hash_tag, key);
    if (slot == nullptr || !slot->IsCommitted()) {
        return false;
    }
    BucketAdmissionGuard guard = bucket_table_.AcquireAdmission(
        slot->bucket_id, BucketAdmissionMode::kActiveOrSealed);
    return static_cast<bool>(guard);
}

void ObjectIndex::CleanupRetiredBucketPerRecord(const LocalBucket& bucket,
                                                BucketCleanupStats& stats,
                                                CleanupCounters* counters) {
    bucket.Arena().ForEachRecord([&](const BucketRecordHeader* record) {
        ++stats.scanned;
        const uint64_t h64 = HashKey64(record->KeyView());
        Shard& shard = shards_[ShardIndex(h64)];
        int64_t delta_bytes = 0;
        bool erased = false;
        {
            std::unique_lock<std::shared_mutex> lock(shard.mutex);
            erased =
                shard.table.EraseExact(record->hash_tag, record, &delta_bytes);
        }
        if (counters != nullptr) {
            ++counters->shards_visited;
            ++counters->shard_lock_acquisitions;
        }
        if (erased) {
            ++stats.removed;
            entry_count_.fetch_sub(1, std::memory_order_relaxed);
            AdjustDirectoryBytes(delta_bytes);
        } else {
            ++stats.skipped_superseded;
        }
    });
}

BucketCleanupStats ObjectIndex::CleanupRetiredBucketImpl(
    const LocalBucket& bucket, const CleanupOptions& options,
    CleanupCounters* counters) {
    BucketCleanupStats stats;
    const LocalBucketState state = bucket.State();
    if ((state != LocalBucketState::RETIRING &&
         state != LocalBucketState::CLEANING) ||
        bucket.InFlightCount() != 0) {
        return stats;
    }
    stats.valid_state = true;
    using namespace std::chrono;
    using Clock = std::chrono::steady_clock;
    const auto start = metrics_ ? Clock::now() : Clock::time_point{};

    const uint64_t expected_records = bucket.Arena().RecordCount();
    const size_t max_ops_per_lock =
        std::max<size_t>(1, options.max_ops_per_lock);

    if (expected_records > 0) {
        thread_local CleanupScratch scratch;
        bool grouped_ready = PrepareCleanupScratch(
            scratch, shard_count_, expected_records,
            options.max_workspace_bytes);
        if (grouped_ready) {
            CleanupScratchGuard guard{scratch};
            try {
                bucket.Arena().ForEachRecord(
                    [&](const BucketRecordHeader* record) {
                        if (scratch.links.size() >= CleanupScratch::kNoLink) {
                            throw std::bad_alloc();
                        }
                        const uint32_t shard_id = static_cast<uint32_t>(
                            ShardIndex(HashKey64(record->KeyView())));
                        if (scratch.head[shard_id] == CleanupScratch::kNoLink) {
                            scratch.touched_shards.push_back(shard_id);
                        }
                        const uint32_t idx =
                            static_cast<uint32_t>(scratch.links.size());
                        scratch.links.push_back(
                            CleanupLink{record, scratch.head[shard_id]});
                        scratch.head[shard_id] = idx;
                    });
            } catch (const std::bad_alloc&) {
                grouped_ready = false;
            }

            if (grouped_ready) {
                stats.scanned = scratch.links.size();
                auto clean_shard = [&](uint32_t shard_id) {
                    uint32_t p = scratch.head[shard_id];
                    if (p == CleanupScratch::kNoLink) {
                        return;
                    }
                    if (counters != nullptr) {
                        ++counters->shards_visited;
                    }
                    Shard& shard = shards_[shard_id];
                    while (p != CleanupScratch::kNoLink) {
                        int64_t delta_bytes = 0;
                        size_t erased = 0;
                        {
                            std::unique_lock<std::shared_mutex> lock(
                                shard.mutex);
                            if (counters != nullptr) {
                                ++counters->shard_lock_acquisitions;
                            }
                            for (size_t ops = 0;
                                 ops < max_ops_per_lock &&
                                 p != CleanupScratch::kNoLink;
                                 ++ops, p = scratch.links[p].next) {
                                const BucketRecordHeader* r =
                                    scratch.links[p].record;
                                if (shard.table.EraseExact(r->hash_tag, r,
                                                           &delta_bytes)) {
                                    ++erased;
                                }
                            }
                        }
                        if (erased != 0) {
                            stats.removed += erased;
                            entry_count_.fetch_sub(erased,
                                                   std::memory_order_relaxed);
                            AdjustDirectoryBytes(delta_bytes);
                        }
                    }
                };

                // Traverse only touched shards when sparse; scan sequentially
                // from a bucket-staggered start when dense to keep prefetch
                // locality while reducing lockstep contention across workers.
                if (scratch.touched_shards.size() * 4 < shard_count_) {
                    for (uint32_t shard_id : scratch.touched_shards) {
                        clean_shard(shard_id);
                    }
                } else {
                    const size_t start = static_cast<size_t>(
                        (uint64_t{bucket.BucketId() * 2654435761u} *
                         shard_count_) >>
                        32);
                    for (size_t i = 0; i < shard_count_; ++i) {
                        const size_t shard_id = (start + i) & shard_mask_;
                        if (scratch.head[shard_id] != CleanupScratch::kNoLink) {
                            clean_shard(static_cast<uint32_t>(shard_id));
                        }
                    }
                }
                stats.skipped_superseded = stats.scanned - stats.removed;
            }
        }
        if (!grouped_ready) {
            if (counters != nullptr) {
                counters->used_fallback = true;
            }
            CleanupRetiredBucketPerRecord(bucket, stats, counters);
        }
    }

    if (metrics_) {
        const auto ns = duration_cast<nanoseconds>(Clock::now() - start);
        constexpr auto order = std::memory_order_relaxed;
        metrics_->cleanup_ns.fetch_add(ns.count(), order);
        metrics_->cleanup_scanned.fetch_add(stats.scanned, order);
        metrics_->cleanup_removed.fetch_add(stats.removed, order);
        metrics_->cleanup_batches.fetch_add(1, order);
    }
    return stats;
}

BucketCleanupStats ObjectIndex::CleanupRetiredBucket(
    const LocalBucket& bucket) {
    return CleanupRetiredBucketImpl(bucket, CleanupOptions{}, nullptr);
}

template ErrorCode ObjectIndex::CompletePending(const BatchPutEndItem&,
                                                uint32_t*);
template ErrorCode ObjectIndex::CompletePending(
    const BasicBatchPutEndItem<std::string_view>&, uint32_t*);

}  // namespace mooncake::moonindex
