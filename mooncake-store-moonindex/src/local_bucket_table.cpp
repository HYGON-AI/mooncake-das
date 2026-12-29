#include "moonindex/local_bucket_table.h"

#include <algorithm>
#include <bit>
#include <utility>

namespace mooncake::moonindex {

bool IsLowUtilizationBucket(uint64_t valid_bytes, uint64_t capacity,
                            uint8_t threshold_pct) {
    if (threshold_pct == 0 || capacity == 0) {
        return false;
    }
    if (threshold_pct >= 100) {
        return valid_bytes < capacity;
    }
#ifdef __SIZEOF_INT128__
    return static_cast<unsigned __int128>(valid_bytes) * 100U <
           static_cast<unsigned __int128>(capacity) * threshold_pct;
#else
    const uint64_t q = capacity / 100;
    const uint64_t r = capacity % 100;
    const uint64_t limit = q * threshold_pct + (r * threshold_pct) / 100;
    return valid_bytes < limit;
#endif
}

BucketAdmissionGuard::BucketAdmissionGuard(std::shared_ptr<LocalBucket> bucket,
                                           LocalBucketState observed_state)
    : bucket_(std::move(bucket)), observed_state_(observed_state) {}

BucketAdmissionGuard::~BucketAdmissionGuard() { Release(); }

BucketAdmissionGuard::BucketAdmissionGuard(
    BucketAdmissionGuard&& other) noexcept
    : bucket_(std::move(other.bucket_)),
      observed_state_(other.observed_state_) {
    other.observed_state_ = LocalBucketState::PRECREATED;
}

BucketAdmissionGuard& BucketAdmissionGuard::operator=(
    BucketAdmissionGuard&& other) noexcept {
    if (this != &other) {
        Release();
        bucket_ = std::move(other.bucket_);
        observed_state_ = other.observed_state_;
        other.observed_state_ = LocalBucketState::PRECREATED;
    }
    return *this;
}

void BucketAdmissionGuard::Release() {
    if (bucket_ != nullptr) {
        bucket_->ReleaseAdmission();
        bucket_.reset();
    }
}

BucketAdmissionGuard BucketAdmissionGuard::Acquire(
    std::shared_ptr<LocalBucket> bucket, BucketAdmissionMode mode) {
    if (bucket == nullptr) {
        return {};
    }
    LocalBucketState observed = LocalBucketState::PRECREATED;
    if (!bucket->TryEnterAdmission(mode, &observed)) {
        return {};
    }
    return BucketAdmissionGuard(std::move(bucket), observed);
}

LocalBucket::LocalBucket(uint32_t bucket_id, uint64_t capacity,
                         BucketSlabPool& slab_pool)
    : bucket_id_(bucket_id), capacity_(capacity), arena_(slab_pool) {}

bool LocalBucket::AdvanceAppendTail(uint64_t new_tail) {
    if (new_tail > capacity_) {
        return false;
    }
    uint64_t cur = append_tail_.load(std::memory_order_relaxed);
    for (;;) {
        if (new_tail < cur) {
            return false;
        }
        if (append_tail_.compare_exchange_weak(cur, new_tail,
                                               std::memory_order_release,
                                               std::memory_order_relaxed)) {
            return true;
        }
    }
}

uint64_t LocalBucket::TouchHit(uint64_t now_s) {
    uint64_t cur = last_hit_sec_.load(std::memory_order_relaxed);
    while (now_s > cur) {
        if (last_hit_sec_.compare_exchange_weak(cur, now_s,
                                                std::memory_order_acq_rel,
                                                std::memory_order_relaxed)) {
            return now_s;
        }
    }
    return cur;
}

bool LocalBucket::TryEnterAdmission(BucketAdmissionMode mode,
                                    LocalBucketState* observed_out) {
    uint64_t cur = gate_.load(std::memory_order_acquire);
    for (;;) {
        if (cur & kChecking) {
            // A GC candidate is under final review. Never report a miss
            // merely because an ultimately rejected eviction raced us.
            gate_.wait(cur, std::memory_order_acquire);
            cur = gate_.load(std::memory_order_acquire);
            continue;
        }
        const LocalBucketState state = DecodeState(cur);
        const bool allowed = (mode == BucketAdmissionMode::kActiveOnly)
                                 ? (state == LocalBucketState::ACTIVE)
                                 : (state == LocalBucketState::ACTIVE ||
                                    state == LocalBucketState::SEALED);
        if (!allowed || DecodeInFlight(cur) == kInFlightMask) {
            return false;
        }
        if (gate_.compare_exchange_weak(cur, cur + 1, std::memory_order_acq_rel,
                                        std::memory_order_acquire)) {
            if (observed_out != nullptr) {
                *observed_out = state;
            }
            return true;
        }
    }
}

void LocalBucket::ReleaseAdmission() {
    const uint64_t prev = gate_.fetch_sub(1, std::memory_order_acq_rel);
    const uint64_t remaining = DecodeInFlight(prev) - 1;
    const LocalBucketState state = DecodeState(prev);
    if (remaining == 0 && (state == LocalBucketState::RETIRING ||
                           state == LocalBucketState::CLEANING)) {
        std::lock_guard<std::mutex> lock(state_mutex_);
        drain_cv_.notify_all();
    }
}

bool LocalBucket::TransitionGateStateLocked(LocalBucketState expected,
                                            LocalBucketState next) {
    uint64_t cur = gate_.load(std::memory_order_acquire);
    for (;;) {
        if (DecodeState(cur) != expected) {
            return false;
        }
        const uint64_t desired = EncodeGate(next, DecodeInFlight(cur));
        if (gate_.compare_exchange_weak(cur, desired, std::memory_order_acq_rel,
                                        std::memory_order_acquire)) {
            return true;
        }
    }
}

bool LocalBucket::Activate(uint64_t now_s) {
    std::lock_guard<std::mutex> lock(state_mutex_);
    if (State() != LocalBucketState::PRECREATED) {
        return false;
    }
    activated_at_s_ = now_s;
    last_hit_sec_.store(now_s, std::memory_order_release);
    return TransitionGateStateLocked(LocalBucketState::PRECREATED,
                                     LocalBucketState::ACTIVE);
}

bool LocalBucket::Seal(uint64_t now_s, Clock::time_point now_mono,
                       bool low_utilization) {
    std::lock_guard<std::mutex> lock(state_mutex_);
    if (State() != LocalBucketState::ACTIVE) {
        return false;
    }
    sealed_at_s_ = now_s;
    sealed_at_mono_ = now_mono;
    low_utilization_ = low_utilization;
    return TransitionGateStateLocked(LocalBucketState::ACTIVE,
                                     LocalBucketState::SEALED);
}

bool LocalBucket::SetLowUtilization(bool low_utilization) {
    std::lock_guard<std::mutex> lock(state_mutex_);
    if (State() != LocalBucketState::SEALED) {
        return false;
    }
    low_utilization_ = low_utilization;
    return true;
}

RetireResult LocalBucket::TryRetire(const RetireRequest& request,
                                    Clock::time_point* retired_at_out) {
    std::unique_lock<std::mutex> lock(state_mutex_);
    const LocalBucketState state = State();
    if (state == LocalBucketState::RETIRING ||
        state == LocalBucketState::CLEANING) {
        return RetireResult::kAlreadyRetiring;
    }
    if (state == LocalBucketState::PRECREATED) {
        return RetireResult::kNotEligible;
    }
    if (state == LocalBucketState::ACTIVE && !request.allow_active) {
        return RetireResult::kNotEligible;
    }
    if (state == LocalBucketState::SEALED &&
        request.check_submission_protection) {
        if (request.now_mono < sealed_at_mono_ ||
            (request.now_mono - sealed_at_mono_) <
                request.submission_protection) {
            return RetireResult::kNotEligible;
        }
    }
    {
        // Serialize the transition with revocation, never the drain.
        std::unique_lock<std::mutex> authorization;
        if (request.lock_authorization) {
            authorization = request.lock_authorization();
            if (!authorization) return RetireResult::kUnauthorized;
        }
        if (request.can_retire && !request.can_retire()) {
            return RetireResult::kUnauthorized;
        }
        if (request.max_last_hit_sec || request.expected_low) {
            if (request.skip_cooldown.count() &&
                request.now_mono < cooling_until_) {
                return RetireResult::kNotEligible;
            }
            // Get and End update heat/bytes without state_mutex_. Reserve
            // an idle gate after authorization. Never wait for readers
            // while holding the leader lock or perform I/O in this window.
            auto idle = EncodeGate(state);
            if (!gate_.compare_exchange_strong(idle, idle | kChecking,
                                               std::memory_order_acq_rel)) {
                return RetireResult::kNotEligible;
            }
            const bool hot = request.max_last_hit_sec &&
                             LastHitSec() > *request.max_last_hit_sec;
            const bool changed =
                request.expected_low &&
                *request.expected_low !=
                    IsLowUtilizationBucket(ValidBytes(), capacity_,
                                           request.low_threshold_pct);
            if (hot || changed) {
                if (request.skip_cooldown.count()) {
                    cooling_until_ = request.now_mono + request.skip_cooldown;
                }
                gate_.store(idle, std::memory_order_release);
                gate_.notify_all();
                return hot ? RetireResult::kHeatedUp
                           : RetireResult::kNotEligible;
            }
            gate_.store(EncodeGate(LocalBucketState::RETIRING),
                        std::memory_order_release);
            gate_.notify_all();
        } else if (!TransitionGateStateLocked(state,
                                              LocalBucketState::RETIRING)) {
            return RetireResult::kNotEligible;
        }
        retired_from_active_.store(state == LocalBucketState::ACTIVE,
                                   std::memory_order_release);
    }
    drain_cv_.wait(lock, [this] {
        return DecodeInFlight(gate_.load(std::memory_order_acquire)) == 0;
    });
    retired_at_mono_ = Clock::now();
    if (retired_at_out != nullptr) {
        *retired_at_out = retired_at_mono_;
    }
    return RetireResult::kRetired;
}

bool LocalBucket::MarkCleaning() {
    std::lock_guard<std::mutex> lock(state_mutex_);
    if (State() != LocalBucketState::RETIRING) {
        return false;
    }
    return TransitionGateStateLocked(LocalBucketState::RETIRING,
                                     LocalBucketState::CLEANING);
}

bool LocalBucket::MarkArenaCleaned() {
    std::lock_guard<std::mutex> lock(state_mutex_);
    const LocalBucketState state = State();
    if (state != LocalBucketState::RETIRING &&
        state != LocalBucketState::CLEANING) {
        return false;
    }
    arena_cleaned_ = true;
    return arena_cleaned_ && disk_unlinked_;
}

bool LocalBucket::MarkDiskUnlinked() {
    std::lock_guard<std::mutex> lock(state_mutex_);
    const LocalBucketState state = State();
    if (state != LocalBucketState::RETIRING &&
        state != LocalBucketState::CLEANING) {
        return false;
    }
    disk_unlinked_ = true;
    return arena_cleaned_ && disk_unlinked_;
}

BucketMetaSnapshot LocalBucket::Snapshot() const {
    std::lock_guard<std::mutex> lock(state_mutex_);
    return BucketMetaSnapshot{
        .bucket_id = bucket_id_,
        .state = State(),
        .capacity = capacity_,
        .append_tail = append_tail_.load(std::memory_order_acquire),
        .valid_bytes = valid_bytes_.load(std::memory_order_relaxed),
        .activated_at_s = activated_at_s_,
        .sealed_at_s = sealed_at_s_,
        .sealed_at_mono = sealed_at_mono_,
        .retired_at_mono = retired_at_mono_,
        .cooling_until = cooling_until_,
        .last_hit_sec = last_hit_sec_.load(std::memory_order_acquire),
        .low_utilization = low_utilization_,
        .arena_cleaned = arena_cleaned_,
        .disk_unlinked = disk_unlinked_,
        .arena_record_count = arena_.RecordCount(),
        .arena_used_bytes = arena_.UsedBytes(),
        .arena_slab_bytes = arena_.SlabBytes(),
    };
}

size_t LocalBucketTable::NormalizeShardCount(size_t requested) {
    return std::bit_ceil(std::max<size_t>(1, requested));
}

LocalBucketTable::LocalBucketTable(BucketSlabPool& slab_pool,
                                   size_t shard_count)
    : slab_pool_(slab_pool),
      shard_count_(NormalizeShardCount(shard_count)),
      shard_mask_(shard_count_ - 1),
      shards_(std::make_unique<Shard[]>(shard_count_)) {}

std::shared_ptr<LocalBucket> LocalBucketTable::RegisterPrecreated(
    uint32_t bucket_id, uint64_t capacity) {
    if (!IsValidBucketId(bucket_id) || capacity == 0) {
        return nullptr;
    }
    auto bucket =
        std::make_shared<LocalBucket>(bucket_id, capacity, slab_pool_);
    Shard& shard = shards_[ShardIndex(bucket_id)];
    std::unique_lock<std::shared_mutex> lock(shard.mutex);
    const auto [it, inserted] = shard.buckets.emplace(bucket_id, bucket);
    if (!inserted) {
        return nullptr;
    }
    size_.fetch_add(1, std::memory_order_relaxed);
    return bucket;
}

std::shared_ptr<LocalBucket> LocalBucketTable::RegisterActive(
    uint32_t bucket_id, uint64_t capacity, uint64_t now_s) {
    if (!IsValidBucketId(bucket_id) || capacity == 0) {
        return nullptr;
    }
    auto bucket =
        std::make_shared<LocalBucket>(bucket_id, capacity, slab_pool_);
    bucket->Activate(now_s);
    Shard& shard = shards_[ShardIndex(bucket_id)];
    std::unique_lock<std::shared_mutex> lock(shard.mutex);
    const auto [it, inserted] = shard.buckets.emplace(bucket_id, bucket);
    if (!inserted) {
        return nullptr;
    }
    size_.fetch_add(1, std::memory_order_relaxed);
    return bucket;
}

std::shared_ptr<LocalBucket> LocalBucketTable::Find(uint32_t bucket_id) const {
    if (!IsValidBucketId(bucket_id)) {
        return nullptr;
    }
    const Shard& shard = shards_[ShardIndex(bucket_id)];
    std::shared_lock<std::shared_mutex> lock(shard.mutex);
    const auto it = shard.buckets.find(bucket_id);
    return it == shard.buckets.end() ? nullptr : it->second;
}

bool LocalBucketTable::Activate(uint32_t bucket_id, uint64_t now_s) {
    auto bucket = Find(bucket_id);
    return bucket != nullptr && bucket->Activate(now_s);
}

bool LocalBucketTable::Seal(uint32_t bucket_id, uint64_t now_s,
                            Clock::time_point now_mono, bool low_utilization) {
    auto bucket = Find(bucket_id);
    return bucket != nullptr && bucket->Seal(now_s, now_mono, low_utilization);
}

bool LocalBucketTable::SetLowUtilization(uint32_t bucket_id,
                                         bool low_utilization) {
    auto bucket = Find(bucket_id);
    return bucket != nullptr && bucket->SetLowUtilization(low_utilization);
}

RetireResult LocalBucketTable::TryRetire(uint32_t bucket_id,
                                         const RetireRequest& request,
                                         Clock::time_point* retired_at_out) {
    auto bucket = Find(bucket_id);
    if (bucket == nullptr) {
        return RetireResult::kNotFound;
    }
    return bucket->TryRetire(request, retired_at_out);
}

bool LocalBucketTable::MarkCleaning(uint32_t bucket_id) {
    auto bucket = Find(bucket_id);
    return bucket != nullptr && bucket->MarkCleaning();
}

BucketAdmissionGuard LocalBucketTable::AcquireAdmission(
    uint32_t bucket_id, BucketAdmissionMode mode) const {
    return BucketAdmissionGuard::Acquire(Find(bucket_id), mode);
}

bool LocalBucketTable::Remove(uint32_t bucket_id) {
    if (!IsValidBucketId(bucket_id)) {
        return false;
    }
    Shard& shard = shards_[ShardIndex(bucket_id)];
    std::unique_lock<std::shared_mutex> lock(shard.mutex);
    const auto it = shard.buckets.find(bucket_id);
    if (it == shard.buckets.end()) {
        return false;
    }
    const uint64_t gate = it->second->GateRaw();
    const LocalBucketState state = LocalBucket::DecodeState(gate);
    const uint64_t in_flight = LocalBucket::DecodeInFlight(gate);
    const bool removable =
        state == LocalBucketState::PRECREATED ||
        ((state == LocalBucketState::RETIRING ||
          state == LocalBucketState::CLEANING) &&
         in_flight == 0);
    if (!removable) {
        return false;
    }
    shard.buckets.erase(it);
    size_.fetch_sub(1, std::memory_order_relaxed);
    return true;
}

std::optional<BucketArenaUsage> LocalBucketTable::TryArenaUsage() const {
    BucketArenaUsage usage;
    for (size_t i = 0; i < shard_count_; ++i) {
        const auto& shard = shards_[i];
        std::shared_lock lock(shard.mutex, std::try_to_lock);
        if (!lock.owns_lock()) return std::nullopt;
        // Two atomic loads per bucket. Never acquire bucket or index locks.
        for (const auto& [id, bucket] : shard.buckets) {
            ++usage.states[static_cast<size_t>(bucket->State())];
            const auto used = bucket->Arena().UsedBytes();
            const auto allocated = bucket->Arena().SlabBytes();
            if (used > allocated) return std::nullopt;
            usage.used_bytes += used;
            usage.fragmentation_bytes += allocated - used;
        }
    }
    return usage;
}

std::vector<BucketMetaSnapshot> LocalBucketTable::SnapshotAll() const {
    std::vector<std::shared_ptr<LocalBucket>> buckets;
    buckets.reserve(Size());
    for (size_t i = 0; i < shard_count_; ++i) {
        const Shard& shard = shards_[i];
        std::shared_lock<std::shared_mutex> lock(shard.mutex);
        for (const auto& [id, bucket] : shard.buckets) {
            buckets.push_back(bucket);
        }
    }
    std::vector<BucketMetaSnapshot> snapshots;
    snapshots.reserve(buckets.size());
    for (const auto& bucket : buckets) {
        snapshots.push_back(bucket->Snapshot());
    }
    return snapshots;
}

}  // namespace mooncake::moonindex
