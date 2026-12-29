#include "moonindex/allocation_lane.h"

#include <chrono>
#include <limits>
#include <string_view>
#include <unordered_set>
#include <utility>

#include "ext/dfe_loader.h"
#include "moonindex/bucket_entry_layout.h"
#include "moonindex/bucket_pool.h"

namespace mooncake::moonindex {
namespace {

BatchPlacement PlaceDfeBatch(uint64_t tail, uint64_t capacity,
                             uint64_t aligned_size) {
    BatchPlacement result;
    if (!ext::DfeProvider::Instance().AlignBatchOffset(
            tail, capacity, aligned_size, &result.offset, &result.alignment,
            &result.fits)) {
        return {};
    }
    return result;
}

uint64_t SystemUnixSeconds() {
    const auto now = std::chrono::system_clock::now().time_since_epoch();
    if (now.count() <= 0) {
        return 0;
    }
    return static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::seconds>(now).count());
}

BatchPutStartResponse MakeStartBatchError(ErrorCode status,
                                          uint64_t alignment = 0) {
    return BatchPutStartResponse{status, alignment, {}, {}};
}

}  // namespace

AllocationLane::AllocationLane(BucketPool& pool, LocalBucketTable& table,
                               ObjectIndex& index)
    : AllocationLane(
          pool.Config(), pool.Epoch(), table, index,
          Hooks{.acquire_bucket =
                    [&pool](Clock::time_point deadline, BucketKey& key) {
                        return pool.Acquire(deadline, key);
                    },
                .lease_valid =
                    [&pool] { return pool.LeaseValidForAllocation(); }}) {
    pool_ = &pool;
    // Load the optional provider before taking any lane or index locks.
    if (ext::DfeProvider::Instance().available()) {
        hooks_.place_batch = PlaceDfeBatch;
    }
}

AllocationLane::AllocationLane(const ServerConfig& config,
                               const ServerEpoch& local_epoch,
                               LocalBucketTable& bucket_table,
                               ObjectIndex& object_index, Hooks hooks)
    : config_(config),
      local_epoch_(local_epoch),
      bucket_table_(bucket_table),
      object_index_(object_index),
      hooks_(std::move(hooks)) {
    const auto formatted = FormatServerEpoch(local_epoch_);
    if (formatted.has_value()) {
        local_epoch_str_ = *formatted;
    }
    valid_init_ = config_.Validate() && !local_epoch_str_.empty() &&
                  static_cast<bool>(hooks_.acquire_bucket);
}

bool AllocationLane::LeaseValid() const {
    return !hooks_.lease_valid || hooks_.lease_valid();
}

uint64_t AllocationLane::NowUnixSec() const {
    return hooks_.now_unix_s ? hooks_.now_unix_s() : SystemUnixSeconds();
}

AllocationLane::Clock::time_point AllocationLane::NowMono() const {
    return hooks_.now_mono ? hooks_.now_mono() : Clock::now();
}

ErrorCode AllocationLane::AcquireAndActivateLocked(Clock::time_point deadline,
                                                   uint64_t now_s) {
    if (!LeaseValid()) {
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }
    BucketKey acquired{};
    const ErrorCode rc = hooks_.acquire_bucket(deadline, acquired);
    if (rc != ErrorCode::OK) {
        return rc;
    }
    struct Handoff {
        BucketPool* pool;
        uint32_t id;
        ~Handoff() {
            if (pool) pool->FinishHandoff(id);
        }
    } handoff{pool_, acquired.bucket_id};
    if (!LeaseValid()) {
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }
    if (acquired.server_epoch != local_epoch_ ||
        !IsValidBucketId(acquired.bucket_id)) {
        return ErrorCode::INTERNAL_ERROR;
    }

    auto existing = bucket_table_.Find(acquired.bucket_id);
    if (existing != nullptr) {
        if (existing->Capacity() != config_.bucket_capacity ||
            !existing->Activate(now_s)) {
            return ErrorCode::INTERNAL_ERROR;
        }
        active_bucket_ = std::move(existing);
        return ErrorCode::OK;
    }

    auto fresh = bucket_table_.RegisterActive(
        acquired.bucket_id, config_.bucket_capacity, now_s);
    if (fresh == nullptr) {
        return ErrorCode::INTERNAL_ERROR;
    }
    active_bucket_ = std::move(fresh);
    return ErrorCode::OK;
}

ErrorCode AllocationLane::ActivateInitialBucket(Clock::time_point deadline) {
    std::lock_guard<std::mutex> lock(lane_mutex_);
    if (!valid_init_) {
        return ErrorCode::INVALID_PARAMS;
    }
    if (!LeaseValid()) {
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }
    if (active_bucket_ != nullptr &&
        active_bucket_->State() == LocalBucketState::ACTIVE) {
        return ErrorCode::OK;
    }
    active_bucket_.reset();
    return AcquireAndActivateLocked(deadline, NowUnixSec());
}

BatchPutStartResponse AllocationLane::BatchPutStart(
    const BatchPutStartRequest& request, Clock::time_point rpc_deadline) {
    if (!valid_init_) {
        return MakeStartBatchError(ErrorCode::INVALID_PARAMS);
    }
    const size_t count = request.items.size();
    if (count == 0 || count > std::numeric_limits<uint32_t>::max()) {
        return MakeStartBatchError(ErrorCode::INVALID_PARAMS,
                                   config_.alignment);
    }
    if (!LeaseValid()) {
        return MakeStartBatchError(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }

    Clock::time_point effective_deadline = rpc_deadline;
    if (effective_deadline == Clock::time_point::max() &&
        request.rpc_timeout_ms > 0) {
        effective_deadline =
            NowMono() + std::chrono::milliseconds(request.rpc_timeout_ms);
    }
    if (effective_deadline != Clock::time_point::max() &&
        NowMono() >= effective_deadline) {
        return MakeStartBatchError(ErrorCode::DFS_NETWORK_TIMEOUT);
    }

    std::lock_guard<std::mutex> lock(lane_mutex_);
    if (!LeaseValid()) {
        return MakeStartBatchError(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }

    const uint64_t now_s = NowUnixSec();
    BatchPutStartResponse response;
    response.status = ErrorCode::OK;
    response.alignment = config_.alignment;
    response.key_status.assign(count, ErrorCode::INTERNAL_ERROR);
    response.allocated_items.reserve(count);

    std::unordered_set<std::string_view> seen_keys;
    seen_keys.reserve(count);

    auto truncate_from = [&](size_t start_idx, ErrorCode code) {
        for (size_t j = start_idx; j < count; ++j) {
            response.key_status[j] = code;
        }
    };

    // Only a successful reservation consumes this bucket's batch start.
    auto place_batch = hooks_.place_batch;
    for (size_t i = 0; i < count; ++i) {
        const auto& item = request.items[i];
        if (item.key.empty()) {
            truncate_from(i, ErrorCode::INVALID_PARAMS);
            break;
        }
        if (!seen_keys.insert(item.key).second) {
            response.key_status[i] = ErrorCode::REPLICA_IS_NOT_READY;
            continue;
        }
        if (item.key.size() > kMaxObjectKeyLength) {
            truncate_from(i, ErrorCode::INVALID_PARAMS);
            break;
        }
        const auto base_layout = ComputeBucketEntryLayout(0, item.object_size,
                                                          config_.alignment);
        if (!base_layout ||
            !FitsInBucket(*base_layout, config_.bucket_capacity)) {
            truncate_from(i, ErrorCode::INVALID_PARAMS);
            break;
        }

        ReservePendingResult res = object_index_.ReservePending(
            item.key, item.object_size, config_.alignment, now_s,
            config_.pending_ttl_ms, active_bucket_, place_batch);

        if (res.status == ReserveStatus::kNeedBucket) {
            const bool had_bucket = (active_bucket_ != nullptr);
            if (active_bucket_ != nullptr) {
                active_bucket_->Seal(now_s, NowMono(),
                                     /*low_utilization=*/false);
                active_bucket_.reset();
            }
            const ErrorCode acq_rc =
                AcquireAndActivateLocked(effective_deadline, now_s);
            if (acq_rc != ErrorCode::OK) {
                truncate_from(i, acq_rc);
                break;
            }
            if (had_bucket) {
                rollover_count_.fetch_add(1, std::memory_order_relaxed);
            }
            place_batch = hooks_.place_batch;
            res = object_index_.ReservePending(
                item.key, item.object_size, config_.alignment, now_s,
                config_.pending_ttl_ms, active_bucket_, place_batch);
        }

        switch (res.status) {
            case ReserveStatus::kOk:
                place_batch = nullptr;
                response.key_status[i] = ErrorCode::OK;
                response.allocated_items.push_back(BatchPutStartResult{
                    .input_index = static_cast<uint32_t>(i),
                    .file_path = local_epoch_str_,
                    .shard_idx = static_cast<int32_t>(res.bucket_id),
                    .offset = res.offset,
                    .object_size = res.object_size,
                    .aligned_size = res.aligned_size,
                    .put_start_time_s = res.put_start_time_s,
                });
                break;
            case ReserveStatus::kAlreadyExists:
                response.key_status[i] = ErrorCode::OBJECT_ALREADY_EXISTS;
                break;
            case ReserveStatus::kInvalidParams:
                truncate_from(i, ErrorCode::INVALID_PARAMS);
                i = count;
                break;
            case ReserveStatus::kArenaAllocFailed:
            case ReserveStatus::kNeedBucket:
                truncate_from(i, ErrorCode::NO_AVAILABLE_HANDLE);
                i = count;
                break;
        }
    }

    // Re-verify the local lease safety deadline before handing out locations.
    if (!LeaseValid()) {
        return MakeStartBatchError(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    return response;
}

bool AllocationLane::SealActiveBucket() {
    std::lock_guard<std::mutex> lock(lane_mutex_);
    if (active_bucket_ == nullptr) {
        return false;
    }
    const bool sealed = active_bucket_->Seal(NowUnixSec(), NowMono(),
                                             /*low_utilization=*/false);
    active_bucket_.reset();
    return sealed;
}

bool AllocationLane::DropRetiredActiveBucket(uint32_t bucket_id) {
    std::lock_guard<std::mutex> lock(lane_mutex_);
    if (active_bucket_ == nullptr || active_bucket_->BucketId() != bucket_id ||
        active_bucket_->State() == LocalBucketState::ACTIVE) {
        return false;
    }
    active_bucket_.reset();
    return true;
}

uint32_t AllocationLane::ActiveBucketId() const {
    std::lock_guard<std::mutex> lock(lane_mutex_);
    return active_bucket_ != nullptr ? active_bucket_->BucketId() : 0;
}

BatchPutEndResponse HandleBatchPutEnd(
    const ServerConfig& config, const ServerEpoch& local_epoch,
    ObjectIndex& object_index, const BatchPutEndRequest& request,
    const std::function<bool()>& lease_valid) {
    if (!config.Validate() || !FormatServerEpoch(local_epoch)) {
        return {ErrorCode::INVALID_PARAMS, {}};
    }
    if (lease_valid && !lease_valid()) {
        return {ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS, {}};
    }
    if (request.items.empty()) {
        return {ErrorCode::OK, {}};
    }
    if (request.client_id.empty()) {
        return {ErrorCode::INVALID_PARAMS, {}};
    }

    for (const auto& item : request.items) {
        if (item.server_epoch == ServerEpoch{}) {
            return {ErrorCode::INVALID_PARAMS, {}};
        }
        if (item.server_epoch != local_epoch) {
            return {ErrorCode::INVALID_WRITE, {}};
        }
    }

    BatchPutEndResponse response;
    response.status = ErrorCode::OK;
    response.key_status.assign(request.items.size(), ErrorCode::INTERNAL_ERROR);
    for (size_t i = 0; i < request.items.size(); ++i) {
        const auto& item = request.items[i];
        if (item.key.empty() || item.key.size() > kMaxObjectKeyLength ||
            !IsValidBucketId(item.bucket_id) ||
            item.offset >= config.bucket_capacity ||
            item.offset % config.alignment != 0) {
            response.key_status[i] = ErrorCode::INVALID_PARAMS;
            continue;
        }
        response.key_status[i] = object_index.CompletePending(item);
    }
    return response;
}

}  // namespace mooncake::moonindex
