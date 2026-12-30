#include "moonindex/data_handlers.h"

#include <chrono>
#include <optional>
#include <stdexcept>
#include <unordered_set>
#include <utility>

#include "moonindex/allocation_lane.h"
#include "moonindex/bucket_entry_layout.h"
#include "moonindex/bucket_pool.h"

namespace mooncake::moonindex {
namespace {

constexpr auto kUnavailable = ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;

template <typename Response>
Response Failure(ErrorCode code) {
    Response response;
    response.status = code;
    return response;
}

template <typename Item, typename Consume>
ErrorCode ReadBatch(BucketPool& pool, ObjectIndex& index,
                    std::optional<uint64_t> now, const RpcCallContext& ctx,
                    const auto& keys, std::vector<Item>& out,
                    Consume&& consume) {
    if (!pool.LeaseValidForAllocation() || !pool.MountHealthy()) {
        return kUnavailable;
    }
    if (ctx.IsExpired(RpcCallContext::Clock::now())) {
        return ErrorCode::DFS_NETWORK_TIMEOUT;
    }
    // Include deduplication and result expansion. Count original keys.
    using Clock = RpcCallContext::Clock;
    IndexMetrics* const metrics = index.Metrics();
    const auto start = metrics ? Clock::now() : Clock::time_point{};
    auto status = index.ReadBatch(keys, now, out, consume);
    if (metrics) {
        using namespace std::chrono;
        const auto ns = duration_cast<nanoseconds>(Clock::now() - start);
        constexpr auto order = std::memory_order_relaxed;
        metrics->lookup_ns.fetch_add(ns.count(), order);
        metrics->lookup_keys.fetch_add(keys.size(), order);
        metrics->lookup_batches.fetch_add(1, order);
    }
    if (!pool.LeaseValidForAllocation() || !pool.MountHealthy()) {
        status = kUnavailable;
    }
    if (status != ErrorCode::OK) out.clear();
    return status;
}

}  // namespace

RpcServiceHandlers MakeDataHandlers(BucketPool& pool, ObjectIndex& index,
                                    std::vector<AllocationLane*> lanes) {
    const auto epoch = FormatServerEpoch(pool.Epoch());
    if (!epoch || !pool.Config().Validate() ||
        lanes.size() != pool.Config().write_lanes_per_server) {
        throw std::invalid_argument("Invalid data handler configuration");
    }
    std::unordered_set<AllocationLane*> seen;
    for (auto* lane : lanes) {
        if (!lane || !lane->UsesPool(pool) || !lane->UsesIndex(index) ||
            !seen.insert(lane).second) {
            throw std::invalid_argument("Inconsistent write lane binding");
        }
    }

    RpcServiceHandlers handlers;
    auto batch_put_start = [&pool, lanes = std::move(lanes)](
                               const RpcCallContext& ctx, const auto& req) {
        if (ctx.lane_index >= lanes.size()) {
            return Failure<BatchPutStartResponse>(ErrorCode::INVALID_PARAMS);
        }
        // A lane with free space does not call Acquire. Check the mount
        // here too, without blocking V2 completion for previous writes.
        if (!pool.MountHealthy()) {
            return Failure<BatchPutStartResponse>(kUnavailable);
        }
        return lanes[ctx.lane_index]->BatchPutStart(req, ctx.deadline);
    };
    auto batch_put_end = [&pool, &index](const RpcCallContext&,
                                         const auto& req) {
        return HandleBatchPutEnd(
            pool.Config(), pool.Epoch(), index, req,
            [&pool] { return pool.LeaseValidForAllocation(); });
    };
    auto batch_get_replica_list =
        [&pool, &index, uuid = *epoch](const RpcCallContext& ctx,
                                       const auto& req) {
            using namespace std::chrono;
            const auto time = system_clock::now().time_since_epoch();
            const auto secs = duration_cast<seconds>(time).count();
            const uint64_t now = secs > 0 ? secs : 0;
            const auto& cfg = pool.Config();
            BatchGetReplicaListResponse response;
            auto lookup = [&](const ObjectValueSnapshot* hit,
                              GetReplicaListResponse& out) {
                if (!hit) {
                    out.status = ErrorCode::OBJECT_NOT_FOUND;
                    return ErrorCode::OK;
                }
                auto layout = RebuildBucketEntryLayout(
                    hit->offset, hit->object_size, cfg.alignment);
                if (!layout || !FitsInBucket(*layout, cfg.bucket_capacity) ||
                    !IsValidBucketId(hit->bucket_id)) {
                    return ErrorCode::INTERNAL_ERROR;
                }
                out = {ErrorCode::OK,
                       uuid,
                       static_cast<int32_t>(hit->bucket_id),
                       hit->offset,
                       hit->object_size,
                       layout->aligned_size,
                       hit->checksum};
                return ErrorCode::OK;
            };
            response.status = ReadBatch(pool, index, now, ctx, req.keys,
                                        response.items, lookup);
            if (response.status == ErrorCode::OK) {
                response.read_protection_window_ms =
                    cfg.read_protection_window_ms;
                response.read_lease_deadline_s =
                    now + (response.read_protection_window_ms + 999) / 1000;
            }
            return response;
        };
    auto batch_exist_key = [&pool, &index](const RpcCallContext& ctx,
                                           const auto& req) {
        BatchExistKeyResponse response;
        auto exists = [&](const ObjectValueSnapshot* hit, uint8_t& out) {
            out = hit != nullptr;
            return ErrorCode::OK;
        };
        response.status = ReadBatch(pool, index, std::nullopt, ctx, req.keys,
                                    response.exists, exists);
        return response;
    };
    handlers.batch_put_start = batch_put_start;
    handlers.packed_batch_put_start = std::move(batch_put_start);
    handlers.batch_put_end = batch_put_end;
    handlers.packed_batch_put_end = std::move(batch_put_end);
    handlers.batch_get_replica_list = batch_get_replica_list;
    handlers.packed_batch_get_replica_list = std::move(batch_get_replica_list);
    handlers.batch_exist_key = batch_exist_key;
    handlers.packed_batch_exist_key = std::move(batch_exist_key);
    return handlers;
}

}  // namespace mooncake::moonindex
