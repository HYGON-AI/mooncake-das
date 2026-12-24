#include "moonindex/client.h"

#include <algorithm>
#include <stdexcept>
#include <tuple>

#include "storage/distributed/bucket_entry_layout.h"

namespace mooncake {
namespace {
namespace mi = moonindex;

template <typename T>
MoonIndexClient::Results<T> Errors(size_t size, ErrorCode error) {
    return MoonIndexClient::Results<T>(size, tl::unexpected(error));
}

// The two enums are separate wire contracts. Reject unknown server codes.
ErrorCode ToStore(mi::ErrorCode status) {
    switch (status) {
        case mi::ErrorCode::OK:
        case mi::ErrorCode::INTERNAL_ERROR:
        case mi::ErrorCode::NO_AVAILABLE_HANDLE:
        case mi::ErrorCode::INVALID_PARAMS:
        case mi::ErrorCode::REPLICA_IS_NOT_READY:
        case mi::ErrorCode::OBJECT_NOT_FOUND:
        case mi::ErrorCode::OBJECT_ALREADY_EXISTS:
        case mi::ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS:
        case mi::ErrorCode::DFS_NETWORK_TIMEOUT:
            return static_cast<ErrorCode>(status);
    }
    return ErrorCode::RPC_FAIL;
}

template <class Response>
ErrorCode Status(const mi::Reply<Response>& reply) {
    if (reply) return ToStore(reply->status);
    if (reply.error() == mi::RpcFailure::NoServer) {
        return ErrorCode::DFS_SERVICE_UNAVAILABLE;
    }
    if (reply.error() == mi::RpcFailure::Timeout) {
        return ErrorCode::DFS_NETWORK_TIMEOUT;
    }
    return ErrorCode::RPC_FAIL;
}

template <class Item>
std::optional<Replica::Descriptor> Decode(const Item& item,
                                          ReplicaStatus status,
                                          uint64_t alignment,
                                          uint64_t capacity) {
    auto layout =
        RebuildBucketEntryLayout(item.offset, item.object_size, alignment);
    if (!layout || layout->aligned_size != item.aligned_size ||
        layout->end() > capacity || item.shard_idx <= 0 ||
        !mi::ParseServerEpoch(item.file_path)) {
        return std::nullopt;
    }
    auto desc = MakeBucketDescriptor(*layout, item.shard_idx);
    desc.file_path = item.file_path;
    return Replica::Descriptor{0, std::move(desc), status};
}

}  // namespace

MoonIndexClient::MoonIndexClient(std::shared_ptr<mi::ServerRouter> router,
                                 std::string client_id, uint64_t capacity,
                                 uint64_t alignment, uint32_t timeout_ms)
    : router_(std::move(router)),
      client_id_(std::move(client_id)),
      capacity_(capacity),
      alignment_(alignment),
      timeout_ms_(timeout_ms) {
    if (!router_ || client_id_.empty() || !timeout_ms_ ||
        !IsValidBucketAlignment(alignment_) || !capacity_ ||
        capacity_ > INT64_MAX || capacity_ % alignment_) {
        throw std::invalid_argument("Invalid MoonIndex client options");
    }
}

MoonIndexClient::Results<MoonIndexClient::Replicas>
MoonIndexClient::BatchPutStart(
    const Keys& keys, const std::vector<std::vector<uint64_t>>& lengths,
    const ReplicateConfig& config) {
    const auto n = keys.size();
    if (n != lengths.size() || n > UINT32_MAX || config.dfs_replica_num != 1 ||
        config.replica_num || config.nof_replica_num) {
        return Errors<Replicas>(n, ErrorCode::INVALID_PARAMS);
    }
    if (!n) return {};
    mi::BatchPutStartRequest request{client_id_, {}, timeout_ms_};
    request.items.reserve(n);
    for (size_t i = 0; i < n; ++i) {
        uint64_t size = 0;
        for (auto bytes : lengths[i]) {
            if (bytes > UINT64_MAX - size) {
                return Errors<Replicas>(n, ErrorCode::INVALID_PARAMS);
            }
            size += bytes;
        }
        request.items.push_back({keys[i], size});
    }
    auto reply = router_->Call(request);
    auto error = Status(reply);
    if (error != ErrorCode::OK) return Errors<Replicas>(n, error);
    if (reply->key_status.size() != n ||
        (!reply->allocated_items.empty() && reply->alignment != alignment_)) {
        return Errors<Replicas>(n, ErrorCode::RPC_FAIL);
    }
    Results<Replicas> result;
    result.reserve(n);
    size_t expected = 0;
    for (auto status : reply->key_status) {
        if (status == mi::ErrorCode::OK) {
            ++expected;
            result.emplace_back(Replicas{});
        } else {
            result.emplace_back(tl::unexpected(ToStore(status)));
        }
    }
    if (reply->allocated_items.size() != expected) {
        return Errors<Replicas>(n, ErrorCode::RPC_FAIL);
    }
    for (const auto& item : reply->allocated_items) {
        const auto i = item.input_index;
        auto desc =
            Decode(item, ReplicaStatus::PROCESSING, alignment_, capacity_);
        if (i >= n || !result[i] || !result[i]->empty() || !desc ||
            request.items[i].object_size != item.object_size) {
            return Errors<Replicas>(n, ErrorCode::RPC_FAIL);
        }
        result[i]->push_back(std::move(*desc));
    }
    return result;
}

MoonIndexClient::Results<GetReplicaListResponse>
MoonIndexClient::BatchGetReplicaList(const Keys& keys,
                                     const std::string& tenant_id,
                                     ReadSourcePolicy policy) {
    using Response = GetReplicaListResponse;
    const auto n = keys.size();
    if (!TenantId(tenant_id).IsDefault() ||
        policy != ReadSourcePolicy::DFS_ONLY) {
        return Errors<Response>(n, ErrorCode::INVALID_PARAMS);
    }
    if (!n) return {};
    auto reply = router_->Call(
        mi::BatchGetReplicaListRequest{client_id_, keys, timeout_ms_});
    auto error = Status(reply);
    if (error != ErrorCode::OK) return Errors<Response>(n, error);
    if (reply->items.size() != n || !reply->read_protection_window_ms ||
        reply->read_protection_window_ms > UINT32_MAX) {
        return Errors<Response>(n, ErrorCode::RPC_FAIL);
    }
    Results<Response> result;
    result.reserve(n);
    for (const auto& item : reply->items) {
        if (item.status != mi::ErrorCode::OK) {
            result.emplace_back(tl::unexpected(ToStore(item.status)));
            continue;
        }
        auto desc =
            Decode(item, ReplicaStatus::COMPLETE, alignment_, capacity_);
        if (!desc) return Errors<Response>(n, ErrorCode::RPC_FAIL);
        Replicas replicas;
        replicas.push_back(std::move(*desc));
        result.emplace_back(tl::in_place, std::move(replicas),
                            reply->read_protection_window_ms,
                            item.object_checksum);
    }
    return result;
}

MoonIndexClient::Results<bool> MoonIndexClient::BatchExistKey(
    const Keys& keys, ReadSourcePolicy policy) {
    const auto n = keys.size();
    if (policy != ReadSourcePolicy::DFS_ONLY) {
        return Errors<bool>(n, ErrorCode::INVALID_PARAMS);
    }
    if (!n) return {};
    auto reply =
        router_->Call(mi::BatchExistKeyRequest{client_id_, keys, timeout_ms_});
    auto error = Status(reply);
    if (error != ErrorCode::OK) return Errors<bool>(n, error);
    if (reply->exists.size() != n) return Errors<bool>(n, ErrorCode::RPC_FAIL);
    Results<bool> result;
    result.reserve(n);
    for (auto hit : reply->exists) {
        if (hit > 1) return Errors<bool>(n, ErrorCode::RPC_FAIL);
        result.emplace_back(hit != 0);
    }
    return result;
}

MoonIndexClient::PutCompletion::PutCompletion(
    const MoonIndexClient& client, const Keys& keys,
    const std::vector<DistributedFSDescriptor>& locations)
    : router_(client.router_) {
    if (keys.size() != locations.size()) {
        valid_ = false;
        return;
    }
    // Only allocated keys reach this point. Duplicates were rejected by
    // PutStart. Never share allocation identity across concurrent batches.
    request_.items.reserve(keys.size());
    pending_.reserve(keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        const auto& desc = locations[i];
        auto epoch = mi::ParseServerEpoch(desc.file_path);
        if (!epoch || desc.shard_idx <= 0 || desc.MasterEpoch() != UUID{} ||
            desc.AllocationGeneration()) {
            valid_ = false;
            return;
        }
        request_.items.push_back(
            {keys[i], *epoch, static_cast<uint32_t>(desc.shard_idx),
             desc.offset, mi::PutAction::REVOKE, std::nullopt});
        if (!pending_.emplace(request_.items.back().key, i).second) {
            valid_ = false;
            return;
        }
    }
}

void MoonIndexClient::PutCompletion::Add(const std::string& key,
                                         uint64_t generation, ReplicaType type,
                                         const UUID& epoch,
                                         mi::PutAction action,
                                         std::optional<uint64_t> checksum) {
    // Master fencing fields are unused. The original UUID, bucket and offset
    // come from the corresponding allocation, never the current RPC target.
    auto it = pending_.find(key);
    if (type != ReplicaType::DFS || epoch != UUID{} || generation != 0 ||
        it == pending_.end() || (checksum && *checksum > UINT32_MAX)) {
        valid_ = false;
        return;
    }
    auto& item = request_.items[it->second];
    item.action = action;
    if (checksum) item.object_checksum = static_cast<uint32_t>(*checksum);
    if (action == mi::PutAction::END) ++published_;
    pending_.erase(it);
}

void MoonIndexClient::PutCompletion::BatchPutEndV2(
    const std::vector<ObjectMetaV2>& metas, ReplicaType type,
    const UUID& epoch) {
    for (const auto& meta : metas) {
        Add(meta.key, meta.dfs_generation, type, epoch, mi::PutAction::END,
            meta.object_checksum);
    }
}

void MoonIndexClient::PutCompletion::BatchPutRevokeV2(
    const std::vector<RevokeObjectMetaV2>& metas, ReplicaType type,
    const UUID& epoch) {
    for (const auto& meta : metas) {
        Add(meta.key, meta.dfs_generation, type, epoch, mi::PutAction::REVOKE,
            std::nullopt);
    }
}

ErrorCode MoonIndexClient::PutCompletion::Flush() {
    if (!valid_ || !pending_.empty()) return ErrorCode::INVALID_PARAMS;
    valid_ = false;  // A timeout may already have published the batch.
    if (request_.items.empty()) return ErrorCode::OK;
    return Status(router_->Call(request_));
}

ErrorCode MoonIndexClient::BatchInvalidateDfsBuckets(
    std::vector<mi::DfsMissingBucketReport> reports) {
    if (reports.empty()) return ErrorCode::OK;
    const auto key = [](const auto& r) {
        return std::tie(r.server_epoch, r.bucket_id);
    };
    std::sort(reports.begin(), reports.end(),
              [&](auto& a, auto& b) { return key(a) < key(b); });
    auto end = std::unique(reports.begin(), reports.end(),
                           [&](auto& a, auto& b) { return key(a) == key(b); });
    reports.erase(end, reports.end());
    mi::BatchInvalidateDfsBucketsRequest request{
        client_id_, std::move(reports), "missing DFS bucket"};
    auto reply = router_->Call(request);
    auto error = Status(reply);
    if (error != ErrorCode::OK) return error;
    return reply->results.size() == request.reports.size()
               ? ErrorCode::OK
               : ErrorCode::RPC_FAIL;
}

}  // namespace mooncake
