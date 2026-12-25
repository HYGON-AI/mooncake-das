#include "moonindex/client.h"

#include <algorithm>
#include <map>
#include <stdexcept>
#include <unordered_set>
#include <glog/logging.h>

#include "rpc_batch_methods.h"
#include "storage/distributed/bucket_entry_layout.h"

namespace mooncake {
namespace {
namespace mi = moonindex;

template <typename T>
MoonIndexClient::Results<T> Errors(size_t size, ErrorCode error) {
    return MoonIndexClient::Results<T>(size, tl::unexpected(error));
}

ErrorCode ToStore(mi::RpcFailure error) {
    switch (error) {
        case mi::RpcFailure::NoServer:
            return ErrorCode::DFS_SERVICE_UNAVAILABLE;
        case mi::RpcFailure::Timeout:
        case mi::RpcFailure::Deadline:
            return ErrorCode::DFS_NETWORK_TIMEOUT;
        default:
            return ErrorCode::RPC_FAIL;
    }
}

bool ValidLocation(const mi::Replicas& replicas, ReplicaStatus status,
                   mi::DfsLayout geometry, UUID& owner) {
    if (replicas.size() != 1 || !replicas[0].is_dfs_replica() ||
        replicas[0].status != status) {
        return false;
    }
    const auto& desc = replicas[0].get_dfs_descriptor();
    auto layout = RebuildBucketEntryLayout(desc.offset, desc.object_size,
                                           geometry.alignment);
    const auto epoch = mi::ParseServerEpoch(desc.file_path);
    if (!epoch || mi::StoreEpoch(*epoch) != desc.MasterEpoch() ||
        !desc.AllocationGeneration() ||
        (owner != UUID{} && owner != desc.MasterEpoch())) {
        return false;
    }
    owner = desc.MasterEpoch();
    return layout && layout->aligned_size == desc.aligned_size &&
           layout->end() <= geometry.bucket_capacity && desc.shard_idx > 0;
}

mi::Deadline DeadlineAfter(uint32_t timeout_ms) {
    return std::chrono::steady_clock::now() +
           std::chrono::milliseconds(timeout_ms);
}

// Resolve only the supplied process. Recheck membership for each action:
// an owner can retire while we wait for the other reply.
template <auto Method, class Meta>
mi::BatchReply<void> SendCompletionOnce(mi::ServerRouter& router,
                                        const mi::ChannelContext& caller,
                                        uint32_t timeout_ms,
                                        const std::vector<Meta>& items,
                                        const UUID& owner) {
    const auto deadline = DeadlineAfter(timeout_ms);
    auto target = router.FindOwner(owner);
    return router.CallBatch<Method>(target, items.size(), deadline, caller,
                                    items, ReplicaType::DFS, "default", owner);
}

// The direct API accepts one owner, with no classic fallback. Staged writes
// already validated the metadata against the allocation in PutCompletion.
template <auto Method, class Meta>
mi::Batch<void> CompleteDirect(mi::ServerRouter& router,
                               const mi::ChannelContext& caller,
                               uint32_t timeout_ms,
                               const std::vector<Meta>& items,
                               ReplicaType replica_type, const UUID& epoch) {
    auto results = Errors<void>(items.size(), ErrorCode::INVALID_PARAMS);
    if (replica_type != ReplicaType::DFS || epoch == UUID{}) return results;
    std::unordered_set<std::string_view> seen;
    std::vector<Meta> valid;
    std::vector<size_t> indices;
    for (size_t i = 0; i < items.size(); ++i) {
        if (items[i].dfs_generation && seen.insert(items[i].key).second) {
            valid.push_back(items[i]);
            indices.push_back(i);
        }
    }
    if (valid.empty()) return results;
    auto reply =
        SendCompletionOnce<Method>(router, caller, timeout_ms, valid, epoch);
    for (size_t i = 0; i < indices.size(); ++i) {
        if (reply) {
            results[indices[i]] = (*reply)[i];
        } else {
            results[indices[i]] = tl::unexpected(ToStore(reply.error()));
        }
    }
    return results;
}

}  // namespace

MoonIndexClient::MoonIndexClient(std::shared_ptr<mi::ServerRouter> router,
                                 UUID client_id, uint64_t capacity,
                                 uint64_t alignment, uint32_t timeout_ms)
    : router_(std::move(router)),
      context_{client_id, {capacity, alignment}},
      timeout_ms_(timeout_ms) {
    if (!router_ || client_id == UUID{} || !timeout_ms_ ||
        !mi::IsEncodableLayout(context_.layout)) {
        throw std::invalid_argument("Invalid MoonIndex client options");
    }
}

MoonIndexClient::Results<MoonIndexClient::Replicas>
MoonIndexClient::BatchPutStart(
    const Keys& keys, const std::vector<std::vector<uint64_t>>& lengths,
    const ReplicateConfig& config) {
    const auto n = keys.size();
    if (n != lengths.size() || n > UINT32_MAX || config.dfs_replica_num != 1 ||
        config.replica_num || config.nof_replica_num ||
        !config.ValidSessionIds(n) || !config.HasValidKeyHints(n)) {
        return Errors<Replicas>(n, ErrorCode::INVALID_PARAMS);
    }
    if (!n) return {};
    const auto deadline = DeadlineAfter(timeout_ms_);
    auto totals = detail::BatchSliceTotals<true>(lengths);
    if (totals.size() != n) {
        return Errors<Replicas>(n, ErrorCode::INVALID_PARAMS);
    }
    const auto target = router_->SelectTarget();
    auto reply = router_->CallBatch<&mi::Channel::BatchPutStart>(
        target, n, deadline, context_, keys, totals, config, "default");
    UUID owner{};
    if (!reply) return Errors<Replicas>(n, ToStore(reply.error()));
    for (size_t i = 0; i < n; ++i) {
        const auto& item = (*reply)[i];
        if (!item) continue;
        if (!ValidLocation(*item, ReplicaStatus::PROCESSING, context_.layout,
                           owner) ||
            item->front().get_dfs_descriptor().object_size != totals[i]) {
            return Errors<Replicas>(n, ErrorCode::RPC_FAIL);
        }
    }
    if (owner != UUID{} && !router_->BindOwner(target, owner)) {
        return Errors<Replicas>(n, ErrorCode::DFS_SERVICE_UNAVAILABLE);
    }
    return std::move(*reply);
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
    const auto deadline = DeadlineAfter(timeout_ms_);
    const auto target = router_->SelectTarget();
    auto reply = router_->CallBatch<&mi::Channel::BatchGetReplicaList>(
        target, n, deadline, context_, keys, "default", policy);
    UUID owner{};
    if (!reply) return Errors<Response>(n, ToStore(reply.error()));
    for (const auto& item : *reply) {
        if (!item) continue;
        if (!item->lease_ttl_ms || item->lease_ttl_ms > UINT32_MAX ||
            !ValidLocation(item->replicas, ReplicaStatus::COMPLETE,
                           context_.layout, owner)) {
            return Errors<Response>(n, ErrorCode::RPC_FAIL);
        }
    }
    if (owner != UUID{} && !router_->BindOwner(target, owner)) {
        return Errors<Response>(n, ErrorCode::DFS_SERVICE_UNAVAILABLE);
    }
    return std::move(*reply);
}

MoonIndexClient::Results<bool> MoonIndexClient::BatchExistKey(
    const Keys& keys, ReadSourcePolicy policy) {
    const auto n = keys.size();
    if (policy != ReadSourcePolicy::DFS_ONLY) {
        return Errors<bool>(n, ErrorCode::INVALID_PARAMS);
    }
    if (!n) return {};
    const auto deadline = DeadlineAfter(timeout_ms_);
    auto reply = router_->CallBatch<&mi::Channel::BatchExistKey>(
        router_->SelectTarget(), n, deadline, context_, keys, "default",
        policy);
    if (!reply) return Errors<bool>(n, ToStore(reply.error()));
    return std::move(*reply);
}

MoonIndexClient::Results<void> MoonIndexClient::BatchPutEndV2(
    const std::vector<ObjectMetaV2>& items, ReplicaType type,
    const UUID& dfs_epoch) {
    return CompleteDirect<&mi::Channel::BatchPutEndV2>(
        *router_, context_, timeout_ms_, items, type, dfs_epoch);
}

MoonIndexClient::Results<void> MoonIndexClient::BatchPutRevokeV2(
    const std::vector<RevokeObjectMetaV2>& items, ReplicaType type,
    const UUID& dfs_epoch) {
    return CompleteDirect<&mi::Channel::BatchPutRevokeV2>(
        *router_, context_, timeout_ms_, items, type, dfs_epoch);
}

MoonIndexClient::PutCompletion::PutCompletion(
    const MoonIndexClient& client, const Keys& keys,
    const std::vector<DistributedFSDescriptor>& locations)
    : router_(client.router_),
      context_(client.context_),
      timeout_ms_(client.timeout_ms_),
      outcomes_(keys.size()) {
    if (keys.size() != locations.size()) {
        valid_ = false;
        return;
    }
    items_.reserve(keys.size());
    pending_.reserve(keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        const auto& desc = locations[i];
        const auto epoch = mi::ParseServerEpoch(desc.file_path);
        const bool matches = epoch && desc.shard_idx > 0 &&
                             mi::StoreEpoch(*epoch) == desc.MasterEpoch();
        items_.push_back({keys[i], desc.MasterEpoch(),
                          matches ? desc.AllocationGeneration() : 0,
                          std::nullopt, std::nullopt});
        if (!pending_.emplace(items_.back().key, i).second) valid_ = false;
    }
}

void MoonIndexClient::PutCompletion::Add(const std::string& key,
                                         uint64_t generation, ReplicaType type,
                                         const UUID& epoch,
                                         mi::PutAction action,
                                         std::optional<uint64_t> checksum) {
    if (sealed_) return;
    const auto it = pending_.find(key);
    if (it == pending_.end()) {
        // An unknown or repeated action makes ownership ambiguous.
        valid_ = false;
        return;
    }
    auto& item = items_[it->second];
    item.action = action;
    item.checksum = checksum;
    if (type != ReplicaType::DFS || epoch == UUID{} || epoch != item.owner ||
        generation != item.generation) {
        item.generation = 0;
    }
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
    if (sealed_.exchange(true)) return ErrorCode::INVALID_PARAMS;
    return SendGroups();
}

ErrorCode MoonIndexClient::PutCompletion::SendGroups() {
    if (!valid_ || !pending_.empty()) return ErrorCode::INVALID_PARAMS;

    struct Group {
        std::vector<ObjectMetaV2> ends;
        std::vector<RevokeObjectMetaV2> revokes;
        std::vector<size_t> end_indices;
        std::vector<size_t> revoke_indices;
    };
    std::map<UUID, Group> groups;
    for (size_t i = 0; i < items_.size(); ++i) {
        auto& item = items_[i];
        if (!item.generation) continue;
        auto& group = groups[item.owner];
        if (item.action == mi::PutAction::END) {
            group.ends.push_back(
                {std::move(item.key), item.checksum, item.generation});
            group.end_indices.push_back(i);
        } else {
            group.revokes.push_back({std::move(item.key), item.generation});
            group.revoke_indices.push_back(i);
        }
    }

    // The Store feeds callbacks in chunks of 128. Send only after all
    // actions are final. A lost End reply must never become a Revoke.
    for (const auto& [epoch, group] : groups) {
        auto send = [&]<auto Method>(const auto& metas,
                                     const std::vector<size_t>& indices) {
            if (metas.empty()) return;
            auto reply = SendCompletionOnce<Method>(*router_, context_,
                                                    timeout_ms_, metas, epoch);
            if (!reply) {
                const auto reason = reply.error();
                const bool unsent = reason == mi::RpcFailure::NoServer ||
                                    reason == mi::RpcFailure::Deadline;
                const auto state = unsent ? State::NotSent : State::Unknown;
                for (auto i : indices) outcomes_[i] = {ToStore(reason), state};
                return;
            }
            for (size_t j = 0; j < indices.size(); ++j) {
                const auto& result = (*reply)[j];
                outcomes_[indices[j]] = {
                    result ? ErrorCode::OK : result.error(), State::Confirmed};
            }
        };
        send.template operator()<&mi::Channel::BatchPutEndV2>(
            group.ends, group.end_indices);
        send.template operator()<&mi::Channel::BatchPutRevokeV2>(
            group.revokes, group.revoke_indices);
    }
    for (const auto& result : outcomes_) {
        if (result.error != ErrorCode::OK) return result.error;
    }
    return ErrorCode::OK;
}

void MoonIndexClient::PutCompletion::Finish(size_t& end_ok, size_t& revoke_ok,
                                            size_t& end_failed,
                                            size_t& revoke_failed) {
    if (sealed_.exchange(true)) return;
    const auto status = SendGroups();
    size_t unknown = 0, stale = 0, unsent = 0;
    for (size_t i = 0; i < outcomes_.size(); ++i) {
        const auto& outcome = outcomes_[i];
        const bool end =
            i < items_.size() && items_[i].action == mi::PutAction::END;
        if (outcome.error == ErrorCode::OK) {
            ++(end ? end_ok : revoke_ok);
        } else {
            ++(end ? end_failed : revoke_failed);
            unknown += outcome.state == State::Unknown;
            unsent += outcome.state == State::NotSent;
            stale += outcome.error == ErrorCode::INVALID_WRITE;
        }
    }
    if (status != ErrorCode::OK) {
        LOG(WARNING) << "MoonIndex completion failed: " << status
                     << ", unknown=" << unknown << ", stale=" << stale
                     << ", unsent=" << unsent;
    }
}

MoonIndexClient::Results<mi::Verify>
MoonIndexClient::BatchInvalidateDfsBucketsV2(const mi::Reports& reports,
                                             const UUID& dfs_epoch) {
    using Verify = mi::Verify;
    auto results = Errors<Verify>(reports.size(), ErrorCode::INVALID_PARAMS);
    if (dfs_epoch == UUID{} || reports.empty()) return results;
    mi::Reports unique;
    std::unordered_map<int64_t, size_t> positions;
    for (const auto& report : reports) {
        const auto id = report.bucket_id;
        if (id <= 0 || id > kMaxBucketId) continue;
        if (positions.emplace(id, unique.size()).second) {
            unique.push_back(report);
        }
    }
    if (unique.empty()) return results;
    auto target = router_->FindOwner(dfs_epoch, true);
    auto reply = router_->CallBatch<&mi::Channel::BatchInvalidateDfsBucketsV2>(
        target, unique.size(), DeadlineAfter(timeout_ms_), context_, unique,
        "default", dfs_epoch);
    for (size_t i = 0; i < reports.size(); ++i) {
        auto it = positions.find(reports[i].bucket_id);
        if (it == positions.end()) continue;
        if (!reply) {
            results[i] = tl::unexpected(ToStore(reply.error()));
            continue;
        }
        const auto& item = (*reply)[it->second];
        if (item && *item > Verify::VERIFY_UNAVAILABLE) {
            results[i] = tl::unexpected(ErrorCode::RPC_FAIL);
        } else {
            results[i] = item;
        }
    }
    return results;
}

}  // namespace mooncake
