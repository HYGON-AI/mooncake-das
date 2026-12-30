#include "moonindex/client.h"

#include <algorithm>
#include <map>
#include <span>
#include <stdexcept>
#include <unordered_set>
#include <glog/logging.h>

#include "client_metric.h"
#include "moonindex/route_plan.h"
#include "moonindex/write_gate.h"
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

template <class T>
std::vector<T> Gather(const std::vector<T>& values,
                      const std::vector<size_t>& slots) {
    std::vector<T> subset;
    subset.reserve(slots.size());
    for (auto slot : slots) subset.push_back(values[slot]);
    return subset;
}

// Each target may return a different owner. Validate and bind before
// mixing any positions from this group with another server's results.
template <class T, class Check>
mi::BatchReply<T> BindLocations(mi::ServerRouter& router,
                                const mi::TargetGroup& group,
                                mi::BatchReply<T> reply, Check check,
                                UUID* bound = nullptr) {
    if (!reply) return reply;
    UUID owner{};
    for (size_t i = 0; i < reply->size(); ++i) {
        const auto& item = (*reply)[i];
        if (item && !check(*item, i, owner)) {
            return tl::unexpected(mi::RpcFailure::InvalidResponse);
        }
    }
    if (owner != UUID{} && !router.BindOwner(group.target, owner)) {
        return tl::unexpected(mi::RpcFailure::NoServer);
    }
    if (bound) *bound = owner;
    return reply;
}

template <class T, auto Method, class Send>
mi::Batch<T> RouteBatch(
    mi::ServerRouter& router, const mi::ChannelContext& client,
    const std::shared_ptr<const mi::RoutingSnapshot>& snapshot,
    const mi::Keys& keys, const BatchRouteHints& hints, mi::Deadline deadline,
    std::string_view routing_namespace, Send send,
    const mi::WriteBatch* writes = nullptr) {
    static const mi::RoutingSnapshot empty;
    auto plan = mi::BuildRoutePlan(snapshot ? *snapshot : empty, keys, hints,
                                   routing_namespace);
    if (!plan) return Errors<T>(keys.size(), plan.error());
    if (plan->empty()) return {};
    if (plan->size() == 1) {
        auto reply = send(plan->front(), keys);
        if (!reply) return Errors<T>(keys.size(), ToStore(reply.error()));
        return std::move(*reply);
    }

    // RunGroups joins every submission. Each worker writes only its own
    // reply and the caller scatters them after the join.
    std::vector<mi::BatchReply<T>> replies(
        plan->size(), tl::unexpected(mi::RpcFailure::InvalidResponse));
    std::vector<size_t> pending;
    pending.reserve(plan->size());
    for (size_t i = 0; i < plan->size(); ++i) {
        const auto& group = (*plan)[i];
        if (writes && writes->Blocked(group.target)) {
            router.Unsent<Method>(group.target, group.slots.size(),
                                  mi::RpcOutcome::Throttled);
            replies[i] = tl::unexpected(mi::RpcFailure::NoServer);
        } else if (auto failure = router.Blocked(group.target)) {
            client.NetworkThrottled(mi::ClientMethod<mi::Channel, Method>(),
                                    *failure);
            router.Unsent<Method>(group.target, group.slots.size(),
                                  mi::RpcOutcome::Throttled);
            replies[i] = tl::unexpected(*failure);
        } else {
            pending.push_back(i);
        }
    }
    const auto batch_id = mi::RpcBatchScope::Current();
    auto run = [&](size_t index, mi::Reply<void> admission) {
        std::optional<mi::RpcBatchScope> scope;
        if (batch_id) scope.emplace(batch_id);
        const auto i = pending[index];
        const auto& group = (*plan)[i];
        if (!admission) {
            router.Unsent<Method>(group.target, group.slots.size(),
                                  mi::RpcOutcome::NotSent);
            replies[i] = tl::unexpected(admission.error());
            return;
        }
        replies[i] = send(group, Gather(keys, group.slots));
    };
    router.RunGroups(pending.size(), deadline, run);
    auto results = Errors<T>(keys.size(), ErrorCode::RPC_FAIL);
    for (size_t i = 0; i < plan->size(); ++i) {
        const auto& slots = (*plan)[i].slots;
        auto& reply = replies[i];
        for (size_t j = 0; j < slots.size(); ++j) {
            if (reply) {
                results[slots[j]] = std::move((*reply)[j]);
            } else {
                results[slots[j]] = tl::unexpected(ToStore(reply.error()));
            }
        }
    }
    return results;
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
    : MoonIndexClient(std::move(router), client_id, capacity, alignment,
                      timeout_ms, "default") {}

MoonIndexClient::MoonIndexClient(std::shared_ptr<mi::ServerRouter> router,
                                 UUID client_id, uint64_t capacity,
                                 uint64_t alignment, uint32_t timeout_ms,
                                 std::string routing_namespace,
                                 std::shared_ptr<ClientMetric> metrics)
    : router_(std::move(router)),
      context_{client_id, {capacity, alignment}, std::move(metrics)},
      timeout_ms_(timeout_ms),
      routing_namespace_(std::move(routing_namespace)) {
    if (!router_ || client_id == UUID{} || !timeout_ms_ ||
        routing_namespace_.empty() || routing_namespace_.size() > UINT32_MAX ||
        !mi::IsEncodableLayout(context_.layout)) {
        throw std::invalid_argument("Invalid MoonIndex client options");
    }
    write_gate_ =
        std::make_shared<mi::WriteGate>(router_, context_, timeout_ms_);
}

MoonIndexClient::Results<MoonIndexClient::Replicas>
MoonIndexClient::BatchPutStart(
    const Keys& keys, const std::vector<std::vector<uint64_t>>& lengths,
    const ReplicateConfig& config) {
    return BatchPutStartWithRouting(keys, lengths, config, {});
}

MoonIndexClient::Results<MoonIndexClient::Replicas>
MoonIndexClient::BatchPutStartWithRouting(
    const Keys& keys, const std::vector<std::vector<uint64_t>>& lengths,
    const ReplicateConfig& config, const BatchRouteHints& hints) {
    return StartOnSnapshot(keys, lengths, config, hints, router_->Snapshot());
}

MoonIndexClient::Results<MoonIndexClient::Replicas>
MoonIndexClient::StartOnSnapshot(
    const Keys& keys, const std::vector<std::vector<uint64_t>>& lengths,
    const ReplicateConfig& config, const BatchRouteHints& hints,
    const Snapshot& snapshot, const std::shared_ptr<mi::WriteBatch>& batch) {
    const auto n = keys.size();
    if (n != lengths.size() || n > UINT32_MAX || config.dfs_replica_num != 1 ||
        config.replica_num || config.nof_replica_num ||
        !config.ValidSessionIds(n) || !config.HasValidKeyHints(n)) {
        return Errors<Replicas>(n, ErrorCode::INVALID_PARAMS);
    }
    const auto deadline = DeadlineAfter(timeout_ms_);
    auto totals = detail::BatchSliceTotals<true>(lengths);
    if (totals.size() != n) {
        return Errors<Replicas>(n, ErrorCode::INVALID_PARAMS);
    }
    constexpr auto rpc = &mi::Channel::BatchPutStart;
    auto send = [&](const mi::TargetGroup& group, const Keys& subset) {
        auto call =
            [&](const std::vector<uint64_t>& sizes,
                const ReplicateConfig& cfg) -> mi::BatchReply<Replicas> {
            // Only Store-managed submissions need a completion reservation.
            // Recheck health after any group scheduling delay.
            std::shared_ptr<mi::WritePermit> permit;
            if (batch) {
                auto grant = batch->Reserve(group.target, subset);
                if (!grant) {
                    router_->Unsent<&mi::Channel::BatchPutStart>(
                        group.target, sizes.size(), mi::RpcOutcome::Throttled);
                    return Errors<Replicas>(subset.size(), grant.error());
                }
                permit = std::move(*grant);
            }
            auto reply = router_->CallBatch<&mi::Channel::BatchPutStart>(
                group.target, subset.size(), deadline, context_, subset, sizes,
                cfg, "default");
            auto check = [&](const Replicas& item, size_t i, UUID& owner) {
                return ValidLocation(item, ReplicaStatus::PROCESSING,
                                     context_.layout, owner) &&
                       item.front().get_dfs_descriptor().object_size ==
                           sizes[i];
            };
            UUID id{};
            auto result =
                BindLocations(*router_, group, std::move(reply), check, &id);
            if (permit) {
                std::optional<mi::RpcFailure> failure;
                if (!result) failure = result.error();
                batch->Started(permit, id, failure);
            }
            return result;
        };
        if (subset.size() == n) return call(totals, config);
        return call(Gather(totals, group.slots),
                    config.ForKeySubset(group.slots));
    };
    return RouteBatch<Replicas, rpc>(*router_, context_, snapshot, keys, hints,
                                     deadline, routing_namespace_, send,
                                     batch.get());
}

MoonIndexClient::Results<GetReplicaListResponse>
MoonIndexClient::BatchGetReplicaList(const Keys& keys,
                                     const std::string& tenant_id,
                                     ReadSourcePolicy policy) {
    return BatchGetReplicaListWithRouting(keys, tenant_id, policy, {});
}

MoonIndexClient::Results<GetReplicaListResponse>
MoonIndexClient::BatchGetReplicaListWithRouting(const Keys& keys,
                                                const std::string& tenant_id,
                                                ReadSourcePolicy policy,
                                                const BatchRouteHints& hints) {
    return GetOnSnapshot(keys, tenant_id, policy, hints, router_->Snapshot());
}

MoonIndexClient::Results<mi::QueryResponse> MoonIndexClient::GetOnSnapshot(
    const Keys& keys, const std::string& tenant_id, ReadSourcePolicy policy,
    const BatchRouteHints& hints, const Snapshot& snapshot) {
    using Response = GetReplicaListResponse;
    if (!TenantId(tenant_id).IsDefault() ||
        policy != ReadSourcePolicy::DFS_ONLY) {
        return Errors<Response>(keys.size(), ErrorCode::INVALID_PARAMS);
    }
    const auto deadline = DeadlineAfter(timeout_ms_);
    constexpr auto rpc = &mi::Channel::BatchGetReplicaList;
    auto send = [&](const mi::TargetGroup& group, const Keys& subset) {
        auto reply =
            router_->CallBatch<rpc>(group.target, subset.size(), deadline,
                                    context_, subset, "default", policy);
        auto check = [&](const Response& item, size_t, UUID& owner) {
            return item.lease_ttl_ms && item.lease_ttl_ms <= UINT32_MAX &&
                   ValidLocation(item.replicas, ReplicaStatus::COMPLETE,
                                 context_.layout, owner);
        };
        return BindLocations(*router_, group, std::move(reply), check);
    };
    return RouteBatch<Response, rpc>(*router_, context_, snapshot, keys, hints,
                                     deadline, routing_namespace_, send);
}

MoonIndexClient::Results<bool> MoonIndexClient::BatchExistKey(
    const Keys& keys, ReadSourcePolicy policy) {
    return BatchExistKeyWithRouting(keys, policy, {});
}

MoonIndexClient::Results<bool> MoonIndexClient::BatchExistKeyWithRouting(
    const Keys& keys, ReadSourcePolicy policy, const BatchRouteHints& hints) {
    return ExistOnSnapshot(keys, policy, hints, router_->Snapshot());
}

MoonIndexClient::Results<bool> MoonIndexClient::ExistOnSnapshot(
    const Keys& keys, ReadSourcePolicy policy, const BatchRouteHints& hints,
    const Snapshot& snapshot) {
    if (policy != ReadSourcePolicy::DFS_ONLY) {
        return Errors<bool>(keys.size(), ErrorCode::INVALID_PARAMS);
    }
    const auto deadline = DeadlineAfter(timeout_ms_);
    constexpr auto rpc = &mi::Channel::BatchExistKey;
    auto send = [&](const mi::TargetGroup& group, const Keys& subset) {
        return router_->CallBatch<rpc>(group.target, subset.size(), deadline,
                                       context_, subset, "default", policy);
    };
    return RouteBatch<bool, rpc>(*router_, context_, snapshot, keys, hints,
                                 deadline, routing_namespace_, send);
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
    end_count_ += action == mi::PutAction::END;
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

namespace {
using Completion = MoonIndexClient::PutCompletion;

struct Counts {
    size_t total = 0;
    size_t ok = 0;
    size_t unknown = 0;

    void Add(const Completion::Outcome& outcome) {
        ++total;
        ok += outcome.error == ErrorCode::OK;
        unknown += outcome.state == Completion::State::Unknown;
    }
};

void Record(DfsMetric* metric, const Counts& end, const Counts& revoke) {
    if (!metric) return;
    metric->RecordMoonIndexWrites("published", end.ok);
    metric->RecordMoonIndexWrites("revoked", revoke.ok);
    metric->RecordMoonIndexWrites("end_failed",
                                  end.total - end.ok - end.unknown);
    metric->RecordMoonIndexWrites("revoke_failed",
                                  revoke.total - revoke.ok - revoke.unknown);
    metric->RecordMoonIndexWrites("end_unknown", end.unknown);
    metric->RecordMoonIndexWrites("revoke_unknown", revoke.unknown);
}

// Only synchronous callers retain ordered outcomes. Fold background
// replies on arrival so a slow owner never retains other owners' slots.
Counts ApplyReply(size_t count, const mi::BatchReply<void>& reply,
                  std::span<Completion::Outcome> outcomes = {},
                  std::span<const size_t> indices = {}) {
    using State = Completion::State;
    if (!reply) {
        const auto reason = reply.error();
        const bool unsent = reason == mi::RpcFailure::NoServer ||
                            reason == mi::RpcFailure::Deadline;
        const auto state = unsent ? State::NotSent : State::Unknown;
        for (auto i : indices) outcomes[i] = {ToStore(reason), state};
        return {count, 0, unsent ? 0 : count};
    }
    Counts tally;
    for (size_t j = 0; j < count; ++j) {
        const auto& result = (*reply)[j];
        const Completion::Outcome outcome{
            result ? ErrorCode::OK : result.error(), State::Confirmed};
        if (!indices.empty()) outcomes[indices[j]] = outcome;
        tally.Add(outcome);
    }
    return tally;
}

// No writer, staging bytes, request payloads or per-owner permits here.
// A submission reference prevents inline replies from finishing the batch
// while more groups are being launched.
struct CompletionState {
    std::mutex mutex;
    size_t remaining = 1;
    Counts end, revoke;
    std::shared_ptr<DfsMetric> metric;
    Completion::OnFinish done;

    void Add() {
        std::lock_guard lock(mutex);
        ++remaining;
    }

    void Complete(bool publish = false, Counts group = {}) {
        {
            std::lock_guard lock(mutex);
            auto& counters = publish ? end : revoke;
            counters.ok += group.ok;
            counters.unknown += group.unknown;
            if (--remaining) return;
        }
        try {
            Record(metric.get(), end, revoke);
        } catch (...) {
            LOG(WARNING) << "MoonIndex completion metrics failed";
        }
        auto finish = std::move(done);
        try {
            if (finish) {
                finish(end.ok, revoke.ok, end.total - end.ok,
                       revoke.total - revoke.ok);
            }
        } catch (...) {
            LOG(WARNING) << "MoonIndex completion callback failed";
        }
    }
};
}  // namespace

void MoonIndexClient::PutCompletion::Observe(DfsMetric* metric) const {
    if (!metric || outcomes_.size() != items_.size()) return;
    Counts end, revoke;
    for (size_t i = 0; i < items_.size(); ++i) {
        if (!items_[i].action) continue;
        auto& counts = *items_[i].action == mi::PutAction::END ? end : revoke;
        counts.Add(outcomes_[i]);
    }
    Record(metric, end, revoke);
}

template <class Dispatch>
void MoonIndexClient::PutCompletion::DispatchGroups(Dispatch dispatch,
                                                    bool save_indices) {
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
            if (save_indices) group.end_indices.push_back(i);
        } else {
            group.revokes.push_back({std::move(item.key), item.generation});
            if (save_indices) group.revoke_indices.push_back(i);
        }
    }
    // The Store feeds callbacks in chunks of 128. Send only after all
    // actions are final. A lost End reply must never become a Revoke.
    for (auto& [epoch, group] : groups) {
        if (!group.ends.empty()) {
            dispatch.template operator()<&mi::Channel::BatchPutEndV2>(
                epoch, group.ends, group.end_indices);
        }
        if (!group.revokes.empty()) {
            dispatch.template operator()<&mi::Channel::BatchPutRevokeV2>(
                epoch, group.revokes, group.revoke_indices);
        }
    }
}

ErrorCode MoonIndexClient::PutCompletion::SendGroups() {
    if (!valid_ || !pending_.empty()) return ErrorCode::INVALID_PARAMS;
    DispatchGroups([&]<auto Method>(const UUID& owner, const auto& metas,
                                    const auto& indices) {
        auto rpc = SendCompletionOnce<Method>(*router_, context_, timeout_ms_,
                                              metas, owner);
        ApplyReply(indices.size(), rpc, outcomes_, indices);
    });
    for (const auto& result : outcomes_) {
        if (result.error != ErrorCode::OK) return result.error;
    }
    return ErrorCode::OK;
}

void MoonIndexClient::PutCompletion::FinishAsync(
    std::shared_ptr<mi::WriteBatch> batch, std::shared_ptr<DfsMetric> metric,
    OnFinish done) {
    if (sealed_.exchange(true)) {
        if (done) done(0, 0, 0, 0);
        return;
    }
    std::shared_ptr<CompletionState> state;
    try {
        state = std::make_shared<CompletionState>();
    } catch (...) {
        if (done) done(0, 0, end_count_, outcomes_.size() - end_count_);
        return;
    }
    state->metric = std::move(metric);
    state->done = std::move(done);
    state->end.total = end_count_;
    state->revoke.total = outcomes_.size() - state->end.total;

    auto submit = [&]<auto Method, class Meta>(const UUID& owner,
                                               std::vector<Meta>& metas,
                                               const std::vector<size_t>&) {
        const auto count = metas.size();
        constexpr bool end = std::is_same_v<Meta, ObjectMetaV2>;
        state->Add();
        try {
            auto permit = batch ? batch->Find(owner) : nullptr;
            if (!permit) {
                // Older injected Channels only implement synchronous RPC.
                // Never fall back after dispatch or redirect a lost owner.
                auto target = router_->FindOwner(owner);
                if (target && !mi::ServerRouter::SupportsAsync(target)) {
                    auto reply = SendCompletionOnce<Method>(
                        *router_, context_, timeout_ms_, metas, owner);
                    state->Complete(end, ApplyReply(count, reply));
                    return;
                }
            }
            auto deadline = DeadlineAfter(timeout_ms_);
            auto payload =
                std::make_shared<std::vector<Meta>>(std::move(metas));
            mi::AsyncRequest<Meta> request{
                deadline, context_, owner, std::move(payload),
                batch ? batch->BatchId() : mi::RpcBatchScope::Current()};
            auto flight = permit ? permit->Begin() : nullptr;
            auto complete = [state, flight, count](mi::BatchReply<void> res) {
                if (flight) {
                    std::optional<mi::RpcFailure> error;
                    if (!res) error = res.error();
                    flight->Finish(error);
                }
                state->Complete(end, ApplyReply(count, res));
            };
            if constexpr (end) {
                router_->SubmitEnd(std::move(request), std::move(complete));
            } else {
                router_->SubmitRevoke(std::move(request), std::move(complete));
            }
        } catch (...) {
            // Submission never retries. Untouched slots remain NotSent.
            state->Complete();
        }
    };
    if (valid_ && pending_.empty()) {
        try {
            DispatchGroups(submit, false);
        } catch (...) {
            LOG(WARNING) << "MoonIndex terminal grouping failed";
        }
    }
    state->Complete();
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
