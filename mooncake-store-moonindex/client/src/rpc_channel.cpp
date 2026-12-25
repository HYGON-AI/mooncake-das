#include "moonindex/router.h"

#include <algorithm>
#include <chrono>
#include <memory>
#include <optional>
#include <type_traits>
#include <utility>

#include "master_client.h"
#include "rpc_batch_invoker.h"
#include "storage/distributed/bucket_entry_layout.h"

namespace mooncake::moonindex {
namespace {

using Service = MoonIndexRpcContract;
using StoreError = mooncake::ErrorCode;

template <class T>
Batch<T> Errors(size_t count, ErrorCode code) {
    return Batch<T>(count, tl::unexpected(static_cast<StoreError>(code)));
}

auto Malformed() { return tl::unexpected(RpcFailure::InvalidResponse); }

bool CanRead(const std::string& tenant, ReadSourcePolicy policy) {
    return tenant == "default" && (policy == ReadSourcePolicy::DEFAULT ||
                                   policy == ReadSourcePolicy::DFS_ONLY);
}

// A zero budget disables server queue expiry. Never encode an expired
// deadline as zero. SendRpcOnce checks the absolute deadline again.
uint32_t QueueBudget(Deadline deadline) {
    using namespace std::chrono;
    const auto left = ceil<milliseconds>(deadline - steady_clock::now());
    return static_cast<uint32_t>(
        std::clamp<int64_t>(left.count(), 1, UINT32_MAX));
}

template <class Location>
std::optional<Replicas> ToReplica(Location& item, DfsLayout layout,
                                  ReplicaStatus state) {
    const auto epoch = ParseServerEpoch(item.file_path);
    const auto gen = EncodeDfsGeneration(layout, item.shard_idx, item.offset);
    if (!epoch || !gen || !item.object_size ||
        item.object_size > kMaxObjectSize) {
        return std::nullopt;
    }
    const auto entry = RebuildBucketEntryLayout(item.offset, item.object_size,
                                                layout.alignment);
    if (!entry || entry->aligned_size != item.aligned_size ||
        entry->end() > layout.bucket_capacity) {
        return std::nullopt;
    }
    auto dfs = MakeBucketDescriptor(*entry, item.shard_idx, *gen);
    dfs.file_path = std::move(item.file_path);
    dfs.master_epoch = StoreEpoch(*epoch);
    // MoonIndex has one replica per allocation. Its ID is local to the
    // issuing epoch and is never used to route a completion.
    Replicas result;
    result.push_back({*gen, std::move(dfs), state});
    return result;
}

BatchReply<Replicas> StartResults(BatchPutStartResponse response,
                                  const std::vector<uint64_t>& totals,
                                  DfsLayout layout) {
    const auto count = totals.size();
    if (response.status != ErrorCode::OK) {
        return Errors<Replicas>(count, response.status);
    }
    const auto& codes = response.key_status;
    if (codes.size() != count ||
        (!response.allocated_items.empty() &&
         response.alignment != layout.alignment) ||
        std::count(codes.begin(), codes.end(), ErrorCode::OK) !=
            static_cast<ptrdiff_t>(response.allocated_items.size())) {
        return Malformed();
    }
    auto result = Errors<Replicas>(count, ErrorCode::INTERNAL_ERROR);
    for (size_t i = 0; i < count; ++i) {
        if (codes[i] != ErrorCode::OK) {
            result[i] = tl::unexpected(static_cast<StoreError>(codes[i]));
        }
    }
    for (auto& item : response.allocated_items) {
        const auto i = item.input_index;
        if (i >= count || codes[i] != ErrorCode::OK || result[i] ||
            item.object_size != totals[i]) {
            return Malformed();
        }
        auto replicas = ToReplica(item, layout, ReplicaStatus::PROCESSING);
        if (!replicas) return Malformed();
        result[i] = std::move(*replicas);
    }
    return result;
}

RpcFailure Failure(const coro_rpc::rpc_error& error) {
    using coro_rpc::errc;
    if (error.code == errc::timed_out) return RpcFailure::Timeout;
    if (error.code == errc::operation_canceled) return RpcFailure::Deadline;
    if (error.code == errc::not_connected || error.code == errc::io_error) {
        return RpcFailure::Disconnected;
    }
    return RpcFailure::InvalidResponse;
}

class RpcChannel final : public Channel {
   public:
    RpcChannel(std::string address,
               std::shared_ptr<RpcClientPool::ClientPool> pool)
        : address_(std::move(address)), pool_(std::move(pool)) {}

    ~RpcChannel() override {
        if (!drain_.drain_for(std::chrono::seconds(30))) {
            LOG(ERROR) << "MoonIndex RPCs still in flight: " << address_;
        }
    }

    bool Probe() override {
        RpcDrainGuard::ScopedCall call(drain_);
        if (!call.ok()) return false;
        auto config = pool_->get_pool_config().client_config;
        const auto limit = detail::BatchBudget(
            std::chrono::steady_clock::now() + std::chrono::seconds(1),
            config.connect_timeout_duration);
        // Probe a fresh connection. An idle pooled socket may be stale.
        coro_rpc::coro_rpc_client probe(
            GetStoreRpcClientIoContextPool().get_executor(), config);
        return !async_simple::coro::syncAwait(probe.connect(address_, limit));
    }

    BatchReply<Replicas> BatchPutStart(Deadline deadline,
                                       const ChannelContext& client,
                                       const Keys& keys,
                                       const std::vector<uint64_t>& totals,
                                       const ReplicateConfig& config,
                                       const std::string& tenant) override {
        const auto count = keys.size();
        if (client.client_id == UUID{} || tenant != "default" ||
            totals.size() != count || count > UINT32_MAX ||
            config.replica_num || config.nof_replica_num ||
            config.dfs_replica_num != 1 || !config.HasValidKeyHints(count) ||
            !config.ValidSessionIds(count)) {
            return Errors<Replicas>(count, ErrorCode::INVALID_PARAMS);
        }
        if (!count) return Batch<Replicas>{};
        BatchPutStartRequest request;
        request.client_id = UuidToString(client.client_id);
        request.items.reserve(count);
        for (size_t i = 0; i < count; ++i) {
            request.items.push_back({keys[i], totals[i]});
        }
        request.rpc_timeout_ms = QueueBudget(deadline);
        auto reply = Send<&Service::BatchPutStart>(deadline, request);
        if (!reply) return tl::unexpected(reply.error());
        return StartResults(std::move(*reply), totals, client.layout);
    }

    BatchReply<QueryResponse> BatchGetReplicaList(
        Deadline deadline, const ChannelContext& client, const Keys& keys,
        const std::string& tenant, ReadSourcePolicy policy) override {
        const auto count = keys.size();
        if (!CanRead(tenant, policy)) {
            return Errors<QueryResponse>(count, ErrorCode::INVALID_PARAMS);
        }
        if (!count) return Batch<QueryResponse>{};
        BatchGetReplicaListRequest req{UuidToString(client.client_id), keys,
                                       QueueBudget(deadline)};
        auto reply = Send<&Service::BatchGetReplicaList>(deadline, req);
        if (!reply) return tl::unexpected(reply.error());
        if (reply->status != ErrorCode::OK) {
            return Errors<QueryResponse>(count, reply->status);
        }
        if (reply->items.size() != count) return Malformed();
        // The reader measures from before lookup. Never treat absolute
        // server Unix seconds as the client's remaining lease duration.
        const auto ttl = reply->read_protection_window_ms;
        Batch<QueryResponse> results;
        results.reserve(count);
        for (auto& item : reply->items) {
            if (item.status != ErrorCode::OK) {
                results.emplace_back(
                    tl::unexpected(static_cast<StoreError>(item.status)));
                continue;
            }
            auto replicas =
                ToReplica(item, client.layout, ReplicaStatus::COMPLETE);
            if (!replicas || !ttl || ttl > UINT32_MAX) return Malformed();
            QueryResponse hit{std::move(*replicas), ttl, item.object_checksum};
            hit.resolved_tenant_id = tenant;
            results.emplace_back(std::move(hit));
        }
        return results;
    }

    BatchReply<bool> BatchExistKey(Deadline deadline,
                                   const ChannelContext& client,
                                   const Keys& keys, const std::string& tenant,
                                   ReadSourcePolicy policy) override {
        const auto count = keys.size();
        if (!CanRead(tenant, policy)) {
            return Errors<bool>(count, ErrorCode::INVALID_PARAMS);
        }
        if (!count) return Batch<bool>{};
        BatchExistKeyRequest request{UuidToString(client.client_id), keys,
                                     QueueBudget(deadline)};
        auto reply = Send<&Service::BatchExistKey>(deadline, request);
        if (!reply) return tl::unexpected(reply.error());
        if (reply->status != ErrorCode::OK) {
            return Errors<bool>(count, reply->status);
        }
        const auto& codes = reply->key_status;
        if (reply->exists.size() != count ||
            (codes && codes->size() != count)) {
            return Malformed();
        }
        Batch<bool> results;
        results.reserve(count);
        for (size_t i = 0; i < count; ++i) {
            if (codes && (*codes)[i] != ErrorCode::OK) {
                results.emplace_back(
                    tl::unexpected(static_cast<StoreError>((*codes)[i])));
            } else {
                if (reply->exists[i] > 1) return Malformed();
                results.emplace_back(reply->exists[i] != 0);
            }
        }
        return results;
    }

    BatchReply<void> BatchPutEndV2(Deadline deadline,
                                   const ChannelContext& client,
                                   const std::vector<ObjectMetaV2>& items,
                                   ReplicaType type, const std::string& tenant,
                                   const UUID& epoch) override {
        return Complete<&Service::BatchPutEndV2, BatchPutEndV2Request>(
            deadline, client, items, type, tenant, epoch);
    }

    BatchReply<void> BatchPutRevokeV2(
        Deadline deadline, const ChannelContext& client,
        const std::vector<RevokeObjectMetaV2>& items, ReplicaType type,
        const std::string& tenant, const UUID& epoch) override {
        return Complete<&Service::BatchPutRevokeV2, BatchPutRevokeV2Request>(
            deadline, client, items, type, tenant, epoch);
    }

    using VerifyReply = BatchReply<Verify>;
    VerifyReply BatchInvalidateDfsBucketsV2(Deadline deadline,
                                            const ChannelContext& client,
                                            const Reports& reports,
                                            const std::string& tenant,
                                            const UUID& epoch) override {
        auto results =
            Errors<Verify>(reports.size(), ErrorCode::INVALID_PARAMS);
        if (epoch == UUID{} || tenant != "default") return results;
        BatchInvalidateDfsBucketsRequest request;
        request.client_id = UuidToString(client.client_id);
        request.reason = "dfs_read_missing_before_lease_deadline";
        const auto owner = ServerEpochBytes(epoch);
        std::vector<size_t> indices;
        for (size_t i = 0; i < reports.size(); ++i) {
            const auto id = reports[i].bucket_id;
            if (id <= 0 || id > INT32_MAX) continue;
            indices.push_back(i);
            request.reports.push_back({owner, static_cast<uint32_t>(id)});
        }
        if (indices.empty()) return results;
        auto reply =
            Send<&Service::BatchInvalidateDfsBuckets>(deadline, request);
        if (!reply) return tl::unexpected(reply.error());
        const auto& codes = reply->key_status;
        if (reply->status == ErrorCode::OK &&
            (reply->results.size() != indices.size() ||
             (codes && codes->size() != indices.size()))) {
            return Malformed();
        }
        for (size_t i = 0; i < indices.size(); ++i) {
            auto status = reply->status;
            if (status == ErrorCode::OK && codes) status = (*codes)[i];
            if (status != ErrorCode::OK) {
                results[indices[i]] =
                    tl::unexpected(static_cast<StoreError>(status));
            } else {
                if (reply->results[i] > Verify::VERIFY_UNAVAILABLE) {
                    return Malformed();
                }
                results[indices[i]] = reply->results[i];
            }
        }
        return results;
    }

   private:
    template <auto Method, class Request, class Meta>
    BatchReply<void> Complete(Deadline deadline, const ChannelContext& client,
                              const std::vector<Meta>& items, ReplicaType type,
                              const std::string& tenant, const UUID& epoch) {
        auto results = Errors<void>(items.size(), ErrorCode::INVALID_PARAMS);
        if (type != ReplicaType::DFS || epoch == UUID{} ||
            client.client_id == UUID{} || tenant != "default") {
            return results;
        }
        Request request{
            UuidToString(client.client_id), ServerEpochBytes(epoch), {}};
        request.items.reserve(items.size());
        std::vector<size_t> indices;
        indices.reserve(items.size());
        for (size_t i = 0; i < items.size(); ++i) {
            const auto& item = items[i];
            const auto pos =
                DecodeDfsGeneration(client.layout, item.dfs_generation);
            if (!pos || item.key.empty() ||
                item.key.size() > kMaxObjectKeyLength) {
                continue;
            }
            indices.push_back(i);
            if constexpr (std::is_same_v<Meta, ObjectMetaV2>) {
                request.items.push_back({item.key, pos->bucket_id, pos->offset,
                                         item.object_checksum});
            } else {
                request.items.push_back(
                    {item.key, pos->bucket_id, pos->offset});
            }
        }
        if (indices.empty()) return results;
        auto reply = Send<Method>(deadline, request);
        if (!reply) return tl::unexpected(reply.error());
        if (reply->status == ErrorCode::OK &&
            reply->key_status.size() != indices.size()) {
            return Malformed();
        }
        for (size_t i = 0; i < indices.size(); ++i) {
            const auto code = reply->status == ErrorCode::OK
                                  ? reply->key_status[i]
                                  : reply->status;
            auto& result = results[indices[i]];
            if (code == ErrorCode::OK) {
                result = tl::expected<void, StoreError>{};
            } else {
                result = tl::unexpected(static_cast<StoreError>(code));
            }
        }
        return results;
    }

    template <auto Method, class Request>
    auto Send(Deadline deadline, const Request& request) -> Reply<
        std::invoke_result_t<decltype(Method), Service&, const Request&>> {
        using Response =
            std::invoke_result_t<decltype(Method), Service&, const Request&>;
        RpcDrainGuard::ScopedCall call(drain_);
        if (!call.ok()) return tl::unexpected(RpcFailure::NoServer);
        auto result = detail::SendRpcOnce<Method, Response>(
            pool_, deadline, [] {}, request);
        if (!result) return tl::unexpected(Failure(result.error()));
        return std::move(*result);
    }

    const std::string address_;
    const std::shared_ptr<RpcClientPool::ClientPool> pool_;
    RpcDrainGuard drain_;
};

}  // namespace

ServerRouter::Factory MakeRpcChannelFactory() {
    auto config = detail::MakeMasterRpcClientPoolConfig();
    config.connect_retry_count = 0;
    config.reconnect_wait_time = std::chrono::milliseconds(0);
    auto pools = std::make_shared<RpcClientPool>(
        GetStoreRpcClientIoContextPool(), std::move(config));
    return [pools](const Member& member) -> std::shared_ptr<Channel> {
        auto epoch = FormatServerEpoch(member.epoch);
        if (!epoch || member.address.empty()) return nullptr;
        auto pool =
            pools->PoolForAddress(member.address, "moonindex/" + *epoch);
        return std::make_shared<RpcChannel>(member.address, std::move(pool));
    };
}

}  // namespace mooncake::moonindex
