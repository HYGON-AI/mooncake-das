#include "moonindex/router.h"

#include <algorithm>
#include <chrono>
#include <memory>
#include <optional>
#include <type_traits>
#include <utility>

#include "master_client.h"
#include "rpc_batch_invoker.h"
#include "rpc_pool.h"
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

// Time only SendRpcOnce, then classify the validated response. A malformed
// response can exit any decoder early, so publish once at scope exit.
class Observation {
   public:
    void Begin(RpcObserver* observer, ClientRpcMethod method,
               const Member& target, size_t count,
               RpcOutcome outcome = RpcOutcome::InvalidResponse) noexcept {
        if (!observer) return;
        try {
            sample_.emplace(RpcSample{method, target.address, count, {}});
            observer_ = observer;
            sample_->epoch = target.epoch;
            sample_->outcome = outcome;
            if (method != ClientRpcMethod::BatchInvalidateDfsBuckets) {
                sample_->batch_id = RpcBatchScope::Current();
            }
            sample_->start = std::chrono::steady_clock::now();
        } catch (...) {
            // A dropped sample must not prevent a send.
        }
    }

    ~Observation() {
        if (!sample_) return;
        try {
            observer_->Observe(*sample_);
        } catch (...) {
            // Diagnostics must not change a successful write into a failure.
        }
    }

    void Stop() {
        if (sample_) {
            sample_->latency =
                std::chrono::steady_clock::now() - sample_->start;
        }
    }

    void Failed(RpcFailure failure) {
        if (!sample_) return;
        if (failure == RpcFailure::Deadline ||
            failure == RpcFailure::NoServer) {
            sample_->outcome = RpcOutcome::NotSent;
            sample_->latency = {};
        } else if (failure == RpcFailure::Timeout) {
            sample_->outcome = RpcOutcome::Timeout;
        } else if (failure == RpcFailure::Disconnected) {
            sample_->outcome = RpcOutcome::Disconnected;
        }
    }

    void Status(ErrorCode status) {
        if (!sample_ || status == ErrorCode::OK) return;
        sample_->outcome = RpcOutcome::BatchError;
        sample_->status = status;
        sample_->failed = sample_->key_count;
    }

    template <class T>
    void Items(const Batch<T>& results,
               const std::vector<size_t>& indices = {}) {
        if (!sample_ || sample_->status != ErrorCode::OK) return;
        auto& sample = *sample_;
        for (size_t i = 0; i < sample.key_count; ++i) {
            const auto& item = results[indices.empty() ? i : indices[i]];
            if constexpr (std::is_same_v<T, QueryResponse>) {
                if (!item && item.error() == StoreError::OBJECT_NOT_FOUND) {
                    ++sample.misses;
                    continue;
                }
            } else if constexpr (std::is_same_v<T, bool>) {
                if (item && !*item) {
                    ++sample.misses;
                    continue;
                }
            }
            if (item) {
                ++sample.succeeded;
            } else if (++sample.failed == 1) {
                sample.status = static_cast<ErrorCode>(item.error());
            }
        }
        sample.outcome = sample.failed   ? RpcOutcome::ItemError
                         : sample.misses ? RpcOutcome::Miss
                                         : RpcOutcome::Success;
    }

   private:
    RpcObserver* observer_ = nullptr;
    std::optional<RpcSample> sample_;
};

class RpcChannel final : public Channel {
   public:
    RpcChannel(const Member& target, std::shared_ptr<const RpcPoolLease> lease,
               std::shared_ptr<RpcObserver> observer)
        : target_(target),
          lease_(std::move(lease)),
          observer_(std::move(observer)) {}

    ~RpcChannel() override {
        if (!drain_.drain_for(std::chrono::seconds(30))) {
            LOG(ERROR) << "MoonIndex RPCs still in flight: "
                       << this->target_.address;
        }
    }

    void Unsent(ClientRpcMethod method, size_t count,
                RpcOutcome outcome) const noexcept override {
        Observation trace;
        trace.Begin(observer_.get(), method, target_, count, outcome);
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
        Observation trace;
        auto reply =
            Send<&Service::BatchPutStart>(deadline, request, count, trace);
        if (!reply) return tl::unexpected(reply.error());
        auto result = StartResults(std::move(*reply), totals, client.layout);
        if (result) trace.Items(*result);
        return result;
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
        Observation trace;
        auto reply =
            Send<&Service::BatchGetReplicaList>(deadline, req, count, trace);
        if (!reply) return tl::unexpected(reply.error());
        if (reply->status != ErrorCode::OK) {
            return Errors<QueryResponse>(count, reply->status);
        }
        if (reply->items.size() != count) return Malformed();
        // Preserve the wire field for interoperability. It does not set
        // the immutable bucket's DFS I/O deadline.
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
        trace.Items(results);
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
        Observation trace;
        auto reply =
            Send<&Service::BatchExistKey>(deadline, request, count, trace);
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
            // The byte must be well formed even for a per-key error.
            if (reply->exists[i] > 1) return Malformed();
            if (codes && (*codes)[i] != ErrorCode::OK) {
                results.emplace_back(
                    tl::unexpected(static_cast<StoreError>((*codes)[i])));
            } else {
                results.emplace_back(reply->exists[i] != 0);
            }
        }
        trace.Items(results);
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
        request.reason = "dfs_read_missing";
        const auto owner = ServerEpochBytes(epoch);
        std::vector<size_t> indices;
        for (size_t i = 0; i < reports.size(); ++i) {
            const auto id = reports[i].bucket_id;
            if (id <= 0 || id > INT32_MAX) continue;
            indices.push_back(i);
            request.reports.push_back({owner, static_cast<uint32_t>(id)});
        }
        if (indices.empty()) return results;
        Observation trace;
        auto reply = Send<&Service::BatchInvalidateDfsBuckets>(
            deadline, request, indices.size(), trace);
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
        trace.Items(results, indices);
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
        Observation trace;
        auto reply = Send<Method>(deadline, request, indices.size(), trace);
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
        trace.Items(results, indices);
        return results;
    }

    template <auto Method, class Request>
    auto Send(Deadline deadline, const Request& request, size_t count,
              Observation& trace)
        -> Reply<
            std::invoke_result_t<decltype(Method), Service&, const Request&>> {
        using Response =
            std::invoke_result_t<decltype(Method), Service&, const Request&>;
        RpcDrainGuard::ScopedCall call(drain_);
        trace.Begin(observer_.get(), ClientMethod<Service, Method>(), target_,
                    count);
        if (!call.ok()) {
            trace.Failed(RpcFailure::NoServer);
            return tl::unexpected(RpcFailure::NoServer);
        }
        auto result = detail::SendRpcOnce<Method, Response>(
            lease_->pool(), deadline, [] {}, request);
        trace.Stop();
        if (!result) {
            const auto failure = Failure(result.error());
            trace.Failed(failure);
            return tl::unexpected(failure);
        }
        trace.Status(result->status);
        return std::move(*result);
    }

    const Member target_;
    const std::shared_ptr<const RpcPoolLease> lease_;
    const std::shared_ptr<RpcObserver> observer_;
    RpcDrainGuard drain_;
};

}  // namespace

std::shared_ptr<const RpcPoolLease> RpcPoolLease::Acquire(
    const Member& member, const Config& config) {
    static auto registry = std::make_shared<Registry>();
    const auto& client = config.client_config;
    Key key{member.address,
            member.epoch,
            config.max_connection,
            client.socket_config.index(),
            client.connect_timeout_duration,
            client.request_timeout_duration};
    std::lock_guard lock(registry->mutex);
    auto& slot = registry->entries[key];
    if (auto lease = slot.lock()) return lease;
    try {
        auto lease = std::make_shared<RpcPoolLease>(registry, key, config);
        slot = lease;
        return lease;
    } catch (...) {
        registry->entries.erase(key);
        throw;
    }
}

RpcPoolLease::RpcPoolLease(std::shared_ptr<Registry> registry, Key key,
                           Config config)
    : registry_(std::move(registry)), key_(std::move(key)) {
    // Only the router can probe recovery. No detached reconnect may
    // access a retired pool. YLT's idle sweeper uses a weak owner.
    config.connect_retry_count = 0;
    config.reconnect_wait_time = std::chrono::milliseconds::zero();
    config.host_alive_detect_duration = std::chrono::milliseconds::zero();
    pool_ = Pool::create(std::get<0>(key_), config,
                         GetStoreRpcClientIoContextPool());
}

RpcPoolLease::~RpcPoolLease() {
    std::lock_guard lock(registry_->mutex);
    auto& entries = registry_->entries;
    const auto it = entries.find(key_);
    // Another borrower may already have replaced our expired entry.
    if (it != entries.end() && it->second.expired()) entries.erase(it);
    // pool_ is released after unlocking. SendRpcOnce holds its own
    // reference through both the send and response coroutines.
}

ServerRouter::Factory MakeRpcChannelFactory() {
    return MakeRpcChannelFactory(nullptr);
}

ServerRouter::Factory MakeRpcChannelFactory(
    std::shared_ptr<RpcObserver> observer) {
    return [config = detail::MakeMasterRpcClientPoolConfig(),
            observer = std::move(observer)](
               const Member& member) -> std::shared_ptr<Channel> {
        if (member.address.empty() || !FormatServerEpoch(member.epoch)) {
            return nullptr;
        }
        return std::make_shared<RpcChannel>(
            member, RpcPoolLease::Acquire(member, config), observer);
    };
}

}  // namespace mooncake::moonindex
