#include "moonindex/router.h"

#include <algorithm>
#include <chrono>
#include <functional>
#include <memory>
#include <optional>
#include <type_traits>
#include <utility>

#include "client_metric.h"
#include "master_client.h"
#include "rpc_batch_invoker.h"
#include "rpc_pool.h"
#include "storage/distributed/bucket_entry_layout.h"

namespace mooncake::moonindex {
namespace {

using Service = MoonIndexRpcContract;
using StoreError = mooncake::ErrorCode;
using async_simple::coro::Lazy;
using async_simple::coro::syncAwait;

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

// A single wire reply can contain locations from only one server epoch.
// Validate while decoding so the RPC observation includes this failure.
template <class Location>
std::optional<Replicas> ToReplica(Location& item, DfsLayout layout,
                                  ReplicaStatus state,
                                  std::optional<ServerEpoch>& owner) {
    const auto epoch = ParseServerEpoch(item.file_path);
    const auto gen = EncodeDfsGeneration(layout, item.shard_idx, item.offset);
    if (!epoch || (owner && *owner != *epoch) || !gen || !item.object_size ||
        item.object_size > kMaxObjectSize) {
        return std::nullopt;
    }
    const auto entry = RebuildBucketEntryLayout(item.offset, item.object_size,
                                                layout.alignment);
    if (!entry || entry->aligned_size != item.aligned_size ||
        entry->end() > layout.bucket_capacity) {
        return std::nullopt;
    }
    if (!owner) owner = *epoch;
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
    std::optional<ServerEpoch> owner;
    for (auto& item : response.allocated_items) {
        const auto i = item.input_index;
        if (i >= count || codes[i] != ErrorCode::OK || result[i] ||
            item.object_size != totals[i]) {
            return Malformed();
        }
        auto replicas =
            ToReplica(item, layout, ReplicaStatus::PROCESSING, owner);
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

const std::array<std::string, 1>& RpcLabel(ClientRpcMethod method) {
    // Keep the original Client RPC series. A mixed client can issue a
    // BatchPutStart to both Master and MoonIndex on the same logical write.
    static const std::array<std::string, 1> names[] = {
        {"MoonIndex.BatchPutStart"},
        {"MoonIndex.BatchPutEndV2"},
        {"MoonIndex.BatchPutRevokeV2"},
        {"MoonIndex.BatchGetReplicaList"},
        {"MoonIndex.BatchExistKey"},
        {"MoonIndex.BatchInvalidateDfsBuckets"}};
    static const std::array<std::string, 1> unknown{"MoonIndex.Unknown"};
    const auto index = static_cast<size_t>(method);
    return index < std::size(names) ? names[index] : unknown;
}

void RecordRpc(ClientMetric& metrics, const RpcSample& sample) {
    if (!sample.Attempted()) return;
    const auto& label = RpcLabel(sample.method);
    auto& rpc = metrics.master_client_metric;
    using namespace std::chrono;
    rpc.rpc_count.inc(label);
    const auto us = duration_cast<microseconds>(sample.latency).count();
    rpc.rpc_latency.observe(label, us);
    const char* error = nullptr;
    switch (sample.outcome) {
        case RpcOutcome::Timeout:
            error = "timeout";
            break;
        case RpcOutcome::Disconnected:
            error = "disconnected";
            break;
        case RpcOutcome::InvalidResponse:
            error = "invalid_response";
            break;
        case RpcOutcome::BatchError:
            error = "batch_error";
            break;
        default:
            return;  // Misses and per-key rejections are valid replies.
    }
    metrics.dfs_metric.moonindex_rpc_errors.inc({label[0], error});
}

// Time the wire call, then classify the validated response. A malformed
// response can exit any decoder early, so publish once at scope exit.
class Observation {
   public:
    // The calling frame owns its ChannelContext through reply decoding.
    Observation() = default;
    explicit Observation(ClientMetric* metrics) : metrics_(metrics) {}

    void Begin(RpcObserver* observer, ClientRpcMethod method,
               const Member& target, size_t count,
               RpcOutcome outcome = RpcOutcome::InvalidResponse,
               RpcBatchScope::Id id = RpcBatchScope::Current()) noexcept {
        if (!observer && !metrics_) return;
        try {
            sample_.emplace(RpcSample{method, {}, count, {}});
            observer_ = observer;
            sample_->outcome = outcome;
            if (observer) {
                sample_->address = target.address;
                sample_->epoch = target.epoch;
                if (method != ClientRpcMethod::BatchInvalidateDfsBuckets) {
                    sample_->batch_id = id;
                }
            }
            sample_->start = std::chrono::steady_clock::now();
        } catch (...) {
            // A dropped sample must not prevent a send.
            sample_.reset();
        }
    }

    ~Observation() {
        if (!sample_) return;
        try {
            if (metrics_) RecordRpc(*metrics_, *sample_);
        } catch (...) {
            // A failed observation must not change the RPC result.
        }
        try {
            if (observer_) observer_->Observe(*sample_);
        } catch (...) {
            // External diagnostics are independent of client counters.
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
        if (!observer_) {
            // Production counts RPCs. Only replay needs another key scan.
            sample.outcome = RpcOutcome::Success;
            return;
        }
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
    ClientMetric* metrics_ = nullptr;
    RpcObserver* observer_ = nullptr;
    std::optional<RpcSample> sample_;
};

class RpcChannel final : public Channel,
                         public AsyncChannel,
                         public std::enable_shared_from_this<RpcChannel> {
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
        Observation trace(client.metrics.get());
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
        Observation trace(client.metrics.get());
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
        if (!ttl || ttl > UINT32_MAX) return Malformed();
        Batch<QueryResponse> results;
        results.reserve(count);
        std::optional<ServerEpoch> owner;
        for (auto& item : reply->items) {
            if (item.status != ErrorCode::OK) {
                results.emplace_back(
                    tl::unexpected(static_cast<StoreError>(item.status)));
                continue;
            }
            auto replicas =
                ToReplica(item, client.layout, ReplicaStatus::COMPLETE, owner);
            if (!replicas) return Malformed();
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
        Observation trace(client.metrics.get());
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
        return Terminal<&Service::BatchPutEndV2, BatchPutEndV2Request>(
            deadline, client, items, type, tenant, epoch);
    }

    BatchReply<void> BatchPutRevokeV2(
        Deadline deadline, const ChannelContext& client,
        const std::vector<RevokeObjectMetaV2>& items, ReplicaType type,
        const std::string& tenant, const UUID& epoch) override {
        return Terminal<&Service::BatchPutRevokeV2, BatchPutRevokeV2Request>(
            deadline, client, items, type, tenant, epoch);
    }

    using VerifyReply = BatchReply<Verify>;
    VerifyReply BatchInvalidateDfsBucketsV2(Deadline deadline,
                                            const ChannelContext& client,
                                            const Reports& reports,
                                            const std::string& tenant,
                                            const UUID& epoch) override {
        if (tenant != "default") {
            return Errors<Verify>(reports.size(), ErrorCode::INVALID_PARAMS);
        }
        RpcDrainGuard::ScopedCall call(drain_);
        if (!call.ok()) return tl::unexpected(RpcFailure::NoServer);
        return syncAwait(Feedback(deadline, client, &reports, epoch));
    }

    AsyncChannel* Async() noexcept override { return this; }

    void SubmitEnd(AsyncRequest<ObjectMetaV2> req,
                   AsyncDone<void> done) override {
        Submit(std::move(done), [&] {
            return Complete<&Service::BatchPutEndV2, BatchPutEndV2Request>(
                req.deadline, req.client, std::move(req.items), req.epoch,
                req.batch_id);
        });
    }

    void SubmitRevoke(AsyncRequest<RevokeObjectMetaV2> req,
                      AsyncDone<void> done) override {
        Submit(std::move(done), [&] {
            return Complete<&Service::BatchPutRevokeV2,
                            BatchPutRevokeV2Request>(req.deadline, req.client,
                                                     std::move(req.items),
                                                     req.epoch, req.batch_id);
        });
    }

    void SubmitMissing(AsyncRequest<Reports::value_type> req,
                       AsyncDone<Verify> done) override {
        Submit(std::move(done), [&] {
            return Feedback(req.deadline, req.client, std::move(req.items),
                            req.epoch);
        });
    }

    void SubmitPing(Deadline until, ChannelContext client, UUID epoch,
                    std::function<void(bool)> done) override {
        Submit(std::move(done), [&] { return Ping(until, client, epoch); });
    }

   private:
    // The guard must leave before the last reference can destroy the
    // channel. Holding the channel also keeps the lease and observer alive.
    struct Pending {
        explicit Pending(std::shared_ptr<RpcChannel> channel)
            : owner(std::move(channel)), call(owner->drain_) {}
        std::shared_ptr<RpcChannel> owner;
        RpcDrainGuard::ScopedCall call;
    };

    template <class Result>
    static Result Failed(RpcFailure error) {
        if constexpr (std::is_same_v<Result, bool>) {
            return false;
        } else {
            return tl::unexpected(error);
        }
    }

    // Build the named coroutine inline. Only values stored in its frame and
    // in the completion callback may outlive this function.
    template <class Result, class Build>
    void Submit(std::function<void(Result)> done, Build build) {
        try {
            auto pending = std::make_shared<Pending>(shared_from_this());
            if (pending->call.ok()) {
                auto* io = GetStoreRpcClientIoContextPool().get_executor();
                auto finish = [pending, done](async_simple::Try<Result> res) {
                    try {
                        if (res.hasError()) {
                            done(Failed<Result>(RpcFailure::InvalidResponse));
                        } else {
                            done(std::move(res).value());
                        }
                    } catch (...) {
                        LOG(ERROR) << "MoonIndex completion callback failed";
                    }
                };
                build().via(io).start(std::move(finish));
                return;
            }
        } catch (...) {
            // No synchronous fallback. Never replay a submitted terminal.
            LOG(ERROR) << "MoonIndex async RPC submission failed";
        }
        done(Failed<Result>(RpcFailure::NoServer));
    }

    Lazy<bool> Ping(Deadline until, ChannelContext client, UUID epoch) {
        if (epoch == UUID{} || client.client_id == UUID{} ||
            target_.epoch != ServerEpochBytes(epoch)) {
            co_return false;
        }
        PingRequest request{UuidToString(client.client_id)};
        auto reply =
            co_await detail::SendRpcOnceAsync<&Service::Ping, PingResponse>(
                lease_->pool(), until, [] {}, std::move(request));
        co_return reply && reply->status == ErrorCode::OK &&
            reply->server_epoch == target_.epoch;
    }

    // Direct callers borrow a vector until syncAwait returns. Background
    // calls move a shared_ptr into the coroutine frame instead.
    template <class Source>
    Lazy<VerifyReply> Feedback(Deadline deadline, ChannelContext client,
                               Source source, UUID epoch) {
        if (!source) co_return Malformed();
        const auto& reports = *source;
        auto results =
            Errors<Verify>(reports.size(), ErrorCode::INVALID_PARAMS);
        if (epoch == UUID{}) co_return results;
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
        if (indices.empty()) co_return results;
        Observation trace(client.metrics.get());
        auto reply = co_await SendAsync<&Service::BatchInvalidateDfsBuckets>(
            deadline, request, indices.size(), trace, {});
        if (!reply) co_return tl::unexpected(reply.error());
        const auto& codes = reply->key_status;
        if (reply->status == ErrorCode::OK &&
            (reply->results.size() != indices.size() ||
             (codes && codes->size() != indices.size()))) {
            co_return Malformed();
        }
        for (size_t i = 0; i < indices.size(); ++i) {
            auto status = reply->status;
            if (status == ErrorCode::OK && codes) status = (*codes)[i];
            if (status != ErrorCode::OK) {
                results[indices[i]] =
                    tl::unexpected(static_cast<StoreError>(status));
            } else {
                if (reply->results[i] > Verify::VERIFY_UNAVAILABLE) {
                    co_return Malformed();
                }
                results[indices[i]] = reply->results[i];
            }
        }
        trace.Items(results, indices);
        co_return results;
    }

    template <auto Method, class Request, class Meta>
    BatchReply<void> Terminal(Deadline deadline, const ChannelContext& client,
                              const std::vector<Meta>& items, ReplicaType type,
                              const std::string& tenant, const UUID& epoch) {
        if (type != ReplicaType::DFS || tenant != "default") {
            return Errors<void>(items.size(), ErrorCode::INVALID_PARAMS);
        }
        RpcDrainGuard::ScopedCall call(drain_);
        if (!call.ok()) return tl::unexpected(RpcFailure::NoServer);
        return syncAwait(Complete<Method, Request>(
            deadline, client, &items, epoch, RpcBatchScope::Current()));
    }

    template <auto Method, class Request, class Source>
    Lazy<BatchReply<void>> Complete(Deadline deadline, ChannelContext client,
                                    Source source, UUID epoch,
                                    RpcBatchScope::Id id) {
        if (!source) co_return Malformed();
        const auto& items = *source;
        auto results = Errors<void>(items.size(), ErrorCode::INVALID_PARAMS);
        if (epoch == UUID{} || client.client_id == UUID{}) {
            co_return results;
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
            if constexpr (std::is_same_v<Request, BatchPutEndV2Request>) {
                request.items.push_back({item.key, pos->bucket_id, pos->offset,
                                         item.object_checksum});
            } else {
                request.items.push_back(
                    {item.key, pos->bucket_id, pos->offset});
            }
        }
        if (indices.empty()) co_return results;
        Observation trace(client.metrics.get());
        auto reply = co_await SendAsync<Method>(deadline, request,
                                                indices.size(), trace, id);
        if (!reply) co_return tl::unexpected(reply.error());
        if (reply->status == ErrorCode::OK &&
            reply->key_status.size() != indices.size()) {
            co_return Malformed();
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
        co_return results;
    }

    template <auto Method, class Request>
    using WireReply =
        std::invoke_result_t<decltype(Method), Service&, const Request&>;

    template <auto Method, class Request>
    auto Send(Deadline deadline, const Request& request, size_t count,
              Observation& trace) -> Reply<WireReply<Method, Request>> {
        RpcDrainGuard::ScopedCall call(drain_);
        if (!call.ok()) {
            constexpr auto method = ClientMethod<Service, Method>();
            Unsent(method, count, RpcOutcome::NotSent);
            return tl::unexpected(RpcFailure::NoServer);
        }
        return syncAwait(SendAsync<Method>(deadline, request, count, trace,
                                           RpcBatchScope::Current()));
    }

    // Request and observation live in the enclosing frame, which awaits
    // both the connection and response before it starts decoding.
    template <auto Method, class Request>
    auto SendAsync(Deadline deadline, const Request& request, size_t count,
                   Observation& trace, RpcBatchScope::Id id)
        -> Lazy<Reply<WireReply<Method, Request>>> {
        using Response = WireReply<Method, Request>;
        trace.Begin(observer_.get(), ClientMethod<Service, Method>(), target_,
                    count, RpcOutcome::InvalidResponse, id);
        auto received = [] {};
        auto result = co_await detail::SendRpcOnceAsync<
            Method, Response, decltype(received), const Request&>(
            lease_->pool(), deadline, received, request);
        trace.Stop();
        if (!result) {
            const auto failure = Failure(result.error());
            trace.Failed(failure);
            co_return tl::unexpected(failure);
        }
        trace.Status(result->status);
        co_return std::move(*result);
    }

    const Member target_;
    const std::shared_ptr<const RpcPoolLease> lease_;
    const std::shared_ptr<RpcObserver> observer_;
    RpcDrainGuard drain_;
};

}  // namespace

void ChannelContext::Throttled(ClientRpcMethod method,
                               const char* reason) const noexcept {
    if (!metrics) return;
    try {
        metrics->dfs_metric.moonindex_throttled.inc(
            {RpcLabel(method).front(), reason});
    } catch (...) {
        // Never change a rejection into a different RPC error.
    }
}

void ChannelContext::NetworkThrottled(ClientRpcMethod method,
                                      RpcFailure failure) const noexcept {
    if (failure == RpcFailure::Timeout) {
        Throttled(method, "network_timeout");
    } else if (failure == RpcFailure::Disconnected) {
        Throttled(method, "network_disconnected");
    }
}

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
    // pool_ is released after unlocking. SendRpcOnceAsync holds its own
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
