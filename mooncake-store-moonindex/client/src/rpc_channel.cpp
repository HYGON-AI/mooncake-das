#include "moonindex/router.h"

#include <chrono>
#include <memory>
#include <algorithm>
#include <utility>

#include "master_client.h"
#include "rpc_batch_invoker.h"
#include "rpc_batch_methods.h"

namespace mooncake::moonindex {
namespace {

using Service = MoonIndexRpcService;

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
    template <class T>
    auto Sender(Deadline deadline) {
        return [this, deadline]<auto Method>(const auto&... args) {
            return Send<Method, T>(deadline, args...);
        };
    }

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

    BatchReply<Replicas> BatchPutStart(Deadline deadline, const UUID& client,
                                       const Keys& keys,
                                       const std::vector<uint64_t>& totals,
                                       const ReplicateConfig& config,
                                       const std::string& tenant) override {
        return Send<&Service::BatchPutStart, Replicas>(deadline, client, keys,
                                                       totals, config, tenant);
    }

    BatchReply<QueryResponse> BatchGetReplicaList(
        Deadline deadline, const Keys& keys, const std::string& tenant,
        ReadSourcePolicy policy) override {
        return detail::SendBatchRead<&Service::BatchGetReplicaList,
                                     &Service::BatchGetReplicaListWithPolicy>(
            Sender<QueryResponse>(deadline), keys, tenant, policy);
    }

    BatchReply<bool> BatchExistKey(Deadline deadline, const Keys& keys,
                                   const std::string& tenant,
                                   ReadSourcePolicy policy) override {
        return detail::SendBatchRead<&Service::BatchExistKey,
                                     &Service::BatchExistKeyWithPolicy>(
            Sender<bool>(deadline), keys, tenant, policy);
    }

    BatchReply<void> BatchPutEndV2(Deadline deadline, const UUID& client,
                                   const std::vector<ObjectMetaV2>& items,
                                   ReplicaType type, const std::string& tenant,
                                   const UUID& epoch) override {
        return Complete(deadline, client, items, type, tenant, epoch);
    }

    BatchReply<void> BatchPutRevokeV2(
        Deadline deadline, const UUID& client,
        const std::vector<RevokeObjectMetaV2>& items, ReplicaType type,
        const std::string& tenant, const UUID& epoch) override {
        return Complete(deadline, client, items, type, tenant, epoch);
    }

    BatchReply<Verify> BatchInvalidateDfsBucketsV2(Deadline deadline,
                                                   const UUID& client,
                                                   const Reports& reports,
                                                   const std::string& tenant,
                                                   const UUID& id) override {
        if (id == UUID{}) return tl::unexpected(RpcFailure::NoServer);
        if (reports.empty()) return Batch<Verify>{};
        return Send<&Service::BatchInvalidateDfsBucketsV2, Verify>(
            deadline, client, reports, tenant, id);
    }

   private:
    template <class Meta>
    BatchReply<void> Complete(Deadline deadline, const UUID& client,
                              const std::vector<Meta>& items, ReplicaType type,
                              const std::string& tenant, const UUID& epoch) {
        if (items.empty()) return Batch<void>{};
        if (type != ReplicaType::DFS || epoch == UUID{} ||
            std::any_of(items.begin(), items.end(), [](const Meta& item) {
                return !item.dfs_generation;
            })) {
            return tl::unexpected(RpcFailure::InvalidResponse);
        }
        return detail::SendBatchCompletionV2<Service>(
            Sender<void>(deadline), client, items, type, tenant, epoch);
    }

    template <auto Method, typename T, typename... Args>
    BatchReply<T> Send(Deadline deadline, const Args&... args) {
        RpcDrainGuard::ScopedCall call(drain_);
        if (!call.ok()) return tl::unexpected(RpcFailure::NoServer);
        auto result =
            detail::SendBatchOnce<Method, T>(pool_, deadline, [] {}, args...);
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
