#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "client_options.h"
#include "etcd_helper.h"
#include "moonindex/client.h"
#include "moonindex/setup.h"
#include "storage/distributed/dfs_root_identity.h"
#include "storage/distributed/distributed_storage_backend.h"
#include "storage/distributed/posix_fs_adapter.h"

namespace mooncake::moonindex::tools {

// Keep tests and the replay driver on the same discovery and DFS paths.
class ForwardingChannel : public Channel, public AsyncChannel {
   public:
    explicit ForwardingChannel(std::shared_ptr<Channel> rpc)
        : rpc_(std::move(rpc)) {}

    AsyncChannel* Async() noexcept override {
        return rpc_->Async() ? this : nullptr;
    }

    void SubmitEnd(AsyncRequest<ObjectMetaV2> request,
                   AsyncDone<void> done) override {
        rpc_->Async()->SubmitEnd(std::move(request), std::move(done));
    }

    void SubmitRevoke(AsyncRequest<RevokeObjectMetaV2> request,
                      AsyncDone<void> done) override {
        rpc_->Async()->SubmitRevoke(std::move(request), std::move(done));
    }

    void SubmitMissing(AsyncRequest<Reports::value_type> request,
                       AsyncDone<Verify> done) override {
        rpc_->Async()->SubmitMissing(std::move(request), std::move(done));
    }

    void SubmitPing(Deadline deadline, ChannelContext client, UUID epoch,
                    std::function<void(bool)> done) override {
        rpc_->Async()->SubmitPing(deadline, client, epoch, std::move(done));
    }

    void Unsent(ClientRpcMethod method, size_t count,
                RpcOutcome reason) const noexcept override {
        rpc_->Unsent(method, count, reason);
    }

    BatchReply<Replicas> BatchPutStart(Deadline deadline,
                                       const ChannelContext& ctx,
                                       const Keys& keys,
                                       const std::vector<uint64_t>& totals,
                                       const ReplicateConfig& cfg,
                                       const std::string& tenant) override {
        return rpc_->BatchPutStart(deadline, ctx, keys, totals, cfg, tenant);
    }

    BatchReply<QueryResponse> BatchGetReplicaList(
        Deadline deadline, const ChannelContext& ctx, const Keys& keys,
        const std::string& tenant, ReadSourcePolicy policy) override {
        return rpc_->BatchGetReplicaList(deadline, ctx, keys, tenant, policy);
    }

    BatchReply<bool> BatchExistKey(Deadline limit, const ChannelContext& ctx,
                                   const Keys& keys, const std::string& tenant,
                                   ReadSourcePolicy policy) override {
        return rpc_->BatchExistKey(limit, ctx, keys, tenant, policy);
    }

    BatchReply<Verify> BatchInvalidateDfsBucketsV2(
        Deadline deadline, const ChannelContext& context, const Reports& batch,
        const std::string& tenant, const UUID& epoch) override {
        return rpc_->BatchInvalidateDfsBucketsV2(deadline, context, batch,
                                                 tenant, epoch);
    }

   protected:
    std::shared_ptr<Channel> rpc_;
};

inline ClientOptions DfsClientOptions(const DistributedStorageConfig& storage,
                                      const std::string& cluster,
                                      const std::string& endpoints,
                                      std::unique_ptr<PosixFsAdapter> adapter,
                                      uint32_t timeout_ms,
                                      ServerRouter::Factory factory) {
    ClientOptions options;
    ConfigureMoonIndex(options, storage, cluster, endpoints, "default",
                       timeout_ms);

    // OpenMoonIndex creates its own adapter. Bind the injected POSIX
    // adapter to the same validated cluster marker before starting I/O.
    const auto marker = storage.fsdir + "/" + kDfsRootIdentityFileName;
    if (!std::filesystem::is_regular_file(
            std::filesystem::symlink_status(marker))) {
        throw std::runtime_error("missing DFS root identity");
    }
    std::string data(kMaxDfsRootIdentitySize + 1, '\0');
    std::string identity;
    auto n = adapter->ReadFile(marker, data.data(), data.size());
    if (!n || !ParseDfsRootIdentity(std::string_view(data.data(), *n), cluster,
                                    identity)) {
        throw std::runtime_error("invalid DFS root identity");
    }
    auto backend = std::make_shared<DistributedStorageBackend>(
        FileStorageConfig{}, storage, std::move(adapter), std::move(identity));
    if (!backend->Init()) {
        throw std::runtime_error("cannot initialize DFS backend");
    }

    if (EtcdHelper::ConnectToEtcdStoreClient(endpoints) !=
        mooncake::ErrorCode::OK) {
        throw std::runtime_error("cannot initialize MoonIndex etcd");
    }
    // Keep this observer's channels private but use the same settings
    // as a Store client, including file caches and discovery timing.
    const auto& setup = *options.moonindex->setup;
    auto source = EtcdMembership(endpoints);
    source.period = setup.etcd_poll_interval;
    const auto now = std::chrono::steady_clock::now;
    auto router = std::make_shared<ServerRouter>(std::move(factory), now,
                                                 setup.retry_interval);
    router->Start(cluster, std::move(source));
    options.moonindex = std::make_shared<MoonIndexOptions>(
        MoonIndexOptions{router,
                         backend,
                         storage.bucket_capacity,
                         storage.alignment,
                         setup.timeout_ms,
                         setup.routing_namespace,
                         {},
                         setup.files});
    return options;
}

}  // namespace mooncake::moonindex::tools
