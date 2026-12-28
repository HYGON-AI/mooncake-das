#pragma once

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <mutex>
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

namespace mooncake::moonindex::test {

class RpcTrace {
   public:
    struct Start {
        UUID client_id;
        Keys keys;
        BatchReply<Replicas> reply;
        bool dropped = false;

        const DistributedFSDescriptor& Location(size_t i) const {
            if (!reply || reply->size() != keys.size()) {
                throw std::runtime_error("invalid Start reply");
            }
            const auto& row = reply->at(i);
            if (!row || row->size() != 1 || !row->front().is_dfs_replica()) {
                throw std::runtime_error("missing Start location");
            }
            return row->front().get_dfs_descriptor();
        }
    };

    template <class Meta>
    struct Completion {
        UUID client_id;
        UUID epoch;
        ReplicaType type;
        std::string tenant;
        std::vector<Meta> items;
        BatchReply<void> reply;
    };

    struct Calls {
        std::vector<Start> starts;
        std::vector<Completion<ObjectMetaV2>> ends;
        std::vector<Completion<RevokeObjectMetaV2>> revokes;
    };

    Calls Snapshot() const {
        std::lock_guard lock(mutex_);
        return calls_;
    }

    void DropNextStartReply() {
        std::lock_guard lock(mutex_);
        drop_start_ = true;
    }

   private:
    friend class TracedChannel;
    mutable std::mutex mutex_;
    Calls calls_;
    bool drop_start_ = false;
};

// Keep the channel's original replies before Store moves the descriptors
// into the write queue. Never hold the trace lock during a network call.
class TracedChannel final : public Channel {
   public:
    TracedChannel(std::shared_ptr<Channel> rpc, std::shared_ptr<RpcTrace> log)
        : rpc_(std::move(rpc)), trace_(std::move(log)) {}

    BatchReply<Replicas> BatchPutStart(Deadline deadline,
                                       const ChannelContext& client,
                                       const Keys& keys,
                                       const std::vector<uint64_t>& totals,
                                       const ReplicateConfig& cfg,
                                       const std::string& tenant) override {
        auto reply =
            rpc_->BatchPutStart(deadline, client, keys, totals, cfg, tenant);
        std::lock_guard lock(trace_->mutex_);
        trace_->calls_.starts.push_back({client.client_id, keys, reply});
        // Only hide a real, successful single-key allocation. Preserve
        // transport and application errors for the caller to diagnose.
        if (std::exchange(trace_->drop_start_, false) && reply &&
            reply->size() == 1 && reply->front()) {
            trace_->calls_.starts.back().dropped = true;
            return tl::unexpected(RpcFailure::Timeout);
        }
        return reply;
    }

    BatchReply<void> BatchPutEndV2(Deadline deadline,
                                   const ChannelContext& client,
                                   const std::vector<ObjectMetaV2>& items,
                                   ReplicaType type, const std::string& tenant,
                                   const UUID& epoch) override {
        auto reply =
            rpc_->BatchPutEndV2(deadline, client, items, type, tenant, epoch);
        std::lock_guard lock(trace_->mutex_);
        trace_->calls_.ends.push_back(
            {client.client_id, epoch, type, tenant, items, reply});
        return reply;
    }

    BatchReply<void> BatchPutRevokeV2(
        Deadline deadline, const ChannelContext& client,
        const std::vector<RevokeObjectMetaV2>& items, ReplicaType type,
        const std::string& tenant, const UUID& epoch) override {
        auto reply = rpc_->BatchPutRevokeV2(deadline, client, items, type,
                                            tenant, epoch);
        std::lock_guard lock(trace_->mutex_);
        trace_->calls_.revokes.push_back(
            {client.client_id, epoch, type, tenant, items, reply});
        return reply;
    }

    BatchReply<QueryResponse> BatchGetReplicaList(
        Deadline deadline, const ChannelContext& client, const Keys& keys,
        const std::string& tenant, ReadSourcePolicy policy) override {
        return rpc_->BatchGetReplicaList(deadline, client, keys, tenant,
                                         policy);
    }

    BatchReply<bool> BatchExistKey(Deadline deadline,
                                   const ChannelContext& client,
                                   const Keys& keys, const std::string& tenant,
                                   ReadSourcePolicy policy) override {
        return rpc_->BatchExistKey(deadline, client, keys, tenant, policy);
    }

    BatchReply<Verify> BatchInvalidateDfsBucketsV2(
        Deadline deadline, const ChannelContext& context, const Reports& batch,
        const std::string& tenant, const UUID& epoch) override {
        return rpc_->BatchInvalidateDfsBucketsV2(deadline, context, batch,
                                                 tenant, epoch);
    }

   private:
    std::shared_ptr<Channel> rpc_;
    std::shared_ptr<RpcTrace> trace_;
};

inline ClientOptions TracedOptions(const DistributedStorageConfig& storage,
                                   const std::string& cluster,
                                   const std::string& endpoints,
                                   std::unique_ptr<PosixFsAdapter> adapter,
                                   const std::shared_ptr<RpcTrace>& trace) {
    if (!adapter || !trace) {
        throw std::invalid_argument("missing DFS adapter or RPC trace");
    }
    constexpr uint32_t timeout_ms = 5000;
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
    auto router = std::make_shared<ServerRouter>(
        [trace, make = MakeRpcChannelFactory()](
            const Member& member) -> std::shared_ptr<Channel> {
            auto rpc = make(member);
            if (!rpc) return nullptr;
            return std::make_shared<TracedChannel>(std::move(rpc), trace);
        });
    router->Start(cluster, EtcdMembership(endpoints));
    options.moonindex = std::make_shared<MoonIndexOptions>(
        MoonIndexOptions{router, backend, storage.bucket_capacity,
                         storage.alignment, timeout_ms, "default"});
    return options;
}

// Replay with the writer's identity and the router that bound the owner.
inline std::shared_ptr<MoonIndexClient> TraceClient(
    const ClientOptions& options, const UUID& client_id) {
    const auto& index = *options.moonindex;
    return std::make_shared<MoonIndexClient>(
        index.router, client_id, index.capacity, index.alignment,
        index.timeout_ms, index.routing_namespace);
}

}  // namespace mooncake::moonindex::test
