#pragma once

#include <chrono>
#include <condition_variable>
#include <mutex>

#include "../tools/dfs_client.h"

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

    // Called after the writer FIFO fence, when all actions are submitted.
    bool WaitForReplies(std::chrono::seconds timeout) const {
        std::unique_lock lock(mutex_);
        return finished_.wait_for(lock, timeout, [&] { return !pending_; });
    }

    void DropNextStartReply() {
        std::lock_guard lock(mutex_);
        drop_start_ = true;
    }

   private:
    friend class TracedChannel;
    mutable std::mutex mutex_;
    mutable std::condition_variable finished_;
    size_t pending_ = 0;
    Calls calls_;
    bool drop_start_ = false;
};

// Keep the channel's original replies before Store moves the descriptors
// into the write queue. Never hold the trace lock during a network call.
class TracedChannel final : public tools::ForwardingChannel {
   public:
    TracedChannel(std::shared_ptr<Channel> rpc, std::shared_ptr<RpcTrace> log)
        : ForwardingChannel(std::move(rpc)), trace_(std::move(log)) {}

    void SubmitEnd(AsyncRequest<ObjectMetaV2> request,
                   AsyncDone<void> done) override {
        auto record = Trace(request, &RpcTrace::Calls::ends, std::move(done));
        ForwardingChannel::SubmitEnd(std::move(request), std::move(record));
    }

    void SubmitRevoke(AsyncRequest<RevokeObjectMetaV2> request,
                      AsyncDone<void> done) override {
        auto record =
            Trace(request, &RpcTrace::Calls::revokes, std::move(done));
        ForwardingChannel::SubmitRevoke(std::move(request), std::move(record));
    }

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

   private:
    template <class Meta, class Entries>
    AsyncDone<void> Trace(const AsyncRequest<Meta>& request,
                          Entries RpcTrace::Calls::* field,
                          AsyncDone<void> done) {
        if (!request.items) return done;
        {
            std::lock_guard lock(trace_->mutex_);
            ++trace_->pending_;
        }
        return [trace = trace_, request, field,
                done = std::move(done)](BatchReply<void> reply) {
            try {
                RpcTrace::Completion<Meta> entry{
                    request.client.client_id, request.epoch,
                    ReplicaType::DFS,         "default",
                    *request.items,           reply};
                std::lock_guard lock(trace->mutex_);
                (trace->calls_.*field).push_back(std::move(entry));
            } catch (...) {
                // A failed observation must never suppress completion.
            }
            done(std::move(reply));
            std::lock_guard lock(trace->mutex_);
            if (--trace->pending_ == 0) trace->finished_.notify_all();
        };
    }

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
    return tools::DfsClientOptions(
        storage, cluster, endpoints, std::move(adapter), timeout_ms,
        [trace, make = MakeRpcChannelFactory()](
            const Member& member) -> std::shared_ptr<Channel> {
            auto rpc = make(member);
            if (!rpc) return nullptr;
            return std::make_shared<TracedChannel>(std::move(rpc), trace);
        });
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
