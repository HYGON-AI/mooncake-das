#pragma once

#include <chrono>
#include <condition_variable>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <type_traits>
#include <utility>

#include <ylt/util/tl/expected.hpp>

#include "moonindex/discovery.h"
#include "moonindex/dfs_generation.h"
#include "moonindex/rpc_service.h"
#include "moonindex/rpc_types.h"
#include "rpc_client_io_context.h"

namespace mooncake {
class ThreadPool;
}

namespace mooncake::moonindex {

struct RoutingSnapshot;

// One channel per address and generation. Implementations must support
// concurrent calls. A transport failure is distinct from a server status.
enum class RpcFailure {
    NoServer,
    Disconnected,
    Timeout,
    Deadline,
    InvalidResponse
};

using Deadline = std::chrono::steady_clock::time_point;

template <class T>
using Reply = tl::expected<T, RpcFailure>;

template <class T>
using BatchReply = Reply<Batch<T>>;

// A shared router can serve different clients. Never cache the caller's
// identity or bucket layout on a pooled connection.
struct ChannelContext {
    UUID client_id;
    DfsLayout layout;
};

class Channel {
   public:
    virtual ~Channel() = default;
    virtual BatchReply<Replicas> BatchPutStart(Deadline, const ChannelContext&,
                                               const Keys&,
                                               const std::vector<uint64_t>&,
                                               const ReplicateConfig&,
                                               const std::string& tenant) = 0;
    virtual BatchReply<QueryResponse> BatchGetReplicaList(
        Deadline deadline, const ChannelContext&, const Keys& keys,
        const std::string& tenant, ReadSourcePolicy policy) = 0;
    virtual BatchReply<bool> BatchExistKey(Deadline, const ChannelContext&,
                                           const Keys&,
                                           const std::string& tenant,
                                           ReadSourcePolicy) = 0;

    virtual BatchReply<void> BatchPutEndV2(
        Deadline, const ChannelContext& client,
        const std::vector<ObjectMetaV2>& items, ReplicaType,
        const std::string& tenant, const UUID& epoch) = 0;
    virtual BatchReply<void> BatchPutRevokeV2(
        Deadline, const ChannelContext& client,
        const std::vector<RevokeObjectMetaV2>& items, ReplicaType,
        const std::string& tenant, const UUID& epoch) = 0;
    virtual BatchReply<Verify> BatchInvalidateDfsBucketsV2(
        Deadline, const ChannelContext& client, const Reports& reports,
        const std::string& tenant, const UUID& epoch) = 0;
};

class ServerRouter {
    struct Target;

   public:
    using Handle = std::shared_ptr<Target>;
    using Factory = std::function<std::shared_ptr<Channel>(const Member&)>;

    using Clock = std::function<Deadline()>;
    explicit ServerRouter(Factory factory,
                          Clock now = std::chrono::steady_clock::now);
    ~ServerRouter();
    // Call once at setup. All clients sharing a router share one poller.
    void Start(std::string cluster, ServiceDiscovery::Range range);
    void Start(std::string cluster, ServiceDiscovery::Source source);
    void Update(const std::vector<Member>& members);
    // Stop the shared router, not a single client. Timeout leaves admission
    // closed and outstanding calls alive. The owner can wait again.
    [[nodiscard]] bool Shutdown(
        std::chrono::milliseconds timeout = std::chrono::seconds(30));

    Handle SelectTarget();
    std::shared_ptr<const RoutingSnapshot> Snapshot();

    // Skip blocked groups before waiting for a worker. CallBatch checks
    // again to serialize recovery and catch failures while queued.
    std::optional<RpcFailure> Blocked(const Handle& target);

    // Synchronous join. Each slot is visited exactly once. A failed
    // admission is reported to that slot without invoking its RPC.
    void RunGroups(size_t count, Deadline deadline,
                   const std::function<void(size_t, Reply<void>)>& run);
    bool BindOwner(const Handle& source, const UUID& epoch);
    Handle FindOwner(const UUID& epoch, bool report = false);

    template <auto Method, class... Args>
    auto CallBatch(const Handle& target, size_t count, Deadline deadline,
                   const Args&... args) {
        using Result = std::invoke_result_t<decltype(Method), Channel&,
                                            Deadline, const Args&...>;
        RpcDrainGuard::ScopedCall call(drain_);
        if (!call.ok() || !target || !target->channel) {
            return Result(tl::unexpected(RpcFailure::NoServer));
        }
        if (std::chrono::steady_clock::now() >= deadline) {
            return Result(tl::unexpected(RpcFailure::Deadline));
        }
        auto send = [&]() -> Result {
            try {
                auto reply =
                    std::invoke(Method, *target->channel, deadline, args...);
                if (reply && reply->size() != count) {
                    return tl::unexpected(RpcFailure::InvalidResponse);
                }
                return reply;
            } catch (const std::exception&) {
                return tl::unexpected(RpcFailure::InvalidResponse);
            }
        };
        // End and Revoke must attempt the original owner even during an
        // outage. Reports are best effort and never claim the retry slot.
        if constexpr (std::is_same_v<Result, BatchReply<void>>) {
            return send();
        }
        constexpr bool report = std::is_same_v<Result, BatchReply<Verify>>;
        auto& network = *target->network;
        auto ticket = network.Begin(now_, report);
        if (!ticket) return Result(tl::unexpected(ticket.error()));
        // A slow feedback queue must never suppress data traffic.
        if constexpr (report) return send();
        auto reply = send();
        network.Finish(now_, *ticket,
                       reply ? std::nullopt : std::optional(reply.error()));
        return reply;
    }

   private:
    // Only admission and completion hold this lock, never an RPC.
    struct NetworkState {
        std::mutex mutex;
        uint64_t generation = 0;
        std::optional<RpcFailure> failure;
        Deadline retry_at{};

        Reply<uint64_t> Begin(const Clock& now, bool report);
        void Finish(const Clock& now, uint64_t ticket,
                    std::optional<RpcFailure> error);
    };

    struct Target {
        Member member;
        std::shared_ptr<Channel> channel;
        std::shared_ptr<NetworkState> network =
            std::make_shared<NetworkState>();
        // A newer process replied before the membership refresh arrived.
        // Never add this owner-only channel to the ready list.
        Handle observed{};
    };
    // Pin each process identity to one address, never to a particular key.
    std::map<UUID, std::string> origins_;
    void PublishLocked();
    bool UpdateMembers(const std::vector<Member>& members, int64_t revision);
    int64_t etcd_revision_ = 0;
    Factory factory_;
    Clock now_;
    RpcDrainGuard drain_;
    std::once_flag cleanup_;
    std::mutex update_mutex_;
    std::mutex mutex_;
    bool stopping_ = false;
    std::vector<Handle> targets_;
    std::shared_ptr<const RoutingSnapshot> snapshot_;
    std::condition_variable available_;
    std::unique_ptr<ThreadPool> workers_;
    size_t busy_ = 0;
    std::shared_ptr<ServiceDiscovery> discovery_;
};

ServerRouter::Factory MakeRpcChannelFactory();

}  // namespace mooncake::moonindex
