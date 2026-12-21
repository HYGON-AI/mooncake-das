#pragma once

#include <memory>
#include <mutex>
#include <utility>

#include <ylt/util/tl/expected.hpp>

#include "moonindex/discovery.h"
#include "moonindex/rpc_types.h"

namespace mooncake::moonindex {

// One channel per address and generation. Implementations must support
// concurrent calls. A transport failure is distinct from a server status.
enum class RpcFailure { NoServer, Disconnected, Timeout, InvalidResponse };

template <class T>
using Reply = tl::expected<T, RpcFailure>;

class Channel {
   public:
    virtual ~Channel() = default;
    virtual bool Probe() = 0;
    virtual Reply<BatchPutStartResponse> Call(const BatchPutStartRequest&) = 0;
    virtual Reply<BatchPutEndResponse> Call(const BatchPutEndRequest&) = 0;
    virtual Reply<BatchGetReplicaListResponse> Call(
        const BatchGetReplicaListRequest&) = 0;
    virtual Reply<BatchExistKeyResponse> Call(const BatchExistKeyRequest&) = 0;
    virtual Reply<BatchInvalidateDfsBucketsResponse> Call(
        const BatchInvalidateDfsBucketsRequest&) = 0;
};

class ServerRouter {
   public:
    using Factory = std::function<std::shared_ptr<Channel>(const Member&)>;

    explicit ServerRouter(Factory factory);
    // Call once at setup. All clients sharing a router share one poller.
    void Start(std::string cluster, ServiceDiscovery::Range range);
    void Update(const std::vector<Member>& members);

    template <class Request>
    auto Call(const Request& req) {
        using Result = decltype(std::declval<Channel&>().Call(req));
        auto target = Pick();
        if (!target) {
            return Result(tl::unexpected(RpcFailure::NoServer));
        }
        try {
            auto reply = target->channel->Call(req);
            if (!reply ||
                reply->status == ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS) {
                Exclude(target);
            }
            return reply;
        } catch (const std::exception&) {
            Exclude(target);
            return Result(tl::unexpected(RpcFailure::Disconnected));
        }
    }

   private:
    struct Target {
        Member member;
        std::shared_ptr<Channel> channel;
        bool excluded = false;
    };
    using Handle = std::shared_ptr<Target>;
    Handle Pick();
    void Exclude(const Handle& target);
    Factory factory_;
    std::mutex mutex_;
    std::vector<Handle> targets_;
    std::vector<Handle> ready_;
    std::unique_ptr<ServiceDiscovery> discovery_;
};

}  // namespace mooncake::moonindex
