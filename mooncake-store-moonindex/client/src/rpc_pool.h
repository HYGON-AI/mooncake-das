#pragma once

#include <chrono>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <tuple>
#include <utility>

#include "moonindex/discovery.h"
#include "rpc_client_io_context.h"

namespace mooncake::moonindex {

// Channels share a lease while the same process and policy are in use.
// Unlike the Master registry, the index holds no owning pool reference.
class RpcPoolLease {
    using Config = RpcClientPool::PoolConfig;
    using Pool = RpcClientPool::ClientPool;
    using Key =
        std::tuple<std::string, ServerEpoch, uint32_t, size_t,
                   std::chrono::milliseconds, std::chrono::milliseconds>;

    struct Registry {
        std::mutex mutex;
        std::map<Key, std::weak_ptr<const RpcPoolLease>> entries;
    };

   public:
    static std::shared_ptr<const RpcPoolLease> Acquire(const Member& member,
                                                       const Config& config);

    RpcPoolLease(std::shared_ptr<Registry> registry, Key key, Config config);

    RpcPoolLease(const RpcPoolLease&) = delete;
    RpcPoolLease& operator=(const RpcPoolLease&) = delete;

    ~RpcPoolLease();

    const std::shared_ptr<Pool>& pool() const { return pool_; }

   private:
    const std::shared_ptr<Registry> registry_;
    const Key key_;
    std::shared_ptr<Pool> pool_;
};

}  // namespace mooncake::moonindex
