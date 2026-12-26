#pragma once

#include <memory>
#include <string>

#include "moonindex/config.h"
#include "moonindex/server_lifecycle.h"
#include "moonindex/types.h"

namespace mooncake::moonindex {

// Only unambiguous numeric endpoints may appear in the member list.
std::string CanonicalListenIp(const std::string& ip);

// One registration per process epoch. The owner keeps this object alive
// until all lifecycle, RPC, watchdog and bucket pool callbacks have stopped.
class EtcdRegistration {
   public:
    EtcdRegistration(const ServerConfig& config, const ServerEpoch& epoch,
                     std::string cluster_id, std::string endpoints);
    ~EtcdRegistration();

    ServerLifecycle::Hooks Hooks(RpcServer& rpc);
    // Both checks are local. Only confirmed renewal plus ownership can
    // extend the deadline. Once expired, this epoch cannot be reactivated.
    bool LeaseValid() const;
    bool Lost() const;

   private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

}  // namespace mooncake::moonindex
