#pragma once

#include <chrono>
#include <string>
#include <thread>

namespace mooncake::moonindex {

class RpcServer;

// Construct after READY and destroy after draining, before the server.
class RpcMetricsWriter {
   public:
    RpcMetricsWriter(const RpcServer& rpc, const std::string& path,
                     std::chrono::milliseconds interval);
    RpcMetricsWriter(const RpcMetricsWriter&) = delete;
    RpcMetricsWriter& operator=(const RpcMetricsWriter&) = delete;

   private:
    std::jthread worker_;
};

}  // namespace mooncake::moonindex
