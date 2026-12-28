#pragma once

#include <chrono>
#include <string>
#include <thread>

namespace mooncake::moonindex {

class RpcServer;
class ObjectIndex;
class LocalBucketTable;
class BucketSlabPool;

// Construct after READY and destroy after draining, before the server.
class RpcMetricsWriter {
   public:
    struct Sources {
        const ObjectIndex& index;
        const LocalBucketTable& table;
        const BucketSlabPool& slabs;
    };

    RpcMetricsWriter(const RpcServer& rpc, Sources sources,
                     const std::string& path,
                     std::chrono::milliseconds interval);
    RpcMetricsWriter(const RpcMetricsWriter&) = delete;
    RpcMetricsWriter& operator=(const RpcMetricsWriter&) = delete;

   private:
    std::jthread worker_;
};

}  // namespace mooncake::moonindex
