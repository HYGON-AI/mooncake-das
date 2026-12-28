#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>

#include "client_service.h"
#include "moonindex/client.h"
#include "moonindex/rpc_observer.h"
#include "replay.h"
#include "storage/distributed/fs_adapter.h"

namespace mooncake::moonindex::bench {

struct Options {
    std::string root, cluster, endpoints;
    uint64_t capacity, value_bytes, buffer_bytes;
    uint32_t timeout_ms;
    std::chrono::steady_clock::time_point deadline =
        std::chrono::steady_clock::now() + std::chrono::minutes(5);
    std::string client_address{};
    size_t dfs_write_threads = 1;
};

struct Result {
    uint64_t ok = 0, miss = 0, failed = 0, bytes = 0;
    uint64_t accepted = 0, accepted_ns = 0;
    int error = 0;
    bool detached = false;
    std::optional<uint64_t> query_ns, dfs_read_ns, terminal_ns;
};

class Engine {
   public:
    Engine(const Options&, std::shared_ptr<RpcObserver>, FsIoObserver);
    ~Engine();
    Result Run(const Request&);

   private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

}  // namespace mooncake::moonindex::bench
