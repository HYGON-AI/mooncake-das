#pragma once

#include <cstdint>
#include <string>

#include "config/distributed_storage_config.h"

namespace mooncake {

struct ClientOptions;
struct MoonIndexOptions;

struct MoonIndexSetup {
    DistributedStorageConfig storage;
    std::string cluster;
    std::string endpoints;
    std::string routing_namespace;
    uint32_t timeout_ms;
};

// Save values only. setup() opens a fresh DFS backend for each client.
void ConfigureMoonIndex(ClientOptions& options,
                        const DistributedStorageConfig& storage,
                        const std::string& cluster,
                        const std::string& etcd_endpoints,
                        const std::string& routing_namespace,
                        uint32_t timeout_ms);

MoonIndexOptions OpenMoonIndex(const MoonIndexSetup& setup);

}  // namespace mooncake
