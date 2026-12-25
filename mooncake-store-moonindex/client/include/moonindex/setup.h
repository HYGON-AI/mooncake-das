#pragma once

#include <cstdint>
#include <string>

namespace mooncake {

struct ClientOptions;
struct DistributedStorageConfig;
struct MoonIndexOptions;
struct MoonIndexSetup;

// Save values only. setup() opens a fresh DFS backend for each client.
void ConfigureMoonIndex(ClientOptions& options,
                        const DistributedStorageConfig& storage,
                        const std::string& cluster,
                        const std::string& etcd_endpoints,
                        const std::string& routing_namespace,
                        uint32_t timeout_ms);

MoonIndexOptions OpenMoonIndex(const MoonIndexSetup& setup);

}  // namespace mooncake
