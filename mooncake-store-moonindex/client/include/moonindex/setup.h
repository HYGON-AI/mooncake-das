#pragma once

#include <chrono>
#include <cstdint>
#include <string>

#include "config/distributed_storage_config.h"
#include "moonindex/bucket_fd_config.h"
#include "types.h"

namespace mooncake {

struct ClientOptions;
struct MoonIndexOptions;

struct MoonIndexSetup {
    DistributedStorageConfig storage;
    std::string cluster;
    std::string endpoints;
    std::string routing_namespace;
    uint32_t timeout_ms;
    moonindex::BucketFdConfig files{};
    std::chrono::milliseconds etcd_poll_interval{30000};
    std::chrono::milliseconds retry_interval{1000};
};

// Save values only. setup() opens a fresh DFS backend for each client.
void ConfigureMoonIndex(ClientOptions& options,
                        const DistributedStorageConfig& storage,
                        const std::string& cluster,
                        const std::string& etcd_endpoints,
                        const std::string& routing_namespace,
                        uint32_t timeout_ms);

// Both setup styles resolve per-instance settings before opening files.
void ConfigureMoonIndexFromFields(ClientOptions& options,
                                  const DistributedStorageConfig& storage,
                                  const std::string& cluster,
                                  const std::string& etcd_endpoints,
                                  const std::string& routing_namespace,
                                  const ConfigDict& fields);

MoonIndexOptions OpenMoonIndex(const MoonIndexSetup& setup);

}  // namespace mooncake
