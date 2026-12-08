#pragma once

#include <cstdint>
#include <string>

#include <ylt/util/tl/expected.hpp>

#include "types.h"

namespace mooncake {

// Aligned with CMX_BURST_GIN_IOCTX_MAX_PAYLOAD_BYTES (64 MiB - 4 KiB).
inline constexpr uint64_t kCmxDefaultMaxValueSize =
    64ULL * 1024 * 1024 - 4096ULL;
inline constexpr uint32_t kCmxDefaultMaxKeySize = 256;
inline constexpr uint32_t kCmxMaxKeySize = 1024;

enum class CmxPayloadMemoryLocation {
    kHost = 1,
    kHbm = 2,
};

struct CmxRouteSubscriptionConfig {
    std::string library;
    std::string endpoint;
    std::string ca;
    std::string cert;
    std::string key;
    bool insecure_lab = false;
};

struct CmxConfig {
    std::string routes_config_file;
    std::string transport_profile_path;
    CmxRouteSubscriptionConfig route_subscription;

    std::string rdma_device_name;
    uint32_t rdma_port_number = 1;
    uint32_t rdma_gid_index = 0;

    uint32_t storage_target_index = 0;
    uint32_t transport_channel_index = 0;
    // 0 or 1 selects single-VSet route; UINT32_MAX selects all VSets.
    uint32_t vsets_per_storage_target = 0;
    uint32_t io_depth = 16;
    CmxPayloadMemoryLocation payload_memory_location =
        CmxPayloadMemoryLocation::kHost;

    std::string key_prefix;
    uint64_t max_value_size = kCmxDefaultMaxValueSize;
    uint32_t max_key_size = kCmxDefaultMaxKeySize;
    int max_keys_per_batch = 16;
    int io_workers = 4;
    uint64_t operation_timeout_ms = 30000;

    bool Validate() const;
};

// Loads CMX configuration from environment variables and optionally overlays
// YAML settings from `config_path` when non-empty.
tl::expected<CmxConfig, ErrorCode> LoadCmxConfig(
    const std::string& config_path = {});

}  // namespace mooncake
