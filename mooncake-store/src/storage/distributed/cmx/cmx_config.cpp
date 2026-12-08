#include "storage/distributed/cmx/cmx_config.h"

#include <algorithm>
#include <cctype>
#include <limits>
#include <optional>
#include <string>
#include <string_view>

#include <glog/logging.h>
#include <yaml-cpp/yaml.h>

#include "environ.h"
#include "environment_variables.h"

namespace mooncake {
namespace {

std::optional<CmxPayloadMemoryLocation> ParsePayloadMemoryLocation(
    std::string_view value) {
    std::string lower;
    lower.reserve(value.size());
    for (unsigned char ch : value) {
        lower.push_back(static_cast<char>(std::tolower(ch)));
    }
    if (lower == "host") return CmxPayloadMemoryLocation::kHost;
    if (lower == "hbm") return CmxPayloadMemoryLocation::kHbm;
    return std::nullopt;
}

void OverlayString(const YAML::Node& node, const char* key, std::string& out) {
    if (node[key] && !node[key].IsNull()) {
        out = node[key].as<std::string>();
    }
}

template <typename T>
void OverlayValue(const YAML::Node& node, const char* key, T& out) {
    if (node[key] && !node[key].IsNull()) {
        out = node[key].as<T>();
    }
}

tl::expected<void, ErrorCode> OverlayFromYaml(const std::string& path,
                                              CmxConfig& config) {
    const YAML::Node root = YAML::LoadFile(path);
    if (!root || !root.IsMap()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    OverlayString(root, "routes_config_file", config.routes_config_file);
    OverlayString(root, "transport_profile_path",
                  config.transport_profile_path);
    OverlayString(root, "rdma_device_name", config.rdma_device_name);
    OverlayValue(root, "rdma_port_number", config.rdma_port_number);
    OverlayValue(root, "rdma_gid_index", config.rdma_gid_index);
    OverlayValue(root, "storage_target_index", config.storage_target_index);
    OverlayValue(root, "transport_channel_index",
                 config.transport_channel_index);
    OverlayValue(root, "vsets_per_storage_target",
                 config.vsets_per_storage_target);
    OverlayValue(root, "io_depth", config.io_depth);

    if (root["payload_memory_location"] &&
        !root["payload_memory_location"].IsNull()) {
        const auto raw_loc =
            root["payload_memory_location"].as<std::string>();
        const auto parsed = ParsePayloadMemoryLocation(raw_loc);
        if (!parsed) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        config.payload_memory_location = *parsed;
    }

    if (const auto sub = root["route_subscription"]; sub && sub.IsMap()) {
        OverlayString(sub, "library", config.route_subscription.library);
        OverlayString(sub, "endpoint", config.route_subscription.endpoint);
        OverlayString(sub, "ca", config.route_subscription.ca);
        OverlayString(sub, "cert", config.route_subscription.cert);
        OverlayString(sub, "key", config.route_subscription.key);
        OverlayValue(sub, "insecure_lab",
                     config.route_subscription.insecure_lab);
    }

    OverlayString(root, "key_prefix", config.key_prefix);
    OverlayValue(root, "max_value_size", config.max_value_size);
    OverlayValue(root, "max_key_size", config.max_key_size);
    OverlayValue(root, "max_keys_per_batch", config.max_keys_per_batch);
    OverlayValue(root, "io_workers", config.io_workers);
    OverlayValue(root, "operation_timeout_ms", config.operation_timeout_ms);
    return {};
}

}  // namespace

bool CmxConfig::Validate() const {
    if (max_value_size == 0 || max_value_size > kCmxDefaultMaxValueSize) {
        return false;
    }
    if (max_key_size == 0 || max_key_size > kCmxMaxKeySize) {
        return false;
    }
    if (key_prefix.find('\0') != std::string::npos ||
        key_prefix.size() + 4 >= max_key_size) {
        return false;
    }
    if (max_keys_per_batch <= 0 || io_workers <= 0 || io_depth == 0) {
        return false;
    }
    if (rdma_port_number == 0) {
        return false;
    }
    const uint64_t timeout_limit =
        static_cast<uint64_t>(std::numeric_limits<int64_t>::max() / 1000000);
    if (operation_timeout_ms == 0 || operation_timeout_ms > timeout_limit) {
        return false;
    }
    return true;
}

tl::expected<CmxConfig, ErrorCode> LoadCmxConfig(
    const std::string& config_path) {
    CmxConfig config;
    using Variables = CmxEnvironmentVariables;

    config.routes_config_file = Environ::ReadOr(
        Variables::MOONCAKE_CMX_ROUTES_CONFIG, config.routes_config_file);
    config.transport_profile_path = Environ::ReadOr(
        Variables::MOONCAKE_CMX_TRANSPORT_PROFILE,
        config.transport_profile_path);
    config.route_subscription.library = Environ::ReadOr(
        Variables::MOONCAKE_CMX_ROUTE_SUB_LIBRARY,
        config.route_subscription.library);
    config.route_subscription.endpoint = Environ::ReadOr(
        Variables::MOONCAKE_CMX_ROUTE_SUB_ENDPOINT,
        config.route_subscription.endpoint);
    config.route_subscription.ca = Environ::ReadOr(
        Variables::MOONCAKE_CMX_ROUTE_SUB_CA, config.route_subscription.ca);
    config.route_subscription.cert = Environ::ReadOr(
        Variables::MOONCAKE_CMX_ROUTE_SUB_CERT,
        config.route_subscription.cert);
    config.route_subscription.key = Environ::ReadOr(
        Variables::MOONCAKE_CMX_ROUTE_SUB_KEY, config.route_subscription.key);
    config.route_subscription.insecure_lab = Environ::ReadOr(
        Variables::MOONCAKE_CMX_ROUTE_SUB_INSECURE,
        config.route_subscription.insecure_lab);

    config.rdma_device_name = Environ::ReadOr(
        Variables::MOONCAKE_CMX_RDMA_DEVICE, config.rdma_device_name);
    config.rdma_port_number = Environ::ReadOr(
        Variables::MOONCAKE_CMX_RDMA_PORT, config.rdma_port_number);
    config.rdma_gid_index = Environ::ReadOr(
        Variables::MOONCAKE_CMX_RDMA_GID_INDEX, config.rdma_gid_index);
    config.storage_target_index = Environ::ReadOr(
        Variables::MOONCAKE_CMX_STORAGE_TARGET_INDEX,
        config.storage_target_index);
    config.transport_channel_index = Environ::ReadOr(
        Variables::MOONCAKE_CMX_TRANSPORT_CHANNEL_INDEX,
        config.transport_channel_index);
    config.vsets_per_storage_target = Environ::ReadOr(
        Variables::MOONCAKE_CMX_VSETS_PER_TARGET,
        config.vsets_per_storage_target);
    config.io_depth =
        Environ::ReadOr(Variables::MOONCAKE_CMX_IO_DEPTH, config.io_depth);

    if (const auto raw_loc =
            Environ::Read(Variables::MOONCAKE_CMX_PAYLOAD_MEMORY_LOCATION)) {
        const auto parsed = ParsePayloadMemoryLocation(*raw_loc);
        if (!parsed) {
            LOG(ERROR) << "Invalid MOONCAKE_CMX_PAYLOAD_MEMORY_LOCATION="
                       << *raw_loc;
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        config.payload_memory_location = *parsed;
    }

    config.key_prefix = Environ::ReadOr(Variables::MOONCAKE_CMX_KEY_PREFIX,
                                        config.key_prefix);
    config.max_value_size = Environ::ReadOr(
        Variables::MOONCAKE_CMX_MAX_VALUE_SIZE, config.max_value_size);
    const int max_key_size = Environ::ReadOr(
        Variables::MOONCAKE_CMX_MAX_KEY_SIZE,
        static_cast<int>(config.max_key_size));
    if (max_key_size <= 0) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    config.max_key_size = static_cast<uint32_t>(max_key_size);
    config.max_keys_per_batch = Environ::ReadOr(
        Variables::MOONCAKE_CMX_MAX_KEYS_PER_BATCH, config.max_keys_per_batch);
    config.io_workers =
        Environ::ReadOr(Variables::MOONCAKE_CMX_IO_WORKERS, config.io_workers);
    config.operation_timeout_ms = Environ::ReadOr(
        Variables::MOONCAKE_CMX_OPERATION_TIMEOUT_MS,
        config.operation_timeout_ms);

    if (!config_path.empty()) {
        try {
            auto overlaid = OverlayFromYaml(config_path, config);
            if (!overlaid) return tl::make_unexpected(overlaid.error());
        } catch (const std::exception& error) {
            LOG(ERROR) << "Invalid CMX configuration file '" << config_path
                       << "': " << error.what();
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
    }

    if (!config.Validate()) {
        LOG(ERROR) << "CMX configuration validation failed";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return config;
}

}  // namespace mooncake
