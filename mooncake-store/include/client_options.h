#pragma once

#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>

#include "transfer_engine.h"

namespace mooncake {

struct MoonIndexOptions;

// Numeric per-client options shared by the dictionary and typed setup APIs.
bool IsMoonIndexTuningField(std::string_view key);

// Legacy entry points use FromEnvironment for transfer settings.
struct ClientOptions {
    // Unset selects memcpy automatically from the available transports.
    std::optional<bool> memcpy_enabled;
    // Explicit selection options require a Client-owned engine.
    std::optional<TransferEngineOptions> transfer_engine;

    // An explicit backend takes precedence over startup fields and the
    // environment. Leave empty to resolve those fields at setup time.
    std::shared_ptr<const MoonIndexOptions> moonindex;

    static ClientOptions FromEnvironment();
};

enum class ClientMode { Legacy, L4Only, Hybrid };

struct ClientStartup {
    ClientMode mode = ClientMode::Legacy;
    std::string master_server_addr;
    std::string metadata_server;
    std::optional<ClientOptions> client_options;
};

// ConfigDict keys include master_server_addr, metadata_server and flattened
// moonindex.* fields. A present empty master is an explicit choice.
// Resolves values only. Invalid or unsupported input throws invalid_argument.
ClientStartup ResolveClientStartup(
    const std::unordered_map<std::string, std::string>& config,
    const std::optional<ClientOptions>& options = std::nullopt,
    bool shared_engine = false);

ClientStartup ResolveClientStartup(
    const std::unordered_map<std::string, std::string>& config,
    const std::optional<ClientOptions>& options, bool shared_engine,
    std::optional<bool> dfs_direct_read);

}  // namespace mooncake
