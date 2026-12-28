#include "client_options.h"

#include <stdexcept>

#include "bool_parser.h"
#include "environ.h"
#include "integer_parser.h"
#include "transfer_submitter_config.h"
#include "types.h"

#ifdef MOONCAKE_WITH_MOONINDEX
#include "moonindex/setup.h"
#ifndef STORE_USE_ETCD
#include "moonindex/client.h"
#endif
#endif

namespace mooncake {
namespace {

std::optional<std::string> Field(const ConfigDict& config, const char* key,
                                 const char* variable) {
    auto it = config.find(key);
    if (it != config.end()) return it->second;
    return Environ::Process().Get(variable);
}

template <typename T>
T Positive(const ConfigDict& config, const char* key, const char* variable,
           T fallback) {
    auto text = Field(config, key, variable);
    if (!text) return fallback;
    auto n = TryParseInteger<T>(*text, {.trim_ascii_whitespace = true});
    if (!n || !*n) {
        throw std::invalid_argument(std::string("Invalid ") + key);
    }
    return *n;
}

void ResolveMoonIndex(const ConfigDict& config,
                      std::optional<ClientOptions>& options,
                      bool shared_engine) {
    bool block = config.contains("moonindex");
    for (const auto& [key, value] : config) {
        if (!key.starts_with("moonindex.")) continue;
        block = true;
        if (key != "moonindex.cluster" && key != "moonindex.fsdir" &&
            key != "moonindex.etcd_endpoints" &&
            key != "moonindex.bucket_capacity" &&
            key != "moonindex.alignment" && key != "moonindex.namespace" &&
            key != "moonindex.timeout_ms" &&
            key != "moonindex.direct_read_enabled") {
            throw std::invalid_argument("Unknown field " + key);
        }
    }
    if (options && options->moonindex) {
        if (block) {
            throw std::invalid_argument("Conflicting MoonIndex settings");
        }
#ifndef MOONCAKE_WITH_MOONINDEX
        throw std::invalid_argument("MoonIndex requires WITH_MOONINDEX=ON");
#elif !defined(STORE_USE_ETCD)
        // A caller may inject an already initialized router and backend.
        if (options->moonindex->setup) {
            throw std::invalid_argument("MoonIndex requires STORE_USE_ETCD");
        }
#endif
        return;
    }
    auto cluster =
        Field(config, "moonindex.cluster", "MOONCAKE_MOONINDEX_CLUSTER");
    auto endpoints = Field(config, "moonindex.etcd_endpoints",
                           "MOONCAKE_MOONINDEX_ETCD_ENDPOINTS");
    const auto root =
        Field(config, "moonindex.fsdir", "MOONCAKE_MOONINDEX_ROOT_DIR");
    if (!block && !cluster && !endpoints && !root) return;

#if defined(MOONCAKE_WITH_MOONINDEX) && defined(STORE_USE_ETCD)
    DistributedStorageConfig storage;
    storage.fsdir = root.value_or("");
    storage.fs_adapter_type = "posix";
    storage.allocator_type = DfsAllocatorType::BUCKET;
    storage.eviction_enabled = false;
    if (auto it = config.find("moonindex.direct_read_enabled");
        it != config.end()) {
        const auto direct = TryParseBool(it->second);
        if (!direct) {
            throw std::invalid_argument("Bad moonindex.direct_read_enabled");
        }
        storage.direct_read_enabled = *direct;
    }
    storage.bucket_capacity =
        Positive<uint64_t>(config, "moonindex.bucket_capacity",
                           "MOONCAKE_MOONINDEX_BUCKET_CAPACITY", 4ULL << 30);
    storage.alignment = Positive<uint64_t>(
        config, "moonindex.alignment", "MOONCAKE_MOONINDEX_ALIGNMENT", 4096);
    auto domain =
        Field(config, "moonindex.namespace", "MOONCAKE_MOONINDEX_NAMESPACE");
    auto timeout = Positive<uint32_t>(config, "moonindex.timeout_ms",
                                      "MOONCAKE_MOONINDEX_TIMEOUT_MS", 3000);
    if (!options) {
        options = ClientOptions::FromEnvironment();
        if (shared_engine) options->transfer_engine.reset();
    }
    ConfigureMoonIndex(*options, storage, cluster.value_or(""),
                       endpoints.value_or(""), domain.value_or("default"),
                       timeout);
#else
    (void)shared_engine;
    throw std::invalid_argument(
        "MoonIndex requires WITH_MOONINDEX=ON and STORE_USE_ETCD=ON");
#endif
}

}  // namespace

ClientOptions ClientOptions::FromEnvironment() {
    // Resolve MoonIndex only at setup, after explicit fields are available.
    return {
        .memcpy_enabled =
            TransferSubmitterConfig::FromEnvironment().memcpy_enabled_override,
        .transfer_engine = TransferEngineOptions::FromEnvironment()};
}

ClientStartup ResolveClientStartup(const ConfigDict& config,
                                   const std::optional<ClientOptions>& options,
                                   bool shared_engine) {
    if (shared_engine && options && options->transfer_engine) {
        throw std::invalid_argument(
            "Explicit transfer_engine options require a Client-owned engine");
    }
    ClientStartup startup;
    startup.client_options = options;
    ResolveMoonIndex(config, startup.client_options, shared_engine);
    const bool index =
        startup.client_options && startup.client_options->moonindex;
    const auto alias = config.find("master_server_address");
    if (alias != config.end() &&
        config.contains(CONFIG_KEY_MASTER_SERVER_ADDR) &&
        alias->second != config.at(CONFIG_KEY_MASTER_SERVER_ADDR)) {
        throw std::invalid_argument(
            "Conflicting master_server_addr and master_server_address");
    }
    const auto master = alias == config.end() ? CONFIG_KEY_MASTER_SERVER_ADDR
                                              : "master_server_address";
    startup.master_server_addr =
        Field(config, master, "MOONCAKE_MASTER")
            .value_or(index ? "" : DEFAULT_MASTER_SERVER_ADDR);
    startup.metadata_server =
        Field(config, CONFIG_KEY_METADATA_SERVER,
              "MOONCAKE_TE_META_DATA_SERVER")
            .value_or(index && !shared_engine ? "P2PHANDSHAKE" : "");
    if (index) {
        startup.mode = startup.master_server_addr.empty() ? ClientMode::L4Only
                                                          : ClientMode::Hybrid;
    }
    return startup;
}

}  // namespace mooncake
