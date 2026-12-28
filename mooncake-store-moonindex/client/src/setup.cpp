#include "moonindex/setup.h"

#include <filesystem>
#include <limits>
#include <map>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string_view>
#include <tuple>

#include "ascii_string.h"
#include "client_options.h"
#include "config/rpc_timeout_config.h"
#include "environ.h"
#include "environment_value_parser.h"
#include "etcd_helper.h"
#include "moonindex/client.h"
#include "storage/distributed/distributed_storage_backend.h"
#include "storage/distributed/posix_fs_adapter.h"

namespace mooncake {
namespace {

using Ms = std::chrono::milliseconds;

// Never parse a shadowed environment value. Invalid deployment settings
// name the source that actually supplied the value.
std::optional<uint32_t> Setting(const ConfigDict& fields, const Environ& env,
                                const char* key, const char* variable) {
    auto it = fields.find(key);
    auto raw = it == fields.end() ? env.Get(variable)
                                  : std::optional<std::string>(it->second);
    if (!raw) return std::nullopt;
    auto value = TryParseEnvironmentValue<uint32_t>(*raw);
    if (!value || !*value) {
        const auto* name = it == fields.end() ? variable : key;
        throw std::invalid_argument(std::string(name) +
                                    " must be a positive uint32");
    }
    return value;
}

moonindex::BucketFdConfig ResolveFiles(const ConfigDict& fields,
                                       const Environ& env) {
    moonindex::BucketFdConfig files;
    if (auto n = Setting(fields, env, "moonindex.fd_read_capacity",
                         "MOONCAKE_MOONINDEX_FD_READ_CAPACITY")) {
        files.read_capacity = *n;
    }
    if (auto n = Setting(fields, env, "moonindex.fd_write_capacity",
                         "MOONCAKE_MOONINDEX_FD_WRITE_CAPACITY")) {
        files.write_capacity = *n;
    }
    if (auto n = Setting(fields, env, "moonindex.fd_idle_timeout_ms",
                         "MOONCAKE_MOONINDEX_FD_IDLE_TIMEOUT_MS")) {
        files.idle_timeout = Ms(*n);
    }
    if (auto n = Setting(fields, env, "moonindex.fd_sweep_interval_ms",
                         "MOONCAKE_MOONINDEX_FD_SWEEP_INTERVAL_MS")) {
        files.sweep_interval = Ms(*n);
    }
    return files;
}

uint32_t ResolveTimeout(const ConfigDict& fields, const Environ& env) {
    if (auto n = Setting(fields, env, "moonindex.timeout_ms",
                         "MOONCAKE_MOONINDEX_TIMEOUT_MS")) {
        return *n;
    }
    // A non-positive pool override provides no finite batch deadline.
    const auto rpc = RpcTimeoutConfig::FromEnvironment().request_timeout;
    if (!rpc || rpc->count() <= 0) return 3000;
    if (rpc->count() > std::numeric_limits<uint32_t>::max()) {
        throw std::invalid_argument("MC_RPC_TIMEOUT_MS exceeds uint32");
    }
    return static_cast<uint32_t>(rpc->count());
}

}  // namespace

moonindex::BucketFdConfig moonindex::BucketFdConfig::FromEnvironment(
    const Environ& env) {
    return ResolveFiles({}, env);
}

void ConfigureMoonIndex(ClientOptions& options,
                        const DistributedStorageConfig& storage,
                        const std::string& cluster,
                        const std::string& etcd_endpoints,
                        const std::string& routing_namespace,
                        uint32_t timeout_ms) {
    ConfigureMoonIndexFromFields(
        options, storage, cluster, etcd_endpoints, routing_namespace,
        {{"moonindex.timeout_ms", std::to_string(timeout_ms)}});
}

void ConfigureMoonIndexFromFields(ClientOptions& options,
                                  const DistributedStorageConfig& storage,
                                  const std::string& cluster,
                                  const std::string& etcd_endpoints,
                                  const std::string& routing_namespace,
                                  const ConfigDict& fields) {
    if (!IsValidClusterIdComponent(cluster)) {
        throw std::invalid_argument("Invalid moonindex.cluster");
    }
    std::string_view endpoints = etcd_endpoints;
    while (true) {
        const auto comma = endpoints.find(',');
        const auto entry = TrimAsciiWhitespace(endpoints.substr(0, comma));
        if (entry.empty() || entry.find('\0') != entry.npos) {
            throw std::invalid_argument("Invalid moonindex.etcd_endpoints");
        }
        if (comma == endpoints.npos) break;
        endpoints.remove_prefix(comma + 1);
    }
    if (TrimAsciiWhitespace(routing_namespace).empty() ||
        routing_namespace.size() > UINT32_MAX ||
        routing_namespace.find('\0') != std::string::npos) {
        throw std::invalid_argument("Invalid moonindex.namespace");
    }
    if (storage.fsdir.find('\0') != std::string::npos ||
        !std::filesystem::path(storage.fsdir).is_absolute()) {
        throw std::invalid_argument("Invalid moonindex.fsdir");
    }
    if (!moonindex::IsEncodableLayout(
            {storage.bucket_capacity, storage.alignment})) {
        throw std::invalid_argument(
            "Invalid moonindex.bucket_capacity or moonindex.alignment");
    }
    if (storage.fs_adapter_type != "posix" ||
        storage.allocator_type != DfsAllocatorType::BUCKET ||
        !storage.direct_write_enabled || !storage.Validate()) {
        throw std::invalid_argument("Invalid MoonIndex POSIX bucket layout");
    }
    const auto& env = Environ::Process();
    MoonIndexSetup setup{storage,
                         cluster,
                         etcd_endpoints,
                         routing_namespace,
                         ResolveTimeout(fields, env),
                         ResolveFiles(fields, env)};
    if (auto n = Setting(fields, env, "moonindex.etcd_poll_interval_ms",
                         "MOONCAKE_MOONINDEX_ETCD_POLL_INTERVAL_MS")) {
        setup.etcd_poll_interval = Ms(*n);
    }
    if (auto n = Setting(fields, env, "moonindex.retry_interval_ms",
                         "MOONCAKE_MOONINDEX_RETRY_INTERVAL_MS")) {
        setup.retry_interval = Ms(*n);
    }
    auto config = std::make_shared<MoonIndexOptions>();
    config->setup = std::make_shared<const MoonIndexSetup>(std::move(setup));
    options.moonindex = std::move(config);
}

namespace {

std::shared_ptr<moonindex::ServerRouter> SharedRouter(
    const MoonIndexSetup& setup) {
    using Router = moonindex::ServerRouter;
    // Membership polling and failure gates belong to the shared router.
    // File caches and RPC budgets are local to the individual client.
    using Key = std::tuple<std::string, std::string, Ms, Ms>;
    static std::mutex mutex;
    static std::map<Key, std::weak_ptr<Router>> routers;
    std::lock_guard lock(mutex);
    std::erase_if(routers, [](const auto& e) { return e.second.expired(); });
    const Key key{setup.cluster, setup.endpoints, setup.etcd_poll_interval,
                  setup.retry_interval};
    if (auto existing = routers[key].lock()) return existing;
    // The Store helper has one process-wide connection. Never reset it
    // or silently reuse a different endpoint set belonging to Master HA.
    auto source = moonindex::EtcdMembership(setup.endpoints);
    if (EtcdHelper::ConnectToEtcdStoreClient(setup.endpoints) !=
        ErrorCode::OK) {
        throw std::invalid_argument("Cannot initialize MoonIndex etcd");
    }
    source.period = setup.etcd_poll_interval;
    auto router = std::make_shared<Router>(moonindex::MakeRpcChannelFactory(),
                                           std::chrono::steady_clock::now,
                                           setup.retry_interval);
    router->Start(setup.cluster, std::move(source));
    routers[key] = router;
    return router;
}

}  // namespace

MoonIndexOptions OpenMoonIndex(const MoonIndexSetup& setup) {
    const auto& storage = setup.storage;
    const auto marker = storage.fsdir + "/" + kDfsRootIdentityFileName;
    auto fs = std::make_unique<PosixFsAdapter>();
    std::string bytes(kMaxDfsRootIdentitySize + 1, '\0');
    std::string identity;
    std::error_code ec;
    if (!std::filesystem::is_regular_file(
            std::filesystem::symlink_status(marker, ec))) {
        throw std::invalid_argument("Missing MoonIndex root identity");
    }
    auto n = fs->ReadFile(marker, bytes.data(), bytes.size());
    if (!n || !ParseDfsRootIdentity(std::string_view(bytes.data(), *n),
                                    setup.cluster, identity)) {
        throw std::invalid_argument("Invalid MoonIndex root identity");
    }
    auto backend = std::make_shared<DistributedStorageBackend>(
        FileStorageConfig{}, storage, std::move(fs), std::move(identity));
    if (!backend->Init()) {
        throw std::invalid_argument("Cannot initialize MoonIndex backend");
    }
    return {SharedRouter(setup),
            std::move(backend),
            storage.bucket_capacity,
            storage.alignment,
            setup.timeout_ms,
            setup.routing_namespace,
            {},
            setup.files};
}

}  // namespace mooncake
