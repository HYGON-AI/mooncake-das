#include "moonindex/setup.h"

#include <filesystem>
#include <map>
#include <mutex>
#include <stdexcept>
#include <string_view>

#include "ascii_string.h"
#include "client_options.h"
#include "etcd_helper.h"
#include "moonindex/client.h"
#include "storage/distributed/distributed_storage_backend.h"
#include "storage/distributed/posix_fs_adapter.h"

namespace mooncake {

void ConfigureMoonIndex(ClientOptions& options,
                        const DistributedStorageConfig& storage,
                        const std::string& cluster,
                        const std::string& etcd_endpoints,
                        const std::string& routing_namespace,
                        uint32_t timeout_ms) {
    if (!IsValidClusterIdComponent(cluster)) {
        throw std::invalid_argument("Invalid moonindex.cluster");
    }
    if (!timeout_ms) {
        throw std::invalid_argument("Invalid moonindex.timeout_ms");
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
    auto config = std::make_shared<MoonIndexOptions>();
    config->setup = std::make_shared<const MoonIndexSetup>(MoonIndexSetup{
        storage, cluster, etcd_endpoints, routing_namespace, timeout_ms});
    options.moonindex = std::move(config);
}

namespace {

std::shared_ptr<moonindex::ServerRouter> SharedRouter(
    const MoonIndexSetup& setup) {
    using Router = moonindex::ServerRouter;
    using Key = std::pair<std::string, std::string>;
    static std::mutex mutex;
    static std::map<Key, std::weak_ptr<Router>> routers;
    std::lock_guard lock(mutex);
    std::erase_if(routers, [](const auto& e) { return e.second.expired(); });
    const Key key{setup.cluster, setup.endpoints};
    if (auto existing = routers[key].lock()) return existing;
    // The Store helper has one process-wide connection. Never reset it
    // or silently reuse a different endpoint set belonging to Master HA.
    auto source = moonindex::EtcdMembership(setup.endpoints);
    if (EtcdHelper::ConnectToEtcdStoreClient(setup.endpoints) !=
        ErrorCode::OK) {
        throw std::invalid_argument("Cannot initialize MoonIndex etcd");
    }
    auto router = std::make_shared<Router>(moonindex::MakeRpcChannelFactory());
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
    return {SharedRouter(setup), std::move(backend), storage.bucket_capacity,
            storage.alignment,   setup.timeout_ms,   setup.routing_namespace};
}

}  // namespace mooncake
