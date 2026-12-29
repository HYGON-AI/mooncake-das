#pragma once

#include <memory>
#include <optional>
#include <string>
#include <string_view>

#include "moonindex/bucket_arena.h"
#include "moonindex/config.h"

namespace mooncake::moonindex {

// Shared by the HTTP listener and the built-in CLI.
constexpr int32_t kDefaultHttpPort = 9104;
constexpr char kDefaultHttpHost[] = "0.0.0.0";

// Process options stay out of copies passed to the data plane.
struct ServerOptions : ServerConfig {
    std::string listen_address = "0.0.0.0";
    int32_t listen_port = 50051;
    std::string cluster_id;
    std::string dfs_root;
    std::string etcd_endpoints;
    uint32_t startup_timeout_ms = 60000;
    uint32_t terminal_grace_ms = 30000;
    bool enable_metrics = true;
    std::string metrics_host = kDefaultHttpHost;
    int32_t metrics_port = kDefaultHttpPort;
    std::string config_file;
    uint32_t slab_size = kDefaultBucketSlabSize;
    uint32_t max_cached_slabs = kDefaultMaxCachedSlabs;
};

struct ConfigReply {
    int32_t status;
    std::string body;
    std::string etag{};
};

// Convert a CLI argument to the exact JSON scalar declared by the flag.
ConfigReply EncodeParamEdit(std::string_view name,
                            std::optional<std::string_view> value);

class ServerSettings {
   public:
    // Read flags once, before starting any worker. No live gflags access.
    static std::unique_ptr<ServerSettings> Load(bool check);
    ~ServerSettings();
    const ServerOptions& Startup() const;
    void BindEpoch(std::string epoch, uint16_t rpc_port);
    void SetHttpPort(uint16_t port);
    ConfigReply ListParams(std::string_view name = {}) const;
    ConfigReply UpdateParams(std::string_view body,
                             std::string_view if_match = {});

   private:
    struct State;
    ServerSettings();
    std::unique_ptr<State> state_;
};

}  // namespace mooncake::moonindex
