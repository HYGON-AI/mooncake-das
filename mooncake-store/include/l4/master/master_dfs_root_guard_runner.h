#pragma once

#include <string>

namespace mooncake {

// Forward declaration
class MasterService;
struct DistributedStorageConfig;

namespace l4 {

// Runner for DFS Root Guard operations. Mirrors the delegation pattern of
// MasterDfsEvictionRunner: MasterService methods delegate here, and this class
// gradually absorbs the function bodies.
//
// Created in unit56.
class MasterDfsRootGuardRunner {
   public:
    explicit MasterDfsRootGuardRunner(MasterService* master)
        : master_(master) {}

    // Validate the DFS root filesystem mount. Pure function — no MasterService
    // private member access needed.
    bool ValidateFilesystem(const std::string& root, int root_fd = -1) const;

    // Publish DFS root identity. Uses dfs_root_identity_before_publish_hook_
    // via friend access (unit57 granted friendship).
    bool PublishIdentity(const std::string& root, const std::string& identity);

    // Initialize the DFS root guard: validate root directory, verify identity
    // file, create/read probe directories, then seed guard state.
    // Migrated from MasterService::InitializeDfsRootGuard (unit60).
    bool InitializeGuard(const std::string& root, const std::string& identity);

    // Prepare the DFS root for initialization: validate mount, ensure identity
    // file exists, then probe writability.
    // Migrated from MasterService::PrepareDfsRootForInitialization (unit62).
    bool PrepareRootForInitialization(const DistributedStorageConfig& dfs_config);

   private:
    MasterService* master_;  // borrowed, owns this runner
};

}  // namespace l4
}  // namespace mooncake
