#pragma once

#include <string>

namespace mooncake {

// Forward declaration
class MasterService;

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

   private:
    MasterService* master_;  // borrowed, owns this runner
};

}  // namespace l4
}  // namespace mooncake
