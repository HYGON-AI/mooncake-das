#pragma once

// Companion object for MasterService (L4 decoupling, pattern A: companion
// pimpl + single friend).
//
// P2 scope: behavior-neutral skeleton. The extension is created unconditionally
// at construction (D2: no MOONCAKE_L4_* switch) but currently holds no state and
// changes no behavior. It is the anchor into which bucket recovery / root
// guard / eviction / write / read-cooperation state moves during P3-P6, one
// code block at a time, so that each migration unit can be compiled and
// behavior-verified instead of moving ~80 members and 169 call sites at once.
//
// Until state is moved here, MasterService keeps all existing DFS members; the
// header convergence target (<=15 net lines) is reached incrementally in P3/P4
// as the code blocks themselves are relocated.

#include <memory>

namespace mooncake {

class MasterService;

namespace l4 {

/**
 * @brief Single companion object owned by MasterService.
 *
 * The master delegates L4-specific work through this object. It is the only
 * friend the extension uses to reach MasterService internals; no L4-specific
 * mutex/thread/map is added to the mainline class.
 */
class MasterL4Extension {
   public:
    explicit MasterL4Extension(MasterService* master);
    ~MasterL4Extension();

    /**
     * @brief Shutdown hook invoked from MasterService's destructor.
     *
     * Currently a no-op; future phases stop L4-owned background threads here
     * before MasterService state is torn down.
     */
    void OnMasterStop();

   private:
    // Non-owning back-pointer. The extension never outlives the master, so a
    // raw pointer is safe and avoids a reference cycle.
    MasterService* master_;
};

}  // namespace l4
}  // namespace mooncake
