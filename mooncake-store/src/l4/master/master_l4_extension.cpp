// Companion object implementation for MasterService (L4 decoupling).
//
// P2 scope: behavior-neutral skeleton. See master_l4_extension.h.

#include "l4/master/master_l4_extension.h"

namespace mooncake {
namespace l4 {

MasterL4Extension::MasterL4Extension(MasterService* master) : master_(master) {}

MasterL4Extension::~MasterL4Extension() = default;

void MasterL4Extension::OnMasterStop() {
    // No-op in P2. Future phases stop L4-owned background threads here.
}

}  // namespace l4
}  // namespace mooncake
