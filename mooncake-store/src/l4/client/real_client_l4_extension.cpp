#include "l4/client/real_client_l4_extension.h"

namespace mooncake {
namespace l4 {

RealClientL4Extension::RealClientL4Extension(RealClient* client) : client_(client) {}

RealClientL4Extension::~RealClientL4Extension() = default;

void RealClientL4Extension::OnRealClientStop() {
    // No-op in skeleton phase. Future P5 phases will stop background write
    // threads / drain async DFS write queues here.
}

}  // namespace l4
}  // namespace mooncake
