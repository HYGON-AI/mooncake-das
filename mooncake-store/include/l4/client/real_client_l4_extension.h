#pragma once

// Companion object for RealClient (L4 decoupling, pattern A: companion pimpl +
// single friend).
//
// P5 scope: behavior-neutral skeleton. The extension is created unconditionally
// at construction (D2: no MOONCAKE_L4_* switch) but currently holds no state
// and changes no behavior. It is the anchor into which batch put / batch upsert
// / async DFS write state moves during P5, one code block at a time.

#include <memory>

namespace mooncake {

class RealClient;

namespace l4 {

/**
 * @brief Single companion object owned by RealClient.
 *
 * The real client delegates L4-specific write work through this object.
 */
class RealClientL4Extension {
   public:
    explicit RealClientL4Extension(RealClient* client);
    ~RealClientL4Extension();

    // Disable copy and move
    RealClientL4Extension(const RealClientL4Extension&) = delete;
    RealClientL4Extension& operator=(const RealClientL4Extension&) = delete;

    /**
     * @brief Shutdown hook invoked from RealClient's destructor.
     */
    void OnRealClientStop();

   private:
    RealClient* client_;  // non-owning
};

}  // namespace l4
}  // namespace mooncake
