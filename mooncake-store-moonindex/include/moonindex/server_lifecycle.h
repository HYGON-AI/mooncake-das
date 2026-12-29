#pragma once

#include <chrono>
#include <functional>
#include <vector>

#include "moonindex/error_code.h"

namespace mooncake::moonindex {

class AllocationLane;
class BucketPool;
class RpcServer;

// Single-use lifecycle for one epoch. The owner serializes Start and Stop
// outside the RPC and pool workers. The watchdog may fence the pool and
// close RPC admission independently but must never join its own worker.
class ServerLifecycle {
   public:
    using Clock = std::chrono::steady_clock;
    enum class Stage { ClaimEpoch, Ready, Draining, Unregister, Revoke };
    enum class Result { Confirmed, Rejected, Unknown };
    using Registration = std::function<Result(Stage, Clock::time_point)>;

    struct Hooks {
        // ClaimEpoch reserves epochs/U for the bound endpoint. Ready must
        // compare that epoch's value and lease and claim a vacant address.
        // Draining compares both keys and lease before replacing READY.
        // Unregister deletes both only if they still belong to this
        // draining epoch. Revoke targets only this attempt's lease.
        // Never retry an unknown write. Respect the supplied deadline.
        Registration register_state;
        // Linearizable read after an unknown write. Confirm only the exact
        // endpoint, state and lease, including both keys for Ready and
        // Draining. Mere key absence cannot prove our Unregister succeeded.
        Registration verify_registration;
        // On failure stop this attempt's keepalive. Never blindly
        // delete keys, even when the registration callback threw.
        std::function<void()> abort_registration;
        // Required for graceful Stop. Check the original local lease
        // deadline even after the pool has stopped serving allocations.
        std::function<bool()> lease_valid = {};
    };

    ServerLifecycle(RpcServer& rpc, BucketPool& pool,
                    std::vector<AllocationLane*> lanes, Hooks hooks);
    ServerLifecycle(const ServerLifecycle&) = delete;
    ServerLifecycle& operator=(const ServerLifecycle&) = delete;

    ErrorCode Start(Clock::time_point deadline);
    // Separate the epoch claim from publication for resources that need
    // the bound endpoint. Stop cancels a prepared but unpublished epoch.
    ErrorCode Prepare(Clock::time_point deadline);
    ErrorCode Publish(Clock::time_point deadline);
    // Keep V2 open for terminal_grace after the last admitted Start.
    // The deadline bounds registration and waiting for clients. Worker
    // joins still require running handlers and system calls to return.
    ErrorCode Stop(Clock::time_point deadline,
                   std::chrono::milliseconds terminal_grace);

   private:
    bool ValidComponents() const;
    ErrorCode Register(Stage stage, Clock::time_point deadline);
    ErrorCode PrepareBuckets(Clock::time_point deadline);
    bool LeaseValid() const;
    ErrorCode Drain(Clock::time_point deadline,
                    std::chrono::milliseconds terminal_grace);
    void Abort();

    RpcServer& rpc_;
    BucketPool& pool_;
    const std::vector<AllocationLane*> lanes_;
    const Hooks hooks_;
    bool attempted_ = false;
    bool prepared_ = false;
    bool serving_ = false;
    ErrorCode stop_result_ = ErrorCode::OK;
};

}  // namespace mooncake::moonindex
