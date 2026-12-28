#pragma once

#include <chrono>
#include <cstddef>
#include <string>

#include "moonindex/error_code.h"
#include "moonindex/types.h"

namespace mooncake::moonindex {

// Keep the two terminal methods distinct even with a shared server queue.
enum class ClientRpcMethod {
    BatchPutStart,
    BatchPutEndV2,
    BatchPutRevokeV2,
    BatchGetReplicaList,
    BatchExistKey,
    BatchInvalidateDfsBuckets
};

enum class RpcOutcome {
    Success,
    Miss,
    BatchError,
    ItemError,
    Timeout,
    Disconnected,
    InvalidResponse,
    Throttled,
    NotSent
};

struct RpcSample {
    ClientRpcMethod method;
    std::string address;
    size_t key_count;  // Wire items, or bucket reports for feedback.
    std::chrono::steady_clock::time_point start;
    std::chrono::nanoseconds latency{};
    RpcOutcome outcome = RpcOutcome::NotSent;
    // Batch status or first item error. Server -1600 is a business error.
    ErrorCode status = ErrorCode::OK;
    // Only well-formed responses have item counts. Misses exclude errors.
    size_t succeeded = 0;
    size_t misses = 0;
    size_t failed = 0;
    ServerEpoch epoch{};

    // Connection attempts count even if the server never received a packet.
    bool Attempted() const {
        return outcome != RpcOutcome::Throttled &&
               outcome != RpcOutcome::NotSent;
    }
};

class RpcObserver {
   public:
    virtual ~RpcObserver() = default;
    // Synchronous, possibly concurrent. Copy samples for deferred use.
    virtual void Observe(const RpcSample& sample) = 0;
};

}  // namespace mooncake::moonindex
