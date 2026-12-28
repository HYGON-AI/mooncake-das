#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <utility>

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

// Local diagnostic context. A worker borrows its caller's ID for one
// synchronous group, then restores its own context even on early return.
class RpcBatchScope {
   public:
    using Id = std::optional<uint64_t>;
    explicit RpcBatchScope(Id id) : saved_(std::exchange(current_, id)) {}
    ~RpcBatchScope() { current_ = saved_; }
    RpcBatchScope(const RpcBatchScope&) = delete;
    RpcBatchScope& operator=(const RpcBatchScope&) = delete;
    static Id Current() { return current_; }

   private:
    inline static thread_local Id current_{};
    Id saved_;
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
    std::optional<uint64_t> batch_id{};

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
