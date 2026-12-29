#pragma once

#include <map>
#include <memory>
#include <mutex>

#include "moonindex/router.h"

namespace mooncake::moonindex {

// Units are reserved Start groups and estimated metadata bytes, never
// payload bytes. Each group covers both completion paths and staging undo.
struct WriteLimits {
    size_t owner_groups = 128;
    size_t owner_bytes = 32u << 20;
    size_t client_groups = 1024;
    size_t client_bytes = 128u << 20;
};

class WriteGate {
   public:
    WriteGate(std::shared_ptr<ServerRouter>, ChannelContext, uint32_t,
              WriteLimits = {},
              ServerRouter::Clock = std::chrono::steady_clock::now);
    void Stop();
    void Drain();

   private:
    friend class WriteBatch;
    friend class WritePermit;
    friend class WriteFlight;
    struct State;
    std::shared_ptr<State> state_;
};

class WriteFlight;

// The Start reservation survives until the last terminal finishes, even
// when staging undo races completion of another subset on a DFS worker.
class WritePermit : public std::enable_shared_from_this<WritePermit> {
   public:
    ~WritePermit();
    std::shared_ptr<WriteFlight> Begin();

   private:
    friend class WriteBatch;
    friend class WriteFlight;
    struct Lease;
    explicit WritePermit(std::unique_ptr<Lease>);
    std::unique_ptr<Lease> lease_;
};

class WriteFlight {
   public:
    WriteFlight(const WriteFlight&) = delete;
    WriteFlight& operator=(const WriteFlight&) = delete;
    ~WriteFlight();
    void Finish(std::optional<RpcFailure> error);

   private:
    friend class WritePermit;
    explicit WriteFlight(std::shared_ptr<WritePermit>);
    std::shared_ptr<WritePermit> permit_;
    Deadline start_;
};

// One per Store submission. Caller-owned synchronous APIs do not need a
// ticket. Parallel Start calls register by the actual allocation epoch.
class WriteBatch {
   public:
    explicit WriteBatch(std::shared_ptr<WriteGate> gate)
        : gate_(std::move(gate)) {}
    RpcBatchScope::Id BatchId() const { return id_; }
    bool Blocked(const ServerRouter::Handle&) const;
    tl::expected<std::shared_ptr<WritePermit>, mooncake::ErrorCode> Reserve(
        const ServerRouter::Handle&, const Keys&);
    void Started(const std::shared_ptr<WritePermit>&, UUID bound_owner,
                 std::optional<RpcFailure> error);
    bool Allowed(const UUID& owner) const;
    std::shared_ptr<WritePermit> Find(const UUID& owner) const;

   private:
    std::shared_ptr<WriteGate> gate_;
    RpcBatchScope::Id id_ = RpcBatchScope::Current();
    mutable std::mutex mutex_;
    std::map<UUID, std::shared_ptr<WritePermit>> permits_;
};

}  // namespace mooncake::moonindex
