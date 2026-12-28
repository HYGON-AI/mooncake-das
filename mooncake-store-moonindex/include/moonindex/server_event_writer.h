#pragma once

#include <atomic>
#include <cstdint>
#include <fstream>
#include <mutex>
#include <string>

#include "moonindex/directory_reconciler.h"
#include "moonindex/gc_coordinator.h"
#include "moonindex/local_memory_guard.h"
#include "moonindex/local_reclaim_executor.h"
#include "moonindex/missing_bucket_verifier.h"
#include "moonindex/rpc_dispatcher.h"
#include "moonindex/types.h"

namespace mooncake::moonindex {

struct ServerStatusEventSnapshot {
    ServingState serving_state = ServingState::STOPPED;
    LocalMemorySnapshot memory;
    LocalReclaimMetrics reclaim;
    GcCoordinatorMetrics gc;
    MissingBucketVerifierMetrics missing_verifier;
    DirectoryReconcilerMetrics reconciler;
};

// Thread-safe structured JSONL event sink recording per-node, per-epoch, and
// per-round GC selection/retirement/cleanup/unlink events and runtime status
// snapshots for M08/M13/M14 replay and correlation. Disabled when path is
// empty.
class ServerEventWriter {
   public:
    ServerEventWriter(std::string server_id, const ServerEpoch& local_epoch,
                      const std::string& path);
    ~ServerEventWriter();

    ServerEventWriter(const ServerEventWriter&) = delete;
    ServerEventWriter& operator=(const ServerEventWriter&) = delete;

    bool Enabled() const noexcept {
        return enabled_.load(std::memory_order_acquire);
    }

    void RecordPolicyRound(const GcPolicyRoundEvent& event);
    void RecordReclaimEvent(const ReclaimEvent& event);
    void RecordStatusSnapshot(const ServerStatusEventSnapshot& status);

    uint64_t WrittenEventsTotal() const noexcept {
        return written_events_.load(std::memory_order_relaxed);
    }

   private:
    void WriteLine(const std::string& json_line);

    const std::string server_id_;
    std::string epoch_str_;
    std::atomic<bool> enabled_{false};
    mutable std::mutex mutex_;
    std::ofstream stream_;
    std::atomic<uint64_t> written_events_{0};
};

}  // namespace mooncake::moonindex
