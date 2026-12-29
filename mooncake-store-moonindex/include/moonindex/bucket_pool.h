#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <functional>
#include <mutex>
#include <thread>
#include <unordered_set>
#include <vector>

#include "moonindex/bucket_file.h"
#include "moonindex/config.h"
#include "moonindex/error_code.h"

namespace mooncake::moonindex {

// One pool per registered epoch. The owner serializes Start and Stop and
// keeps the file backend and callbacks alive until all callers have returned.
class BucketPool {
   public:
    using Clock = std::chrono::steady_clock;
    enum class FatalError { LeaseLost, NameCollision };
    struct Hooks {
        // Thread-safe, nonblocking local snapshots. Hooks must not throw.
        std::function<bool()> lease_valid;
        // True only for the expected mount and root identity. Run any
        // filesystem probes separately, never on a Lane's critical path.
        std::function<bool()> mount_healthy;
        // Signal the service to exit. May run on a worker; do not join here.
        std::function<void(FatalError)> on_fatal;
    };

    BucketPool(const ServerConfig& config, const ServerEpoch& epoch,
               BucketFiles& files, Hooks hooks);
    ~BucketPool();

    const ServerConfig& Config() const { return config_; }
    const ServerEpoch& Epoch() const { return epoch_; }
    // Also fences lanes with free space, which need not call Acquire.
    bool LeaseValidForAllocation();
    // Read the same nonblocking snapshot used for bucket handoff.
    bool MountHealthy() const {
        return hooks_.mount_healthy && hooks_.mount_healthy();
    }
    bool Failed() const { return state_ == State::Failed; }
    uint64_t ReadyCount() const {
        return ready_count_.load(std::memory_order_relaxed);
    }
    // Freeze the allocation boundary before walking DFS. IDs are monotonic.
    struct ReconcileSnapshot {
        uint32_t next_id;
        std::unordered_set<uint32_t> protected_ids;

        bool CanCheck(uint32_t id) const {
            return IsValidBucketId(id) && id < next_id &&
                   !protected_ids.contains(id);
        }
    };
    ReconcileSnapshot SnapshotForReconcile() const;
    bool CanRemoveOrphan(uint32_t id) const;

    ErrorCode Start();
    // Startup barrier for the shared reserve, separate from Lane activation.
    ErrorCode WaitUntilReady(Clock::time_point deadline);
    // Transfers ownership only on OK. Even an uncertain activation must never
    // return this bucket to the pool. FinishHandoff ends protection after
    // registration or abandonment, including failed activations.
    ErrorCode Acquire(Clock::time_point rpc_deadline, BucketKey& out);
    void FinishHandoff(uint32_t id);
    // The local watchdog can fence the epoch even when every worker is
    // inside DFS. Does not wait for outstanding file operations.
    void NotifyLeaseLost();
    void Stop();

   private:
    friend class BucketPoolTestPeer;
    enum class State { Idle, Running, Stopping, Stopped, Failed };
    using Lock = std::unique_lock<std::mutex>;

    void Worker();
    ErrorCode WaitLocked(Lock& lock, uint64_t count,
                         Clock::time_point deadline);
    void FailLocked(Lock& lock, FatalError reason);
    bool CheckLeaseLocked(Lock& lock);
    // Drops the lock to read the mount snapshot. Recheck state on return.
    bool CheckHealthLocked(Lock& lock);
    Clock::time_point NextCheck() const;
    void Cleanup(const BucketFile& file);

    const ServerConfig config_;
    const ServerEpoch epoch_;
    BucketFiles& files_;
    const Hooks hooks_;

    mutable std::mutex mutex_;
    std::condition_variable cv_;
    // Transitions are serialized by mutex_. Active lanes only need a
    // snapshot and must not contend on the shared pool for every batch.
    std::atomic<State> state_{State::Idle};
    std::vector<std::thread> workers_;
    std::deque<BucketFile> ready_;
    std::atomic<uint64_t> ready_count_{0};
    std::atomic<uint32_t> next_id_{1};
    // From reservation through creation, buffering and Lane registration.
    std::unordered_set<uint32_t> protected_ids_;
    uint32_t in_flight_ = 0;
    uint64_t failure_sequence_ = 0;
    Clock::time_point retry_after_{};
    std::chrono::milliseconds retry_delay_{0};
};

}  // namespace mooncake::moonindex
