#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <functional>
#include <mutex>
#include <thread>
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
        // Local, nonblocking lease check. Hooks must not throw.
        std::function<bool()> lease_valid;
        std::function<bool()> mount_healthy;
        // Signal the service to exit. May run on a worker; do not join here.
        std::function<void(FatalError)> on_fatal;
    };

    BucketPool(const ServerConfig& config, const ServerEpoch& epoch,
               BucketFiles& files, Hooks hooks);
    ~BucketPool();

    ErrorCode Start();
    // Startup barrier for the shared reserve, separate from Lane activation.
    ErrorCode WaitUntilReady(Clock::time_point deadline);
    // Transfers ownership only on OK. Even an uncertain activation must never
    // return this bucket to the pool.
    ErrorCode Acquire(Clock::time_point rpc_deadline, BucketKey& out);
    void Stop();

   private:
    friend class BucketPoolTestPeer;
    enum class State { Idle, Running, Stopped, Failed };
    using Lock = std::unique_lock<std::mutex>;

    void Worker();
    ErrorCode WaitLocked(Lock& lock, uint64_t count,
                         Clock::time_point deadline);
    void FailLocked(Lock& lock, FatalError reason);
    bool CheckLeaseLocked(Lock& lock);
    void Cleanup(const BucketFile& file);

    const ServerConfig config_;
    const ServerEpoch epoch_;
    BucketFiles& files_;
    const Hooks hooks_;

    std::mutex mutex_;
    std::condition_variable cv_;
    State state_ = State::Idle;
    std::vector<std::thread> workers_;
    std::deque<BucketFile> ready_;
    std::atomic<uint32_t> next_id_{1};
    uint32_t in_flight_ = 0;
    uint64_t failure_sequence_ = 0;
    Clock::time_point retry_after_{};
    std::chrono::seconds retry_delay_{1};
};

}  // namespace mooncake::moonindex
