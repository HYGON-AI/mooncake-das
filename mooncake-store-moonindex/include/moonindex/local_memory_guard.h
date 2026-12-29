#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <mutex>
#include <thread>
#include <vector>

#include "moonindex/bucket_arena.h"
#include "moonindex/config.h"
#include "moonindex/error_code.h"
#include "moonindex/local_bucket_table.h"
#include "moonindex/local_reclaim_executor.h"
#include "moonindex/object_index.h"

namespace mooncake::moonindex {

// Evaluates and updates low_utilization on sealed buckets past submission
// protection, refreshing both the snapshot copy and LocalBucketTable state.
void RefreshLowUtilizationSnapshots(
    LocalBucketTable& table, std::vector<BucketMetaSnapshot>& snapshots,
    uint8_t threshold_pct, std::chrono::steady_clock::time_point now_mono,
    std::chrono::milliseconds submission_protection);

// Reads resident memory in bytes from /proc/self/statm on Linux (0 elsewhere).
uint64_t ReadProcessRssBytes();

struct LocalMemorySnapshot {
    uint64_t rss_bytes = 0;
    uint64_t logical_bytes = 0;
    uint64_t effective_bytes = 0;
    uint64_t budget_bytes = 0;
    bool self_evict_active = false;
    bool hard_reject_active = false;
    uint64_t self_evict_rounds_total = 0;
    uint64_t self_evict_retired_total = 0;
    uint64_t low_util_retired_total = 0;
    uint64_t hard_reject_transitions_total = 0;
};

// Dual-metric local memory monitor implementing two-tier self-protection and
// local proactive low-utilization bucket reclamation:
// - Independently of memory/global watermarks and GC Leader, proactively
//   retires SEALED >= 33s buckets whose utilization is below
//   low_utilization_threshold_pct (never ACTIVE buckets).
// - 85% high watermark starts asynchronous local LRU eviction of SEALED >= 33s
//   buckets until effective memory drops to <= 75%.
// - 95% hard watermark sets HardMemoryRejected() so RpcDispatcher rejects only
//   new BatchPutStart requests with NO_AVAILABLE_HANDLE while reads and V2
//   completions continue unaffected.
class LocalMemoryGuard {
   public:
    using Clock = std::chrono::steady_clock;

    struct Hooks {
        std::function<bool()> lease_valid = {};
        std::function<uint64_t()> read_rss_bytes = {};
        std::function<uint64_t()> read_logical_bytes = {};
        std::function<Clock::time_point()> now_mono = {};
    };

    LocalMemoryGuard(const ServerConfig& config, BucketSlabPool& slab_pool,
                     LocalBucketTable& bucket_table, ObjectIndex& object_index,
                     LocalReclaimExecutor& reclaim_executor);
    LocalMemoryGuard(const ServerConfig& config, BucketSlabPool& slab_pool,
                     LocalBucketTable& bucket_table, ObjectIndex& object_index,
                     LocalReclaimExecutor& reclaim_executor, Hooks hooks);
    ~LocalMemoryGuard();

    LocalMemoryGuard(const LocalMemoryGuard&) = delete;
    LocalMemoryGuard& operator=(const LocalMemoryGuard&) = delete;

    ErrorCode Start();
    void Stop();

    // Nonblocking hot-path hook for RpcRuntimeHooks::hard_memory_rejected.
    bool HardMemoryRejected() const noexcept {
        return hard_reject_active_.load(std::memory_order_acquire);
    }
    bool SelfEvictActive() const noexcept {
        return self_evict_active_.load(std::memory_order_acquire);
    }

    // Executes one synchronous measurement + hysteresis + self-eviction pass.
    // Returns the number of buckets retired in this pass.
    uint32_t EvaluateOnce();

    LocalMemorySnapshot Snapshot() const;

   private:
    static uint64_t ThresholdBytes(uint64_t budget_bytes, uint8_t pct);
    bool LeaseValid() const;
    Clock::time_point NowMono() const;
    uint64_t MeasureRssBytes() const;
    uint64_t MeasureLogicalBytes(uint64_t overhead) const;
    void MonitorLoop();

    const ServerConfig config_;
    const bool valid_init_;
    BucketSlabPool& slab_pool_;
    LocalBucketTable& bucket_table_;
    ObjectIndex& object_index_;
    LocalReclaimExecutor& reclaim_executor_;
    Hooks hooks_;

    std::mutex eval_mutex_;
    Clock::time_point last_low_util_check_{};
    std::mutex lifecycle_mutex_;
    std::condition_variable wake_cv_;
    bool started_ = false;
    bool stopping_ = false;
    std::thread worker_;

    std::atomic<uint64_t> last_rss_bytes_{0};
    std::atomic<uint64_t> last_logical_bytes_{0};
    std::atomic<uint64_t> last_effective_bytes_{0};
    std::atomic<bool> self_evict_active_{false};
    std::atomic<bool> hard_reject_active_{false};
    std::atomic<uint64_t> self_evict_rounds_total_{0};
    std::atomic<uint64_t> self_evict_retired_total_{0};
    std::atomic<uint64_t> low_util_retired_total_{0};
    std::atomic<uint64_t> hard_reject_transitions_total_{0};
};

}  // namespace mooncake::moonindex
