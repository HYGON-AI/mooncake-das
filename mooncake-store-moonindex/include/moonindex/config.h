#pragma once

#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>

#include "moonindex/gc_types.h"

namespace mooncake::moonindex {

constexpr uint32_t kDefaultObjectIndexShards = 16384;
constexpr uint32_t kMaxObjectIndexShards = 131072;
constexpr uint32_t kMinObjectIndexInitialSlotsPerShard = 16;
constexpr uint32_t kMaxObjectIndexInitialSlotsPerShard = uint32_t{1} << 30;
constexpr size_t kObjectIndexSlotBytes = sizeof(void*) + sizeof(uint8_t);
constexpr uint32_t kDefaultRpcIoThreads = 8;
constexpr uint32_t kMinSubmissionProtectionMs = 33000;
constexpr uint32_t kMinLocalMemCheckIntervalMs = 100;
constexpr uint32_t kMinLowUtilizationCheckIntervalMs = 1000;

class RuntimeConfig;

struct ServerConfig {
    // Cluster-wide bucket layout and write lanes.
    uint64_t bucket_capacity = 0;  // Required cluster-wide size in bytes.
    uint64_t alignment = 4096;
    uint32_t write_lanes_per_server = 8;
    uint32_t bucket_create_concurrency = 2;
    uint32_t bucket_rollover_wait_ms = 200;
    // Fixed-at-startup sharded ObjectIndex stripe count (power of two in
    // [1, 131072]).
    uint32_t object_index_shards = kDefaultObjectIndexShards;
    // Optional initial FlatSlotTable slots per shard (0 for on-demand growth,
    // or power of two in [16, 2^30] with room below the write cutoff).
    uint32_t object_index_initial_slots_per_shard = 0;

    // RPC threads and bounded queues.
    uint32_t rpc_io_threads = kDefaultRpcIoThreads;
    uint32_t read_pool_threads = 32;
    uint32_t read_pool_queue_size = 2048;
    uint32_t read_pool_groups = 1;  // Divide both read budgets among groups.
    bool rpc_packed_keys = true;    // Pack incoming RPC batch keys per request.
    // Shared bounded BatchPutStart queue capacity.
    uint32_t write_lane_queue_size = 2048;
    uint32_t write_end_pool_threads = 4;
    uint32_t write_end_queue_size = 2048;
    uint32_t invalidate_queue_size = 512;
    uint32_t control_queue_size = 256;
    // Ignored. Retained for callers built with the former read limit.
    uint32_t max_read_batch_keys = 0;

    // Registration lease and local fail-stop watchdog.
    uint32_t server_lease_ttl_ms = 15000;
    uint32_t keepalive_interval_ms = 5000;
    uint32_t lease_safety_margin_ms = 3000;
    uint32_t lease_watchdog_interval_ms = 100;
    uint32_t server_exit_timeout_ms = 2000;

    // Protection windows and pending TTL.
    uint32_t pending_ttl_ms = 30000;
    uint32_t read_protection_window_ms = 25000;
    uint32_t submission_protection_ms = kMinSubmissionProtectionMs;
    uint32_t gc_retire_grace_period_ms = 30000;
    uint32_t offline_epoch_grace_period_ms = 30000;

    // Two-tier local memory self-protection (decimal GB budget).
    uint64_t memory_budget_bytes = 200ULL * 1000 * 1000 * 1000;
    uint64_t local_mem_base_overhead_bytes = 0;
    uint8_t local_mem_low_watermark_pct = 75;
    uint8_t local_mem_evict_watermark_pct = 85;
    uint8_t local_mem_hard_reject_watermark_pct = 95;
    uint32_t local_mem_check_interval_ms = 1000;
    uint32_t local_mem_self_evict_batch_size = 8;
    // Sealed buckets past 33s protection with valid_bytes < pct% of capacity
    // are proactively retired locally by each server independent of global GC
    // (aligned with master's 5% default; 0 disables local low-util eviction).
    uint8_t low_utilization_threshold_pct = 5;
    uint32_t low_utilization_evict_batch_size = 4;
    uint32_t low_utilization_check_interval_ms = 30000;

    // GC reporting, local reclaim, and two-tier reconciliation.
    uint32_t summary_report_interval_ms = 5000;
    uint32_t eviction_check_interval_ms = 30000;
    uint32_t group_size = kDefaultHeatGroupSize;
    uint32_t max_snapshot_age_ms = 15000;
    // Cluster-wide max bucket capacity as the baseline for GC capacity
    // management. When set, eviction triggers at gc_high_watermark_pct% and
    // evicts gc_eviction_ratio_pct% per round.
    std::optional<uint64_t> max_cluster_buckets = std::nullopt;
    uint8_t gc_high_watermark_pct = 85;
    uint8_t gc_eviction_ratio_pct = 10;
    uint32_t gc_push_threads = 4;
    uint32_t gc_push_queue_size = 32;
    uint32_t gc_peer_timeout_ms = 2000;
    uint32_t worker_reclaim_concurrency = 4;
    // Local arena cleanup workers in [1, 4]; separate from disk unlink workers.
    uint32_t arena_reclaim_concurrency = 2;
    uint32_t cleaning_retry_min_ms = 5000;
    uint32_t cleaning_retry_max_ms = 300000;
    uint32_t online_reconcile_interval_ms = 1800000;
    uint32_t online_reconcile_orphan_cooldown_ms = 1800000;
    uint32_t server_missing_bucket_cooldown_ms = 10000;

    uint32_t offline_delete_concurrency = 8;
    uint32_t offline_deletes_per_second = 2048;
    uint32_t max_snapshot_versions = 8;
    uint32_t discovery_retry_ms = 1000;
    uint32_t registration_timeout_ms = 1500;
    // Per RPC for GC lease renewal and the subsequent owner check.
    uint32_t gc_lease_renew_timeout_ms = 2000;
    uint32_t mount_check_interval_ms = 1000;
    uint32_t mount_max_age_ms = 3000;
    uint32_t bucket_table_shards = 64;
    uint32_t metrics_threads = 2;

    uint32_t ready_buckets_per_lane = 2;
    uint32_t bucket_create_retry_min_ms = 1000;
    uint32_t bucket_create_retry_max_ms = 30000;

    // Copies made by workers share a single publication point. Each work
    // unit reads one immutable value, never a mixture of two revisions.
    std::shared_ptr<RuntimeConfig> runtime{};
    ServerConfig Current() const;

    uint64_t ReadyBucketTarget() const {
        return uint64_t{ready_buckets_per_lane} * write_lanes_per_server;
    }
    bool HasGcCapacityConfig() const {
        return max_cluster_buckets.has_value();
    }
    uint64_t GcHighWatermarkBuckets() const;
    uint64_t GcRoundEvictionBuckets() const;
    uint64_t MemoryWatermarkBytes(uint8_t pct) const;
    bool FixedMemoryFits(uint8_t pct) const;
    bool Validate() const;
};

class RuntimeConfig {
   public:
    explicit RuntimeConfig(const ServerConfig& initial);
    void Publish(std::shared_ptr<const ServerConfig> next) noexcept;

   private:
    friend struct ServerConfig;
    std::shared_ptr<const ServerConfig> current_;
};

// Re-evaluate long sleeps after edits, retaining the original time base.
// No callbacks from the management thread into a shutting-down worker.
template <typename Stopped>
bool WaitForInterval(const ServerConfig& config, uint32_t ServerConfig::* ms,
                     std::chrono::steady_clock::time_point base,
                     std::condition_variable& cv,
                     std::unique_lock<std::mutex>& lock, Stopped stopped) {
    using namespace std::chrono;
    while (!stopped()) {
        auto due = base + milliseconds(config.Current().*ms);
        const auto now = steady_clock::now();
        if (now >= due) return true;
        if (config.runtime && due > now + seconds(1)) due = now + seconds(1);
        cv.wait_until(lock, due, stopped);
    }
    return false;
}

}  // namespace mooncake::moonindex
