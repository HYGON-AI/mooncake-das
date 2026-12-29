#include "moonindex/config.h"

#include <atomic>
#include <bit>
#include <limits>

#include "moonindex/dfs_generation.h"

namespace mooncake::moonindex {

RuntimeConfig::RuntimeConfig(const ServerConfig& initial) {
    auto copy = std::make_shared<ServerConfig>(initial);
    copy->runtime.reset();
    current_ = std::move(copy);
}

void RuntimeConfig::Publish(std::shared_ptr<const ServerConfig> cfg) noexcept {
    std::atomic_store(&current_, std::move(cfg));
}

ServerConfig ServerConfig::Current() const {
    return runtime ? *std::atomic_load(&runtime->current_) : *this;
}

bool ServerConfig::Validate() const {
    if (!offline_delete_concurrency || offline_delete_concurrency > 256 ||
        !offline_deletes_per_second || offline_deletes_per_second > 1000000 ||
        !max_snapshot_versions || !discovery_retry_ms ||
        !registration_timeout_ms || registration_timeout_ms > INT32_MAX ||
        !gc_etcd_timeout_ms || gc_etcd_timeout_ms > INT32_MAX ||
        !mount_check_interval_ms ||
        mount_max_age_ms <= mount_check_interval_ms ||
        !std::has_single_bit(bucket_table_shards) ||
        bucket_table_shards > kMaxObjectIndexShards || !metrics_threads) {
        return false;
    }
    if (!IsEncodableLayout({bucket_capacity, alignment})) return false;
    if (write_lanes_per_server == 0 || bucket_create_concurrency == 0 ||
        !ready_buckets_per_lane || !bucket_create_retry_min_ms ||
        bucket_create_retry_max_ms < bucket_create_retry_min_ms ||
        bucket_rollover_wait_ms == 0 ||
        ReadyBucketTarget() + write_lanes_per_server >
            static_cast<uint64_t>(std::numeric_limits<int32_t>::max())) {
        return false;
    }
    if (object_index_shards == 0 ||
        object_index_shards > kMaxObjectIndexShards ||
        !std::has_single_bit(object_index_shards)) {
        return false;
    }
    if (object_index_initial_slots_per_shard != 0) {
        if (object_index_initial_slots_per_shard <
                kMinObjectIndexInitialSlotsPerShard ||
            object_index_initial_slots_per_shard >
                kMaxObjectIndexInitialSlotsPerShard ||
            !std::has_single_bit(object_index_initial_slots_per_shard)) {
            return false;
        }
        const uint64_t total_slots =
            uint64_t{object_index_shards} *
            uint64_t{object_index_initial_slots_per_shard};
        if (total_slots > memory_budget_bytes / kObjectIndexSlotBytes) {
            return false;
        }
    }
    if (rpc_io_threads == 0 || read_pool_threads == 0 ||
        read_pool_queue_size == 0 || write_lane_queue_size == 0 ||
        write_end_pool_threads == 0 || write_end_queue_size == 0 ||
        invalidate_queue_size == 0 || control_queue_size == 0) {
        return false;
    }
    if (server_lease_ttl_ms == 0 || keepalive_interval_ms == 0 ||
        lease_safety_margin_ms == 0 || lease_watchdog_interval_ms == 0 ||
        server_exit_timeout_ms == 0 ||
        server_lease_ttl_ms <= lease_safety_margin_ms ||
        keepalive_interval_ms >= server_lease_ttl_ms - lease_safety_margin_ms) {
        return false;
    }
    if (pending_ttl_ms == 0 || read_protection_window_ms == 0) {
        return false;
    }
    // Widen before adding so large durations cannot wrap into a valid window.
    if (submission_protection_ms < kMinSubmissionProtectionMs ||
        submission_protection_ms <
            uint64_t{pending_ttl_ms} + lease_safety_margin_ms ||
        gc_retire_grace_period_ms <
            uint64_t{read_protection_window_ms} + lease_safety_margin_ms ||
        offline_epoch_grace_period_ms < read_protection_window_ms) {
        return false;
    }
    if (memory_budget_bytes == 0 || local_mem_low_watermark_pct == 0 ||
        local_mem_low_watermark_pct >= local_mem_evict_watermark_pct ||
        local_mem_evict_watermark_pct >= local_mem_hard_reject_watermark_pct ||
        local_mem_hard_reject_watermark_pct > 100 ||
        local_mem_check_interval_ms < kMinLocalMemCheckIntervalMs ||
        local_mem_self_evict_batch_size == 0 ||
        low_utilization_threshold_pct > 100 ||
        low_utilization_evict_batch_size == 0 ||
        low_utilization_check_interval_ms <
            kMinLowUtilizationCheckIntervalMs) {
        return false;
    }
    if (group_size == 0 || max_snapshot_age_ms == 0 ||
        gc_high_watermark_pct == 0 || gc_high_watermark_pct > 100 ||
        gc_eviction_ratio_pct == 0 || gc_eviction_ratio_pct > 100 ||
        summary_report_interval_ms == 0 || eviction_check_interval_ms == 0 ||
        gc_push_threads == 0 || gc_push_queue_size == 0 ||
        gc_peer_timeout_ms == 0 || worker_reclaim_concurrency == 0 ||
        cleaning_retry_min_ms == 0 ||
        cleaning_retry_max_ms < cleaning_retry_min_ms ||
        online_reconcile_interval_ms == 0 ||
        online_reconcile_orphan_cooldown_ms == 0 ||
        server_missing_bucket_cooldown_ms == 0) {
        return false;
    }
    return true;
}

uint64_t ServerConfig::GcHighWatermarkBuckets() const {
    if (!max_cluster_buckets.has_value()) {
        return 0;
    }
    const uint64_t max_buckets = *max_cluster_buckets;
    const uint64_t pct = gc_high_watermark_pct;
    return (max_buckets / 100) * pct + ((max_buckets % 100) * pct) / 100;
}

uint64_t ServerConfig::GcRoundEvictionBuckets() const {
    if (!max_cluster_buckets.has_value() || *max_cluster_buckets == 0) {
        return 0;
    }
    const uint64_t max_buckets = *max_cluster_buckets;
    const uint64_t pct = gc_eviction_ratio_pct;
    return (max_buckets / 100) * pct + ((max_buckets % 100) * pct + 99) / 100;
}

}  // namespace mooncake::moonindex
