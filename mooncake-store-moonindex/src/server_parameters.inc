// One entry drives flags, strict typed assignment, query and activation.
// Type, public name, activation, scope, unit, bounds and help.
MI_PARAM(uint64, bucket_capacity, restart, cluster,
         "bytes", "aligned, 1..2^32 blocks",
         "Bucket capacity")
MI_PARAM(uint64, alignment, restart, cluster, "bytes", "power of 2 >= 4096",
         "Bucket entry alignment")
MI_ALIAS(uint32, write_lanes, write_lanes_per_server, restart, server,
         "count", "positive, total IDs <= INT32_MAX",
         "Write lanes per server")
MI_PARAM(uint32, ready_buckets_per_lane, restart, server,
         "count", "positive, total IDs <= INT32_MAX",
         "Ready buckets per write lane")
MI_PARAM(uint32, bucket_create_retry_min_ms, live, server, "ms", ">0",
         "Initial bucket creation retry delay")
MI_PARAM(uint32, bucket_create_retry_max_ms, live, server, "ms", ">=retry min",
         "Maximum bucket creation retry delay")
MI_PARAM(uint32, bucket_create_concurrency, restart, server, "count", ">0",
         "Bucket creation workers")
MI_PARAM(uint32, bucket_rollover_wait_ms, live, server, "ms", ">0",
         "Maximum wait for a ready bucket")
MI_PARAM(uint32, object_index_shards, restart, server,
         "count", "power of 2 <=131072",
         "Object index shard count")
MI_PARAM(uint32, object_index_initial_slots_per_shard, restart, server,
         "count", "0 or power of 2 in 16..2^30 below write cutoff",
         "Initial index slots per shard (0 grows on demand)")
MI_PARAM(uint32, rpc_io_threads, restart, server, "count", ">0",
         "RPC I/O threads")
MI_PARAM(uint32, read_pool_threads, restart, server, "count", ">0",
         "Read workers")
MI_PARAM(uint32, read_pool_queue_size, restart, server, "count", ">0",
         "Pending read batches")
MI_PARAM(uint32, read_pool_groups, restart, server, "count",
         "1..min(read_pool_threads, read_pool_queue_size)",
         "Read queue groups sharing total read threads and pending slots")
MI_PARAM(bool, rpc_packed_keys, restart, server, "-", "true/false",
         "Pack incoming RPC batch keys into one contiguous buffer per request")
MI_PARAM(uint32, write_lane_queue_size, restart, server, "count", ">0",
         "Pending write start batches")
MI_PARAM(uint32, write_end_pool_threads, restart, server, "count", ">0",
         "End and Revoke workers")
MI_PARAM(uint32, write_end_queue_size, restart, server, "count", ">0",
         "Pending End and Revoke batches")
MI_PARAM(uint32, invalidate_queue_size, restart, server, "count", ">0",
         "Pending missing bucket reports")
MI_PARAM(uint32, control_queue_size, restart, server, "count", ">0",
         "Pending GC control requests")
MI_PARAM(uint32, server_lease_ttl_ms, restart, server, "ms", ">0",
         "Requested registration and GC lease TTL")
MI_PARAM(uint32, keepalive_interval_ms, restart, server, "ms", ">0",
         "Lease renewal interval")
MI_PARAM(uint32, lease_safety_margin_ms, restart, server, "ms", ">0",
         "Safety margin before lease expiry")
MI_PARAM(uint32, lease_watchdog_interval_ms, restart, server, "ms", ">0",
         "Local lease check interval")
MI_PARAM(uint32, server_exit_timeout_ms, restart, server, "ms", ">0",
         "Shutdown budget after lease loss")
MI_PARAM(uint32, pending_ttl_ms, restart, cluster, "ms", ">0",
         "Minimum age to replace a pending write")
MI_PARAM(uint32, read_protection_window_ms, restart, cluster, "ms", ">0",
         "Read protection window")
MI_PARAM(uint32, submission_protection_ms, restart, cluster,
         "ms", ">=33000 and TTL+margin",
         "Sealed bucket write protection")
MI_PARAM(uint32, gc_retire_grace_period_ms, restart, cluster, "ms", ">0",
         "Delay before deleting retired buckets")
MI_PARAM(uint32, offline_epoch_grace_period_ms, restart, cluster, "ms", ">0",
         "Grace period for an offline epoch")
MI_PARAM(uint64, memory_budget_bytes, live, server, "bytes", ">0",
         "Local memory budget")
MI_PARAM(uint64, local_mem_base_overhead_bytes, live, server, "bytes", ">=0",
         "Fixed memory accounting overhead")
MI_PARAM(uint32, local_mem_low_watermark_pct, live, server, "pct", "1..100",
         "Stop local eviction at this usage")
MI_PARAM(uint32, local_mem_evict_watermark_pct, live, server, "pct", "1..100",
         "Start local eviction at this usage")
MI_PARAM(uint32, local_mem_hard_reject_watermark_pct, live, server,
         "pct", "1..100",
         "Reject new writes at this usage")
MI_PARAM(uint32, local_mem_check_interval_ms, live, server, "ms", ">=100",
         "Memory check interval")
MI_PARAM(uint32, local_mem_self_evict_batch_size, live, server, "count", ">0",
         "Buckets per local eviction round")
MI_PARAM(uint32, low_utilization_threshold_pct, live, server, "pct", "0..100",
         "Local low utilization threshold (0 disables reclamation)")
MI_PARAM(uint32, low_utilization_evict_batch_size, live, server, "count", ">0",
         "Low utilization buckets reclaimed per local check")
MI_PARAM(uint32, low_utilization_check_interval_ms, live, server, "ms",
         ">=1000", "Minimum scan interval without memory pressure")
MI_PARAM(uint32, summary_report_interval_ms, live, server,
         "ms", "0 < interval < max_snapshot_age_ms",
         "Bucket summary report interval")
MI_PARAM(uint32, eviction_check_interval_ms, live, leader, "ms", ">0",
         "GC decision and offline sweep interval")
MI_PARAM(uint32, group_size, restart, cluster, "count", ">0",
         "Ordinary candidates per heat sample")
MI_PARAM(uint32, max_snapshot_age_ms, restart, cluster,
         "ms", ">summary_report_interval_ms",
         "Maximum GC snapshot age")
MI_PARAM(uint64, max_cluster_buckets, live, leader, "count", "unset or >=0",
         "Cluster bucket capacity (unset disables global GC)")
MI_PARAM(uint32, gc_high_watermark_pct, live, leader, "pct", "1..100",
         "Cluster capacity percentage that triggers global GC")
MI_PARAM(uint32, gc_eviction_ratio_pct, live, leader, "pct", "1..100",
         "Base percentage per GC round, up to twice this under pressure")
MI_PARAM(uint32, gc_push_threads, restart, server, "count", ">0",
         "GC policy sender threads")
MI_PARAM(uint32, gc_push_queue_size, restart, server, "count", ">0",
         "Pending GC policies")
MI_PARAM(uint32, gc_peer_timeout_ms, live, server, "ms", ">=2",
         "Peer RPC deadline including connect")
MI_PARAM(uint32, worker_reclaim_concurrency, restart, server, "count", ">0",
         "Local disk cleanup workers")
MI_PARAM(uint32, arena_reclaim_concurrency, restart, server, "count", "1..4",
         "Local arena cleanup workers")
MI_PARAM(uint32, cleaning_retry_min_ms, live, server, "ms", ">0",
         "Initial local deletion retry delay")
MI_PARAM(uint32, cleaning_retry_max_ms, live, server, "ms", ">=retry min",
         "Maximum local deletion retry delay")
MI_PARAM(uint32, online_reconcile_interval_ms, live, server, "ms", ">0",
         "Online directory scan interval")
MI_PARAM(uint32, online_reconcile_orphan_cooldown_ms, live, server,
         "ms", ">0",
         "Wait before rechecking orphan files")
MI_PARAM(uint32, server_missing_bucket_cooldown_ms, live, server, "ms", ">0",
         "Missing bucket verification cooldown")
MI_PARAM(uint32, offline_delete_concurrency, live, leader, "count", "1..256",
         "Concurrent offline file deletions")
MI_PARAM(uint32, offline_deletes_per_second, live, leader,
         "files/s", "1..1000000",
         "Offline deletion attempts per second")
MI_PARAM(uint32, max_snapshot_versions, restart, server, "count", ">0",
         "GC snapshot versions to retain")
MI_PARAM(uint32, discovery_retry_ms, live, leader, "ms", ">0",
         "Minimum gap between membership refreshes")
MI_PARAM(uint32, registration_timeout_ms, restart, server,
         "ms", "1..INT32_MAX",
         "Registration RPC timeout")
MI_PARAM(uint32, gc_lease_renew_timeout_ms, restart, server, "ms",
         "positive, interval + 2 * timeout < TTL - safety margin",
         "Per-call timeout for GC leader renewal and ownership check")
MI_PARAM(uint32, mount_check_interval_ms, restart, server, "ms", ">0",
         "DFS mount check interval")
MI_PARAM(uint32, mount_max_age_ms, restart, server, "ms", ">check interval",
         "Maximum age of a healthy mount check")
MI_PARAM(uint32, bucket_table_shards, restart, server,
         "count", "power of 2 <=131072",
         "Local bucket table shard count")
MI_PARAM(uint32, metrics_threads, restart, server, "count", ">0",
         "Shared HTTP worker threads")
MI_PARAM(string, listen_address, restart, server, "-", "concrete IP",
         "Advertised RPC listen IP")
MI_PARAM(int32, listen_port, restart, server, "port", "0..65535",
         "Business RPC port")
MI_PARAM(string, cluster_id, restart, cluster, "-", "1..128 [a-zA-Z0-9._-]",
         "MoonIndex cluster identifier")
MI_PARAM(string, dfs_root, restart, cluster, "-", "nonempty path",
         "Shared bucket root directory")
MI_PARAM(string, etcd_endpoints, restart, cluster, "-", "nonempty CSV",
         "Comma-separated etcd endpoints")
MI_PARAM(uint32, startup_timeout_ms, restart, server, "ms", ">0",
         "Total startup deadline")
MI_PARAM(uint32, terminal_grace_ms, restart, server, "ms", ">=0",
         "Grace period for End and Revoke")
MI_PARAM(bool, enable_metrics, restart, server, "-", "true/false",
         "Expose Prometheus metrics on the shared HTTP server")
MI_PARAM(string, metrics_host, restart, server, "-", "listen IP",
         "Shared HTTP listen IP")
MI_PARAM(int32, metrics_port, restart, server, "port", "0..65535",
         "Shared HTTP port (0 selects a free port)")
MI_PARAM(string, config_file, restart, server, "-", "path or empty",
         "Read-only startup JSON configuration")
MI_PARAM(uint32, slab_size, restart, server,
         "bytes", "page multiple >= record",
         "Bytes per bucket arena slab")
MI_PARAM(uint32, max_cached_slabs, restart, server, "count", ">=0",
         "Idle bucket arena slabs to cache")
