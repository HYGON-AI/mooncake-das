#include "moonindex/metrics_server.h"

#include <chrono>
#include <limits>
#include <locale>
#include <sstream>
#include <string_view>

#ifdef __linux__
#include <sys/resource.h>
#endif

#include "moonindex/object_index.h"

namespace mooncake::moonindex {
namespace {

std::optional<uint64_t> BucketBytes(uint64_t count, uint64_t capacity) {
    if (!capacity || count > std::numeric_limits<uint64_t>::max() / capacity) {
        return std::nullopt;
    }
    return count * capacity;
}

// Families are emitted contiguously. Labels come only from fixed enums,
// lane numbers and a validated UUID in the single process info sample.
class Text {
   public:
    Text() { stream_.imbue(std::locale::classic()); }

    void Help(std::string_view name, std::string_view description) {
        stream_ << "# HELP moonindex_" << name << ' ' << description << '\n';
    }

    void Type(std::string_view name, std::string_view type) {
        stream_ << "# TYPE moonindex_" << name << ' ' << type << '\n';
    }

    void Sample(std::string_view name, uint64_t value,
                std::string_view labels = {}) {
        stream_ << "moonindex_" << name << labels << ' ' << value << '\n';
    }

    void Gauge(std::string_view name, uint64_t value) {
        Type(name, "gauge");
        Sample(name, value);
    }

    void Ratio(std::string_view name, uint64_t used, uint64_t budget) {
        if (!budget) return;
        Type(name, "gauge");
        stream_ << "moonindex_" << name << ' '
                << static_cast<double>(used) / budget << '\n';
    }

    void Count(std::string_view name, uint64_t value) {
        Type(name, "counter");
        Sample(name, value);
    }

    std::string Finish() { return std::move(stream_).str(); }

   private:
    std::ostringstream stream_;
};

void Decisions(Text& out, const GcCoordinatorMetrics& gc) {
    out.Gauge("gc_is_leader", gc.is_leader);
    out.Gauge("gc_term", gc.current_term);
    out.Gauge("gc_quota_configured", gc.high_watermark.has_value());
    if (!gc.is_leader) return;
    const auto& c = gc.coverage;
    out.Gauge("gc_online_servers", c.online);
    out.Gauge("gc_summary_missing_servers", c.missing);
    out.Gauge("gc_summary_expired_servers", c.expired);
    out.Gauge("gc_valid_reports", c.online - c.missing - c.expired);
    if (!gc.high_watermark) return;
    out.Gauge("gc_max_cluster_buckets", gc.max_cluster_buckets);
    out.Gauge("gc_high_watermark_buckets", *gc.high_watermark);
    out.Help("gc_round_eviction_buckets",
             "Base eviction batch before excess and pending adjustments.");
    out.Gauge("gc_round_eviction_buckets", gc.round_eviction_buckets);
    out.Help("gc_decision_age_seconds",
             "Seconds since election or last decision with valid input.");
    out.Ratio("gc_decision_age_seconds", gc.decision_age_ms, 1000);
    out.Ratio("gc_decision_interval_seconds", gc.decision_interval_ms, 1000);
    out.Gauge("gc_decision_available", gc.decision.has_value());
    if (!gc.decision) return;
    const auto& policy = gc.decision->policy;
    out.Gauge("gc_participating_servers", gc.decision->participants);
    out.Gauge("gc_reused_reports", gc.decision->reused);
    out.Gauge("gc_total_buckets", policy.total_count);
    out.Gauge("gc_retiring_buckets", policy.retiring_count);
    out.Gauge("gc_cleaning_buckets", policy.cleaning_count);
    out.Gauge("gc_eligible_buckets", policy.eligible_count);
    out.Gauge("gc_deficit_buckets", policy.deficit);
    out.Gauge("gc_ordinary_target_buckets", policy.ordinary_target);
    out.Help("gc_shortfall_buckets",
             "Last decision deficit not covered by eligible buckets.");
    out.Gauge("gc_shortfall_buckets", policy.shortfall);
}

void Core(Text& out, const ServerMetricsSnapshot& s) {
    out.Type("server_info", "gauge");
    const auto epoch = FormatServerEpoch(s.epoch).value_or("");
    out.Sample("server_info", 1, "{epoch=\"" + epoch + "\"}");
    out.Gauge("server_ready", s.ready);
    out.Gauge("server_uptime_seconds", s.uptime_seconds);
    out.Gauge("registration_lease_valid", s.lease_valid);
    out.Gauge("dfs_mount_healthy", s.mount_healthy);
    out.Gauge("gc_running", s.gc_running);
    out.Gauge("reconcile_running", s.reconcile_running);
    out.Gauge("online_reconcile_enabled", s.online_reconcile_enabled);
    const auto& storage = s.storage;
    out.Gauge("index_entries", storage.entries);
    out.Gauge("precreated_pool_buckets", storage.precreated);
    out.Gauge("registered_buckets", storage.registered);
    if (storage.reserved_bytes) {
        out.Help("dfs_reserved_bytes",
                 "Logical capacity of local registered and ready buckets.");
        out.Gauge("dfs_reserved_bytes", *storage.reserved_bytes);
    }
    if (storage.used_bytes) {
        out.Help("dfs_used_bytes",
                 "Local allocated prefixes including holes and alignment.");
        out.Gauge("dfs_used_bytes", *storage.used_bytes);
    }
    if (storage.payload_bytes) {
        out.Help("dfs_payload_bytes",
                 "Committed payload in buckets still registered locally.");
        out.Gauge("dfs_payload_bytes", *storage.payload_bytes);
    }
    if (s.gc.is_leader && s.gc.high_watermark) {
        if (const auto quota =
                BucketBytes(s.gc.max_cluster_buckets, storage.bucket_bytes)) {
            out.Help("gc_cluster_capacity_bytes",
                     "Configured cluster bucket quota, not filesystem size.");
            out.Gauge("gc_cluster_capacity_bytes", *quota);
        }
    }
    const auto& mem = s.memory;
    out.Gauge("local_mem_rss_bytes", mem.rss_bytes);
    out.Gauge("local_mem_logical_bytes", mem.logical_bytes);
    out.Gauge("local_mem_effective_bytes", mem.effective_bytes);
    out.Gauge("local_mem_budget_bytes", mem.budget_bytes);
    out.Ratio("local_mem_usage_ratio", mem.effective_bytes, mem.budget_bytes);
    out.Gauge("local_mem_self_evict_active", mem.self_evict_active);
    out.Gauge("local_mem_hard_reject_active", mem.hard_reject_active);
    const auto rounds = mem.self_evict_rounds_total;
    out.Count("local_mem_self_evict_rounds_total", rounds);
    out.Count("local_mem_self_evict_retired_total",
              mem.self_evict_retired_total);
    out.Count("local_mem_hard_reject_transitions_total",
              mem.hard_reject_transitions_total);
    const auto& gc = s.gc;
    Decisions(out, gc);
    out.Count("gc_leader_elections_won_total", gc.leader_elections_won_total);
    out.Count("gc_leader_losses_total", gc.leader_losses_total);
    out.Count("gc_reports_sent_total", gc.reports_sent_total);
    out.Count("gc_reports_failed_total", gc.reports_failed_total);
    out.Gauge("gc_report_failure_streak", gc.report_failure_streak);
    out.Count("gc_summary_negative_age_total", gc.summary_negative_age_total);
    out.Count("gc_summary_age_overflow_total", gc.summary_age_overflow_total);
    out.Count("gc_reports_accepted_total", gc.reports_accepted_total);
    out.Count("gc_reports_rejected_total", gc.reports_rejected_total);
    out.Count("gc_rounds_computed_total", gc.rounds_computed_total);
    out.Count("gc_rounds_skipped_not_ready_total",
              gc.rounds_skipped_not_ready_total);
    out.Count("gc_policies_sent_total", gc.policies_sent_total);
    out.Count("gc_policies_failed_total", gc.policies_failed_total);
    out.Count("gc_policies_dropped_total", gc.policies_dropped_total);
    out.Count("gc_policies_expired_total", gc.policies_expired_total);
    out.Count("gc_policies_timed_out_total", gc.policies_timed_out_total);
    out.Count("gc_policies_completed_total", gc.policies_completed_total);
    out.Count("gc_policies_applied_total", gc.policies_applied_total);
    out.Count("gc_policies_rejected_total", gc.policies_rejected_total);
    out.Count("gc_buckets_selected_total", gc.buckets_selected_total);
    out.Count("gc_buckets_retired_total", gc.buckets_retired_total);
    out.Count("gc_buckets_skipped_total", gc.buckets_skipped_total);
    const auto& r = s.reclaim;
    out.Count("reclaim_retired_total", r.retired_total);
    out.Count("reclaim_retired_low_util_total", r.retired_low_util_total);
    out.Count("reclaim_retired_global_policy_total",
              r.retired_global_policy_total);
    out.Count("reclaim_retired_self_evict_total", r.retired_self_evict_total);
    out.Count("reclaim_retired_missing_bucket_total",
              r.retired_missing_bucket_total);
    out.Count("reclaim_retired_online_reconcile_total",
              r.retired_online_reconcile_total);
    out.Count("reclaim_arena_cleaned_total", r.arena_cleaned_total);
    out.Count("reclaim_entries_removed_total", r.entries_removed_total);
    out.Count("reclaim_entries_skipped_superseded_total",
              r.entries_skipped_superseded_total);
    out.Count("reclaim_slab_reclaimed_bytes_total",
              r.slab_reclaimed_bytes_total);
    out.Help("reclaim_disk_unlinked_total",
             "Successful owner unlinks, not physical storage releases.");
    out.Count("reclaim_disk_unlinked_total", r.disk_unlinked_total);
    out.Count("reclaim_already_missing_total", r.already_missing_total);
    out.Count("reclaim_unlink_failures_mount_total",
              r.unlink_failures_mount_total);
    out.Count("reclaim_unlink_failures_io_total", r.unlink_failures_io_total);
    out.Count("reclaim_buckets_removed_total", r.buckets_removed_total);
    out.Gauge("reclaim_arena_backlog", r.arena_backlog);
    out.Gauge("reclaim_disk_pending_backlog", r.disk_pending_backlog);
    out.Gauge("reclaim_cleaning_backlog", r.cleaning_backlog);
    const auto& d = s.directories;
    if (s.gc.is_leader) {
        out.Help("offline_uncleaned_buckets",
                 "Uncleaned buckets in the latest offline sweep.");
        out.Gauge("offline_uncleaned_buckets", d.offline_uncleaned_buckets);
    }
    out.Count("offline_epoch_check_failures_total",
              d.offline_epoch_check_failures_total);
    out.Count("offline_rmdir_failures_total", d.offline_rmdir_failures_total);
    out.Count("offline_nonempty_total", d.offline_nonempty_total);
    out.Count("online_scan_changes_total", d.online_scan_changes_total);
    out.Count("online_verify_failures_total", d.online_verify_failures_total);
    out.Gauge("online_last_success_timestamp_seconds",
              d.online_last_success_timestamp_seconds);
    out.Gauge("offline_last_success_timestamp_seconds",
              d.offline_last_success_timestamp_seconds);
    out.Count("offline_scans_total", d.offline_scans_total);
    out.Count("offline_aborts_mount_total", d.offline_aborts_mount_total);
    out.Count("offline_aborts_untrusted_etcd_total",
              d.offline_aborts_untrusted_etcd_total);
    out.Count("offline_epochs_cleaned_total", d.offline_epochs_cleaned_total);
    out.Count("offline_files_unlinked_total", d.offline_files_unlinked_total);
    const auto failures = d.offline_unlink_failures_total;
    out.Count("offline_unlink_failures_total", failures);
    out.Count("offline_scan_failures_total", d.offline_scan_failures_total);
    out.Count("online_scans_total", d.online_scans_total);
    out.Count("online_aborts_mount_total", d.online_aborts_mount_total);
    out.Count("online_diff_orphans_total", d.online_diff_orphans_total);
    out.Count("online_diff_missing_total", d.online_diff_missing_total);
    const auto unlinked = d.online_orphans_unlinked_total;
    out.Count("online_orphans_unlinked_total", unlinked);
    out.Count("online_missing_retired_total", d.online_missing_retired_total);
    out.Count("online_unlink_failures_total", d.online_unlink_failures_total);
    out.Count("missing_bucket_marked_cleaning_total",
              s.missing.marked_cleaning_total);
    out.Count("missing_bucket_already_cleaning_or_deleted_total",
              s.missing.already_cleaning_or_deleted_total);
    out.Count("missing_bucket_still_exists_total",
              s.missing.still_exists_total);
    out.Count("missing_bucket_verify_unavailable_total",
              s.missing.verify_unavailable_total);
    out.Count("missing_bucket_cooldown_hits_total",
              s.missing.cooldown_hits_total);
    out.Count("missing_bucket_disk_probes_total", s.missing.disk_probes_total);
}

void KeyResults(Text& out, const IndexMetrics& m) {
    constexpr auto order = std::memory_order_relaxed;
    out.Type("read_keys_total", "counter");
    const auto read = [&](const char* method, const auto& counts) {
        const auto emit = [&](IndexMetrics::ReadOutcome result,
                              const char* name) {
            out.Sample("read_keys_total", counts[result].load(order),
                       std::string("{method=\"") + method + "\",outcome=\"" +
                           name + "\"}");
        };
        emit(IndexMetrics::Hit, "hit");
        emit(IndexMetrics::Miss, "miss");
        emit(IndexMetrics::Pending, "pending");
        emit(IndexMetrics::Retiring, "retiring");
    };
    read("BatchGetReplicaList", m.get_keys);
    read("BatchExistKey", m.exist_keys);

    out.Type("write_keys_total", "counter");
    const auto write = [&](const char* method, const char* outcome,
                           const IndexMetrics::Counter& count) {
        out.Sample("write_keys_total", count.load(order),
                   std::string("{method=\"") + method + "\",outcome=\"" +
                       outcome + "\"}");
    };
    write("BatchPutStart", "allocated", m.allocated);
    write("BatchPutStart", "duplicate", m.duplicate);
    write("BatchPutStart", "existing", m.existing);
    write("BatchPutStart", "failed", m.start_failed);
    write("BatchPutEndV2", "published", m.published);
    write("BatchPutEndV2", "failed", m.publish_failed);
    write("BatchPutRevokeV2", "revoked", m.revoked);
    write("BatchPutRevokeV2", "failed", m.revoke_failed);
    out.Count("bucket_rollovers_total", m.rollovers);
    out.Count("batch_alignment_gap_bytes_total", m.batch_gap_bytes);
    out.Count("object_padding_bytes_total", m.object_padding_bytes);
    out.Type("write_hole_bytes_total", "counter");
    out.Sample("write_hole_bytes_total", m.revoked_bytes.load(order),
               "{reason=\"revoke\"}");
    out.Sample("write_hole_bytes_total", m.expired_overwrite_bytes.load(order),
               "{reason=\"expired_overwrite\"}");
}

void Resources(Text& out, const MetricsDetail& detail) {
#ifdef __linux__
    out.Gauge("process_rss_bytes", ReadProcessRssBytes());
    struct rusage usage{};
    if (::getrusage(RUSAGE_SELF, &usage) == 0) {
        auto micros = [](timeval value) {
            return uint64_t(value.tv_sec) * 1000000 + value.tv_usec;
        };
        out.Count("process_cpu_microseconds_total",
                  micros(usage.ru_utime) + micros(usage.ru_stime));
        out.Gauge("process_peak_rss_bytes", uint64_t(usage.ru_maxrss) * 1024);
    }
#endif
    const auto& index = detail.index;
    out.Gauge("index_directory_bytes", index.DirectoryBytes());
    const auto pool = detail.slabs.Stats();
    out.Gauge("slab_size_bytes", pool.slab_size);
    out.Gauge("slab_active", pool.active_slabs);
    out.Gauge("slab_cached", pool.cached_slabs);
    out.Gauge("slab_active_bytes", pool.active_bytes);
    out.Gauge("slab_cached_bytes", pool.cached_bytes);
    out.Gauge("slab_total_bytes", pool.total_bytes);
    out.Count("slab_allocated_total", pool.os_allocated_slabs_total);
    out.Count("slab_unmapped_total", pool.os_unmapped_slabs_total);
    out.Count("slab_reclaimed_bytes_total", pool.reclaimed_bytes_total);
    if (const auto* m = index.Metrics()) {
        KeyResults(out, *m);
        out.Count("index_lookup_batches_total", m->lookup_batches);
        out.Count("index_lookup_keys_total", m->lookup_keys);
        out.Count("index_lookup_ns_total", m->lookup_ns);
        out.Count("index_cleanup_batches_total", m->cleanup_batches);
        out.Count("index_cleanup_scanned_total", m->cleanup_scanned);
        out.Count("index_cleanup_removed_total", m->cleanup_removed);
        out.Count("index_cleanup_ns_total", m->cleanup_ns);
    }
    // Try-lock the bucket shards. Omit a contended sample, never invent 0.
    if (const auto usage = detail.table.TryArenaUsage()) {
        out.Gauge("arena_used_bytes", usage->used_bytes);
        out.Gauge("arena_fragmentation_bytes", usage->fragmentation_bytes);
        out.Type("buckets", "gauge");
        const char* names[] = {"precreated", "active", "sealed", "retiring",
                               "cleaning"};
        for (size_t i = 0; i < std::size(names); ++i) {
            out.Sample("buckets", usage->states[i],
                       std::string("{state=\"") + names[i] + "\"}");
        }
    }
}

void Rpc(Text& out, const RpcMetricsSnapshot& rpc) {
    const auto& q = rpc.queues;
    out.Gauge("rpc_read_queue_depth", q.read_queue_depth);
    out.Gauge("rpc_read_in_flight", q.read_in_flight);
    out.Gauge("rpc_write_start_queue_depth", q.write_start_queue_depth);
    out.Gauge("rpc_write_start_in_flight", q.write_start_in_flight);
    out.Gauge("rpc_write_end_queue_depth", q.write_end_queue_depth);
    out.Gauge("rpc_write_end_in_flight", q.write_end_in_flight);
    out.Gauge("rpc_invalidate_queue_depth", q.invalidate_queue_depth);
    out.Gauge("rpc_invalidate_in_flight", q.invalidate_in_flight);
    out.Gauge("rpc_control_queue_depth", q.control_queue_depth);
    out.Gauge("rpc_control_in_flight", q.control_in_flight);
    out.Type("rpc_write_lane_in_flight", "gauge");
    for (size_t i = 0; i < q.write_lane_in_flight.size(); ++i) {
        out.Sample("rpc_write_lane_in_flight", q.write_lane_in_flight[i],
                   "{lane=\"" + std::to_string(i) + "\"}");
    }

    using Method = RpcMethodMetricsSnapshot;
    const auto methods = [&](auto emit) {
        for (size_t i = 0; i < kRpcMethodCount; ++i) {
            const auto method = static_cast<RpcMethod>(i);
            if (method == RpcMethod::kBatchPutEnd) continue;
            const auto labels =
                std::string("{method=\"") + RpcMethodName(method) + "\"";
            emit(labels, rpc.Method(method));
        }
    };
    const auto counter = [&](const char* name, uint64_t Method::* member) {
        out.Type(name, "counter");
        methods([&](const std::string& labels, const Method& m) {
            out.Sample(name, m.*member, labels + "}");
        });
    };
    counter("rpc_accepted_total", &Method::accepted_total);
    counter("rpc_completed_total", &Method::completed_total);
    counter("rpc_succeeded_total", &Method::succeeded_total);
    counter("rpc_failed_total", &Method::failed_total);
    counter("rpc_rejected_unavailable_total",
            &Method::rejected_unavailable_total);
    counter("rpc_rejected_invalid_params_total",
            &Method::rejected_invalid_params_total);
    counter("rpc_rejected_queue_full_total",
            &Method::rejected_queue_full_total);
    counter("rpc_rejected_mem_hard_limit_total",
            &Method::rejected_mem_hard_limit_total);
    counter("rpc_rejected_epoch_mismatch_total",
            &Method::rejected_epoch_mismatch_total);
    counter("rpc_expired_in_queue_total", &Method::expired_in_queue_total);

    const auto stages = [&](auto emit) {
        methods([&](const std::string& labels, const Method& m) {
            const auto prefix = labels + ",stage=\"";
            emit(prefix + "queue_wait\"", m.queue_wait);
            emit(prefix + "handler_exec\"", m.handler_exec);
            emit(prefix + "total\"", m.total);
        });
    };
    out.Help("rpc_latency_microseconds",
             "Dispatcher latency by method and stage, excluding transport.");
    out.Type("rpc_latency_microseconds", "histogram");
    stages([&](const std::string& labels, const LatencyStageSnapshot& s) {
        uint64_t count = 0;
        for (size_t i = 0; i < s.buckets.size(); ++i) {
            // Internal buckets are disjoint. Derive count from the very
            // same sample so +Inf and count agree during concurrent RPCs.
            count += s.buckets[i];
            const auto upper =
                i + 1 == s.buckets.size()
                    ? "+Inf"
                    : std::to_string(LatencyBucketUpperBoundUs(i));
            out.Sample("rpc_latency_microseconds_bucket", count,
                       labels + ",le=\"" + upper + "\"}");
        }
        out.Sample("rpc_latency_microseconds_sum", s.sum_us, labels + "}");
        out.Sample("rpc_latency_microseconds_count", count, labels + "}");
    });
    out.Type("rpc_latency_max_microseconds", "gauge");
    stages([&](const std::string& labels, const LatencyStageSnapshot& s) {
        out.Sample("rpc_latency_max_microseconds", s.max_us, labels + "}");
    });
}

}  // namespace

StorageOverview ReadStorageOverview(const ObjectIndex& index,
                                    const LocalBucketTable& table,
                                    uint64_t precreated, uint64_t capacity) {
    StorageOverview s;
    s.entries = index.EntryCount();
    s.registered = table.Size();
    s.precreated = precreated;
    s.bucket_bytes = capacity;
    if (precreated <= std::numeric_limits<uint64_t>::max() - s.registered) {
        s.reserved_bytes = BucketBytes(precreated + s.registered, capacity);
    }
    const auto* m = index.Metrics();
    if (!m) return s;

    // A scrape may straddle a batch flush or a final bucket removal.
    // Omit inconsistent byte samples instead of reporting unsigned wrap.
    constexpr auto order = std::memory_order_relaxed;
    const auto released = m->released_bytes.load(order);
    const auto retired = m->released_payload_bytes.load(order);
    const auto committed = m->published_bytes.load(order);
    const auto allocated = m->allocated_prefix_bytes.load(order);
    if (allocated < released || committed < retired) return s;
    const auto used = allocated - released;
    const auto payload = committed - retired;
    if (payload > used || (s.reserved_bytes && used > *s.reserved_bytes)) {
        return s;
    }
    s.used_bytes = used;
    s.payload_bytes = payload;
    return s;
}

std::string FormatServerOverview(const StorageOverview& s,
                                 const LocalMemorySnapshot& memory,
                                 bool healthy, bool leader) {
    const auto bytes = [](std::optional<uint64_t> value) {
        return value ? std::to_string(*value) : "n/a";
    };
    std::ostringstream out;
    out << "MoonIndex overview healthy=" << healthy << " gc_leader=" << leader
        << " index_entries=" << s.entries
        << " registered_buckets=" << s.registered
        << " precreated_buckets=" << s.precreated
        << " dfs_used_bytes=" << bytes(s.used_bytes)
        << " dfs_payload_bytes=" << bytes(s.payload_bytes)
        << " dfs_reserved_bytes=" << bytes(s.reserved_bytes)
        << " mem_effective_bytes=" << memory.effective_bytes
        << " mem_budget_bytes=" << memory.budget_bytes
        << " reject_writes=" << memory.hard_reject_active;
    return out.str();
}

std::string RenderMetrics(const ServerMetricsSnapshot& snapshot,
                          const MetricsDetail* detail) {
    using namespace std::chrono;
    Text out;
    const auto now = steady_clock::now().time_since_epoch();
    const auto wall = system_clock::now().time_since_epoch();
    const auto mono = duration_cast<nanoseconds>(now).count();
    out.Gauge("snapshot_monotonic_ns", mono);
    out.Gauge("snapshot_wall_ns", duration_cast<nanoseconds>(wall).count());
    Core(out, snapshot);
    if (detail) {
        Resources(out, *detail);
        Rpc(out, detail->rpc);
    }
    return out.Finish();
}

}  // namespace mooncake::moonindex
