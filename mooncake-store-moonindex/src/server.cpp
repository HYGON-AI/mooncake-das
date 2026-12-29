#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <cstdlib>
#include <exception>
#include <iostream>
#include <limits>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include <gflags/gflags.h>
#include <glog/logging.h>

#include "glog_compat.h"
#include "moonindex/config.h"
#include "moonindex/rpc_server.h"
#include "moonindex/types.h"

#ifdef MOONINDEX_WITH_ETCD
#include "moonindex/allocation_lane.h"
#include "moonindex/bucket_pool.h"
#include "moonindex/data_handlers.h"
#include "moonindex/directory_reconciler.h"
#include "moonindex/etcd_gc_backend.h"
#include "moonindex/etcd_registration.h"
#include "moonindex/gc_coordinator.h"
#include "moonindex/local_memory_guard.h"
#include "moonindex/local_reclaim_executor.h"
#include "moonindex/missing_bucket_verifier.h"
#include "moonindex/metrics_server.h"
#include "moonindex/server_lifecycle.h"
#include "moonindex/server_mount.h"
#endif

DEFINE_bool(check, false, "Check MoonIndex server initialization and exit");
DEFINE_string(listen_address, "0.0.0.0", "RPC listen IP address");
DEFINE_int32(listen_port, 50051, "RPC listen port (0 for ephemeral port)");
DEFINE_string(cluster_id, "", "MoonIndex cluster and DFS root identity");
DEFINE_string(dfs_root, "", "Shared DFS bucket root");
DEFINE_string(etcd_endpoints, "", "Comma-separated etcd endpoints");
DEFINE_uint32(startup_timeout_ms, 60000,
              "Overall mount, registration and bucket startup deadline");
DEFINE_uint32(terminal_grace_ms, 30000,
              "Accept End/Revoke after the last admitted Start (ms)");
DEFINE_uint64(bucket_capacity, 0,
              "Cluster-wide bucket capacity in bytes (required to start)");
DEFINE_uint64(alignment, 4096, "Cluster-wide bucket alignment in bytes");
DEFINE_uint32(rpc_io_threads, mooncake::moonindex::kDefaultRpcIoThreads,
              "Number of coro_rpc IO threads");
DEFINE_bool(enable_metrics, true, "Expose HTTP metrics and health checks");
DEFINE_string(metrics_host, "0.0.0.0", "HTTP metrics listen address");
DEFINE_int32(metrics_port, 9004, "HTTP metrics port (0 for ephemeral port)");
DEFINE_uint32(read_pool_threads, 32, "Number of read worker pool threads");
DEFINE_uint32(read_pool_queue_size, 2048, "Read worker pool queue capacity");
DEFINE_uint32(write_lanes, 8, "Number of write allocation lanes per server");
DEFINE_uint32(object_index_shards,
              mooncake::moonindex::kDefaultObjectIndexShards,
              "Number of ObjectIndex shards (power of two in [1, 131072])");
DEFINE_uint32(
    object_index_initial_slots_per_shard, 0,
    "Initial ObjectIndex slots per shard (0 for on-demand, or power of two "
    "in [16, 1073741824])");
DEFINE_uint32(write_lane_queue_size, 2048,
              "Shared BatchPutStart write queue capacity");
DEFINE_uint32(write_end_pool_threads, 4, "Number of BatchPutEnd pool threads");
DEFINE_uint32(write_end_queue_size, 2048, "BatchPutEnd pool queue capacity");
DEFINE_uint32(invalidate_queue_size, 512,
              "Missing-bucket verification queue capacity");
DEFINE_uint32(control_queue_size, 256, "GC control queue capacity");
DEFINE_uint32(max_read_batch_keys, 0,
              "Deprecated and ignored. Read batches have no key count cap.");
DEFINE_uint32(gc_push_threads, 4, "GC policy sender threads");
DEFINE_uint32(gc_push_queue_size, 32, "Pending GC policies");
DEFINE_uint32(gc_peer_timeout_ms, 2000, "GC peer connect + call budget (ms)");
DEFINE_uint32(group_size, mooncake::moonindex::kDefaultHeatGroupSize,
              "Ordinary candidates represented by one GC sample");
DEFINE_uint32(max_snapshot_age_ms, 15000, "Maximum GC snapshot age (ms)");
DEFINE_uint64(max_cluster_buckets, 0,
              "Cluster-wide max bucket capacity baseline for GC");
DEFINE_uint32(gc_high_watermark_pct, 85,
              "GC high watermark percentage of max_cluster_buckets (1-100)");
DEFINE_uint32(gc_eviction_ratio_pct, 10,
              "GC fixed eviction percentage per round once high watermark is "
              "reached (1-100)");
DEFINE_uint32(low_utilization_threshold_pct, 5,
              "Local proactive eviction threshold percentage for sealed "
              "buckets past protection (0 disables, 1-100)");
DEFINE_uint32(low_utilization_evict_batch_size, 4,
              "Max local low-utilization buckets retired per guard tick");
DEFINE_uint32(low_utilization_check_interval_ms, 30000,
              "Interval between local low-utilization bucket scans (ms)");
DEFINE_uint32(summary_report_interval_ms, 5000, "GC report interval (ms)");
DEFINE_uint32(eviction_check_interval_ms, 30000, "GC decision interval (ms)");

namespace {

mooncake::moonindex::ServerConfig BuildConfigFromFlags() {
    mooncake::moonindex::ServerConfig config;
    config.bucket_capacity = FLAGS_bucket_capacity;
    config.alignment = FLAGS_alignment;
    config.rpc_io_threads = FLAGS_rpc_io_threads;
    config.read_pool_threads = FLAGS_read_pool_threads;
    config.read_pool_queue_size = FLAGS_read_pool_queue_size;
    config.write_lanes_per_server = FLAGS_write_lanes;
    config.object_index_shards = FLAGS_object_index_shards;
    config.object_index_initial_slots_per_shard =
        FLAGS_object_index_initial_slots_per_shard;
    config.write_lane_queue_size = FLAGS_write_lane_queue_size;
    config.write_end_pool_threads = FLAGS_write_end_pool_threads;
    config.write_end_queue_size = FLAGS_write_end_queue_size;
    config.invalidate_queue_size = FLAGS_invalidate_queue_size;
    config.control_queue_size = FLAGS_control_queue_size;
    config.gc_push_threads = FLAGS_gc_push_threads;
    config.gc_push_queue_size = FLAGS_gc_push_queue_size;
    config.gc_peer_timeout_ms = FLAGS_gc_peer_timeout_ms;
    config.group_size = FLAGS_group_size;
    config.max_snapshot_age_ms = FLAGS_max_snapshot_age_ms;
    config.summary_report_interval_ms = FLAGS_summary_report_interval_ms;
    config.eviction_check_interval_ms = FLAGS_eviction_check_interval_ms;
    if (!gflags::GetCommandLineFlagInfoOrDie("max_cluster_buckets")
             .is_default) {
        config.max_cluster_buckets = FLAGS_max_cluster_buckets;
    }
    config.gc_high_watermark_pct =
        FLAGS_gc_high_watermark_pct <= 100
            ? static_cast<uint8_t>(FLAGS_gc_high_watermark_pct)
            : 0;
    config.gc_eviction_ratio_pct =
        FLAGS_gc_eviction_ratio_pct <= 100
            ? static_cast<uint8_t>(FLAGS_gc_eviction_ratio_pct)
            : 0;
    config.low_utilization_threshold_pct =
        FLAGS_low_utilization_threshold_pct <= 100
            ? static_cast<uint8_t>(FLAGS_low_utilization_threshold_pct)
            : 101;
    config.low_utilization_evict_batch_size =
        FLAGS_low_utilization_evict_batch_size;
    config.low_utilization_check_interval_ms =
        FLAGS_low_utilization_check_interval_ms;
    if (FLAGS_max_read_batch_keys != 0) {
        LOG(WARNING) << "--max_read_batch_keys is deprecated and ignored";
    }
    return config;
}

#ifdef MOONINDEX_WITH_ETCD

using namespace mooncake::moonindex;
using Clock = ServerLifecycle::Clock;
using Ms = std::chrono::milliseconds;

std::atomic<bool> stop_requested{false};
static_assert(std::atomic<bool>::is_always_lock_free);

void HandleSignal(int) {
    stop_requested.store(true, std::memory_order_relaxed);
}

// Keep the hard-stop timer outside the lifetime of every service object.
// In particular, a blocked file operation, RPC join or monitor destructor
// must not prevent exit after losing ownership of this epoch.
class ExitWatch {
   public:
    ExitWatch(Clock::time_point startup_deadline, Ms budget)
        : deadline_(startup_deadline),
          budget_(budget),
          timer_([this](std::stop_token token) {
              while (!token.stop_requested()) {
                  if (Clock::now() >= deadline_.load()) Fail();
                  if (Clock::now() >= exit_by_.load()) {
                      std::_Exit(EXIT_FAILURE);
                  }
                  std::this_thread::sleep_for(Ms(10));
              }
          }) {}

    void SetDeadline(Clock::time_point deadline) { deadline_ = deadline; }

    void Fail() {
        auto expected = Clock::time_point::max();
        exit_by_.compare_exchange_strong(expected, Clock::now() + budget_);
    }

    bool Failed() const { return exit_by_.load() != Clock::time_point::max(); }

   private:
    std::atomic<Clock::time_point> deadline_;
    const Ms budget_;
    std::atomic<Clock::time_point> exit_by_{Clock::time_point::max()};
    std::jthread timer_;
};

int Serve(const ServerConfig& config, const std::string& address,
          Clock::time_point deadline, ExitWatch& watch) {
    ServerMount mount(FLAGS_dfs_root, FLAGS_cluster_id);
    if (!mount.Start()) {
        LOG(ERROR) << "MoonIndex DFS mount or root identity check failed";
        return EXIT_FAILURE;
    }
    const auto epoch = GenerateServerEpoch();
    const auto uuid = FormatServerEpoch(epoch);
    if (!uuid || watch.Failed() || stop_requested.load()) return EXIT_FAILURE;
    EtcdRegistration registration(config, epoch, FLAGS_cluster_id,
                                  FLAGS_etcd_endpoints);
    PosixBucketFiles files(FLAGS_dfs_root);
    BucketPool pool(
        config, epoch, files,
        {[&] { return !watch.Failed() && registration.LeaseValid(); },
         [&] { return mount.Healthy(); },
         [&](BucketPool::FatalError) { watch.Fail(); }});
    BucketSlabPool slabs;
    LocalBucketTable table(slabs);
    IndexMetrics activity;
    ObjectIndex index(table, config.object_index_shards,
                      FLAGS_enable_metrics ? &activity : nullptr,
                      config.object_index_initial_slots_per_shard);
    std::vector<std::unique_ptr<AllocationLane>> owners;
    std::vector<AllocationLane*> lanes;
    for (uint32_t i = 0; i < config.write_lanes_per_server; ++i) {
        owners.push_back(std::make_unique<AllocationLane>(pool, table, index));
        lanes.push_back(owners.back().get());
    }
    LocalReclaimExecutor reclaim(
        config, epoch, table, index,
        {.lease_valid = [&] { return pool.LeaseValidForAllocation(); },
         .unlink_bucket_file =
             [&](const BucketKey& key) {
                 return mount.UnlinkBucketFile(
                     key, [&] { return pool.LeaseValidForAllocation(); },
                     /*online_reconcile=*/true);
             },
         .on_bucket_retired =
             [&lanes](uint32_t bucket_id) {
                 for (auto* lane : lanes) {
                     lane->DropRetiredActiveBucket(bucket_id);
                 }
             }});
    if (reclaim.Start() != ErrorCode::OK) {
        LOG(ERROR) << "Failed to start LocalReclaimExecutor";
        return EXIT_FAILURE;
    }
    LocalMemoryGuard memory_guard(
        config, slabs, table, index, reclaim,
        {.lease_valid = [&] { return pool.LeaseValidForAllocation(); }});
    if (memory_guard.Start() != ErrorCode::OK) {
        LOG(ERROR) << "Failed to start LocalMemoryGuard";
        return EXIT_FAILURE;
    }
    const auto probe = [&mount](const BucketKey& key) {
        return mount.ProbeBucketFile(key, /*online_reconcile=*/true);
    };
    MissingBucketVerifier verifier(
        config, epoch, table,
        {.lease_valid =
             [&] { return !stop_requested && pool.LeaseValidForAllocation(); },
         .probe_bucket_file = probe,
         .on_bucket_retired =
             [&reclaim](uint32_t bucket_id,
                        LocalReclaimExecutor::Clock::time_point retired_at) {
                 reclaim.SubmitAlreadyRetired(bucket_id, retired_at,
                                              ReclaimTrigger::kMissingBucket,
                                              {}, /*skip_disk_unlink=*/true);
             }});
    auto handlers = MakeDataHandlers(pool, index, lanes);
    handlers.batch_invalidate_dfs_buckets =
        [&verifier](const RpcCallContext& ctx,
                    const BatchInvalidateDfsBucketsRequest& req) {
            return verifier.HandleBatch(ctx, req);
        };
    EtcdGcBackend gc_backend(config, FLAGS_cluster_id);
    std::atomic<GcCoordinator*> gc_ptr{nullptr};
    handlers.report_bucket_summary =
        [&gc_ptr](const RpcCallContext& ctx,
                  const ReportBucketSummaryRequest& req) {
            auto* gc = gc_ptr.load(std::memory_order_acquire);
            if (!gc) {
                return ReportBucketSummaryResponse{
                    ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS, 0};
            }
            return gc->HandleReportBucketSummary(ctx, req);
        };
    handlers.apply_eviction_policy =
        [&gc_ptr](const RpcCallContext& ctx,
                  const ApplyEvictionPolicyRequest& req) {
            auto* gc = gc_ptr.load(std::memory_order_acquire);
            if (!gc) {
                return ApplyEvictionPolicyResponse{
                    ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS};
            }
            return gc->HandleApplyEvictionPolicy(ctx, req);
        };
    const auto port = static_cast<uint16_t>(FLAGS_listen_port);
    RpcServer rpc(config, epoch, {address, port}, std::move(handlers),
                  {[&] { return pool.LeaseValidForAllocation(); },
                   [&] { return memory_guard.HardMemoryRejected(); },
                   [] { return stop_requested.load(); }});
    ServerLifecycle service(rpc, pool, lanes, registration.Hooks(rpc));

    // This monitor also runs while Start or Stop is blocked. The pool's
    // fatal callback only sets the timer and never joins its own worker.
    std::jthread monitor([&](std::stop_token token) {
        while (!token.stop_requested()) {
            if (registration.Lost() || watch.Failed()) {
                watch.Fail();
                rpc.SetServingState(ServingState::STOPPED);
                pool.NotifyLeaseLost();
                return;
            }
            std::this_thread::sleep_for(Ms(config.lease_watchdog_interval_ms));
        }
    });

    const auto start = service.Prepare(deadline);
    if (start != ErrorCode::OK) {
        LOG(ERROR) << "MoonIndex startup failed, status="
                   << static_cast<int>(start) << " epoch=" << *uuid;
        return EXIT_FAILURE;
    }
    // Pin the epoch before any bucket is created or handed to a Lane.
    if (!registration.LeaseValid() || !mount.VerifyNow() ||
        files.EnsureEpochDir(epoch) != 0) {
        service.Stop(deadline, Ms::zero());
        return EXIT_FAILURE;
    }
    const bool shared_epoch = mount.BindOnlineEpoch(epoch);
    if (!shared_epoch) {
        LOG(WARNING) << "Cannot verify shared directory, epoch=" << *uuid;
    }
    const auto host = address.find(':') == std::string::npos
                          ? address
                          : "[" + address + "]";
    const std::string server_id = host + ":" + std::to_string(rpc.port());
    std::atomic<DirectoryReconciler*> reconciler_ptr{nullptr};
    GcCoordinator::Hooks gc_hooks;
    gc_hooks.lease_valid = [&] { return pool.LeaseValidForAllocation(); };
    gc_hooks.serving_ready = [&] {
        return !stop_requested.load() &&
               rpc.GetServingState() == ServingState::READY;
    };
    gc_hooks.unregistered_precreated_count = [&] { return pool.ReadyCount(); };
    gc_hooks.offline_uncleaned_buckets = [&reconciler_ptr]() -> uint64_t {
        if (auto* r = reconciler_ptr.load(std::memory_order_acquire)) {
            return r->OfflineUncleanedBuckets();
        }
        return 0;
    };
    gc_hooks.on_leader_acquired = [&reconciler_ptr](uint64_t) {
        if (auto* r = reconciler_ptr.load(std::memory_order_acquire)) {
            r->ResetOfflineTimers();
        }
    };
    gc_hooks.on_leader_lost = [&reconciler_ptr] {
        if (auto* r = reconciler_ptr.load(std::memory_order_acquire)) {
            r->ResetOfflineTimers();
        }
    };
    gc_backend.BindCoordinatorHooks(gc_hooks);
    GcCoordinator gc(config, server_id, epoch, table, reclaim,
                     std::move(gc_hooks));
    // The sweep processes one epoch at a time and joins all workers
    // before replacing this inventory. The online thread never uses it.
    ServerMount::OfflineScan offline;
    bool scan_changed = false;
    DirectoryReconciler::Hooks rec_hooks;
    rec_hooks.is_leader_term_valid = [&gc](uint64_t term) {
        return gc.IsLeaderTermValid(term);
    };
    rec_hooks.leader_term = [&gc] { return gc.LeaderTerm(); };
    rec_hooks.verify_mount_and_root = [&mount] { return mount.VerifyNow(); };
    rec_hooks.scan_top_level_epochs = [&](std::vector<ServerEpoch>& out) {
        offline.reset();
        return mount.ScanTopLevelEpochs(out);
    };
    rec_hooks.scan_epoch_bucket_files = [&](const ServerEpoch& ep,
                                            std::vector<uint32_t>& out) {
        if (ep == epoch) {
            return mount.ScanEpochBucketFiles(ep, out, true, nullptr,
                                              &scan_changed);
        }
        return mount.ScanEpochBucketFiles(ep, out, false, &offline);
    };
    rec_hooks.scan_changed = [&] { return scan_changed; };
    rec_hooks.unlink_bucket_file = [&](const BucketKey& key,
                                       const auto& allowed) {
        return mount.UnlinkOfflineBucket(offline, key, allowed);
    };
    rec_hooks.remove_offline_epoch_dir = [&](const ServerEpoch& ep,
                                             const auto& allowed) {
        const auto result = mount.RemoveOfflineEpochDir(ep, allowed, &offline);
        offline.reset();
        return result;
    };
    rec_hooks.list_online_epochs = [&gc_backend](std::set<ServerEpoch>& out) {
        return gc_backend.ListOnlineEpochs(out);
    };
    rec_hooks.check_epoch_exists = [&gc_backend](const ServerEpoch& ep,
                                                 bool& exists) {
        return gc_backend.CheckEpochExists(ep, exists);
    };
    rec_hooks.check_self_registration = [&] {
        const auto verify = registration.Hooks(rpc).verify_registration;
        const auto end = Clock::now() + Ms(config.keepalive_interval_ms);
        const auto rc = verify(ServerLifecycle::Stage::Ready, end);
        if (rc == ServerLifecycle::Result::Rejected && !stop_requested) {
            rpc.SetServingState(ServingState::STOPPED);
            pool.NotifyLeaseLost();
        }
    };
    const auto online_ready = [&] {
        if (!shared_epoch || watch.Failed() || pool.Failed()) return false;
        return !stop_requested.load() && registration.LeaseValid() &&
               rpc.GetServingState() == ServingState::READY;
    };
    rec_hooks.online_ready = online_ready;
    rec_hooks.snapshot_pool = [&pool] { return pool.SnapshotForReconcile(); };
    rec_hooks.snapshot_table = [&table] { return table.SnapshotAll(); };
    rec_hooks.unlink_local_orphan = [&](uint32_t id) {
        const auto unclaimed = [&] {
            return pool.CanRemoveOrphan(id) && !table.Find(id) &&
                   online_ready();
        };
        return mount.UnlinkBucketFile({epoch, id}, unclaimed,
                                      /*online_reconcile=*/true);
    };
    const MissingBucketVerifier::Hooks local_checks{
        .lease_valid = online_ready,
        .probe_bucket_file = probe,
        .on_bucket_retired = [&reclaim](uint32_t id,
                                        Clock::time_point retired_at) {
            reclaim.SubmitAlreadyRetired(id, retired_at,
                                         ReclaimTrigger::kOnlineReconcile, {},
                                         /*skip_disk_unlink=*/true);
        }};
    rec_hooks.verify_local_missing = [&](uint32_t id) {
        bool failed = false;
        const bool retired =
            verifier.VerifyLocalMissing(id, local_checks, &failed);
        return DirectoryReconciler::Verification{retired, failed};
    };
    DirectoryReconciler reconciler(config, epoch, std::move(rec_hooks));
    std::atomic<bool> gc_running{false};
    std::atomic<bool> reconcile_running{false};
    const auto started_at = Clock::now();
    const auto ready = [&] {
        return !stop_requested && !watch.Failed() && !pool.Failed() &&
               rpc.GetServingState() == ServingState::READY;
    };
    const auto healthy = [&] {
        return ready() && registration.LeaseValid() && mount.Healthy();
    };
    const auto scrape = [&](bool summary) {
        const auto age = Clock::now() - started_at;
        const auto seconds =
            std::chrono::duration_cast<std::chrono::seconds>(age);
        const ServerMetricsSnapshot snapshot{
            .epoch = epoch,
            .ready = ready(),
            .lease_valid = registration.LeaseValid(),
            .mount_healthy = mount.Healthy(),
            .online_reconcile_enabled = shared_epoch && reconcile_running,
            .gc_running = gc_running,
            .reconcile_running = reconcile_running,
            .uptime_seconds = static_cast<uint64_t>(seconds.count()),
            .precreated = pool.ReadyCount(),
            .memory = memory_guard.Snapshot(),
            .reclaim = reclaim.MetricsSnapshot(),
            .gc = gc.MetricsSnapshot(),
            .missing = verifier.MetricsSnapshot(),
            .directories = reconciler.MetricsSnapshot(),
        };
        if (summary) return RenderMetrics(snapshot);
        const MetricsDetail detail{rpc.MetricsSnapshot(), index, table, slabs};
        return RenderMetrics(snapshot, &detail);
    };
    MetricsServer metrics;
    if (FLAGS_enable_metrics &&
        !metrics.Start(FLAGS_metrics_host, FLAGS_metrics_port, scrape,
                       healthy)) {
        service.Stop(deadline, Ms::zero());
        return EXIT_FAILURE;
    }
    if (stop_requested) {
        service.Stop(deadline, Ms::zero());
        return EXIT_FAILURE;
    }
    const auto published = service.Publish(deadline);
    if (published != ErrorCode::OK) {
        LOG(ERROR) << "MoonIndex failed to publish READY, status="
                   << static_cast<int>(published) << " epoch=" << *uuid;
        return EXIT_FAILURE;
    }
    watch.SetDeadline(Clock::time_point::max());
    reconciler_ptr.store(&reconciler, std::memory_order_release);
    gc_ptr.store(&gc, std::memory_order_release);
    gc_running = gc.Start() == ErrorCode::OK;
    if (!gc_running) {
        LOG(WARNING) << "Failed to start GcCoordinator, epoch=" << *uuid;
    }
    reconcile_running = reconciler.Start() == ErrorCode::OK;
    if (!reconcile_running) {
        LOG(WARNING) << "Failed to start DirectoryReconciler, epoch=" << *uuid;
    }
    if (pool.LeaseValidForAllocation() && !stop_requested.load()) {
        std::cout << "MoonIndex READY address=" << server_id
                  << " epoch=" << *uuid << " metrics_port=" << metrics.Port()
                  << std::endl;
    }
    while (!stop_requested.load() && !watch.Failed()) {
        std::this_thread::sleep_for(Ms(20));
    }
    const Ms grace(FLAGS_terminal_grace_ms);
    const auto stop_by = Clock::now() + grace + Ms(config.server_lease_ttl_ms);
    watch.SetDeadline(stop_by);
    // Fence both schedulers without joining a blocked DFS or peer call.
    reconciler.RequestStop();
    gc.RequestStop();
    reconcile_running = false;
    gc_running = false;
    const auto stop = service.Stop(stop_by, grace);
    reconciler.Stop();
    reconciler_ptr.store(nullptr, std::memory_order_release);
    gc.Stop();
    gc_ptr.store(nullptr, std::memory_order_release);
    metrics.Stop();
    if (stop != ErrorCode::OK || watch.Failed()) {
        LOG(ERROR) << "MoonIndex stopped without clean deregistration, status="
                   << static_cast<int>(stop) << " epoch=" << *uuid;
        return EXIT_FAILURE;
    }
    return EXIT_SUCCESS;
}

int Run(const ServerConfig& config) {
    const auto address = CanonicalListenIp(FLAGS_listen_address);
    if (FLAGS_cluster_id.empty() || FLAGS_dfs_root.empty() ||
        FLAGS_etcd_endpoints.find_first_not_of(" ,\t\r\n") ==
            std::string::npos ||
        FLAGS_startup_timeout_ms == 0) {
        LOG(ERROR) << "Supply --cluster_id, --dfs_root, --etcd_endpoints "
                      "and a positive --startup_timeout_ms";
        return EXIT_FAILURE;
    }
    std::signal(SIGINT, HandleSignal);
    std::signal(SIGTERM, HandleSignal);
    const auto deadline = Clock::now() + Ms(FLAGS_startup_timeout_ms);
    ExitWatch watch(deadline, Ms(config.server_exit_timeout_ms));
    const int result = Serve(config, address, deadline, watch);
    return watch.Failed() ? EXIT_FAILURE : result;
}
#endif

}  // namespace

int main(int argc, char* argv[]) {
    gflags::ParseCommandLineFlags(&argc, &argv, true);
    mooncake::InitGoogleLoggingOnce(argv[0]);

    if (argc != 1) {
        LOG(ERROR) << "Unexpected positional argument: " << argv[1];
        return EXIT_FAILURE;
    }

    if (FLAGS_listen_port < 0 ||
        FLAGS_listen_port > std::numeric_limits<uint16_t>::max()) {
        LOG(ERROR) << "Invalid --listen_port: " << FLAGS_listen_port;
        return EXIT_FAILURE;
    }

    if (FLAGS_metrics_port < 0 ||
        FLAGS_metrics_port > std::numeric_limits<uint16_t>::max() ||
        (FLAGS_enable_metrics && FLAGS_metrics_host.empty())) {
        LOG(ERROR) << "Invalid --metrics_host or --metrics_port";
        return EXIT_FAILURE;
    }

    auto config = BuildConfigFromFlags();

    if (FLAGS_check) {
        // The lightweight check also accepts an unspecified bucket size.
        if (!config.gc_push_threads || !config.gc_push_queue_size ||
            !config.gc_peer_timeout_ms ||
            (config.bucket_capacity != 0 && !config.Validate())) {
            LOG(ERROR) << "Invalid MoonIndex ServerConfig flags";
            return EXIT_FAILURE;
        }
        std::cout << "MoonIndex server initialization check passed\n";
        return EXIT_SUCCESS;
    }

    if (!config.Validate()) {
        LOG(ERROR) << "Invalid MoonIndex ServerConfig; ensure "
                      "--bucket_capacity and pool parameters are valid.";
        return EXIT_FAILURE;
    }

#ifdef MOONINDEX_WITH_ETCD
    try {
        return Run(config);
    } catch (const std::exception& e) {
        LOG(ERROR) << "MoonIndex initialization failed: " << e.what();
        return EXIT_FAILURE;
    }
#else
    LOG(ERROR) << "MoonIndex requires a Linux build with etcd support";
    return EXIT_FAILURE;
#endif
}
