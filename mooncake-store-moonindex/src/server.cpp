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
#include "moonindex/server_event_writer.h"
#include "moonindex/server_lifecycle.h"
#include "moonindex/server_mount.h"
#include "rpc_metrics_writer.h"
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
DEFINE_uint32(rpc_io_threads, 4, "Number of coro_rpc IO threads");
DEFINE_string(rpc_metrics_file, "",
              "New JSONL file for RPC snapshots (empty disables export)");
DEFINE_uint32(rpc_metrics_interval_ms, 1000, "RPC snapshot interval (ms)");
DEFINE_string(reclaim_events_file, "",
              "JSONL file for reclaim and GC round events (empty disables)");
DEFINE_uint32(read_pool_threads, 32, "Number of read worker pool threads");
DEFINE_uint32(read_pool_queue_size, 2048, "Read worker pool queue capacity");
DEFINE_uint32(write_lanes, 8, "Number of write allocation lanes per server");
DEFINE_uint32(object_index_shards,
              mooncake::moonindex::kDefaultObjectIndexShards,
              "Number of ObjectIndex shards (power of two in [1, 131072])");
DEFINE_uint32(write_lane_queue_size, 2048,
              "Shared BatchPutStart write queue capacity");
DEFINE_uint32(write_end_pool_threads, 4, "Number of BatchPutEnd pool threads");
DEFINE_uint32(write_end_queue_size, 2048, "BatchPutEnd pool queue capacity");
DEFINE_uint32(invalidate_queue_size, 512,
              "Missing-bucket verification queue capacity");
DEFINE_uint32(control_queue_size, 256, "GC control queue capacity");
DEFINE_uint32(max_read_batch_keys, 0,
              "Deprecated and ignored. Read batches have no key count cap.");
DEFINE_uint32(group_size, mooncake::moonindex::kDefaultHeatGroupSize,
              "Ordinary candidates represented by one GC sample");
DEFINE_uint32(max_snapshot_age_ms, 15000, "Maximum GC snapshot age (ms)");
DEFINE_uint64(high_watermark_buckets, 0, "Optional GC quota in buckets");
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
    config.write_lane_queue_size = FLAGS_write_lane_queue_size;
    config.write_end_pool_threads = FLAGS_write_end_pool_threads;
    config.write_end_queue_size = FLAGS_write_end_queue_size;
    config.invalidate_queue_size = FLAGS_invalidate_queue_size;
    config.control_queue_size = FLAGS_control_queue_size;
    config.group_size = FLAGS_group_size;
    config.max_snapshot_age_ms = FLAGS_max_snapshot_age_ms;
    config.summary_report_interval_ms = FLAGS_summary_report_interval_ms;
    config.eviction_check_interval_ms = FLAGS_eviction_check_interval_ms;
    if (!gflags::GetCommandLineFlagInfoOrDie("high_watermark_buckets")
             .is_default) {
        config.high_watermark_buckets = FLAGS_high_watermark_buckets;
    }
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
                      FLAGS_rpc_metrics_file.empty() ? nullptr : &activity);
    std::vector<std::unique_ptr<AllocationLane>> owners;
    std::vector<AllocationLane*> lanes;
    for (uint32_t i = 0; i < config.write_lanes_per_server; ++i) {
        owners.push_back(std::make_unique<AllocationLane>(pool, table, index));
        lanes.push_back(owners.back().get());
    }
    std::atomic<ServerEventWriter*> event_writer_ptr{nullptr};
    LocalReclaimExecutor reclaim(
        config, epoch, table, index,
        {.lease_valid = [&] { return pool.LeaseValidForAllocation(); },
         .unlink_bucket_file =
             [&](const BucketKey& key) {
                 return mount.UnlinkBucketFile(key);
             },
         .on_bucket_retired =
             [&lanes](uint32_t bucket_id) {
                 for (auto* lane : lanes) {
                     lane->DropRetiredActiveBucket(bucket_id);
                 }
             },
         .on_event =
             [&event_writer_ptr](const ReclaimEvent& ev) {
                 if (auto* w = event_writer_ptr.load(
                         std::memory_order_acquire)) {
                     w->RecordReclaimEvent(ev);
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
    MissingBucketVerifier verifier(
        config, epoch, table,
        {.lease_valid = [&] { return pool.LeaseValidForAllocation(); },
         .probe_bucket_file =
             [&](const BucketKey& key) {
                 return mount.ProbeBucketFile(key);
             },
         .on_bucket_retired =
             [&reclaim](uint32_t bucket_id,
                        LocalReclaimExecutor::Clock::time_point retired_at) {
                 reclaim.SubmitAlreadyRetired(
                     bucket_id, retired_at, ReclaimTrigger::kMissingBucket,
                     /*round_id=*/0, /*skip_disk_unlink=*/true);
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
                   [&] { return memory_guard.HardMemoryRejected(); }});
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

    const auto start = service.Start(deadline);
    if (start != ErrorCode::OK) {
        LOG(ERROR) << "MoonIndex startup failed, status="
                   << static_cast<int>(start) << " epoch=" << *uuid;
        return EXIT_FAILURE;
    }
    watch.SetDeadline(Clock::time_point::max());
    const auto host = address.find(':') == std::string::npos
                          ? address
                          : "[" + address + "]";
    const std::string server_id = host + ":" + std::to_string(rpc.port());
    ServerEventWriter event_writer(server_id, epoch, FLAGS_reclaim_events_file);
    event_writer_ptr.store(&event_writer, std::memory_order_release);
    std::atomic<DirectoryReconciler*> reconciler_ptr{nullptr};
    GcCoordinator::Hooks gc_hooks;
    gc_hooks.lease_valid = [&] { return pool.LeaseValidForAllocation(); };
    gc_hooks.serving_ready = [&] {
        return rpc.GetServingState() == ServingState::READY;
    };
    gc_hooks.unregistered_precreated_count = [&] { return pool.ReadyCount(); };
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
    gc_hooks.on_policy_round = [&event_writer](const GcPolicyRoundEvent& ev) {
        event_writer.RecordPolicyRound(ev);
    };
    gc_backend.BindCoordinatorHooks(gc_hooks);
    GcCoordinator gc(config, server_id, epoch, table, reclaim,
                     std::move(gc_hooks));
    DirectoryReconciler::Hooks rec_hooks;
    rec_hooks.is_leader = [&gc] { return gc.IsLeader(); };
    rec_hooks.leader_term = [&gc] { return gc.LeaderTerm(); };
    rec_hooks.verify_mount_and_root = [&mount] { return mount.VerifyNow(); };
    rec_hooks.scan_top_level_epochs = [&mount](std::vector<ServerEpoch>& out) {
        return mount.ScanTopLevelEpochs(out);
    };
    rec_hooks.scan_epoch_bucket_files = [&mount](const ServerEpoch& ep,
                                                 std::vector<uint32_t>& out) {
        return mount.ScanEpochBucketFiles(ep, out);
    };
    rec_hooks.probe_bucket_file = [&mount](const BucketKey& key) {
        return mount.ProbeBucketFile(key);
    };
    rec_hooks.unlink_bucket_file = [&mount](const BucketKey& key) {
        return mount.UnlinkBucketFile(key);
    };
    rec_hooks.remove_offline_epoch_dir = [&mount](const ServerEpoch& ep) {
        return mount.RemoveOfflineEpochDir(ep);
    };
    rec_hooks.list_online_epochs = [&gc_backend](std::set<ServerEpoch>& out) {
        return gc_backend.ListOnlineEpochs(out);
    };
    rec_hooks.check_epoch_exists = [&gc_backend](const ServerEpoch& ep,
                                                 bool& exists) {
        return gc_backend.CheckEpochExists(ep, exists);
    };
    rec_hooks.fetch_online_inventories =
        [epoch, &table, &pool](std::vector<OnlineOwnerBucketInventory>& out) {
            out.clear();
            OnlineOwnerBucketInventory self_inv;
            self_inv.server_epoch = epoch;
            for (uint32_t id : pool.PrecreatedBucketIds()) {
                self_inv.precreated.insert(id);
            }
            for (const auto& b : table.SnapshotAll()) {
                switch (b.state) {
                    case LocalBucketState::ACTIVE:
                    case LocalBucketState::SEALED:
                        self_inv.active_or_sealed.insert(b.bucket_id);
                        break;
                    case LocalBucketState::PRECREATED:
                        self_inv.precreated.insert(b.bucket_id);
                        break;
                    case LocalBucketState::RETIRING:
                    case LocalBucketState::CLEANING:
                        self_inv.reclaiming.insert(b.bucket_id);
                        break;
                }
            }
            out.push_back(std::move(self_inv));
            return true;
        };
    rec_hooks.retire_missing_bucket = [epoch, &reclaim](const ServerEpoch& ep,
                                                        uint32_t bucket_id) {
        if (ep != epoch) {
            return false;
        }
        RetireRequest req;
        req.allow_active = true;
        req.check_submission_protection = false;
        return reclaim.RetireAndReclaim(bucket_id, req,
                                        ReclaimTrigger::kOnlineReconcile, 0,
                                        /*skip_disk_unlink=*/true) ==
               RetireResult::kRetired;
    };
    DirectoryReconciler reconciler(config, epoch, std::move(rec_hooks));
    reconciler_ptr.store(&reconciler, std::memory_order_release);
    gc_ptr.store(&gc, std::memory_order_release);
    if (gc.Start() != ErrorCode::OK) {
        LOG(WARNING) << "Failed to start GcCoordinator, epoch=" << *uuid;
    }
    if (reconciler.Start() != ErrorCode::OK) {
        LOG(WARNING) << "Failed to start DirectoryReconciler, epoch=" << *uuid;
    }
    // Joins after service.Stop(), while the drained dispatcher is alive.
    const RpcMetricsWriter::Sources sources{index, table, slabs};
    RpcMetricsWriter metrics(rpc, sources, FLAGS_rpc_metrics_file,
                             Ms(FLAGS_rpc_metrics_interval_ms));
    if (pool.LeaseValidForAllocation() && !stop_requested.load()) {
        std::cout << "MoonIndex READY address=" << server_id
                  << " epoch=" << *uuid << std::endl;
    }
    while (!stop_requested.load() && !watch.Failed()) {
        std::this_thread::sleep_for(Ms(20));
    }
    reconciler.Stop();
    reconciler_ptr.store(nullptr, std::memory_order_release);
    gc.Stop();
    gc_ptr.store(nullptr, std::memory_order_release);
    event_writer.RecordStatusSnapshot(ServerStatusEventSnapshot{
        .serving_state = rpc.GetServingState(),
        .memory = memory_guard.Snapshot(),
        .reclaim = reclaim.MetricsSnapshot(),
        .gc = gc.MetricsSnapshot(),
        .missing_verifier = verifier.MetricsSnapshot(),
        .reconciler = reconciler.MetricsSnapshot(),
    });
    event_writer_ptr.store(nullptr, std::memory_order_release);
    const Ms grace(FLAGS_terminal_grace_ms);
    const auto stop_by = Clock::now() + grace + Ms(config.server_lease_ttl_ms);
    watch.SetDeadline(stop_by);
    const auto stop = service.Stop(stop_by, grace);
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

    if (!FLAGS_rpc_metrics_interval_ms) {
        LOG(ERROR) << "--rpc_metrics_interval_ms must be positive";
        return EXIT_FAILURE;
    }

    auto config = BuildConfigFromFlags();

    if (FLAGS_check) {
        if (config.bucket_capacity != 0 && !config.Validate()) {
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
