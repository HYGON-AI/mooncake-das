#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <mutex>
#include <optional>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include <ylt/coro_rpc/coro_rpc_client.hpp>

#include "moonindex/allocation_lane.h"
#include "moonindex/bucket_arena.h"
#include "moonindex/bucket_file.h"
#include "moonindex/bucket_pool.h"
#include "moonindex/config.h"
#include "moonindex/gc_coordinator.h"
#include "moonindex/local_bucket_table.h"
#include "moonindex/local_reclaim_executor.h"
#include "moonindex/object_index.h"
#include "moonindex/rpc_contract.h"
#include "moonindex/rpc_server.h"
#include "moonindex/metrics_server.h"
#include "moonindex/types.h"
#include "scoped_temp_dir.h"

#ifdef __linux__
#include "dfs_filesystem.h"
#include "moonindex/server_mount.h"
#endif

namespace mooncake::moonindex {
namespace {

using namespace std::chrono_literals;
using Clock = LocalReclaimExecutor::Clock;

constexpr uint64_t kBucketCapacity = 64 * 1024;
constexpr uint64_t kAlignment = 4096;

ServerEpoch MakeEpoch(const char* text) {
    auto parsed = ParseServerEpoch(text);
    EXPECT_TRUE(parsed.has_value());
    return parsed.value_or(ServerEpoch{});
}

const ServerEpoch kLocalEpoch =
    MakeEpoch("55555555-5555-4555-8555-555555555555");

ServerConfig MakeTestConfig() {
    ServerConfig config;
    config.bucket_capacity = kBucketCapacity;
    config.alignment = kAlignment;
    config.write_lanes_per_server = 1;
    config.object_index_shards = 16;
    config.rpc_io_threads = 1;
    config.read_pool_threads = 2;
    config.read_pool_queue_size = 32;
    config.write_lane_queue_size = 32;
    config.write_end_pool_threads = 2;
    config.write_end_queue_size = 32;
    config.invalidate_queue_size = 32;
    config.worker_reclaim_concurrency = 1;
    config.max_cluster_buckets = 0;
    return config;
}

class FakeClock {
   public:
    Clock::time_point Now() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return now_;
    }

    uint64_t NowUnix() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return unix_s_;
    }

    void Advance(std::chrono::milliseconds delta) {
        std::lock_guard<std::mutex> lock(mutex_);
        now_ += delta;
        unix_s_ += static_cast<uint64_t>(delta.count() / 1000);
    }

   private:
    mutable std::mutex mutex_;
    Clock::time_point now_{Clock::time_point(6000s)};
    uint64_t unix_s_{20000};
};

template <typename Pred>
bool WaitUntil(Pred&& pred, std::chrono::milliseconds timeout = 5000ms) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        if (pred()) {
            return true;
        }
        std::this_thread::sleep_for(2ms);
    }
    return pred();
}

template <auto Method, typename Req>
auto CallRpc(uint16_t port, const Req& req) {
    coro_rpc::coro_rpc_client client;
    auto ec = async_simple::coro::syncAwait(
        client.connect("127.0.0.1", std::to_string(port)));
    EXPECT_EQ(ec, coro_rpc::errc::ok);
    return async_simple::coro::syncAwait(client.call<Method>(req));
}

TEST(MoonIndexObservabilityTest, PolicyAndReclaimMetricsSurviveLeaderLoss) {
    BucketSlabPool slabs;
    LocalBucketTable table(slabs);
    ObjectIndex index(table, 16);
    FakeClock clock;
    auto config = MakeTestConfig();

    std::mutex lock;
    std::vector<ReclaimEvent> stages;
    LocalReclaimExecutor reclaim(
        config, kLocalEpoch, table, index,
        {.unlink_bucket_file =
             [](const BucketKey&) { return BucketUnlinkResult::kUnlinked; },
         .on_event =
             [&](const ReclaimEvent& ev) {
                 std::lock_guard guard(lock);
                 stages.push_back(ev);
             },
         .now_mono = [&] { return clock.Now(); }});
    ASSERT_EQ(reclaim.Start(), ErrorCode::OK);

    auto b1 = table.RegisterActive(1, kBucketCapacity, 100);
    b1->AddValidBytes(48000);
    ASSERT_TRUE(table.Seal(1, 100, clock.Now(), false));
    clock.Advance(34000ms);

    GcCoordinator::Hooks gc_hooks;
    gc_hooks.try_acquire_leader = [](const std::string&, const ServerEpoch&) {
        return GcLeaderLease{7, 15s};
    };
    gc_hooks.renew_leader = [](uint64_t t) { return GcLeaderLease{t, 15s}; };
    gc_hooks.list_online_members = [](std::vector<GcOnlineMember>& out) {
        out = {{"10.0.0.9:50051", kLocalEpoch, true}};
        return true;
    };
    gc_hooks.now_unix_s = [&] { return clock.NowUnix(); };
    gc_hooks.now_mono = [&] { return clock.Now(); };

    GcCoordinator gc(config, "10.0.0.9:50051", kLocalEpoch, table, reclaim,
                     std::move(gc_hooks));
    ASSERT_TRUE(gc.TickElectionOnce());
    ASSERT_TRUE(gc.ReportSummaryOnce());
    ASSERT_TRUE(gc.RunLeaderDecisionOnce());

    ASSERT_TRUE(WaitUntil([&] {
        return reclaim.MetricsSnapshot().arena_cleaned_total == 1u;
    }));
    clock.Advance(30000ms);
    reclaim.NotifyClockChanged();
    ASSERT_TRUE(WaitUntil([&] { return table.Find(1) == nullptr; }));

    gc.Stop();
    reclaim.Stop();
    ASSERT_EQ(stages.size(), 4u);
    for (const auto& event : stages) {
        EXPECT_EQ(event.round.leader_term, 7u);
        EXPECT_EQ(event.round.round_id, 1u);
        EXPECT_EQ(event.round.report_seq, 1u);
    }

    ServerMetricsSnapshot snap{.epoch = kLocalEpoch};
    snap.reclaim = reclaim.MetricsSnapshot();
    snap.gc = gc.MetricsSnapshot();
    snap.directories.online_missing_retired_total = 123;
    const auto text = RenderMetrics(snap);
    EXPECT_NE(text.find("moonindex_gc_is_leader 0\n"), std::string::npos);
    EXPECT_NE(text.find("moonindex_gc_buckets_selected_total 1\n"),
              std::string::npos);
    EXPECT_NE(text.find("moonindex_reclaim_arena_cleaned_total 1\n"),
              std::string::npos);
    EXPECT_NE(text.find("moonindex_reclaim_disk_unlinked_total 1\n"),
              std::string::npos);
    EXPECT_NE(text.find("moonindex_online_missing_retired_total 123\n"),
              std::string::npos);
    EXPECT_EQ(text.find("bucket_id="), std::string::npos);
    EXPECT_EQ(text.find("round_id="), std::string::npos);
}

TEST(MoonIndexObservabilityTest, SummaryOmitsRpcAndGatesLeaderMetrics) {
    ServerMetricsSnapshot snap{.epoch = kLocalEpoch};
    snap.memory.effective_bytes = 170;
    snap.memory.budget_bytes = 200;
    snap.gc.is_leader = true;
    snap.gc.current_term = 9;
    snap.gc.coverage = {3, 1, 1};
    auto text = RenderMetrics(snap);
    EXPECT_NE(text.find("moonindex_local_mem_usage_ratio 0.85\n"),
              std::string::npos);
    EXPECT_EQ(text.find("moonindex_gc_high_watermark"), std::string::npos);
    EXPECT_NE(text.find("moonindex_gc_valid_reports 1\n"), std::string::npos);
    EXPECT_EQ(text.find("gc_decision_age_seconds"), std::string::npos);
    snap.gc.high_watermark = 0;
    snap.gc.decision_age_ms = 91250;
    snap.gc.decision_interval_ms = 30000;
    snap.gc.report_failure_streak = 3;
    snap.gc.summary_negative_age_total = 1;
    snap.gc.summary_age_overflow_total = 2;
    text = RenderMetrics(snap);
    EXPECT_NE(text.find("moonindex_gc_decision_age_seconds 91.25\n"),
              std::string::npos);
    EXPECT_NE(text.find("moonindex_gc_decision_interval_seconds 30\n"),
              std::string::npos);
    EXPECT_NE(text.find("moonindex_gc_report_failure_streak 3\n"),
              std::string::npos);
    EXPECT_NE(text.find("moonindex_gc_summary_negative_age_total 1\n"),
              std::string::npos);
    EXPECT_NE(text.find("moonindex_gc_summary_age_overflow_total 2\n"),
              std::string::npos);
    EXPECT_EQ(text.find("moonindex_gc_shortfall"), std::string::npos);
    snap.gc.decision.emplace();
    snap.gc.decision->policy.shortfall = 17;
    text = RenderMetrics(snap);
    EXPECT_NE(text.find("moonindex_gc_high_watermark_buckets 0\n"),
              std::string::npos);
    EXPECT_NE(text.find("moonindex_gc_shortfall_buckets 17\n"),
              std::string::npos);
    EXPECT_EQ(text.find("moonindex_rpc_"), std::string::npos);
    snap.gc.is_leader = false;
    EXPECT_EQ(RenderMetrics(snap).find("gc_decision_age_seconds"),
              std::string::npos);
    EXPECT_EQ(RenderMetrics(snap).find("moonindex_gc_shortfall"),
              std::string::npos);
}

TEST(MoonIndexObservabilityTest, CapacityMetricsUseTheRightSnapshot) {
    ServerMetricsSnapshot snap{.epoch = kLocalEpoch};
    snap.directories.offline_uncleaned_buckets = 23;
    snap.gc.is_leader = true;
    auto text = RenderMetrics(snap);
    EXPECT_NE(text.find("moonindex_offline_uncleaned_buckets 23\n"),
              std::string::npos);
    EXPECT_EQ(text.find("gc_max_cluster_buckets"), std::string::npos);
    EXPECT_EQ(text.find("gc_round_eviction_buckets"), std::string::npos);
    snap.gc.high_watermark = 0;
    text = RenderMetrics(snap);
    EXPECT_NE(text.find("moonindex_gc_max_cluster_buckets 0\n"),
              std::string::npos);
    EXPECT_NE(text.find("moonindex_gc_round_eviction_buckets 0\n"),
              std::string::npos);
    EXPECT_EQ(text.find("gc_retiring_buckets"), std::string::npos);
    EXPECT_EQ(text.find("gc_cleaning_buckets"), std::string::npos);

    snap.gc.max_cluster_buckets = 1000;
    snap.gc.high_watermark = 850;
    snap.gc.round_eviction_buckets = 100;
    auto& decision = snap.gc.decision.emplace();
    decision.policy.retiring_count = 8;
    decision.policy.cleaning_count = 3;
    BucketSlabPool slabs;
    LocalBucketTable table(slabs);
    ObjectIndex index(table, 16);
    RpcMetrics rpc;
    const MetricsDetail detail{rpc.Snapshot({}), index, table, slabs};
    for (const auto& output :
         {RenderMetrics(snap), RenderMetrics(snap, &detail)}) {
        for (auto line : {"moonindex_offline_uncleaned_buckets 23\n",
                          "moonindex_gc_max_cluster_buckets 1000\n",
                          "moonindex_gc_round_eviction_buckets 100\n",
                          "moonindex_gc_retiring_buckets 8\n",
                          "moonindex_gc_cleaning_buckets 3\n"}) {
            EXPECT_NE(output.find(line), std::string::npos) << line;
        }
    }
    snap.gc.is_leader = false;
    text = RenderMetrics(snap);
    for (auto name : {"offline_uncleaned_buckets", "gc_max_cluster_buckets",
                      "gc_round_eviction_buckets", "gc_retiring_buckets",
                      "gc_cleaning_buckets"}) {
        EXPECT_EQ(text.find(name), std::string::npos) << name;
    }
}

TEST(MoonIndexObservabilityTest, OverviewTracksAllocationThroughRemoval) {
    auto cfg = MakeTestConfig();
    BucketSlabPool slabs;
    LocalBucketTable table(slabs);
    IndexMetrics activity;
    ObjectIndex index(table, 16, &activity);
    AllocationLane lane(cfg, kLocalEpoch, table, index,
                        {.acquire_bucket = [](auto, BucketKey& key) {
                            key = {kLocalEpoch, 1};
                            return ErrorCode::OK;
                        }});
    const auto observe = [&] {
        return ReadStorageOverview(index, table, 2, cfg.bucket_capacity);
    };
    const auto start = lane.BatchPutStart({"c", {{"a", 3}, {"b", 4100}}, 0});
    ASSERT_EQ(start.allocated_items.size(), 2u);
    const auto pending = observe();
    EXPECT_EQ(pending.entries, 2u);
    EXPECT_EQ(pending.used_bytes, 12288u);
    EXPECT_EQ(pending.payload_bytes, 0u);

    BatchPutEndRequest end;
    end.client_id = "c";
    end.items = {{"a", kLocalEpoch, 1, 0, PutAction::END, std::nullopt},
                 {"b", kLocalEpoch, 1, 4096, PutAction::REVOKE, std::nullopt}};
    const auto reply = HandleBatchPutEnd(cfg, kLocalEpoch, index, end);
    ASSERT_EQ(reply.key_status, (std::vector{ErrorCode::OK, ErrorCode::OK}));
    HandleBatchPutEnd(cfg, kLocalEpoch, index, end);
    ServerMetricsSnapshot snap{.epoch = kLocalEpoch, .storage = observe()};
    EXPECT_EQ(snap.storage.reserved_bytes, 3 * kBucketCapacity);
    EXPECT_EQ(snap.storage.payload_bytes, 3u);
    EXPECT_EQ(snap.storage.used_bytes, 12288u);
    EXPECT_EQ(snap.storage.entries, 1u);
    snap.gc.is_leader = true;
    snap.gc.high_watermark = 85;
    snap.gc.max_cluster_buckets = 100;
    const MetricsDetail detail{{}, index, table, slabs};
    for (const auto& text :
         {RenderMetrics(snap), RenderMetrics(snap, &detail)}) {
        constexpr const char* lines[] = {
            "moonindex_index_entries 1\n",
            "moonindex_registered_buckets 1\n",
            "moonindex_precreated_pool_buckets 2\n",
            "moonindex_dfs_used_bytes 12288\n",
            "moonindex_dfs_payload_bytes 3\n",
            "moonindex_dfs_reserved_bytes 196608\n",
            "moonindex_gc_cluster_capacity_bytes 6553600\n",
        };
        for (auto line : lines) {
            const auto pos = text.find(line);
            ASSERT_NE(pos, std::string::npos) << line;
            EXPECT_EQ(text.find(line, pos + 1), std::string::npos);
        }
    }
    const auto log = FormatServerOverview(snap.storage, {}, true, false);
    EXPECT_NE(log.find("index_entries=1 "), std::string::npos);
    EXPECT_NE(log.find("dfs_used_bytes=12288 "), std::string::npos);
    snap.gc.is_leader = false;
    EXPECT_EQ(RenderMetrics(snap).find("gc_cluster_capacity_bytes"),
              std::string::npos);

    FakeClock clock;
    LocalReclaimExecutor reclaim(
        cfg, kLocalEpoch, table, index,
        {.unlink_bucket_file =
             [](const BucketKey&) { return BucketUnlinkResult::kUnlinked; },
         .now_mono = [&] { return clock.Now(); }});
    ASSERT_EQ(reclaim.Start(), ErrorCode::OK);
    ASSERT_TRUE(lane.SealActiveBucket());
    RetireRequest retire;
    retire.check_submission_protection = false;
    ASSERT_EQ(table.TryRetire(1, retire), RetireResult::kRetired);
    ASSERT_TRUE(reclaim.SubmitAlreadyRetired(
        1, clock.Now(), ReclaimTrigger::kGlobalPolicy, {}, false));
    ASSERT_TRUE(WaitUntil(
        [&] { return reclaim.MetricsSnapshot().arena_cleaned_total == 1; }));
    EXPECT_EQ(observe().entries, 0u);
    EXPECT_EQ(observe().used_bytes, 12288u);
    clock.Advance(30000ms);
    reclaim.NotifyClockChanged();
    ASSERT_TRUE(WaitUntil([&] { return !table.Find(1); }));
    reclaim.Stop();
    EXPECT_EQ(observe().used_bytes, 0u);
    EXPECT_EQ(observe().payload_bytes, 0u);
    EXPECT_EQ(observe().reserved_bytes, 2 * kBucketCapacity);
}

TEST(MoonIndexObservabilityTest, InconsistentStorageSamplesAreOmitted) {
    BucketSlabPool slabs;
    LocalBucketTable table(slabs);
    IndexMetrics m;
    ObjectIndex index(table, 16, &m);
    m.released_bytes = 4096;
    const auto s = ReadStorageOverview(index, table, 2, UINT64_MAX);
    EXPECT_FALSE(s.reserved_bytes);
    EXPECT_FALSE(s.used_bytes);
    EXPECT_FALSE(s.payload_bytes);
    EXPECT_EQ(RenderMetrics({.storage = s}).find("moonindex_dfs_used_bytes"),
              std::string::npos);
    m.allocated_prefix_bytes = 8192;
    m.published_bytes = 4097;
    EXPECT_FALSE(ReadStorageOverview(index, table, 1, 8192).payload_bytes);
}

TEST(MoonIndexObservabilityTest, KeyResultsOnlyAppearInFullScrapes) {
    BucketSlabPool slabs;
    LocalBucketTable table(slabs);
    IndexMetrics activity;
    activity.get_keys[IndexMetrics::Hit] = 3;
    activity.revoked = 1;
    activity.batch_gap_bytes = 4096;
    activity.revoked_bytes = 8192;
    activity.expired_overwrite_bytes = 12288;
    ObjectIndex index(table, 16, &activity);
    const MetricsDetail detail{{}, index, table, slabs};
    const auto text = RenderMetrics({}, &detail);
    EXPECT_NE(text.find("moonindex_read_keys_total{"
                        "method=\"BatchGetReplicaList\",outcome=\"hit\"} 3\n"),
              std::string::npos);
    EXPECT_NE(text.find("moonindex_write_keys_total{method="
                        "\"BatchPutRevokeV2\",outcome=\"revoked\"} 1\n"),
              std::string::npos);
    EXPECT_NE(text.find("moonindex_batch_alignment_gap_bytes_total 4096\n"),
              std::string::npos);
    const std::string hole = "moonindex_write_hole_bytes_total{reason=\"";
    EXPECT_NE(text.find(hole + "revoke\"} 8192\n"), std::string::npos);
    EXPECT_NE(text.find(hole + "expired_overwrite\"} 12288\n"),
              std::string::npos);
    EXPECT_EQ(RenderMetrics({}).find(hole), std::string::npos);
    EXPECT_EQ(RenderMetrics({}).find("moonindex_read_keys_total"),
              std::string::npos);
}

TEST(MoonIndexObservabilityTest, PrometheusBucketsAreCumulative) {
    BucketSlabPool slabs;
    LocalBucketTable table(slabs);
    ObjectIndex index(table, 16);
    RpcMetrics rpc;
    rpc.RecordCompleted(RpcMethod::kPing, 1, 5, 6);
    rpc.RecordCompleted(RpcMethod::kPing, 20, 7, 27);
    rpc.RecordCompleted(RpcMethod::kPing, 20, 7, 100000000, false);
    const MetricsDetail detail{rpc.Snapshot({}), index, table, slabs};
    const auto text = RenderMetrics({.epoch = kLocalEpoch}, &detail);
    EXPECT_NE(text.find("moonindex_rpc_succeeded_total{method=\"Ping\"} 2\n"),
              std::string::npos);
    EXPECT_NE(text.find("moonindex_rpc_failed_total{method=\"Ping\"} 1\n"),
              std::string::npos);
    const std::string header =
        "moonindex_rpc_latency_microseconds_bucket{method=\"Ping\","
        "stage=\"total\",le=\"";
    EXPECT_NE(text.find(header + "16\"} 1\n"), std::string::npos);
    EXPECT_NE(text.find(header + "32\"} 2\n"), std::string::npos);
    EXPECT_NE(text.find(header + "+Inf\"} 3\n"), std::string::npos);
    EXPECT_EQ(text.find("method=\"BatchPutEnd\""), std::string::npos);
    EXPECT_NE(text.find("method=\"BatchPutEndV2\""), std::string::npos);
    EXPECT_NE(text.find("method=\"BatchPutRevokeV2\""), std::string::npos);
}

TEST(MoonIndexObservabilityTest, V2EndAndRevokeMetricsRemainSeparate) {
    RpcServiceHandlers handlers;
    handlers.batch_put_end = [](const RpcCallContext&,
                                const BatchPutEndRequest& req) {
        return BatchPutEndResponse{
            ErrorCode::OK,
            std::vector<ErrorCode>(req.items.size(), ErrorCode::OK)};
    };
    RpcServer server(MakeTestConfig(), kLocalEpoch, {"127.0.0.1", 0},
                     std::move(handlers));
    ASSERT_EQ(server.Start(/*mark_ready=*/true), ErrorCode::OK);
    const uint16_t port = server.port();

    ASSERT_EQ(
        CallRpc<&MoonIndexRpcContract::BatchPutEndV2>(
            port, BatchPutEndV2Request{"c1", kLocalEpoch, {{"k1", 1, 0, 0}}})
            ->status,
        ErrorCode::OK);
    ASSERT_EQ(
        CallRpc<&MoonIndexRpcContract::BatchPutEndV2>(
            port, BatchPutEndV2Request{"c1", kLocalEpoch, {{"k2", 1, 4096, 0}}})
            ->status,
        ErrorCode::OK);
    ASSERT_EQ(
        CallRpc<&MoonIndexRpcContract::BatchPutRevokeV2>(
            port, BatchPutRevokeV2Request{"c1", kLocalEpoch, {{"k3", 1, 8192}}})
            ->status,
        ErrorCode::OK);

    const auto snap = server.MetricsSnapshot();
    EXPECT_EQ(snap.Method(RpcMethod::kBatchPutEndV2).completed_total, 2u);
    EXPECT_EQ(snap.Method(RpcMethod::kBatchPutRevokeV2).completed_total, 1u);
    EXPECT_EQ(snap.Method(RpcMethod::kBatchPutEnd).completed_total, 3u);
    server.Stop();
}

#ifdef __linux__
namespace fs = std::filesystem;

constexpr auto kAllowedEnv = "MOONCAKE_DFS_ALLOWED_FS_TYPES";
constexpr auto kCluster = "test-w6";
constexpr auto kMarkerFile = ".mooncake_dfs_root_identity";
constexpr auto kMarkerBody = "mooncake-dfs-root-identity-v1\ntest-w6\n11-22\n";

TEST(MoonIndexObservabilityPosixTest,
     NameCollisionStopsDeliveryAndPreservesSentinelFile) {
    ScopedTempDir temp;
    ASSERT_FALSE(temp.path().empty());
    const fs::path root = temp.path() / "buckets";
    ASSERT_TRUE(fs::create_directory(root));
    std::optional<std::string> prev_allowed;
    if (auto* env = std::getenv(kAllowedEnv)) {
        prev_allowed = env;
    }
    const auto fs_type = ReadDfsFilesystemType(root.string());
    ASSERT_FALSE(fs_type.empty());
    ASSERT_EQ(::setenv(kAllowedEnv, fs_type.c_str(), 1), 0);
    struct EnvRestore {
        std::optional<std::string> prev;
        ~EnvRestore() {
            if (prev) {
                ::setenv(kAllowedEnv, prev->c_str(), 1);
            } else {
                ::unsetenv(kAllowedEnv);
            }
        }
    } restore{prev_allowed};

    std::ofstream(root / kMarkerFile) << kMarkerBody;
    ServerMount mount(root.string(), kCluster);
    ASSERT_TRUE(mount.Start());

    // Pre-create a sentinel file colliding with bucket_000001.data.
    const auto epoch_dir = root / EpochDirName(kLocalEpoch).value();
    ASSERT_TRUE(fs::create_directory(epoch_dir));
    const auto sentinel = epoch_dir / BucketFileName(1).value();
    const std::string sentinel_content = "SENTINEL_DO_NOT_OVERWRITE_12345";
    {
        std::ofstream out(sentinel, std::ios::binary);
        out << sentinel_content;
    }

    auto config = MakeTestConfig();
    std::atomic<bool> collision_seen{false};
    RpcServiceHandlers handlers;
    handlers.batch_put_start = [](const RpcCallContext&,
                                  const BatchPutStartRequest&) {
        return BatchPutStartResponse{ErrorCode::OK, kAlignment, {}, {}};
    };
    RpcRuntimeHooks rpc_hooks;
    rpc_hooks.lease_valid = [&] { return !collision_seen.load(); };
    RpcServer rpc(config, kLocalEpoch, {"127.0.0.1", 0}, std::move(handlers),
                  std::move(rpc_hooks));
    ASSERT_EQ(rpc.Start(/*mark_ready=*/true), ErrorCode::OK);

    PosixBucketFiles files(root.string());
    BucketPool pool(
        config, kLocalEpoch, files,
        {.lease_valid = [] { return true; },
         .mount_healthy = [&] { return mount.Healthy(); },
         .on_fatal =
             [&](BucketPool::FatalError err) {
                 if (err == BucketPool::FatalError::NameCollision) {
                     collision_seen.store(true);
                     rpc.SetServingState(ServingState::STOPPED);
                 }
             }});
    ASSERT_EQ(pool.Start(), ErrorCode::OK);

    ASSERT_TRUE(WaitUntil([&] { return collision_seen.load(); }));
    EXPECT_TRUE(pool.Failed());
    EXPECT_FALSE(pool.LeaseValidForAllocation());

    // Delivery is stopped immediately after collision.
    auto start_r = CallRpc<&MoonIndexRpcContract::BatchPutStart>(
        rpc.port(), BatchPutStartRequest{"c1", {{"k1", 64}}, 5000});
    ASSERT_TRUE(start_r.has_value());
    EXPECT_EQ(start_r->status, ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);

    // Sentinel file is 100% preserved byte-for-byte.
    ASSERT_TRUE(fs::exists(sentinel));
    std::ifstream in(sentinel, std::ios::binary);
    const std::string actual((std::istreambuf_iterator<char>(in)),
                             std::istreambuf_iterator<char>());
    EXPECT_EQ(actual, sentinel_content);

    rpc.Stop();
    pool.Stop();
    mount.Stop();
}
#endif

}  // namespace
}  // namespace mooncake::moonindex
