#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include <ylt/coro_rpc/coro_rpc_client.hpp>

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
#include "moonindex/server_event_writer.h"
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
    config.high_watermark_buckets = 0;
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

TEST(MoonIndexObservabilityTest,
     ReclaimAndPolicyEventsRecordNodeEpochRoundAndStages) {
    ScopedTempDir temp;
    ASSERT_FALSE(temp.path().empty());
    const auto events_path = (temp.path() / "reclaim_events.jsonl").string();

    BucketSlabPool slabs;
    LocalBucketTable table(slabs);
    ObjectIndex index(table, 16);
    FakeClock clock;
    auto config = MakeTestConfig();

    ServerEventWriter writer("10.0.0.9:50051", kLocalEpoch, events_path);
    ASSERT_TRUE(writer.Enabled());

    LocalReclaimExecutor reclaim(
        config, kLocalEpoch, table, index,
        {.unlink_bucket_file =
             [](const BucketKey&) { return BucketUnlinkResult::kUnlinked; },
         .on_event =
             [&writer](const ReclaimEvent& ev) {
                 writer.RecordReclaimEvent(ev);
             },
         .now_mono = [&] { return clock.Now(); }});
    ASSERT_EQ(reclaim.Start(), ErrorCode::OK);

    auto b1 = table.RegisterActive(1, kBucketCapacity, 100);
    b1->AddValidBytes(48000);
    ASSERT_TRUE(table.Seal(1, 100, clock.Now(), false));
    clock.Advance(34000ms);

    GcCoordinator::Hooks gc_hooks;
    gc_hooks.try_acquire_leader = [](const std::string&, const ServerEpoch&) {
        return std::optional<uint64_t>(7u);
    };
    gc_hooks.renew_leader = [](uint64_t) { return true; };
    gc_hooks.list_online_members = [](std::vector<GcOnlineMember>& out) {
        out = {{"10.0.0.9:50051", kLocalEpoch, true}};
        return true;
    };
    gc_hooks.on_policy_round = [&writer](const GcPolicyRoundEvent& ev) {
        writer.RecordPolicyRound(ev);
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

    ServerStatusEventSnapshot status_snap;
    status_snap.serving_state = ServingState::READY;
    status_snap.reclaim = reclaim.MetricsSnapshot();
    status_snap.gc = gc.MetricsSnapshot();
    writer.RecordStatusSnapshot(status_snap);

    gc.Stop();
    reclaim.Stop();

    std::ifstream in(events_path);
    std::string all((std::istreambuf_iterator<char>(in)),
                    std::istreambuf_iterator<char>());
    EXPECT_NE(all.find("\"server_id\":\"10.0.0.9:50051\""), std::string::npos);
    EXPECT_NE(all.find("\"epoch\":\"55555555-5555-4555-8555-555555555555\""),
              std::string::npos);
    EXPECT_NE(all.find("\"event\":\"policy_round\""), std::string::npos);
    EXPECT_NE(all.find("\"round_id\":1"), std::string::npos);
    EXPECT_NE(all.find("\"selected_count\":1"), std::string::npos);
    EXPECT_NE(all.find("\"retired_count\":1"), std::string::npos);
    EXPECT_NE(all.find("\"stage\":\"retired\""), std::string::npos);
    EXPECT_NE(all.find("\"stage\":\"arena_cleaned\""), std::string::npos);
    EXPECT_NE(all.find("\"stage\":\"disk_unlinked\""), std::string::npos);
    EXPECT_NE(all.find("\"stage\":\"bucket_removed\""), std::string::npos);
    EXPECT_NE(all.find("\"event\":\"server_status\""), std::string::npos);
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
