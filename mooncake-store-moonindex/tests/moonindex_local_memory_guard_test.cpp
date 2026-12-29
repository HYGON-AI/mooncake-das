#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <future>
#include <mutex>
#include <string>
#include <vector>

#include <ylt/coro_rpc/coro_rpc_client.hpp>

#include "moonindex/bucket_arena.h"
#include "moonindex/config.h"
#include "moonindex/local_bucket_table.h"
#include "moonindex/local_memory_guard.h"
#include "moonindex/local_reclaim_executor.h"
#include "moonindex/object_index.h"
#include "moonindex/rpc_contract.h"
#include "moonindex/rpc_server.h"
#include "moonindex/types.h"

namespace mooncake::moonindex {
namespace {

using namespace std::chrono_literals;
using Clock = LocalMemoryGuard::Clock;

constexpr uint64_t kBucketCapacity = 64 * 1024;
constexpr uint64_t kAlignment = 4096;
constexpr uint64_t kBudgetBytes = 1000;

ServerEpoch MakeEpoch(const char* text) {
    auto parsed = ParseServerEpoch(text);
    EXPECT_TRUE(parsed.has_value());
    return parsed.value_or(ServerEpoch{});
}

const ServerEpoch kLocalEpoch =
    MakeEpoch("44444444-4444-4444-8444-444444444444");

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
    config.memory_budget_bytes = kBudgetBytes;
    config.local_mem_low_watermark_pct = 75;
    config.local_mem_evict_watermark_pct = 85;
    config.local_mem_hard_reject_watermark_pct = 95;
    config.local_mem_self_evict_batch_size = 2;
    config.low_utilization_threshold_pct = 5;
    config.low_utilization_evict_batch_size = 2;
    config.worker_reclaim_concurrency = 1;
    return config;
}

class FakeClock {
   public:
    Clock::time_point Now() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return now_;
    }

    void Advance(std::chrono::milliseconds delta) {
        std::lock_guard<std::mutex> lock(mutex_);
        now_ += delta;
    }

   private:
    mutable std::mutex mutex_;
    Clock::time_point now_{Clock::time_point(2000s)};
};

template <auto Method, typename Req>
auto CallRpc(uint16_t port, const Req& req) {
    coro_rpc::coro_rpc_client client;
    auto ec = async_simple::coro::syncAwait(
        client.connect("127.0.0.1", std::to_string(port)));
    EXPECT_EQ(ec, coro_rpc::errc::ok);
    return async_simple::coro::syncAwait(client.call<Method>(req));
}

TEST(LocalMemoryGuardTest, LiveIntervalShortensOutstandingWait) {
    BucketSlabPool slabs;
    LocalBucketTable table(slabs);
    ObjectIndex index(table, 16);
    auto config = MakeTestConfig();
    config.local_mem_check_interval_ms = 1800000;
    config.runtime = std::make_shared<RuntimeConfig>(config);
    LocalReclaimExecutor reclaim(config, kLocalEpoch, table, index, {});
    std::promise<void> first, second;
    int round = 0;
    LocalMemoryGuard guard(config, slabs, table, index, reclaim,
                           {.read_rss_bytes =
                                [&] {
                                    if (++round == 1) first.set_value();
                                    if (round == 2) second.set_value();
                                    return 0;
                                },
                            .read_logical_bytes = [] { return 0; }});
    ASSERT_EQ(guard.Start(), ErrorCode::OK);
    ASSERT_EQ(first.get_future().wait_for(3s), std::future_status::ready);
    auto next = config.Current();
    next.local_mem_check_interval_ms = kMinLocalMemCheckIntervalMs;
    config.runtime->Publish(std::make_shared<const ServerConfig>(next));
    EXPECT_EQ(second.get_future().wait_for(3s), std::future_status::ready);
    guard.Stop();
}

TEST(LocalMemoryGuardTest, LiveWatermarksStayConsistentDuringEvaluation) {
    BucketSlabPool slabs;
    LocalBucketTable table(slabs);
    ObjectIndex index(table, 16);
    auto config = MakeTestConfig();
    config.runtime = std::make_shared<RuntimeConfig>(config);
    LocalReclaimExecutor reclaim(config, kLocalEpoch, table, index, {});
    auto next = config.Current();
    next.memory_budget_bytes = 900;
    next.local_mem_hard_reject_watermark_pct = 90;
    LocalMemoryGuard guard(
        config, slabs, table, index, reclaim,
        {.read_rss_bytes =
             [&] {
                 config.runtime->Publish(
                     std::make_shared<const ServerConfig>(next));
                 return 820;
             },
         .read_logical_bytes = [] { return 0; }});
    guard.EvaluateOnce();
    EXPECT_FALSE(guard.HardMemoryRejected());
    guard.EvaluateOnce();
    EXPECT_TRUE(guard.HardMemoryRejected());
    EXPECT_EQ(guard.Snapshot().budget_bytes, 900u);
}

TEST(LocalMemoryGuardTest, LiveLowUtilizationIntervalAndBatch) {
    BucketSlabPool slabs;
    LocalBucketTable table(slabs);
    ObjectIndex index(table, 16);
    FakeClock clock;
    auto config = MakeTestConfig();
    config.low_utilization_threshold_pct = 0;
    config.runtime = std::make_shared<RuntimeConfig>(config);
    LocalReclaimExecutor reclaim(
        config, kLocalEpoch, table, index,
        {.unlink_bucket_file =
             [](const BucketKey&) { return BucketUnlinkResult::kUnlinked; },
         .now_mono = [&] { return clock.Now(); }});
    ASSERT_EQ(reclaim.Start(), ErrorCode::OK);
    for (uint32_t id = 1; id <= 3; ++id) {
        ASSERT_TRUE(table.RegisterActive(id, kBucketCapacity, 100));
        ASSERT_TRUE(table.Seal(id, 100, clock.Now(), false));
    }
    clock.Advance(33s);
    LocalMemoryGuard guard(config, slabs, table, index, reclaim,
                           {.read_rss_bytes = [] { return 100u; },
                            .read_logical_bytes = [] { return 100u; },
                            .now_mono = [&] { return clock.Now(); }});
    EXPECT_EQ(guard.EvaluateOnce(), 0u);
    auto next = config.Current();
    next.low_utilization_threshold_pct = 5;
    next.low_utilization_evict_batch_size = 1;
    config.runtime->Publish(std::make_shared<const ServerConfig>(next));
    EXPECT_EQ(guard.EvaluateOnce(), 1u);
    clock.Advance(999ms);
    EXPECT_EQ(guard.EvaluateOnce(), 0u);
    next.low_utilization_evict_batch_size = 2;
    next.low_utilization_check_interval_ms = 1000;
    config.runtime->Publish(std::make_shared<const ServerConfig>(next));
    EXPECT_EQ(guard.EvaluateOnce(), 0u);
    clock.Advance(1ms);
    EXPECT_EQ(guard.EvaluateOnce(), 2u);
    EXPECT_EQ(guard.Snapshot().low_util_retired_total, 3u);
    EXPECT_FALSE(guard.SelfEvictActive());
    reclaim.Stop();
}

TEST(LocalMemoryGuardTest, LowUtilizationClassificationAndRefresh) {
    EXPECT_FALSE(IsLowUtilizationBucket(0, kBucketCapacity, 0));
    EXPECT_FALSE(IsLowUtilizationBucket(0, 0, 50));
    EXPECT_TRUE(IsLowUtilizationBucket(32767, kBucketCapacity, 50));
    EXPECT_FALSE(IsLowUtilizationBucket(32768, kBucketCapacity, 50));
    EXPECT_TRUE(IsLowUtilizationBucket(
        (uint64_t{4} << 30) / 2 - 1, uint64_t{4} << 30, 50));
    EXPECT_FALSE(
        IsLowUtilizationBucket(uint64_t{4} << 30, uint64_t{4} << 30, 100));

    BucketSlabPool slabs;
    LocalBucketTable table(slabs);
    FakeClock clock;

    auto b1 = table.RegisterActive(1, kBucketCapacity, 100);
    auto b2 = table.RegisterActive(2, kBucketCapacity, 100);
    auto b3 = table.RegisterActive(3, kBucketCapacity, 100);
    b1->AddValidBytes(4096);   // 6.25% -> low util once >= 33s.
    b2->AddValidBytes(49152);  // 75% -> normal.
    b3->AddValidBytes(4096);   // sealed < 33s -> not evaluated yet.
    ASSERT_TRUE(table.Seal(1, 101, clock.Now(), false));
    ASSERT_TRUE(table.Seal(2, 101, clock.Now(), false));
    clock.Advance(30000ms);
    ASSERT_TRUE(table.Seal(3, 131, clock.Now(), false));
    clock.Advance(3000ms);  // b1/b2 at 33s, b3 at 3s.

    auto snaps = table.SnapshotAll();
    RefreshLowUtilizationSnapshots(table, snaps, 50, clock.Now(), 33000ms);
    EXPECT_TRUE(table.Find(1)->Snapshot().low_utilization);
    EXPECT_FALSE(table.Find(2)->Snapshot().low_utilization);
    EXPECT_FALSE(table.Find(3)->Snapshot().low_utilization);
}

TEST(LocalMemoryGuardTest, Hysteresis85Start75StopAnd33sProtection) {
    BucketSlabPool slabs;
    LocalBucketTable table(slabs);
    ObjectIndex index(table, 16);
    FakeClock clock;
    auto config = MakeTestConfig();

    LocalReclaimExecutor reclaim(
        config, kLocalEpoch, table, index,
        {.unlink_bucket_file =
             [](const BucketKey&) { return BucketUnlinkResult::kUnlinked; },
         .now_mono = [&] { return clock.Now(); }});
    ASSERT_EQ(reclaim.Start(), ErrorCode::OK);

    // Register 5 buckets (all >= 5% utilization so memory hysteresis alone is
    // exercised here; proactive local <5% eviction is tested separately):
    // 1: ACTIVE (must never be self-evicted)
    // 2: SEALED < 33s (must never be self-evicted)
    // 3: SEALED >= 33s, coldest LRU (valid=4096 = 6.25%, hit=50) -> #1
    // 4: SEALED >= 33s, normal (valid=40000, hit=100) -> #2
    // 5: SEALED >= 33s, normal (valid=40000, hit=200) -> #3
    auto b1 = table.RegisterActive(1, kBucketCapacity, 100);
    auto b2 = table.RegisterActive(2, kBucketCapacity, 100);
    auto b3 = table.RegisterActive(3, kBucketCapacity, 100);
    auto b4 = table.RegisterActive(4, kBucketCapacity, 100);
    auto b5 = table.RegisterActive(5, kBucketCapacity, 100);
    ASSERT_NE(b1, nullptr);
    b3->AddValidBytes(4096);
    b3->TouchHit(50);
    b4->AddValidBytes(40000);
    b4->TouchHit(100);
    b5->AddValidBytes(40000);
    b5->TouchHit(200);
    ASSERT_TRUE(table.Seal(3, 101, clock.Now(), false));
    ASSERT_TRUE(table.Seal(4, 101, clock.Now(), false));
    ASSERT_TRUE(table.Seal(5, 101, clock.Now(), false));
    clock.Advance(32000ms);
    b2->AddValidBytes(4096);
    ASSERT_TRUE(table.Seal(2, 133, clock.Now(), false));
    clock.Advance(1000ms);  // b3/b4/b5 at 33s, b2 at 1s.

    std::atomic<uint64_t> rss{840};
    std::atomic<uint64_t> logical{500};
    LocalMemoryGuard guard(
        config, slabs, table, index, reclaim,
        {.read_rss_bytes = [&] { return rss.load(); },
         .read_logical_bytes = [&] { return logical.load(); },
         .now_mono = [&] { return clock.Now(); }});

    // 84% -> below 85% high watermark, no self-eviction.
    EXPECT_EQ(guard.EvaluateOnce(), 0u);
    EXPECT_FALSE(guard.SelfEvictActive());
    EXPECT_FALSE(guard.HardMemoryRejected());

    // 85% via logical metric (max(rss=500, logical=850) = 850) -> activates
    // self-eviction and retires batch_size=2 buckets: b3 (low-util) and b4
    // (coldest normal LRU).
    rss.store(500);
    logical.store(850);
    EXPECT_EQ(guard.EvaluateOnce(), 2u);
    EXPECT_TRUE(guard.SelfEvictActive());
    EXPECT_FALSE(guard.HardMemoryRejected());
    EXPECT_EQ(table.Find(3)->State(), LocalBucketState::RETIRING);
    EXPECT_EQ(table.Find(4)->State(), LocalBucketState::RETIRING);
    EXPECT_EQ(table.Find(5)->State(), LocalBucketState::SEALED);
    EXPECT_EQ(table.Find(2)->State(), LocalBucketState::SEALED);
    EXPECT_EQ(table.Find(1)->State(), LocalBucketState::ACTIVE);

    // 80% -> still above 75% low watermark, hysteresis keeps self-eviction on,
    // retiring b5 while still skipping ACTIVE b1 and <33s SEALED b2.
    logical.store(800);
    EXPECT_EQ(guard.EvaluateOnce(), 1u);
    EXPECT_TRUE(guard.SelfEvictActive());
    EXPECT_EQ(table.Find(5)->State(), LocalBucketState::RETIRING);
    EXPECT_EQ(table.Find(2)->State(), LocalBucketState::SEALED);
    EXPECT_EQ(table.Find(1)->State(), LocalBucketState::ACTIVE);

    // 75% -> reaches low watermark, stops self-eviction.
    logical.store(750);
    EXPECT_EQ(guard.EvaluateOnce(), 0u);
    EXPECT_FALSE(guard.SelfEvictActive());

    const auto snap = guard.Snapshot();
    EXPECT_EQ(snap.effective_bytes, 750u);
    EXPECT_EQ(snap.self_evict_retired_total, 3u);
    EXPECT_EQ(snap.low_util_retired_total, 0u);

    reclaim.Stop();
}

TEST(LocalMemoryGuardTest,
     ProactivelyEvictsLowUtilizationBucketsBelow5PctWithoutWatermarkOrLeader) {
    BucketSlabPool slabs;
    LocalBucketTable table(slabs);
    ObjectIndex index(table, 16);
    FakeClock clock;
    auto config = MakeTestConfig();
    // 5% of 64 KiB = 3276.8 bytes -> valid_bytes <= 3276 is low-utilization.
    ASSERT_EQ(config.low_utilization_threshold_pct, 5u);
    config.low_utilization_evict_batch_size = 2;

    LocalReclaimExecutor reclaim(
        config, kLocalEpoch, table, index,
        {.unlink_bucket_file =
             [](const BucketKey&) { return BucketUnlinkResult::kUnlinked; },
         .now_mono = [&] { return clock.Now(); }});
    ASSERT_EQ(reclaim.Start(), ErrorCode::OK);

    // 1: ACTIVE with 0 valid bytes (must NEVER be evicted).
    // 2: SEALED < 33s with 0 valid bytes (protected, must not be evicted yet).
    // 3: SEALED >= 33s, valid=4096 (6.25% >= 5%, must NOT be evicted).
    // 4, 5, 6: SEALED >= 33s, valid=1024 (1.56% < 5%), hits 100/200/300.
    auto b1 = table.RegisterActive(1, kBucketCapacity, 100);
    auto b2 = table.RegisterActive(2, kBucketCapacity, 100);
    auto b3 = table.RegisterActive(3, kBucketCapacity, 100);
    auto b4 = table.RegisterActive(4, kBucketCapacity, 100);
    auto b5 = table.RegisterActive(5, kBucketCapacity, 100);
    auto b6 = table.RegisterActive(6, kBucketCapacity, 100);
    ASSERT_NE(b1, nullptr);
    b3->AddValidBytes(4096);
    b4->AddValidBytes(1024);
    b4->TouchHit(100);
    b5->AddValidBytes(1024);
    b5->TouchHit(200);
    b6->AddValidBytes(1024);
    b6->TouchHit(300);
    ASSERT_TRUE(table.Seal(3, 101, clock.Now(), false));
    ASSERT_TRUE(table.Seal(4, 101, clock.Now(), false));
    ASSERT_TRUE(table.Seal(5, 101, clock.Now(), false));
    ASSERT_TRUE(table.Seal(6, 101, clock.Now(), false));
    clock.Advance(32000ms);
    ASSERT_TRUE(table.Seal(2, 133, clock.Now(), false));
    clock.Advance(1000ms);  // b3..b6 at 33s, b2 at 1s.

    // Memory usage is 10% (far below 85% watermark) and there is no GC Leader.
    LocalMemoryGuard guard(
        config, slabs, table, index, reclaim,
        {.read_rss_bytes = [] { return 100u; },
         .read_logical_bytes = [] { return 100u; },
         .now_mono = [&] { return clock.Now(); }});

    // Tick 1: retires batch_size=2 coldest low-util buckets (4 and 5).
    EXPECT_EQ(guard.EvaluateOnce(), 2u);
    EXPECT_FALSE(guard.SelfEvictActive());
    EXPECT_EQ(table.Find(4)->State(), LocalBucketState::RETIRING);
    EXPECT_EQ(table.Find(5)->State(), LocalBucketState::RETIRING);
    EXPECT_EQ(table.Find(6)->State(), LocalBucketState::SEALED);
    EXPECT_EQ(table.Find(3)->State(), LocalBucketState::SEALED);
    EXPECT_EQ(table.Find(2)->State(), LocalBucketState::SEALED);
    EXPECT_EQ(table.Find(1)->State(), LocalBucketState::ACTIVE);

    // Within throttle interval (30s): skips low-util scan when memory is low.
    clock.Advance(29000ms);
    EXPECT_EQ(guard.EvaluateOnce(), 0u);
    EXPECT_EQ(table.Find(6)->State(), LocalBucketState::SEALED);

    // Tick 2 (at +30s): retires remaining low-util bucket (6), leaves
    // ACTIVE/protected/6.25%.
    clock.Advance(1000ms);
    EXPECT_EQ(guard.EvaluateOnce(), 1u);
    EXPECT_EQ(table.Find(6)->State(), LocalBucketState::RETIRING);
    EXPECT_EQ(table.Find(3)->State(), LocalBucketState::SEALED);
    EXPECT_EQ(table.Find(2)->State(), LocalBucketState::SEALED);
    EXPECT_EQ(table.Find(1)->State(), LocalBucketState::ACTIVE);

    const auto snap = guard.Snapshot();
    EXPECT_EQ(snap.low_util_retired_total, 3u);
    EXPECT_EQ(snap.self_evict_retired_total, 0u);
    EXPECT_EQ(reclaim.MetricsSnapshot().retired_low_util_total, 3u);
    EXPECT_EQ(reclaim.MetricsSnapshot().retired_self_evict_total, 0u);

    reclaim.Stop();
}

TEST(LocalMemoryGuardTest,
     CombinedLowUtilAndSelfEvictReusesSingleCandidateHeapInExactOrder) {
    BucketSlabPool slabs;
    LocalBucketTable table(slabs);
    ObjectIndex index(table, 16);
    FakeClock clock;
    auto config = MakeTestConfig();
    config.low_utilization_evict_batch_size = 2;
    config.local_mem_self_evict_batch_size = 2;

    LocalReclaimExecutor reclaim(
        config, kLocalEpoch, table, index,
        {.unlink_bucket_file =
             [](const BucketKey&) { return BucketUnlinkResult::kUnlinked; },
         .now_mono = [&] { return clock.Now(); }});
    ASSERT_EQ(reclaim.Start(), ErrorCode::OK);

    // 3 low-util buckets (10, 11, 12 with hits 300, 100, 200) and
    // 3 normal buckets (20, 21, 22 with hits 50, 80, 60).
    auto add_sealed = [&](uint32_t id, uint64_t valid, uint64_t hit) {
        auto b = table.RegisterActive(id, kBucketCapacity, 100);
        ASSERT_NE(b, nullptr);
        b->AddValidBytes(valid);
        b->TouchHit(hit);
        ASSERT_TRUE(table.Seal(id, 101, clock.Now(), false));
    };
    add_sealed(10, 1024, 300);
    add_sealed(11, 1024, 100);
    add_sealed(12, 1024, 200);
    add_sealed(20, 40000, 50);
    add_sealed(21, 40000, 80);
    add_sealed(22, 40000, 60);
    clock.Advance(34000ms);

    // Memory at 85% triggers both low-util proactive eviction (batch 2) and
    // local memory self-eviction (batch 2) in one EvaluateOnce call.
    // Expected order:
    //   kLowUtilization: 11 (low, hit 100), 12 (low, hit 200)
    //   kLocalSelfEvict: 10 (remaining low, hit 300), 20 (coldest normal, 50)
    // Remaining SEALED: 21 (hit 80), 22 (hit 60).
    LocalMemoryGuard guard(
        config, slabs, table, index, reclaim,
        {.read_rss_bytes = [] { return 850u; },
         .read_logical_bytes = [] { return 850u; },
         .now_mono = [&] { return clock.Now(); }});

    EXPECT_EQ(guard.EvaluateOnce(), 4u);
    EXPECT_TRUE(guard.SelfEvictActive());
    EXPECT_EQ(table.Find(11)->State(), LocalBucketState::RETIRING);
    EXPECT_EQ(table.Find(12)->State(), LocalBucketState::RETIRING);
    EXPECT_EQ(table.Find(10)->State(), LocalBucketState::RETIRING);
    EXPECT_EQ(table.Find(20)->State(), LocalBucketState::RETIRING);
    EXPECT_EQ(table.Find(22)->State(), LocalBucketState::SEALED);
    EXPECT_EQ(table.Find(21)->State(), LocalBucketState::SEALED);

    const auto snap = guard.Snapshot();
    EXPECT_EQ(snap.low_util_retired_total, 2u);
    EXPECT_EQ(snap.self_evict_retired_total, 2u);
    EXPECT_EQ(reclaim.MetricsSnapshot().retired_low_util_total, 2u);
    EXPECT_EQ(reclaim.MetricsSnapshot().retired_self_evict_total, 2u);

    reclaim.Stop();
}

TEST(LocalMemoryGuardTest, HardLimit95RejectsOnlyPutStartThroughRpcServer) {
    BucketSlabPool slabs;
    LocalBucketTable table(slabs);
    ObjectIndex index(table, 16);
    FakeClock clock;
    auto config = MakeTestConfig();

    LocalReclaimExecutor reclaim(
        config, kLocalEpoch, table, index,
        {.unlink_bucket_file =
             [](const BucketKey&) { return BucketUnlinkResult::kUnlinked; },
         .now_mono = [&] { return clock.Now(); }});
    ASSERT_EQ(reclaim.Start(), ErrorCode::OK);

    std::atomic<uint64_t> rss{950};
    std::atomic<uint64_t> logical{100};
    LocalMemoryGuard guard(
        config, slabs, table, index, reclaim,
        {.read_rss_bytes = [&] { return rss.load(); },
         .read_logical_bytes = [&] { return logical.load(); },
         .now_mono = [&] { return clock.Now(); }});
    guard.EvaluateOnce();
    ASSERT_TRUE(guard.HardMemoryRejected());

    RpcServiceHandlers handlers;
    handlers.batch_put_start = [](const RpcCallContext&,
                                  const BatchPutStartRequest& req) {
        return BatchPutStartResponse{
            ErrorCode::OK, kAlignment,
            std::vector<ErrorCode>(req.items.size(), ErrorCode::OK), {}};
    };
    handlers.batch_put_end = [](const RpcCallContext&,
                                const BatchPutEndRequest& req) {
        return BatchPutEndResponse{
            ErrorCode::OK,
            std::vector<ErrorCode>(req.items.size(), ErrorCode::OK)};
    };
    handlers.batch_get_replica_list = [](const RpcCallContext&,
                                         const BatchGetReplicaListRequest& r) {
        BatchGetReplicaListResponse resp;
        resp.status = ErrorCode::OK;
        resp.read_protection_window_ms = 25000;
        resp.items.resize(r.keys.size());
        return resp;
    };
    handlers.batch_exist_key = [](const RpcCallContext&,
                                  const BatchExistKeyRequest& r) {
        return BatchExistKeyResponse{ErrorCode::OK,
                                     std::vector<uint8_t>(r.keys.size(), 1)};
    };

    RpcRuntimeHooks rpc_hooks;
    rpc_hooks.hard_memory_rejected = [&] { return guard.HardMemoryRejected(); };
    RpcServer server(config, kLocalEpoch, {"127.0.0.1", 0}, std::move(handlers),
                     std::move(rpc_hooks));
    ASSERT_EQ(server.Start(/*mark_ready=*/true), ErrorCode::OK);
    const uint16_t port = server.port();

    // At 95%: BatchPutStart returns NO_AVAILABLE_HANDLE; reads & V2 continue.
    auto start_rej = CallRpc<&MoonIndexRpcContract::BatchPutStart>(
        port, BatchPutStartRequest{"c1", {{"k1", 64}}, 5000});
    ASSERT_TRUE(start_rej.has_value());
    EXPECT_EQ(start_rej->status, ErrorCode::NO_AVAILABLE_HANDLE);

    EXPECT_EQ(CallRpc<&MoonIndexRpcContract::BatchGetReplicaList>(
                  port, BatchGetReplicaListRequest{"c1", {"k1"}, 5000})
                  ->status,
              ErrorCode::OK);
    EXPECT_EQ(CallRpc<&MoonIndexRpcContract::BatchExistKey>(
                  port, BatchExistKeyRequest{"c1", {"k1"}, 5000})
                  ->status,
              ErrorCode::OK);
    EXPECT_EQ(
        CallRpc<&MoonIndexRpcContract::BatchPutEndV2>(
            port, BatchPutEndV2Request{"c1", kLocalEpoch, {{"k1", 1, 0, 0}}})
            ->status,
        ErrorCode::OK);
    EXPECT_EQ(
        CallRpc<&MoonIndexRpcContract::BatchPutRevokeV2>(
            port, BatchPutRevokeV2Request{"c1", kLocalEpoch, {{"k1", 1, 0}}})
            ->status,
        ErrorCode::OK);

    // Below 95%: BatchPutStart recovers automatically.
    rss.store(940);
    guard.EvaluateOnce();
    EXPECT_FALSE(guard.HardMemoryRejected());
    auto start_ok = CallRpc<&MoonIndexRpcContract::BatchPutStart>(
        port, BatchPutStartRequest{"c1", {{"k1", 64}}, 5000});
    ASSERT_TRUE(start_ok.has_value());
    EXPECT_EQ(start_ok->status, ErrorCode::OK);

    server.Stop();
    reclaim.Stop();
}

#ifdef __linux__
TEST(LocalMemoryGuardTest, LinuxReadProcessRssBytesPositive) {
    EXPECT_GT(ReadProcessRssBytes(), 0u);
}
#endif

}  // namespace
}  // namespace mooncake::moonindex
