#include <async_simple/coro/SyncAwait.h>
#include <gtest/gtest.h>
#include <ylt/coro_rpc/coro_rpc_client.hpp>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <future>
#include <limits>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <type_traits>
#include <vector>

#include "moonindex/config.h"
#include "moonindex/packed_rpc.h"
#include "moonindex/read_groups.h"
#include "moonindex/rpc_contract.h"
#include "moonindex/rpc_metrics.h"
#include "moonindex/rpc_server.h"
#include "moonindex/rpc_types.h"

namespace mooncake::moonindex {
namespace {

using async_simple::coro::syncAwait;
using namespace std::chrono_literals;

constexpr ServerEpoch kLocalEpoch{0x55, 0x0e, 0x84, 0x00, 0xe2, 0x9b,
                                  0x41, 0xd4, 0xa7, 0x16, 0x44, 0x66,
                                  0x55, 0x44, 0x00, 0x00};
constexpr ServerEpoch kOtherEpoch{0x66, 0x0e, 0x84, 0x00, 0xe2, 0x9b,
                                  0x41, 0xd4, 0xa7, 0x16, 0x44, 0x66,
                                  0x55, 0x44, 0x00, 0x01};
constexpr char kLocalEpochStr[] = "550e8400-e29b-41d4-a716-446655440000";

constexpr auto kReport = &MoonIndexRpcContract::ReportBucketSummary;
constexpr auto kApply = &MoonIndexRpcContract::ApplyEvictionPolicy;
constexpr auto kUnavailable = ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;

ReportBucketSummaryRequest Summary() {
    return {.leader_term = 7,
            .target_epoch = kLocalEpoch,
            .server_id = "10.0.0.1:50051",
            .server_epoch = kOtherEpoch,
            .report_seq = 41,
            .report_time_s = 120,
            .group_size = 16,
            .sealed_count = 20,
            .eligible_count = 20,
            .heat_samples = {20, 10}};
}

ApplyEvictionPolicyRequest CutoffPolicy() {
    return {7,
            8,
            kLocalEpoch,
            57,
            15000,
            OrdinaryMode::CUTOFF,
            EvictionCutoff{100, kOtherEpoch, 8}};
}

ApplyEvictionPolicyRequest AllPolicy() {
    return {7, 9, kLocalEpoch, 57, 15000, OrdinaryMode::ALL, std::nullopt};
}

ServerConfig MakeTestConfig() {
    ServerConfig config;
    config.bucket_capacity = 4ULL << 20;
    config.alignment = 4096;
    config.rpc_io_threads = 2;
    config.read_pool_threads = 2;
    config.read_pool_queue_size = 8;
    config.write_lanes_per_server = 2;
    config.write_lane_queue_size = 8;
    config.write_end_pool_threads = 2;
    config.write_end_queue_size = 8;
    config.invalidate_queue_size = 8;
    config.control_queue_size = 8;
    return config;
}

template <auto Method, typename Request>
auto CallRpc(uint16_t port, const Request& request) {
    coro_rpc::coro_rpc_client client;
    auto connect_ec = syncAwait(client.connect("127.0.0.1",
                                               std::to_string(port)));
    EXPECT_FALSE(connect_ec) << connect_ec.message();
    return syncAwait(client.call<Method>(request));
}

class BlockingGate {
   public:
    void EnterAndWait() {
        std::unique_lock<std::mutex> lock(mutex_);
        ++entered_;
        cv_.notify_all();
        cv_.wait(lock, [this] { return released_; });
    }

    bool WaitUntilEntered(int target, std::chrono::milliseconds timeout) {
        std::unique_lock<std::mutex> lock(mutex_);
        return cv_.wait_for(lock, timeout,
                            [this, target] { return entered_ >= target; });
    }

    void Release() {
        std::lock_guard<std::mutex> lock(mutex_);
        released_ = true;
        cv_.notify_all();
    }

   private:
    std::mutex mutex_;
    std::condition_variable cv_;
    int entered_ = 0;
    bool released_ = false;
};

template <typename Predicate>
bool WaitUntil(Predicate&& pred, std::chrono::milliseconds timeout) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        if (pred()) {
            return true;
        }
        std::this_thread::sleep_for(2ms);
    }
    return pred();
}

RpcServiceHandlers MakeOkHandlers() {
    RpcServiceHandlers handlers;
    handlers.batch_put_start = [](const RpcCallContext& ctx,
                                  const BatchPutStartRequest& req) {
        BatchPutStartResponse resp;
        resp.status = ErrorCode::OK;
        resp.alignment = 4096;
        resp.key_status.assign(req.items.size(), ErrorCode::OK);
        resp.allocated_items.push_back(BatchPutStartResult{
            0, kLocalEpochStr, static_cast<int32_t>(ctx.lane_index + 1), 0,
            req.items[0].object_size, 4096, 12345});
        return resp;
    };
    handlers.batch_put_end = [](const RpcCallContext&,
                                const BatchPutEndRequest& req) {
        return BatchPutEndResponse{
            ErrorCode::OK, std::vector(req.items.size(), ErrorCode::OK)};
    };
    handlers.batch_get_replica_list =
        [](const RpcCallContext&, const BatchGetReplicaListRequest& req) {
            BatchGetReplicaListResponse resp;
            resp.status = ErrorCode::OK;
            resp.read_lease_deadline_s = 99999;
            resp.read_protection_window_ms = 25000;
            resp.items.resize(req.keys.size());
            for (auto& item : resp.items) {
                item.status = ErrorCode::OK;
                item.file_path = kLocalEpochStr;
                item.shard_idx = 1;
                item.object_size = 64;
                item.aligned_size = 4096;
            }
            return resp;
        };
    handlers.batch_exist_key = [](const RpcCallContext&,
                                  const BatchExistKeyRequest& req) {
        return BatchExistKeyResponse{
            ErrorCode::OK, std::vector<uint8_t>(req.keys.size(), 1)};
    };
    handlers.batch_invalidate_dfs_buckets =
        [](const RpcCallContext&, const BatchInvalidateDfsBucketsRequest& req) {
            return BatchInvalidateDfsBucketsResponse{
                ErrorCode::OK,
                std::vector<MissingBucketVerifyStatus>(
                    req.reports.size(),
                    MissingBucketVerifyStatus::MARKED_CLEANING)};
        };
    handlers.report_bucket_summary =
        [](const RpcCallContext&, const ReportBucketSummaryRequest& req) {
            return ReportBucketSummaryResponse{ErrorCode::OK, req.leader_term};
        };
    handlers.apply_eviction_policy =
        [](const RpcCallContext&, const ApplyEvictionPolicyRequest& policy) {
            EXPECT_EQ(policy.mode, OrdinaryMode::CUTOFF);
            EXPECT_EQ(policy.cutoff, CutoffPolicy().cutoff);
            return ApplyEvictionPolicyResponse{ErrorCode::OK, 8, 7, 1};
        };
    return handlers;
}

TEST(MoonIndexRpcServer, DataAndControlQueuesRoundTrip) {
    RpcServer server(MakeTestConfig(), kLocalEpoch, {"127.0.0.1", 0},
                     MakeOkHandlers());
    ASSERT_EQ(server.Start(/*mark_ready=*/true), ErrorCode::OK);
    ASSERT_GT(server.port(), 0u);

    auto ping =
        CallRpc<&MoonIndexRpcContract::Ping>(server.port(), PingRequest{"c1"});
    ASSERT_TRUE(ping.has_value());
    EXPECT_EQ(ping->status, ErrorCode::OK);
    EXPECT_EQ(ping->server_epoch, kLocalEpoch);

    auto put_start = CallRpc<&MoonIndexRpcContract::BatchPutStart>(
        server.port(), BatchPutStartRequest{"c1", {{"k1", 64}}, 5000});
    ASSERT_TRUE(put_start.has_value());
    EXPECT_EQ(put_start->status, ErrorCode::OK);
    ASSERT_EQ(put_start->allocated_items.size(), 1u);
    EXPECT_EQ(put_start->allocated_items[0].file_path, kLocalEpochStr);

    auto put_end = CallRpc<&MoonIndexRpcContract::BatchPutEndV2>(
        server.port(),
        BatchPutEndV2Request{"c1", kLocalEpoch, {{"k1", 1, 0, 42}}});
    ASSERT_TRUE(put_end.has_value());
    EXPECT_EQ(put_end->status, ErrorCode::OK);

    auto revoke = CallRpc<&MoonIndexRpcContract::BatchPutRevokeV2>(
        server.port(),
        BatchPutRevokeV2Request{"c1", kLocalEpoch, {{"k2", 1, 4096}}});
    ASSERT_TRUE(revoke);
    EXPECT_EQ(revoke->status, ErrorCode::OK);

    auto get = CallRpc<&MoonIndexRpcContract::BatchGetReplicaList>(
        server.port(), BatchGetReplicaListRequest{"c1", {"k1", "k2"}, 5000});
    ASSERT_TRUE(get.has_value());
    EXPECT_EQ(get->status, ErrorCode::OK);
    EXPECT_EQ(get->read_protection_window_ms, 25000u);
    EXPECT_EQ(get->items.size(), 2u);

    auto exist = CallRpc<&MoonIndexRpcContract::BatchExistKey>(
        server.port(), BatchExistKeyRequest{"c1", {"k1"}, 5000});
    ASSERT_TRUE(exist.has_value());
    EXPECT_EQ(exist->status, ErrorCode::OK);
    EXPECT_EQ(exist->exists, (std::vector<uint8_t>{1}));

    auto inv = CallRpc<&MoonIndexRpcContract::BatchInvalidateDfsBuckets>(
        server.port(),
        BatchInvalidateDfsBucketsRequest{"c1", {{kLocalEpoch, 1}}, "enoent"});
    ASSERT_TRUE(inv.has_value());
    EXPECT_EQ(inv->status, ErrorCode::OK);
    EXPECT_EQ(inv->results, (std::vector<MissingBucketVerifyStatus>{
                                MissingBucketVerifyStatus::MARKED_CLEANING}));

    auto summary = CallRpc<kReport>(server.port(), Summary());
    ASSERT_TRUE(summary.has_value());
    EXPECT_EQ(summary->status, ErrorCode::OK);
    EXPECT_EQ(summary->leader_term, 7u);

    auto apply = CallRpc<kApply>(server.port(), CutoffPolicy());
    ASSERT_TRUE(apply.has_value());
    EXPECT_EQ(apply->status, ErrorCode::OK);
    EXPECT_EQ(apply->selected_count, 8u);
    EXPECT_EQ(apply->retired_count, 7u);
    EXPECT_EQ(apply->skipped_count, 1u);
    EXPECT_STREQ(RpcMethodName(RpcMethod::kApplyEvictionPolicy),
                 "ApplyEvictionPolicy");
    EXPECT_STREQ(RpcMethodName(RpcMethod::kReportBucketSummary),
                 "ReportBucketSummary");
    EXPECT_STREQ(RpcMethodName(RpcMethod::kBatchPutEndV2), "BatchPutEndV2");
    EXPECT_STREQ(RpcMethodName(RpcMethod::kBatchPutRevokeV2),
                 "BatchPutRevokeV2");

    const auto snap = server.MetricsSnapshot();
    for (size_t i = 0; i < kRpcMethodCount; ++i) {
        const auto method = static_cast<RpcMethod>(i);
        SCOPED_TRACE(RpcMethodName(method));
        const auto count = method == RpcMethod::kBatchPutEnd ? 2u : 1u;
        const auto& row = snap.Method(method);
        EXPECT_EQ(row.accepted_total, count);
        EXPECT_EQ(row.completed_total, count);
        EXPECT_EQ(row.queue_wait.count, count);
        EXPECT_EQ(row.handler_exec.count, count);
        EXPECT_EQ(row.total.count, count);
    }

    server.Stop();
}

TEST(MoonIndexRpcServer, WriteQueueSaturationDoesNotBlockReadEndOrPing) {
    auto config = MakeTestConfig();
    config.write_lanes_per_server = 1;
    config.write_lane_queue_size = 1;
    config.read_pool_threads = 2;
    config.read_pool_queue_size = 4;
    config.write_end_pool_threads = 1;
    config.write_end_queue_size = 4;

    BlockingGate write_gate;
    auto handlers = MakeOkHandlers();
    handlers.batch_put_start = [&write_gate](const RpcCallContext&,
                                             const BatchPutStartRequest& req) {
        write_gate.EnterAndWait();
        BatchPutStartResponse resp;
        resp.status = ErrorCode::OK;
        resp.alignment = 4096;
        resp.key_status.assign(req.items.size(), ErrorCode::OK);
        return resp;
    };

    RpcServer server(config, kLocalEpoch, {"127.0.0.1", 0}, handlers);
    ASSERT_EQ(server.Start(/*mark_ready=*/true), ErrorCode::OK);
    const uint16_t port = server.port();

    auto put1 = std::async(std::launch::async, [port]() {
        return CallRpc<&MoonIndexRpcContract::BatchPutStart>(
            port, BatchPutStartRequest{"c1", {{"k1", 64}}, 0});
    });
    ASSERT_TRUE(write_gate.WaitUntilEntered(1, 5000ms));

    auto put2 = std::async(std::launch::async, [port]() {
        return CallRpc<&MoonIndexRpcContract::BatchPutStart>(
            port, BatchPutStartRequest{"c1", {{"k2", 64}}, 0});
    });
    ASSERT_TRUE(WaitUntil(
        [&]() {
            const auto q = server.MetricsSnapshot().queues;
            return q.write_start_queue_depth == 1 &&
                   q.write_start_in_flight == 1 &&
                   q.write_lane_in_flight == std::vector<uint64_t>{1};
        },
        5000ms));

    // 3rd BatchPutStart must fast-fail without blocking IO threads.
    auto put3 = CallRpc<&MoonIndexRpcContract::BatchPutStart>(
        port, BatchPutStartRequest{"c1", {{"k3", 64}}, 0});
    ASSERT_TRUE(put3.has_value());
    EXPECT_EQ(put3->status, ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);

    // Read Pool, Write End Pool, and Ping stay completely responsive.
    auto get = CallRpc<&MoonIndexRpcContract::BatchGetReplicaList>(
        port, BatchGetReplicaListRequest{"c1", {"k1"}, 5000});
    ASSERT_TRUE(get.has_value());
    EXPECT_EQ(get->status, ErrorCode::OK);

    auto exist = CallRpc<&MoonIndexRpcContract::BatchExistKey>(
        port, BatchExistKeyRequest{"c1", {"k1"}, 5000});
    ASSERT_TRUE(exist.has_value());
    EXPECT_EQ(exist->status, ErrorCode::OK);

    auto put_end = CallRpc<&MoonIndexRpcContract::BatchPutEndV2>(
        port, BatchPutEndV2Request{"c1", kLocalEpoch, {{"k1", 1, 0, 0}}});
    ASSERT_TRUE(put_end.has_value());
    EXPECT_EQ(put_end->status, ErrorCode::OK);

    auto ping =
        CallRpc<&MoonIndexRpcContract::Ping>(port, PingRequest{"probe"});
    ASSERT_TRUE(ping.has_value());
    EXPECT_EQ(ping->status, ErrorCode::OK);

    write_gate.Release();
    auto r1 = put1.get();
    auto r2 = put2.get();
    ASSERT_TRUE(r1.has_value());
    ASSERT_TRUE(r2.has_value());
    EXPECT_EQ(r1->status, ErrorCode::OK);
    EXPECT_EQ(r2->status, ErrorCode::OK);

    const auto snap = server.MetricsSnapshot();
    EXPECT_EQ(snap.Method(RpcMethod::kBatchPutStart).rejected_queue_full_total,
              1u);
    const auto& get_metrics = snap.Method(RpcMethod::kBatchGetReplicaList);
    EXPECT_EQ(get_metrics.completed_total, 1u);
    EXPECT_EQ(snap.Method(RpcMethod::kBatchExistKey).completed_total, 1u);
    EXPECT_EQ(snap.Method(RpcMethod::kBatchPutEndV2).completed_total, 1u);
    EXPECT_EQ(snap.Method(RpcMethod::kBatchPutRevokeV2).completed_total, 0u);
    server.Stop();
}

TEST(MoonIndexRpcServer, ReadQueueSaturationDoesNotBlockWriteStartEndOrPing) {
    auto config = MakeTestConfig();
    config.read_pool_threads = 1;
    config.read_pool_queue_size = 1;
    config.write_lanes_per_server = 1;
    config.write_lane_queue_size = 4;

    BlockingGate read_gate;
    auto handlers = MakeOkHandlers();
    handlers.batch_get_replica_list =
        [&read_gate](const RpcCallContext&,
                     const BatchGetReplicaListRequest& req) {
            read_gate.EnterAndWait();
            BatchGetReplicaListResponse resp;
            resp.status = ErrorCode::OK;
            resp.read_protection_window_ms = 25000;
            resp.items.resize(req.keys.size());
            return resp;
        };

    RpcServer server(config, kLocalEpoch, {"127.0.0.1", 0}, handlers);
    ASSERT_EQ(server.Start(/*mark_ready=*/true), ErrorCode::OK);
    const uint16_t port = server.port();

    auto read1 = std::async(std::launch::async, [port]() {
        return CallRpc<&MoonIndexRpcContract::BatchGetReplicaList>(
            port, BatchGetReplicaListRequest{"c1", {"k1"}, 0});
    });
    ASSERT_TRUE(read_gate.WaitUntilEntered(1, 5000ms));

    auto read2 = std::async(std::launch::async, [port]() {
        return CallRpc<&MoonIndexRpcContract::BatchGetReplicaList>(
            port, BatchGetReplicaListRequest{"c1", {"k2"}, 0});
    });
    ASSERT_TRUE(WaitUntil(
        [&]() { return server.MetricsSnapshot().queues.read_queue_depth == 1; },
        5000ms));

    auto read3 = CallRpc<&MoonIndexRpcContract::BatchGetReplicaList>(
        port, BatchGetReplicaListRequest{"c1", {"k3"}, 0});
    ASSERT_TRUE(read3.has_value());
    EXPECT_EQ(read3->status, ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);

    auto exist = CallRpc<&MoonIndexRpcContract::BatchExistKey>(
        port, BatchExistKeyRequest{"c1", {"k3"}, 0});
    ASSERT_TRUE(exist.has_value());
    EXPECT_EQ(exist->status, ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);

    // Write Start, Write End, and Ping remain completely unaffected.
    auto put_start = CallRpc<&MoonIndexRpcContract::BatchPutStart>(
        port, BatchPutStartRequest{"c1", {{"k1", 64}}, 5000});
    ASSERT_TRUE(put_start.has_value());
    EXPECT_EQ(put_start->status, ErrorCode::OK);

    auto put_end = CallRpc<&MoonIndexRpcContract::BatchPutEndV2>(
        port, BatchPutEndV2Request{"c1", kLocalEpoch, {{"k1", 1, 0, 1}}});
    ASSERT_TRUE(put_end.has_value());
    EXPECT_EQ(put_end->status, ErrorCode::OK);

    auto ping =
        CallRpc<&MoonIndexRpcContract::Ping>(port, PingRequest{"probe"});
    ASSERT_TRUE(ping.has_value());
    EXPECT_EQ(ping->status, ErrorCode::OK);

    read_gate.Release();
    ASSERT_TRUE(read1.get().has_value());
    ASSERT_TRUE(read2.get().has_value());

    const auto snap = server.MetricsSnapshot();
    EXPECT_EQ(
        snap.Method(RpcMethod::kBatchGetReplicaList).rejected_queue_full_total,
        1u);
    EXPECT_EQ(snap.Method(RpcMethod::kBatchExistKey).rejected_queue_full_total,
              1u);
    EXPECT_EQ(snap.Method(RpcMethod::kBatchPutStart).completed_total, 1u);
    EXPECT_EQ(snap.Method(RpcMethod::kBatchPutEndV2).completed_total, 1u);
    EXPECT_EQ(snap.Method(RpcMethod::kBatchPutRevokeV2).completed_total, 0u);
    server.Stop();
}

TEST(MoonIndexRpcServer, SharedWriteQueueWorkConservingAndBoundedAcrossLanes) {
    auto config = MakeTestConfig();
    config.write_lanes_per_server = 2;
    config.write_lane_queue_size = 1;

    BlockingGate lane_gates[2];
    std::atomic<bool> block_lane[2] = {true, true};
    auto handlers = MakeOkHandlers();
    handlers.batch_put_start = [&lane_gates, &block_lane](
                                   const RpcCallContext& ctx,
                                   const BatchPutStartRequest& req) {
        EXPECT_LT(ctx.lane_index, 2u);
        if (ctx.lane_index < 2u &&
            block_lane[ctx.lane_index].exchange(false)) {
            lane_gates[ctx.lane_index].EnterAndWait();
        }
        BatchPutStartResponse resp;
        resp.status = ErrorCode::OK;
        resp.alignment = 4096;
        resp.key_status.assign(req.items.size(), ErrorCode::OK);
        resp.allocated_items.push_back(BatchPutStartResult{
            0, kLocalEpochStr, static_cast<int32_t>(ctx.lane_index + 1), 0,
            req.items[0].object_size, 4096, 1});
        return resp;
    };

    RpcServer server(config, kLocalEpoch, {"127.0.0.1", 0}, handlers);
    struct GateCleanup {
        BlockingGate* gates;
        ~GateCleanup() {
            gates[0].Release();
            gates[1].Release();
        }
    } cleanup{lane_gates};
    ASSERT_EQ(server.Start(/*mark_ready=*/true), ErrorCode::OK);
    const uint16_t port = server.port();

    // Occupy both lanes one at a time so queue capacity 1 never rejects held1.
    auto held0 = std::async(std::launch::async, [port]() {
        return CallRpc<&MoonIndexRpcContract::BatchPutStart>(
            port, BatchPutStartRequest{"c1", {{"held0", 64}}, 0});
    });
    ASSERT_TRUE(WaitUntil(
        [&]() {
            return server.MetricsSnapshot().queues.write_start_in_flight == 1;
        },
        5000ms));
    auto held1 = std::async(std::launch::async, [port]() {
        return CallRpc<&MoonIndexRpcContract::BatchPutStart>(
            port, BatchPutStartRequest{"c1", {{"held1", 64}}, 0});
    });
    ASSERT_TRUE(lane_gates[0].WaitUntilEntered(1, 5000ms));
    ASSERT_TRUE(lane_gates[1].WaitUntilEntered(1, 5000ms));

    // Queue 1 request in the single shared queue (capacity == 1).
    auto queued = std::async(std::launch::async, [port]() {
        return CallRpc<&MoonIndexRpcContract::BatchPutStart>(
            port, BatchPutStartRequest{"c1", {{"queued", 64}}, 0});
    });
    ASSERT_TRUE(WaitUntil(
        [&]() {
            const auto q = server.MetricsSnapshot().queues;
            return q.write_start_queue_depth == 1 &&
                   q.write_start_in_flight == 2 &&
                   q.write_lane_in_flight == (std::vector<uint64_t>{1, 1});
        },
        5000ms));

    // Shared queue is full; next request fast-fails despite 2 lanes.
    auto overflow = CallRpc<&MoonIndexRpcContract::BatchPutStart>(
        port, BatchPutStartRequest{"c1", {{"overflow", 64}}, 0});
    ASSERT_TRUE(overflow.has_value());
    EXPECT_EQ(overflow->status, ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);

    // Release only lane 1; it immediately pulls queued work without waiting on
    // blocked lane 0 (zero head-of-line blocking).
    lane_gates[1].Release();
    auto queued_reply = queued.get();
    ASSERT_TRUE(queued_reply.has_value());
    EXPECT_EQ(queued_reply->status, ErrorCode::OK);
    ASSERT_EQ(queued_reply->allocated_items.size(), 1u);
    EXPECT_EQ(queued_reply->allocated_items[0].shard_idx, 2);

    // Subsequent requests continue flowing through free lane 1 while lane 0 is
    // still blocked.
    for (int i = 0; i < 4; ++i) {
        auto reply = CallRpc<&MoonIndexRpcContract::BatchPutStart>(
            port, BatchPutStartRequest{"c1", {{"fast", 64}}, 5000});
        ASSERT_TRUE(reply.has_value());
        EXPECT_EQ(reply->status, ErrorCode::OK);
        ASSERT_EQ(reply->allocated_items.size(), 1u);
        EXPECT_EQ(reply->allocated_items[0].shard_idx, 2);
    }

    lane_gates[0].Release();
    auto r0 = held0.get();
    auto r1 = held1.get();
    ASSERT_TRUE(r0.has_value());
    ASSERT_TRUE(r1.has_value());
    EXPECT_EQ(r0->status, ErrorCode::OK);
    EXPECT_EQ(r1->status, ErrorCode::OK);
    EXPECT_NE(r0->allocated_items[0].shard_idx,
              r1->allocated_items[0].shard_idx);
    EXPECT_EQ(server.MetricsSnapshot()
                  .Method(RpcMethod::kBatchPutStart)
                  .rejected_queue_full_total,
              1u);
    server.Stop();
}

TEST(MoonIndexRpcServer, ServingStatesLeaseAndPostHandlerLeaseRecheck) {
    std::atomic<bool> lease_ok{true};
    std::atomic<bool> expire_lease_in_put_start{false};

    auto handlers = MakeOkHandlers();
    auto base_put_start = handlers.batch_put_start;
    handlers.batch_put_start = [&](const RpcCallContext& ctx,
                                   const BatchPutStartRequest& req) {
        if (expire_lease_in_put_start.load()) {
            lease_ok.store(false);
        }
        return base_put_start(ctx, req);
    };

    RpcRuntimeHooks hooks;
    hooks.lease_valid = [&lease_ok]() { return lease_ok.load(); };

    RpcServer server(MakeTestConfig(), kLocalEpoch, {"127.0.0.1", 0}, handlers,
                     hooks);
    ASSERT_EQ(server.Start(/*mark_ready=*/false), ErrorCode::OK);
    const uint16_t port = server.port();

    // STOPPED rejects all methods, including both GC routes.
    EXPECT_EQ(
        CallRpc<&MoonIndexRpcContract::Ping>(port, PingRequest{"c1"})->status,
        ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    EXPECT_EQ(
        CallRpc<&MoonIndexRpcContract::BatchPutEndV2>(
            port, BatchPutEndV2Request{"c1", kLocalEpoch, {{"k1", 1, 0, 0}}})
            ->status,
        ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    EXPECT_EQ(CallRpc<kReport>(port, Summary())->status, kUnavailable);
    EXPECT_EQ(CallRpc<kApply>(port, CutoffPolicy())->status, kUnavailable);

    // DRAINING still accepts same-epoch terminal and policy calls.
    server.SetServingState(ServingState::DRAINING);
    EXPECT_EQ(
        CallRpc<&MoonIndexRpcContract::Ping>(port, PingRequest{"c1"})->status,
        ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    EXPECT_EQ(
        CallRpc<&MoonIndexRpcContract::BatchPutStart>(
            port, BatchPutStartRequest{"c1", {{"k1", 64}}, 5000})
            ->status,
        ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    EXPECT_EQ(
        CallRpc<&MoonIndexRpcContract::BatchGetReplicaList>(
            port, BatchGetReplicaListRequest{"c1", {"k1"}, 5000})
            ->status,
        ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    EXPECT_EQ(
        CallRpc<&MoonIndexRpcContract::BatchPutEndV2>(
            port, BatchPutEndV2Request{"c1", kLocalEpoch, {{"k1", 1, 0, 0}}})
            ->status,
        ErrorCode::OK);
    EXPECT_EQ(CallRpc<kReport>(port, Summary())->status, kUnavailable);
    EXPECT_EQ(CallRpc<kApply>(port, CutoffPolicy())->status, ErrorCode::OK);

    // Lease lost rejects everything immediately even in READY.
    server.SetServingState(ServingState::READY);
    lease_ok.store(false);
    EXPECT_EQ(
        CallRpc<&MoonIndexRpcContract::Ping>(port, PingRequest{"c1"})->status,
        ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    EXPECT_EQ(
        CallRpc<&MoonIndexRpcContract::BatchPutEndV2>(
            port, BatchPutEndV2Request{"c1", kLocalEpoch, {{"k1", 1, 0, 0}}})
            ->status,
        ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    EXPECT_EQ(CallRpc<kReport>(port, Summary())->status, kUnavailable);
    EXPECT_EQ(CallRpc<kApply>(port, CutoffPolicy())->status, kUnavailable);

    // Lease loss during BatchPutStart drops allocation response before send.
    lease_ok.store(true);
    expire_lease_in_put_start.store(true);
    auto reply = CallRpc<&MoonIndexRpcContract::BatchPutStart>(
        port, BatchPutStartRequest{"c1", {{"k1", 64}}, 5000});
    ASSERT_TRUE(reply.has_value());
    EXPECT_EQ(reply->status, ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    EXPECT_TRUE(reply->allocated_items.empty());

    const auto snap = server.MetricsSnapshot();
    const auto& end = snap.Method(RpcMethod::kBatchPutEndV2);
    const auto& revoke = snap.Method(RpcMethod::kBatchPutRevokeV2);
    EXPECT_EQ(end.rejected_unavailable_total, 2u);
    EXPECT_EQ(end.completed_total, 1u);
    EXPECT_EQ(revoke.rejected_unavailable_total, 0u);
    server.Stop();
}

TEST(MoonIndexRpcServer, HardMemoryLimitRejectsOnlyPutStartWithNoHandle) {
    std::atomic<bool> hard_mem{true};
    RpcRuntimeHooks hooks;
    hooks.hard_memory_rejected = [&hard_mem]() { return hard_mem.load(); };

    RpcServer server(MakeTestConfig(), kLocalEpoch, {"127.0.0.1", 0},
                     MakeOkHandlers(), hooks);
    ASSERT_EQ(server.Start(/*mark_ready=*/true), ErrorCode::OK);
    const uint16_t port = server.port();

    auto put_start = CallRpc<&MoonIndexRpcContract::BatchPutStart>(
        port, BatchPutStartRequest{"c1", {{"k1", 64}}, 5000});
    ASSERT_TRUE(put_start.has_value());
    EXPECT_EQ(put_start->status, ErrorCode::NO_AVAILABLE_HANDLE);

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
        CallRpc<&MoonIndexRpcContract::Ping>(port, PingRequest{"c1"})->status,
        ErrorCode::OK);

    const auto snap = server.MetricsSnapshot();
    EXPECT_EQ(
        snap.Method(RpcMethod::kBatchPutStart).rejected_mem_hard_limit_total,
        1u);
    server.Stop();
}

TEST(MoonIndexRpcServer, CrossEpochValidationRejectsMismatchedRequests) {
    std::atomic<int> end_calls{0};
    std::atomic<int> inv_calls{0};
    std::atomic<int> report_calls{0};
    std::atomic<int> apply_calls{0};

    auto handlers = MakeOkHandlers();
    handlers.batch_put_end = [&](const RpcCallContext&,
                                 const BatchPutEndRequest&) {
        ++end_calls;
        return BatchPutEndResponse{ErrorCode::OK, {}};
    };
    handlers.batch_invalidate_dfs_buckets =
        [&](const RpcCallContext&, const BatchInvalidateDfsBucketsRequest&) {
            ++inv_calls;
            return BatchInvalidateDfsBucketsResponse{ErrorCode::OK, {}};
        };
    handlers.report_bucket_summary =
        [&](const RpcCallContext&, const ReportBucketSummaryRequest& req) {
            ++report_calls;
            EXPECT_EQ(req.server_epoch, kOtherEpoch);
            EXPECT_TRUE(req.heat_samples.empty());
            EXPECT_EQ(req.eligible_count, 0u);
            return ReportBucketSummaryResponse{ErrorCode::OK, req.leader_term};
        };
    handlers.apply_eviction_policy =
        [&](const RpcCallContext&, const ApplyEvictionPolicyRequest& req) {
            ++apply_calls;
            EXPECT_EQ(req.mode, OrdinaryMode::ALL);
            EXPECT_FALSE(req.cutoff);
            return ApplyEvictionPolicyResponse{ErrorCode::OK, 1, 1, 0};
        };

    RpcServer server(MakeTestConfig(), kLocalEpoch, {"127.0.0.1", 0}, handlers);
    ASSERT_EQ(server.Start(/*mark_ready=*/true), ErrorCode::OK);
    const uint16_t port = server.port();

    auto bad_end = CallRpc<&MoonIndexRpcContract::BatchPutEndV2>(
        port, BatchPutEndV2Request{"c1", kOtherEpoch, {{"k1", 1, 0, 0}}});
    ASSERT_TRUE(bad_end.has_value());
    EXPECT_EQ(bad_end->status, ErrorCode::INVALID_WRITE);
    auto revoke = CallRpc<&MoonIndexRpcContract::BatchPutRevokeV2>(
        port, BatchPutRevokeV2Request{"c1", kOtherEpoch, {{"k1", 1, 0}}});
    ASSERT_TRUE(revoke);
    EXPECT_EQ(revoke->status, ErrorCode::INVALID_WRITE);
    EXPECT_EQ(end_calls.load(), 0);

    auto empty = Summary();
    empty.eligible_count = 0;
    empty.heat_samples.clear();
    empty.target_epoch = kOtherEpoch;
    EXPECT_EQ(CallRpc<kReport>(port, empty)->status, kUnavailable);
    EXPECT_EQ(report_calls.load(), 0);
    for (auto policy : {CutoffPolicy(), AllPolicy()}) {
        policy.target_epoch = kOtherEpoch;
        auto rejected = CallRpc<kApply>(port, policy);
        ASSERT_TRUE(rejected);
        EXPECT_EQ(rejected->status, kUnavailable);
        EXPECT_EQ(rejected->retired_count, 0u);
    }
    EXPECT_EQ(apply_calls.load(), 0);

    auto bad_inv = CallRpc<&MoonIndexRpcContract::BatchInvalidateDfsBuckets>(
        port, BatchInvalidateDfsBucketsRequest{
                  "c1", {{kLocalEpoch, 1}, {kOtherEpoch, 2}}, "enoent"});
    ASSERT_TRUE(bad_inv.has_value());
    EXPECT_EQ(bad_inv->status, ErrorCode::OK);
    EXPECT_EQ(bad_inv->results,
              (std::vector<MissingBucketVerifyStatus>{
                  MissingBucketVerifyStatus::VERIFY_UNAVAILABLE,
                  MissingBucketVerifyStatus::VERIFY_UNAVAILABLE}));
    EXPECT_EQ(inv_calls.load(), 0);

    // Empty terminal and missing-bucket calls can finish immediately.
    EXPECT_EQ(CallRpc<&MoonIndexRpcContract::BatchPutEndV2>(
                  port, BatchPutEndV2Request{})
                  ->status,
              ErrorCode::OK);
    EXPECT_EQ(CallRpc<&MoonIndexRpcContract::BatchInvalidateDfsBuckets>(
                  port, BatchInvalidateDfsBucketsRequest{"c1", {}, ""})
                  ->status,
              ErrorCode::OK);
    // Empty reports replace state and ALL selects all eligible buckets.
    empty.target_epoch = kLocalEpoch;
    EXPECT_EQ(CallRpc<kReport>(port, empty)->status, ErrorCode::OK);
    EXPECT_EQ(report_calls.load(), 1);
    auto all = CallRpc<kApply>(port, AllPolicy());
    ASSERT_TRUE(all);
    EXPECT_EQ(all->status, ErrorCode::OK);
    EXPECT_EQ(all->selected_count, 1u);
    EXPECT_EQ(all->retired_count, 1u);
    EXPECT_EQ(apply_calls.load(), 1);

    const auto snap = server.MetricsSnapshot();
    const auto& end_metrics = snap.Method(RpcMethod::kBatchPutEnd);
    EXPECT_EQ(end_metrics.rejected_epoch_mismatch_total, 2u);
    const auto& published = snap.Method(RpcMethod::kBatchPutEndV2);
    const auto& revoked = snap.Method(RpcMethod::kBatchPutRevokeV2);
    EXPECT_EQ(published.rejected_epoch_mismatch_total, 1u);
    EXPECT_EQ(revoked.rejected_epoch_mismatch_total, 1u);
    EXPECT_EQ(published.completed_total, 1u);  // Empty End.
    EXPECT_EQ(revoked.completed_total, 0u);
    const auto& reports = snap.Method(RpcMethod::kReportBucketSummary);
    const auto& policies = snap.Method(RpcMethod::kApplyEvictionPolicy);
    EXPECT_EQ(reports.rejected_epoch_mismatch_total, 1u);
    EXPECT_EQ(policies.rejected_epoch_mismatch_total, 2u);
    EXPECT_EQ(snap.Method(RpcMethod::kBatchInvalidateDfsBuckets)
                  .rejected_epoch_mismatch_total,
              1u);
    server.Stop();
}

TEST(MoonIndexRpcServer, MissingControlHandlersRejectValidRequests) {
    RpcServer server(MakeTestConfig(), kLocalEpoch, {"127.0.0.1", 0});
    ASSERT_EQ(server.Start(true), ErrorCode::OK);
    auto report = CallRpc<kReport>(server.port(), Summary());
    ASSERT_TRUE(report);
    EXPECT_EQ(report->status, kUnavailable);
    auto policy = CallRpc<kApply>(server.port(), AllPolicy());
    ASSERT_TRUE(policy);
    EXPECT_EQ(policy->status, kUnavailable);
    EXPECT_EQ(policy->retired_count, 0u);
}

TEST(MoonIndexRpcServer, RejectsMalformedControlMessagesBeforeHandlers) {
    const auto config = MakeTestConfig();
    std::atomic<int> calls{0};
    RpcServiceHandlers handlers;
    handlers.report_bucket_summary = [&](const RpcCallContext&,
                                         const ReportBucketSummaryRequest&) {
        ++calls;
        return ReportBucketSummaryResponse{ErrorCode::OK, 7};
    };
    handlers.apply_eviction_policy = [&](const RpcCallContext&,
                                         const ApplyEvictionPolicyRequest&) {
        ++calls;
        return ApplyEvictionPolicyResponse{ErrorCode::OK, 1, 1, 0};
    };
    RpcServer server(config, kLocalEpoch, {"127.0.0.1", 0}, handlers);
    ASSERT_EQ(server.Start(true), ErrorCode::OK);
    const auto port = server.port();
    auto bad_report = [&](auto mutate) {
        auto report = Summary();
        mutate(report);
        auto response = CallRpc<kReport>(port, report);
        ASSERT_TRUE(response);
        EXPECT_EQ(response->status, ErrorCode::INVALID_PARAMS);
    };
    bad_report([](auto& r) { r.server_id.clear(); });
    bad_report([](auto& r) { r.server_epoch = {}; });
    bad_report([](auto& r) { r.leader_term = 0; });
    bad_report([](auto& r) { r.report_seq = 0; });
    bad_report([](auto& r) { r.group_size = 15; });
    bad_report([](auto& r) { r.heat_samples.pop_back(); });
    bad_report([](auto& r) { r.heat_samples = {10, 20}; });
    bad_report([](auto& r) { r.heat_samples = {121, 10}; });
    auto bad_policy = [&](auto mutate) {
        auto policy = CutoffPolicy();
        mutate(policy);
        auto response = CallRpc<kApply>(port, policy);
        ASSERT_TRUE(response);
        EXPECT_EQ(response->status, ErrorCode::INVALID_PARAMS);
        EXPECT_EQ(response->retired_count, 0u);
    };
    bad_policy([](auto& r) { r.round_id = 0; });
    bad_policy([](auto& r) { r.max_snapshot_age_ms = 0; });
    bad_policy([](auto& r) { r.mode = static_cast<OrdinaryMode>(99); });
    bad_policy([](auto& r) { r.mode = OrdinaryMode::ALL; });
    bad_policy([](auto& r) { r.cutoff.reset(); });
    bad_policy([](auto& r) { r.cutoff->local_rank = 0; });
    bad_policy([](auto& r) { r.cutoff->boundary_epoch = {}; });
    EXPECT_EQ(calls.load(), 0);
    const auto snap = server.MetricsSnapshot();
    const auto& reports = snap.Method(RpcMethod::kReportBucketSummary);
    const auto& policies = snap.Method(RpcMethod::kApplyEvictionPolicy);
    EXPECT_EQ(reports.rejected_invalid_params_total, 8u);
    EXPECT_EQ(policies.rejected_invalid_params_total, 7u);
}

TEST(MoonIndexRpcServer, FullControlQueueAndLeaseLossBeforeDequeue) {
    auto config = MakeTestConfig();
    config.control_queue_size = 1;
    std::promise<void> entered;
    std::promise<void> release;
    const auto gate = release.get_future().share();
    std::atomic<bool> leased{true};
    std::atomic<int> policy_calls{0};
    RpcRuntimeHooks hooks;
    hooks.lease_valid = [&] { return leased.load(); };
    RpcServiceHandlers handlers;
    handlers.report_bucket_summary = [&](const RpcCallContext&,
                                         const ReportBucketSummaryRequest&) {
        entered.set_value();
        EXPECT_EQ(gate.wait_for(5s), std::future_status::ready);
        return ReportBucketSummaryResponse{ErrorCode::OK, 7};
    };
    handlers.apply_eviction_policy = [&](const RpcCallContext&,
                                         const ApplyEvictionPolicyRequest&) {
        ++policy_calls;
        return ApplyEvictionPolicyResponse{ErrorCode::OK, 1, 1, 0};
    };
    RpcServer server(config, kLocalEpoch, {"127.0.0.1", 0}, handlers, hooks);
    ASSERT_EQ(server.Start(true), ErrorCode::OK);
    const auto port = server.port();
    auto running = std::async(std::launch::async, [port] {
        return CallRpc<kReport>(port, Summary());
    });
    ASSERT_EQ(entered.get_future().wait_for(2s), std::future_status::ready);
    auto queued = std::async(std::launch::async, [port] {
        return CallRpc<kApply>(port, AllPolicy());
    });
    const auto full = [&] {
        return server.MetricsSnapshot().queues.control_queue_depth == 1;
    };
    ASSERT_TRUE(WaitUntil(full, 2s));
    auto report = CallRpc<kReport>(port, Summary());
    auto policy = CallRpc<kApply>(port, CutoffPolicy());
    leased.store(false);
    release.set_value();
    ASSERT_TRUE(running.get().has_value());
    auto late = queued.get();
    ASSERT_TRUE(report);
    ASSERT_TRUE(policy);
    ASSERT_TRUE(late);
    EXPECT_EQ(report->status, kUnavailable);
    EXPECT_EQ(policy->status, kUnavailable);
    EXPECT_EQ(late->status, kUnavailable);
    EXPECT_EQ(policy_calls.load(), 0);
    const auto snap = server.MetricsSnapshot();
    const auto& reports = snap.Method(RpcMethod::kReportBucketSummary);
    const auto& policies = snap.Method(RpcMethod::kApplyEvictionPolicy);
    EXPECT_EQ(reports.rejected_queue_full_total, 1u);
    EXPECT_EQ(policies.rejected_queue_full_total, 1u);
    EXPECT_EQ(policies.rejected_unavailable_total, 1u);
}

TEST(MoonIndexRpcServer, SharedTerminalQueueCountsOnlyRejectedMethod) {
    auto config = MakeTestConfig();
    config.write_end_pool_threads = 1;
    config.write_end_queue_size = 1;
    std::promise<void> entered, release;
    auto gate = release.get_future().share();
    auto handlers = MakeOkHandlers();
    handlers.batch_put_end = [&](const RpcCallContext&,
                                 const BatchPutEndRequest& req) {
        if (req.items.front().action == PutAction::END) {
            entered.set_value();
            EXPECT_EQ(gate.wait_for(5s), std::future_status::ready);
        }
        return BatchPutEndResponse{ErrorCode::OK, {ErrorCode::OK}};
    };
    RpcServer server(config, kLocalEpoch, {"127.0.0.1", 0}, handlers);
    ASSERT_EQ(server.Start(true), ErrorCode::OK);
    const auto port = server.port();
    using Wire = MoonIndexRpcContract;
    auto running = std::async(std::launch::async, [port] {
        return CallRpc<&Wire::BatchPutEndV2>(
            port, BatchPutEndV2Request{"c1", kLocalEpoch, {{"a", 1, 0, 0}}});
    });
    ASSERT_EQ(entered.get_future().wait_for(2s), std::future_status::ready);
    auto revoke = [port] {
        return CallRpc<&Wire::BatchPutRevokeV2>(
            port, BatchPutRevokeV2Request{"c1", kLocalEpoch, {{"b", 2, 0}}});
    };
    auto queued = std::async(std::launch::async, revoke);
    auto full = [&] {
        return server.MetricsSnapshot().queues.write_end_queue_depth == 1;
    };
    ASSERT_TRUE(WaitUntil(full, 2s));
    auto rejected = revoke();
    auto read = CallRpc<&Wire::BatchExistKey>(
        port, BatchExistKeyRequest{"c1", {"k"}, 5000});
    auto start = CallRpc<&Wire::BatchPutStart>(
        port, BatchPutStartRequest{"c1", {{"k", 64}}, 5000});
    release.set_value();
    auto end = running.get();
    auto accepted = queued.get();
    ASSERT_TRUE(rejected && read && start && end && accepted);
    EXPECT_EQ(rejected->status, kUnavailable);
    EXPECT_EQ(read->status, ErrorCode::OK);
    EXPECT_EQ(start->status, ErrorCode::OK);
    EXPECT_EQ(end->status, ErrorCode::OK);
    EXPECT_EQ(accepted->status, ErrorCode::OK);

    const auto snap = server.MetricsSnapshot();
    const auto& published = snap.Method(RpcMethod::kBatchPutEndV2);
    const auto& revoked = snap.Method(RpcMethod::kBatchPutRevokeV2);
    const auto& both = snap.Method(RpcMethod::kBatchPutEnd);
    EXPECT_EQ(published.rejected_queue_full_total, 0u);
    EXPECT_EQ(revoked.rejected_queue_full_total, 1u);
    EXPECT_EQ(both.rejected_queue_full_total, 1u);
    EXPECT_EQ(published.completed_total, 1u);
    EXPECT_EQ(revoked.completed_total, 1u);
    EXPECT_EQ(both.accepted_total, 2u);
    EXPECT_GT(published.handler_exec.max_us, 0u);
    EXPECT_GT(revoked.queue_wait.max_us, 0u);
}

TEST(MoonIndexRpcServer, V2ActionsAndInvalidPositionsStayIsolated) {
    auto handlers = MakeOkHandlers();
    std::atomic<int> calls{0};
    handlers.batch_put_end = [&](const RpcCallContext&,
                                 const BatchPutEndRequest& req) {
        const auto& item = req.items.at(0);
        EXPECT_EQ(req.items.size(), 1u);
        EXPECT_EQ(req.client_id, "c1");
        EXPECT_EQ(item.server_epoch, kLocalEpoch);
        EXPECT_EQ(item.bucket_id, 7u);
        EXPECT_EQ(item.offset, 4096u);
        if (++calls == 1) {
            EXPECT_EQ(item.action, PutAction::END);
            EXPECT_EQ(item.object_checksum, 0u);
        } else {
            EXPECT_EQ(item.action, PutAction::REVOKE);
            EXPECT_FALSE(item.object_checksum);
        }
        return BatchPutEndResponse{ErrorCode::OK, {ErrorCode::OK}};
    };
    auto config = MakeTestConfig();
    RpcServer server(config, kLocalEpoch, {"127.0.0.1", 0}, handlers);
    ASSERT_EQ(server.Start(true), ErrorCode::OK);
    server.SetServingState(ServingState::DRAINING);
    using Contract = MoonIndexRpcContract;
    auto end = CallRpc<&Contract::BatchPutEndV2>(
        server.port(),
        BatchPutEndV2Request{"c1",
                             kLocalEpoch,
                             {{"bad-id", 0, 0, 0},
                              {"ok", 7, 4096, 0},
                              {"unaligned", 7, 1, 0},
                              {"past-end", 7, config.bucket_capacity, 0}}});
    ASSERT_TRUE(end);
    const auto bad = ErrorCode::INVALID_PARAMS;
    EXPECT_EQ(end->key_status, (std::vector{bad, ErrorCode::OK, bad, bad}));
    auto revoke = CallRpc<&Contract::BatchPutRevokeV2>(
        server.port(),
        BatchPutRevokeV2Request{"c1", kLocalEpoch, {{"ok", 7, 4096}}});
    ASSERT_TRUE(revoke);
    EXPECT_EQ(revoke->key_status, (std::vector{ErrorCode::OK}));
    auto zero = CallRpc<&Contract::BatchPutRevokeV2>(
        server.port(), BatchPutRevokeV2Request{"c1", {}, {{"ok", 7, 4096}}});
    ASSERT_TRUE(zero);
    EXPECT_EQ(zero->status, bad);
    EXPECT_EQ(calls.load(), 2);
    const auto snap = server.MetricsSnapshot();
    const auto& published = snap.Method(RpcMethod::kBatchPutEndV2);
    const auto& revoked = snap.Method(RpcMethod::kBatchPutRevokeV2);
    EXPECT_EQ(published.completed_total, 1u);
    EXPECT_EQ(revoked.completed_total, 1u);
    EXPECT_EQ(published.rejected_invalid_params_total, 0u);
    EXPECT_EQ(revoked.rejected_invalid_params_total, 1u);
}

TEST(MoonIndexRpcServer, ParameterValidationAndQueueTimeoutPruning) {
    auto config = MakeTestConfig();
    config.max_read_batch_keys = 2;
    config.read_pool_threads = 1;
    config.read_pool_queue_size = 2;

    BlockingGate read_gate;
    std::atomic<int> get_handler_calls{0};
    auto handlers = MakeOkHandlers();
    handlers.batch_get_replica_list =
        [&read_gate, &get_handler_calls](
            const RpcCallContext&, const BatchGetReplicaListRequest& req) {
            ++get_handler_calls;
            read_gate.EnterAndWait();
            BatchGetReplicaListResponse resp;
            resp.status = ErrorCode::OK;
            resp.read_protection_window_ms = 25000;
            resp.items.resize(req.keys.size());
            return resp;
        };

    RpcServer server(config, kLocalEpoch, {"127.0.0.1", 0}, handlers);
    ASSERT_EQ(server.Start(/*mark_ready=*/true), ErrorCode::OK);
    const uint16_t port = server.port();

    EXPECT_EQ(CallRpc<&MoonIndexRpcContract::BatchPutStart>(
                  port, BatchPutStartRequest{"c1", {}, 5000})
                  ->status,
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(CallRpc<&MoonIndexRpcContract::BatchGetReplicaList>(
                  port, BatchGetReplicaListRequest{"c1", {}, 5000})
                  ->status,
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(CallRpc<&MoonIndexRpcContract::BatchGetReplicaList>(
                  port, BatchGetReplicaListRequest{"c1", {""}, 5000})
                  ->status,
              ErrorCode::INVALID_PARAMS);
    // A legacy configured limit of two must not reject larger batches.
    auto flags = CallRpc<&MoonIndexRpcContract::BatchExistKey>(
        port, BatchExistKeyRequest{"c1", {"a", "b", "c"}, 5000});
    ASSERT_TRUE(flags.has_value());
    EXPECT_EQ(flags->status, ErrorCode::OK);
    EXPECT_EQ(flags->exists.size(), 3u);
    EXPECT_EQ(CallRpc<&MoonIndexRpcContract::BatchExistKey>(
                  port,
                  BatchExistKeyRequest{
                      "c1", {std::string(kMaxObjectKeyLength + 1, 'x')}, 5000})
                  ->status,
              ErrorCode::INVALID_PARAMS);

    // Block single read worker, queue a short-budget request, let it expire.
    auto first = std::async(std::launch::async, [port]() {
        return CallRpc<&MoonIndexRpcContract::BatchGetReplicaList>(
            port, BatchGetReplicaListRequest{"c1", {"a", "b", "c"}, 0});
    });
    ASSERT_TRUE(read_gate.WaitUntilEntered(1, 5000ms));

    auto second = std::async(std::launch::async, [port]() {
        return CallRpc<&MoonIndexRpcContract::BatchGetReplicaList>(
            port, BatchGetReplicaListRequest{"c1", {"k2"}, 20});
    });
    ASSERT_TRUE(WaitUntil(
        [&]() { return server.MetricsSnapshot().queues.read_queue_depth == 1; },
        5000ms));
    std::this_thread::sleep_for(50ms);
    read_gate.Release();

    auto r1 = first.get();
    auto r2 = second.get();
    ASSERT_TRUE(r1.has_value());
    ASSERT_TRUE(r2.has_value());
    EXPECT_EQ(r1->status, ErrorCode::OK);
    EXPECT_EQ(r1->items.size(), 3u);
    EXPECT_EQ(r2->status, ErrorCode::DFS_NETWORK_TIMEOUT);
    EXPECT_EQ(get_handler_calls.load(), 1);

    const auto snap = server.MetricsSnapshot();
    EXPECT_EQ(
        snap.Method(RpcMethod::kBatchGetReplicaList).expired_in_queue_total,
        1u);
    EXPECT_EQ(snap.Method(RpcMethod::kBatchGetReplicaList)
                  .rejected_invalid_params_total,
              2u);
    EXPECT_GT(snap.Method(RpcMethod::kBatchGetReplicaList).queue_wait.max_us,
              0u);
    server.Stop();
}

TEST(MoonIndexRpcServer, TerminalTotalIncludesLegacyAndBothWireHistograms) {
    RpcMetrics metrics;
    metrics.RecordCompleted(RpcMethod::kBatchPutEnd, 1, 2, 3);
    metrics.RecordCompleted(RpcMethod::kBatchPutEndV2, 10, 20, 30);
    metrics.RecordCompleted(RpcMethod::kBatchPutRevokeV2, 100, 200, 300);
    const auto snap = metrics.Snapshot();
    const auto& both = snap.Method(RpcMethod::kBatchPutEnd);
    EXPECT_EQ(both.completed_total, 3u);
    EXPECT_EQ(both.queue_wait.sum_us, 111u);
    EXPECT_EQ(both.handler_exec.sum_us, 222u);
    EXPECT_EQ(both.total.sum_us, 333u);
    EXPECT_EQ(both.total.max_us, 300u);
    EXPECT_EQ(both.total.buckets[0], 1u);
    EXPECT_EQ(both.total.buckets[1], 1u);
    EXPECT_EQ(both.total.buckets[5], 1u);
    EXPECT_EQ(snap.Method(RpcMethod::kBatchPutEndV2).total.sum_us, 30u);
    EXPECT_EQ(snap.Method(RpcMethod::kBatchPutRevokeV2).total.sum_us, 300u);
    EXPECT_EQ(metrics.Snapshot().Method(RpcMethod::kBatchPutEnd).total.count,
              3u);
}

TEST(MoonIndexRpcServer, StagedLatencyMetricsAndSafeStopWithQueuedWork) {
    RpcMetrics metrics;
    metrics.RecordCompleted(RpcMethod::kBatchGetReplicaList, 10, 20, 30);
    metrics.RecordCompleted(RpcMethod::kBatchGetReplicaList, 50, 100, 150);
    metrics.RecordCompleted(RpcMethod::kBatchGetReplicaList, 1000, 2000, 3000);
    const auto msnap = metrics.Snapshot();
    const auto& total = msnap.Method(RpcMethod::kBatchGetReplicaList).total;
    EXPECT_EQ(total.count, 3u);
    EXPECT_EQ(total.max_us, 3000u);
    EXPECT_NEAR(total.AverageUs(), 1060.0, 1e-6);
    EXPECT_GE(total.PercentileUpperBoundUs(0.99), 3000u);
    EXPECT_LE(total.PercentileUpperBoundUs(0.999), 4096u);

    auto config = MakeTestConfig();
    config.read_pool_threads = 1;
    config.read_pool_queue_size = 2;

    BlockingGate gate;
    auto handlers = MakeOkHandlers();
    handlers.batch_get_replica_list =
        [&gate](const RpcCallContext&, const BatchGetReplicaListRequest& req) {
            gate.EnterAndWait();
            BatchGetReplicaListResponse resp;
            resp.status = ErrorCode::OK;
            resp.read_protection_window_ms = 25000;
            resp.items.resize(req.keys.size());
            return resp;
        };

    RpcServer server(config, kLocalEpoch, {"127.0.0.1", 0}, handlers);
    ASSERT_EQ(server.Start(/*mark_ready=*/true), ErrorCode::OK);
    const uint16_t port = server.port();

    auto in_flight = std::async(std::launch::async, [port]() {
        return CallRpc<&MoonIndexRpcContract::BatchGetReplicaList>(
            port, BatchGetReplicaListRequest{"c1", {"k1"}, 0});
    });
    ASSERT_TRUE(gate.WaitUntilEntered(1, 5000ms));

    auto queued = std::async(std::launch::async, [port]() {
        return CallRpc<&MoonIndexRpcContract::BatchGetReplicaList>(
            port, BatchGetReplicaListRequest{"c1", {"k2"}, 0});
    });
    ASSERT_TRUE(WaitUntil(
        [&]() { return server.MetricsSnapshot().queues.read_queue_depth == 1; },
        5000ms));

    auto stopper = std::async(std::launch::async, [&]() { server.Stop(); });
    // Wait briefly so Stop() cancels queued work and waits on in-flight task.
    std::this_thread::sleep_for(30ms);
    gate.Release();
    stopper.get();

    auto r1 = in_flight.get();
    auto r2 = queued.get();
    if (r1.has_value()) {
        EXPECT_EQ(r1->status, ErrorCode::OK);
    }
    if (r2.has_value()) {
        EXPECT_EQ(r2->status, ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
}

TEST(MoonIndexReadGroups, BusyHomeFullDrainAndCancel) {
    for (bool cancel : {false, true}) {
        auto cfg = MakeTestConfig();
        cfg.read_pool_groups = 2;
        cfg.read_pool_queue_size = 3;
        std::promise<void> release;
        auto go = release.get_future().share();
        std::atomic<int> ran{0}, cancelled{0};
        std::promise<void> first, second;
        ReadGroups groups(cfg);
        ASSERT_TRUE(groups.Start());
        auto slow = [&](std::promise<void>& started) {
            return BoundedWorkerPool::Task{
                [&](uint32_t) {
                    started.set_value();
                    go.wait_for(5s);
                },
                [] {}};
        };
        // First task occupies the caller's home group; the second must spill
        // over to the other group because each group has width 1.
        ASSERT_TRUE(groups.TryEnqueue(slow(first)));
        ASSERT_EQ(first.get_future().wait_for(2s), std::future_status::ready);
        ASSERT_TRUE(groups.TryEnqueue(slow(second)));
        ASSERT_EQ(second.get_future().wait_for(2s), std::future_status::ready);
        auto task = [&] {
            return BoundedWorkerPool::Task{
                [&](uint32_t) { ++ran; },
                [&] {
                    if (++cancelled == 3) release.set_value();
                }};
        };
        for (int i = 0; i < 3; ++i) ASSERT_TRUE(groups.TryEnqueue(task()));
        auto rejected = task();
        ASSERT_FALSE(groups.TryEnqueue(std::move(rejected)));
        EXPECT_TRUE(rejected.run && rejected.cancel);
        EXPECT_EQ(groups.QueueDepth(), 3u);
        EXPECT_EQ(groups.InFlight(), 2u);
        if (!cancel) release.set_value();
        groups.Stop(cancel);
        EXPECT_EQ(ran.load(), cancel ? 0 : 3);
        EXPECT_EQ(cancelled.load(), cancel ? 3 : 0);
        EXPECT_EQ(groups.InFlight() + groups.QueueDepth(), 0u);
        EXPECT_FALSE(groups.TryEnqueue(std::move(rejected)));
        EXPECT_TRUE(rejected.run && rejected.cancel);
    }
}

TEST(MoonIndexPackedRpc, RequiresHandlersAndNonZeroByteLimit) {
    auto config = MakeTestConfig();
    auto legacy_only = MakeOkHandlers();
    RpcServer missing(config, kLocalEpoch, {"127.0.0.1", 0, true},
                      legacy_only);
    EXPECT_EQ(missing.Start(/*mark_ready=*/true), ErrorCode::INVALID_PARAMS);

    auto packed_ready = legacy_only;
    packed_ready.packed_batch_put_start =
        [](const RpcCallContext&, const packed::Owned<packed::Start>&) {
            return BatchPutStartResponse{ErrorCode::OK, 4096, {}, {}};
        };
    packed_ready.packed_batch_put_end =
        [](const RpcCallContext&, const packed::Owned<packed::Terminal>& req) {
            return BatchPutEndResponse{
                ErrorCode::OK, std::vector(req.items.size(), ErrorCode::OK)};
        };
    packed_ready.packed_batch_get_replica_list =
        [](const RpcCallContext&, const packed::Owned<packed::Read>& req) {
            BatchGetReplicaListResponse resp;
            resp.status = ErrorCode::OK;
            resp.items.resize(req.keys.size());
            return resp;
        };
    packed_ready.packed_batch_exist_key =
        [](const RpcCallContext&, const packed::Owned<packed::Read>& req) {
            return BatchExistKeyResponse{
                ErrorCode::OK, std::vector<uint8_t>(req.keys.size(), 1)};
        };
    auto missing_legacy = packed_ready;
    missing_legacy.batch_get_replica_list = {};
    RpcServer no_legacy(config, kLocalEpoch, {"127.0.0.1", 0, true},
                        missing_legacy);
    EXPECT_EQ(no_legacy.Start(/*mark_ready=*/true), ErrorCode::INVALID_PARAMS);

    RpcServerOptions bad_limit{"127.0.0.1", 0, true, 0};
    RpcServer zero_limit(config, kLocalEpoch, bad_limit, packed_ready);
    EXPECT_EQ(zero_limit.Start(/*mark_ready=*/true), ErrorCode::INVALID_PARAMS);
}

TEST(MoonIndexPackedRpc, FallbackUsesLegacyHandlers) {
    auto config = MakeTestConfig();
    std::atomic<int> legacy_calls{0}, packed_calls{0};
    auto handlers = MakeOkHandlers();
    handlers.batch_get_replica_list =
        [&](const RpcCallContext&, const BatchGetReplicaListRequest& req) {
            ++legacy_calls;
            BatchGetReplicaListResponse resp;
            resp.status = ErrorCode::OK;
            resp.items.resize(req.keys.size());
            return resp;
        };
    handlers.packed_batch_get_replica_list =
        [&](const RpcCallContext&, const packed::Owned<packed::Read>& req) {
            ++packed_calls;
            BatchGetReplicaListResponse resp;
            resp.status = ErrorCode::OK;
            resp.items.resize(req.keys.size());
            return resp;
        };
    RpcServer server(config, kLocalEpoch, {"127.0.0.1", 0, false}, handlers);
    ASSERT_EQ(server.Start(/*mark_ready=*/true), ErrorCode::OK);
    auto res = CallRpc<&MoonIndexRpcContract::BatchGetReplicaList>(
        server.port(), BatchGetReplicaListRequest{"c1", {"k1"}, 5000});
    ASSERT_TRUE(res.has_value());
    EXPECT_EQ(res->status, ErrorCode::OK);
    EXPECT_EQ(legacy_calls.load(), 1);
    EXPECT_EQ(packed_calls.load(), 0);
    server.Stop();
}

TEST(MoonIndexPackedRpc, OwnershipMoveCancelAndLengthErrors) {
    using Batch = packed::Owned<packed::Read>;
    static_assert(!std::is_copy_constructible_v<Batch>);
    static_assert(std::is_nothrow_move_constructible_v<Batch>);
    static_assert(std::is_nothrow_move_assignable_v<Batch>);

    std::vector<std::string> ref;
    for (int i = 0; i < 64; ++i) {
        std::string key(i % 19 + 1, '\0');
        for (size_t j = 1; j < key.size(); ++j) {
            key[j] = static_cast<char>((i * 31 + j) & 0xff);
        }
        ref.push_back(std::move(key));
    }
    auto source = ref;
    packed::Read wire{"c1", {}, 5000};
    for (auto& k : source) wire.keys.push_back(k);
    Batch first(std::move(wire));
    const char* const buf = first.Data();
    ASSERT_NE(buf, nullptr);
    for (auto& k : source) std::fill(k.begin(), k.end(), 'x');

    Batch moved(std::move(first));
    EXPECT_EQ(moved.Data(), buf);
    EXPECT_TRUE(first.keys.empty());
    EXPECT_EQ(first.Data(), nullptr);
    auto q = std::make_shared<Batch>(std::move(moved));
    EXPECT_EQ(q->Data(), buf);
    std::weak_ptr<Batch> weak = q;

    BoundedWorkerPool pool(1, 2);
    ASSERT_TRUE(pool.Start());
    std::promise<void> started, release, cancelled;
    auto go = release.get_future();
    ASSERT_TRUE(pool.TryEnqueue({[&](uint32_t) {
                                     started.set_value();
                                     go.wait_for(5s);
                                 },
                                 {}}));
    ASSERT_EQ(started.get_future().wait_for(2s), std::future_status::ready);
    ASSERT_TRUE(pool.TryEnqueue({[](uint32_t) { FAIL(); },
                                 [q, &ref, &cancelled] {
                                     ASSERT_EQ(q->keys.size(), ref.size());
                                     for (size_t i = 0; i < ref.size(); ++i) {
                                         EXPECT_EQ(q->keys[i], ref[i]);
                                     }
                                     cancelled.set_value();
                                 }}));
    q.reset();
    EXPECT_FALSE(weak.expired());
    auto stopper = std::async(std::launch::async, [&] { pool.Stop(true); });
    ASSERT_EQ(cancelled.get_future().wait_for(5s), std::future_status::ready);
    release.set_value();
    stopper.get();
    EXPECT_TRUE(weak.expired());

    size_t out = 0;
    const size_t max_size = std::numeric_limits<size_t>::max();
    EXPECT_TRUE(packed::CheckedAddKeyBytes(max_size - 1, 1, max_size, &out));
    EXPECT_EQ(out, max_size);
    EXPECT_FALSE(packed::CheckedAddKeyBytes(max_size - 1, 2, max_size, &out));
    EXPECT_TRUE(packed::CheckedAddKeyBytes(4, 1, 5, &out));
    EXPECT_EQ(out, 5u);
    EXPECT_FALSE(packed::CheckedAddKeyBytes(4, 2, 5, &out));

    packed::Read over_limit;
    over_limit.keys = {"abcdef"};
    EXPECT_THROW((Batch(std::move(over_limit), 5)), std::length_error);
}

TEST(MoonIndexPackedRpc, QueueWaitExcludesPreEnqueueDelayAndKeepsDeadline) {
    auto config = MakeTestConfig();
    config.read_pool_threads = 1;
    config.read_pool_queue_size = 4;
    std::atomic<int> delay_next{1};
    auto hooks = RpcRuntimeHooks{
        .lease_valid =
            [&] {
                if (delay_next.exchange(0) == 1) {
                    std::this_thread::sleep_for(40ms);
                }
                return true;
            },
    };
    auto handlers = MakeOkHandlers();
    handlers.packed_batch_get_replica_list =
        [](const RpcCallContext&, const packed::Owned<packed::Read>& req) {
            BatchGetReplicaListResponse resp;
            resp.status = ErrorCode::OK;
            resp.items.resize(req.keys.size());
            return resp;
        };
    RpcDispatcher dispatcher(config, kLocalEpoch, handlers, hooks);
    ASSERT_EQ(dispatcher.Start(), ErrorCode::OK);
    dispatcher.SetServingState(ServingState::READY);

    // 1. Pre-enqueue delay must appear in total latency, not queue_wait.
    std::promise<BatchGetReplicaListResponse> first_reply;
    dispatcher.DispatchPackedBatchGetReplicaList(
        packed::Read{"c1", {"k1"}, 0}, packed::kDefaultMaxPackedBatchKeyBytes,
        [&](BatchGetReplicaListResponse resp) {
            first_reply.set_value(std::move(resp));
        });
    const auto r1 = first_reply.get_future().get();
    EXPECT_EQ(r1.status, ErrorCode::OK);
    const auto m1 =
        dispatcher.MetricsSnapshot().Method(RpcMethod::kBatchGetReplicaList);
    EXPECT_GE(m1.total.max_us, 30000u);
    EXPECT_LT(m1.queue_wait.max_us, 20000u);

    // 2. Pre-enqueue delay still consumes the original RPC timeout budget.
    delay_next.store(1);
    std::promise<BatchGetReplicaListResponse> second_reply;
    dispatcher.DispatchPackedBatchGetReplicaList(
        packed::Read{"c1", {"k2"}, 20}, packed::kDefaultMaxPackedBatchKeyBytes,
        [&](BatchGetReplicaListResponse resp) {
            second_reply.set_value(std::move(resp));
        });
    const auto r2 = second_reply.get_future().get();
    EXPECT_EQ(r2.status, ErrorCode::DFS_NETWORK_TIMEOUT);
    const auto m2 =
        dispatcher.MetricsSnapshot().Method(RpcMethod::kBatchGetReplicaList);
    EXPECT_EQ(m2.expired_in_queue_total, 1u);
    EXPECT_LT(m2.queue_wait.max_us, 20000u);
    dispatcher.Stop();
}

TEST(MoonIndexPackedRpc, ValidationThresholdFallbackMixedEndAndAdmission) {
    using Contract = MoonIndexRpcContract;
    auto config = MakeTestConfig();
    config.read_pool_groups = 2;
    std::atomic<bool> hard_reject{false};
    std::atomic<int> legacy_starts{0}, packed_starts{0};
    std::atomic<int> legacy_ends{0}, packed_ends{0};
    std::atomic<int> legacy_gets{0}, packed_gets{0};
    std::atomic<int> legacy_exists{0}, packed_exists{0};
    std::vector<std::string> seen_end_keys;
    std::vector<PutAction> seen_actions;
    std::mutex mu;

    RpcServiceHandlers handlers;
    auto start_impl = [&](const auto& req) {
        BatchPutStartResponse resp{ErrorCode::OK, 4096, {}, {}};
        resp.key_status.assign(req.items.size(), ErrorCode::OK);
        for (size_t i = 0; i < req.items.size(); ++i) {
            if (req.items[i].key.empty() ||
                req.items[i].key.size() > kMaxObjectKeyLength) {
                for (size_t j = i; j < req.items.size(); ++j) {
                    resp.key_status[j] = ErrorCode::INVALID_PARAMS;
                }
                break;
            }
            resp.allocated_items.push_back(BatchPutStartResult{
                static_cast<uint32_t>(i), kLocalEpochStr, 1,
                static_cast<uint64_t>(i) * 4096, req.items[i].object_size, 4096,
                100});
        }
        return resp;
    };
    handlers.batch_put_start = [&](const RpcCallContext&,
                                   const BatchPutStartRequest& req) {
        ++legacy_starts;
        return start_impl(req);
    };
    handlers.packed_batch_put_start =
        [&](const RpcCallContext&, const packed::Owned<packed::Start>& req) {
            ++packed_starts;
            return start_impl(req);
        };
    auto end_impl = [&](const auto& req) {
        std::lock_guard<std::mutex> lock(mu);
        seen_end_keys.clear();
        seen_actions.clear();
        for (const auto& item : req.items) {
            seen_end_keys.emplace_back(item.key);
            seen_actions.push_back(item.action);
        }
        return BatchPutEndResponse{
            ErrorCode::OK, std::vector(req.items.size(), ErrorCode::OK)};
    };
    handlers.batch_put_end = [&](const RpcCallContext&,
                                 const BatchPutEndRequest& req) {
        ++legacy_ends;
        return end_impl(req);
    };
    handlers.packed_batch_put_end =
        [&](const RpcCallContext&, const packed::Owned<packed::Terminal>& req) {
            ++packed_ends;
            return end_impl(req);
        };
    auto get_impl = [&](const auto& req) {
        BatchGetReplicaListResponse resp;
        resp.status = ErrorCode::OK;
        resp.read_protection_window_ms = 25000;
        resp.items.resize(req.keys.size());
        for (auto& item : resp.items) {
            item.status = ErrorCode::OK;
            item.file_path = kLocalEpochStr;
            item.shard_idx = 1;
        }
        return resp;
    };
    handlers.batch_get_replica_list =
        [&](const RpcCallContext&, const BatchGetReplicaListRequest& req) {
            ++legacy_gets;
            return get_impl(req);
        };
    handlers.packed_batch_get_replica_list =
        [&](const RpcCallContext&, const packed::Owned<packed::Read>& req) {
            ++packed_gets;
            return get_impl(req);
        };
    handlers.batch_exist_key = [&](const RpcCallContext&,
                                   const BatchExistKeyRequest& req) {
        ++legacy_exists;
        return BatchExistKeyResponse{
            ErrorCode::OK, std::vector<uint8_t>(req.keys.size(), 1)};
    };
    handlers.packed_batch_exist_key =
        [&](const RpcCallContext&, const packed::Owned<packed::Read>& req) {
            ++packed_exists;
            return BatchExistKeyResponse{
                ErrorCode::OK, std::vector<uint8_t>(req.keys.size(), 1)};
        };

    // Threshold 100000 B: exact fit stays packed; 100001 B falls back to legacy.
    RpcServerOptions opts{"127.0.0.1", 0, true, 100000};
    RpcServer server(config, kLocalEpoch, opts, handlers,
                     {[] { return true; },
                      [&] { return hard_reject.load(); }});
    ASSERT_EQ(server.Start(/*mark_ready=*/true), ErrorCode::OK);
    const uint16_t port = server.port();

    const std::string bin_key("k\0bin\0end", 9);
    const std::string one_byte("z");
    const std::string max_key(kMaxObjectKeyLength, 'm');
    const std::string exact_fill(100000 - kMaxObjectKeyLength, 'e');
    const std::string over_fill(100001 - kMaxObjectKeyLength, 'o');
    const std::string too_long_key(kMaxObjectKeyLength + 1, 'x');

    // Valid binary, 1 B, and 65535 B keys succeed on the packed path.
    auto start_ok = CallRpc<&Contract::BatchPutStart>(
        port, BatchPutStartRequest{
                  "c1", {{one_byte, 4}, {bin_key, 8}, {max_key, 16}}, 5000});
    ASSERT_TRUE(start_ok.has_value());
    EXPECT_EQ(start_ok->status, ErrorCode::OK);
    EXPECT_EQ(start_ok->allocated_items.size(), 3u);

    auto get_ok = CallRpc<&Contract::BatchGetReplicaList>(
        port,
        BatchGetReplicaListRequest{"c1", {one_byte, bin_key, max_key}, 5000});
    ASSERT_TRUE(get_ok.has_value());
    EXPECT_EQ(get_ok->status, ErrorCode::OK);
    EXPECT_EQ(get_ok->items.size(), 3u);

    auto exist_ok = CallRpc<&Contract::BatchExistKey>(
        port, BatchExistKeyRequest{"c1", {one_byte, bin_key, max_key}, 5000});
    ASSERT_TRUE(exist_ok.has_value());
    EXPECT_EQ(exist_ok->status, ErrorCode::OK);
    EXPECT_EQ(exist_ok->exists, (std::vector<uint8_t>{1, 1, 1}));

    // Exact threshold (100000 B) stays on the packed path for all 5 routes.
    EXPECT_EQ(
        CallRpc<&Contract::BatchPutStart>(
            port,
            BatchPutStartRequest{"c1", {{max_key, 4}, {exact_fill, 4}}, 5000})
            ->status,
        ErrorCode::OK);
    EXPECT_EQ(
        CallRpc<&Contract::BatchGetReplicaList>(
            port, BatchGetReplicaListRequest{"c1", {max_key, exact_fill}, 5000})
            ->status,
        ErrorCode::OK);
    EXPECT_EQ(CallRpc<&Contract::BatchExistKey>(
                  port, BatchExistKeyRequest{"c1", {max_key, exact_fill}, 5000})
                  ->status,
              ErrorCode::OK);
    EXPECT_EQ(
        CallRpc<&Contract::BatchPutEndV2>(
            port, BatchPutEndV2Request{
                      "c1",
                      kLocalEpoch,
                      {{max_key, 1, 0, 0}, {exact_fill, 1, 4096, 0}}})
            ->status,
        ErrorCode::OK);
    EXPECT_EQ(
        CallRpc<&Contract::BatchPutRevokeV2>(
            port, BatchPutRevokeV2Request{
                      "c1",
                      kLocalEpoch,
                      {{max_key, 1, 0}, {exact_fill, 1, 4096}}})
            ->status,
        ErrorCode::OK);
    EXPECT_EQ(packed_starts.load(), 2);
    EXPECT_EQ(packed_gets.load(), 2);
    EXPECT_EQ(packed_exists.load(), 2);
    EXPECT_EQ(packed_ends.load(), 2);
    EXPECT_EQ(legacy_starts.load(), 0);
    EXPECT_EQ(legacy_gets.load(), 0);
    EXPECT_EQ(legacy_exists.load(), 0);
    EXPECT_EQ(legacy_ends.load(), 0);

    // Over threshold (100001 B) falls back to legacy owning requests cleanly.
    EXPECT_EQ(
        CallRpc<&Contract::BatchPutStart>(
            port,
            BatchPutStartRequest{"c1", {{max_key, 4}, {over_fill, 4}}, 5000})
            ->status,
        ErrorCode::OK);
    EXPECT_EQ(
        CallRpc<&Contract::BatchGetReplicaList>(
            port, BatchGetReplicaListRequest{"c1", {max_key, over_fill}, 5000})
            ->status,
        ErrorCode::OK);
    EXPECT_EQ(CallRpc<&Contract::BatchExistKey>(
                  port, BatchExistKeyRequest{"c1", {max_key, over_fill}, 5000})
                  ->status,
              ErrorCode::OK);
    EXPECT_EQ(
        CallRpc<&Contract::BatchPutEndV2>(
            port, BatchPutEndV2Request{
                      "c1",
                      kLocalEpoch,
                      {{max_key, 1, 0, 0}, {over_fill, 1, 4096, 0}}})
            ->status,
        ErrorCode::OK);
    EXPECT_EQ(
        CallRpc<&Contract::BatchPutRevokeV2>(
            port, BatchPutRevokeV2Request{
                      "c1",
                      kLocalEpoch,
                      {{max_key, 1, 0}, {over_fill, 1, 4096}}})
            ->status,
        ErrorCode::OK);
    EXPECT_EQ(legacy_starts.load(), 1);
    EXPECT_EQ(legacy_gets.load(), 1);
    EXPECT_EQ(legacy_exists.load(), 1);
    EXPECT_EQ(legacy_ends.load(), 2);
    EXPECT_EQ(packed_starts.load(), 2);
    EXPECT_EQ(packed_gets.load(), 2);
    EXPECT_EQ(packed_exists.load(), 2);
    EXPECT_EQ(packed_ends.load(), 2);

    // BatchPutStart preserves prefix truncation on empty/oversized keys.
    for (const auto& bad : {std::string(""), too_long_key}) {
        auto trunc = CallRpc<&Contract::BatchPutStart>(
            port,
            BatchPutStartRequest{
                "c1", {{one_byte, 4}, {bad, 4}, {bin_key, 4}}, 5000});
        ASSERT_TRUE(trunc.has_value());
        EXPECT_EQ(trunc->status, ErrorCode::OK);
        EXPECT_EQ(trunc->key_status,
                  (std::vector{ErrorCode::OK, ErrorCode::INVALID_PARAMS,
                               ErrorCode::INVALID_PARAMS}));
        EXPECT_EQ(trunc->allocated_items.size(), 1u);
        EXPECT_EQ(trunc->allocated_items[0].input_index, 0u);
    }

    const int ok_packed_starts = packed_starts.load();
    const int ok_packed_gets = packed_gets.load();
    const int ok_packed_exists = packed_exists.load();
    const int ok_packed_ends = packed_ends.load();
    const int ok_legacy_gets = legacy_gets.load();
    const int ok_legacy_exists = legacy_exists.load();

    // Empty, oversized, and invalid-after-threshold read keys are rejected
    // before copying or calling either handler.
    for (const auto& bad : {std::string(""), too_long_key}) {
        EXPECT_EQ(
            CallRpc<&Contract::BatchGetReplicaList>(
                port, BatchGetReplicaListRequest{"c1", {bad}, 5000})
                ->status,
            ErrorCode::INVALID_PARAMS);
        EXPECT_EQ(
            CallRpc<&Contract::BatchExistKey>(
                port, BatchExistKeyRequest{"c1", {bad}, 5000})
                ->status,
            ErrorCode::INVALID_PARAMS);
    }
    EXPECT_EQ(CallRpc<&Contract::BatchGetReplicaList>(
                  port,
                  BatchGetReplicaListRequest{
                      "c1", {max_key, over_fill, too_long_key}, 5000})
                  ->status,
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(
        CallRpc<&Contract::BatchExistKey>(
            port,
            BatchExistKeyRequest{"c1", {max_key, over_fill, ""}, 5000})
            ->status,
        ErrorCode::INVALID_PARAMS);

    // Wrong epoch and empty client_id rejected before packing.
    EXPECT_EQ(
        CallRpc<&Contract::BatchPutEndV2>(
            port, BatchPutEndV2Request{"c1", kOtherEpoch, {{bin_key, 1, 0, 0}}})
            ->status,
        ErrorCode::INVALID_WRITE);
    EXPECT_EQ(
        CallRpc<&Contract::BatchPutRevokeV2>(
            port, BatchPutRevokeV2Request{"", kLocalEpoch, {{bin_key, 1, 0}}})
            ->status,
        ErrorCode::INVALID_PARAMS);

    // Hard memory limit rejects PutStart pre-pack without invoking handler.
    hard_reject = true;
    EXPECT_EQ(
        CallRpc<&Contract::BatchPutStart>(
            port, BatchPutStartRequest{"c1", {{one_byte, 4}}, 5000})
            ->status,
        ErrorCode::NO_AVAILABLE_HANDLE);
    hard_reject = false;

    EXPECT_EQ(packed_starts.load(), ok_packed_starts);
    EXPECT_EQ(packed_gets.load(), ok_packed_gets);
    EXPECT_EQ(packed_exists.load(), ok_packed_exists);
    EXPECT_EQ(packed_ends.load(), ok_packed_ends);
    EXPECT_EQ(legacy_gets.load(), ok_legacy_gets);
    EXPECT_EQ(legacy_exists.load(), ok_legacy_exists);

    // Mixed valid and invalid items on EndV2/RevokeV2 preserve original indices
    // and never copy oversized keys.
    auto mixed_end = CallRpc<&Contract::BatchPutEndV2>(
        port, BatchPutEndV2Request{"c1",
                                   kLocalEpoch,
                                   {{"", 1, 0, 0},
                                    {bin_key, 1, 4096, 0},
                                    {too_long_key, 1, 8192, 0},
                                    {"bad-id", 0, 0, 0},
                                    {one_byte, 1, 12288, std::nullopt}}});
    ASSERT_TRUE(mixed_end.has_value());
    EXPECT_EQ(mixed_end->status, ErrorCode::OK);
    const auto bad = ErrorCode::INVALID_PARAMS;
    EXPECT_EQ(mixed_end->key_status,
              (std::vector{bad, ErrorCode::OK, bad, bad, ErrorCode::OK}));
    {
        std::lock_guard<std::mutex> lock(mu);
        EXPECT_EQ(seen_end_keys, (std::vector{bin_key, one_byte}));
        EXPECT_EQ(seen_actions, (std::vector{PutAction::END, PutAction::END}));
    }

    auto mixed_rev = CallRpc<&Contract::BatchPutRevokeV2>(
        port, BatchPutRevokeV2Request{"c1",
                                      kLocalEpoch,
                                      {{too_long_key, 1, 0},
                                       {bin_key, 1, 4096},
                                       {"unaligned", 1, 3}}});
    ASSERT_TRUE(mixed_rev.has_value());
    EXPECT_EQ(mixed_rev->status, ErrorCode::OK);
    EXPECT_EQ(mixed_rev->key_status, (std::vector{bad, ErrorCode::OK, bad}));
    {
        std::lock_guard<std::mutex> lock(mu);
        EXPECT_EQ(seen_end_keys, (std::vector{bin_key}));
        EXPECT_EQ(seen_actions, (std::vector{PutAction::REVOKE}));
    }

    // DRAINING rejects new Start/Get/Exist while still accepting EndV2.
    const int before_drain_starts = packed_starts.load();
    const int before_drain_gets = packed_gets.load();
    const int before_drain_exists = packed_exists.load();
    ASSERT_TRUE(server.BeginDraining());
    EXPECT_EQ(
        CallRpc<&Contract::BatchPutStart>(
            port, BatchPutStartRequest{"c1", {{one_byte, 4}}, 5000})
            ->status,
        ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    EXPECT_EQ(
        CallRpc<&Contract::BatchGetReplicaList>(
            port, BatchGetReplicaListRequest{"c1", {one_byte}, 5000})
            ->status,
        ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    EXPECT_EQ(
        CallRpc<&Contract::BatchExistKey>(
            port, BatchExistKeyRequest{"c1", {one_byte}, 5000})
            ->status,
        ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    EXPECT_EQ(packed_starts.load(), before_drain_starts);
    EXPECT_EQ(packed_gets.load(), before_drain_gets);
    EXPECT_EQ(packed_exists.load(), before_drain_exists);

    auto drain_end = CallRpc<&Contract::BatchPutEndV2>(
        port, BatchPutEndV2Request{"c1", kLocalEpoch, {{bin_key, 1, 0, 0}}});
    ASSERT_TRUE(drain_end.has_value());
    EXPECT_EQ(drain_end->status, ErrorCode::OK);

    const auto snap = server.MetricsSnapshot();
    EXPECT_EQ(snap.Method(RpcMethod::kBatchPutStart)
                  .rejected_invalid_params_total,
              0u);
    EXPECT_EQ(
        snap.Method(RpcMethod::kBatchPutStart).rejected_mem_hard_limit_total,
        1u);
    EXPECT_EQ(snap.Method(RpcMethod::kBatchGetReplicaList)
                  .rejected_invalid_params_total,
              3u);
    EXPECT_EQ(
        snap.Method(RpcMethod::kBatchExistKey).rejected_invalid_params_total,
        3u);
    EXPECT_EQ(
        snap.Method(RpcMethod::kBatchPutEndV2).rejected_invalid_params_total,
        0u);
    EXPECT_EQ(
        snap.Method(RpcMethod::kBatchPutEndV2).rejected_epoch_mismatch_total,
        1u);
    EXPECT_EQ(snap.Method(RpcMethod::kBatchPutRevokeV2)
                  .rejected_invalid_params_total,
              1u);
    server.FinishDraining();
    server.Stop();
}

}  // namespace
}  // namespace mooncake::moonindex
