#include <async_simple/coro/SyncAwait.h>
#include <gtest/gtest.h>
#include <ylt/coro_rpc/coro_rpc_client.hpp>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <future>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "moonindex/config.h"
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
    handlers.evict_buckets = [](const RpcCallContext&,
                                const EvictBucketsRequest& req) {
        return EvictBucketsResponse{
            ErrorCode::OK, static_cast<uint32_t>(req.bucket_ids.size()), 0};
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

    auto summary = CallRpc<&MoonIndexRpcContract::ReportBucketSummary>(
        server.port(),
        ReportBucketSummaryRequest{7, "10.0.0.1:50051", kLocalEpoch, 1, 1000, 1,
                                   2, 0, {}});
    ASSERT_TRUE(summary.has_value());
    EXPECT_EQ(summary->status, ErrorCode::OK);
    EXPECT_EQ(summary->leader_term, 7u);

    auto evict = CallRpc<&MoonIndexRpcContract::EvictBuckets>(
        server.port(), EvictBucketsRequest{7, kLocalEpoch, {1, 2}});
    ASSERT_TRUE(evict.has_value());
    EXPECT_EQ(evict->status, ErrorCode::OK);
    EXPECT_EQ(evict->accepted_count, 2u);

    const auto snap = server.MetricsSnapshot();
    for (size_t i = 0; i < kRpcMethodCount; ++i) {
        const auto method = static_cast<RpcMethod>(i);
        EXPECT_EQ(snap.Method(method).accepted_total, 1u)
            << RpcMethodName(method);
        EXPECT_EQ(snap.Method(method).completed_total, 1u)
            << RpcMethodName(method);
        EXPECT_EQ(snap.Method(method).total.count, 1u)
            << RpcMethodName(method);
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
            return !q.write_lane_queue_depths.empty() &&
                   q.write_lane_queue_depths[0] == 1;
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
    server.Stop();
}

TEST(MoonIndexRpcServer, LeastQueuedMultiLaneAvoidsBusyLane) {
    auto config = MakeTestConfig();
    config.write_lanes_per_server = 2;
    config.write_lane_queue_size = 2;

    BlockingGate first_lane_gate;
    std::atomic<int> blocked_lane{-1};
    auto handlers = MakeOkHandlers();
    handlers.batch_put_start = [&first_lane_gate, &blocked_lane](
                                   const RpcCallContext& ctx,
                                   const BatchPutStartRequest& req) {
        int expected = -1;
        if (blocked_lane.compare_exchange_strong(
                expected, static_cast<int>(ctx.lane_index))) {
            first_lane_gate.EnterAndWait();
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
    ASSERT_EQ(server.Start(/*mark_ready=*/true), ErrorCode::OK);
    const uint16_t port = server.port();

    auto held = std::async(std::launch::async, [port]() {
        return CallRpc<&MoonIndexRpcContract::BatchPutStart>(
            port, BatchPutStartRequest{"c1", {{"held", 64}}, 0});
    });
    ASSERT_TRUE(first_lane_gate.WaitUntilEntered(1, 5000ms));
    const int busy = blocked_lane.load();
    ASSERT_TRUE(busy == 0 || busy == 1);
    const int idle = 1 - busy;

    for (int i = 0; i < 4; ++i) {
        auto reply = CallRpc<&MoonIndexRpcContract::BatchPutStart>(
            port, BatchPutStartRequest{"c1", {{"fast", 64}}, 5000});
        ASSERT_TRUE(reply.has_value());
        EXPECT_EQ(reply->status, ErrorCode::OK);
        ASSERT_EQ(reply->allocated_items.size(), 1u);
        EXPECT_EQ(reply->allocated_items[0].shard_idx, idle + 1);
    }

    first_lane_gate.Release();
    auto held_reply = held.get();
    ASSERT_TRUE(held_reply.has_value());
    EXPECT_EQ(held_reply->status, ErrorCode::OK);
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

    // STOPPED rejects everything including Ping, BatchPutEnd, EvictBuckets.
    EXPECT_EQ(
        CallRpc<&MoonIndexRpcContract::Ping>(port, PingRequest{"c1"})->status,
        ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    EXPECT_EQ(
        CallRpc<&MoonIndexRpcContract::BatchPutEndV2>(
            port, BatchPutEndV2Request{"c1", kLocalEpoch, {{"k1", 1, 0, 0}}})
            ->status,
        ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    EXPECT_EQ(
        CallRpc<&MoonIndexRpcContract::EvictBuckets>(
            port, EvictBucketsRequest{1, kLocalEpoch, {1}})
            ->status,
        ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);

    // DRAINING rejects new ingress but continues serving same-epoch End/Evict.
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
    EXPECT_EQ(
        CallRpc<&MoonIndexRpcContract::EvictBuckets>(
            port, EvictBucketsRequest{1, kLocalEpoch, {1}})
            ->status,
        ErrorCode::OK);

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
    EXPECT_EQ(
        CallRpc<&MoonIndexRpcContract::EvictBuckets>(
            port, EvictBucketsRequest{1, kLocalEpoch, {1}})
            ->status,
        ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);

    // Lease loss during BatchPutStart drops allocation response before send.
    lease_ok.store(true);
    expire_lease_in_put_start.store(true);
    auto reply = CallRpc<&MoonIndexRpcContract::BatchPutStart>(
        port, BatchPutStartRequest{"c1", {{"k1", 64}}, 5000});
    ASSERT_TRUE(reply.has_value());
    EXPECT_EQ(reply->status, ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    EXPECT_TRUE(reply->allocated_items.empty());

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
    std::atomic<int> evict_calls{0};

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
    handlers.evict_buckets = [&](const RpcCallContext&,
                                 const EvictBucketsRequest&) {
        ++evict_calls;
        return EvictBucketsResponse{ErrorCode::OK, 0, 0};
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

    auto bad_evict = CallRpc<&MoonIndexRpcContract::EvictBuckets>(
        port, EvictBucketsRequest{1, kOtherEpoch, {1, 2}});
    ASSERT_TRUE(bad_evict.has_value());
    EXPECT_EQ(bad_evict->status, ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    EXPECT_EQ(evict_calls.load(), 0);

    auto bad_empty_evict = CallRpc<&MoonIndexRpcContract::EvictBuckets>(
        port, EvictBucketsRequest{1, kOtherEpoch, {}});
    ASSERT_TRUE(bad_empty_evict.has_value());
    EXPECT_EQ(bad_empty_evict->status,
              ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);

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

    // Empty same-epoch control/end calls succeed cleanly.
    EXPECT_EQ(CallRpc<&MoonIndexRpcContract::BatchPutEndV2>(
                  port, BatchPutEndV2Request{})
                  ->status,
              ErrorCode::OK);
    EXPECT_EQ(CallRpc<&MoonIndexRpcContract::BatchInvalidateDfsBuckets>(
                  port, BatchInvalidateDfsBucketsRequest{"c1", {}, ""})
                  ->status,
              ErrorCode::OK);
    EXPECT_EQ(CallRpc<&MoonIndexRpcContract::EvictBuckets>(
                  port, EvictBucketsRequest{1, kLocalEpoch, {}})
                  ->status,
              ErrorCode::OK);

    const auto snap = server.MetricsSnapshot();
    const auto& end_metrics = snap.Method(RpcMethod::kBatchPutEnd);
    EXPECT_EQ(end_metrics.rejected_epoch_mismatch_total, 2u);
    EXPECT_EQ(
        snap.Method(RpcMethod::kEvictBuckets).rejected_epoch_mismatch_total,
        2u);
    EXPECT_EQ(snap.Method(RpcMethod::kBatchInvalidateDfsBuckets)
                  .rejected_epoch_mismatch_total,
              1u);
    server.Stop();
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
    EXPECT_EQ(
        CallRpc<&MoonIndexRpcContract::ReportBucketSummary>(
            port,
            ReportBucketSummaryRequest{1, "", kLocalEpoch, 1, 100, 0, 0, 0, {}})
            ->status,
        ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(CallRpc<&MoonIndexRpcContract::ReportBucketSummary>(
                  port, ReportBucketSummaryRequest{1, "10.0.0.1:50051",
                                                   ServerEpoch{}, 1, 100, 0, 0,
                                                   0, {}})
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

}  // namespace
}  // namespace mooncake::moonindex
