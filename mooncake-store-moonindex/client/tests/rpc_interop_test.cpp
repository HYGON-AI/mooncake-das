#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <map>
#include <memory>
#include <mutex>

#include "moonindex/client.h"
#include "moonindex/dfs_generation.h"
#include "moonindex/route_plan.h"
#include "moonindex/rpc_server.h"
#include "route_peer.h"
#include "storage/distributed/bucket_entry_layout.h"

namespace mooncake::moonindex {
namespace {

using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
using E = mooncake::ErrorCode;
constexpr char kFile[] = "550e8400-e29b-41d4-a716-446655440000";
constexpr UUID kOwner{0x550e8400e29b41d4ULL, 0xa716446655440000ULL};
constexpr UUID kClient{11, 22};
constexpr ChannelContext kCaller{kClient, {12288, 4096}};
constexpr UUID kOld{0x660e8400e29b41d4ULL, 0xa716446655440000ULL};
// Fixed M01 vectors computed independently of the server encoder.
constexpr uint64_t kFirst = 30064771072ULL;
constexpr uint64_t kSecond = 30064771073ULL;
constexpr uint64_t kCrc = 3808858755ULL;
const Keys kWrites{"a", "a", "old", "c"};
const Keys kReads{"a", "c", "a"};

ReplicateConfig DfsConfig() {
    ReplicateConfig cfg;
    cfg.replica_num = 0;
    cfg.dfs_replica_num = 1;
    return cfg;
}

// Real M02 transport and production RpcServer. Only the index and bucket
// operations are supplied by the test.
class RpcInterop : public ::testing::Test {
   protected:
    ServerConfig config;
    RpcServiceHandlers handlers;
    std::unique_ptr<RpcServer> server;
    ServerRouter::Factory factory = MakeRpcChannelFactory();
    std::shared_ptr<ServerRouter> router =
        std::make_shared<ServerRouter>(factory);
    std::shared_ptr<Channel> channel;
    MoonIndexClient client{router, kClient, 12288, 4096, 3000};

    void Start(uint64_t unit = 4096, uint64_t capacity = 0) {
        config.alignment = unit;
        config.bucket_capacity = capacity ? capacity : 3 * unit;
        config.read_pool_threads = 2;
        server = std::make_unique<RpcServer>(
            config, ParseServerEpoch(kFile).value(),
            RpcServerOptions{"127.0.0.1", 0}, std::move(handlers));
        ASSERT_EQ(server->Start(true), ErrorCode::OK);
        Member member{"127.0.0.1:" + std::to_string(server->port()),
                      server->local_epoch(), Member::READY};
        router->Update({member});
        channel = factory(member);
        ASSERT_TRUE(channel);
    }

    void TearDown() override {
        EXPECT_TRUE(router->Shutdown());
        channel.reset();
        if (server) server->Stop();
    }
};

TEST_F(RpcInterop, AllSixNativeDataRoutes) {
    std::atomic<int> starts{}, ends{}, revokes{}, gets{}, exists{}, checks{};
    handlers.batch_put_start = [&](const RpcCallContext& ctx,
                                   const BatchPutStartRequest& req) {
        ++starts;
        EXPECT_LT(ctx.lane_index, config.write_lanes_per_server);
        EXPECT_EQ(req.client_id, "11-22");
        EXPECT_EQ(req.items.size(), kWrites.size());
        for (size_t i = 0; i < kWrites.size(); ++i) {
            EXPECT_EQ(req.items.at(i).key, kWrites[i]);
        }
        EXPECT_EQ(req.items.at(0).object_size, 9u);
        EXPECT_EQ(req.items.at(3).object_size, 4097u);
        EXPECT_GT(req.rpc_timeout_ms, 0u);
        EXPECT_LE(req.rpc_timeout_ms, 3000u);
        return BatchPutStartResponse{
            ErrorCode::OK,
            4096,
            {ErrorCode::OK, ErrorCode::REPLICA_IS_NOT_READY,
             ErrorCode::OBJECT_ALREADY_EXISTS, ErrorCode::OK},
            {{3, kFile, 7, 4096, 4097, 8192, 12345},
             {0, kFile, 7, 0, 9, 4096, 12345}}};
    };
    handlers.batch_put_end = [&](const RpcCallContext&,
                                 const BatchPutEndRequest& req) {
        EXPECT_EQ(req.client_id, "11-22");
        EXPECT_EQ(req.items.size(), 1u);
        const auto& item = req.items.at(0);
        EXPECT_EQ(StoreEpoch(item.server_epoch), kOwner);
        EXPECT_EQ(item.bucket_id, 7u);
        if (item.action == PutAction::END) {
            ++ends;
            EXPECT_EQ(item.key, "a");
            EXPECT_EQ(item.object_checksum, kCrc);
            EXPECT_EQ(item.offset, 0u);
        } else {
            ++revokes;
            EXPECT_EQ(item.key, "c");
            EXPECT_FALSE(item.object_checksum);
            EXPECT_EQ(item.offset, 4096u);
        }
        return BatchPutEndResponse{ErrorCode::OK, {ErrorCode::OK}};
    };
    handlers.batch_get_replica_list =
        [&](const RpcCallContext&, const BatchGetReplicaListRequest& req) {
            EXPECT_EQ(req.keys, kReads);
            ++gets;
            EXPECT_EQ(req.client_id, "11-22");
            EXPECT_GT(req.rpc_timeout_ms, 0u);
            EXPECT_EQ(ends.load(), 1);
            EXPECT_EQ(revokes.load(), 1);
            GetReplicaListResponse hit{ErrorCode::OK, kFile, 7, 0, 9,
                                       4096,          kCrc};
            GetReplicaListResponse miss;
            miss.status = ErrorCode::OBJECT_NOT_FOUND;
            return BatchGetReplicaListResponse{
                ErrorCode::OK, 1900000000, 25000, {hit, miss, hit}};
        };
    handlers.batch_exist_key = [&](const RpcCallContext&,
                                   const BatchExistKeyRequest& req) {
        EXPECT_EQ(req.keys, kReads);
        ++exists;
        EXPECT_EQ(req.client_id, "11-22");
        EXPECT_GT(req.rpc_timeout_ms, 0u);
        return BatchExistKeyResponse{ErrorCode::OK, {true, false, true}};
    };
    handlers.batch_invalidate_dfs_buckets =
        [&](const RpcCallContext&,
            const BatchInvalidateDfsBucketsRequest& req) {
            ++checks;
            EXPECT_EQ(req.client_id, "11-22");
            EXPECT_EQ(req.reports.size(), 4u);
            for (int i = 0; i < 4; ++i) {
                EXPECT_EQ(req.reports.at(i).bucket_id, 7 + i);
                EXPECT_EQ(StoreEpoch(req.reports.at(i).server_epoch), kOwner);
            }
            return BatchInvalidateDfsBucketsResponse{
                ErrorCode::OK,
                {Verify::MARKED_CLEANING, Verify::ALREADY_CLEANING_OR_DELETED,
                 Verify::STILL_EXISTS_ON_DFS, Verify::VERIFY_UNAVAILABLE}};
        };
    ASSERT_NO_FATAL_FAILURE(Start());
    auto cfg = DfsConfig();
    cfg.session_ids = kWrites;
    cfg.group_ids = kWrites;
    cfg.residency_affinity_ids = kWrites;
    cfg.per_key_preferred_hca_names = std::vector<Keys>{{}, {}, {}, {"hca3"}};
    cfg.supports_dfs_only_fallback = true;
    cfg.backfill_missing_replicas = false;
    auto put =
        client.BatchPutStart(kWrites, {{3, 6}, {9}, {1}, {4096, 1}}, cfg);
    ASSERT_EQ(put.size(), 4u);
    ASSERT_TRUE(put[0]);
    ASSERT_TRUE(put[3]);
    EXPECT_EQ(put[1].error(), E::REPLICA_IS_NOT_READY);
    EXPECT_EQ(put[2].error(), E::OBJECT_ALREADY_EXISTS);
    const auto& a = put[0]->at(0).get_dfs_descriptor();
    const auto& c = put[3]->at(0).get_dfs_descriptor();
    EXPECT_EQ(a.MasterEpoch(), kOwner);
    EXPECT_EQ(a.AllocationGeneration(), kFirst);
    EXPECT_EQ(c.AllocationGeneration(), kSecond);
    EXPECT_EQ(c.offset, 4096u);
    EXPECT_EQ(c.aligned_size, 8192u);
    auto end = client.BatchPutEndV2({{"a", kCrc, a.AllocationGeneration()}},
                                    ReplicaType::DFS, a.MasterEpoch());
    auto revoke = client.BatchPutRevokeV2({{"c", c.AllocationGeneration()}},
                                          ReplicaType::DFS, c.MasterEpoch());
    ASSERT_TRUE(end.at(0));
    ASSERT_TRUE(revoke.at(0));

    auto get = client.BatchGetReplicaList(kReads, "default");
    ASSERT_EQ(get.size(), 3u);
    EXPECT_EQ(get[1].error(), E::OBJECT_NOT_FOUND);
    for (size_t i : {0, 2}) {
        ASSERT_TRUE(get[i]);
        const auto& hit = get[i]->replicas.at(0);
        EXPECT_EQ(hit.status, ReplicaStatus::COMPLETE);
        EXPECT_EQ(hit.get_dfs_descriptor().AllocationGeneration(), kFirst);
        EXPECT_EQ(hit.get_dfs_descriptor().MasterEpoch(), kOwner);
        EXPECT_EQ(get[i]->object_checksum, kCrc);
        EXPECT_EQ(get[i]->lease_ttl_ms, 25000u);
        EXPECT_EQ(get[i]->resolved_tenant_id.value(), "default");
    }
    auto hits = client.BatchExistKey(kReads);
    EXPECT_EQ(hits, (Batch<bool>{true, false, true}));
    auto deadline = Clock::now() + 3s;
    auto query = channel->BatchGetReplicaList(
        deadline, kCaller, kReads, "default", ReadSourcePolicy::DEFAULT);
    ASSERT_TRUE(query);
    EXPECT_EQ(query->at(1).error(), E::OBJECT_NOT_FOUND);
    auto values = channel->BatchExistKey(deadline, kCaller, kReads, "default",
                                         ReadSourcePolicy::DEFAULT);
    ASSERT_TRUE(values);
    EXPECT_EQ(*values, hits);
    auto verified =
        client.BatchInvalidateDfsBucketsV2({{7}, {8}, {9}, {10}}, kOwner);
    for (size_t i = 0; i < 4; ++i) {
        EXPECT_EQ(verified.at(i).value(), static_cast<Verify>(i));
    }
    EXPECT_EQ(starts.load(), 1);
    EXPECT_EQ(gets.load(), 2);
    EXPECT_EQ(exists.load(), 2);
    EXPECT_EQ(ends.load(), 1);
    EXPECT_EQ(revokes.load(), 1);
    EXPECT_EQ(checks.load(), 1);
}

TEST_F(RpcInterop, FencedCompletionAndOrderedFeedback) {
    std::atomic<int> completions{}, checks{};
    handlers.batch_put_end = [&](const RpcCallContext&,
                                 const BatchPutEndRequest& req) {
        ++completions;
        EXPECT_EQ(req.items.size(), 2u);
        EXPECT_EQ(req.items.at(0).object_checksum, 0u);
        EXPECT_EQ(req.items.at(1).object_checksum, 1ULL << 42);
        // Only the owner can compare with the current pending allocation.
        BatchPutEndResponse result{ErrorCode::OK, {}};
        for (const auto& item : req.items) {
            result.key_status.push_back(item.CheckPending(
                BucketEntryState::PENDING, item.key == "a" ? 8 : 7, 4096));
        }
        return result;
    };
    handlers.batch_invalidate_dfs_buckets =
        [&](const RpcCallContext&,
            const BatchInvalidateDfsBucketsRequest& req) {
            ++checks;
            EXPECT_EQ(req.reports.size(), 2u);
            EXPECT_EQ(req.reports.at(0).bucket_id, 7);
            EXPECT_EQ(req.reports.at(1).bucket_id, INT32_MAX);
            BatchInvalidateDfsBucketsResponse reply{
                ErrorCode::OK,
                {Verify::STILL_EXISTS_ON_DFS, Verify::VERIFY_UNAVAILABLE},
                {}};
            reply.key_status =
                std::vector{ErrorCode::OK, ErrorCode::INTERNAL_ERROR};
            return reply;
        };
    ASSERT_NO_FATAL_FAILURE(Start());
    const auto deadline = Clock::now() + 3s;
    auto stale = channel->BatchInvalidateDfsBucketsV2(
        deadline, kCaller, {{7}, {8}}, "default", kOld);
    ASSERT_TRUE(stale);
    EXPECT_EQ(*stale, Batch<Verify>(2, Verify::VERIFY_UNAVAILABLE));
    auto verify = client.BatchInvalidateDfsBucketsV2(
        {{7}, {0}, {INT32_MAX}, {7}, {1LL << 32}, {-1}}, kOwner);
    EXPECT_EQ(verify.at(0).value(), Verify::STILL_EXISTS_ON_DFS);
    EXPECT_EQ(verify.at(3).value(), Verify::STILL_EXISTS_ON_DFS);
    EXPECT_EQ(verify.at(2).error(), E::INTERNAL_ERROR);
    for (auto i : {1, 4, 5}) {
        EXPECT_EQ(verify.at(i).error(), E::INVALID_PARAMS);
    }
    EXPECT_EQ(checks.load(), 1);
    server->SetServingState(ServingState::DRAINING);
    const auto dfs = ReplicaType::DFS;
    auto old = channel->BatchPutRevokeV2(deadline, kCaller,
                                         {{"a", kFirst}, {"b", kSecond}}, dfs,
                                         "default", kOld);
    const std::vector<ObjectMetaV2> ends{{"a", 0, kFirst}, {"b", 0, kSecond}};
    auto old_end =
        channel->BatchPutEndV2(deadline, kCaller, ends, dfs, "default", kOld);
    for (const auto* result : {&old, &old_end}) {
        ASSERT_TRUE(*result);
        ASSERT_EQ((*result)->size(), 2u);
        for (const auto& status : **result) {
            ASSERT_FALSE(status);
            EXPECT_EQ(status.error(), E::INVALID_WRITE);
        }
    }
    EXPECT_EQ(completions.load(), 0);
    auto result = channel->BatchPutEndV2(
        deadline, kCaller, {{"a", 0, kFirst}, {"b", 1ULL << 42, kSecond}}, dfs,
        "default", kOwner);
    ASSERT_TRUE(result);
    EXPECT_EQ(result->at(0).error(), E::INVALID_WRITE);
    EXPECT_TRUE(result->at(1));
    EXPECT_EQ(completions.load(), 1);
}

TEST_F(RpcInterop, LateEndAndRevokeCannotModifyNewSlot) {
    // Simulate the same key being reallocated after its pending timeout.
    // The slot stores only the location and state, never a generation.
    std::mutex stripe;
    uint32_t bucket = 7;
    uint64_t offset = 0;
    uint64_t now = 100;
    uint64_t reserved = 0;
    auto phase = LocalBucketState::ACTIVE;
    BucketEntryState state = BucketEntryState::PENDING;
    int mutations = 0;
    handlers.batch_put_start = [&](const RpcCallContext&,
                                   const BatchPutStartRequest& req) {
        std::lock_guard lock(stripe);
        EXPECT_EQ(req.items.at(0).key, "a");
        if (reserved && phase == LocalBucketState::ACTIVE) {
            if (now < reserved ||
                now - reserved < config.pending_ttl_ms / 1000) {
                const auto skip = ErrorCode::OBJECT_ALREADY_EXISTS;
                return BatchPutStartResponse{ErrorCode::OK, 4096, {skip}, {}};
            }
            offset += 4096;
        }
        reserved = now;
        return BatchPutStartResponse{ErrorCode::OK,
                                     4096,
                                     {ErrorCode::OK},
                                     {{0, kFile, static_cast<int32_t>(bucket),
                                       offset, 9, 4096, reserved}}};
    };
    handlers.batch_put_end = [&](const RpcCallContext&,
                                 const BatchPutEndRequest& req) {
        std::lock_guard lock(stripe);
        const auto& item = req.items.at(0);
        EXPECT_EQ(item.key, "a");
        if (phase == LocalBucketState::SEALED) {
            EXPECT_GT(now - reserved, config.pending_ttl_ms / 1000);
        }
        if (phase == LocalBucketState::RETIRING) {
            return BatchPutEndResponse{ErrorCode::OK,
                                       {ErrorCode::INVALID_WRITE}};
        }
        const auto code = item.CheckPending(state, bucket, offset);
        if (code != ErrorCode::OK) {
            return BatchPutEndResponse{ErrorCode::OK, {code}};
        }
        ++mutations;
        if (item.action == PutAction::END) {
            state = BucketEntryState::COMMITTED;
        } else {
            // A revoked allocation leaves a hole in the simulated Lane.
            reserved = 0;
            offset += config.alignment;
        }
        return BatchPutEndResponse{ErrorCode::OK, {ErrorCode::OK}};
    };
    ASSERT_NO_FATAL_FAILURE(Start());
    auto reserve = [&](uint64_t time) {
        {
            std::lock_guard lock(stripe);
            now = time;
        }
        return client.BatchPutStart({"a"}, {{9}}, DfsConfig()).at(0);
    };
    auto reject = [&](uint64_t stale, int expected_mutations = 0) {
        auto end =
            client.BatchPutEndV2({{"a", 0, stale}}, ReplicaType::DFS, kOwner);
        auto revoke =
            client.BatchPutRevokeV2({{"a", stale}}, ReplicaType::DFS, kOwner);
        ASSERT_FALSE(end.at(0));
        ASSERT_FALSE(revoke.at(0));
        EXPECT_EQ(end.at(0).error(), E::INVALID_WRITE);
        EXPECT_EQ(revoke.at(0).error(), E::INVALID_WRITE);
        std::lock_guard lock(stripe);
        EXPECT_EQ(mutations, expected_mutations);
        EXPECT_EQ(state, BucketEntryState::PENDING);
    };
    auto first = reserve(100);
    ASSERT_TRUE(first);
    const auto old = first->at(0).get_dfs_descriptor().AllocationGeneration();
    ASSERT_EQ(old, kFirst);
    for (auto time : {99, 129}) {
        auto skipped = reserve(time);
        ASSERT_FALSE(skipped);
        EXPECT_EQ(skipped.error(), E::OBJECT_ALREADY_EXISTS);
    }
    auto second = reserve(130);
    ASSERT_TRUE(second);
    const auto& d = second->at(0).get_dfs_descriptor();
    const auto next = d.AllocationGeneration();
    ASSERT_EQ(next, kSecond);
    ASSERT_NO_FATAL_FAILURE(reject(old));
    {
        std::lock_guard lock(stripe);
        phase = LocalBucketState::RETIRING;
    }
    ASSERT_NO_FATAL_FAILURE(reject(next));
    {
        // Another bucket can use the same offset. Keep the owner.
        std::lock_guard lock(stripe);
        bucket = 8;
        reserved = 0;
        phase = LocalBucketState::ACTIVE;
    }
    auto third = reserve(131);
    ASSERT_TRUE(third);
    const auto current =
        third->at(0).get_dfs_descriptor().AllocationGeneration();
    ASSERT_EQ(current, 34359738369ULL);
    ASSERT_NO_FATAL_FAILURE(reject(next));
    auto revoke =
        client.BatchPutRevokeV2({{"a", current}}, ReplicaType::DFS, kOwner);
    ASSERT_TRUE(revoke.at(0));
    auto replacement = reserve(132);
    ASSERT_TRUE(replacement);
    const auto& location = replacement->at(0).get_dfs_descriptor();
    ASSERT_EQ(location.shard_idx, 8);
    ASSERT_EQ(location.offset, 8192u);
    const auto final_gen = location.AllocationGeneration();
    ASSERT_EQ(final_gen, current + 1);
    ASSERT_NO_FATAL_FAILURE(reject(current, 1));
    {
        // An unreplaced pending write can finish after the bucket seals.
        std::lock_guard lock(stripe);
        now = 166;
        phase = LocalBucketState::SEALED;
    }
    auto end =
        client.BatchPutEndV2({{"a", 0, final_gen}}, ReplicaType::DFS, kOwner);
    ASSERT_TRUE(end.at(0));
    std::lock_guard lock(stripe);
    EXPECT_EQ(mutations, 2);
    EXPECT_EQ(state, BucketEntryState::COMMITTED);
}

// Start validation belongs to the allocation Lane. Inject its contract
// here; the real channel must preserve sparse slots and validate replies.
TEST_F(RpcInterop, StartBoundariesAndTruncatedSuffix) {
    constexpr uint64_t capacity = uint64_t{1} << 32;
    std::atomic<int> calls{0};
    std::atomic<int> revokes{0};
    handlers.batch_put_start = [&](const RpcCallContext&,
                                   const BatchPutStartRequest& req) {
        ++calls;
        BatchPutStartResponse out{ErrorCode::OK, 4096, {}, {}};
        uint64_t tail = 0;
        bool truncated = false;
        for (const auto& item : req.items) {
            const auto layout =
                ComputeBucketEntryLayout(tail, item.object_size, 4096);
            const auto idx = static_cast<uint32_t>(out.key_status.size());
            if (truncated || item.key.empty() ||
                item.key.size() > kMaxObjectKeyLength ||
                item.object_size > kMaxObjectSize || !layout ||
                layout->end() > capacity) {
                truncated = true;
                out.key_status.push_back(ErrorCode::INVALID_PARAMS);
                continue;
            }
            out.key_status.push_back(ErrorCode::OK);
            out.allocated_items.push_back({idx, kFile, 7, layout->offset,
                                           item.object_size,
                                           layout->aligned_size, 1});
            tail = layout->end();
        }
        return out;
    };
    handlers.batch_put_end = [&](const RpcCallContext&,
                                 const BatchPutEndRequest& req) {
        ++revokes;
        EXPECT_EQ(req.items.size(), 1u);
        EXPECT_EQ(req.items.at(0).action, PutAction::REVOKE);
        EXPECT_EQ(req.items.at(0).key.size(), 65535u);
        return BatchPutEndResponse{ErrorCode::OK, {ErrorCode::OK}};
    };
    ASSERT_NO_FATAL_FAILURE(Start(4096, capacity));
    MoonIndexClient large(router, kClient, capacity, 4096, 3000);
    const auto cfg = DfsConfig();
    auto shape = large.BatchPutStart({"a", "b"}, {{1}}, cfg);
    ASSERT_EQ(shape.size(), 2u);
    for (const auto& item : shape) {
        ASSERT_FALSE(item);
        EXPECT_EQ(item.error(), E::INVALID_PARAMS);
    }
    auto sum = large.BatchPutStart({"a"}, {{UINT64_MAX, 1}}, cfg);
    ASSERT_FALSE(sum.at(0));
    EXPECT_EQ(sum[0].error(), E::INVALID_PARAMS);
    EXPECT_EQ(calls, 0);

    // Send only lengths. No multi-GiB test buffers are needed.
    const std::string longest(65535, 'x');
    auto max = large.BatchPutStart({longest}, {{UINT32_MAX}}, cfg);
    ASSERT_TRUE(max.at(0));
    const auto& d = max[0]->at(0).get_dfs_descriptor();
    EXPECT_EQ(d.object_size, UINT32_MAX);
    EXPECT_EQ(d.aligned_size, capacity);
    // V2 performs its own key validation before sending the valid subset.
    const auto gen = d.AllocationGeneration();
    auto result = large.BatchPutRevokeV2(
        {{"", gen}, {longest, gen}, {longest + "x", gen}}, ReplicaType::DFS,
        kOwner);
    ASSERT_EQ(result.size(), 3u);
    EXPECT_TRUE(result[1]);
    for (auto i : {0, 2}) {
        ASSERT_FALSE(result[i]);
        EXPECT_EQ(result[i].error(), E::INVALID_PARAMS);
    }
    EXPECT_EQ(revokes, 1);
    auto truncated = [&](const std::string& key, uint64_t size) {
        auto result =
            large.BatchPutStart({"a", key, "c"}, {{1}, {size}, {1}}, cfg);
        ASSERT_EQ(result.size(), 3u);
        EXPECT_TRUE(result[0]);
        for (const auto i : {1, 2}) {
            ASSERT_FALSE(result[i]);
            EXPECT_EQ(result[i].error(), E::INVALID_PARAMS);
        }
    };
    truncated("", 1);
    truncated(longest + "x", 1);
    truncated("zero", 0);
    truncated("oversize", capacity);
    EXPECT_EQ(calls, 5);

    // The test service grants 16 KiB, but this caller has a 12 KiB bucket.
    auto beyond = client.BatchPutStart({"too-large"}, {{12289}}, cfg);
    ASSERT_FALSE(beyond.at(0));
    EXPECT_EQ(beyond[0].error(), E::RPC_FAIL);
}

TEST_F(RpcInterop, SharedChannelUsesCallerLayoutAndIdentity) {
    std::atomic<int> calls{};
    handlers.batch_get_replica_list =
        [&](const RpcCallContext&, const BatchGetReplicaListRequest& req) {
            EXPECT_EQ(req.client_id, "33-44");
            GetReplicaListResponse hit{ErrorCode::OK, kFile, 7, 8192, 9,
                                       8192,          0};
            return BatchGetReplicaListResponse{ErrorCode::OK, 0, 25000, {hit}};
        };
    handlers.batch_put_end = [&](const RpcCallContext&,
                                 const BatchPutEndRequest& req) {
        ++calls;
        EXPECT_EQ(req.client_id, "33-44");
        EXPECT_EQ(req.items.size(), 1u);
        EXPECT_EQ(req.items.at(0).offset, 8192u);
        EXPECT_EQ(req.items.at(0).bucket_id, 7u);
        EXPECT_EQ(req.items.at(0).action, PutAction::REVOKE);
        return BatchPutEndResponse{ErrorCode::OK, {ErrorCode::OK}};
    };
    ASSERT_NO_FATAL_FAILURE(Start(8192));
    MoonIndexClient other(router, {33, 44}, 24576, 8192, 3000);
    auto read = other.BatchGetReplicaList({"a"}, "default");
    ASSERT_TRUE(read.at(0));
    const auto& dfs = read[0]->replicas.at(0).get_dfs_descriptor();
    EXPECT_EQ(dfs.AllocationGeneration(), kSecond);
    EXPECT_EQ(read[0]->object_checksum, 0u);
    auto result = other.BatchPutRevokeV2(
        {{"old", 101}, {"a", kSecond}, {"end", kFirst + 3}}, ReplicaType::DFS,
        kOwner);
    ASSERT_EQ(result.size(), 3u);
    EXPECT_EQ(result[0].error(), E::INVALID_PARAMS);
    EXPECT_TRUE(result[1]);
    EXPECT_EQ(result[2].error(), E::INVALID_PARAMS);
    EXPECT_EQ(calls.load(), 1);
}

using test::RoutePeer;

TEST(RoutedRpc, ThreeWindowsUseTwoServersAndFinishOnOriginalOwners) {
    RoutePeer first, second;
    auto a = first.Listen(kFile);
    auto b = second.Listen("550e8400-e29b-41d4-a716-446655440001");
    auto router = std::make_shared<ServerRouter>(MakeRpcChannelFactory());
    router->Update({a, b});
    constexpr size_t capacity = 4096 * 256;
    MoonIndexClient writer(router, kClient, capacity, 4096, 3000);
    MoonIndexClient reader(router, {33, 44}, capacity, 4096, 3000);

    // Ephemeral ports vary. Choose distinct heads for A, B, A.
    const auto initial = router->Snapshot();
    ASSERT_EQ(initial->ready.size(), 2u);
    BatchRouteHints hints;
    for (int i = 0; hints.size() < 3 && i < 128; ++i) {
        auto head = "head-" + std::to_string(i);
        auto plan = BuildRoutePlan(*initial, {head}, {}).value();
        if (plan.front().target == initial->ready[hints.size() % 2].target) {
            const auto start = hints.size() * 128;
            hints.push_back({std::move(head), start, start + 128});
        }
    }
    ASSERT_EQ(hints.size(), 3u);
    Keys input;
    std::vector<std::vector<uint64_t>> lengths;
    for (size_t i = 0; i < 384; ++i) {
        input.push_back(i % 128 ? "key-" + std::to_string(i)
                                : hints[i / 128].key);
        lengths.push_back({i + 1});
    }
    auto put =
        writer.BatchPutStartWithRouting(input, lengths, DfsConfig(), hints);
    ASSERT_EQ(put.size(), 384u);
    std::vector<DistributedFSDescriptor> locations;
    for (size_t i = 0; i < put.size(); ++i) {
        ASSERT_TRUE(put[i]) << i;
        auto& desc = put[i]->front().get_dfs_descriptor();
        EXPECT_EQ(desc.object_size, i + 1);
        EXPECT_EQ(desc.MasterEpoch(),
                  StoreEpoch(i >= 128 && i < 256 ? b.epoch : a.epoch));
        locations.push_back(desc);
    }
    // Drain B between reservation and completion. New traffic can only
    // pick A, while the pending writes still have to complete on B.
    b.state = Member::DRAINING;
    router->Update({b, a});
    MoonIndexClient::PutCompletion finish(writer, input, locations);
    for (size_t i = 0; i < input.size(); ++i) {
        const auto& d = locations[i];
        finish.BatchPutEndV2({{input[i], {}, d.AllocationGeneration()}},
                             ReplicaType::DFS, d.MasterEpoch());
    }
    ASSERT_EQ(finish.Flush(), E::OK);
    b.state = Member::READY;
    router->Update({b, a});
    auto get = reader.BatchGetReplicaListWithRouting(
        input, "default", ReadSourcePolicy::DFS_ONLY, hints);
    auto hits = reader.BatchExistKeyWithRouting(
        input, ReadSourcePolicy::DFS_ONLY, hints);
    ASSERT_EQ(get.size(), 384u);
    ASSERT_EQ(hits.size(), 384u);
    for (size_t i = 0; i < input.size(); ++i) {
        ASSERT_TRUE(hits[i] && *hits[i]) << i;
        ASSERT_TRUE(get[i]) << i;
        const auto& d = get[i]->replicas.front().get_dfs_descriptor();
        EXPECT_EQ(d.object_size, i + 1);
        EXPECT_EQ(d.AllocationGeneration(),
                  locations[i].AllocationGeneration());
        EXPECT_EQ(d.MasterEpoch(), locations[i].MasterEpoch());
    }
    for (auto* peer : {&first, &second}) {
        std::lock_guard lock(peer->mutex);
        EXPECT_EQ(peer->entries.size(), peer == &first ? 256u : 128u);
        EXPECT_EQ(peer->starts, 1);
        EXPECT_EQ(peer->ends, 1);
        EXPECT_EQ(peer->gets, 1);
        EXPECT_EQ(peer->exists, 1);
    }
    EXPECT_TRUE(router->Shutdown());
}

TEST_F(RpcInterop, LargeReadBatchesKeepOneRpcAndPerKeyStatus) {
    std::atomic<int> gets{}, exists{};
    handlers.batch_get_replica_list =
        [&](const RpcCallContext&, const BatchGetReplicaListRequest& req) {
            ++gets;
            BatchGetReplicaListResponse out{ErrorCode::OK, 0, 25000, {}};
            for (size_t i = 0; i < req.keys.size(); ++i) {
                GetReplicaListResponse item{
                    ErrorCode::OK, kFile, 7, i * 4096, 3, 4096, 0};
                if (i == 1) item.status = ErrorCode::OBJECT_NOT_FOUND;
                if (i == 2) item.status = ErrorCode::DFS_NETWORK_TIMEOUT;
                out.items.push_back(item);
            }
            return out;
        };
    handlers.batch_exist_key = [&](const RpcCallContext&,
                                   const BatchExistKeyRequest& req) {
        ++exists;
        BatchExistKeyResponse out{ErrorCode::OK, {}};
        out.exists.assign(req.keys.size(), 1);
        out.exists.at(1) = out.exists.at(2) = 0;
        std::vector<ErrorCode> codes(req.keys.size(), ErrorCode::OK);
        codes[2] = ErrorCode::DFS_NETWORK_TIMEOUT;
        out.key_status = std::move(codes);
        return out;
    };
    constexpr size_t capacity = 16384 * 4096;
    ASSERT_NO_FATAL_FAILURE(Start(4096, capacity));
    MoonIndexClient reader(router, kClient, capacity, 4096, 5000);
    for (size_t count : {4096u, 4097u, 16384u}) {
        SCOPED_TRACE(count);
        Keys keys;
        for (size_t i = 0; i < count; ++i) keys.push_back(std::to_string(i));
        const auto get = reader.BatchGetReplicaList(keys, "default");
        const auto hit = reader.BatchExistKey(keys);
        ASSERT_EQ(get.size(), count);
        ASSERT_EQ(hit.size(), count);
        for (size_t i = 0; i < count; ++i) {
            if (i == 1) {
                ASSERT_FALSE(get[i]);
                EXPECT_EQ(get[i].error(), E::OBJECT_NOT_FOUND);
                ASSERT_TRUE(hit[i]);
                EXPECT_FALSE(*hit[i]);
            } else if (i == 2) {
                ASSERT_FALSE(get[i]);
                ASSERT_FALSE(hit[i]);
                EXPECT_EQ(get[i].error(), E::DFS_NETWORK_TIMEOUT);
                EXPECT_EQ(hit[i].error(), E::DFS_NETWORK_TIMEOUT);
            } else {
                ASSERT_TRUE(get[i] && hit[i] && *hit[i]) << i;
                const auto& d = get[i]->replicas.at(0).get_dfs_descriptor();
                EXPECT_EQ(d.offset, i * 4096);
                EXPECT_EQ(get[i]->object_checksum, 0u);
            }
        }
    }
    auto reject = [&](const Keys& bad) {
        const auto read = reader.BatchGetReplicaList(bad, "default");
        const auto flags = reader.BatchExistKey(bad);
        ASSERT_EQ(read.size(), bad.size());
        ASSERT_EQ(flags.size(), bad.size());
        for (size_t i = 0; i < bad.size(); ++i) {
            ASSERT_FALSE(read[i]);
            ASSERT_FALSE(flags[i]);
            EXPECT_EQ(read[i].error(), E::INVALID_PARAMS);
            EXPECT_EQ(flags[i].error(), E::INVALID_PARAMS);
        }
    };
    Keys bad_tail(4097, "valid");
    bad_tail.back().clear();
    reject(bad_tail);
    reject({"valid", "", "after"});
    reject({"valid", std::string(kMaxObjectKeyLength + 1, 'x'), "after"});
    EXPECT_EQ(gets, 3);
    EXPECT_EQ(exists, 3);
}

TEST_F(RpcInterop, MalformedReadReplyIsIsolatedToOneTarget) {
    // The bad target returns a valid prefix, then a malformed entry.
    handlers.batch_get_replica_list = [](const RpcCallContext&,
                                         const BatchGetReplicaListRequest&) {
        GetReplicaListResponse hit{ErrorCode::OK, kFile, 7, 0, 3, 4096, 0};
        auto bad = hit;
        bad.aligned_size = 8192;
        return BatchGetReplicaListResponse{
            ErrorCode::OK, 0, 25000, {std::move(hit), std::move(bad)}};
    };
    handlers.batch_exist_key = [](const RpcCallContext&,
                                  const BatchExistKeyRequest& req) {
        BatchExistKeyResponse out{ErrorCode::OK, {1, 0}};
        std::vector<ErrorCode> codes{ErrorCode::OK,
                                     ErrorCode::DFS_NETWORK_TIMEOUT};
        const auto& key = req.keys.back();
        if (key == "bad-byte") out.exists[1] = 2;
        if (key == "short") out.exists.pop_back();
        if (key == "extra") out.exists.push_back(1);
        if (key == "short-status") codes.pop_back();
        if (key == "extra-status") codes.push_back(ErrorCode::OK);
        out.key_status = std::move(codes);
        return out;
    };
    ASSERT_NO_FATAL_FAILURE(Start());
    test::RoutePeer peer;
    peer.entries.emplace("good", test::RoutePeer::Entry{0, 3, true});
    auto healthy = peer.Listen("550e8400-e29b-41d4-a716-446655440001");
    Member bad{"127.0.0.1:" + std::to_string(server->port()),
               server->local_epoch(), Member::READY};
    router->Update({bad, healthy});
    auto snapshot = router->Snapshot();
    ASSERT_EQ(snapshot->ready.size(), 2u);
    const auto owner = router->FindOwner(kOwner);
    std::string left, right;
    for (int i = 0; i < 128 && (left.empty() || right.empty()); ++i) {
        const auto head = std::to_string(i);
        auto plan = BuildRoutePlan(*snapshot, {head}, {}).value();
        (plan.at(0).target == owner ? left : right) = head;
    }
    ASSERT_FALSE(left.empty() || right.empty());
    const BatchRouteHints hints{{left, 0, 1}, {right, 1, 2}, {left, 2, 3}};
    const auto disk = ReadSourcePolicy::DFS_ONLY;
    const Keys keys{"prefix", "good", "bad"};
    auto read =
        client.BatchGetReplicaListWithRouting(keys, "default", disk, hints);
    ASSERT_EQ(read.size(), 3u);
    ASSERT_TRUE(read[1]);
    EXPECT_EQ(read[1]->replicas.at(0).get_dfs_descriptor().MasterEpoch(),
              StoreEpoch(healthy.epoch));
    for (auto i : {0, 2}) {
        ASSERT_FALSE(read[i]);
        EXPECT_EQ(read[i].error(), E::RPC_FAIL);
    }
    for (const auto* key :
         {"short", "extra", "short-status", "extra-status", "bad-byte"}) {
        SCOPED_TRACE(key);
        auto flags = client.BatchExistKeyWithRouting({"prefix", "good", key},
                                                     disk, hints);
        ASSERT_EQ(flags.size(), 3u);
        EXPECT_TRUE(flags[1] && *flags[1]);
        for (auto i : {0, 2}) {
            ASSERT_FALSE(flags[i]);
            EXPECT_EQ(flags[i].error(), E::RPC_FAIL);
        }
    }
    EXPECT_EQ(peer.gets, 1);
    EXPECT_EQ(peer.exists, 5);
}

TEST_F(RpcInterop, AbsentHandlerNeverPretendsToMiss) {
    ASSERT_NO_FATAL_FAILURE(Start());
    const auto deadline = Clock::now() + 3s;
    auto hits = channel->BatchExistKey(deadline, kCaller, kReads, "default",
                                       ReadSourcePolicy::DFS_ONLY);
    ASSERT_TRUE(hits);
    const auto unavailable = tl::unexpected(E::UNAVAILABLE_IN_CURRENT_STATUS);
    EXPECT_EQ(*hits, Batch<bool>(3, unavailable));
    auto put = channel->BatchPutStart(deadline, kCaller, kWrites, {1, 2},
                                      DfsConfig(), "default");
    ASSERT_TRUE(put);
    ASSERT_EQ(put->size(), 4u);
    for (const auto& item : *put) {
        ASSERT_FALSE(item);
        EXPECT_EQ(item.error(), E::INVALID_PARAMS);
    }
}

}  // namespace
}  // namespace mooncake::moonindex
