#include <async_simple/coro/SyncAwait.h>
#include <gtest/gtest.h>
#include <ylt/coro_rpc/coro_rpc_client.hpp>

#include <atomic>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <functional>
#include <optional>
#include <stdexcept>
#include <string>
#include <tuple>
#include <vector>

#include "moonindex/allocation_lane.h"
#include "moonindex/bucket_pool.h"
#include "moonindex/data_handlers.h"
#include "moonindex/rpc_contract.h"
#include "moonindex/rpc_server.h"
#include "moonindex/server_lifecycle.h"
#include "scoped_temp_dir.h"

namespace mooncake::moonindex {
namespace {

using async_simple::coro::syncAwait;
using namespace std::chrono_literals;
using Contract = MoonIndexRpcContract;
using Clock = ServerLifecycle::Clock;
using Keys = std::vector<ObjectKey>;
constexpr auto kOk = ErrorCode::OK;
constexpr auto kUnavailable = ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
constexpr auto kMiss = ErrorCode::OBJECT_NOT_FOUND;
const auto kEpoch = *ParseServerEpoch("550e8400-e29b-41d4-a716-446655440000");

class DataHandlersTest : public ::testing::Test {
   protected:
    ServerConfig config{.bucket_capacity = 8192,
                        .write_lanes_per_server = 2,
                        .bucket_create_concurrency = 1,
                        .object_index_shards = 16,
                        .rpc_io_threads = 2,
                        .read_pool_threads = 2,
                        .write_end_pool_threads = 1,
                        .read_protection_window_ms = 12345};
    ScopedTempDir root;
    PosixBucketFiles files{root.path().string()};
    std::atomic<bool> lease{true};
    std::atomic<bool> mounted{true};
    std::atomic<unsigned> fatals{0};
    BucketPool pool{
        config,
        kEpoch,
        files,
        {[this] { return lease.load(); }, [this] { return mounted.load(); },
         [this](BucketPool::FatalError) { ++fatals; }}};
    BucketSlabPool slabs;
    LocalBucketTable table{slabs, 8};
    ObjectIndex index{table, config.object_index_shards};
    AllocationLane left{pool, table, index};
    AllocationLane right{pool, table, index};
    RpcServiceHandlers handlers =
        MakeDataHandlers(pool, index, {&left, &right});
    RpcServer rpc{config,
                  kEpoch,
                  {"127.0.0.1", 0},
                  handlers,
                  {[this] { return pool.LeaseValidForAllocation(); }, {}}};
    static ServerLifecycle::Result Confirm(ServerLifecycle::Stage,
                                           Clock::time_point) {
        return ServerLifecycle::Result::Confirmed;
    }
    ServerLifecycle service{
        rpc, pool, {&left, &right}, {Confirm, Confirm, {}, [this] {
                                         return lease.load();
                                     }}};

    void SetUp() override {
        ASSERT_FALSE(root.path().empty());
        ASSERT_EQ(service.Start(Clock::now() + 5s), kOk);
    }

    void TearDown() override {
        const auto expected = pool.Failed() ? kUnavailable : kOk;
        EXPECT_EQ(service.Stop(Clock::now() + 5s, 0ms), expected);
    }

    template <auto Method, typename Request>
    auto Call(const Request& req) {
        coro_rpc::coro_rpc_client client;
        const auto ec =
            syncAwait(client.connect("127.0.0.1", std::to_string(rpc.port())));
        EXPECT_FALSE(ec) << ec.message();
        return syncAwait(client.call<Method>(req));
    }

    auto Get(const Keys& keys) {
        return Call<&Contract::BatchGetReplicaList>(
            BatchGetReplicaListRequest{"c", keys, 5000});
    }

    auto Exist(const Keys& keys) {
        return Call<&Contract::BatchExistKey>(
            BatchExistKeyRequest{"c", keys, 5000});
    }

    template <typename Location>
    std::filesystem::path Path(const Location& location) const {
        const auto epoch = ParseServerEpoch(location.file_path).value();
        const auto id = static_cast<uint32_t>(location.shard_idx);
        return root.path() / BucketRelativePath({epoch, id}).value();
    }
};

TEST_F(DataHandlersTest, StartFileWriteEndRevokeGetExistAcrossRollover) {
    const BatchPutStartRequest request{
        "c", {{"a", 17}, {"b", 128}, {"drop", 5001}, {"a", 17}}, 5000};
    const auto start = Call<&Contract::BatchPutStart>(request);
    ASSERT_TRUE(start.has_value());
    ASSERT_EQ(start->status, kOk);
    ASSERT_EQ(start->key_status,
              (std::vector{kOk, kOk, kOk, ErrorCode::REPLICA_IS_NOT_READY}));
    ASSERT_EQ(start->allocated_items.size(), 3u);
    auto& slots = start->allocated_items;
    EXPECT_EQ(slots[0].shard_idx, slots[1].shard_idx);
    EXPECT_NE(slots[1].shard_idx, slots[2].shard_idx);
    EXPECT_EQ(slots[1].offset, 4096u);
    EXPECT_EQ(slots[2].offset, 0u);

    BatchPutEndV2Request publish{"c", kEpoch, {}};
    for (size_t i = 0; i < 2; ++i) {
        const auto& slot = slots[i];
        ASSERT_EQ(slot.input_index, i);
        ASSERT_EQ(slot.object_size, request.items[i].object_size);
        ASSERT_EQ(slot.aligned_size, 4096u);
        std::string bytes(slot.object_size, 'a' + i);
        bytes.resize(slot.aligned_size, '\0');
        std::fstream file(Path(slot), std::ios::in | std::ios::out);
        ASSERT_TRUE(file.seekp(slot.offset).write(bytes.data(), bytes.size()));
        file.close();
        ASSERT_TRUE(file);
        publish.items.push_back({request.items[i].key,
                                 static_cast<uint32_t>(slot.shard_idx),
                                 slot.offset, std::nullopt});
    }
    publish.items[0].object_checksum = 0;
    const Keys keys{"b", "missing", "drop", "a", "b"};
    auto pending = Get(keys);
    ASSERT_TRUE(pending.has_value());
    ASSERT_EQ(pending->items.size(), keys.size());
    for (const auto& item : pending->items) EXPECT_EQ(item.status, kMiss);
    auto invisible = Exist(keys);
    ASSERT_TRUE(invisible.has_value());
    EXPECT_EQ(invisible->exists, std::vector<uint8_t>(keys.size(), 0));

    auto other = publish;
    ++other.server_epoch[0];
    auto wrong = Call<&Contract::BatchPutEndV2>(other);
    ASSERT_TRUE(wrong.has_value());
    EXPECT_EQ(wrong->status, ErrorCode::INVALID_WRITE);
    EXPECT_FALSE(index.Exists("a"));
    auto done = Call<&Contract::BatchPutEndV2>(publish);
    ASSERT_TRUE(done.has_value());
    EXPECT_EQ(done->key_status, std::vector<ErrorCode>(2, kOk));
    const auto id = static_cast<uint32_t>(slots[2].shard_idx);
    auto revoked = Call<&Contract::BatchPutRevokeV2>(
        BatchPutRevokeV2Request{"c", kEpoch, {{"drop", id, slots[2].offset}}});
    ASSERT_TRUE(revoked.has_value());
    EXPECT_EQ(revoked->key_status, std::vector<ErrorCode>{kOk});
    EXPECT_EQ(index.EntryCount(), 2u);

    auto exists = Exist(keys);
    ASSERT_TRUE(exists.has_value());
    ASSERT_EQ(exists->status, kOk);
    EXPECT_EQ(exists->exists, (std::vector<uint8_t>{1, 0, 0, 1, 1}));
    auto read = Get(keys);
    ASSERT_TRUE(read.has_value());
    ASSERT_EQ(read->status, kOk);
    ASSERT_EQ(read->items.size(), keys.size());
    EXPECT_EQ(read->read_protection_window_ms, 12345u);
    EXPECT_EQ(read->items[1].status, kMiss);
    EXPECT_EQ(read->items[2].status, kMiss);
    EXPECT_EQ(read->items[3].object_checksum, std::optional<uint32_t>{0});
    EXPECT_FALSE(read->items[0].object_checksum);
    for (size_t pos : {0, 3, 4}) {
        const auto& hit = read->items[pos];
        const auto& slot = slots[keys[pos] == "a" ? 0 : 1];
        ASSERT_EQ(hit.status, kOk);
        EXPECT_EQ(hit.file_path, slot.file_path);
        EXPECT_EQ(hit.shard_idx, slot.shard_idx);
        EXPECT_EQ(hit.offset, slot.offset);
        EXPECT_EQ(hit.aligned_size, slot.aligned_size);
        ASSERT_EQ(hit.object_size, slot.object_size);
        std::ifstream file(Path(hit));
        std::string bytes(hit.object_size, '\0');
        ASSERT_TRUE(file.seekg(hit.offset).read(bytes.data(), bytes.size()));
        EXPECT_EQ(bytes, std::string(slot.object_size, keys[pos].front()));
    }
}

TEST_F(DataHandlersTest, ExistAndMissDoNotHeatCommittedOrRetiringBucket) {
    // Install a deliberately old activation time without sleeping or
    // overriding the production clock.
    BucketKey bucket;
    ASSERT_EQ(pool.Acquire(Clock::now() + 1s, bucket), kOk);
    auto old =
        table.RegisterActive(bucket.bucket_id, config.bucket_capacity, 1);
    ASSERT_NE(old, nullptr);
    const auto slot = index.ReservePending("hot", 64, config.alignment, 2,
                                           config.pending_ttl_ms, old);
    ASSERT_EQ(slot.status, ReserveStatus::kOk);
    auto done = Call<&Contract::BatchPutEndV2>(
        BatchPutEndV2Request{"c", kEpoch, {{"hot", bucket.bucket_id, 0, 42}}});
    ASSERT_TRUE(done.has_value());
    ASSERT_EQ(done->key_status, std::vector<ErrorCode>{kOk});
    auto present = Exist({"hot", "hot", "miss"});
    ASSERT_TRUE(present.has_value());
    EXPECT_EQ(present->exists, (std::vector<uint8_t>{1, 1, 0}));
    auto missed = Get({"miss"});
    ASSERT_TRUE(missed.has_value());
    EXPECT_EQ(old->LastHitSec(), 1u);

    auto hot = Get({"hot", "miss", "hot"});
    ASSERT_TRUE(hot.has_value());
    ASSERT_EQ(hot->items.size(), 3u);
    EXPECT_EQ(hot->items[2].object_checksum, 42u);
    const auto last_hit = old->LastHitSec();
    EXPECT_GT(last_hit, 1u);
    RetireRequest retire;
    retire.allow_active = true;
    retire.check_submission_protection = false;
    ASSERT_EQ(table.TryRetire(bucket.bucket_id, retire),
              RetireResult::kRetired);
    auto retired = Get({"hot"});
    ASSERT_TRUE(retired.has_value());
    ASSERT_EQ(retired->items.size(), 1u);
    EXPECT_EQ(retired->items[0].status, kMiss);
    auto absent = Exist({"hot"});
    ASSERT_TRUE(absent.has_value());
    EXPECT_EQ(absent->exists, std::vector<uint8_t>{0});
    EXPECT_EQ(old->LastHitSec(), last_hit);
}

TEST_F(DataHandlersTest, BinaryKeysAndLargeBatchesPreserveAllPositions) {
    const ObjectKey binary("a\0b", 3);
    auto start = Call<&Contract::BatchPutStart>(
        BatchPutStartRequest{"c", {{binary, 5}}, 5000});
    ASSERT_TRUE(start.has_value());
    ASSERT_EQ(start->allocated_items.size(), 1u);
    const auto& slot = start->allocated_items.front();
    const auto id = static_cast<uint32_t>(slot.shard_idx);
    auto done = Call<&Contract::BatchPutEndV2>(
        BatchPutEndV2Request{"c", kEpoch, {{binary, id, slot.offset, 1}}});
    ASSERT_TRUE(done.has_value());
    ASSERT_EQ(done->key_status, std::vector<ErrorCode>{kOk});
    Keys keys(4097, binary);
    keys[1] = "a";
    keys[4095] = "a";
    auto read = Get(keys);
    auto exists = Exist(keys);
    ASSERT_TRUE(read.has_value() && exists.has_value());
    ASSERT_EQ(read->items.size(), keys.size());
    ASSERT_EQ(exists->exists.size(), keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        const bool hit = keys[i] == binary;
        EXPECT_EQ(read->items[i].status, hit ? kOk : kMiss);
        EXPECT_EQ(exists->exists[i], hit);
    }
}

TEST(DataHandlerExpansion, PreservesOrderAcrossInlineBoundary) {
    for (size_t n : {size_t{511}, size_t{512}, size_t{513}}) {
        Keys keys;
        keys.reserve(n);
        for (size_t i = 0; i < n; ++i) {
            keys.push_back(std::string("k\0", 2) + std::to_string(i % 257));
        }
        std::vector<size_t> out;
        size_t calls = 0;
        auto lookup = [&](const ObjectKey&, size_t& value) {
            value = calls++;
            return kOk;
        };
        ASSERT_EQ(detail::ReadDistinct(keys, out, lookup), kOk);
        ASSERT_EQ(out.size(), n);
        EXPECT_EQ(calls, 257u);
        for (size_t i = 0; i < n; ++i) EXPECT_EQ(out[i], i % 257);
    }
}

TEST(DataHandlerExpansion, HandlesHashCollisionsWrapAroundAndBinaryKeys) {
    constexpr size_t kMask = 1023;
    std::vector<ObjectKey> tail_slot_keys;
    std::vector<ObjectKey> head_slot_keys;
    for (size_t n = 0;
         tail_slot_keys.size() < 4 || head_slot_keys.size() < 3; ++n) {
        ObjectKey candidate = "c-" + std::to_string(n);
        const size_t slot = std::hash<std::string_view>{}(candidate) & kMask;
        if (slot == kMask && tail_slot_keys.size() < 4) {
            tail_slot_keys.push_back(std::move(candidate));
        } else if (slot == 0 && head_slot_keys.size() < 3) {
            head_slot_keys.push_back(std::move(candidate));
        }
    }

    Keys keys;
    // Interleave slot 1023 (wrap-around to 0..2), slot 0, and NUL-embedded keys
    // with duplicates and repeated misses.
    keys.insert(keys.end(), tail_slot_keys.begin(), tail_slot_keys.end());
    keys.insert(keys.end(), head_slot_keys.begin(), head_slot_keys.end());
    keys.emplace_back("bin", 3);
    keys.emplace_back("bin\0", 4);
    keys.emplace_back("bin\0a", 5);
    keys.emplace_back("bin\0b", 5);
    keys.push_back("miss");
    const size_t unique_count = keys.size();

    // Repeat every key in reverse order to exercise hit/miss replication across
    // wrapped probe chains.
    for (size_t i = unique_count; i > 0; --i) {
        keys.push_back(keys[i - 1]);
    }

    Keys lookups;
    std::vector<int> out;
    auto lookup = [&](const ObjectKey& key, int& value) {
        lookups.push_back(key);
        value = (key == "miss") ? -1 : static_cast<int>(lookups.size());
        return kOk;
    };
    ASSERT_EQ(detail::ReadDistinct(keys, out, lookup), kOk);
    ASSERT_EQ(lookups.size(), unique_count);
    ASSERT_EQ(out.size(), unique_count * 2);
    for (size_t i = 0; i < unique_count; ++i) {
        EXPECT_EQ(out[unique_count + (unique_count - 1 - i)], out[i]);
    }
    EXPECT_EQ(out[unique_count - 1], -1);
    EXPECT_EQ(out[unique_count], -1);
}

TEST(DataHandlerExpansion, PreservesNonEmptyOutputPrefixAcrossPaths) {
    for (size_t n : {size_t{512}, size_t{513}}) {
        Keys keys;
        keys.reserve(n);
        for (size_t i = 0; i < n; ++i) {
            keys.push_back((i % 3 == 0) ? ObjectKey("miss")
                                        : ("k-" + std::to_string(i % 17)));
        }
        std::vector<int> out{900, 901};
        size_t calls = 0;
        auto lookup = [&](const ObjectKey& key, int& value) {
            ++calls;
            value = (key == "miss") ? -1 : static_cast<int>(calls);
            return kOk;
        };
        ASSERT_EQ(detail::ReadDistinct(keys, out, lookup), kOk);
        ASSERT_EQ(out.size(), 2 + n);
        EXPECT_EQ(out[0], 900);
        EXPECT_EQ(out[1], 901);
        EXPECT_EQ(calls, 18u);
        for (size_t i = 0; i < n; ++i) {
            if (keys[i] == "miss") {
                EXPECT_EQ(out[2 + i], -1);
            } else {
                EXPECT_GT(out[2 + i], 0);
            }
        }
        // Verify repeated keys map to the exact same output value.
        EXPECT_EQ(out[2 + 1], out[2 + 1 + 51]);
        EXPECT_EQ(out[2 + 0], out[2 + 3]);
    }
}

TEST(DataHandlerExpansion, EachDistinctKeyIncludingMissIsReadOnce) {
    const Keys keys{"x", "miss", "x", "y", "miss", "y"};
    Keys lookups;
    std::vector<uint8_t> out;
    auto lookup = [&](const ObjectKey& key, uint8_t& value) {
        lookups.push_back(key);
        value = key != "miss";
        return kOk;
    };
    ASSERT_EQ(detail::ReadDistinct(keys, out, lookup), kOk);
    EXPECT_EQ(lookups, (Keys{"x", "miss", "y"}));
    EXPECT_EQ(out, (std::vector<uint8_t>{1, 0, 1, 1, 0, 1}));
}

TEST_F(DataHandlersTest, IndexMetricsCountOnlyAdmittedLookupBatches) {
    EXPECT_EQ(index.Metrics(), nullptr);
    IndexMetrics metrics;
    ObjectIndex measured(table, config.object_index_shards, &metrics);
    AllocationLane a(pool, table, measured);
    AllocationLane b(pool, table, measured);
    auto reads = MakeDataHandlers(pool, measured, {&a, &b});
    RpcCallContext ctx;
    const Keys keys{"x", "x", "y"};
    EXPECT_EQ(reads.batch_get_replica_list(ctx, {"c", keys}).status, kOk);
    EXPECT_EQ(reads.batch_exist_key(ctx, {"c", keys}).status, kOk);
    ctx.deadline = Clock::now();
    EXPECT_EQ(reads.batch_exist_key(ctx, {"c", keys}).status,
              ErrorCode::DFS_NETWORK_TIMEOUT);
    EXPECT_EQ(metrics.lookup_batches.load(), 2u);
    EXPECT_EQ(metrics.lookup_keys.load(), 6u);
    EXPECT_GT(metrics.lookup_ns.load(), 0u);
    EXPECT_EQ(metrics.get_keys[IndexMetrics::Miss].load(), 3u);
    EXPECT_EQ(metrics.exist_keys[IndexMetrics::Miss].load(), 3u);
}

TEST_F(DataHandlersTest, KeyMetricsExpandDuplicatesAndSeparateRetirement) {
    IndexMetrics m;
    ObjectIndex measured(table, config.object_index_shards, &m);
    AllocationLane a(pool, table, measured), b(pool, table, measured);
    auto api = MakeDataHandlers(pool, measured, {&a, &b});
    RpcCallContext ctx;
    ctx.lane_index = 0;
    auto start = api.batch_put_start(ctx, {"c", {{"x", 1}, {"y", 1}}, 0});
    ASSERT_EQ(start.allocated_items.size(), 2u);
    const uint32_t id = a.ActiveBucketId();
    const Keys keys{"x", "x", "y", "z"};
    ASSERT_EQ(api.batch_exist_key(ctx, {"c", keys}).status, kOk);
    EXPECT_EQ(m.exist_keys[IndexMetrics::Pending].load(), 3u);
    EXPECT_EQ(m.exist_keys[IndexMetrics::Miss].load(), 1u);
    BatchPutEndRequest end;
    end.client_id = "c";
    end.items = {{"x", kEpoch, id, 0, PutAction::END, std::nullopt},
                 {"y", kEpoch, id, 4096, PutAction::REVOKE, std::nullopt}};
    ASSERT_EQ(api.batch_put_end(ctx, end).key_status,
              (std::vector<ErrorCode>{kOk, kOk}));
    EXPECT_EQ(m.published.load(), 1u);
    EXPECT_EQ(m.revoked.load(), 1u);
    ASSERT_EQ(api.batch_get_replica_list(ctx, {"c", keys}).status, kOk);
    EXPECT_EQ(m.get_keys[IndexMetrics::Hit].load(), 2u);
    EXPECT_EQ(m.get_keys[IndexMetrics::Miss].load(), 2u);
    RetireRequest retire;
    retire.allow_active = true;
    retire.check_submission_protection = false;
    ASSERT_EQ(table.TryRetire(id, retire), RetireResult::kRetired);
    ASSERT_EQ(api.batch_exist_key(ctx, {"c", keys}).status, kOk);
    EXPECT_EQ(m.exist_keys[IndexMetrics::Retiring].load(), 2u);
    EXPECT_EQ(m.exist_keys[IndexMetrics::Miss].load(), 3u);
    EXPECT_EQ(m.get_keys[IndexMetrics::Retiring].load(), 0u);
}

TEST_F(DataHandlersTest, RejectsInvalidBindingsLaneIndexAndExpiredBudget) {
    ObjectIndex foreign(table, config.object_index_shards);
    EXPECT_THROW(MakeDataHandlers(pool, foreign, {&left, &right}),
                 std::invalid_argument);
    EXPECT_THROW(MakeDataHandlers(pool, index, {&left, &left}),
                 std::invalid_argument);
    EXPECT_THROW(MakeDataHandlers(pool, index, {}), std::invalid_argument);
    RpcCallContext ctx;
    const BatchPutStartRequest put{"c", {{"k", 17}}, 5000};
    ctx.lane_index = 2;
    EXPECT_EQ(handlers.batch_put_start(ctx, put).status,
              ErrorCode::INVALID_PARAMS);
    ctx.lane_index = 1;
    ctx.deadline = Clock::now();
    constexpr auto timeout = ErrorCode::DFS_NETWORK_TIMEOUT;
    EXPECT_EQ(handlers.batch_put_start(ctx, put).status, timeout);
    EXPECT_EQ(handlers.batch_get_replica_list(ctx, {"c", {"k"}}).status,
              timeout);
    EXPECT_EQ(handlers.batch_exist_key(ctx, {"c", {"k"}}).status, timeout);
    EXPECT_EQ(index.EntryCount(), 0u);
    ctx.deadline = Clock::now() + 1s;
    const auto start = handlers.batch_put_start(ctx, put);
    ASSERT_EQ(start.allocated_items.size(), 1u);
    EXPECT_EQ(start.allocated_items.front().shard_idx,
              static_cast<int32_t>(right.ActiveBucketId()));
}

TEST_F(DataHandlersTest, CorruptLocationRejectsBatchWithoutPartialReply) {
    BucketKey bucket;
    ASSERT_EQ(pool.Acquire(Clock::now() + 1s, bucket), kOk);
    auto invalid =
        table.RegisterActive(bucket.bucket_id, config.bucket_capacity * 2, 1);
    ASSERT_NE(invalid, nullptr);
    const auto size = config.bucket_capacity + 1;
    auto slot = index.ReservePending("invalid", size, config.alignment, 2,
                                     config.pending_ttl_ms, invalid);
    ASSERT_EQ(slot.status, ReserveStatus::kOk);
    ASSERT_EQ(index.CompletePending({"invalid", kEpoch, bucket.bucket_id, 0,
                                     PutAction::END, std::nullopt}),
              kOk);
    auto reply = Get({"missing", "invalid"});
    ASSERT_TRUE(reply.has_value());
    EXPECT_EQ(reply->status, ErrorCode::INTERNAL_ERROR);
    EXPECT_TRUE(reply->items.empty());
}

TEST_F(DataHandlersTest, MountOutageBlocksNewWorkButNotCompletion) {
    const BatchPutStartRequest request{"c", {{"a", 16}, {"b", 16}}};
    auto start = Call<&Contract::BatchPutStart>(request);
    ASSERT_TRUE(start.has_value());
    ASSERT_EQ(start->allocated_items.size(), 2u);
    const auto& a = start->allocated_items[0];
    const auto& b = start->allocated_items[1];
    const auto id = static_cast<uint32_t>(a.shard_idx);
    mounted = false;
    const BatchPutStartRequest next{"c", {{"new", 1}}};
    auto blocked = Call<&Contract::BatchPutStart>(next);
    auto read = Get({"a"});
    auto exists = Exist({"a"});
    ASSERT_TRUE(blocked && read && exists);
    EXPECT_EQ(blocked->status, kUnavailable);
    EXPECT_EQ(read->status, kUnavailable);
    EXPECT_EQ(exists->status, kUnavailable);
    EXPECT_EQ(index.EntryCount(), 2u);
    auto end = Call<&Contract::BatchPutEndV2>(
        BatchPutEndV2Request{"c", kEpoch, {{"a", id, a.offset, 1}}});
    auto revoke = Call<&Contract::BatchPutRevokeV2>(
        BatchPutRevokeV2Request{"c", kEpoch, {{"b", id, b.offset}}});
    ASSERT_TRUE(end && revoke);
    EXPECT_EQ(end->key_status, std::vector<ErrorCode>{kOk});
    EXPECT_EQ(revoke->key_status, std::vector<ErrorCode>{kOk});
    mounted = true;
    auto after = Exist({"a", "b"});
    ASSERT_TRUE(after.has_value());
    EXPECT_EQ(after->exists, (std::vector<uint8_t>{1, 0}));
    EXPECT_EQ(fatals, 0u);
}

TEST_F(DataHandlersTest, InvalidKeysAndLostLeaseNeverBecomeMisses) {
    for (const auto& keys : std::vector<Keys>{
             {}, {"x", ""}, {ObjectKey(kMaxObjectKeyLength + 1, 'z')}}) {
        auto read = Get(keys);
        auto exists = Exist(keys);
        ASSERT_TRUE(read.has_value() && exists.has_value());
        EXPECT_EQ(read->status, ErrorCode::INVALID_PARAMS);
        EXPECT_EQ(exists->status, ErrorCode::INVALID_PARAMS);
        EXPECT_TRUE(read->items.empty());
        EXPECT_TRUE(exists->exists.empty());
    }
    auto start = Call<&Contract::BatchPutStart>(
        BatchPutStartRequest{"c", {{"k", 1}}, 5000});
    ASSERT_TRUE(start.has_value());
    ASSERT_EQ(start->allocated_items.size(), 1u);
    lease = false;
    auto read = Get({"k"});
    auto exists = Exist({"k"});
    ASSERT_TRUE(read.has_value() && exists.has_value());
    EXPECT_EQ(read->status, kUnavailable);
    EXPECT_EQ(exists->status, kUnavailable);
    EXPECT_TRUE(read->items.empty());
    EXPECT_TRUE(exists->exists.empty());
    lease = true;
    EXPECT_EQ(handlers.batch_get_replica_list({}, {"c", {"k"}}).status,
              kUnavailable);
    EXPECT_EQ(handlers.batch_exist_key({}, {"c", {"k"}}).status, kUnavailable);
    auto done = Call<&Contract::BatchPutEndV2>(
        BatchPutEndV2Request{"c", kEpoch, {{"k", 1, 0, 7}}});
    ASSERT_TRUE(done.has_value());
    EXPECT_EQ(done->status, kUnavailable);
    EXPECT_FALSE(index.Exists("k"));
    EXPECT_EQ(fatals, 1u);
}

TEST_F(DataHandlersTest, BatchReadHandlesDecisionSlotCollisionsAndOver128Keys) {
    // The two lanes already own 1 and 2. Keep the same decision slots:
    // 25, 9 and 17 collide in slot 1, while 26 uses slot 2.
    constexpr uint32_t kFirst = 25;
    constexpr uint32_t kSecond = 26;
    auto b1 = table.RegisterActive(kFirst, config.bucket_capacity, 1);
    auto b2 = table.RegisterActive(kSecond, config.bucket_capacity, 1);
    auto b9 = table.RegisterActive(9, config.bucket_capacity, 1);
    auto b17 = table.RegisterActive(17, config.bucket_capacity, 1);
    ASSERT_TRUE(b1 && b2 && b9 && b17);

    auto put = [&](const std::shared_ptr<LocalBucket>& b, const ObjectKey& key,
                   uint32_t size, std::optional<uint64_t> crc) {
        const auto r = index.ReservePending(key, size, config.alignment, 2,
                                            config.pending_ttl_ms, b);
        ASSERT_EQ(r.status, ReserveStatus::kOk) << key;
        ASSERT_EQ(index.CompletePending({key, kEpoch, b->BucketId(), r.offset,
                                         PutAction::END, crc}),
                  kOk)
            << key;
    };

    put(b1, "k1", 100, 0ULL);
    put(b2, "k2", 200, std::nullopt);
    put(b9, "k9", 300, 99ULL);
    put(b17, "k17", 400, 17ULL);
    ASSERT_TRUE(table.Seal(17, 3, LocalBucket::Clock::now(), false));

    RetireRequest retire;
    retire.allow_active = true;
    retire.check_submission_protection = false;
    ASSERT_EQ(table.TryRetire(9, retire), RetireResult::kRetired);

    Keys keys;
    keys.reserve(160);
    for (int i = 0; i < 32; ++i) {
        keys.push_back("k1");
        keys.push_back("k9");
        keys.push_back("k17");
        keys.push_back("k2");
        keys.push_back("miss-" + std::to_string(i));
    }

    auto exist_resp = Exist(keys);
    ASSERT_TRUE(exist_resp.has_value());
    ASSERT_EQ(exist_resp->status, kOk);
    ASSERT_EQ(exist_resp->exists.size(), keys.size());
    EXPECT_EQ(b1->LastHitSec(), 1u);
    EXPECT_EQ(b2->LastHitSec(), 1u);
    EXPECT_EQ(b9->LastHitSec(), 1u);
    EXPECT_EQ(b17->LastHitSec(), 1u);

    auto get_resp = Get(keys);
    ASSERT_TRUE(get_resp.has_value());
    ASSERT_EQ(get_resp->status, kOk);
    ASSERT_EQ(get_resp->items.size(), keys.size());
    for (size_t i = 0; i < 32; ++i) {
        const size_t base = i * 5;
        EXPECT_EQ(exist_resp->exists[base + 0], 1u);
        EXPECT_EQ(exist_resp->exists[base + 1], 0u);
        EXPECT_EQ(exist_resp->exists[base + 2], 1u);
        EXPECT_EQ(exist_resp->exists[base + 3], 1u);
        EXPECT_EQ(exist_resp->exists[base + 4], 0u);

        EXPECT_EQ(get_resp->items[base + 0].status, kOk);
        EXPECT_EQ(get_resp->items[base + 0].shard_idx, kFirst);
        EXPECT_EQ(get_resp->items[base + 0].object_checksum,
                  std::optional<uint32_t>{0});
        EXPECT_EQ(get_resp->items[base + 1].status, kMiss);
        EXPECT_EQ(get_resp->items[base + 2].status, kOk);
        EXPECT_EQ(get_resp->items[base + 2].shard_idx, 17);
        EXPECT_EQ(get_resp->items[base + 2].object_checksum,
                  std::optional<uint32_t>{17});
        EXPECT_EQ(get_resp->items[base + 3].status, kOk);
        EXPECT_EQ(get_resp->items[base + 3].shard_idx, kSecond);
        EXPECT_FALSE(get_resp->items[base + 3].object_checksum.has_value());
        EXPECT_EQ(get_resp->items[base + 4].status, kMiss);
    }
    EXPECT_GT(b1->LastHitSec(), 1u);
    EXPECT_GT(b2->LastHitSec(), 1u);
    EXPECT_EQ(b9->LastHitSec(), 1u);
    EXPECT_GT(b17->LastHitSec(), 1u);
}

TEST(DataHandlersPackedTest, EndToEndBinaryLengthsDuplicatesEndRevoke) {
    ServerConfig config{.bucket_capacity = 65536,
                        .write_lanes_per_server = 2,
                        .bucket_create_concurrency = 1,
                        .object_index_shards = 16,
                        .rpc_io_threads = 2,
                        .read_pool_threads = 4,
                        .read_pool_groups = 2,
                        .rpc_packed_keys = true,
                        .write_end_pool_threads = 1,
                        .read_protection_window_ms = 12345};
    ScopedTempDir root;
    ASSERT_FALSE(root.path().empty());
    PosixBucketFiles files{root.path().string()};
    std::atomic<bool> lease{true};
    std::atomic<bool> mounted{true};
    BucketPool pool{
        config,
        kEpoch,
        files,
        {[&] { return lease.load(); }, [&] { return mounted.load(); },
         [](BucketPool::FatalError) {}}};
    BucketSlabPool slabs;
    LocalBucketTable table{slabs, 8};
    ObjectIndex index{table, config.object_index_shards};
    AllocationLane left{pool, table, index};
    AllocationLane right{pool, table, index};
    auto handlers = MakeDataHandlers(pool, index, {&left, &right});
    RpcServer rpc{config,
                  kEpoch,
                  {"127.0.0.1", 0, config.rpc_packed_keys},
                  handlers,
                  {[&] { return pool.LeaseValidForAllocation(); }, {}}};
    auto confirm = [](ServerLifecycle::Stage, Clock::time_point) {
        return ServerLifecycle::Result::Confirmed;
    };
    ServerLifecycle service{
        rpc, pool, {&left, &right}, {confirm, confirm, {}, [&] {
                                         return lease.load();
                                     }}};
    ASSERT_EQ(service.Start(Clock::now() + 5s), kOk);

    coro_rpc::coro_rpc_client client;
    ASSERT_FALSE(syncAwait(
        client.connect("127.0.0.1", std::to_string(rpc.port()))));

    const std::string one("a");
    const std::string bin("bin\0key\0z", 9);
    const std::string max_key(kMaxObjectKeyLength, 'k');
    const std::string rev_key("rev\0key", 7);

    auto start = syncAwait(client.call<&Contract::BatchPutStart>(
        BatchPutStartRequest{
            "c1",
            {{one, 10}, {bin, 20}, {bin, 20}, {max_key, 30}, {rev_key, 40}},
            5000}));
    ASSERT_TRUE(start.has_value());
    ASSERT_EQ(start->status, kOk);
    EXPECT_EQ(start->key_status,
              (std::vector{kOk, kOk, ErrorCode::REPLICA_IS_NOT_READY, kOk,
                           kOk}));
    ASSERT_EQ(start->allocated_items.size(), 4u);

    auto dup_existing = syncAwait(client.call<&Contract::BatchPutStart>(
        BatchPutStartRequest{"c1", {{bin, 20}}, 5000}));
    ASSERT_TRUE(dup_existing.has_value());
    ASSERT_EQ(dup_existing->status, kOk);
    EXPECT_EQ(dup_existing->key_status,
              (std::vector{ErrorCode::OBJECT_ALREADY_EXISTS}));

    const std::string keys_by_idx[] = {one, bin, bin, max_key, rev_key};
    BatchPutEndV2Request end{"c1", kEpoch, {}};
    BatchPutRevokeV2Request revoke{"c1", kEpoch, {}};
    for (const auto& alloc : start->allocated_items) {
        if (alloc.input_index == 4) {
            revoke.items.push_back({keys_by_idx[alloc.input_index],
                                    static_cast<uint32_t>(alloc.shard_idx),
                                    alloc.offset});
        } else {
            const std::optional<uint64_t> crc =
                alloc.input_index == 1 ? std::optional<uint64_t>{0}
                                       : std::nullopt;
            end.items.push_back({keys_by_idx[alloc.input_index],
                                 static_cast<uint32_t>(alloc.shard_idx),
                                 alloc.offset, crc});
        }
    }

    auto bad_epoch = end;
    ++bad_epoch.server_epoch[0];
    EXPECT_EQ(syncAwait(client.call<&Contract::BatchPutEndV2>(bad_epoch))
                  ->status,
              ErrorCode::INVALID_WRITE);

    auto end_res = syncAwait(client.call<&Contract::BatchPutEndV2>(end));
    ASSERT_TRUE(end_res.has_value());
    EXPECT_EQ(end_res->status, kOk);
    EXPECT_EQ(end_res->key_status, std::vector(3, kOk));

    auto rev_res = syncAwait(client.call<&Contract::BatchPutRevokeV2>(revoke));
    ASSERT_TRUE(rev_res.has_value());
    EXPECT_EQ(rev_res->status, kOk);
    EXPECT_EQ(rev_res->key_status, (std::vector{kOk}));

    const Keys query{one, bin, max_key, rev_key, "miss"};
    auto exist = syncAwait(
        client.call<&Contract::BatchExistKey>(
            BatchExistKeyRequest{"c1", query, 5000}));
    ASSERT_TRUE(exist.has_value());
    ASSERT_EQ(exist->status, kOk);
    EXPECT_EQ(exist->exists, (std::vector<uint8_t>{1, 1, 1, 0, 0}));

    auto get = syncAwait(
        client.call<&Contract::BatchGetReplicaList>(
            BatchGetReplicaListRequest{"c1", query, 5000}));
    ASSERT_TRUE(get.has_value());
    ASSERT_EQ(get->status, kOk);
    ASSERT_EQ(get->items.size(), 5u);
    EXPECT_EQ(get->items[0].status, kOk);
    EXPECT_EQ(get->items[0].object_size, 10u);
    EXPECT_EQ(get->items[1].status, kOk);
    EXPECT_EQ(get->items[1].object_checksum, std::optional<uint32_t>{0});
    EXPECT_EQ(get->items[2].status, kOk);
    EXPECT_EQ(get->items[2].object_size, 30u);
    EXPECT_EQ(get->items[3].status, kMiss);
    EXPECT_EQ(get->items[4].status, kMiss);

    EXPECT_EQ(syncAwait(client.call<&Contract::BatchGetReplicaList>(
                            BatchGetReplicaListRequest{"c1", {""}, 5000}))
                  ->status,
              ErrorCode::INVALID_PARAMS);

    EXPECT_EQ(service.Stop(Clock::now() + 5s, 0ms), kOk);
}

TEST(DataHandlersPackedTest, StartPrefixTruncationAndThresholdParity) {
    for (bool packed : {false, true}) {
        SCOPED_TRACE(packed);
        ServerConfig config{.bucket_capacity = 65536,
                            .write_lanes_per_server = 2,
                            .bucket_create_concurrency = 1,
                            .object_index_shards = 16,
                            .rpc_io_threads = 2,
                            .read_pool_threads = 4,
                            .read_pool_groups = 2,
                            .rpc_packed_keys = packed,
                            .write_end_pool_threads = 1,
                            .read_protection_window_ms = 12345};
        ScopedTempDir root;
        ASSERT_FALSE(root.path().empty());
        PosixBucketFiles files{root.path().string()};
        std::atomic<bool> lease{true};
        std::atomic<bool> mounted{true};
        BucketPool pool{
            config,
            kEpoch,
            files,
            {[&] { return lease.load(); }, [&] { return mounted.load(); },
             [](BucketPool::FatalError) {}}};
        BucketSlabPool slabs;
        LocalBucketTable table{slabs, 8};
        ObjectIndex index{table, config.object_index_shards};
        AllocationLane left{pool, table, index};
        AllocationLane right{pool, table, index};
        auto handlers = MakeDataHandlers(pool, index, {&left, &right});
        RpcServer rpc{config,
                      kEpoch,
                      {"127.0.0.1", 0, packed, 100},
                      handlers,
                      {[&] { return pool.LeaseValidForAllocation(); }, {}}};
        auto confirm = [](ServerLifecycle::Stage, Clock::time_point) {
            return ServerLifecycle::Result::Confirmed;
        };
        ServerLifecycle service{
            rpc, pool, {&left, &right}, {confirm, confirm, {}, [&] {
                                             return lease.load();
                                         }}};
        ASSERT_EQ(service.Start(Clock::now() + 5s), kOk);

        coro_rpc::coro_rpc_client client;
        ASSERT_FALSE(syncAwait(
            client.connect("127.0.0.1", std::to_string(rpc.port()))));

        const std::string too_long(kMaxObjectKeyLength + 1, 'x');
        for (const auto& [prefix, bad, suffix] :
             std::vector<std::tuple<std::string, std::string, std::string>>{
                 {"p1", "", "p3"}, {"q1", too_long, "q3"}}) {
            auto start = syncAwait(client.call<&Contract::BatchPutStart>(
                BatchPutStartRequest{
                    "c1", {{prefix, 16}, {bad, 16}, {suffix, 16}}, 5000}));
            ASSERT_TRUE(start.has_value());
            EXPECT_EQ(start->status, kOk);
            EXPECT_EQ(start->key_status,
                      (std::vector{kOk, ErrorCode::INVALID_PARAMS,
                                   ErrorCode::INVALID_PARAMS}));
            ASSERT_EQ(start->allocated_items.size(), 1u);
            const auto& alloc = start->allocated_items[0];
            EXPECT_EQ(alloc.input_index, 0u);
            auto end = syncAwait(client.call<&Contract::BatchPutEndV2>(
                BatchPutEndV2Request{
                    "c1",
                    kEpoch,
                    {{prefix, static_cast<uint32_t>(alloc.shard_idx),
                      alloc.offset, std::nullopt}}}));
            ASSERT_TRUE(end.has_value());
            EXPECT_EQ(end->status, kOk);
            EXPECT_EQ(end->key_status, (std::vector{kOk}));
            auto exist = syncAwait(client.call<&Contract::BatchExistKey>(
                BatchExistKeyRequest{"c1", {prefix, suffix}, 5000}));
            ASSERT_TRUE(exist.has_value());
            EXPECT_EQ(exist->status, kOk);
            EXPECT_EQ(exist->exists, (std::vector<uint8_t>{1, 0}));
        }

        // Exact threshold (100 B) and over threshold (101 B) succeed identically.
        for (size_t second_len : {size_t{50}, size_t{51}}) {
            const std::string a(50, static_cast<char>('a' + (second_len - 50)));
            const std::string b(second_len,
                                static_cast<char>('m' + (second_len - 50)));
            auto st = syncAwait(client.call<&Contract::BatchPutStart>(
                BatchPutStartRequest{"c1", {{a, 8}, {b, 8}}, 5000}));
            ASSERT_TRUE(st.has_value());
            ASSERT_EQ(st->status, kOk);
            ASSERT_EQ(st->allocated_items.size(), 2u);
            const std::string ks[] = {a, b};
            BatchPutEndV2Request end{"c1", kEpoch, {}};
            for (const auto& alloc : st->allocated_items) {
                end.items.push_back({ks[alloc.input_index],
                                     static_cast<uint32_t>(alloc.shard_idx),
                                     alloc.offset, std::nullopt});
            }
            auto end_res =
                syncAwait(client.call<&Contract::BatchPutEndV2>(end));
            ASSERT_TRUE(end_res.has_value());
            EXPECT_EQ(end_res->status, kOk);
            EXPECT_EQ(end_res->key_status, (std::vector{kOk, kOk}));
            auto get = syncAwait(client.call<&Contract::BatchGetReplicaList>(
                BatchGetReplicaListRequest{"c1", {a, b}, 5000}));
            ASSERT_TRUE(get.has_value());
            ASSERT_EQ(get->status, kOk);
            ASSERT_EQ(get->items.size(), 2u);
            EXPECT_EQ(get->items[0].status, kOk);
            EXPECT_EQ(get->items[1].status, kOk);
        }

        EXPECT_EQ(service.Stop(Clock::now() + 5s, 0ms), kOk);
    }
}

}  // namespace
}  // namespace mooncake::moonindex
