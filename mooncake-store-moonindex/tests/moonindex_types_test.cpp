#include <gtest/gtest.h>
#include <ylt/struct_pack.hpp>
#include <ylt/util/utils.hpp>

#include <array>
#include <cstdint>
#include <iostream>
#include <limits>
#include <optional>
#include <set>
#include <string>
#include <vector>

#include "moonindex/config.h"
#include "moonindex/dfs_generation.h"
#include "moonindex/rpc_contract.h"
#include "moonindex/rpc_types.h"

namespace mooncake::moonindex {
namespace {

constexpr char kUuid[] = "550e8400-e29b-41d4-a716-446655440000";
constexpr ServerEpoch kEpoch{0x55, 0x0e, 0x84, 0x00, 0xe2, 0x9b, 0x41, 0xd4,
                             0xa7, 0x16, 0x44, 0x66, 0x55, 0x44, 0x00, 0x00};
constexpr uint64_t kOffset = 1ULL << 33;
constexpr uint64_t kTimestamp = 1ULL << 32;
constexpr uint32_t kChecksum = 0xfedcba98;

template <typename T>
auto RoundTrip(const T& message) {
    return struct_pack::deserialize<T>(struct_pack::serialize(message));
}

TEST(MoonIndexTypes, CanonicalUuidOnly) {
    EXPECT_EQ(ParseServerEpoch(kUuid), kEpoch);
    EXPECT_EQ(FormatServerEpoch(kEpoch), kUuid);
    for (auto invalid : {"550e8400-e29b-41d4-a716-44665544000",
                         "550E8400-e29b-41d4-a716-446655440000",
                         "550e8400_e29b-41d4-a716-446655440000",
                         "550e8400-e29b-11d4-a716-446655440000",
                         "550e8400-e29b-41d4-c716-446655440000"}) {
        EXPECT_FALSE(ParseServerEpoch(invalid)) << invalid;
    }
    EXPECT_FALSE(FormatServerEpoch(ServerEpoch{}));

    const auto first = GenerateServerEpoch();
    const auto second = GenerateServerEpoch();
    const auto formatted = FormatServerEpoch(first);
    ASSERT_TRUE(formatted);
    EXPECT_EQ(ParseServerEpoch(*formatted), first);
    EXPECT_TRUE(FormatServerEpoch(second));
    EXPECT_NE(first, second);
}

TEST(MoonIndexTypes, AllocationIdentityAndStates) {
    static_assert(sizeof(BucketEntryState) == 1);
    static_assert(static_cast<uint8_t>(BucketEntryState::PENDING) == 0);
    static_assert(static_cast<uint8_t>(BucketEntryState::COMMITTED) == 1);
    static_assert(sizeof(LocalBucketState) == 1);
    static_assert(static_cast<uint8_t>(LocalBucketState::PRECREATED) == 0);
    static_assert(static_cast<uint8_t>(LocalBucketState::ACTIVE) == 1);
    static_assert(static_cast<uint8_t>(LocalBucketState::SEALED) == 2);
    static_assert(static_cast<uint8_t>(LocalBucketState::RETIRING) == 3);
    static_assert(static_cast<uint8_t>(LocalBucketState::CLEANING) == 4);
    static_assert(kMaxObjectKeyLength == 65535);
    static_assert(kMaxObjectSize == (1ULL << 32) - 1);

    EXPECT_FALSE(IsValidBucketId(0));
    EXPECT_TRUE(IsValidBucketId(1));
    EXPECT_TRUE(IsValidBucketId(INT32_MAX));
    EXPECT_FALSE(IsValidBucketId(uint32_t{INT32_MAX} + 1));

    const AllocationLocation location{{kEpoch, 1}, kOffset};
    auto other = location;
    other.bucket.server_epoch[0]++;
    EXPECT_NE(other, location);
    other = location;
    other.bucket.bucket_id++;
    EXPECT_NE(other, location);
    other = location;
    other.offset += 4096;
    EXPECT_NE(other, location);
}

TEST(MoonIndexTypes, GenerationEncodesBucketAndAlignedOffset) {
    constexpr DfsLayout config{4ULL << 30, 4096};
    static_assert(EncodeDfsGeneration(config, 7, 0) == 30064771072ULL);
    static_assert(EncodeDfsGeneration(config, 7, 4096) == 30064771073ULL);
    static_assert(EncodeDfsGeneration(config, 8, 0) == 34359738368ULL);
    constexpr DfsLayout wide{16ULL << 30, 8192};
    const auto value = EncodeDfsGeneration(wide, 7, 1ULL << 33);
    ASSERT_TRUE(value);
    EXPECT_EQ(*value, (7ULL << 32) + (1ULL << 20));
    EXPECT_TRUE(IsValidDfsGeneration(wide, *value));
    EXPECT_FALSE(IsValidDfsGeneration(config, *value));
    EXPECT_FALSE(EncodeDfsGeneration(config, 0, 0));
    EXPECT_FALSE(EncodeDfsGeneration(config, UINT32_MAX, 0));
    EXPECT_FALSE(EncodeDfsGeneration(config, 1, 1));
    EXPECT_FALSE(EncodeDfsGeneration(config, 1, config.bucket_capacity));
    EXPECT_FALSE(EncodeDfsGeneration(config, 1, UINT64_MAX));
    EXPECT_FALSE(IsValidDfsGeneration(config, 0));
    EXPECT_FALSE(IsValidDfsGeneration(config, 101));
    EXPECT_FALSE(IsValidDfsGeneration(config, 1ULL << 63));
}

TEST(MoonIndexConfig, RejectGenerationWrapAtStartup) {
    DfsLayout config{1ULL << 44, 4096};
    auto valid = [&] {
        ServerConfig server;
        server.bucket_capacity = config.bucket_capacity;
        server.alignment = config.alignment;
        return server.Validate();
    };
    ASSERT_TRUE(valid());
    const auto last = config.bucket_capacity - config.alignment;
    const auto value = EncodeDfsGeneration(config, INT32_MAX, last);
    ASSERT_TRUE(value);
    EXPECT_EQ(*value, 0x7fffffffffffffffULL);
    EXPECT_TRUE(IsValidDfsGeneration(config, *value));

    config.bucket_capacity += config.alignment;
    EXPECT_FALSE(valid());
    EXPECT_FALSE(EncodeDfsGeneration(config, 1, 1ULL << 44));
    config.alignment = 0;
    EXPECT_FALSE(EncodeDfsGeneration(config, 1, 0));
    EXPECT_FALSE(IsValidDfsGeneration(config, *value));
}

TEST(MoonIndexTypes, DecodeUsesActualAlignmentAndRejectsBadBlocks) {
    constexpr DfsLayout config{16ULL << 30, 8192};
    const auto item = DecodeDfsGeneration(config, (7ULL << 32) + (1 << 20));
    ASSERT_TRUE(item);
    EXPECT_EQ(item->bucket_id, 7u);
    EXPECT_EQ(item->offset, 1ULL << 33);
    EXPECT_FALSE(DecodeDfsGeneration(config, (7ULL << 32) + (1 << 21)));
    EXPECT_FALSE(DecodeDfsGeneration(config, UINT64_MAX));
    EXPECT_FALSE(DecodeDfsGeneration(config, 101));
    constexpr DfsLayout max{1ULL << 44, 4096};
    const auto last = DecodeDfsGeneration(max, INT64_MAX);
    ASSERT_TRUE(last);
    EXPECT_EQ(last->bucket_id, INT32_MAX);
    EXPECT_EQ(last->offset, max.bucket_capacity - 4096);
}

TEST(MoonIndexConfig, RequiredCapacityAndDerivedPoolSize) {
    ServerConfig config;
    EXPECT_FALSE(config.Validate());
    config.bucket_capacity = 4ULL << 30;
    EXPECT_TRUE(config.Validate());
    EXPECT_EQ(config.write_lanes_per_server, 8u);
    EXPECT_EQ(config.ReadyBucketTarget(), 16u);
    EXPECT_EQ(config.rpc_io_threads, 8u);
    EXPECT_EQ(config.read_pool_queue_size, 2048u);
    EXPECT_EQ(config.read_pool_groups, 1u);
    EXPECT_TRUE(config.rpc_packed_keys);
    EXPECT_EQ(config.write_lane_queue_size, 2048u);
    EXPECT_EQ(config.write_end_queue_size, 2048u);
    EXPECT_EQ(config.invalidate_queue_size, 512u);
    EXPECT_EQ(config.control_queue_size, 256u);
    config.write_lanes_per_server = 3;
    EXPECT_EQ(config.ReadyBucketTarget(), 6u);
    config.write_lanes_per_server = 0;
    EXPECT_FALSE(config.Validate());
    config.write_lanes_per_server = INT32_MAX;
    EXPECT_FALSE(config.Validate());
}

TEST(MoonIndexConfig, RejectInvalidLayoutAndQueueLimits) {
    ServerConfig config{.bucket_capacity = 8192};
    for (uint64_t alignment : {0, 2048, 4097, 16384}) {
        config.alignment = alignment;
        EXPECT_FALSE(config.Validate());
    }
    config.alignment = 4096;
    config.bucket_capacity = 8193;
    EXPECT_FALSE(config.Validate());
    config.bucket_capacity = uint64_t{1} << 63;
    EXPECT_FALSE(config.Validate());

    config.bucket_capacity = 8192;
    EXPECT_TRUE(config.Validate());

    auto bad = config;
    bad.rpc_io_threads = 0;
    EXPECT_FALSE(bad.Validate());
    bad = config;
    bad.read_pool_threads = 0;
    EXPECT_FALSE(bad.Validate());
    bad = config;
    bad.read_pool_queue_size = 0;
    EXPECT_FALSE(bad.Validate());
    bad = config;
    bad.read_pool_groups = 0;
    EXPECT_FALSE(bad.Validate());
    bad = config;
    bad.read_pool_groups = bad.read_pool_threads + 1;
    EXPECT_FALSE(bad.Validate());
    bad = config;
    bad.read_pool_queue_size = 4;
    bad.read_pool_groups = 5;
    EXPECT_FALSE(bad.Validate());
    bad = config;
    bad.write_lane_queue_size = 0;
    EXPECT_FALSE(bad.Validate());
    bad = config;
    bad.write_end_pool_threads = 0;
    EXPECT_FALSE(bad.Validate());
    bad = config;
    bad.write_end_queue_size = 0;
    EXPECT_FALSE(bad.Validate());
    bad = config;
    bad.invalidate_queue_size = 0;
    EXPECT_FALSE(bad.Validate());
    bad = config;
    bad.control_queue_size = 0;
    EXPECT_FALSE(bad.Validate());

    EXPECT_EQ(config.object_index_shards, kDefaultObjectIndexShards);
    for (uint32_t valid : {1u, 64u, 4096u, 16384u, 131072u}) {
        auto ok = config;
        ok.object_index_shards = valid;
        EXPECT_TRUE(ok.Validate()) << valid;
    }
    for (uint32_t invalid : {0u, 3u, 4097u, 16385u, 131073u, 262144u}) {
        auto err = config;
        err.object_index_shards = invalid;
        EXPECT_FALSE(err.Validate()) << invalid;
    }

    EXPECT_EQ(config.object_index_initial_slots_per_shard, 0u);
    for (uint32_t valid : {0u, 16u, 64u, 131072u}) {
        auto ok = config;
        ok.object_index_initial_slots_per_shard = valid;
        EXPECT_TRUE(ok.Validate()) << valid;
    }
    for (uint32_t invalid :
         {1u, 8u, 15u, 24u, 31u, (uint32_t{1} << 30) + 1, uint32_t{1} << 31}) {
        auto err = config;
        err.object_index_initial_slots_per_shard = invalid;
        EXPECT_FALSE(err.Validate()) << invalid;
    }
    // Reject pre-reservation whose directory bytes exceed memory_budget_bytes.
    auto budget_cfg = config;
    budget_cfg.object_index_shards = 16;
    budget_cfg.memory_budget_bytes = 10000;
    budget_cfg.object_index_initial_slots_per_shard = 64;  // 9216 B <= 10000 B
    EXPECT_TRUE(budget_cfg.Validate());
    budget_cfg.object_index_initial_slots_per_shard = 128;  // 18432 B > 10000 B
    EXPECT_FALSE(budget_cfg.Validate());
}

TEST(MoonIndexConfig, GcRenewalReservesTimeForBothCalls) {
    ServerConfig cfg{.bucket_capacity = 4096};
    EXPECT_EQ(cfg.gc_lease_renew_timeout_ms, 2000u);
    // Two RPCs must fit strictly inside the 7s remaining after the tick.
    cfg.gc_lease_renew_timeout_ms = 3499;
    EXPECT_TRUE(cfg.Validate());
    cfg.gc_lease_renew_timeout_ms = 3500;
    EXPECT_FALSE(cfg.Validate());
    cfg.keepalive_interval_ms = 4999;
    EXPECT_TRUE(cfg.Validate());
    cfg.server_lease_ttl_ms = 14999;
    EXPECT_FALSE(cfg.Validate());
    cfg.gc_lease_renew_timeout_ms = 0;
    EXPECT_FALSE(cfg.Validate());
    // A 32-bit sum of the interval and two timeouts would wrap here.
    cfg.gc_lease_renew_timeout_ms = std::numeric_limits<int32_t>::max();
    EXPECT_FALSE(cfg.Validate());
}

TEST(MoonIndexConfig, LeaseProtectionMemoryAndGcInvariants) {
    const ServerConfig base{.bucket_capacity = 4096};
    ASSERT_TRUE(base.Validate());

    // Lease TTL, safety margin, and keepalive cadence.
    auto cfg = base;
    cfg.server_lease_ttl_ms = cfg.lease_safety_margin_ms;
    EXPECT_FALSE(cfg.Validate());
    cfg = base;
    cfg.keepalive_interval_ms =
        cfg.server_lease_ttl_ms - cfg.lease_safety_margin_ms;
    EXPECT_FALSE(cfg.Validate());

    // Protection windows and overflow checks.
    cfg = base;
    cfg.submission_protection_ms = 32999;
    EXPECT_FALSE(cfg.Validate());
    cfg.pending_ttl_ms = 29000;
    cfg.submission_protection_ms = 32000;
    EXPECT_FALSE(cfg.Validate());
    cfg = base;
    cfg.gc_retire_grace_period_ms = 28000;
    EXPECT_TRUE(cfg.Validate());
    cfg.gc_retire_grace_period_ms--;
    EXPECT_FALSE(cfg.Validate());
    cfg = base;
    cfg.read_protection_window_ms = std::numeric_limits<uint32_t>::max();
    EXPECT_FALSE(cfg.Validate());
    cfg = base;
    cfg.offline_epoch_grace_period_ms = cfg.read_protection_window_ms - 1;
    EXPECT_FALSE(cfg.Validate());

    // Two-tier local memory watermarks: 0 < low < evict < hard <= 100.
    cfg = base;
    cfg.memory_budget_bytes = 0;
    EXPECT_FALSE(cfg.Validate());
    cfg = base;
    cfg.local_mem_low_watermark_pct = 0;
    EXPECT_FALSE(cfg.Validate());
    cfg = base;
    cfg.local_mem_low_watermark_pct = cfg.local_mem_evict_watermark_pct;
    EXPECT_FALSE(cfg.Validate());
    cfg = base;
    cfg.local_mem_evict_watermark_pct = cfg.local_mem_hard_reject_watermark_pct;
    EXPECT_FALSE(cfg.Validate());
    cfg = base;
    cfg.local_mem_hard_reject_watermark_pct = 101;
    EXPECT_FALSE(cfg.Validate());

    EXPECT_EQ(base.group_size, 16u);
    EXPECT_EQ(base.max_snapshot_age_ms, 15000u);
    EXPECT_EQ(base.low_utilization_threshold_pct, 5u);
    EXPECT_EQ(base.low_utilization_evict_batch_size, 4u);
    EXPECT_EQ(base.low_utilization_check_interval_ms, 30000u);
    EXPECT_FALSE(base.max_cluster_buckets.has_value());
    EXPECT_EQ(base.gc_high_watermark_pct, 85u);
    EXPECT_EQ(base.gc_eviction_ratio_pct, 10u);
    EXPECT_FALSE(base.HasGcCapacityConfig());
    cfg = base;
    cfg.local_mem_check_interval_ms = kMinLocalMemCheckIntervalMs - 1;
    EXPECT_FALSE(cfg.Validate());
    cfg.local_mem_check_interval_ms = kMinLocalMemCheckIntervalMs;
    EXPECT_TRUE(cfg.Validate());
    cfg = base;
    cfg.low_utilization_evict_batch_size = 0;
    EXPECT_FALSE(cfg.Validate());
    cfg = base;
    cfg.low_utilization_check_interval_ms =
        kMinLowUtilizationCheckIntervalMs - 1;
    EXPECT_FALSE(cfg.Validate());
    cfg.low_utilization_check_interval_ms = kMinLowUtilizationCheckIntervalMs;
    EXPECT_TRUE(cfg.Validate());
    cfg = base;
    cfg.max_cluster_buckets = 1000;
    EXPECT_TRUE(cfg.Validate());
    EXPECT_TRUE(cfg.HasGcCapacityConfig());
    EXPECT_EQ(cfg.GcHighWatermarkBuckets(), 850u);
    EXPECT_EQ(cfg.GcRoundEvictionBuckets(), 100u);
    cfg.max_cluster_buckets = 1;
    EXPECT_EQ(cfg.GcHighWatermarkBuckets(), 0u);
    EXPECT_EQ(cfg.GcRoundEvictionBuckets(), 1u);
    cfg.max_cluster_buckets = 0;
    EXPECT_TRUE(cfg.Validate());
    EXPECT_EQ(cfg.GcHighWatermarkBuckets(), 0u);
    EXPECT_EQ(cfg.GcRoundEvictionBuckets(), 0u);
    cfg = base;
    cfg.gc_high_watermark_pct = 0;
    EXPECT_FALSE(cfg.Validate());
    cfg.gc_high_watermark_pct = 101;
    EXPECT_FALSE(cfg.Validate());
    cfg = base;
    cfg.gc_eviction_ratio_pct = 0;
    EXPECT_FALSE(cfg.Validate());
    cfg.gc_eviction_ratio_pct = 101;
    EXPECT_FALSE(cfg.Validate());
    cfg = base;
    cfg.group_size = 0;
    EXPECT_FALSE(cfg.Validate());
    cfg = base;
    cfg.max_snapshot_age_ms = 0;
    EXPECT_FALSE(cfg.Validate());

    EXPECT_EQ(base.gc_push_threads, 4u);
    EXPECT_EQ(base.gc_push_queue_size, 32u);
    EXPECT_EQ(base.gc_peer_timeout_ms, 2000u);
    cfg = base;
    cfg.gc_push_threads = 0;
    EXPECT_FALSE(cfg.Validate());
    cfg = base;
    cfg.gc_push_queue_size = 0;
    EXPECT_FALSE(cfg.Validate());
    cfg = base;
    cfg.gc_peer_timeout_ms = 0;
    EXPECT_FALSE(cfg.Validate());

    // GC cleaning retry and reconcile bounds.
    cfg = base;
    cfg.cleaning_retry_max_ms = cfg.cleaning_retry_min_ms - 1;
    EXPECT_FALSE(cfg.Validate());
    EXPECT_EQ(base.arena_reclaim_concurrency, 2u);
    cfg = base;
    cfg.worker_reclaim_concurrency = 0;
    EXPECT_FALSE(cfg.Validate());
    cfg = base;
    cfg.arena_reclaim_concurrency = 0;
    EXPECT_FALSE(cfg.Validate());
    cfg.arena_reclaim_concurrency = 5;
    EXPECT_FALSE(cfg.Validate());
    cfg.arena_reclaim_concurrency = 4;
    EXPECT_TRUE(cfg.Validate());
    cfg = base;
    cfg.online_reconcile_interval_ms = 0;
    EXPECT_FALSE(cfg.Validate());
    cfg = base;
    cfg.online_reconcile_orphan_cooldown_ms = 0;
    EXPECT_FALSE(cfg.Validate());
}

TEST(MoonIndexRpc, PutStartPartialSuccess) {
    static_assert(sizeof(ErrorCode) == 4);
    static_assert(static_cast<int32_t>(ErrorCode::REPLICA_IS_NOT_READY) ==
                  -703);
    static_assert(static_cast<int32_t>(ErrorCode::OBJECT_ALREADY_EXISTS) ==
                  -705);
    const ObjectKey key("a\0b", 3);
    auto request = RoundTrip(BatchPutStartRequest{
        "client",
        {{"old", 1}, {key, 42}, {key, 42}, {"bad", 0}, {"tail", 8}},
        500});
    ASSERT_TRUE(request);
    ASSERT_EQ(request->items.size(), 5u);
    EXPECT_EQ(request->items[1].key, key);
    EXPECT_EQ(request->items[1].object_size, 42u);
    EXPECT_EQ(request->rpc_timeout_ms, 500u);

    const std::vector<ErrorCode> statuses{
        ErrorCode::OBJECT_ALREADY_EXISTS, ErrorCode::OK,
        ErrorCode::REPLICA_IS_NOT_READY, ErrorCode::INVALID_PARAMS,
        ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS};
    auto response = RoundTrip(
        BatchPutStartResponse{ErrorCode::OK,
                              4096,
                              statuses,
                              {{1, kUuid, 7, kOffset, 42, 4096, kTimestamp}}});
    ASSERT_TRUE(response);
    EXPECT_EQ(response->status, ErrorCode::OK);
    EXPECT_EQ(response->key_status, statuses);
    ASSERT_EQ(response->allocated_items.size(), 1u);
    const auto& item = response->allocated_items.front();
    EXPECT_EQ(item.input_index, 1u);
    EXPECT_EQ(item.file_path, kUuid);
    EXPECT_EQ(item.shard_idx, 7);
    EXPECT_EQ(item.offset, kOffset);
    EXPECT_EQ(item.put_start_time_s, kTimestamp);
}

TEST(MoonIndexRpc, SeparateV2RoutesShareTheTerminalQueue) {
    auto end = RoundTrip(BatchPutEndV2Request{
        "client", kEpoch, {{"a", 7, kOffset, 1ULL << 42}}});
    auto revoke =
        RoundTrip(BatchPutRevokeV2Request{"client", kEpoch, {{"b", 8, 0}}});
    ASSERT_TRUE(end);
    ASSERT_TRUE(revoke);
    EXPECT_EQ(end->server_epoch, kEpoch);
    EXPECT_EQ(end->items.at(0).offset, kOffset);
    EXPECT_EQ(end->items.at(0).object_checksum, 1ULL << 42);
    EXPECT_EQ(revoke->server_epoch, kEpoch);
    EXPECT_EQ(revoke->items.at(0).bucket_id, 8u);
    auto response = RoundTrip(BatchPutEndResponse{
        ErrorCode::OK, {ErrorCode::OK, ErrorCode::INVALID_WRITE}});
    ASSERT_TRUE(response);
    EXPECT_EQ(response->key_status.at(1), ErrorCode::INVALID_WRITE);
}

TEST(MoonIndexRpc, AbsentAndZeroChecksumsAreDistinct) {
    auto request = RoundTrip(BatchPutEndV2Request{
        "client", kEpoch, {{"a", 1, 0, std::nullopt}, {"b", 2, 0, 0}}});
    ASSERT_TRUE(request);
    ASSERT_EQ(request->items.size(), 2u);
    EXPECT_FALSE(request->items[0].object_checksum);
    EXPECT_EQ(request->items[1].object_checksum, 0u);
    auto response = RoundTrip(BatchGetReplicaListResponse{
        ErrorCode::OK, kTimestamp, 25000,
        {{ErrorCode::OK, kUuid, 1, 0, 42, 4096, std::nullopt},
         {ErrorCode::OK, kUuid, 2, 0, 42, 4096, 0}}});
    ASSERT_TRUE(response);
    ASSERT_EQ(response->items.size(), 2u);
    EXPECT_FALSE(response->items[0].object_checksum);
    EXPECT_EQ(response->items[1].object_checksum, 0u);
}

TEST(MoonIndexRpc, GetPreservesOrderAndProtection) {
    const std::vector<ObjectKey> keys{"a", "b", "a"};
    auto request = RoundTrip(BatchGetReplicaListRequest{"client", keys, 500});
    ASSERT_TRUE(request);
    EXPECT_EQ(request->keys, keys);

    const GetReplicaListResponse hit{
        ErrorCode::OK, kUuid, INT32_MAX, kOffset, 42, 4096, kChecksum};
    GetReplicaListResponse miss;
    miss.status = ErrorCode::OBJECT_NOT_FOUND;
    auto response = RoundTrip(BatchGetReplicaListResponse{
        ErrorCode::OK, kTimestamp, 25000, {hit, miss, hit}});
    ASSERT_TRUE(response);
    EXPECT_EQ(response->read_lease_deadline_s, kTimestamp);
    EXPECT_EQ(response->read_protection_window_ms, 25000u);
    ASSERT_EQ(response->items.size(), keys.size());
    EXPECT_EQ(response->items[0].file_path, kUuid);
    EXPECT_EQ(response->items[0].shard_idx, INT32_MAX);
    EXPECT_EQ(response->items[1].status, ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_EQ(response->items[2].object_checksum, kChecksum);
}

TEST(MoonIndexRpc, ExistDistinguishesFailureFromMiss) {
    auto request = RoundTrip(BatchExistKeyRequest{"client", {"a", "b"}, 500});
    ASSERT_TRUE(request);
    EXPECT_EQ(request->keys, (std::vector<ObjectKey>{"a", "b"}));
    auto result = RoundTrip(BatchExistKeyResponse{ErrorCode::OK, {1, 0}});
    ASSERT_TRUE(result);
    EXPECT_EQ(result->exists, (std::vector<uint8_t>{1, 0}));
    auto failure =
        RoundTrip(BatchExistKeyResponse{ErrorCode::INTERNAL_ERROR, {}});
    ASSERT_TRUE(failure);
    EXPECT_EQ(failure->status, ErrorCode::INTERNAL_ERROR);
    EXPECT_TRUE(failure->exists.empty());
}

TEST(MoonIndexRpc, MissingBucketIncludesOriginalEpoch) {
    auto other = kEpoch;
    other[0]++;
    auto request = RoundTrip(BatchInvalidateDfsBucketsRequest{
        "client",
        {{kEpoch, 7}, {other, 7}},
        "dfs_read_enoent_before_lease_deadline"});
    ASSERT_TRUE(request);
    ASSERT_EQ(request->reports.size(), 2u);
    EXPECT_EQ(request->reports[0].server_epoch, kEpoch);
    EXPECT_EQ(request->reports[1].server_epoch, other);
    EXPECT_EQ(request->reports[1].bucket_id, 7u);
    const std::vector<MissingBucketVerifyStatus> statuses{
        MissingBucketVerifyStatus::MARKED_CLEANING,
        MissingBucketVerifyStatus::VERIFY_UNAVAILABLE};
    auto response =
        RoundTrip(BatchInvalidateDfsBucketsResponse{ErrorCode::OK, statuses});
    ASSERT_TRUE(response);
    EXPECT_EQ(response->results, statuses);
}

TEST(MoonIndexRpc, PingRoundTrip) {
    auto request = RoundTrip(PingRequest{"client-probe"});
    ASSERT_TRUE(request);
    EXPECT_EQ(request->client_id, "client-probe");

    auto response = RoundTrip(PingResponse{ErrorCode::OK, kEpoch});
    ASSERT_TRUE(response);
    EXPECT_EQ(response->status, ErrorCode::OK);
    EXPECT_EQ(response->server_epoch, kEpoch);
}

// Independent peer layout from eviction.md section 4. No bucket IDs or
// per-group ranks and weights are transmitted on either method.
namespace peer {

using Epoch = std::array<uint8_t, 16>;

struct Report {
    uint64_t term;
    Epoch leader;
    std::string address;
    Epoch owner;
    uint64_t sequence;
    uint64_t base_time;
    uint32_t width;
    uint32_t active;
    uint32_t sealed;
    uint32_t precreated;
    uint32_t retiring;
    uint32_t cleaning;
    uint32_t ordinary;
    std::vector<uint32_t> offsets;

    bool operator==(const Report&) const = default;
};

struct ReportReply {
    int32_t status;
    uint64_t term;

    bool operator==(const ReportReply&) const = default;
};

struct Cutoff {
    uint64_t hit;
    Epoch owner;
    uint32_t rank;

    bool operator==(const Cutoff&) const = default;
};

struct Policy {
    uint64_t term;
    uint64_t round;
    Epoch recipient;
    uint64_t sequence;
    uint32_t age_limit;
    uint8_t mode;
    std::optional<Cutoff> boundary;

    bool operator==(const Policy&) const = default;
};

struct PolicyReply {
    int32_t status;
    uint32_t selected;
    uint32_t retired;
    uint32_t skipped;

    bool operator==(const PolicyReply&) const = default;
};

template <typename Local, typename Mirror>
auto Exchange(const Mirror& message) {
    const auto bytes = struct_pack::serialize(message);
    auto local = struct_pack::deserialize<Local>(bytes);
    if (local) {
        const auto sent = struct_pack::serialize(*local);
        EXPECT_EQ(sent.size(), bytes.size());
        auto reply = struct_pack::deserialize<Mirror>(sent);
        EXPECT_TRUE(reply);
        if (reply) {
            EXPECT_EQ(*reply, message);
        }
    }
    return local;
}

}  // namespace peer

TEST(MoonIndexRpc, HeatSummaryMatchesIndependentPeerLayout) {
    auto owner = kEpoch;
    ++owner[15];
    peer::Report wire{7,     kEpoch, "10.0.0.2:50051",
                      owner, 42,     kTimestamp,
                      16,    1,      50,
                      2,     3,      4,
                      36,    {UINT32_MAX, 300, 0}};
    auto request = peer::Exchange<ReportBucketSummaryRequest>(wire);
    ASSERT_TRUE(request);
    EXPECT_EQ(request->leader_term, wire.term);
    EXPECT_EQ(request->target_epoch, wire.leader);
    EXPECT_EQ(request->server_id, wire.address);
    EXPECT_EQ(request->server_epoch, wire.owner);
    EXPECT_EQ(request->report_seq, wire.sequence);
    EXPECT_EQ(request->report_time_s, wire.base_time);
    EXPECT_EQ(request->group_size, wire.width);
    EXPECT_EQ(request->active_count, wire.active);
    EXPECT_EQ(request->sealed_count, wire.sealed);
    EXPECT_EQ(request->precreated_count, wire.precreated);
    EXPECT_EQ(request->retiring_count, wire.retiring);
    EXPECT_EQ(request->cleaning_count, wire.cleaning);
    EXPECT_EQ(request->eligible_count, wire.ordinary);
    EXPECT_EQ(request->heat_samples, wire.offsets);

    const auto size = struct_pack::serialize(*request).size();
    wire.ordinary = 0;
    wire.offsets.clear();
    auto empty = peer::Exchange<ReportBucketSummaryRequest>(wire);
    ASSERT_TRUE(empty);
    EXPECT_TRUE(empty->heat_samples.empty());
    EXPECT_EQ(size, struct_pack::serialize(*empty).size() + 3 * 4);
    auto reply = peer::Exchange<ReportBucketSummaryResponse>(
        peer::ReportReply{0, wire.term});
    ASSERT_TRUE(reply);
    EXPECT_EQ(reply->status, ErrorCode::OK);
    EXPECT_EQ(reply->leader_term, wire.term);
}

TEST(MoonIndexRpc, EvictionPolicyMatchesIndependentPeerLayout) {
    auto other = kEpoch;
    ++other[15];
    peer::Policy wire{7,     91, kEpoch,
                      42,    15000, 1,
                      peer::Cutoff{kTimestamp, other, 8}};
    auto request = peer::Exchange<ApplyEvictionPolicyRequest>(wire);
    ASSERT_TRUE(request);
    EXPECT_EQ(request->leader_term, wire.term);
    EXPECT_EQ(request->round_id, wire.round);
    EXPECT_EQ(request->target_epoch, wire.recipient);
    EXPECT_EQ(request->report_seq, wire.sequence);
    EXPECT_EQ(request->max_snapshot_age_ms, wire.age_limit);
    EXPECT_EQ(request->mode, OrdinaryMode::CUTOFF);
    ASSERT_TRUE(request->cutoff);
    EXPECT_EQ(request->cutoff->last_hit_sec, kTimestamp);
    EXPECT_EQ(request->cutoff->boundary_epoch, other);
    EXPECT_EQ(request->cutoff->local_rank, 8u);

    wire.boundary.reset();
    for (const auto mode : {OrdinaryMode::NONE, OrdinaryMode::ALL}) {
        wire.mode = mode == OrdinaryMode::NONE ? 0 : 2;
        auto policy = peer::Exchange<ApplyEvictionPolicyRequest>(wire);
        ASSERT_TRUE(policy);
        EXPECT_EQ(policy->mode, mode);
        EXPECT_FALSE(policy->cutoff);
    }
    auto reply = peer::Exchange<ApplyEvictionPolicyResponse>(
        peer::PolicyReply{-1010, 24, 16, 2});
    ASSERT_TRUE(reply);
    EXPECT_EQ(reply->status, ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    EXPECT_EQ(reply->selected_count, 24u);
    EXPECT_EQ(reply->retired_count, 16u);
    EXPECT_EQ(reply->skipped_count, 2u);
}

TEST(MoonIndexRpc, OriginalReadersAndOptionalItemErrorsInteroperate) {
    struct OldExist {
        ErrorCode status;
        std::vector<uint8_t> exists;
    };
    struct OriginalFeedback {
        ErrorCode status;
        std::vector<MissingBucketVerifyStatus> results;
    };
    const OldExist original{ErrorCode::OK, {0, 1}};
    auto exist = struct_pack::deserialize<BatchExistKeyResponse>(
        struct_pack::serialize(original));
    ASSERT_TRUE(exist);
    EXPECT_FALSE(exist->key_status);
    exist->key_status = std::vector{ErrorCode::INTERNAL_ERROR, ErrorCode::OK};
    auto old =
        struct_pack::deserialize<OldExist>(struct_pack::serialize(*exist));
    ASSERT_TRUE(old);
    EXPECT_EQ(old->exists, original.exists);
    const OriginalFeedback feedback{
        ErrorCode::OK, {MissingBucketVerifyStatus::STILL_EXISTS_ON_DFS}};
    auto reply = struct_pack::deserialize<BatchInvalidateDfsBucketsResponse>(
        struct_pack::serialize(feedback));
    ASSERT_TRUE(reply);
    EXPECT_FALSE(reply->key_status);
    reply->key_status = std::vector{ErrorCode::INVALID_PARAMS};
    auto decoded = struct_pack::deserialize<OriginalFeedback>(
        struct_pack::serialize(*reply));
    ASSERT_TRUE(decoded);
    EXPECT_EQ(decoded->results, feedback.results);
}

TEST(MoonIndexRpc, ContractFuncIdsAreDistinct) {
    constexpr auto report =
        coro_rpc::func_id<&MoonIndexRpcContract::ReportBucketSummary>();
    constexpr auto apply =
        coro_rpc::func_id<&MoonIndexRpcContract::ApplyEvictionPolicy>();
    std::cout << "ReportBucketSummary=" << report
              << " ApplyEvictionPolicy=" << apply << '\n';
    constexpr std::array<uint32_t, 9> ids{
        coro_rpc::func_id<&MoonIndexRpcContract::Ping>(),
        coro_rpc::func_id<&MoonIndexRpcContract::BatchPutStart>(),
        coro_rpc::func_id<&MoonIndexRpcContract::BatchPutEndV2>(),
        coro_rpc::func_id<&MoonIndexRpcContract::BatchPutRevokeV2>(),
        coro_rpc::func_id<&MoonIndexRpcContract::BatchGetReplicaList>(),
        coro_rpc::func_id<&MoonIndexRpcContract::BatchExistKey>(),
        coro_rpc::func_id<&MoonIndexRpcContract::BatchInvalidateDfsBuckets>(),
        report,
        apply,
    };
    std::set<uint32_t> unique_ids(ids.begin(), ids.end());
    EXPECT_EQ(unique_ids.size(), ids.size());
    for (uint32_t id : ids) {
        EXPECT_NE(id, 0u);
    }
}

}  // namespace
}  // namespace mooncake::moonindex
