#include <gtest/gtest.h>
#include <ylt/struct_pack.hpp>
#include <ylt/util/utils.hpp>

#include <cstdint>
#include <limits>
#include <set>

#include "moonindex/config.h"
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

TEST(MoonIndexConfig, RequiredCapacityAndDerivedPoolSize) {
    ServerConfig config;
    EXPECT_FALSE(config.Validate());
    config.bucket_capacity = 4ULL << 30;
    EXPECT_TRUE(config.Validate());
    EXPECT_EQ(config.ReadyBucketTarget(), 4u);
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
    bad.max_read_batch_keys = 0;
    EXPECT_FALSE(bad.Validate());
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

    // GC cleaning retry and reconcile bounds.
    cfg = base;
    cfg.cleaning_retry_max_ms = cfg.cleaning_retry_min_ms - 1;
    EXPECT_FALSE(cfg.Validate());
    cfg = base;
    cfg.worker_reclaim_concurrency = 0;
    EXPECT_FALSE(cfg.Validate());
    cfg = base;
    cfg.online_reconcile_max_actions_per_round = 0;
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

TEST(MoonIndexRpc, PutEndMixedActions) {
    auto request = RoundTrip(BatchPutEndRequest{{
        {"a", kEpoch, 7, kOffset, PutAction::END, kChecksum},
        {"b", kEpoch, 8, 0, PutAction::REVOKE, std::nullopt},
    }});
    ASSERT_TRUE(request);
    ASSERT_EQ(request->items.size(), 2u);
    EXPECT_EQ(request->items[0].server_epoch, kEpoch);
    EXPECT_EQ(request->items[0].offset, kOffset);
    EXPECT_EQ(request->items[0].action, PutAction::END);
    EXPECT_EQ(request->items[0].object_checksum, kChecksum);
    EXPECT_EQ(request->items[1].bucket_id, 8u);
    EXPECT_EQ(request->items[1].action, PutAction::REVOKE);
    EXPECT_FALSE(request->items[1].object_checksum);
    auto response = RoundTrip(BatchPutEndResponse{ErrorCode::OK});
    ASSERT_TRUE(response);
    EXPECT_EQ(response->status, ErrorCode::OK);
}

TEST(MoonIndexRpc, AbsentAndZeroChecksumsAreDistinct) {
    auto request = RoundTrip(BatchPutEndRequest{{
        {"a", kEpoch, 1, 0, PutAction::END, std::nullopt},
        {"b", kEpoch, 2, 0, PutAction::END, 0},
    }});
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

TEST(MoonIndexRpc, ReportBucketSummaryAndCompactPacking) {
    static_assert(sizeof(SealedBucketSummary) == 12);
    const uint32_t normal_packed = PackSealedAgeAndFlags(45, false);
    EXPECT_EQ(UnpackSealedAgeSeconds(normal_packed), 45u);
    EXPECT_FALSE(IsSealedSummaryLowUtilization(normal_packed));

    const uint32_t low_util_packed = PackSealedAgeAndFlags(120, true);
    EXPECT_EQ(UnpackSealedAgeSeconds(low_util_packed), 120u);
    EXPECT_TRUE(IsSealedSummaryLowUtilization(low_util_packed));

    const uint32_t saturated =
        PackSealedAgeAndFlags(std::numeric_limits<uint32_t>::max(), true);
    EXPECT_EQ(UnpackSealedAgeSeconds(saturated), kSealedSummaryMaxAgeSeconds);
    EXPECT_TRUE(IsSealedSummaryLowUtilization(saturated));

    auto request = RoundTrip(ReportBucketSummaryRequest{
        7,
        "10.0.0.2:50051",
        kEpoch,
        42,
        kTimestamp,
        2,
        4,
        1,
        {{10, 15, normal_packed}, {11, 300, low_util_packed}},
    });
    ASSERT_TRUE(request);
    EXPECT_EQ(request->leader_term, 7u);
    EXPECT_EQ(request->server_id, "10.0.0.2:50051");
    EXPECT_EQ(request->server_epoch, kEpoch);
    EXPECT_EQ(request->report_seq, 42u);
    EXPECT_EQ(request->report_time_s, kTimestamp);
    EXPECT_EQ(request->active_buckets, 2u);
    EXPECT_EQ(request->precreated_buckets, 4u);
    EXPECT_EQ(request->cleaning_backlog, 1u);
    ASSERT_EQ(request->sealed_buckets.size(), 2u);
    EXPECT_EQ(request->sealed_buckets[0].bucket_id, 10u);
    EXPECT_EQ(request->sealed_buckets[0].last_hit_offset_s, 15u);
    EXPECT_EQ(UnpackSealedAgeSeconds(
                  request->sealed_buckets[0].sealed_age_and_flags),
              45u);
    EXPECT_FALSE(IsSealedSummaryLowUtilization(
        request->sealed_buckets[0].sealed_age_and_flags));
    EXPECT_EQ(request->sealed_buckets[1].bucket_id, 11u);
    EXPECT_TRUE(IsSealedSummaryLowUtilization(
        request->sealed_buckets[1].sealed_age_and_flags));

    auto response = RoundTrip(ReportBucketSummaryResponse{ErrorCode::OK, 7});
    ASSERT_TRUE(response);
    EXPECT_EQ(response->status, ErrorCode::OK);
    EXPECT_EQ(response->leader_term, 7u);
}

TEST(MoonIndexRpc, EvictBucketsRoundTrip) {
    auto request = RoundTrip(EvictBucketsRequest{9, kEpoch, {3, 7, 19}});
    ASSERT_TRUE(request);
    EXPECT_EQ(request->leader_term, 9u);
    EXPECT_EQ(request->target_epoch, kEpoch);
    EXPECT_EQ(request->bucket_ids, (std::vector<uint32_t>{3, 7, 19}));

    auto response = RoundTrip(EvictBucketsResponse{ErrorCode::OK, 2, 1});
    ASSERT_TRUE(response);
    EXPECT_EQ(response->status, ErrorCode::OK);
    EXPECT_EQ(response->accepted_count, 2u);
    EXPECT_EQ(response->skipped_count, 1u);
}

TEST(MoonIndexRpc, ContractFuncIdsAreDistinct) {
    constexpr std::array<uint32_t, 8> ids{
        coro_rpc::func_id<&MoonIndexRpcContract::Ping>(),
        coro_rpc::func_id<&MoonIndexRpcContract::BatchPutStart>(),
        coro_rpc::func_id<&MoonIndexRpcContract::BatchPutEnd>(),
        coro_rpc::func_id<&MoonIndexRpcContract::BatchGetReplicaList>(),
        coro_rpc::func_id<&MoonIndexRpcContract::BatchExistKey>(),
        coro_rpc::func_id<&MoonIndexRpcContract::BatchInvalidateDfsBuckets>(),
        coro_rpc::func_id<&MoonIndexRpcContract::ReportBucketSummary>(),
        coro_rpc::func_id<&MoonIndexRpcContract::EvictBuckets>(),
    };
    std::set<uint32_t> unique_ids(ids.begin(), ids.end());
    EXPECT_EQ(unique_ids.size(), ids.size());
    for (uint32_t id : ids) {
        EXPECT_NE(id, 0u);
    }
}

}  // namespace
}  // namespace mooncake::moonindex
