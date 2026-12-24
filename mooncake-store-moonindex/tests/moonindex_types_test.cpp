#include <gtest/gtest.h>
#include <ylt/struct_pack.hpp>

#include "moonindex/config.h"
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
}

TEST(MoonIndexTypes, AllocationIdentityAndObjectStates) {
    static_assert(sizeof(BucketEntryState) == 1);
    static_assert(static_cast<uint8_t>(BucketEntryState::PENDING) == 0);
    static_assert(static_cast<uint8_t>(BucketEntryState::COMMITTED) == 1);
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

    ObjectIndex object{"key", location, 42, ObjectIndex::Pending{kTimestamp}};
    EXPECT_EQ(object.state(), BucketEntryState::PENDING);
    object.value = ObjectIndex::Committed{kChecksum};
    EXPECT_EQ(object.state(), BucketEntryState::COMMITTED);
    EXPECT_EQ(object.location, location);
}

TEST(MoonIndexConfig, RequiredCapacityAndDerivedPoolSize) {
    ServerConfig config;
    EXPECT_FALSE(config.Validate());
    config.bucket_capacity = 64ULL << 30;
    EXPECT_TRUE(config.Validate());
    EXPECT_EQ(config.ReadyBucketTarget(), 4u);
    config.write_lanes_per_server = 3;
    EXPECT_EQ(config.ReadyBucketTarget(), 6u);
    config.write_lanes_per_server = 0;
    EXPECT_FALSE(config.Validate());
}

TEST(MoonIndexConfig, RejectInvalidLayoutAndBudgets) {
    ServerConfig config{.bucket_capacity = 8192};
    for (uint64_t alignment : {0, 2048, 4097, 16384}) {
        config.alignment = alignment;
        EXPECT_FALSE(config.Validate());
    }
    config.alignment = 4096;
    config.bucket_capacity = 8193;
    EXPECT_FALSE(config.Validate());
    config.bucket_capacity = 8192;
    config.max_tx_keys_per_sub_batch = 0;
    EXPECT_FALSE(config.Validate());
    config.max_tx_keys_per_sub_batch = 1;
    config.max_tx_metadata_bytes = 0;
    EXPECT_FALSE(config.Validate());
}

TEST(MoonIndexConfig, ReadWindowIncludesClockSkew) {
    ServerConfig config{.bucket_capacity = 4096};
    config.gc_retire_grace_period_ms = 28000;
    EXPECT_TRUE(config.Validate());
    config.gc_retire_grace_period_ms--;
    EXPECT_FALSE(config.Validate());
    config.read_protection_window_ms = UINT32_MAX;
    EXPECT_FALSE(config.Validate());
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

}  // namespace
}  // namespace mooncake::moonindex
