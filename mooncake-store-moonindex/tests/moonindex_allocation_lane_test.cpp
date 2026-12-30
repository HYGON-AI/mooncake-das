#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "moonindex/allocation_lane.h"

namespace mooncake::moonindex {
namespace {

using Clock = AllocationLane::Clock;
using namespace std::chrono_literals;

constexpr ServerEpoch kLocalEpoch{0x55, 0x0e, 0x84, 0x00, 0xe2, 0x9b,
                                  0x41, 0xd4, 0xa7, 0x16, 0x44, 0x66,
                                  0x55, 0x44, 0x00, 0x00};
constexpr ServerEpoch kOtherEpoch{0x66, 0x0e, 0x84, 0x00, 0xe2, 0x9b,
                                  0x41, 0xd4, 0xa7, 0x16, 0x44, 0x66,
                                  0x55, 0x44, 0x00, 0x01};
constexpr char kLocalEpochStr[] = "550e8400-e29b-41d4-a716-446655440000";

size_t TestSlabSize(size_t min_bytes = 128 * 1024) {
    const size_t page = BucketSlabPool::SystemPageSize();
    const size_t target = std::max(min_bytes, kMinBucketSlabSize);
    return ((target + page - 1) / page) * page;
}

ServerConfig MakeConfig(uint64_t bucket_capacity = 16384,
                        uint64_t alignment = 4096) {
    ServerConfig config;
    config.bucket_capacity = bucket_capacity;
    config.alignment = alignment;
    config.pending_ttl_ms = 30000;
    config.object_index_shards = 16;
    return config;
}

class StubBucketPool {
   public:
    StubBucketPool(ServerEpoch epoch, uint32_t max_buckets,
                   LocalBucketTable* precreate_table = nullptr,
                   uint64_t precreate_capacity = 0)
        : epoch_(epoch),
          max_buckets_(max_buckets),
          precreate_table_(precreate_table),
          precreate_capacity_(precreate_capacity) {}

    ErrorCode Acquire(Clock::time_point deadline, BucketKey& out) {
        std::lock_guard<std::mutex> lock(mutex_);
        last_deadline_ = deadline;
        ++acquire_calls_;
        if (forced_error_.has_value()) {
            return *forced_error_;
        }
        if (issued_ >= max_buckets_) {
            return ErrorCode::NO_AVAILABLE_HANDLE;
        }
        const uint32_t id = next_id_++;
        ++issued_;
        if (precreate_table_ != nullptr) {
            EXPECT_NE(
                precreate_table_->RegisterPrecreated(id, precreate_capacity_),
                nullptr);
        }
        out = BucketKey{override_epoch_.value_or(epoch_), id};
        return ErrorCode::OK;
    }

    void SetForcedError(std::optional<ErrorCode> err) {
        std::lock_guard<std::mutex> lock(mutex_);
        forced_error_ = err;
    }

    void SetOverrideEpoch(std::optional<ServerEpoch> epoch) {
        std::lock_guard<std::mutex> lock(mutex_);
        override_epoch_ = epoch;
    }

    void AddCapacity(uint32_t extra) {
        std::lock_guard<std::mutex> lock(mutex_);
        max_buckets_ += extra;
    }

    uint32_t AcquireCalls() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return acquire_calls_;
    }

    Clock::time_point LastDeadline() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return last_deadline_;
    }

   private:
    mutable std::mutex mutex_;
    const ServerEpoch epoch_;
    uint32_t max_buckets_ = 0;
    uint32_t next_id_ = 1;
    uint32_t issued_ = 0;
    uint32_t acquire_calls_ = 0;
    LocalBucketTable* precreate_table_ = nullptr;
    uint64_t precreate_capacity_ = 0;
    std::optional<ErrorCode> forced_error_;
    std::optional<ServerEpoch> override_epoch_;
    Clock::time_point last_deadline_{};
};

struct TestEnv {
    ServerConfig config;
    BucketSlabPool slab_pool;
    LocalBucketTable bucket_table;
    IndexMetrics metrics;
    ObjectIndex object_index;
    StubBucketPool stub_pool;
    std::atomic<uint64_t> now_unix_s{1000};
    std::atomic<bool> lease_valid{true};
    Clock::time_point now_mono{Clock::now()};
    std::mutex clock_mutex;
    AllocationLane lane;

    TestEnv(uint64_t bucket_capacity = 16384, uint32_t max_buckets = 8,
            bool precreate_in_table = false, size_t max_cached_slabs = 2,
            BatchPlacementFn place_batch = nullptr)
        : config(MakeConfig(bucket_capacity)),
          slab_pool(
              BucketSlabPool::Options{.slab_size = TestSlabSize(),
                                      .max_cached_slabs = max_cached_slabs}),
          bucket_table(slab_pool, 8),
          object_index(bucket_table, config.object_index_shards, &metrics),
          stub_pool(kLocalEpoch, max_buckets,
                    precreate_in_table ? &bucket_table : nullptr,
                    bucket_capacity),
          lane(config, kLocalEpoch, bucket_table, object_index,
               AllocationLane::Hooks{
                   .acquire_bucket =
                       [this](Clock::time_point deadline, BucketKey& out) {
                           return stub_pool.Acquire(deadline, out);
                       },
                   .lease_valid =
                       [this]() {
                           return lease_valid.load(std::memory_order_acquire);
                       },
                   .now_unix_s =
                       [this]() {
                           return now_unix_s.load(std::memory_order_acquire);
                       },
                   .now_mono =
                       [this]() {
                           std::lock_guard<std::mutex> lock(clock_mutex);
                           return now_mono;
                       },
                   .place_batch = place_batch,
               }) {}

    void AdvanceMono(std::chrono::milliseconds delta) {
        std::lock_guard<std::mutex> lock(clock_mutex);
        now_mono += delta;
    }
};

BatchPutEndItem MakeEndItem(std::string key, uint32_t bucket_id,
                            uint64_t offset,
                            std::optional<uint64_t> checksum = std::nullopt,
                            ServerEpoch epoch = kLocalEpoch) {
    return BatchPutEndItem{
        .key = std::move(key),
        .server_epoch = epoch,
        .bucket_id = bucket_id,
        .offset = offset,
        .action = PutAction::END,
        .object_checksum = checksum,
    };
}

BatchPutEndItem MakeRevokeItem(std::string key, uint32_t bucket_id,
                               uint64_t offset,
                               ServerEpoch epoch = kLocalEpoch) {
    return BatchPutEndItem{
        .key = std::move(key),
        .server_epoch = epoch,
        .bucket_id = bucket_id,
        .offset = offset,
        .action = PutAction::REVOKE,
        .object_checksum = std::nullopt,
    };
}

TEST(AllocationLaneTest, SequentialAllocationDedupAndEndRevokeFlow) {
    TestEnv env(/*bucket_capacity=*/16384, /*max_buckets=*/4,
                /*precreate_in_table=*/true);
    ASSERT_EQ(env.lane.ActivateInitialBucket(), ErrorCode::OK);
    EXPECT_EQ(env.lane.ActiveBucketId(), 1u);
    EXPECT_EQ(env.stub_pool.AcquireCalls(), 1u);

    // k1 (100 B -> 4096), duplicate k1 (-703), k2 (5000 B -> 8192).
    BatchPutStartRequest req;
    req.client_id = "c1";
    req.items = {{"k1", 100}, {"k1", 200}, {"k2", 5000}};
    const auto resp = env.lane.BatchPutStart(req);
    ASSERT_EQ(resp.status, ErrorCode::OK);
    EXPECT_EQ(resp.alignment, 4096u);
    ASSERT_EQ(resp.key_status.size(), 3u);
    EXPECT_EQ(resp.key_status[0], ErrorCode::OK);
    EXPECT_EQ(resp.key_status[1], ErrorCode::REPLICA_IS_NOT_READY);
    EXPECT_EQ(resp.key_status[2], ErrorCode::OK);

    ASSERT_EQ(resp.allocated_items.size(), 2u);
    EXPECT_EQ(resp.allocated_items[0].input_index, 0u);
    EXPECT_EQ(resp.allocated_items[0].file_path, kLocalEpochStr);
    EXPECT_EQ(resp.allocated_items[0].shard_idx, 1);
    EXPECT_EQ(resp.allocated_items[0].offset, 0u);
    EXPECT_EQ(resp.allocated_items[0].object_size, 100u);
    EXPECT_EQ(resp.allocated_items[0].aligned_size, 4096u);
    EXPECT_EQ(resp.allocated_items[0].put_start_time_s, 1000u);

    EXPECT_EQ(resp.allocated_items[1].input_index, 2u);
    EXPECT_EQ(resp.allocated_items[1].shard_idx, 1);
    EXPECT_EQ(resp.allocated_items[1].offset, 4096u);
    EXPECT_EQ(resp.allocated_items[1].object_size, 5000u);
    EXPECT_EQ(resp.allocated_items[1].aligned_size, 8192u);

    // Pending items must not be visible to reads.
    EXPECT_FALSE(env.object_index.Exists("k1"));
    EXPECT_FALSE(env.object_index.Lookup("k1", 1001).has_value());

    // Another PutStart for unexpired pending k1/k2 gets -705 without consuming
    // space or rolling over.
    const auto dup_resp =
        env.lane.BatchPutStart(BatchPutStartRequest{"c2", {{"k1", 100}}, 0});
    ASSERT_EQ(dup_resp.status, ErrorCode::OK);
    ASSERT_EQ(dup_resp.key_status.size(), 1u);
    EXPECT_EQ(dup_resp.key_status[0], ErrorCode::OBJECT_ALREADY_EXISTS);
    EXPECT_TRUE(dup_resp.allocated_items.empty());
    EXPECT_EQ(env.bucket_table.Find(1)->AppendTail(), 12288u);

    // Publish k1 with valid crc32c == 0 and revoke k2.
    BatchPutEndRequest end_req;
    end_req.client_id = "c1";
    end_req.items = {MakeEndItem("k1", 1, 0, uint64_t{0}),
                     MakeRevokeItem("k2", 1, 4096)};
    const auto end_resp = HandleBatchPutEnd(env.config, kLocalEpoch,
                                            env.object_index, end_req);
    ASSERT_EQ(end_resp.status, ErrorCode::OK);
    EXPECT_EQ(end_resp.key_status,
              (std::vector<ErrorCode>{ErrorCode::OK, ErrorCode::OK}));

    const auto snap = env.object_index.Lookup("k1", 1005);
    ASSERT_TRUE(snap.has_value());
    EXPECT_EQ(snap->bucket_id, 1u);
    EXPECT_EQ(snap->offset, 0u);
    EXPECT_EQ(snap->object_size, 100u);
    ASSERT_TRUE(snap->checksum.has_value());
    EXPECT_EQ(*snap->checksum, 0u);
    EXPECT_EQ(env.bucket_table.Find(1)->ValidBytes(), 100u);

    // Revoked k2 can now be allocated again at the next monotonic offset.
    EXPECT_FALSE(env.object_index.Exists("k2"));
    const auto retry_k2 = env.lane.BatchPutStart(
        BatchPutStartRequest{"c3", {{"k1", 100}, {"k2", 64}}, 0});
    ASSERT_EQ(retry_k2.status, ErrorCode::OK);
    EXPECT_EQ(retry_k2.key_status,
              (std::vector<ErrorCode>{ErrorCode::OBJECT_ALREADY_EXISTS,
                                      ErrorCode::OK}));
    ASSERT_EQ(retry_k2.allocated_items.size(), 1u);
    EXPECT_EQ(retry_k2.allocated_items[0].input_index, 1u);
    EXPECT_EQ(retry_k2.allocated_items[0].shard_idx, 1);
    EXPECT_EQ(retry_k2.allocated_items[0].offset, 12288u);
}

constexpr uint64_t kBatchBoundary = 512 * 1024;

BatchPlacement AlignBatch(uint64_t tail, uint64_t capacity, uint64_t size) {
    const uint64_t start =
        (tail + kBatchBoundary - 1) / kBatchBoundary * kBatchBoundary;
    return {start, kBatchBoundary, start + size <= capacity};
}

TEST(AllocationLaneTest, OnlyFirstNewKeyUsesBatchPlacement) {
    TestEnv env(2 * kBatchBoundary, 2, false, 2, AlignBatch);
    auto& lane = env.lane;
    const BatchPutStartRequest first{"c", {{"a", 9}}, 0};
    ASSERT_EQ(lane.BatchPutStart(first).allocated_items.size(), 1u);
    ASSERT_TRUE(lane.BatchPutStart(first).allocated_items.empty());
    ASSERT_EQ(env.bucket_table.Find(1)->AppendTail(), 4096u);

    const auto res = lane.BatchPutStart(
        {"c", {{"a", 9}, {"a", 9}, {"b", 4097}, {"c", 1}}, 0});
    EXPECT_EQ(res.key_status, (std::vector{ErrorCode::OBJECT_ALREADY_EXISTS,
                                           ErrorCode::REPLICA_IS_NOT_READY,
                                           ErrorCode::OK, ErrorCode::OK}));
    ASSERT_EQ(res.allocated_items.size(), 2u);
    EXPECT_EQ(res.alignment, 4096u);
    EXPECT_EQ(res.allocated_items[0].offset, kBatchBoundary);
    EXPECT_EQ(res.allocated_items[0].aligned_size, 8192u);
    EXPECT_EQ(res.allocated_items[1].offset, kBatchBoundary + 8192);
    EXPECT_EQ(res.allocated_items[1].aligned_size, 4096u);
    EXPECT_EQ(env.bucket_table.Find(1)->AppendTail(), kBatchBoundary + 12288);

    BatchPutEndRequest end;
    end.client_id = "c";
    end.items = {MakeEndItem("b", 1, kBatchBoundary)};
    const auto done =
        HandleBatchPutEnd(env.config, kLocalEpoch, env.object_index, end);
    ASSERT_EQ(done.key_status, std::vector{ErrorCode::OK});
    const auto value = env.object_index.Lookup("b", 1001);
    ASSERT_TRUE(value);
    EXPECT_EQ(value->offset, kBatchBoundary);
    EXPECT_EQ(env.bucket_table.Find(1)->ValidBytes(), 4097u);
    EXPECT_EQ(env.metrics.allocated.load(), 3u);
    EXPECT_EQ(env.metrics.existing.load(), 2u);
    EXPECT_EQ(env.metrics.duplicate.load(), 1u);
    EXPECT_EQ(env.metrics.batch_gap_bytes.load(), kBatchBoundary - 4096);
    EXPECT_EQ(env.metrics.allocated_prefix_bytes.load(),
              env.bucket_table.Find(1)->AppendTail());
    EXPECT_EQ(env.metrics.published_bytes.load(), 4097u);
    EXPECT_EQ(env.metrics.object_padding_bytes.load(), 16384 - 9 - 4097 - 1);
    EXPECT_EQ(env.metrics.published.load(), 1u);
    EXPECT_EQ(env.metrics.revoked.load(), 0u);
}

TEST(AllocationLaneTest, BatchPlacementRollsAndRechecksEachBucket) {
    // A compact entry would fit, but the next batch boundary is at EOF.
    TestEnv env(kBatchBoundary, 2, false, 2, AlignBatch);
    auto& lane = env.lane;
    ASSERT_EQ(lane.BatchPutStart({"c", {{"a", 1}}, 0}).allocated_items.size(),
              1u);
    const auto res = lane.BatchPutStart({"c", {{"b", 1}, {"c", 1}}, 0});
    ASSERT_EQ(res.allocated_items.size(), 2u);
    EXPECT_EQ(res.allocated_items[0].shard_idx, 2);
    EXPECT_EQ(res.allocated_items[0].offset, 0u);
    EXPECT_EQ(res.allocated_items[1].offset, 4096u);
    EXPECT_EQ(lane.RolloverCount(), 1u);
    EXPECT_EQ(env.bucket_table.Find(1)->AppendTail(), 4096u);

    const auto full = lane.BatchPutStart({"c", {{"d", 1}, {"e", 1}}, 0});
    EXPECT_TRUE(full.allocated_items.empty());
    EXPECT_EQ(full.key_status, (std::vector{ErrorCode::NO_AVAILABLE_HANDLE,
                                            ErrorCode::NO_AVAILABLE_HANDLE}));
    EXPECT_EQ(env.bucket_table.Find(2)->AppendTail(), 8192u);
    EXPECT_EQ(env.metrics.rollovers.load(), 1u);
    EXPECT_EQ(env.metrics.batch_gap_bytes.load(), 0u);
    EXPECT_EQ(env.metrics.start_failed.load(), 2u);
}

TEST(AllocationLaneTest, MidBatchRolloverPlacesFirstEntryOfNewBucket) {
    auto check_size = [](uint64_t tail, uint64_t cap, uint64_t size) {
        EXPECT_EQ(tail, 0u);
        EXPECT_EQ(size, 8192u);
        // A nonzero start makes a missed placement on retry observable.
        return BatchPlacement{cap / 2, cap / 2, true};
    };
    TestEnv env(16384, 2, false, 2, check_size);
    const auto res =
        env.lane.BatchPutStart({"c", {{"a", 4097}, {"b", 4097}}, 0});
    ASSERT_EQ(res.allocated_items.size(), 2u);
    EXPECT_EQ(res.allocated_items[0].shard_idx, 1);
    EXPECT_EQ(res.allocated_items[1].shard_idx, 2);
    EXPECT_EQ(res.allocated_items[0].offset, 8192u);
    EXPECT_EQ(res.allocated_items[1].offset, 8192u);
}

TEST(AllocationLaneTest, InvalidBatchHintsKeepCompactPlacement) {
    auto invalid = [](uint64_t tail, uint64_t capacity, uint64_t) {
        switch (tail) {
            case 0:
                return BatchPlacement{0, 8192, false};
            case 4096:
                return BatchPlacement{0, 8192, true};
            case 8192:
                return BatchPlacement{capacity, 8192, true};
            case 12288:
                return BatchPlacement{tail + 1, 8192, true};
            case 16384:
                return BatchPlacement{0, 12288, false};
            case 20480:
                return BatchPlacement{0, capacity * 2, false};
            default:
                return BatchPlacement{};
        }
    };
    TestEnv env(32768, 1, false, 2, invalid);
    for (uint64_t i = 0; i < 8; ++i) {
        const auto res =
            env.lane.BatchPutStart({"c", {{std::to_string(i), 1}}, 0});
        ASSERT_EQ(res.allocated_items.size(), 1u);
        EXPECT_EQ(res.allocated_items[0].offset, i * 4096);
    }
    EXPECT_EQ(env.lane.RolloverCount(), 0u);
}

TEST(AllocationLaneTest, FailedBatchStillAccountsTheReservedPrefix) {
    TestEnv env(4096, 2);
    int calls = 0;
    AllocationLane lane(env.config, kLocalEpoch, env.bucket_table,
                        env.object_index,
                        {.acquire_bucket = [&](auto, BucketKey& key) {
                            if (++calls == 2) throw std::bad_alloc();
                            key = {kLocalEpoch, 1};
                            return ErrorCode::OK;
                        }});
    const BatchPutStartRequest request{"c", {{"a", 3}, {"b", 1}}, 0};
    EXPECT_THROW(lane.BatchPutStart(request), std::bad_alloc);
    EXPECT_EQ(env.metrics.allocated.load(), 1u);
    EXPECT_EQ(env.metrics.start_failed.load(), 1u);
    EXPECT_EQ(env.metrics.allocated_prefix_bytes.load(), 4096u);
    EXPECT_EQ(env.metrics.object_padding_bytes.load(), 4093u);
}

TEST(AllocationLaneTest, CountOnlyDiscardedReservationsOnce) {
    TestEnv env(8192, 2);
    auto& lane = env.lane;
    const auto old = lane.BatchPutStart({"c", {{"a", 4097}}, 0});
    ASSERT_EQ(old.allocated_items.size(), 1u);
    env.now_unix_s.store(1030);
    EXPECT_EQ(env.metrics.expired_overwrite_bytes.load(), 0u);

    // Both the original attempt and the new bucket see the expired slot.
    const auto fresh = lane.BatchPutStart({"c", {{"a", 1}}, 0});
    ASSERT_EQ(fresh.allocated_items.size(), 1u);
    EXPECT_EQ(fresh.allocated_items.front().shard_idx, 2);
    EXPECT_EQ(env.metrics.expired_overwrite_bytes.load(), 8192u);
    auto revoke = [&](uint32_t bucket) {
        return HandleBatchPutEnd(
            env.config, kLocalEpoch, env.object_index,
            BatchPutEndRequest{{MakeRevokeItem("a", bucket, 0)}, "c"});
    };
    EXPECT_EQ(revoke(1).key_status[0], ErrorCode::INVALID_WRITE);
    EXPECT_EQ(env.metrics.revoked_bytes.load(), 0u);
    EXPECT_EQ(revoke(2).key_status[0], ErrorCode::OK);
    EXPECT_EQ(revoke(2).key_status[0], ErrorCode::INVALID_WRITE);
    EXPECT_EQ(env.metrics.revoked_bytes.load(), 4096u);
    EXPECT_EQ(env.metrics.expired_overwrite_bytes.load(), 8192u);
}

TEST(AllocationLaneTest, FailedOverwriteStillAllowsLateCommitWithoutHole) {
    TestEnv env(4096, 1);
    const BatchPutStartRequest request{"c", {{"a", 1}}, 0};
    ASSERT_EQ(env.lane.BatchPutStart(request).allocated_items.size(), 1u);
    env.now_unix_s.store(1031);
    const auto failed = env.lane.BatchPutStart(request);
    ASSERT_EQ(failed.key_status.front(), ErrorCode::NO_AVAILABLE_HANDLE);
    const auto end =
        HandleBatchPutEnd(env.config, kLocalEpoch, env.object_index,
                          BatchPutEndRequest{{MakeEndItem("a", 1, 0)}, "c"});
    ASSERT_EQ(end.key_status.front(), ErrorCode::OK);
    EXPECT_EQ(env.metrics.expired_overwrite_bytes.load(), 0u);
    EXPECT_EQ(env.metrics.revoked_bytes.load(), 0u);
}

TEST(AllocationLaneTest, PendingOverwriteAt30sClockRollbackAndStaleEnd) {
    TestEnv env(/*bucket_capacity=*/16384, /*max_buckets=*/4);

    const auto s1 =
        env.lane.BatchPutStart(BatchPutStartRequest{"c1", {{"k1", 64}}, 0});
    ASSERT_EQ(s1.status, ErrorCode::OK);
    ASSERT_EQ(s1.allocated_items.size(), 1u);
    EXPECT_EQ(s1.allocated_items[0].shard_idx, 1);
    EXPECT_EQ(s1.allocated_items[0].offset, 0u);

    // Wall-clock rollback must never trigger overwrite.
    env.now_unix_s.store(950);
    const auto back =
        env.lane.BatchPutStart(BatchPutStartRequest{"c2", {{"k1", 64}}, 0});
    ASSERT_EQ(back.status, ErrorCode::OK);
    EXPECT_EQ(back.key_status[0], ErrorCode::OBJECT_ALREADY_EXISTS);

    // 29s elapsed: still protected.
    env.now_unix_s.store(1029);
    const auto early =
        env.lane.BatchPutStart(BatchPutStartRequest{"c2", {{"k1", 64}}, 0});
    ASSERT_EQ(early.status, ErrorCode::OK);
    EXPECT_EQ(early.key_status[0], ErrorCode::OBJECT_ALREADY_EXISTS);

    // 30s elapsed: overwrite allocates new monotonic offset 4096.
    env.now_unix_s.store(1030);
    const auto over =
        env.lane.BatchPutStart(BatchPutStartRequest{"c2", {{"k1", 128}}, 0});
    ASSERT_EQ(over.status, ErrorCode::OK);
    ASSERT_EQ(over.allocated_items.size(), 1u);
    EXPECT_EQ(over.allocated_items[0].shard_idx, 1);
    EXPECT_EQ(over.allocated_items[0].offset, 4096u);

    // Stale END and REVOKE for old offset 0 must fail with -700 and leave the
    // new pending slot intact.
    const auto stale = HandleBatchPutEnd(
        env.config, kLocalEpoch, env.object_index,
        BatchPutEndRequest{{MakeEndItem("k1", 1, 0, 77),
                            MakeRevokeItem("k1", 1, 0)},
                           "c1"});
    ASSERT_EQ(stale.status, ErrorCode::OK);
    EXPECT_EQ(stale.key_status, (std::vector<ErrorCode>{
                                    ErrorCode::INVALID_WRITE,
                                    ErrorCode::INVALID_WRITE}));

    // New END at offset 4096 succeeds and becomes readable.
    const auto fresh_end = HandleBatchPutEnd(
        env.config, kLocalEpoch, env.object_index,
        BatchPutEndRequest{{MakeEndItem("k1", 1, 4096, 88)}, "c2"});
    ASSERT_EQ(fresh_end.status, ErrorCode::OK);
    EXPECT_EQ(fresh_end.key_status, (std::vector<ErrorCode>{ErrorCode::OK}));

    const auto snap = env.object_index.Lookup("k1", 1031);
    ASSERT_TRUE(snap.has_value());
    EXPECT_EQ(snap->offset, 4096u);
    EXPECT_EQ(snap->object_size, 128u);
    EXPECT_EQ(snap->checksum, std::optional<uint32_t>{88u});
}

TEST(AllocationLaneTest, CountsRolloverOnceAfterPoolRecovery) {
    TestEnv env(8192, 1, /*precreate_in_table=*/true);
    auto& lane = env.lane;
    auto check = [&](uint64_t expected) {
        EXPECT_EQ(lane.RolloverCount(), expected);
        EXPECT_EQ(env.metrics.rollovers.load(), expected);
    };
    ASSERT_EQ(lane.ActivateInitialBucket(), ErrorCode::OK);
    const BatchPutStartRequest first{"c", {{"a", 8192}}, 0};
    ASSERT_EQ(lane.BatchPutStart(first).allocated_items.size(), 1u);
    check(0);

    const BatchPutStartRequest next{"c", {{"b", 1}}, 0};
    for (int i = 0; i < 2; ++i) {
        EXPECT_EQ(lane.BatchPutStart(next).key_status,
                  std::vector{ErrorCode::NO_AVAILABLE_HANDLE});
        EXPECT_EQ(lane.ActiveBucketId(), 0u);
        check(0);
    }
    env.stub_pool.AddCapacity(1);
    EXPECT_EQ(lane.BatchPutStart(first).key_status,
              std::vector{ErrorCode::OBJECT_ALREADY_EXISTS});
    check(0);
    ASSERT_EQ(lane.BatchPutStart(next).allocated_items.size(), 1u);
    EXPECT_EQ(lane.ActiveBucketId(), 2u);
    check(1);
    ASSERT_EQ(lane.BatchPutStart({"c", {{"c", 1}}, 0}).allocated_items.size(),
              1u);
    EXPECT_TRUE(lane.SealActiveBucket());
    check(1);
}

TEST(AllocationLaneTest, BucketRolloverSealedEndAndExternalRetire) {
    // 8192 B bucket fits two 4096 B aligned objects.
    TestEnv env(/*bucket_capacity=*/8192, /*max_buckets=*/4);

    // 3 objects trigger seal of bucket 1 and rollover to bucket 2 mid-batch.
    const auto resp = env.lane.BatchPutStart(BatchPutStartRequest{
        "c1", {{"k1", 100}, {"k2", 200}, {"k3", 300}}, 0});
    ASSERT_EQ(resp.status, ErrorCode::OK);
    EXPECT_EQ(resp.key_status,
              (std::vector<ErrorCode>{ErrorCode::OK, ErrorCode::OK,
                                      ErrorCode::OK}));
    ASSERT_EQ(resp.allocated_items.size(), 3u);
    EXPECT_EQ(resp.allocated_items[0].shard_idx, 1);
    EXPECT_EQ(resp.allocated_items[0].offset, 0u);
    EXPECT_EQ(resp.allocated_items[1].shard_idx, 1);
    EXPECT_EQ(resp.allocated_items[1].offset, 4096u);
    EXPECT_EQ(resp.allocated_items[2].shard_idx, 2);
    EXPECT_EQ(resp.allocated_items[2].offset, 0u);

    EXPECT_EQ(env.lane.ActiveBucketId(), 2u);
    EXPECT_EQ(env.lane.RolloverCount(), 1u);
    auto b1 = env.bucket_table.Find(1);
    ASSERT_NE(b1, nullptr);
    EXPECT_EQ(b1->State(), LocalBucketState::SEALED);
    EXPECT_EQ(b1->Snapshot().sealed_at_s, 1000u);

    // In-flight END on the SEALED bucket 1 must still publish.
    const auto end_b1 = HandleBatchPutEnd(
        env.config, kLocalEpoch, env.object_index,
        BatchPutEndRequest{{MakeEndItem("k1", 1, 0),
                            MakeEndItem("k2", 1, 4096)},
                           "c1"});
    ASSERT_EQ(end_b1.status, ErrorCode::OK);
    EXPECT_EQ(end_b1.key_status,
              (std::vector<ErrorCode>{ErrorCode::OK, ErrorCode::OK}));
    EXPECT_TRUE(env.object_index.Exists("k1"));
    EXPECT_TRUE(env.object_index.Exists("k2"));

    // Simulate external ENOENT verification retiring ACTIVE bucket 2.
    RetireRequest missing_req;
    missing_req.allow_active = true;
    missing_req.check_submission_protection = false;
    ASSERT_EQ(env.bucket_table.TryRetire(2, missing_req),
              RetireResult::kRetired);

    // Pending k3 in RETIRING bucket 2 can no longer be published.
    const auto late_k3 = HandleBatchPutEnd(
        env.config, kLocalEpoch, env.object_index,
        BatchPutEndRequest{{MakeEndItem("k3", 2, 0)}, "c1"});
    ASSERT_EQ(late_k3.status, ErrorCode::OK);
    EXPECT_EQ(late_k3.key_status,
              (std::vector<ErrorCode>{ErrorCode::INVALID_WRITE}));

    // Replacing an externally retired bucket is not a space-driven seal.
    const auto realloc_k3 = env.lane.BatchPutStart(
        BatchPutStartRequest{"c2", {{"k3", 300}, {"k4", 400}}, 0});
    ASSERT_EQ(realloc_k3.status, ErrorCode::OK);
    ASSERT_EQ(realloc_k3.allocated_items.size(), 2u);
    EXPECT_EQ(realloc_k3.allocated_items[0].shard_idx, 3);
    EXPECT_EQ(realloc_k3.allocated_items[0].offset, 0u);
    EXPECT_EQ(realloc_k3.allocated_items[1].shard_idx, 3);
    EXPECT_EQ(realloc_k3.allocated_items[1].offset, 4096u);
    EXPECT_EQ(env.lane.ActiveBucketId(), 3u);
    EXPECT_EQ(env.lane.RolloverCount(), 1u);
    EXPECT_EQ(env.metrics.rollovers.load(), 1u);

    // Graceful shutdown seals the active bucket and drops lane reference.
    EXPECT_TRUE(env.lane.SealActiveBucket());
    EXPECT_EQ(env.lane.ActiveBucketId(), 0u);
    EXPECT_EQ(env.bucket_table.Find(3)->State(), LocalBucketState::SEALED);
    EXPECT_FALSE(env.lane.SealActiveBucket());
}

TEST(AllocationLaneTest, PrefixTruncationOnInvalidParamsAndPoolExhaustion) {
    // 8192 B bucket, pool only has 1 bucket.
    TestEnv env(/*bucket_capacity=*/8192, /*max_buckets=*/1);

    // Item 0 valid (4096 B), item 1 zero size (invalid -> truncate 1..2).
    const auto bad_param = env.lane.BatchPutStart(BatchPutStartRequest{
        "c1", {{"k1", 100}, {"k_zero", 0}, {"k_after", 100}}, 0});
    ASSERT_EQ(bad_param.status, ErrorCode::OK);
    EXPECT_EQ(bad_param.key_status,
              (std::vector<ErrorCode>{ErrorCode::OK, ErrorCode::INVALID_PARAMS,
                                      ErrorCode::INVALID_PARAMS}));
    ASSERT_EQ(bad_param.allocated_items.size(), 1u);
    EXPECT_EQ(bad_param.allocated_items[0].input_index, 0u);
    EXPECT_FALSE(env.object_index.Exists("k_after"));

    // Item 0 fills remaining 4096 B of bucket 1; item 1 requires rollover, but
    // pool is exhausted -> prefix preserved, items 1..2 get
    // NO_AVAILABLE_HANDLE.
    const auto exhausted = env.lane.BatchPutStart(BatchPutStartRequest{
        "c1", {{"k2", 100}, {"k3", 100}, {"k4", 100}}, 0});
    ASSERT_EQ(exhausted.status, ErrorCode::OK);
    EXPECT_EQ(exhausted.key_status,
              (std::vector<ErrorCode>{ErrorCode::OK,
                                      ErrorCode::NO_AVAILABLE_HANDLE,
                                      ErrorCode::NO_AVAILABLE_HANDLE}));
    ASSERT_EQ(exhausted.allocated_items.size(), 1u);
    EXPECT_EQ(exhausted.allocated_items[0].input_index, 0u);
    EXPECT_EQ(exhausted.allocated_items[0].shard_idx, 1);
    EXPECT_EQ(exhausted.allocated_items[0].offset, 4096u);

    // Old full bucket 1 was sealed immediately so its 33s timer starts even
    // while pool is exhausted.
    EXPECT_EQ(env.bucket_table.Find(1)->State(), LocalBucketState::SEALED);
    EXPECT_EQ(env.lane.ActiveBucketId(), 0u);

    // Existing key lookup (-705) does not need a bucket even when pool is
    // empty.
    const auto only_exists = env.lane.BatchPutStart(
        BatchPutStartRequest{"c2", {{"k1", 100}, {"k2", 100}}, 0});
    ASSERT_EQ(only_exists.status, ErrorCode::OK);
    EXPECT_EQ(only_exists.key_status,
              (std::vector<ErrorCode>{ErrorCode::OBJECT_ALREADY_EXISTS,
                                      ErrorCode::OBJECT_ALREADY_EXISTS}));
    EXPECT_TRUE(only_exists.allocated_items.empty());

    // Oversized object (> bucket_capacity), oversized key, and empty key all
    // truncate with INVALID_PARAMS.
    env.stub_pool.AddCapacity(1);
    const std::string huge_key(kMaxObjectKeyLength + 1, 'x');
    const auto bad_more = env.lane.BatchPutStart(BatchPutStartRequest{
        "c3", {{"", 64}, {huge_key, 64}, {"too_big", 9000}}, 0});
    ASSERT_EQ(bad_more.status, ErrorCode::OK);
    EXPECT_EQ(bad_more.key_status,
              (std::vector<ErrorCode>{ErrorCode::INVALID_PARAMS,
                                      ErrorCode::INVALID_PARAMS,
                                      ErrorCode::INVALID_PARAMS}));
    EXPECT_TRUE(bad_more.allocated_items.empty());

    const auto over_cap = env.lane.BatchPutStart(
        BatchPutStartRequest{"c3", {{"too_big", 9000}}, 0});
    ASSERT_EQ(over_cap.status, ErrorCode::OK);
    EXPECT_EQ(over_cap.key_status,
              (std::vector<ErrorCode>{ErrorCode::INVALID_PARAMS}));
}

TEST(AllocationLaneTest, LeaseLossAndBatchValidationGuards) {
    TestEnv env(/*bucket_capacity=*/8192, /*max_buckets=*/4);

    // Empty request rejected at batch level.
    const auto empty_resp =
        env.lane.BatchPutStart(BatchPutStartRequest{"c1", {}, 0});
    EXPECT_EQ(empty_resp.status, ErrorCode::INVALID_PARAMS);

    // Expired deadline rejected before allocation.
    const auto expired = env.lane.BatchPutStart(
        BatchPutStartRequest{"c1", {{"k1", 64}}, 0}, env.now_mono - 1ms);
    EXPECT_EQ(expired.status, ErrorCode::DFS_NETWORK_TIMEOUT);
    EXPECT_EQ(env.stub_pool.AcquireCalls(), 0u);

    // Lease lost before PutStart.
    env.lease_valid.store(false);
    EXPECT_EQ(env.lane.ActivateInitialBucket(),
              ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    const auto lost_before =
        env.lane.BatchPutStart(BatchPutStartRequest{"c1", {{"k1", 64}}, 0});
    EXPECT_EQ(lost_before.status, ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    EXPECT_TRUE(lost_before.allocated_items.empty());

    // Lease lost during rollover must not hand out allocated locations.
    env.lease_valid.store(true);
    std::atomic<int> lease_checks{0};
    AllocationLane lane_drop(
        env.config, kLocalEpoch, env.bucket_table, env.object_index,
        AllocationLane::Hooks{
            .acquire_bucket =
                [&](Clock::time_point deadline, BucketKey& out) {
                    return env.stub_pool.Acquire(deadline, out);
                },
            .lease_valid =
                [&]() {
                    // Valid on entry and acquire, lost right before reply.
                    return lease_checks.fetch_add(1) < 4;
                },
            .now_unix_s = [&]() { return env.now_unix_s.load(); },
            .now_mono = [&]() { return env.now_mono; },
        });
    const auto lost_reply = lane_drop.BatchPutStart(
        BatchPutStartRequest{"c1", {{"k_drop", 64}}, 0});
    EXPECT_EQ(lost_reply.status, ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    EXPECT_TRUE(lost_reply.allocated_items.empty());
    EXPECT_EQ(lease_checks.load(), 5);
}

TEST(AllocationLaneTest, BatchPutEndCrossEpochRejectionAndItemIsolation) {
    TestEnv env(/*bucket_capacity=*/16384, /*max_buckets=*/4);

    const auto start = env.lane.BatchPutStart(
        BatchPutStartRequest{"c1", {{"k1", 64}, {"k2", 128}}, 0});
    ASSERT_EQ(start.status, ErrorCode::OK);
    ASSERT_EQ(start.allocated_items.size(), 2u);

    // Empty BatchPutEnd returns OK with empty key_status.
    const auto empty_end = HandleBatchPutEnd(
        env.config, kLocalEpoch, env.object_index, BatchPutEndRequest{{}, ""});
    EXPECT_EQ(empty_end.status, ErrorCode::OK);
    EXPECT_TRUE(empty_end.key_status.empty());

    // Missing client_id or zero epoch rejected at batch level.
    EXPECT_EQ(HandleBatchPutEnd(
                  env.config, kLocalEpoch, env.object_index,
                  BatchPutEndRequest{{MakeEndItem("k1", 1, 0)}, ""})
                  .status,
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(
        HandleBatchPutEnd(
            env.config, kLocalEpoch, env.object_index,
            BatchPutEndRequest{{MakeEndItem("k1", 1, 0, std::nullopt,
                                            ServerEpoch{})},
                               "c1"})
            .status,
        ErrorCode::INVALID_PARAMS);

    // Cross-epoch batch (even if mixed with one local item) is rejected as
    // INVALID_WRITE without mutating ObjectIndex.
    const auto cross_epoch = HandleBatchPutEnd(
        env.config, kLocalEpoch, env.object_index,
        BatchPutEndRequest{{MakeEndItem("k1", 1, 0, 11, kLocalEpoch),
                            MakeEndItem("k2", 1, 4096, 22, kOtherEpoch)},
                           "c1"});
    EXPECT_EQ(cross_epoch.status, ErrorCode::INVALID_WRITE);
    EXPECT_TRUE(cross_epoch.key_status.empty());
    EXPECT_FALSE(env.object_index.Exists("k1"));
    EXPECT_FALSE(env.object_index.Exists("k2"));

    // Lease lost rejects BatchPutEnd.
    const auto lost_end = HandleBatchPutEnd(
        env.config, kLocalEpoch, env.object_index,
        BatchPutEndRequest{{MakeEndItem("k1", 1, 0)}, "c1"},
        []() { return false; });
    EXPECT_EQ(lost_end.status, ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    EXPECT_FALSE(env.object_index.Exists("k1"));

    // Invalid per-item params (unaligned offset, out-of-range offset, checksum
    // > UINT32_MAX, empty key) return INVALID_PARAMS without aborting valid
    // neighbours in the same batch.
    const uint64_t bad_crc =
        static_cast<uint64_t>(std::numeric_limits<uint32_t>::max()) + 1;
    const auto mixed = HandleBatchPutEnd(
        env.config, kLocalEpoch, env.object_index,
        BatchPutEndRequest{{MakeEndItem("k1", 1, 123),
                            MakeEndItem("k1", 1, 16384),
                            MakeEndItem("k1", 1, 0, bad_crc),
                            MakeEndItem("", 1, 0),
                            MakeEndItem("k1", 1, 0, 999),
                            MakeRevokeItem("k2", 1, 4096)},
                           "c1"});
    ASSERT_EQ(mixed.status, ErrorCode::OK);
    EXPECT_EQ(mixed.key_status,
              (std::vector<ErrorCode>{
                  ErrorCode::INVALID_PARAMS, ErrorCode::INVALID_PARAMS,
                  ErrorCode::INVALID_PARAMS, ErrorCode::INVALID_PARAMS,
                  ErrorCode::OK, ErrorCode::OK}));
    const auto snap = env.object_index.Lookup("k1", 1010);
    ASSERT_TRUE(snap.has_value());
    EXPECT_EQ(snap->checksum, std::optional<uint32_t>{999u});
    EXPECT_FALSE(env.object_index.Exists("k2"));
}

TEST(AllocationLaneTest, RejectsInvalidBucketKeyFromPool) {
    TestEnv env(/*bucket_capacity=*/8192, /*max_buckets=*/4);
    env.stub_pool.SetOverrideEpoch(kOtherEpoch);

    const auto resp =
        env.lane.BatchPutStart(BatchPutStartRequest{"c1", {{"k1", 64}}, 0});
    ASSERT_EQ(resp.status, ErrorCode::OK);
    EXPECT_EQ(resp.key_status,
              (std::vector<ErrorCode>{ErrorCode::INTERNAL_ERROR}));
    EXPECT_TRUE(resp.allocated_items.empty());
}

TEST(AllocationLaneTest, ConcurrentMultiLaneSameKeyEndAndRetireNoRace) {
    const ServerConfig config = MakeConfig(/*bucket_capacity=*/32768);
    BucketSlabPool slab_pool(BucketSlabPool::Options{
        .slab_size = TestSlabSize(), .max_cached_slabs = 0});
    LocalBucketTable bucket_table(slab_pool, 16);
    ObjectIndex object_index(bucket_table, 32);
    StubBucketPool shared_pool(kLocalEpoch, /*max_buckets=*/1024);

    auto make_lane = [&]() {
        return std::make_unique<AllocationLane>(
            config, kLocalEpoch, bucket_table, object_index,
            AllocationLane::Hooks{
                .acquire_bucket =
                    [&](Clock::time_point deadline, BucketKey& out) {
                        return shared_pool.Acquire(deadline, out);
                    },
            });
    };

    auto lane0 = make_lane();
    auto lane1 = make_lane();
    ASSERT_EQ(lane0->ActivateInitialBucket(), ErrorCode::OK);
    ASSERT_EQ(lane1->ActivateInitialBucket(), ErrorCode::OK);

    constexpr int kKeyCount = 256;
    std::atomic<uint32_t> ok_allocs{0};
    std::atomic<uint32_t> committed{0};
    std::atomic<bool> done{false};

    auto worker = [&](AllocationLane& lane, int tid) {
        for (int round = 0; round < 4; ++round) {
            for (int base = 0; base < kKeyCount; base += 8) {
                BatchPutStartRequest req;
                req.client_id = "w" + std::to_string(tid);
                for (int j = 0; j < 8; ++j) {
                    req.items.push_back(
                        {"shared_" + std::to_string(base + j), 256});
                }
                const auto start_resp = lane.BatchPutStart(req);
                ASSERT_EQ(start_resp.status, ErrorCode::OK);
                if (start_resp.allocated_items.empty()) {
                    continue;
                }
                ok_allocs.fetch_add(
                    static_cast<uint32_t>(start_resp.allocated_items.size()),
                    std::memory_order_relaxed);

                BatchPutEndRequest end_req;
                end_req.client_id = req.client_id;
                for (const auto& alloc : start_resp.allocated_items) {
                    const auto& key = req.items[alloc.input_index].key;
                    const uint32_t bid = static_cast<uint32_t>(alloc.shard_idx);
                    if ((alloc.input_index + round) % 4 == 0) {
                        end_req.items.push_back(
                            MakeRevokeItem(key, bid, alloc.offset));
                    } else {
                        end_req.items.push_back(
                            MakeEndItem(key, bid, alloc.offset,
                                        static_cast<uint64_t>(alloc.offset)));
                    }
                }
                const auto end_resp = HandleBatchPutEnd(
                    config, kLocalEpoch, object_index, end_req);
                ASSERT_EQ(end_resp.status, ErrorCode::OK);
                for (ErrorCode code : end_resp.key_status) {
                    if (code == ErrorCode::OK) {
                        committed.fetch_add(1, std::memory_order_relaxed);
                    }
                }
            }
        }
    };

    // Concurrent background retiree cleaning sealed buckets while both lanes
    // allocate and publish.
    std::thread retiree([&]() {
        while (!done.load(std::memory_order_acquire)) {
            for (const auto& snap : bucket_table.SnapshotAll()) {
                if (snap.state != LocalBucketState::SEALED) {
                    continue;
                }
                RetireRequest rr;
                rr.check_submission_protection = false;
                if (bucket_table.TryRetire(snap.bucket_id, rr) ==
                    RetireResult::kRetired) {
                    auto bucket = bucket_table.Find(snap.bucket_id);
                    if (bucket != nullptr) {
                        const auto stats =
                            object_index.CleanupRetiredBucket(*bucket);
                        EXPECT_TRUE(stats.valid_state);
                        bucket->Arena().ReleaseAll();
                        bucket_table.Remove(snap.bucket_id);
                    }
                }
            }
            std::this_thread::sleep_for(1ms);
        }
    });

    std::thread t0(worker, std::ref(*lane0), 0);
    std::thread t1(worker, std::ref(*lane1), 1);
    t0.join();
    t1.join();
    done.store(true, std::memory_order_release);
    retiree.join();

    EXPECT_GT(ok_allocs.load(), 0u);
    EXPECT_GT(committed.load(), 0u);
    EXPECT_GT(lane0->RolloverCount() + lane1->RolloverCount(), 0u);

    // Final cleanup of all remaining buckets leaves 0 entries and 0 slabs.
    lane0->SealActiveBucket();
    lane1->SealActiveBucket();
    for (const auto& snap : bucket_table.SnapshotAll()) {
        RetireRequest rr;
        rr.allow_active = true;
        rr.check_submission_protection = false;
        if (bucket_table.TryRetire(snap.bucket_id, rr) ==
            RetireResult::kRetired) {
            auto bucket = bucket_table.Find(snap.bucket_id);
            ASSERT_NE(bucket, nullptr);
            EXPECT_TRUE(object_index.CleanupRetiredBucket(*bucket).valid_state);
            bucket->Arena().ReleaseAll();
            EXPECT_TRUE(bucket_table.Remove(snap.bucket_id));
        }
    }
    EXPECT_EQ(object_index.EntryCount(), 0u);
    EXPECT_EQ(slab_pool.TotalSlabBytes(), 0u);
}

}  // namespace
}  // namespace mooncake::moonindex
