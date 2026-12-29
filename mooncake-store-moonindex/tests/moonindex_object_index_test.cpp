#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <limits>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "moonindex/object_index.h"

namespace mooncake::moonindex {

class ObjectIndexTestPeer {
   public:
    using CleanupOptions = ObjectIndex::CleanupOptions;
    using CleanupCounters = ObjectIndex::CleanupCounters;

    template <typename Item, typename Consume, typename AfterStage>
    static ErrorCode ReadBatchWithHook(const ObjectIndex& index,
                                       const std::vector<ObjectKey>& keys,
                                       std::optional<uint64_t> now_s,
                                       std::vector<Item>& out,
                                       Consume&& consume,
                                       AfterStage&& after_stage) {
        return index.ReadBatchImpl(keys, now_s, out,
                                   std::forward<Consume>(consume),
                                   std::forward<AfterStage>(after_stage));
    }

    static BucketCleanupStats CleanupWithOptions(ObjectIndex& index,
                                                 const LocalBucket& bucket,
                                                 const CleanupOptions& options,
                                                 CleanupCounters* counters) {
        return index.CleanupRetiredBucketImpl(bucket, options, counters);
    }
};

namespace {

using namespace std::chrono_literals;

constexpr uint64_t kAlign = 4096;
constexpr uint64_t kBucketCap = 64ULL * 1024 * 1024;
constexpr uint32_t kPendingTtlMs = 30000;
constexpr ServerEpoch kEpoch{0x55, 0x0e, 0x84, 0x00, 0xe2, 0x9b, 0x41, 0xd4,
                             0xa7, 0x16, 0x44, 0x66, 0x55, 0x44, 0x00, 0x00};

size_t TestSlabSize(size_t min_bytes = 128 * 1024) {
    const size_t page = BucketSlabPool::SystemPageSize();
    const size_t target = std::max(min_bytes, kMinBucketSlabSize);
    return ((target + page - 1) / page) * page;
}

BatchPutEndItem MakeEndItem(std::string key, uint32_t bucket_id,
                            uint64_t offset,
                            std::optional<uint64_t> checksum = std::nullopt) {
    return BatchPutEndItem{
        .key = std::move(key),
        .server_epoch = kEpoch,
        .bucket_id = bucket_id,
        .offset = offset,
        .action = PutAction::END,
        .object_checksum = checksum,
    };
}

BatchPutEndItem MakeRevokeItem(std::string key, uint32_t bucket_id,
                               uint64_t offset) {
    return BatchPutEndItem{
        .key = std::move(key),
        .server_epoch = kEpoch,
        .bucket_id = bucket_id,
        .offset = offset,
        .action = PutAction::REVOKE,
        .object_checksum = std::nullopt,
    };
}

TEST(ObjectIndexTest, ShardCountNormalizationAndBounds) {
    for (size_t valid : {size_t{1}, size_t{2}, size_t{64}, size_t{4096},
                         size_t{16384}, size_t{131072}}) {
        EXPECT_TRUE(ObjectIndex::IsValidShardCount(valid)) << valid;
    }
    for (size_t invalid : {size_t{0}, size_t{3}, size_t{16385}, size_t{131073},
                           size_t{262144}}) {
        EXPECT_FALSE(ObjectIndex::IsValidShardCount(invalid)) << invalid;
    }

    BucketSlabPool pool(BucketSlabPool::Options{
        .slab_size = TestSlabSize(), .max_cached_slabs = 2});
    LocalBucketTable table(pool, 4);

    ObjectIndex default_idx(table, 0);
    EXPECT_EQ(default_idx.ShardCount(), kDefaultObjectIndexShards);
    EXPECT_EQ(default_idx.EntryCount(), 0u);
    EXPECT_GT(default_idx.DirectoryBytes(), 0u);

    ObjectIndex rounded_idx(table, 3);
    EXPECT_EQ(rounded_idx.ShardCount(), 4u);

    ObjectIndex clamped_idx(table, 262144);
    EXPECT_EQ(clamped_idx.ShardCount(), kMaxObjectIndexShards);
}

TEST(ObjectIndexTest, InitialSlotsPerShardReservationValidationAndGrowth) {
    for (size_t valid :
         {size_t{0}, size_t{16}, size_t{64}, size_t{131072}, size_t{1} << 30}) {
        EXPECT_TRUE(ObjectIndex::IsValidInitialSlotsPerShard(valid)) << valid;
    }
    for (size_t invalid : {size_t{1}, size_t{8}, size_t{15}, size_t{24},
                           size_t{33}, (size_t{1} << 30) + 1,
                           size_t{1} << 31}) {
        EXPECT_FALSE(ObjectIndex::IsValidInitialSlotsPerShard(invalid))
            << invalid;
    }

    BucketSlabPool pool(BucketSlabPool::Options{
        .slab_size = TestSlabSize(), .max_cached_slabs = 2});
    LocalBucketTable table(pool, 4);

    for (size_t invalid :
         {size_t{1}, size_t{8}, size_t{15}, size_t{24}, size_t{1} << 31}) {
        EXPECT_THROW(ObjectIndex(table, 4, nullptr, invalid),
                     std::invalid_argument)
            << invalid;
    }

    // Multi-shard pre-reservation accounts exact slot bytes in DirectoryBytes.
    ObjectIndex on_demand(table, 8, nullptr, 0);
    ObjectIndex prealloc(table, 8, nullptr, 64);
    EXPECT_EQ(prealloc.EntryCount(), 0u);
    EXPECT_EQ(prealloc.DirectoryBytes(),
              on_demand.DirectoryBytes() + 8u * 64u * kObjectIndexSlotBytes);

    // Single-shard pre-reservation avoids rehashing until > 75% load, then
    // grows and shrinks through the standard paths without accounting drift.
    ObjectIndex single_base(table, 1, nullptr, 0);
    ObjectIndex single(table, 1, nullptr, 64);
    const uint64_t base_bytes = single_base.DirectoryBytes();
    const uint64_t reserved_bytes = base_bytes + 64u * kObjectIndexSlotBytes;
    ASSERT_EQ(single.DirectoryBytes(), reserved_bytes);

    auto b1 = table.RegisterActive(1, kBucketCap, 100);
    ASSERT_NE(b1, nullptr);

    // Early revoke at low occupancy must NOT shrink below the pre-reserved
    // initial_slots_per_shard floor.
    const auto r_early =
        single.ReservePending("early-revoke", 512, kAlign, 101, kPendingTtlMs, b1);
    ASSERT_EQ(r_early.status, ReserveStatus::kOk);
    ASSERT_EQ(single.CompletePending(
                  MakeRevokeItem("early-revoke", 1, r_early.offset)),
              ErrorCode::OK);
    EXPECT_EQ(single.EntryCount(), 0u);
    EXPECT_EQ(single.DirectoryBytes(), reserved_bytes);

    for (int i = 0; i < 48; ++i) {
        const auto res = single.ReservePending("pre-" + std::to_string(i), 512,
                                               kAlign, 101, kPendingTtlMs, b1);
        ASSERT_EQ(res.status, ReserveStatus::kOk) << i;
        ASSERT_EQ(single.CompletePending(
                      MakeEndItem("pre-" + std::to_string(i), 1, res.offset)),
                  ErrorCode::OK);
    }
    EXPECT_EQ(single.EntryCount(), 48u);
    EXPECT_EQ(single.DirectoryBytes(), reserved_bytes);

    // 49th entry exceeds 75% of 64 slots -> doubles to 128 slots.
    const auto res49 =
        single.ReservePending("pre-48", 512, kAlign, 101, kPendingTtlMs, b1);
    ASSERT_EQ(res49.status, ReserveStatus::kOk);
    ASSERT_EQ(single.CompletePending(MakeEndItem("pre-48", 1, res49.offset)),
              ErrorCode::OK);
    EXPECT_EQ(single.EntryCount(), 49u);
    EXPECT_EQ(single.DirectoryBytes(),
              base_bytes + 128u * kObjectIndexSlotBytes);

    for (int i = 0; i < 49; ++i) {
        EXPECT_TRUE(single.Exists("pre-" + std::to_string(i))) << i;
    }

    // Cleanup shrinks grown capacity (128) back down to the pre-reserved floor
    // (64), never below it.
    RetireRequest retire_req;
    retire_req.allow_active = true;
    retire_req.check_submission_protection = false;
    ASSERT_EQ(table.TryRetire(1, retire_req), RetireResult::kRetired);
    const auto stats = single.CleanupRetiredBucket(*b1);
    EXPECT_TRUE(stats.valid_state);
    EXPECT_EQ(stats.removed, 49u);
    EXPECT_EQ(single.EntryCount(), 0u);
    EXPECT_EQ(single.DirectoryBytes(), reserved_bytes);
}

TEST(ObjectIndexTest, LifecyclePendingCommitLookupExistAndHeat) {
    BucketSlabPool pool(BucketSlabPool::Options{
        .slab_size = TestSlabSize(), .max_cached_slabs = 2});
    LocalBucketTable table(pool, 4);
    ObjectIndex index(table, 16);

    auto b1 = table.RegisterActive(1, kBucketCap, /*now_s=*/100);
    ASSERT_NE(b1, nullptr);

    const auto r_none =
        index.ReservePending("k_none", 1000, kAlign, 105, kPendingTtlMs, b1);
    ASSERT_EQ(r_none.status, ReserveStatus::kOk);
    EXPECT_EQ(r_none.bucket_id, 1u);
    EXPECT_EQ(r_none.offset, 0u);
    EXPECT_EQ(r_none.object_size, 1000u);
    EXPECT_EQ(r_none.aligned_size, 4096u);
    EXPECT_EQ(r_none.put_start_time_s, 105u);
    EXPECT_EQ(b1->AppendTail(), 4096u);
    EXPECT_EQ(index.EntryCount(), 1u);

    // PENDING entries are invisible to reads and never update bucket heat.
    EXPECT_FALSE(index.Lookup("k_none", 200).has_value());
    EXPECT_FALSE(index.Exists("k_none"));
    EXPECT_EQ(b1->LastHitSec(), 100u);

    // Checksum exceeding uint32_t max must be rejected before mutating state.
    EXPECT_EQ(
        index.CompletePending(MakeEndItem("k_none", 1, 0, uint64_t{1} << 32)),
        ErrorCode::INVALID_PARAMS);
    EXPECT_FALSE(index.Exists("k_none"));

    // Commit without checksum.
    EXPECT_EQ(index.CompletePending(MakeEndItem("k_none", 1, 0, std::nullopt)),
              ErrorCode::OK);
    EXPECT_EQ(b1->ValidBytes(), 1000u);

    // Exists must see COMMITTED object without updating last_hit_sec.
    EXPECT_TRUE(index.Exists("k_none"));
    EXPECT_EQ(b1->LastHitSec(), 100u);

    // Lookup copies values out and updates last_hit_sec monotonically.
    const auto hit_none = index.Lookup("k_none", 250);
    ASSERT_TRUE(hit_none.has_value());
    EXPECT_EQ(hit_none->bucket_id, 1u);
    EXPECT_EQ(hit_none->offset, 0u);
    EXPECT_EQ(hit_none->object_size, 1000u);
    EXPECT_FALSE(hit_none->checksum.has_value());
    EXPECT_EQ(b1->LastHitSec(), 250u);

    // Smaller timestamp must not move last_hit_sec backwards.
    EXPECT_TRUE(index.Lookup("k_none", 150).has_value());
    EXPECT_EQ(b1->LastHitSec(), 250u);

    // Zero CRC-32C is valid and distinct from std::nullopt.
    const auto r_zero =
        index.ReservePending("k_zero", 5000, kAlign, 106, kPendingTtlMs, b1);
    ASSERT_EQ(r_zero.status, ReserveStatus::kOk);
    EXPECT_EQ(r_zero.offset, 4096u);
    EXPECT_EQ(r_zero.aligned_size, 8192u);
    EXPECT_EQ(index.CompletePending(MakeEndItem("k_zero", 1, 4096, 0ULL)),
              ErrorCode::OK);
    const auto hit_zero = index.Lookup("k_zero", 300);
    ASSERT_TRUE(hit_zero.has_value());
    ASSERT_TRUE(hit_zero->checksum.has_value());
    EXPECT_EQ(*hit_zero->checksum, 0u);
    EXPECT_EQ(b1->ValidBytes(), 6000u);
    EXPECT_EQ(b1->LastHitSec(), 300u);

    // In-flight END still succeeds after the bucket transitions to SEALED.
    const auto r_sealed =
        index.ReservePending("k_sealed", 777, kAlign, 107, kPendingTtlMs, b1);
    ASSERT_EQ(r_sealed.status, ReserveStatus::kOk);
    ASSERT_TRUE(table.Seal(1, 108, LocalBucket::Clock::now(), false));
    EXPECT_EQ(index.CompletePending(
                  MakeEndItem("k_sealed", 1, r_sealed.offset, 0xabcdef12ULL)),
              ErrorCode::OK);
    const auto hit_sealed = index.Lookup("k_sealed", 350);
    ASSERT_TRUE(hit_sealed.has_value());
    EXPECT_EQ(hit_sealed->checksum, 0xabcdef12u);
    EXPECT_EQ(b1->ValidBytes(), 6777u);
    EXPECT_EQ(b1->LastHitSec(), 350u);
}

TEST(ObjectIndexTest, PendingTtlOverwriteClockRollbackAndStaleV2Fence) {
    BucketSlabPool pool(BucketSlabPool::Options{
        .slab_size = TestSlabSize(), .max_cached_slabs = 2});
    LocalBucketTable table(pool, 4);
    ObjectIndex index(table, 8);

    auto b1 = table.RegisterActive(1, kBucketCap, 1000);
    auto b2 = table.RegisterActive(2, kBucketCap, 1000);
    ASSERT_NE(b1, nullptr);
    ASSERT_NE(b2, nullptr);

    const auto first =
        index.ReservePending("k_ttl", 1024, kAlign, 1000, kPendingTtlMs, b1);
    ASSERT_EQ(first.status, ReserveStatus::kOk);
    EXPECT_EQ(first.bucket_id, 1u);
    EXPECT_EQ(first.offset, 0u);

    // Wall-clock rollback must never trigger overwrite.
    EXPECT_EQ(
        index.ReservePending("k_ttl", 1024, kAlign, 995, kPendingTtlMs, b1)
            .status,
        ReserveStatus::kAlreadyExists);
    // 29 seconds elapsed is still below 30s TTL.
    EXPECT_EQ(
        index.ReservePending("k_ttl", 1024, kAlign, 1029, kPendingTtlMs, b1)
            .status,
        ReserveStatus::kAlreadyExists);
    EXPECT_EQ(b1->AppendTail(), 4096u);

    // 30 seconds elapsed allows overwrite at a new offset in the same bucket.
    const auto second =
        index.ReservePending("k_ttl", 2048, kAlign, 1030, kPendingTtlMs, b1);
    ASSERT_EQ(second.status, ReserveStatus::kOk);
    EXPECT_EQ(second.bucket_id, 1u);
    EXPECT_EQ(second.offset, 4096u);
    EXPECT_EQ(index.EntryCount(), 1u);

    // Late END/REVOKE for old offset in bucket 1 must fail with INVALID_WRITE.
    EXPECT_EQ(index.CompletePending(MakeEndItem("k_ttl", 1, 0, 123ULL)),
              ErrorCode::INVALID_WRITE);
    EXPECT_EQ(index.CompletePending(MakeRevokeItem("k_ttl", 1, 0)),
              ErrorCode::INVALID_WRITE);
    EXPECT_FALSE(index.Exists("k_ttl"));

    // Overwrite again at +30s into a different bucket (bucket 2).
    const auto third =
        index.ReservePending("k_ttl", 3072, kAlign, 1060, kPendingTtlMs, b2);
    ASSERT_EQ(third.status, ReserveStatus::kOk);
    EXPECT_EQ(third.bucket_id, 2u);
    EXPECT_EQ(third.offset, 0u);
    EXPECT_EQ(index.EntryCount(), 1u);

    // Late END/REVOKE for bucket 1's superseded slot must also be rejected.
    EXPECT_EQ(index.CompletePending(MakeEndItem("k_ttl", 1, 4096, 456ULL)),
              ErrorCode::INVALID_WRITE);
    EXPECT_EQ(index.CompletePending(MakeRevokeItem("k_ttl", 1, 4096)),
              ErrorCode::INVALID_WRITE);

    // Matching END for bucket 2 commits cleanly.
    EXPECT_EQ(index.CompletePending(MakeEndItem("k_ttl", 2, 0, 789ULL)),
              ErrorCode::OK);
    const auto hit = index.Lookup("k_ttl", 1065);
    ASSERT_TRUE(hit.has_value());
    EXPECT_EQ(hit->bucket_id, 2u);
    EXPECT_EQ(hit->offset, 0u);
    EXPECT_EQ(hit->object_size, 3072u);
    EXPECT_EQ(hit->checksum, 789u);

    // Already-COMMITTED key rejects duplicate END, REVOKE, and PutStart.
    EXPECT_EQ(index.CompletePending(MakeEndItem("k_ttl", 2, 0, 789ULL)),
              ErrorCode::INVALID_WRITE);
    EXPECT_EQ(index.CompletePending(MakeRevokeItem("k_ttl", 2, 0)),
              ErrorCode::INVALID_WRITE);
    EXPECT_EQ(
        index.ReservePending("k_ttl", 1024, kAlign, 2000, kPendingTtlMs, b2)
            .status,
        ReserveStatus::kAlreadyExists);
}

TEST(ObjectIndexTest, RevokeAndRetiringBucketSemantics) {
    BucketSlabPool pool(BucketSlabPool::Options{
        .slab_size = TestSlabSize(), .max_cached_slabs = 2});
    LocalBucketTable table(pool, 4);
    ObjectIndex index(table, 8);

    auto b1 = table.RegisterActive(1, kBucketCap, 500);
    auto b2 = table.RegisterActive(2, kBucketCap, 500);
    ASSERT_NE(b1, nullptr);
    ASSERT_NE(b2, nullptr);

    // Missing key returns INVALID_WRITE.
    EXPECT_EQ(index.CompletePending(MakeEndItem("missing", 1, 0)),
              ErrorCode::INVALID_WRITE);
    EXPECT_EQ(index.CompletePending(MakeRevokeItem("missing", 1, 0)),
              ErrorCode::INVALID_WRITE);

    // Revoke removes forward mapping without rewinding bucket append_tail.
    const auto r1 =
        index.ReservePending("k_rev", 512, kAlign, 501, kPendingTtlMs, b1);
    ASSERT_EQ(r1.status, ReserveStatus::kOk);
    EXPECT_EQ(index.CompletePending(MakeRevokeItem("k_rev", 1, r1.offset)),
              ErrorCode::OK);
    EXPECT_EQ(index.EntryCount(), 0u);
    EXPECT_EQ(b1->AppendTail(), 4096u);

    const auto r1_again =
        index.ReservePending("k_rev", 512, kAlign, 502, kPendingTtlMs, b1);
    ASSERT_EQ(r1_again.status, ReserveStatus::kOk);
    EXPECT_EQ(r1_again.offset, 4096u);

    // Create one COMMITTED and one PENDING key in b1, then retire b1.
    const auto r_comm =
        index.ReservePending("k_comm", 1024, kAlign, 503, kPendingTtlMs, b1);
    ASSERT_EQ(r_comm.status, ReserveStatus::kOk);
    ASSERT_EQ(index.CompletePending(MakeEndItem("k_comm", 1, r_comm.offset)),
              ErrorCode::OK);
    ASSERT_TRUE(index.Exists("k_comm"));

    RetireRequest retire_req;
    retire_req.allow_active = true;
    retire_req.check_submission_protection = false;
    ASSERT_EQ(table.TryRetire(1, retire_req), RetireResult::kRetired);

    // Immediately invisible even before Path A cleanup runs.
    EXPECT_FALSE(index.Lookup("k_comm", 600).has_value());
    EXPECT_FALSE(index.Exists("k_comm"));
    EXPECT_EQ(b1->LastHitSec(), 500u);

    // Terminal END and REVOKE on a RETIRING bucket both fail with INVALID_WRITE
    // and never touch valid_bytes or forward mappings.
    const uint64_t valid_before = b1->ValidBytes();
    EXPECT_EQ(index.CompletePending(MakeEndItem("k_rev", 1, r1_again.offset)),
              ErrorCode::INVALID_WRITE);
    EXPECT_EQ(
        index.CompletePending(MakeRevokeItem("k_rev", 1, r1_again.offset)),
        ErrorCode::INVALID_WRITE);
    EXPECT_EQ(b1->ValidBytes(), valid_before);
    EXPECT_EQ(index.EntryCount(), 2u);

    // Both keys can be immediately rewritten into active bucket b2.
    const auto rw_comm =
        index.ReservePending("k_comm", 2048, kAlign, 601, kPendingTtlMs, b2);
    ASSERT_EQ(rw_comm.status, ReserveStatus::kOk);
    EXPECT_EQ(rw_comm.bucket_id, 2u);
    ASSERT_EQ(index.CompletePending(MakeEndItem("k_comm", 2, rw_comm.offset)),
              ErrorCode::OK);
    const auto hit = index.Lookup("k_comm", 602);
    ASSERT_TRUE(hit.has_value());
    EXPECT_EQ(hit->bucket_id, 2u);
    EXPECT_EQ(hit->object_size, 2048u);
    EXPECT_EQ(index.EntryCount(), 2u);
}

TEST(ObjectIndexTest, InvalidParamsNeedBucketAndBinaryMaxKeys) {
    BucketSlabPool pool(BucketSlabPool::Options{
        .slab_size = TestSlabSize(), .max_cached_slabs = 2});
    LocalBucketTable table(pool, 4);
    ObjectIndex index(table, 8);

    auto small_bucket = table.RegisterActive(1, 8192, 100);
    ASSERT_NE(small_bucket, nullptr);

    // Invalid parameters must be rejected upfront.
    EXPECT_EQ(index.ReservePending("", 100, kAlign, 101, kPendingTtlMs,
                                   small_bucket)
                  .status,
              ReserveStatus::kInvalidParams);
    const std::string over_max_key(kMaxObjectKeyLength + 1, 'x');
    EXPECT_EQ(index.ReservePending(over_max_key, 100, kAlign, 101,
                                   kPendingTtlMs, small_bucket)
                  .status,
              ReserveStatus::kInvalidParams);
    EXPECT_EQ(index.ReservePending("k", 0, kAlign, 101, kPendingTtlMs,
                                   small_bucket)
                  .status,
              ReserveStatus::kInvalidParams);
    EXPECT_EQ(index.ReservePending("k", kMaxObjectSize + 1, kAlign, 101,
                                   kPendingTtlMs, small_bucket)
                  .status,
              ReserveStatus::kInvalidParams);
    EXPECT_EQ(
        index.ReservePending("k", 100, 2048, 101, kPendingTtlMs, small_bucket)
            .status,
        ReserveStatus::kInvalidParams);
    // Exceeds bucket capacity even at offset 0 -> kInvalidParams.
    EXPECT_EQ(index.ReservePending("k", 8193, kAlign, 101, kPendingTtlMs,
                                   small_bucket)
                  .status,
              ReserveStatus::kInvalidParams);

    EXPECT_EQ(index.CompletePending(MakeEndItem("", 1, 0)),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(index.CompletePending(MakeEndItem(over_max_key, 1, 0)),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(index.CompletePending(MakeEndItem("k", 0, 0)),
              ErrorCode::INVALID_PARAMS);
    EXPECT_FALSE(index.Lookup("", 101).has_value());
    EXPECT_FALSE(index.Lookup(over_max_key, 101).has_value());
    EXPECT_FALSE(index.Exists(""));
    EXPECT_FALSE(index.Exists(over_max_key));

    // Null active bucket asks caller to allocate/roll over.
    EXPECT_EQ(
        index.ReservePending("k_null", 100, kAlign, 101, kPendingTtlMs, nullptr)
            .status,
        ReserveStatus::kNeedBucket);

    // Binary keys with embedded NUL bytes stay distinct.
    const std::string bin1("a\0b", 3);
    const std::string bin2("a\0c", 3);
    const auto r1 = index.ReservePending(bin1, 100, kAlign, 101, kPendingTtlMs,
                                         small_bucket);
    ASSERT_EQ(r1.status, ReserveStatus::kOk);
    const auto r2 = index.ReservePending(bin2, 200, kAlign, 101, kPendingTtlMs,
                                         small_bucket);
    ASSERT_EQ(r2.status, ReserveStatus::kOk);
    // Bucket (8192 B) is now full; next new key returns kNeedBucket, whereas an
    // existing key still returns kAlreadyExists even with nullptr bucket.
    EXPECT_EQ(index.ReservePending("k_full", 100, kAlign, 101, kPendingTtlMs,
                                   small_bucket)
                  .status,
              ReserveStatus::kNeedBucket);
    EXPECT_EQ(
        index.ReservePending(bin1, 100, kAlign, 101, kPendingTtlMs, nullptr)
            .status,
        ReserveStatus::kAlreadyExists);

    ASSERT_EQ(index.CompletePending(MakeEndItem(bin1, 1, r1.offset, 11ULL)),
              ErrorCode::OK);
    ASSERT_EQ(index.CompletePending(MakeEndItem(bin2, 1, r2.offset, 22ULL)),
              ErrorCode::OK);
    EXPECT_EQ(index.Lookup(bin1, 102)->checksum, 11u);
    EXPECT_EQ(index.Lookup(bin2, 102)->checksum, 22u);

    // Maximum key_len (65,535 B) is accepted.
    auto b2 = table.RegisterActive(2, kBucketCap, 100);
    const std::string max_key(kMaxObjectKeyLength, 'm');
    const auto r_max =
        index.ReservePending(max_key, 4096, kAlign, 101, kPendingTtlMs, b2);
    ASSERT_EQ(r_max.status, ReserveStatus::kOk);
    ASSERT_EQ(index.CompletePending(MakeEndItem(max_key, 2, r_max.offset)),
              ErrorCode::OK);
    EXPECT_TRUE(index.Exists(max_key));

    // Invalid slab pool triggers kArenaAllocFailed without mutating tail/index.
    BucketSlabPool bad_pool(BucketSlabPool::Options{.slab_size = 1024});
    ASSERT_FALSE(bad_pool.IsValid());
    LocalBucketTable bad_table(bad_pool, 2);
    ObjectIndex bad_index(bad_table, 4);
    auto bad_bucket = bad_table.RegisterActive(1, kBucketCap, 100);
    EXPECT_EQ(bad_index
                  .ReservePending("k_oom", 4096, kAlign, 101, kPendingTtlMs,
                                  bad_bucket)
                  .status,
              ReserveStatus::kArenaAllocFailed);
    EXPECT_EQ(bad_bucket->AppendTail(), 0u);
    EXPECT_EQ(bad_index.EntryCount(), 0u);
}

TEST(ObjectIndexTest, SingleShardBackwardShiftGrowAndShrink) {
    BucketSlabPool pool(BucketSlabPool::Options{
        .slab_size = TestSlabSize(), .max_cached_slabs = 2});
    LocalBucketTable table(pool, 4);
    // Force all keys into shard 0 to exercise probing, wrap-around, and resize.
    ObjectIndex index(table, /*shard_count=*/1);
    ASSERT_EQ(index.ShardCount(), 1u);

    auto b1 = table.RegisterActive(1, kBucketCap, 100);
    const uint64_t base_bytes = index.DirectoryBytes();
    constexpr int kCount = 600;

    std::vector<uint64_t> offsets(kCount, 0);
    for (int i = 0; i < kCount; ++i) {
        const std::string key = "probe-key-" + std::to_string(i);
        const auto res =
            index.ReservePending(key, 4096, kAlign, 101, kPendingTtlMs, b1);
        ASSERT_EQ(res.status, ReserveStatus::kOk) << i;
        offsets[i] = res.offset;
    }
    EXPECT_EQ(index.EntryCount(), static_cast<uint64_t>(kCount));
    const uint64_t peak_bytes = index.DirectoryBytes();
    EXPECT_GT(peak_bytes, base_bytes);

    // Revoke every odd key while committing every even key.
    for (int i = 0; i < kCount; ++i) {
        const std::string key = "probe-key-" + std::to_string(i);
        if (i % 2 == 1) {
            ASSERT_EQ(index.CompletePending(MakeRevokeItem(key, 1, offsets[i])),
                      ErrorCode::OK);
        } else {
            ASSERT_EQ(index.CompletePending(MakeEndItem(
                          key, 1, offsets[i], static_cast<uint64_t>(i))),
                      ErrorCode::OK);
        }
    }
    EXPECT_EQ(index.EntryCount(), static_cast<uint64_t>(kCount / 2));

    // Verify backward-shift preserved reachability of every remaining key.
    for (int i = 0; i < kCount; ++i) {
        const std::string key = "probe-key-" + std::to_string(i);
        if (i % 2 == 1) {
            EXPECT_FALSE(index.Exists(key));
        } else {
            const auto hit = index.Lookup(key, 200);
            ASSERT_TRUE(hit.has_value()) << i;
            EXPECT_EQ(hit->offset, offsets[i]);
            EXPECT_EQ(hit->checksum, static_cast<uint32_t>(i));
        }
    }

    // Retire and clean up bucket 1; directory must shrink and drop entry count.
    RetireRequest retire_req;
    retire_req.allow_active = true;
    retire_req.check_submission_protection = false;
    ASSERT_EQ(table.TryRetire(1, retire_req), RetireResult::kRetired);

    const auto stats = index.CleanupRetiredBucket(*b1);
    EXPECT_TRUE(stats.valid_state);
    EXPECT_EQ(stats.scanned, static_cast<uint64_t>(kCount));
    EXPECT_EQ(stats.removed, static_cast<uint64_t>(kCount / 2));
    EXPECT_EQ(stats.skipped_superseded, static_cast<uint64_t>(kCount / 2));
    EXPECT_EQ(index.EntryCount(), 0u);
    EXPECT_LT(index.DirectoryBytes(), peak_bytes);
}

TEST(ObjectIndexTest, CleanupGuardsStateAndPreservesSupersededEntries) {
    BucketSlabPool pool(BucketSlabPool::Options{
        .slab_size = TestSlabSize(), .max_cached_slabs = 0});
    LocalBucketTable table(pool, 4);
    IndexMetrics metrics;
    ObjectIndex index(table, 16, &metrics);

    auto pre = table.RegisterPrecreated(10, kBucketCap);
    EXPECT_FALSE(index.CleanupRetiredBucket(*pre).valid_state);

    auto b1 = table.RegisterActive(1, kBucketCap, 100);
    auto b2 = table.RegisterActive(2, kBucketCap, 100);

    const auto r_old =
        index.ReservePending("k_old", 1024, kAlign, 100, kPendingTtlMs, b1);
    ASSERT_EQ(index.CompletePending(MakeEndItem("k_old", 1, r_old.offset)),
              ErrorCode::OK);

    const auto r_rev =
        index.ReservePending("k_rev", 1024, kAlign, 100, kPendingTtlMs, b1);
    ASSERT_EQ(index.CompletePending(MakeRevokeItem("k_rev", 1, r_rev.offset)),
              ErrorCode::OK);

    // Same-bucket 30s overwrite leaves 2 Arena records for k_over in b1.
    ASSERT_EQ(
        index.ReservePending("k_over", 1024, kAlign, 100, kPendingTtlMs, b1)
            .status,
        ReserveStatus::kOk);
    const auto r_over2 =
        index.ReservePending("k_over", 2048, kAlign, 130, kPendingTtlMs, b1);
    ASSERT_EQ(r_over2.status, ReserveStatus::kOk);
    ASSERT_EQ(index.CompletePending(MakeEndItem("k_over", 1, r_over2.offset)),
              ErrorCode::OK);

    const auto r_rew =
        index.ReservePending("k_rew", 1024, kAlign, 100, kPendingTtlMs, b1);
    ASSERT_EQ(index.CompletePending(MakeEndItem("k_rew", 1, r_rew.offset)),
              ErrorCode::OK);

    // ACTIVE and SEALED buckets must refuse cleanup.
    EXPECT_FALSE(index.CleanupRetiredBucket(*b1).valid_state);
    ASSERT_TRUE(table.Seal(1, 140, LocalBucket::Clock::now(), false));
    EXPECT_FALSE(index.CleanupRetiredBucket(*b1).valid_state);

    // Hold an in-flight admission so RETIRING stays undrained; cleanup must
    // refuse until all admissions drain to zero.
    auto guard =
        table.AcquireAdmission(1, BucketAdmissionMode::kActiveOrSealed);
    ASSERT_TRUE(static_cast<bool>(guard));
    RetireRequest retire_req;
    retire_req.check_submission_protection = false;
    RetireResult retire_res = RetireResult::kNotEligible;
    std::thread retirer(
        [&]() { retire_res = table.TryRetire(1, retire_req); });
    while (b1->State() != LocalBucketState::RETIRING) {
        std::this_thread::yield();
    }
    EXPECT_GT(b1->InFlightCount(), 0u);
    EXPECT_FALSE(index.CleanupRetiredBucket(*b1).valid_state);
    guard.Release();
    retirer.join();
    ASSERT_EQ(retire_res, RetireResult::kRetired);

    // Rewrite k_rew into b2 before b1 Path A cleanup runs.
    const auto r_rew2 =
        index.ReservePending("k_rew", 4096, kAlign, 150, kPendingTtlMs, b2);
    ASSERT_EQ(r_rew2.status, ReserveStatus::kOk);
    ASSERT_EQ(
        index.CompletePending(MakeEndItem("k_rew", 2, r_rew2.offset, 42ULL)),
        ErrorCode::OK);

    EXPECT_EQ(metrics.cleanup_batches.load(), 0u);
    const auto stats = index.CleanupRetiredBucket(*b1);
    EXPECT_TRUE(stats.valid_state);
    EXPECT_EQ(stats.scanned, 5u);
    EXPECT_EQ(stats.removed, 2u);
    EXPECT_EQ(stats.skipped_superseded, 3u);
    EXPECT_EQ(index.EntryCount(), 1u);
    EXPECT_EQ(metrics.cleanup_batches.load(), 1u);
    EXPECT_EQ(metrics.cleanup_scanned.load(), stats.scanned);
    EXPECT_EQ(metrics.cleanup_removed.load(), stats.removed);
    EXPECT_GT(metrics.cleanup_ns.load(), 0u);
    auto usage = table.TryArenaUsage();
    ASSERT_TRUE(usage);
    EXPECT_EQ(usage->used_bytes,
              b1->Arena().UsedBytes() + b2->Arena().UsedBytes());
    EXPECT_EQ(usage->used_bytes + usage->fragmentation_bytes,
              pool.ActiveSlabBytes());

    // Immediately unmap b1's slabs; k_rew in b2 must remain intact.
    EXPECT_GT(b1->Arena().ReleaseAll(), 0u);
    usage = table.TryArenaUsage();
    ASSERT_TRUE(usage);
    EXPECT_EQ(usage->used_bytes, b2->Arena().UsedBytes());
    const auto hit = index.Lookup("k_rew", 200);
    ASSERT_TRUE(hit.has_value());
    EXPECT_EQ(hit->bucket_id, 2u);
    EXPECT_EQ(hit->offset, r_rew2.offset);
    EXPECT_EQ(hit->object_size, 4096u);
    EXPECT_EQ(hit->checksum, 42u);
}

TEST(ObjectIndexTest, ConcurrentReadWriteRetireCleanupZeroDanglingPointers) {
    // max_cached_slabs = 0 forces immediate munmap on ReleaseAll(), turning
    // any dangling BucketRecordHeader* dereference into an immediate fault.
    BucketSlabPool pool(BucketSlabPool::Options{
        .slab_size = TestSlabSize(), .max_cached_slabs = 0});
    ASSERT_TRUE(pool.IsValid());

    LocalBucketTable table(pool, 16);
    ObjectIndex index(table, 16);

    constexpr uint64_t kSmallCap = 64 * 1024;  // 16 aligned 4 KiB objects/bkt
    constexpr int kKeySpace = 96;
    constexpr int kWriters = 2;
    constexpr int kReaders = 4;

    std::atomic<bool> stop{false};
    std::atomic<uint32_t> next_bucket_id{1};
    std::atomic<uint64_t> logical_sec{1000};
    std::atomic<uint64_t> reads_hit{0};
    std::atomic<uint64_t> commits_ok{0};
    std::atomic<uint64_t> buckets_reclaimed{0};
    std::atomic<bool> data_corrupted{false};

    std::mutex sealed_mu;
    std::vector<uint32_t> sealed_ids;

    auto expected_size = [](int k) -> uint32_t {
        return static_cast<uint32_t>(512 + (k % 17) * 128);
    };
    auto expected_crc = [](int k, uint32_t bucket_id) -> uint32_t {
        return static_cast<uint32_t>((bucket_id * 2654435761ULL) ^
                                     static_cast<uint32_t>(k));
    };

    // Writers simulate two AllocationLanes with rollover, END, REVOKE, and
    // stale V2 terminal calls under heavy contention.
    std::vector<std::thread> writers;
    for (int w = 0; w < kWriters; ++w) {
        writers.emplace_back([&, w]() {
            std::shared_ptr<LocalBucket> active;
            uint32_t iter = 0;
            while (!stop.load(std::memory_order_relaxed)) {
                ++iter;
                const int k = static_cast<int>((iter * 7 + w * 31) % kKeySpace);
                const std::string key = "hot-key-" + std::to_string(k);
                const uint32_t sz = expected_size(k);
                const uint64_t now_s =
                    logical_sec.fetch_add(1, std::memory_order_relaxed);

                ReservePendingResult res = index.ReservePending(
                    key, sz, kAlign, now_s, kPendingTtlMs, active);
                if (res.status == ReserveStatus::kNeedBucket) {
                    if (active != nullptr) {
                        const uint32_t old_id = active->BucketId();
                        if (table.Seal(old_id, now_s, LocalBucket::Clock::now(),
                                       false)) {
                            std::lock_guard<std::mutex> lk(sealed_mu);
                            sealed_ids.push_back(old_id);
                        }
                    }
                    const uint32_t new_id =
                        next_bucket_id.fetch_add(1, std::memory_order_relaxed);
                    active = table.RegisterActive(new_id, kSmallCap, now_s);
                    if (active == nullptr) {
                        continue;
                    }
                    res = index.ReservePending(key, sz, kAlign, now_s,
                                               kPendingTtlMs, active);
                }
                if (res.status != ReserveStatus::kOk) {
                    continue;
                }

                // Inject a bogus stale offset completion to exercise fencing.
                const ErrorCode stale_rc = index.CompletePending(
                    MakeEndItem(key, res.bucket_id, res.offset + kAlign, 99u));
                if (stale_rc == ErrorCode::OK) {
                    data_corrupted.store(true, std::memory_order_relaxed);
                }

                if ((iter & 3u) == 0u) {
                    (void)index.CompletePending(
                        MakeRevokeItem(key, res.bucket_id, res.offset));
                } else {
                    const uint32_t crc = expected_crc(k, res.bucket_id);
                    const ErrorCode rc = index.CompletePending(
                        MakeEndItem(key, res.bucket_id, res.offset, crc));
                    if (rc == ErrorCode::OK) {
                        commits_ok.fetch_add(1, std::memory_order_relaxed);
                    }
                }
            }
            if (active != nullptr) {
                const uint32_t old_id = active->BucketId();
                if (table.Seal(old_id, logical_sec.load(),
                               LocalBucket::Clock::now(), false)) {
                    std::lock_guard<std::mutex> lk(sealed_mu);
                    sealed_ids.push_back(old_id);
                }
            }
        });
    }

    // Readers continuously Lookup and Exists while buckets retire and unmap.
    std::vector<std::thread> readers;
    for (int r = 0; r < kReaders; ++r) {
        readers.emplace_back([&, r]() {
            uint32_t iter = 0;
            while (!stop.load(std::memory_order_relaxed)) {
                ++iter;
                const int k = static_cast<int>((iter + r * 19) % kKeySpace);
                const std::string key = "hot-key-" + std::to_string(k);
                const uint64_t now_s =
                    logical_sec.load(std::memory_order_relaxed);
                if (const auto snap = index.Lookup(key, now_s); snap) {
                    if (!IsValidBucketId(snap->bucket_id) ||
                        snap->offset % kAlign != 0 ||
                        snap->object_size != expected_size(k) ||
                        !snap->checksum.has_value() ||
                        *snap->checksum != expected_crc(k, snap->bucket_id)) {
                        data_corrupted.store(true, std::memory_order_relaxed);
                    }
                    reads_hit.fetch_add(1, std::memory_order_relaxed);
                }
                (void)index.Exists(key);
            }
        });
    }

    // Background reclaimer retires sealed buckets, cleans ObjectIndex, and
    // immediately unmaps slabs while readers/writers hammer the same keys.
    std::thread reclaimer([&]() {
        while (!stop.load(std::memory_order_relaxed)) {
            std::vector<uint32_t> batch;
            {
                std::lock_guard<std::mutex> lk(sealed_mu);
                batch.swap(sealed_ids);
            }
            if (batch.empty()) {
                std::this_thread::yield();
                continue;
            }
            for (uint32_t id : batch) {
                auto bucket = table.Find(id);
                if (!bucket) {
                    continue;
                }
                RetireRequest req;
                req.check_submission_protection = false;
                if (bucket->TryRetire(req) == RetireResult::kRetired) {
                    const auto stats = index.CleanupRetiredBucket(*bucket);
                    if (!stats.valid_state) {
                        data_corrupted.store(true, std::memory_order_relaxed);
                    }
                    bucket->Arena().ReleaseAll();
                    bucket->MarkArenaCleaned();
                    bucket->MarkDiskUnlinked();
                    table.Remove(id);
                    buckets_reclaimed.fetch_add(1, std::memory_order_relaxed);
                }
            }
        }
    });

    std::this_thread::sleep_for(150ms);
    stop.store(true, std::memory_order_release);

    for (auto& t : writers) {
        t.join();
    }
    for (auto& t : readers) {
        t.join();
    }
    reclaimer.join();

    // Drain any remaining buckets and verify zero leaked entries or slabs.
    for (const auto& snap : table.SnapshotAll()) {
        auto bucket = table.Find(snap.bucket_id);
        ASSERT_NE(bucket, nullptr);
        RetireRequest req;
        req.allow_active = true;
        req.check_submission_protection = false;
        const auto rc = bucket->TryRetire(req);
        ASSERT_TRUE(rc == RetireResult::kRetired ||
                    rc == RetireResult::kAlreadyRetiring);
        const auto stats = index.CleanupRetiredBucket(*bucket);
        ASSERT_TRUE(stats.valid_state);
        bucket->Arena().ReleaseAll();
        table.Remove(snap.bucket_id);
    }

    EXPECT_FALSE(data_corrupted.load());
    EXPECT_GT(commits_ok.load(), 0u);
    EXPECT_GT(reads_hit.load(), 0u);
    EXPECT_GT(buckets_reclaimed.load(), 0u);
    EXPECT_EQ(index.EntryCount(), 0u);
    EXPECT_EQ(table.Size(), 0u);
    EXPECT_EQ(pool.ActiveSlabBytes(), 0u);
}

TEST(ObjectIndexTest,
     ReadBatchCoversValidationDedupCrossBucketSlotCollisionChecksumAndHeat) {
    BucketSlabPool pool(BucketSlabPool::Options{
        .slab_size = TestSlabSize(), .max_cached_slabs = 2});
    LocalBucketTable table(pool, 8);
    ObjectIndex index(table, 16);

    // Buckets 1, 9, 17 all map to decision slot (id & 7) == 1 to force
    // collisions; bucket 2 occupies slot 2.
    auto b1 = table.RegisterActive(1, kBucketCap, 100);
    auto b2 = table.RegisterActive(2, kBucketCap, 100);
    auto b9 = table.RegisterActive(9, kBucketCap, 100);
    auto b17 = table.RegisterActive(17, kBucketCap, 100);
    ASSERT_TRUE(b1 && b2 && b9 && b17);

    auto commit = [&](const std::shared_ptr<LocalBucket>& bucket,
                      const std::string& key, uint32_t size,
                      std::optional<uint64_t> crc) {
        const auto res = index.ReservePending(key, size, kAlign, 101,
                                              kPendingTtlMs, bucket);
        ASSERT_EQ(res.status, ReserveStatus::kOk) << key;
        ASSERT_EQ(index.CompletePending(
                      MakeEndItem(key, bucket->BucketId(), res.offset, crc)),
                  ErrorCode::OK)
            << key;
    };

    const std::string bin_key("bin\0key", 7);
    commit(b1, "k_zero_crc", 111, 0ULL);
    commit(b1, bin_key, 222, std::nullopt);
    commit(b2, "k_b2", 333, 0x1234ULL);
    commit(b9, "k_retired", 444, 0x5678ULL);
    commit(b17, "k_sealed", 555, 0x9abcULL);

    // Pending key must remain invisible.
    ASSERT_EQ(
        index.ReservePending("k_pending", 128, kAlign, 101, kPendingTtlMs, b1)
            .status,
        ReserveStatus::kOk);

    ASSERT_TRUE(table.Seal(17, 102, LocalBucket::Clock::now(), false));
    RetireRequest retire_req;
    retire_req.allow_active = true;
    retire_req.check_submission_protection = false;
    ASSERT_EQ(table.TryRetire(9, retire_req), RetireResult::kRetired);

    auto collect_snaps = [](const ObjectValueSnapshot* hit,
                            std::optional<ObjectValueSnapshot>& slot) {
        if (hit != nullptr) {
            slot = *hit;
        } else {
            slot = std::nullopt;
        }
        return ErrorCode::OK;
    };
    auto collect_exists = [](const ObjectValueSnapshot* hit, uint8_t& slot) {
        slot = hit != nullptr ? uint8_t{1} : uint8_t{0};
        return ErrorCode::OK;
    };

    // Empty and invalid keys fail before heating any bucket.
    std::vector<std::optional<ObjectValueSnapshot>> snaps;
    EXPECT_EQ(index.ReadBatch({}, 500, snaps, collect_snaps),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(index.ReadBatch({"k_zero_crc", ""}, 500, snaps, collect_snaps),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(index.ReadBatch({"k_zero_crc",
                               ObjectKey(kMaxObjectKeyLength + 1, 'x')},
                              500, snaps, collect_snaps),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(b1->LastHitSec(), 100u);

    // Interleave colliding buckets (1, 9, 17, 1), duplicates, misses, and NUL
    // binary keys.
    const std::vector<ObjectKey> batch{
        "k_zero_crc", "k_retired", "k_sealed",  bin_key,
        "k_missing",  "k_pending", "k_zero_crc", "k_b2",
        "k_retired",  "k_missing", "k_sealed",
    };

    // Exist must not heat any bucket.
    std::vector<uint8_t> exists;
    ASSERT_EQ(index.ReadBatch(batch, std::nullopt, exists, collect_exists),
              ErrorCode::OK);
    EXPECT_EQ(exists, (std::vector<uint8_t>{1, 0, 1, 1, 0, 0, 1, 1, 0, 0, 1}));
    EXPECT_EQ(b1->LastHitSec(), 100u);
    EXPECT_EQ(b2->LastHitSec(), 100u);
    EXPECT_EQ(b9->LastHitSec(), 100u);
    EXPECT_EQ(b17->LastHitSec(), 100u);

    // Get must populate full snapshots (including 0 checksum) and heat only
    // admitted ACTIVE/SEALED buckets.
    snaps.clear();
    ASSERT_EQ(index.ReadBatch(batch, 500, snaps, collect_snaps), ErrorCode::OK);
    ASSERT_EQ(snaps.size(), batch.size());
    ASSERT_TRUE(snaps[0].has_value());
    EXPECT_EQ(snaps[0]->bucket_id, 1u);
    EXPECT_EQ(snaps[0]->object_size, 111u);
    EXPECT_EQ(snaps[0]->checksum, std::optional<uint32_t>{0});
    EXPECT_FALSE(snaps[1].has_value());
    ASSERT_TRUE(snaps[2].has_value());
    EXPECT_EQ(snaps[2]->bucket_id, 17u);
    EXPECT_EQ(snaps[2]->object_size, 555u);
    EXPECT_EQ(snaps[2]->checksum, std::optional<uint32_t>{0x9abc});
    ASSERT_TRUE(snaps[3].has_value());
    EXPECT_EQ(snaps[3]->bucket_id, 1u);
    EXPECT_FALSE(snaps[3]->checksum.has_value());
    EXPECT_FALSE(snaps[4].has_value());
    EXPECT_FALSE(snaps[5].has_value());
    EXPECT_EQ(snaps[6], snaps[0]);
    ASSERT_TRUE(snaps[7].has_value());
    EXPECT_EQ(snaps[7]->bucket_id, 2u);
    EXPECT_FALSE(snaps[8].has_value());
    EXPECT_FALSE(snaps[9].has_value());
    EXPECT_EQ(snaps[10], snaps[2]);
    EXPECT_EQ(b1->LastHitSec(), 500u);
    EXPECT_EQ(b2->LastHitSec(), 500u);
    EXPECT_EQ(b9->LastHitSec(), 100u);
    EXPECT_EQ(b17->LastHitSec(), 500u);

    // Exercise both heap StagedRow (>128) and unordered_map dedup (>512).
    for (int i = 0; i < 140; ++i) {
        commit(b1, "bulk-" + std::to_string(i), static_cast<uint32_t>(64 + i),
               static_cast<uint64_t>(i));
    }
    for (size_t count : {size_t{129}, size_t{513}}) {
        std::vector<ObjectKey> large_keys;
        large_keys.reserve(count);
        for (size_t i = 0; i < count; ++i) {
            if (i % 5 == 0) {
                large_keys.push_back("absent-" + std::to_string(i % 19));
            } else {
                large_keys.push_back("bulk-" + std::to_string(i % 140));
            }
        }
        std::vector<std::optional<ObjectValueSnapshot>> large_snaps;
        ASSERT_EQ(index.ReadBatch(large_keys, 600, large_snaps, collect_snaps),
                  ErrorCode::OK);
        ASSERT_EQ(large_snaps.size(), count);
        for (size_t i = 0; i < count; ++i) {
            if (i % 5 == 0) {
                EXPECT_FALSE(large_snaps[i].has_value()) << i;
            } else {
                ASSERT_TRUE(large_snaps[i].has_value()) << i;
                EXPECT_EQ(large_snaps[i]->object_size,
                          static_cast<uint32_t>(64 + (i % 140)))
                    << i;
                EXPECT_EQ(large_snaps[i]->checksum,
                          std::optional<uint32_t>(static_cast<uint32_t>(i % 140)))
                    << i;
            }
        }
    }
}

TEST(ObjectIndexTest,
     ReadBatchRejectsStaleSnapshotAfterRetireReleaseAndRewrite) {
    BucketSlabPool pool(BucketSlabPool::Options{
        .slab_size = TestSlabSize(), .max_cached_slabs = 0});
    ASSERT_TRUE(pool.IsValid());
    LocalBucketTable table(pool, 4);
    ObjectIndex index(table, 8);

    auto b1 = table.RegisterActive(1, kBucketCap, 100);
    auto b2 = table.RegisterActive(2, kBucketCap, 100);
    ASSERT_TRUE(b1 && b2);

    const auto r1 =
        index.ReservePending("race-key", 1024, kAlign, 101, kPendingTtlMs, b1);
    ASSERT_EQ(r1.status, ReserveStatus::kOk);
    ASSERT_EQ(index.CompletePending(MakeEndItem("race-key", 1, r1.offset, 11U)),
              ErrorCode::OK);

    // Force bucket 1 retirement, Path A cleanup, immediate slab munmap, and
    // rewrite of the same key into bucket 2 right between staging and
    // admission. The in-flight batch must reject the stale snapshot cleanly.
    std::vector<std::optional<ObjectValueSnapshot>> out;
    auto consume = [](const ObjectValueSnapshot* hit,
                      std::optional<ObjectValueSnapshot>& slot) {
        slot = hit ? std::optional<ObjectValueSnapshot>(*hit) : std::nullopt;
        return ErrorCode::OK;
    };
    const ErrorCode rc = ObjectIndexTestPeer::ReadBatchWithHook(
        index, {"race-key", "race-key"}, 500, out, consume, [&] {
            RetireRequest req;
            req.allow_active = true;
            req.check_submission_protection = false;
            ASSERT_EQ(table.TryRetire(1, req), RetireResult::kRetired);
            const auto stats = index.CleanupRetiredBucket(*b1);
            ASSERT_TRUE(stats.valid_state);
            ASSERT_EQ(stats.removed, 1u);
            ASSERT_GT(b1->Arena().ReleaseAll(), 0u);
            ASSERT_TRUE(table.Remove(1));

            const auto r2 = index.ReservePending("race-key", 2048, kAlign, 200,
                                                 kPendingTtlMs, b2);
            ASSERT_EQ(r2.status, ReserveStatus::kOk);
            ASSERT_EQ(index.CompletePending(
                          MakeEndItem("race-key", 2, r2.offset, 22U)),
                      ErrorCode::OK);
        });
    ASSERT_EQ(rc, ErrorCode::OK);
    ASSERT_EQ(out.size(), 2u);
    EXPECT_FALSE(out[0].has_value());
    EXPECT_FALSE(out[1].has_value());
    EXPECT_EQ(b1->LastHitSec(), 100u);

    // Subsequent batch observes the newly committed value in bucket 2.
    out.clear();
    ASSERT_EQ(index.ReadBatch({"race-key"}, 600, out, consume), ErrorCode::OK);
    ASSERT_EQ(out.size(), 1u);
    ASSERT_TRUE(out[0].has_value());
    EXPECT_EQ(out[0]->bucket_id, 2u);
    EXPECT_EQ(out[0]->object_size, 2048u);
    EXPECT_EQ(out[0]->checksum, std::optional<uint32_t>{22});
    EXPECT_EQ(b2->LastHitSec(), 600u);
}

TEST(ObjectIndexTest,
     CleanupRetiredBucketGroupsByShardHandlesSparseFallbackAndSkewedLockCaps) {
    BucketSlabPool pool(BucketSlabPool::Options{
        .slab_size = TestSlabSize(), .max_cached_slabs = 2});
    LocalBucketTable table(pool, 8);

    auto retire_active = [&](uint32_t id) {
        RetireRequest req;
        req.allow_active = true;
        req.check_submission_protection = false;
        ASSERT_EQ(table.TryRetire(id, req), RetireResult::kRetired);
    };

    // 1. Grouped dense cleanup: 16 shards, 320 records (160 superseded in b2).
    // Lock acquisitions should be far fewer than scanned records.
    {
        ObjectIndex index(table, 16);
        auto b1 = table.RegisterActive(1, kBucketCap, 100);
        auto b2 = table.RegisterActive(2, kBucketCap, 100);
        ASSERT_TRUE(b1 && b2);
        for (int i = 0; i < 320; ++i) {
            const std::string key = "dense-" + std::to_string(i);
            const auto r = index.ReservePending(key, 512, kAlign, 101,
                                                kPendingTtlMs, b1);
            ASSERT_EQ(r.status, ReserveStatus::kOk) << i;
            ASSERT_EQ(index.CompletePending(MakeEndItem(key, 1, r.offset)),
                      ErrorCode::OK);
        }
        retire_active(1);
        for (int i = 0; i < 160; ++i) {
            const std::string key = "dense-" + std::to_string(i);
            const auto r = index.ReservePending(key, 1024, kAlign, 102,
                                                kPendingTtlMs, b2);
            ASSERT_EQ(r.status, ReserveStatus::kOk) << i;
            ASSERT_EQ(
                index.CompletePending(MakeEndItem(key, 2, r.offset, 77ULL)),
                ErrorCode::OK);
        }

        ObjectIndexTestPeer::CleanupCounters counters;
        const auto stats = ObjectIndexTestPeer::CleanupWithOptions(
            index, *b1, ObjectIndexTestPeer::CleanupOptions{}, &counters);
        EXPECT_TRUE(stats.valid_state);
        EXPECT_FALSE(counters.used_fallback);
        EXPECT_EQ(stats.scanned, 320u);
        EXPECT_EQ(stats.removed, 160u);
        EXPECT_EQ(stats.skipped_superseded, 160u);
        EXPECT_EQ(stats.scanned, stats.removed + stats.skipped_superseded);
        EXPECT_LE(counters.shard_lock_acquisitions, 16u);
        EXPECT_EQ(index.EntryCount(), 160u);
        for (int i = 0; i < 160; ++i) {
            const auto hit = index.Lookup("dense-" + std::to_string(i), 200);
            ASSERT_TRUE(hit.has_value()) << i;
            EXPECT_EQ(hit->bucket_id, 2u);
            EXPECT_EQ(hit->checksum, std::optional<uint32_t>{77});
        }
        for (int i = 160; i < 320; ++i) {
            EXPECT_FALSE(index.Exists("dense-" + std::to_string(i))) << i;
        }
        b1->Arena().ReleaseAll();
        ASSERT_TRUE(table.Remove(1));
        retire_active(2);
        ASSERT_TRUE(index.CleanupRetiredBucket(*b2).valid_state);
        b2->Arena().ReleaseAll();
        ASSERT_TRUE(table.Remove(2));
    }

    // 2. Sparse bucket: 4096 shards, only 6 records -> visits only touched
    // shards and reuses thread-local scratch cleanly across shard counts.
    {
        ObjectIndex index(table, 4096);
        auto b3 = table.RegisterActive(3, kBucketCap, 100);
        ASSERT_NE(b3, nullptr);
        for (int i = 0; i < 6; ++i) {
            const std::string key = "sparse-" + std::to_string(i);
            const auto r = index.ReservePending(key, 512, kAlign, 101,
                                                kPendingTtlMs, b3);
            ASSERT_EQ(r.status, ReserveStatus::kOk);
            ASSERT_EQ(index.CompletePending(MakeEndItem(key, 3, r.offset)),
                      ErrorCode::OK);
        }
        retire_active(3);

        ObjectIndexTestPeer::CleanupCounters counters;
        const auto stats = ObjectIndexTestPeer::CleanupWithOptions(
            index, *b3, ObjectIndexTestPeer::CleanupOptions{}, &counters);
        EXPECT_TRUE(stats.valid_state);
        EXPECT_FALSE(counters.used_fallback);
        EXPECT_EQ(stats.scanned, 6u);
        EXPECT_EQ(stats.removed, 6u);
        EXPECT_EQ(stats.skipped_superseded, 0u);
        EXPECT_LE(counters.shards_visited, 6u);
        EXPECT_EQ(counters.shard_lock_acquisitions, counters.shards_visited);
        EXPECT_EQ(index.EntryCount(), 0u);
        b3->Arena().ReleaseAll();
        ASSERT_TRUE(table.Remove(3));
    }

    // 3. Workspace budget exhaustion falls back to per-record cleanup without
    // losing accuracy or deleting superseded entries.
    {
        ObjectIndex index(table, 16);
        auto b4 = table.RegisterActive(4, kBucketCap, 100);
        auto b5 = table.RegisterActive(5, kBucketCap, 100);
        ASSERT_TRUE(b4 && b5);
        for (int i = 0; i < 20; ++i) {
            const std::string key = "fb-" + std::to_string(i);
            const auto r = index.ReservePending(key, 512, kAlign, 101,
                                                kPendingTtlMs, b4);
            ASSERT_EQ(r.status, ReserveStatus::kOk);
            ASSERT_EQ(index.CompletePending(MakeEndItem(key, 4, r.offset)),
                      ErrorCode::OK);
        }
        retire_active(4);
        for (int i = 0; i < 7; ++i) {
            const std::string key = "fb-" + std::to_string(i);
            const auto r = index.ReservePending(key, 1024, kAlign, 102,
                                                kPendingTtlMs, b5);
            ASSERT_EQ(r.status, ReserveStatus::kOk);
            ASSERT_EQ(index.CompletePending(MakeEndItem(key, 5, r.offset)),
                      ErrorCode::OK);
        }

        ObjectIndexTestPeer::CleanupOptions opts;
        opts.max_workspace_bytes = 1;  // Force fallback path.
        ObjectIndexTestPeer::CleanupCounters counters;
        const auto stats = ObjectIndexTestPeer::CleanupWithOptions(
            index, *b4, opts, &counters);
        EXPECT_TRUE(stats.valid_state);
        EXPECT_TRUE(counters.used_fallback);
        EXPECT_EQ(stats.scanned, 20u);
        EXPECT_EQ(stats.removed, 13u);
        EXPECT_EQ(stats.skipped_superseded, 7u);
        EXPECT_EQ(counters.shard_lock_acquisitions, 20u);
        EXPECT_EQ(index.EntryCount(), 7u);
        for (int i = 0; i < 7; ++i) {
            EXPECT_TRUE(index.Exists("fb-" + std::to_string(i)));
        }
        b4->Arena().ReleaseAll();
        ASSERT_TRUE(table.Remove(4));
        retire_active(5);
        ASSERT_TRUE(index.CleanupRetiredBucket(*b5).valid_state);
        b5->Arena().ReleaseAll();
        ASSERT_TRUE(table.Remove(5));
    }

    // 4. Extreme single-shard skew segments lock holds by max_ops_per_lock
    // while still checking exact record pointers in every segment.
    {
        ObjectIndex index(table, /*shard_count=*/1);
        auto b6 = table.RegisterActive(6, kBucketCap, 100);
        auto b7 = table.RegisterActive(7, kBucketCap, 100);
        ASSERT_TRUE(b6 && b7);
        constexpr int kSkewCount = 200;
        for (int i = 0; i < kSkewCount; ++i) {
            const std::string key = "skew-" + std::to_string(i);
            const auto r = index.ReservePending(key, 512, kAlign, 101,
                                                kPendingTtlMs, b6);
            ASSERT_EQ(r.status, ReserveStatus::kOk);
            ASSERT_EQ(index.CompletePending(MakeEndItem(key, 6, r.offset)),
                      ErrorCode::OK);
        }
        retire_active(6);
        for (int i = 0; i < kSkewCount; i += 2) {
            const std::string key = "skew-" + std::to_string(i);
            const auto r = index.ReservePending(key, 1024, kAlign, 102,
                                                kPendingTtlMs, b7);
            ASSERT_EQ(r.status, ReserveStatus::kOk);
            ASSERT_EQ(
                index.CompletePending(MakeEndItem(key, 7, r.offset, 88ULL)),
                ErrorCode::OK);
        }

        ObjectIndexTestPeer::CleanupOptions opts;
        opts.max_ops_per_lock = 64;
        ObjectIndexTestPeer::CleanupCounters counters;
        const auto stats = ObjectIndexTestPeer::CleanupWithOptions(
            index, *b6, opts, &counters);
        EXPECT_TRUE(stats.valid_state);
        EXPECT_FALSE(counters.used_fallback);
        EXPECT_EQ(stats.scanned, static_cast<uint64_t>(kSkewCount));
        EXPECT_EQ(stats.removed, static_cast<uint64_t>(kSkewCount / 2));
        EXPECT_EQ(stats.skipped_superseded,
                  static_cast<uint64_t>(kSkewCount / 2));
        EXPECT_EQ(counters.shards_visited, 1u);
        // ceil(200 / 64) == 4 segments.
        EXPECT_EQ(counters.shard_lock_acquisitions, 4u);
        EXPECT_EQ(index.EntryCount(), static_cast<uint64_t>(kSkewCount / 2));
        for (int i = 0; i < kSkewCount; ++i) {
            const std::string key = "skew-" + std::to_string(i);
            if (i % 2 == 0) {
                const auto hit = index.Lookup(key, 300);
                ASSERT_TRUE(hit.has_value()) << i;
                EXPECT_EQ(hit->bucket_id, 7u);
                EXPECT_EQ(hit->checksum, std::optional<uint32_t>{88});
            } else {
                EXPECT_FALSE(index.Exists(key)) << i;
            }
        }
        b6->Arena().ReleaseAll();
        ASSERT_TRUE(table.Remove(6));
        retire_active(7);
        ASSERT_TRUE(index.CleanupRetiredBucket(*b7).valid_state);
        b7->Arena().ReleaseAll();
        ASSERT_TRUE(table.Remove(7));
    }
}

}  // namespace
}  // namespace mooncake::moonindex
