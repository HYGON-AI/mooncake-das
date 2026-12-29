#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <limits>
#include <string>
#include <thread>
#include <vector>

#include "moonindex/bucket_arena.h"
#include "moonindex/bucket_entry_layout.h"
#include "moonindex/local_bucket_table.h"

namespace mooncake::moonindex {
namespace {

using namespace std::chrono_literals;

size_t TestSlabSize(size_t min_bytes = 128 * 1024) {
    const size_t page = BucketSlabPool::SystemPageSize();
    const size_t target = std::max(min_bytes, kMinBucketSlabSize);
    return ((target + page - 1) / page) * page;
}

TEST(BucketEntryLayoutTest, AlignmentAndBoundaryValidation) {
    for (uint64_t invalid : {0ULL, 1ULL, 512ULL, 2048ULL, 4097ULL, 6144ULL}) {
        EXPECT_FALSE(IsValidBucketAlignment(invalid)) << invalid;
        EXPECT_FALSE(CheckedAlignUp(0, invalid));
        EXPECT_FALSE(ComputeBucketEntryLayout(0, 4096, invalid));
    }
    for (uint64_t valid : {4096ULL, 8192ULL, 65536ULL, 1ULL << 20}) {
        EXPECT_TRUE(IsValidBucketAlignment(valid)) << valid;
    }

    EXPECT_EQ(CheckedAlignUp(0, 4096), 0ULL);
    EXPECT_EQ(CheckedAlignUp(1, 4096), 4096ULL);
    EXPECT_EQ(CheckedAlignUp(4096, 4096), 4096ULL);
    EXPECT_EQ(CheckedAlignUp(4097, 4096), 8192ULL);
    EXPECT_FALSE(
        CheckedAlignUp(std::numeric_limits<uint64_t>::max() - 10, 4096));
}

TEST(BucketEntryLayoutTest, ComputeRebuildAndFitsInBucket) {
    constexpr uint64_t kAlign = 4096;
    constexpr uint64_t kBucketCap = 4ULL << 30;

    EXPECT_FALSE(ComputeBucketEntryLayout(0, 0, kAlign));
    EXPECT_FALSE(ComputeBucketEntryLayout(0, kMaxObjectSize + 1, kAlign));

    const auto normal = ComputeBucketEntryLayout(1, 5000, kAlign);
    ASSERT_TRUE(normal);
    EXPECT_EQ(normal->offset, 4096ULL);
    EXPECT_EQ(normal->object_size, 5000ULL);
    EXPECT_EQ(normal->aligned_size, 8192ULL);
    EXPECT_EQ(normal->end(), 12288ULL);
    EXPECT_TRUE(FitsInBucket(*normal, kBucketCap));
    EXPECT_EQ(RebuildBucketEntryLayout(4096, 5000, kAlign), normal);
    EXPECT_FALSE(RebuildBucketEntryLayout(4097, 5000, kAlign));

    // Max single object: 4 GiB - 1 rounds up to 4 GiB and fits only at 0.
    const auto max_obj = ComputeBucketEntryLayout(0, kMaxObjectSize, kAlign);
    ASSERT_TRUE(max_obj);
    EXPECT_EQ(max_obj->offset, 0ULL);
    EXPECT_EQ(max_obj->object_size, kMaxObjectSize);
    EXPECT_EQ(max_obj->aligned_size, kBucketCap);
    EXPECT_TRUE(FitsInBucket(*max_obj, kBucketCap));

    const auto shifted_max =
        ComputeBucketEntryLayout(kAlign, kMaxObjectSize, kAlign);
    ASSERT_TRUE(shifted_max);
    EXPECT_FALSE(FitsInBucket(*shifted_max, kBucketCap));

    // Guard uint64 overflow in offset + aligned_size.
    const uint64_t near_max = std::numeric_limits<uint64_t>::max() - 8191;
    EXPECT_FALSE(ComputeBucketEntryLayout(near_max, 8192, kAlign));
    EXPECT_FALSE(
        FitsInBucket(BucketEntryLayout{kBucketCap - 4096, 4096, 8192},
                     kBucketCap));
}

TEST(BucketArenaTest, CompactHeaderLayoutAndZeroChecksum) {
    static_assert(sizeof(BucketRecordHeader) == 32);
    static_assert(alignof(BucketRecordHeader) == 8);
    static_assert(BucketRecordStride(0) == 32);
    static_assert(BucketRecordStride(1) == 40);
    static_assert(BucketRecordStride(64) == 96);
    static_assert(BucketRecordStride(kMaxObjectKeyLength) == 65568);

    BucketSlabPool pool(BucketSlabPool::Options{
        .slab_size = TestSlabSize(), .max_cached_slabs = 2});
    ASSERT_TRUE(pool.IsValid());

    BucketArena arena(pool);
    EXPECT_EQ(arena.SlabCount(), 0u);
    EXPECT_EQ(arena.SlabBytes(), 0u);
    EXPECT_EQ(pool.ActiveSlabBytes(), 0u);

    auto* r1 = arena.AppendPending(7, 4096, 1234, 1700000000ULL, 0x11223344u,
                                   "key-zero-crc");
    ASSERT_NE(r1, nullptr);
    EXPECT_EQ(reinterpret_cast<uintptr_t>(r1) % 8, 0u);
    EXPECT_TRUE(r1->IsPending());
    EXPECT_FALSE(r1->IsCommitted());
    EXPECT_EQ(r1->PutStartTimeSec(), 1700000000ULL);
    EXPECT_FALSE(r1->HasChecksum());
    EXPECT_FALSE(r1->Checksum().has_value());
    EXPECT_EQ(r1->KeyView(), "key-zero-crc");

    // CRC-32C == 0 must be valid and distinguishable from nullopt.
    r1->MarkCommitted(0u);
    EXPECT_TRUE(r1->IsCommitted());
    EXPECT_TRUE(r1->HasChecksum());
    ASSERT_TRUE(r1->Checksum().has_value());
    EXPECT_EQ(*r1->Checksum(), 0u);

    auto* r2 =
        arena.AppendPending(7, 8192, 4096, 1700000001ULL, 0x55667788u, "k2");
    ASSERT_NE(r2, nullptr);
    r2->MarkCommitted(std::nullopt);
    EXPECT_TRUE(r2->IsCommitted());
    EXPECT_FALSE(r2->HasChecksum());
    EXPECT_FALSE(r2->Checksum().has_value());

    auto* r3 =
        arena.AppendPending(7, 12288, 99, 1700000002ULL, 0x99aabbccu, "k3");
    ASSERT_NE(r3, nullptr);
    r3->MarkCommitted(0xfedcba98u);
    ASSERT_TRUE(r3->Checksum().has_value());
    EXPECT_EQ(*r3->Checksum(), 0xfedcba98u);
}

TEST(BucketArenaTest, InvalidInputsAndMaxKeyLength) {
    BucketSlabPool invalid_small(
        BucketSlabPool::Options{.slab_size = 4096, .max_cached_slabs = 0});
    EXPECT_FALSE(invalid_small.IsValid());
    EXPECT_EQ(invalid_small.Acquire(), nullptr);

    BucketSlabPool invalid_unaligned(BucketSlabPool::Options{
        .slab_size = TestSlabSize() + 8, .max_cached_slabs = 0});
    EXPECT_FALSE(invalid_unaligned.IsValid());

    BucketSlabPool pool(BucketSlabPool::Options{
        .slab_size = TestSlabSize(), .max_cached_slabs = 0});
    ASSERT_TRUE(pool.IsValid());
    BucketArena arena(pool);

    EXPECT_EQ(arena.AppendPending(0, 0, 100, 10, 1, "k"), nullptr);
    EXPECT_EQ(arena.AppendPending(uint32_t{INT32_MAX} + 1, 0, 100, 10, 1, "k"),
              nullptr);
    EXPECT_EQ(arena.AppendPending(1, 0, 0, 10, 1, "k"), nullptr);
    EXPECT_EQ(arena.AppendPending(1, 0, 100, 10, 1, ""), nullptr);
    EXPECT_EQ(arena.AppendPending(1, 0, 100, 10, 1,
                                  std::string(kMaxObjectKeyLength + 1, 'x')),
              nullptr);
    EXPECT_EQ(arena.SlabCount(), 0u);

    // Binary key with embedded NULs and max 65535-byte key both succeed.
    const std::string binary_key("a\0b\0c", 5);
    auto* bin_hdr = arena.AppendPending(1, 0, 64, 100, 42, binary_key);
    ASSERT_NE(bin_hdr, nullptr);
    EXPECT_EQ(bin_hdr->KeyView(), binary_key);

    const std::string max_key(kMaxObjectKeyLength, 'm');
    auto* max_hdr = arena.AppendPending(1, 4096, 128, 101, 43, max_key);
    ASSERT_NE(max_hdr, nullptr);
    EXPECT_EQ(max_hdr->key_len, kMaxObjectKeyLength);
    EXPECT_EQ(max_hdr->KeyView(), max_key);
    EXPECT_EQ(arena.RecordCount(), 2u);
}

TEST(BucketArenaTest, MultiSlabPointerStabilityBatchReleaseAndReuse) {
    const size_t slab_size = TestSlabSize(128 * 1024);
    BucketSlabPool pool(BucketSlabPool::Options{
        .slab_size = slab_size, .max_cached_slabs = 2});
    ASSERT_TRUE(pool.IsValid());

    BucketArena arena(pool);
    struct Expected {
        BucketRecordHeader* ptr;
        uint64_t offset;
        uint32_t size;
        uint32_t hash_tag;
        std::string key;
    };
    std::vector<Expected> expected;
    // 5000 records * ~96 B ~= 480 KiB -> spans >= 4 Slabs of 128 KiB.
    for (uint32_t i = 0; i < 5000; ++i) {
        std::string key = "ns/model/rank0/prefix-" + std::to_string(i) +
                          std::string(36, static_cast<char>('a' + (i % 26)));
        const uint64_t offset = uint64_t{i} * 4096;
        const uint32_t size = 100 + (i % 3000);
        const uint32_t hash_tag = i * 2654435761u;
        auto* hdr = arena.AppendPending(9, offset, size, 1000 + i, hash_tag,
                                        key);
        ASSERT_NE(hdr, nullptr);
        EXPECT_EQ(reinterpret_cast<uintptr_t>(hdr) % 8, 0u);
        expected.push_back(Expected{hdr, offset, size, hash_tag, key});
    }

    const size_t allocated_slabs = arena.SlabCount();
    ASSERT_GE(allocated_slabs, 4u);
    EXPECT_EQ(arena.RecordCount(), expected.size());
    EXPECT_EQ(pool.Stats().active_slabs, allocated_slabs);
    EXPECT_EQ(pool.Stats().cached_slabs, 0u);

    // Every previously returned pointer remains valid and matches ForEachRecord
    // in exact append order.
    size_t idx = 0;
    arena.ForEachRecord([&](const BucketRecordHeader* hdr) {
        ASSERT_LT(idx, expected.size());
        EXPECT_EQ(hdr, expected[idx].ptr);
        EXPECT_EQ(hdr->bucket_id, 9u);
        EXPECT_EQ(hdr->offset, expected[idx].offset);
        EXPECT_EQ(hdr->object_size, expected[idx].size);
        EXPECT_EQ(hdr->hash_tag, expected[idx].hash_tag);
        EXPECT_EQ(hdr->KeyView(), expected[idx].key);
        ++idx;
    });
    EXPECT_EQ(idx, expected.size());

    // Batch release returns <= max_cached_slabs to cache and unmaps the rest.
    const uint64_t released = arena.ReleaseAll();
    EXPECT_EQ(released, allocated_slabs * slab_size);
    EXPECT_EQ(arena.ReleaseAll(), 0u);
    EXPECT_EQ(arena.RecordCount(), 0u);
    EXPECT_EQ(arena.SlabCount(), 0u);
    EXPECT_EQ(arena.SlabBytes(), 0u);

    auto stats = pool.Stats();
    EXPECT_EQ(stats.active_slabs, 0u);
    EXPECT_EQ(stats.cached_slabs, 2u);
    EXPECT_EQ(stats.os_allocated_slabs_total, allocated_slabs);
    EXPECT_EQ(stats.os_unmapped_slabs_total, allocated_slabs - 2u);
    EXPECT_EQ(stats.reclaimed_bytes_total, allocated_slabs * slab_size);

    // Next 2 Slab acquisitions reuse cached Slabs with zero new OS mmap calls.
    BucketArena arena2(pool);
    const std::string big_key(40000, 'k');
    ASSERT_NE(arena2.AppendPending(10, 0, 1024, 1, 1, big_key), nullptr);
    ASSERT_NE(arena2.AppendPending(10, 4096, 1024, 1, 2, big_key), nullptr);
    ASSERT_NE(arena2.AppendPending(10, 8192, 1024, 1, 3, big_key), nullptr);
    ASSERT_NE(arena2.AppendPending(10, 12288, 1024, 1, 4, big_key), nullptr);
    ASSERT_EQ(arena2.SlabCount(), 2u);
    stats = pool.Stats();
    EXPECT_EQ(stats.os_allocated_slabs_total, allocated_slabs);
    EXPECT_EQ(stats.cached_slabs, 0u);
    EXPECT_EQ(stats.active_slabs, 2u);

    arena2.ReleaseAll();
    EXPECT_EQ(pool.TrimCache(0), 2u);
    stats = pool.Stats();
    EXPECT_EQ(stats.active_slabs, 0u);
    EXPECT_EQ(stats.cached_slabs, 0u);
    EXPECT_EQ(stats.total_bytes, 0u);
    EXPECT_EQ(stats.os_allocated_slabs_total, stats.os_unmapped_slabs_total);
}

TEST(BucketArenaTest, DefaultTwoMiBSlabMultiRoundChurnZeroLeak) {
    BucketSlabPool pool(BucketSlabPool::Options{
        .slab_size = kDefaultBucketSlabSize, .max_cached_slabs = 0});
    ASSERT_TRUE(pool.IsValid());

    const std::string key(64, 'a');
    for (uint32_t round = 0; round < 10; ++round) {
        BucketArena arena(pool);
        for (uint32_t i = 0; i < 100; ++i) {
            ASSERT_NE(arena.AppendPending(round + 1, uint64_t{i} * 4096, 4096,
                                          1000, i, key),
                      nullptr);
        }
        EXPECT_EQ(arena.SlabCount(), 1u);
        EXPECT_EQ(pool.ActiveSlabBytes(), kDefaultBucketSlabSize);
        arena.ReleaseAll();
        EXPECT_EQ(pool.ActiveSlabBytes(), 0u);
        EXPECT_EQ(pool.TotalSlabBytes(), 0u);
    }
    const auto stats = pool.Stats();
    EXPECT_EQ(stats.os_allocated_slabs_total, 10u);
    EXPECT_EQ(stats.os_unmapped_slabs_total, 10u);
    EXPECT_EQ(stats.reclaimed_bytes_total, 10ULL * kDefaultBucketSlabSize);
}

TEST(LocalBucketTableTest, StateMachineAdmissionAndGuards) {
    BucketSlabPool pool(BucketSlabPool::Options{
        .slab_size = TestSlabSize(), .max_cached_slabs = 2});
    LocalBucketTable table(pool, 10);  // Normalizes to power-of-2 (16).
    EXPECT_EQ(table.ShardCount(), 16u);
    EXPECT_EQ(table.Size(), 0u);

    constexpr uint64_t kCap = 4ULL << 30;
    EXPECT_EQ(table.RegisterPrecreated(0, kCap), nullptr);
    EXPECT_EQ(table.RegisterPrecreated(uint32_t{INT32_MAX} + 1, kCap), nullptr);
    EXPECT_EQ(table.RegisterPrecreated(1, 0), nullptr);

    auto b1 = table.RegisterPrecreated(1, kCap);
    ASSERT_NE(b1, nullptr);
    EXPECT_EQ(table.Size(), 1u);
    EXPECT_EQ(table.RegisterPrecreated(1, kCap), nullptr);
    EXPECT_EQ(table.RegisterActive(1, kCap, 100), nullptr);

    // PRECREATED denies all admissions and non-activate transitions.
    EXPECT_EQ(b1->State(), LocalBucketState::PRECREATED);
    EXPECT_FALSE(table.AcquireAdmission(1, BucketAdmissionMode::kActiveOnly));
    EXPECT_FALSE(
        table.AcquireAdmission(1, BucketAdmissionMode::kActiveOrSealed));
    const auto t0 = LocalBucket::Clock::now();
    EXPECT_FALSE(table.Seal(1, 100, t0, false));
    EXPECT_FALSE(table.MarkCleaning(1));
    EXPECT_EQ(table.TryRetire(1, RetireRequest{.allow_active = true,
                                               .check_submission_protection =
                                                   false}),
              RetireResult::kNotEligible);

    // PRECREATED -> ACTIVE.
    ASSERT_TRUE(table.Activate(1, 500));
    EXPECT_FALSE(table.Activate(1, 501));
    EXPECT_EQ(b1->State(), LocalBucketState::ACTIVE);
    EXPECT_EQ(b1->LastHitSec(), 500u);
    EXPECT_FALSE(table.Remove(1));

    {
        auto g_active =
            table.AcquireAdmission(1, BucketAdmissionMode::kActiveOnly);
        ASSERT_TRUE(g_active);
        EXPECT_EQ(g_active.ObservedState(), LocalBucketState::ACTIVE);
        auto g_read =
            table.AcquireAdmission(1, BucketAdmissionMode::kActiveOrSealed);
        ASSERT_TRUE(g_read);
        EXPECT_EQ(b1->InFlightCount(), 2u);
    }
    EXPECT_EQ(b1->InFlightCount(), 0u);

    // Tail monotonicity and valid_bytes / TouchHit monotonicity.
    EXPECT_TRUE(b1->AdvanceAppendTail(4096));
    EXPECT_TRUE(b1->AdvanceAppendTail(4096));
    EXPECT_FALSE(b1->AdvanceAppendTail(4095));
    EXPECT_FALSE(b1->AdvanceAppendTail(kCap + 1));
    EXPECT_EQ(b1->AppendTail(), 4096u);
    b1->AddValidBytes(3000);
    EXPECT_EQ(b1->ValidBytes(), 3000u);
    EXPECT_EQ(b1->TouchHit(450), 500u);
    EXPECT_EQ(b1->TouchHit(520), 520u);
    EXPECT_EQ(b1->LastHitSec(), 520u);

    // Normal retire rejects ACTIVE; missing-bucket path tested separately.
    EXPECT_EQ(table.TryRetire(1, RetireRequest{}), RetireResult::kNotEligible);

    // ACTIVE -> SEALED.
    const auto t_seal = t0 + 10s;
    ASSERT_TRUE(table.Seal(1, 530, t_seal, true));
    EXPECT_FALSE(table.Seal(1, 531, t_seal, false));
    EXPECT_EQ(b1->State(), LocalBucketState::SEALED);
    EXPECT_FALSE(table.AcquireAdmission(1, BucketAdmissionMode::kActiveOnly));
    {
        auto g_read =
            table.AcquireAdmission(1, BucketAdmissionMode::kActiveOrSealed);
        ASSERT_TRUE(g_read);
        EXPECT_EQ(g_read.ObservedState(), LocalBucketState::SEALED);
    }
    EXPECT_FALSE(table.Remove(1));

    // Submission protection (33 s) and heat recheck on SEALED.
    EXPECT_EQ(
        table.TryRetire(1, RetireRequest{.now_mono = t_seal + 32999ms,
                                         .max_last_hit_sec = 520}),
        RetireResult::kNotEligible);
    EXPECT_EQ(
        table.TryRetire(1, RetireRequest{.now_mono = t_seal + 33000ms,
                                         .max_last_hit_sec = 519}),
        RetireResult::kHeatedUp);
    EXPECT_EQ(b1->State(), LocalBucketState::SEALED);

    // Eligible retirement succeeds and becomes irreversible.
    LocalBucket::Clock::time_point retired_at{};
    EXPECT_EQ(
        table.TryRetire(1,
                        RetireRequest{.now_mono = t_seal + 33000ms,
                                      .max_last_hit_sec = 520},
                        &retired_at),
        RetireResult::kRetired);
    EXPECT_NE(retired_at, LocalBucket::Clock::time_point{});
    EXPECT_EQ(b1->State(), LocalBucketState::RETIRING);
    EXPECT_FALSE(table.AcquireAdmission(1, BucketAdmissionMode::kActiveOnly));
    EXPECT_FALSE(
        table.AcquireAdmission(1, BucketAdmissionMode::kActiveOrSealed));
    EXPECT_EQ(table.TryRetire(1, RetireRequest{}),
              RetireResult::kAlreadyRetiring);

    // RETIRING -> CLEANING and dual-path completion tracking.
    EXPECT_FALSE(b1->MarkArenaCleaned());
    ASSERT_TRUE(table.MarkCleaning(1));
    EXPECT_FALSE(table.MarkCleaning(1));
    EXPECT_EQ(b1->State(), LocalBucketState::CLEANING);
    EXPECT_TRUE(b1->MarkDiskUnlinked());

    const auto snap = b1->Snapshot();
    EXPECT_EQ(snap.bucket_id, 1u);
    EXPECT_EQ(snap.state, LocalBucketState::CLEANING);
    EXPECT_EQ(snap.activated_at_s, 500u);
    EXPECT_EQ(snap.sealed_at_s, 530u);
    EXPECT_TRUE(snap.low_utilization);
    EXPECT_TRUE(snap.arena_cleaned);
    EXPECT_TRUE(snap.disk_unlinked);

    EXPECT_TRUE(table.Remove(1));
    EXPECT_EQ(table.Size(), 0u);
    EXPECT_EQ(table.TryRetire(1, RetireRequest{}), RetireResult::kNotFound);

    // Unused PRECREATED bucket can be removed during shutdown cleanup.
    ASSERT_NE(table.RegisterPrecreated(2, kCap), nullptr);
    EXPECT_TRUE(table.Remove(2));
    EXPECT_EQ(table.Size(), 0u);
}

TEST(LocalBucketTableTest, MissingBucketRetiresActiveAndDrainsInFlight) {
    BucketSlabPool pool(BucketSlabPool::Options{
        .slab_size = TestSlabSize(), .max_cached_slabs = 0});
    LocalBucketTable table(pool);

    auto bucket = table.RegisterActive(42, 4ULL << 30, 1000);
    ASSERT_NE(bucket, nullptr);

    auto guard =
        BucketAdmissionGuard::Acquire(bucket, BucketAdmissionMode::kActiveOnly);
    ASSERT_TRUE(guard);
    EXPECT_EQ(bucket->InFlightCount(), 1u);

    std::atomic<bool> retire_started{false};
    std::atomic<bool> retire_finished{false};
    RetireResult result = RetireResult::kNotFound;
    LocalBucket::Clock::time_point retired_at{};

    std::thread retire_thread([&] {
        retire_started.store(true, std::memory_order_release);
        result = table.TryRetire(42,
                                 RetireRequest{.allow_active = true,
                                               .check_submission_protection =
                                                   false},
                                 &retired_at);
        retire_finished.store(true, std::memory_order_release);
    });

    while (!retire_started.load(std::memory_order_acquire) ||
           bucket->State() != LocalBucketState::RETIRING) {
        std::this_thread::yield();
    }
    // New admissions fail immediately while TryRetire waits for drain.
    EXPECT_FALSE(table.AcquireAdmission(42, BucketAdmissionMode::kActiveOnly));
    EXPECT_FALSE(
        table.AcquireAdmission(42, BucketAdmissionMode::kActiveOrSealed));
    EXPECT_FALSE(table.Remove(42));
    std::this_thread::sleep_for(5ms);
    EXPECT_FALSE(retire_finished.load(std::memory_order_acquire));

    const auto before_release = LocalBucket::Clock::now();
    guard.Release();
    retire_thread.join();

    EXPECT_TRUE(retire_finished.load(std::memory_order_acquire));
    EXPECT_EQ(result, RetireResult::kRetired);
    EXPECT_EQ(bucket->InFlightCount(), 0u);
    EXPECT_GE(retired_at, before_release);
    EXPECT_TRUE(table.Remove(42));
}

TEST(LocalBucketTableTest, ConcurrentAdmissionSnapshotsAndRetirementStress) {
    BucketSlabPool pool(BucketSlabPool::Options{
        .slab_size = TestSlabSize(), .max_cached_slabs = 4});
    LocalBucketTable table(pool, 16);

    constexpr uint32_t kNumBuckets = 32;
    constexpr uint64_t kCap = 4ULL << 30;
    const auto base_mono = LocalBucket::Clock::now();

    for (uint32_t id = 1; id <= kNumBuckets; ++id) {
        auto b = table.RegisterActive(id, kCap, 1000);
        ASSERT_NE(b, nullptr);
        for (uint32_t k = 0; k < 64; ++k) {
            const std::string key =
                "b" + std::to_string(id) + "-k" + std::to_string(k);
            auto* hdr =
                b->Arena().AppendPending(id, uint64_t{k} * 4096, 2048, 1000, k,
                                         key);
            ASSERT_NE(hdr, nullptr);
            hdr->MarkCommitted(k);
        }
        ASSERT_TRUE(b->AdvanceAppendTail(64ULL * 4096));
    }

    std::atomic<bool> stop{false};
    std::atomic<uint64_t> admitted_ops{0};
    std::atomic<uint64_t> snapshot_ops{0};
    std::vector<std::thread> workers;

    for (int t = 0; t < 6; ++t) {
        workers.emplace_back([&, t] {
            uint64_t ts = 1001;
            while (!stop.load(std::memory_order_relaxed)) {
                for (uint32_t id = 1; id <= kNumBuckets; ++id) {
                    auto guard = table.AcquireAdmission(
                        id, BucketAdmissionMode::kActiveOrSealed);
                    if (!guard) {
                        continue;
                    }
                    guard->TouchHit(ts + static_cast<uint64_t>(t));
                    guard->AddValidBytes(64);
                    admitted_ops.fetch_add(1, std::memory_order_relaxed);
                }
                ++ts;
            }
        });
    }

    workers.emplace_back([&] {
        while (!stop.load(std::memory_order_relaxed)) {
            auto snaps = table.SnapshotAll();
            EXPECT_LE(snaps.size(), kNumBuckets);
            snapshot_ops.fetch_add(1, std::memory_order_relaxed);
            std::this_thread::yield();
        }
    });

    for (uint32_t id = 1; id <= kNumBuckets; ++id) {
        auto b = table.Find(id);
        ASSERT_NE(b, nullptr);
        ASSERT_TRUE(table.Seal(id, 2000 + id, base_mono, (id % 5) == 0));
        const auto retire_res = table.TryRetire(
            id, RetireRequest{.now_mono = base_mono + 34s});
        ASSERT_EQ(retire_res, RetireResult::kRetired);

        // Drain guarantees exclusive Path A arena iteration & Slab release.
        uint64_t seen = 0;
        b->Arena().ForEachRecord(
            [&](const BucketRecordHeader* hdr) {
                EXPECT_EQ(hdr->bucket_id, id);
                ++seen;
            });
        EXPECT_EQ(seen, 64u);
        EXPECT_GT(b->Arena().ReleaseAll(), 0u);
        EXPECT_FALSE(b->MarkArenaCleaned());
        EXPECT_TRUE(b->MarkDiskUnlinked());
        EXPECT_TRUE(table.Remove(id));
    }

    stop.store(true, std::memory_order_relaxed);
    for (auto& w : workers) {
        w.join();
    }

    EXPECT_GT(admitted_ops.load(), 0u);
    EXPECT_GT(snapshot_ops.load(), 0u);
    EXPECT_EQ(table.Size(), 0u);
    EXPECT_EQ(pool.ActiveSlabBytes(), 0u);
    pool.TrimCache(0);
    EXPECT_EQ(pool.TotalSlabBytes(), 0u);
}

TEST(LocalBucketTableTest, TryRetireHeatRecheckBlocksInFlightAndHeatedRace) {
    BucketSlabPool pool(BucketSlabPool::Options{
        .slab_size = TestSlabSize(), .max_cached_slabs = 2});
    LocalBucketTable table(pool, 8);

    const auto t0 = LocalBucket::Clock::now();
    auto bucket = table.RegisterActive(1, 4ULL << 30, 100);
    ASSERT_NE(bucket, nullptr);
    ASSERT_TRUE(table.Seal(1, 101, t0, /*low_utilization=*/false));

    RetireRequest req;
    req.now_mono = t0 + 33s;
    req.max_last_hit_sec = 100;

    // While a reader holds admission, heat-checked TryRetire must not close
    // the gate or retire the bucket.
    auto guard =
        table.AcquireAdmission(1, BucketAdmissionMode::kActiveOrSealed);
    ASSERT_TRUE(guard);
    EXPECT_EQ(bucket->TryRetire(req), RetireResult::kNotEligible);
    EXPECT_EQ(bucket->State(), LocalBucketState::SEALED);

    // Reader updates heat and releases; subsequent TryRetire must see heat-up.
    guard->TouchHit(135);
    guard.Release();
    EXPECT_EQ(bucket->TryRetire(req), RetireResult::kHeatedUp);
    EXPECT_EQ(bucket->State(), LocalBucketState::SEALED);

    // Updating the threshold to allow 135 retires cleanly.
    req.max_last_hit_sec = 135;
    EXPECT_EQ(bucket->TryRetire(req), RetireResult::kRetired);
    EXPECT_EQ(bucket->State(), LocalBucketState::RETIRING);
    EXPECT_TRUE(table.Remove(1));
}

TEST(LocalBucketTableTest,
     ConcurrentHeatTouchAndTryRetireNeverEvictsHotBucket) {
    BucketSlabPool pool(BucketSlabPool::Options{
        .slab_size = TestSlabSize(), .max_cached_slabs = 2});
    LocalBucketTable table(pool, 16);

    constexpr uint32_t kBuckets = 16;
    const auto t0 = LocalBucket::Clock::now();
    for (uint32_t id = 1; id <= kBuckets; ++id) {
        auto b = table.RegisterActive(id, 4ULL << 30, 100);
        ASSERT_NE(b, nullptr);
        ASSERT_TRUE(table.Seal(id, 101, t0, /*low_utilization=*/false));
    }

    std::atomic<bool> stop{false};
    std::atomic<bool> violated{false};
    std::vector<std::thread> readers;
    for (int t = 0; t < 4; ++t) {
        readers.emplace_back([&, t] {
            uint64_t iter = 0;
            while (!stop.load(std::memory_order_relaxed)) {
                const uint32_t id =
                    static_cast<uint32_t>((iter++ + t) % kBuckets) + 1;
                auto b = table.Find(id);
                if (!b) {
                    continue;
                }
                const LocalBucketState st = b->State();
                if (st != LocalBucketState::ACTIVE &&
                    st != LocalBucketState::SEALED &&
                    st != LocalBucketState::RETIRING &&
                    st != LocalBucketState::CLEANING) {
                    violated.store(true, std::memory_order_relaxed);
                }
                auto guard = BucketAdmissionGuard::Acquire(
                    b, BucketAdmissionMode::kActiveOrSealed);
                if (guard) {
                    guard->TouchHit(200);
                }
            }
        });
    }

    RetireRequest req;
    req.now_mono = t0 + 34s;
    req.max_last_hit_sec = 100;
    for (int round = 0; round < 64; ++round) {
        for (uint32_t id = 1; id <= kBuckets; ++id) {
            auto b = table.Find(id);
            if (!b) {
                continue;
            }
            const RetireResult rr = b->TryRetire(req);
            if (rr == RetireResult::kRetired) {
                // Any bucket retired under max_last_hit_sec=100 must never have
                // been heated to 200 before or after retirement.
                if (b->LastHitSec() > 100u) {
                    violated.store(true, std::memory_order_relaxed);
                }
            }
        }
    }

    stop.store(true, std::memory_order_release);
    for (auto& r : readers) {
        r.join();
    }

    EXPECT_FALSE(violated.load());
    for (uint32_t id = 1; id <= kBuckets; ++id) {
        auto b = table.Find(id);
        ASSERT_NE(b, nullptr);
        if (b->State() == LocalBucketState::RETIRING) {
            EXPECT_LE(b->LastHitSec(), 100u);
        }
    }
}

}  // namespace
}  // namespace mooncake::moonindex
