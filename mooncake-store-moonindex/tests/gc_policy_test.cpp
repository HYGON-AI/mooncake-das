#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <string>
#include <tuple>
#include <vector>

#include "moonindex/gc_policy.h"

namespace mooncake::moonindex {
namespace {

using namespace std::chrono_literals;

constexpr BucketMetaSnapshot::Clock::time_point kFrozenAt{100s};

constexpr ServerEpoch Epoch(uint8_t owner) {
    ServerEpoch epoch{};
    epoch[6] = 0x40;
    epoch[8] = 0x80;
    epoch.back() = owner;
    return epoch;
}

constexpr HeatReportContext kLeader{9, Epoch(2)};

BucketMetaSnapshot Sealed(uint32_t id, uint64_t hit, uint64_t sealed = 70) {
    return {.bucket_id = id,
            .state = LocalBucketState::SEALED,
            .sealed_at_s = sealed,
            .sealed_at_mono = kFrozenAt - 33s,
            .last_hit_sec = hit};
}

class HeatSummaryTest : public testing::Test {
   protected:
    void SetUp() override {
        options.leader_term = kLeader.leader_term;
        options.target_epoch = kLeader.target_epoch;
        options.server_id = "owner";
        options.server_epoch = Epoch(1);
        options.report_seq = 41;
        options.report_time_s = 120;
        options.frozen_at_mono = kFrozenAt;
    }

    ErrorCode Build(const std::vector<BucketMetaSnapshot>& buckets) {
        return BuildHeatSummary(buckets, options, report, snapshot);
    }

    HeatSummaryOptions options;
    HeatSummary report;
    LocalHeatSnapshot snapshot;
};

TEST_F(HeatSummaryTest, CountsStatesBeforeFilteringSealedBuckets) {
    using State = LocalBucketState;
    auto young = Sealed(2, 1);
    young.sealed_at_mono = kFrozenAt - 32s;
    young.low_utilization = true;
    auto low = Sealed(4, 90);
    low.low_utilization = true;
    options.cooling_bucket_ids.insert(3);
    options.unregistered_precreated_count = 2;
    const std::vector<BucketMetaSnapshot> buckets{
        {1, State::ACTIVE},     young,
        Sealed(3, 5),           low,
        Sealed(5, 120),         {6, State::PRECREATED},
        {7, State::PRECREATED}, {8, State::RETIRING},
        {9, State::RETIRING},   {10, State::CLEANING},
        {11, State::CLEANING},  {12, State::CLEANING}};
    ASSERT_EQ(Build(buckets), ErrorCode::OK);
    EXPECT_EQ(report.leader_term, options.leader_term);
    EXPECT_EQ(report.target_epoch, options.target_epoch);
    EXPECT_EQ(report.server_id, options.server_id);
    EXPECT_EQ(report.server_epoch, options.server_epoch);
    EXPECT_EQ(report.report_seq, options.report_seq);
    EXPECT_EQ(report.report_time_s, options.report_time_s);
    EXPECT_EQ(report.group_size, 16u);
    EXPECT_EQ(report.active_count, 1u);
    EXPECT_EQ(report.sealed_count, 4u);
    EXPECT_EQ(report.precreated_count, 4u);
    EXPECT_EQ(report.retiring_count, 2u);
    EXPECT_EQ(report.cleaning_count, 3u);
    // Low-utilization buckets are handled locally by each server, not reported
    // separately to the global GC Leader.
    EXPECT_EQ(report.eligible_count, 2u);
    EXPECT_EQ(report.heat_samples, std::vector<uint32_t>{30});
    EXPECT_EQ(snapshot.leader_term, report.leader_term);
    EXPECT_EQ(snapshot.server_epoch, report.server_epoch);
    EXPECT_EQ(snapshot.report_seq, report.report_seq);
    EXPECT_EQ(snapshot.frozen_at_mono, kFrozenAt);
    ASSERT_EQ(snapshot.ordinary.size(), 2u);
    EXPECT_EQ(snapshot.ordinary[0].bucket_id, 4u);
    EXPECT_EQ(snapshot.ordinary[0].last_hit_sec, 90u);
    EXPECT_EQ(snapshot.ordinary[0].local_rank, 1u);
    EXPECT_EQ(snapshot.ordinary[1].bucket_id, 5u);
    EXPECT_EQ(snapshot.ordinary[1].local_rank, 2u);
}

TEST_F(HeatSummaryTest, UsesMonotonicProtectionAndReplacesWithEmptySamples) {
    auto bucket = Sealed(1, 100);
    options.submission_protection_ms = 33001;
    bucket.sealed_at_mono -= 1ms;
    ASSERT_EQ(Build({bucket}), ErrorCode::OK);
    EXPECT_EQ(report.eligible_count, 1u);
    bucket.sealed_at_mono += 1ms;
    ++options.report_seq;
    ASSERT_EQ(Build({bucket}), ErrorCode::OK);
    EXPECT_EQ(report.sealed_count, 1u);
    EXPECT_EQ(report.eligible_count, 0u);
    EXPECT_TRUE(report.heat_samples.empty());
    EXPECT_TRUE(snapshot.ordinary.empty());
    EXPECT_EQ(snapshot.report_seq, 42u);
}

TEST_F(HeatSummaryTest, FreezesHeatAndBreaksTiesBySealTimeThenId) {
    std::vector<BucketMetaSnapshot> buckets{Sealed(1, 100, 71), Sealed(4, 100),
                                            Sealed(3, 100), Sealed(2, 90)};
    LocalHeatSnapshot first;
    const auto status = BuildHeatSummary(buckets, options, report, first);
    ASSERT_EQ(status, ErrorCode::OK);
    buckets.back().last_hit_sec = 120;
    ++options.report_seq;
    ASSERT_EQ(Build(buckets), ErrorCode::OK);
    buckets.clear();
    ASSERT_EQ(snapshot.ordinary.size(), 4u);
    EXPECT_EQ(snapshot.ordinary.back().bucket_id, 2u);
    EXPECT_EQ(snapshot.ordinary.back().last_hit_sec, 120u);
    EXPECT_EQ(first.report_seq, 41u);
    ASSERT_EQ(first.ordinary.size(), 4u);
    EXPECT_EQ(first.ordinary.front().last_hit_sec, 90u);
    const std::vector<uint32_t> ids{2, 3, 4, 1};
    for (uint32_t i = 0; i < ids.size(); ++i) {
        EXPECT_EQ(first.ordinary[i].bucket_id, ids[i]);
        EXPECT_EQ(first.ordinary[i].local_rank, i + 1);
    }
}

TEST_F(HeatSummaryTest, LowerMedianRanksWeightsAndOffsets) {
    static_assert(sizeof(decltype(report.heat_samples)::value_type) == 4);
    struct Example {
        uint32_t n;
        std::vector<uint32_t> ranks;
        std::vector<uint32_t> weights;
    };
    const Example examples[] = {
        {0, {}, {}},
        {1, {1}, {1}},
        {15, {8}, {15}},
        {16, {8}, {16}},
        {17, {8, 17}, {16, 1}},
        // Two full groups followed by an even-width tail.
        {36, {8, 24, 34}, {16, 16, 4}},
    };
    for (const auto& [n, ranks, weights] : examples) {
        SCOPED_TRACE(n);
        std::vector<BucketMetaSnapshot> buckets;
        for (auto id = n; id > 0; --id) buckets.push_back(Sealed(id, id));
        ASSERT_EQ(Build(buckets), ErrorCode::OK);
        EXPECT_EQ(report.eligible_count, n);
        EXPECT_EQ(HeatGroupCount(n, 16), ranks.size());
        ASSERT_EQ(report.heat_samples.size(), ranks.size());
        uint64_t total = 0;
        for (uint32_t j = 0; j < ranks.size(); ++j) {
            const auto group = HeatGroupAt(n, 16, j);
            EXPECT_EQ(group.local_rank, ranks[j]);
            EXPECT_EQ(group.weight, weights[j]);
            EXPECT_EQ(report.report_time_s - report.heat_samples[j], ranks[j]);
            total += group.weight;
        }
        EXPECT_EQ(total, n);
    }
}

TEST(HeatGroupTest, WidensBeforeComputingGroupBounds) {
    EXPECT_EQ(HeatGroupCount(UINT32_MAX, UINT32_MAX), 1u);
    EXPECT_EQ(HeatGroupAt(UINT32_MAX, UINT32_MAX, 0).local_rank, 1u << 31);
    EXPECT_EQ(HeatGroupCount(UINT32_MAX, UINT32_MAX - 1), 2u);
    const auto tail = HeatGroupAt(UINT32_MAX, UINT32_MAX - 1, 1);
    EXPECT_EQ(tail.local_rank, UINT32_MAX);
    EXPECT_EQ(tail.weight, 1u);
    EXPECT_EQ(HeatGroupAt(UINT32_MAX, UINT32_MAX - 1, 2).weight, 0u);
    EXPECT_EQ(HeatGroupCount(10, 0), 0u);
    EXPECT_EQ(HeatGroupAt(10, 0, 0).weight, 0u);
}

TEST_F(HeatSummaryTest, ChecksOffsetsBeforePublishingEitherOutput) {
    options.group_size = 1;
    options.report_time_s = uint64_t{UINT32_MAX} + 100;
    ASSERT_EQ(Build({Sealed(1, 100)}), ErrorCode::OK);
    EXPECT_EQ(report.heat_samples, std::vector<uint32_t>{UINT32_MAX});
    ++options.report_seq;
    const auto future = Sealed(3, options.report_time_s + 1);
    EXPECT_EQ(Build({Sealed(2, 111), future}), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(Build({Sealed(4, 99)}), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(report.report_seq, 41u);
    EXPECT_EQ(report.heat_samples, std::vector<uint32_t>{UINT32_MAX});
    EXPECT_EQ(snapshot.report_seq, 41u);
    ASSERT_EQ(snapshot.ordinary.size(), 1u);
    EXPECT_EQ(snapshot.ordinary[0].bucket_id, 1u);
}

TEST_F(HeatSummaryTest, RejectsInvalidInputAndDoubleCounting) {
    EXPECT_EQ(Build({Sealed(1, 100), Sealed(2, 121)}),
              ErrorCode::INVALID_PARAMS);
    options.server_epoch = {};
    EXPECT_EQ(Build({}), ErrorCode::INVALID_PARAMS);
    options.server_epoch = Epoch(1);
    options.report_seq = 0;
    EXPECT_EQ(Build({}), ErrorCode::INVALID_PARAMS);
    options.report_seq = 42;
    EXPECT_EQ(Build({Sealed(0, 1)}), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(Build({Sealed(1, 1), Sealed(1, 2)}), ErrorCode::INVALID_PARAMS);
    options.unregistered_precreated_count = UINT32_MAX;
    EXPECT_EQ(Build({{1, LocalBucketState::PRECREATED}}),
              ErrorCode::INVALID_PARAMS);
    options.unregistered_precreated_count = 0;
    options.group_size = 0;
    EXPECT_EQ(Build({}), ErrorCode::INVALID_PARAMS);
    options.group_size = 16;
    options.submission_protection_ms = 32999;
    EXPECT_EQ(Build({}), ErrorCode::INVALID_PARAMS);
}

HeatSummary OwnerReport(uint8_t owner, uint32_t n,
                        uint32_t group_size = kDefaultHeatGroupSize) {
    HeatSummary report{.leader_term = kLeader.leader_term,
                       .target_epoch = kLeader.target_epoch,
                       .server_id = "owner-" + std::to_string(owner),
                       .server_epoch = Epoch(owner),
                       .report_seq = 41,
                       .report_time_s = 120,
                       .group_size = group_size,
                       .sealed_count = n,
                       .eligible_count = n};
    report.heat_samples.assign(HeatGroupCount(n, group_size), 20);
    return report;
}

TEST(EvictionPolicyTest, BudgetVectorsAndZeroTarget) {
    using enum OrdinaryMode;
    struct Example {
        uint64_t total;
        uint64_t high;
        uint32_t low;
        uint32_t ordinary;
        uint64_t deficit;
        uint64_t target;
        uint64_t shortfall;
        OrdinaryMode mode;
        bool send;
    };
    const Example examples[] = {
        {1080, 1000, 30, 500, 80, 80, 0, CUTOFF, true},
        {1050, 1000, 30, 500, 50, 50, 0, CUTOFF, true},
        {1000, 1000, 30, 500, 0, 0, 0, NONE, false},
        {900, 1000, 30, 500, 0, 0, 0, NONE, false},
        {1000, 1000, 0, 500, 0, 0, 0, NONE, false},
        {1080, 1000, 30, 0, 80, 0, 80, NONE, false},
        {1080, 1000, 0, 0, 80, 0, 80, NONE, false},
        {1080, 1000, 30, 20, 80, 20, 60, ALL, true},
        {4294967312, 4294967290, 2, 30, 22, 22, 0, CUTOFF, true},
    };

    EvictionPolicy policy;
    for (const auto& test : examples) {
        SCOPED_TRACE(test.total);
        auto a = OwnerReport(1, test.ordinary);
        auto b = OwnerReport(2, 0);
        a.sealed_count += test.low;
        const auto active = test.total - a.sealed_count;
        b.active_count = static_cast<uint32_t>(active / 2);
        a.active_count = static_cast<uint32_t>(active - b.active_count);
        b.precreated_count = 5;
        const HeatSummary* reports[]{&a, &b};
        ASSERT_EQ(ComputeEvictionPolicy(reports, kLeader, test.high, policy),
                  ErrorCode::OK);
        EXPECT_EQ(policy.total_count, test.total);
        EXPECT_EQ(policy.eligible_count, test.ordinary);
        EXPECT_EQ(policy.deficit, test.deficit);
        EXPECT_EQ(policy.ordinary_target, test.target);
        EXPECT_EQ(policy.shortfall, test.shortfall);
        EXPECT_EQ(policy.mode, test.mode);
        EXPECT_EQ(policy.cutoff.has_value(), test.mode == CUTOFF);
        EXPECT_EQ(policy.ShouldSend(), test.send);
    }

    ASSERT_EQ(ComputeEvictionPolicy({}, kLeader, 0, policy), ErrorCode::OK);
    EXPECT_EQ(policy.total_count, 0u);
    EXPECT_FALSE(policy.ShouldSend());
    EXPECT_FALSE(policy.cutoff);
}

TEST(EvictionPolicyTest, AddsBoundedExcessAtHighWatermark) {
    using enum OrdinaryMode;
    // max_cluster_buckets = 1000, high = 850 (85%), round = 100 (10%).
    const EvictionBudget budget{
        .high_watermark_buckets = 850,
        .round_eviction_buckets = 100,
    };
    struct Example {
        uint64_t total;
        uint32_t low;
        uint32_t ordinary;
        uint64_t deficit;
        uint64_t target;
        uint64_t shortfall;
        OrdinaryMode mode;
        bool send;
    };
    const Example examples[] = {
        // Below high watermark: no global eviction even if legacy low field
        // set.
        {849, 30, 500, 0, 0, 0, NONE, false},
        // Exactly at high watermark: evict full fixed batch (100), not 0.
        {850, 0, 500, 100, 100, 0, CUTOFF, true},
        {855, 0, 500, 105, 105, 0, CUTOFF, true},
        {950, 0, 500, 200, 200, 0, CUTOFF, true},
        {980, 0, 500, 200, 200, 0, CUTOFF, true},
        {860, 30, 500, 110, 110, 0, CUTOFF, true},
        {980, 0, 40, 200, 40, 160, ALL, true},
        // Eligible fewer than fixed batch -> ALL with shortfall.
        {850, 0, 40, 100, 40, 60, ALL, true},
    };

    EvictionPolicy policy;
    for (const auto& test : examples) {
        SCOPED_TRACE(test.total);
        auto a = OwnerReport(1, test.ordinary);
        a.sealed_count += test.low;
        a.active_count = static_cast<uint32_t>(test.total - a.sealed_count);
        const HeatSummary* reports[]{&a};
        ASSERT_EQ(ComputeEvictionPolicy(reports, kLeader, budget, policy),
                  ErrorCode::OK);
        EXPECT_EQ(policy.total_count, test.total);
        EXPECT_EQ(policy.deficit, test.deficit);
        EXPECT_EQ(policy.ordinary_target, test.target);
        EXPECT_EQ(policy.shortfall, test.shortfall);
        EXPECT_EQ(policy.mode, test.mode);
        EXPECT_EQ(policy.ShouldSend(), test.send);
    }

    // Zero high watermark with non-zero round batch does not trigger on empty.
    ASSERT_EQ(ComputeEvictionPolicy({}, kLeader, EvictionBudget{0, 1}, policy),
              ErrorCode::OK);
    EXPECT_EQ(policy.deficit, 0u);
    EXPECT_FALSE(policy.ShouldSend());
}

TEST(EvictionPolicyTest, LiveQuotaReductionAccountsForPendingUnlinks) {
    // Two servers, 370 occupied, 15 pending, capacity 200. Previously the
    // target was 5 while the workload produced about 15 buckets per round.
    auto a = OwnerReport(1, 175);
    auto b = OwnerReport(2, 180);
    a.retiring_count = 10;
    b.cleaning_count = 3;
    const HeatSummary* reports[]{&a, &b};
    EvictionBudget budget{170, 20, 2};
    EvictionPolicy policy;
    ASSERT_EQ(ComputeEvictionPolicy(reports, kLeader, budget, policy),
              ErrorCode::OK);
    EXPECT_EQ(policy.total_count, 370u);
    EXPECT_EQ(policy.ordinary_target, 25u);
    EXPECT_EQ(policy.reclaiming_count, 15u);
    budget.offline_uncleaned_buckets = 27;
    ASSERT_EQ(ComputeEvictionPolicy(reports, kLeader, budget, policy),
              ErrorCode::OK);
    EXPECT_FALSE(policy.ShouldSend());

    budget = {170, UINT64_MAX, 0};
    ASSERT_EQ(ComputeEvictionPolicy(reports, kLeader, budget, policy),
              ErrorCode::OK);
    EXPECT_EQ(policy.deficit, UINT64_MAX - 13);
}

TEST_F(HeatSummaryTest, ExcludesDiskUnlinkedReclaimingBuckets) {
    BucketMetaSnapshot retiring_pending{
        .bucket_id = 1,
        .state = LocalBucketState::RETIRING,
        .disk_unlinked = false,
    };
    BucketMetaSnapshot retiring_unlinked{
        .bucket_id = 2,
        .state = LocalBucketState::RETIRING,
        .disk_unlinked = true,
    };
    BucketMetaSnapshot cleaning_failed{
        .bucket_id = 3,
        .state = LocalBucketState::CLEANING,
        .disk_unlinked = false,
    };
    BucketMetaSnapshot cleaning_unlinked{
        .bucket_id = 4,
        .state = LocalBucketState::CLEANING,
        .disk_unlinked = true,
    };
    ASSERT_EQ(Build({retiring_pending, retiring_unlinked, cleaning_failed,
                     cleaning_unlinked}),
              ErrorCode::OK);
    EXPECT_EQ(report.retiring_count, 1u);
    EXPECT_EQ(report.cleaning_count, 1u);
}

TEST(EvictionPolicyTest,
     CountsRetiringCleaningAndOfflineAndDeductsInFlightReclaim) {
    auto a = OwnerReport(1, 5);
    a.active_count = 2;
    a.precreated_count = 100;  // Must not count toward occupied capacity.
    a.retiring_count = 3;
    a.cleaning_count = 4;
    const HeatSummary* reports[]{&a};

    // Occupied = 2 (active) + 5 (sealed) + 3 (retiring) + 4 (cleaning)
    //          + 6 (offline uncleaned) = 20 >= 18.
    // Reclaiming = 3 + 4 + 6 = 13 >= round_eviction (3) -> pause new eviction.
    const EvictionBudget budget{
        .high_watermark_buckets = 18,
        .round_eviction_buckets = 3,
        .offline_uncleaned_buckets = 6,
    };
    EvictionPolicy policy;
    ASSERT_EQ(ComputeEvictionPolicy(reports, kLeader, budget, policy),
              ErrorCode::OK);
    EXPECT_EQ(policy.total_count, 20u);
    EXPECT_EQ(policy.retiring_count, 3u);
    EXPECT_EQ(policy.reclaiming_count, 13u);
    EXPECT_EQ(policy.cleaning_count, 4u);
    EXPECT_TRUE(policy.reclaim_throttled);
    EXPECT_EQ(policy.deficit, 0u);
    EXPECT_EQ(policy.ordinary_target, 0u);
    EXPECT_EQ(policy.mode, OrdinaryMode::NONE);
    EXPECT_FALSE(policy.ShouldSend());

    // Partial backlog: 2 active + 14 sealed + 1 retiring + 1 cleaning = 18 >=
    // 18; round_eviction=5 minus 2 reclaiming -> evicts only 3 more buckets.
    auto b = OwnerReport(1, 14);
    b.active_count = 2;
    b.retiring_count = 1;
    b.cleaning_count = 1;
    const HeatSummary* partial_reports[]{&b};
    const EvictionBudget partial_budget{
        .high_watermark_buckets = 18,
        .round_eviction_buckets = 5,
        .offline_uncleaned_buckets = 0,
    };
    ASSERT_EQ(
        ComputeEvictionPolicy(partial_reports, kLeader, partial_budget, policy),
        ErrorCode::OK);
    EXPECT_EQ(policy.total_count, 18u);
    EXPECT_EQ(policy.reclaiming_count, 2u);
    EXPECT_EQ(policy.retiring_count, 1u);
    EXPECT_EQ(policy.cleaning_count, 1u);
    EXPECT_TRUE(policy.reclaim_throttled);
    EXPECT_EQ(policy.deficit, 3u);
    EXPECT_EQ(policy.ordinary_target, 3u);
    EXPECT_EQ(policy.mode, OrdinaryMode::CUTOFF);

    // Multi-round steady-state & DFS unlink failure protection:
    // max=1000, high=850, round=100.
    const EvictionBudget cluster_budget{
        .high_watermark_buckets = 850,
        .round_eviction_buckets = 100,
    };
    auto r0 = OwnerReport(1, 800);
    r0.active_count = 50;
    const HeatSummary* round0[]{&r0};
    ASSERT_EQ(ComputeEvictionPolicy(round0, kLeader, cluster_budget, policy),
              ErrorCode::OK);
    EXPECT_EQ(policy.total_count, 850u);
    EXPECT_EQ(policy.reclaiming_count, 0u);
    EXPECT_FALSE(policy.reclaim_throttled);
    EXPECT_EQ(policy.ordinary_target, 100u);

    // At t=30s (still in RETIRING grace) and t=60s (DFS unlink failing in
    // CLEANING): 750 live + 100 reclaiming = 850, new eviction stays paused.
    auto r1 = OwnerReport(1, 700);
    r1.active_count = 50;
    r1.retiring_count = 100;
    const HeatSummary* round1[]{&r1};
    ASSERT_EQ(ComputeEvictionPolicy(round1, kLeader, cluster_budget, policy),
              ErrorCode::OK);
    EXPECT_EQ(policy.total_count, 850u);
    EXPECT_EQ(policy.reclaiming_count, 100u);
    EXPECT_TRUE(policy.reclaim_throttled);
    EXPECT_EQ(policy.ordinary_target, 0u);
    EXPECT_FALSE(policy.ShouldSend());

    r1.retiring_count = 0;
    r1.cleaning_count = 100;
    ASSERT_EQ(ComputeEvictionPolicy(round1, kLeader, cluster_budget, policy),
              ErrorCode::OK);
    EXPECT_EQ(policy.total_count, 850u);
    EXPECT_EQ(policy.reclaiming_count, 100u);
    EXPECT_EQ(policy.cleaning_count, 100u);
    EXPECT_TRUE(policy.reclaim_throttled);
    EXPECT_EQ(policy.ordinary_target, 0u);
    EXPECT_FALSE(policy.ShouldSend());

    // Legacy excess-above-watermark mode also deducts in-flight reclaiming.
    ASSERT_EQ(ComputeEvictionPolicy(round1, kLeader, 800, policy),
              ErrorCode::OK);
    EXPECT_EQ(policy.total_count, 850u);
    EXPECT_EQ(policy.reclaiming_count, 100u);
    EXPECT_TRUE(policy.reclaim_throttled);
    EXPECT_EQ(policy.deficit, 0u);
    EXPECT_FALSE(policy.ShouldSend());

    // Once retiring, cleaning, and offline files are unlinked (all 0),
    // occupied drops to 2 + 5 = 7 < 18 even with 100 precreated buckets.
    a.retiring_count = 0;
    a.cleaning_count = 0;
    const EvictionBudget cleared_budget{
        .high_watermark_buckets = 18,
        .round_eviction_buckets = 3,
        .offline_uncleaned_buckets = 0,
    };
    ASSERT_EQ(ComputeEvictionPolicy(reports, kLeader, cleared_budget, policy),
              ErrorCode::OK);
    EXPECT_EQ(policy.total_count, 7u);
    EXPECT_EQ(policy.reclaiming_count, 0u);
    EXPECT_FALSE(policy.reclaim_throttled);
    EXPECT_EQ(policy.retiring_count, 0u);
    EXPECT_EQ(policy.cleaning_count, 0u);
    EXPECT_EQ(policy.deficit, 0u);
    EXPECT_EQ(policy.ordinary_target, 0u);
    EXPECT_FALSE(policy.ShouldSend());

    // Overflow guard on offline_uncleaned_buckets addition.
    const EvictionBudget overflow_budget{
        .high_watermark_buckets = 18,
        .round_eviction_buckets = 3,
        .offline_uncleaned_buckets = UINT64_MAX - 1,
    };
    EXPECT_EQ(ComputeEvictionPolicy(reports, kLeader, overflow_budget, policy),
              ErrorCode::INVALID_PARAMS);
}

TEST(EvictionPolicyTest, CountsProtectedSealedAndNeverFillsFromThem) {
    auto a = OwnerReport(1, 1);
    a.active_count = 1;
    a.sealed_count = 4;
    const HeatSummary* reports[]{&a};
    EvictionPolicy policy;
    for (const auto high : {5u, 4u, 3u}) {
        ASSERT_EQ(ComputeEvictionPolicy(reports, kLeader, high, policy),
                  ErrorCode::OK);
        EXPECT_EQ(policy.total_count, 5u);
        EXPECT_EQ(policy.mode,
                  high == 5 ? OrdinaryMode::NONE : OrdinaryMode::ALL);
        EXPECT_EQ(policy.ordinary_target, high == 5 ? 0u : 1u);
        EXPECT_EQ(policy.shortfall, high == 3 ? 1u : 0u);
    }
}

TEST(EvictionPolicyTest, WidensEachAdditionAndMergedWeight) {
    auto context = kLeader;
    context.group_size = UINT32_MAX;
    auto a = OwnerReport(1, UINT32_MAX, context.group_size);
    auto b = OwnerReport(2, UINT32_MAX, context.group_size);
    auto c = OwnerReport(3, 0, context.group_size);
    auto d = OwnerReport(4, 0, context.group_size);
    c.sealed_count = UINT32_MAX;
    d.sealed_count = UINT32_MAX;
    a.active_count = b.active_count = UINT32_MAX;
    const HeatSummary* reports[]{&b, &a, &c, &d};
    constexpr uint64_t n = UINT32_MAX;
    EvictionPolicy policy;
    ASSERT_EQ(ComputeEvictionPolicy(reports, context, 5 * n - 1, policy),
              ErrorCode::OK);
    EXPECT_EQ(policy.total_count, 6 * n);
    EXPECT_EQ(policy.eligible_count, 2 * n);
    EXPECT_EQ(policy.ordinary_target, n + 1);
    ASSERT_TRUE(policy.cutoff);
    EXPECT_EQ(policy.cutoff->boundary_epoch, b.server_epoch);
    EXPECT_EQ(policy.cutoff->local_rank, 1u << 31);

    ASSERT_EQ(ComputeEvictionPolicy(reports, context, 0, policy),
              ErrorCode::OK);
    EXPECT_EQ(policy.shortfall, 4 * n);
    EXPECT_EQ(policy.mode, OrdinaryMode::ALL);
}

TEST(EvictionPolicyTest, SameSecondVectorsIgnoreArrivalOrderAndBaseTime) {
    auto a = OwnerReport(1, 20);
    a.heat_samples = {20, 10};
    auto b = OwnerReport(2, 16);
    b.report_seq = 57;
    b.report_time_s = 125;
    b.heat_samples = {25};

    struct Example {
        uint64_t high;
        uint64_t target;
        OrdinaryMode mode;
        std::optional<EvictionCutoff> cutoff;
    };
    using enum OrdinaryMode;
    const Example examples[] = {
        {36, 0, NONE, std::nullopt},
        {35, 1, CUTOFF, EvictionCutoff{100, Epoch(1), 8}},
        {20, 16, CUTOFF, EvictionCutoff{100, Epoch(1), 8}},
        {12, 24, CUTOFF, EvictionCutoff{100, Epoch(2), 8}},
        {11, 25, CUTOFF, EvictionCutoff{100, Epoch(2), 8}},
        {3, 33, CUTOFF, EvictionCutoff{110, Epoch(1), 18}},
        {0, 36, ALL, std::nullopt},
    };
    const HeatSummary* reports[]{&a, &b};
    EvictionPolicy policy;
    for (int pass = 0; pass < 3; ++pass) {
        if (pass == 1) std::swap(reports[0], reports[1]);
        if (pass == 2) {
            a.report_time_s = 300;
            a.heat_samples = {200, 190};
        }
        for (const auto& test : examples) {
            SCOPED_TRACE(test.high);
            const auto result =
                ComputeEvictionPolicy(reports, kLeader, test.high, policy);
            ASSERT_EQ(result, ErrorCode::OK);
            EXPECT_EQ(policy.ordinary_target, test.target);
            EXPECT_EQ(policy.mode, test.mode);
            EXPECT_EQ(policy.cutoff, test.cutoff);
            EXPECT_EQ(policy.ShouldSend(), test.target > 0);
        }
    }
}

TEST_F(HeatSummaryTest, EveryCutoffMatchesExpandedWeightedSort) {
    using Key = std::tuple<uint64_t, ServerEpoch, uint32_t>;
    const uint32_t sizes[]{36, 27, 17};
    for (bool tied : {false, true}) {
        for (const auto width : {1u, 3u, 16u}) {
            SCOPED_TRACE(tied);
            SCOPED_TRACE(width);
            auto context = kLeader;
            context.group_size = options.group_size = width;
            std::array<HeatSummary, 3> owners;
            std::vector<const HeatSummary*> reports;
            std::vector<Key> weighted;
            std::vector<Key> exact;
            for (uint8_t i = 0; i < owners.size(); ++i) {
                options.server_id = "owner-" + std::to_string(i + 1);
                options.server_epoch = Epoch(i + 1);
                options.report_time_s = 300 + 50 * i;
                std::vector<BucketMetaSnapshot> buckets;
                // Two overlapping owners and one hot owner, or all tied.
                for (uint32_t r = sizes[i]; r > 0; --r) {
                    const uint32_t hit = tied ? 100 : r / 2 + i * i * 10;
                    buckets.push_back(Sealed(r, hit));
                }
                ASSERT_EQ(
                    BuildHeatSummary(buckets, options, owners[i], snapshot),
                    ErrorCode::OK);
                reports.push_back(&owners[i]);

                // Expand each group directly from its frozen bucket slice,
                // independent of the production rank and offset helpers.
                std::vector<Key> local;
                for (const auto& bucket : snapshot.ordinary) {
                    local.emplace_back(bucket.last_hit_sec,
                                       options.server_epoch, local.size() + 1);
                }
                exact.insert(exact.end(), local.begin(), local.end());
                for (size_t j = 0; j < local.size(); j += width) {
                    const auto n = std::min<size_t>(width, local.size() - j);
                    const auto& median = local[j + (n - 1) / 2];
                    weighted.insert(weighted.end(), n, median);
                }
            }

            std::sort(weighted.begin(), weighted.end());
            std::sort(exact.begin(), exact.end());
            ASSERT_EQ(weighted.size(), exact.size());
            for (size_t k = 1; k < exact.size(); ++k) {
                SCOPED_TRACE(k);
                EvictionPolicy policy;
                const auto status = ComputeEvictionPolicy(
                    reports, context, exact.size() - k, policy);
                ASSERT_EQ(status, ErrorCode::OK);
                ASSERT_EQ(policy.mode, OrdinaryMode::CUTOFF);
                ASSERT_TRUE(policy.cutoff);
                const auto& [hit, epoch, rank] = *policy.cutoff;
                const Key key{hit, epoch, rank};
                EXPECT_EQ(key, weighted[k - 1]);
                const auto end =
                    std::upper_bound(exact.begin(), exact.end(), key);
                const auto count = static_cast<size_t>(end - exact.begin());
                const auto error = count < k ? k - count : count - k;
                EXPECT_LE(error, owners.size() * (width / 2));
            }
        }
    }
}

TEST(EvictionPolicyTest, RejectsInvalidReportsWithoutChangingPolicy) {
    auto a = OwnerReport(1, 17);
    auto b = OwnerReport(2, 0);
    const HeatSummary* reports[]{&b, &a};
    EvictionPolicy policy;
    ASSERT_EQ(ComputeEvictionPolicy(reports, kLeader, 1, policy),
              ErrorCode::OK);
    const auto previous = policy;
    auto reject = [&](auto mutate) {
        auto candidate = a;
        mutate(candidate);
        EXPECT_EQ(ValidateHeatSummary(candidate, kLeader),
                  ErrorCode::INVALID_PARAMS);
        const HeatSummary* invalid[]{&b, &candidate};
        EXPECT_EQ(ComputeEvictionPolicy(invalid, kLeader, 0, policy),
                  ErrorCode::INVALID_PARAMS);
        EXPECT_EQ(policy.total_count, previous.total_count);
        EXPECT_EQ(policy.mode, previous.mode);
        EXPECT_EQ(policy.ordinary_target, previous.ordinary_target);
        EXPECT_EQ(policy.cutoff, previous.cutoff);
    };
    EXPECT_EQ(ValidateHeatSummary(a, kLeader), ErrorCode::OK);
    EXPECT_EQ(ValidateHeatSummary(b, kLeader), ErrorCode::OK);
    reject([](auto& r) { ++r.leader_term; });
    reject([](auto& r) { r.target_epoch = Epoch(3); });
    reject([](auto& r) { r.server_epoch = {}; });
    reject([](auto& r) { r.server_id.clear(); });
    reject([](auto& r) { r.report_seq = 0; });
    reject([](auto& r) { r.group_size = 0; });
    reject([](auto& r) { r.group_size = 15; });
    reject([](auto& r) { --r.sealed_count; });
    reject([](auto& r) { r.heat_samples.pop_back(); });
    reject([](auto& r) { r.heat_samples.push_back(0); });
    reject([](auto& r) { r.heat_samples = {20, 21}; });
    reject([](auto& r) { r.heat_samples = {121, 20}; });

    auto context = kLeader;
    context.target_epoch = a.target_epoch = {};
    EXPECT_EQ(ValidateHeatSummary(a, context), ErrorCode::INVALID_PARAMS);
    context.target_epoch = a.target_epoch = kLeader.target_epoch;
    context.leader_term = a.leader_term = 0;
    EXPECT_EQ(ValidateHeatSummary(a, context), ErrorCode::INVALID_PARAMS);
    context = kLeader;
    context.group_size = b.group_size = 0;
    EXPECT_EQ(ValidateHeatSummary(b, context), ErrorCode::INVALID_PARAMS);
}

TEST(EvictionPolicyTest, RejectsMissingOrRepeatedOwnersEvenWithoutSamples) {
    const auto a = OwnerReport(1, 0);
    auto b = OwnerReport(2, 0);
    EvictionPolicy policy;
    const HeatSummary* reports[]{&a, nullptr};
    EXPECT_EQ(ComputeEvictionPolicy(reports, kLeader, 0, policy),
              ErrorCode::INVALID_PARAMS);
    reports[1] = &b;
    ++b.report_seq;
    b.server_id = a.server_id;
    EXPECT_EQ(ComputeEvictionPolicy(reports, kLeader, 0, policy),
              ErrorCode::INVALID_PARAMS);
    b.server_id = "another-owner";
    b.server_epoch = a.server_epoch;
    EXPECT_EQ(ComputeEvictionPolicy(reports, kLeader, 0, policy),
              ErrorCode::INVALID_PARAMS);
}

}  // namespace
}  // namespace mooncake::moonindex
