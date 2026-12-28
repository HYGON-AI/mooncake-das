#include <gtest/gtest.h>

#include <chrono>
#include <cstdint>
#include <optional>
#include <utility>

#include "moonindex/gc_policy.h"
#include "moonindex/gc_selection.h"
#include "moonindex/object_index.h"

namespace mooncake::moonindex {
namespace {

using namespace std::chrono_literals;

TEST(GcSnapshotTest, SamplesCommittedHitsAndSurvivesBucketRemoval) {
    BucketSlabPool pool;
    LocalBucketTable table(pool, 4);
    ObjectIndex index(table, 4);
    auto bucket = table.RegisterActive(1, 8192, 100);
    ASSERT_NE(bucket, nullptr);
    const auto put =
        index.ReservePending("key", 1024, 4096, 101, 30000, bucket);
    ASSERT_EQ(put.status, ReserveStatus::kOk);
    const BatchPutEndItem end{.key = "key",
                              .bucket_id = put.bucket_id,
                              .offset = put.offset,
                              .action = PutAction::END,
                              .object_checksum = std::nullopt};
    ASSERT_EQ(index.CompletePending(end), ErrorCode::OK);
    const LocalBucket::Clock::time_point sealed{10s};
    ASSERT_TRUE(table.Seal(1, 110, sealed, false));

    HeatSummaryOptions options;
    options.leader_term = 1;
    options.server_id = "127.0.0.1:50051";
    options.server_epoch = GenerateServerEpoch();
    options.target_epoch = options.server_epoch;
    HeatSummary report;
    auto scan = [&](uint32_t age, LocalHeatSnapshot& out) {
        ++options.report_seq;
        options.report_time_s = 110 + age;
        options.frozen_at_mono = sealed + std::chrono::seconds{age};
        return BuildHeatSummary(table.SnapshotAll(), options, report, out);
    };

    LocalHeatSnapshot cold;
    ASSERT_TRUE(index.Exists("key"));
    ASSERT_EQ(scan(32, cold), ErrorCode::OK);
    EXPECT_EQ(report.sealed_count, 1u);
    EXPECT_TRUE(cold.ordinary.empty());
    ASSERT_EQ(scan(33, cold), ErrorCode::OK);
    EXPECT_EQ(ValidateHeatSummary(report, {1, options.target_epoch}),
              ErrorCode::OK);
    ASSERT_EQ(cold.ordinary.size(), 1u);
    EXPECT_EQ(cold.ordinary[0].last_hit_sec, 100u);

    for (int i = 0; i < 64; ++i) {
        ASSERT_TRUE(index.Lookup("key", 143).has_value());
    }
    ASSERT_TRUE(index.Lookup("key", 144).has_value());
    ASSERT_TRUE(index.Lookup("key", 143).has_value());
    LocalHeatSnapshot hot;
    ASSERT_EQ(scan(35, hot), ErrorCode::OK);
    ASSERT_EQ(hot.ordinary.size(), 1u);
    ASSERT_EQ(report.heat_samples.size(), 1u);
    EXPECT_EQ(report.heat_samples[0], 1u);

    ASSERT_TRUE(index.Lookup("key", 146).has_value());
    RetireRequest retire;
    retire.now_mono = sealed + 36s;
    ASSERT_EQ(table.TryRetire(1, retire), RetireResult::kRetired);
    LocalHeatSnapshot retired;
    ASSERT_EQ(scan(36, retired), ErrorCode::OK);
    EXPECT_EQ(report.retiring_count, 1u);
    EXPECT_EQ(report.sealed_count, 0u);
    EXPECT_TRUE(retired.ordinary.empty());
    EXPECT_TRUE(report.heat_samples.empty());
    ASSERT_EQ(index.CleanupRetiredBucket(*bucket).removed, 1u);
    ASSERT_TRUE(table.Remove(1));
    bucket.reset();
    EXPECT_EQ(cold.ordinary[0].last_hit_sec, 100u);
    EXPECT_EQ(hot.ordinary[0].last_hit_sec, 144u);
}

TEST(GcSnapshotTest, RecheckAtRetireSkipsHeatedOrAlreadyRetiredBuckets) {
    BucketSlabPool pool;
    LocalBucketTable table(pool, 4);
    auto active = table.RegisterActive(4, 8192, 4);
    ASSERT_TRUE(active);
    const LocalBucket::Clock::time_point sealed{10s};
    for (uint32_t id = 1; id <= 3; ++id) {
        ASSERT_TRUE(table.RegisterActive(id, 8192, id));
        ASSERT_TRUE(table.Seal(id, 10, sealed, false));
    }

    HeatSummaryOptions options;
    options.leader_term = 7;
    options.server_id = "127.0.0.1:50051";
    options.server_epoch = GenerateServerEpoch();
    options.target_epoch = options.server_epoch;
    options.report_seq = 1;
    options.report_time_s = 43;
    options.frozen_at_mono = sealed + 33s;
    options.group_size = 1;
    HeatSummary report;
    LocalHeatSnapshot snapshot;
    ASSERT_EQ(BuildHeatSummary(table.SnapshotAll(), options, report, snapshot),
              ErrorCode::OK);
    LocalEvictionState owner(options.server_epoch, 2, 15000);
    ASSERT_EQ(owner.AdvanceTerm(7), ErrorCode::OK);
    ASSERT_EQ(owner.Publish(std::move(snapshot)), ErrorCode::OK);

    EvictionPolicy policy;
    const HeatSummary* reports[]{&report};
    const HeatReportContext ctx{7, options.server_epoch, 1};
    ASSERT_EQ(ComputeEvictionPolicy(reports, ctx, 2, policy), ErrorCode::OK);
    ASSERT_EQ(policy.ordinary_target, 2u);
    ApplyEvictionPolicyRequest request;
    ASSERT_EQ(MakeEvictionPolicyRequest(policy, report, 1, 15000, request),
              ErrorCode::OK);

    RetireRequest retire;
    retire.now_mono = sealed + 34s;
    table.Find(1)->TouchHit(44);
    ASSERT_EQ(table.TryRetire(2, retire), RetireResult::kRetired);
    LocalEvictionHooks hooks;
    hooks.now = [&] { return retire.now_mono; };
    hooks.authorized = [] { return true; };
    hooks.try_retire = [&](const FrozenBucket& item, bool,
                           const EvictionCheck&) {
        retire.max_last_hit_sec = item.last_hit_sec;
        return table.TryRetire(item.bucket_id, retire);
    };
    const auto result = owner.Apply(request, hooks);
    EXPECT_EQ(result.status, ErrorCode::OK);
    EXPECT_EQ(result.selected_count, 2u);
    EXPECT_EQ(result.skipped_count, 2u);
    EXPECT_EQ(result.retired_count, 0u);
    EXPECT_EQ(table.Find(1)->State(), LocalBucketState::SEALED);
    EXPECT_EQ(table.Find(3)->State(), LocalBucketState::SEALED);
    EXPECT_EQ(active->State(), LocalBucketState::ACTIVE);
}

}  // namespace
}  // namespace mooncake::moonindex
