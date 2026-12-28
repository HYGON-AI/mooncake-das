#include <gtest/gtest.h>

#include <chrono>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "moonindex/gc_reports.h"
#include "moonindex/gc_selection.h"

namespace mooncake::moonindex {
namespace {

using namespace std::chrono_literals;
using Clock = HeatReportCache::Clock;
constexpr Clock::time_point kStart{100s};
constexpr uint32_t kMaxAgeMs = 15000;
constexpr auto kInvalid = ErrorCode::INVALID_PARAMS;

constexpr ServerEpoch Epoch(uint8_t id) {
    ServerEpoch epoch{};
    epoch[6] = 0x40;
    epoch[8] = 0x80;
    epoch.back() = id;
    return epoch;
}

class HeatReportCacheTest : public testing::Test {
   protected:
    void SetUp() override {
        ASSERT_EQ(cache.Configure(context, online), ErrorCode::OK);
    }

    HeatSummary Report(const HeatReportOwner& owner, uint64_t seq,
                       uint32_t n = 16) const {
        HeatSummary report{.leader_term = context.leader_term,
                           .target_epoch = context.target_epoch,
                           .server_id = owner.server_id,
                           .server_epoch = owner.server_epoch,
                           .report_seq = seq,
                           .report_time_s = 120,
                           .group_size = context.group_size,
                           .sealed_count = n,
                           .eligible_count = n};
        report.heat_samples.assign(HeatGroupCount(n, context.group_size), 20);
        return report;
    }

    void Compute(Clock::time_point now) {
        const auto status = cache.ComputeRound(now, kMaxAgeMs, 12, round);
        ASSERT_EQ(status, ErrorCode::OK);
    }

    HeatReportCache cache;
    HeatReportContext context{9, Epoch(2)};
    const HeatReportOwner a{"A", Epoch(1)};
    const HeatReportOwner b{"B", Epoch(2)};
    const HeatReportOwner online[2]{b, a};
    HeatReportRound round;
};

TEST_F(HeatReportCacheTest, FirstDecisionRequiresSimultaneouslyFreshReports) {
    ASSERT_EQ(cache.Accept(Report(a, 41), kStart), ErrorCode::OK);
    Compute(kStart);
    EXPECT_FALSE(round.ready);
    EXPECT_EQ(round.missing, std::vector<std::string>{"B"});
    EXPECT_TRUE(round.reports.empty());
    EXPECT_FALSE(round.policy.ShouldSend());

    ASSERT_EQ(cache.Accept(Report(b, 57), kStart + 16s), ErrorCode::OK);
    Compute(kStart + 16s);
    EXPECT_FALSE(round.ready);
    EXPECT_EQ(round.missing, std::vector<std::string>{"A"});
    EXPECT_EQ(cache.Accept(Report(a, 41), kStart + 16s), kInvalid);
    ASSERT_EQ(cache.Accept(Report(a, 42), kStart + 17s), ErrorCode::OK);
    Compute(kStart + 17s);
    ASSERT_TRUE(round.ready);
    EXPECT_TRUE(round.missing.empty());
    EXPECT_TRUE(round.reused.empty());
    EXPECT_EQ(round.policy.total_count, 32u);
}

TEST_F(HeatReportCacheTest, BadAndReplayedReportsNeverRenewAge) {
    ASSERT_EQ(cache.Accept(Report(a, 41), kStart), ErrorCode::OK);
    ASSERT_EQ(cache.Accept(Report(b, 57), kStart), ErrorCode::OK);
    Compute(kStart);
    ASSERT_TRUE(round.ready);

    const auto later = kStart + 14s;
    auto invalid = Report(a, 42);
    invalid.heat_samples.clear();
    EXPECT_EQ(cache.Accept(std::move(invalid), later), kInvalid);
    EXPECT_EQ(cache.Accept(Report(a, 40), later), kInvalid);
    EXPECT_EQ(cache.Accept(Report(a, 41), later), kInvalid);
    ASSERT_EQ(cache.Accept(Report(b, 58), later), ErrorCode::OK);
    ASSERT_EQ(cache.Configure(context, online), ErrorCode::OK);

    Compute(kStart + 15s);
    EXPECT_EQ(round.reused, std::vector<std::string>{"A"});
    ASSERT_EQ(round.reports.size(), 2u);
    EXPECT_EQ(round.reports.front()->report_seq, 41u);
    Compute(kStart + 15s + 1ms);
    ASSERT_TRUE(round.ready);
    EXPECT_EQ(round.missing, std::vector<std::string>{"A"});
    EXPECT_EQ(round.reused, std::vector<std::string>{"B"});
    ASSERT_EQ(round.reports.size(), 1u);
    EXPECT_EQ(round.reports.front()->report_seq, 58u);
    EXPECT_EQ(round.policy.total_count, 16u);
    EXPECT_EQ(round.policy.ordinary_target, 4u);

    // The bad packet did not advance A's sequence floor.
    ASSERT_EQ(cache.Accept(Report(a, 42), kStart + 16s), ErrorCode::OK);
    Compute(kStart + 32s);
    EXPECT_TRUE(round.ready);
    EXPECT_EQ(round.missing.size(), 2u);
    EXPECT_TRUE(round.reports.empty());
    EXPECT_FALSE(round.policy.ShouldSend());
}

TEST_F(HeatReportCacheTest, EmptyUpdateReplacesCandidatesButNotFrozenRound) {
    auto first = Report(a, 41, 20);
    first.heat_samples = {20, 10};
    ASSERT_EQ(cache.Accept(std::move(first), kStart), ErrorCode::OK);
    ASSERT_EQ(cache.Accept(Report(b, 57), kStart), ErrorCode::OK);
    Compute(kStart);
    const auto frozen = std::move(round);
    ASSERT_TRUE(frozen.ready);
    ASSERT_EQ(frozen.reports.size(), 2u);
    ASSERT_TRUE(frozen.policy.cutoff);
    EXPECT_EQ(frozen.policy.ordinary_target, 24u);
    EXPECT_EQ(frozen.policy.cutoff->boundary_epoch, b.server_epoch);

    auto empty = Report(a, 42, 0);
    empty.active_count = 2;
    ASSERT_EQ(cache.Accept(std::move(empty), kStart + 1s), ErrorCode::OK);
    EXPECT_EQ(cache.Accept(Report(a, 41), kStart + 2s), kInvalid);
    Compute(kStart + 2s);
    ASSERT_EQ(round.reports.size(), 2u);
    EXPECT_TRUE(round.reports.front()->heat_samples.empty());
    EXPECT_EQ(round.policy.total_count, 18u);
    EXPECT_EQ(round.policy.eligible_count, 16u);
    EXPECT_EQ(round.reports.back(), frozen.reports.back());

    // Dispatch still refers to version 41 and the original global boundary.
    ApplyEvictionPolicyRequest request;
    ASSERT_EQ(MakeEvictionPolicyRequest(frozen.policy, *frozen.reports.front(),
                                        1, kMaxAgeMs, request),
              ErrorCode::OK);
    EXPECT_EQ(request.target_epoch, a.server_epoch);
    EXPECT_EQ(request.report_seq, 41u);
    EXPECT_EQ(request.cutoff, frozen.policy.cutoff);
    EXPECT_EQ(frozen.reports.front()->eligible_count, 20u);
}

TEST_F(HeatReportCacheTest, GroupChangesClearReportsButKeepSequenceFloors) {
    auto delayed = Report(a, 42);
    ASSERT_EQ(cache.Accept(Report(a, 41), kStart), ErrorCode::OK);
    ASSERT_EQ(cache.Accept(Report(b, 57), kStart), ErrorCode::OK);
    Compute(kStart);
    ASSERT_TRUE(round.ready);
    context.group_size = 8;
    ASSERT_EQ(cache.Configure(context, online), ErrorCode::OK);
    EXPECT_EQ(cache.Accept(delayed, kStart), kInvalid);
    EXPECT_EQ(cache.Accept(Report(a, 41), kStart), kInvalid);
    ASSERT_EQ(cache.Accept(Report(a, 43), kStart), ErrorCode::OK);
    Compute(kStart);
    EXPECT_FALSE(round.ready);
    EXPECT_EQ(round.missing, std::vector<std::string>{"B"});
    ASSERT_EQ(cache.Accept(Report(b, 58), kStart), ErrorCode::OK);
    Compute(kStart);
    ASSERT_TRUE(round.ready);
    EXPECT_EQ(round.policy.total_count, 32u);
    ASSERT_TRUE(round.policy.cutoff);
    EXPECT_EQ(round.policy.cutoff->local_rank, 4u);

    context.group_size = 16;
    ASSERT_EQ(cache.Configure(context, online), ErrorCode::OK);
    EXPECT_EQ(cache.Accept(std::move(delayed), kStart), kInvalid);
    Compute(kStart);
    EXPECT_FALSE(round.ready);
    EXPECT_EQ(round.missing.size(), 2u);
}

TEST_F(HeatReportCacheTest, LeadershipChangeRequiresNewTermAndNewReports) {
    const auto old = context;
    auto delayed = Report(b, 58);
    ASSERT_EQ(cache.Accept(Report(a, 41), kStart), ErrorCode::OK);
    ASSERT_EQ(cache.Accept(Report(b, 57), kStart), ErrorCode::OK);
    Compute(kStart);
    ASSERT_TRUE(round.ready);

    context.target_epoch = a.server_epoch;
    EXPECT_EQ(cache.Configure(context, online), kInvalid);
    ++context.leader_term;
    ASSERT_EQ(cache.Configure(context, online), ErrorCode::OK);
    EXPECT_EQ(cache.Configure(old, online), kInvalid);
    EXPECT_EQ(cache.Accept(delayed, kStart), kInvalid);
    delayed.leader_term = context.leader_term;
    EXPECT_EQ(cache.Accept(delayed, kStart), kInvalid);
    ASSERT_EQ(cache.Accept(Report(a, 42), kStart), ErrorCode::OK);
    Compute(kStart);
    EXPECT_FALSE(round.ready);
    EXPECT_EQ(round.missing, std::vector<std::string>{"B"});
    ASSERT_EQ(cache.Accept(Report(b, 59), kStart), ErrorCode::OK);
    Compute(kStart);
    ASSERT_TRUE(round.ready);
    EXPECT_TRUE(round.reused.empty());
    EXPECT_EQ(round.policy.total_count, 32u);
}

TEST_F(HeatReportCacheTest, RemovedAndRestartedOwnersCannotReplayReports) {
    ASSERT_EQ(cache.Accept(Report(a, 41), kStart), ErrorCode::OK);
    ASSERT_EQ(cache.Accept(Report(b, 57), kStart), ErrorCode::OK);
    Compute(kStart);
    ASSERT_EQ(round.reports.size(), 2u);
    std::weak_ptr<const HeatSummary> removed = round.reports.front();
    const HeatReportOwner only_b[]{b};
    ASSERT_EQ(cache.Configure(context, only_b), ErrorCode::OK);
    EXPECT_EQ(cache.Accept(Report(a, 42), kStart), kInvalid);
    Compute(kStart);
    EXPECT_TRUE(removed.expired());
    EXPECT_TRUE(round.missing.empty());
    EXPECT_EQ(round.policy.total_count, 16u);
    ASSERT_EQ(cache.Configure(context, online), ErrorCode::OK);
    EXPECT_EQ(cache.Accept(Report(a, 41), kStart), kInvalid);
    Compute(kStart);
    EXPECT_TRUE(round.ready);
    EXPECT_EQ(round.missing, std::vector<std::string>{"A"});
    ASSERT_EQ(cache.Accept(Report(a, 42), kStart), ErrorCode::OK);

    const HeatReportOwner restarted{"A", Epoch(3)};
    const HeatReportOwner updated[]{restarted, b};
    ASSERT_EQ(cache.Configure(context, updated), ErrorCode::OK);
    EXPECT_EQ(cache.Accept(Report(a, 43), kStart), kInvalid);
    Compute(kStart);
    EXPECT_EQ(round.missing, std::vector<std::string>{"A"});
    EXPECT_EQ(round.policy.total_count, 16u);
    ASSERT_EQ(cache.Accept(Report(restarted, 1), kStart), ErrorCode::OK);
    Compute(kStart);
    ASSERT_EQ(round.reports.size(), 2u);
    EXPECT_EQ(round.reports.front()->server_epoch, restarted.server_epoch);
    EXPECT_EQ(round.policy.total_count, 32u);
}

TEST_F(HeatReportCacheTest, BadConfigurationAndClockLeaveRoundUnchanged) {
    ASSERT_EQ(cache.Accept(Report(a, 41), kStart), ErrorCode::OK);
    ASSERT_EQ(cache.Accept(Report(b, 57), kStart), ErrorCode::OK);
    const HeatReportOwner duplicate_id[]{a, {"A", Epoch(3)}};
    const HeatReportOwner duplicate_epoch[]{a, {"C", Epoch(1)}};
    EXPECT_EQ(cache.Configure(context, duplicate_id), kInvalid);
    EXPECT_EQ(cache.Configure(context, duplicate_epoch), kInvalid);
    EXPECT_EQ(cache.Configure({10, Epoch(1), 0}, online), kInvalid);
    EXPECT_EQ(cache.Configure({10, {}}, online), kInvalid);
    Compute(kStart);
    ASSERT_TRUE(round.ready);
    EXPECT_EQ(cache.ComputeRound(kStart, 0, 0, round), kInvalid);
    EXPECT_EQ(cache.ComputeRound(kStart - 1ms, kMaxAgeMs, 0, round), kInvalid);
    EXPECT_EQ(round.policy.ordinary_target, 20u);
    EXPECT_TRUE(round.reused.empty());
}

}  // namespace
}  // namespace mooncake::moonindex
