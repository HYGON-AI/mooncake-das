#include <gtest/gtest.h>

#include <chrono>
#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include "moonindex/gc_selection.h"

namespace mooncake::moonindex {
namespace {

using namespace std::chrono_literals;

constexpr ServerEpoch Epoch(uint8_t id) {
    ServerEpoch epoch{};
    epoch[6] = 0x40;
    epoch[8] = 0x80;
    epoch[15] = id;
    return epoch;
}

constexpr HeatReportContext kLeader{9, Epoch(3), 16};
constexpr auto kStopped = ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
constexpr auto kInvalid = ErrorCode::INVALID_PARAMS;
constexpr auto kOk = ErrorCode::OK;

// Each owner keeps a mutable bucket table separate from the published values.
struct Owner {
    HeatSummaryOptions options;
    std::vector<BucketMetaSnapshot> live;
    HeatSummary report;
    LocalHeatSnapshot snapshot;
    LocalEvictionState state;
    LocalBucket::Clock::time_point now{100s};
    bool leased = true;
    std::vector<uint32_t> attempts;

    Owner(uint8_t id, uint32_t count) : state(Epoch(id), 2, 15000) {
        options.leader_term = kLeader.leader_term;
        options.target_epoch = kLeader.target_epoch;
        options.server_id = std::to_string(id);
        options.server_epoch = Epoch(id);
        options.report_seq = id == 1 ? 40 : 56;
        options.report_time_s = id == 1 ? 120 : 125;
        for (uint32_t i = 1; i <= count; ++i) {
            live.push_back({.bucket_id = i,
                            .state = LocalBucketState::SEALED,
                            .sealed_at_s = 70,
                            .sealed_at_mono = now - 40s,
                            .last_hit_sec = i <= 16 ? 100u : 110u});
        }
    }

    ErrorCode Publish() {
        if (state.AdvanceTerm(options.leader_term) != kOk) return kInvalid;
        ++options.report_seq;
        options.frozen_at_mono = now;
        const auto status = BuildHeatSummary(live, options, report, snapshot);
        return status == kOk ? state.Publish(snapshot) : status;
    }

    ApplyEvictionPolicyRequest All(uint64_t round) const {
        return {.leader_term = report.leader_term,
                .round_id = round,
                .target_epoch = report.server_epoch,
                .report_seq = report.report_seq,
                .max_snapshot_age_ms = 10000,
                .mode = OrdinaryMode::ALL};
    }

    LocalEvictionHooks Hooks() {
        auto retire =
            [this](const FrozenBucket& bucket, bool low,
                   const EvictionCheck& check) -> std::optional<RetireResult> {
            if (!leased || !check.Fresh(now)) return std::nullopt;
            attempts.push_back(bucket.bucket_id);
            auto& current = live.at(bucket.bucket_id - 1);
            if (current.state == LocalBucketState::RETIRING) {
                return RetireResult::kAlreadyRetiring;
            }
            if (current.last_hit_sec > bucket.last_hit_sec) {
                return RetireResult::kHeatedUp;
            }
            if (current.state != LocalBucketState::SEALED ||
                current.low_utilization != low ||
                now - current.sealed_at_mono < 33s ||
                options.cooling_bucket_ids.contains(current.bucket_id)) {
                return RetireResult::kNotEligible;
            }
            current.state = LocalBucketState::RETIRING;
            return RetireResult::kRetired;
        };
        return {[this] { return now; }, [this] { return leased; }, retire};
    }
};

TEST(GcSelectionTest, BindsEachOwnerAndIncludesTheFullCompositeBoundary) {
    Owner a(1, 20), b(2, 16);
    ASSERT_EQ(a.Publish(), kOk);
    ASSERT_EQ(b.Publish(), kOk);
    a.live[0].last_hit_sec = 115;
    b.live[7].state = LocalBucketState::RETIRING;
    const HeatSummary* reports[]{&a.report, &b.report};
    struct Example {
        uint32_t high, from_a, from_b;
    };
    const Example cases[]{{35, 8, 0},  {20, 8, 0},  {12, 16, 8},
                          {11, 16, 8}, {3, 18, 16}, {0, 20, 16}};
    for (const auto& [high, from_a, from_b] : cases) {
        SCOPED_TRACE(high);
        EvictionPolicy policy;
        ASSERT_EQ(ComputeEvictionPolicy(reports, kLeader, high, policy), kOk);
        auto verify = [&](Owner& owner, uint32_t expected) {
            ApplyEvictionPolicyRequest request;
            ASSERT_EQ(MakeEvictionPolicyRequest(policy, owner.report, 7, 10000,
                                                request),
                      kOk);
            EXPECT_EQ(request.round_id, 7u);
            EXPECT_EQ(request.report_seq, &owner == &a ? 41u : 57u);
            EXPECT_EQ(request.target_epoch, owner.options.server_epoch);
            EXPECT_EQ(request.cutoff, policy.cutoff);
            LocalEvictionPrefix prefix;
            ASSERT_EQ(SelectLocalPrefix(owner.snapshot, request, prefix), kOk);
            EXPECT_EQ(prefix.ordinary.size(), expected);
            EXPECT_TRUE(prefix.low_utilization.empty());
            if (high == 12) {
                ASSERT_TRUE(request.cutoff);
                EXPECT_EQ(request.cutoff->boundary_epoch, Epoch(2));
                const auto result = owner.state.Apply(request, owner.Hooks());
                EXPECT_EQ(result.status, kOk);
                EXPECT_EQ(result.selected_count, expected);
                EXPECT_EQ(result.retired_count, expected - 1);
                EXPECT_EQ(result.skipped_count, 1u);
                EXPECT_EQ(owner.attempts.size(), expected);
                const auto next = owner.live.at(expected).state;
                EXPECT_EQ(next, LocalBucketState::SEALED);
            }
        };
        verify(a, from_a);
        verify(b, from_b);
    }
}

TEST(GcSelectionTest, LowOnlyAndChangedEligibilityNeverRefillThePrefix) {
    Owner owner(1, 4);
    owner.live[1].low_utilization = true;
    ASSERT_EQ(owner.Publish(), kOk);
    const HeatSummary* reports[]{&owner.report};
    EvictionPolicy policy;
    ASSERT_EQ(ComputeEvictionPolicy(reports, kLeader, 4, policy), kOk);
    ApplyEvictionPolicyRequest request;
    ASSERT_EQ(
        MakeEvictionPolicyRequest(policy, owner.report, 1, 10000, request),
        kOk);
    EXPECT_EQ(request.mode, OrdinaryMode::NONE);
    ASSERT_TRUE(request.evict_low_utilization);
    EXPECT_FALSE(request.cutoff);
    const auto low = owner.state.Apply(request, owner.Hooks());
    ASSERT_EQ(low.status, kOk);
    EXPECT_EQ(low.selected_count, 1u);
    EXPECT_EQ(low.retired_count, 1u);
    EXPECT_EQ(owner.attempts, std::vector<uint32_t>{2});

    owner.live[0].low_utilization = true;
    owner.options.cooling_bucket_ids.insert(3);
    owner.live[3].sealed_at_mono = owner.now - 32s;
    const auto all = owner.state.Apply(owner.All(2), owner.Hooks());
    EXPECT_EQ(all.status, kOk);
    EXPECT_EQ(all.selected_count, 3u);
    EXPECT_EQ(all.retired_count, 0u);
    EXPECT_EQ(all.skipped_count, 3u);
}

TEST(GcSelectionTest, UsesSpecifiedVersionUntilItIsEvicted) {
    Owner owner(1, 3);
    ASSERT_EQ(owner.Publish(), kOk);
    auto old = owner.All(1);
    old.mode = OrdinaryMode::CUTOFF;
    old.cutoff = EvictionCutoff{100, Epoch(1), 1};
    owner.live[0].last_hit_sec = 110;
    owner.now += 2s;
    ASSERT_EQ(owner.Publish(), kOk);
    EXPECT_EQ(owner.state.Publish(owner.snapshot), kInvalid);
    const auto first = owner.state.Apply(old, owner.Hooks());
    EXPECT_EQ(first.status, kOk);
    EXPECT_EQ(first.skipped_count, 1u);
    EXPECT_EQ(owner.attempts, std::vector<uint32_t>{1});
    ASSERT_EQ(owner.Publish(), kOk);
    ++old.round_id;
    EXPECT_EQ(owner.state.Apply(old, owner.Hooks()).status, kStopped);
    EXPECT_EQ(owner.attempts.size(), 1u);
}

TEST(GcSelectionTest, ChecksBothAgeLimitsFromFreezeAndConsumesTheRound) {
    Owner owner(1, 1);
    ASSERT_EQ(owner.Publish(), kOk);
    auto request = owner.All(1);
    owner.now += 9s;
    ASSERT_EQ(owner.state.Apply(request, owner.Hooks()).status, kOk);
    owner.now += 2s;
    ++request.round_id;
    EXPECT_EQ(owner.state.Apply(request, owner.Hooks()).status, kStopped);
    request.max_snapshot_age_ms = 20000;
    EXPECT_EQ(owner.state.Apply(request, owner.Hooks()).status, kStopped);
    ++request.round_id;
    owner.now += 5s;
    EXPECT_EQ(owner.state.Apply(request, owner.Hooks()).status, kStopped);
    EXPECT_EQ(owner.attempts.size(), 1u);
}

TEST(GcSelectionTest, RejectsMalformedWireFieldsAndInvalidLocalBoundary) {
    Owner owner(1, 1);
    ASSERT_EQ(owner.Publish(), kOk);
    auto reject = [&](auto mutate) {
        auto request = owner.All(1);
        mutate(request);
        EXPECT_EQ(ValidateEvictionPolicyRequest(request), kInvalid);
        EXPECT_EQ(owner.state.Apply(request, owner.Hooks()).status, kInvalid);
    };
    reject([](auto& r) { r.leader_term = 0; });
    reject([](auto& r) { r.round_id = 0; });
    reject([](auto& r) { r.target_epoch = {}; });
    reject([](auto& r) { r.report_seq = 0; });
    reject([](auto& r) { r.max_snapshot_age_ms = 0; });
    reject([](auto& r) { r.mode = static_cast<OrdinaryMode>(99); });
    reject([](auto& r) { r.mode = OrdinaryMode::CUTOFF; });
    reject([](auto& r) { r.cutoff = EvictionCutoff{100, Epoch(1), 1}; });
    reject([](auto& r) {
        r.mode = OrdinaryMode::CUTOFF;
        r.cutoff = EvictionCutoff{100, Epoch(1), 0};
    });
    reject([](auto& r) {
        r.mode = OrdinaryMode::CUTOFF;
        r.cutoff = EvictionCutoff{100, {}, 1};
    });
    auto request = owner.All(1);
    request.mode = OrdinaryMode::CUTOFF;
    request.cutoff = EvictionCutoff{100, Epoch(1), UINT32_MAX};
    EXPECT_EQ(owner.state.Apply(request, owner.Hooks()).status, kInvalid);
    ++request.round_id;
    request.cutoff = EvictionCutoff{101, Epoch(1), 1};
    EXPECT_EQ(owner.state.Apply(request, owner.Hooks()).status, kInvalid);
    EXPECT_TRUE(owner.attempts.empty());
}

TEST(GcSelectionTest, PreservesReplayFloorOnGroupChangeAndResetsOnNewTerm) {
    Owner owner(1, 1);
    ASSERT_EQ(owner.Publish(), kOk);
    auto request = owner.All(7);
    request.target_epoch = Epoch(2);
    EXPECT_EQ(owner.state.Apply(request, owner.Hooks()).status, kInvalid);
    request = owner.All(7);
    ASSERT_EQ(owner.state.Apply(request, owner.Hooks()).status, kOk);
    EXPECT_EQ(owner.state.Apply(request, owner.Hooks()).status, kStopped);
    owner.state.ClearSnapshots();
    EXPECT_EQ(owner.state.Publish(owner.snapshot), kInvalid);
    ++request.round_id;
    EXPECT_EQ(owner.state.Apply(request, owner.Hooks()).status, kStopped);
    owner.options.group_size = 8;
    ASSERT_EQ(owner.Publish(), kOk);
    EXPECT_EQ(owner.state.Apply(owner.All(7), owner.Hooks()).status, kStopped);
    ++owner.options.leader_term;
    ASSERT_EQ(owner.Publish(), kOk);
    EXPECT_EQ(owner.state.AdvanceTerm(request.leader_term), kInvalid);
    EXPECT_EQ(owner.state.Apply(request, owner.Hooks()).status, kStopped);
    EXPECT_EQ(owner.state.Apply(owner.All(1), owner.Hooks()).status, kOk);
    EXPECT_EQ(owner.attempts.size(), 1u);
}

TEST(GcSelectionTest, DoesNotConsumeAnotherRoundWhileApplying) {
    Owner owner(1, 2);
    ASSERT_EQ(owner.Publish(), kOk);
    auto hooks = owner.Hooks();
    const auto retire = hooks.try_retire;
    const auto second = owner.All(2);
    hooks.try_retire = [&](const auto& bucket, bool low,
                           const EvictionCheck& check) {
        // Model another delivery inside the critical portion of Apply.
        auto busy = owner.state.Apply(second, owner.Hooks());
        EXPECT_EQ(busy.status, kStopped);
        EXPECT_EQ(busy.selected_count, 0u);
        return retire(bucket, low, check);
    };
    auto first = owner.state.Apply(owner.All(1), hooks);
    ASSERT_EQ(first.status, kOk);
    EXPECT_EQ(first.retired_count, 2u);
    auto next = owner.state.Apply(second, owner.Hooks());
    EXPECT_EQ(next.status, kOk);
    EXPECT_EQ(next.retired_count, 0u);
    EXPECT_EQ(next.skipped_count, 2u);
}

TEST(GcSelectionTest, StopsMidRoundOnLeaseTimeOrConfigurationChange) {
    for (int fault = 0; fault < 4; ++fault) {
        SCOPED_TRACE(fault);
        Owner owner(1, 3);
        owner.live[2].low_utilization = true;
        ASSERT_EQ(owner.Publish(), kOk);
        auto request = owner.All(1);
        request.evict_low_utilization = true;
        auto hooks = owner.Hooks();
        const auto retire = hooks.try_retire;
        hooks.try_retire = [&](const auto& bucket, bool low,
                               const EvictionCheck& check) {
            const auto outcome = retire(bucket, low, check);
            if (fault == 0) owner.leased = false;
            if (fault == 1) owner.now += 11s;
            if (fault == 2) owner.state.ClearSnapshots();
            if (fault == 3) {
                EXPECT_EQ(owner.state.AdvanceTerm(10), kOk);
            }
            return outcome;
        };
        const auto result = owner.state.Apply(request, hooks);
        EXPECT_EQ(result.status, kStopped);
        EXPECT_EQ(result.selected_count, 3u);
        EXPECT_EQ(result.retired_count, 1u);
        EXPECT_EQ(result.skipped_count, 0u);
        EXPECT_EQ(owner.attempts, std::vector<uint32_t>{3});
        EXPECT_EQ(owner.state.Apply(request, hooks).status, kStopped);
    }
}

}  // namespace
}  // namespace mooncake::moonindex
