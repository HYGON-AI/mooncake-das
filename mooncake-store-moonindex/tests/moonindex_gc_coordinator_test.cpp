#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <future>
#include <thread>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

#include <ylt/coro_rpc/coro_rpc_client.hpp>

#include "moonindex/bucket_arena.h"
#include "moonindex/config.h"
#include "moonindex/gc_coordinator.h"
#include "moonindex/local_bucket_table.h"
#include "moonindex/local_reclaim_executor.h"
#include "moonindex/object_index.h"
#include "moonindex/rpc_contract.h"
#include "moonindex/rpc_server.h"
#include "moonindex/types.h"

namespace mooncake::moonindex {
namespace {

using namespace std::chrono_literals;
using Clock = GcCoordinator::Clock;

constexpr uint64_t kBucketCapacity = 64 * 1024;
constexpr uint64_t kAlignment = 4096;

ServerEpoch MakeEpoch(const char* text) {
    auto parsed = ParseServerEpoch(text);
    EXPECT_TRUE(parsed.has_value());
    return parsed.value_or(ServerEpoch{});
}

const ServerEpoch kEpochA = MakeEpoch("11111111-1111-4111-8111-111111111111");
const ServerEpoch kEpochB = MakeEpoch("22222222-2222-4222-8222-222222222222");
const ServerEpoch kEpochC = MakeEpoch("33333333-3333-4333-8333-333333333333");

ServerConfig MakeTestConfig(std::optional<uint64_t> max_buckets = 4) {
    ServerConfig config;
    config.bucket_capacity = kBucketCapacity;
    config.alignment = kAlignment;
    config.write_lanes_per_server = 1;
    config.object_index_shards = 16;
    config.rpc_io_threads = 1;
    config.read_pool_threads = 2;
    config.read_pool_queue_size = 32;
    config.write_lane_queue_size = 32;
    config.write_end_pool_threads = 2;
    config.write_end_queue_size = 32;
    config.invalidate_queue_size = 32;
    config.worker_reclaim_concurrency = 1;
    config.group_size = 16;
    config.max_snapshot_age_ms = 15000;
    config.max_cluster_buckets = max_buckets;
    config.gc_high_watermark_pct = 50;
    config.gc_eviction_ratio_pct = 50;
    config.low_utilization_threshold_pct = 50;
    return config;
}

template <typename Predicate>
bool WaitFor(Predicate ready) {
    const auto end = Clock::now() + 5s;
    while (!ready()) {
        if (Clock::now() >= end) return false;
        std::this_thread::sleep_for(1ms);
    }
    return true;
}

class FakeClock {
   public:
    Clock::time_point Now() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return now_;
    }

    uint64_t NowUnix() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return unix_s_;
    }

    void Advance(std::chrono::milliseconds delta) {
        std::lock_guard<std::mutex> lock(mutex_);
        now_ += delta;
        unix_s_ += static_cast<uint64_t>(delta.count() / 1000);
    }

   private:
    mutable std::mutex mutex_;
    Clock::time_point now_{Clock::time_point(3000s)};
    uint64_t unix_s_{10000};
};

// In-memory cluster lock + membership simulator for multi-node election tests.
class FakeCluster {
   public:
    std::optional<GcLeaderInfo> GetLeader() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return leader_;
    }

    std::optional<GcLeaderLease> TryAcquire(const std::string& server_id,
                                            const ServerEpoch& epoch) {
        std::lock_guard<std::mutex> lock(mutex_);
        if (leader_.has_value()) {
            return std::nullopt;
        }
        ++term_seq_;
        leader_ = GcLeaderInfo{term_seq_, server_id, epoch};
        return GcLeaderLease{term_seq_, 15s};
    }

    std::optional<GcLeaderLease> Renew(const ServerEpoch& epoch,
                                       uint64_t term) {
        std::lock_guard<std::mutex> lock(mutex_);
        if (fail_renew_for_.has_value() && *fail_renew_for_ == epoch) {
            leader_.reset();
            return std::nullopt;
        }
        if (!leader_ || leader_->server_epoch != epoch ||
            leader_->leader_term != term) {
            return std::nullopt;
        }
        return GcLeaderLease{term, 15s};
    }

    void Release(const ServerEpoch& epoch) {
        std::lock_guard<std::mutex> lock(mutex_);
        if (leader_.has_value() && leader_->server_epoch == epoch) {
            leader_.reset();
        }
    }

    void ForceLoseLeader(const ServerEpoch& epoch) {
        std::lock_guard<std::mutex> lock(mutex_);
        fail_renew_for_ = epoch;
    }

    void ClearRenewFault() {
        std::lock_guard<std::mutex> lock(mutex_);
        fail_renew_for_.reset();
    }

    void SetMembers(std::vector<GcOnlineMember> members) {
        std::lock_guard<std::mutex> lock(mutex_);
        members_ = std::move(members);
    }

    bool ListMembers(std::vector<GcOnlineMember>& out) const {
        std::lock_guard<std::mutex> lock(mutex_);
        out = members_;
        return true;
    }

   private:
    mutable std::mutex mutex_;
    uint64_t term_seq_ = 0;
    std::optional<GcLeaderInfo> leader_;
    std::optional<ServerEpoch> fail_renew_for_;
    std::vector<GcOnlineMember> members_;
};

// Timeouts are a backstop against a broken implementation hanging CTest.
// Every ordering assertion below is gated by a worker or a fake clock.
struct Pause {
    std::promise<void> release;
    std::shared_future<void> ready = release.get_future().share();
    std::atomic<bool> entered{false};

    void Hold() {
        entered = true;
        EXPECT_EQ(ready.wait_for(5s), std::future_status::ready);
    }
};

class GcPushTest : public testing::Test {
   protected:
    FakeClock clock;
    ServerConfig config = MakeTestConfig(0);
    BucketSlabPool slabs;
    LocalBucketTable table{slabs};
    ObjectIndex index{table, 16};
    LocalReclaimExecutor reclaim{config,
                                 kEpochA,
                                 table,
                                 index,
                                 {.unlink_bucket_file = [](const BucketKey&) {
                                     return BucketUnlinkResult::kUnlinked;
                                 }}};
    GcCoordinator::Hooks hooks;
    std::vector<GcOnlineMember> members{{"b", kEpochB, true}};
    std::atomic<int> calls{0};
    std::atomic<int> renewals{0};
    std::atomic<bool> renew{true};
    uint64_t term = 0;
    Pause pause;
    std::unique_ptr<GcCoordinator> gc;

    void SetUp() override {
        config.gc_push_threads = 1;
        config.gc_push_queue_size = 1;
        hooks.now_mono = [&] { return clock.Now(); };
        hooks.try_acquire_leader = [&](const auto&, const auto&) {
            return GcLeaderLease{++term, 15s};
        };
        hooks.renew_leader = [&](uint64_t t) -> std::optional<GcLeaderLease> {
            ++renewals;
            if (!renew) return std::nullopt;
            return GcLeaderLease{t, 15s};
        };
        hooks.list_online_members = [&](auto& out) {
            out = members;
            return true;
        };
        hooks.send_policy = [&](const auto&, const auto&, const auto&) {
            ++calls;
            pause.Hold();
            return ApplyEvictionPolicyResponse{ErrorCode::OK};
        };
    }

    void Create() {
        gc = std::make_unique<GcCoordinator>(config, "a", kEpochA, table,
                                             reclaim, std::move(hooks));
    }

    bool Report(const GcOnlineMember& member, uint64_t seq = 1) {
        HeatSummary report{.leader_term = gc->LeaderTerm(),
                           .target_epoch = kEpochA,
                           .server_id = member.server_id,
                           .server_epoch = member.server_epoch,
                           .report_seq = seq,
                           .group_size = config.group_size,
                           .sealed_count = 1,
                           .eligible_count = 1,
                           .heat_samples = {0}};
        return gc->HandleReportBucketSummary({}, report).status ==
               ErrorCode::OK;
    }

    bool BeginBlockedPush() {
        Create();
        return gc->TickElectionOnce() && Report(members.front()) &&
               gc->RunLeaderDecisionOnce() &&
               WaitFor([&] { return pause.entered.load(); });
    }
};

TEST_F(GcPushTest, BadHeatAgesNeverPublishAndFailureStreakRecovers) {
    auto bucket = table.RegisterActive(1, kBucketCapacity, 100);
    ASSERT_TRUE(bucket);
    bucket->AddValidBytes(kBucketCapacity);
    ASSERT_TRUE(table.Seal(1, 100, clock.Now(), false));
    clock.Advance(34s);
    members = {{"a", kEpochA, true}};
    uint64_t wall = 99;
    hooks.now_unix_s = [&] { return wall; };
    Create();
    ASSERT_TRUE(gc->TickElectionOnce());
    EXPECT_FALSE(gc->ReportSummaryOnce());
    wall = uint64_t{UINT32_MAX} + 101;
    EXPECT_FALSE(gc->ReportSummaryOnce());
    EXPECT_FALSE(gc->ReportSummaryOnce());
    auto m = gc->MetricsSnapshot();
    EXPECT_EQ(m.summary_negative_age_total, 1u);
    EXPECT_EQ(m.summary_age_overflow_total, 2u);
    EXPECT_EQ(m.reports_failed_total, 3u);
    EXPECT_EQ(m.report_failure_streak, 3u);
    EXPECT_EQ(m.reports_sent_total, 0u);

    --wall;  // Exactly UINT32_MAX is representable.
    ASSERT_TRUE(gc->ReportSummaryOnce());
    m = gc->MetricsSnapshot();
    EXPECT_EQ(m.report_failure_streak, 0u);
    EXPECT_EQ(m.reports_failed_total, 3u);
    EXPECT_EQ(m.reports_accepted_total, 1u);
}

TEST_F(GcPushTest, DiscoveryAndRemoteFailureCountOnlyWhileServing) {
    bool ready = false;
    bool found = false;
    bool accept = false;
    hooks.serving_ready = [&] { return ready; };
    hooks.get_leader = [&]() -> std::optional<GcLeaderInfo> {
        if (!found) return std::nullopt;
        return GcLeaderInfo{7, "b", kEpochB};
    };
    hooks.send_report = [&](const auto&, const auto&) {
        return ReportBucketSummaryResponse{
            accept ? ErrorCode::OK : ErrorCode::DFS_NETWORK_TIMEOUT, 7};
    };
    Create();
    EXPECT_FALSE(gc->ReportSummaryOnce());
    EXPECT_EQ(gc->MetricsSnapshot().reports_failed_total, 0u);
    ready = true;
    EXPECT_FALSE(gc->ReportSummaryOnce());
    found = true;
    EXPECT_FALSE(gc->ReportSummaryOnce());
    EXPECT_EQ(gc->MetricsSnapshot().report_failure_streak, 2u);
    accept = true;
    ASSERT_TRUE(gc->ReportSummaryOnce());
    const auto m = gc->MetricsSnapshot();
    EXPECT_EQ(m.report_failure_streak, 0u);
    EXPECT_EQ(m.reports_failed_total, 2u);
    EXPECT_EQ(m.summary_age_overflow_total, 0u);
    EXPECT_EQ(m.summary_negative_age_total, 0u);
}

TEST_F(GcPushTest, DecisionAgeUsesCurrentTermAndNonemptyInput) {
    config.summary_report_interval_ms = 50;
    config.max_snapshot_age_ms = 100;
    config.eviction_check_interval_ms = 2000;
    Create();
    ASSERT_TRUE(gc->TickElectionOnce());
    clock.Advance(3s);
    EXPECT_FALSE(gc->RunLeaderDecisionOnce());
    EXPECT_EQ(gc->MetricsSnapshot().decision_age_ms, 3000u);

    HeatSummary report{.leader_term = gc->LeaderTerm(),
                       .target_epoch = kEpochA,
                       .server_id = "b",
                       .server_epoch = kEpochB,
                       .report_seq = 1,
                       .group_size = config.group_size};
    ASSERT_EQ(gc->HandleReportBucketSummary({}, report).status, ErrorCode::OK);
    ASSERT_TRUE(gc->RunLeaderDecisionOnce());  // No push required.
    EXPECT_EQ(gc->MetricsSnapshot().decision_age_ms, 0u);
    clock.Advance(4s);
    ASSERT_TRUE(gc->TickElectionOnce());       // Renewal is not a new term.
    ASSERT_TRUE(gc->RunLeaderDecisionOnce());  // All reports expired.
    auto m = gc->MetricsSnapshot();
    EXPECT_EQ(m.decision_age_ms, 4000u);
    EXPECT_EQ(m.decision_interval_ms, 2000u);
    EXPECT_EQ(m.coverage.expired, 1u);
    members.clear();
    clock.Advance(1s);
    EXPECT_FALSE(gc->RunLeaderDecisionOnce());
    EXPECT_EQ(gc->MetricsSnapshot().decision_age_ms, 5000u);
    renew = false;
    EXPECT_FALSE(gc->TickElectionOnce());
    ASSERT_TRUE(gc->TickElectionOnce());
    EXPECT_EQ(gc->MetricsSnapshot().decision_age_ms, 0u);
}

TEST_F(GcPushTest, CoverageDistinguishesNeverReportedAndExpired) {
    config.summary_report_interval_ms = 50;
    config.max_snapshot_age_ms = 100;
    members.push_back({"c", kEpochC, true});
    Create();
    ASSERT_TRUE(gc->TickElectionOnce());
    ASSERT_TRUE(Report(members.front()));
    EXPECT_FALSE(gc->RunLeaderDecisionOnce());
    auto snapshot = gc->MetricsSnapshot();
    EXPECT_EQ(snapshot.coverage.online, 2u);
    EXPECT_EQ(snapshot.coverage.missing, 1u);
    EXPECT_EQ(snapshot.coverage.expired, 0u);
    EXPECT_FALSE(snapshot.decision);
    clock.Advance(100ms);
    EXPECT_EQ(gc->MetricsSnapshot().coverage.expired, 0u);
    clock.Advance(1ms);
    EXPECT_FALSE(gc->RunLeaderDecisionOnce());
    snapshot = gc->MetricsSnapshot();
    EXPECT_EQ(snapshot.coverage.missing, 1u);
    EXPECT_EQ(snapshot.coverage.expired, 1u);
    EXPECT_FALSE(snapshot.decision);
    ASSERT_TRUE(Report(members.front(), 2));
    EXPECT_EQ(gc->MetricsSnapshot().coverage.expired, 0u);
}

TEST_F(GcPushTest, NoCandidatesStillPublishShortfallUntilTermChange) {
    Create();
    ASSERT_TRUE(gc->TickElectionOnce());
    HeatSummary report{.leader_term = gc->LeaderTerm(),
                       .target_epoch = kEpochA,
                       .server_id = "b",
                       .server_epoch = kEpochB,
                       .report_seq = 1,
                       .group_size = config.group_size,
                       .active_count = 23};
    ASSERT_EQ(gc->HandleReportBucketSummary({}, report).status, ErrorCode::OK);
    ASSERT_TRUE(gc->RunLeaderDecisionOnce());
    auto snapshot = gc->MetricsSnapshot();
    ASSERT_TRUE(snapshot.decision);
    EXPECT_EQ(snapshot.high_watermark, 0u);
    EXPECT_EQ(snapshot.decision->policy.shortfall, 23u);
    EXPECT_EQ(snapshot.decision->policy.ordinary_target, 0u);
    EXPECT_EQ(snapshot.policies_sent_total, 0u);
    ASSERT_TRUE(gc->RunLeaderDecisionOnce());
    EXPECT_EQ(gc->MetricsSnapshot().decision->reused, 1u);
    renew = false;
    EXPECT_FALSE(gc->TickElectionOnce());
    EXPECT_FALSE(gc->MetricsSnapshot().decision);
    ASSERT_TRUE(gc->TickElectionOnce());
    EXPECT_FALSE(gc->MetricsSnapshot().decision);
}

TEST_F(GcPushTest, SlowOwnerDoesNotHoldDecisionOrHealthyPeer) {
    config.gc_push_threads = 2;
    config.gc_push_queue_size = 2;
    members.push_back({"c", kEpochC, true});
    std::atomic<bool> healthy{false};
    hooks.send_policy = [&](const auto& target, const auto& req,
                            const auto& can_send) {
        EXPECT_TRUE(can_send());
        ++calls;
        EXPECT_EQ(req.leader_term, 1u);
        EXPECT_EQ(req.round_id, 1u);
        if (target == "b") {
            EXPECT_EQ(req.report_seq, 5u);
            EXPECT_EQ(req.target_epoch, kEpochB);
            pause.Hold();
            return ApplyEvictionPolicyResponse{ErrorCode::DFS_NETWORK_TIMEOUT};
        }
        EXPECT_EQ(target, "c");
        EXPECT_EQ(req.report_seq, 9u);
        EXPECT_EQ(req.target_epoch, kEpochC);
        healthy = true;
        return ApplyEvictionPolicyResponse{ErrorCode::OK};
    };
    Create();
    ASSERT_TRUE(gc->TickElectionOnce());
    ASSERT_TRUE(Report(members[0], 5));
    ASSERT_TRUE(Report(members[1], 9));
    ASSERT_TRUE(gc->RunLeaderDecisionOnce());
    EXPECT_TRUE(WaitFor([&] { return healthy && pause.entered; }));
    EXPECT_TRUE(gc->TickElectionOnce());
    pause.release.set_value();
    ASSERT_TRUE(WaitFor(
        [&] { return gc->MetricsSnapshot().policies_completed_total == 2; }));
    EXPECT_EQ(calls, 2);
    EXPECT_EQ(gc->MetricsSnapshot().policies_failed_total, 1u);
    EXPECT_EQ(gc->MetricsSnapshot().policies_timed_out_total, 1u);
}

TEST_F(GcPushTest, FullQueueAndExpiredReportNeverReachPeer) {
    config.summary_report_interval_ms = 50;
    config.max_snapshot_age_ms = 100;
    ASSERT_TRUE(BeginBlockedPush());
    clock.Advance(80ms);
    ASSERT_TRUE(gc->RunLeaderDecisionOnce());
    ASSERT_TRUE(gc->RunLeaderDecisionOnce());
    EXPECT_EQ(gc->MetricsSnapshot().policies_dropped_total, 1u);
    clock.Advance(21ms);
    pause.release.set_value();
    EXPECT_TRUE(WaitFor(
        [&] { return gc->MetricsSnapshot().policies_expired_total == 1; }));
    EXPECT_EQ(calls, 1);
}

TEST_F(GcPushTest, ReElectionDropsOldQueueAndKeepsNewTermReports) {
    ASSERT_TRUE(BeginBlockedPush());
    ASSERT_TRUE(gc->RunLeaderDecisionOnce());
    renew = false;
    EXPECT_FALSE(gc->TickElectionOnce());
    ASSERT_TRUE(gc->TickElectionOnce());
    EXPECT_EQ(gc->LeaderTerm(), 2u);
    EXPECT_FALSE(gc->RunLeaderDecisionOnce());
    pause.release.set_value();
    ASSERT_TRUE(WaitFor(
        [&] { return gc->MetricsSnapshot().policies_dropped_total == 1; }));
    EXPECT_EQ(calls, 1);
    ASSERT_TRUE(Report(members.front(), 2));
    ASSERT_TRUE(gc->RunLeaderDecisionOnce());
    EXPECT_TRUE(WaitFor(
        [&] { return gc->MetricsSnapshot().policies_completed_total == 2; }));
    EXPECT_EQ(calls, 2);
}

TEST_F(GcPushTest, StopCancelsPendingAndJoinsInFlight) {
    ASSERT_TRUE(BeginBlockedPush());
    ASSERT_TRUE(gc->RunLeaderDecisionOnce());
    auto stop = std::async(std::launch::async, [&] { gc->Stop(); });
    EXPECT_TRUE(WaitFor([&] { return !gc->IsLeader(); }));
    EXPECT_EQ(stop.wait_for(0ms), std::future_status::timeout);
    pause.release.set_value();
    stop.get();
    EXPECT_EQ(calls, 1);
    EXPECT_EQ(gc->MetricsSnapshot().policies_dropped_total, 1u);
    EXPECT_FALSE(gc->RunLeaderDecisionOnce());
}

TEST_F(GcPushTest, LateRenewalCannotReviveAnExpiredTerm) {
    hooks.renew_leader = [&](uint64_t t) {
        pause.Hold();
        return GcLeaderLease{t, 15s};
    };
    Create();
    ASSERT_TRUE(gc->TickElectionOnce());
    clock.Advance(11s);
    auto result =
        std::async(std::launch::async, [&] { return gc->TickElectionOnce(); });
    EXPECT_TRUE(WaitFor([&] { return pause.entered.load(); }));
    clock.Advance(1s);
    EXPECT_FALSE(gc->IsLeader());
    EXPECT_FALSE(gc->RunLeaderDecisionOnce());
    pause.release.set_value();
    EXPECT_FALSE(result.get());
    EXPECT_TRUE(gc->TickElectionOnce());
    EXPECT_EQ(gc->LeaderTerm(), 2u);
}

TEST_F(GcPushTest, SlowMembershipReadDoesNotBlockRenewal) {
    config.keepalive_interval_ms = 20;
    config.summary_report_interval_ms = 20;
    hooks.list_online_members = [&](auto& out) {
        pause.Hold();
        out = {{"a", kEpochA, true}};
        return true;
    };
    Create();
    ASSERT_EQ(gc->Start(), ErrorCode::OK);
    ASSERT_TRUE(WaitFor([&] { return pause.entered.load(); }));
    const auto before = renewals.load();
    EXPECT_TRUE(WaitFor([&] { return renewals > before; }));
    pause.release.set_value();
    gc->Stop();
}

TEST_F(GcPushTest, AllThreeSchedulersAdvanceDuringBlockedPush) {
    config.keepalive_interval_ms = 20;
    config.summary_report_interval_ms = 20;
    config.eviction_check_interval_ms = 30;
    config.gc_push_queue_size = 2;
    members.push_back({"a", kEpochA, true});
    Create();
    ASSERT_EQ(gc->Start(), ErrorCode::OK);
    ASSERT_TRUE(WaitFor([&] { return gc->IsLeader(); }));
    ASSERT_TRUE(Report(members.front()));
    ASSERT_TRUE(WaitFor([&] { return pause.entered.load(); }));
    const auto before = gc->MetricsSnapshot();
    const auto renewed = renewals.load();
    EXPECT_TRUE(WaitFor([&] {
        const auto after = gc->MetricsSnapshot();
        return after.reports_sent_total > before.reports_sent_total &&
               after.rounds_computed_total > before.rounds_computed_total &&
               renewals > renewed;
    }));
    pause.release.set_value();
    gc->Stop();
}

TEST_F(GcPushTest, LiveQuotaAgesThroughDiscoveryFailures) {
    config.max_cluster_buckets.reset();
    config.runtime = std::make_shared<RuntimeConfig>(config);
    hooks.list_online_members = [](auto&) { return false; };
    Create();
    ASSERT_TRUE(gc->TickElectionOnce());
    clock.Advance(5s);
    auto next = config.Current();
    next.max_cluster_buckets = 123;
    config.runtime->Publish(std::make_shared<const ServerConfig>(next));
    ASSERT_TRUE(gc->TickElectionOnce());
    EXPECT_FALSE(gc->RunLeaderDecisionOnce());
    clock.Advance(5s);
    ASSERT_TRUE(gc->TickElectionOnce());
    EXPECT_EQ(gc->MetricsSnapshot().decision_age_ms, 5000u);
}

TEST_F(GcPushTest, LiveQuotaStartsPushWithoutReelection) {
    config.max_cluster_buckets.reset();
    config.runtime = std::make_shared<RuntimeConfig>(config);
    hooks.send_policy = [&](const auto&, const auto&, const auto&) {
        ++calls;
        return ApplyEvictionPolicyResponse{ErrorCode::OK};
    };
    Create();
    ASSERT_TRUE(gc->TickElectionOnce());
    const auto term = gc->LeaderTerm();
    ASSERT_TRUE(Report(members.front()));
    ASSERT_TRUE(gc->RunLeaderDecisionOnce());
    EXPECT_FALSE(gc->MetricsSnapshot().high_watermark);
    EXPECT_EQ(calls, 0);

    auto next = config.Current();
    next.max_cluster_buckets = 0;
    next.eviction_check_interval_ms = 4321;
    config.runtime->Publish(std::make_shared<const ServerConfig>(next));
    ASSERT_TRUE(gc->RunLeaderDecisionOnce());
    ASSERT_TRUE(WaitFor([&] { return calls == 1; }));
    EXPECT_EQ(gc->LeaderTerm(), term);
    EXPECT_EQ(gc->MetricsSnapshot().decision_interval_ms, 4321u);
    EXPECT_EQ(gc->MetricsSnapshot().high_watermark, 0u);

    next.max_cluster_buckets.reset();
    config.runtime->Publish(std::make_shared<const ServerConfig>(next));
    EXPECT_FALSE(gc->MetricsSnapshot().decision);
    ASSERT_TRUE(gc->RunLeaderDecisionOnce());
    gc->Stop();
    EXPECT_EQ(calls, 1);
}

TEST_F(GcPushTest, LiveQuotaUpdatesBothLimitsAndCountsOfflineBuckets) {
    config.max_cluster_buckets = 100;
    config.runtime = std::make_shared<RuntimeConfig>(config);
    hooks.offline_uncleaned_buckets = [] { return 49u; };
    Create();
    ASSERT_TRUE(gc->TickElectionOnce());
    HeatSummary report{.leader_term = gc->LeaderTerm(),
                       .target_epoch = kEpochA,
                       .server_id = "b",
                       .server_epoch = kEpochB,
                       .report_seq = 1,
                       .group_size = config.group_size,
                       .active_count = 1};
    ASSERT_EQ(gc->HandleReportBucketSummary({}, report).status, ErrorCode::OK);
    ASSERT_TRUE(gc->RunLeaderDecisionOnce());
    auto metrics = gc->MetricsSnapshot();
    ASSERT_TRUE(metrics.decision);
    EXPECT_EQ(metrics.max_cluster_buckets, 100u);
    EXPECT_EQ(metrics.round_eviction_buckets, 50u);
    EXPECT_EQ(metrics.high_watermark, 50u);
    EXPECT_EQ(metrics.decision->policy.total_count, 50u);
    EXPECT_EQ(metrics.decision->policy.reclaiming_count, 49u);
    EXPECT_TRUE(metrics.decision->policy.reclaim_throttled);
    EXPECT_EQ(metrics.decision->policy.deficit, 1u);

    auto next = config.Current();
    next.gc_eviction_ratio_pct = 10;
    config.runtime->Publish(std::make_shared<const ServerConfig>(next));
    EXPECT_FALSE(gc->MetricsSnapshot().decision);
    ASSERT_TRUE(gc->RunLeaderDecisionOnce());
    metrics = gc->MetricsSnapshot();
    ASSERT_TRUE(metrics.decision);
    EXPECT_EQ(metrics.round_eviction_buckets, 10u);
    EXPECT_TRUE(metrics.decision->policy.reclaim_throttled);
    EXPECT_EQ(metrics.decision->policy.deficit, 0u);
    EXPECT_EQ(metrics.decision->policy.shortfall, 0u);

    next.gc_high_watermark_pct = 51;
    config.runtime->Publish(std::make_shared<const ServerConfig>(next));
    EXPECT_FALSE(gc->MetricsSnapshot().decision);
    ASSERT_TRUE(gc->TickElectionOnce());
    ASSERT_TRUE(gc->RunLeaderDecisionOnce());
    metrics = gc->MetricsSnapshot();
    ASSERT_TRUE(metrics.decision);
    EXPECT_EQ(metrics.high_watermark, 51u);
    EXPECT_FALSE(metrics.decision->policy.reclaim_throttled);
    EXPECT_EQ(metrics.decision->policy.deficit, 0u);
}

TEST_F(GcPushTest, UnconfiguredQuotaNeverSends) {
    config.max_cluster_buckets.reset();
    Create();
    ASSERT_TRUE(gc->TickElectionOnce());
    ASSERT_TRUE(Report(members.front()));
    EXPECT_TRUE(gc->RunLeaderDecisionOnce());
    gc->Stop();
    EXPECT_EQ(calls, 0);
    EXPECT_EQ(gc->MetricsSnapshot().policies_dropped_total, 0u);
}

TEST_F(GcPushTest, LocalPolicyRunsOffDecisionThread) {
    members = {{"a", kEpochA, true}};
    hooks.on_policy_round = [&](const auto& event) {
        EXPECT_EQ(event.status, ErrorCode::OK);
        EXPECT_EQ(event.retired_count, 1u);
        pause.Hold();
    };
    ASSERT_EQ(reclaim.Start(), ErrorCode::OK);
    ASSERT_TRUE(table.RegisterActive(1, kBucketCapacity, 100));
    ASSERT_TRUE(table.Seal(1, 100, clock.Now(), false));
    clock.Advance(34s);
    Create();
    ASSERT_TRUE(gc->TickElectionOnce());
    ASSERT_TRUE(gc->ReportSummaryOnce());
    ASSERT_TRUE(gc->RunLeaderDecisionOnce());
    EXPECT_TRUE(WaitFor([&] { return pause.entered.load(); }));
    EXPECT_TRUE(gc->TickElectionOnce());
    pause.release.set_value();
    gc->Stop();
    EXPECT_EQ(calls, 0);
    EXPECT_EQ(gc->MetricsSnapshot().policies_completed_total, 1u);
}

TEST_F(GcPushTest, NoRetirementAfterStepDownBeforeNextReport) {
    members = {{"a", kEpochA, true}};
    ASSERT_TRUE(table.RegisterActive(1, kBucketCapacity, 100));
    ASSERT_TRUE(table.Seal(1, 100, clock.Now(), false));
    clock.Advance(34s);
    Create();
    ASSERT_TRUE(gc->TickElectionOnce());
    ASSERT_TRUE(gc->ReportSummaryOnce());
    renew = false;
    EXPECT_FALSE(gc->TickElectionOnce());
    const ApplyEvictionPolicyRequest old{
        1, 1, kEpochA, 1, 15000, OrdinaryMode::ALL, std::nullopt};
    EXPECT_EQ(gc->HandleApplyEvictionPolicy({}, old).status,
              ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    EXPECT_EQ(table.Find(1)->State(), LocalBucketState::SEALED);
    // Loss of GC leadership alone does not stop local self-protection.
    RetireRequest local;
    local.now_mono = clock.Now();
    EXPECT_EQ(table.TryRetire(1, local), RetireResult::kRetired);
}

TEST_F(GcPushTest, RecheckRemoteLeaderEvenWithFreshFrozenSnapshot) {
    std::optional<GcLeaderInfo> leader = GcLeaderInfo{7, "b", kEpochB};
    hooks.get_leader = [&] { return leader; };
    hooks.send_report = [](const auto&, const auto& report) {
        return ReportBucketSummaryResponse{ErrorCode::OK, report.leader_term};
    };
    ASSERT_TRUE(table.RegisterActive(1, kBucketCapacity, 100));
    ASSERT_TRUE(table.Seal(1, 100, clock.Now(), false));
    clock.Advance(34s);
    Create();
    ASSERT_TRUE(gc->ReportSummaryOnce());
    const ApplyEvictionPolicyRequest old{
        7, 1, kEpochA, 1, 15000, OrdinaryMode::ALL, std::nullopt};
    leader = std::nullopt;
    EXPECT_NE(gc->HandleApplyEvictionPolicy({}, old).status, ErrorCode::OK);
    leader = GcLeaderInfo{8, "c", kEpochC};
    EXPECT_NE(gc->HandleApplyEvictionPolicy({}, old).status, ErrorCode::OK);
    EXPECT_EQ(table.Find(1)->State(), LocalBucketState::SEALED);
}

TEST_F(GcPushTest, LossBeforeFinalBucketTransitionVetoesRetirement) {
    ASSERT_TRUE(table.RegisterActive(1, kBucketCapacity, 100));
    ASSERT_TRUE(table.Seal(1, 100, clock.Now(), false));
    clock.Advance(34s);
    Create();
    ASSERT_TRUE(gc->TickElectionOnce());
    RetireRequest req;
    req.now_mono = clock.Now();
    req.lock_authorization = [&] {
        pause.Hold();
        return gc->LockLeadership(1);
    };
    const auto retire = [&] { return table.TryRetire(1, req); };
    auto retiring = std::async(std::launch::async, retire);
    EXPECT_TRUE(WaitFor([&] { return pause.entered.load(); }));
    renew = false;
    EXPECT_FALSE(gc->TickElectionOnce());
    pause.release.set_value();
    EXPECT_EQ(retiring.get(), RetireResult::kUnauthorized);
    EXPECT_EQ(table.Find(1)->State(), LocalBucketState::SEALED);
}

TEST_F(GcPushTest, LateGrantAndShortConfirmedTtlAreFenced) {
    hooks.try_acquire_leader = [&](const auto&, const auto&) {
        if (term == 0) clock.Advance(2s);
        return GcLeaderLease{++term, 5s};
    };
    Create();
    EXPECT_FALSE(gc->TickElectionOnce());
    ASSERT_TRUE(gc->TickElectionOnce());
    clock.Advance(1999ms);
    EXPECT_TRUE(gc->IsLeader());
    clock.Advance(1ms);
    EXPECT_FALSE(gc->IsLeader());
}

TEST(GcCoordinatorTest,
     FixedPolicyRejectsStaleTermWrongEpochExpiredDuplicateAndSkipsHeated) {
    BucketSlabPool slabs;
    LocalBucketTable table(slabs);
    ObjectIndex index(table, 16);
    FakeClock clock;
    FakeCluster cluster;
    auto config = MakeTestConfig(/*max_buckets=*/2);

    LocalReclaimExecutor reclaim(
        config, kEpochA, table, index,
        {.unlink_bucket_file =
             [](const BucketKey&) { return BucketUnlinkResult::kUnlinked; },
         .now_mono = [&] { return clock.Now(); }});
    ASSERT_EQ(reclaim.Start(), ErrorCode::OK);

    // Register 4 sealed buckets past 33s:
    // 1: low-util (valid=4096)
    // 2: normal, cold (hit=100) -> will heat up before Apply -> must skip!
    // 3: normal, cold (hit=105) -> will be retired -> must retire!
    // 4: normal, already retired before Apply -> must skip without replacing!
    for (uint32_t id = 1; id <= 4; ++id) {
        auto b = table.RegisterActive(id, kBucketCapacity, 100);
        ASSERT_NE(b, nullptr);
        b->AddValidBytes(id == 1 ? 4096 : 48000);
        b->TouchHit(100 + (id - 1) * 5);
        ASSERT_TRUE(table.Seal(id, 100, clock.Now(), false));
    }
    clock.Advance(34000ms);

    cluster.SetMembers({{"10.0.0.1:50051", kEpochA, true}});
    GcCoordinator::Hooks hooks;
    hooks.get_leader = [&] { return cluster.GetLeader(); };
    hooks.try_acquire_leader = [&](const std::string& sid,
                                   const ServerEpoch& ep) {
        return cluster.TryAcquire(sid, ep);
    };
    hooks.renew_leader = [&](uint64_t term) {
        return cluster.Renew(kEpochA, term);
    };
    hooks.release_leader = [&] { cluster.Release(kEpochA); };
    hooks.list_online_members = [&](std::vector<GcOnlineMember>& out) {
        return cluster.ListMembers(out);
    };
    hooks.now_unix_s = [&] { return clock.NowUnix(); };
    hooks.now_mono = [&] { return clock.Now(); };

    GcCoordinator coord(config, "10.0.0.1:50051", kEpochA, table, reclaim,
                        std::move(hooks));
    ASSERT_TRUE(coord.TickElectionOnce());
    const uint64_t term = coord.LeaderTerm();
    ASSERT_EQ(term, 1u);
    ASSERT_TRUE(coord.ReportSummaryOnce());

    // Simulate heat-up on bucket 2 and concurrent self-eviction on bucket 4
    // after snapshot seq=1 was frozen.
    table.Find(2)->TouchHit(9999);
    RetireRequest self_req;
    self_req.allow_active = false;
    self_req.check_submission_protection = true;
    self_req.now_mono = clock.Now();
    ASSERT_EQ(table.TryRetire(4, self_req), RetireResult::kRetired);

    RpcCallContext ctx{clock.Now(), Clock::time_point::max(), 0};

    // Wrong target epoch -> rejected.
    ApplyEvictionPolicyRequest wrong_epoch{
        term, 1, kEpochB, 1, 15000, OrdinaryMode::ALL, std::nullopt};
    EXPECT_EQ(coord.HandleApplyEvictionPolicy(ctx, wrong_epoch).status,
              ErrorCode::INVALID_PARAMS);

    // Stale term -> rejected.
    ApplyEvictionPolicyRequest stale_term{
        term + 9, 1, kEpochA, 1, 15000, OrdinaryMode::ALL, std::nullopt};
    EXPECT_EQ(coord.HandleApplyEvictionPolicy(ctx, stale_term).status,
              ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);

    // Valid round 1 selecting ordinary ALL (1, 2, 3, 4):
    // 1 and 3 retire; 2 skips (heated); 4 skips (already retiring).
    ApplyEvictionPolicyRequest valid_req{
        term, 1, kEpochA, 1, 15000, OrdinaryMode::ALL, std::nullopt};
    auto resp = coord.HandleApplyEvictionPolicy(ctx, valid_req);
    EXPECT_EQ(resp.status, ErrorCode::OK);
    EXPECT_EQ(resp.selected_count, 4u);
    EXPECT_EQ(resp.retired_count, 2u);
    EXPECT_EQ(resp.skipped_count, 2u);
    EXPECT_EQ(table.Find(1)->State(), LocalBucketState::RETIRING);
    EXPECT_EQ(table.Find(2)->State(), LocalBucketState::SEALED);
    EXPECT_EQ(table.Find(3)->State(), LocalBucketState::RETIRING);

    // Duplicate round 1 -> rejected without re-executing.
    auto dup = coord.HandleApplyEvictionPolicy(ctx, valid_req);
    EXPECT_EQ(dup.status, ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);

    // Expired snapshot (> 15000 ms) -> rejected.
    clock.Advance(16000ms);
    ApplyEvictionPolicyRequest expired_req{
        term, 2, kEpochA, 1, 15000, OrdinaryMode::ALL, std::nullopt};
    EXPECT_EQ(coord.HandleApplyEvictionPolicy(ctx, expired_req).status,
              ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);

    reclaim.Stop();
}

TEST(GcCoordinatorTest, ThreeNodeElectionFailoverAndStatelessEndToEndRound) {
    FakeClock clock;
    FakeCluster cluster;
    auto config = MakeTestConfig(/*max_buckets=*/8);
    config.gc_high_watermark_pct = 25;   // H = 2
    config.gc_eviction_ratio_pct = 50;   // K = 4 per round

    struct Node {
        std::string server_id;
        ServerEpoch epoch;
        BucketSlabPool slabs;
        LocalBucketTable table{slabs};
        ObjectIndex index{table, 16};
        std::unique_ptr<LocalReclaimExecutor> reclaim;
        std::unique_ptr<GcCoordinator> gc;
        std::unique_ptr<RpcServer> rpc;
        std::atomic<int> acquired_events{0};
        std::atomic<int> lost_events{0};
    };

    std::vector<std::unique_ptr<Node>> nodes;
    const std::vector<ServerEpoch> epochs = {kEpochA, kEpochB, kEpochC};
    std::map<std::string, Node*> by_addr;

    for (size_t i = 0; i < 3; ++i) {
        auto node = std::make_unique<Node>();
        node->epoch = epochs[i];
        node->reclaim = std::make_unique<LocalReclaimExecutor>(
            config, node->epoch, node->table, node->index,
            LocalReclaimExecutor::Hooks{
                .unlink_bucket_file =
                    [](const BucketKey&) {
                        return BucketUnlinkResult::kUnlinked;
                    },
                .now_mono = [&] { return clock.Now(); }});
        ASSERT_EQ(node->reclaim->Start(), ErrorCode::OK);

        // Give each node 2 sealed normal buckets past 33s (total = 6 > H = 2).
        for (uint32_t b = 1; b <= 2; ++b) {
            auto lb = node->table.RegisterActive(b, kBucketCapacity, 100);
            lb->AddValidBytes(48000);
            lb->TouchHit(100 + static_cast<uint64_t>(i * 10 + b));
            ASSERT_TRUE(node->table.Seal(b, 100, clock.Now(), false));
        }

        Node* raw = node.get();
        RpcServiceHandlers handlers;
        handlers.report_bucket_summary =
            [raw](const RpcCallContext& ctx,
                  const ReportBucketSummaryRequest& req) {
                return raw->gc->HandleReportBucketSummary(ctx, req);
            };
        handlers.apply_eviction_policy =
            [raw](const RpcCallContext& ctx,
                  const ApplyEvictionPolicyRequest& req) {
                return raw->gc->HandleApplyEvictionPolicy(ctx, req);
            };
        node->rpc = std::make_unique<RpcServer>(
            config, node->epoch, RpcServerOptions{"127.0.0.1", 0},
            std::move(handlers));
        ASSERT_EQ(node->rpc->Start(/*mark_ready=*/true), ErrorCode::OK);
        node->server_id = "127.0.0.1:" + std::to_string(node->rpc->port());
        by_addr[node->server_id] = raw;

        GcCoordinator::Hooks hooks;
        hooks.get_leader = [&] { return cluster.GetLeader(); };
        hooks.try_acquire_leader = [&](const std::string& sid,
                                       const ServerEpoch& ep) {
            return cluster.TryAcquire(sid, ep);
        };
        hooks.renew_leader = [&, ep = node->epoch](uint64_t term) {
            return cluster.Renew(ep, term);
        };
        hooks.release_leader = [&, ep = node->epoch] { cluster.Release(ep); };
        hooks.list_online_members = [&](std::vector<GcOnlineMember>& out) {
            return cluster.ListMembers(out);
        };
        hooks.send_report =
            [](const std::string& addr,
               const ReportBucketSummaryRequest& req)
                -> ReportBucketSummaryResponse {
            const auto pos = addr.rfind(':');
            coro_rpc::coro_rpc_client client;
            auto ec = async_simple::coro::syncAwait(
                client.connect("127.0.0.1", addr.substr(pos + 1)));
            EXPECT_EQ(ec, coro_rpc::errc::ok);
            auto reply = async_simple::coro::syncAwait(
                client.call<&MoonIndexRpcContract::ReportBucketSummary>(req));
            EXPECT_TRUE(reply.has_value());
            return reply.value();
        };
        hooks.send_policy =
            [](const std::string& addr, const ApplyEvictionPolicyRequest& req,
               const auto& can_send) -> ApplyEvictionPolicyResponse {
            EXPECT_TRUE(can_send());
            const auto pos = addr.rfind(':');
            coro_rpc::coro_rpc_client client;
            auto ec = async_simple::coro::syncAwait(
                client.connect("127.0.0.1", addr.substr(pos + 1)));
            EXPECT_EQ(ec, coro_rpc::errc::ok);
            auto reply = async_simple::coro::syncAwait(
                client.call<&MoonIndexRpcContract::ApplyEvictionPolicy>(req));
            EXPECT_TRUE(reply.has_value());
            return reply.value();
        };
        hooks.on_leader_acquired = [raw](uint64_t) {
            ++raw->acquired_events;
        };
        hooks.on_leader_lost = [raw] { ++raw->lost_events; };
        hooks.now_unix_s = [&] { return clock.NowUnix(); };
        hooks.now_mono = [&] { return clock.Now(); };

        node->gc = std::make_unique<GcCoordinator>(
            config, node->server_id, node->epoch, node->table, *node->reclaim,
            std::move(hooks));
        nodes.push_back(std::move(node));
    }

    clock.Advance(34000ms);
    cluster.SetMembers({{nodes[0]->server_id, kEpochA, true},
                        {nodes[1]->server_id, kEpochB, true},
                        {nodes[2]->server_id, kEpochC, true}});

    // Node 0 wins term 1; nodes 1 and 2 stay followers.
    EXPECT_TRUE(nodes[0]->gc->TickElectionOnce());
    EXPECT_FALSE(nodes[1]->gc->TickElectionOnce());
    EXPECT_FALSE(nodes[2]->gc->TickElectionOnce());
    EXPECT_EQ(nodes[0]->gc->LeaderTerm(), 1u);
    EXPECT_EQ(nodes[0]->acquired_events.load(), 1);

    // Before all 3 report, decision waits for initial coverage.
    EXPECT_FALSE(nodes[0]->gc->RunLeaderDecisionOnce());
    for (auto& n : nodes) {
        ASSERT_TRUE(n->gc->ReportSummaryOnce());
    }

    // All 3 reported -> leader computes cutoff (T=6, H=2 -> K=4) over real RPC.
    ASSERT_TRUE(nodes[0]->gc->RunLeaderDecisionOnce());
    ASSERT_TRUE(WaitFor([&] {
        return nodes[0]->gc->MetricsSnapshot().policies_completed_total == 3;
    }));
    uint64_t total_retired = 0;
    for (auto& n : nodes) {
        total_retired += n->gc->MetricsSnapshot().buckets_retired_total;
    }
    EXPECT_GE(total_retired, 2u);

    // Simulate leadership loss on node 0 -> node 0 steps down, node 1 wins
    // term 2 statelessly and collects fresh reports.
    cluster.ForceLoseLeader(kEpochA);
    EXPECT_FALSE(nodes[0]->gc->TickElectionOnce());
    EXPECT_FALSE(nodes[0]->gc->IsLeader());
    EXPECT_EQ(nodes[0]->lost_events.load(), 1);

    cluster.ClearRenewFault();
    EXPECT_TRUE(nodes[1]->gc->TickElectionOnce());
    EXPECT_EQ(nodes[1]->gc->LeaderTerm(), 2u);
    EXPECT_EQ(nodes[1]->acquired_events.load(), 1);

    // Old leader cannot schedule after stepping down.
    EXPECT_FALSE(nodes[0]->gc->RunLeaderDecisionOnce());

    for (auto& n : nodes) {
        ASSERT_TRUE(n->gc->ReportSummaryOnce());
    }
    EXPECT_TRUE(nodes[1]->gc->RunLeaderDecisionOnce());
    if (total_retired < 4) {
        ASSERT_TRUE(WaitFor([&] {
            auto m = nodes[1]->gc->MetricsSnapshot();
            return m.policies_completed_total == 3;
        }));
    }

    for (auto& n : nodes) n->gc->Stop();
    for (auto& n : nodes) {
        n->rpc->Stop();
        n->reclaim->Stop();
    }
}

TEST(GcCoordinatorTest, MaxClusterBucketsEvictsFixedRatioAtHighWatermark) {
    BucketSlabPool slabs;
    LocalBucketTable table(slabs);
    ObjectIndex index(table, 16);
    FakeClock clock;
    FakeCluster cluster;
    auto config = MakeTestConfig(/*max_buckets=*/std::nullopt);
    config.group_size = 1;
    // max=10, high=80% (8 buckets), round=30% (3 buckets).
    config.max_cluster_buckets = 10;
    config.gc_high_watermark_pct = 80;
    config.gc_eviction_ratio_pct = 30;

    LocalReclaimExecutor reclaim(
        config, kEpochA, table, index,
        {.unlink_bucket_file =
             [](const BucketKey&) { return BucketUnlinkResult::kUnlinked; },
         .now_mono = [&] { return clock.Now(); }});
    ASSERT_EQ(reclaim.Start(), ErrorCode::OK);

    // 7 sealed buckets (< 8 high watermark): should not evict.
    for (uint32_t id = 1; id <= 7; ++id) {
        auto b = table.RegisterActive(id, kBucketCapacity, 100);
        ASSERT_NE(b, nullptr);
        b->AddValidBytes(48000);
        b->TouchHit(100 + id);
        ASSERT_TRUE(table.Seal(id, 100, clock.Now(), false));
    }
    clock.Advance(34000ms);

    cluster.SetMembers({{"10.0.0.1:50051", kEpochA, true}});
    GcCoordinator::Hooks hooks;
    hooks.get_leader = [&] { return cluster.GetLeader(); };
    hooks.try_acquire_leader = [&](const std::string& sid,
                                   const ServerEpoch& ep) {
        return cluster.TryAcquire(sid, ep);
    };
    hooks.renew_leader = [&](uint64_t term) {
        return cluster.Renew(kEpochA, term);
    };
    hooks.release_leader = [&] { cluster.Release(kEpochA); };
    hooks.list_online_members = [&](std::vector<GcOnlineMember>& out) {
        return cluster.ListMembers(out);
    };
    hooks.now_unix_s = [&] { return clock.NowUnix(); };
    hooks.now_mono = [&] { return clock.Now(); };

    GcCoordinator coord(config, "10.0.0.1:50051", kEpochA, table, reclaim,
                        std::move(hooks));
    ASSERT_TRUE(coord.TickElectionOnce());
    ASSERT_TRUE(coord.ReportSummaryOnce());
    ASSERT_TRUE(coord.RunLeaderDecisionOnce());
    EXPECT_EQ(coord.MetricsSnapshot().buckets_retired_total, 0u);

    // Add 8th bucket -> reaches high watermark (8) -> evicts fixed ratio (3).
    auto b8 = table.RegisterActive(8, kBucketCapacity, 100);
    ASSERT_NE(b8, nullptr);
    b8->AddValidBytes(48000);
    b8->TouchHit(108);
    ASSERT_TRUE(table.Seal(8, 100, clock.Now(), false));
    for (int i = 0; i < 4; ++i) {
        clock.Advance(9000ms);
        ASSERT_TRUE(coord.TickElectionOnce());
    }

    ASSERT_TRUE(coord.ReportSummaryOnce());
    ASSERT_TRUE(coord.RunLeaderDecisionOnce());
    EXPECT_TRUE(WaitFor([&] {
        return coord.MetricsSnapshot().buckets_retired_total == 3u;
    }));

    coord.Stop();
    reclaim.Stop();
}

TEST(GcCoordinatorTest,
     CountsRetiringCleaningAndOfflineBucketsUntilDiskUnlinkConfirmed) {
    BucketSlabPool slabs;
    LocalBucketTable table(slabs);
    ObjectIndex index(table, 16);
    FakeClock clock;
    FakeCluster cluster;
    auto config = MakeTestConfig(/*max_buckets=*/10);
    config.group_size = 1;
    // max=10, high=80% (8 buckets), round=20% (2 buckets).
    config.gc_high_watermark_pct = 80;
    config.gc_eviction_ratio_pct = 20;

    std::atomic<bool> fail_unlink{true};
    std::atomic<uint64_t> offline_buckets{0};
    LocalReclaimExecutor reclaim(
        config, kEpochA, table, index,
        {.unlink_bucket_file =
             [&](const BucketKey&) {
                 return fail_unlink.load() ? BucketUnlinkResult::kIoError
                                           : BucketUnlinkResult::kUnlinked;
             },
         .now_mono = [&] { return clock.Now(); }});
    ASSERT_EQ(reclaim.Start(), ErrorCode::OK);

    // 5 sealed buckets + 1 RETIRING bucket + 1 CLEANING bucket = 7 online.
    // Precreated bucket 99 must not count toward capacity.
    ASSERT_NE(table.RegisterPrecreated(99, kBucketCapacity), nullptr);
    for (uint32_t id = 1; id <= 7; ++id) {
        auto b = table.RegisterActive(id, kBucketCapacity, 100);
        ASSERT_NE(b, nullptr);
        b->AddValidBytes(48000);
        b->TouchHit(100 + id);
        ASSERT_TRUE(table.Seal(id, 100, clock.Now(), false));
    }
    clock.Advance(34000ms);

    RetireRequest retire_req;
    retire_req.allow_active = false;
    retire_req.check_submission_protection = true;
    retire_req.now_mono = clock.Now();
    ASSERT_EQ(table.TryRetire(6, retire_req), RetireResult::kRetired);
    ASSERT_EQ(table.TryRetire(7, retire_req), RetireResult::kRetired);
    ASSERT_TRUE(table.Find(7)->MarkCleaning());

    cluster.SetMembers({{"10.0.0.1:50051", kEpochA, true}});
    GcCoordinator::Hooks hooks;
    hooks.get_leader = [&] { return cluster.GetLeader(); };
    hooks.try_acquire_leader = [&](const std::string& sid,
                                   const ServerEpoch& ep) {
        return cluster.TryAcquire(sid, ep);
    };
    hooks.renew_leader = [&](uint64_t term) {
        return cluster.Renew(kEpochA, term);
    };
    hooks.release_leader = [&] { cluster.Release(kEpochA); };
    hooks.list_online_members = [&](std::vector<GcOnlineMember>& out) {
        return cluster.ListMembers(out);
    };
    hooks.offline_uncleaned_buckets = [&] { return offline_buckets.load(); };
    hooks.now_unix_s = [&] { return clock.NowUnix(); };
    hooks.now_mono = [&] { return clock.Now(); };

    GcCoordinator coord(config, "10.0.0.1:50051", kEpochA, table, reclaim,
                        std::move(hooks));
    ASSERT_TRUE(coord.TickElectionOnce());

    // 5 sealed + 1 retiring + 1 cleaning + 0 offline = 7 < 8 -> no eviction.
    ASSERT_TRUE(coord.ReportSummaryOnce());
    ASSERT_TRUE(coord.RunLeaderDecisionOnce());
    EXPECT_EQ(coord.MetricsSnapshot().buckets_retired_total, 0u);

    // Add 1 offline uncleaned bucket -> total = 8 >= 8, but reclaiming = 3
    // (1 retiring + 1 cleaning + 1 offline) >= round_eviction (2) -> paused.
    offline_buckets.store(1);
    ASSERT_TRUE(coord.ReportSummaryOnce());
    ASSERT_TRUE(coord.RunLeaderDecisionOnce());
    EXPECT_EQ(coord.MetricsSnapshot().buckets_retired_total, 0u);
    ASSERT_TRUE(coord.MetricsSnapshot().decision.has_value());
    EXPECT_EQ(coord.MetricsSnapshot().decision->policy.total_count, 8u);
    EXPECT_EQ(coord.MetricsSnapshot().decision->policy.reclaiming_count, 3u);
    EXPECT_TRUE(coord.MetricsSnapshot().decision->policy.reclaim_throttled);

    // Confirming unlink on 6 and 7 drops occupied to 6 < 8 (5 sealed + 1
    // offline).
    (void)table.Find(6)->MarkDiskUnlinked();
    (void)table.Find(7)->MarkDiskUnlinked();
    EXPECT_TRUE(table.Find(6)->Snapshot().disk_unlinked);
    EXPECT_TRUE(table.Find(7)->Snapshot().disk_unlinked);
    ASSERT_TRUE(coord.ReportSummaryOnce());
    ASSERT_TRUE(coord.RunLeaderDecisionOnce());
    EXPECT_EQ(coord.MetricsSnapshot().buckets_retired_total, 0u);

    // Add 2 more sealed buckets past 33s protection -> 7 sealed + 1 offline =
    // 8 >= 8; round_eviction (2) minus 1 offline reclaiming -> evicts only 1.
    for (uint32_t id = 8; id <= 9; ++id) {
        auto b = table.RegisterActive(id, kBucketCapacity, 100);
        ASSERT_NE(b, nullptr);
        b->AddValidBytes(48000);
        b->TouchHit(100 + id);
        ASSERT_TRUE(table.Seal(id, 100, clock.Now() - 34000ms, false));
    }
    ASSERT_TRUE(coord.ReportSummaryOnce());
    ASSERT_TRUE(coord.RunLeaderDecisionOnce());
    EXPECT_TRUE(WaitFor([&] {
        return coord.MetricsSnapshot().buckets_retired_total == 1u;
    }));

    // Next round while the newly retired bucket is still unlinked (DFS unlink
    // failing): 6 sealed + 1 retiring + 1 offline = 8, reclaiming = 2 >= 2 ->
    // no runaway second-round eviction.
    ASSERT_TRUE(coord.ReportSummaryOnce());
    ASSERT_TRUE(coord.RunLeaderDecisionOnce());
    EXPECT_EQ(coord.MetricsSnapshot().buckets_retired_total, 1u);
    ASSERT_TRUE(coord.MetricsSnapshot().decision.has_value());
    EXPECT_TRUE(coord.MetricsSnapshot().decision->policy.reclaim_throttled);

    coord.Stop();
    reclaim.Stop();
}

}  // namespace
}  // namespace mooncake::moonindex
