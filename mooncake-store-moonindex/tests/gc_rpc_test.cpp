#include <async_simple/coro/SyncAwait.h>
#include <gtest/gtest.h>
#include <ylt/coro_rpc/coro_rpc_client.hpp>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <utility>

#include "moonindex/gc_reports.h"
#include "moonindex/gc_selection.h"
#include "moonindex/rpc_contract.h"
#include "moonindex/rpc_server.h"

namespace mooncake::moonindex {
namespace {

using async_simple::coro::syncAwait;
using namespace std::chrono_literals;
using Contract = MoonIndexRpcContract;
using Clock = HeatReportCache::Clock;
constexpr uint64_t kTerm = 9;
constexpr uint32_t kAgeMs = 15000;
constexpr auto kApply = &Contract::ApplyEvictionPolicy;

struct Owner {
    explicit Owner(uint8_t id)
        : epoch{0, 0, 0, 0, 0, 0, 0x40, 0, 0x80, 0, 0, 0, 0, 0, 0, id},
          state(epoch, 4, kAgeMs) {}

    std::string Address() const {
        return "127.0.0.1:" + std::to_string(server->port());
    }

    void Add(uint32_t id, uint64_t hit, bool low = false) {
        auto bucket = table.RegisterActive(id, 8192, 60);
        ASSERT_NE(bucket, nullptr);
        ASSERT_TRUE(table.Seal(id, 70, Clock::now() - 40s, low));
        bucket->TouchHit(hit);
    }

    ApplyEvictionPolicyResponse Apply(const ApplyEvictionPolicyRequest& req) {
        LocalEvictionHooks hooks;
        hooks.now = [] { return Clock::now(); };
        hooks.authorized = [] { return true; };
        hooks.try_retire = [this](const FrozenBucket& bucket,
                                  const EvictionCheck&) {
            ++attempts;
            RetireRequest retire;
            retire.max_last_hit_sec = bucket.last_hit_sec;
            return table.TryRetire(bucket.bucket_id, retire);
        };
        return state.Apply(req, hooks);
    }

    const ServerEpoch epoch;
    LocalEvictionState state;
    BucketSlabPool pool;
    LocalBucketTable table{pool, 4};
    std::atomic<uint32_t> attempts{0};
    ApplyEvictionPolicyRequest request;  // Test driver only.
    std::unique_ptr<RpcServer> server;
};

template <auto Method, typename Request>
auto Call(const Owner& owner, const Request& request) {
    coro_rpc::coro_rpc_client client;
    const auto port = std::to_string(owner.server->port());
    const auto ec = syncAwait(client.connect("127.0.0.1", port));
    EXPECT_FALSE(ec) << ec.message();
    return syncAwait(client.call<Method>(request));
}

class GcRpcTest : public testing::Test {
   protected:
    void SetUp() override {
        ServerConfig config;
        config.bucket_capacity = 4ULL << 20;
        config.rpc_io_threads = config.read_pool_threads = 2;
        config.write_lanes_per_server = config.write_end_pool_threads = 1;
        const RpcServerOptions options{"127.0.0.1", 0};
        for (auto* owner : {&a, &b}) {
            ASSERT_EQ(owner->state.AdvanceTerm(kTerm), ErrorCode::OK);
            RpcServiceHandlers handlers;
            if (owner == &a) {
                handlers.report_bucket_summary =
                    [this](const RpcCallContext& ctx, const HeatSummary& req) {
                        std::lock_guard lock(mutex);
                        const auto status = cache.Accept(req, ctx.received_at);
                        return ReportBucketSummaryResponse{status, kTerm};
                    };
            }
            handlers.apply_eviction_policy =
                [owner](const RpcCallContext&,
                        const ApplyEvictionPolicyRequest& req) {
                    return owner->Apply(req);
                };
            owner->server = std::make_unique<RpcServer>(
                config, owner->epoch, options, std::move(handlers));
            ASSERT_EQ(owner->server->Start(true), ErrorCode::OK);
            ASSERT_NE(owner->server->port(), 0u);
        }
        ASSERT_NE(a.server->port(), b.server->port());
        const HeatReportOwner online[]{{a.Address(), a.epoch},
                                       {b.Address(), b.epoch}};
        std::lock_guard lock(mutex);
        ASSERT_EQ(cache.Configure({kTerm, a.epoch}, online), ErrorCode::OK);
    }

    void Publish(Owner& owner, uint64_t seq) {
        HeatSummaryOptions options;
        options.leader_term = kTerm;
        options.target_epoch = a.epoch;
        options.server_id = owner.Address();
        options.server_epoch = owner.epoch;
        options.report_seq = seq;
        options.report_time_s = &owner == &a ? 120 : 125;
        options.frozen_at_mono = Clock::now();
        LocalHeatSnapshot snapshot;
        HeatSummary report;
        const auto buckets = owner.table.SnapshotAll();
        const auto status =
            BuildHeatSummary(buckets, options, report, snapshot);
        ASSERT_EQ(status, ErrorCode::OK);
        ASSERT_EQ(owner.state.Publish(std::move(snapshot)), ErrorCode::OK);
        auto ack = Call<&Contract::ReportBucketSummary>(a, report);
        ASSERT_TRUE(ack.has_value());
        ASSERT_EQ(ack->status, ErrorCode::OK);
        EXPECT_EQ(ack->leader_term, kTerm);
    }

    void Compute(uint64_t high) {
        std::lock_guard lock(mutex);
        const auto status =
            cache.ComputeRound(Clock::now(), kAgeMs, high, round);
        ASSERT_EQ(status, ErrorCode::OK);
        ASSERT_TRUE(round.ready);
        ASSERT_EQ(round.reports.size(), 2u);
    }

    // Bind only after any intervening reports have replaced the cache.
    void Bind(uint64_t round_id) {
        for (const auto& report : round.reports) {
            auto& owner = report->server_epoch == a.epoch ? a : b;
            ASSERT_EQ(report->server_id, owner.Address());
            const auto status = MakeEvictionPolicyRequest(
                round.policy, *report, round_id, kAgeMs, owner.request);
            ASSERT_EQ(status, ErrorCode::OK);
        }
    }

    void Dispatch(Owner& owner, uint32_t selected, uint32_t retired,
                  uint32_t skipped, ErrorCode status = ErrorCode::OK) {
        auto result = Call<kApply>(owner, owner.request);
        ASSERT_TRUE(result.has_value());
        EXPECT_EQ(result->status, status);
        EXPECT_EQ(result->selected_count, selected);
        EXPECT_EQ(result->retired_count, retired);
        EXPECT_EQ(result->skipped_count, skipped);
    }

    // Only the driver initiates RPCs. The mutex serializes the cache with
    // A's control worker, and both servers stop before the cache is freed.
    std::mutex mutex;
    HeatReportCache cache;
    HeatReportRound round;
    Owner a{1};
    Owner b{2};
};

TEST_F(GcRpcTest, CrossOwnerCutoffUsesFrozenVersionsAndRechecksLiveBuckets) {
    for (uint32_t id = 1; id <= 20; ++id) {
        a.Add(id, id <= 16 ? 100 : 110);
        if (id <= 16) b.Add(id, 100);
    }
    Publish(a, 41);
    Publish(b, 57);
    Compute(12);
    ASSERT_EQ(round.policy.ordinary_target, 24u);
    ASSERT_TRUE(round.policy.cutoff);
    EXPECT_EQ(*round.policy.cutoff, (EvictionCutoff{100, b.epoch, 8}));

    a.table.Find(1)->TouchHit(111);
    ASSERT_EQ(b.table.TryRetire(8, {}), RetireResult::kRetired);
    Publish(a, 42);
    Publish(b, 58);
    Bind(1);
    EXPECT_EQ(a.request.report_seq, 41u);
    EXPECT_EQ(b.request.report_seq, 57u);
    EXPECT_EQ(a.request.cutoff, b.request.cutoff);

    // A malformed packet must not consume the valid round or touch a bucket.
    a.request.cutoff.reset();
    Dispatch(a, 0, 0, 0, ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(a.attempts.load(), 0u);
    a.request.cutoff = round.policy.cutoff;
    Dispatch(a, 16, 15, 1);
    Dispatch(b, 8, 7, 1);
    EXPECT_EQ(a.table.Find(1)->State(), LocalBucketState::SEALED);
    EXPECT_EQ(b.table.Find(9)->State(), LocalBucketState::SEALED);

    // 22 retired via policy and one independently. Physical count still
    // includes the 23 unlinked RETIRING buckets, while net target deducts them.
    Publish(a, 43);
    Publish(b, 59);
    Compute(12);
    EXPECT_EQ(round.policy.total_count, 36u);
    EXPECT_EQ(round.policy.reclaiming_count, 23u);
    EXPECT_TRUE(round.policy.reclaim_throttled);
    EXPECT_EQ(round.policy.ordinary_target, 1u);
}

TEST_F(GcRpcTest, PolicySurvivesDiscardedReplyAndDuplicateDelivery) {
    a.Add(1, 110);
    b.Add(1, 100);
    Publish(a, 1);
    Publish(b, 1);
    Compute(1);
    ASSERT_EQ(round.policy.mode, OrdinaryMode::CUTOFF);
    ASSERT_TRUE(round.policy.cutoff);
    Bind(1);
    Dispatch(a, 0, 0, 0);

    // Simulate a lost acknowledgement by discarding B's response before
    // the leader accounts for it. Inject a duplicate of the original RPC.
    ASSERT_TRUE(Call<kApply>(b, b.request).has_value());
    EXPECT_EQ(b.table.Find(1)->State(), LocalBucketState::RETIRING);
    Dispatch(b, 0, 0, 0, ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    EXPECT_EQ(b.attempts.load(), 1u);
    EXPECT_EQ(a.attempts.load(), 0u);

    // Mark B's retired bucket as unlinked so capacity drops to 1.
    (void)b.table.Find(1)->MarkDiskUnlinked();
    ASSERT_TRUE(b.table.Find(1)->Snapshot().disk_unlinked);
    Publish(a, 2);
    Publish(b, 2);
    Compute(1);
    EXPECT_EQ(round.policy.total_count, 1u);
    EXPECT_FALSE(round.policy.ShouldSend());
}

}  // namespace
}  // namespace mooncake::moonindex
