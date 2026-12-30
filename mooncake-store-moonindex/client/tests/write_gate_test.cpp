#include <gtest/gtest.h>

#include <atomic>
#include <future>
#include <utility>
#include <vector>

#include "client_metric.h"
#include "moonindex/write_gate.h"
#include "../tools/dfs_client.h"

namespace mooncake::moonindex {
namespace {

using E = mooncake::ErrorCode;
using namespace std::chrono_literals;
constexpr UUID a{1, 1}, b{2, 2}, newer{3, 3};
const Member first{"10.0.0.1:50051", ServerEpochBytes(a), Member::READY};
const Member second{"10.0.0.2:50051", ServerEpochBytes(b), Member::READY};
const ChannelContext caller{{8, 8}, {4096, 4096}};

class PingChannel final : public tools::ForwardingChannel {
   public:
    PingChannel() : ForwardingChannel(nullptr) {}
    bool on = true;
    std::atomic<int> probes{0};
    std::function<void(bool)> respond;

    AsyncChannel* Async() noexcept override { return on ? this : nullptr; }
    void SubmitPing(Deadline, ChannelContext, UUID id,
                    std::function<void(bool)> done) override {
        EXPECT_EQ(id, a);
        ++probes;
        respond = std::move(done);
    }
    BatchReply<void> BatchPutEndV2(Deadline, const ChannelContext&,
                                   const std::vector<ObjectMetaV2>&,
                                   ReplicaType, const std::string&,
                                   const UUID&) override {
        return tl::unexpected(RpcFailure::InvalidResponse);
    }
    BatchReply<void> BatchPutRevokeV2(Deadline, const ChannelContext&,
                                      const std::vector<RevokeObjectMetaV2>&,
                                      ReplicaType, const std::string&,
                                      const UUID&) override {
        return tl::unexpected(RpcFailure::InvalidResponse);
    }
};

class Gate : public ::testing::Test {
   protected:
    Deadline now{};
    std::shared_ptr<PingChannel> peer = std::make_shared<PingChannel>();
    std::shared_ptr<ServerRouter> router = std::make_shared<ServerRouter>(
        [this](const Member&) { return peer; }, [this] { return now; }, 250ms);
    ServerRouter::Handle left, right;
    std::shared_ptr<WriteGate> gate;

    auto MakeGate(WriteLimits limits = {}, uint32_t timeout = 3000) {
        return std::make_shared<WriteGate>(router, caller, timeout, limits,
                                           [this] { return now; });
    }

    void SetUp() override {
        router->Update({first, second});
        left = router->FindOwner(a);
        right = router->FindOwner(b);
        gate = MakeGate();
    }

    void TearDown() override {
        if (peer->respond) std::exchange(peer->respond, {})(false);
    }

    auto Begin(WriteBatch& batch) {
        auto permit = batch.Reserve(left, {"x"}).value();
        batch.Started(permit, a, {});
        return permit->Begin();
    }
};

TEST_F(Gate, ThrottleReasonsSeparateLimitsFromSlowRecovery) {
    auto context = caller;
    context.metrics = std::make_shared<ClientMetric>();
    const WriteLimits limits{.owner_groups = 1, .client_groups = 1};
    auto measured = std::make_shared<WriteGate>(router, context, 3000, limits,
                                                [this] { return now; });
    WriteBatch pending(measured), next(measured);
    auto end = Begin(pending);
    EXPECT_EQ(next.Reserve(left, {"x"}).error(), E::NO_AVAILABLE_HANDLE);
    EXPECT_EQ(next.Reserve(right, {"y"}).error(), E::NO_AVAILABLE_HANDLE);
    now += 1s;
    EXPECT_TRUE(next.Blocked(left));
    end->Finish({});
    EXPECT_FALSE(next.Reserve(left, {"x"}));
    auto& counts = context.metrics->dfs_metric.moonindex_throttled;
    for (auto reason :
         {"owner_budget", "client_budget", "write_slow", "write_recovery"}) {
        EXPECT_EQ(counts.value({"MoonIndex.BatchPutStart", reason}), 1)
            << reason;
    }
}

TEST_F(Gate, HeldEndClosesOnlyOriginalOwnerBeforeTimeout) {
    WriteBatch pending(gate), queued(gate), next(gate);
    auto end = Begin(pending);
    auto permit = queued.Reserve(left, {"y"}).value();
    queued.Started(permit, a, {});
    now += 999ms;
    EXPECT_TRUE(queued.Allowed(a));
    now += 1ms;
    EXPECT_FALSE(queued.Allowed(a));
    EXPECT_EQ(next.Reserve(left, {"z"}).error(), E::DFS_SERVICE_UNAVAILABLE);
    EXPECT_TRUE(next.Reserve(right, {"z"}));
    EXPECT_FALSE(router->Blocked(left));
    now += 500ms;
    EXPECT_TRUE(next.Blocked(left));
    EXPECT_FALSE(next.Reserve(left, {"z"}));
    EXPECT_EQ(peer->probes, 0);
    // An allocated but now suppressed item must still be able to revoke.
    auto undo = permit->Begin();
    undo->Finish({});
    end->Finish({});
    EXPECT_FALSE(queued.Allowed(a));
    EXPECT_FALSE(next.Blocked(left));
    EXPECT_FALSE(next.Reserve(left, {"z"}));
    ASSERT_EQ(peer->probes, 1);
    std::exchange(peer->respond, {})(true);
    EXPECT_FALSE(queued.Allowed(a));
    EXPECT_TRUE(next.Reserve(left, {"trial"}));
}

TEST_F(Gate, LateFailureCannotInvalidateSuccessfulTrial) {
    WriteBatch pending(gate);
    auto old = Begin(pending);
    auto end = pending.Find(a)->Begin();
    end->Finish(RpcFailure::Disconnected);
    now += 250ms;
    WriteBatch next(gate);
    EXPECT_FALSE(next.Reserve(left, {"z"}));
    EXPECT_TRUE(next.Blocked(left));
    EXPECT_FALSE(next.Reserve(left, {"z"}));
    ASSERT_EQ(peer->probes, 1);
    std::exchange(peer->respond, {})(true);
    {
        WriteBatch trial(gate);
        auto active = Begin(trial);
        EXPECT_TRUE(trial.Allowed(a));
        EXPECT_FALSE(next.Reserve(left, {"z"}));
        active->Finish({});
    }
    old->Finish(RpcFailure::Timeout);
    EXPECT_TRUE(next.Reserve(left, {"z"}));
    EXPECT_FALSE(pending.Allowed(a));
}

TEST_F(Gate, SlowStartAndFailedProbePreserveCooldown) {
    auto fast = MakeGate({}, 100);
    WriteBatch batch(fast);
    auto permit = batch.Reserve(left, {"x"}).value();
    now += 100ms;
    batch.Started(permit, a, {});
    EXPECT_FALSE(batch.Allowed(a));
    now += 250ms;
    EXPECT_FALSE(batch.Reserve(left, {"z"}));
    ASSERT_EQ(peer->probes, 1);
    std::exchange(peer->respond, {})(false);
    now += 249ms;
    EXPECT_FALSE(batch.Reserve(left, {"z"}));
    EXPECT_EQ(peer->probes, 1);
    now += 1ms;
    EXPECT_FALSE(batch.Reserve(left, {"z"}));
    ASSERT_EQ(peer->probes, 2);
    std::exchange(peer->respond, {})(true);
    WriteBatch trial(fast);
    auto test = Begin(trial);
    test->Finish(RpcFailure::Timeout);
    EXPECT_FALSE(batch.Reserve(left, {"z"}));
}

TEST_F(Gate, ConcurrentDemandTriggersOnePingAndOneTrial) {
    WriteBatch original(gate);
    Begin(original)->Finish(RpcFailure::Timeout);
    now += 250ms;
    auto reserve = [&] {
        std::vector<std::future<std::shared_ptr<WritePermit>>> calls;
        for (int i = 0; i < 16; ++i) {
            calls.push_back(std::async(std::launch::async, [&] {
                WriteBatch batch(gate);
                auto grant = batch.Reserve(left, {"x"});
                return grant ? *grant : nullptr;
            }));
        }
        // Keep all trial tickets alive while the other callers run.
        std::vector<std::shared_ptr<WritePermit>> held;
        for (auto& call : calls) {
            if (auto permit = call.get()) held.push_back(permit);
        }
        return held.size();
    };
    EXPECT_EQ(reserve(), 0u);
    ASSERT_EQ(peer->probes, 1);
    std::exchange(peer->respond, {})(true);
    EXPECT_EQ(reserve(), 1u);
    EXPECT_EQ(peer->probes, 1);
}

TEST_F(Gate, SharedReservationOutlivesBatchUntilBothCallbacks) {
    WriteLimits small;
    small.owner_groups = 1;
    auto one = MakeGate(small);
    WriteBatch next(one);
    std::shared_ptr<WriteFlight> end, revoke;
    {
        WriteBatch batch(one);
        end = Begin(batch);
        revoke = batch.Find(a)->Begin();
    }
    EXPECT_EQ(next.Reserve(left, {"x"}).error(), E::NO_AVAILABLE_HANDLE);
    EXPECT_TRUE(next.Reserve(right, {"x"}));
    end->Finish({});
    EXPECT_FALSE(next.Reserve(left, {"x"}));
    revoke->Finish({});
    EXPECT_TRUE(next.Reserve(left, {"x"}));
    EXPECT_EQ(peer->probes, 0);
}

TEST_F(Gate, UnallocatedTrialReleasesCapacityButDoesNotReopen) {
    WriteBatch failed(gate);
    auto hold = failed.Reserve(left, {"x"}).value();
    failed.Started(hold, {}, RpcFailure::Timeout);
    now += 250ms;
    EXPECT_FALSE(failed.Reserve(left, {"y"}));
    ASSERT_EQ(peer->probes, 1);
    std::exchange(peer->respond, {})(true);
    auto trial = failed.Reserve(left, {"y"}).value();
    failed.Started(trial, {}, {});
    EXPECT_FALSE(failed.Find(a));
    auto another = failed.Reserve(left, {"z"});
    ASSERT_TRUE(another);
    EXPECT_FALSE(failed.Reserve(left, {"also"}));
}

TEST_F(Gate, SkippedOldRevokeCannotPauseRecoveredOwner) {
    WriteBatch original(gate);
    Begin(original)->Finish(RpcFailure::Timeout);
    now += 250ms;
    EXPECT_FALSE(original.Reserve(left, {"trigger"}));
    ASSERT_EQ(peer->probes, 1);
    std::exchange(peer->respond, {})(true);
    {
        WriteBatch trial(gate);
        Begin(trial)->Finish({});
    }
    WriteBatch next(gate);
    auto old = original.Find(a)->Begin();
    now += 2000ms;
    EXPECT_FALSE(next.Blocked(left));
    EXPECT_TRUE(next.Reserve(left, {"x"}));
    old->Finish(RpcFailure::Timeout);
    EXPECT_TRUE(next.Reserve(left, {"x"}));
}

TEST_F(Gate, ByteAndClientLimitsOnlyRejectNewStarts) {
    WriteLimits small;
    small.client_groups = 1;
    small.owner_bytes = 4096;
    auto one = MakeGate(small);
    WriteBatch batch(one);
    const auto rejected = batch.Reserve(left, {std::string(4096, 'z')});
    EXPECT_EQ(rejected.error(), E::NO_AVAILABLE_HANDLE);
    {
        auto hold = batch.Reserve(left, {"x"});
        ASSERT_TRUE(hold);
        EXPECT_EQ(batch.Reserve(right, {"y"}).error(), E::NO_AVAILABLE_HANDLE);
    }
    EXPECT_TRUE(batch.Reserve(right, {"y"}));
    EXPECT_EQ(peer->probes, 0);
}

TEST_F(Gate, ProcessAddressLimitAppliesAcrossClients) {
    std::vector<std::shared_ptr<WritePermit>> held;
    for (int i = 0; i < 5; ++i) {
        auto client = MakeGate();
        for (size_t j = 0; j < WriteLimits{}.owner_groups; ++j) {
            auto grant = WriteBatch(client).Reserve(left, {"x"});
            if (!grant) break;
            held.push_back(*grant);
        }
    }
    auto context = caller;
    context.metrics = std::make_shared<ClientMetric>();
    WriteBatch next(std::make_shared<WriteGate>(router, context, 3000));
    EXPECT_GT(held.size(), WriteLimits{}.owner_groups);
    EXPECT_EQ(next.Reserve(left, {"x"}).error(), E::NO_AVAILABLE_HANDLE);
    EXPECT_TRUE(next.Reserve(right, {"y"}));
    held.clear();
    EXPECT_TRUE(next.Reserve(left, {"x"}));
    auto& dfs = context.metrics->dfs_metric;
    EXPECT_EQ(dfs.moonindex_throttled.value(
                  {"MoonIndex.BatchPutStart", "process_budget"}),
              1);
}

TEST_F(Gate, ObservedGenerationAndEpochReplacementAreIndependent) {
    WriteBatch observed(gate);
    auto grant = observed.Reserve(left, {"x"}).value();
    ASSERT_TRUE(router->BindOwner(left, newer));
    observed.Started(grant, newer, {});
    EXPECT_EQ(observed.Find(newer), grant);
    EXPECT_FALSE(observed.Find(a));
    grant->Begin()->Finish(RpcFailure::Disconnected);
    EXPECT_FALSE(observed.Reserve(left, {"x"}));
    const UUID replacement{4, 4};
    Member next{first.address, ServerEpochBytes(replacement), Member::READY};
    router->Update({next, second});
    auto live = router->FindOwner(replacement);
    EXPECT_TRUE(observed.Reserve(live, {"x"}));
    EXPECT_TRUE(observed.Blocked(left));
    EXPECT_EQ(observed.Reserve(left, {"x"}).error(),
              E::DFS_SERVICE_UNAVAILABLE);
    grant->Begin()->Finish(RpcFailure::Timeout);
    EXPECT_TRUE(observed.Reserve(live, {"x"}));
}

TEST_F(Gate, OldStartCannotOverwriteReplacementDuringAdmission) {
    std::promise<void> entered, resume;
    auto release = resume.get_future();
    std::atomic<bool> pause{true};
    gate =
        std::make_shared<WriteGate>(router, caller, 3000, WriteLimits{}, [&] {
            if (pause.exchange(false)) {
                entered.set_value();
                release.wait_for(3s);
            }
            return now;
        });
    auto stale = std::async(std::launch::async, [&] {
        return WriteBatch(gate).Reserve(left, {"old"});
    });
    ASSERT_EQ(entered.get_future().wait_for(2s), std::future_status::ready);
    router->Update({{first.address, ServerEpochBytes(newer), Member::READY}});
    auto target = router->FindOwner(newer);
    WriteBatch live(gate);
    auto slot = live.Reserve(target, {"new"}).value();
    live.Started(slot, newer, {});
    resume.set_value();
    EXPECT_EQ(stale.get().error(), E::DFS_SERVICE_UNAVAILABLE);
    EXPECT_TRUE(live.Allowed(newer));
    slot->Begin()->Finish(RpcFailure::Timeout);
    EXPECT_TRUE(live.Blocked(target));
}

TEST_F(Gate, RecheckAllowsDrainingButSkipsRemovedOwners) {
    WriteBatch batch(gate);
    auto slot = batch.Reserve(left, {"x"}).value();
    batch.Started(slot, a, {});
    auto retiring = first;
    retiring.state = Member::DRAINING;
    router->Update({retiring, second});
    EXPECT_TRUE(batch.Allowed(a));
    router->Update({second});
    EXPECT_FALSE(batch.Allowed(a));
}

TEST_F(Gate, StopDrainsPendingProbeWithoutStoppingSharedRouter) {
    WriteBatch batch(gate);
    Begin(batch)->Finish(RpcFailure::Timeout);
    now += 250ms;
    EXPECT_FALSE(batch.Reserve(left, {"z"}));
    ASSERT_EQ(peer->probes, 1);
    gate->Stop();
    auto draining = std::async(std::launch::async, [&] { gate->Drain(); });
    EXPECT_EQ(draining.wait_for(10ms), std::future_status::timeout);
    std::exchange(peer->respond, {})(true);
    draining.get();
    EXPECT_FALSE(batch.Reserve(left, {"z"}));
    auto other = MakeGate();
    EXPECT_TRUE(WriteBatch(other).Reserve(left, {"z"}));
}

TEST_F(Gate, SynchronousChannelNeedsNoReservation) {
    peer->on = false;
    WriteBatch batch(gate);
    auto permit = batch.Reserve(left, {"x"});
    ASSERT_TRUE(permit);
    EXPECT_FALSE(*permit);
    batch.Started(nullptr, {}, {});
    EXPECT_TRUE(batch.Allowed(a));
}

}  // namespace
}  // namespace mooncake::moonindex
