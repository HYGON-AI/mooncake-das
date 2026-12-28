#include "publication.h"

#include <gtest/gtest.h>

#include <future>
#include <stdexcept>

#include "../tests/dfs_process_trace.h"

namespace mooncake::moonindex::bench {
namespace {

using E = mooncake::ErrorCode;
using namespace std::chrono_literals;

class DelayedPeer final : public tools::ForwardingChannel {
   public:
    DelayedPeer() : ForwardingChannel(nullptr) {}
    bool on = true;
    AsyncDone<void> end, revoke;
    RpcBatchScope::Id end_id, revoke_id;

    AsyncChannel* Async() noexcept override { return on ? this : nullptr; }
    void SubmitEnd(AsyncRequest<ObjectMetaV2> req,
                   AsyncDone<void> done) override {
        end_id = req.batch_id;
        end = std::move(done);
    }
    void SubmitRevoke(AsyncRequest<RevokeObjectMetaV2> req,
                      AsyncDone<void> done) override {
        revoke_id = req.batch_id;
        revoke = std::move(done);
    }
    BatchReply<void> BatchPutEndV2(Deadline, const ChannelContext&,
                                   const std::vector<ObjectMetaV2>&,
                                   ReplicaType, const std::string&,
                                   const UUID&) override {
        return Batch<void>(1);
    }
    BatchReply<void> BatchPutRevokeV2(Deadline, const ChannelContext&,
                                      const std::vector<RevokeObjectMetaV2>&,
                                      ReplicaType, const std::string&,
                                      const UUID&) override {
        return Batch<void>(1);
    }
};

AsyncRequest<ObjectMetaV2> EndFor(const Keys& keys) {
    auto items = std::make_shared<std::vector<ObjectMetaV2>>();
    for (const auto& key : keys) items->push_back({key, {}, 1});
    return {Deadline::max(), {}, UUID{1, 2}, items};
}

TEST(Publication, WrappersWaitForRealRepliesAndCarryTheBatch) {
    Publication tracker;
    auto peer = std::make_shared<DelayedPeer>();
    auto trace = std::make_shared<test::RpcTrace>();
    auto channel =
        tracker.Wrap(std::make_shared<test::TracedChannel>(peer, trace));
    peer->on = false;
    EXPECT_EQ(channel->Async(), nullptr);
    peer->on = true;
    ASSERT_TRUE(channel->Async());
    std::shared_ptr<Publication::Pending> pending;
    {
        RpcBatchScope scope(0);
        pending = tracker.Watch({"a", "b", "c"});
    }
    int calls = 0;
    channel->Async()->SubmitEnd(EndFor({"c", "a"}), [&](auto reply) {
        ++calls;
        ASSERT_TRUE(reply);
        EXPECT_EQ(reply->at(1).error(), E::INVALID_WRITE);
        EXPECT_EQ(trace->Snapshot().ends.size(), 1u);
    });
    auto items = std::make_shared<std::vector<RevokeObjectMetaV2>>();
    items->push_back({"b", 1});
    channel->Async()->SubmitRevoke(
        {Deadline::max(), {}, UUID{1, 2}, items}, [&](auto reply) {
            ++calls;
            EXPECT_TRUE(reply);
            EXPECT_EQ(trace->Snapshot().revokes.size(), 1u);
        });
    channel.reset();
    ASSERT_EQ(peer->end_id, 0u);
    ASSERT_EQ(peer->revoke_id, 0u);
    EXPECT_EQ(calls, 0);
    RpcBatchScope other(9);
    peer->revoke(Batch<void>(1));
    Publication::Outcomes puts(3);
    EXPECT_THROW(pending->Wait(puts, 0ms), std::runtime_error);
    Batch<void> results(2);
    results[1] = tl::unexpected(E::INVALID_WRITE);
    peer->end(std::move(results));
    EXPECT_EQ(RpcBatchScope::Current(), 9u);
    EXPECT_EQ(calls, 2);
    const auto status = pending->Wait(puts, 0ms);
    EXPECT_EQ(status[0].error(), E::INVALID_WRITE);
    EXPECT_EQ(status[1].error(), E::FILE_WRITE_FAIL);
    EXPECT_TRUE(status[2]);
}

TEST(Publication, LateReplyCannotPublishReusedKey) {
    Publication tracker;
    auto peer = std::make_shared<DelayedPeer>();
    auto channel = tracker.Wrap(peer);
    auto before = tracker.Watch({"x"});
    channel->Async()->SubmitEnd(EndFor({"x"}), [](auto) {});
    before.reset();
    RpcBatchScope scope(2);
    auto after = tracker.Watch({"x"});
    peer->end(Batch<void>(1));
    Publication::Outcomes puts(1);
    EXPECT_THROW(after->Wait(puts, 0ms), std::runtime_error);
    auto old = EndFor({"x"});
    old.batch_id = 1;
    channel->Async()->SubmitEnd(std::move(old), [](auto) {});
    peer->end(Batch<void>(1));
    EXPECT_THROW(after->Wait(puts, 0ms), std::runtime_error);
    channel->Async()->SubmitEnd(EndFor({"x"}), [](auto) {});
    peer->end(tl::unexpected(RpcFailure::Timeout));
    const auto status = after->Wait(puts, 0ms);
    EXPECT_EQ(status[0].error(), E::DFS_NETWORK_TIMEOUT);
}

TEST(Publication, UnsentStartAndLostOwnerDoNotHang) {
    ServerRouter router([](const Member&) { return nullptr; });
    Publication tracker;
    tracker.ObserveUnsent(router);
    RpcBatchScope scope(2);
    auto pending = tracker.Watch({"start", "end"});
    tracker.Allocated("end");
    auto old = EndFor({"end"});
    old.batch_id = 1;
    router.SubmitEnd(std::move(old), [](auto) {});
    Publication::Outcomes puts(2);
    puts[0] = tl::unexpected(E::DFS_SERVICE_UNAVAILABLE);
    EXPECT_THROW(pending->Wait(puts, 0ms), std::runtime_error);
    router.SubmitEnd(EndFor({"end"}), [](auto reply) {
        ASSERT_FALSE(reply);
        EXPECT_EQ(reply.error(), RpcFailure::NoServer);
    });
    const auto status = pending->Wait(puts, 0ms);
    EXPECT_EQ(status[0].error(), E::DFS_SERVICE_UNAVAILABLE);
    EXPECT_EQ(status[1].error(), E::RPC_FAIL);
}

TEST(Publication, RestoresOnlyAnUnambiguousTerminalBatch) {
    Publication tracker;
    auto watch = [&](uint64_t id, const Keys& keys) {
        RpcBatchScope scope(id);
        return tracker.Watch(keys);
    };
    auto first = watch(0, {"a", "b"});
    auto other = watch(9, {"c"});
    auto identify = [&](const Keys& keys) {
        std::vector<RevokeObjectMetaV2> items;
        for (const auto& key : keys) items.push_back({key, 1});
        return tracker.TerminalId(items);
    };
    EXPECT_EQ(identify({"c"}), 9u);
    EXPECT_EQ(identify({"b", "a"}), 0u);
    EXPECT_FALSE(identify({"a", "c"}));
    EXPECT_FALSE(identify({"a", "unknown"}));
    first.reset();
    EXPECT_FALSE(identify({"b"}));
}

TEST(Publication, MatchesEarlyLateAndReorderedActions) {
    Publication tracker;
    auto first = tracker.Watch({"a", "b", "c"});
    auto other = tracker.Watch({"d"});
    tracker.Complete("b", E::FILE_WRITE_FAIL);
    tracker.Complete("b", E::OK);
    tracker.Complete("d", E::OBJECT_ALREADY_EXISTS);
    auto done = std::async(std::launch::async, [&] {
        Publication::Outcomes puts(3);
        puts[2] = tl::unexpected(E::NO_AVAILABLE_HANDLE);
        return first->Wait(puts, 2s);
    });
    tracker.Complete("a", E::OK);
    auto result = done.get();
    ASSERT_EQ(result.size(), 3u);
    EXPECT_TRUE(result[0]);
    EXPECT_EQ(result[1].error(), E::FILE_WRITE_FAIL);
    EXPECT_EQ(result[2].error(), E::NO_AVAILABLE_HANDLE);
    auto skipped = other->Wait(Publication::Outcomes(1), 0ms);
    EXPECT_EQ(skipped[0].error(), E::OBJECT_ALREADY_EXISTS);
}

TEST(Publication, StagingFailureWaitsForRevokeOfAllocatedKey) {
    Publication tracker;
    auto pending = tracker.Watch({"staging"});
    tracker.Allocated("staging");
    Publication::Outcomes puts{tl::unexpected(E::TRANSFER_FAIL)};
    EXPECT_THROW(pending->Wait(puts, 0ms), std::runtime_error);
    tracker.Complete("staging", E::FILE_WRITE_FAIL);
    EXPECT_EQ(pending->Wait(puts, 0ms).front().error(), E::TRANSFER_FAIL);
}

TEST(Publication, RejectsOverlapTimeoutAndIncompleteAcknowledgement) {
    Publication tracker;
    {
        auto pending = tracker.Watch({"a"});
        EXPECT_THROW(tracker.Watch({"b", "a"}), std::invalid_argument);
        EXPECT_THROW(pending->Wait({}, 0ms), std::runtime_error);
        EXPECT_THROW(pending->Wait(Publication::Outcomes(1), 0ms),
                     std::runtime_error);
    }
    tracker.Complete("a", E::OK);
    auto next = tracker.Watch({"a", "b"});
    tracker.Complete("a", E::RPC_FAIL);
    tracker.Complete("b", E::OK);
    auto result = next->Wait(Publication::Outcomes(2), 0ms);
    EXPECT_EQ(result.at(0).error(), E::RPC_FAIL);
    EXPECT_TRUE(result.at(1));
}

}  // namespace
}  // namespace mooncake::moonindex::bench
