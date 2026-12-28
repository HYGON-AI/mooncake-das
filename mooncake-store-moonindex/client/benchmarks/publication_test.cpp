#include "publication.h"

#include <gtest/gtest.h>

#include <future>
#include <stdexcept>

namespace mooncake::moonindex::bench {
namespace {

using E = mooncake::ErrorCode;
using namespace std::chrono_literals;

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
