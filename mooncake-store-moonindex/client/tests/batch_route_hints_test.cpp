#include "batch_route_hints.h"

#include <gtest/gtest.h>

#include <limits>

namespace mooncake {
namespace {

using Keys = std::vector<std::string>;
using Indices = std::vector<std::size_t>;

TEST(BatchRouteHintsTest, LegacyCallsNeedNoWindows) {
    EXPECT_TRUE(ValidateBatchRouteHints({}, {}));
    EXPECT_TRUE(ValidateBatchRouteHints({"a", "a", "b"}, {}));
    auto empty = ProjectBatchRouteHints({}, 0, {});
    ASSERT_TRUE(empty);
    EXPECT_TRUE(empty->empty());
    auto subset = ProjectBatchRouteHints({}, 3, {0, 2});
    ASSERT_TRUE(subset);
    EXPECT_TRUE(subset->empty());
}

TEST(BatchRouteHintsTest, RejectsMalformedWindowsBeforeFiltering) {
    const Keys keys{"a", "b", "c"};
    constexpr auto max = std::numeric_limits<std::uint32_t>::max();
    const std::vector<BatchRouteHints> invalid{
        {{0, "a"}, {3, "a"}},   {{2, "a"}},          {{4, std::nullopt}},
        {{1, "a"}, {max, "b"}}, {{2, "a"}, {1, ""}},
    };
    for (const auto& hints : invalid) {
        EXPECT_FALSE(ValidateBatchRouteHints(keys, hints));
        EXPECT_FALSE(ProjectBatchRouteHints(hints, keys.size(), {}));
    }
    EXPECT_FALSE(ValidateBatchRouteHints({}, {{1, "a"}}));
}

TEST(BatchRouteHintsTest, ComparesEffectiveRoutesForDuplicateKeys) {
    const Keys keys{"a", "b", "a"};
    EXPECT_TRUE(ValidateBatchRouteHints(keys, {{3, "outside"}}));
    EXPECT_TRUE(ValidateBatchRouteHints(keys, {{1, "a"}, {2, std::nullopt}}));
    EXPECT_FALSE(ValidateBatchRouteHints(keys, {{1, "a"}, {2, "b"}}));
    EXPECT_FALSE(
        ValidateBatchRouteHints(keys, {{1, std::nullopt}, {2, "different"}}));
    EXPECT_FALSE(
        ValidateBatchRouteHints(keys, {{2, "different"}, {1, std::nullopt}}));

    // Both object and head identities are byte strings, not C strings.
    const std::string x("key\0x", 5);
    const std::string y("key\0y", 5);
    const BatchRouteHints hints{{1, x}, {1, y}};
    EXPECT_TRUE(ValidateBatchRouteHints({x, y}, hints));
    EXPECT_FALSE(ValidateBatchRouteHints({x, x}, hints));
}

TEST(BatchRouteHintsTest, PreservesHeadsOutsideFilteredBatch) {
    const BatchRouteHints hints{{126, "K1"}, {128, "K129"}, {4, "K257"}};
    Keys keys;
    for (int i = 3; i <= 260; ++i) {
        keys.push_back("K" + std::to_string(i));
    }
    ASSERT_TRUE(ValidateBatchRouteHints(keys, hints));
    auto result =
        ProjectBatchRouteHints(hints, keys.size(), {0, 125, 127, 254, 257});
    ASSERT_TRUE(result);
    ASSERT_EQ(result->size(), 3u);
    EXPECT_EQ(result->at(0).count, 2u);
    EXPECT_EQ(result->at(1).count, 1u);
    EXPECT_EQ(result->at(2).count, 2u);
    EXPECT_EQ(result->at(0).head_key, "K1");
    EXPECT_EQ(result->at(1).head_key, "K129");
    EXPECT_EQ(result->at(2).head_key, "K257");

    // A second cut uses compact positions, not original indices.
    auto single = ProjectBatchRouteHints(*result, 5, {2});
    ASSERT_TRUE(single);
    ASSERT_EQ(single->size(), 1u);
    EXPECT_EQ(single->front().count, 1u);
    EXPECT_EQ(single->front().head_key, "K129");
    auto none = ProjectBatchRouteHints(hints, keys.size(), {});
    ASSERT_TRUE(none);
    EXPECT_TRUE(none->empty());
}

TEST(BatchRouteHintsTest, DropsEmptyRunsWithoutChangingFallback) {
    auto result = ProjectBatchRouteHints(
        {{2, "a"}, {3, std::nullopt}, {2, "b"}, {1, "c"}}, 8, {2, 4, 7});
    ASSERT_TRUE(result);
    ASSERT_EQ(result->size(), 2u);
    EXPECT_EQ(result->front().count, 2u);
    EXPECT_FALSE(result->front().head_key);
    EXPECT_EQ(result->back().count, 1u);
    EXPECT_EQ(result->back().head_key, "c");
}

TEST(BatchRouteHintsTest, RejectsInvalidOriginalPositions) {
    const std::vector<Indices> invalid{{2, 1}, {0, 0}, {1, 3}};
    for (const auto& active : invalid) {
        EXPECT_FALSE(ProjectBatchRouteHints({{3, "a"}}, 3, active));
        EXPECT_FALSE(ProjectBatchRouteHints({}, 3, active));
    }
}

TEST(BatchRouteHintsTest, WholeWindowKeepsItsHeadAcrossBatchCuts) {
    const BatchRouteHints hints{{128, "first"}, {128, "second"}};
    auto left = ProjectBatchRouteHints(hints, 256, {0, 1, 2});
    auto right = ProjectBatchRouteHints(hints, 256, {3, 127, 128, 255});
    ASSERT_TRUE(left);
    ASSERT_TRUE(right);
    ASSERT_EQ(left->size(), 1u);
    ASSERT_EQ(right->size(), 2u);
    EXPECT_EQ(left->front().head_key, right->front().head_key);
    EXPECT_EQ(right->front().count, 2u);
    EXPECT_EQ(right->back().count, 2u);
    EXPECT_EQ(right->back().head_key, "second");
}

TEST(BatchRouteHintsTest, EveryStableSubsetKeepsItsOriginalRoute) {
    const Keys keys{"a", "b", "c", "d", "e", "f", "g", "a"};
    const BatchRouteHints hints{
        {2, "x"}, {2, std::nullopt}, {3, "y"}, {1, "x"}};
    const Keys expected{"x", "x", "c", "d", "y", "y", "y", "x"};
    ASSERT_TRUE(ValidateBatchRouteHints(keys, hints));
    for (unsigned mask = 0; mask < (1u << keys.size()); ++mask) {
        SCOPED_TRACE(mask);
        Indices active;
        Keys subset;
        for (std::size_t i = 0; i < keys.size(); ++i) {
            if (mask & (1u << i)) {
                active.push_back(i);
                subset.push_back(keys[i]);
            }
        }
        auto result = ProjectBatchRouteHints(hints, keys.size(), active);
        ASSERT_TRUE(result);
        ASSERT_TRUE(ValidateBatchRouteHints(subset, *result));
        std::size_t j = 0;
        for (const auto& [count, head] : *result) {
            for (std::size_t k = 0; k < count; ++k, ++j) {
                EXPECT_EQ(head.value_or(subset.at(j)), expected[active.at(j)]);
            }
        }
        EXPECT_EQ(j, active.size());
    }
}

}  // namespace
}  // namespace mooncake
