#include "batch_route_hints.h"

#include <gtest/gtest.h>

#include <limits>

namespace mooncake {
namespace {

using Keys = std::vector<std::string>;
using Indices = std::vector<std::size_t>;
using Head = std::optional<std::string_view>;

auto FromHeads(const Keys& keys, const std::vector<Head>& heads) {
    return MakeBatchRouteHints(keys, heads.size(),
                               [&](std::size_t i) { return heads.at(i); });
}

TEST(BatchRouteHintsTest, OwnsOneStringPerRunAndLeavesHolesForMissingHeads) {
    const Keys keys{"a", "b", "c", "d"};
    std::string head(128, 'x');
    auto hints = FromHeads(keys, {head, head, std::nullopt, head});
    head.clear();
    ASSERT_TRUE(hints);
    ASSERT_EQ(hints->size(), 2u);
    EXPECT_EQ(hints->front().key, std::string(128, 'x'));
    EXPECT_EQ(hints->front().start_idx, 0u);
    EXPECT_EQ(hints->front().end_idx, 2u);
    EXPECT_EQ(hints->back().start_idx, 3u);
    EXPECT_EQ(hints->back().end_idx, 4u);

    // Filtering the hole makes the two equal runs adjacent.
    auto compact = ProjectBatchRouteHints(*hints, keys.size(), {1, 3});
    ASSERT_TRUE(compact);
    ASSERT_EQ(compact->size(), 1u);
    EXPECT_EQ(compact->front().end_idx, 2u);
    EXPECT_EQ(compact->front().key, hints->front().key);
}

TEST(BatchRouteHintsTest, RejectsInvalidHeadsAndConflictsAcrossHoles) {
    const Keys keys{"a", "b", "a"};
    const auto gap = std::nullopt;
    EXPECT_TRUE(FromHeads({}, {}).value().empty());
    EXPECT_TRUE(FromHeads(keys, {gap, gap, gap}).value().empty());
    EXPECT_FALSE(FromHeads(keys, {}));
    EXPECT_FALSE(FromHeads(keys, {"x", "x"}));
    EXPECT_FALSE(FromHeads(keys, {"x", gap, "x", gap}));
    EXPECT_FALSE(FromHeads(keys, {"x", "", "x"}));
    EXPECT_FALSE(FromHeads(keys, {"x", gap, "y"}));
    EXPECT_FALSE(FromHeads(keys, {"x", gap, gap}));
    EXPECT_FALSE(FromHeads(keys, {gap, gap, "x"}));
    EXPECT_TRUE(FromHeads(keys, {"a", gap, gap}));
    EXPECT_TRUE(FromHeads(keys, {"x", gap, "x"}));
}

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
    constexpr auto max = std::numeric_limits<std::size_t>::max();
    const std::vector<BatchRouteHints> invalid{
        {{"", 0, 1}},
        {{"a", 0, 0}},
        {{"a", 2, 1}},
        {{"a", 1, 4}},
        {{"a", 0, 2}, {"b", 1, 3}},
        {{"b", 2, 3}, {"a", 0, 1}},
        {{"a", 0, 1}, {"b", 2, max}},
    };
    for (const auto& hints : invalid) {
        EXPECT_FALSE(ValidateBatchRouteHints(keys, hints));
        EXPECT_FALSE(ProjectBatchRouteHints(hints, keys.size(), {}));
        EXPECT_FALSE(ProjectBatchRouteHints(hints, keys.size(), {0}));
    }
    EXPECT_FALSE(ValidateBatchRouteHints({}, {{"a", 0, 1}}));
}

TEST(BatchRouteHintsTest, ComparesEffectiveRoutesForDuplicateKeys) {
    const Keys keys{"a", "b", "a"};
    EXPECT_TRUE(ValidateBatchRouteHints(keys, {{"outside", 0, 3}}));
    EXPECT_TRUE(ValidateBatchRouteHints(keys, {{"a", 0, 1}}));
    EXPECT_TRUE(ValidateBatchRouteHints(keys, {{"other", 1, 2}}));
    EXPECT_FALSE(ValidateBatchRouteHints(keys, {{"a", 0, 1}, {"b", 1, 3}}));
    EXPECT_FALSE(ValidateBatchRouteHints(keys, {{"different", 1, 3}}));
    EXPECT_FALSE(ValidateBatchRouteHints(keys, {{"different", 0, 2}}));

    // Both object and head identities are byte strings, not C strings.
    const std::string x("key\0x", 5);
    const std::string y("key\0y", 5);
    const BatchRouteHints hints{{x, 0, 1}, {y, 1, 2}};
    EXPECT_TRUE(ValidateBatchRouteHints({x, y}, hints));
    EXPECT_FALSE(ValidateBatchRouteHints({x, x}, hints));
}

TEST(BatchRouteHintsTest, PreservesHeadsOutsideFilteredBatch) {
    const BatchRouteHints hints{
        {"K1", 0, 126}, {"K129", 126, 254}, {"K257", 254, 258}};
    Keys keys;
    for (int i = 3; i <= 260; ++i) {
        keys.push_back("K" + std::to_string(i));
    }
    ASSERT_TRUE(ValidateBatchRouteHints(keys, hints));
    auto result =
        ProjectBatchRouteHints(hints, keys.size(), {0, 125, 127, 254, 257});
    ASSERT_TRUE(result);
    ASSERT_EQ(result->size(), 3u);
    EXPECT_EQ(result->at(0).start_idx, 0u);
    EXPECT_EQ(result->at(0).end_idx, 2u);
    EXPECT_EQ(result->at(1).start_idx, 2u);
    EXPECT_EQ(result->at(1).end_idx, 3u);
    EXPECT_EQ(result->at(2).start_idx, 3u);
    EXPECT_EQ(result->at(2).end_idx, 5u);
    EXPECT_EQ(result->at(0).key, "K1");
    EXPECT_EQ(result->at(1).key, "K129");
    EXPECT_EQ(result->at(2).key, "K257");

    // A second cut uses compact positions, not original indices.
    auto single = ProjectBatchRouteHints(*result, 5, {2});
    ASSERT_TRUE(single);
    ASSERT_EQ(single->size(), 1u);
    EXPECT_EQ(single->front().start_idx, 0u);
    EXPECT_EQ(single->front().end_idx, 1u);
    EXPECT_EQ(single->front().key, "K129");
    auto none = ProjectBatchRouteHints(hints, keys.size(), {});
    ASSERT_TRUE(none);
    EXPECT_TRUE(none->empty());
}

TEST(BatchRouteHintsTest, DropsEmptyRunsWithoutChangingFallback) {
    const BatchRouteHints hints{{"a", 0, 2}, {"b", 5, 7}, {"c", 7, 8}};
    auto result = ProjectBatchRouteHints(hints, 8, {2, 4, 7});
    ASSERT_TRUE(result);
    ASSERT_EQ(result->size(), 1u);
    EXPECT_EQ(result->front().key, "c");
    EXPECT_EQ(result->front().start_idx, 2u);
    EXPECT_EQ(result->front().end_idx, 3u);
    auto gap = ProjectBatchRouteHints(hints, 8, {2, 4});
    ASSERT_TRUE(gap);
    EXPECT_TRUE(gap->empty());
}

TEST(BatchRouteHintsTest, VisitsEachSlotOnceAndPicksOncePerRange) {
    const Keys keys{"a", "b", "c", "d", "e", "f", "g", "h"};
    const BatchRouteHints hints{{"x", 1, 3}, {"y", 5, 7}};
    Keys routes, picks;
    auto visit = [&](size_t i, const auto& route, bool first) {
        EXPECT_EQ(i, routes.size());
        routes.push_back(route);
        if (first) picks.push_back(route);
    };
    ASSERT_TRUE(detail::VisitBatchRoutes(keys, hints, visit));
    EXPECT_EQ(routes, (Keys{"a", "x", "x", "d", "e", "y", "y", "h"}));
    EXPECT_EQ(picks, (Keys{"a", "x", "d", "e", "y", "h"}));
}

TEST(BatchRouteHintsTest, RejectsInvalidOriginalPositions) {
    const std::vector<Indices> invalid{{2, 1}, {0, 0}, {1, 3}};
    for (const auto& active : invalid) {
        EXPECT_FALSE(ProjectBatchRouteHints({{"a", 0, 3}}, 3, active));
        EXPECT_FALSE(ProjectBatchRouteHints({}, 3, active));
    }
}

TEST(BatchRouteHintsTest, WholeWindowKeepsItsHeadAcrossBatchCuts) {
    const BatchRouteHints hints{{"first", 0, 128}, {"second", 128, 256}};
    auto left = ProjectBatchRouteHints(hints, 256, {0, 1, 2});
    auto right = ProjectBatchRouteHints(hints, 256, {3, 127, 128, 255});
    ASSERT_TRUE(left);
    ASSERT_TRUE(right);
    ASSERT_EQ(left->size(), 1u);
    ASSERT_EQ(right->size(), 2u);
    EXPECT_EQ(left->front().key, right->front().key);
    EXPECT_EQ(right->front().end_idx, 2u);
    EXPECT_EQ(right->back().start_idx, 2u);
    EXPECT_EQ(right->back().key, "second");
}

TEST(BatchRouteHintsTest, EveryStableSubsetKeepsItsOriginalRoute) {
    const Keys keys{"a", "b", "c", "d", "e", "f", "g", "a"};
    const BatchRouteHints hints{{"x", 0, 2}, {"y", 4, 7}, {"x", 7, 8}};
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
        auto actual = subset;
        for (const auto& [key, start, end] : *result) {
            for (auto i = start; i < end; ++i) actual.at(i) = key;
        }
        for (std::size_t i = 0; i < active.size(); ++i) {
            EXPECT_EQ(actual[i], expected[active[i]]);
        }
    }
}

}  // namespace
}  // namespace mooncake
