#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace mooncake {

// A run in the caller's key order. The true head can be outside the batch.
// A missing head routes each item by its full object key.
struct RouteWindow {
    std::uint32_t count = 0;
    std::optional<std::string> head_key;
};

// Empty means no hints. A nonempty table covers the entire input.
using BatchRouteHints = std::vector<RouteWindow>;

namespace detail {

inline bool ValidRouteWindows(const BatchRouteHints& hints,
                              std::size_t remaining) {
    if (hints.empty()) return true;
    for (const auto& [count, head] : hints) {
        if (!count || count > remaining || (head && head->empty())) {
            return false;
        }
        remaining -= count;
    }
    return remaining == 0;
}

}  // namespace detail

// Validate the full input before filtering or publishing either tier.
// One object must have the same effective route at every occurrence.
[[nodiscard]] inline bool ValidateBatchRouteHints(
    const std::vector<std::string>& keys, const BatchRouteHints& hints) {
    if (!detail::ValidRouteWindows(hints, keys.size())) return false;
    if (hints.size() < 2) return true;

    std::unordered_map<std::string_view, std::string_view> routes;
    routes.reserve(keys.size());
    std::size_t i = 0;
    for (const auto& [count, head] : hints) {
        const auto end = i + count;
        for (; i < end; ++i) {
            const auto& route = head ? *head : keys[i];
            const auto [it, added] = routes.emplace(keys[i], route);
            if (!added && it->second != route) return false;
        }
    }
    return true;
}

// Project validated hints onto a stable subset of the original batch.
// An invalid table shape or index list returns nullopt, distinct from a
// successful empty result. Never infer a new head from the surviving keys.
[[nodiscard]] inline std::optional<BatchRouteHints> ProjectBatchRouteHints(
    const BatchRouteHints& hints, std::size_t key_count,
    const std::vector<std::size_t>& active) {
    if (!detail::ValidRouteWindows(hints, key_count)) return std::nullopt;
    for (std::size_t j = 0; j < active.size(); ++j) {
        if (active[j] >= key_count || (j && active[j] <= active[j - 1])) {
            return std::nullopt;
        }
    }

    BatchRouteHints result;
    result.reserve(std::min(hints.size(), active.size()));
    std::size_t end = 0;
    std::size_t j = 0;
    for (const auto& [count, head] : hints) {
        if (j == active.size()) break;
        end += count;
        const auto begin = j;
        while (j < active.size() && active[j] < end) ++j;
        if (j != begin) {
            // Strictly increasing indices retain at most count items.
            result.push_back({static_cast<std::uint32_t>(j - begin), head});
        }
    }
    return result;
}

}  // namespace mooncake
