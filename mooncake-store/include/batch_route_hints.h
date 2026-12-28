#pragma once

#include <algorithm>
#include <cstddef>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace mooncake {

// Zero-based [start_idx, end_idx) in the caller's batch. The routing key
// may be outside the batch. Gaps use each object's own full key.
struct RouteWindow {
    std::string key;
    std::size_t start_idx = 0;
    std::size_t end_idx = 0;
};

// Sorted, non-overlapping ranges. An empty table is always valid.
using BatchRouteHints = std::vector<RouteWindow>;

namespace detail {

inline bool ValidRouteWindow(const RouteWindow& window, std::size_t lower,
                             std::size_t size) {
    return !window.key.empty() && lower <= window.start_idx &&
           window.start_idx < window.end_idx && window.end_idx <= size;
}

// Validate while planning. The visitor only stages local results, since a
// later interval or conflicting duplicate can invalidate the whole batch.
template <class Visit>
bool VisitBatchRoutes(const std::vector<std::string>& keys,
                      const BatchRouteHints& hints, Visit visit) {
    if (hints.empty()) {
        for (std::size_t i = 0; i < keys.size(); ++i) visit(i, keys[i], true);
        return true;
    }
    const bool uniform = hints.size() == 1 && hints.front().start_idx == 0 &&
                         hints.front().end_idx == keys.size();
    std::unordered_map<std::string_view, std::string_view> routes;
    if (!uniform) routes.reserve(keys.size());
    std::size_t i = 0;
    auto append = [&](const std::string& route, bool first) {
        if (!uniform) {
            const auto [it, added] = routes.try_emplace(keys[i], route);
            if (!added && it->second != route) return false;
        }
        visit(i, route, first);
        ++i;
        return true;
    };
    auto gap = [&](std::size_t end) {
        while (i < end) {
            if (!append(keys[i], true)) return false;
        }
        return true;
    };
    for (const auto& window : hints) {
        if (!ValidRouteWindow(window, i, keys.size())) return false;
        if (!gap(window.start_idx)) return false;
        while (i < window.end_idx) {
            if (!append(window.key, i == window.start_idx)) return false;
        }
    }
    return gap(keys.size());
}

}  // namespace detail

// Before filtering or dual writes, reject conflicts even in skipped slots.
[[nodiscard]] inline bool ValidateBatchRouteHints(
    const std::vector<std::string>& keys, const BatchRouteHints& hints) {
    if (hints.empty()) return true;
    return detail::VisitBatchRoutes(keys, hints, [](auto, auto&, bool) {});
}

// Compact a stable subset without manufacturing heads for gaps. Consume
// both sorted inputs once, including any unused suffix of the range table.
[[nodiscard]] inline std::optional<BatchRouteHints> ProjectBatchRouteHints(
    const BatchRouteHints& hints, std::size_t key_count,
    const std::vector<std::size_t>& active) {
    BatchRouteHints result;
    result.reserve(std::min(hints.size(), active.size()));
    std::size_t j = 0;
    auto advance = [&](std::size_t end) {
        while (j < active.size() && active[j] < end) {
            if (j && active[j] <= active[j - 1]) return false;
            ++j;
        }
        return true;
    };
    std::size_t lower = 0;
    for (const auto& window : hints) {
        if (!detail::ValidRouteWindow(window, lower, key_count) ||
            !advance(window.start_idx)) {
            return std::nullopt;
        }
        const auto start = j;
        if (!advance(window.end_idx)) return std::nullopt;
        if (j != start) result.push_back({window.key, start, j});
        lower = window.end_idx;
    }
    if (!advance(key_count) || j != active.size()) return std::nullopt;
    return result;
}

}  // namespace mooncake
