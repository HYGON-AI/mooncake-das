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

inline void AppendRouteWindow(BatchRouteHints& hints, std::string_view key,
                              std::size_t start, std::size_t end) {
    if (!hints.empty() && hints.back().end_idx == start &&
        hints.back().key == key) {
        hints.back().end_idx = end;
    } else {
        hints.push_back({std::string(key), start, end});
    }
}

// Validate while planning. The visitor only stages local results, since a
// later interval or conflicting duplicate can invalidate the whole batch.
// The last argument marks changes of effective route, including gaps.
template <class Visit>
bool VisitBatchRoutes(const std::vector<std::string>& keys,
                      const BatchRouteHints& hints, Visit visit) {
    const bool uniform = hints.size() == 1 && hints.front().start_idx == 0 &&
                         hints.front().end_idx == keys.size();
    const bool check_duplicates = !hints.empty() && !uniform;
    std::unordered_map<std::string_view, std::string_view> routes;
    if (check_duplicates) routes.reserve(keys.size());
    std::size_t i = 0;
    const std::string* previous = nullptr;
    auto append = [&](const std::string& route) {
        if (check_duplicates) {
            const auto [it, added] = routes.try_emplace(keys[i], route);
            if (!added && it->second != route) return false;
        }
        const bool first =
            !previous || (previous != &route && *previous != route);
        visit(i, route, first);
        previous = &route;
        ++i;
        return true;
    };
    auto gap = [&](std::size_t end) {
        while (i < end) {
            if (!append(keys[i])) return false;
        }
        return true;
    };
    for (const auto& window : hints) {
        if (!ValidRouteWindow(window, i, keys.size())) return false;
        if (!gap(window.start_idx)) return false;
        while (i < window.end_idx) {
            if (!append(window.key)) return false;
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

// Read each optional string_view once. The result owns one key per
// contiguous run, so no borrowed string survives the conversion.
template <class RouteAt>
[[nodiscard]] std::optional<BatchRouteHints> MakeBatchRouteHints(
    const std::vector<std::string>& keys, std::size_t count, RouteAt at) {
    if (keys.size() != count) return std::nullopt;
    BatchRouteHints result;
    for (std::size_t i = 0; i < count; ++i) {
        const auto key = at(i);
        if (!key) continue;
        if (key->empty()) return std::nullopt;
        detail::AppendRouteWindow(result, *key, i, i + 1);
    }
    if (!ValidateBatchRouteHints(keys, result)) return std::nullopt;
    return result;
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
        if (j != start) {
            detail::AppendRouteWindow(result, window.key, start, j);
        }
        lower = window.end_idx;
    }
    if (!advance(key_count) || j != active.size()) return std::nullopt;
    return result;
}

}  // namespace mooncake
