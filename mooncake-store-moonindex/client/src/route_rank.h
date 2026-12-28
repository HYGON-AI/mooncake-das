#pragma once

#include <cstddef>
#include <cstdint>
#include <string_view>
#include <tuple>

#include "batch_route_hints.h"

namespace mooncake::moonindex::detail {

// Compare the raw hash first on the equal-weight path. A collision on
// either path must resolve independently of membership enumeration order.
template <bool Weighted, class Log1p>
auto RouteRank(uint64_t hash, std::string_view address, double inverse,
               Log1p log1p) {
    if constexpr (Weighted) {
        const auto u = (static_cast<double>(hash >> 12) + 0.5) * 0x1p-52;
        return std::tuple{-log1p(-u) * inverse, hash, address};
    } else {
        return std::tuple{hash, address};
    }
}

// Only the current batch and snapshot can share a placement decision.
template <class Pick, class Visit>
bool VisitTargets(const std::vector<std::string>& keys,
                  const BatchRouteHints& hints, std::size_t ready_count,
                  Pick pick, Visit visit) {
    std::size_t node = 0;
    auto add = [&](std::size_t i, std::string_view route, bool first) {
        if (first && ready_count > 1) node = pick(route);
        visit(i, node);
    };
    return mooncake::detail::VisitBatchRoutes(keys, hints, add);
}

}  // namespace mooncake::moonindex::detail
