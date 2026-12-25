#pragma once

#include <cstdint>
#include <string_view>
#include <tuple>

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

}  // namespace mooncake::moonindex::detail
