#include "moonindex/route_plan.h"

#include <cmath>
#include <string_view>
#include <xxhash.h>

#include "route_rank.h"

namespace mooncake::moonindex {
namespace {

// B2 v1: length-prefixed bytes, independent of host endianness.
void Append(std::string& bytes, std::string_view field) {
    const auto length = static_cast<uint32_t>(field.size());
    for (unsigned shift = 0; shift < 32; shift += 8) {
        bytes.push_back(static_cast<char>((length >> shift) & 0xff));
    }
    bytes.append(field);
}

// Compare the raw hash for equal weights. Neither the membership order
// nor the process epoch participates in placement.
template <bool Weighted>
size_t Pick(const RoutingSnapshot& snapshot, std::string_view route,
            std::string& bytes, std::string_view routing_namespace) {
    bytes.clear();
    Append(bytes, routing_namespace);
    Append(bytes, route);
    const auto prefix = bytes.size();
    size_t winner = 0;
    auto rank_for = [](uint64_t hash, const auto& node) {
        return detail::RouteRank<Weighted>(
            hash, node.server_id, node.inverse_weight,
            [](double x) { return std::log1p(x); });
    };
    decltype(rank_for(0, snapshot.ready.front())) best{};
    for (size_t i = 0; i < snapshot.ready.size(); ++i) {
        const auto& node = snapshot.ready[i];
        bytes.resize(prefix);
        Append(bytes, node.server_id);
        const auto hash = XXH3_64bits_withSeed(bytes.data(), bytes.size(), 0);
        const auto rank = rank_for(hash, node);
        if (!i || rank < best) {
            best = rank;
            winner = i;
        }
    }
    return winner;
}

}  // namespace

tl::expected<std::vector<TargetGroup>, mooncake::ErrorCode> BuildRoutePlan(
    const RoutingSnapshot& snapshot, const Keys& keys,
    const BatchRouteHints& hints, std::string_view domain) {
    using E = mooncake::ErrorCode;
    if (!ValidateBatchRouteHints(keys, hints)) {
        return tl::unexpected(E::INVALID_PARAMS);
    }
    std::vector<TargetGroup> groups;
    if (keys.empty()) return groups;
    if (snapshot.ready.empty()) {
        return tl::unexpected(E::DFS_SERVICE_UNAVAILABLE);
    }
    const auto pick = snapshot.all_weights_equal ? Pick<false> : Pick<true>;
    std::vector<size_t> by_node(snapshot.ready.size(), SIZE_MAX);
    std::string bytes;
    size_t start = 0;
    auto add = [&](std::string_view route, size_t count) {
        const auto node = snapshot.ready.size() == 1
                              ? 0
                              : pick(snapshot, route, bytes, domain);
        auto& group = by_node[node];
        if (group == SIZE_MAX) {
            group = groups.size();
            groups.push_back({snapshot.ready[node].target, {}});
        }
        auto& slots = groups[group].slots;
        const auto end = start + count;
        while (start < end) slots.push_back(start++);
    };
    if (hints.empty()) {
        for (const auto& key : keys) add(key, 1);
    }
    for (const auto& [count, head] : hints) {
        if (head) {
            add(*head, count);
        } else {
            for (size_t i = 0; i < count; ++i) add(keys[start], 1);
        }
    }
    return groups;
}

}  // namespace mooncake::moonindex
