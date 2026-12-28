#pragma once

#include "moonindex/client.h"

namespace mooncake::detail {

// Exist reports a miss as false, Get as OBJECT_NOT_FOUND. Neither
// transport errors nor timeout responses authorize a second lookup.
inline bool MemoryMiss(const tl::expected<bool, ErrorCode>& item) {
    return item && !*item;
}

inline bool MemoryMiss(
    const tl::expected<GetReplicaListResponse, ErrorCode>& item) {
    return !item && item.error() == ErrorCode::OBJECT_NOT_FOUND;
}

template <class T, class Local, class Remote>
MoonIndexClient::Results<T> ReadThrough(const MoonIndexClient::Keys& keys,
                                        ReadSourcePolicy policy,
                                        const BatchRouteHints& hints,
                                        Local local, Remote remote) {
    using Results = MoonIndexClient::Results<T>;
    // DFS-only requests are validated while building the route plan.
    if (!IsValidReadSourcePolicy(policy) ||
        (policy != ReadSourcePolicy::DFS_ONLY &&
         !ValidateBatchRouteHints(keys, hints))) {
        return Results(keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }
    if (policy == ReadSourcePolicy::DFS_ONLY) return remote(keys, hints);
    auto result = local();
    if (result.size() != keys.size()) {
        return Results(keys.size(), tl::unexpected(ErrorCode::RPC_FAIL));
    }
    if (policy == ReadSourcePolicy::MEMORY_ONLY || keys.empty()) return result;

    // Only explicit misses fall through. Keep L3 errors and hits intact.
    size_t prefix = 0;
    while (prefix < result.size() && MemoryMiss(result[prefix])) ++prefix;
    if (prefix == keys.size()) {
        auto fallback = remote(keys, hints);
        if (fallback.size() == keys.size()) return fallback;
        return Results(keys.size(), tl::unexpected(ErrorCode::RPC_FAIL));
    }
    MoonIndexClient::Keys missing;
    std::vector<size_t> indices;
    for (size_t i = 0; i < result.size(); ++i) {
        if (i >= prefix && !MemoryMiss(result[i])) continue;
        missing.push_back(keys[i]);
        indices.push_back(i);
    }
    if (missing.empty()) return result;
    auto query = [&]() -> Results {
        if (hints.empty()) {
            return remote(missing, hints);
        }
        auto subset = ProjectBatchRouteHints(hints, keys.size(), indices);
        if (!subset) {
            return Results(missing.size(),
                           tl::unexpected(ErrorCode::INVALID_PARAMS));
        }
        return remote(missing, *subset);
    };
    auto fallback = query();
    for (size_t i = 0; i < missing.size(); ++i) {
        if (fallback.size() == missing.size()) {
            result[indices[i]] = std::move(fallback[i]);
        } else {
            result[indices[i]] = tl::unexpected(ErrorCode::RPC_FAIL);
        }
    }
    return result;
}

}  // namespace mooncake::detail
