#pragma once

#include <cstddef>
#include <string_view>
#include <unordered_map>
#include <vector>

#include "moonindex/rpc_dispatcher.h"

namespace mooncake::moonindex {

class AllocationLane;
class BucketPool;
class ObjectIndex;

// All components belong to one epoch and must outlive the RPC workers.
// Throws std::invalid_argument on inconsistent lane bindings.
RpcServiceHandlers MakeDataHandlers(BucketPool& pool, ObjectIndex& index,
                                    std::vector<AllocationLane*> lanes);

namespace detail {

// Both Get and Exist use this one-pass expansion. Views live only for this
// call. Only successful per-key results (including misses) are replicated.
template <typename Item, typename ReadOne>
ErrorCode ReadDistinct(const std::vector<ObjectKey>& keys,
                       std::vector<Item>& out, ReadOne&& read_one) {
    if (keys.empty()) return ErrorCode::INVALID_PARAMS;
    std::unordered_map<std::string_view, size_t> first;
    first.reserve(keys.size());
    out.reserve(keys.size());
    for (const auto& key : keys) {
        if (key.empty() || key.size() > kMaxObjectKeyLength) {
            return ErrorCode::INVALID_PARAMS;
        }
        const auto [it, inserted] = first.try_emplace(key, out.size());
        if (!inserted) {
            out.push_back(out[it->second]);
            continue;
        }
        const auto status = read_one(key, out.emplace_back());
        if (status != ErrorCode::OK) return status;
    }
    return ErrorCode::OK;
}

}  // namespace detail
}  // namespace mooncake::moonindex
