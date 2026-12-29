#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <functional>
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
    // At most 128 pages x 4 keys on the common path. One-based offsets
    // refer to the original input, so no key views outlive this call.
    if (keys.size() <= 512) {
        constexpr size_t kSlots = 1024;
        std::array<uint16_t, kSlots> positions{};
        const size_t base = out.size();
        out.reserve(base + keys.size());
        for (size_t i = 0; i < keys.size(); ++i) {
            const auto& key = keys[i];
            if (key.empty() || key.size() > kMaxObjectKeyLength) {
                return ErrorCode::INVALID_PARAMS;
            }
            size_t pos = std::hash<std::string_view>{}(key) & (kSlots - 1);
            while (positions[pos] && keys[positions[pos] - 1] != key) {
                pos = (pos + 1) & (kSlots - 1);
            }
            if (positions[pos]) {
                out.push_back(out[base + positions[pos] - 1]);
                continue;
            }
            positions[pos] = static_cast<uint16_t>(i + 1);
            const auto status = read_one(key, out.emplace_back());
            if (status != ErrorCode::OK) return status;
        }
        return ErrorCode::OK;
    }
    std::unordered_map<std::string_view, size_t> first;
    first.reserve(keys.size());
    out.reserve(out.size() + keys.size());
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
