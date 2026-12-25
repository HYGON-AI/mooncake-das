#pragma once

#include <cstdint>
#include <string>
#include <type_traits>
#include <vector>

#include "rpc_types.h"

namespace mooncake::detail {

// Preserve Master's unsigned addition. Strict callers reject an incomplete
// result before issuing any RPC, including when the sum would wrap to zero.
template <bool CheckOverflow = false>
inline std::vector<uint64_t> BatchSliceTotals(
    const std::vector<std::vector<uint64_t>>& lengths) {
    std::vector<uint64_t> totals;
    totals.reserve(lengths.size());
    for (const auto& slices : lengths) {
        uint64_t total = 0;
        for (auto size : slices) {
            if constexpr (CheckOverflow) {
                if (size > UINT64_MAX - total) return {};
            }
            total += size;
        }
        totals.push_back(total);
    }
    return totals;
}

// DEFAULT is a different RPC, with no trailing policy byte.
template <auto DefaultMethod, auto PolicyMethod, class Send>
auto SendBatchRead(Send send, const std::vector<std::string>& keys,
                   const std::string& tenant, ReadSourcePolicy policy) {
    if (policy == ReadSourcePolicy::DEFAULT) {
        return send.template operator()<DefaultMethod>(keys, tenant);
    }
    const auto mode = static_cast<uint8_t>(policy);
    return send.template operator()<PolicyMethod>(keys, tenant, mode);
}

// Only the caller may decide whether a legacy completion is appropriate.
template <class Service, class Send, class Meta>
auto SendBatchCompletionV2(Send send, const UUID& client_id,
                           const std::vector<Meta>& items, ReplicaType type,
                           const std::string& tenant, const UUID& epoch) {
    if constexpr (std::is_same_v<Meta, ObjectMetaV2>) {
        return send.template operator()<&Service::BatchPutEndV2>(
            client_id, items, type, tenant, epoch);
    } else {
        static_assert(std::is_same_v<Meta, RevokeObjectMetaV2>);
        return send.template operator()<&Service::BatchPutRevokeV2>(
            client_id, items, type, tenant, epoch);
    }
}

}  // namespace mooncake::detail
