#pragma once

#include <string>

#include <ylt/util/tl/expected.hpp>

#include "segment/usage.h"
#include "types.h"

namespace mooncake {

/**
 * @brief Abstract capacity and eviction-deletion provider for object-backed
 *        L4 DFS replicas (e.g., KVCS, CMX).
 */
class ObjectDfsCapacityProvider {
   public:
    virtual ~ObjectDfsCapacityProvider() = default;

    virtual tl::expected<DfsUsageSnapshot, ErrorCode> GetCapacity() = 0;
    virtual tl::expected<void, ErrorCode> DeleteObject(
        const std::string& logical_key) = 0;
};

}  // namespace mooncake
