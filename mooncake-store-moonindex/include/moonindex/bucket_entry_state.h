#pragma once

#include <cstdint>

namespace mooncake::moonindex {

// REVOKE removes the matching pending entry.
enum class BucketEntryState : uint8_t {
    PENDING = 0,
    COMMITTED = 1,
};

}  // namespace mooncake::moonindex
