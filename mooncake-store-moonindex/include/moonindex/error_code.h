#pragma once

#include <cstdint>

namespace mooncake::moonindex {

// MoonIndex RPC status codes retain the corresponding Store numeric values.
enum class ErrorCode : int32_t {
    OK = 0,
    INTERNAL_ERROR = -1,
    NO_AVAILABLE_HANDLE = -200,
    INVALID_PARAMS = -600,
    INVALID_WRITE = -700,
    REPLICA_IS_NOT_READY = -703,
    OBJECT_NOT_FOUND = -704,
    OBJECT_ALREADY_EXISTS = -705,
    UNAVAILABLE_IN_CURRENT_STATUS = -1010,
    DFS_NETWORK_TIMEOUT = -1600,
};

}  // namespace mooncake::moonindex
