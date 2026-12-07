#pragma once

#include <optional>

#include "transfer_engine.h"

namespace mooncake {

// Explicit values use type defaults; legacy entry points use FromEnvironment().
struct ClientOptions {
    // Unset selects memcpy automatically according to the available transports.
    std::optional<bool> memcpy_enabled;
    // Explicit selection options require a Client-owned engine.
    std::optional<TransferEngineOptions> transfer_engine;

    static ClientOptions FromEnvironment();
};

}  // namespace mooncake
