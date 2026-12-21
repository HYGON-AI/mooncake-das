#pragma once

#include <memory>
#include <optional>

#include "transfer_engine.h"

namespace mooncake {

struct MoonIndexOptions;

// Explicit values use type defaults; legacy entry points use FromEnvironment().
struct ClientOptions {
    // Unset selects memcpy automatically according to the available transports.
    std::optional<bool> memcpy_enabled;
    // Explicit selection options require a Client-owned engine.
    std::optional<TransferEngineOptions> transfer_engine;

    // Empty selects MasterClient for all tiers.
    std::shared_ptr<const MoonIndexOptions> moonindex;

    static ClientOptions FromEnvironment();
};

}  // namespace mooncake
