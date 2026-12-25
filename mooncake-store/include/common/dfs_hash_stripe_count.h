#pragma once

#include <cstddef>

#ifndef MOONCAKE_DEFAULT_DFS_HASH_STRIPE_COUNT
#define MOONCAKE_DEFAULT_DFS_HASH_STRIPE_COUNT 1024
#endif

namespace mooncake {

inline constexpr std::size_t kDefaultDfsHashStripeCount =
    MOONCAKE_DEFAULT_DFS_HASH_STRIPE_COUNT;

}  // namespace mooncake
