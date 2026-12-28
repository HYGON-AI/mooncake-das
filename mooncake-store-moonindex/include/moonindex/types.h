#pragma once

#include <array>
#include <compare>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

#include "moonindex/bucket_entry_state.h"

namespace mooncake::moonindex {

using ObjectKey = std::string;
using ServerEpoch = std::array<uint8_t, 16>;

using RpcUuid = std::pair<uint64_t, uint64_t>;
RpcUuid StoreEpoch(const ServerEpoch& bytes);
ServerEpoch ServerEpochBytes(const RpcUuid& epoch);

constexpr size_t kMaxObjectKeyLength = std::numeric_limits<uint16_t>::max();
constexpr uint64_t kMaxObjectSize = std::numeric_limits<uint32_t>::max();

// file_path carries only a canonical lowercase UUID v4 in network byte order.
std::optional<ServerEpoch> ParseServerEpoch(std::string_view text);
std::optional<std::string> FormatServerEpoch(const ServerEpoch& epoch);
ServerEpoch GenerateServerEpoch();

constexpr bool IsValidBucketId(uint32_t id) {
    // The replica's shard_idx is signed.
    return id > 0 && id <= std::numeric_limits<int32_t>::max();
}

enum class LocalBucketState : uint8_t {
    PRECREATED = 0,
    ACTIVE = 1,
    SEALED = 2,
    RETIRING = 3,
    CLEANING = 4,
};

struct BucketKey {
    ServerEpoch server_epoch{};
    uint32_t bucket_id = 0;

    auto operator<=>(const BucketKey&) const = default;
};

// Compare this location only after matching the full object key.
struct AllocationLocation {
    BucketKey bucket;
    uint64_t offset = 0;

    bool operator==(const AllocationLocation&) const = default;
};

}  // namespace mooncake::moonindex
