#pragma once

#include <array>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <variant>

#include "moonindex/bucket_entry_state.h"

namespace mooncake::moonindex {

using ObjectKey = std::string;
using ServerEpoch = std::array<uint8_t, 16>;

// file_path carries only a canonical lowercase UUID v4 in network byte order.
std::optional<ServerEpoch> ParseServerEpoch(std::string_view text);
std::optional<std::string> FormatServerEpoch(const ServerEpoch& epoch);

constexpr bool IsValidBucketId(uint32_t id) {
    // The replica's shard_idx is signed.
    return id > 0 && id <= INT32_MAX;
}

struct BucketKey {
    ServerEpoch server_epoch{};
    uint32_t bucket_id = 0;

    bool operator==(const BucketKey&) const = default;
};

// Compare this location only after matching the full object key.
struct AllocationLocation {
    BucketKey bucket;
    uint64_t offset = 0;

    bool operator==(const AllocationLocation&) const = default;
};

// Logical records only. The database adapter owns their byte encoding.
struct ObjectIndex {
    struct Pending {
        uint64_t put_start_time_s;
    };
    struct Committed {
        std::optional<uint32_t> crc32c;
    };

    ObjectKey key;
    AllocationLocation location;
    uint64_t object_size = 0;
    std::variant<Pending, Committed> value;

    BucketEntryState state() const {
        return std::holds_alternative<Pending>(value)
                   ? BucketEntryState::PENDING
                   : BucketEntryState::COMMITTED;
    }
};

// The reverse index has an empty value.
struct BucketMember {
    BucketKey bucket;
    ObjectKey key;
};

struct BucketState {
    enum class State : uint8_t { ACTIVE, SEALED, CLEANING };

    BucketKey bucket;
    State state;
    uint64_t state_changed_s;
    bool is_low_utilization;
};

struct BucketAccess {
    BucketKey bucket;
    uint64_t last_access_s;
};

}  // namespace mooncake::moonindex
