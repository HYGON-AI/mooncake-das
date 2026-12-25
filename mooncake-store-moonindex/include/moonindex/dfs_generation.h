#pragma once

#include <bit>
#include <cstdint>
#include <limits>
#include <optional>

#include "moonindex/types.h"

namespace mooncake::moonindex {

// Within one process, IDs never wrap and a bucket's tail never retreats.
// The V2 generation is the bucket ID and a zero-based aligned block number.
// The process epoch is checked separately, before dispatching completions.
constexpr uint64_t kMaxGenerationBlocks = uint64_t{1} << 32;

struct DfsLayout {
    uint64_t bucket_capacity;
    uint64_t alignment;
};

constexpr bool IsEncodableLayout(DfsLayout config) {
    const auto size = config.bucket_capacity;
    const auto unit = config.alignment;
    return unit >= 4096 && std::has_single_bit(unit) && size >= unit &&
           size <= std::numeric_limits<int64_t>::max() && size % unit == 0 &&
           size / unit <= kMaxGenerationBlocks;
}

[[nodiscard]] constexpr std::optional<uint64_t> EncodeDfsGeneration(
    DfsLayout config, uint32_t bucket_id, uint64_t offset) {
    if (!IsValidBucketId(bucket_id) || !IsEncodableLayout(config) ||
        offset >= config.bucket_capacity || offset % config.alignment != 0) {
        return std::nullopt;
    }
    return (uint64_t{bucket_id} << 32) | (offset / config.alignment);
}

// Check the wire value without multiplying an untrusted block number.
constexpr bool IsValidDfsGeneration(DfsLayout config, uint64_t generation) {
    const auto id = static_cast<uint32_t>(generation >> 32);
    const auto block = static_cast<uint32_t>(generation);
    return IsValidBucketId(id) && IsEncodableLayout(config) &&
           block < config.bucket_capacity / config.alignment;
}

struct DfsPosition {
    uint32_t bucket_id;
    uint64_t offset;
};

[[nodiscard]] constexpr std::optional<DfsPosition> DecodeDfsGeneration(
    DfsLayout config, uint64_t generation) {
    if (!IsValidDfsGeneration(config, generation)) return std::nullopt;
    const auto block = static_cast<uint32_t>(generation);
    return DfsPosition{static_cast<uint32_t>(generation >> 32),
                       block * config.alignment};
}

}  // namespace mooncake::moonindex
