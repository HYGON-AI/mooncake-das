#pragma once

#include <bit>
#include <cstdint>
#include <limits>
#include <optional>

#include "moonindex/types.h"

namespace mooncake::moonindex {

constexpr uint64_t kMinBucketAlignment = 4096;

// Canonical bucket entry layout: [value bytes][zero padding].
struct BucketEntryLayout {
    uint64_t offset = 0;
    uint64_t object_size = 0;
    uint64_t aligned_size = 0;

    constexpr uint64_t end() const { return offset + aligned_size; }
    bool operator==(const BucketEntryLayout&) const = default;
};

constexpr bool IsValidBucketAlignment(uint64_t alignment) {
    return alignment >= kMinBucketAlignment && std::has_single_bit(alignment);
}

constexpr std::optional<uint64_t> CheckedAlignUp(uint64_t value,
                                                 uint64_t alignment) {
    if (!IsValidBucketAlignment(alignment) ||
        value > std::numeric_limits<uint64_t>::max() - (alignment - 1)) {
        return std::nullopt;
    }
    return (value + alignment - 1) & ~(alignment - 1);
}

constexpr std::optional<BucketEntryLayout> ComputeBucketEntryLayout(
    uint64_t cursor, uint64_t value_size, uint64_t alignment) {
    if (value_size == 0 || value_size > kMaxObjectSize) {
        return std::nullopt;
    }
    const auto offset = CheckedAlignUp(cursor, alignment);
    const auto aligned_size = CheckedAlignUp(value_size, alignment);
    if (!offset || !aligned_size ||
        *aligned_size > std::numeric_limits<uint64_t>::max() - *offset) {
        return std::nullopt;
    }
    return BucketEntryLayout{*offset, value_size, *aligned_size};
}

constexpr std::optional<BucketEntryLayout> RebuildBucketEntryLayout(
    uint64_t offset, uint64_t object_size, uint64_t alignment) {
    if (!IsValidBucketAlignment(alignment) || offset % alignment != 0) {
        return std::nullopt;
    }
    const auto layout =
        ComputeBucketEntryLayout(offset, object_size, alignment);
    if (!layout || layout->offset != offset) {
        return std::nullopt;
    }
    return layout;
}

constexpr bool FitsInBucket(const BucketEntryLayout& layout,
                            uint64_t bucket_capacity) {
    return layout.aligned_size <= bucket_capacity &&
           layout.offset <= bucket_capacity - layout.aligned_size;
}

}  // namespace mooncake::moonindex
