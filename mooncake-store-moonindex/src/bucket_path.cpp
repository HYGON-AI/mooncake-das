#include "moonindex/bucket_file.h"

#include <limits>
#include <string_view>

namespace mooncake::moonindex {

std::optional<std::string> EpochDirName(const ServerEpoch& epoch) {
    auto formatted = FormatServerEpoch(epoch);
    if (!formatted) {
        return std::nullopt;
    }
    return "epoch_" + *formatted;
}

std::optional<std::string> BucketFileName(uint32_t bucket_id) {
    if (!IsValidBucketId(bucket_id)) {
        return std::nullopt;
    }
    auto id = std::to_string(bucket_id);
    if (id.size() < 6) {
        id.insert(0, 6 - id.size(), '0');
    }
    return "bucket_" + id + ".data";
}

std::optional<std::string> BucketRelativePath(const BucketKey& key) {
    auto dir = EpochDirName(key.server_epoch);
    auto file = BucketFileName(key.bucket_id);
    if (!dir || !file) {
        return std::nullopt;
    }
    return *dir + "/" + *file;
}

std::optional<ServerEpoch> ParseEpochDirName(std::string_view name) {
    constexpr std::string_view kPrefix = "epoch_";
    if (!name.starts_with(kPrefix)) {
        return std::nullopt;
    }
    const auto parsed = ParseServerEpoch(name.substr(kPrefix.size()));
    if (!parsed) {
        return std::nullopt;
    }
    const auto canonical = EpochDirName(*parsed);
    if (!canonical || *canonical != name) {
        return std::nullopt;
    }
    return parsed;
}

std::optional<uint32_t> ParseBucketFileName(std::string_view name) {
    constexpr std::string_view kPrefix = "bucket_";
    constexpr std::string_view kSuffix = ".data";
    if (!name.starts_with(kPrefix) || !name.ends_with(kSuffix) ||
        name.size() < kPrefix.size() + kSuffix.size() + 6) {
        return std::nullopt;
    }
    const size_t digits_len = name.size() - kPrefix.size() - kSuffix.size();
    const std::string_view digits = name.substr(kPrefix.size(), digits_len);
    uint64_t value = 0;
    const uint64_t max_id =
        static_cast<uint64_t>(std::numeric_limits<int32_t>::max());
    for (char c : digits) {
        if (c < '0' || c > '9') {
            return std::nullopt;
        }
        value = value * 10 + static_cast<uint64_t>(c - '0');
        if (value > max_id) {
            return std::nullopt;
        }
    }
    const auto id = static_cast<uint32_t>(value);
    const auto canonical = BucketFileName(id);
    if (!canonical || *canonical != name) {
        return std::nullopt;
    }
    return id;
}

}  // namespace mooncake::moonindex
