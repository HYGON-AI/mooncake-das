#include "moonindex/bucket_file.h"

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

}  // namespace mooncake::moonindex
