#pragma once

#include <cerrno>
#include <cstdint>
#include <functional>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

#include "moonindex/types.h"

namespace mooncake::moonindex {

std::optional<std::string> EpochDirName(const ServerEpoch& epoch);
std::optional<std::string> BucketFileName(uint32_t bucket_id);
std::optional<std::string> BucketRelativePath(const BucketKey& key);
// Strict canonical naming whitelist parsers for two-tier reconciliation.
std::optional<ServerEpoch> ParseEpochDirName(std::string_view name);
std::optional<uint32_t> ParseBucketFileName(std::string_view name);

enum class BucketFileProbeStatus : uint8_t {
    kExists = 0,
    kMissing = 1,
    kUnavailable = 2,
};

// A retained nonempty directory is an expected result, not an I/O error.
struct EpochRemoval {
    bool removed;
    bool nonempty;
    EpochRemoval(bool ok, bool retained = false)
        : removed(ok), nonempty(retained) {}
    explicit operator bool() const { return removed; }
};

enum class BucketUnlinkResult : uint8_t {
    kUnlinked = 0,
    kMountUnhealthy = 1,
    kIoError = 2,
    kAlreadyMissing = 3,
};

// Only the creator may remove a file, and only before handing it to a Lane.
struct BucketFile {
    BucketKey key;
    uint64_t device;
    uint64_t inode;
};

struct BucketCreation {
    int error;  // errno, with EEXIST reserved for an exclusive-open collision.
    // A failed resize or close can leave an owned file to clean up.
    std::optional<BucketFile> owned;
};

class BucketFiles {
   public:
    virtual ~BucketFiles() = default;
    virtual BucketCreation Create(const BucketKey& key, uint64_t capacity) = 0;
    // Multi-step backends must recheck before each filesystem mutation.
    // The guard is synchronous and must not be retained by the backend.
    virtual BucketCreation CreateGuarded(
        const BucketKey& key, uint64_t capacity,
        const std::function<bool()>& can_create) {
        if (!can_create || !can_create()) return {ECANCELED, std::nullopt};
        return Create(key, capacity);
    }
    virtual int Remove(const BucketFile& file,
                       const std::function<bool()>& can_remove) = 0;
};

#ifndef _WIN32
class PosixBucketFiles final : public BucketFiles {
   public:
    explicit PosixBucketFiles(std::string root) : root_(std::move(root)) {}
    int EnsureEpochDir(const ServerEpoch& epoch) const;
    BucketCreation Create(const BucketKey& key, uint64_t capacity) override;
    BucketCreation CreateGuarded(
        const BucketKey& key, uint64_t capacity,
        const std::function<bool()>& can_create) override;
    int Remove(const BucketFile& file,
               const std::function<bool()>& can_remove) override;

   private:
    const std::string root_;
};
#endif

}  // namespace mooncake::moonindex
