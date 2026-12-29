#pragma once

#include <string>

namespace mooncake {

enum class DfsMountStatus { kPresent, kMissing, kError };

struct DfsMountCheckResult {
    DfsMountStatus status;
    std::string reason;
};

// Only these types require /proc/storage source evidence in CheckDfsMount.
bool IsVendorDfsType(const std::string& fs_type);

// Fresh inspection on every call; no mount or proc records are cached.
// With root_fd, identify exactly that mount by its mnt_id. Otherwise use
// the deepest ancestor in mounts_path (last record wins for the same path).
// Every filesystem must pass the exact type allowlist. Allowed vendor types
// additionally require /proc/storage evidence for that mount's source.
// Ancestors cannot supply evidence for a nested mount. Tests can inject
// proc paths.
DfsMountCheckResult CheckDfsMount(
    const std::string& root, int root_fd = -1,
    const std::string& mounts_path = "/proc/mounts",
    const std::string& storage_path = "/proc/storage");

}  // namespace mooncake
