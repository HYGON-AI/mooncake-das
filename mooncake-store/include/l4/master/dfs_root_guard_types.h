#pragma once

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <array>
#include <cerrno>
#include <cstring>
#include <string>
#include <string_view>
#include <utility>

#include "glog/logging.h"

#include "storage/distributed/dfs_filesystem.h"
#include "storage/distributed/dfs_log_limiter.h"
#include "storage/distributed/dfs_mount_health.h"
#include "storage/distributed/dfs_root_identity.h"
#include "random.h"
#include "types.h"

namespace mooncake {
namespace l4 {

// RAII wrapper around ::open(root, O_RDONLY | O_DIRECTORY | O_CLOEXEC).
// Duplicated from master_service_l4.cpp anonymous namespace (unit59).
class DfsIdentityRootFd {
   public:
    explicit DfsIdentityRootFd(const std::string& root)
        : fd_(::open(root.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC)) {}
    ~DfsIdentityRootFd() {
        if (fd_ >= 0) ::close(fd_);
    }
    DfsIdentityRootFd(const DfsIdentityRootFd&) = delete;
    DfsIdentityRootFd& operator=(const DfsIdentityRootFd&) = delete;
    int get() const { return fd_; }

   private:
    int fd_;
};

// Identity publication must still target the mount that was validated by fd.
// This also detects bind mounts whose device numbers and filesystem types match.
// Duplicated from master_service_l4.cpp anonymous namespace (unit59).
inline bool DfsRootMountMatches(const std::string& root, int root_fd) {
    const auto pinned = ReadDfsMountInfo(root_fd);
    const DfsIdentityRootFd current(root);
    if (pinned.mount_id.empty() || current.get() < 0) return false;
    const auto resolved = ReadDfsMountInfo(current.get());
    return pinned.mount_id == resolved.mount_id;
}

enum class DfsRootFileStatus {
    kMatch,
    kMissing,
    kInvalid,
    kIoError,
};

inline bool SyncDfsRootDirectory(const std::string& root,
                                 int root_fd = AT_FDCWD);

inline DfsRootFileStatus ReadExpectedDfsRootFile(const std::string& path,
                                                  std::string_view expected,
                                                  int root_fd = AT_FDCWD) {
    const int fd =
        ::openat(root_fd, path.c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
    if (fd < 0) {
        return errno == ENOENT ? DfsRootFileStatus::kMissing
                              : DfsRootFileStatus::kIoError;
    }

    struct stat st {};
    if (::fstat(fd, &st) != 0 || !S_ISREG(st.st_mode) ||
        static_cast<uint64_t>(st.st_size) != expected.size()) {
        (void)::close(fd);
        return DfsRootFileStatus::kIoError;
    }
    std::string contents(expected.size(), '\0');
    size_t offset = 0;
    while (offset < contents.size()) {
        const ssize_t count =
            ::read(fd, contents.data() + offset, contents.size() - offset);
        if (count < 0 && errno == EINTR) continue;
        if (count <= 0) {
            (void)::close(fd);
            return DfsRootFileStatus::kIoError;
        }
        offset += static_cast<size_t>(count);
    }
    if (::close(fd) != 0) return DfsRootFileStatus::kIoError;
    return std::string_view(contents) == expected ? DfsRootFileStatus::kMatch
                                                   : DfsRootFileStatus::kInvalid;
}

inline bool WriteAll(int fd, const std::string& contents) {
    size_t offset = 0;
    while (offset < contents.size()) {
        const ssize_t count =
            ::write(fd, contents.data() + offset, contents.size() - offset);
        if (count < 0 && errno == EINTR) continue;
        if (count <= 0) return false;
        offset += static_cast<size_t>(count);
    }
    return ::fsync(fd) == 0;
}

inline bool PublishExpectedDfsRootFile(const std::string& root,
                                        const std::string& path,
                                        const std::string& contents,
                                        int root_fd = AT_FDCWD) {
    const UUID suffix = generate_uuid();
    const std::string temp_path =
        path + "." + std::to_string(::getpid()) + "." +
        UuidToString(suffix) + ".tmp";
    const int temp_fd =
        ::openat(root_fd, temp_path.c_str(),
                 O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC | O_NOFOLLOW, 0644);
    if (temp_fd < 0) {
        static DfsLogLimiter log_limiter;
        if (auto suppressed = log_limiter.ShouldLog()) {
            LOG(ERROR) << "Failed to create DFS root temp file " << temp_path
                       << ": " << std::strerror(errno)
                       << ", suppressed=" << *suppressed;
        }
        return false;
    }

    const bool temp_written = WriteAll(temp_fd, contents);
    const int close_result = ::close(temp_fd);
    if (!temp_written || close_result != 0) {
        const int saved_errno = errno;
        ::unlinkat(root_fd, temp_path.c_str(), 0);
        static DfsLogLimiter log_limiter;
        if (auto suppressed = log_limiter.ShouldLog()) {
            LOG(ERROR) << "Failed to write DFS root temp file " << temp_path
                       << ": " << std::strerror(saved_errno)
                       << ", suppressed=" << *suppressed;
        }
        return false;
    }

    const int publish_result =
        ::linkat(root_fd, temp_path.c_str(), root_fd, path.c_str(), 0);
    const int publish_errno = errno;
    (void)::unlinkat(root_fd, temp_path.c_str(), 0);
    if (publish_result != 0 && publish_errno != EEXIST) {
        static DfsLogLimiter log_limiter;
        if (auto suppressed = log_limiter.ShouldLog()) {
            LOG(ERROR) << "Failed to publish DFS root file " << path << ": "
                       << std::strerror(publish_errno)
                       << ", suppressed=" << *suppressed;
        }
        return false;
    }

    if (ReadExpectedDfsRootFile(path, contents, root_fd) !=
        DfsRootFileStatus::kMatch) {
        return false;
    }
    if (!SyncDfsRootDirectory(root, root_fd)) {
        static DfsLogLimiter log_limiter;
        if (auto suppressed = log_limiter.ShouldLog()) {
            LOG(ERROR) << "Failed to sync DFS root directory " << root
                       << ", suppressed=" << *suppressed;
        }
        return false;
    }
    return true;
}

// Syncs the root directory's metadata to disk. Tolerates filesystems that
// don't support fsync on directories.
// Promoted from master_service_l4.cpp anonymous namespace (unit60).
inline bool SyncDfsRootDirectory(const std::string& root, int root_fd) {
    if (root_fd != AT_FDCWD) {
        return ::fsync(root_fd) == 0 || errno == EINVAL || errno == EOPNOTSUPP;
    }
    const int fd = ::open(root.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (fd < 0) {
        return errno == EINVAL || errno == EOPNOTSUPP;
    }
    const int result = ::fsync(fd);
    const int saved_errno = errno;
    ::close(fd);
    return result == 0 || saved_errno == EINVAL ||
           saved_errno == EOPNOTSUPP;
}

// Creates a probe directory under root if missing, then syncs the parent.
// Promoted from master_service_l4.cpp anonymous namespace (unit60).
inline bool EnsureDfsProbeDirectory(const std::string& root,
                                    std::string_view directory_name) {
    const std::string path = root + "/" + std::string(directory_name);
    struct stat st {};
    if (::lstat(path.c_str(), &st) == 0) return S_ISDIR(st.st_mode);
    if (errno != ENOENT) return false;

    if (::mkdir(path.c_str(), 0755) != 0) {
        if (errno != EEXIST || ::lstat(path.c_str(), &st) != 0 ||
            !S_ISDIR(st.st_mode)) {
            return false;
        }
    }
    return SyncDfsRootDirectory(root);
}

// Reads and parses the DFS root identity file.
// Promoted from master_service_l4.cpp anonymous namespace (unit61).
inline bool ReadDfsRootIdentity(const std::string& marker_path,
                                 const std::string& cluster_id,
                                 std::string& identity, bool& missing,
                                 int root_fd) {
    missing = false;
    const int fd = ::openat(root_fd, marker_path.c_str(),
                            O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
    if (fd < 0) {
        missing = errno == ENOENT;
        return false;
    }

    struct stat st {};
    bool valid = ::fstat(fd, &st) == 0 && S_ISREG(st.st_mode) &&
                 st.st_size > 0 &&
                 static_cast<uint64_t>(st.st_size) <= kMaxDfsRootIdentitySize;
    std::string contents;
    if (valid) {
        contents.resize(static_cast<size_t>(st.st_size));
        size_t offset = 0;
        while (offset < contents.size()) {
            const ssize_t count =
                ::read(fd, contents.data() + offset, contents.size() - offset);
            if (count < 0 && errno == EINTR) continue;
            if (count <= 0) {
                valid = false;
                break;
            }
            offset += static_cast<size_t>(count);
        }
    }
    const int close_result = ::close(fd);
    if (close_result != 0 || !valid ||
        !ParseDfsRootIdentity(contents, cluster_id, identity)) {
        identity.clear();
        return false;
    }
    return true;
}

// Ensures the DFS root identity file exists with valid contents.
// Promoted from master_service_l4.cpp anonymous namespace (unit61).
inline bool EnsureDfsRootIdentity(const std::string& root,
                                  const std::string& cluster_id,
                                  std::string& identity, int root_fd) {
    if (!IsValidClusterIdComponent(cluster_id)) {
        LOG(ERROR) << "Invalid cluster id for DFS root identity: " << cluster_id;
        return false;
    }

    const std::string marker_path = kDfsRootIdentityFileName;
    bool missing = false;
    if (ReadDfsRootIdentity(marker_path, cluster_id, identity, missing,
                            root_fd)) {
        return true;
    }
    if (!missing) {
        static DfsLogLimiter log_limiter;
        if (auto suppressed = log_limiter.ShouldLog()) {
            LOG(ERROR) << "DFS root identity marker is invalid or belongs to "
                          "a different cluster: "
                       << marker_path << ", suppressed=" << *suppressed;
        }
        return false;
    }

    // A concurrent initializer may win publication; the losing initializer
    // adopts the winner after validating the published identity. Cached
    // identities must match exactly so recovery never changes root identity.
    const bool restoring_cached_identity = !identity.empty();
    std::string candidate = identity;
    if (restoring_cached_identity) {
        std::string parsed;
        if (!ParseDfsRootIdentity(candidate, cluster_id, parsed) ||
            parsed != candidate) {
            LOG(ERROR) << "Refusing to restore an invalid cached DFS root "
                          "identity for "
                       << marker_path;
            return false;
        }
    } else {
        const UUID token{
            randomUniform<uint64_t>(0, std::numeric_limits<uint64_t>::max()),
            randomUniform<uint64_t>(0, std::numeric_limits<uint64_t>::max())};
        candidate = SerializeDfsRootIdentity(cluster_id, token);
        if (candidate.empty()) return false;
    }

    if (!PublishExpectedDfsRootFile(root, marker_path, candidate, root_fd)) {
        if (!restoring_cached_identity &&
            ReadDfsRootIdentity(marker_path, cluster_id, identity, missing,
                                root_fd)) {
            return SyncDfsRootDirectory(root, root_fd);
        }
        static DfsLogLimiter log_limiter;
        if (auto suppressed = log_limiter.ShouldLog()) {
            LOG(ERROR) << "Failed to publish or validate DFS root identity "
                       << marker_path << ", suppressed=" << *suppressed;
        }
        return false;
    }

    identity = std::move(candidate);
    return true;
}

// Exercises a small write/fsync/unlink round-trip on the DFS root to verify
// it is writable. Returns false with a human-readable error on failure.
// Promoted from master_service_l4.cpp anonymous namespace (unit62).
inline bool ProbeDfsRootWritable(const std::string& root, std::string& error) {
    constexpr size_t kProbeSize = 4096;
    const std::string path =
        root + "/.mooncake_dfs_init_probe." + std::to_string(::getpid()) +
        "." + UuidToString(generate_uuid());
    const int fd = ::open(
        path.c_str(),
        O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC | O_NOFOLLOW, 0600);
    if (fd < 0) {
        error = "create " + path + ": " + std::strerror(errno);
        return false;
    }

    std::array<char, kProbeSize> contents{};
    size_t offset = 0;
    int failure_errno = 0;
    while (offset < contents.size()) {
        const ssize_t written =
            ::write(fd, contents.data() + offset, contents.size() - offset);
        if (written < 0 && errno == EINTR) continue;
        if (written <= 0) {
            failure_errno = written < 0 ? errno : EIO;
            break;
        }
        offset += static_cast<size_t>(written);
    }
    if (failure_errno == 0 && ::fdatasync(fd) != 0) failure_errno = errno;
    if (::close(fd) != 0 && failure_errno == 0) failure_errno = errno;

    if (::unlink(path.c_str()) != 0 && failure_errno == 0) {
        failure_errno = errno;
    }
    if (failure_errno == 0 && !SyncDfsRootDirectory(root)) {
        failure_errno = EIO;
    }
    if (failure_errno != 0) {
        ::unlink(path.c_str());
        error = "write/sync/remove " + path + ": " +
                std::strerror(failure_errno);
        return false;
    }
    return true;
}

}  // namespace l4
}  // namespace mooncake
