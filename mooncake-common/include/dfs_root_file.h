#pragma once

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cerrno>
#include <cstdint>
#include <functional>
#include <string>
#include <string_view>

#include "dfs_read_probe.h"

namespace mooncake {

enum class DfsRootFileStatus {
    kMatch,
    kMissing,
    kInvalid,
    kIoError,
};

inline DfsRootFileStatus ReadExpectedDfsRootFile(const std::string& path,
                                                 std::string_view expected,
                                                 int root_fd = AT_FDCWD) {
    const int fd = ::openat(root_fd, path.c_str(),
                            O_RDONLY | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK);
    if (fd < 0) {
        return errno == ENOENT ? DfsRootFileStatus::kMissing
                               : DfsRootFileStatus::kIoError;
    }

    struct stat st{};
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
    struct stat current{};
    const bool unchanged =
        ::fstatat(root_fd, path.c_str(), &current, AT_SYMLINK_NOFOLLOW) == 0 &&
        current.st_dev == st.st_dev && current.st_ino == st.st_ino &&
        current.st_size == st.st_size;
    if (::close(fd) != 0 || !unchanged) return DfsRootFileStatus::kIoError;
    if (contents != expected) return DfsRootFileStatus::kInvalid;
    return DfsRootFileStatus::kMatch;
}

inline bool SyncDfsRootDirectory(const std::string& root,
                                 int root_fd = AT_FDCWD) {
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
    return result == 0 || saved_errno == EINVAL || saved_errno == EOPNOTSUPP;
}

inline bool WriteDfsRootFile(int fd, const std::string& contents) {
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

// Use linkat for create-if-absent: rename could overwrite a concurrent winner.
// The caller supplies its existing UUID generator's suffix for this attempt.
inline bool PublishDfsRootFile(const std::string& dir, const std::string& path,
                               const std::string& contents, int root_fd,
                               const std::string& suffix,
                               const std::function<bool()>& valid = {}) {
    const std::string tmp =
        path + "." + std::to_string(::getpid()) + "." + suffix + ".tmp";
    constexpr int flags = O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC | O_NOFOLLOW;
    const int fd = ::openat(root_fd, tmp.c_str(), flags, 0644);
    if (fd < 0) return false;
    const bool written = WriteDfsRootFile(fd, contents);
    const int closed = ::close(fd);
    bool published = false;
    if (written && closed == 0 && (!valid || valid())) {
        published =
            ::linkat(root_fd, tmp.c_str(), root_fd, path.c_str(), 0) == 0 ||
            errno == EEXIST;
    }
    (void)::unlinkat(root_fd, tmp.c_str(), 0);
    // EEXIST alone does not establish that the winner has valid contents.
    return published &&
           ReadExpectedDfsRootFile(path, contents, root_fd) ==
               DfsRootFileStatus::kMatch &&
           SyncDfsRootDirectory(dir, root_fd);
}

// Only called during startup, after the owner has validated and pinned root.
// Check both the directory entry and its descriptor before publishing.
inline bool EnsureDfsReadProbes(
    int root, std::string_view identity, const std::function<bool(int)>& valid,
    const std::function<std::string()>& make_suffix) {
    constexpr int flags = O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC;
    for (size_t i = 0; i < kDfsReadProbeDirectoryNames.size(); ++i) {
        const std::string name(kDfsReadProbeDirectoryNames[i]);
        int dir = ::openat(root, name.c_str(), flags);
        if (dir < 0) {
            if (errno != ENOENT || !valid(root)) return false;
            if (::mkdirat(root, name.c_str(), 0755) != 0 && errno != EEXIST) {
                return false;
            }
            if (!SyncDfsRootDirectory({}, root)) return false;
            dir = ::openat(root, name.c_str(), flags);
            if (dir < 0) return false;
        }
        const auto bound = [&] {
            struct stat opened{}, current{};
            return ::fstat(dir, &opened) == 0 &&
                   ::fstatat(root, name.c_str(), &current,
                             AT_SYMLINK_NOFOLLOW) == 0 &&
                   S_ISDIR(current.st_mode) &&
                   opened.st_dev == current.st_dev &&
                   opened.st_ino == current.st_ino && valid(dir);
        };
        if (!bound()) {
            (void)::close(dir);
            return false;
        }
        const auto bytes = BuildDfsReadProbeContents(identity, i);
        const auto status =
            ReadExpectedDfsRootFile(kDfsReadProbeFileName, bytes, dir);
        bool ok = status == DfsRootFileStatus::kMatch;
        if (status == DfsRootFileStatus::kMissing) {
            ok = PublishDfsRootFile({}, kDfsReadProbeFileName, bytes, dir,
                                    make_suffix(), bound);
        }
        ok = ok && bound();
        if (::close(dir) != 0 || !ok) return false;
    }
    return true;
}

}  // namespace mooncake
