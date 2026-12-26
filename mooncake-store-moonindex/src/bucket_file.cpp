#include "moonindex/bucket_file.h"

#ifndef _WIN32
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cerrno>
#include <limits>
#include <string_view>
#endif

namespace mooncake::moonindex {

#ifndef _WIN32
namespace {

bool IsValidRoot(std::string_view root) {
    return !root.empty() && root.find('\0') == std::string_view::npos;
}

std::string JoinPath(std::string_view base, std::string_view child) {
    std::string path(base);
    if (!path.empty() && path.back() != '/') {
        path.push_back('/');
    }
    path.append(child);
    return path;
}

class ScopedFd {
   public:
    explicit ScopedFd(int fd = -1) : fd_(fd) {}
    ~ScopedFd() {
        if (fd_ >= 0) {
            ::close(fd_);
        }
    }
    ScopedFd(const ScopedFd&) = delete;
    ScopedFd& operator=(const ScopedFd&) = delete;
    ScopedFd(ScopedFd&& other) noexcept : fd_(other.release()) {}
    ScopedFd& operator=(ScopedFd&&) = delete;

    int get() const { return fd_; }
    int release() {
        const int fd = fd_;
        fd_ = -1;
        return fd;
    }

   private:
    int fd_;
};

ScopedFd OpenEpochDir(const std::string& path, int& out_error) {
    const int fd =
        ::open(path.c_str(), O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
    if (fd < 0) {
        out_error = errno;
        return ScopedFd();
    }
    out_error = 0;
    return ScopedFd(fd);
}

ScopedFd OpenOrCreateEpochDir(const std::string& path, int& out_error,
                              const std::function<bool()>& can_create) {
    auto dir = OpenEpochDir(path, out_error);
    if (dir.get() >= 0 || out_error != ENOENT) {
        return dir;
    }
    // Create only the epoch directory; never synthesize a missing mount root.
    // Tolerate EEXIST from a concurrent creator, then verify it is a real dir.
    if (!can_create()) {
        out_error = ECANCELED;
        return ScopedFd();
    }
    if (::mkdir(path.c_str(), 0755) != 0 && errno != EEXIST) {
        out_error = errno;
        return ScopedFd();
    }
    return OpenEpochDir(path, out_error);
}

}  // namespace

int PosixBucketFiles::EnsureEpochDir(const ServerEpoch& epoch) const {
    const auto epoch_dir = EpochDirName(epoch);
    if (!epoch_dir || !IsValidRoot(root_)) {
        return EINVAL;
    }
    int error = 0;
    auto dir = OpenOrCreateEpochDir(JoinPath(root_, *epoch_dir), error,
                                    [] { return true; });
    if (dir.get() < 0) {
        return error;
    }
    return ::close(dir.release()) == 0 ? 0 : errno;
}

BucketCreation PosixBucketFiles::Create(const BucketKey& key,
                                        uint64_t capacity) {
    return CreateGuarded(key, capacity, [] { return true; });
}

BucketCreation PosixBucketFiles::CreateGuarded(
    const BucketKey& key, uint64_t capacity,
    const std::function<bool()>& can_create) {
    if (!can_create) return {ECANCELED, std::nullopt};
    const auto epoch_dir = EpochDirName(key.server_epoch);
    const auto file_name = BucketFileName(key.bucket_id);
    if (!epoch_dir || !file_name || !IsValidRoot(root_) || capacity == 0 ||
        capacity > static_cast<uint64_t>(std::numeric_limits<off_t>::max())) {
        return {EINVAL, std::nullopt};
    }

    int dir_error = 0;
    auto dir = OpenOrCreateEpochDir(JoinPath(root_, *epoch_dir), dir_error,
                                    can_create);
    if (dir.get() < 0) {
        return {dir_error, std::nullopt};
    }

    if (!can_create()) return {ECANCELED, std::nullopt};
    const int fd = ::openat(dir.get(), file_name->c_str(),
                            O_RDWR | O_CREAT | O_EXCL | O_CLOEXEC, 0644);
    if (fd < 0) {
        const int open_error = errno;
        return {open_error, std::nullopt};
    }

    struct stat st{};
    BucketCreation result{0, std::nullopt};
    if (::fstat(fd, &st) != 0) {
        // Without the identity we cannot safely unlink even a partial file.
        result.error = errno;
    } else {
        result.owned = BucketFile{key, static_cast<uint64_t>(st.st_dev),
                                  static_cast<uint64_t>(st.st_ino)};
        if (!can_create()) {
            result.error = ECANCELED;
        } else if (::ftruncate(fd, static_cast<off_t>(capacity)) != 0) {
            result.error = errno;
        }
    }
    if (::close(fd) != 0 && result.error == 0) {
        result.error = errno;
    }
    return result;
}

int PosixBucketFiles::Remove(const BucketFile& file,
                             const std::function<bool()>& can_remove) {
    const auto epoch_dir = EpochDirName(file.key.server_epoch);
    const auto file_name = BucketFileName(file.key.bucket_id);
    if (!epoch_dir || !file_name || !IsValidRoot(root_) || !can_remove) {
        return EINVAL;
    }

    int dir_error = 0;
    auto dir = OpenEpochDir(JoinPath(root_, *epoch_dir), dir_error);
    if (dir.get() < 0) {
        if (dir_error == ENOTDIR || dir_error == ELOOP) {
            return ESTALE;
        }
        return dir_error;
    }

    struct stat st{};
    if (::fstatat(dir.get(), file_name->c_str(), &st, AT_SYMLINK_NOFOLLOW) !=
        0) {
        const int stat_error = errno;
        return stat_error;
    }
    if (!S_ISREG(st.st_mode) ||
        static_cast<uint64_t>(st.st_dev) != file.device ||
        static_cast<uint64_t>(st.st_ino) != file.inode) {
        return ESTALE;
    }
    if (!can_remove()) {
        return ECANCELED;
    }
    if (::unlinkat(dir.get(), file_name->c_str(), 0) != 0) {
        const int unlink_error = errno;
        return unlink_error;
    }
    return 0;
}
#endif

}  // namespace mooncake::moonindex
