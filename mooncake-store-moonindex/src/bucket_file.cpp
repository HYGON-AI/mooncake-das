#include "moonindex/bucket_file.h"

#ifndef _WIN32
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cerrno>
#include <limits>
#endif

namespace mooncake::moonindex {

std::optional<std::string> BucketFileName(const BucketKey& key) {
    auto epoch = FormatServerEpoch(key.server_epoch);
    if (!epoch || !IsValidBucketId(key.bucket_id)) {
        return std::nullopt;
    }
    auto id = std::to_string(key.bucket_id);
    if (id.size() < 6) {
        id.insert(0, 6 - id.size(), '0');
    }
    return "bucket_" + *epoch + "_" + id + ".data";
}

#ifndef _WIN32
BucketCreation PosixBucketFiles::Create(const BucketKey& key,
                                        uint64_t capacity) {
    const auto name = BucketFileName(key);
    if (!name || root_.empty() || root_.find('\0') != std::string::npos ||
        capacity == 0 || capacity > std::numeric_limits<off_t>::max()) {
        return {EINVAL, std::nullopt};
    }

    const int fd = ::open((root_ + "/" + *name).c_str(),
                          O_RDWR | O_CREAT | O_EXCL | O_CLOEXEC, 0644);
    if (fd < 0) {
        return {errno, std::nullopt};
    }

    struct stat st{};
    BucketCreation result{0, std::nullopt};
    if (::fstat(fd, &st) != 0) {
        // Without the identity we cannot safely unlink even a partial file.
        result.error = errno;
    } else {
        result.owned = BucketFile{key, st.st_dev, st.st_ino};
        if (::ftruncate(fd, static_cast<off_t>(capacity)) != 0) {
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
    const auto name = BucketFileName(file.key);
    if (!name || root_.empty() || root_.find('\0') != std::string::npos) {
        return EINVAL;
    }
    const auto path = root_ + "/" + *name;
    struct stat st{};
    if (::lstat(path.c_str(), &st) != 0) {
        return errno;
    }
    if (!S_ISREG(st.st_mode) || st.st_dev != file.device ||
        st.st_ino != file.inode) {
        return ESTALE;
    }
    if (!can_remove()) {
        return ECANCELED;
    }
    return ::unlink(path.c_str()) == 0 ? 0 : errno;
}
#endif

}  // namespace mooncake::moonindex
