#include <gtest/gtest.h>
#include <fcntl.h>
#include <sys/uio.h>

#include <cerrno>
#include <cstdarg>
#include <cstring>

#include "storage/distributed/posix_fs_adapter.h"

namespace {
constexpr char kPath[] = "injected-bucket";
constexpr int kFd = 123456;
thread_local int fault;
thread_local int writes;
}  // namespace

// Only this test executable links the wrapped POSIX adapter. Forward calls
// from other code and never touch an actual DFS mount.
extern "C" {
int __real_open(const char*, int, ...);
ssize_t __real_preadv(int, const iovec*, int, off_t);
ssize_t __real_pread(int, void*, size_t, off_t);
ssize_t __real_pwritev(int, const iovec*, int, off_t);

int __wrap_open(const char* path, int flags, ...) {
    if (std::strcmp(path, kPath) == 0) {
        if (fault == EINVAL && !(flags & O_DIRECT)) return kFd;
        errno = fault;
        return -1;
    }
    if ((flags & O_CREAT) || (flags & O_TMPFILE) == O_TMPFILE) {
        va_list args;
        va_start(args, flags);
        const auto mode = va_arg(args, mode_t);
        va_end(args);
        return __real_open(path, flags, mode);
    }
    return __real_open(path, flags);
}

ssize_t __wrap_preadv(int fd, const iovec* iov, int n, off_t offset) {
    if (fd != kFd) return __real_preadv(fd, iov, n, offset);
    errno = fault;
    return -1;
}

ssize_t __wrap_pread(int fd, void* buf, size_t n, off_t offset) {
    if (fd != kFd) return __real_pread(fd, buf, n, offset);
    errno = fault;
    return -1;
}

ssize_t __wrap_pwritev(int fd, const iovec* iov, int n, off_t offset) {
    if (fd != kFd) return __real_pwritev(fd, iov, n, offset);
    ++writes;
    if (fault == EINTR && writes > 1) return iov[0].iov_len;
    errno = fault;
    return -1;
}
}  // extern "C"

namespace mooncake {
namespace {

using E = ErrorCode;

TEST(PosixBucketFault, OnlyFileAbsenceMapsToMissing) {
    PosixFsAdapter ordinary;
    PosixFsAdapter bucket;
    bucket.EnableImmutableBucketReads();
    alignas(4096) char buf[4096];
    iovec aligned{buf, sizeof(buf)}, staged{buf, 3};
    for (int error : {ENOENT, ESTALE, EIO, EACCES, EFAULT}) {
        SCOPED_TRACE(error);
        fault = error;
        const bool missing = error == ESTALE || error == ENOENT;
        const auto read = missing ? E::FILE_NOT_FOUND : E::FILE_READ_FAIL;
        const auto open = missing || error == EIO ? read : E::FILE_OPEN_FAIL;
        const auto direct = error == EFAULT ? E::FILE_INVALID_BUFFER : read;
        EXPECT_EQ(bucket.OpenFileReadOnly(kPath).error(), open);
        EXPECT_EQ(bucket.OpenFileDirect(kPath).error(), open);
        EXPECT_EQ(bucket.ReadAt(kFd, &aligned, 1, 0).error(), read);
        EXPECT_EQ(bucket.DirectReadAt(kFd, &aligned, 1, 0).error(), direct);
        EXPECT_EQ(bucket.DirectReadAt(kFd, &staged, 1, 0).error(), direct);
        const auto write = missing ? E::FILE_NOT_FOUND : E::FILE_WRITE_FAIL;
        EXPECT_EQ(bucket.DirectWriteAt(kFd, &aligned, 1, 0).error(), write);
        EXPECT_EQ(ordinary.DirectWriteAt(kFd, &aligned, 1, 0).error(),
                  E::FILE_WRITE_FAIL);
    }

    fault = ESTALE;
    EXPECT_EQ(ordinary.OpenFileReadOnly(kPath).error(), E::FILE_OPEN_FAIL);
    EXPECT_EQ(ordinary.OpenFileDirect(kPath).error(), E::FILE_OPEN_FAIL);
    EXPECT_EQ(ordinary.ReadAt(kFd, &aligned, 1, 0).error(), E::FILE_READ_FAIL);
    EXPECT_EQ(ordinary.DirectReadAt(kFd, &staged, 1, 0).error(),
              E::FILE_READ_FAIL);
}

TEST(PosixBucketFault, DirectReadFallbackAndWriteRetry) {
    PosixFsAdapter ordinary;
    PosixFsAdapter bucket;
    bucket.EnableImmutableBucketReads();
    alignas(4096) char buf[4096]{};
    iovec iov{buf, sizeof(buf)};
    fault = EINVAL;
    EXPECT_EQ(ordinary.OpenFileDirect(kPath).value(), kFd);
    for (int error : {EINVAL, EOPNOTSUPP}) {
        fault = error;
        EXPECT_EQ(bucket.OpenFileDirect(kPath).error(), E::NOT_SUPPORTED);
        EXPECT_EQ(bucket.DirectReadAt(kFd, &iov, 1, 0).error(),
                  E::NOT_SUPPORTED);
        EXPECT_EQ(bucket.OpenFileDirectReadWriteExisting(kPath).error(),
                  E::NOT_SUPPORTED);
        writes = 0;
        EXPECT_EQ(bucket.DirectWriteAt(kFd, &iov, 1, 0).error(),
                  E::NOT_SUPPORTED);
        EXPECT_EQ(writes, 1);
    }
    writes = 0;
    fault = EINTR;
    EXPECT_EQ(bucket.DirectWriteAt(kFd, &iov, 1, 0).value(), sizeof(buf));
    EXPECT_EQ(writes, 2);
}

}  // namespace
}  // namespace mooncake
