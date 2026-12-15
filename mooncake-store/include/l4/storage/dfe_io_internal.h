#pragma once

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <cstdint>
#include <exception>
#include <limits>
#include <mutex>
#include <thread>
#include <vector>

#include "config/distributed_storage_config.h"
#include "ext/dfe_loader.h"
#include "storage/distributed/fs_adapter.h"
#include "glog/logging.h"
#include "storage/distributed/dfs_log_limiter.h"

namespace mooncake::l4 {

inline bool DfeDataPlaneAvailable(const DistributedStorageConfig& config) {
    return config.fs_adapter_type == "posix" &&
           mooncake::ext::DfeProvider::Instance().available();
}

inline bool ExtStatusNeedsBaselineFallback(int32_t status) {
    return status == MOONCAKE_EXT_STATUS_INVALID_ARGUMENT ||
           status == MOONCAKE_EXT_STATUS_UNAVAILABLE;
}

inline void LogDfeBaselineFallback(const char* direction, size_t count) {
    static std::atomic<uint64_t> batches{0};
    static std::atomic<uint64_t> requests{0};
    const uint64_t total_batches =
        batches.fetch_add(1, std::memory_order_relaxed) + 1;
    const uint64_t total_requests =
        requests.fetch_add(count, std::memory_order_relaxed) + count;
    static DfsLogLimiter limiter;
    if (auto suppressed = limiter.ShouldLog()) {
        LOG(WARNING) << "DFS " << direction
                     << " batch rejected by the extension; redoing only the "
                        "rejected items on the baseline path: requests="
                     << count << ", fallback_batches=" << total_batches
                     << ", fallback_requests=" << total_requests
                     << ", suppressed=" << *suppressed;
    }
}

inline constexpr size_t kMaxIovPerSyscall = 1024;

inline int ExecuteDfeAdapterIo(void* raw_context, int64_t fd,
                               mooncake_ext_iovec* ext_iovs,
                               uint64_t iovec_count, uint64_t offset,
                               uint64_t total_size, uint32_t op,
                               uint32_t direct_io, uint64_t* bytes_done,
                               int32_t* error_code) {
    try {
        if (raw_context == nullptr || bytes_done == nullptr ||
            error_code == nullptr ||
            (iovec_count != 0 && ext_iovs == nullptr) ||
            (op != MOONCAKE_EXT_IO_READ && op != MOONCAKE_EXT_IO_WRITE)) {
            return MOONCAKE_EXT_STATUS_INVALID_ARGUMENT;
        }
        auto* adapter = static_cast<FileSystemAdapter*>(raw_context);
        uint64_t declared = 0;
        for (uint64_t i = 0; i < iovec_count; ++i) {
            if (ext_iovs[i].base == nullptr && ext_iovs[i].length != 0) {
                return MOONCAKE_EXT_STATUS_INVALID_ARGUMENT;
            }
            if (ext_iovs[i].length >
                std::numeric_limits<uint64_t>::max() - declared) {
                return MOONCAKE_EXT_STATUS_INVALID_ARGUMENT;
            }
            declared += ext_iovs[i].length;
        }
        if (declared != total_size) {
            return MOONCAKE_EXT_STATUS_INVALID_ARGUMENT;
        }

        *bytes_done = 0;
        *error_code = 0;
        uint64_t iov_index = 0;
        uint64_t consumed = 0;
        std::vector<iovec> iovs;
        while (iov_index < iovec_count) {
            const size_t remaining_iovs =
                static_cast<size_t>(iovec_count - iov_index);
            const size_t count = std::min(kMaxIovPerSyscall, remaining_iovs);
            iovs.clear();
            iovs.reserve(count);
            uint64_t chunk_bytes = 0;
            for (size_t i = 0; i < count; ++i) {
                const auto& source = ext_iovs[iov_index + i];
                const uint64_t start = i == 0 ? consumed : 0;
                const uint64_t length = source.length - start;
                if (length >
                    std::numeric_limits<uint64_t>::max() - chunk_bytes) {
                    return MOONCAKE_EXT_STATUS_INVALID_ARGUMENT;
                }
                void* base = length == 0
                                 ? source.base
                                 : static_cast<char*>(source.base) + start;
                iovs.push_back({base, static_cast<size_t>(length)});
                chunk_bytes += length;
            }
            if (chunk_bytes == 0) {
                iov_index += count;
                consumed = 0;
                continue;
            }
            const int io_fd = static_cast<int>(fd);
            const int io_iovcnt = static_cast<int>(iovs.size());
            const int64_t io_offset =
                static_cast<int64_t>(offset + *bytes_done);
            tl::expected<size_t, ErrorCode> result;
            if (op == MOONCAKE_EXT_IO_WRITE) {
                result = direct_io
                             ? adapter->DirectWriteAt(io_fd, iovs.data(),
                                                      io_iovcnt, io_offset)
                             : adapter->WriteAt(io_fd, iovs.data(), io_iovcnt,
                                                io_offset);
            } else {
                result = direct_io
                             ? adapter->DirectReadAt(io_fd, iovs.data(),
                                                     io_iovcnt, io_offset)
                             : adapter->ReadAt(io_fd, iovs.data(), io_iovcnt,
                                               io_offset);
            }
            if (!result) {
                if (result.error() == ErrorCode::NOT_SUPPORTED) {
                    if (op == MOONCAKE_EXT_IO_WRITE) {
                        *error_code = EOPNOTSUPP;
                        return MOONCAKE_EXT_STATUS_IO_ERROR;
                    }
                    return MOONCAKE_EXT_STATUS_NOT_SUPPORTED;
                }
                if (op == MOONCAKE_EXT_IO_READ && direct_io &&
                    result.error() == ErrorCode::FILE_INVALID_BUFFER) {
                    *error_code = EFAULT;
                    return MOONCAKE_EXT_STATUS_IO_ERROR;
                }
                *error_code = result.error() == ErrorCode::FILE_NOT_FOUND
                                  ? ENOENT
                                  : 0;
                return MOONCAKE_EXT_STATUS_IO_ERROR;
            }
            if (*result == 0 || *result > chunk_bytes ||
                *result > total_size || *bytes_done > total_size - *result) {
                return MOONCAKE_EXT_STATUS_IO_ERROR;
            }
            *bytes_done += *result;
            uint64_t advanced = *result;
            while (advanced > 0) {
                const uint64_t available =
                    ext_iovs[iov_index].length - consumed;
                const uint64_t step = std::min(advanced, available);
                consumed += step;
                advanced -= step;
                if (consumed == ext_iovs[iov_index].length) {
                    ++iov_index;
                    consumed = 0;
                }
            }
        }
        return *bytes_done == total_size ? MOONCAKE_EXT_STATUS_OK
                                         : MOONCAKE_EXT_STATUS_IO_ERROR;
    } catch (...) {
        if (bytes_done != nullptr) *bytes_done = 0;
        if (error_code != nullptr) *error_code = 0;
        return MOONCAKE_EXT_STATUS_IO_ERROR;
    }
}

inline constexpr size_t kFallbackThreads = 32;

template <typename F>
void RunParallel(size_t count, size_t max_threads, F&& fn) {
    if (count == 0) return;
    const size_t workers = std::min(max_threads == 0 ? size_t{1} : max_threads,
                                    count);
    if (workers <= 1) {
        for (size_t i = 0; i < count; ++i) fn(i);
        return;
    }
    std::atomic<size_t> next{0};
    std::exception_ptr eptr;
    std::mutex eptr_mutex;
    const auto worker = [&] {
        try {
            for (size_t i = next.fetch_add(1, std::memory_order_relaxed);
                 i < count;
                 i = next.fetch_add(1, std::memory_order_relaxed)) {
                fn(i);
            }
        } catch (...) {
            std::lock_guard<std::mutex> lock(eptr_mutex);
            if (!eptr) eptr = std::current_exception();
        }
    };
    std::vector<std::thread> pool;
    pool.reserve(workers);
    for (size_t i = 0; i < workers; ++i) {
        try {
            pool.emplace_back(worker);
        } catch (...) {
            break;
        }
    }
    try {
        worker();
    } catch (...) {
        std::lock_guard<std::mutex> lock(eptr_mutex);
        if (!eptr) eptr = std::current_exception();
    }
    for (auto& thread : pool) thread.join();
    if (eptr) std::rethrow_exception(eptr);
}

}  // namespace mooncake::l4
