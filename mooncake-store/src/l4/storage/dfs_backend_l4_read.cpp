#include "storage/distributed/distributed_storage_backend.h"
#include "l4/storage/dfe_io_internal.h"

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <exception>
#include <limits>
#include <mutex>
#include <thread>
#include <utility>

#include "ext/dfe_loader.h"
#include "storage/distributed/dfs_log_limiter.h"
#include "types.h"
#include "utils.h"

namespace mooncake {
namespace {

ErrorCode MapExtReadFailure(int32_t status, int32_t error_code) {
    switch (status) {
        case MOONCAKE_EXT_STATUS_NO_SPACE:
            return ErrorCode::NO_AVAILABLE_HANDLE;
        case MOONCAKE_EXT_STATUS_NOT_SUPPORTED:
            return ErrorCode::NOT_SUPPORTED;
        case MOONCAKE_EXT_STATUS_IO_ERROR:
            // The provider or public executor supplies an error code for
            // mappings that preserve baseline semantics (for example ENOENT
            // and EOPNOTSUPP); other adapter errors are intentionally generic.
            return error_code == ENOENT ? ErrorCode::FILE_NOT_FOUND
                                        : ErrorCode::FILE_READ_FAIL;
        case MOONCAKE_EXT_STATUS_DISABLED:
            return ErrorCode::NOT_SUPPORTED;
        default:
            return ErrorCode::FILE_READ_FAIL;
    }
}

}  // namespace

std::vector<DistributedStorageBackend::ReadTask>
DistributedStorageBackend::PrepareReadTasks(
    const std::vector<DfsReadRequest>& requests,
    std::vector<tl::expected<void, ErrorCode>>& results) {
    std::vector<ReadTask> tasks;
    tasks.reserve(requests.size());
    for (size_t i = 0; i < requests.size(); ++i) {
        const auto& request = requests[i];
        auto target = ResolveTarget(
            request.descriptor, request.key, /*for_read=*/true,
            /*prefer_direct=*/!IsBucketMode() ||
                distributed_config_.direct_read_enabled);
        if (!target) {
            results[i] = tl::make_unexpected(target.error());
            continue;
        }

        uint64_t capacity = 0;
        bool invalid = false;
        for (const auto& slice : request.slices) {
            if ((!slice.ptr && slice.size != 0) ||
                slice.size > std::numeric_limits<uint64_t>::max() - capacity) {
                invalid = true;
                break;
            }
            capacity += slice.size;
        }
        uint64_t value_offset = 0;
        uint64_t read_bytes = request.descriptor.object_size;
        if (request.range_read) {
            value_offset = request.value_offset;
            if (value_offset > request.descriptor.object_size ||
                capacity > request.descriptor.object_size - value_offset) {
                invalid = true;
            }
            read_bytes = capacity;
            auto size = fs_adapter_->GetFileSize(target->keepalive->path);
            if (!size || *size < request.descriptor.offset +
                                    request.descriptor.object_size) {
                results[i] = tl::make_unexpected(
                    size ? ErrorCode::FILE_READ_FAIL : size.error());
                continue;
            }
        }
        if (invalid || capacity < read_bytes) continue;

        ReadTask task;
        task.target = std::move(*target);
        task.io_offset = request.descriptor.offset + value_offset;
        task.total_size = request.range_read
                              ? read_bytes
                              : (IsBucketMode() ? request.descriptor.aligned_size
                                                : request.descriptor.object_size);
        task.direct_read = distributed_config_.direct_read_enabled &&
                           task.target.direct_read;
        task.entries.push_back({i, task.io_offset});
        tasks.push_back(std::move(task));
    }
    return tasks;
}

}  // namespace mooncake

namespace mooncake {

namespace {
// The baseline batch reader runs tasks concurrently; the DFE merge path uses
// the shared kFallbackThreads from dfe_io_internal.h instead.
constexpr size_t kBaselineReadThreads = 128;
}  // namespace

using l4::DfeDataPlaneAvailable;
using l4::ExtStatusNeedsBaselineFallback;
using l4::ExecuteDfeAdapterIo;
using l4::kFallbackThreads;
using l4::kMaxIovPerSyscall;
using l4::LogDfeBaselineFallback;
using l4::RunParallel;

// Each task now carries exactly one request. Reads scatter straight into the
// caller's slices; the optional private extension may merge and parallelize
// them across equally-shaped tasks.
void DistributedStorageBackend::ExecuteReadTask(
    const ReadTask& task, const std::vector<DfsReadRequest>& requests,
    std::vector<tl::expected<void, ErrorCode>>& results) {
    ExecuteSingleReadTask(task, requests, results);
}

tl::expected<DistributedStorageBackend::ResolvedTarget, ErrorCode>
DistributedStorageBackend::ResolveBufferedReadFallback(
    const DfsReadRequest& request) {
    auto target = ResolveTarget(request.descriptor, request.key,
                                /*for_read=*/true, /*prefer_direct=*/false);
    if (target) {
        LOG_FIRST_N(WARNING, 1)
            << "DFS direct read returned EFAULT; retrying with buffered I/O";
    }
    return target;
}

tl::expected<size_t, ErrorCode> DistributedStorageBackend::ReadTaskAt(
    const ReadTask& task, const DfsReadRequest& request, iovec* iov,
    int iovcnt, int64_t offset) {
    if (!task.direct_read) {
        return fs_adapter_->ReadAt(task.target.fd, iov, iovcnt, offset);
    }
    auto direct = fs_adapter_->DirectReadAt(task.target.fd, iov, iovcnt, offset);
    if (direct || direct.error() != ErrorCode::FILE_INVALID_BUFFER ||
        distributed_config_.fs_adapter_type != "posix") {
        return direct;
    }
    // O_DIRECT may reject an otherwise writable accelerator host mapping.
    // Let the kernel validate the same destination on the buffered path.
    auto target = ResolveBufferedReadFallback(request);
    if (!target) return tl::make_unexpected(target.error());
    return fs_adapter_->ReadAt(target->fd, iov, iovcnt, offset);
}

void DistributedStorageBackend::ExecuteSingleReadTask(
    const ReadTask& task, const std::vector<DfsReadRequest>& requests,
    std::vector<tl::expected<void, ErrorCode>>& results) {
    if (task.entries.empty()) return;
    const auto& entry = task.entries.front();
    const auto& request = requests[entry.request_index];
    // Read the full aligned size (value + padding) in bucket mode so the
    // iovec length is a multiple of the alignment, letting O_DIRECT skip the
    // adapter's staged bounce. The trailing padding lands in the arena slot but
    // is never scattered to the caller.
    const uint64_t read_size = task.total_size;

    std::vector<iovec> iovs;
    iovs.reserve(request.slices.size() + 1);
    uint64_t collected = 0;
    for (const auto& slice : request.slices) {
        if (collected >= read_size) break;
        const uint64_t size = std::min<uint64_t>(slice.size, read_size - collected);
        if (size != 0) {
            iovs.push_back({slice.ptr, static_cast<size_t>(size)});
            collected += size;
        }
    }
    // Slices may cover only object_size while the read covers the whole reserved
    // range, so the shortfall is absorbed by a sink. Size it from the actual gap
    // rather than one alignment unit, so a reservation larger than the
    // configured alignment cannot overflow the sink.
    std::vector<char> sink;
    if (collected < read_size) {
        sink.resize(static_cast<size_t>(read_size - collected));
        iovs.push_back({sink.data(), sink.size()});
    }

    ErrorCode error = ErrorCode::OK;
    uint64_t done = 0;
    size_t index = 0;
    size_t consumed = 0;
    std::unique_lock<std::mutex> target_lock;
    if (task.target.mutex != nullptr) {
        target_lock = std::unique_lock<std::mutex>(*task.target.mutex);
    }

    while (done < read_size && index < iovs.size()) {
        std::vector<iovec> pending;
        pending.push_back({static_cast<char*>(iovs[index].iov_base) + consumed,
                           iovs[index].iov_len - consumed});
        for (size_t j = index + 1;
             j < iovs.size() && pending.size() < kMaxIovPerSyscall; ++j) {
            pending.push_back(iovs[j]);
        }
        auto read_result = ReadTaskAt(
            task, request, pending.data(), static_cast<int>(pending.size()),
            static_cast<int64_t>(entry.value_offset + done));
        if (!read_result) {
            error = read_result.error();
            break;
        }
        if (*read_result == 0) {
            error = ErrorCode::FILE_READ_FAIL;
            break;
        }
        uint64_t advanced = *read_result;
        done += advanced;
        while (advanced != 0 && index < iovs.size()) {
            const size_t available = iovs[index].iov_len - consumed;
            const size_t step = std::min<uint64_t>(advanced, available);
            consumed += step;
            advanced -= step;
            if (consumed == iovs[index].iov_len) {
                ++index;
                consumed = 0;
            }
        }
    }
    if (error == ErrorCode::OK && done != read_size) {
        error = ErrorCode::FILE_READ_FAIL;
    }
    results[entry.request_index] =
        error == ErrorCode::OK ? tl::expected<void, ErrorCode>{}
                               : tl::make_unexpected(error);
}

void DistributedStorageBackend::ExecuteReadTasks(
    const std::vector<ReadTask>& tasks,
    const std::vector<DfsReadRequest>& requests,
    std::vector<tl::expected<void, ErrorCode>>& results) {
    const auto run_serial = [&]() {
        for (const auto& task : tasks) ExecuteReadTask(task, requests, results);
    };
    if (tasks.empty()) return;

    // A single request has nothing to merge. Keep it on the baseline path so
    // the common small-GET case never pays the provider handshake.
    if (tasks.size() <= 1 || !IsBucketMode() ||
        !DfeDataPlaneAvailable(distributed_config_)) {
        // Without the extension there is no merge to do, but the reads are
        // still independent: run them concurrently instead of serially, which
        // matches the pre-change batch reader's concurrency.
        if (tasks.size() <= 1) {
            run_serial();
        } else {
            RunParallel(tasks.size(), kBaselineReadThreads, [&](size_t k) {
                ExecuteReadTask(tasks[k], requests, results);
            });
        }
        return;
    }

    // One provider request per task. The provider merges adjacent requests
    // that share an fd and parallelizes eligible read runs. Each physical
    // adapter call remains synchronous; buffers and sinks stay owned here until
    // the provider returns.
    std::vector<std::vector<char>> sinks(tasks.size());
    std::vector<std::vector<mooncake_ext_iovec>> iov_storage(tasks.size());
    std::vector<mooncake_ext_io_request> io_requests;
    std::vector<size_t> task_indices;
    io_requests.reserve(tasks.size());
    task_indices.reserve(tasks.size());

    for (size_t task_index = 0; task_index < tasks.size(); ++task_index) {
        const auto& task = tasks[task_index];
        if (task.entries.empty()) continue;
        const auto& request = requests[task.entries.front().request_index];
        auto& iovs = iov_storage[task_index];
        uint64_t collected = 0;
        iovs.reserve(request.slices.size() + 1);
        for (const auto& slice : request.slices) {
            if (collected >= task.total_size) break;
            const uint64_t size =
                std::min<uint64_t>(slice.size, task.total_size - collected);
            if (size != 0) {
                iovs.push_back({slice.ptr, size});
                collected += size;
            }
        }
        auto& sink = sinks[task_index];
        if (collected < task.total_size) {
            sink.resize(static_cast<size_t>(task.total_size - collected));
            iovs.push_back({sink.data(), sink.size()});
        }
        if (iovs.empty()) {
            if (task.total_size == 0) {
                results[task.entries.front().request_index] =
                    tl::expected<void, ErrorCode>{};
            }
            continue;
        }

        mooncake_ext_io_request io_request{};
        io_request.fd = task.target.fd;
        io_request.offset = task.io_offset;
        io_request.total_size = task.total_size;
        io_request.op = MOONCAKE_EXT_IO_READ;
        io_request.direct_io = task.direct_read ? 1u : 0u;
        io_request.mergeable = 1;
        io_request.worker_count = 0;
        io_request.iovecs = iovs.data();
        io_request.iovec_count = iovs.size();
        io_request.executor = &ExecuteDfeAdapterIo;
        io_request.executor_context = fs_adapter_.get();
        io_requests.push_back(io_request);
        task_indices.push_back(task_index);
    }

    if (io_requests.empty()) return;
    std::vector<mooncake_ext_io_result> io_results(io_requests.size());
    // Pre-seed as failure: the enum value of OK is 0, so a value-initialised
    // slot would otherwise look like a successful zero-length read.
    for (auto& result : io_results) {
        result.status = MOONCAKE_EXT_STATUS_IO_ERROR;
        result.bytes_done = 0;
    }
    if (!mooncake::ext::DfeProvider::Instance().IoBatch(
            io_requests.data(), io_results.data(), io_requests.size())) {
        // The provider failed before returning per-request results. Redo the
        // batch on the baseline path in parallel: a serial redo would multiply
        // the batch latency by the number of objects.
        LogDfeBaselineFallback("read", task_indices.size());
        RunParallel(task_indices.size(), kFallbackThreads, [&](size_t k) {
            ExecuteReadTask(tasks[task_indices[k]], requests, results);
        });
        return;
    }
    // Shape/availability rejections use the baseline path. EFAULT from
    // direct I/O changes the read mode for the affected requests.
    std::vector<size_t> fallback;
    std::vector<size_t> buffered_fallback;
    for (size_t i = 0; i < io_results.size(); ++i) {
        const auto& task = tasks[task_indices[i]];
        const bool ok =
            io_results[i].status == MOONCAKE_EXT_STATUS_OK &&
            io_results[i].bytes_done == task.total_size;
        if (ok) {
            results[task.entries.front().request_index] =
                tl::expected<void, ErrorCode>{};
            continue;
        }
        if (ExtStatusNeedsBaselineFallback(io_results[i].status)) {
            fallback.push_back(i);
            continue;
        }
        if (task.direct_read &&
            io_results[i].status == MOONCAKE_EXT_STATUS_IO_ERROR &&
            io_results[i].error_code == EFAULT) {
            buffered_fallback.push_back(i);
            continue;
        }
        results[task.entries.front().request_index] = tl::make_unexpected(
            MapExtReadFailure(io_results[i].status, io_results[i].error_code));
    }
    if (!fallback.empty()) {
        LogDfeBaselineFallback("read", fallback.size());
        RunParallel(fallback.size(), kFallbackThreads, [&](size_t k) {
            ExecuteReadTask(tasks[task_indices[fallback[k]]], requests, results);
        });
    }
    RunParallel(buffered_fallback.size(), kFallbackThreads, [&](size_t k) {
        auto task = tasks[task_indices[buffered_fallback[k]]];
        const size_t index = task.entries.front().request_index;
        auto target = ResolveBufferedReadFallback(requests[index]);
        if (!target) {
            results[index] = tl::make_unexpected(target.error());
            return;
        }
        task.target = std::move(*target);
        task.direct_read = false;
        ExecuteReadTask(task, requests, results);
    });
}

void DistributedStorageBackend::BatchReadBucket(
    const std::vector<DfsReadRequest>& requests,
    std::vector<tl::expected<void, ErrorCode>>& results,
    std::chrono::steady_clock::time_point timing_start) {
    if (requests.empty()) return;
    const auto epoch = requests.front().descriptor.MasterEpoch();
    if (std::any_of(requests.begin(), requests.end(), [&](const auto& request) {
            return request.descriptor.MasterEpoch() != epoch;
        })) {
        std::fill(results.begin(), results.end(),
                  tl::make_unexpected(ErrorCode::DFS_STALE_HANDLE));
        return;
    }
    auto guard = AcquireBucketEpoch(epoch);
    if (!guard) {
        std::fill(results.begin(), results.end(),
                  tl::make_unexpected(guard.error()));
        return;
    }

    auto validated = ValidateRootIdentity(epoch);
    if (!validated) {
        std::fill(results.begin(), results.end(),
                  tl::make_unexpected(validated.error()));
        return;
    }

    auto tasks = PrepareReadTasks(requests, results);
    const auto prepare_done = std::chrono::steady_clock::now();
    ExecuteReadTasks(tasks, requests, results);

    if (dfs_read_trace_enabled()) {
        const int64_t prepare_us =
            std::chrono::duration_cast<std::chrono::microseconds>(prepare_done - timing_start)
                .count();
        const int64_t read_us =
            std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now() - prepare_done)
                .count();
        uint64_t total_bytes = 0;
        for (const auto& request : requests) {
            total_bytes += request.descriptor.object_size;
        }
        double gbps = 0.0;
        if (read_us > 0) {
            // bytes / us == MB/s; /1000 -> GB/s.
            gbps = static_cast<double>(total_bytes) / read_us / 1000.0;
        }
        LOG(INFO) << "BatchRead: requests=" << requests.size()
                  << " tasks=" << tasks.size() << " bytes=" << total_bytes
                  << " prepare_us=" << prepare_us
                  << " read_us=" << read_us
                  << " bandwidth_GBps=" << gbps;
    }
}

std::vector<tl::expected<void, ErrorCode>>
DistributedStorageBackend::BatchReadTimed(
    const std::vector<DfsReadRequest>& requests,
    std::chrono::steady_clock::time_point request_start, uint64_t total_bytes,
    uint64_t inflight_bytes, uint64_t timeout_ms,
    std::chrono::steady_clock::time_point deadline) {
    struct TimedReadContext {
        std::mutex mutex;
        std::condition_variable cv;
        bool done = false;
        std::chrono::steady_clock::time_point completed_at;
        std::vector<DfsReadRequest> requests;
        std::vector<tl::expected<void, ErrorCode>> results;
        std::function<void()> release_inflight;

        ~TimedReadContext() {
            if (release_inflight) release_inflight();
        }
    };
    std::shared_ptr<TimedReadContext> context;
    try {
        context = std::make_shared<TimedReadContext>();
        // Preserve the request metadata for the detached worker, but read
        // directly into the caller-provided slices. This keeps aligned pinned
        // buffers on the O_DIRECT zero-copy path and avoids a private buffer
        // allocation plus a completion-time memcpy for every object. Production
        // callers attach the staging allocation through buffer_owner, and this
        // copied request quarantines it until the underlying read really ends.
        context->requests = requests;
    } catch (const std::bad_alloc&) {
        ReleaseInflightRead(inflight_bytes);
        return std::vector<tl::expected<void, ErrorCode>>(
            requests.size(),
            tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE));
    }

    std::shared_ptr<DistributedStorageBackend> self;
    try {
        self = shared_from_this();
    } catch (const std::bad_weak_ptr&) {
        // Test-only/legacy stack ownership cannot safely outlive this call.
        // Keep the old blocking lifetime contract in that configuration.
        try {
            auto results = BatchReadBlocking(requests);
            ReleaseInflightRead(inflight_bytes);
            return results;
        } catch (...) {
            ReleaseInflightRead(inflight_bytes);
            throw;
        }
    }
    // Keep the backend alive through quota release too; relying on the
    // destruction order of separate thread-lambda captures would leave a
    // narrow use-after-free window during shutdown.
    try {
        context->release_inflight = [owner = self, inflight_bytes]() {
            owner->ReleaseInflightRead(inflight_bytes);
        };
    } catch (const std::bad_alloc&) {
        ReleaseInflightRead(inflight_bytes);
        return std::vector<tl::expected<void, ErrorCode>>(
            requests.size(),
            tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE));
    }

    if (std::chrono::steady_clock::now() >= deadline) {
        SetDfsReadTimedOut(true);
        const auto elapsed_ms = std::chrono::duration_cast<
            std::chrono::milliseconds>(std::chrono::steady_clock::now() -
                                       request_start)
                                     .count();
        LOG_EVERY_N(WARNING, 64)
            << "DFS BatchGet timed out before worker launch: "
            << "reason=deadline_expired_after_admission, requests="
            << requests.size() << ", total_bytes=" << total_bytes
            << ", inflight_bytes=" << inflight_bytes
            << ", timeout_ms=" << timeout_ms
            << ", elapsed_ms=" << elapsed_ms
            << ", max_inflight_batches="
            << distributed_config_.batch_get_max_inflight_batches
            << ", max_inflight_bytes="
            << distributed_config_.batch_get_max_inflight_bytes
            << ", error=" << ErrorCode::DFS_BATCH_GET_TIMEOUT;
        return std::vector<tl::expected<void, ErrorCode>>(
            requests.size(),
            tl::make_unexpected(ErrorCode::DFS_BATCH_GET_TIMEOUT));
    }
    try {
        std::thread([self = std::move(self), context]() {
            std::vector<tl::expected<void, ErrorCode>> results;
            try {
                results = self->BatchReadBlocking(context->requests);
            } catch (const std::bad_alloc&) {
                results.assign(
                    context->requests.size(),
                    tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE));
            } catch (const std::exception& e) {
                LOG(ERROR) << "Timed DFS BatchGet worker failed: " << e.what();
                results.assign(
                    context->requests.size(),
                    tl::make_unexpected(ErrorCode::INTERNAL_ERROR));
            } catch (...) {
                LOG(ERROR) << "Timed DFS BatchGet worker failed";
                results.assign(
                    context->requests.size(),
                    tl::make_unexpected(ErrorCode::INTERNAL_ERROR));
            }
            {
                std::lock_guard lock(context->mutex);
                context->results = std::move(results);
                context->completed_at = std::chrono::steady_clock::now();
                context->done = true;
            }
            context->cv.notify_all();
        }).detach();
    } catch (const std::system_error&) {
        return std::vector<tl::expected<void, ErrorCode>>(
            requests.size(),
            tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE));
    }

    std::unique_lock lock(context->mutex);
    const bool completed_before_deadline = context->cv.wait_until(
        lock, deadline, [&context] { return context->done; });
    const auto finished_at = std::chrono::steady_clock::now();
    if (!completed_before_deadline || context->completed_at > deadline) {
        SetDfsReadTimedOut(true);
        const auto elapsed_ms = std::chrono::duration_cast<
            std::chrono::milliseconds>(finished_at - request_start)
                                     .count();
        const auto worker_elapsed_ms =
            context->done
                ? std::chrono::duration_cast<std::chrono::milliseconds>(
                      context->completed_at - request_start)
                      .count()
                : -1;
        LOG_EVERY_N(WARNING, 64)
            << "DFS BatchGet I/O timed out: "
            << "reason="
            << (completed_before_deadline ? "worker_completed_after_deadline"
                                          : "worker_not_completed_by_deadline")
            << ", requests=" << requests.size()
            << ", total_bytes=" << total_bytes
            << ", inflight_bytes=" << inflight_bytes
            << ", timeout_ms=" << timeout_ms
            << ", elapsed_ms=" << elapsed_ms
            << ", worker_elapsed_ms=" << worker_elapsed_ms
            << ", max_inflight_batches="
            << distributed_config_.batch_get_max_inflight_batches
            << ", max_inflight_bytes="
            << distributed_config_.batch_get_max_inflight_bytes
            << ", error=" << ErrorCode::DFS_BATCH_GET_TIMEOUT;
        return std::vector<tl::expected<void, ErrorCode>>(
            requests.size(),
            tl::make_unexpected(ErrorCode::DFS_BATCH_GET_TIMEOUT));
    }
    return context->results;
}

}  // namespace mooncake
