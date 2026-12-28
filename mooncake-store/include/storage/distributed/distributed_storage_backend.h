#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <set>
#include <span>
#include <string>
#include <unordered_map>
#include <vector>

#include "config/distributed_storage_config.h"
#include "fs_adapter.h"
#include "replica.h"
#include "storage/distributed/dfs_io_timeout.h"
#include "storage/distributed/dfs_root_identity.h"
#include "storage/distributed/object_storage_adapter.h"
#include "storage/distributed/dfs_allocator_interface.h"
#include "storage_backend.h"

namespace mooncake {

// Filesystem mode is the descriptor-based shard/offset DFS data path. Object
// storage remains a separate, logical-key-oriented I/O mode.
enum class DistributedStorageMode {
    kFileSystem,
    kObjectStorage,
};

struct DfsWriteRequest {
    std::string key;
    DistributedFSDescriptor descriptor;
    std::vector<Slice> slices;
};

// Per-stage timings collected when a caller supplies a timing receiver,
// including trace-disabled async writes; consumers log them next to the write
// outcome so a publication timeout can be attributed to a specific phase
// (epoch/root validation, per-object validation+payload build, physical I/O).
struct DfsWriteStageTimings {
    // AcquireBucketEpoch + ValidateRootIdentity: identity/epoch fencing.
    uint64_t epoch_validate_us = 0;
    // ResolveTarget includes cold file open and synchronous epoch confirmation
    // RPC, as well as validation, allocation, zero padding and payload copy.
    uint64_t prepare_us = 0;
    // Storage execution wall time: provider planning, dispatch, I/O and
    // fallback.
    uint64_t io_us = 0;
    // Number of requests that reached the I/O stage.
    size_t io_request_count = 0;
    // True when the call aborted before touching the storage (validation,
    // epoch or initialization failure).
    bool aborted_before_io = false;
};

struct DfsReadRequest {
    std::string key;
    DistributedFSDescriptor descriptor;
    std::vector<Slice> slices;
    // Owns the allocation addressed by slices. A timed read copies this owner
    // into its background context so the allocator cannot reuse the memory
    // before the underlying preadv has really returned.
    std::shared_ptr<void> buffer_owner;
    // When range_read is set, slices are a window of the value starting at
    // value_offset. Otherwise slices must cover the whole object.
    uint64_t value_offset = 0;
    bool range_read = false;
};

/**
 * @brief Distributed filesystem and object storage backend.
 *
 * Uses a FileSystemAdapter for descriptor-based DFS reads and writes, or an
 * ObjectStorageAdapter for whole-object offload operations. Does not handle
 * eviction.
 */
class DistributedStorageBackend
    : public StorageBackendInterface,
      public std::enable_shared_from_this<DistributedStorageBackend> {
   public:
    DistributedStorageBackend(
        const FileStorageConfig& file_storage_config,
        const DistributedStorageConfig& distributed_config,
        std::unique_ptr<FileSystemAdapter> fs_adapter);
    DistributedStorageBackend(
        const FileStorageConfig& file_storage_config,
        const DistributedStorageConfig& distributed_config,
        std::unique_ptr<FileSystemAdapter> fs_adapter,
        std::string expected_root_identity);
    ~DistributedStorageBackend() override;

    // Exactly one adapter must be non-null.
    DistributedStorageBackend(
        const FileStorageConfig& file_storage_config,
        const DistributedStorageConfig& distributed_config,
        std::unique_ptr<FileSystemAdapter> fs_adapter,
        std::unique_ptr<ObjectStorageAdapter> object_storage_adapter,
        std::string expected_root_identity = {});

    DistributedStorageMode GetStorageMode() const { return storage_mode_; }

    bool UsesObjectStorage() const {
        return storage_mode_ == DistributedStorageMode::kObjectStorage;
    }

    uint64_t BatchReadAdmissionByteLimit() const {
        return UsesObjectStorage()
                   ? std::numeric_limits<uint64_t>::max()
                   : distributed_config_.batch_get_max_inflight_bytes;
    }
    bool UsesKvcs() const {
        return UsesObjectStorage() && distributed_config_.UsesKvcs();
    }

    tl::expected<void, ErrorCode> Init() override;

    // Retry a previously failed initialization. EnsureInitialized waits for
    // the initializer; TryEnsureInitialized returns unavailable immediately
    // when another read/write probe is initializing the shared backend.
    tl::expected<void, ErrorCode> EnsureInitialized();
    tl::expected<void, ErrorCode> TryEnsureInitialized();

    // Publish Master authority without filesystem I/O or waiting for bucket
    // I/O.
    bool UpdateDfsRootBinding(const DfsRootBinding& binding);

    // Legacy empty-startup fallback, configured before initialization/probes.
    void SetRootIdentityProvider(
        std::function<tl::expected<std::string, ErrorCode>()> provider) {
        root_identity_provider_ = std::move(provider);
    }

    // Forward per-call positional I/O observations to the adapter. Installed
    // before I/O starts; without an observer the adapter pays only a null
    // check per call.
    void SetIoObserver(FsIoObserver observer) {
        if (fs_adapter_) fs_adapter_->SetIoObserver(std::move(observer));
    }

    // Minimal adapter-level probes used by SGLang's health state machine.
    // These methods never touch business keys.
    tl::expected<void, ErrorCode> ProbeRead();
    tl::expected<void, ErrorCode> ProbeWrite();

    [[nodiscard]] bool IsInitialized() const {
        return initialized_.load(std::memory_order_acquire);
    }

    tl::expected<int64_t, ErrorCode> BatchOffload(
        const std::unordered_map<std::string, std::vector<Slice>>& batch_object,
        std::function<ErrorCode(const std::vector<std::string>& keys,
                                std::vector<StorageObjectMetadata>& metadatas)>
            complete_handler,
        EvictionHandler eviction_handler = nullptr) override;

    std::vector<tl::expected<void, ErrorCode>> BatchWrite(
        const std::vector<DfsWriteRequest>& requests);

    // Same as BatchWrite, but fills *timings with per-stage durations. Used by
    // the async DFS write path so a publication timeout can be attributed to
    // epoch validation, per-object preparation or physical I/O. timings may be
    // null, in which case no timing is collected.
    std::vector<tl::expected<void, ErrorCode>> BatchWrite(
        const std::vector<DfsWriteRequest>& requests,
        DfsWriteStageTimings* timings);

    // The async writer already owns this deadline. In particular, a short
    // direct write must not start a fresh I/O after the budget runs out.
    std::vector<tl::expected<void, ErrorCode>> BatchWriteUntil(
        const std::vector<DfsWriteRequest>& requests,
        DfsWriteStageTimings* timings,
        std::chrono::steady_clock::time_point deadline) {
        return BatchWriteBlocking(requests, timings, deadline);
    }

    std::vector<tl::expected<void, ErrorCode>> BatchRead(
        const std::vector<DfsReadRequest>& requests);

    ObjectStorageIoResults BatchDeleteObjects(
        std::span<const std::string> logical_keys);

    // Key-only storage backend operations cannot safely address DFS objects;
    // callers must use BatchRead/BatchWrite with request-scoped descriptors.
    tl::expected<void, ErrorCode> BatchLoad(
        std::unordered_map<std::string, Slice>& batched_slices) override;

    tl::expected<bool, ErrorCode> IsExist(const std::string& key) override;

    tl::expected<bool, ErrorCode> IsEnableOffloading() override;

    tl::expected<void, ErrorCode> ScanMeta(
        const std::function<ErrorCode(
            const std::vector<std::string>& keys,
            std::vector<StorageObjectMetadata>& metadatas)>& handler) override;

    /**
     * @brief Which DFS space-management mode this backend was configured for.
     *
     * The client uses this to choose between the synchronous SHARD write path
     * and the asynchronous BUCKET one.
     */
    DfsAllocatorType GetAllocatorType() const {
        return distributed_config_.allocator_type;
    }

    void SetBatchTimeoutFixedMs(uint64_t timeout_ms) {
        batch_timeout_fixed_ms_.store(timeout_ms, std::memory_order_release);
    }
    [[nodiscard]] uint64_t GetBatchTimeoutFixedMs() const {
        return batch_timeout_fixed_ms_.load(std::memory_order_acquire);
    }

    tl::expected<size_t, ErrorCode> InvalidateAllBucketFds();
    // Configured before I/O starts; consulted on epoch changes and cache
    // misses.
    void SetMasterEpochProvider(
        std::function<tl::expected<UUID, ErrorCode>()> provider) {
        std::unique_lock lock(bucket_epoch_mutex_);
        master_epoch_provider_ = std::move(provider);
    }
    // Observe an epoch before using its bucket locations. The returned guard
    // keeps a heartbeat or another request from changing epochs during I/O.
    tl::expected<std::shared_lock<std::shared_mutex>, ErrorCode>
    AcquireBucketEpoch(const UUID& epoch);
    tl::expected<size_t, ErrorCode> CleanupStaleBucketFds(
        const std::vector<int64_t>& active_bucket_ids);
    tl::expected<bool, ErrorCode> CleanupBucketFd(int64_t bucket_id);

   private:
    struct ShardFile {
        std::string path;
        int read_fd = -1;
        std::atomic<int> write_fd{-1};
        std::mutex mutex;
    };
    struct DfsIoOp;

    tl::expected<std::string, ErrorCode> ResolveShardFilePath(int shard_idx);
    tl::expected<ShardFile*, ErrorCode> GetOrOpenShard(
        const DistributedFSDescriptor& descriptor, bool write);
    // Validates that file_path is a shard file of the expected capacity located
    // directly under root_dir_, then opens it and returns the descriptor.
    tl::expected<int, ErrorCode> ValidateAndOpenShardFile(
        const std::string& file_path, bool read_only = false);
    // Reopens a shard's descriptor after an I/O failure. The caller must hold
    // shard.mutex, which serializes all I/O on the shard, so no other thread
    // can be using the old descriptor concurrently. On failure the descriptor
    // is reset to -1 so a later GetOrOpenShard reinitializes it.
    tl::expected<void, ErrorCode> ReopenShardLocked(ShardFile& shard, bool write);
    // Preserve per-request shard I/O locking for adapters without batching.
    tl::expected<void, ErrorCode> ExecuteSingleIo(DfsIoOp& op, bool write);
    // Cached shard handles remain valid until backend teardown.
    void ExecuteShardBatchIo(
        std::vector<DfsIoOp>& ops,
        std::vector<tl::expected<void, ErrorCode>>& results, bool write);
    // Submits io_requests (io_requests[i] belongs to *io_ops[i]) to the
    // adapter as one batch. Shard short transfers are reported as failures.
    void SubmitBatchIo(const std::vector<FdIoRequest>& io_requests,
                       const std::vector<DfsIoOp*>& io_ops,
                       std::vector<tl::expected<void, ErrorCode>>& results,
                       bool write);

    // BUCKET mode opens bucket data files on demand and caches the handles.
    // Handles are shared_ptr so an in-flight read/write keeps the fd alive even
    // if the cache entry is dropped (e.g. after the bucket is evicted). The
    // allocator assigns each object a unique offset, so concurrent access to a
    // bucket file never overlaps and needs no lock.
    struct OpenFileHandle {
        std::string path;
        int fd = -1;
        FileSystemAdapter* adapter = nullptr;
        bool direct_write = false;

        ~OpenFileHandle() {
            if (fd >= 0 && adapter != nullptr) {
                (void)adapter->CloseFile(fd);
                fd = -1;
            }
        }
    };

    bool IsBucketMode() const {
        return distributed_config_.allocator_type == DfsAllocatorType::BUCKET;
    }

    /**
     * @brief A validated, ready-to-use target for one DFS request.
     *
     * `fd` and `mutex` are borrowed: in SHARD mode they belong to the
     * long-lived ShardFile, in BUCKET mode to `keepalive`, whose shared_ptr
     * guarantees the fd stays open for the duration of the I/O even if the
     * cache entry is dropped concurrently. `direct_read` records whether `fd`
     * is a page-cache-bypassing direct handle so callers can pick the right
     * read path; in BUCKET mode `mutex` is null because the allocator assigns
     * each object a non-overlapping offset.
     */
    struct ResolvedTarget {
        int fd = -1;
        std::mutex* mutex = nullptr;
        bool direct_read = false;
        bool direct_write = false;
        std::shared_ptr<OpenFileHandle> keepalive;
    };

    friend class MoonIndexClient;
    friend class FileStorage;
    struct BucketResolver {
        virtual ~BucketResolver() = default;
        virtual tl::expected<ResolvedTarget, ErrorCode> Resolve(
            const DistributedFSDescriptor&, bool read, bool direct) = 0;
        virtual void Invalidate(const ResolvedTarget& target) = 0;
        // A zero period detaches a stopping FileStorage GC loop.
        virtual void BufferGc(std::chrono::milliseconds period) = 0;
    };
    std::unique_ptr<BucketResolver> bucket_resolver_;

    void CheckBucketError(const ResolvedTarget& target, ErrorCode error) {
        if (bucket_resolver_ && error == ErrorCode::FILE_NOT_FOUND) {
            bucket_resolver_->Invalidate(target);
        }
    }

    // Both batch entry points validate a single epoch before resolving keys.
    // Only failed RPCs are shared. Every new fd needs its own post-open check.
    struct BucketOpenBatch {
        UUID epoch;
        std::optional<ErrorCode> rpc_error = std::nullopt;
    };

    tl::expected<void, ErrorCode> CheckOpenedBucket(BucketOpenBatch& batch);

    tl::expected<ResolvedTarget, ErrorCode> ResolveTarget(
        const DistributedFSDescriptor& descriptor, const std::string& key,
        BucketOpenBatch& batch, bool for_read = false,
        bool prefer_direct = false);

    std::vector<tl::expected<void, ErrorCode>> BatchWriteShard(
        const std::vector<DfsWriteRequest>& requests);

    std::vector<tl::expected<void, ErrorCode>> BatchReadShard(
        const std::vector<DfsReadRequest>& requests);

    std::vector<tl::expected<void, ErrorCode>> BatchReadBlocking(
        const std::vector<DfsReadRequest>& requests);

    std::vector<tl::expected<void, ErrorCode>> BatchWriteBucket(
        const std::vector<DfsWriteRequest>& requests,
        DfsWriteStageTimings* timings,
        std::chrono::steady_clock::time_point deadline);

    std::vector<tl::expected<void, ErrorCode>> BatchWriteBlocking(
        const std::vector<DfsWriteRequest>& requests,
        DfsWriteStageTimings* timings,
        std::chrono::steady_clock::time_point deadline =
            std::chrono::steady_clock::time_point::max());

    tl::expected<std::shared_ptr<OpenFileHandle>, ErrorCode> GetOrOpenBucket(
        int64_t bucket_id, BucketOpenBatch& batch);
    tl::expected<std::shared_ptr<OpenFileHandle>, ErrorCode>
    GetOrOpenBucketBuffered(int64_t bucket_id, BucketOpenBatch& batch);

    // Applies the POSIX write-context ioctl (skip per-write mtime, keep range
    // locks) to a freshly opened bucket fd, using the local adapter and
    // provider state. Returns MOONCAKE_EXT_STATUS_OK when applied, a
    // MOONCAKE_EXT_STATUS_* reason when not, or IO_ERROR for a hard fd error.
    // Non-POSIX adapters always report NOT_SUPPORTED.
    int ApplyBucketWriteContext(int fd);

    /**
     * @brief Open/cache the buffered read handle for a bucket data file.
     *
     * Only distinct from `GetOrOpenBucket` when the POSIX write context is on:
     * that mode marks the write handle with an ioctl that skips per-write
     * mtime updates while retaining range locks, and the mark is a per-fd
     * property. Serving reads from that same fd would drag the write-only
     * metadata behavior into the read path, so reads get their own plain
     * handle. When the mode is off this returns the regular handle and the two
     * caches stay shared.
     */
    tl::expected<std::shared_ptr<OpenFileHandle>, ErrorCode>
    GetOrOpenBucketForRead(int64_t bucket_id, BucketOpenBatch& batch);

    /**
     * @brief Open/cache the direct (page-cache-bypassing) read handle for a
     * bucket data file. Returns NOT_SUPPORTED when the adapter has no direct
     * read path; callers then fall back to the regular handle.
     */
    tl::expected<std::shared_ptr<OpenFileHandle>, ErrorCode>
    GetOrOpenBucketDirect(int64_t bucket_id, BucketOpenBatch& batch);

    /**
     * @brief One request scheduled as a single read task.
     *
     * `entries` always holds exactly one entry. Batching and merging across
     * tasks is delegated to the optional private data-plane extension; the
     * baseline path executes tasks one by one.
     */
    struct ReadEntry {
        size_t request_index = 0;
        uint64_t value_offset = 0;
    };

    struct ReadTask {
        ResolvedTarget target;
        uint64_t io_offset = 0;
        uint64_t total_size = 0;
        bool direct_read = false;
        std::vector<ReadEntry> entries;
    };

    std::vector<ReadTask> PrepareReadTasks(
        const std::vector<DfsReadRequest>& requests,
        std::vector<tl::expected<void, ErrorCode>>& results);

    tl::expected<ResolvedTarget, ErrorCode> ResolveBufferedReadFallback(
        const DfsReadRequest& request);

    tl::expected<size_t, ErrorCode> ReadTaskAt(
        const ReadTask& task, const DfsReadRequest& request, iovec* iov,
        int iovcnt, int64_t offset);

    void ExecuteReadTask(const ReadTask& task,
                         const std::vector<DfsReadRequest>& requests,
                         std::vector<tl::expected<void, ErrorCode>>& results);

    void ExecuteSingleReadTask(
        const ReadTask& task, const std::vector<DfsReadRequest>& requests,
        std::vector<tl::expected<void, ErrorCode>>& results);

    void ExecuteReadTasks(
        const std::vector<ReadTask>& tasks,
        const std::vector<DfsReadRequest>& requests,
        std::vector<tl::expected<void, ErrorCode>>& results);

    ErrorCode AcquireInflightReadUntil(
        uint64_t bytes, std::chrono::steady_clock::time_point deadline);
    void ReleaseInflightRead(uint64_t bytes);
    void SetDfsReadTimedOut(bool timed_out);

    std::unique_ptr<FileSystemAdapter> fs_adapter_;
    std::unique_ptr<ObjectStorageAdapter> object_storage_adapter_;
    DistributedStorageConfig distributed_config_;
    std::atomic<uint64_t> batch_timeout_fixed_ms_;
    std::shared_ptr<const DfsRootBinding> root_binding_;
    std::function<tl::expected<std::string, ErrorCode>()> root_identity_provider_;
    std::string root_dir_;
    std::string health_probe_path_prefix_;
    std::string active_health_probe_path_;
    uint64_t health_probe_generation_{0};
    std::atomic<bool> dfs_read_timed_out_{false};
    mutable std::mutex inflight_read_mutex_;
    std::condition_variable inflight_read_cv_;
    uint64_t inflight_read_batches_{0};
    uint64_t inflight_read_bytes_{0};
    std::mutex health_probe_write_mutex_;
    std::string canonical_root_dir_;
    std::mutex shard_files_mutex_;
    std::unordered_map<int, std::unique_ptr<ShardFile>> shard_files_;
    DistributedStorageMode storage_mode_ = DistributedStorageMode::kFileSystem;

    std::shared_mutex bucket_epoch_mutex_;
    std::mutex bucket_epoch_confirmation_mutex_;
    // Protected by the confirmation mutex; current-epoch cache hits bypass it.
    std::optional<ErrorCode> bucket_epoch_confirmation_error_;
    std::chrono::steady_clock::time_point
        bucket_epoch_confirmation_retry_after_{};
    UUID bucket_epoch_{};
    std::string bucket_epoch_identity_;
    std::set<UUID> retired_bucket_epochs_;
    std::function<tl::expected<UUID, ErrorCode>()> master_epoch_provider_;
    mutable std::mutex bucket_cache_mutex_;
    // bucket id -> handle. The int key replaces a string-keyed lookup so the
    // common PrepareReadTasks path avoids a hash + lock per request.
    // Guarded by bucket_cache_mutex_.
    std::unordered_map<int64_t, std::shared_ptr<OpenFileHandle>>
        bucket_id_cache_;
    std::unordered_map<int64_t, std::shared_ptr<OpenFileHandle>>
        bucket_id_direct_cache_;
    std::unordered_map<int64_t, std::shared_ptr<OpenFileHandle>>
        bucket_id_direct_write_cache_;
    // Buffered read handles, used only when the POSIX write context is on so a
    // read never inherits the write handle's ioctl. Empty (and unused) when the
    // feature is off, where reads keep sharing bucket_id_cache_.
    std::unordered_map<int64_t, std::shared_ptr<OpenFileHandle>>
        bucket_id_read_cache_;
    // Guarded by bucket_cache_mutex_. An unsupported write-context ioctl is
    // latched for this process so unsupported filesystems are not reprobed on
    // every cold bucket open. Bucket mtime is never consumed by Mooncake, so
    // there is no master/client capability to negotiate.
    bool bucket_write_context_unavailable_ = false;

    tl::expected<void, ErrorCode> InitBucketModeLocked();
    tl::expected<void, ErrorCode> InitLocked();
    tl::expected<void, ErrorCode> ValidateRootIdentity(
        const UUID& guarded_epoch = {}) const;
    tl::expected<void, ErrorCode> ValidateRootIdentity(
        const DfsRootBinding& binding, const std::string& root) const;
    void ResetFailedInitializationLocked();

    mutable std::mutex init_mutex_;
    std::atomic<bool> initialized_{false};
};

}  // namespace mooncake
