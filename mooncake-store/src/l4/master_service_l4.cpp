#include "master_service.h"
#include "master_metric_manager.h"
#include "ext/dfe_loader.h"
#include "environ.h"
#include "config/distributed_storage_config.h"
#include "random.h"
#include "storage/distributed/dfs_io_timeout.h"
#include "storage/distributed/dfs_log_limiter.h"
#include "storage/distributed/dfs_mount_health.h"
#include "storage/distributed/dfs_filesystem.h"
#include "storage/distributed/dfs_root_identity.h"
#include "storage/distributed/dfs_read_probe.h"
#include "storage/distributed/dfs_probe_gc.h"
#include "storage/distributed/immutable_bucket_allocator.h"
#include "storage/distributed/shard_allocator.h"
#include <algorithm>
#include <cerrno>
#include <cstdlib>
#include <exception>
#include <filesystem>
#include <fstream>
#include <sstream>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

namespace mooncake {

thread_local std::string MasterService::dfs_last_tuning_error_;

namespace {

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
bool DfsRootMountMatches(const std::string& root, int root_fd) {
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

DfsRootFileStatus ReadExpectedDfsRootFile(const std::string& path,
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

bool ReadDfsRootIdentity(const std::string& marker_path,
                         const std::string& cluster_id, std::string& identity,
                         bool& missing, int root_fd) {
    missing = false;
    const int fd = ::openat(root_fd, marker_path.c_str(),
                            O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
    if (fd < 0) {
        missing = errno == ENOENT;
        return false;
    }

    struct stat st {};
    bool valid = ::fstat(fd, &st) == 0 && S_ISREG(st.st_mode) && st.st_size > 0 &&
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

bool SyncDfsRootDirectory(const std::string& root, int root_fd = AT_FDCWD) {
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

bool EnsureDfsProbeDirectory(const std::string& root,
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

bool WriteAll(int fd, const std::string& contents) {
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

bool PublishExpectedDfsRootFile(const std::string& root,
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
    if (publish_result == 0 || publish_errno == EEXIST) {
        (void)::unlinkat(root_fd, temp_path.c_str(), 0);
    }
    if (publish_result != 0 && publish_errno != EEXIST) {
        ::unlinkat(root_fd, temp_path.c_str(), 0);
        static DfsLogLimiter log_limiter;
        if (auto suppressed = log_limiter.ShouldLog()) {
            LOG(ERROR) << "Failed to publish DFS root file " << path << ": "
                       << std::strerror(publish_errno)
                       << ", suppressed=" << *suppressed;
        }
        return false;
    }

    // EEXIST means another writer won the race, not that it published the
    // expected bytes. Re-read in both cases before declaring success.
    if (ReadExpectedDfsRootFile(path, contents, root_fd) !=
        DfsRootFileStatus::kMatch) {
        return false;
    }
    if (!SyncDfsRootDirectory(root, root_fd)) {
        static DfsLogLimiter log_limiter;
        if (auto suppressed = log_limiter.ShouldLog()) {
            LOG(ERROR) << "Failed to sync DFS root after publishing " << path
                       << ", suppressed=" << *suppressed;
        }
        return false;
    }
    return true;
}

bool EnsureDfsRootIdentity(const std::string& root,
                           const std::string& cluster_id, std::string& identity,
                           int root_fd) {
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
        // Concurrent first-time initializers legitimately generate different
        // candidates. The atomic link chooses one; initializers that lose the
        // race adopt the complete, valid winner. Recovery from a cached
        // identity must remain exact and may never adopt a different value.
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

bool ProbeDfsRootWritable(const std::string& root, std::string& error) {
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

    // Exercise allocation and persistence rather than treating a successful
    // zero-byte create as proof that the DFS can accept ready-bucket writes.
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
        // Best-effort cleanup also covers write/fsync failures.
        ::unlink(path.c_str());
        error = "write/sync/remove " + path + ": " +
                std::strerror(failure_errno);
        return false;
    }
    return true;
}

}  // namespace

bool MasterService::ValidateDfsRootFilesystem(const std::string& root,
                                              int root_fd) const {
    if (DistributedStorageConfig::FromEnvironment().allocator_type !=
        DfsAllocatorType::BUCKET) {
        return true;
    }
    if (root_fd < 0) {
        const DfsIdentityRootFd opened(root);
        return opened.get() >= 0 &&
               ValidateDfsRootFilesystem(root, opened.get());
    }
    const auto result = CheckDfsMount(root, root_fd);
    if (result.status == DfsMountStatus::kPresent) return true;
    static DfsLogLimiter log_limiter;
    if (auto suppressed = log_limiter.ShouldLog()) {
        LOG(ERROR) << "DFS mount validation failed, root=" << root
                   << ", reason=" << result.reason
                   << ", suppressed=" << *suppressed;
    }
    return false;
}

bool MasterService::PublishDfsRootIdentity(const std::string& root,
                                           const std::string& identity) {
    const std::string path = root + "/" + kDfsRootIdentityFileName;
    const DfsIdentityRootFd root_fd(root);
    if (root_fd.get() < 0 || !ValidateDfsRootFilesystem(root, root_fd.get())) {
        return false;
    }
    if (dfs_root_identity_before_publish_hook_) {
        dfs_root_identity_before_publish_hook_();
    }
    if (!DfsRootMountMatches(root, root_fd.get())) return false;
    // Pin only this identity operation; allocator I/O keeps its existing paths.
    return PublishExpectedDfsRootFile(root, kDfsRootIdentityFileName, identity,
                                      root_fd.get()) &&
           DfsRootMountMatches(root, root_fd.get()) &&
           ValidateDfsRootFilesystem(root) &&
           ReadExpectedDfsRootFile(path, identity) == DfsRootFileStatus::kMatch;
}

void MasterService::DfsAllocatorRetryThreadFunc() {
    constexpr auto kInitialRetryInterval = std::chrono::seconds(5);
    constexpr auto kMaxRetryInterval = std::chrono::seconds(60);
    auto retry_interval = kInitialRetryInterval;
    while (dfs_retry_running_.load(std::memory_order_acquire)) {
        const int jitter_percent = randomUniform<int>(-10, 10);
        const auto wait_interval = std::chrono::milliseconds(
            std::chrono::duration_cast<std::chrono::milliseconds>(
                retry_interval)
                .count() *
            (100 + jitter_percent) / 100);
        std::unique_lock lock(dfs_retry_mutex_);
        if (dfs_retry_cv_.wait_for(lock, wait_interval, [this] {
                return !dfs_retry_running_.load(std::memory_order_acquire);
            })) {
            break;
        }
        lock.unlock();

        if (!dfs_retry_needed_.load(std::memory_order_acquire)) break;
        try {
            MasterServiceConfig retry_config;
            // The runtime snapshot policy is fixed at construction. Retry the
            // same configured allocator against the current DFS environment.
            retry_config.enable_ha = !dfs_restore_from_bucket_metadata_;
            const DfsInitResult result =
                InitDfsAllocatorFromEnvironment(retry_config);
            if (result != DfsInitResult::kRetryableFailure) break;
        } catch (const std::exception& e) {
            static DfsLogLimiter retry_log_limiter;
            if (auto suppressed = retry_log_limiter.ShouldLog()) {
                LOG(WARNING) << "DFS allocator retry threw an exception, error="
                             << e.what() << ", suppressed=" << *suppressed;
            }
        }
        if (!dfs_retry_needed_.load(std::memory_order_acquire)) break;
        retry_interval = std::min(retry_interval * 2, kMaxRetryInterval);
    }
}

bool MasterService::InitializeDfsRootGuard(const std::string& root,
                                           const std::string& identity) {
    struct stat st {};
    if (::stat(root.c_str(), &st) != 0 || !S_ISDIR(st.st_mode)) {
        return false;
    }

    const std::string identity_path = root + "/" + kDfsRootIdentityFileName;
    if (ReadExpectedDfsRootFile(identity_path, identity) !=
        DfsRootFileStatus::kMatch) {
        return false;
    }
    for (size_t probe_index = 0;
         probe_index < kDfsReadProbeDirectoryNames.size(); ++probe_index) {
        const auto directory_name =
            kDfsReadProbeDirectoryNames[probe_index];
        if (!EnsureDfsProbeDirectory(root, directory_name)) return false;
        const std::string probe_directory =
            root + "/" + std::string(directory_name);
        const std::string read_probe_path =
            probe_directory + "/" + kDfsReadProbeFileName;
        const std::string read_probe =
            BuildDfsReadProbeContents(identity, probe_index);
        const auto probe_status =
            ReadExpectedDfsRootFile(read_probe_path, read_probe);
        if (probe_status == DfsRootFileStatus::kMissing) {
            if (!PublishExpectedDfsRootFile(probe_directory, read_probe_path,
                                            read_probe)) {
                return false;
            }
        } else if (probe_status != DfsRootFileStatus::kMatch) {
            return false;
        }
    }

    std::lock_guard lock(dfs_root_guard_mutex_);
    dfs_root_guard_path_ = root;
    dfs_root_guard_identity_ = identity;
    dfs_root_guard_device_ = static_cast<uint64_t>(st.st_dev);
    dfs_root_guard_inode_ = static_cast<uint64_t>(st.st_ino);
    dfs_root_guard_ready_ = true;
    dfs_root_recovery_needed_ = false;
    dfs_root_identity_repair_pending_ = false;
    dfs_root_replacement_lost_data_ = false;
    return true;
}

size_t MasterService::DropDfsReplicasAfterRootReplacement() {
    size_t removed_replicas = 0;
    VisitNamespaces([&](const TenantId& tenant_id, metadata::Namespace& ns) {
        std::vector<route::ObjectRef> objects;
        for (auto object : ns.objects.ReadCursor()) objects.push_back(object.ref());
        for (const auto& ref : objects) {
            MetadataAccessorRW accessor(this, tenant_id, ref);
            if (!accessor.IsPublished()) continue;
            auto& metadata = accessor.Get();
            const auto previous_media = KvMediaSnapshot(metadata);
            const auto removed = EraseReplicasWithCacheTotalAccounting(
                accessor, [](const Replica& replica) {
                    return replica.is_dfs_replica();
                });
            removed_replicas += removed;
            if (!removed) continue;
            if (!metadata.IsValid()) {
                accessor.Erase();
            } else {
                SyncKvObjectState(ref.key, metadata, tenant_id, previous_media);
            }
        }
    });
    return removed_replicas;
}

bool MasterService::RecoverDfsRootAfterReplacement(
    const std::string& root, const std::string& identity) {
    bool expected = false;
    if (!dfs_root_recovery_in_progress_.compare_exchange_strong(
            expected, true, std::memory_order_acq_rel)) {
        return false;
    }
    enable_dfs_.store(false, std::memory_order_release);
    struct RecoveryFlagReset {
        std::atomic<bool>& flag;
        ~RecoveryFlagReset() { flag.store(false, std::memory_order_release); }
    } recovery_flag_reset{dfs_root_recovery_in_progress_};

    if (!ValidateDfsRootFilesystem(root)) return false;

    // Everything through allocator construction and guard publication is
    // deliberately outside master_state_mutex_. DFS publication is gated by
    // dfs_root_recovery_in_progress_, while L3-only metadata requests remain
    // available throughout slow DFS inspection and bucket creation.
    const std::string identity_path = root + "/" + kDfsRootIdentityFileName;
    const auto identity_status =
        ReadExpectedDfsRootFile(identity_path, identity);
    if (identity_status == DfsRootFileStatus::kInvalid) {
        LOG(ERROR) << "Replacement DFS root carries a conflicting identity; "
                      "refusing recovery, root="
                   << root;
        return false;
    }
    if (identity_status == DfsRootFileStatus::kIoError) {
        LOG(ERROR) << "Failed to inspect replacement DFS root identity, root="
                   << root;
        return false;
    }

    const std::string marker_path = root + "/" + kDfsRootMarkerFileName;
    const std::string marker_contents(kDfsRootMarkerPayload,
                                      sizeof(kDfsRootMarkerPayload) - 1);
    const auto marker_status =
        ReadExpectedDfsRootFile(marker_path, marker_contents);
    if (marker_status == DfsRootFileStatus::kInvalid) {
        LOG(ERROR) << "Replacement DFS root carries a conflicting marker; "
                      "refusing recovery, root="
                   << root;
        return false;
    }
    if (marker_status == DfsRootFileStatus::kIoError) {
        LOG(ERROR) << "Failed to inspect replacement DFS root marker, root="
                   << root;
        return false;
    }

    // The root marker is created by the allocator, independently of the
    // identity. If only the identity was copied into a newly created root,
    // the missing marker proves that the old bucket generation is gone.
    bool root_lost_data = identity_status == DfsRootFileStatus::kMissing ||
                          marker_status == DfsRootFileStatus::kMissing;
    if (!root_lost_data && bucket_allocator_ != nullptr) {
        const auto snapshot = bucket_allocator_->GetBucketIdSnapshot();
        if (!snapshot) {
            LOG(ERROR) << "Failed to inspect bucket generation while "
                          "recovering replacement DFS root, root="
                       << root;
            return false;
        }
        for (const int64_t bucket_id : snapshot->bucket_ids) {
            if (bucket_allocator_->IsBucketEvicting(bucket_id)) continue;
            const auto present =
                bucket_allocator_->IsBucketDataFilePresent(bucket_id);
            if (!present) {
                LOG(ERROR) << "Failed to verify bucket " << bucket_id
                           << " while recovering replacement DFS root, root="
                           << root << ", error=" << present.error();
                return false;
            }
            if (!*present) {
                // Ready buckets are only preallocated capacity. Recheck under
                // the allocator lock because SetMaxBucketCount may have
                // removed one after this snapshot, or an in-flight allocation
                // may have promoted it and made the missing file significant.
                if (bucket_allocator_->DiscardMissingBucketIfEmpty(bucket_id)) {
                    LOG(WARNING)
                        << "Replacement DFS root is missing empty bucket "
                        << bucket_id
                        << "; discarded it without invalidating live DFS "
                           "replicas, root="
                        << root;
                    continue;
                }
                // Logical eviction may have committed after the snapshot/check.
                if (bucket_allocator_->IsBucketEvicting(bucket_id)) continue;
                root_lost_data = true;
                LOG(WARNING) << "Replacement DFS root is missing bucket "
                             << bucket_id
                             << "; treating the old storage generation as "
                                "lost, root="
                             << root;
                break;
            }
        }
    }
    {
        std::lock_guard lock(dfs_root_guard_mutex_);
        root_lost_data =
            root_lost_data || dfs_root_replacement_lost_data_;
        dfs_root_replacement_lost_data_ = root_lost_data;
    }
    if (identity_status == DfsRootFileStatus::kMissing &&
        !PublishDfsRootIdentity(root, identity)) {
        LOG(ERROR) << "Failed to restore identity in replacement DFS root "
                   << root;
        return false;
    }

    std::unique_ptr<ImmutableBucketAllocator> replacement_allocator;
    if (root_lost_data) {
        if (bucket_allocator_ == nullptr) {
            LOG(ERROR) << "Automatic DFS root replacement recovery currently "
                          "requires the bucket allocator, root="
                       << root;
            return false;
        }
        // Read and validate the static configuration before retiring the old
        // allocator. Retire itself does not take the runtime tuning mutex.
        auto config = DistributedStorageConfig::FromEnvironment();
        if (config.allocator_type != DfsAllocatorType::BUCKET ||
            config.fsdir != root) {
            LOG(ERROR) << "DFS configuration changed during root recovery, "
                          "root="
                       << root << ", config={" << config.FormatStr() << "}";
            return false;
        }
        try {
            replacement_allocator =
                bucket_allocator_->RetireAndCreateReplacementAllocator();

            // Retire marks the old allocator uninitialized. A PUT arriving
            // after that point returns 409. A PUT completed before Retire is
            // visible in this short snapshot critical section.
            std::optional<DfsBucketTuning> runtime_tuning;
            std::optional<int64_t> runtime_max_bucket_count;
            {
                std::lock_guard<std::mutex> lock(dfs_runtime_tuning_mutex_);
                runtime_tuning = dfs_runtime_tuning_;
                runtime_max_bucket_count = dfs_runtime_max_bucket_count_;
            }
            if (runtime_max_bucket_count && *runtime_max_bucket_count > 0) {
                config.max_bucket_count = *runtime_max_bucket_count;
            }
            if (runtime_tuning) {
                config.ready_bucket_target = runtime_tuning->ready_bucket_count;
                config.bucket_allocation_timeout_ms =
                    runtime_tuning->bucket_allocation_timeout_ms;
                config.eviction_high_watermark =
                    runtime_tuning->eviction_high_watermark;
                config.eviction_low_watermark =
                    runtime_tuning->eviction_low_watermark;
                config.eviction_check_interval = std::chrono::seconds(
                    runtime_tuning->eviction_check_interval_seconds);
            }
            auto initialized = replacement_allocator->Init(config);
            if (!initialized) {
                LOG(ERROR) << "Failed to rebuild DFS bucket allocator after "
                              "root replacement, root="
                           << root << ", error=" << initialized.error();
                return false;
            }
            (void)replacement_allocator->TakeRecoveredReplicas();
            retired_dfs_allocators_.reserve(retired_dfs_allocators_.size() + 1);
        } catch (const std::exception& e) {
            // The guard still has recovery pending. RecoveryFlagReset lets
            // the next pass try again after the failed preparation unwinds.
            LOG(ERROR) << "Exception preparing DFS bucket allocator after "
                          "root replacement, root="
                       << root << ", error=" << e.what();
            return false;
        }
    }

    if (!InitializeDfsRootGuard(root, identity)) {
        LOG(ERROR) << "Failed to rebuild DFS guard files after root "
                      "replacement, root="
                   << root;
        return false;
    }
    // Allocate before entering the commit barrier. Splice preserves the
    // snapshot address and cannot fail after the allocator has changed.
    std::list<UUID> pending_epoch{generate_uuid()};
    const UUID* new_epoch = &pending_epoch.front();
    if (dfs_root_recovery_before_commit_hook_) {
        dfs_root_recovery_before_commit_hook_();
    }

    size_t removed_replicas = 0;
    {
        // The commit barrier excludes metadata requests only while DFS replicas
        // are removed and the fully initialized allocator generation is
        // published. No DFS filesystem I/O or bucket creation occurs here.
        std::unique_lock<std::shared_mutex> snapshot_lock(master_state_mutex_);
        if (root_lost_data) {
            removed_replicas = DropDfsReplicasAfterRootReplacement();

            auto old_allocator = std::move(dfs_allocator_owner_);
            auto* replacement_ptr = replacement_allocator.get();
            dfs_allocator_owner_ = std::move(replacement_allocator);
            bucket_allocator_.store(replacement_ptr);
            dfs_allocator_.store(replacement_ptr);
            retired_dfs_allocators_.push_back(std::move(old_allocator));
        }
        dfs_epoch_history_.splice(dfs_epoch_history_.end(), pending_epoch);
        dfs_snapshot_epoch_.store(new_epoch, std::memory_order_release);
        enable_dfs_.store(true, std::memory_order_release);
    }
    RefreshDfsMetrics();
    LOG(WARNING) << "Recovered replacement DFS root, root=" << root
                 << ", data_generation_lost=" << root_lost_data
                 << ", removed_dfs_replicas=" << removed_replicas
                 << ", new_epoch=" << *new_epoch;
    return true;
}

void MasterService::ReconcileDfsRootFiles() {
    std::string root;
    std::string identity;
    uint64_t expected_device = 0;
    uint64_t expected_inode = 0;
    bool recovery_needed = false;
    bool identity_repair_pending = false;
    {
        std::lock_guard lock(dfs_root_guard_mutex_);
        if (!dfs_root_guard_ready_ ||
            (!enable_dfs_.load(std::memory_order_acquire) &&
             !dfs_root_recovery_needed_ &&
             !dfs_root_identity_repair_pending_)) {
            return;
        }
        root = dfs_root_guard_path_;
        identity = dfs_root_guard_identity_;
        expected_device = dfs_root_guard_device_;
        expected_inode = dfs_root_guard_inode_;
        recovery_needed = dfs_root_recovery_needed_;
        identity_repair_pending = dfs_root_identity_repair_pending_;
    }

    struct stat st {};
    const int injected_stat_error =
        dfs_root_stat_error_for_testing_.load(std::memory_order_acquire);
    int stat_result = 0;
    int stat_error = 0;
    if (injected_stat_error != 0) {
        stat_result = -1;
        stat_error = injected_stat_error;
    } else {
        stat_result = ::stat(root.c_str(), &st);
        if (stat_result != 0) stat_error = errno;
    }
    if (stat_result != 0 && stat_error != ENOENT && stat_error != ENOTDIR) {
        // EIO, ETIMEDOUT, ESTALE, and similar failures do not prove that the
        // mounted generation changed. Keep serving DFS and retry on the next
        // guard pass; otherwise one transient metadata-server error forces an
        // unnecessary epoch change and rejects in-flight client writes.
        static DfsLogLimiter stat_log_limiter;
        if (auto suppressed = stat_log_limiter.ShouldLog()) {
            LOG(ERROR) << "Failed to inspect DFS root; keeping the current "
                          "generation active, root="
                       << root << ", errno=" << stat_error
                       << ", error=" << std::strerror(stat_error)
                       << ", suppressed=" << *suppressed;
        }
        return;
    }
    if (stat_result != 0 || !S_ISDIR(st.st_mode)) {
        enable_dfs_.store(false, std::memory_order_release);
        {
            std::lock_guard lock(dfs_root_guard_mutex_);
            dfs_root_recovery_needed_ = true;
        }
        static DfsLogLimiter mount_log_limiter;
        if (auto suppressed = mount_log_limiter.ShouldLog()) {
            LOG(ERROR) << "DFS root is unavailable; waiting for recovery, "
                          "root="
                       << root
                       << ", suppressed=" << *suppressed;
        }
        return;
    }
    const uint64_t actual_device = static_cast<uint64_t>(st.st_dev);
    const uint64_t actual_inode = static_cast<uint64_t>(st.st_ino);
    if (actual_device != expected_device && bucket_allocator_ == nullptr) {
        enable_dfs_.store(false, std::memory_order_release);
        {
            std::lock_guard lock(dfs_root_guard_mutex_);
            dfs_root_recovery_needed_ = true;
        }
        static DfsLogLimiter mount_log_limiter;
        if (auto suppressed = mount_log_limiter.ShouldLog()) {
            LOG(ERROR) << "DFS root device changed; refusing automatic "
                          "recovery, root="
                       << root << ", expected_device=" << expected_device
                       << ", actual_device=" << actual_device
                       << ", suppressed=" << *suppressed;
        }
        return;
    }
    if (recovery_needed || actual_device != expected_device ||
        actual_inode != expected_inode) {
        enable_dfs_.store(false, std::memory_order_release);
        {
            std::lock_guard lock(dfs_root_guard_mutex_);
            dfs_root_recovery_needed_ = true;
        }
        (void)RecoverDfsRootAfterReplacement(root, identity);
        return;
    }

    const auto reconcile = [this](const std::string& parent,
                                  const char* filename,
                                  const std::string& expected) {
        const std::string path = parent + "/" + filename;
        switch (ReadExpectedDfsRootFile(path, expected)) {
            case DfsRootFileStatus::kMatch:
                return true;
            case DfsRootFileStatus::kMissing:
                if (std::string_view(filename) == kDfsRootIdentityFileName
                        ? PublishDfsRootIdentity(parent, expected)
                        : PublishExpectedDfsRootFile(parent, path, expected)) {
                    LOG(WARNING) << "Recreated missing DFS root file " << path;
                    return true;
                }
                LOG(ERROR) << "Failed to recreate missing DFS root file "
                           << path;
                return false;
            case DfsRootFileStatus::kInvalid:
                LOG(ERROR) << "DFS root file has unexpected contents; "
                              "refusing to overwrite "
                           << path;
                return false;
            case DfsRootFileStatus::kIoError:
                LOG(ERROR) << "Failed to inspect DFS root file " << path;
                return false;
        }
        return false;
    };

    // Identity is the safety boundary. Do not recreate the read-probe files
    // until the root still carries (or has atomically recovered) the exact
    // identity pinned when the allocator was initialized.
    if (!reconcile(root, kDfsRootIdentityFileName, identity) ||
        (identity_repair_pending &&
         (!ValidateDfsRootFilesystem(root) ||
          ReadExpectedDfsRootFile(root + "/" + kDfsRootIdentityFileName,
                                  identity) != DfsRootFileStatus::kMatch))) {
        std::lock_guard lock(dfs_root_guard_mutex_);
        enable_dfs_.store(false, std::memory_order_release);
        // A failed identity write does not prove that the bucket generation
        // was lost. Retry in place instead of entering replacement recovery.
        dfs_root_identity_repair_pending_ = true;
        return;
    }
    reconcile(root, kDfsRootMarkerFileName,
              std::string(kDfsRootMarkerPayload,
                          sizeof(kDfsRootMarkerPayload) - 1));
    // No write-context capability sidecar is published. Bucket mtime is never
    // consumed by Mooncake, so there is no seal-time refresh contract for the
    // master to advertise; each client decides its own write-context ioctl.
    for (size_t probe_index = 0;
         probe_index < kDfsReadProbeDirectoryNames.size(); ++probe_index) {
        const auto directory_name =
            kDfsReadProbeDirectoryNames[probe_index];
        if (!EnsureDfsProbeDirectory(root, directory_name)) {
            LOG(ERROR) << "Failed to create DFS read-probe directory "
                       << root << "/" << directory_name;
            continue;
        }
        const std::string probe_directory =
            root + "/" + std::string(directory_name);
        reconcile(probe_directory, kDfsReadProbeFileName,
                  BuildDfsReadProbeContents(identity, probe_index));
    }
    if (identity_repair_pending) {
        std::lock_guard lock(dfs_root_guard_mutex_);
        dfs_root_identity_repair_pending_ = false;
        enable_dfs_.store(true, std::memory_order_release);
    }

    // Run last, on the same worker that checks the identity/read-probe files
    // (currently DfsEvictionThreadFunc); do not dispatch to a separate worker.
    // A failed scan must not take down that worker or change DFS health.
    const auto cleanup_now = std::chrono::steady_clock::now();
    if (cleanup_now >= next_dfs_health_probe_cleanup_) {
        try {
            dfs_probe_gc::CleanupRound(root, dfs_health_probe_ttl_,
                                      dfs_health_probe_initial_scan_pending_);
        } catch (const std::exception& e) {
            LOG(WARNING) << "DFS write-probe cleanup threw, root=" << root
                         << ", error=" << e.what();
        } catch (...) {
            LOG(WARNING) << "DFS write-probe cleanup threw, root=" << root
                         << ", error=unknown exception";
        }
        next_dfs_health_probe_cleanup_ = std::chrono::steady_clock::now() +
                                         dfs_health_probe_cleanup_interval_;
    }
}

void MasterService::RefreshDfsMetrics() const {
    uint64_t capacity = 0;
    uint64_t used = 0;
    if (dfs_allocator_ && dfs_allocator_->IsInitialized()) {
        capacity = dfs_allocator_->GetTotalCapacity();
        used = dfs_allocator_->GetUsedBytes();
    }
    // The new DFS allocators are always finite: SHARD uses the configured
    // shard_count * shard_capacity and BUCKET uses max_bucket_count *
    // bucket_capacity.  Do not reuse the legacy root-fs/global-file flag.
    MasterMetricManager::instance().set_dfs_storage_usage(capacity, used,
                                                           false);
}

void MasterService::ProcessInvalidatedDfsBucketsForTesting() {
    ProcessInvalidatedDfsBuckets();
}

tl::expected<int64_t, ErrorCode> MasterService::SetDfsMaxBucketCount(
    int64_t new_max_bucket_count) {
    std::unique_lock<std::mutex> runtime_tuning_lock(
        dfs_runtime_tuning_mutex_);
    if (!bucket_allocator_) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }
    if (!bucket_allocator_->IsInitialized()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    auto* allocator = bucket_allocator_.get();
    const auto result = allocator->SetMaxBucketCount(new_max_bucket_count);
    if (!result) {
        return tl::make_unexpected(result.error());
    }
    dfs_runtime_max_bucket_count_ = new_max_bucket_count;
    runtime_tuning_lock.unlock();
    LOG(INFO) << "Updated DFS max bucket count from " << result->previous
              << " to " << new_max_bucket_count
              << ", removed_ready_bucket_count="
              << result->removed_ready_bucket_ids.size();
    for (const int64_t bucket_id : result->removed_ready_bucket_ids) {
        allocator->DeleteBucketFilesForRuntimeTuning(bucket_id);
    }
    return result->previous;
}

tl::expected<uint32_t, ErrorCode> MasterService::SetDfsHeartbeatInterval(
    uint32_t new_interval_seconds) {
    if (new_interval_seconds == 0) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return dfs_heartbeat_interval_seconds_.exchange(
        new_interval_seconds, std::memory_order_acq_rel);
}

uint64_t MasterService::SetDfsBatchTimeoutFixedMs(uint64_t new_timeout_ms) {
    const uint64_t old_timeout_ms = dfs_batch_timeout_fixed_ms_.exchange(
        new_timeout_ms, std::memory_order_acq_rel);
    LOG(INFO) << "Updated DFS batch timeout fixed budget from "
              << old_timeout_ms << "ms to " << new_timeout_ms << "ms";
    return old_timeout_ms;
}

tl::expected<uint8_t, ErrorCode> MasterService::SetDfsFilterMode(
    uint8_t new_filter_mode) {
    if (new_filter_mode > 1) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    const uint8_t old_value =
        dfs_filter_mode_.exchange(new_filter_mode, std::memory_order_acq_rel);
    LOG(INFO) << "action=set_dfs_filter_mode, old_value="
              << static_cast<unsigned int>(old_value)
              << ", new_value="
              << static_cast<unsigned int>(new_filter_mode);
    return old_value;
}

tl::expected<MasterService::DfsBucketTuning, ErrorCode>
MasterService::GetDfsBucketTuning() const {
    if (!bucket_allocator_) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }
    if (!bucket_allocator_->IsInitialized()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    const auto current = bucket_allocator_->GetRuntimeTuning();
    DfsBucketTuning tuning;
    tuning.ready_bucket_count = current.ready_bucket_target;
    tuning.bucket_allocation_timeout_ms = current.bucket_allocation_timeout_ms;
    tuning.eviction_high_watermark = current.eviction_high_watermark;
    tuning.eviction_low_watermark = current.eviction_low_watermark;
    tuning.eviction_check_interval_seconds =
        current.eviction_check_interval_seconds;
    return tuning;
}

tl::expected<MasterService::DfsBucketTuningResult, ErrorCode>
MasterService::SetDfsBucketTuning(
    const DfsBucketTuningUpdate& update) {
    std::lock_guard<std::mutex> runtime_tuning_lock(
        dfs_runtime_tuning_mutex_);
    if (!bucket_allocator_) {
        dfs_last_tuning_error_ = "DFS bucket allocator is not configured";
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }
    if (!bucket_allocator_->IsInitialized()) {
        dfs_last_tuning_error_ = "DFS bucket allocator is not initialized";
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    ImmutableBucketAllocator::RuntimeTuningUpdate allocator_update;
    allocator_update.ready_bucket_target = update.ready_bucket_count;
    allocator_update.bucket_allocation_timeout_ms =
        update.bucket_allocation_timeout_ms;
    allocator_update.eviction_high_watermark = update.eviction_high_watermark;
    allocator_update.eviction_low_watermark = update.eviction_low_watermark;
    allocator_update.eviction_check_interval_seconds =
        update.eviction_check_interval_seconds;

    std::string error_message;
    auto result = bucket_allocator_->ApplyRuntimeTuning(
        allocator_update, &error_message);
    if (!result) {
        dfs_last_tuning_error_ = std::move(error_message);
        return tl::make_unexpected(result.error());
    }
    dfs_last_tuning_error_.clear();
    const bool maintenance_policy_changed =
        result->previous.eviction_high_watermark !=
            result->current.eviction_high_watermark ||
        result->previous.eviction_low_watermark !=
            result->current.eviction_low_watermark ||
        result->previous.eviction_check_interval_seconds !=
            result->current.eviction_check_interval_seconds;
    if (maintenance_policy_changed) {
        dfs_eviction_tuning_changed_.store(true, std::memory_order_release);
    }

    DfsBucketTuningResult tuning_result;
    tuning_result.previous.ready_bucket_count =
        result->previous.ready_bucket_target;
    tuning_result.previous.bucket_allocation_timeout_ms =
        result->previous.bucket_allocation_timeout_ms;
    tuning_result.previous.eviction_high_watermark =
        result->previous.eviction_high_watermark;
    tuning_result.previous.eviction_low_watermark =
        result->previous.eviction_low_watermark;
    tuning_result.previous.eviction_check_interval_seconds =
        result->previous.eviction_check_interval_seconds;
    tuning_result.current.ready_bucket_count = result->current.ready_bucket_target;
    tuning_result.current.bucket_allocation_timeout_ms =
        result->current.bucket_allocation_timeout_ms;
    tuning_result.current.eviction_high_watermark =
        result->current.eviction_high_watermark;
    tuning_result.current.eviction_low_watermark =
        result->current.eviction_low_watermark;
    tuning_result.current.eviction_check_interval_seconds =
        result->current.eviction_check_interval_seconds;
    dfs_runtime_tuning_ = tuning_result.current;
    dfs_last_tuning_error_.clear();
    return tuning_result;
}

std::string MasterService::GetLastDfsBucketTuningError() const {
    return dfs_last_tuning_error_;
}

bool MasterService::UsesDfsBucketCreateWorkers() const {
    return bucket_allocator_ && bucket_allocator_->HasBucketCreateWorkers();
}

std::vector<tl::expected<void, ErrorCode>>
MasterService::BatchPutEndWithGeneration(
    const UUID& client_id, const std::vector<ObjectMetaV2>& object_metas,
    const TenantId& tenant_id, ReplicaType replica_type) {
    ImmutableBucketAllocator::BatchScope scope(bucket_allocator_.get());
    std::vector<tl::expected<void, ErrorCode>> results;
    results.reserve(object_metas.size());
    for (const auto& item : object_metas) {
        results.push_back(PutEndWithGeneration(
            client_id, ObjectMeta{item.key, item.object_checksum},
            item.dfs_generation == 0
                ? std::nullopt
                : std::optional<uint64_t>(item.dfs_generation),
            tenant_id, replica_type));
        scope.Checkpoint();  // The single-key method has released its accessor.
    }
    scope.Flush();
    return results;
}

std::vector<tl::expected<void, ErrorCode>>
MasterService::BatchPutRevokeWithGeneration(
    const UUID& client_id, const std::vector<RevokeObjectMetaV2>& object_metas,
    const TenantId& tenant_id, ReplicaType replica_type) {
    ImmutableBucketAllocator::BatchScope scope(bucket_allocator_.get());
    std::vector<tl::expected<void, ErrorCode>> results;
    results.reserve(object_metas.size());
    for (const auto& item : object_metas) {
        results.push_back(PutRevokeWithGeneration(
            client_id, item.key,
            item.dfs_generation == 0
                ? std::nullopt
                : std::optional<uint64_t>(item.dfs_generation),
            tenant_id, replica_type));
        scope.Checkpoint();
    }
    scope.Flush();
    return results;
}
bool MasterService::IsReplicaReadableForGet(const Replica& replica) const {
    if (!replica.is_completed() || !replica.is_available() ||
        IsAwaitingRemount(replica)) return false;
    return !replica.is_dfs_replica() ||
           (enable_dfs_.load(std::memory_order_acquire) &&
            !dfs_root_recovery_in_progress_.load(std::memory_order_acquire));
}

std::unordered_map<std::string, MasterService::DfsBatchReservation>
MasterService::ReserveDfsSpaceForBatch(
    const std::vector<std::string>& keys,
    const std::vector<uint64_t>& value_lengths,
    const std::vector<bool>& needs_dfs,
    std::unordered_map<std::string, ErrorCode>& errors_out) {
    std::unordered_map<std::string, DfsBatchReservation> reservations;
    auto* source_allocator = bucket_allocator_.get();
    if (source_allocator == nullptr || !source_allocator->IsInitialized()) {
        return reservations;
    }

    std::vector<BatchAllocateRequest> requests;
    requests.reserve(keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        if (!needs_dfs[i]) continue;
        requests.push_back(BatchAllocateRequest{keys[i], value_lengths[i]});
    }
    if (requests.empty()) return reservations;

    auto results = source_allocator->BatchAllocate(requests);
    if (results.size() != requests.size()) {
        LOG(ERROR) << "DFS BatchAllocate returned " << results.size()
                   << " results for " << requests.size() << " requests";
        for (const auto& request : requests) {
            errors_out[request.key] = ErrorCode::INTERNAL_ERROR;
        }
        return reservations;
    }

    // Per-key outcome: the allocator rejects individual keys (for example one
    // that already holds a live allocation) without failing the whole batch, so
    // release only what was reserved when *nothing* usable came back.
    bool any_ok = false;
    for (const auto& result : results) {
        if (result.success) {
            any_ok = true;
            continue;
        }
        errors_out[result.key] = result.error == ErrorCode::OK
                                     ? ErrorCode::NO_AVAILABLE_HANDLE
                                     : result.error;
    }
    if (!any_ok) return reservations;

    for (auto& result : results) {
        if (!result.success) continue;
        reservations.emplace(
            result.key,
            DfsBatchReservation{std::move(result.descriptor), source_allocator});
    }
    return reservations;
}

tl::expected<bool, ErrorCode> MasterService::IsDfsBucketDataFilePresent(
    int64_t bucket_id) const {
    if (bucket_allocator_ == nullptr) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return bucket_allocator_->IsBucketDataFilePresent(bucket_id);
}

std::vector<tl::expected<void, ErrorCode>>
MasterService::BatchInvalidateDfsBuckets(
    const UUID& client_id, const std::vector<DfsMissingBucketReport>& reports,
    const TenantId& tenant_id) {
    (void)client_id;
    assert(tenant_id.IsValid());
    std::vector<tl::expected<void, ErrorCode>> results;
    results.reserve(reports.size());
    if (bucket_allocator_ == nullptr || !tenant_id.IsDefault()) {
        results.assign(reports.size(),
                       tl::make_unexpected(ErrorCode::INVALID_PARAMS));
        return results;
    }

    std::unordered_set<int64_t> bucket_ids;
    for (const auto& report : reports) {
        if (report.bucket_id < 0 ||
            !bucket_allocator_->HasBucket(report.bucket_id)) {
            results.emplace_back(tl::make_unexpected(ErrorCode::INVALID_PARAMS));
            continue;
        }
        if (bucket_allocator_->IsBucketEvicting(report.bucket_id)) {
            results.emplace_back();
            continue;
        }
        const auto file_present = IsDfsBucketDataFilePresent(report.bucket_id);
        if (!file_present) {
            LOG(WARNING) << "Cannot verify DFS bucket " << report.bucket_id
                         << " data file: " << file_present.error();
            results.emplace_back(tl::make_unexpected(file_present.error()));
            continue;
        }
        if (*file_present) {
            LOG(INFO) << "Ignoring DFS bucket invalidation report for bucket "
                      << report.bucket_id
                      << ": master data file is present";
            results.emplace_back();
            continue;
        }
        if (!bucket_allocator_->IsBucketEvicting(report.bucket_id)) {
            bucket_ids.insert(report.bucket_id);
        }
        results.emplace_back();
    }

    if (!bucket_ids.empty()) {
        std::lock_guard<std::mutex> lock(invalidated_dfs_buckets_mutex_);
        invalidated_dfs_buckets_.insert(bucket_ids.begin(), bucket_ids.end());
    }
    return results;
}

void MasterService::ProcessInvalidatedDfsBuckets() {
    std::unordered_set<int64_t> pending;
    {
        std::lock_guard<std::mutex> lock(invalidated_dfs_buckets_mutex_);
        pending.swap(invalidated_dfs_buckets_);
    }
    for (const int64_t bucket_id : pending) {
        if (bucket_allocator_ != nullptr &&
            bucket_allocator_->IsBucketEvicting(bucket_id))
            continue;
        const auto file_present = IsDfsBucketDataFilePresent(bucket_id);
        if (!file_present) {
            LOG(WARNING) << "Deferring DFS bucket invalidation for bucket "
                         << bucket_id << ": " << file_present.error();
            if (bucket_allocator_ != nullptr &&
                bucket_allocator_->IsBucketEvicting(bucket_id))
                continue;
            std::lock_guard<std::mutex> lock(invalidated_dfs_buckets_mutex_);
            invalidated_dfs_buckets_.insert(bucket_id);
            continue;
        }
        if (*file_present) {
            LOG(INFO) << "Ignoring DFS bucket invalidation for bucket "
                      << bucket_id << ": master data file is present";
            continue;
        }
        if (!RunBucketDfsEvictionInternal(/*force_one=*/false, bucket_id)) {
            if (bucket_allocator_ != nullptr &&
                bucket_allocator_->HasBucket(bucket_id) &&
                !bucket_allocator_->IsBucketEvicting(bucket_id)) {
                std::lock_guard<std::mutex> lock(
                    invalidated_dfs_buckets_mutex_);
                invalidated_dfs_buckets_.insert(bucket_id);
            }
        }
    }
}

void MasterService::RestoreRecoveredDfsReplicas(bool rebuild_metadata) {
    auto* allocator = bucket_allocator_.get();
    if (!allocator) return;
    auto recovered = allocator->TakeRecoveredReplicas();
    std::vector<ImmutableBucketAllocator::RecoveredReplica> stale;
    size_t restored = 0;
    if (rebuild_metadata) {
        const TenantId tenant = TenantId::Default();
        std::shared_lock<std::shared_mutex> lock(master_state_mutex_);
        for (auto& entry : recovered) {
            MetadataAccessorRW accessor(this, {tenant, entry.key},
                MetadataAccessorRW::CreateKey{.cleanup_invalid = false});
            if (accessor.IsPublished()) {
                const auto& metadata = accessor.Get();
                if (metadata.client_id == UUID{} && metadata.CountReplicas() == 1 &&
                    metadata.HasReplica(&Replica::fn_is_dfs_replica)) {
                    accessor.Erase();
                } else {
                    stale.push_back(std::move(entry));
                    continue;
                }
            }
            if (!accessor.Grow(0)) {
                stale.push_back(std::move(entry));
                continue;
            }
            std::vector<Replica> replicas;
            replicas.emplace_back(entry.descriptor, ReplicaStatus::COMPLETE);
            accessor.Publish(UUID{}, std::chrono::system_clock::now(),
                entry.descriptor.object_size, std::move(replicas), std::nullopt,
                false, ObjectDataType::UNKNOWN, std::string());
            ++restored;
        }
    }
    // Tombstone stale extents after every key and the state barrier are released.
    for (const auto& entry : stale) allocator->Free(entry.key, entry.descriptor);
    LOG(INFO) << "Restored " << restored << " DFS replicas from bucket metadata ("
              << recovered.size() << " candidates, " << stale.size()
              << " live entries preserved, metadata_rebuilt=" << rebuild_metadata << ")";
}

UUID MasterService::GetDfsMasterEpoch() const {
    if (!enable_dfs_.load(std::memory_order_acquire) ||
        bucket_allocator_ == nullptr) {
        return {};
    }
    const auto* epoch = dfs_snapshot_epoch_.load(std::memory_order_acquire);
    // The first enable check may belong to the previous generation. If we
    // observed a new snapshot, its release store also makes the preceding
    // disable visible. Do not expose it until recovery enables DFS again.
    return enable_dfs_.load(std::memory_order_acquire) ? *epoch : UUID{};
}

auto MasterService::GetDfsBucketSnapshot(
    const UUID& client_id, const UUID& last_epoch, uint64_t last_version)
    -> tl::expected<DfsBucketSnapshotResponse, ErrorCode> {
    (void)client_id;
    std::shared_lock<std::shared_mutex> snapshot_lock(master_state_mutex_);
    const UUID current_epoch = GetDfsMasterEpoch();
    if (current_epoch == UUID{} || bucket_allocator_ == nullptr) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }
    auto snapshot = bucket_allocator_->GetBucketIdSnapshot();
    if (!snapshot) {
        return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
    }
    DfsBucketSnapshotResponse response;
    response.epoch = current_epoch;
    response.version = snapshot->version;
    response.heartbeat_interval_seconds =
        dfs_heartbeat_interval_seconds_.load(std::memory_order_acquire);
    response.batch_timeout_fixed_ms =
        dfs_batch_timeout_fixed_ms_.load(std::memory_order_acquire);
    response.unchanged = last_epoch == current_epoch &&
                         last_version == snapshot->version;
    if (!response.unchanged) response.bucket_ids = snapshot->bucket_ids;
    LOG(INFO) << "Returned DFS bucket snapshot, version=" << response.version
              << ", unchanged=" << response.unchanged
              << ", bucket_count=" << response.bucket_ids.size();
    return response;
}

bool MasterService::PrepareDfsRootForInitialization(
    const DistributedStorageConfig& dfs_config) {
    {
        const DfsIdentityRootFd root_fd(dfs_config.fsdir);
        const bool root_allowed =
            root_fd.get() >= 0 &&
            ValidateDfsRootFilesystem(dfs_config.fsdir, root_fd.get());
        if (root_allowed && dfs_root_identity_before_publish_hook_) {
            dfs_root_identity_before_publish_hook_();
        }
        if (!root_allowed ||
            !DfsRootMountMatches(dfs_config.fsdir, root_fd.get()) ||
            !EnsureDfsRootIdentity(dfs_config.fsdir, cluster_id_,
                                   dfs_root_identity_, root_fd.get()) ||
            !DfsRootMountMatches(dfs_config.fsdir, root_fd.get()) ||
            !ValidateDfsRootFilesystem(dfs_config.fsdir) ||
            ReadExpectedDfsRootFile(
                dfs_config.fsdir + "/" + kDfsRootIdentityFileName,
                dfs_root_identity_) != DfsRootFileStatus::kMatch) {
            enable_dfs_ = false;
            dfs_retry_needed_.store(true, std::memory_order_release);
            return false;
        }
    }

    std::string probe_error;
    if (!ProbeDfsRootWritable(dfs_config.fsdir, probe_error)) {
        static DfsLogLimiter probe_log_limiter;
        if (auto suppressed = probe_log_limiter.ShouldLog()) {
            LOG(ERROR) << "DFS root write preflight failed; skipping allocator "
                          "recovery, root="
                       << dfs_config.fsdir << ", error=" << probe_error
                       << ", suppressed=" << *suppressed;
        }
        enable_dfs_ = false;
        dfs_retry_needed_.store(true, std::memory_order_release);
        return false;
    }
    return true;
}

void MasterService::RunLowUtilizationDfsEviction() {
    const bool low_utilization_enabled =
        dfs_bucket_low_utilization_threshold_ > 0.0 &&
        dfs_bucket_low_utilization_evictions_per_tick_ > 0;
    if (low_utilization_enabled) {
        (void)RunBucketDfsEvictionInternal(
            /*force_one=*/false, std::nullopt,
            dfs_bucket_low_utilization_threshold_,
            dfs_bucket_low_utilization_evictions_per_tick_,
            dfs_bucket_low_utilization_attempts_per_tick_);
    }
}

}  // namespace mooncake
