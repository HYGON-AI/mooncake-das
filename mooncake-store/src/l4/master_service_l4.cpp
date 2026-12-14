#include "master_service.h"
#include "master_metric_manager.h"
#include "l4/master/master_l4_extension.h"
#include "l4/master/dfs_root_guard_types.h"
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
#include <filesystem>
#include <fstream>
#include <sstream>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

namespace mooncake {

thread_local std::string MasterService::dfs_last_tuning_error_;

bool MasterService::ValidateDfsRootFilesystem(const std::string& root,
                                              int root_fd) const {
    // Delegated to MasterDfsRootGuardRunner in unit56.
    return l4_ext_->ValidateDfsRootFilesystem(root, root_fd);
}

bool MasterService::PublishDfsRootIdentity(const std::string& root,
                                           const std::string& identity) {
    // Delegated to MasterDfsRootGuardRunner in unit59 (function body migrated;
    // helpers promoted to l4/master/dfs_root_guard_types.h).
    return l4_ext_->PublishDfsRootIdentity(root, identity);
}

bool MasterService::InitializeDfsRootGuard(const std::string& root,
                                           const std::string& identity) {
    // Delegated to MasterDfsRootGuardRunner in unit60 (function body migrated;
    // helpers SyncDfsRootDirectory/EnsureDfsProbeDirectory promoted to
    // dfs_root_guard_types.h).
    return l4_ext_->InitializeDfsRootGuard(root, identity);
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
    if (!l4_ext_->TryBeginDfsRootRecovery()) {
        return false;
    }
    enable_dfs_.store(false, std::memory_order_release);
    // RAII reset: release the flag on any return path (byte-identical to the
    // former inline atomic store in RecoveryFlagReset's destructor).
    struct RecoveryFlagReset {
        l4::MasterL4Extension* ext;
        ~RecoveryFlagReset() { ext->ResetDfsRootRecovery(); }
    } recovery_flag_reset{l4_ext_.get()};

    if (!ValidateDfsRootFilesystem(root)) return false;

    // Everything through allocator construction and guard publication is
    // deliberately outside master_state_mutex_. DFS publication is gated by
    // dfs_root_recovery_in_progress_, while L3-only metadata requests remain
    // available throughout slow DFS inspection and bucket creation.
    const std::string identity_path = root + "/" + kDfsRootIdentityFileName;
    const auto identity_status =
        l4::ReadExpectedDfsRootFile(identity_path, identity);
    if (identity_status == l4::DfsRootFileStatus::kInvalid) {
        LOG(ERROR) << "Replacement DFS root carries a conflicting identity; "
                      "refusing recovery, root="
                   << root;
        return false;
    }
    if (identity_status == l4::DfsRootFileStatus::kIoError) {
        LOG(ERROR) << "Failed to inspect replacement DFS root identity, root="
                   << root;
        return false;
    }

    const std::string marker_path = root + "/" + kDfsRootMarkerFileName;
    const std::string marker_contents(kDfsRootMarkerPayload,
                                      sizeof(kDfsRootMarkerPayload) - 1);
    const auto marker_status =
        l4::ReadExpectedDfsRootFile(marker_path, marker_contents);
    if (marker_status == l4::DfsRootFileStatus::kInvalid) {
        LOG(ERROR) << "Replacement DFS root carries a conflicting marker; "
                      "refusing recovery, root="
                   << root;
        return false;
    }
    if (marker_status == l4::DfsRootFileStatus::kIoError) {
        LOG(ERROR) << "Failed to inspect replacement DFS root marker, root="
                   << root;
        return false;
    }

    // The root marker is created by the allocator, independently of the
    // identity. If only the identity was copied into a newly created root,
    // the missing marker proves that the old bucket generation is gone.
    bool root_lost_data = identity_status == l4::DfsRootFileStatus::kMissing ||
                          marker_status == l4::DfsRootFileStatus::kMissing;
    if (!root_lost_data && l4_ext_->HasBucketAllocator()) {
        const auto snapshot = l4_ext_->GetBucketAllocator()->GetBucketIdSnapshot();
        if (!snapshot) {
            LOG(ERROR) << "Failed to inspect bucket generation while "
                          "recovering replacement DFS root, root="
                       << root;
            return false;
        }
        for (const int64_t bucket_id : snapshot->bucket_ids) {
            if (l4_ext_->GetBucketAllocator()->IsBucketEvicting(bucket_id)) continue;
            const auto present =
                l4_ext_->GetBucketAllocator()->IsBucketDataFilePresent(bucket_id);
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
                if (l4_ext_->GetBucketAllocator()->DiscardMissingBucketIfEmpty(bucket_id)) {
                    LOG(WARNING)
                        << "Replacement DFS root is missing empty bucket "
                        << bucket_id
                        << "; discarded it without invalidating live DFS "
                           "replicas, root="
                        << root;
                    continue;
                }
                // Logical eviction may have committed after the snapshot/check.
                if (l4_ext_->GetBucketAllocator()->IsBucketEvicting(bucket_id)) continue;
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
        std::lock_guard lock(l4_ext_->DfsRootGuardMutexRef());
        root_lost_data =
            root_lost_data || l4_ext_->IsDfsRootReplacementLostData();
        l4_ext_->SetDfsRootReplacementLostData(root_lost_data);
    }
    if (identity_status == l4::DfsRootFileStatus::kMissing &&
        !PublishDfsRootIdentity(root, identity)) {
        LOG(ERROR) << "Failed to restore identity in replacement DFS root "
                   << root;
        return false;
    }

    std::unique_ptr<ImmutableBucketAllocator> replacement_allocator;
    if (root_lost_data) {
        if (!l4_ext_->HasBucketAllocator()) {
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
        replacement_allocator =
            l4_ext_->GetBucketAllocator()->RetireAndCreateReplacementAllocator();

        // Retire marks the old allocator uninitialized. A PUT arriving after
        // this point therefore returns 409; a PUT completed before Retire is
        // visible in this short snapshot critical section.
        std::optional<DfsBucketTuning> runtime_tuning;
        std::optional<int64_t> runtime_max_bucket_count;
        {
            std::lock_guard<std::mutex> lock(l4_ext_->DfsRuntimeTuningMutexRef());
            runtime_tuning = dfs_runtime_tuning_;
            runtime_max_bucket_count = l4_ext_->DfsRuntimeMaxBucketCountRef();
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
            config.eviction_low_watermark = runtime_tuning->eviction_low_watermark;
            config.eviction_check_interval = std::chrono::seconds(
                runtime_tuning->eviction_check_interval_seconds);
        }
        auto initialized = replacement_allocator->Init(config);
        if (!initialized) {
            LOG(ERROR) << "Failed to rebuild DFS bucket allocator after root "
                          "replacement, root="
                       << root << ", error=" << initialized.error();
            return false;
        }
        (void)replacement_allocator->TakeRecoveredReplicas();
        auto& retired = l4_ext_->RetiredDfsAllocatorsRef();
        retired.reserve(retired.size() + 1);
    }

    if (!InitializeDfsRootGuard(root, identity)) {
        LOG(ERROR) << "Failed to rebuild DFS guard files after root "
                      "replacement, root="
                   << root;
        return false;
    }
    UUID new_epoch = generate_uuid();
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
            l4_ext_->SetDfsAllocatorOwner(std::move(replacement_allocator));
            l4_ext_->SetBucketAllocator(replacement_ptr);
            l4_ext_->SetDfsAllocator(replacement_ptr);
            l4_ext_->RetiredDfsAllocatorsRef().push_back(std::move(old_allocator));
        }
        std::lock_guard<std::mutex> epoch_lock(l4_ext_->DfsEpochMutexRef());
        l4_ext_->SetDfsSnapshotEpoch(new_epoch);
        enable_dfs_.store(true, std::memory_order_release);
    }
    RefreshDfsMetrics();
    LOG(WARNING) << "Recovered replacement DFS root, root=" << root
                 << ", data_generation_lost=" << root_lost_data
                 << ", removed_dfs_replicas=" << removed_replicas
                 << ", new_epoch=" << new_epoch;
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
        std::lock_guard lock(l4_ext_->DfsRootGuardMutexRef());
        if (!l4_ext_->IsDfsRootGuardReady() ||
            (!enable_dfs_.load(std::memory_order_acquire) &&
             !l4_ext_->IsDfsRootRecoveryNeeded() &&
             !l4_ext_->IsDfsRootIdentityRepairPending())) {
            return;
        }
        root = l4_ext_->GetDfsRootGuardPath();
        identity = l4_ext_->GetDfsRootGuardIdentity();
        expected_device = l4_ext_->GetDfsRootGuardDevice();
        expected_inode = l4_ext_->GetDfsRootGuardInode();
        recovery_needed = l4_ext_->IsDfsRootRecoveryNeeded();
        identity_repair_pending = l4_ext_->IsDfsRootIdentityRepairPending();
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
            std::lock_guard lock(l4_ext_->DfsRootGuardMutexRef());
            l4_ext_->SetDfsRootRecoveryNeeded(true);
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
    if (actual_device != expected_device && !l4_ext_->HasBucketAllocator()) {
        enable_dfs_.store(false, std::memory_order_release);
        {
            std::lock_guard lock(l4_ext_->DfsRootGuardMutexRef());
            l4_ext_->SetDfsRootRecoveryNeeded(true);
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
            std::lock_guard lock(l4_ext_->DfsRootGuardMutexRef());
            l4_ext_->SetDfsRootRecoveryNeeded(true);
        }
        (void)RecoverDfsRootAfterReplacement(root, identity);
        return;
    }

    const auto reconcile = [this](const std::string& parent,
                                  const char* filename,
                                  const std::string& expected) {
        const std::string path = parent + "/" + filename;
        switch (l4::ReadExpectedDfsRootFile(path, expected)) {
            case l4::DfsRootFileStatus::kMatch:
                return true;
            case l4::DfsRootFileStatus::kMissing:
                if (std::string_view(filename) == kDfsRootIdentityFileName
                        ? PublishDfsRootIdentity(parent, expected)
                        : l4::PublishExpectedDfsRootFile(parent, path, expected)) {
                    LOG(WARNING) << "Recreated missing DFS root file " << path;
                    return true;
                }
                LOG(ERROR) << "Failed to recreate missing DFS root file "
                           << path;
                return false;
            case l4::DfsRootFileStatus::kInvalid:
                LOG(ERROR) << "DFS root file has unexpected contents; "
                              "refusing to overwrite "
                           << path;
                return false;
            case l4::DfsRootFileStatus::kIoError:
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
          l4::ReadExpectedDfsRootFile(root + "/" + kDfsRootIdentityFileName,
                                  identity) != l4::DfsRootFileStatus::kMatch))) {
        std::lock_guard lock(l4_ext_->DfsRootGuardMutexRef());
        enable_dfs_.store(false, std::memory_order_release);
        // A failed identity write does not prove that the bucket generation
        // was lost. Retry in place instead of entering replacement recovery.
        l4_ext_->SetDfsRootIdentityRepairPending(true);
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
        if (!l4::EnsureDfsProbeDirectory(root, directory_name)) {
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
        std::lock_guard lock(l4_ext_->DfsRootGuardMutexRef());
        l4_ext_->SetDfsRootIdentityRepairPending(false);
        enable_dfs_.store(true, std::memory_order_release);
    }

    // Run last, on the same worker that checks the identity/read-probe files
    // (currently DfsEvictionThreadFunc); do not dispatch to a separate worker.
    // A failed scan must not take down that worker or change DFS health.
    const auto cleanup_now = std::chrono::steady_clock::now();
    if (cleanup_now >= l4_ext_->NextDfsHealthProbeCleanupRef()) {
        try {
            dfs_probe_gc::CleanupRound(root, l4_ext_->GetDfsHealthProbeTtl(),
                                      l4_ext_->DfsHealthProbeInitialScanPendingRef());
        } catch (const std::exception& e) {
            LOG(WARNING) << "DFS write-probe cleanup threw, root=" << root
                         << ", error=" << e.what();
        } catch (...) {
            LOG(WARNING) << "DFS write-probe cleanup threw, root=" << root
                         << ", error=unknown exception";
        }
        l4_ext_->NextDfsHealthProbeCleanupRef() =
            std::chrono::steady_clock::now() +
            l4_ext_->GetDfsHealthProbeCleanupInterval();
    }
}

void MasterService::RefreshDfsMetrics() const {
    uint64_t capacity = 0;
    uint64_t used = 0;
    if (l4_ext_->HasDfsAllocator() && l4_ext_->GetDfsAllocator()->IsInitialized()) {
        capacity = l4_ext_->GetDfsAllocator()->GetTotalCapacity();
        used = l4_ext_->GetDfsAllocator()->GetUsedBytes();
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
        l4_ext_->DfsRuntimeTuningMutexRef());
    if (!l4_ext_->HasBucketAllocator()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }
    if (!l4_ext_->GetBucketAllocator()->IsInitialized()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    auto* allocator = l4_ext_->GetBucketAllocator();
    const auto result = allocator->SetMaxBucketCount(new_max_bucket_count);
    if (!result) {
        return tl::make_unexpected(result.error());
    }
    l4_ext_->DfsRuntimeMaxBucketCountRef() = new_max_bucket_count;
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
    return l4_ext_->ExchangeDfsHeartbeatIntervalSeconds(new_interval_seconds);
}

uint64_t MasterService::SetDfsBatchTimeoutFixedMs(uint64_t new_timeout_ms) {
    const uint64_t old_timeout_ms =
        l4_ext_->ExchangeDfsBatchTimeoutFixedMs(new_timeout_ms);
    LOG(INFO) << "Updated DFS batch timeout fixed budget from "
              << old_timeout_ms << "ms to " << new_timeout_ms << "ms";
    return old_timeout_ms;
}

uint8_t MasterService::GetDfsFilterMode() const {
    return l4_ext_->GetDfsFilterMode();
}

tl::expected<uint8_t, ErrorCode> MasterService::SetDfsFilterMode(
    uint8_t new_filter_mode) {
    if (new_filter_mode > 1) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    const uint8_t old_value =
        l4_ext_->ExchangeDfsFilterMode(new_filter_mode);
    LOG(INFO) << "action=set_dfs_filter_mode, old_value="
              << static_cast<unsigned int>(old_value)
              << ", new_value="
              << static_cast<unsigned int>(new_filter_mode);
    return old_value;
}

tl::expected<MasterService::DfsBucketTuning, ErrorCode>
MasterService::GetDfsBucketTuning() const {
    if (!l4_ext_->HasBucketAllocator()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }
    if (!l4_ext_->GetBucketAllocator()->IsInitialized()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    const auto current = l4_ext_->GetBucketAllocator()->GetRuntimeTuning();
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
        l4_ext_->DfsRuntimeTuningMutexRef());
    if (!l4_ext_->HasBucketAllocator()) {
        dfs_last_tuning_error_ = "DFS bucket allocator is not configured";
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }
    if (!l4_ext_->GetBucketAllocator()->IsInitialized()) {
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
    auto result = l4_ext_->GetBucketAllocator()->ApplyRuntimeTuning(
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
    return l4_ext_->HasBucketAllocator() && l4_ext_->GetBucketAllocator()->HasBucketCreateWorkers();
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
            !l4_ext_->IsDfsRootRecoveryInProgress());
}

std::unordered_map<std::string, MasterService::DfsBatchReservation>
MasterService::ReserveDfsSpaceForBatch(
    const std::vector<std::string>& keys,
    const std::vector<uint64_t>& value_lengths,
    const std::vector<bool>& needs_dfs,
    std::unordered_map<std::string, ErrorCode>& errors_out) {
    std::unordered_map<std::string, DfsBatchReservation> reservations;
    auto* source_allocator = l4_ext_->GetBucketAllocator();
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
    if (!l4_ext_->HasBucketAllocator()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return l4_ext_->GetBucketAllocator()->IsBucketDataFilePresent(bucket_id);
}

std::vector<tl::expected<void, ErrorCode>>
MasterService::BatchInvalidateDfsBuckets(
    const UUID& client_id, const std::vector<DfsMissingBucketReport>& reports,
    const TenantId& tenant_id) {
    (void)client_id;
    assert(tenant_id.IsValid());
    std::vector<tl::expected<void, ErrorCode>> results;
    results.reserve(reports.size());
    if (!l4_ext_->HasBucketAllocator() || !tenant_id.IsDefault()) {
        results.assign(reports.size(),
                       tl::make_unexpected(ErrorCode::INVALID_PARAMS));
        return results;
    }

    std::unordered_set<int64_t> bucket_ids;
    for (const auto& report : reports) {
        if (report.bucket_id < 0 ||
            !l4_ext_->GetBucketAllocator()->HasBucket(report.bucket_id)) {
            results.emplace_back(tl::make_unexpected(ErrorCode::INVALID_PARAMS));
            continue;
        }
        if (l4_ext_->GetBucketAllocator()->IsBucketEvicting(report.bucket_id)) {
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
        if (!l4_ext_->GetBucketAllocator()->IsBucketEvicting(report.bucket_id)) {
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
        if (l4_ext_->HasBucketAllocator() &&
            l4_ext_->GetBucketAllocator()->IsBucketEvicting(bucket_id))
            continue;
        const auto file_present = IsDfsBucketDataFilePresent(bucket_id);
        if (!file_present) {
            LOG(WARNING) << "Deferring DFS bucket invalidation for bucket "
                         << bucket_id << ": " << file_present.error();
            if (l4_ext_->HasBucketAllocator() &&
                l4_ext_->GetBucketAllocator()->IsBucketEvicting(bucket_id))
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
            if (l4_ext_->HasBucketAllocator() &&
                l4_ext_->GetBucketAllocator()->HasBucket(bucket_id) &&
                !l4_ext_->GetBucketAllocator()->IsBucketEvicting(bucket_id)) {
                std::lock_guard<std::mutex> lock(
                    invalidated_dfs_buckets_mutex_);
                invalidated_dfs_buckets_.insert(bucket_id);
            }
        }
    }
}

void MasterService::RestoreRecoveredDfsReplicas(bool rebuild_metadata) {
    auto* allocator = l4_ext_->GetBucketAllocator();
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
        !l4_ext_->HasBucketAllocator()) {
        return {};
    }
    std::lock_guard<std::mutex> lock(l4_ext_->DfsEpochMutexRef());
    return l4_ext_->GetDfsSnapshotEpoch();
}

auto MasterService::GetDfsBucketSnapshot(
    const UUID& client_id, const UUID& last_epoch, uint64_t last_version)
    -> tl::expected<DfsBucketSnapshotResponse, ErrorCode> {
    (void)client_id;
    std::shared_lock<std::shared_mutex> snapshot_lock(master_state_mutex_);
    const UUID current_epoch = GetDfsMasterEpoch();
    if (current_epoch == UUID{} || !l4_ext_->HasBucketAllocator()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }
    auto snapshot = l4_ext_->GetBucketAllocator()->GetBucketIdSnapshot();
    if (!snapshot) {
        return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
    }
    DfsBucketSnapshotResponse response;
    response.epoch = current_epoch;
    response.version = snapshot->version;
    response.heartbeat_interval_seconds =
        l4_ext_->GetDfsHeartbeatIntervalSeconds();
    response.batch_timeout_fixed_ms =
        l4_ext_->GetDfsBatchTimeoutFixedMs();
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
    // Delegated to MasterDfsRootGuardRunner in unit62 (function body migrated;
    // ProbeDfsRootWritable promoted to dfs_root_guard_types.h).
    return l4_ext_->PrepareDfsRootForInitialization(dfs_config);
}

void MasterService::RunLowUtilizationDfsEviction() {
    const bool low_utilization_enabled =
        l4_ext_->GetDfsBucketLowUtilizationThreshold() > 0.0 &&
        l4_ext_->GetDfsBucketLowUtilizationEvictionsPerTick() > 0;
    if (low_utilization_enabled) {
        (void)RunBucketDfsEvictionInternal(
            /*force_one=*/false, std::nullopt,
            l4_ext_->GetDfsBucketLowUtilizationThreshold(),
            l4_ext_->GetDfsBucketLowUtilizationEvictionsPerTick(),
            l4_ext_->GetDfsBucketLowUtilizationAttemptsPerTick());
    }
}

}  // namespace mooncake
