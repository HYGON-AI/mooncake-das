#include "l4/master/master_dfs_root_guard_runner.h"

#include "l4/master/dfs_root_guard_types.h"
#include "l4/master/master_l4_extension.h"

#include "config/distributed_storage_config.h"
#include "master_service.h"
#include "storage/distributed/dfs_read_probe.h"
#include "storage/distributed/dfs_root_identity.h"

namespace mooncake {
namespace l4 {

bool MasterDfsRootGuardRunner::ValidateFilesystem(const std::string& root,
                                                  int root_fd) const {
    // Moved from MasterService::ValidateDfsRootFilesystem (unit56).
    if (DistributedStorageConfig::FromEnvironment().allocator_type !=
        DfsAllocatorType::BUCKET) {
        return true;
    }
    if (root_fd < 0) {
        const DfsIdentityRootFd opened(root);
        return opened.get() >= 0 && ValidateFilesystem(root, opened.get());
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

bool MasterDfsRootGuardRunner::PublishIdentity(const std::string& root,
                                                const std::string& identity) {
    // Moved from MasterService::PublishDfsRootIdentity (unit59).
    const std::string path = root + "/" + kDfsRootIdentityFileName;
    const DfsIdentityRootFd root_fd(root);
    if (root_fd.get() < 0 || !ValidateFilesystem(root, root_fd.get())) {
        return false;
    }
    if (master_->dfs_root_identity_before_publish_hook_) {
        master_->dfs_root_identity_before_publish_hook_();
    }
    if (!DfsRootMountMatches(root, root_fd.get())) return false;
    // Pin only this identity operation; allocator I/O keeps its existing paths.
    return PublishExpectedDfsRootFile(root, kDfsRootIdentityFileName, identity,
                                      root_fd.get()) &&
           DfsRootMountMatches(root, root_fd.get()) &&
           ValidateFilesystem(root) &&
           ReadExpectedDfsRootFile(path, identity) == DfsRootFileStatus::kMatch;
}

bool MasterDfsRootGuardRunner::InitializeGuard(const std::string& root,
                                                const std::string& identity) {
    // Moved from MasterService::InitializeDfsRootGuard (unit60).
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

    auto* ext = master_->l4_ext_.get();
    std::lock_guard lock(ext->DfsRootGuardMutexRef());
    ext->SetDfsRootGuardPath(root);
    ext->SetDfsRootGuardIdentity(identity);
    ext->SetDfsRootGuardDevice(static_cast<uint64_t>(st.st_dev));
    ext->SetDfsRootGuardInode(static_cast<uint64_t>(st.st_ino));
    ext->SetDfsRootGuardReady(true);
    ext->SetDfsRootRecoveryNeeded(false);
    ext->SetDfsRootIdentityRepairPending(false);
    ext->SetDfsRootReplacementLostData(false);
    return true;
}

bool MasterDfsRootGuardRunner::PrepareRootForInitialization(
    const DistributedStorageConfig& dfs_config) {
    // Moved from MasterService::PrepareDfsRootForInitialization (unit62).
    {
        const DfsIdentityRootFd root_fd(dfs_config.fsdir);
        const bool root_allowed =
            root_fd.get() >= 0 &&
            ValidateFilesystem(dfs_config.fsdir, root_fd.get());
        if (root_allowed) {
            if (master_->dfs_root_identity_before_publish_hook_) {
                master_->dfs_root_identity_before_publish_hook_();
            }
        }
        auto* ext = master_->l4_ext_.get();
        if (!root_allowed ||
            !DfsRootMountMatches(dfs_config.fsdir, root_fd.get()) ||
            !EnsureDfsRootIdentity(dfs_config.fsdir, master_->cluster_id_,
                                   ext->DfsRootIdentityRef(),
                                   root_fd.get()) ||
            !DfsRootMountMatches(dfs_config.fsdir, root_fd.get()) ||
            !ValidateFilesystem(dfs_config.fsdir) ||
            ReadExpectedDfsRootFile(
                dfs_config.fsdir + "/" + kDfsRootIdentityFileName,
                ext->GetDfsRootIdentity()) != DfsRootFileStatus::kMatch) {
            master_->enable_dfs_.store(false, std::memory_order_release);
            ext->NotifyDfsRetryNeeded(true);
            return false;
        }
    }

    auto* ext = master_->l4_ext_.get();
    std::string probe_error;
    if (!ProbeDfsRootWritable(dfs_config.fsdir, probe_error)) {
        static DfsLogLimiter probe_log_limiter;
        if (auto suppressed = probe_log_limiter.ShouldLog()) {
            LOG(ERROR) << "DFS root write preflight failed; skipping allocator "
                          "recovery, root="
                       << dfs_config.fsdir << ", error=" << probe_error
                       << ", suppressed=" << *suppressed;
        }
        master_->enable_dfs_.store(false, std::memory_order_release);
        ext->NotifyDfsRetryNeeded(true);
        return false;
    }
    return true;
}

}  // namespace l4
}  // namespace mooncake
