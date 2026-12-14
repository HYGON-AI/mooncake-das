#include "l4/master/master_dfs_root_guard_runner.h"

#include <fcntl.h>
#include <unistd.h>

#include <glog/logging.h>

#include "config/distributed_storage_config.h"
#include "master_service.h"
#include "storage/distributed/dfs_log_limiter.h"
#include "storage/distributed/dfs_mount_health.h"

namespace mooncake {
namespace l4 {

// RAII wrapper around ::open(root, O_RDONLY | O_DIRECTORY | O_CLOEXEC).
// Duplicated from master_service_l4.cpp anonymous namespace; promoted here
// because the Root Guard Runner needs it.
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

}  // namespace l4
}  // namespace mooncake
