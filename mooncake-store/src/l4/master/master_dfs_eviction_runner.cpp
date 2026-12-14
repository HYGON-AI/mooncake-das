#include "l4/master/master_dfs_eviction_runner.h"

#include "l4/master/dfs_eviction_types.h"
#include "l4/master/master_l4_extension.h"
#include "master_service.h"
#include "storage/distributed/immutable_bucket_allocator.h"

namespace mooncake {
namespace l4 {

bool MasterDfsEvictionRunner::Run(
    bool force_one, std::optional<int64_t> invalidated_bucket_id,
    double low_utilization_threshold, int low_utilization_eviction_limit,
    int low_utilization_attempt_limit) {
    // Entry guard: no allocator or recovery in progress → early exit.
    // Moved from MasterService::RunBucketDfsEvictionImpl (unit52).
    auto* allocator = master_->l4_ext_->GetBucketAllocator();
    if (!allocator || master_->l4_ext_->IsDfsRootRecoveryInProgress()) {
        return false;
    }

    // Pre-loop: retry failed evictions and apply the force-one fast path.
    // Moved from MasterService::RunBucketDfsEvictionImpl (unit53).
    DfsEvictionInitResult init;
    const bool invalidating_missing_bucket = invalidated_bucket_id.has_value();
    init.allocator = allocator;
    init.retried = allocator->RetryFailedEvictions();
    init.evicted = !invalidating_missing_bucket && init.retried > 0;
    if (force_one && init.evicted) {
        return true;
    }

    // Delegate the remaining ~440-line loop to MasterService until incremental
    // migration is complete.
    return master_->RunBucketDfsEvictionImpl(
        force_one, invalidated_bucket_id, low_utilization_threshold,
        low_utilization_eviction_limit, low_utilization_attempt_limit, init);
}

}  // namespace l4
}  // namespace mooncake
