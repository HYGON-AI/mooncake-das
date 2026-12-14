#pragma once

#include <cstdint>
#include <optional>

namespace mooncake {

class MasterService;

namespace l4 {

// Skeleton for the DFS bucket eviction runner. Currently empty — the function
// body of MasterService::RunBucketDfsEvictionInternal (~458 lines) will be
// migrated here incrementally.
//
// Design: the runner holds a non-owning pointer to MasterService and calls
// back through l4_ext_-> accessors. No nested types (DfsEvictionLeaseScope,
// DfsEvictionWorkerPool) are used in this header — only the forward-
// declared MasterService.
class MasterDfsEvictionRunner {
   public:
    explicit MasterDfsEvictionRunner(MasterService* master)
        : master_(master) {}

    // Placeholder signature matching MasterService::RunBucketDfsEvictionInternal.
    // The body will be filled in incrementally.
    bool Run(bool force_one,
             std::optional<int64_t> invalidated_bucket_id = std::nullopt,
             double low_utilization_threshold = -1.0,
             int low_utilization_eviction_limit = -1,
             int low_utilization_attempt_limit = -1);

   private:
    MasterService* master_;  // non-owning
};

}  // namespace l4
}  // namespace mooncake
