#pragma once

#include <cstdint>
#include <optional>

namespace mooncake {

class MasterService;

namespace l4 {

// DFS bucket eviction runner. Coordinates bucket selection and eviction
// execution while using MasterService's L4 companion state.
class MasterDfsEvictionRunner {
   public:
    explicit MasterDfsEvictionRunner(MasterService* master)
        : master_(master) {}

    // Signature matching MasterService::RunBucketDfsEvictionInternal.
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
