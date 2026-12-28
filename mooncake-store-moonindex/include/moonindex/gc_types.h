#pragma once

#include <compare>
#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include "moonindex/error_code.h"
#include "moonindex/types.h"

namespace mooncake::moonindex {

constexpr uint32_t kDefaultHeatGroupSize = 16;

// Shared by the owner and the leader. Bucket IDs stay with the owner.
struct HeatSummary {
    uint64_t leader_term = 0;
    ServerEpoch target_epoch{};  // Leader.
    std::string server_id;
    ServerEpoch server_epoch{};  // Owner.
    uint64_t report_seq = 0;
    uint64_t report_time_s = 0;
    uint32_t group_size = 0;
    uint32_t active_count = 0;
    uint32_t sealed_count = 0;  // Includes protected and cooling buckets.
    uint32_t precreated_count = 0;
    uint32_t retiring_count = 0;
    uint32_t cleaning_count = 0;
    uint32_t low_utilization_count = 0;
    uint32_t eligible_count = 0;  // Ordinary candidates only.
    // Seconds since each representative's last hit, coldest group first.
    std::vector<uint32_t> heat_samples{};
};

enum class OrdinaryMode : uint8_t { NONE, CUTOFF, ALL };

// Field order defines the global cold-to-hot order, including ties.
struct EvictionCutoff {
    uint64_t last_hit_sec = 0;
    ServerEpoch boundary_epoch{};
    uint32_t local_rank = 0;  // One-based within the boundary owner's report.

    auto operator<=>(const EvictionCutoff&) const = default;
};

struct ApplyEvictionPolicyRequest {
    uint64_t leader_term = 0;
    uint64_t round_id = 0;
    ServerEpoch target_epoch{};  // Receiving owner.
    uint64_t report_seq = 0;
    uint32_t max_snapshot_age_ms = 0;
    bool evict_low_utilization = false;
    OrdinaryMode mode = OrdinaryMode::NONE;
    std::optional<EvictionCutoff> cutoff{};  // Present only in CUTOFF mode.
};

struct ApplyEvictionPolicyResponse {
    ErrorCode status = ErrorCode::INTERNAL_ERROR;
    uint32_t selected_count = 0;
    uint32_t retired_count = 0;
    uint32_t skipped_count = 0;
};

}  // namespace mooncake::moonindex
