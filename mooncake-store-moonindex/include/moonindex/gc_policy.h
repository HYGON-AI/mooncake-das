#pragma once

#include <chrono>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <unordered_set>
#include <vector>

#include "moonindex/config.h"
#include "moonindex/error_code.h"
#include "moonindex/gc_types.h"
#include "moonindex/local_bucket_table.h"

namespace mooncake::moonindex {

struct HeatSummaryOptions {
    uint64_t leader_term = 0;
    ServerEpoch target_epoch{};
    std::string server_id;
    ServerEpoch server_epoch{};
    uint64_t report_seq = 0;
    uint64_t report_time_s = 0;
    std::chrono::steady_clock::time_point frozen_at_mono{};
    uint32_t group_size = kDefaultHeatGroupSize;
    uint32_t submission_protection_ms = kMinSubmissionProtectionMs;
    // Count only precreated files absent from the bucket table snapshot.
    uint64_t unregistered_precreated_count = 0;
    std::unordered_set<uint32_t> cooling_bucket_ids;
};

struct FrozenBucket {
    uint32_t bucket_id = 0;
    uint32_t local_rank = 0;  // One-based for ordinary, zero for low use.
    uint64_t last_hit_sec = 0;
    uint64_t sealed_at_s = 0;
};

// Publish each successful version as immutable for its entire lifetime.
struct LocalHeatSnapshot {
    uint64_t leader_term = 0;
    ServerEpoch server_epoch{};
    uint64_t report_seq = 0;
    std::chrono::steady_clock::time_point frozen_at_mono{};
    std::vector<FrozenBucket> ordinary{};
};

struct HeatGroup {
    uint32_t local_rank = 0;
    uint32_t weight = 0;
};

// A zero group size is invalid. Invalid groups have zero rank and weight.
uint32_t HeatGroupCount(uint32_t n, uint32_t group_size);
HeatGroup HeatGroupAt(uint32_t n, uint32_t group_size, uint32_t index);

// Only timestamp encoding failures populate this diagnostic.
enum class HeatAgeError { kNone, kNegative, kOverflow };

// Supply one value per bucket from the same epoch, after releasing admission.
// The caller supplies the identity, clocks and low-utilization decisions.
// On error both outputs stay unchanged. The caller must alert and skip
// publication, including when a representative's age cannot be encoded.
[[nodiscard]] ErrorCode BuildHeatSummary(
    const std::vector<BucketMetaSnapshot>& buckets,
    const HeatSummaryOptions& options, HeatSummary& report,
    LocalHeatSnapshot& snapshot, HeatAgeError* age_error = nullptr);

struct HeatReportContext {
    uint64_t leader_term = 0;
    ServerEpoch target_epoch{};
    uint32_t group_size = kDefaultHeatGroupSize;
};

struct EvictionBudget {
    uint64_t high_watermark_buckets = 0;
    // When non-zero, reaching high_watermark_buckets evicts this fixed count
    // per round instead of only the excess above high_watermark_buckets.
    uint64_t round_eviction_buckets = 0;
    // Uncleaned bucket files belonging to offline epochs (still occupy DFS).
    uint64_t offline_uncleaned_buckets = 0;
};

struct EvictionPolicy {
    uint64_t total_count =
        0;  // ACTIVE + SEALED + RETIRING + CLEANING + offline uncleaned.
    uint64_t reclaiming_count =
        0;  // In-flight pending disk unlink (RETIRING + CLEANING + offline).
    uint64_t cleaning_count =
        0;  // Failed disk unlink retries awaiting cleanup.
    uint64_t retiring_count = 0;
    uint64_t eligible_count = 0;
    uint64_t deficit = 0;  // Ordinary eviction target before clamping.
    uint64_t ordinary_target = 0;
    uint64_t shortfall = 0;  // Caller must alert even if ShouldSend is false.
    bool reclaim_throttled =
        false;  // True when pending reclaim reduced or paused new eviction.
    OrdinaryMode mode = OrdinaryMode::NONE;
    std::optional<EvictionCutoff> cutoff;

    bool ShouldSend() const { return ordinary_target > 0; }
};

// Check identity and samples against the leader's current configuration.
// The caller checks online membership, sequence freshness and report age.
[[nodiscard]] ErrorCode ValidateHeatSummary(const HeatSummary& report,
                                            const HeatReportContext& context);

// Borrow one immutable report per participant for the duration of this call.
// On error the output stays unchanged.
[[nodiscard]] ErrorCode ComputeEvictionPolicy(
    std::span<const HeatSummary* const> reports,
    const HeatReportContext& context, const EvictionBudget& budget,
    EvictionPolicy& policy);

[[nodiscard]] ErrorCode ComputeEvictionPolicy(
    std::span<const HeatSummary* const> reports,
    const HeatReportContext& context, uint64_t high_watermark_buckets,
    EvictionPolicy& policy);

}  // namespace mooncake::moonindex
