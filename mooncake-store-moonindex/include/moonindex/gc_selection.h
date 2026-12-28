#pragma once

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <span>

#include "moonindex/gc_policy.h"

namespace mooncake::moonindex {

// Use the report from the same fixed input set as the computed policy.
[[nodiscard]] ErrorCode MakeEvictionPolicyRequest(
    const EvictionPolicy& policy, const HeatSummary& report, uint64_t round_id,
    uint32_t max_snapshot_age_ms, ApplyEvictionPolicyRequest& out);

// Wire validation only. The owner additionally checks authority and version.
[[nodiscard]] ErrorCode ValidateEvictionPolicyRequest(
    const ApplyEvictionPolicyRequest& request);

struct LocalEvictionPrefix {
    std::span<const FrozenBucket> low_utilization;
    std::span<const FrozenBucket> ordinary;
};

// The caller must keep this immutable snapshot alive while using the views.
[[nodiscard]] ErrorCode SelectLocalPrefix(
    const LocalHeatSnapshot& snapshot,
    const ApplyEvictionPolicyRequest& request, LocalEvictionPrefix& out);

struct EvictionCheck {
    const ApplyEvictionPolicyRequest& request;
    std::chrono::steady_clock::time_point frozen_at_mono;
    uint32_t max_snapshot_age_ms;  // Smaller of owner and leader limits.

    bool Fresh(std::chrono::steady_clock::time_point now) const;
};

struct LocalEvictionHooks {
    std::function<std::chrono::steady_clock::time_point()> now;
    // Verify registration, leader identity and lease for the current term.
    std::function<bool()> authorized;
    // Under the bucket lock recheck authority, time, identity, eligibility,
    // class and heat. Return nullopt to stop all further work on this round.
    std::function<std::optional<RetireResult>(const FrozenBucket& bucket,
                                              bool low_utilization,
                                              const EvictionCheck& check)>
        try_retire;
};

// One instance per owner process. Concurrent Apply calls are rejected while
// a round is running. No state lock is held during external callbacks.
class LocalEvictionState {
   public:
    LocalEvictionState(ServerEpoch owner, size_t max_versions,
                       uint32_t max_age_ms);

    [[nodiscard]] ErrorCode AdvanceTerm(uint64_t term);
    // On group size changes retain the round and report sequence floors.
    void ClearSnapshots();
    [[nodiscard]] ErrorCode Publish(LocalHeatSnapshot snapshot);

    [[nodiscard]] ApplyEvictionPolicyResponse Apply(
        const ApplyEvictionPolicyRequest& request,
        const LocalEvictionHooks& hooks);

   private:
    const ServerEpoch owner_;
    const size_t max_versions_;
    const uint32_t max_age_ms_;
    std::atomic_flag applying_{};
    std::mutex mutex_;
    uint64_t term_ = 0;
    uint64_t last_round_ = 0;
    uint64_t last_seq_ = 0;
    std::atomic<uint64_t> generation_{0};
    std::deque<std::shared_ptr<const LocalHeatSnapshot>> versions_;
};

}  // namespace mooncake::moonindex
