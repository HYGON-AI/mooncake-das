#include "moonindex/gc_selection.h"

#include <algorithm>
#include <utility>

namespace mooncake::moonindex {

ErrorCode MakeEvictionPolicyRequest(const EvictionPolicy& policy,
                                    const HeatSummary& report,
                                    uint64_t round_id,
                                    uint32_t max_snapshot_age_ms,
                                    ApplyEvictionPolicyRequest& out) {
    if (!policy.ShouldSend()) return ErrorCode::INVALID_PARAMS;
    const ApplyEvictionPolicyRequest next{
        .leader_term = report.leader_term,
        .round_id = round_id,
        .target_epoch = report.server_epoch,
        .report_seq = report.report_seq,
        .max_snapshot_age_ms = max_snapshot_age_ms,
        .evict_low_utilization = policy.evict_low_utilization,
        .mode = policy.mode,
        .cutoff = policy.cutoff,
    };
    const auto status = ValidateEvictionPolicyRequest(next);
    if (status == ErrorCode::OK) out = next;
    return status;
}

ErrorCode ValidateEvictionPolicyRequest(
    const ApplyEvictionPolicyRequest& request) {
    if (!request.leader_term || !request.round_id || !request.report_seq ||
        !request.max_snapshot_age_ms ||
        !FormatServerEpoch(request.target_epoch)) {
        return ErrorCode::INVALID_PARAMS;
    }
    const auto& cutoff = request.cutoff;
    switch (request.mode) {
        case OrdinaryMode::NONE:
            if (!request.evict_low_utilization) {
                return ErrorCode::INVALID_PARAMS;
            }
            [[fallthrough]];
        case OrdinaryMode::ALL:
            return cutoff ? ErrorCode::INVALID_PARAMS : ErrorCode::OK;
        case OrdinaryMode::CUTOFF:
            if (cutoff && cutoff->local_rank != 0 &&
                FormatServerEpoch(cutoff->boundary_epoch)) {
                return ErrorCode::OK;
            }
    }
    return ErrorCode::INVALID_PARAMS;
}

ErrorCode SelectLocalPrefix(const LocalHeatSnapshot& snapshot,
                            const ApplyEvictionPolicyRequest& request,
                            LocalEvictionPrefix& out) {
    if (ValidateEvictionPolicyRequest(request) != ErrorCode::OK ||
        request.leader_term != snapshot.leader_term ||
        request.target_epoch != snapshot.server_epoch ||
        request.report_seq != snapshot.report_seq) {
        return ErrorCode::INVALID_PARAMS;
    }

    LocalEvictionPrefix prefix;
    if (request.evict_low_utilization) {
        prefix.low_utilization = snapshot.low_utilization;
    }
    const auto& buckets = snapshot.ordinary;
    if (request.mode == OrdinaryMode::ALL) {
        prefix.ordinary = buckets;
    } else if (request.mode == OrdinaryMode::CUTOFF) {
        const auto& cutoff = *request.cutoff;
        if (cutoff.boundary_epoch == snapshot.server_epoch) {
            const auto rank = cutoff.local_rank;
            if (rank > buckets.size() ||
                buckets[rank - 1].last_hit_sec != cutoff.last_hit_sec) {
                return ErrorCode::INVALID_PARAMS;
            }
        }
        const auto before = [&](const EvictionCutoff& key,
                                const FrozenBucket& bucket) {
            return key < EvictionCutoff{bucket.last_hit_sec,
                                        snapshot.server_epoch,
                                        bucket.local_rank};
        };
        const auto end =
            std::upper_bound(buckets.begin(), buckets.end(), cutoff, before);
        prefix.ordinary = {buckets.begin(), end};
    }
    out = prefix;
    return ErrorCode::OK;
}

bool EvictionCheck::Fresh(std::chrono::steady_clock::time_point now) const {
    const std::chrono::milliseconds limit{max_snapshot_age_ms};
    return now >= frozen_at_mono && now - frozen_at_mono <= limit;
}

LocalEvictionState::LocalEvictionState(ServerEpoch owner, size_t max_versions,
                                       uint32_t max_age_ms)
    : owner_(owner), max_versions_(max_versions), max_age_ms_(max_age_ms) {}

ErrorCode LocalEvictionState::AdvanceTerm(uint64_t term) {
    std::lock_guard lock(mutex_);
    if (term == 0 || term < term_) return ErrorCode::INVALID_PARAMS;
    if (term > term_) {
        ++generation_;
        versions_.clear();
        term_ = term;
        last_round_ = 0;
    }
    return ErrorCode::OK;
}

void LocalEvictionState::ClearSnapshots() {
    std::lock_guard lock(mutex_);
    ++generation_;
    versions_.clear();
}

ErrorCode LocalEvictionState::Publish(LocalHeatSnapshot snapshot) {
    if (!max_versions_ || !max_age_ms_ || !snapshot.leader_term ||
        snapshot.server_epoch != owner_ || !FormatServerEpoch(owner_) ||
        snapshot.ordinary.size() > UINT32_MAX ||
        snapshot.low_utilization.size() >
            UINT32_MAX - snapshot.ordinary.size()) {
        return ErrorCode::INVALID_PARAMS;
    }
    std::lock_guard lock(mutex_);
    const auto now = snapshot.frozen_at_mono;
    if (snapshot.leader_term != term_ || snapshot.report_seq <= last_seq_ ||
        (!versions_.empty() && now < versions_.back()->frozen_at_mono)) {
        return ErrorCode::INVALID_PARAMS;
    }
    versions_.push_back(
        std::make_shared<const LocalHeatSnapshot>(std::move(snapshot)));
    last_seq_ = versions_.back()->report_seq;
    const std::chrono::milliseconds limit{max_age_ms_};
    while (versions_.size() > max_versions_ ||
           now - versions_.front()->frozen_at_mono > limit) {
        versions_.pop_front();
    }
    return ErrorCode::OK;
}

ApplyEvictionPolicyResponse LocalEvictionState::Apply(
    const ApplyEvictionPolicyRequest& request,
    const LocalEvictionHooks& hooks) {
    constexpr auto stopped = ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    if (!hooks.now || !hooks.authorized || !hooks.try_retire ||
        ValidateEvictionPolicyRequest(request) != ErrorCode::OK ||
        request.target_epoch != owner_) {
        return {ErrorCode::INVALID_PARAMS};
    }
    if (applying_.test_and_set()) return {stopped};
    struct Release {
        std::atomic_flag& flag;
        ~Release() { flag.clear(); }
    } release{applying_};

    if (!hooks.authorized()) return {stopped};
    uint64_t generation;
    std::shared_ptr<const LocalHeatSnapshot> snapshot;
    {
        std::lock_guard lock(mutex_);
        if (request.leader_term != term_ || request.round_id <= last_round_) {
            return {stopped};
        }
        // Consume even a missing or expired round. Never switch versions.
        last_round_ = request.round_id;
        generation = generation_.load();
        for (const auto& version : versions_) {
            if (version->report_seq == request.report_seq) {
                snapshot = version;
                break;
            }
        }
    }
    if (!snapshot) return {stopped};
    const EvictionCheck check{
        request, snapshot->frozen_at_mono,
        std::min(max_age_ms_, request.max_snapshot_age_ms)};
    if (!check.Fresh(hooks.now())) return {stopped};

    LocalEvictionPrefix prefix;
    const auto status = SelectLocalPrefix(*snapshot, request, prefix);
    if (status != ErrorCode::OK) return {status};
    const auto count = prefix.low_utilization.size() + prefix.ordinary.size();
    ApplyEvictionPolicyResponse result{stopped, static_cast<uint32_t>(count)};
    const auto run = [&](std::span<const FrozenBucket> buckets, bool low) {
        for (const auto& bucket : buckets) {
            if (!hooks.authorized() || !check.Fresh(hooks.now()) ||
                generation != generation_.load()) {
                return false;
            }
            const auto outcome = hooks.try_retire(bucket, low, check);
            if (!outcome) return false;
            if (*outcome == RetireResult::kRetired) {
                ++result.retired_count;
            } else {
                ++result.skipped_count;
            }
        }
        return true;
    };
    if (run(prefix.low_utilization, true) && run(prefix.ordinary, false)) {
        result.status = ErrorCode::OK;
    }
    return result;
}

}  // namespace mooncake::moonindex
