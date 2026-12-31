#include "moonindex/gc_policy.h"

#include <algorithm>
#include <functional>
#include <queue>
#include <set>
#include <string_view>
#include <tuple>
#include <utility>

namespace mooncake::moonindex {

uint32_t HeatGroupCount(uint32_t n, uint32_t group_size) {
    if (group_size == 0) return 0;
    const uint64_t count = (uint64_t{n} + group_size - 1) / group_size;
    return static_cast<uint32_t>(count);
}

HeatGroup HeatGroupAt(uint32_t n, uint32_t group_size, uint32_t index) {
    const uint64_t begin = uint64_t{index} * group_size;
    if (group_size == 0 || begin >= n) return {};
    const uint64_t weight = std::min<uint64_t>(group_size, n - begin);
    const uint64_t rank = begin + (weight + 1) / 2;
    return {static_cast<uint32_t>(rank), static_cast<uint32_t>(weight)};
}

namespace {

bool CollectBuckets(const std::vector<BucketMetaSnapshot>& buckets,
                    const HeatSummaryOptions& options, HeatSummary& report,
                    LocalHeatSnapshot& snapshot) {
    const auto now = options.frozen_at_mono;
    const auto protection =
        std::chrono::milliseconds{options.submission_protection_ms};
    std::unordered_set<uint32_t> seen;
    seen.reserve(buckets.size());
    for (const auto& bucket : buckets) {
        const auto id = bucket.bucket_id;
        if (!IsValidBucketId(id) || !seen.insert(id).second) return false;
        switch (bucket.state) {
            case LocalBucketState::PRECREATED:
                ++report.precreated_count;
                continue;
            case LocalBucketState::ACTIVE:
                ++report.active_count;
                continue;
            case LocalBucketState::RETIRING:
                if (!bucket.disk_unlinked) {
                    ++report.retiring_count;
                }
                continue;
            case LocalBucketState::CLEANING:
                if (!bucket.disk_unlinked) {
                    ++report.cleaning_count;
                }
                continue;
            case LocalBucketState::SEALED:
                ++report.sealed_count;
                break;
            default:
                return false;
        }

        if (now < bucket.sealed_at_mono ||
            now - bucket.sealed_at_mono < protection ||
            options.cooling_bucket_ids.contains(id)) {
            continue;
        }
        // Low-utilization buckets are proactively reclaimed locally by each
        // server; global GC no longer splits or reports them separately.
        snapshot.ordinary.push_back({.bucket_id = id,
                                     .last_hit_sec = bucket.last_hit_sec,
                                     .sealed_at_s = bucket.sealed_at_s});
    }

    const auto extra = options.unregistered_precreated_count;
    if (extra > UINT32_MAX - report.precreated_count) return false;
    report.precreated_count += static_cast<uint32_t>(extra);
    report.eligible_count = static_cast<uint32_t>(snapshot.ordinary.size());
    return true;
}

HeatAgeError SampleOrdinary(std::vector<FrozenBucket>& ordinary,
                            HeatSummary& report) {
    std::sort(ordinary.begin(), ordinary.end(),
              [](const FrozenBucket& a, const FrozenBucket& b) {
                  return std::tie(a.last_hit_sec, a.sealed_at_s, a.bucket_id) <
                         std::tie(b.last_hit_sec, b.sealed_at_s, b.bucket_id);
              });
    const auto n = report.eligible_count;
    // A non-representative may also have a future hit after clock rollback.
    if (n && ordinary.back().last_hit_sec > report.report_time_s) {
        return HeatAgeError::kNegative;
    }
    if (n &&
        report.report_time_s - ordinary.front().last_hit_sec > UINT32_MAX) {
        return HeatAgeError::kOverflow;
    }
    for (uint32_t i = 0; i < n; ++i) ordinary[i].local_rank = i + 1;

    const auto groups = HeatGroupCount(n, report.group_size);
    report.heat_samples.reserve(groups);
    for (uint32_t j = 0; j < groups; ++j) {
        const auto group = HeatGroupAt(n, report.group_size, j);
        const auto hit = ordinary[group.local_rank - 1].last_hit_sec;
        const auto age = report.report_time_s - hit;
        report.heat_samples.push_back(static_cast<uint32_t>(age));
    }
    return HeatAgeError::kNone;
}

bool ValidContext(const HeatReportContext& context) {
    return context.leader_term != 0 && context.group_size != 0 &&
           FormatServerEpoch(context.target_epoch).has_value();
}

bool ValidReport(const HeatSummary& report, const HeatReportContext& context) {
    if (report.leader_term != context.leader_term ||
        report.target_epoch != context.target_epoch ||
        report.group_size != context.group_size || report.report_seq == 0 ||
        report.server_id.empty() || !FormatServerEpoch(report.server_epoch)) {
        return false;
    }

    const auto& ages = report.heat_samples;
    // The coldest representative has the largest age.
    return report.eligible_count <= report.sealed_count &&
           ages.size() ==
               HeatGroupCount(report.eligible_count, report.group_size) &&
           (ages.empty() || ages.front() <= report.report_time_s) &&
           std::is_sorted(ages.begin(), ages.end(), std::greater<>{});
}

struct HeatCursor {
    EvictionCutoff key;
    uint32_t weight;
    const HeatSummary* report;
    uint32_t index;

    bool operator>(const HeatCursor& other) const { return key > other.key; }
};

std::optional<EvictionCutoff> FindCutoff(
    std::span<const HeatSummary* const> reports, uint64_t remaining) {
    std::priority_queue<HeatCursor, std::vector<HeatCursor>, std::greater<>>
        heap;
    const auto push = [&heap](const HeatSummary& report, uint32_t index) {
        if (index >= report.heat_samples.size()) return;
        const auto group =
            HeatGroupAt(report.eligible_count, report.group_size, index);
        const auto hit = report.report_time_s - report.heat_samples[index];
        heap.push({{hit, report.server_epoch, group.local_rank},
                   group.weight,
                   &report,
                   index});
    };

    for (const auto* report : reports) push(*report, 0);
    while (!heap.empty()) {
        const auto head = heap.top();
        if (head.weight >= remaining) return head.key;
        remaining -= head.weight;
        heap.pop();
        push(*head.report, head.index + 1);
    }
    return std::nullopt;
}

}  // namespace

ErrorCode BuildHeatSummary(const std::vector<BucketMetaSnapshot>& buckets,
                           const HeatSummaryOptions& options,
                           HeatSummary& report, LocalHeatSnapshot& snapshot,
                           HeatAgeError* age_error) {
    if (age_error) *age_error = HeatAgeError::kNone;
    if (buckets.size() > UINT32_MAX || options.server_id.empty() ||
        !options.report_seq || !FormatServerEpoch(options.server_epoch) ||
        !ValidContext(
            {options.leader_term, options.target_epoch, options.group_size}) ||
        options.submission_protection_ms < kMinSubmissionProtectionMs) {
        return ErrorCode::INVALID_PARAMS;
    }

    HeatSummary next_report{.leader_term = options.leader_term,
                            .target_epoch = options.target_epoch,
                            .server_id = options.server_id,
                            .server_epoch = options.server_epoch,
                            .report_seq = options.report_seq,
                            .report_time_s = options.report_time_s,
                            .group_size = options.group_size};
    LocalHeatSnapshot next_snapshot{.leader_term = options.leader_term,
                                    .server_epoch = options.server_epoch,
                                    .report_seq = options.report_seq,
                                    .frozen_at_mono = options.frozen_at_mono};
    if (!CollectBuckets(buckets, options, next_report, next_snapshot)) {
        return ErrorCode::INVALID_PARAMS;
    }
    const auto error = SampleOrdinary(next_snapshot.ordinary, next_report);
    if (age_error) *age_error = error;
    if (error != HeatAgeError::kNone) return ErrorCode::INVALID_PARAMS;
    report = std::move(next_report);
    snapshot = std::move(next_snapshot);
    return ErrorCode::OK;
}

ErrorCode ValidateHeatSummary(const HeatSummary& report,
                              const HeatReportContext& context) {
    return ValidContext(context) && ValidReport(report, context)
               ? ErrorCode::OK
               : ErrorCode::INVALID_PARAMS;
}

ErrorCode ComputeEvictionPolicy(std::span<const HeatSummary* const> reports,
                                const HeatReportContext& context,
                                const EvictionBudget& budget,
                                EvictionPolicy& policy) {
    if (!ValidContext(context)) return ErrorCode::INVALID_PARAMS;

    EvictionPolicy next;
    std::set<std::string_view> addresses;
    std::set<ServerEpoch> epochs;
    for (const auto* report : reports) {
        if (!report || !ValidReport(*report, context) ||
            !addresses.insert(report->server_id).second ||
            !epochs.insert(report->server_epoch).second) {
            return ErrorCode::INVALID_PARAMS;
        }
        const uint64_t occupied =
            uint64_t{report->active_count} + report->sealed_count +
            report->retiring_count + report->cleaning_count;
        if (occupied > UINT64_MAX - next.total_count) {
            return ErrorCode::INVALID_PARAMS;
        }
        next.total_count += occupied;
        next.reclaiming_count +=
            uint64_t{report->retiring_count} + report->cleaning_count;
        next.retiring_count += report->retiring_count;
        next.cleaning_count += report->cleaning_count;
        next.eligible_count += report->eligible_count;
    }

    if (budget.offline_uncleaned_buckets > UINT64_MAX - next.total_count) {
        return ErrorCode::INVALID_PARAMS;
    }
    next.total_count += budget.offline_uncleaned_buckets;
    next.reclaiming_count += budget.offline_uncleaned_buckets;

    // Low-utilization buckets are reclaimed locally by each server; global GC
    // evaluates total physical occupancy against the high watermark, then
    // deducts in-flight reclaiming buckets so grace-period overlap or DFS
    // unlink failures cannot trigger runaway multi-round over-eviction.
    uint64_t raw_deficit = 0;
    if (budget.round_eviction_buckets > 0) {
        if (next.total_count > 0 &&
            next.total_count >= budget.high_watermark_buckets) {
            // Catch up with sustained writes without draining a large quota
            // reduction in one round. Deduct pending work only once below.
            const auto base = budget.round_eviction_buckets;
            const auto excess =
                next.total_count - budget.high_watermark_buckets;
            raw_deficit = base + std::min({excess, base, UINT64_MAX - base});
        }
    } else if (next.total_count > budget.high_watermark_buckets) {
        raw_deficit = next.total_count - budget.high_watermark_buckets;
    }
    if (raw_deficit > 0 && next.reclaiming_count > 0) {
        next.reclaim_throttled = true;
        next.deficit = raw_deficit > next.reclaiming_count
                           ? raw_deficit - next.reclaiming_count
                           : 0;
    } else {
        next.deficit = raw_deficit;
    }
    next.ordinary_target = std::min(next.deficit, next.eligible_count);
    next.shortfall = next.deficit - next.ordinary_target;
    if (next.ordinary_target > 0) {
        if (next.ordinary_target == next.eligible_count) {
            next.mode = OrdinaryMode::ALL;
        } else {
            next.mode = OrdinaryMode::CUTOFF;
            next.cutoff = FindCutoff(reports, next.ordinary_target);
            if (!next.cutoff) return ErrorCode::INTERNAL_ERROR;
        }
    }

    policy = next;
    return ErrorCode::OK;
}

ErrorCode ComputeEvictionPolicy(std::span<const HeatSummary* const> reports,
                                const HeatReportContext& context,
                                uint64_t high_watermark_buckets,
                                EvictionPolicy& policy) {
    return ComputeEvictionPolicy(
        reports, context,
        EvictionBudget{.high_watermark_buckets = high_watermark_buckets},
        policy);
}

}  // namespace mooncake::moonindex
