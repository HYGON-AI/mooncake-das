#include "moonindex/gc_reports.h"

#include <set>
#include <utility>

namespace mooncake::moonindex {

ErrorCode HeatReportCache::Configure(const HeatReportContext& context,
                                     std::span<const HeatReportOwner> online) {
    const bool new_term = context.leader_term > context_.leader_term;
    if (!context.leader_term || context.leader_term < context_.leader_term ||
        (!new_term && context.target_epoch != context_.target_epoch) ||
        !FormatServerEpoch(context.target_epoch) || context.group_size == 0) {
        return ErrorCode::INVALID_PARAMS;
    }

    const bool reset = new_term || context.group_size != context_.group_size;
    std::map<std::string, Entry> next;
    std::set<ServerEpoch> epochs;
    for (const auto& [id, epoch] : online) {
        if (id.empty() || !FormatServerEpoch(epoch) ||
            !epochs.insert(epoch).second) {
            return ErrorCode::INVALID_PARAMS;
        }
        auto [it, inserted] = next.try_emplace(id);
        if (!inserted) return ErrorCode::INVALID_PARAMS;
        it->second.epoch = epoch;
        const auto old = online_.find(id);
        if (!reset && old != online_.end() && old->second.epoch == epoch) {
            it->second = old->second;
        }
    }

    if (new_term) last_seq_.clear();
    if (reset || next.empty()) ready_ = false;
    context_ = context;
    online_ = std::move(next);
    return ErrorCode::OK;
}

ErrorCode HeatReportCache::Accept(HeatSummary report,
                                  Clock::time_point received_at) {
    const auto it = online_.find(report.server_id);
    if (it == online_.end() || it->second.epoch != report.server_epoch ||
        ValidateHeatSummary(report, context_) != ErrorCode::OK) {
        return ErrorCode::INVALID_PARAMS;
    }

    auto& last = last_seq_[report.server_epoch];
    if (report.report_seq <= last) return ErrorCode::INVALID_PARAMS;
    auto& entry = it->second;
    entry.report = std::make_shared<const HeatSummary>(std::move(report));
    entry.received_at = received_at;
    entry.used = false;
    entry.received_once = true;
    last = entry.report->report_seq;
    return ErrorCode::OK;
}

ReportCoverage HeatReportCache::Coverage(Clock::time_point now,
                                         uint32_t max_age_ms) const {
    ReportCoverage result{.online = online_.size()};
    const auto limit = std::chrono::milliseconds(max_age_ms);
    const auto first = Clock::time_point::min();
    const auto oldest = now < first + limit ? first : now - limit;
    for (const auto& [id, entry] : online_) {
        if (!entry.received_once) {
            ++result.missing;
        } else if (!entry.report || now < entry.received_at ||
                   entry.received_at < oldest) {
            ++result.expired;
        }
    }
    return result;
}

ErrorCode HeatReportCache::ComputeRound(Clock::time_point now,
                                        uint32_t max_age_ms,
                                        const EvictionBudget& budget,
                                        HeatReportRound& out) {
    if (context_.leader_term == 0 || max_age_ms == 0) {
        return ErrorCode::INVALID_PARAMS;
    }

    const auto limit = std::chrono::milliseconds{max_age_ms};
    const auto earliest = Clock::time_point::min();
    const auto oldest = now < earliest + limit ? earliest : now - limit;
    HeatReportRound round;
    for (const auto& [id, entry] : online_) {
        if (entry.report && now < entry.received_at) {
            return ErrorCode::INVALID_PARAMS;
        }
        if (!entry.report || entry.received_at < oldest) {
            round.missing.push_back(id);
        } else {
            round.reports.push_back(entry.report);
            round.received.emplace(entry.epoch, entry.received_at);
            if (entry.used) round.reused.push_back(id);
        }
    }

    round.ready = ready_ || (!online_.empty() && round.missing.empty());
    if (round.ready) {
        std::vector<const HeatSummary*> inputs;
        inputs.reserve(round.reports.size());
        for (const auto& report : round.reports) {
            inputs.push_back(report.get());
        }
        const auto status =
            ComputeEvictionPolicy(inputs, context_, budget, round.policy);
        if (status != ErrorCode::OK) return status;
    } else {
        round.reports.clear();
        round.received.clear();
    }

    ready_ = round.ready;
    for (auto& [id, entry] : online_) {
        if (entry.received_at < oldest) entry.report.reset();
        entry.used = ready_ && entry.report;
    }
    out = std::move(round);
    return ErrorCode::OK;
}

ErrorCode HeatReportCache::ComputeRound(Clock::time_point now,
                                        uint32_t max_age_ms,
                                        uint64_t high_watermark_buckets,
                                        HeatReportRound& out) {
    return ComputeRound(
        now, max_age_ms,
        EvictionBudget{.high_watermark_buckets = high_watermark_buckets}, out);
}

}  // namespace mooncake::moonindex
