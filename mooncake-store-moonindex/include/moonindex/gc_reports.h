#pragma once

#include <chrono>
#include <cstdint>
#include <map>
#include <memory>
#include <span>
#include <string>
#include <vector>

#include "moonindex/gc_policy.h"

namespace mooncake::moonindex {

struct HeatReportOwner {
    std::string server_id;
    ServerEpoch server_epoch{};
};

struct ReportCoverage {
    uint64_t online = 0;
    uint64_t missing = 0;
    uint64_t expired = 0;
};

struct HeatReportRound {
    bool ready = false;
    EvictionPolicy policy;
    // Bind requests only to these versions, in server_id order.
    std::vector<std::shared_ptr<const HeatSummary>> reports;
    // Queueing never extends the original leader-side report lifetime.
    std::map<ServerEpoch, std::chrono::steady_clock::time_point> received;
    // Online owners without a fresh report and those using a prior version.
    std::vector<std::string> missing;
    std::vector<std::string> reused;
};

// Serialize calls on the leader's control queue. The caller verifies the
// lease, supplies authoritative membership and stops dispatch on lease loss.
class HeatReportCache {
   public:
    using Clock = std::chrono::steady_clock;

    // Replace the entire online set. Loss of lease or a new UUID at the
    // same address drops the old report. A new term or group size requires
    // fresh reports from all online owners before the first decision.
    [[nodiscard]] ErrorCode Configure(const HeatReportContext& context,
                                      std::span<const HeatReportOwner> online);

    // Move the request here with its original leader-side receive timestamp.
    [[nodiscard]] ErrorCode Accept(HeatSummary report,
                                   Clock::time_point received_at);

    bool Contains(const HeatSummary& report) const {
        const auto it = online_.find(report.server_id);
        return it != online_.end() && it->second.epoch == report.server_epoch;
    }

    // Inspect freshness without consuming, dropping or reusing a report.
    ReportCoverage Coverage(Clock::time_point now, uint32_t max_age_ms) const;

    // While awaiting initial coverage, return OK with ready=false and only
    // the missing addresses. Afterward, alert on missing or reused reports.
    // Any error leaves the output unchanged.
    [[nodiscard]] ErrorCode ComputeRound(Clock::time_point now,
                                         uint32_t max_age_ms,
                                         const EvictionBudget& budget,
                                         HeatReportRound& out);

    [[nodiscard]] ErrorCode ComputeRound(Clock::time_point now,
                                         uint32_t max_age_ms,
                                         uint64_t high_watermark_buckets,
                                         HeatReportRound& out);

   private:
    struct Entry {
        ServerEpoch epoch{};
        std::shared_ptr<const HeatSummary> report;
        Clock::time_point received_at{};
        bool used = false;
        bool received_once = false;
    };

    HeatReportContext context_;
    bool ready_ = false;
    std::map<std::string, Entry> online_;
    // Retain only the sequence floor for departed UUIDs until term change.
    std::map<ServerEpoch, uint64_t> last_seq_;
};

}  // namespace mooncake::moonindex
