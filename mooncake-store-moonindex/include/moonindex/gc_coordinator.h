#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "moonindex/config.h"
#include "moonindex/error_code.h"
#include "moonindex/gc_policy.h"
#include "moonindex/gc_reports.h"
#include "moonindex/gc_selection.h"
#include "moonindex/local_bucket_table.h"
#include "moonindex/local_reclaim_executor.h"
#include "moonindex/rpc_dispatcher.h"
#include "moonindex/rpc_types.h"
#include "moonindex/types.h"

namespace mooncake::moonindex {

struct GcLeaderInfo {
    uint64_t leader_term = 0;
    std::string server_id;
    ServerEpoch server_epoch{};

    bool IsValid() const {
        return leader_term != 0 && !server_id.empty() &&
               FormatServerEpoch(server_epoch).has_value();
    }
};

struct GcLeaderLease {
    uint64_t term;
    std::chrono::milliseconds ttl;
};

struct GcOnlineMember {
    std::string server_id;
    ServerEpoch server_epoch{};
    bool ready = true;
};

struct GcPolicyRoundEvent {
    uint64_t leader_term = 0;
    uint64_t report_seq = 0;
    uint64_t round_id = 0;
    uint32_t selected_count = 0;
    uint32_t retired_count = 0;
    uint32_t skipped_count = 0;
    ErrorCode status = ErrorCode::OK;
};

struct GcDecisionMetrics {
    EvictionPolicy policy;
    uint64_t reused = 0;
    uint64_t participants = 0;
};

struct GcCoordinatorMetrics {
    ReportCoverage coverage{};
    uint64_t max_cluster_buckets = 0;
    uint64_t round_eviction_buckets = 0;
    std::optional<uint64_t> high_watermark;
    std::optional<GcDecisionMetrics> decision;
    bool is_leader = false;
    uint64_t current_term = 0;
    uint64_t leader_elections_won_total = 0;
    uint64_t leader_losses_total = 0;
    uint64_t reports_sent_total = 0;
    uint64_t reports_failed_total = 0;
    uint64_t report_failure_streak = 0;
    uint64_t summary_negative_age_total = 0;
    uint64_t summary_age_overflow_total = 0;
    uint64_t decision_age_ms = 0;
    uint32_t decision_interval_ms = 0;
    uint64_t reports_accepted_total = 0;
    uint64_t reports_rejected_total = 0;
    uint64_t rounds_computed_total = 0;
    uint64_t rounds_skipped_not_ready_total = 0;
    uint64_t policies_sent_total = 0;
    uint64_t policies_failed_total = 0;
    uint64_t policies_dropped_total = 0;
    uint64_t policies_expired_total = 0;
    uint64_t policies_timed_out_total = 0;
    uint64_t policies_completed_total = 0;
    uint64_t policies_applied_total = 0;
    uint64_t policies_rejected_total = 0;
    uint64_t buckets_selected_total = 0;
    uint64_t buckets_retired_total = 0;
    uint64_t buckets_skipped_total = 0;
};

// Coordinates per-owner 5s heat summary reporting, owner-side snapshot-bound
// ApplyEvictionPolicy execution, independent GC Leader election, servers/
// membership discovery, and 30s global eviction policy computation/dispatch.
class GcCoordinator {
   public:
    using Clock = std::chrono::steady_clock;

    struct Hooks {
        std::function<bool()> lease_valid = {};
        std::function<bool()> serving_ready = {};
        std::function<uint64_t()> unregistered_precreated_count = {};
        std::function<uint64_t()> offline_uncleaned_buckets = {};

        // Cluster coordination hooks (implemented by EtcdGcBackend in prod).
        std::function<std::optional<GcLeaderInfo>()> get_leader = {};
        std::function<std::optional<GcLeaderLease>(const std::string&,
                                                   const ServerEpoch&)>
            try_acquire_leader = {};
        std::function<std::optional<GcLeaderLease>(uint64_t term)>
            renew_leader = {};
        std::function<void()> release_leader = {};
        std::function<bool(std::vector<GcOnlineMember>& out)>
            list_online_members = {};

        // Peer RPC hooks for remote servers (local owner short-circuits).
        std::function<ReportBucketSummaryResponse(
            const std::string& target_server_id,
            const ReportBucketSummaryRequest& request)>
            send_report = {};
        std::function<ApplyEvictionPolicyResponse(
            const std::string& target_server_id,
            const ApplyEvictionPolicyRequest& request,
            const std::function<bool()>& can_send)>
            send_policy = {};

        // Leadership lifecycle notifications (e.g., W5 offline timer reset).
        std::function<void(uint64_t term)> on_leader_acquired = {};
        std::function<void()> on_leader_lost = {};
        // Optional structured round event sink (W6).
        std::function<void(const GcPolicyRoundEvent&)> on_policy_round = {};

        // Optional clocks for deterministic unit tests.
        std::function<uint64_t()> now_unix_s = {};
        std::function<Clock::time_point()> now_mono = {};
    };

    GcCoordinator(const ServerConfig& config, std::string server_id,
                  const ServerEpoch& local_epoch,
                  LocalBucketTable& bucket_table,
                  LocalReclaimExecutor& reclaim_executor, Hooks hooks);
    ~GcCoordinator();

    GcCoordinator(const GcCoordinator&) = delete;
    GcCoordinator& operator=(const GcCoordinator&) = delete;

    ErrorCode Start();
    void RequestStop();
    void Stop();

    // RPC handlers wired into RpcServiceHandlers.
    ReportBucketSummaryResponse HandleReportBucketSummary(
        const RpcCallContext& ctx, const ReportBucketSummaryRequest& request);
    ApplyEvictionPolicyResponse HandleApplyEvictionPolicy(
        const RpcCallContext& ctx, const ApplyEvictionPolicyRequest& request);

    // One driver per task. Decisions return once queued, not once delivered.
    // Use manual drivers only while the background scheduler is stopped.
    bool TickElectionOnce();
    bool ReportSummaryOnce();
    bool RunLeaderDecisionOnce();

    bool IsLeader() const { return LeaderTerm() != 0; }
    uint64_t LeaderTerm() const;
    bool IsLeaderTermValid(uint64_t term) const;
    std::unique_lock<std::mutex> LockLeadership(uint64_t term) const;
    GcCoordinatorMetrics MetricsSnapshot() const;

   private:
    bool LeaseValid() const;
    bool ServingReady() const;
    uint64_t NowUnixSec() const;
    Clock::time_point NowMono() const;
    bool TryReportSummary();
    void StepDown();
    bool EnsureSenders();
    struct DecisionQuota {
        uint64_t high_watermark;
        uint64_t round_eviction;
        bool operator==(const DecisionQuota&) const = default;
    };
    static std::optional<DecisionQuota> Quota(const ServerConfig& config);
    void BackgroundLoop(bool (GcCoordinator::*tick)(),
                        uint32_t ServerConfig::* period, bool immediate);
    bool RefreshMembers(uint64_t term, const HeatSummary* report = nullptr);
    bool Authorized(uint64_t term) const;
    void DispatchPolicy(const std::string& target,
                        const ApplyEvictionPolicyRequest& request,
                        Clock::time_point received);
    void SubmitPolicy(const std::string& target,
                      const ApplyEvictionPolicyRequest& request,
                      Clock::time_point received);

    const ServerConfig config_;
    const std::string server_id_;
    const ServerEpoch local_epoch_;
    std::string local_epoch_str_;
    bool valid_init_ = false;
    LocalBucketTable& bucket_table_;
    LocalReclaimExecutor& reclaim_executor_;
    Hooks hooks_;

    LocalEvictionState eviction_state_;
    std::atomic<uint64_t> observed_leader_term_{0};
    std::atomic<uint64_t> next_report_seq_{1};

    mutable std::mutex leader_mutex_;
    std::atomic<Clock::time_point> leader_until_{Clock::time_point::min()};
    uint64_t retired_term_ = 0;
    bool members_ready_ = false;
    uint64_t membership_version_ = 0;
    Clock::time_point next_discovery_ = Clock::time_point::min();
    std::atomic<uint64_t> leader_term_{0};
    uint64_t round_id_ = 0;
    HeatReportCache report_cache_;
    std::optional<GcDecisionMetrics> last_decision_;
    std::optional<DecisionQuota> decision_quota_;
    // Current term start until a decision has at least one valid report.
    Clock::time_point decision_progress_{};

    // A leader elected without a quota can enable it on a later round.
    std::mutex sender_mutex_;
    BoundedWorkerPool senders_;
    bool senders_started_ = false;
    std::mutex lifecycle_mutex_;
    std::mutex wait_mutex_;
    std::condition_variable wake_cv_;
    std::atomic<bool> stopping_{false};
    std::thread election_, reporter_, decision_;

    std::atomic<uint64_t> leader_elections_won_total_{0};
    std::atomic<uint64_t> leader_losses_total_{0};
    std::atomic<uint64_t> reports_sent_total_{0};
    std::atomic<uint64_t> reports_failed_total_{0};
    std::atomic<uint64_t> report_failure_streak_{0};
    std::atomic<uint64_t> summary_negative_age_total_{0};
    std::atomic<uint64_t> summary_age_overflow_total_{0};
    std::atomic<uint64_t> reports_accepted_total_{0};
    std::atomic<uint64_t> reports_rejected_total_{0};
    std::atomic<uint64_t> rounds_computed_total_{0};
    std::atomic<uint64_t> rounds_skipped_not_ready_total_{0};
    std::atomic<uint64_t> policies_sent_total_{0};
    std::atomic<uint64_t> policies_failed_total_{0};
    std::atomic<uint64_t> policies_dropped_total_{0};
    std::atomic<uint64_t> policies_expired_total_{0};
    std::atomic<uint64_t> policies_timed_out_total_{0};
    std::atomic<uint64_t> policies_completed_total_{0};
    std::atomic<uint64_t> policies_applied_total_{0};
    std::atomic<uint64_t> policies_rejected_total_{0};
    std::atomic<uint64_t> buckets_selected_total_{0};
    std::atomic<uint64_t> buckets_retired_total_{0};
    std::atomic<uint64_t> buckets_skipped_total_{0};
};

}  // namespace mooncake::moonindex
