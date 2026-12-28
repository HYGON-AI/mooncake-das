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

struct GcOnlineMember {
    std::string server_id;
    ServerEpoch server_epoch{};
    bool ready = true;
};

struct GcPolicyRoundEvent {
    uint64_t leader_term = 0;
    uint64_t round_id = 0;
    uint32_t selected_count = 0;
    uint32_t retired_count = 0;
    uint32_t skipped_count = 0;
    ErrorCode status = ErrorCode::OK;
};

struct GcCoordinatorMetrics {
    bool is_leader = false;
    uint64_t current_term = 0;
    uint64_t leader_elections_won_total = 0;
    uint64_t leader_losses_total = 0;
    uint64_t reports_sent_total = 0;
    uint64_t reports_failed_total = 0;
    uint64_t reports_accepted_total = 0;
    uint64_t reports_rejected_total = 0;
    uint64_t rounds_computed_total = 0;
    uint64_t rounds_skipped_not_ready_total = 0;
    uint64_t policies_sent_total = 0;
    uint64_t policies_failed_total = 0;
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

    static constexpr size_t kDefaultMaxSnapshotVersions = 8;

    struct Hooks {
        std::function<bool()> lease_valid = {};
        std::function<bool()> serving_ready = {};
        std::function<uint64_t()> unregistered_precreated_count = {};

        // Cluster coordination hooks (implemented by EtcdGcBackend in prod).
        std::function<std::optional<GcLeaderInfo>()> get_leader = {};
        std::function<std::optional<uint64_t>(const std::string& server_id,
                                              const ServerEpoch& epoch)>
            try_acquire_leader = {};
        std::function<bool(uint64_t term)> renew_leader = {};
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
            const ApplyEvictionPolicyRequest& request)>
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
    void Stop();

    // RPC handlers wired into RpcServiceHandlers.
    ReportBucketSummaryResponse HandleReportBucketSummary(
        const RpcCallContext& ctx, const ReportBucketSummaryRequest& request);
    ApplyEvictionPolicyResponse HandleApplyEvictionPolicy(
        const RpcCallContext& ctx, const ApplyEvictionPolicyRequest& request);

    // Deterministic single-step drivers (also called by background thread).
    bool TickElectionOnce();
    bool ReportSummaryOnce();
    bool RunLeaderDecisionOnce();

    bool IsLeader() const noexcept {
        return is_leader_.load(std::memory_order_acquire);
    }
    uint64_t LeaderTerm() const noexcept {
        return leader_term_.load(std::memory_order_acquire);
    }
    GcCoordinatorMetrics MetricsSnapshot() const;

   private:
    bool LeaseValid() const;
    bool ServingReady() const;
    uint64_t NowUnixSec() const;
    Clock::time_point NowMono() const;
    void StepDownLocked(bool release_remote, bool* notify_lost_out);
    void BackgroundLoop();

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
    std::atomic<bool> is_leader_{false};
    std::atomic<uint64_t> leader_term_{0};
    uint64_t round_id_ = 0;
    HeatReportCache report_cache_;

    std::mutex lifecycle_mutex_;
    std::condition_variable wake_cv_;
    bool started_ = false;
    bool stopping_ = false;
    std::thread worker_;

    std::atomic<uint64_t> leader_elections_won_total_{0};
    std::atomic<uint64_t> leader_losses_total_{0};
    std::atomic<uint64_t> reports_sent_total_{0};
    std::atomic<uint64_t> reports_failed_total_{0};
    std::atomic<uint64_t> reports_accepted_total_{0};
    std::atomic<uint64_t> reports_rejected_total_{0};
    std::atomic<uint64_t> rounds_computed_total_{0};
    std::atomic<uint64_t> rounds_skipped_not_ready_total_{0};
    std::atomic<uint64_t> policies_sent_total_{0};
    std::atomic<uint64_t> policies_failed_total_{0};
    std::atomic<uint64_t> policies_applied_total_{0};
    std::atomic<uint64_t> policies_rejected_total_{0};
    std::atomic<uint64_t> buckets_selected_total_{0};
    std::atomic<uint64_t> buckets_retired_total_{0};
    std::atomic<uint64_t> buckets_skipped_total_{0};
};

}  // namespace mooncake::moonindex
