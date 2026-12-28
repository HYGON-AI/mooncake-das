#include "moonindex/gc_coordinator.h"

#include <algorithm>
#include <system_error>
#include <utility>

#include <glog/logging.h>

#include "moonindex/local_memory_guard.h"

namespace mooncake::moonindex {
namespace {

uint64_t SystemUnixSeconds() {
    const auto now = std::chrono::system_clock::now().time_since_epoch();
    if (now.count() <= 0) {
        return 0;
    }
    return static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::seconds>(now).count());
}

}  // namespace

GcCoordinator::GcCoordinator(const ServerConfig& config, std::string server_id,
                             const ServerEpoch& local_epoch,
                             LocalBucketTable& bucket_table,
                             LocalReclaimExecutor& reclaim_executor,
                             Hooks hooks)
    : config_(config),
      server_id_(std::move(server_id)),
      local_epoch_(local_epoch),
      bucket_table_(bucket_table),
      reclaim_executor_(reclaim_executor),
      hooks_(std::move(hooks)),
      eviction_state_(local_epoch, kDefaultMaxSnapshotVersions,
                      config.max_snapshot_age_ms) {
    const auto formatted = FormatServerEpoch(local_epoch_);
    if (formatted.has_value()) {
        local_epoch_str_ = *formatted;
    }
    valid_init_ =
        config_.Validate() && !server_id_.empty() && !local_epoch_str_.empty();
}

GcCoordinator::~GcCoordinator() { Stop(); }

bool GcCoordinator::LeaseValid() const {
    return !hooks_.lease_valid || hooks_.lease_valid();
}

bool GcCoordinator::ServingReady() const {
    return !hooks_.serving_ready || hooks_.serving_ready();
}

uint64_t GcCoordinator::NowUnixSec() const {
    return hooks_.now_unix_s ? hooks_.now_unix_s() : SystemUnixSeconds();
}

GcCoordinator::Clock::time_point GcCoordinator::NowMono() const {
    return hooks_.now_mono ? hooks_.now_mono() : Clock::now();
}

void GcCoordinator::StepDownLocked(bool release_remote, bool* notify_lost_out) {
    const bool was_leader =
        is_leader_.exchange(false, std::memory_order_acq_rel);
    leader_term_.store(0, std::memory_order_release);
    round_id_ = 0;
    report_cache_ = HeatReportCache{};
    if (was_leader) {
        leader_losses_total_.fetch_add(1, std::memory_order_relaxed);
        if (notify_lost_out != nullptr) {
            *notify_lost_out = true;
        }
        if (release_remote && hooks_.release_leader) {
            hooks_.release_leader();
        }
    }
}

ErrorCode GcCoordinator::Start() {
    std::lock_guard<std::mutex> lock(lifecycle_mutex_);
    if (!valid_init_) {
        return ErrorCode::INVALID_PARAMS;
    }
    if (started_) {
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }
    stopping_ = false;
    try {
        worker_ = std::thread(&GcCoordinator::BackgroundLoop, this);
    } catch (const std::system_error& e) {
        LOG(ERROR) << "Failed to start GcCoordinator thread: " << e.what();
        return ErrorCode::INTERNAL_ERROR;
    }
    started_ = true;
    return ErrorCode::OK;
}

void GcCoordinator::Stop() {
    std::thread to_join;
    {
        std::lock_guard<std::mutex> lock(lifecycle_mutex_);
        if (started_) {
            stopping_ = true;
            to_join = std::move(worker_);
            started_ = false;
        }
    }
    wake_cv_.notify_all();
    if (to_join.joinable()) {
        to_join.join();
    }
    bool notify_lost = false;
    {
        std::lock_guard<std::mutex> lock(leader_mutex_);
        StepDownLocked(/*release_remote=*/true, &notify_lost);
    }
    if (notify_lost && hooks_.on_leader_lost) {
        hooks_.on_leader_lost();
    }
}

ReportBucketSummaryResponse GcCoordinator::HandleReportBucketSummary(
    const RpcCallContext& ctx, const ReportBucketSummaryRequest& request) {
    if (!valid_init_ || !LeaseValid() || !ServingReady()) {
        reports_rejected_total_.fetch_add(1, std::memory_order_relaxed);
        return {ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS, 0};
    }

    std::lock_guard<std::mutex> lock(leader_mutex_);
    const uint64_t term = leader_term_.load(std::memory_order_acquire);
    if (!is_leader_.load(std::memory_order_acquire) || term == 0) {
        reports_rejected_total_.fetch_add(1, std::memory_order_relaxed);
        return {ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS, 0};
    }
    if (request.leader_term != term || request.target_epoch != local_epoch_) {
        reports_rejected_total_.fetch_add(1, std::memory_order_relaxed);
        return {ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS, term};
    }

    const auto received_at =
        hooks_.now_mono
            ? NowMono()
            : (ctx.received_at == Clock::time_point{} ? NowMono()
                                                      : ctx.received_at);
    const ErrorCode rc = report_cache_.Accept(request, received_at);
    if (rc == ErrorCode::OK) {
        reports_accepted_total_.fetch_add(1, std::memory_order_relaxed);
    } else {
        reports_rejected_total_.fetch_add(1, std::memory_order_relaxed);
    }
    return {rc, term};
}

ApplyEvictionPolicyResponse GcCoordinator::HandleApplyEvictionPolicy(
    const RpcCallContext&, const ApplyEvictionPolicyRequest& request) {
    if (!valid_init_ || !LeaseValid()) {
        policies_rejected_total_.fetch_add(1, std::memory_order_relaxed);
        return {ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS};
    }

    const auto protection =
        std::chrono::milliseconds(config_.submission_protection_ms);

    LocalEvictionHooks exec_hooks{
        .now = [this] { return NowMono(); },
        .authorized =
            [this, term = request.leader_term] {
                if (!LeaseValid()) {
                    return false;
                }
                const uint64_t observed =
                    observed_leader_term_.load(std::memory_order_acquire);
                return observed == term;
            },
        .try_retire =
            [this, protection](
                const FrozenBucket& bucket, bool low_utilization,
                const EvictionCheck& check) -> std::optional<RetireResult> {
            if (!LeaseValid() ||
                observed_leader_term_.load(std::memory_order_acquire) !=
                    check.request.leader_term ||
                !check.Fresh(NowMono())) {
                return std::nullopt;
            }
            auto live = bucket_table_.Find(bucket.bucket_id);
            if (!live) {
                return RetireResult::kNotFound;
            }
            const auto snap = live->Snapshot();
            if (snap.state != LocalBucketState::SEALED) {
                return snap.state == LocalBucketState::RETIRING ||
                               snap.state == LocalBucketState::CLEANING
                           ? RetireResult::kAlreadyRetiring
                           : RetireResult::kNotEligible;
            }
            const bool is_low = IsLowUtilizationBucket(
                snap.valid_bytes, snap.capacity,
                config_.low_utilization_threshold_pct);
            if (low_utilization && !is_low && !snap.low_utilization) {
                return RetireResult::kNotEligible;
            }

            RetireRequest retire_req;
            retire_req.allow_active = false;
            retire_req.check_submission_protection = true;
            retire_req.submission_protection = protection;
            retire_req.now_mono = NowMono();
            retire_req.max_last_hit_sec = bucket.last_hit_sec;
            const auto trigger = low_utilization
                                     ? ReclaimTrigger::kLowUtilization
                                     : ReclaimTrigger::kGlobalPolicy;
            return reclaim_executor_.RetireAndReclaim(
                bucket.bucket_id, retire_req, trigger, check.request.round_id);
        },
    };

    const auto resp = eviction_state_.Apply(request, exec_hooks);
    if (resp.status == ErrorCode::OK) {
        policies_applied_total_.fetch_add(1, std::memory_order_relaxed);
    } else {
        policies_rejected_total_.fetch_add(1, std::memory_order_relaxed);
    }
    buckets_selected_total_.fetch_add(resp.selected_count,
                                      std::memory_order_relaxed);
    buckets_retired_total_.fetch_add(resp.retired_count,
                                     std::memory_order_relaxed);
    buckets_skipped_total_.fetch_add(resp.skipped_count,
                                     std::memory_order_relaxed);
    if (hooks_.on_policy_round) {
        hooks_.on_policy_round(GcPolicyRoundEvent{
            .leader_term = request.leader_term,
            .round_id = request.round_id,
            .selected_count = resp.selected_count,
            .retired_count = resp.retired_count,
            .skipped_count = resp.skipped_count,
            .status = resp.status,
        });
    }
    return resp;
}

bool GcCoordinator::TickElectionOnce() {
    if (!valid_init_) {
        return false;
    }

    bool notify_acquired = false;
    uint64_t acquired_term = 0;
    bool notify_lost = false;

    if (!LeaseValid() || !ServingReady()) {
        {
            std::lock_guard<std::mutex> lock(leader_mutex_);
            StepDownLocked(/*release_remote=*/true, &notify_lost);
        }
        if (notify_lost && hooks_.on_leader_lost) {
            hooks_.on_leader_lost();
        }
        return false;
    }

    if (is_leader_.load(std::memory_order_acquire)) {
        const uint64_t term = leader_term_.load(std::memory_order_acquire);
        const bool renewed =
            !hooks_.renew_leader || hooks_.renew_leader(term);
        if (!renewed) {
            LOG(WARNING) << "GC Leader lease renewal failed, stepping down, "
                            "epoch="
                         << local_epoch_str_ << " term=" << term;
            {
                std::lock_guard<std::mutex> lock(leader_mutex_);
                StepDownLocked(/*release_remote=*/false, &notify_lost);
            }
            if (notify_lost && hooks_.on_leader_lost) {
                hooks_.on_leader_lost();
            }
            return false;
        }
        return true;
    }

    if (!hooks_.try_acquire_leader) {
        return false;
    }
    const auto maybe_term = hooks_.try_acquire_leader(server_id_, local_epoch_);
    if (!maybe_term || *maybe_term == 0) {
        return false;
    }
    if (!LeaseValid() || !ServingReady()) {
        if (hooks_.release_leader) {
            hooks_.release_leader();
        }
        return false;
    }

    std::vector<GcOnlineMember> initial_members;
    if (hooks_.list_online_members) {
        (void)hooks_.list_online_members(initial_members);
    } else {
        initial_members.push_back(
            GcOnlineMember{server_id_, local_epoch_, true});
    }
    std::vector<HeatReportOwner> initial_owners;
    initial_owners.reserve(initial_members.size());
    for (const auto& m : initial_members) {
        if (m.ready && !m.server_id.empty() &&
            FormatServerEpoch(m.server_epoch)) {
            initial_owners.push_back(
                HeatReportOwner{m.server_id, m.server_epoch});
        }
    }

    {
        std::lock_guard<std::mutex> lock(leader_mutex_);
        leader_term_.store(*maybe_term, std::memory_order_release);
        is_leader_.store(true, std::memory_order_release);
        round_id_ = 0;
        report_cache_ = HeatReportCache{};
        if (!initial_owners.empty()) {
            const HeatReportContext ctx{*maybe_term, local_epoch_,
                                        config_.group_size};
            (void)report_cache_.Configure(ctx, initial_owners);
        }
        leader_elections_won_total_.fetch_add(1, std::memory_order_relaxed);
        notify_acquired = true;
        acquired_term = *maybe_term;
    }
    LOG(INFO) << "Acquired GC Leader role, server_id=" << server_id_
              << " epoch=" << local_epoch_str_ << " term=" << acquired_term;
    if (notify_acquired && hooks_.on_leader_acquired) {
        hooks_.on_leader_acquired(acquired_term);
    }
    return true;
}

bool GcCoordinator::ReportSummaryOnce() {
    if (!valid_init_ || !LeaseValid() || !ServingReady()) {
        return false;
    }

    std::optional<GcLeaderInfo> leader;
    if (is_leader_.load(std::memory_order_acquire)) {
        leader = GcLeaderInfo{
            .leader_term = leader_term_.load(std::memory_order_acquire),
            .server_id = server_id_,
            .server_epoch = local_epoch_,
        };
    } else if (hooks_.get_leader) {
        leader = hooks_.get_leader();
    }
    if (!leader || !leader->IsValid()) {
        return false;
    }

    const uint64_t prev_term =
        observed_leader_term_.load(std::memory_order_acquire);
    if (leader->leader_term < prev_term) {
        return false;
    }
    if (leader->leader_term > prev_term) {
        if (eviction_state_.AdvanceTerm(leader->leader_term) != ErrorCode::OK) {
            return false;
        }
        observed_leader_term_.store(leader->leader_term,
                                    std::memory_order_release);
    }

    const auto now_mono = NowMono();
    const uint64_t now_s = NowUnixSec();
    const auto protection =
        std::chrono::milliseconds(config_.submission_protection_ms);

    auto buckets = bucket_table_.SnapshotAll();
    RefreshLowUtilizationSnapshots(bucket_table_, buckets,
                                   config_.low_utilization_threshold_pct,
                                   now_mono, protection);

    const uint64_t seq =
        next_report_seq_.fetch_add(1, std::memory_order_relaxed);
    HeatSummaryOptions opts;
    opts.leader_term = leader->leader_term;
    opts.target_epoch = leader->server_epoch;
    opts.server_id = server_id_;
    opts.server_epoch = local_epoch_;
    opts.report_seq = seq;
    opts.report_time_s = now_s;
    opts.frozen_at_mono = now_mono;
    opts.group_size = config_.group_size;
    opts.submission_protection_ms = config_.submission_protection_ms;
    if (hooks_.unregistered_precreated_count) {
        opts.unregistered_precreated_count =
            hooks_.unregistered_precreated_count();
    }

    HeatSummary report;
    LocalHeatSnapshot snapshot;
    const ErrorCode build_rc =
        BuildHeatSummary(buckets, opts, report, snapshot);
    if (build_rc != ErrorCode::OK) {
        LOG(WARNING) << "BuildHeatSummary failed (clock rollback or invalid "
                        "state), skipping report, rc="
                     << static_cast<int>(build_rc);
        reports_failed_total_.fetch_add(1, std::memory_order_relaxed);
        return false;
    }

    if (eviction_state_.Publish(std::move(snapshot)) != ErrorCode::OK) {
        reports_failed_total_.fetch_add(1, std::memory_order_relaxed);
        return false;
    }

    reports_sent_total_.fetch_add(1, std::memory_order_relaxed);
    ReportBucketSummaryResponse resp;
    if (leader->server_epoch == local_epoch_) {
        RpcCallContext local_ctx{now_mono, Clock::time_point::max(), 0};
        resp = HandleReportBucketSummary(local_ctx, report);
    } else if (hooks_.send_report) {
        resp = hooks_.send_report(leader->server_id, report);
    } else {
        reports_failed_total_.fetch_add(1, std::memory_order_relaxed);
        return false;
    }

    if (resp.status != ErrorCode::OK) {
        reports_failed_total_.fetch_add(1, std::memory_order_relaxed);
        return false;
    }
    return true;
}

bool GcCoordinator::RunLeaderDecisionOnce() {
    if (!valid_init_ || !LeaseValid() || !ServingReady() ||
        !is_leader_.load(std::memory_order_acquire)) {
        return false;
    }

    std::vector<GcOnlineMember> members;
    if (hooks_.list_online_members) {
        if (!hooks_.list_online_members(members)) {
            LOG(WARNING) << "GC Leader failed to list online members";
            return false;
        }
    } else {
        members.push_back(GcOnlineMember{server_id_, local_epoch_, true});
    }

    std::vector<HeatReportOwner> owners;
    owners.reserve(members.size());
    for (const auto& m : members) {
        if (m.ready && !m.server_id.empty() &&
            FormatServerEpoch(m.server_epoch)) {
            owners.push_back(HeatReportOwner{m.server_id, m.server_epoch});
        }
    }

    uint64_t term = 0;
    uint64_t round_id = 0;
    HeatReportRound round;
    {
        std::lock_guard<std::mutex> lock(leader_mutex_);
        term = leader_term_.load(std::memory_order_acquire);
        if (!is_leader_.load(std::memory_order_acquire) || term == 0) {
            return false;
        }
        const HeatReportContext ctx{term, local_epoch_, config_.group_size};
        if (report_cache_.Configure(ctx, owners) != ErrorCode::OK) {
            return false;
        }
        if (!config_.high_watermark_buckets.has_value()) {
            return true;
        }
        const ErrorCode rc = report_cache_.ComputeRound(
            NowMono(), config_.max_snapshot_age_ms,
            *config_.high_watermark_buckets, round);
        if (rc != ErrorCode::OK) {
            return false;
        }
        if (!round.ready) {
            rounds_skipped_not_ready_total_.fetch_add(
                1, std::memory_order_relaxed);
            return false;
        }
        rounds_computed_total_.fetch_add(1, std::memory_order_relaxed);
        if (!round.policy.ShouldSend()) {
            return true;
        }
        round_id = ++round_id_;
    }

    if (!round.missing.empty() || !round.reused.empty() ||
        round.policy.shortfall > 0) {
        LOG(WARNING) << "GC round=" << round_id << " term=" << term
                     << " missing_owners=" << round.missing.size()
                     << " reused_owners=" << round.reused.size()
                     << " shortfall=" << round.policy.shortfall;
    }

    for (const auto& report : round.reports) {
        if (!LeaseValid() || !ServingReady() ||
            !is_leader_.load(std::memory_order_acquire) ||
            leader_term_.load(std::memory_order_acquire) != term) {
            break;
        }
        ApplyEvictionPolicyRequest req;
        if (MakeEvictionPolicyRequest(round.policy, *report, round_id,
                                      config_.max_snapshot_age_ms,
                                      req) != ErrorCode::OK) {
            continue;
        }
        policies_sent_total_.fetch_add(1, std::memory_order_relaxed);
        ApplyEvictionPolicyResponse resp;
        if (report->server_epoch == local_epoch_) {
            RpcCallContext local_ctx{NowMono(), Clock::time_point::max(), 0};
            resp = HandleApplyEvictionPolicy(local_ctx, req);
        } else if (hooks_.send_policy) {
            resp = hooks_.send_policy(report->server_id, req);
        } else {
            policies_failed_total_.fetch_add(1, std::memory_order_relaxed);
            continue;
        }
        if (resp.status != ErrorCode::OK) {
            policies_failed_total_.fetch_add(1, std::memory_order_relaxed);
        }
    }
    return true;
}

void GcCoordinator::BackgroundLoop() {
    const auto elect_period =
        std::chrono::milliseconds(config_.keepalive_interval_ms);
    const auto report_period =
        std::chrono::milliseconds(config_.summary_report_interval_ms);
    const auto decision_period =
        std::chrono::milliseconds(config_.eviction_check_interval_ms);

    auto next_elect = NowMono();
    auto next_report = NowMono();
    auto next_decision = NowMono() + decision_period;

    std::unique_lock<std::mutex> lock(lifecycle_mutex_);
    while (!stopping_) {
        const auto now = NowMono();
        const bool do_elect = now >= next_elect;
        const bool do_report = now >= next_report;
        const bool do_decision = now >= next_decision;
        lock.unlock();

        if (do_elect) {
            TickElectionOnce();
            next_elect = NowMono() + elect_period;
        }
        if (do_report) {
            ReportSummaryOnce();
            next_report = NowMono() + report_period;
        }
        if (do_decision) {
            if (is_leader_.load(std::memory_order_acquire)) {
                RunLeaderDecisionOnce();
            }
            next_decision = NowMono() + decision_period;
        }

        const auto next_wake =
            std::min({next_elect, next_report, next_decision});
        lock.lock();
        if (stopping_) {
            break;
        }
        wake_cv_.wait_until(lock, next_wake, [&] { return stopping_; });
    }
}

GcCoordinatorMetrics GcCoordinator::MetricsSnapshot() const {
    return GcCoordinatorMetrics{
        .is_leader = is_leader_.load(std::memory_order_acquire),
        .current_term = leader_term_.load(std::memory_order_acquire),
        .leader_elections_won_total =
            leader_elections_won_total_.load(std::memory_order_relaxed),
        .leader_losses_total =
            leader_losses_total_.load(std::memory_order_relaxed),
        .reports_sent_total =
            reports_sent_total_.load(std::memory_order_relaxed),
        .reports_failed_total =
            reports_failed_total_.load(std::memory_order_relaxed),
        .reports_accepted_total =
            reports_accepted_total_.load(std::memory_order_relaxed),
        .reports_rejected_total =
            reports_rejected_total_.load(std::memory_order_relaxed),
        .rounds_computed_total =
            rounds_computed_total_.load(std::memory_order_relaxed),
        .rounds_skipped_not_ready_total =
            rounds_skipped_not_ready_total_.load(std::memory_order_relaxed),
        .policies_sent_total =
            policies_sent_total_.load(std::memory_order_relaxed),
        .policies_failed_total =
            policies_failed_total_.load(std::memory_order_relaxed),
        .policies_applied_total =
            policies_applied_total_.load(std::memory_order_relaxed),
        .policies_rejected_total =
            policies_rejected_total_.load(std::memory_order_relaxed),
        .buckets_selected_total =
            buckets_selected_total_.load(std::memory_order_relaxed),
        .buckets_retired_total =
            buckets_retired_total_.load(std::memory_order_relaxed),
        .buckets_skipped_total =
            buckets_skipped_total_.load(std::memory_order_relaxed),
    };
}

}  // namespace mooncake::moonindex
