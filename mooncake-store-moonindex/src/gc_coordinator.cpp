#include "moonindex/gc_coordinator.h"

#include <algorithm>
#include <system_error>
#include <utility>

#include <glog/logging.h>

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
      eviction_state_(local_epoch, config.max_snapshot_versions,
                      config.max_snapshot_age_ms),
      senders_(config.gc_push_threads, config.gc_push_queue_size) {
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

uint64_t GcCoordinator::LeaderTerm() const {
    const auto term = leader_term_.load();
    if (!term || stopping_ || NowMono() >= leader_until_.load()) return 0;
    return leader_term_.load() == term ? term : 0;
}

bool GcCoordinator::IsLeaderTermValid(uint64_t term) const {
    return term && LeaseValid() && ServingReady() && LeaderTerm() == term;
}

std::unique_lock<std::mutex> GcCoordinator::LockLeadership(
    uint64_t term) const {
    std::unique_lock lock(leader_mutex_);
    if (!IsLeaderTermValid(term)) return {};
    return lock;
}

bool GcCoordinator::Authorized(uint64_t term) const {
    if (!term || stopping_ || !LeaseValid() || !ServingReady()) return false;
    if (observed_leader_term_.load() != term) return false;
    return !leader_term_.load() || LeaderTerm() == term;
}

void GcCoordinator::StepDown() {
    {
        std::lock_guard lock(leader_mutex_);
        const auto term = leader_term_.load();
        if (!term) return;
        retired_term_ = term;
        observed_leader_term_.store(0);
        eviction_state_.ClearSnapshots();
        leader_term_.store(0);
        round_id_ = 0;
        members_ready_ = false;
        next_discovery_ = Clock::time_point::min();
        report_cache_ = HeatReportCache{};
        ++leader_losses_total_;
    }
    // Never hold the report/authorization lock across etcd or DFS callbacks.
    if (hooks_.on_leader_lost) hooks_.on_leader_lost();
    if (hooks_.release_leader) hooks_.release_leader();
}

ErrorCode GcCoordinator::Start() {
    std::unique_lock lock(lifecycle_mutex_);
    if (!valid_init_) return ErrorCode::INVALID_PARAMS;
    if (election_.joinable()) return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    stopping_ = false;
    try {
        election_ = std::thread(&GcCoordinator::BackgroundLoop, this,
                                &GcCoordinator::TickElectionOnce,
                                &ServerConfig::keepalive_interval_ms, true);
        reporter_ =
            std::thread(&GcCoordinator::BackgroundLoop, this,
                        &GcCoordinator::ReportSummaryOnce,
                        &ServerConfig::summary_report_interval_ms, true);
        decision_ =
            std::thread(&GcCoordinator::BackgroundLoop, this,
                        &GcCoordinator::RunLeaderDecisionOnce,
                        &ServerConfig::eviction_check_interval_ms, false);
    } catch (const std::system_error& e) {
        LOG(ERROR) << "Cannot start GC scheduler: " << e.what();
        lock.unlock();
        Stop();
        return ErrorCode::INTERNAL_ERROR;
    }
    return ErrorCode::OK;
}

void GcCoordinator::RequestStop() {
    {
        std::lock_guard wait(wait_mutex_);
        stopping_ = true;
    }
    wake_cv_.notify_all();
}

void GcCoordinator::Stop() {
    std::lock_guard lock(lifecycle_mutex_);
    RequestStop();
    if (election_.joinable()) election_.join();
    StepDown();
    observed_leader_term_.store(0);
    eviction_state_.ClearSnapshots();
    if (reporter_.joinable()) reporter_.join();
    if (decision_.joinable()) decision_.join();
    std::lock_guard senders(sender_mutex_);
    senders_.Stop();
    senders_started_ = false;
}

ReportBucketSummaryResponse GcCoordinator::HandleReportBucketSummary(
    const RpcCallContext& ctx, const ReportBucketSummaryRequest& request) {
    // A remote owner can report before our first local report after election.
    if (!valid_init_ || request.target_epoch != local_epoch_ ||
        !RefreshMembers(request.leader_term, &request)) {
        reports_rejected_total_.fetch_add(1, std::memory_order_relaxed);
        return {ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS, 0};
    }

    std::lock_guard<std::mutex> lock(leader_mutex_);
    const uint64_t term = leader_term_.load(std::memory_order_acquire);
    if (!IsLeaderTermValid(term)) {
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

    const auto term = request.leader_term;
    if (request.target_epoch != local_epoch_) {
        ++policies_rejected_total_;
        return {ErrorCode::INVALID_PARAMS};
    }
    if (!Authorized(term)) {
        ++policies_rejected_total_;
        return {ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS};
    }
    // A previous summary alone is not proof of current leadership.
    if (leader_term_.load() != term) {
        const auto leader =
            hooks_.get_leader ? hooks_.get_leader() : std::nullopt;
        if (!leader || !leader->IsValid() || leader->leader_term != term) {
            ++policies_rejected_total_;
            return {ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS};
        }
    }

    const auto cfg = config_.Current();
    const auto cooldown =
        std::chrono::milliseconds(cfg.summary_report_interval_ms);
    const auto protection =
        std::chrono::milliseconds(cfg.submission_protection_ms);

    LocalEvictionHooks exec_hooks{
        .now = [this] { return NowMono(); },
        .authorized = [this, term] { return Authorized(term); },
        .try_retire = [this, protection, cooldown](const FrozenBucket& bucket,
                                                   const EvictionCheck& check)
            -> std::optional<RetireResult> {
            if (!Authorized(check.request.leader_term) ||
                !check.Fresh(NowMono())) {
                return std::nullopt;
            }
            RetireRequest retire_req;
            retire_req.allow_active = false;
            retire_req.check_submission_protection = true;
            retire_req.submission_protection = protection;
            retire_req.now_mono = NowMono();
            retire_req.max_last_hit_sec = bucket.last_hit_sec;
            retire_req.skip_cooldown = cooldown;
            retire_req.lock_authorization = [this, &check] {
                std::unique_lock lock(leader_mutex_);
                if (!Authorized(check.request.leader_term) ||
                    !check.Fresh(NowMono())) {
                    return std::unique_lock<std::mutex>{};
                }
                return lock;
            };
            const auto& req = check.request;
            const auto result = reclaim_executor_.RetireAndReclaim(
                bucket.bucket_id, retire_req, ReclaimTrigger::kGlobalPolicy,
                {req.leader_term, req.round_id, req.report_seq});
            if (result == RetireResult::kUnauthorized) return std::nullopt;
            return result;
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
            .report_seq = request.report_seq,
            .round_id = request.round_id,
            .selected_count = resp.selected_count,
            .retired_count = resp.retired_count,
            .skipped_count = resp.skipped_count,
            .status = resp.status,
        });
    }
    return resp;
}

std::optional<GcCoordinator::DecisionQuota> GcCoordinator::Quota(
    const ServerConfig& config) {
    if (!config.HasGcCapacityConfig()) return std::nullopt;
    return DecisionQuota{config.GcHighWatermarkBuckets(),
                         config.GcRoundEvictionBuckets()};
}

bool GcCoordinator::EnsureSenders() {
    std::lock_guard lock(sender_mutex_);
    if (stopping_) return false;
    if (!senders_started_) senders_started_ = senders_.Start();
    return senders_started_;
}

bool GcCoordinator::TickElectionOnce() {
    if (!valid_init_ || stopping_ || !LeaseValid() || !ServingReady()) {
        StepDown();
        return false;
    }
    const auto term = leader_term_.load();
    const auto sent = NowMono();
    std::optional<GcLeaderLease> lease;
    if (term) {
        if (LeaderTerm() == term && hooks_.renew_leader) {
            lease = hooks_.renew_leader(term);
        }
    } else if (hooks_.try_acquire_leader) {
        lease = hooks_.try_acquire_leader(server_id_, local_epoch_);
    }
    if (!lease) {
        StepDown();
        return false;
    }

    using Ms = std::chrono::milliseconds;
    const auto ttl = std::min(lease->ttl, Ms(config_.server_lease_ttl_ms));
    const auto margin = Ms(config_.lease_safety_margin_ms);
    const auto until = sent + ttl - margin;
    const auto quota = Quota(config_.Current());
    const bool ready = term || !quota || EnsureSenders();
    {
        std::lock_guard lock(leader_mutex_);
        const auto now = NowMono();
        const bool current =
            !term || (term == lease->term && now < leader_until_.load());
        if (current && !stopping_ && ready && LeaseValid() && ServingReady() &&
            lease->term > retired_term_ && now < until &&
            eviction_state_.AdvanceTerm(lease->term) == ErrorCode::OK) {
            leader_until_.store(until);
            // A newly enabled quota must age even when discovery stalls.
            if (!term || decision_quota_ != quota) {
                last_decision_.reset();
                decision_quota_ = quota;
                decision_progress_ = now;
            }
            if (term) return true;
            observed_leader_term_.store(lease->term);
            leader_term_.store(lease->term);
            ++leader_elections_won_total_;
        } else {
            lease.reset();
        }
    }
    if (!lease) {
        if (term) {
            StepDown();
        } else if (hooks_.release_leader) {
            hooks_.release_leader();
        }
        return false;
    }
    LOG(INFO) << "Acquired GC Leader role, server_id=" << server_id_
              << " epoch=" << local_epoch_str_ << " term=" << lease->term;
    if (hooks_.on_leader_acquired) hooks_.on_leader_acquired(lease->term);
    return true;
}

// Membership discovery can block. Run it on the report/decision paths,
// never on the election thread. Discard old results after re-election.
bool GcCoordinator::RefreshMembers(uint64_t term, const HeatSummary* report) {
    uint64_t version;
    {
        auto guard = LockLeadership(term);
        if (!guard) return false;
        if (report && members_ready_) {
            if (report_cache_.Contains(*report)) return true;
            // Throttle unknown owners and same-address restarts only.
            const auto now = NowMono();
            if (now < next_discovery_) return false;
            next_discovery_ = now + std::chrono::milliseconds(
                                        config_.Current().discovery_retry_ms);
        }
        version = membership_version_;
    }
    std::vector<GcOnlineMember> members;
    if (hooks_.list_online_members) {
        if (!hooks_.list_online_members(members)) return false;
    } else {
        members.push_back({server_id_, local_epoch_, true});
    }
    std::vector<HeatReportOwner> owners;
    for (const auto& m : members) {
        if (m.ready) owners.push_back({m.server_id, m.server_epoch});
    }
    auto guard = LockLeadership(term);
    if (!guard) return false;
    // A concurrent successful discovery supersedes this in-flight read.
    if (version != membership_version_) return true;
    const HeatReportContext ctx{term, local_epoch_, config_.group_size};
    if (report_cache_.Configure(ctx, owners) != ErrorCode::OK) return false;
    ++membership_version_;
    members_ready_ = true;
    return true;
}

bool GcCoordinator::ReportSummaryOnce() {
    if (!valid_init_ || stopping_ || !LeaseValid() || !ServingReady()) {
        return false;
    }

    if (TryReportSummary()) {
        report_failure_streak_ = 0;
        return true;
    }
    if (!stopping_ && LeaseValid() && ServingReady()) {
        ++reports_failed_total_;
        ++report_failure_streak_;
    }
    return false;
}

bool GcCoordinator::TryReportSummary() {
    std::optional<GcLeaderInfo> leader;
    const auto local_term = LeaderTerm();
    if (local_term) {
        leader = GcLeaderInfo{local_term, server_id_, local_epoch_};
    } else if (hooks_.get_leader) {
        leader = hooks_.get_leader();
        std::lock_guard lock(leader_mutex_);
        if (stopping_ || leader_term_.load()) return false;
        if (!leader || !leader->IsValid() ||
            leader->server_epoch == local_epoch_ ||
            leader->leader_term <= retired_term_) {
            observed_leader_term_.store(0);
            eviction_state_.ClearSnapshots();
            return false;
        }
        if (eviction_state_.AdvanceTerm(leader->leader_term) != ErrorCode::OK) {
            return false;
        }
        observed_leader_term_.store(leader->leader_term);
    } else {
        return false;
    }

    const auto now_mono = NowMono();

    auto buckets = bucket_table_.SnapshotAll();

    const uint64_t seq =
        next_report_seq_.fetch_add(1, std::memory_order_relaxed);
    HeatSummaryOptions opts;
    opts.leader_term = leader->leader_term;
    opts.target_epoch = leader->server_epoch;
    opts.server_id = server_id_;
    opts.server_epoch = local_epoch_;
    opts.report_seq = seq;
    // Get can advance a later bucket across a wall-clock second during
    // SnapshotAll. Keep the earlier monotonic freeze for expiry.
    opts.report_time_s = NowUnixSec();
    for (const auto& bucket : buckets) {
        if (now_mono < bucket.cooling_until) {
            opts.cooling_bucket_ids.insert(bucket.bucket_id);
        }
    }
    opts.frozen_at_mono = now_mono;
    opts.group_size = config_.group_size;
    opts.submission_protection_ms = config_.submission_protection_ms;
    if (hooks_.unregistered_precreated_count) {
        opts.unregistered_precreated_count =
            hooks_.unregistered_precreated_count();
    }

    HeatSummary report;
    LocalHeatSnapshot snapshot;
    HeatAgeError age_error{};
    const auto rc =
        BuildHeatSummary(buckets, opts, report, snapshot, &age_error);
    if (rc != ErrorCode::OK) {
        const char* cause = "invalid summary";
        if (age_error == HeatAgeError::kNegative) {
            ++summary_negative_age_total_;
            cause = "last hit later than report";
        } else if (age_error == HeatAgeError::kOverflow) {
            ++summary_age_overflow_total_;
            cause = "hit age exceeds uint32";
        }
        LOG(WARNING) << "Skipping GC report: " << cause
                     << " term=" << opts.leader_term << " seq=" << seq;
        return false;
    }

    if (!Authorized(leader->leader_term) ||
        eviction_state_.Publish(std::move(snapshot)) != ErrorCode::OK) {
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
        return false;
    }

    return resp.status == ErrorCode::OK;
}

bool GcCoordinator::RunLeaderDecisionOnce() {
    const auto term = LeaderTerm();
    if (!RefreshMembers(term)) {
        if (term) {
            std::lock_guard lock(leader_mutex_);
            if (LeaderTerm() == term) last_decision_.reset();
        }
        return false;
    }
    const auto quota = Quota(config_.Current());
    if (quota && !EnsureSenders()) return false;
    uint64_t round_id;
    HeatReportRound round;
    {
        auto guard = LockLeadership(term);
        if (!guard) return false;
        last_decision_.reset();
        if (decision_quota_ != quota) {
            decision_quota_ = quota;
            decision_progress_ = NowMono();
        }
        if (!quota) return true;
        const EvictionBudget budget{
            .high_watermark_buckets = quota->high_watermark,
            .round_eviction_buckets = quota->round_eviction,
            .offline_uncleaned_buckets =
                hooks_.offline_uncleaned_buckets
                    ? hooks_.offline_uncleaned_buckets()
                    : 0,
        };
        const auto rc = report_cache_.ComputeRound(
            NowMono(), config_.max_snapshot_age_ms, budget, round);
        if (rc != ErrorCode::OK) return false;
        if (!round.ready) {
            ++rounds_skipped_not_ready_total_;
            return false;
        }
        // A ready cache can outlive every usable report. An empty input
        // does not prove progress, but a valid no-op decision does.
        if (!round.reports.empty()) decision_progress_ = NowMono();
        // Publish even when no candidates exist and no push will follow.
        last_decision_ = GcDecisionMetrics{round.policy, round.reused.size(),
                                           round.reports.size()};
        ++rounds_computed_total_;
        round_id = round.policy.ShouldSend() ? ++round_id_ : 0;
    }

    if (!round.missing.empty() || !round.reused.empty() ||
        round.policy.shortfall > 0 || round.policy.reclaim_throttled) {
        LOG(WARNING) << "GC round=" << round_id << " term=" << term
                     << " missing_owners=" << round.missing.size()
                     << " reused_owners=" << round.reused.size()
                     << " shortfall=" << round.policy.shortfall
                     << " reclaiming=" << round.policy.reclaiming_count
                     << " cleaning=" << round.policy.cleaning_count
                     << " reclaim_throttled="
                     << (round.policy.reclaim_throttled ? "true" : "false");
    }
    if (!round_id) return true;

    for (const auto& report : round.reports) {
        if (!IsLeaderTermValid(term)) break;
        ApplyEvictionPolicyRequest req;
        if (MakeEvictionPolicyRequest(round.policy, *report, round_id,
                                      config_.max_snapshot_age_ms,
                                      req) != ErrorCode::OK) {
            continue;
        }
        SubmitPolicy(report->server_id, req,
                     round.received.at(report->server_epoch));
    }
    return true;
}

void GcCoordinator::SubmitPolicy(const std::string& target,
                                 const ApplyEvictionPolicyRequest& request,
                                 Clock::time_point received) {
    // Keep only the small wire request, not the round's histograms.
    BoundedWorkerPool::Task task{
        .run = [this, target, request, received](
                   uint32_t) { DispatchPolicy(target, request, received); },
        .cancel = [this] { ++policies_dropped_total_; }};
    if (!senders_.TryEnqueue(std::move(task))) {
        ++policies_dropped_total_;
        LOG(WARNING) << "GC push rejected target=" << target
                     << " term=" << request.leader_term
                     << " round=" << request.round_id;
    }
}

void GcCoordinator::DispatchPolicy(const std::string& target,
                                   const ApplyEvictionPolicyRequest& request,
                                   Clock::time_point received) {
    const auto term = request.leader_term;
    if (!IsLeaderTermValid(term)) {
        ++policies_dropped_total_;
        return;
    }
    const auto now = NowMono();
    const auto age = std::chrono::milliseconds(request.max_snapshot_age_ms);
    if (now < received || now - received > age) {
        ++policies_expired_total_;
        LOG(WARNING) << "GC push expired target=" << target << " term=" << term
                     << " round=" << request.round_id;
        return;
    }

    ++policies_sent_total_;
    ApplyEvictionPolicyResponse reply{ErrorCode::INTERNAL_ERROR};
    try {
        if (request.target_epoch == local_epoch_) {
            RpcCallContext ctx{now, Clock::time_point::max(), 0};
            reply = HandleApplyEvictionPolicy(ctx, request);
        } else if (hooks_.send_policy) {
            // Connecting may have consumed the remaining lease or snapshot.
            reply = hooks_.send_policy(target, request, [=, this] {
                return IsLeaderTermValid(term) && NowMono() - received <= age;
            });
        }
    } catch (const std::exception& e) {
        LOG(WARNING) << "GC push to " << target << " failed: " << e.what();
    } catch (...) {
        LOG(WARNING) << "GC push to " << target << " threw";
    }
    // A reply is diagnostic only. Never change placement or retry a task.
    if (reply.status != ErrorCode::OK) ++policies_failed_total_;
    if (reply.status == ErrorCode::DFS_NETWORK_TIMEOUT) {
        ++policies_timed_out_total_;
    }
    LOG_IF(INFO, reply.status == ErrorCode::OK)
        << "GC push target=" << target << " term=" << term
        << " round=" << request.round_id << " seq=" << request.report_seq
        << " selected=" << reply.selected_count
        << " retired=" << reply.retired_count
        << " skipped=" << reply.skipped_count;
    LOG_IF(WARNING, reply.status != ErrorCode::OK)
        << "GC push target=" << target << " term=" << term
        << " round=" << request.round_id << " seq=" << request.report_seq
        << " status=" << static_cast<int>(reply.status);
    ++policies_completed_total_;
}

void GcCoordinator::BackgroundLoop(bool (GcCoordinator::*tick)(),
                                   uint32_t ServerConfig::* period,
                                   bool immediate) {
    const bool election = tick == &GcCoordinator::TickElectionOnce;
    auto base = Clock::now();
    std::unique_lock lock(wait_mutex_);
    const auto stopped = [this] { return stopping_.load(); };
    while (!stopped()) {
        if (!immediate &&
            !WaitForInterval(config_, period, base, wake_cv_, lock, stopped)) {
            break;
        }
        immediate = false;
        lock.unlock();
        const auto sent = Clock::now();
        (this->*tick)();
        // Keep renewal cadence relative to send, with no catch-up burst.
        base = election ? sent : Clock::now();
        lock.lock();
    }
    lock.unlock();
    if (election) StepDown();
}

GcCoordinatorMetrics GcCoordinator::MetricsSnapshot() const {
    std::lock_guard lock(leader_mutex_);
    const auto term = LeaderTerm();
    const auto now = NowMono();
    const auto coverage =
        term ? report_cache_.Coverage(now, config_.max_snapshot_age_ms)
             : ReportCoverage{};
    const auto tuning = config_.Current();
    const auto quota = Quota(tuning);
    const bool current = term && quota && decision_quota_ == quota;
    uint64_t age_ms = 0;
    if (current && now > decision_progress_) {
        using namespace std::chrono;
        age_ms = duration_cast<milliseconds>(now - decision_progress_).count();
    }
    return GcCoordinatorMetrics{
        .coverage = coverage,
        .max_cluster_buckets = tuning.max_cluster_buckets.value_or(0),
        .round_eviction_buckets = quota ? quota->round_eviction : 0,
        .high_watermark =
            quota ? std::optional{quota->high_watermark} : std::nullopt,
        .decision = current ? last_decision_ : std::nullopt,
        .is_leader = term != 0,
        .current_term = term,
        .leader_elections_won_total =
            leader_elections_won_total_.load(std::memory_order_relaxed),
        .leader_losses_total =
            leader_losses_total_.load(std::memory_order_relaxed),
        .reports_sent_total =
            reports_sent_total_.load(std::memory_order_relaxed),
        .reports_failed_total =
            reports_failed_total_.load(std::memory_order_relaxed),
        .report_failure_streak = report_failure_streak_.load(),
        .summary_negative_age_total = summary_negative_age_total_.load(),
        .summary_age_overflow_total = summary_age_overflow_total_.load(),
        .decision_age_ms = age_ms,
        .decision_interval_ms = tuning.eviction_check_interval_ms,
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
        .policies_dropped_total = policies_dropped_total_.load(),
        .policies_expired_total = policies_expired_total_.load(),
        .policies_timed_out_total = policies_timed_out_total_.load(),
        .policies_completed_total = policies_completed_total_.load(),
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
