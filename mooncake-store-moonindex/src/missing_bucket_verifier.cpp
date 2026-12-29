#include "moonindex/missing_bucket_verifier.h"

#include <utility>
#include <vector>

#include <glog/logging.h>

namespace mooncake::moonindex {
namespace {

bool CheckInMemoryShortCircuit(LocalBucketTable& table, uint32_t bucket_id,
                               MissingBucketVerifyStatus* status_out) {
    auto bucket = table.Find(bucket_id);
    if (!bucket) {
        *status_out = MissingBucketVerifyStatus::ALREADY_CLEANING_OR_DELETED;
        return true;
    }
    switch (bucket->State()) {
        case LocalBucketState::RETIRING:
        case LocalBucketState::CLEANING:
            *status_out =
                MissingBucketVerifyStatus::ALREADY_CLEANING_OR_DELETED;
            return true;
        case LocalBucketState::PRECREATED:
            *status_out = MissingBucketVerifyStatus::VERIFY_UNAVAILABLE;
            return true;
        case LocalBucketState::ACTIVE:
        case LocalBucketState::SEALED:
            return false;
    }
    *status_out = MissingBucketVerifyStatus::VERIFY_UNAVAILABLE;
    return true;
}

}  // namespace

MissingBucketVerifier::MissingBucketVerifier(const ServerConfig& config,
                                             const ServerEpoch& local_epoch,
                                             LocalBucketTable& bucket_table,
                                             Hooks hooks)
    : config_(config),
      local_epoch_(local_epoch),
      bucket_table_(bucket_table),
      hooks_(std::move(hooks)) {
    const auto formatted = FormatServerEpoch(local_epoch_);
    if (formatted.has_value()) {
        local_epoch_str_ = *formatted;
    }
    valid_init_ = config_.Validate() && !local_epoch_str_.empty() &&
                  static_cast<bool>(hooks_.probe_bucket_file);
}

bool MissingBucketVerifier::LeaseValid() const {
    return !hooks_.lease_valid || hooks_.lease_valid();
}

MissingBucketVerifier::Clock::time_point MissingBucketVerifier::NowMono()
    const {
    return hooks_.now_mono ? hooks_.now_mono() : Clock::now();
}

void MissingBucketVerifier::RecordOutcome(MissingBucketVerifyStatus status) {
    switch (status) {
        case MissingBucketVerifyStatus::MARKED_CLEANING:
            marked_cleaning_total_.fetch_add(1, std::memory_order_relaxed);
            break;
        case MissingBucketVerifyStatus::ALREADY_CLEANING_OR_DELETED:
            already_cleaning_or_deleted_total_.fetch_add(
                1, std::memory_order_relaxed);
            break;
        case MissingBucketVerifyStatus::STILL_EXISTS_ON_DFS:
            still_exists_total_.fetch_add(1, std::memory_order_relaxed);
            break;
        case MissingBucketVerifyStatus::VERIFY_UNAVAILABLE:
            verify_unavailable_total_.fetch_add(1, std::memory_order_relaxed);
            break;
    }
}

void MissingBucketVerifier::PruneExpiredCooldownLocked(Clock::time_point now) {
    // All entries have the same TTL and are recorded under cooldown_mutex_.
    while (!expirations_.empty() && expirations_.front().first <= now) {
        const auto [expires, id] = expirations_.front();
        expirations_.pop_front();
        const auto it = cooldown_map_.find(id);
        if (it != cooldown_map_.end() && it->second.expires_at == expires) {
            cooldown_map_.erase(it);
        }
    }
}

bool MissingBucketVerifier::VerifyLocalMissing(uint32_t bucket_id,
                                               const Hooks& local,
                                               bool* unavailable) {
    if (unavailable) *unavailable = true;
    if (!valid_init_ || !local.lease_valid || !local.probe_bucket_file ||
        !local.on_bucket_retired) {
        return false;
    }
    auto status = MissingBucketVerifyStatus::VERIFY_UNAVAILABLE;
    const auto rc =
        VerifySingleBucket(bucket_id, "local", "reconcile", &status, &local);
    if (unavailable) {
        *unavailable = rc != ErrorCode::OK ||
                       status == MissingBucketVerifyStatus::VERIFY_UNAVAILABLE;
    }
    return rc == ErrorCode::OK &&
           status == MissingBucketVerifyStatus::MARKED_CLEANING;
}

ErrorCode MissingBucketVerifier::VerifySingleBucket(
    uint32_t bucket_id, const std::string& client_id, const std::string& reason,
    MissingBucketVerifyStatus* status_out, const Hooks* local) {
    const auto allowed = [&] {
        return LeaseValid() && (!local || local->lease_valid());
    };
    if (!IsValidBucketId(bucket_id)) {
        *status_out = MissingBucketVerifyStatus::VERIFY_UNAVAILABLE;
        return ErrorCode::OK;
    }

    for (;;) {
        if (!allowed()) {
            return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
        }
        if (CheckInMemoryShortCircuit(bucket_table_, bucket_id, status_out)) {
            return ErrorCode::OK;
        }

        std::unique_lock<std::mutex> lock(cooldown_mutex_);
        if (in_flight_buckets_.contains(bucket_id)) {
            in_flight_cv_.wait(lock, [&] {
                return !in_flight_buckets_.contains(bucket_id);
            });
            continue;
        }

        const auto now = NowMono();
        const auto it = cooldown_map_.find(bucket_id);
        if (it != cooldown_map_.end()) {
            if (now < it->second.expires_at) {
                cooldown_hits_total_.fetch_add(1, std::memory_order_relaxed);
                *status_out = it->second.status;
                return ErrorCode::OK;
            }
            cooldown_map_.erase(it);
        }

        in_flight_buckets_.insert(bucket_id);
        break;
    }

    bool released_in_flight = false;
    auto finish_in_flight = [&](bool record_cooldown,
                                MissingBucketVerifyStatus cached_status,
                                bool clear_cooldown) {
        if (released_in_flight) {
            return;
        }
        released_in_flight = true;
        {
            std::lock_guard<std::mutex> lock(cooldown_mutex_);
            in_flight_buckets_.erase(bucket_id);
            if (clear_cooldown) {
                cooldown_map_.erase(bucket_id);
            } else if (record_cooldown) {
                const auto now = NowMono();
                PruneExpiredCooldownLocked(now);
                cooldown_map_[bucket_id] = CooldownEntry{
                    .expires_at =
                        now + std::chrono::milliseconds(
                                  config_.Current()
                                      .server_missing_bucket_cooldown_ms),
                    .status = cached_status,
                };
            }
        }
        in_flight_cv_.notify_all();
    };

    struct InFlightCleanup {
        decltype(finish_in_flight)& fn;
        ~InFlightCleanup() {
            fn(/*record_cooldown=*/false,
               MissingBucketVerifyStatus::VERIFY_UNAVAILABLE,
               /*clear_cooldown=*/false);
        }
    } cleanup{finish_in_flight};

    if (!allowed()) {
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }
    if (CheckInMemoryShortCircuit(bucket_table_, bucket_id, status_out)) {
        finish_in_flight(/*record_cooldown=*/false, *status_out,
                         /*clear_cooldown=*/true);
        return ErrorCode::OK;
    }

    const auto& source = local ? *local : hooks_;
    const auto probe_once = [&] {
        disk_probes_total_.fetch_add(1, std::memory_order_relaxed);
        return source.probe_bucket_file({local_epoch_, bucket_id});
    };
    auto probe = probe_once();
    if (!allowed()) return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    if (probe == BucketFileProbeStatus::kMissing) {
        probe = probe_once();
        if (!allowed()) return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }

    switch (probe) {
        case BucketFileProbeStatus::kExists:
            LOG(WARNING) << "Missing-bucket report rejected: file still exists "
                            "on DFS, epoch="
                         << local_epoch_str_ << " bucket_id=" << bucket_id
                         << " client_id=" << client_id << " reason=" << reason;
            *status_out = MissingBucketVerifyStatus::STILL_EXISTS_ON_DFS;
            finish_in_flight(/*record_cooldown=*/true, *status_out,
                             /*clear_cooldown=*/false);
            return ErrorCode::OK;

        case BucketFileProbeStatus::kUnavailable:
            LOG(WARNING) << "Missing-bucket verification unavailable "
                            "(mount/root/non-ENOENT), epoch="
                         << local_epoch_str_ << " bucket_id=" << bucket_id
                         << " client_id=" << client_id << " reason=" << reason;
            *status_out = MissingBucketVerifyStatus::VERIFY_UNAVAILABLE;
            finish_in_flight(/*record_cooldown=*/true, *status_out,
                             /*clear_cooldown=*/false);
            return ErrorCode::OK;

        case BucketFileProbeStatus::kMissing: {
            RetireRequest retire_req;
            retire_req.can_retire = allowed;
            retire_req.allow_active = true;
            retire_req.check_submission_protection = false;
            retire_req.now_mono = NowMono();
            Clock::time_point retired_at{};
            const RetireResult rr =
                bucket_table_.TryRetire(bucket_id, retire_req, &retired_at);
            if (rr == RetireResult::kRetired) {
                LOG(WARNING) << "Missing bucket confirmed ENOENT and retired, "
                                "epoch="
                             << local_epoch_str_ << " bucket_id=" << bucket_id
                             << " client_id=" << client_id
                             << " reason=" << reason;
                *status_out = MissingBucketVerifyStatus::MARKED_CLEANING;
                finish_in_flight(/*record_cooldown=*/false, *status_out,
                                 /*clear_cooldown=*/true);
                if (source.on_bucket_retired) {
                    source.on_bucket_retired(bucket_id, retired_at);
                }
                return ErrorCode::OK;
            }
            if (rr == RetireResult::kAlreadyRetiring ||
                rr == RetireResult::kNotFound) {
                *status_out =
                    MissingBucketVerifyStatus::ALREADY_CLEANING_OR_DELETED;
                finish_in_flight(/*record_cooldown=*/false, *status_out,
                                 /*clear_cooldown=*/true);
                return ErrorCode::OK;
            }
            *status_out = MissingBucketVerifyStatus::VERIFY_UNAVAILABLE;
            finish_in_flight(/*record_cooldown=*/false, *status_out,
                             /*clear_cooldown=*/false);
            return ErrorCode::OK;
        }
    }

    *status_out = MissingBucketVerifyStatus::VERIFY_UNAVAILABLE;
    return ErrorCode::OK;
}

BatchInvalidateDfsBucketsResponse MissingBucketVerifier::HandleBatch(
    const RpcCallContext&, const BatchInvalidateDfsBucketsRequest& request) {
    if (!valid_init_) {
        return {ErrorCode::INVALID_PARAMS, {}};
    }
    if (!LeaseValid()) {
        return {ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS, {}};
    }
    if (request.reports.empty()) {
        return {ErrorCode::OK, {}};
    }

    for (const auto& report : request.reports) {
        if (report.server_epoch != local_epoch_) {
            for (size_t i = 0; i < request.reports.size(); ++i) {
                RecordOutcome(MissingBucketVerifyStatus::VERIFY_UNAVAILABLE);
            }
            return {ErrorCode::OK,
                    std::vector<MissingBucketVerifyStatus>(
                        request.reports.size(),
                        MissingBucketVerifyStatus::VERIFY_UNAVAILABLE)};
        }
    }

    BatchInvalidateDfsBucketsResponse response;
    response.status = ErrorCode::OK;
    response.results.reserve(request.reports.size());

    std::unordered_map<uint32_t, MissingBucketVerifyStatus> seen;
    seen.reserve(request.reports.size());
    for (const auto& report : request.reports) {
        const auto cached = seen.find(report.bucket_id);
        if (cached != seen.end()) {
            RecordOutcome(cached->second);
            response.results.push_back(cached->second);
            continue;
        }
        MissingBucketVerifyStatus status =
            MissingBucketVerifyStatus::VERIFY_UNAVAILABLE;
        const ErrorCode rc = VerifySingleBucket(
            report.bucket_id, request.client_id, request.reason, &status);
        if (rc != ErrorCode::OK) {
            return {rc, {}};
        }
        seen.emplace(report.bucket_id, status);
        RecordOutcome(status);
        response.results.push_back(status);
    }
    return response;
}

MissingBucketVerifierMetrics MissingBucketVerifier::MetricsSnapshot() const {
    return MissingBucketVerifierMetrics{
        .marked_cleaning_total =
            marked_cleaning_total_.load(std::memory_order_relaxed),
        .already_cleaning_or_deleted_total =
            already_cleaning_or_deleted_total_.load(std::memory_order_relaxed),
        .still_exists_total =
            still_exists_total_.load(std::memory_order_relaxed),
        .verify_unavailable_total =
            verify_unavailable_total_.load(std::memory_order_relaxed),
        .cooldown_hits_total =
            cooldown_hits_total_.load(std::memory_order_relaxed),
        .disk_probes_total = disk_probes_total_.load(std::memory_order_relaxed),
    };
}

}  // namespace mooncake::moonindex
