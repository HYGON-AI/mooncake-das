#include "moonindex/bucket_pool.h"

#include <algorithm>
#include <cerrno>
#include <limits>
#include <system_error>
#include <utility>

#include <glog/logging.h>

namespace mooncake::moonindex {

using Ms = std::chrono::milliseconds;

BucketPool::BucketPool(const ServerConfig& config, const ServerEpoch& epoch,
                       BucketFiles& files, Hooks hooks)
    : config_(config), epoch_(epoch), files_(files), hooks_(std::move(hooks)) {}

BucketPool::~BucketPool() { Stop(); }

ErrorCode BucketPool::Start() {
    Lock lock(mutex_);
    if (state_ != State::Idle) {
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }
    if (!config_.Validate() || !FormatServerEpoch(epoch_) ||
        config_.bucket_capacity > std::numeric_limits<int64_t>::max() ||
        config_.ReadyBucketTarget() + config_.write_lanes_per_server >
            INT32_MAX ||
        !hooks_.lease_valid || !hooks_.mount_healthy || !hooks_.on_fatal) {
        return ErrorCode::INVALID_PARAMS;
    }
    if (!CheckHealthLocked(lock) || state_ != State::Idle) {
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }
    state_ = State::Running;
    try {
        for (uint32_t i = 0; i < config_.bucket_create_concurrency; ++i) {
            workers_.emplace_back(&BucketPool::Worker, this);
        }
    } catch (const std::system_error&) {
        state_ = State::Stopping;
        lock.unlock();
        Stop();
        return ErrorCode::INTERNAL_ERROR;
    }
    return ErrorCode::OK;
}

void BucketPool::FailLocked(Lock& lock, FatalError reason) {
    if (state_ == State::Failed) {
        return;
    }
    state_ = State::Failed;
    cv_.notify_all();
    lock.unlock();
    if (hooks_.on_fatal) hooks_.on_fatal(reason);
    lock.lock();
}

void BucketPool::NotifyLeaseLost() {
    Lock lock(mutex_);
    // Start can be sampling the mount while the pool is still idle.
    if (state_ != State::Stopped) {
        FailLocked(lock, FatalError::LeaseLost);
    }
}

bool BucketPool::LeaseValidForAllocation() {
    if (state_.load(std::memory_order_acquire) != State::Running) return false;
    if (!hooks_.lease_valid()) {
        NotifyLeaseLost();
        return false;
    }
    return state_.load(std::memory_order_acquire) == State::Running;
}

BucketPool::ReconcileSnapshot BucketPool::SnapshotForReconcile() const {
    std::lock_guard lock(mutex_);
    return {next_id_.load(), protected_ids_};
}

bool BucketPool::CanRemoveOrphan(uint32_t id) const {
    std::lock_guard lock(mutex_);
    return state_ == State::Running && IsValidBucketId(id) && id < next_id_ &&
           !protected_ids_.contains(id);
}

void BucketPool::FinishHandoff(uint32_t id) {
    std::lock_guard lock(mutex_);
    protected_ids_.erase(id);
}

bool BucketPool::CheckLeaseLocked(Lock& lock) {
    if (state_ == State::Failed || state_ == State::Stopped) {
        return false;
    }
    if (!hooks_.lease_valid()) {
        FailLocked(lock, FatalError::LeaseLost);
        return false;
    }
    return true;
}

bool BucketPool::CheckHealthLocked(Lock& lock) {
    if (!CheckLeaseLocked(lock)) return false;
    // Sample outside the pool lock. Recheck the lease even on a bad
    // mount: unlike a mount outage, losing the lease is irreversible.
    lock.unlock();
    const bool mounted = MountHealthy();
    lock.lock();
    return CheckLeaseLocked(lock) && mounted;
}

BucketPool::Clock::time_point BucketPool::NextCheck() const {
    return Clock::now() +
           std::chrono::milliseconds(config_.lease_watchdog_interval_ms);
}

ErrorCode BucketPool::WaitLocked(Lock& lock, uint64_t count,
                                 Clock::time_point deadline) {
    const auto failures = failure_sequence_;
    while (state_ == State::Running) {
        if (!CheckHealthLocked(lock) || state_ != State::Running) break;
        const auto now = Clock::now();
        if (now >= deadline) {
            return ErrorCode::NO_AVAILABLE_HANDLE;
        }
        if (ready_.size() >= count) {
            return ErrorCode::OK;
        }
        if (in_flight_ == 0) {
            // A Lane cannot wait through backoff. Startup may wait for the
            // full reserve across retries, up to its own deadline.
            if (!IsValidBucketId(next_id_) ||
                (count == 1 &&
                 (now < retry_after_ || failures != failure_sequence_))) {
                return ErrorCode::NO_AVAILABLE_HANDLE;
            }
        }
        // All workers may be blocked in DFS. Neither a lost lease nor
        // a mount outage necessarily signals the pool.
        cv_.wait_until(lock, std::min(deadline, NextCheck()));
    }
    return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
}

ErrorCode BucketPool::WaitUntilReady(Clock::time_point deadline) {
    Lock lock(mutex_);
    return WaitLocked(lock, config_.ReadyBucketTarget(), deadline);
}

ErrorCode BucketPool::Acquire(Clock::time_point rpc_deadline, BucketKey& out) {
    const auto budget =
        std::chrono::milliseconds(config_.Current().bucket_rollover_wait_ms);
    const auto deadline = std::min(rpc_deadline, Clock::now() + budget);
    Lock lock(mutex_);
    const auto status = WaitLocked(lock, 1, deadline);
    if (status == ErrorCode::OK) {
        out = ready_.front().key;
        ready_.pop_front();
        ready_count_.store(ready_.size(), std::memory_order_relaxed);
        cv_.notify_all();
    }
    return status;
}

void BucketPool::Worker() {
    Lock lock(mutex_);
    while (state_ == State::Running) {
        const bool healthy = CheckHealthLocked(lock);
        if (state_ != State::Running) return;
        if (!healthy || !IsValidBucketId(next_id_) ||
            ready_.size() + in_flight_ >= config_.ReadyBucketTarget() ||
            (retry_delay_ != Ms::zero() && in_flight_ != 0)) {
            cv_.wait_until(lock, NextCheck());
            continue;
        }
        if (Clock::now() < retry_after_) {
            cv_.wait_until(lock, std::min(retry_after_, NextCheck()));
            continue;
        }

        // Reserve a slot before dropping the lock. Failed IDs stay consumed.
        const BucketKey key{epoch_, next_id_++};
        protected_ids_.insert(key.bucket_id);
        ++in_flight_;
        const auto sequence = failure_sequence_;
        lock.unlock();
        // A brief outage can end before CreateGuarded returns. Remember
        // it for this attempt so we neither unlink nor back off on recovery.
        bool unsafe = false;
        const auto can_create = [this, &unsafe] {
            Lock guard(mutex_);
            if (unsafe || state_ != State::Running) return false;
            unsafe = !CheckHealthLocked(guard);
            return !unsafe && state_ == State::Running;
        };
        auto result =
            files_.CreateGuarded(key, config_.bucket_capacity, can_create);
        lock.lock();

        if (result.error == EEXIST) {
            --in_flight_;
            protected_ids_.erase(key.bucket_id);
            FailLocked(lock, FatalError::NameCollision);
            return;
        }
        // Keep the reservation until the unlocked health check finishes.
        const bool safe = !unsafe && CheckHealthLocked(lock);
        --in_flight_;
        if (!safe) {
            protected_ids_.erase(key.bucket_id);
            // The file may belong to a different mount. Leave it for
            // reconciliation, even if the mount recovers later.
            cv_.notify_all();
            continue;
        }
        if (state_ == State::Running && !result.error && result.owned) {
            ready_.push_back(*result.owned);
            ready_count_.store(ready_.size(), std::memory_order_relaxed);
            // An older concurrent success cannot cancel a newer backoff.
            if (sequence == failure_sequence_) {
                retry_after_ = {};
                retry_delay_ = Ms::zero();
            }
            cv_.notify_all();
            continue;
        }
        if (state_ == State::Running) {
            ++failure_sequence_;
            const auto tuning = config_.Current();
            const auto min = Ms(tuning.bucket_create_retry_min_ms);
            const auto max = Ms(tuning.bucket_create_retry_max_ms);
            const auto delay = std::clamp(retry_delay_, min, max);
            retry_after_ = Clock::now() + delay;
            retry_delay_ = std::min(2 * delay, max);
        }
        // Stop can cancel a refill between two filesystem operations.
        // Still clean any owned file, but do not report an I/O failure.
        const bool cancelled =
            result.error == ECANCELED && state_ == State::Stopping;
        cv_.notify_all();
        lock.unlock();
        if (result.error && !cancelled) {
            LOG(WARNING) << "Bucket creation failed, id=" << key.bucket_id
                         << ", errno=" << result.error;
        }
        if (result.owned) {
            Cleanup(*result.owned);
        }
        lock.lock();
        protected_ids_.erase(key.bucket_id);
    }
}

void BucketPool::Cleanup(const BucketFile& file) {
    // Recheck after the filesystem lookup, just before unlink. A disabled
    // epoch leaves its files for reconciliation, never for a new pool.
    const auto can_remove = [this] {
        Lock lock(mutex_);
        return CheckHealthLocked(lock);
    };
    if (!can_remove()) return;
    const int error = files_.Remove(file, can_remove);
    if (error && error != ENOENT) {
        LOG(WARNING) << "Bucket cleanup failed, id=" << file.key.bucket_id
                     << ", errno=" << error;
    }
}

void BucketPool::Stop() {
    {
        Lock lock(mutex_);
        if (state_ == State::Stopped) return;
        if (state_ == State::Running) CheckLeaseLocked(lock);
        if (state_ != State::Failed) {
            state_ = State::Stopping;
        }
        cv_.notify_all();
    }
    for (auto& worker : workers_) {
        worker.join();
    }
    workers_.clear();
    // No worker or caller can take another bucket after the state change.
    while (!ready_.empty()) {
        Cleanup(ready_.front());
        ready_.pop_front();
        ready_count_.store(ready_.size(), std::memory_order_relaxed);
    }
    Lock lock(mutex_);
    protected_ids_.clear();
    if (state_ == State::Stopping) state_ = State::Stopped;
}

}  // namespace mooncake::moonindex
