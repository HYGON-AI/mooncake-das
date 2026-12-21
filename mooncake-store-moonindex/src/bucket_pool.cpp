#include "moonindex/bucket_pool.h"

#include <algorithm>
#include <cerrno>
#include <limits>
#include <system_error>
#include <utility>

#include <glog/logging.h>

namespace mooncake::moonindex {

using namespace std::chrono_literals;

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
    if (!CheckLeaseLocked(lock)) {
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }
    state_ = State::Running;
    try {
        for (uint32_t i = 0; i < config_.bucket_create_concurrency; ++i) {
            workers_.emplace_back(&BucketPool::Worker, this);
        }
    } catch (const std::system_error&) {
        state_ = State::Stopped;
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
    hooks_.on_fatal(reason);
    lock.lock();
}

bool BucketPool::CheckLeaseLocked(Lock& lock) {
    if (state_ == State::Failed) {
        return false;
    }
    if (!hooks_.lease_valid()) {
        FailLocked(lock, FatalError::LeaseLost);
        return false;
    }
    return true;
}

ErrorCode BucketPool::WaitLocked(Lock& lock, uint64_t count,
                                 Clock::time_point deadline) {
    const auto failures = failure_sequence_;
    while (state_ == State::Running && CheckLeaseLocked(lock)) {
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
        cv_.wait_until(lock, deadline);
    }
    return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
}

ErrorCode BucketPool::WaitUntilReady(Clock::time_point deadline) {
    Lock lock(mutex_);
    return WaitLocked(lock, config_.ReadyBucketTarget(), deadline);
}

ErrorCode BucketPool::Acquire(Clock::time_point rpc_deadline, BucketKey& out) {
    const auto budget =
        std::chrono::milliseconds(config_.bucket_rollover_wait_ms);
    const auto deadline = std::min(rpc_deadline, Clock::now() + budget);
    Lock lock(mutex_);
    const auto status = WaitLocked(lock, 1, deadline);
    if (status == ErrorCode::OK) {
        out = ready_.front().key;
        ready_.pop_front();
        cv_.notify_all();
    }
    return status;
}

void BucketPool::Worker() {
    Lock lock(mutex_);
    while (state_ == State::Running) {
        if (!IsValidBucketId(next_id_) ||
            ready_.size() + in_flight_ >= config_.ReadyBucketTarget()) {
            cv_.wait(lock);
            continue;
        }
        if (Clock::now() < retry_after_) {
            const auto deadline = retry_after_;
            cv_.wait_until(lock, deadline);
            continue;
        }
        if (!CheckLeaseLocked(lock)) {
            return;
        }

        // Reserve a slot before dropping the lock. Failed IDs stay consumed.
        const BucketKey key{epoch_, next_id_++};
        ++in_flight_;
        if (retry_delay_ > 1s) {
            // Permit only one probe when the backoff expires.
            retry_after_ = Clock::now() + retry_delay_;
        }
        lock.unlock();
        auto result = files_.Create(key, config_.bucket_capacity);
        lock.lock();
        --in_flight_;

        if (result.error == EEXIST) {
            FailLocked(lock, FatalError::NameCollision);
            return;
        }
        if (!CheckLeaseLocked(lock)) {
            return;
        }
        if (state_ == State::Running && !result.error && result.owned) {
            ready_.push_back(*result.owned);
            retry_after_ = {};
            retry_delay_ = 1s;
            cv_.notify_all();
            continue;
        }
        if (state_ == State::Running) {
            ++failure_sequence_;
            retry_after_ = Clock::now() + retry_delay_;
            retry_delay_ = std::min(2 * retry_delay_, 30s);
        }
        cv_.notify_all();
        lock.unlock();
        if (result.error) {
            LOG(WARNING) << "Bucket creation failed, id=" << key.bucket_id
                         << ", errno=" << result.error;
        }
        if (result.owned) {
            Cleanup(*result.owned);
        }
        lock.lock();
    }
}

void BucketPool::Cleanup(const BucketFile& file) {
    // Recheck after the filesystem lookup, just before unlink. A disabled
    // epoch leaves its files for reconciliation, never for a new pool.
    const auto can_remove = [this] {
        Lock lock(mutex_);
        return CheckLeaseLocked(lock);
    };
    if (!can_remove() || !hooks_.mount_healthy()) {
        return;
    }
    const int error = files_.Remove(file, can_remove);
    if (error && error != ENOENT) {
        LOG(WARNING) << "Bucket cleanup failed, id=" << file.key.bucket_id
                     << ", errno=" << error;
    }
}

void BucketPool::Stop() {
    {
        Lock lock(mutex_);
        if (state_ != State::Failed) {
            state_ = State::Stopped;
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
    }
}

}  // namespace mooncake::moonindex
