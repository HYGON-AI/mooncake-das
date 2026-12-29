#include "moonindex/server_lifecycle.h"

#include <algorithm>
#include <thread>
#include <utility>

#include <glog/logging.h>

#include "moonindex/allocation_lane.h"
#include "moonindex/bucket_pool.h"
#include "moonindex/rpc_server.h"

namespace mooncake::moonindex {
namespace {

constexpr auto kUnavailable = ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
constexpr auto kTimeout = ErrorCode::DFS_NETWORK_TIMEOUT;

}  // namespace

ServerLifecycle::ServerLifecycle(RpcServer& rpc, BucketPool& pool,
                                 std::vector<AllocationLane*> lanes,
                                 Hooks hooks)
    : rpc_(rpc),
      pool_(pool),
      lanes_(std::move(lanes)),
      hooks_(std::move(hooks)) {}

bool ServerLifecycle::ValidComponents() const {
    const auto& config = pool_.Config();
    const auto& rpc = rpc_.Config();
    if (!hooks_.register_state || !config.Validate() ||
        rpc_.local_epoch() != pool_.Epoch() ||
        rpc.bucket_capacity != config.bucket_capacity ||
        rpc.alignment != config.alignment ||
        rpc.write_lanes_per_server != config.write_lanes_per_server ||
        lanes_.size() != config.write_lanes_per_server) {
        return false;
    }
    for (auto it = lanes_.begin(); it != lanes_.end(); ++it) {
        const auto* lane = *it;
        if (!lane || !lane->UsesPool(pool_) || lane->ActiveBucketId() ||
            std::find(lanes_.begin(), it, lane) != it) {
            return false;
        }
    }
    return true;
}

ErrorCode ServerLifecycle::Register(Stage stage, Clock::time_point deadline) {
    if (Clock::now() >= deadline) return kTimeout;
    const bool shutdown = stage == Stage::Draining ||
                          stage == Stage::Unregister || stage == Stage::Revoke;
    if (shutdown && !LeaseValid()) return kUnavailable;
    Result result = Result::Unknown;
    try {
        result = hooks_.register_state(stage, deadline);
        if (result == Result::Unknown && hooks_.verify_registration &&
            Clock::now() < deadline && (!shutdown || LeaseValid())) {
            result = hooks_.verify_registration(stage, deadline);
        }
    } catch (...) {
        if (stage == Stage::Ready) pool_.NotifyLeaseLost();
        return ErrorCode::INTERNAL_ERROR;
    }
    if (stage == Stage::Ready && result != Result::Confirmed) {
        // Even a definite rejection can mean the epoch key was replaced.
        pool_.NotifyLeaseLost();
    }
    if (Clock::now() >= deadline) return kTimeout;
    return result == Result::Confirmed ? ErrorCode::OK : kUnavailable;
}

ErrorCode ServerLifecycle::PrepareBuckets(Clock::time_point deadline) {
    auto status = pool_.Start();
    if (status != ErrorCode::OK) return status;
    status = pool_.WaitUntilReady(deadline);
    if (status != ErrorCode::OK) return status;
    for (auto* lane : lanes_) {
        status = lane->ActivateInitialBucket(deadline);
        if (status != ErrorCode::OK) return status;
    }
    // The initial reserve has been consumed by the newly active lanes.
    return pool_.WaitUntilReady(deadline);
}

ErrorCode ServerLifecycle::Start(Clock::time_point deadline) {
    const auto rc = Prepare(deadline);
    return rc == ErrorCode::OK ? Publish(deadline) : rc;
}

ErrorCode ServerLifecycle::Prepare(Clock::time_point deadline) {
    if (attempted_ || rpc_.GetServingState() != ServingState::STOPPED) {
        return kUnavailable;
    }
    if (!ValidComponents()) return ErrorCode::INVALID_PARAMS;
    if (Clock::now() >= deadline) return kTimeout;
    attempted_ = true;
    ErrorCode status;
    try {
        status = rpc_.Start(false);
        if (status != ErrorCode::OK) return status;
        status = Register(Stage::ClaimEpoch, deadline);
    } catch (...) {
        status = ErrorCode::INTERNAL_ERROR;
    }
    prepared_ = status == ErrorCode::OK;
    if (!prepared_) Abort();
    return status;
}

ErrorCode ServerLifecycle::Publish(Clock::time_point deadline) {
    if (!prepared_) return kUnavailable;
    prepared_ = false;
    ErrorCode status;
    try {
        status = PrepareBuckets(deadline);
        if (status == ErrorCode::OK) status = Register(Stage::Ready, deadline);
        if (status == ErrorCode::OK) {
            // No foreground consumer yet. Recheck the lease, mount and
            // deadline after the potentially slow registration round trip.
            status = pool_.WaitUntilReady(deadline);
        }
    } catch (...) {
        status = ErrorCode::INTERNAL_ERROR;
    }
    if (status != ErrorCode::OK) {
        Abort();
        return status;
    }
    rpc_.SetServingState(ServingState::READY);
    serving_ = true;
    return ErrorCode::OK;
}

bool ServerLifecycle::LeaseValid() const {
    return hooks_.lease_valid && hooks_.lease_valid() && !pool_.Failed();
}

ErrorCode ServerLifecycle::Drain(Clock::time_point deadline,
                                 std::chrono::milliseconds terminal_grace) {
    if (!hooks_.verify_registration || !hooks_.lease_valid ||
        terminal_grace < std::chrono::milliseconds::zero()) {
        return ErrorCode::INVALID_PARAMS;
    }
    if (!pool_.LeaseValidForAllocation()) return kUnavailable;
    auto status = Register(Stage::Draining, deadline);
    if (status != ErrorCode::OK) return status;
    if (!LeaseValid() || !rpc_.BeginDraining()) return kUnavailable;

    // A client may still be writing DFS while every queue is empty.
    // Give it an explicit window measured from the last Start reply.
    using Ms = std::chrono::milliseconds;
    const auto now = Clock::now();
    const auto budget = std::chrono::duration_cast<Ms>(deadline - now);
    const auto until = now + std::min(budget, terminal_grace);
    const Ms poll(pool_.Config().lease_watchdog_interval_ms);
    const auto draining = [this] {
        const auto state = rpc_.GetServingState();
        return LeaseValid() && state == ServingState::DRAINING;
    };
    while (Clock::now() < until) {
        if (!draining()) return kUnavailable;
        std::this_thread::sleep_until(std::min(until, Clock::now() + poll));
    }
    if (Clock::now() >= deadline || budget < terminal_grace) return kTimeout;
    if (!draining()) return kUnavailable;
    rpc_.FinishDraining();
    if (Clock::now() >= deadline) return kTimeout;
    if (!LeaseValid() ||
        hooks_.verify_registration(Stage::Draining, deadline) !=
            Result::Confirmed ||
        !LeaseValid()) {
        return kUnavailable;
    }
    if (Clock::now() >= deadline) return kTimeout;
    for (auto* lane : lanes_) lane->SealActiveBucket();
    pool_.Stop();
    status = Register(Stage::Unregister, deadline);
    if (status != ErrorCode::OK) return status;
    return Register(Stage::Revoke, deadline);
}

ErrorCode ServerLifecycle::Stop(Clock::time_point deadline,
                                std::chrono::milliseconds terminal_grace) {
    if (prepared_) {
        prepared_ = false;
        Abort();
    }
    if (!serving_) return stop_result_;
    serving_ = false;
    try {
        stop_result_ = Drain(deadline, terminal_grace);
    } catch (...) {
        stop_result_ = ErrorCode::INTERNAL_ERROR;
    }
    if (stop_result_ == ErrorCode::OK) {
        rpc_.Stop();
    } else {
        rpc_.SetServingState(ServingState::STOPPED);
        pool_.NotifyLeaseLost();
        Abort();
    }
    return stop_result_;
}

void ServerLifecycle::Abort() {
    rpc_.Stop();
    for (auto* lane : lanes_) lane->SealActiveBucket();
    pool_.Stop();
    if (hooks_.abort_registration) {
        try {
            hooks_.abort_registration();
        } catch (...) {
            LOG(ERROR) << "Failed to cancel registration";
        }
    }
}

}  // namespace mooncake::moonindex
