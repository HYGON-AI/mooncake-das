#include "moonindex/rpc_dispatcher.h"

#include <algorithm>
#include <exception>
#include <limits>
#include <stdexcept>
#include <system_error>
#include <type_traits>
#include <utility>

#include <glog/logging.h>

#include "moonindex/gc_policy.h"
#include "moonindex/gc_selection.h"
#include "moonindex/read_groups.h"

namespace mooncake::moonindex {
namespace {

uint64_t ElapsedUs(RpcDispatcher::Clock::time_point start,
                   RpcDispatcher::Clock::time_point end) {
    if (end <= start) {
        return 0;
    }
    return static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::microseconds>(end - start)
            .count());
}

RpcDispatcher::Clock::time_point ComputeDeadline(
    RpcDispatcher::Clock::time_point now, uint32_t timeout_ms) {
    if (timeout_ms == 0) {
        return RpcDispatcher::Clock::time_point::max();
    }
    return now + std::chrono::milliseconds(timeout_ms);
}

bool ValidateReadKeys(const auto& keys) {
    if (keys.empty()) return false;
    for (const auto& key : keys) {
        if (key.empty() || key.size() > kMaxObjectKeyLength) {
            return false;
        }
    }
    return true;
}

struct ReadKeyScan {
    bool valid = false;
    bool fits = true;
    size_t total = 0;
};

struct PackedPrefixScan {
    bool fits = true;
    size_t total = 0;
};

ReadKeyScan ValidateAndSumReadKeys(const auto& keys, size_t max_key_bytes) {
    ReadKeyScan scan;
    if (keys.empty()) return scan;
    for (const auto& key : keys) {
        const size_t len = key.size();
        if (len == 0 || len > kMaxObjectKeyLength) {
            return {};
        }
        if (scan.fits) {
            scan.fits =
                packed::CheckedAddKeyBytes(scan.total, len, max_key_bytes,
                                           &scan.total);
        }
    }
    scan.valid = true;
    return scan;
}

// Clear the first invalid key and its entire suffix before allocation so
// AllocationLane keeps its prefix-truncation semantics without copying invalid
// tail entries.
PackedPrefixScan PrepareStartKeys(packed::Start& request,
                                  size_t max_key_bytes) {
    PackedPrefixScan scan;
    const size_t n = request.items.size();
    for (size_t i = 0; i < n; ++i) {
        const size_t len = request.items[i].key.size();
        if (len == 0 || len > kMaxObjectKeyLength) {
            for (size_t j = i; j < n; ++j) {
                request.items[j].key = {};
            }
            break;
        }
        if (scan.fits) {
            scan.fits =
                packed::CheckedAddKeyBytes(scan.total, len, max_key_bytes,
                                           &scan.total);
        }
    }
    return scan;
}

// Clear invalid-length keys before packing so oversized keys are never copied,
// while CompleteBatch still reports INVALID_PARAMS at their original indices.
template <class Item>
PackedPrefixScan PrepareTerminalKeys(packed::TerminalWire<Item>& request,
                                     size_t max_key_bytes) {
    PackedPrefixScan scan;
    for (auto& item : request.items) {
        const size_t len = item.key.size();
        if (len == 0 || len > kMaxObjectKeyLength) {
            item.key = {};
            continue;
        }
        if (scan.fits) {
            scan.fits =
                packed::CheckedAddKeyBytes(scan.total, len, max_key_bytes,
                                           &scan.total);
        }
    }
    return scan;
}

BatchPutStartRequest ToLegacyStart(packed::Start input) {
    BatchPutStartRequest out;
    out.client_id = std::move(input.client_id);
    out.rpc_timeout_ms = input.rpc_timeout_ms;
    out.items.reserve(input.items.size());
    for (const auto& item : input.items) {
        out.items.push_back(
            BatchPutStartItem{ObjectKey(item.key), item.object_size});
    }
    return out;
}

template <class Item>
BatchPutEndRequest ToLegacyTerminal(packed::TerminalWire<Item> input) {
    BatchPutEndRequest out;
    out.client_id = std::move(input.client_id);
    out.items.reserve(input.items.size());
    for (const auto& item : input.items) {
        if constexpr (std::is_same_v<Item, packed::EndItem>) {
            out.items.push_back(BatchPutEndItem{
                ObjectKey(item.key), input.server_epoch, item.bucket_id,
                item.offset, PutAction::END, item.object_checksum});
        } else {
            static_assert(std::is_same_v<Item, packed::RevokeItem>);
            out.items.push_back(BatchPutEndItem{
                ObjectKey(item.key), input.server_epoch, item.bucket_id,
                item.offset, PutAction::REVOKE, std::nullopt});
        }
    }
    return out;
}

template <class LegacyRequest>
LegacyRequest ToLegacyRead(packed::Read input) {
    LegacyRequest out;
    out.client_id = std::move(input.client_id);
    out.rpc_timeout_ms = input.rpc_timeout_ms;
    out.keys.reserve(input.keys.size());
    for (const auto& key : input.keys) {
        out.keys.emplace_back(key);
    }
    return out;
}

RpcMethod TerminalMethod(std::optional<PutAction> wire_action) {
    if (wire_action == PutAction::END) {
        return RpcMethod::kBatchPutEndV2;
    }
    if (wire_action == PutAction::REVOKE) {
        return RpcMethod::kBatchPutRevokeV2;
    }
    return RpcMethod::kBatchPutEnd;
}

template <typename Response>
Response MakeErrorResponse(ErrorCode code) {
    Response resp{};
    resp.status = code;
    return resp;
}

template <typename Response, typename BuildFn>
bool TryPackRequest(RpcMetrics& metrics, RpcMethod method,
                    RpcDispatcher::Clock::time_point received_at,
                    const RpcDispatcher::ReplyCallback<Response>& reply,
                    BuildFn&& build,
                    std::optional<std::invoke_result_t<BuildFn>>& out) {
    try {
        out.emplace(build());
        return true;
    } catch (const std::length_error&) {
        metrics.RecordRejectedInvalidParams(method);
        reply(MakeErrorResponse<Response>(ErrorCode::INVALID_PARAMS));
        return false;
    } catch (const std::bad_alloc& e) {
        LOG(ERROR) << "Failed to allocate packed RPC buffer for "
                   << RpcMethodName(method) << ": " << e.what();
    } catch (const std::exception& e) {
        LOG(ERROR) << "Exception packing RPC request for "
                   << RpcMethodName(method) << ": " << e.what();
    } catch (...) {
        LOG(ERROR) << "Unknown exception packing RPC request for "
                   << RpcMethodName(method);
    }
    metrics.RecordAccepted(method);
    const uint64_t exec_us =
        ElapsedUs(received_at, RpcDispatcher::Clock::now());
    metrics.RecordCompleted(method, 0, exec_us, exec_us, /*success=*/false);
    reply(MakeErrorResponse<Response>(ErrorCode::INTERNAL_ERROR));
    return false;
}

// Keep item validation on the existing terminal worker. Invalid positions
// must not reach the index or shift the replies of their valid neighbours.
BatchPutEndResponse CompleteBatch(const auto& handler,
                                  const RpcCallContext& ctx,
                                  const ServerConfig& config, auto& request) {
    auto valid = [&](const auto& item) {
        return !item.key.empty() && item.key.size() <= kMaxObjectKeyLength &&
               IsValidBucketId(item.bucket_id) &&
               item.offset < config.bucket_capacity &&
               item.offset % config.alignment == 0;
    };
    auto& items = request.items;
    const auto count = items.size();
    std::vector<size_t> positions;
    if (!std::all_of(items.begin(), items.end(), valid)) {
        positions.reserve(count);
        for (size_t i = 0; i < count; ++i) {
            if (!valid(items[i])) continue;
            if (i != positions.size()) {
                items[positions.size()] = std::move(items[i]);
            }
            positions.push_back(i);
        }
        items.resize(positions.size());
    }
    BatchPutEndResponse result{ErrorCode::OK, {}};
    if (!items.empty()) {
        result = handler(ctx, request);
        if (result.status == ErrorCode::OK &&
            result.key_status.size() != items.size()) {
            result = {ErrorCode::INTERNAL_ERROR, {}};
        }
    }
    if (items.size() == count) return result;
    std::vector<ErrorCode> codes(count, ErrorCode::INVALID_PARAMS);
    for (size_t i = 0; i < positions.size(); ++i) {
        codes[positions[i]] = result.status == ErrorCode::OK
                                  ? result.key_status[i]
                                  : result.status;
    }
    return {ErrorCode::OK, std::move(codes)};
}

struct InFlightGuard {
    std::atomic<uint64_t>& total;
    std::atomic<uint64_t>& worker;
    ~InFlightGuard() {
        worker.store(0, std::memory_order_relaxed);
        total.fetch_sub(1, std::memory_order_relaxed);
    }
};

}  // namespace

BoundedWorkerPool::BoundedWorkerPool(uint32_t thread_count,
                                     uint32_t queue_capacity)
    : thread_count_(thread_count),
      queue_capacity_(queue_capacity),
      worker_in_flight_(
          thread_count > 0
              ? std::make_unique<std::atomic<uint64_t>[]>(thread_count)
              : nullptr) {}

BoundedWorkerPool::~BoundedWorkerPool() { Stop(); }

bool BoundedWorkerPool::Start() {
    std::unique_lock<std::mutex> lock(mutex_);
    if (started_ || thread_count_ == 0 || queue_capacity_ == 0) {
        return false;
    }
    stopping_ = false;
    started_ = true;
    try {
        workers_.reserve(thread_count_);
        for (uint32_t i = 0; i < thread_count_; ++i) {
            workers_.emplace_back(&BoundedWorkerPool::WorkerLoop, this, i);
        }
    } catch (const std::system_error& e) {
        LOG(ERROR) << "Failed to spawn MoonIndex worker thread: " << e.what();
        lock.unlock();
        Stop();
        return false;
    }
    return true;
}

bool BoundedWorkerPool::TryEnqueue(Task&& task) {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (!started_ || stopping_ || queue_.size() >= queue_capacity_) {
            return false;
        }
        queue_.push_back(std::move(task));
        queue_depth_.store(queue_.size(), std::memory_order_relaxed);
    }
    cv_.notify_one();
    return true;
}

void BoundedWorkerPool::Stop(bool cancel_pending) {
    Close(cancel_pending);
    Join();
}

void BoundedWorkerPool::Close(bool cancel_pending) {
    std::deque<Task> cancelled;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        stopping_ = true;
        if (cancel_pending) {
            cancelled.swap(queue_);
            queue_depth_.store(0, std::memory_order_relaxed);
        }
    }
    cv_.notify_all();
    for (auto& task : cancelled) {
        if (task.cancel) {
            task.cancel();
        }
    }
}

void BoundedWorkerPool::Join() {
    std::vector<std::thread> to_join;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        to_join.swap(workers_);
    }
    for (auto& worker : to_join) {
        if (worker.joinable()) {
            worker.join();
        }
    }
    std::lock_guard<std::mutex> lock(mutex_);
    started_ = false;
}

std::vector<uint64_t> BoundedWorkerPool::WorkerInFlightSnapshot() const {
    std::vector<uint64_t> out(thread_count_, 0);
    for (uint32_t i = 0; i < thread_count_; ++i) {
        out[i] = worker_in_flight_[i].load(std::memory_order_relaxed);
    }
    return out;
}

void BoundedWorkerPool::WorkerLoop(uint32_t worker_index) {
    for (;;) {
        Task task;
        {
            std::unique_lock<std::mutex> lock(mutex_);
            cv_.wait(lock, [this] { return stopping_ || !queue_.empty(); });
            if (stopping_ && queue_.empty()) {
                return;
            }
            task = std::move(queue_.front());
            queue_.pop_front();
            queue_depth_.store(queue_.size(), std::memory_order_relaxed);
            worker_in_flight_[worker_index].store(1, std::memory_order_relaxed);
            in_flight_.fetch_add(1, std::memory_order_relaxed);
        }
        InFlightGuard guard{in_flight_, worker_in_flight_[worker_index]};
        if (task.run) {
            task.run(worker_index);
        }
    }
}

RpcDispatcher::RpcDispatcher(const ServerConfig& config,
                             const ServerEpoch& local_epoch,
                             RpcServiceHandlers handlers, RpcRuntimeHooks hooks)
    : config_(config),
      local_epoch_(local_epoch),
      handlers_(std::move(handlers)),
      hooks_(std::move(hooks)) {}

RpcDispatcher::~RpcDispatcher() { Stop(); }

ErrorCode RpcDispatcher::Start() {
    std::lock_guard<std::mutex> lock(lifecycle_mutex_);
    if (started_) {
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }
    if (!config_.Validate() || !FormatServerEpoch(local_epoch_)) {
        return ErrorCode::INVALID_PARAMS;
    }

    auto read_pool = std::make_unique<ReadGroups>(config_);
    auto write_start_pool = std::make_unique<BoundedWorkerPool>(
        config_.write_lanes_per_server, config_.write_lane_queue_size);
    auto write_end_pool = std::make_unique<BoundedWorkerPool>(
        config_.write_end_pool_threads, config_.write_end_queue_size);
    auto invalidate_pool = std::make_unique<BoundedWorkerPool>(
        1, config_.invalidate_queue_size);
    auto control_pool = std::make_unique<BoundedWorkerPool>(
        1, config_.control_queue_size);

    auto rollback = [&]() {
        control_pool->Stop();
        invalidate_pool->Stop();
        write_end_pool->Stop();
        write_start_pool->Stop();
        read_pool->Stop();
    };

    if (!read_pool->Start() || !write_start_pool->Start() ||
        !write_end_pool->Start() || !invalidate_pool->Start() ||
        !control_pool->Start()) {
        rollback();
        return ErrorCode::INTERNAL_ERROR;
    }

    std::lock_guard<std::mutex> publish(queues_mutex_);
    read_pool_ = std::move(read_pool);
    write_start_pool_ = std::move(write_start_pool);
    write_end_pool_ = std::move(write_end_pool);
    invalidate_pool_ = std::move(invalidate_pool);
    control_pool_ = std::move(control_pool);
    started_ = true;
    return ErrorCode::OK;
}

bool RpcDispatcher::BeginDraining() {
    std::lock_guard<std::mutex> lock(lifecycle_mutex_);
    auto expected = ServingState::READY;
    if (!started_ || !LeaseValid() ||
        !serving_state_.compare_exchange_strong(expected,
                                                ServingState::DRAINING)) {
        return false;
    }
    // Wait for the last accepted Start to finish issuing locations before
    // starting the client DFS grace period. End/Revoke remain available.
    write_start_pool_->Stop(/*cancel_pending=*/false);
    return AdmitState(/*allow_draining=*/true);
}

void RpcDispatcher::FinishDraining() {
    std::lock_guard<std::mutex> lock(lifecycle_mutex_);
    if (!started_ || GetServingState() != ServingState::DRAINING) return;
    // Close each queue under its own enqueue lock. Already accepted V2
    // tasks still see DRAINING and check the lease before publication.
    write_end_pool_->Stop(/*cancel_pending=*/false);
    read_pool_->Stop(/*cancel_pending=*/false);
    invalidate_pool_->Stop(/*cancel_pending=*/false);
    control_pool_->Stop(/*cancel_pending=*/false);
    SetServingState(ServingState::STOPPED);
}

void RpcDispatcher::Stop() {
    std::lock_guard<std::mutex> lock(lifecycle_mutex_);
    serving_state_.store(ServingState::STOPPED, std::memory_order_release);
    if (!started_) {
        return;
    }
    if (control_pool_) control_pool_->Stop();
    if (invalidate_pool_) invalidate_pool_->Stop();
    if (write_end_pool_) write_end_pool_->Stop();
    if (write_start_pool_) write_start_pool_->Stop();
    if (read_pool_) read_pool_->Stop();
    started_ = false;
}

void RpcDispatcher::SetServingState(ServingState state) {
    serving_state_.store(state, std::memory_order_release);
}

ServingState RpcDispatcher::GetServingState() const {
    return serving_state_.load(std::memory_order_acquire);
}

bool RpcDispatcher::LeaseValid() const {
    return !hooks_.lease_valid || hooks_.lease_valid();
}

bool RpcDispatcher::HardMemoryRejected() const {
    return hooks_.hard_memory_rejected && hooks_.hard_memory_rejected();
}

bool RpcDispatcher::AdmitState(bool allow_draining) const {
    if (!allow_draining && hooks_.stop_requested && hooks_.stop_requested()) {
        return false;
    }
    if (!LeaseValid()) {
        return false;
    }
    const auto state = GetServingState();
    return state == ServingState::READY ||
           (allow_draining && state == ServingState::DRAINING);
}

void RpcDispatcher::DispatchPing(PingRequest /*request*/,
                                 ReplyCallback<PingResponse> reply) {
    const auto received_at = Clock::now();
    if (!AdmitState(/*allow_draining=*/false)) {
        metrics_.RecordRejectedUnavailable(RpcMethod::kPing);
        reply(MakeErrorResponse<PingResponse>(
            ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS));
        return;
    }
    metrics_.RecordAccepted(RpcMethod::kPing);
    PingResponse response{ErrorCode::OK, local_epoch_};
    const uint64_t exec_us = ElapsedUs(received_at, Clock::now());
    metrics_.RecordCompleted(RpcMethod::kPing, 0, exec_us, exec_us);
    reply(std::move(response));
}

template <class Request>
void RpcDispatcher::DispatchBatchPutStart(
    Request request, ReplyCallback<BatchPutStartResponse> reply) {
    const auto received_at = Clock::now();
    if (!AdmitState(/*allow_draining=*/false)) {
        metrics_.RecordRejectedUnavailable(RpcMethod::kBatchPutStart);
        reply(MakeErrorResponse<BatchPutStartResponse>(
            ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS));
        return;
    }
    if (HardMemoryRejected()) {
        // Return NO_AVAILABLE_HANDLE so clients do not exclude the server and
        // harm reads or in-flight BatchPutEnd calls.
        metrics_.RecordRejectedMemHardLimit(RpcMethod::kBatchPutStart);
        reply(MakeErrorResponse<BatchPutStartResponse>(
            ErrorCode::NO_AVAILABLE_HANDLE));
        return;
    }
    if (request.items.empty()) {
        metrics_.RecordRejectedInvalidParams(RpcMethod::kBatchPutStart);
        reply(MakeErrorResponse<BatchPutStartResponse>(
            ErrorCode::INVALID_PARAMS));
        return;
    }
    EnqueueBatchPutStart(std::move(request), std::move(reply), received_at);
}

void RpcDispatcher::DispatchPackedBatchPutStart(
    packed::Start request, size_t max_key_bytes,
    ReplyCallback<BatchPutStartResponse> reply) {
    const auto received_at = Clock::now();
    if (!AdmitState(/*allow_draining=*/false)) {
        metrics_.RecordRejectedUnavailable(RpcMethod::kBatchPutStart);
        reply(MakeErrorResponse<BatchPutStartResponse>(
            ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS));
        return;
    }
    if (HardMemoryRejected()) {
        metrics_.RecordRejectedMemHardLimit(RpcMethod::kBatchPutStart);
        reply(MakeErrorResponse<BatchPutStartResponse>(
            ErrorCode::NO_AVAILABLE_HANDLE));
        return;
    }
    if (request.items.empty()) {
        metrics_.RecordRejectedInvalidParams(RpcMethod::kBatchPutStart);
        reply(MakeErrorResponse<BatchPutStartResponse>(
            ErrorCode::INVALID_PARAMS));
        return;
    }
    const auto scan = PrepareStartKeys(request, max_key_bytes);
    if (!scan.fits) {
        std::optional<BatchPutStartRequest> legacy;
        if (!TryPackRequest(
                metrics_, RpcMethod::kBatchPutStart, received_at, reply,
                [&] { return ToLegacyStart(std::move(request)); }, legacy)) {
            return;
        }
        EnqueueBatchPutStart(std::move(*legacy), std::move(reply), received_at);
        return;
    }
    std::optional<packed::Owned<packed::Start>> owned;
    if (!TryPackRequest(
            metrics_, RpcMethod::kBatchPutStart, received_at, reply,
            [&] {
                return packed::Owned<packed::Start>(
                    std::move(request), packed::PrevalidatedBytes{scan.total});
            },
            owned)) {
        return;
    }
    EnqueueBatchPutStart(std::move(*owned), std::move(reply), received_at);
}

template <class Request>
void RpcDispatcher::EnqueueBatchPutStart(
    Request request, ReplyCallback<BatchPutStartResponse> reply,
    Clock::time_point received_at) {
    struct State {
        RpcCallContext call_ctx;
        Clock::time_point enqueued_at{};
        Request request;
        ReplyCallback<BatchPutStartResponse> reply;
    };
    auto state = std::make_shared<State>(
        State{RpcCallContext{
                  received_at,
                  ComputeDeadline(received_at, request.rpc_timeout_ms), 0},
              {},
              std::move(request),
              std::move(reply)});

    BoundedWorkerPool::Task task{
        .run =
            [this, state](uint32_t lane_index) {
                state->call_ctx.lane_index = lane_index;
                const auto dequeued_at = Clock::now();
                const uint64_t queue_wait_us =
                    ElapsedUs(state->enqueued_at, dequeued_at);
                if (!LeaseValid() ||
                    GetServingState() == ServingState::STOPPED) {
                    metrics_.RecordRejectedUnavailable(
                        RpcMethod::kBatchPutStart);
                    state->reply(MakeErrorResponse<BatchPutStartResponse>(
                        ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS));
                    return;
                }
                if (state->call_ctx.IsExpired(dequeued_at)) {
                    metrics_.RecordExpiredInQueue(RpcMethod::kBatchPutStart,
                                                  queue_wait_us);
                    state->reply(MakeErrorResponse<BatchPutStartResponse>(
                        ErrorCode::DFS_NETWORK_TIMEOUT));
                    return;
                }
                BatchPutStartResponse response;
                try {
                    const auto& handler = [&]() -> const auto& {
                        if constexpr (std::is_same_v<Request,
                                                     BatchPutStartRequest>) {
                            return handlers_.batch_put_start;
                        } else {
                            return handlers_.packed_batch_put_start;
                        }
                    }();
                    if (handler) {
                        response = handler(state->call_ctx, state->request);
                    } else {
                        response.status =
                            ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
                    }
                } catch (const std::exception& e) {
                    LOG(ERROR) << "BatchPutStart handler threw: " << e.what();
                    response = MakeErrorResponse<BatchPutStartResponse>(
                        ErrorCode::INTERNAL_ERROR);
                } catch (...) {
                    LOG(ERROR) << "BatchPutStart handler threw unknown error";
                    response = MakeErrorResponse<BatchPutStartResponse>(
                        ErrorCode::INTERNAL_ERROR);
                }
                // Re-verify local lease safety deadline before handing out
                // any newly allocated bucket offsets.
                if (!LeaseValid()) {
                    metrics_.RecordRejectedUnavailable(
                        RpcMethod::kBatchPutStart);
                    state->reply(MakeErrorResponse<BatchPutStartResponse>(
                        ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS));
                    return;
                }
                const auto finished_at = Clock::now();
                metrics_.RecordCompleted(
                    RpcMethod::kBatchPutStart, queue_wait_us,
                    ElapsedUs(dequeued_at, finished_at),
                    ElapsedUs(state->call_ctx.received_at, finished_at),
                    response.status == ErrorCode::OK);
                state->reply(std::move(response));
            },
        .cancel =
            [this, state]() {
                metrics_.RecordRejectedUnavailable(RpcMethod::kBatchPutStart);
                state->reply(MakeErrorResponse<BatchPutStartResponse>(
                    ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS));
            },
    };

    state->enqueued_at = Clock::now();
    if (!write_start_pool_ || !write_start_pool_->TryEnqueue(std::move(task))) {
        if (GetServingState() == ServingState::STOPPED) {
            metrics_.RecordRejectedUnavailable(RpcMethod::kBatchPutStart);
        } else {
            metrics_.RecordRejectedQueueFull(RpcMethod::kBatchPutStart);
        }
        state->reply(MakeErrorResponse<BatchPutStartResponse>(
            ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS));
        return;
    }
    metrics_.RecordAccepted(RpcMethod::kBatchPutStart);
}

template <class Request>
void RpcDispatcher::DispatchBatchPutEnd(
    Request request, ReplyCallback<BatchPutEndResponse> reply,
    std::optional<PutAction> wire_action) {
    const auto received_at = Clock::now();
    const auto method = TerminalMethod(wire_action);
    if (!AdmitState(/*allow_draining=*/true)) {
        metrics_.RecordRejectedUnavailable(method);
        reply(MakeErrorResponse<BatchPutEndResponse>(
            ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS));
        return;
    }
    for (const auto& item : request.items) {
        if (item.server_epoch == ServerEpoch{} || request.client_id.empty()) {
            metrics_.RecordRejectedInvalidParams(method);
            reply({ErrorCode::INVALID_PARAMS, {}});
            return;
        }
        if (item.server_epoch != local_epoch_) {
            metrics_.RecordRejectedEpochMismatch(method);
            reply({ErrorCode::INVALID_WRITE, {}});
            return;
        }
    }
    if (request.items.empty()) {
        metrics_.RecordAccepted(method);
        const uint64_t exec_us = ElapsedUs(received_at, Clock::now());
        metrics_.RecordCompleted(method, 0, exec_us, exec_us);
        reply(BatchPutEndResponse{ErrorCode::OK, {}});
        return;
    }
    EnqueueBatchPutEnd(std::move(request), std::move(reply), method,
                       received_at);
}

template <class Item>
void RpcDispatcher::DispatchPackedBatchPutEnd(
    packed::TerminalWire<Item> request, size_t max_key_bytes,
    ReplyCallback<BatchPutEndResponse> reply,
    std::optional<PutAction> wire_action) {
    const auto received_at = Clock::now();
    const auto method = TerminalMethod(wire_action);
    if (!AdmitState(/*allow_draining=*/true)) {
        metrics_.RecordRejectedUnavailable(method);
        reply(MakeErrorResponse<BatchPutEndResponse>(
            ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS));
        return;
    }
    if (request.items.empty()) {
        metrics_.RecordAccepted(method);
        const uint64_t exec_us = ElapsedUs(received_at, Clock::now());
        metrics_.RecordCompleted(method, 0, exec_us, exec_us);
        reply(BatchPutEndResponse{ErrorCode::OK, {}});
        return;
    }
    if (request.server_epoch == ServerEpoch{} || request.client_id.empty()) {
        metrics_.RecordRejectedInvalidParams(method);
        reply({ErrorCode::INVALID_PARAMS, {}});
        return;
    }
    if (request.server_epoch != local_epoch_) {
        metrics_.RecordRejectedEpochMismatch(method);
        reply({ErrorCode::INVALID_WRITE, {}});
        return;
    }
    const auto scan = PrepareTerminalKeys(request, max_key_bytes);
    if (!scan.fits) {
        std::optional<BatchPutEndRequest> legacy;
        if (!TryPackRequest(
                metrics_, method, received_at, reply,
                [&] { return ToLegacyTerminal(std::move(request)); }, legacy)) {
            return;
        }
        EnqueueBatchPutEnd(std::move(*legacy), std::move(reply), method,
                           received_at);
        return;
    }
    std::optional<packed::Owned<packed::Terminal>> owned;
    if (!TryPackRequest(
            metrics_, method, received_at, reply,
            [&] {
                return packed::Owned<packed::Terminal>(
                    packed::Convert(std::move(request)),
                    packed::PrevalidatedBytes{scan.total});
            },
            owned)) {
        return;
    }
    EnqueueBatchPutEnd(std::move(*owned), std::move(reply), method,
                       received_at);
}

template <class Request>
void RpcDispatcher::EnqueueBatchPutEnd(
    Request request, ReplyCallback<BatchPutEndResponse> reply, RpcMethod method,
    Clock::time_point received_at) {
    struct State {
        RpcCallContext call_ctx;
        Clock::time_point enqueued_at{};
        Request request;
        ReplyCallback<BatchPutEndResponse> reply;
    };
    auto state = std::make_shared<State>(
        State{RpcCallContext{received_at, Clock::time_point::max(), 0},
              {},
              std::move(request),
              std::move(reply)});

    BoundedWorkerPool::Task task{
        .run =
            [this, state, method](uint32_t) {
                const auto dequeued_at = Clock::now();
                const uint64_t queue_wait_us =
                    ElapsedUs(state->enqueued_at, dequeued_at);
                if (!AdmitState(/*allow_draining=*/true)) {
                    metrics_.RecordRejectedUnavailable(method);
                    state->reply(MakeErrorResponse<BatchPutEndResponse>(
                        ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS));
                    return;
                }
                BatchPutEndResponse response;
                try {
                    const auto& handler = [&]() -> const auto& {
                        if constexpr (std::is_same_v<Request,
                                                     BatchPutEndRequest>) {
                            return handlers_.batch_put_end;
                        } else {
                            return handlers_.packed_batch_put_end;
                        }
                    }();
                    if (handler) {
                        response = CompleteBatch(handler, state->call_ctx,
                                                 config_, state->request);
                    } else {
                        response.status =
                            ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
                    }
                } catch (const std::exception& e) {
                    LOG(ERROR) << "BatchPutEnd handler threw: " << e.what();
                    response = MakeErrorResponse<BatchPutEndResponse>(
                        ErrorCode::INTERNAL_ERROR);
                } catch (...) {
                    LOG(ERROR) << "BatchPutEnd handler threw unknown error";
                    response = MakeErrorResponse<BatchPutEndResponse>(
                        ErrorCode::INTERNAL_ERROR);
                }
                const auto finished_at = Clock::now();
                metrics_.RecordCompleted(
                    method, queue_wait_us, ElapsedUs(dequeued_at, finished_at),
                    ElapsedUs(state->call_ctx.received_at, finished_at),
                    response.status == ErrorCode::OK);
                state->reply(std::move(response));
            },
        .cancel =
            [this, state, method]() {
                metrics_.RecordRejectedUnavailable(method);
                state->reply(MakeErrorResponse<BatchPutEndResponse>(
                    ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS));
            },
    };

    state->enqueued_at = Clock::now();
    if (!write_end_pool_ || !write_end_pool_->TryEnqueue(std::move(task))) {
        if (GetServingState() == ServingState::STOPPED) {
            metrics_.RecordRejectedUnavailable(method);
        } else {
            metrics_.RecordRejectedQueueFull(method);
        }
        state->reply(MakeErrorResponse<BatchPutEndResponse>(
            ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS));
        return;
    }
    metrics_.RecordAccepted(method);
}

template <class Request>
void RpcDispatcher::DispatchBatchGetReplicaList(
    Request request, ReplyCallback<BatchGetReplicaListResponse> reply) {
    const auto received_at = Clock::now();
    if (!AdmitState(/*allow_draining=*/false)) {
        metrics_.RecordRejectedUnavailable(RpcMethod::kBatchGetReplicaList);
        reply(MakeErrorResponse<BatchGetReplicaListResponse>(
            ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS));
        return;
    }
    if (!ValidateReadKeys(request.keys)) {
        metrics_.RecordRejectedInvalidParams(RpcMethod::kBatchGetReplicaList);
        reply(MakeErrorResponse<BatchGetReplicaListResponse>(
            ErrorCode::INVALID_PARAMS));
        return;
    }
    EnqueueBatchGetReplicaList(std::move(request), std::move(reply),
                               received_at);
}

void RpcDispatcher::DispatchPackedBatchGetReplicaList(
    packed::Read request, size_t max_key_bytes,
    ReplyCallback<BatchGetReplicaListResponse> reply) {
    const auto received_at = Clock::now();
    if (!AdmitState(/*allow_draining=*/false)) {
        metrics_.RecordRejectedUnavailable(RpcMethod::kBatchGetReplicaList);
        reply(MakeErrorResponse<BatchGetReplicaListResponse>(
            ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS));
        return;
    }
    const auto scan = ValidateAndSumReadKeys(request.keys, max_key_bytes);
    if (!scan.valid) {
        metrics_.RecordRejectedInvalidParams(RpcMethod::kBatchGetReplicaList);
        reply(MakeErrorResponse<BatchGetReplicaListResponse>(
            ErrorCode::INVALID_PARAMS));
        return;
    }
    if (!scan.fits) {
        std::optional<BatchGetReplicaListRequest> legacy;
        if (!TryPackRequest(
                metrics_, RpcMethod::kBatchGetReplicaList, received_at, reply,
                [&] {
                    return ToLegacyRead<BatchGetReplicaListRequest>(
                        std::move(request));
                },
                legacy)) {
            return;
        }
        EnqueueBatchGetReplicaList(std::move(*legacy), std::move(reply),
                                   received_at);
        return;
    }
    std::optional<packed::Owned<packed::Read>> owned;
    if (!TryPackRequest(
            metrics_, RpcMethod::kBatchGetReplicaList, received_at, reply,
            [&] {
                return packed::Owned<packed::Read>(
                    std::move(request), packed::PrevalidatedBytes{scan.total});
            },
            owned)) {
        return;
    }
    EnqueueBatchGetReplicaList(std::move(*owned), std::move(reply),
                               received_at);
}

template <class Request>
void RpcDispatcher::EnqueueBatchGetReplicaList(
    Request request, ReplyCallback<BatchGetReplicaListResponse> reply,
    Clock::time_point received_at) {
    struct State {
        RpcCallContext call_ctx;
        Clock::time_point enqueued_at{};
        Request request;
        ReplyCallback<BatchGetReplicaListResponse> reply;
    };
    auto state = std::make_shared<State>(
        State{RpcCallContext{
                  received_at,
                  ComputeDeadline(received_at, request.rpc_timeout_ms), 0},
              {},
              std::move(request),
              std::move(reply)});

    BoundedWorkerPool::Task task{
        .run =
            [this, state](uint32_t) {
                const auto dequeued_at = Clock::now();
                const uint64_t queue_wait_us =
                    ElapsedUs(state->enqueued_at, dequeued_at);
                if (!LeaseValid() ||
                    GetServingState() == ServingState::STOPPED) {
                    metrics_.RecordRejectedUnavailable(
                        RpcMethod::kBatchGetReplicaList);
                    state->reply(MakeErrorResponse<BatchGetReplicaListResponse>(
                        ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS));
                    return;
                }
                if (state->call_ctx.IsExpired(dequeued_at)) {
                    metrics_.RecordExpiredInQueue(
                        RpcMethod::kBatchGetReplicaList, queue_wait_us);
                    state->reply(MakeErrorResponse<BatchGetReplicaListResponse>(
                        ErrorCode::DFS_NETWORK_TIMEOUT));
                    return;
                }
                BatchGetReplicaListResponse response;
                try {
                    const auto& handler = [&]() -> const auto& {
                        if constexpr (std::is_same_v<
                                          Request,
                                          BatchGetReplicaListRequest>) {
                            return handlers_.batch_get_replica_list;
                        } else {
                            return handlers_.packed_batch_get_replica_list;
                        }
                    }();
                    if (handler) {
                        response = handler(state->call_ctx, state->request);
                    } else {
                        response.status =
                            ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
                    }
                } catch (const std::exception& e) {
                    LOG(ERROR)
                        << "BatchGetReplicaList handler threw: " << e.what();
                    response = MakeErrorResponse<BatchGetReplicaListResponse>(
                        ErrorCode::INTERNAL_ERROR);
                } catch (...) {
                    LOG(ERROR)
                        << "BatchGetReplicaList handler threw unknown error";
                    response = MakeErrorResponse<BatchGetReplicaListResponse>(
                        ErrorCode::INTERNAL_ERROR);
                }
                if (!LeaseValid()) {
                    metrics_.RecordRejectedUnavailable(
                        RpcMethod::kBatchGetReplicaList);
                    state->reply(MakeErrorResponse<BatchGetReplicaListResponse>(
                        ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS));
                    return;
                }
                const auto finished_at = Clock::now();
                metrics_.RecordCompleted(
                    RpcMethod::kBatchGetReplicaList, queue_wait_us,
                    ElapsedUs(dequeued_at, finished_at),
                    ElapsedUs(state->call_ctx.received_at, finished_at),
                    response.status == ErrorCode::OK);
                state->reply(std::move(response));
            },
        .cancel =
            [this, state]() {
                metrics_.RecordRejectedUnavailable(
                    RpcMethod::kBatchGetReplicaList);
                state->reply(MakeErrorResponse<BatchGetReplicaListResponse>(
                    ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS));
            },
    };

    state->enqueued_at = Clock::now();
    if (!read_pool_ || !read_pool_->TryEnqueue(std::move(task))) {
        if (GetServingState() == ServingState::STOPPED) {
            metrics_.RecordRejectedUnavailable(RpcMethod::kBatchGetReplicaList);
        } else {
            metrics_.RecordRejectedQueueFull(RpcMethod::kBatchGetReplicaList);
        }
        state->reply(MakeErrorResponse<BatchGetReplicaListResponse>(
            ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS));
        return;
    }
    metrics_.RecordAccepted(RpcMethod::kBatchGetReplicaList);
}

template <class Request>
void RpcDispatcher::DispatchBatchExistKey(
    Request request, ReplyCallback<BatchExistKeyResponse> reply) {
    const auto received_at = Clock::now();
    if (!AdmitState(/*allow_draining=*/false)) {
        metrics_.RecordRejectedUnavailable(RpcMethod::kBatchExistKey);
        reply(MakeErrorResponse<BatchExistKeyResponse>(
            ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS));
        return;
    }
    if (!ValidateReadKeys(request.keys)) {
        metrics_.RecordRejectedInvalidParams(RpcMethod::kBatchExistKey);
        reply(MakeErrorResponse<BatchExistKeyResponse>(
            ErrorCode::INVALID_PARAMS));
        return;
    }
    EnqueueBatchExistKey(std::move(request), std::move(reply), received_at);
}

void RpcDispatcher::DispatchPackedBatchExistKey(
    packed::Read request, size_t max_key_bytes,
    ReplyCallback<BatchExistKeyResponse> reply) {
    const auto received_at = Clock::now();
    if (!AdmitState(/*allow_draining=*/false)) {
        metrics_.RecordRejectedUnavailable(RpcMethod::kBatchExistKey);
        reply(MakeErrorResponse<BatchExistKeyResponse>(
            ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS));
        return;
    }
    const auto scan = ValidateAndSumReadKeys(request.keys, max_key_bytes);
    if (!scan.valid) {
        metrics_.RecordRejectedInvalidParams(RpcMethod::kBatchExistKey);
        reply(MakeErrorResponse<BatchExistKeyResponse>(
            ErrorCode::INVALID_PARAMS));
        return;
    }
    if (!scan.fits) {
        std::optional<BatchExistKeyRequest> legacy;
        if (!TryPackRequest(
                metrics_, RpcMethod::kBatchExistKey, received_at, reply,
                [&] {
                    return ToLegacyRead<BatchExistKeyRequest>(
                        std::move(request));
                },
                legacy)) {
            return;
        }
        EnqueueBatchExistKey(std::move(*legacy), std::move(reply), received_at);
        return;
    }
    std::optional<packed::Owned<packed::Read>> owned;
    if (!TryPackRequest(
            metrics_, RpcMethod::kBatchExistKey, received_at, reply,
            [&] {
                return packed::Owned<packed::Read>(
                    std::move(request), packed::PrevalidatedBytes{scan.total});
            },
            owned)) {
        return;
    }
    EnqueueBatchExistKey(std::move(*owned), std::move(reply), received_at);
}

template <class Request>
void RpcDispatcher::EnqueueBatchExistKey(
    Request request, ReplyCallback<BatchExistKeyResponse> reply,
    Clock::time_point received_at) {
    struct State {
        RpcCallContext call_ctx;
        Clock::time_point enqueued_at{};
        Request request;
        ReplyCallback<BatchExistKeyResponse> reply;
    };
    auto state = std::make_shared<State>(
        State{RpcCallContext{
                  received_at,
                  ComputeDeadline(received_at, request.rpc_timeout_ms), 0},
              {},
              std::move(request),
              std::move(reply)});

    BoundedWorkerPool::Task task{
        .run =
            [this, state](uint32_t) {
                const auto dequeued_at = Clock::now();
                const uint64_t queue_wait_us =
                    ElapsedUs(state->enqueued_at, dequeued_at);
                if (!LeaseValid() ||
                    GetServingState() == ServingState::STOPPED) {
                    metrics_.RecordRejectedUnavailable(
                        RpcMethod::kBatchExistKey);
                    state->reply(MakeErrorResponse<BatchExistKeyResponse>(
                        ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS));
                    return;
                }
                if (state->call_ctx.IsExpired(dequeued_at)) {
                    metrics_.RecordExpiredInQueue(RpcMethod::kBatchExistKey,
                                                  queue_wait_us);
                    state->reply(MakeErrorResponse<BatchExistKeyResponse>(
                        ErrorCode::DFS_NETWORK_TIMEOUT));
                    return;
                }
                BatchExistKeyResponse response;
                try {
                    const auto& handler = [&]() -> const auto& {
                        if constexpr (std::is_same_v<Request,
                                                     BatchExistKeyRequest>) {
                            return handlers_.batch_exist_key;
                        } else {
                            return handlers_.packed_batch_exist_key;
                        }
                    }();
                    if (handler) {
                        response = handler(state->call_ctx, state->request);
                    } else {
                        response.status =
                            ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
                    }
                } catch (const std::exception& e) {
                    LOG(ERROR) << "BatchExistKey handler threw: " << e.what();
                    response = MakeErrorResponse<BatchExistKeyResponse>(
                        ErrorCode::INTERNAL_ERROR);
                } catch (...) {
                    LOG(ERROR) << "BatchExistKey handler threw unknown error";
                    response = MakeErrorResponse<BatchExistKeyResponse>(
                        ErrorCode::INTERNAL_ERROR);
                }
                if (!LeaseValid()) {
                    metrics_.RecordRejectedUnavailable(
                        RpcMethod::kBatchExistKey);
                    state->reply(MakeErrorResponse<BatchExistKeyResponse>(
                        ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS));
                    return;
                }
                const auto finished_at = Clock::now();
                metrics_.RecordCompleted(
                    RpcMethod::kBatchExistKey, queue_wait_us,
                    ElapsedUs(dequeued_at, finished_at),
                    ElapsedUs(state->call_ctx.received_at, finished_at),
                    response.status == ErrorCode::OK);
                state->reply(std::move(response));
            },
        .cancel =
            [this, state]() {
                metrics_.RecordRejectedUnavailable(RpcMethod::kBatchExistKey);
                state->reply(MakeErrorResponse<BatchExistKeyResponse>(
                    ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS));
            },
    };

    state->enqueued_at = Clock::now();
    if (!read_pool_ || !read_pool_->TryEnqueue(std::move(task))) {
        if (GetServingState() == ServingState::STOPPED) {
            metrics_.RecordRejectedUnavailable(RpcMethod::kBatchExistKey);
        } else {
            metrics_.RecordRejectedQueueFull(RpcMethod::kBatchExistKey);
        }
        state->reply(MakeErrorResponse<BatchExistKeyResponse>(
            ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS));
        return;
    }
    metrics_.RecordAccepted(RpcMethod::kBatchExistKey);
}

void RpcDispatcher::DispatchBatchInvalidateDfsBuckets(
    BatchInvalidateDfsBucketsRequest request,
    ReplyCallback<BatchInvalidateDfsBucketsResponse> reply) {
    const auto received_at = Clock::now();
    if (!AdmitState(/*allow_draining=*/false)) {
        metrics_.RecordRejectedUnavailable(
            RpcMethod::kBatchInvalidateDfsBuckets);
        reply(MakeErrorResponse<BatchInvalidateDfsBucketsResponse>(
            ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS));
        return;
    }
    if (request.reports.empty()) {
        metrics_.RecordAccepted(RpcMethod::kBatchInvalidateDfsBuckets);
        const uint64_t exec_us = ElapsedUs(received_at, Clock::now());
        metrics_.RecordCompleted(RpcMethod::kBatchInvalidateDfsBuckets, 0,
                                 exec_us, exec_us);
        reply(BatchInvalidateDfsBucketsResponse{ErrorCode::OK, {}});
        return;
    }
    for (const auto& report : request.reports) {
        if (report.server_epoch != local_epoch_) {
            metrics_.RecordRejectedEpochMismatch(
                RpcMethod::kBatchInvalidateDfsBuckets);
            reply(BatchInvalidateDfsBucketsResponse{
                ErrorCode::OK,
                std::vector<MissingBucketVerifyStatus>(
                    request.reports.size(),
                    MissingBucketVerifyStatus::VERIFY_UNAVAILABLE)});
            return;
        }
    }

    struct State {
        RpcCallContext call_ctx;
        BatchInvalidateDfsBucketsRequest request;
        ReplyCallback<BatchInvalidateDfsBucketsResponse> reply;
    };
    auto state = std::make_shared<State>(
        State{RpcCallContext{received_at, Clock::time_point::max(), 0},
              std::move(request), std::move(reply)});

    BoundedWorkerPool::Task task{
        .run =
            [this, state](uint32_t) {
                const auto dequeued_at = Clock::now();
                const uint64_t queue_wait_us =
                    ElapsedUs(state->call_ctx.received_at, dequeued_at);
                if (!LeaseValid() ||
                    GetServingState() == ServingState::STOPPED) {
                    metrics_.RecordRejectedUnavailable(
                        RpcMethod::kBatchInvalidateDfsBuckets);
                    state->reply(
                        MakeErrorResponse<BatchInvalidateDfsBucketsResponse>(
                            ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS));
                    return;
                }
                BatchInvalidateDfsBucketsResponse response;
                try {
                    if (handlers_.batch_invalidate_dfs_buckets) {
                        response = handlers_.batch_invalidate_dfs_buckets(
                            state->call_ctx, state->request);
                    } else {
                        response.status =
                            ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
                    }
                } catch (const std::exception& e) {
                    LOG(ERROR) << "BatchInvalidateDfsBuckets handler threw: "
                               << e.what();
                    response =
                        MakeErrorResponse<BatchInvalidateDfsBucketsResponse>(
                            ErrorCode::INTERNAL_ERROR);
                } catch (...) {
                    LOG(ERROR) << "BatchInvalidateDfsBuckets handler threw "
                                  "unknown error";
                    response =
                        MakeErrorResponse<BatchInvalidateDfsBucketsResponse>(
                            ErrorCode::INTERNAL_ERROR);
                }
                const auto finished_at = Clock::now();
                metrics_.RecordCompleted(
                    RpcMethod::kBatchInvalidateDfsBuckets, queue_wait_us,
                    ElapsedUs(dequeued_at, finished_at),
                    ElapsedUs(state->call_ctx.received_at, finished_at),
                    response.status == ErrorCode::OK);
                state->reply(std::move(response));
            },
        .cancel =
            [this, state]() {
                metrics_.RecordRejectedUnavailable(
                    RpcMethod::kBatchInvalidateDfsBuckets);
                state->reply(
                    MakeErrorResponse<BatchInvalidateDfsBucketsResponse>(
                        ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS));
            },
    };

    if (!invalidate_pool_ || !invalidate_pool_->TryEnqueue(std::move(task))) {
        if (GetServingState() == ServingState::STOPPED) {
            metrics_.RecordRejectedUnavailable(
                RpcMethod::kBatchInvalidateDfsBuckets);
        } else {
            metrics_.RecordRejectedQueueFull(
                RpcMethod::kBatchInvalidateDfsBuckets);
        }
        state->reply(MakeErrorResponse<BatchInvalidateDfsBucketsResponse>(
            ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS));
        return;
    }
    metrics_.RecordAccepted(RpcMethod::kBatchInvalidateDfsBuckets);
}

void RpcDispatcher::DispatchReportBucketSummary(
    ReportBucketSummaryRequest request,
    ReplyCallback<ReportBucketSummaryResponse> reply) {
    const auto received_at = Clock::now();
    if (!AdmitState(/*allow_draining=*/false)) {
        metrics_.RecordRejectedUnavailable(RpcMethod::kReportBucketSummary);
        reply(MakeErrorResponse<ReportBucketSummaryResponse>(
            ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS));
        return;
    }
    if (request.target_epoch != local_epoch_) {
        metrics_.RecordRejectedEpochMismatch(RpcMethod::kReportBucketSummary);
        reply(MakeErrorResponse<ReportBucketSummaryResponse>(
            ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS));
        return;
    }
    if (request.server_id.empty() || !FormatServerEpoch(request.server_epoch)) {
        metrics_.RecordRejectedInvalidParams(RpcMethod::kReportBucketSummary);
        reply(MakeErrorResponse<ReportBucketSummaryResponse>(
            ErrorCode::INVALID_PARAMS));
        return;
    }

    struct State {
        RpcCallContext call_ctx;
        ReportBucketSummaryRequest request;
        ReplyCallback<ReportBucketSummaryResponse> reply;
    };
    auto state = std::make_shared<State>(
        State{RpcCallContext{received_at, Clock::time_point::max(), 0},
              std::move(request), std::move(reply)});

    BoundedWorkerPool::Task task{
        .run =
            [this, state](uint32_t) {
                const auto dequeued_at = Clock::now();
                const uint64_t queue_wait_us =
                    ElapsedUs(state->call_ctx.received_at, dequeued_at);
                if (!LeaseValid() ||
                    GetServingState() == ServingState::STOPPED) {
                    metrics_.RecordRejectedUnavailable(
                        RpcMethod::kReportBucketSummary);
                    state->reply(MakeErrorResponse<ReportBucketSummaryResponse>(
                        ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS));
                    return;
                }
                ReportBucketSummaryResponse response;
                try {
                    // Scan samples on the control worker. The leader cache
                    // checks the claimed term and current online membership.
                    const HeatReportContext context{state->request.leader_term,
                                                    local_epoch_,
                                                    config_.group_size};
                    const auto status =
                        ValidateHeatSummary(state->request, context);
                    if (status != ErrorCode::OK) {
                        metrics_.RecordRejectedInvalidParams(
                            RpcMethod::kReportBucketSummary);
                        response.status = status;
                    } else if (handlers_.report_bucket_summary) {
                        response = handlers_.report_bucket_summary(
                            state->call_ctx, state->request);
                    } else {
                        response.status =
                            ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
                    }
                } catch (const std::exception& e) {
                    LOG(ERROR)
                        << "ReportBucketSummary handler threw: " << e.what();
                    response = MakeErrorResponse<ReportBucketSummaryResponse>(
                        ErrorCode::INTERNAL_ERROR);
                } catch (...) {
                    LOG(ERROR)
                        << "ReportBucketSummary handler threw unknown error";
                    response = MakeErrorResponse<ReportBucketSummaryResponse>(
                        ErrorCode::INTERNAL_ERROR);
                }
                const auto finished_at = Clock::now();
                metrics_.RecordCompleted(
                    RpcMethod::kReportBucketSummary, queue_wait_us,
                    ElapsedUs(dequeued_at, finished_at),
                    ElapsedUs(state->call_ctx.received_at, finished_at),
                    response.status == ErrorCode::OK);
                state->reply(std::move(response));
            },
        .cancel =
            [this, state]() {
                metrics_.RecordRejectedUnavailable(
                    RpcMethod::kReportBucketSummary);
                state->reply(MakeErrorResponse<ReportBucketSummaryResponse>(
                    ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS));
            },
    };

    if (!control_pool_ || !control_pool_->TryEnqueue(std::move(task))) {
        if (GetServingState() == ServingState::STOPPED) {
            metrics_.RecordRejectedUnavailable(RpcMethod::kReportBucketSummary);
        } else {
            metrics_.RecordRejectedQueueFull(RpcMethod::kReportBucketSummary);
        }
        state->reply(MakeErrorResponse<ReportBucketSummaryResponse>(
            ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS));
        return;
    }
    metrics_.RecordAccepted(RpcMethod::kReportBucketSummary);
}

void RpcDispatcher::DispatchApplyEvictionPolicy(
    ApplyEvictionPolicyRequest request,
    ReplyCallback<ApplyEvictionPolicyResponse> reply) {
    using Response = ApplyEvictionPolicyResponse;
    constexpr auto method = RpcMethod::kApplyEvictionPolicy;
    constexpr auto unavailable = ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    const auto received_at = Clock::now();
    if (!AdmitState(/*allow_draining=*/true)) {
        metrics_.RecordRejectedUnavailable(method);
        reply(MakeErrorResponse<Response>(unavailable));
        return;
    }
    if (request.target_epoch != local_epoch_) {
        metrics_.RecordRejectedEpochMismatch(method);
        reply(MakeErrorResponse<Response>(unavailable));
        return;
    }
    const auto status = ValidateEvictionPolicyRequest(request);
    if (status != ErrorCode::OK) {
        metrics_.RecordRejectedInvalidParams(method);
        reply(MakeErrorResponse<Response>(status));
        return;
    }

    struct State {
        RpcCallContext call_ctx;
        ApplyEvictionPolicyRequest request;
        ReplyCallback<Response> reply;
    };
    auto state = std::make_shared<State>(
        State{RpcCallContext{received_at, Clock::time_point::max(), 0},
              std::move(request), std::move(reply)});

    BoundedWorkerPool::Task task{
        .run =
            [this, state](uint32_t) {
                const auto dequeued_at = Clock::now();
                const uint64_t queue_wait_us =
                    ElapsedUs(state->call_ctx.received_at, dequeued_at);
                if (!AdmitState(/*allow_draining=*/true)) {
                    metrics_.RecordRejectedUnavailable(method);
                    state->reply(MakeErrorResponse<Response>(unavailable));
                    return;
                }
                Response response;
                try {
                    if (handlers_.apply_eviction_policy) {
                        response = handlers_.apply_eviction_policy(
                            state->call_ctx, state->request);
                    } else {
                        response.status = unavailable;
                    }
                } catch (const std::exception& e) {
                    LOG(ERROR)
                        << "ApplyEvictionPolicy handler threw: " << e.what();
                    response =
                        MakeErrorResponse<Response>(ErrorCode::INTERNAL_ERROR);
                } catch (...) {
                    LOG(ERROR)
                        << "ApplyEvictionPolicy handler threw unknown error";
                    response =
                        MakeErrorResponse<Response>(ErrorCode::INTERNAL_ERROR);
                }
                const auto finished_at = Clock::now();
                metrics_.RecordCompleted(
                    method, queue_wait_us, ElapsedUs(dequeued_at, finished_at),
                    ElapsedUs(state->call_ctx.received_at, finished_at),
                    response.status == ErrorCode::OK);
                state->reply(std::move(response));
            },
        .cancel =
            [this, state]() {
                metrics_.RecordRejectedUnavailable(method);
                state->reply(MakeErrorResponse<Response>(unavailable));
            },
    };

    if (!control_pool_ || !control_pool_->TryEnqueue(std::move(task))) {
        if (GetServingState() == ServingState::STOPPED) {
            metrics_.RecordRejectedUnavailable(method);
        } else {
            metrics_.RecordRejectedQueueFull(method);
        }
        state->reply(MakeErrorResponse<Response>(unavailable));
        return;
    }
    metrics_.RecordAccepted(method);
}

RpcMetricsSnapshot RpcDispatcher::MetricsSnapshot() const {
    RpcQueueMetricsSnapshot queues;
    {
        std::lock_guard<std::mutex> lock(queues_mutex_);
        if (read_pool_) {
            queues.read_queue_depth = read_pool_->QueueDepth();
            queues.read_in_flight = read_pool_->InFlight();
        }
        if (write_start_pool_) {
            queues.write_start_queue_depth = write_start_pool_->QueueDepth();
            queues.write_start_in_flight = write_start_pool_->InFlight();
            queues.write_lane_in_flight =
                write_start_pool_->WorkerInFlightSnapshot();
        }
        if (write_end_pool_) {
            queues.write_end_queue_depth = write_end_pool_->QueueDepth();
            queues.write_end_in_flight = write_end_pool_->InFlight();
        }
        if (invalidate_pool_) {
            queues.invalidate_queue_depth = invalidate_pool_->QueueDepth();
            queues.invalidate_in_flight = invalidate_pool_->InFlight();
        }
        if (control_pool_) {
            queues.control_queue_depth = control_pool_->QueueDepth();
            queues.control_in_flight = control_pool_->InFlight();
        }
    }
    return metrics_.Snapshot(std::move(queues));
}

template void RpcDispatcher::DispatchBatchPutStart(
    BatchPutStartRequest, ReplyCallback<BatchPutStartResponse>);
template void RpcDispatcher::DispatchBatchPutStart(
    packed::Owned<packed::Start>, ReplyCallback<BatchPutStartResponse>);
template void RpcDispatcher::DispatchBatchPutEnd(
    BatchPutEndRequest, ReplyCallback<BatchPutEndResponse>,
    std::optional<PutAction>);
template void RpcDispatcher::DispatchBatchPutEnd(
    packed::Owned<packed::Terminal>, ReplyCallback<BatchPutEndResponse>,
    std::optional<PutAction>);
template void RpcDispatcher::DispatchPackedBatchPutEnd(
    packed::TerminalWire<packed::EndItem>, size_t,
    ReplyCallback<BatchPutEndResponse>, std::optional<PutAction>);
template void RpcDispatcher::DispatchPackedBatchPutEnd(
    packed::TerminalWire<packed::RevokeItem>, size_t,
    ReplyCallback<BatchPutEndResponse>, std::optional<PutAction>);
template void RpcDispatcher::DispatchBatchGetReplicaList(
    BatchGetReplicaListRequest, ReplyCallback<BatchGetReplicaListResponse>);
template void RpcDispatcher::DispatchBatchGetReplicaList(
    packed::Owned<packed::Read>, ReplyCallback<BatchGetReplicaListResponse>);
template void RpcDispatcher::DispatchBatchExistKey(
    BatchExistKeyRequest, ReplyCallback<BatchExistKeyResponse>);
template void RpcDispatcher::DispatchBatchExistKey(
    packed::Owned<packed::Read>, ReplyCallback<BatchExistKeyResponse>);

}  // namespace mooncake::moonindex
