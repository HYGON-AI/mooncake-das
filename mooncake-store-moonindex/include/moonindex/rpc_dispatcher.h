#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <thread>
#include <vector>

#include "moonindex/config.h"
#include "moonindex/error_code.h"
#include "moonindex/packed_rpc.h"
#include "moonindex/rpc_metrics.h"
#include "moonindex/rpc_types.h"
#include "moonindex/types.h"

namespace mooncake::moonindex {

enum class ServingState : uint8_t {
    STOPPED = 0,
    READY = 1,
    DRAINING = 2,
};

struct RpcCallContext {
    using Clock = std::chrono::steady_clock;

    Clock::time_point received_at{};
    Clock::time_point deadline = Clock::time_point::max();
    uint32_t lane_index = 0;

    bool HasDeadline() const { return deadline != Clock::time_point::max(); }
    bool IsExpired(Clock::time_point now) const {
        return HasDeadline() && now >= deadline;
    }
};

struct RpcRuntimeHooks {
    // Nonblocking local 12s lease safety-deadline check.
    std::function<bool()> lease_valid;
    // Nonblocking dual-metric 95% hard memory reject check (PutStart only).
    std::function<bool()> hard_memory_rejected;
    // Fence new requests while DRAINING is being published.
    std::function<bool()> stop_requested = {};
};

struct RpcServiceHandlers {
    std::function<BatchPutStartResponse(const RpcCallContext&,
                                        const BatchPutStartRequest&)>
        batch_put_start;
    // Match the pending key, bucket ID and offset under the stripe lock.
    std::function<BatchPutEndResponse(const RpcCallContext&,
                                      const BatchPutEndRequest&)>
        batch_put_end;
    std::function<BatchGetReplicaListResponse(
        const RpcCallContext&, const BatchGetReplicaListRequest&)>
        batch_get_replica_list;
    std::function<BatchExistKeyResponse(const RpcCallContext&,
                                        const BatchExistKeyRequest&)>
        batch_exist_key;
    std::function<BatchInvalidateDfsBucketsResponse(
        const RpcCallContext&, const BatchInvalidateDfsBucketsRequest&)>
        batch_invalidate_dfs_buckets;
    // GC handlers check the current term and membership or snapshot binding.
    std::function<ReportBucketSummaryResponse(
        const RpcCallContext&, const ReportBucketSummaryRequest&)>
        report_bucket_summary;
    std::function<ApplyEvictionPolicyResponse(
        const RpcCallContext&, const ApplyEvictionPolicyRequest&)>
        apply_eviction_policy;
    std::function<BatchPutStartResponse(const RpcCallContext&,
                                        const packed::Owned<packed::Start>&)>
        packed_batch_put_start;
    std::function<BatchPutEndResponse(const RpcCallContext&,
                                      const packed::Owned<packed::Terminal>&)>
        packed_batch_put_end;
    std::function<BatchGetReplicaListResponse(
        const RpcCallContext&, const packed::Owned<packed::Read>&)>
        packed_batch_get_replica_list;
    std::function<BatchExistKeyResponse(const RpcCallContext&,
                                        const packed::Owned<packed::Read>&)>
        packed_batch_exist_key;
};

class ReadGroups;

class BoundedWorkerPool {
   public:
    struct Task {
        std::function<void(uint32_t worker_index)> run;
        // Called for queued tasks that never started when Stop() is invoked.
        std::function<void()> cancel;
    };

    BoundedWorkerPool(uint32_t thread_count, uint32_t queue_capacity);
    ~BoundedWorkerPool();

    BoundedWorkerPool(const BoundedWorkerPool&) = delete;
    BoundedWorkerPool& operator=(const BoundedWorkerPool&) = delete;

    bool Start();
    // Nonblocking; leaves task untouched if returning false.
    bool TryEnqueue(Task&& task);
    // Close admission, then either cancel queued tasks or run them to
    // completion. The owner joins workers without holding the queue lock.
    void Stop(bool cancel_pending = true);

    uint64_t QueueDepth() const {
        return queue_depth_.load(std::memory_order_relaxed);
    }
    uint64_t InFlight() const {
        return in_flight_.load(std::memory_order_relaxed);
    }
    std::vector<uint64_t> WorkerInFlightSnapshot() const;

   private:
    friend class ReadGroups;
    void Close(bool cancel_pending);
    void Join();
    void WorkerLoop(uint32_t worker_index);

    const uint32_t thread_count_;
    const uint32_t queue_capacity_;

    mutable std::mutex mutex_;
    std::condition_variable cv_;
    bool started_ = false;
    bool stopping_ = false;
    std::deque<Task> queue_;
    std::vector<std::thread> workers_;
    std::atomic<uint64_t> queue_depth_{0};
    std::atomic<uint64_t> in_flight_{0};
    std::unique_ptr<std::atomic<uint64_t>[]> worker_in_flight_;
};

// Nonblocking admission and isolated bounded-queue dispatch for MoonIndex RPCs.
class RpcDispatcher {
   public:
    using Clock = RpcCallContext::Clock;

    template <typename Response>
    using ReplyCallback = std::function<void(Response)>;

    RpcDispatcher(const ServerConfig& config, const ServerEpoch& local_epoch,
                  RpcServiceHandlers handlers = {}, RpcRuntimeHooks hooks = {});
    ~RpcDispatcher();

    RpcDispatcher(const RpcDispatcher&) = delete;
    RpcDispatcher& operator=(const RpcDispatcher&) = delete;

    ErrorCode Start();
    void Stop();
    bool BeginDraining();
    void FinishDraining();

    void SetServingState(ServingState state);
    ServingState GetServingState() const;

    void DispatchPing(PingRequest request, ReplyCallback<PingResponse> reply);
    template <class Request = BatchPutStartRequest>
    void DispatchBatchPutStart(Request request,
                               ReplyCallback<BatchPutStartResponse> reply);
    void DispatchPackedBatchPutStart(
        packed::Start request, size_t max_key_bytes,
        ReplyCallback<BatchPutStartResponse> reply);
    // Only the RPC handler knows the wire method, including for empty calls.
    // Direct callers can mix actions and contribute only to the total.
    template <class Request = BatchPutEndRequest>
    void DispatchBatchPutEnd(
        Request request, ReplyCallback<BatchPutEndResponse> reply,
        std::optional<PutAction> wire_action = std::nullopt);
    template <class Item>
    void DispatchPackedBatchPutEnd(
        packed::TerminalWire<Item> request, size_t max_key_bytes,
        ReplyCallback<BatchPutEndResponse> reply,
        std::optional<PutAction> wire_action = std::nullopt);
    template <class Request = BatchGetReplicaListRequest>
    void DispatchBatchGetReplicaList(
        Request request, ReplyCallback<BatchGetReplicaListResponse> reply);
    void DispatchPackedBatchGetReplicaList(
        packed::Read request, size_t max_key_bytes,
        ReplyCallback<BatchGetReplicaListResponse> reply);
    template <class Request = BatchExistKeyRequest>
    void DispatchBatchExistKey(Request request,
                               ReplyCallback<BatchExistKeyResponse> reply);
    void DispatchPackedBatchExistKey(
        packed::Read request, size_t max_key_bytes,
        ReplyCallback<BatchExistKeyResponse> reply);
    void DispatchBatchInvalidateDfsBuckets(
        BatchInvalidateDfsBucketsRequest request,
        ReplyCallback<BatchInvalidateDfsBucketsResponse> reply);
    void DispatchReportBucketSummary(
        ReportBucketSummaryRequest request,
        ReplyCallback<ReportBucketSummaryResponse> reply);
    void DispatchApplyEvictionPolicy(
        ApplyEvictionPolicyRequest request,
        ReplyCallback<ApplyEvictionPolicyResponse> reply);

    RpcMetricsSnapshot MetricsSnapshot() const;

   private:
    bool LeaseValid() const;
    bool HardMemoryRejected() const;
    bool AdmitState(bool allow_draining) const;
    template <class Request>
    void EnqueueBatchPutStart(Request request,
                              ReplyCallback<BatchPutStartResponse> reply,
                              Clock::time_point received_at);
    template <class Request>
    void EnqueueBatchPutEnd(Request request,
                            ReplyCallback<BatchPutEndResponse> reply,
                            RpcMethod method, Clock::time_point received_at);
    template <class Request>
    void EnqueueBatchGetReplicaList(
        Request request, ReplyCallback<BatchGetReplicaListResponse> reply,
        Clock::time_point received_at);
    template <class Request>
    void EnqueueBatchExistKey(Request request,
                              ReplyCallback<BatchExistKeyResponse> reply,
                              Clock::time_point received_at);

    const ServerConfig config_;
    const ServerEpoch local_epoch_;
    const RpcServiceHandlers handlers_;
    const RpcRuntimeHooks hooks_;

    std::atomic<ServingState> serving_state_{ServingState::STOPPED};

    mutable std::mutex lifecycle_mutex_;
    bool started_ = false;

    // Metrics may be read from a handler while Stop joins that handler.
    // Only publishing a new set of queues needs to exclude snapshots.
    mutable std::mutex queues_mutex_;
    std::unique_ptr<ReadGroups> read_pool_;
    std::unique_ptr<BoundedWorkerPool> write_start_pool_;
    std::unique_ptr<BoundedWorkerPool> write_end_pool_;
    std::unique_ptr<BoundedWorkerPool> invalidate_pool_;
    std::unique_ptr<BoundedWorkerPool> control_pool_;
    RpcMetrics metrics_;
};

}  // namespace mooncake::moonindex
