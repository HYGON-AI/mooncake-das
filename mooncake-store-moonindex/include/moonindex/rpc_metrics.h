#pragma once

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <vector>

namespace mooncake::moonindex {

enum class RpcMethod : uint8_t {
    kPing = 0,
    kBatchPutStart = 1,
    // Compatibility total, including both V2 methods and direct dispatches.
    kBatchPutEnd = 2,
    kBatchGetReplicaList = 3,
    kBatchExistKey = 4,
    kBatchInvalidateDfsBuckets = 5,
    kReportBucketSummary = 6,
    kApplyEvictionPolicy = 7,
    kBatchPutEndV2 = 8,
    kBatchPutRevokeV2 = 9,
    kCount = 10,
};

constexpr size_t kRpcMethodCount = static_cast<size_t>(RpcMethod::kCount);
// 24 power-of-two microsecond buckets: <=16us, <=32us, ..., <=67.1s, >67.1s.
constexpr size_t kLatencyBucketCount = 24;

const char* RpcMethodName(RpcMethod method);
uint64_t LatencyBucketUpperBoundUs(size_t bucket_index);

struct LatencyStageSnapshot {
    uint64_t count = 0;
    uint64_t sum_us = 0;
    uint64_t max_us = 0;
    std::array<uint64_t, kLatencyBucketCount> buckets{};

    double AverageUs() const;
    uint64_t PercentileUpperBoundUs(double quantile) const;
};

struct RpcMethodMetricsSnapshot {
    uint64_t accepted_total = 0;
    uint64_t completed_total = 0;
    // Batch status excludes admission rejects and per-key errors.
    uint64_t succeeded_total = 0;
    uint64_t failed_total = 0;
    uint64_t rejected_unavailable_total = 0;
    uint64_t rejected_invalid_params_total = 0;
    uint64_t rejected_queue_full_total = 0;
    uint64_t rejected_mem_hard_limit_total = 0;
    uint64_t rejected_epoch_mismatch_total = 0;
    uint64_t expired_in_queue_total = 0;

    LatencyStageSnapshot queue_wait;
    LatencyStageSnapshot handler_exec;
    LatencyStageSnapshot total;
};

struct RpcQueueMetricsSnapshot {
    uint64_t read_queue_depth = 0;
    uint64_t read_in_flight = 0;
    uint64_t write_start_queue_depth = 0;
    uint64_t write_start_in_flight = 0;
    std::vector<uint64_t> write_lane_in_flight;
    uint64_t write_end_queue_depth = 0;
    uint64_t write_end_in_flight = 0;
    uint64_t invalidate_queue_depth = 0;
    uint64_t invalidate_in_flight = 0;
    uint64_t control_queue_depth = 0;
    uint64_t control_in_flight = 0;
};

struct RpcMetricsSnapshot {
    std::array<RpcMethodMetricsSnapshot, kRpcMethodCount> methods{};
    RpcQueueMetricsSnapshot queues;

    const RpcMethodMetricsSnapshot& Method(RpcMethod method) const {
        return methods[static_cast<size_t>(method)];
    }
};

class RpcMetrics {
   public:
    void RecordAccepted(RpcMethod method);
    void RecordCompleted(RpcMethod method, uint64_t queue_wait_us,
                         uint64_t exec_us, uint64_t total_us,
                         bool success = true);
    void RecordRejectedUnavailable(RpcMethod method);
    void RecordRejectedInvalidParams(RpcMethod method);
    void RecordRejectedQueueFull(RpcMethod method);
    void RecordRejectedMemHardLimit(RpcMethod method);
    void RecordRejectedEpochMismatch(RpcMethod method);
    void RecordExpiredInQueue(RpcMethod method, uint64_t queue_wait_us);

    RpcMetricsSnapshot Snapshot(RpcQueueMetricsSnapshot queues = {}) const;

   private:
    struct AtomicLatencyStage {
        std::atomic<uint64_t> count{0};
        std::atomic<uint64_t> sum_us{0};
        std::atomic<uint64_t> max_us{0};
        std::array<std::atomic<uint64_t>, kLatencyBucketCount> buckets{};

        void Record(uint64_t value_us);
        LatencyStageSnapshot Snapshot() const;
    };

    struct AtomicMethodMetrics {
        std::atomic<uint64_t> accepted_total{0};
        std::atomic<uint64_t> succeeded_total{0};
        std::atomic<uint64_t> failed_total{0};
        std::atomic<uint64_t> rejected_unavailable_total{0};
        std::atomic<uint64_t> rejected_invalid_params_total{0};
        std::atomic<uint64_t> rejected_queue_full_total{0};
        std::atomic<uint64_t> rejected_mem_hard_limit_total{0};
        std::atomic<uint64_t> rejected_epoch_mismatch_total{0};
        std::atomic<uint64_t> expired_in_queue_total{0};

        AtomicLatencyStage queue_wait;
        AtomicLatencyStage handler_exec;
        AtomicLatencyStage total;
    };

    AtomicMethodMetrics& MethodSlot(RpcMethod method) {
        return methods_[static_cast<size_t>(method)];
    }

    std::array<AtomicMethodMetrics, kRpcMethodCount> methods_;
};

}  // namespace mooncake::moonindex
