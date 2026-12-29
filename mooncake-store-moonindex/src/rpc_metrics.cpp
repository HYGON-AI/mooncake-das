#include "moonindex/rpc_metrics.h"

#include <algorithm>
#include <bit>
#include <cmath>
#include <limits>
#include <utility>

namespace mooncake::moonindex {
namespace {

constexpr uint64_t kFirstBucketMaxUs = 16;

size_t SelectLatencyBucket(uint64_t value_us) {
    if (value_us <= kFirstBucketMaxUs) {
        return 0;
    }
    const uint64_t shifted = (value_us - 1) >> 4;
    const size_t bucket = static_cast<size_t>(std::bit_width(shifted));
    return std::min(bucket, kLatencyBucketCount - 1);
}

void Merge(LatencyStageSnapshot& dst, const LatencyStageSnapshot& src) {
    dst.count += src.count;
    dst.sum_us += src.sum_us;
    dst.max_us = std::max(dst.max_us, src.max_us);
    for (size_t i = 0; i < dst.buckets.size(); ++i) {
        dst.buckets[i] += src.buckets[i];
    }
}

void MergeMethod(RpcMethodMetricsSnapshot& dst,
                 const RpcMethodMetricsSnapshot& src) {
    dst.accepted_total += src.accepted_total;
    dst.completed_total += src.completed_total;
    dst.succeeded_total += src.succeeded_total;
    dst.failed_total += src.failed_total;
    dst.rejected_unavailable_total += src.rejected_unavailable_total;
    dst.rejected_invalid_params_total += src.rejected_invalid_params_total;
    dst.rejected_queue_full_total += src.rejected_queue_full_total;
    dst.rejected_mem_hard_limit_total += src.rejected_mem_hard_limit_total;
    dst.rejected_epoch_mismatch_total += src.rejected_epoch_mismatch_total;
    dst.expired_in_queue_total += src.expired_in_queue_total;
    Merge(dst.queue_wait, src.queue_wait);
    Merge(dst.handler_exec, src.handler_exec);
    Merge(dst.total, src.total);
}

}  // namespace

const char* RpcMethodName(RpcMethod method) {
    switch (method) {
        case RpcMethod::kPing:
            return "Ping";
        case RpcMethod::kBatchPutStart:
            return "BatchPutStart";
        case RpcMethod::kBatchPutEnd:
            return "BatchPutEnd";
        case RpcMethod::kBatchPutEndV2:
            return "BatchPutEndV2";
        case RpcMethod::kBatchPutRevokeV2:
            return "BatchPutRevokeV2";
        case RpcMethod::kBatchGetReplicaList:
            return "BatchGetReplicaList";
        case RpcMethod::kBatchExistKey:
            return "BatchExistKey";
        case RpcMethod::kBatchInvalidateDfsBuckets:
            return "BatchInvalidateDfsBuckets";
        case RpcMethod::kReportBucketSummary:
            return "ReportBucketSummary";
        case RpcMethod::kApplyEvictionPolicy:
            return "ApplyEvictionPolicy";
        case RpcMethod::kCount:
            break;
    }
    return "Unknown";
}

uint64_t LatencyBucketUpperBoundUs(size_t bucket_index) {
    if (bucket_index >= kLatencyBucketCount - 1) {
        return std::numeric_limits<uint64_t>::max();
    }
    return kFirstBucketMaxUs << bucket_index;
}

double LatencyStageSnapshot::AverageUs() const {
    if (count == 0) {
        return 0.0;
    }
    return static_cast<double>(sum_us) / static_cast<double>(count);
}

uint64_t LatencyStageSnapshot::PercentileUpperBoundUs(double quantile) const {
    if (count == 0 || quantile <= 0.0) {
        return 0;
    }
    const double clamped = std::min(quantile, 1.0);
    const uint64_t target = std::clamp<uint64_t>(
        static_cast<uint64_t>(std::ceil(clamped * static_cast<double>(count))),
        1, count);
    uint64_t seen = 0;
    for (size_t i = 0; i < kLatencyBucketCount; ++i) {
        seen += buckets[i];
        if (seen >= target) {
            if (i == kLatencyBucketCount - 1) {
                return max_us;
            }
            return std::min(max_us, LatencyBucketUpperBoundUs(i));
        }
    }
    return max_us;
}

void RpcMetrics::AtomicLatencyStage::Record(uint64_t value_us) {
    count.fetch_add(1, std::memory_order_relaxed);
    sum_us.fetch_add(value_us, std::memory_order_relaxed);
    uint64_t current = max_us.load(std::memory_order_relaxed);
    while (value_us > current &&
           !max_us.compare_exchange_weak(current, value_us,
                                         std::memory_order_relaxed,
                                         std::memory_order_relaxed)) {
    }
    buckets[SelectLatencyBucket(value_us)].fetch_add(1,
                                                     std::memory_order_relaxed);
}

LatencyStageSnapshot RpcMetrics::AtomicLatencyStage::Snapshot() const {
    LatencyStageSnapshot out;
    out.count = count.load(std::memory_order_relaxed);
    out.sum_us = sum_us.load(std::memory_order_relaxed);
    out.max_us = max_us.load(std::memory_order_relaxed);
    for (size_t i = 0; i < kLatencyBucketCount; ++i) {
        out.buckets[i] = buckets[i].load(std::memory_order_relaxed);
    }
    return out;
}

void RpcMetrics::RecordAccepted(RpcMethod method) {
    MethodSlot(method).accepted_total.fetch_add(1, std::memory_order_relaxed);
}

void RpcMetrics::RecordCompleted(RpcMethod method, uint64_t queue_wait_us,
                                 uint64_t exec_us, uint64_t total_us,
                                 bool success) {
    auto& slot = MethodSlot(method);
    auto& result = success ? slot.succeeded_total : slot.failed_total;
    result.fetch_add(1, std::memory_order_relaxed);
    slot.queue_wait.Record(queue_wait_us);
    slot.handler_exec.Record(exec_us);
    slot.total.Record(total_us);
}

void RpcMetrics::RecordRejectedUnavailable(RpcMethod method) {
    MethodSlot(method).rejected_unavailable_total.fetch_add(
        1, std::memory_order_relaxed);
}

void RpcMetrics::RecordRejectedInvalidParams(RpcMethod method) {
    MethodSlot(method).rejected_invalid_params_total.fetch_add(
        1, std::memory_order_relaxed);
}

void RpcMetrics::RecordRejectedQueueFull(RpcMethod method) {
    MethodSlot(method).rejected_queue_full_total.fetch_add(
        1, std::memory_order_relaxed);
}

void RpcMetrics::RecordRejectedMemHardLimit(RpcMethod method) {
    MethodSlot(method).rejected_mem_hard_limit_total.fetch_add(
        1, std::memory_order_relaxed);
}

void RpcMetrics::RecordRejectedEpochMismatch(RpcMethod method) {
    MethodSlot(method).rejected_epoch_mismatch_total.fetch_add(
        1, std::memory_order_relaxed);
}

void RpcMetrics::RecordExpiredInQueue(RpcMethod method,
                                      uint64_t queue_wait_us) {
    auto& slot = MethodSlot(method);
    slot.expired_in_queue_total.fetch_add(1, std::memory_order_relaxed);
    slot.queue_wait.Record(queue_wait_us);
}

RpcMetricsSnapshot RpcMetrics::Snapshot(RpcQueueMetricsSnapshot queues) const {
    RpcMetricsSnapshot snapshot;
    snapshot.queues = std::move(queues);
    for (size_t i = 0; i < kRpcMethodCount; ++i) {
        const auto& src = methods_[i];
        auto& dst = snapshot.methods[i];
        dst.accepted_total = src.accepted_total.load(std::memory_order_relaxed);
        dst.succeeded_total =
            src.succeeded_total.load(std::memory_order_relaxed);
        dst.failed_total = src.failed_total.load(std::memory_order_relaxed);
        dst.completed_total = dst.succeeded_total + dst.failed_total;
        dst.rejected_unavailable_total =
            src.rejected_unavailable_total.load(std::memory_order_relaxed);
        dst.rejected_invalid_params_total =
            src.rejected_invalid_params_total.load(std::memory_order_relaxed);
        dst.rejected_queue_full_total =
            src.rejected_queue_full_total.load(std::memory_order_relaxed);
        dst.rejected_mem_hard_limit_total =
            src.rejected_mem_hard_limit_total.load(std::memory_order_relaxed);
        dst.rejected_epoch_mismatch_total =
            src.rejected_epoch_mismatch_total.load(std::memory_order_relaxed);
        dst.expired_in_queue_total =
            src.expired_in_queue_total.load(std::memory_order_relaxed);
        dst.queue_wait = src.queue_wait.Snapshot();
        dst.handler_exec = src.handler_exec.Snapshot();
        dst.total = src.total.Snapshot();
    }
    // Derive the legacy total here to avoid double writes on the RPC path.
    auto& end = snapshot.methods[static_cast<size_t>(RpcMethod::kBatchPutEnd)];
    MergeMethod(end, snapshot.Method(RpcMethod::kBatchPutEndV2));
    MergeMethod(end, snapshot.Method(RpcMethod::kBatchPutRevokeV2));
    return snapshot;
}

}  // namespace mooncake::moonindex
