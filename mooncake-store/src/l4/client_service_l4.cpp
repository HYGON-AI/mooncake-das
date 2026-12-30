#include "client_service.h"
#include "store_metadata.h"
#include "storage/distributed/dfs_log_limiter.h"

#include <boost/algorithm/string.hpp>
#include <glog/logging.h>

#include "ascii_string.h"
#include "allocator.h"
#include "segment.h"

#include <csignal>
#include <algorithm>
#include <cassert>
#include <cerrno>
#include <cctype>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <cstdlib>
#include <filesystem>
#include <iomanip>
#include <iterator>
#include <limits>
#include <map>
#include <numeric>
#ifdef USE_NOF
#include <numa.h>
#endif
#include <optional>
#include <ranges>
#include <span>
#include <string_view>
#include <sched.h>
#include <thread>
#include <set>
#include <utility>
#include <vector>
#include <ylt/struct_json/json_reader.h>
#include <boost/asio/ip/address.hpp>

#include "transfer_engine.h"
#include "topology.h"
#include "transfer_task.h"
#include "transport/transport.h"
#include "config.h"
#include "ha/leadership/leader_coordinator_factory.h"
#ifdef MOONCAKE_ENABLE_TEST_FAILPOINTS
#include "ha/oplog/oplog_test_failpoint.h"
#endif
#include "types.h"
#include "client_buffer.h"
#include "utils.h"
#include "rpc_types.h"
#include "local_hot_cache.h"
#include "device/accelerator_registry.h"
#ifdef USE_INTRA_NVLINK
#include "gpu_vendor/intra_nvlink.h"
#endif
#include "crc_checksum.h"
#include "environ.h"
#include "environment_variables.h"
#include "storage/distributed/dfs_io_timeout.h"
#include "storage/distributed/distributed_storage_backend.h"


namespace mooncake {

namespace {

bool IsValidServiceEndpoint(const std::string& endpoint) {
    if (endpoint.empty()) return false;

    std::string host;
    std::string_view port_text;
    if (endpoint.front() == '[') {
        const auto closing_bracket = endpoint.find(']');
        if (closing_bracket == std::string::npos ||
            closing_bracket + 1 >= endpoint.size() ||
            endpoint[closing_bracket + 1] != ':') {
            return false;
        }
        host = endpoint.substr(1, closing_bracket - 1);
        port_text = std::string_view(endpoint).substr(closing_bracket + 2);
        boost::system::error_code error;
        const auto address = boost::asio::ip::make_address(host, error);
        if (error || !address.is_v6() || address.is_unspecified()) {
            return false;
        }
    } else {
        const auto separator = endpoint.rfind(':');
        if (separator == std::string::npos ||
            endpoint.find(':') != separator) {
            return false;
        }
        host = endpoint.substr(0, separator);
        port_text = std::string_view(endpoint).substr(separator + 1);
        if (host.empty() || host == "*") return false;
        boost::system::error_code error;
        const auto address = boost::asio::ip::make_address(host, error);
        if (error || !address.is_v4() || address.is_unspecified()) {
            return false;
        }
    }

    if (port_text.empty()) return false;
    uint32_t port = 0;
    for (unsigned char c : port_text) {
        if (!std::isdigit(c)) return false;
        port = port * 10 + static_cast<uint32_t>(c - '0');
        if (port > 65535) return false;
    }
    return port != 0;
}

}  // namespace



void Client::ObserveL4Read(bool prefetch, bool success, uint64_t bytes,
                           double duration_seconds) {
    if (metrics_ != nullptr) {
        metrics_->ObserveL4Read(prefetch, success, bytes, duration_seconds);
    }
    if (client_options_.moonindex) return;
    std::lock_guard<std::mutex> lock(service_metrics_mutex_);
    if (service_metrics_snapshot_.service_endpoint.empty()) return;
    auto& l4 = service_metrics_snapshot_.l4;
    const size_t index = (prefetch ? 0 : 2) + (success ? 0 : 1);
    ++l4.read_operations[index];
    l4.read_bytes[index] += bytes;
    l4.read_duration_us[index] += static_cast<uint64_t>(duration_seconds * 1e6);
    const auto bucket =
        std::lower_bound(kL4ReadLatencySecondsBuckets.begin(),
                         kL4ReadLatencySecondsBuckets.end(), duration_seconds);
    ++l4.read_duration_buckets[index]
                              [bucket - kL4ReadLatencySecondsBuckets.begin()];
}

void Client::ObserveL4Restore(bool prefetched, uint64_t ranges,
                              uint64_t bytes) {
    if (metrics_ != nullptr) {
        metrics_->ObserveL4Restore(prefetched, ranges, bytes);
    }
    if (client_options_.moonindex) return;
    std::lock_guard<std::mutex> lock(service_metrics_mutex_);
    if (service_metrics_snapshot_.service_endpoint.empty()) return;
    const size_t index = prefetched ? 0 : 1;
    service_metrics_snapshot_.l4.restore_ranges[index] += ranges;
    service_metrics_snapshot_.l4.restore_bytes[index] += bytes;
}

int Client::SetServiceEndpoint(const std::string& endpoint) {
    if (!IsValidServiceEndpoint(endpoint)) {
        return toInt(ErrorCode::INVALID_PARAMS);
    }
    // Engines register the same endpoint in every mode. MoonIndex uses
    // local snapshots only, even when a Master serves the memory tier.
    if (client_options_.moonindex) return 0;

    std::lock_guard<std::mutex> lock(service_metrics_mutex_);
    if (!service_metrics_snapshot_.service_endpoint.empty()) {
        return service_metrics_snapshot_.service_endpoint == endpoint
                   ? 0
                   : toInt(ErrorCode::INVALID_PARAMS);
    }
    service_metrics_snapshot_.service_endpoint = endpoint;
    service_metrics_report_running_.store(true, std::memory_order_release);
    try {
        service_metrics_report_thread_ =
            std::thread(&Client::ServiceMetricsReporterLoop, this);
    } catch (const std::exception& error) {
        service_metrics_report_running_.store(false, std::memory_order_release);
        service_metrics_snapshot_.service_endpoint.clear();
        LOG(ERROR) << "Failed to start service metrics reporter: "
                   << error.what();
        return toInt(ErrorCode::INTERNAL_ERROR);
    }
    return 0;
}

void Client::RecordServiceReadFailure(ReplicaType replica_type) {
    if (client_options_.moonindex) return;
    std::lock_guard<std::mutex> lock(service_metrics_mutex_);
    if (service_metrics_snapshot_.service_endpoint.empty()) return;
    if (replica_type == ReplicaType::MEMORY) {
        ++service_metrics_snapshot_.read_failures_memory;
    } else if (replica_type == ReplicaType::DFS) {
        ++service_metrics_snapshot_.read_failures_dfs;
    }
}

void Client::RecordServiceDualWrite(bool memory_succeeded,
                                    bool dfs_succeeded) {
    if (client_options_.moonindex) return;
    std::lock_guard<std::mutex> lock(service_metrics_mutex_);
    if (service_metrics_snapshot_.service_endpoint.empty()) return;
    if (memory_succeeded && dfs_succeeded) {
        ++service_metrics_snapshot_.dual_write_both_success;
    } else if (memory_succeeded) {
        ++service_metrics_snapshot_.dual_write_memory_only;
    } else if (dfs_succeeded) {
        ++service_metrics_snapshot_.dual_write_dfs_only;
    } else {
        ++service_metrics_snapshot_.dual_write_neither_success;
    }
}

void Client::BeginServiceDualWritePending() {
    std::lock_guard<std::mutex> lock(service_metrics_mutex_);
    if (!service_metrics_snapshot_.service_endpoint.empty()) {
        ++service_metrics_snapshot_.dual_write_pending;
    }
}

void Client::CancelServiceDualWritePending() {
    std::lock_guard<std::mutex> lock(service_metrics_mutex_);
    if (!service_metrics_snapshot_.service_endpoint.empty() &&
        service_metrics_snapshot_.dual_write_pending > 0) {
        --service_metrics_snapshot_.dual_write_pending;
    }
}

void Client::CompleteServiceDualWrite(bool memory_succeeded,
                                      bool dfs_succeeded) {
    std::lock_guard<std::mutex> lock(service_metrics_mutex_);
    if (service_metrics_snapshot_.service_endpoint.empty()) return;
    if (service_metrics_snapshot_.dual_write_pending > 0) {
        --service_metrics_snapshot_.dual_write_pending;
    }
    if (memory_succeeded && dfs_succeeded) {
        ++service_metrics_snapshot_.dual_write_both_success;
    } else if (memory_succeeded) {
        ++service_metrics_snapshot_.dual_write_memory_only;
    } else if (dfs_succeeded) {
        ++service_metrics_snapshot_.dual_write_dfs_only;
    } else {
        ++service_metrics_snapshot_.dual_write_neither_success;
    }
}

void Client::CompleteAsyncDfsWriteMetrics(
    const std::shared_ptr<AsyncDfsWriteContext>& context,
    const std::vector<ErrorCode>& outcomes) {
    if (context->service_dual_writes.empty() ||
        context->service_metrics_settled.exchange(true)) {
        return;
    }
    for (size_t i = 0; i < context->service_dual_writes.size(); ++i) {
        const auto& metric = context->service_dual_writes[i];
        if (!metric.eligible) continue;
        const bool dfs_succeeded = i < outcomes.size() &&
                                   outcomes[i] == ErrorCode::OK &&
                                   metric.requested_dfs_replicas == 1;
        CompleteServiceDualWrite(metric.memory_succeeded, dfs_succeeded);
    }
}

void Client::ExpireAsyncDfsWriteMetrics() {
    std::vector<std::shared_ptr<AsyncDfsWriteContext>> expired;
    const auto now = std::chrono::steady_clock::now();
    {
        std::lock_guard<std::mutex> lock(service_metrics_mutex_);
        std::erase_if(
            service_pending_writes_, [&expired, now](const auto& item) {
                auto context = item.lock();
                if (!context || context->service_metrics_settled.load() ||
                    context->io_completed.load()) {
                    return true;
                }
                if (context->deadline > now) return false;
                expired.push_back(std::move(context));
                return true;
            });
    }
    for (const auto& context : expired) {
        // Publication is already past its deadline. Settle statistics only;
        // the worker still owns its buffers until the filesystem call ends.
        CompleteAsyncDfsWriteMetrics(context, {});
    }
}

void Client::ServiceMetricsReporterLoop() {
    while (service_metrics_report_running_.load(std::memory_order_acquire)) {
        for (int i = 0; i < 50 &&
                        service_metrics_report_running_.load(
                            std::memory_order_acquire);
             ++i) {
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
        if (!service_metrics_report_running_.load(std::memory_order_acquire)) {
            break;
        }

        ExpireAsyncDfsWriteMetrics();
        ServiceMetricsSnapshot snapshot;
        {
            std::lock_guard<std::mutex> lock(service_metrics_mutex_);
            if (service_metrics_snapshot_.service_endpoint.empty()) return;
            snapshot = service_metrics_snapshot_;
            snapshot.sequence = ++service_metrics_snapshot_.sequence;
        }
        auto result = master_client_.ReportServiceMetrics(snapshot);
        if (!result) {
            VLOG(1) << "Service metrics report failed: "
                    << toString(result.error());
        }
    }
}

void Client::StopServiceMetricsReporter() {
    service_metrics_report_running_.store(false, std::memory_order_release);
    if (service_metrics_report_thread_.joinable()) {
        service_metrics_report_thread_.join();
    }

    ServiceMetricsSnapshot snapshot;
    {
        std::lock_guard<std::mutex> lock(service_metrics_mutex_);
        if (service_metrics_snapshot_.service_endpoint.empty()) return;
        snapshot = service_metrics_snapshot_;
        snapshot.sequence = ++service_metrics_snapshot_.sequence;
    }
    auto result = master_client_.ReportServiceMetrics(snapshot);
    if (!result) {
        VLOG(1) << "Final service metrics report failed: "
                << toString(result.error());
    }
}

tl::expected<QueryResult, ErrorCode> Client::PrepareDfsReadRetry(
    const QueryResult& original, const QueryResult& refreshed) {
    Replica::Descriptor selected;
    if (FindFirstCompleteReplica(original.replicas, selected) !=
            ErrorCode::OK ||
        !selected.is_dfs_replica()) {
        return tl::unexpected(ErrorCode::DFS_STALE_HANDLE);
    }
    // The caller still owns buffers and session state based on the old query.
    // Only retry the same replica type, size and checksum view. If the caller
    // omitted a checksum, do not silently introduce one from a new query.
    if (original.object_checksum != refreshed.object_checksum ||
        original.resolved_tenant_id != refreshed.resolved_tenant_id) {
        return tl::unexpected(ErrorCode::DFS_STALE_HANDLE);
    }
    for (const auto& replica : refreshed.replicas) {
        if (!replica.is_dfs_replica() ||
            replica.status != ReplicaStatus::COMPLETE) {
            continue;
        }
        if (calculate_total_size(replica) != calculate_total_size(selected)) {
            return tl::unexpected(ErrorCode::DFS_STALE_HANDLE);
        }
        return QueryResult({replica}, refreshed.lease_timeout,
                           original.object_checksum,
                           original.resolved_tenant_id);
    }
    return tl::unexpected(ErrorCode::DFS_STALE_HANDLE);
}

void Client::AsyncDfsWriteContext::ReleaseStagingBuffer() {
    staging_buffer.reset();
}

Client::AsyncDfsWriteContext::~AsyncDfsWriteContext() {
    slices.clear();
    ReleaseStagingBuffer();
}

bool Client::StageDfsWriteData(
    AsyncDfsWriteContext& context,
    const std::vector<const std::vector<Slice>*>& slice_lists) {
    if (!context.staging_buffer || !context.staging_buffer->ptr()) return false;

    auto runtime_accelerator =
        device::GetAcceleratorRegistry().RuntimeAccelerators();

    size_t staging_offset = 0;
    context.slices.resize(slice_lists.size());
    for (size_t i = 0; i < slice_lists.size(); ++i) {
        if (slice_lists[i] == nullptr) {
            LOG(ERROR) << "Missing slices for async DFS write of key "
                       << context.keys[i];
            return false;
        }
        for (const auto& slice : *slice_lists[i]) {
            if (slice.size == 0) continue;
            if (slice.ptr == nullptr) {
                LOG(ERROR) << "Null slice for async DFS write of key "
                           << context.keys[i];
                return false;
            }

            if (staging_offset > context.staging_buffer->size() ||
                slice.size > context.staging_buffer->size() - staging_offset) {
                LOG(ERROR) << "DFS write staging arena exhausted for key "
                           << context.keys[i];
                return false;
            }
            char* destination =
                static_cast<char*>(context.staging_buffer->ptr()) +
                staging_offset;
            staging_offset += slice.size;

            device::PointerInfo info{};
            auto* device =
                runtime_accelerator.FindDeviceForPointer(slice.ptr, &info);
            if (device != nullptr) {
                device->SetContext(info.device_id);
                if (!device->Copy(destination, slice.ptr, slice.size,
                                  device::CopyDirection::kDeviceToHost)) {
                    LOG(ERROR) << "DFS D2H staging failed for key "
                               << context.keys[i];
                    return false;
                }
            } else {
                std::memcpy(destination, slice.ptr, slice.size);
            }
            context.slices[i].push_back(Slice{destination, slice.size});
        }
    }
    return true;
}

// Check each owner once at handoff to DFS, after computing checksums.
// The backend descriptors have already had their owner cleared; consult
// the originals and leave the CRC and completion arrays in original order.
static std::vector<size_t> FilterBlockedWrites(
    const StoreMetadataClient& metadata,
    const StoreMetadataClient::WritePlan& write,
    const StoreMetadataClient::Locations& locations,
    std::vector<DfsWriteRequest>& requests) {
    std::map<UUID, bool> allowed;
    std::vector<size_t> active;
    bool filtered = false;
    for (size_t i = 0; i < requests.size(); ++i) {
        const auto owner = locations[i].MasterEpoch();
        auto [it, first] = allowed.try_emplace(owner);
        if (first) it->second = metadata.AllowWrite(write, owner);
        // Allocate the remapping table only if something was dropped.
        if (!it->second && !filtered) {
            filtered = true;
            active.reserve(requests.size());
            active.resize(i);
            std::iota(active.begin(), active.end(), 0);
        }
        if (it->second && filtered) active.push_back(i);
    }
    if (filtered) {
        for (size_t i = 0; i < active.size(); ++i) {
            if (i != active[i]) requests[i] = std::move(requests[active[i]]);
        }
        requests.resize(active.size());
    }
    return active;
}

void Client::RunAsyncDfsWrite(std::shared_ptr<AsyncDfsWriteContext> context) {
    // Always collect timings so timeouts remain diagnosable with trace off.
    const auto worker_started = std::chrono::steady_clock::now();
    const bool trace_enabled = dfs_read_trace_enabled();
    const auto queue_us = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::microseconds>(
            worker_started - context->enqueued_at)
            .count());
    DfsWriteStageTimings backend_timings;
    // The deadline was created before staging and enqueueing, so a task that
    // reaches a worker late is already doomed: writing it would spend I/O
    // bandwidth and staging capacity on a replica that is revoked on return.
    // Skip the physical write and let the revoke path reclaim it instead.
    const bool expired_before_io =
        context->deadline != std::chrono::steady_clock::time_point::max() &&
        std::chrono::steady_clock::now() > context->deadline;

    std::vector<DfsWriteRequest> requests;
    // Every request gets a definite outcome: a missing or short result vector is
    // treated as failure for the affected keys rather than silently ignored.
    std::vector<ErrorCode> outcomes(context->keys.size(),
                                    ErrorCode::INTERNAL_ERROR);
    const auto write_started = std::chrono::steady_clock::now();
    std::vector<tl::expected<void, ErrorCode>> results;
    std::vector<size_t> active;
    if (expired_before_io) {
        std::fill(outcomes.begin(), outcomes.end(),
                  ErrorCode::DFS_BATCH_PUT_TIMEOUT);
        // No backend call happens on this path, so mark it explicitly rather
        // than leaving the backend_* fields looking like a fast zero-cost I/O.
        backend_timings.aborted_before_io = true;
    } else {
        requests.reserve(context->keys.size());
        for (size_t i = 0; i < context->keys.size(); ++i) {
            requests.push_back(DfsWriteRequest{
                context->keys[i], context->descriptors[i],
                context->slices[i]});
        }
        try {
            if (!metadata_client_->dfs().master_managed) {
                for (auto& request : requests) {
                    if (!metadata_client_->PrepareDfsIo(request.descriptor)) {
                        throw std::invalid_argument("Invalid DFS allocation");
                    }
                }
            }
            if (object_checksum_enabled_) {
                metadata_client_->ChecksumWrites(requests,
                                                 context->object_checksums);
            }
            if (metadata_client_->dfs().master_managed) {
                results =
                    context->backend->BatchWrite(requests, &backend_timings);
            } else {
                if (context->write) {
                    active =
                        FilterBlockedWrites(*metadata_client_, context->write,
                                            context->descriptors, requests);
                    outcomes.resize(requests.size());
                }
                if (requests.empty()) {
                    backend_timings.aborted_before_io = true;
                } else {
                    results = context->backend->BatchWriteUntil(
                        requests, &backend_timings, context->deadline);
                }
            }
        } catch (const std::exception& e) {
            LOG(ERROR) << "Async DFS BatchWrite failed: " << e.what();
            results.assign(requests.size(),
                           tl::make_unexpected(ErrorCode::INTERNAL_ERROR));
        } catch (...) {
            LOG(ERROR) << "Async DFS BatchWrite failed";
            results.assign(requests.size(),
                           tl::make_unexpected(ErrorCode::INTERNAL_ERROR));
        }
        // Once the worker observes a result, it owns outcome classification.
        // The reporter must not turn a timely result into a timeout while we
        // process it.
        context->io_completed.store(true);
    }
    const double write_duration_seconds =
        std::chrono::duration<double>(std::chrono::steady_clock::now() -
                                      write_started)
            .count();
    uint64_t successful_bytes = 0;
    bool all_succeeded =
        !expired_before_io && !requests.empty() &&
        results.size() == requests.size();
    if (!expired_before_io && results.size() != requests.size()) {
        LOG(ERROR) << "Async DFS BatchWrite response size mismatch: expected "
                   << requests.size() << ", got " << results.size();
    } else if (!expired_before_io) {
        for (size_t i = 0; i < results.size(); ++i) {
            outcomes[i] = results[i] ? ErrorCode::OK : results[i].error();
            if (results[i]) {
                for (const auto& slice : requests[i].slices) {
                    successful_bytes += slice.size;
                }
            } else {
                all_succeeded = false;
            }
        }
    }

    // Count physical backend outcomes before the publication deadline can
    // turn an otherwise successful write into a logical timeout. A task that
    // never reached the backend has no physical outcome to count, so only its
    // expiry is recorded.
    if (auto* dfs_metric = GetDfsMetricPtr()) {
        if (expired_before_io) {
            dfs_metric->RecordWriteErrors(
                toString(ErrorCode::DFS_BATCH_PUT_TIMEOUT),
                static_cast<int64_t>(outcomes.size()));
        } else {
            const auto successful_keys = static_cast<int64_t>(
                std::count(outcomes.begin(), outcomes.end(), ErrorCode::OK));
            if (successful_keys > 0) {
                dfs_metric->ObserveWrite(
                    successful_keys, successful_bytes,
                    static_cast<uint64_t>(write_duration_seconds * 1e6));
            }
            for (auto outcome : outcomes) {
                if (outcome != ErrorCode::OK) {
                    dfs_metric->RecordWriteErrors(toString(outcome));
                }
            }
        }
    }

    const auto decision_at = std::chrono::steady_clock::now();
    const bool timed_out =
        expired_before_io ||
        (context->deadline != std::chrono::steady_clock::time_point::max() &&
         decision_at > context->deadline);
    if (client_options_.moonindex && metrics_) {
        auto& metric = metrics_->dfs_metric;
        metric.ObserveMoonIndexWriteStage("queue", queue_us);
        if (timed_out) {
            try {
                metric.moonindex_write_timeouts.inc(
                    {expired_before_io ? "before_io" : "after_dispatch"});
            } catch (...) {
                // A failed observation must not interrupt the revoke.
            }
        }
    }
    const auto overrun_ms =
        timed_out
            ? std::max<int64_t>(
                  0, std::chrono::duration_cast<std::chrono::milliseconds>(
                         decision_at - context->deadline)
                         .count())
            : 0;
    // Preserve physical outcomes before publication expiry overwrites them.
    std::map<ErrorCode, size_t> backend_outcomes;
    if (!expired_before_io && (trace_enabled || timed_out)) {
        for (const auto error : outcomes) ++backend_outcomes[error];
    }
    const auto backend_summary = [&]() {
        std::string summary;
        for (const auto& [error, count] : backend_outcomes) {
            if (!summary.empty()) summary += ",";
            summary += toString(error) + ":" + std::to_string(count);
        }
        return requests.empty() ? std::string("skipped") : summary;
    };
    bool emit_timing = trace_enabled;
    uint64_t suppressed_timeouts = 0;
    if (!trace_enabled && timed_out) {
        // Queue expiry must not consume the diagnostic quota of tasks that
        // entered the backend and may explain why the queue accumulated.
        static DfsLogLimiter expired_timing_limiter;
        static DfsLogLimiter backend_timing_limiter;
        auto& limiter =
            expired_before_io ? expired_timing_limiter : backend_timing_limiter;
        if (auto suppressed = limiter.ShouldLog()) {
            emit_timing = true;
            suppressed_timeouts = *suppressed;
        }
    }
    const auto summary = emit_timing ? backend_summary() : std::string{};
    if (timed_out && emit_timing) {
        LOG(ERROR)
            << "DFS write timing: phase=before_completion, timed_out=true"
            << ", expired_before_io=" << expired_before_io
            << ", keys=" << context->keys.size()
            << ", deadline_ms=" << context->timeout_ms
            << ", deadline_overrun_ms=" << overrun_ms
            << ", total_us=" << elapsed_us_since(context->submission_started)
            << ", buffer_wait_us=" << context->buffer_wait_us
            << ", staging_us=" << context->staging_us
            << ", queue_wait_us=" << queue_us
            << ", identity_us=" << backend_timings.epoch_validate_us
            << ", prepare_us=" << backend_timings.prepare_us
            << ", dfs_write_us=" << backend_timings.io_us
            << ", io_requests=" << backend_timings.io_request_count
            << ", aborted_before_io=" << backend_timings.aborted_before_io
            << ", backend_outcomes=" << summary
            << ", suppressed=" << suppressed_timeouts;
    }
    if (timed_out) {
        // The foreground has already published any successful memory replica.
        // Do not publish a DFS replica whose write missed its deadline; revoke
        // only that replica. When the deadline expired before I/O, no physical
        // write happened at all, so there is nothing to reclaim beyond the
        // allocation the revoke below releases.
        std::fill(outcomes.begin(), outcomes.end(),
                  ErrorCode::DFS_BATCH_PUT_TIMEOUT);
        all_succeeded = false;
        successful_bytes = 0;
    }

    // Physical counters above cover only submitted items. Bring skipped
    // allocations back into the batch for service metrics and one revoke.
    if (outcomes.size() != context->keys.size()) {
        if (auto* metric = GetDfsMetricPtr()) {
            metric->RecordMoonIndexWrites(
                "skipped_slow", context->keys.size() - outcomes.size());
        }
        std::vector<ErrorCode> full(context->keys.size(),
                                    ErrorCode::DFS_SERVICE_UNAVAILABLE);
        for (size_t i = 0; i < active.size(); ++i) {
            full[active[i]] = outcomes[i];
        }
        outcomes.swap(full);
    }
    CompleteAsyncDfsWriteMetrics(context, outcomes);

    // A task that never reached the backend has no I/O latency to observe;
    // recording one would make the direct-IO series look faster than it is.
    if (!requests.empty()) {
        ObserveDirectIo("write", DirectStorageMetricSource(ReplicaType::DFS),
                        all_succeeded, successful_bytes,
                        write_duration_seconds);
    }

    // BatchWrite is synchronous: once it returns, neither the backend nor the
    // local request views use the staging bytes. Release the slot before the
    // completion RPCs so another chunk can stage while PutEnd/PutRevoke runs.
    requests.clear();
    context->slices.clear();
    context->ReleaseStagingBuffer();

    auto writer = context->is_upsert ? nullptr
                                     : metadata_client_->BeginCompletion(
                                           context->keys, context->descriptors,
                                           context->write);
    // Completing a write used to cost one synchronous RPC per key on the same
    // worker that performed the I/O. Send bounded batches instead, so a worker
    // waits on a few round trips rather than hundreds. The batch APIs still
    // return one result per input: one failed key neither revokes its
    // neighbours nor forces already-completed keys to be sent again.
    constexpr size_t kCompletionBatchSize = 128;
    constexpr int kMaxCompletionAttempts = 3;
    static DfsLogLimiter failure_log_limiter;

    // The key was removed or rewritten while this write was in flight.
    // Generation fencing produced its intended outcome: the successor keeps its
    // own state, so retrying cannot help and must not disturb it.
    const auto is_terminal_completion_error = [](ErrorCode error) {
        return error == ErrorCode::OBJECT_NOT_FOUND ||
               error == ErrorCode::INVALID_WRITE ||
               error == ErrorCode::ILLEGAL_CLIENT;
    };

    size_t end_ok = 0, revoke_ok = 0;
    size_t end_terminal = 0, revoke_terminal = 0;
    size_t end_exhausted = 0, revoke_exhausted = 0;
    auto report_exhausted_completion = [&](size_t index, ErrorCode error,
                                           bool revoke) {
        ++(revoke ? revoke_exhausted : end_exhausted);
        if (auto suppressed = failure_log_limiter.ShouldLog()) {
            LOG(ERROR) << "Failed to " << (revoke ? "revoke" : "finalize")
                       << " async DFS write for key " << context->keys[index]
                       << ", error=" << toString(error)
                       << "; the master will reclaim the PROCESSING replica via "
                          "its put-start timeout, suppressed="
                       << *suppressed;
        }
    };

    // One batch RPC carries a single dfs_epoch, so keys of different epochs
    // must not travel in the same request.
    auto for_each_epoch_group = [&](std::vector<size_t> indices, auto&& fn) {
        while (!indices.empty()) {
            const auto epoch =
                context->descriptors[indices.front()].MasterEpoch();
            std::vector<size_t> group;
            std::vector<size_t> rest;
            group.reserve(indices.size());
            rest.reserve(indices.size());
            for (const size_t index : indices) {
                if (context->descriptors[index].MasterEpoch() == epoch) {
                    group.push_back(index);
                } else {
                    rest.push_back(index);
                }
            }
            fn(epoch, group);
            indices = std::move(rest);
        }
    };

    // Retry only the keys whose completion failed transiently. A short response
    // leaves the missing keys unresolved, which is treated as a failure so that
    // every key ends with a definite outcome.
    auto run_completion_batch = [&](const UUID& epoch,
                                    const std::vector<size_t>& indices,
                                    bool revoke) {
        std::vector<size_t> pending = indices;
        for (int attempt = 0;
             attempt < kMaxCompletionAttempts && !pending.empty(); ++attempt) {
            std::vector<ObjectMetaV2> end_metas;
            std::vector<RevokeObjectMetaV2> revoke_metas;
            if (revoke) {
                revoke_metas.reserve(pending.size());
                for (const size_t index : pending) {
                    revoke_metas.push_back(RevokeObjectMetaV2{
                        context->keys[index],
                        context->descriptors[index].AllocationGeneration()});
                }
            } else {
                end_metas.reserve(pending.size());
                for (const size_t index : pending) {
                    end_metas.push_back(ObjectMetaV2{
                        context->keys[index], context->object_checksums[index],
                        context->descriptors[index].AllocationGeneration()});
                }
            }

            const auto rpc_started = std::chrono::steady_clock::now();
            auto reply = revoke ? writer->BatchPutRevokeV2(
                                      revoke_metas, ReplicaType::DFS, epoch)
                                : writer->BatchPutEndV2(
                                      end_metas, ReplicaType::DFS, epoch);
            if (!reply) return;
            auto& results = *reply;
            const auto rpc_elapsed =
                std::chrono::steady_clock::now() - rpc_started;
            if (rpc_elapsed > std::chrono::seconds(1)) {
                static DfsLogLimiter end_limiter;
                static DfsLogLimiter revoke_limiter;
                auto& limiter = revoke ? revoke_limiter : end_limiter;
                if (auto suppressed = limiter.ShouldLog()) {
                    size_t rpc_errors = pending.size() > results.size()
                                            ? pending.size() - results.size()
                                            : 0;
                    std::string first_error = "OK";
                    for (const auto& result : results) {
                        if (!result) {
                            ++rpc_errors;
                            if (first_error == "OK")
                                first_error = toString(result.error());
                        }
                    }
                    if (first_error == "OK" && rpc_errors)
                        first_error = "RPC_FAIL";
                    const bool fenced = std::any_of(
                        pending.begin(), pending.end(), [&](size_t index) {
                            return context->descriptors[index]
                                       .AllocationGeneration() != 0;
                        });
                    LOG(WARNING)
                        << "Slow async DFS bucket "
                        << (revoke ? "BatchPutRevokeV2" : "BatchPutEndV2")
                        << ": elapsed_ms="
                        << std::chrono::duration_cast<
                               std::chrono::milliseconds>(rpc_elapsed)
                               .count()
                        << ", keys=" << pending.size()
                        << ", protocol=" << (fenced ? "V2" : "classic")
                        << ", errors=" << rpc_errors
                        << ", first_error=" << first_error
                        << ", attempt=" << attempt + 1
                        << ", suppressed=" << *suppressed;
                }
            }

            const bool last_attempt = attempt + 1 == kMaxCompletionAttempts;
            std::vector<size_t> retry;
            retry.reserve(pending.size());
            for (size_t i = 0; i < pending.size(); ++i) {
                const size_t index = pending[i];
                const auto error =
                    i < results.size()
                        ? (results[i] ? ErrorCode::OK : results[i].error())
                        : ErrorCode::RPC_FAIL;
                if (error == ErrorCode::OK) {
                    ++(revoke ? revoke_ok : end_ok);
                    continue;
                }
                if (is_terminal_completion_error(error)) {
                    ++(revoke ? revoke_terminal : end_terminal);
                    VLOG(1) << "Async DFS " << (revoke ? "revoke" : "completion")
                            << " for key " << context->keys[index]
                            << " was superseded, error=" << toString(error);
                } else if (last_attempt) {
                    report_exhausted_completion(index, error, revoke);
                } else {
                    retry.push_back(index);
                }
            }
            pending = std::move(retry);
        }
    };

    const auto completion_started = std::chrono::steady_clock::now();
    for (size_t begin = 0; begin < outcomes.size();
         begin += kCompletionBatchSize) {
        const size_t end =
            std::min(begin + kCompletionBatchSize, outcomes.size());
        std::vector<size_t> end_indices;
        std::vector<size_t> revoke_indices;
        end_indices.reserve(end - begin);
        revoke_indices.reserve(end - begin);
        for (size_t i = begin; i < end; ++i) {
            if (outcomes[i] == ErrorCode::OK) {
                end_indices.push_back(i);
            } else {
                if (auto suppressed = failure_log_limiter.ShouldLog()) {
                    LOG(ERROR) << "Async DFS write failed for key "
                               << context->keys[i] << ", error="
                               << toString(outcomes[i])
                               << "; revoking the DFS replica"
                               << ", suppressed=" << *suppressed;
                }
                revoke_indices.push_back(i);
            }
        }

        if (context->is_upsert) {
            // The batch upsert forms act on ReplicaType::ALL, so they cannot
            // carry the DFS-only intent of this path. Upsert stays per key.
            auto complete_upsert = [&](const std::vector<size_t>& indices,
                                       bool revoke) {
                for (const size_t index : indices) {
                    const auto& descriptor = context->descriptors[index];
                    tl::expected<void, ErrorCode> completion =
                        tl::make_unexpected(ErrorCode::RPC_FAIL);
                    for (int attempt = 0; attempt < kMaxCompletionAttempts;
                         ++attempt) {
                        completion =
                            revoke
                                ? master_client_.UpsertRevoke(
                                      context->keys[index], ReplicaType::DFS,
                                      descriptor.MasterEpoch())
                                : master_client_.UpsertEnd(
                                      ObjectMeta{context->keys[index],
                                                 context->object_checksums[index]},
                                      ReplicaType::DFS,
                                      descriptor.MasterEpoch());
                        if (completion ||
                            is_terminal_completion_error(completion.error())) {
                            break;
                        }
                    }
                    if (completion) {
                        ++(revoke ? revoke_ok : end_ok);
                    } else if (is_terminal_completion_error(
                                   completion.error())) {
                        ++(revoke ? revoke_terminal : end_terminal);
                    } else {
                        report_exhausted_completion(index, completion.error(),
                                                    revoke);
                    }
                }
            };
            complete_upsert(end_indices, false);
            complete_upsert(revoke_indices, true);
        } else {
            for_each_epoch_group(
                std::move(end_indices),
                [&](const UUID& epoch, const std::vector<size_t>& group) {
                    run_completion_batch(epoch, group, false);
                });
            for_each_epoch_group(
                std::move(revoke_indices),
                [&](const UUID& epoch, const std::vector<size_t>& group) {
                    run_completion_batch(epoch, group, true);
                });
        }
    }

    // Reply processing may outlive this worker. Retain only the trace
    // snapshot, never the staging context, Client, or stack references.
    StoreMetadataClient::OnFinish timing;
    if (emit_timing) {
        timing = [count = context->keys.size(),
                  timeout_ms = context->timeout_ms,
                  buffer_wait_us = context->buffer_wait_us,
                  staging_us = context->staging_us,
                  submission_started = context->submission_started,
                  queued = context->enqueued_at, queue_us, completion_started,
                  end_terminal, revoke_terminal, backend_timings, summary,
                  expired_before_io, timed_out, overrun_ms,
                  suppressed_timeouts](auto finished, size_t end_ok,
                                       size_t revoke_ok, size_t end_exhausted,
                                       size_t revoke_exhausted) {
            const auto elapsed = [finished](auto start) {
                using namespace std::chrono;
                return duration_cast<microseconds>(finished - start).count();
            };
            const auto completion_us = elapsed(completion_started);
            const auto total_us = elapsed(submission_started);
            const auto tick =
                std::chrono::duration_cast<std::chrono::nanoseconds>(
                    queued.time_since_epoch());
            const auto finish_us = elapsed(queued);
            LOG_IF(INFO, !timed_out)
                << "DFS write timing: keys=" << count
                << ", timed_out=false, deadline_ms=" << timeout_ms
                << ", total_us=" << total_us
                << ", buffer_wait_us=" << buffer_wait_us
                << ", staging_us=" << staging_us
                << ", queue_wait_us=" << queue_us
                << ", identity_us=" << backend_timings.epoch_validate_us
                << ", prepare_us=" << backend_timings.prepare_us
                << ", dfs_write_us=" << backend_timings.io_us
                << ", backend_outcomes=" << summary
                << ", completion_us=" << completion_us << ", end_ok=" << end_ok
                << ", revoke_ok=" << revoke_ok
                << ", end_terminal=" << end_terminal
                << ", revoke_terminal=" << revoke_terminal
                << ", end_exhausted=" << end_exhausted
                << ", revoke_exhausted=" << revoke_exhausted
                << ", enqueued_ns=" << tick.count()
                << ", enqueue_to_completion_us=" << finish_us
                << ", io_requests=" << backend_timings.io_request_count;
            LOG_IF(ERROR, timed_out)
                << "DFS write timing: error=DFS_BATCH_PUT_TIMEOUT, keys="
                << count << ", deadline_ms=" << timeout_ms
                << ", deadline_overrun_ms=" << overrun_ms
                << ", expired_before_io=" << expired_before_io
                << ", total_us=" << total_us
                << ", buffer_wait_us=" << buffer_wait_us
                << ", staging_us=" << staging_us
                << ", queue_wait_us=" << queue_us
                << ", identity_us=" << backend_timings.epoch_validate_us
                << ", prepare_us=" << backend_timings.prepare_us
                << ", dfs_write_us=" << backend_timings.io_us
                << ", backend_outcomes=" << summary
                << ", completion_us=" << completion_us << ", end_ok=" << end_ok
                << ", revoke_ok=" << revoke_ok
                << ", end_terminal=" << end_terminal
                << ", revoke_terminal=" << revoke_terminal
                << ", end_exhausted=" << end_exhausted
                << ", revoke_exhausted=" << revoke_exhausted
                << ", suppressed=" << suppressed_timeouts
                << ", enqueued_ns=" << tick.count()
                << ", enqueue_to_completion_us=" << finish_us
                << ", io_requests=" << backend_timings.io_request_count;
        };
    }
    if (writer) {
        if (context->write && writer->FinishAsync(timing)) return;
        writer->Finish(end_ok, revoke_ok, end_exhausted, revoke_exhausted);
    }
    if (timing) {
        timing(std::chrono::steady_clock::now(), end_ok, revoke_ok,
               end_exhausted, revoke_exhausted);
    }
}

void Client::DrainAsyncDfsWrites() {
    dfs_writes_shutting_down_.store(true, std::memory_order_release);
    std::unique_lock<std::mutex> lock(dfs_inflight_mutex_);
    // Wait for tasks that still use master_client_ / dfs_storage_backend_ so
    // they cannot outlive the Client and access freed state.
    dfs_inflight_cv_.wait(lock, [this] { return dfs_inflight_writes_ == 0; });
}

tl::expected<DfsBucketSnapshotResponse, ErrorCode>
Client::GetDfsBucketSnapshot(const UUID& last_epoch, uint64_t last_version) {
    return master_client_.GetDfsBucketSnapshot(client_id_, last_epoch,
                                                last_version);
}

void Client::SetDfsWriteChunkSize(size_t chunk_size) {
    dfs_write_chunk_size_ = chunk_size;
}

void Client::SetDfsWriteAlignment(size_t alignment) {
    if (alignment != 0) {
        dfs_write_alignment_ = alignment;
    }
}

void Client::SetUnifiedDfsBuffer(
    std::shared_ptr<ClientBufferAllocator> allocator, size_t capacity) {
    unified_buffer_allocator_ = std::move(allocator);
    unified_buffer_capacity_ = capacity;
    if (!unified_buffer_allocator_ || unified_buffer_capacity_ == 0) return;
    if (!unified_buffer_log_running_.exchange(true)) {
        unified_buffer_log_thread_ =
            std::thread(&Client::LogUnifiedDfsBufferUsage, this);
    }
}

void Client::LogUnifiedDfsBufferUsage() {
    std::unique_lock<std::mutex> lock(unified_buffer_log_mutex_);
    while (unified_buffer_log_running_.load(std::memory_order_acquire)) {
        unified_buffer_log_cv_.wait_for(
            lock, std::chrono::seconds(5), [this] {
                return !unified_buffer_log_running_.load(
                    std::memory_order_acquire);
            });
        if (!unified_buffer_log_running_.load(std::memory_order_acquire)) {
            break;
        }
        const auto allocator = unified_buffer_allocator_;
        const auto tracker = allocator ? allocator->usage_tracker() : nullptr;
        const auto snapshot = tracker ? tracker->Snapshot()
                                      : DfsBufferUsageSnapshot{};
        const double capacity = static_cast<double>(unified_buffer_capacity_);
        const auto utilization = [capacity](uint64_t bytes) {
            return capacity == 0.0 ? 0.0 : bytes * 100.0 / capacity;
        };
        size_t write_backlog = 0;
        {
            std::lock_guard<std::mutex> inflight_lock(dfs_inflight_mutex_);
            write_backlog = dfs_inflight_writes_;
        }
        if (metrics_) {
            metrics_->unified_buffer_metric.capacity_bytes.update(
                static_cast<int64_t>(unified_buffer_capacity_));
            metrics_->unified_buffer_metric.read_bytes.update(
                static_cast<int64_t>(snapshot.read_bytes));
            metrics_->unified_buffer_metric.prefetch_bytes.update(
                static_cast<int64_t>(snapshot.prefetch_bytes));
            metrics_->unified_buffer_metric.write_bytes.update(
                static_cast<int64_t>(snapshot.write_bytes));
            metrics_->unified_buffer_metric.total_bytes.update(
                static_cast<int64_t>(snapshot.total_bytes));
            metrics_->unified_buffer_metric.peak_total_bytes.update(
                static_cast<int64_t>(snapshot.peak_total_bytes));
            metrics_->unified_buffer_metric.write_backlog.update(
                static_cast<int64_t>(write_backlog));
        }
        if (!dfs_read_trace_enabled()) continue;
        LOG(INFO) << "action=dfs_unified_buffer_usage scope=process"
                  << " cap=" << unified_buffer_capacity_
                  << " rd=" << snapshot.read_bytes
                  << " pf=" << snapshot.prefetch_bytes
                  << " wr=" << snapshot.write_bytes
                  << " total=" << snapshot.total_bytes
                  << " rd_util=" << std::fixed << std::setprecision(1)
                  << utilization(snapshot.read_bytes) << "%"
                  << " pf_util=" << utilization(snapshot.prefetch_bytes) << "%"
                  << " wr_util=" << utilization(snapshot.write_bytes) << "%"
                  << " total_util=" << utilization(snapshot.total_bytes) << "%"
                  << " peak=" << snapshot.peak_total_bytes
                  << " peak_util="
                  << utilization(snapshot.peak_total_bytes) << "%"
                  << " wr_backlog=" << write_backlog;
    }
}

void Client::SetDfsBatchTimeoutFixedMs(uint64_t timeout_ms) {
    const uint64_t old_timeout_ms = dfs_batch_timeout_fixed_ms_.exchange(
        timeout_ms, std::memory_order_acq_rel);
    if (dfs_storage_backend_) {
        dfs_storage_backend_->SetBatchTimeoutFixedMs(timeout_ms);
    }
    if (old_timeout_ms != timeout_ms) {
        LOG(INFO) << "Updated DFS batch timeout fixed budget from "
                  << old_timeout_ms << "ms to " << timeout_ms << "ms";
    }
}

tl::expected<std::string, ErrorCode> Client::FetchDfsRootIdentity() {
    auto config = master_client_.GetStorageConfig();
    if (!config) return tl::make_unexpected(config.error());
    if (config->dfs_root_identity.empty()) {
        return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
    }
    return config->dfs_root_identity;
}

void Client::StopDfsWritesAndBufferLogging() {
    // Stop accepting new asynchronous DFS writes before draining tasks already
    // submitted. Their BufferHandles retain the unified allocator.
    unified_buffer_log_running_.store(false, std::memory_order_release);
    unified_buffer_log_cv_.notify_all();
    if (unified_buffer_log_thread_.joinable()) {
        unified_buffer_log_thread_.join();
    }
    if (unified_buffer_allocator_) {
        unified_buffer_allocator_->ShutdownAllocationWaiters();
    }
    // They report their result through master_client_ and write through
    // dfs_storage_backend_, so they must not outlive this object.
    DrainAsyncDfsWrites();
    write_thread_pool_.stop();
    metadata_client_->DrainBackground();
    StopServiceMetricsReporter();
}

}  // namespace mooncake
