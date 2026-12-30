#pragma once

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <chrono>
#include <iomanip>
#include <mutex>
#include <optional>
#include <sstream>
#include <string_view>
#include <thread>
#include <unordered_set>
#include <vector>
#include <ylt/metric/counter.hpp>
#include <ylt/metric/histogram.hpp>
#include <ylt/metric/summary.hpp>
#include "allocator_metric.h"
#include "hybrid_metric.h"
#include "service_metrics.h"
#include "utils.h"
#include "master_heartbeat_metric.h"
#include "common/byte_size.h"

namespace mooncake {

// latency bucket is in microsecond
// Tuned for RDMA: fine-grained in <1ms, with ms-scale tail up to 1s
const std::vector<double> kLatencyBucket = {
    // sub-ms to 1ms region
    50, 75, 125, 150, 200, 250, 300, 400, 500, 750, 1000,
    // ms-level tail for batch/occasional spikes
    1500, 2000, 3000, 5000, 7000, 15000, 20000,
    // safeguards for long tails
    50000, 100000, 200000, 500000, 1000000, 2000000, 5000000, 10000000,
    20000000};

const std::vector<double> kStorageLatencySecondsBucket = {
    kL4ReadLatencySecondsBuckets.begin(), kL4ReadLatencySecondsBuckets.end()};

static inline std::string get_env_or_default(
    const char* env_var, const std::string& default_val = "") {
    const char* val = getenv(env_var);
    return val ? val : default_val;
}

// In production mode, more labels are needed for monitoring and troubleshooting
// Static labels include but are not limited to machine address, cluster name,
// etc. These labels remain constant during the lifetime of the application
// Merge static labels with dynamic labels
const std::map<std::string, std::string> merge_labels(
    const std::map<std::string, std::string>& labels);

inline std::string format_metric_rate(double value, const char* suffix) {
    const double KB = 1024.0;
    const double MB = KB * 1024.0;
    const double GB = MB * 1024.0;
    const double TB = GB * 1024.0;

    std::ostringstream oss;
    oss << std::fixed << std::setprecision(2);
    if (value >= TB) {
        oss << value / TB << " T" << suffix;
    } else if (value >= GB) {
        oss << value / GB << " G" << suffix;
    } else if (value >= MB) {
        oss << value / MB << " M" << suffix;
    } else if (value >= KB) {
        oss << value / KB << " K" << suffix;
    } else {
        oss << value << " " << suffix;
    }
    return oss.str();
}

inline std::string format_metric_bandwidth(uint64_t total_bytes,
                                           double elapsed_seconds) {
    return format_metric_rate(total_bytes / elapsed_seconds, "B/s");
}

inline uint64_t elapsed_us_since(
    std::chrono::steady_clock::time_point start_time) {
    return static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now() - start_time)
            .count());
}

template <typename Result, typename Operation, typename SuccessFn,
          typename ObserveFn>
Result execute_timed_operation(Operation&& operation, SuccessFn&& success_fn,
                               ObserveFn&& observe_fn) {
    const auto start_time = std::chrono::steady_clock::now();
    Result result = std::forward<Operation>(operation)();
    if (std::forward<SuccessFn>(success_fn)(result)) {
        std::forward<ObserveFn>(observe_fn)(elapsed_us_since(start_time),
                                            result);
    }
    return result;
}

enum class TransferOperationKind { kRead, kWrite };

struct TransferMetric {
    TransferMetric(std::map<std::string, std::string> labels = {})
        : total_read_bytes("mooncake_transfer_read_bytes", "Total bytes read",
                           labels),
          total_write_bytes("mooncake_transfer_write_bytes",
                            "Total bytes written", labels),
          batch_put_latency_us("mooncake_transfer_batch_put_latency",
                               "Batch Put transfer latency (us)",
                               kLatencyBucket, labels),
          batch_get_latency_us("mooncake_transfer_batch_get_latency",
                               "Batch Get transfer latency (us)",
                               kLatencyBucket, labels),
          get_latency_us("mooncake_transfer_get_latency",
                         "Get transfer latency (us)", kLatencyBucket, labels),
          put_latency_us("mooncake_transfer_put_latency",
                         "Put transfer latency (us)", kLatencyBucket, labels),
          start_time_(std::chrono::steady_clock::now()) {}

    ylt::metric::counter_t total_read_bytes;
    ylt::metric::counter_t total_write_bytes;
    ylt::metric::histogram_t batch_put_latency_us;
    ylt::metric::histogram_t batch_get_latency_us;
    ylt::metric::histogram_t get_latency_us;
    ylt::metric::histogram_t put_latency_us;

    void serialize(std::string& str) {
        total_read_bytes.serialize(str);
        total_write_bytes.serialize(str);
        batch_put_latency_us.serialize(str);
        batch_get_latency_us.serialize(str);
        get_latency_us.serialize(str);
        put_latency_us.serialize(str);
    }

    std::string summary_metrics(bool include_bandwidth = true) {
        std::stringstream ss;
        ss << "=== Transfer Metrics Summary ===\n";

        // Bytes transferred
        auto read_bytes = total_read_bytes.value();
        auto write_bytes = total_write_bytes.value();
        ss << "Total Read: " << byte_size_to_string(read_bytes) << "\n";
        ss << "Total Write: " << byte_size_to_string(write_bytes) << "\n";
        if (include_bandwidth) {
            ss << "Average Read Throughput: "
               << format_metric_bandwidth(read_bytes, elapsed_seconds())
               << "\n";
            ss << "Average Write Throughput: "
               << format_metric_bandwidth(write_bytes, elapsed_seconds())
               << "\n";
        }

        // Latency summaries
        ss << "\n=== Latency Summary (microseconds) ===\n";
        ss << "Get: " << format_latency_summary(get_latency_us) << "\n";
        ss << "Put: " << format_latency_summary(put_latency_us) << "\n";
        ss << "Batch Get: " << format_latency_summary(batch_get_latency_us)
           << "\n";
        ss << "Batch Put: " << format_latency_summary(batch_put_latency_us)
           << "\n";

        return ss.str();
    }

   private:
    std::chrono::steady_clock::time_point start_time_;

    double elapsed_seconds() const {
        const auto elapsed = std::chrono::duration<double>(
            std::chrono::steady_clock::now() - start_time_);
        return std::max(elapsed.count(), 1e-9);
    }

    std::string format_latency_summary(ylt::metric::histogram_t& hist) {
        // Access the internal sum and bucket counts
        auto sum_ptr =
            const_cast<ylt::metric::histogram_t&>(hist).get_bucket_counts();
        if (sum_ptr.empty()) {
            return "No data";
        }

        // Calculate total count from all buckets
        int64_t total_count = 0;
        for (auto& bucket : sum_ptr) {
            total_count += bucket->value();
        }

        if (total_count == 0) {
            return "No data";
        }

        // Get sum from the histogram's internal sum gauge
        // Note: We need to access the private sum_ member, which requires
        // friendship or reflection For now, let's use a simpler approach
        // showing just count
        std::stringstream ss;
        ss << "count=" << total_count;

        // Find P95
        int64_t p95_target = (total_count * 95) / 100;
        int64_t cumulative = 0;
        double p95_bucket = 0;

        for (size_t i = 0; i < sum_ptr.size() && i < kLatencyBucket.size();
             i++) {
            cumulative += sum_ptr[i]->value();
            if (cumulative >= p95_target && p95_bucket == 0) {
                p95_bucket = kLatencyBucket[i];
                break;
            }
        }

        if (p95_bucket > 0) {
            ss << ", p95<" << p95_bucket << "μs";
        }

        // Find max bucket (highest bucket with data)
        double max_bucket = 0;
        for (size_t i = sum_ptr.size(); i > 0; i--) {
            size_t idx = i - 1;
            if (idx < kLatencyBucket.size() && sum_ptr[idx]->value() > 0) {
                max_bucket = kLatencyBucket[idx];
                break;
            }
        }

        if (max_bucket > 0) {
            ss << ", max<" << max_bucket << "μs";
        }

        return ss.str();
    }
};

struct MasterClientMetric {
    std::array<std::string, 1> rpc_names = {"rpc_name"};

    MasterClientMetric(std::map<std::string, std::string> labels = {})
        : rpc_count("mooncake_client_rpc_count",
                    "Total number of RPC calls made by the client", labels,
                    rpc_names),
          rpc_latency("mooncake_client_rpc_latency",
                      "Latency of RPC calls made by the client (in us)",
                      kLatencyBucket, labels, rpc_names) {}

    ylt::metric::hybrid_counter_1t rpc_count;
    ylt::metric::hybrid_histogram_1t rpc_latency;
    void serialize(std::string& str) {
        rpc_count.serialize(str);
        rpc_latency.serialize(str);
    }

    std::string summary_metrics() {
        std::stringstream ss;
        ss << "=== RPC Metrics Summary ===\n";

        // For dynamic metrics, we need to check if there are any labels with
        // data
        if (rpc_count.label_value_count() == 0) {
            ss << "No RPC calls recorded\n";
            return ss.str();
        }

        // A shared client can call both Master and MoonIndex. Use the same
        // method labels for the text summary and the Prometheus snapshot.
        const auto bucket_counts = rpc_latency.get_bucket_counts();
        bool found_any = false;
        for (const auto& entry : rpc_count.copy()) {
            const auto& label_array = entry->label;
            const auto& rpc_name = label_array.front();
            int64_t total_count = 0;
            for (auto& bucket : bucket_counts) {
                total_count += bucket->value(label_array);
            }

            // Skip RPCs with zero count
            if (total_count == 0) continue;

            found_any = true;
            ss << rpc_name << ": count=" << total_count;

            // Find P95
            const auto p95_target = total_count - total_count / 20;
            int64_t cumulative = 0;
            double p95_bucket = 0;

            for (size_t i = 0;
                 i < bucket_counts.size() && i < kLatencyBucket.size(); i++) {
                cumulative += bucket_counts[i]->value(label_array);
                if (cumulative >= p95_target && p95_bucket == 0) {
                    p95_bucket = kLatencyBucket[i];
                    break;
                }
            }

            if (p95_bucket > 0) {
                ss << ", p95<" << p95_bucket << "μs";
            }

            // Find max bucket (highest bucket with data)
            double max_bucket = 0;
            for (size_t i = bucket_counts.size(); i > 0; i--) {
                size_t idx = i - 1;
                if (idx < kLatencyBucket.size() &&
                    bucket_counts[idx]->value(label_array) > 0) {
                    max_bucket = kLatencyBucket[idx];
                    break;
                }
            }

            if (max_bucket > 0) {
                ss << ", max<" << max_bucket << "μs";
            }

            ss << "\n";
        }

        if (!found_any) {
            ss << "No RPC calls recorded\n";
        }

        return ss.str();
    }
};

struct TransferOperationMetric {
    std::array<std::string, 1> op_names = {"op_name"};

    explicit TransferOperationMetric(
        std::map<std::string, std::string> labels = {})
        : read_op_count("mooncake_transfer_read_operation_count",
                        "Total read operations by interface type", labels,
                        op_names),
          read_op_bytes("mooncake_transfer_read_operation_bytes",
                        "Total read bytes by interface type", labels, op_names),
          read_op_latency_us("mooncake_transfer_read_operation_latency",
                             "Read operation latency by interface type (us)",
                             kLatencyBucket, labels, op_names),
          write_op_count("mooncake_transfer_write_operation_count",
                         "Total write operations by interface type", labels,
                         op_names),
          write_op_bytes("mooncake_transfer_write_operation_bytes",
                         "Total write bytes by interface type", labels,
                         op_names),
          write_op_latency_us("mooncake_transfer_write_operation_latency",
                              "Write operation latency by interface type (us)",
                              kLatencyBucket, labels, op_names) {}

    ylt::metric::hybrid_counter_1t read_op_count;
    ylt::metric::hybrid_counter_1t read_op_bytes;
    ylt::metric::hybrid_histogram_1t read_op_latency_us;
    ylt::metric::hybrid_counter_1t write_op_count;
    ylt::metric::hybrid_counter_1t write_op_bytes;
    ylt::metric::hybrid_histogram_1t write_op_latency_us;

    void Observe(TransferOperationKind kind, const std::string& op_name,
                 uint64_t bytes, uint64_t latency_us) {
        const std::array<std::string, 1> label = {op_name};
        {
            std::lock_guard<std::mutex> lock(observed_ops_mutex_);
            if (kind == TransferOperationKind::kRead) {
                observed_read_ops_.insert(op_name);
            } else {
                observed_write_ops_.insert(op_name);
            }
        }

        if (kind == TransferOperationKind::kRead) {
            read_op_count.inc(label);
            read_op_bytes.inc(label, bytes);
            read_op_latency_us.observe(label, latency_us);
        } else {
            write_op_count.inc(label);
            write_op_bytes.inc(label, bytes);
            write_op_latency_us.observe(label, latency_us);
        }
    }

    void serialize(std::string& str) {
        read_op_count.serialize(str);
        read_op_bytes.serialize(str);
        read_op_latency_us.serialize(str);
        write_op_count.serialize(str);
        write_op_bytes.serialize(str);
        write_op_latency_us.serialize(str);
    }

    std::string summary_metrics() {
        std::stringstream ss;
        ss << "=== Interface Operation Metrics Summary ===\n";
        ss << format_operation_group_summary(
                  "Read Interfaces", snapshot_operations(observed_read_ops_),
                  read_op_count, read_op_bytes, read_op_latency_us)
           << "\n";
        ss << format_operation_group_summary(
            "Write Interfaces", snapshot_operations(observed_write_ops_),
            write_op_count, write_op_bytes, write_op_latency_us);
        return ss.str();
    }

   private:
    std::mutex observed_ops_mutex_;
    std::unordered_set<std::string> observed_read_ops_;
    std::unordered_set<std::string> observed_write_ops_;

    std::vector<std::string> snapshot_operations(
        const std::unordered_set<std::string>& source) {
        std::lock_guard<std::mutex> lock(observed_ops_mutex_);
        std::vector<std::string> ops(source.begin(), source.end());
        std::sort(ops.begin(), ops.end());
        return ops;
    }

    std::string format_operation_group_summary(
        const std::string& group_name, const std::vector<std::string>& ops,
        ylt::metric::hybrid_counter_1t& op_count,
        ylt::metric::hybrid_counter_1t& op_bytes,
        ylt::metric::hybrid_histogram_1t& op_latency_us) {
        std::stringstream ss;
        ss << group_name << ":\n";
        if (ops.empty()) {
            ss << "No data";
            return ss.str();
        }

        auto bucket_counts = op_latency_us.get_bucket_counts();
        bool found_any = false;
        for (const auto& op_name : ops) {
            const std::array<std::string, 1> label = {op_name};
            const int64_t total_count = op_count.value(label);
            if (total_count == 0) {
                continue;
            }

            found_any = true;
            ss << op_name << ": count=" << total_count << ", bytes="
               << byte_size_to_string(
                      static_cast<uint64_t>(op_bytes.value(label)));

            int64_t p95_target = (total_count * 95) / 100;
            int64_t cumulative = 0;
            double p95_bucket = 0;
            for (size_t i = 0;
                 i < bucket_counts.size() && i < kLatencyBucket.size(); ++i) {
                cumulative += bucket_counts[i]->value(label);
                if (cumulative >= p95_target && p95_bucket == 0) {
                    p95_bucket = kLatencyBucket[i];
                    break;
                }
            }
            if (p95_bucket > 0) {
                ss << ", p95<" << p95_bucket << "μs";
            }

            double max_bucket = 0;
            for (size_t i = bucket_counts.size(); i > 0; --i) {
                const size_t idx = i - 1;
                if (idx < kLatencyBucket.size() &&
                    bucket_counts[idx]->value(label) > 0) {
                    max_bucket = kLatencyBucket[idx];
                    break;
                }
            }
            if (max_bucket > 0) {
                ss << ", max<" << max_bucket << "μs";
            }
            ss << "\n";
        }

        if (!found_any) {
            ss << "No data";
        }
        return ss.str();
    }
};

struct DirectStorageMetric {
    std::array<std::string, 2> access_labels = {"source", "result"};
    std::array<std::string, 1> cache_labels = {"result"};
    std::array<std::string, 1> eviction_labels = {"reason"};
    std::array<std::string, 3> io_labels = {"operation", "source", "result"};
    std::array<std::string, 2> l4_read_labels = {"mode", "result"};
    std::array<std::string, 1> l4_restore_labels = {"mode"};
    explicit DirectStorageMetric(std::map<std::string, std::string> labels = {})
        : access_total("mooncake_direct_access_total",
                       "Direct logical object accesses by selected source",
                       labels, access_labels),
          access_bytes_total(
              "mooncake_direct_access_bytes_total",
              "Direct logical object access payload bytes by selected source",
              labels, access_labels),
          session_cache_access_total(
              "mooncake_direct_session_cache_access_total",
              "Get-session object cache lookups", labels, cache_labels),
          session_cache_evictions_total(
              "mooncake_direct_session_cache_evictions_total",
              "Get-session object cache evictions", labels, eviction_labels),
          io_operations_total("mooncake_direct_io_operations_total",
                              "Direct storage I/O operations", labels,
                              io_labels),
          io_bytes_total("mooncake_direct_io_bytes_total",
                         "Direct storage I/O payload bytes", labels, io_labels),
          io_duration_seconds(
              "mooncake_direct_io_duration_seconds",
              "Direct storage I/O wall-clock duration in seconds",
              kStorageLatencySecondsBucket, labels, io_labels),
          prefetched_tokens_total("mooncake_prefetched_tokens_total",
                                  "Total prompt tokens successfully prefetched "
                                  "by the direct linker",
                                  labels),
          l4_read_operations_total(
              "mooncake_l4_read_operations_total",
              "DFS BatchGet calls by prefetch or on-demand mode", labels,
              l4_read_labels),
          l4_read_bytes_total(
              "mooncake_l4_read_bytes_total",
              "Successfully read DFS bytes by prefetch or on-demand mode",
              labels, l4_read_labels),
          l4_read_duration_seconds(
              "mooncake_l4_read_duration_seconds",
              "DFS BatchGet duration in seconds by prefetch or on-demand mode",
              kStorageLatencySecondsBucket, labels, l4_read_labels),
          l4_restore_ranges_total("mooncake_l4_restore_ranges_total",
                                  "Successfully restored DFS ranges by "
                                  "prefetched or on-demand mode",
                                  labels, l4_restore_labels),
          l4_restore_bytes_total("mooncake_l4_restore_bytes_total",
                                 "Successfully restored DFS payload bytes by "
                                 "prefetched or on-demand mode",
                                 labels, l4_restore_labels) {}

    ylt::metric::hybrid_counter_2t access_total;
    ylt::metric::hybrid_counter_2t access_bytes_total;
    ylt::metric::hybrid_counter_1t session_cache_access_total;
    ylt::metric::hybrid_counter_1t session_cache_evictions_total;
    ylt::metric::hybrid_counter_3t io_operations_total;
    ylt::metric::hybrid_counter_3t io_bytes_total;
    ylt::metric::hybrid_histogram_3d io_duration_seconds;
    ylt::metric::counter_t prefetched_tokens_total;
    ylt::metric::hybrid_counter_2t l4_read_operations_total;
    ylt::metric::hybrid_counter_2t l4_read_bytes_total;
    ylt::metric::hybrid_histogram_2d l4_read_duration_seconds;
    ylt::metric::hybrid_counter_1t l4_restore_ranges_total;
    ylt::metric::hybrid_counter_1t l4_restore_bytes_total;

    void ObserveL4Read(bool prefetch, bool success, uint64_t bytes,
                       double duration_seconds) {
        const std::array<std::string, 2> label = {
            prefetch ? "prefetch" : "on_demand",
            success ? "success" : "failure"};
        l4_read_operations_total.inc(label);
        l4_read_bytes_total.inc(label, bytes);
        l4_read_duration_seconds.observe(label, duration_seconds);
    }

    void ObserveL4Restore(bool prefetched, uint64_t ranges, uint64_t bytes) {
        const std::array<std::string, 1> label = {prefetched ? "prefetched"
                                                             : "on_demand"};
        l4_restore_ranges_total.inc(label, ranges);
        l4_restore_bytes_total.inc(label, bytes);
    }
    void ObserveAccess(const std::string& source, bool success,
                       uint64_t bytes) {
        const std::array<std::string, 2> label = {
            source, success ? "success" : "failure"};
        access_total.inc(label);
        access_bytes_total.inc(label, bytes);
    }

    void ObservePrefetchedTokens(uint64_t tokens) {
        prefetched_tokens_total.inc(tokens);
    }

    void ObserveSessionCache(bool hit) {
        session_cache_access_total.inc({hit ? "hit" : "miss"});
    }

    void ObserveSessionCacheEviction() {
        session_cache_evictions_total.inc({"session_missing"});
    }

    void ObserveIo(const std::string& operation, const std::string& source,
                   bool success, uint64_t bytes, double duration_seconds) {
        const std::array<std::string, 3> label = {
            operation, source, success ? "success" : "failure"};
        io_operations_total.inc(label);
        io_bytes_total.inc(label, bytes);
        io_duration_seconds.observe(label, duration_seconds);
    }

    void serialize(std::string& str) {
        prefetched_tokens_total.serialize(str);
        l4_read_operations_total.serialize(str);
        l4_read_bytes_total.serialize(str);
        l4_read_duration_seconds.serialize(str);
        l4_restore_ranges_total.serialize(str);
        l4_restore_bytes_total.serialize(str);
        access_total.serialize(str);
        access_bytes_total.serialize(str);
        session_cache_access_total.serialize(str);
        session_cache_evictions_total.serialize(str);
        io_operations_total.serialize(str);
        io_bytes_total.serialize(str);
        io_duration_seconds.serialize(str);
    }
};

// SSD latency bucket: microseconds, tuned for SSD/network storage
// Range: 50us (high-end NVMe) to 30s (3fs/nfs large object batch writes)
inline const std::vector<double> kSsdLatencyBucket = {
    50,       100,     200,                      // <200us (high-end NVMe)
    500,      1000,    2000,    5000,    10000,  // 500us - 10ms
    20000,    50000,   100000,  200000,          // 10ms - 200ms
    500000,   1000000, 2000000, 5000000,         // 500ms - 5s
    10000000, 30000000                           // 10s - 30s (3fs/nfs)
};

struct SsdMetric {
    SsdMetric(std::map<std::string, std::string> labels = {})
        : ssd_read_bytes("mooncake_ssd_read_bytes_total",
                         "Total bytes read from SSD", labels),
          ssd_write_bytes("mooncake_ssd_write_bytes_total",
                          "Total bytes written to SSD", labels),
          ssd_read_ops("mooncake_ssd_read_ops_total",
                       "Total number of SSD read operations (key count)",
                       labels),
          ssd_write_ops("mooncake_ssd_write_ops_total",
                        "Total number of SSD write operations (key count)",
                        labels),
          ssd_read_latency_us("mooncake_ssd_read_latency_us",
                              "SSD BatchLoad latency per batch (us)",
                              kSsdLatencyBucket, labels),
          ssd_write_latency_us("mooncake_ssd_write_latency_us",
                               "SSD BatchOffload latency per batch (us)",
                               kSsdLatencyBucket, labels),
          ssd_total_bytes("mooncake_ssd_total_bytes_total",
                          "Total bytes read and written to SSD", labels),
          ssd_total_ops("mooncake_ssd_total_ops_total",
                        "Total number of SSD operations (key count)", labels),
          ssd_total_latency_us("mooncake_ssd_total_latency_us",
                               "SSD total latency per batch (us)",
                               kSsdLatencyBucket, labels),
          ssd_read_latency_summary("mooncake_ssd_read_latency_summary_us",
                                   "SSD read latency quantiles (us)",
                                   {0.5, 0.9, 0.99}, labels),
          ssd_write_latency_summary("mooncake_ssd_write_latency_summary_us",
                                    "SSD write latency quantiles (us)",
                                    {0.5, 0.9, 0.99}, labels),
          ssd_total_latency_summary("mooncake_ssd_total_latency_summary_us",
                                    "SSD total latency quantiles (us)",
                                    {0.5, 0.9, 0.99}, labels),
          start_time_(std::chrono::steady_clock::now()) {}

    ylt::metric::counter_t ssd_read_bytes;
    ylt::metric::counter_t ssd_write_bytes;
    ylt::metric::counter_t ssd_read_ops;
    ylt::metric::counter_t ssd_write_ops;
    ylt::metric::histogram_t ssd_read_latency_us;
    ylt::metric::histogram_t ssd_write_latency_us;
    ylt::metric::counter_t ssd_total_bytes;
    ylt::metric::counter_t ssd_total_ops;
    ylt::metric::histogram_t ssd_total_latency_us;
    ylt::metric::summary_t ssd_read_latency_summary;
    ylt::metric::summary_t ssd_write_latency_summary;
    ylt::metric::summary_t ssd_total_latency_summary;
    std::chrono::steady_clock::time_point start_time_;

    // SSD prefetch (SSD->DRAM promotion on exist) observation. Counted on the
    // holder that executes the promotion; PROMOTION_ALREADY_EXISTS skips are
    // not failures and are not counted here.
    std::atomic<uint64_t> prefetch_complete_total{0};
    std::atomic<uint64_t> prefetch_fail_total{0};

    void serialize(std::string& str) {
        ssd_read_bytes.serialize(str);
        ssd_write_bytes.serialize(str);
        ssd_read_ops.serialize(str);
        ssd_write_ops.serialize(str);
        ssd_read_latency_us.serialize(str);
        ssd_write_latency_us.serialize(str);
        ssd_total_bytes.serialize(str);
        ssd_total_ops.serialize(str);
        ssd_total_latency_us.serialize(str);
        ssd_read_latency_summary.serialize(str);
        ssd_write_latency_summary.serialize(str);
        ssd_total_latency_summary.serialize(str);
    }

    std::string summary_metrics() {
        std::stringstream ss;
        ss << "=== SSD Metrics Summary ===" << "\n";

        auto read_bytes = ssd_read_bytes.value();
        auto write_bytes = ssd_write_bytes.value();
        auto read_ops = ssd_read_ops.value();
        auto write_ops = ssd_write_ops.value();

        auto elapsed_s = std::chrono::duration<double>(
                             std::chrono::steady_clock::now() - start_time_)
                             .count();

        ss << "SSD Read: " << byte_size_to_string(read_bytes)
           << ", ops=" << read_ops;
        if (elapsed_s > 0 && read_bytes > 0) {
            ss << ", throughput="
               << byte_size_to_string(
                      static_cast<int64_t>(read_bytes / elapsed_s))
               << "/s";
            ss << ", IOPS=" << std::fixed << std::setprecision(1)
               << (read_ops / elapsed_s);
        }
        ss << "\n";

        ss << "SSD Write: " << byte_size_to_string(write_bytes)
           << ", ops=" << write_ops;
        if (elapsed_s > 0 && write_bytes > 0) {
            ss << ", throughput="
               << byte_size_to_string(
                      static_cast<int64_t>(write_bytes / elapsed_s))
               << "/s";
            ss << ", IOPS=" << std::fixed << std::setprecision(1)
               << (write_ops / elapsed_s);
        }
        ss << "\n";

        auto total_bytes = ssd_total_bytes.value();
        auto total_ops = ssd_total_ops.value();
        ss << "SSD Total: " << byte_size_to_string(total_bytes)
           << ", ops=" << total_ops;
        if (elapsed_s > 0 && total_bytes > 0) {
            ss << ", throughput="
               << byte_size_to_string(
                      static_cast<int64_t>(total_bytes / elapsed_s))
               << "/s";
            ss << ", IOPS=" << std::fixed << std::setprecision(1)
               << (total_ops / elapsed_s);
        }
        ss << "\n";

        ss << "SSD Prefetch: complete="
           << prefetch_complete_total.load(std::memory_order_relaxed)
           << ", failed=" << prefetch_fail_total.load(std::memory_order_relaxed)
           << "\n";

        ss << "\n" << "=== SSD Latency Summary (microseconds) ===" << "\n";
        ss << "Read: " << format_summary_percentiles(ssd_read_latency_summary)
           << "\n";
        ss << "Write: " << format_summary_percentiles(ssd_write_latency_summary)
           << "\n";
        ss << "Total: " << format_summary_percentiles(ssd_total_latency_summary)
           << "\n";

        return ss.str();
    }

   private:
    std::string format_summary_percentiles(ylt::metric::summary_t& summary) {
        double sum = 0;
        uint64_t count = 0;
        auto rates = summary.get_rates(sum, count);

        if (count == 0) {
            return "No data";
        }

        std::stringstream ss;
        ss << std::fixed << std::setprecision(1);
        ss << "count=" << count;
        if (rates.size() >= 1) ss << ", p50=" << rates[0] << "us";
        if (rates.size() >= 2) ss << ", p90=" << rates[1] << "us";
        if (rates.size() >= 3) ss << ", p99=" << rates[2] << "us";
        if (count > 0) {
            ss << ", avg=" << (sum / count) << "us";
        }
        return ss.str();
    }
};

struct UnifiedBufferMetric {
    UnifiedBufferMetric(std::map<std::string, std::string> labels = {})
        : capacity_bytes("mooncake_dfs_unified_buffer_capacity_bytes",
                         "Unified DFS buffer capacity in bytes", labels),
          read_bytes("mooncake_dfs_unified_buffer_read_bytes",
                     "Unified DFS buffer read allocation bytes", labels),
          prefetch_bytes("mooncake_dfs_unified_buffer_prefetch_bytes",
                         "Unified DFS buffer prefetch allocation bytes", labels),
          write_bytes("mooncake_dfs_unified_buffer_write_bytes",
                      "Unified DFS buffer write allocation bytes", labels),
          total_bytes("mooncake_dfs_unified_buffer_total_bytes",
                      "Unified DFS buffer total allocation bytes", labels),
          peak_total_bytes("mooncake_dfs_unified_buffer_peak_total_bytes",
                           "Unified DFS buffer peak allocation bytes", labels),
          write_backlog("mooncake_dfs_unified_buffer_write_backlog",
                        "In-flight asynchronous DFS writes", labels),
          read_allocation_failures(
              "mooncake_dfs_unified_buffer_read_allocation_failures_total",
              "Unified DFS buffer read allocation failures", labels),
          prefetch_allocation_failures(
              "mooncake_dfs_unified_buffer_prefetch_allocation_failures_total",
              "Unified DFS buffer prefetch allocation failures", labels),
          write_allocation_failures(
              "mooncake_dfs_unified_buffer_write_allocation_failures_total",
              "Unified DFS buffer write allocation failures", labels) {}

    ylt::metric::gauge_t capacity_bytes;
    ylt::metric::gauge_t read_bytes;
    ylt::metric::gauge_t prefetch_bytes;
    ylt::metric::gauge_t write_bytes;
    ylt::metric::gauge_t total_bytes;
    ylt::metric::gauge_t peak_total_bytes;
    ylt::metric::gauge_t write_backlog;
    ylt::metric::counter_t read_allocation_failures;
    ylt::metric::counter_t prefetch_allocation_failures;
    ylt::metric::counter_t write_allocation_failures;

    void serialize(std::string& str) {
        capacity_bytes.serialize(str);
        read_bytes.serialize(str);
        prefetch_bytes.serialize(str);
        write_bytes.serialize(str);
        total_bytes.serialize(str);
        peak_total_bytes.serialize(str);
        write_backlog.serialize(str);
        read_allocation_failures.serialize(str);
        prefetch_allocation_failures.serialize(str);
        write_allocation_failures.serialize(str);
    }
};

// Inclusive powers of two: 4 KiB through 4 GiB, then +Inf.
inline constexpr unsigned kFirstDfsSizeBit = 12;
inline constexpr unsigned kLastDfsSizeBit = 32;
inline const std::vector<double> kDfsIoSizeBuckets = [] {
    std::vector<double> bytes;
    for (unsigned bit = kFirstDfsSizeBit; bit <= kLastDfsSizeBit; ++bit) {
        bytes.push_back(uint64_t{1} << bit);
    }
    return bytes;
}();

// The adapter has three paths and two results. Update just one bin per
// call. The original positional byte counters already supply the sums.
class DfsIoSizeBins {
   public:
    void Observe(std::string_view path, bool success, uint64_t bytes) {
        const auto row = path == "direct"     ? 0
                         : path == "staged"   ? 1
                         : path == "buffered" ? 2
                                              : 3;
        const unsigned bit = bytes ? std::bit_width(bytes - 1) : 0;
        const auto bound =
            std::clamp(bit, kFirstDfsSizeBit, kLastDfsSizeBit + 1);
        bins_[row][success][bound - kFirstDfsSizeBit].fetch_add(
            1, std::memory_order_relaxed);
    }

    void Serialize(std::string& out, bool write,
                   const std::map<std::string, std::string>& labels,
                   ylt::metric::hybrid_counter_2t& bytes) const;

   private:
    static constexpr size_t kBins = kLastDfsSizeBit - kFirstDfsSizeBit + 2;
    std::atomic<uint64_t> bins_[4][2][kBins]{};
};

// DFS metrics. The DFS data plane is descriptor-addressed BatchWrite/BatchRead
// against preallocated shard files and never passes through FileStorage, so
// SsdMetric does not observe any of it; these counters are recorded in Client
// instead. kSsdLatencyBucket is reused because DFS is 3fs/nfs backed and shares
// the same 50us-30s latency envelope as the SSD offload path.
struct DfsMetric {
    // Failures are dimensioned by ErrorCode name so a scrape can tell
    // DFS_SERVICE_UNAVAILABLE apart from FILE_WRITE_FAIL without log digging.
    std::array<std::string, 1> error_label_names = {"error"};
    std::array<std::string, 1> write_stage_names = {"stage"};
    // Positional I/O is dimensioned by adapter path: direct (aligned scatter
    // into the caller's buffers; usually O_DIRECT but it falls back to a plain
    // fd when the filesystem refuses it), staged (bounce buffer + copy) and
    // buffered (page cache). Their latency profiles differ by an order of
    // magnitude, so they must never be averaged together. The result dimension
    // separates the adapter's own return status; see ObservePosixIo for why it
    // does not track BatchGet timeouts.
    std::array<std::string, 2> io_path_label_names = {"path", "result"};

    explicit DfsMetric(std::map<std::string, std::string> labels = {})
        : dfs_read_bytes("mooncake_dfs_read_bytes_total",
                         "Total bytes read from DFS", labels),
          dfs_write_bytes("mooncake_dfs_write_bytes_total",
                          "Total bytes written to DFS", labels),
          dfs_read_ops("mooncake_dfs_read_ops_total",
                       "Total number of DFS read operations (key count)",
                       labels),
          dfs_write_ops("mooncake_dfs_write_ops_total",
                        "Total number of DFS write operations (key count)",
                        labels),
          dfs_read_batch_size_bytes("mooncake_dfs_read_batch_size_bytes",
                                    "Successful bytes per DFS read batch",
                                    kDfsIoSizeBuckets, labels),
          dfs_write_batch_size_bytes("mooncake_dfs_write_batch_size_bytes",
                                     "Successful bytes per DFS write batch",
                                     kDfsIoSizeBuckets, labels),
          dfs_read_latency_us("mooncake_dfs_read_latency_us",
                              "DFS BatchRead latency per batch (us)",
                              kSsdLatencyBucket, labels),
          dfs_write_latency_us(
              "mooncake_dfs_write_latency_us",
              "DFS BatchWrite latency per batch (us), excluding D2H staging",
              kSsdLatencyBucket, labels),
          dfs_write_staging_latency_us(
              "mooncake_dfs_write_staging_latency_us",
              "DFS device-to-host staging latency per batch (us)",
              kSsdLatencyBucket, labels),
          dfs_read_latency_summary("mooncake_dfs_read_latency_summary_us",
                                   "DFS read latency quantiles (us)",
                                   {0.5, 0.9, 0.99}, labels),
          dfs_write_latency_summary("mooncake_dfs_write_latency_summary_us",
                                    "DFS write latency quantiles (us)",
                                    {0.5, 0.9, 0.99}, labels),
          dfs_read_errors("mooncake_dfs_read_errors_total",
                          "DFS read failures by error code (key count)", labels,
                          error_label_names),
          dfs_write_errors("mooncake_dfs_write_errors_total",
                           "DFS write failures by error code (key count)",
                           labels, error_label_names),
          dfs_writes_skipped(
              "mooncake_dfs_writes_skipped_total",
              "DFS writes skipped without being attempted because a non-DFS "
              "replica transfer failed first (key count)",
              labels),
          moonindex_write_keys("mooncake_dfs_moonindex_write_keys_total",
                               "MoonIndex keys by enqueue or completion stage",
                               labels, write_stage_names),
          moonindex_rpc_errors(
              "mooncake_dfs_moonindex_rpc_errors_total",
              "MoonIndex metadata RPC failures before per-key results", labels,
              {"rpc_name", "error"}),
          moonindex_throttled(
              "mooncake_dfs_moonindex_throttled_total",
              "Destination batches suppressed before RPC dispatch", labels,
              {"rpc_name", "reason"}),
          moonindex_read_fds("mooncake_dfs_moonindex_read_fd_cache_size",
                             "Cached MoonIndex read handles", labels, 1),
          moonindex_write_fds("mooncake_dfs_moonindex_write_fd_cache_size",
                              "Cached MoonIndex write handles", labels, 1),
          moonindex_write_stage_us(
              "mooncake_dfs_moonindex_write_stage_latency_us",
              "MoonIndex async write batch latency by stage (us)",
              kSsdLatencyBucket, labels, write_stage_names),
          moonindex_write_timeouts(
              "mooncake_dfs_moonindex_write_deadline_expired_total",
              "MoonIndex async write batches past their deadline", labels,
              {"phase"}),
          dfs_posix_read_latency_us(
              "mooncake_dfs_posix_read_latency_us",
              "Per-call DFS positional read latency (us), one sample per "
              "adapter call",
              kSsdLatencyBucket, labels, io_path_label_names),
          dfs_posix_write_latency_us(
              "mooncake_dfs_posix_write_latency_us",
              "Per-call DFS positional write latency (us), one sample per "
              "adapter call",
              kSsdLatencyBucket, labels, io_path_label_names),
          dfs_posix_read_ops("mooncake_dfs_posix_read_ops_total",
                             "DFS positional read calls by adapter path",
                             labels, io_path_label_names),
          dfs_posix_read_bytes(
              "mooncake_dfs_posix_read_bytes_total",
              "Bytes requested by DFS positional read calls by adapter path",
              labels, io_path_label_names),
          dfs_posix_write_ops("mooncake_dfs_posix_write_ops_total",
                              "DFS positional write calls by adapter path",
                              labels, io_path_label_names),
          dfs_posix_write_bytes(
              "mooncake_dfs_posix_write_bytes_total",
              "Bytes requested by DFS positional write calls by adapter path",
              labels, io_path_label_names),
          start_time_(std::chrono::steady_clock::now()) {}

    ylt::metric::counter_t dfs_read_bytes;
    ylt::metric::counter_t dfs_write_bytes;
    ylt::metric::counter_t dfs_read_ops;
    ylt::metric::counter_t dfs_write_ops;
    ylt::metric::histogram_t dfs_read_batch_size_bytes;
    ylt::metric::histogram_t dfs_write_batch_size_bytes;
    ylt::metric::histogram_t dfs_read_latency_us;
    ylt::metric::histogram_t dfs_write_latency_us;
    ylt::metric::histogram_t dfs_write_staging_latency_us;
    ylt::metric::summary_t dfs_read_latency_summary;
    ylt::metric::summary_t dfs_write_latency_summary;
    ylt::metric::hybrid_counter_1t dfs_read_errors;
    ylt::metric::hybrid_counter_1t dfs_write_errors;
    ylt::metric::counter_t dfs_writes_skipped;
    ylt::metric::hybrid_counter_1t moonindex_write_keys;
    ylt::metric::hybrid_counter_2t moonindex_rpc_errors;
    ylt::metric::hybrid_counter_2t moonindex_throttled;
    ylt::metric::gauge_t moonindex_read_fds;
    ylt::metric::gauge_t moonindex_write_fds;
    ylt::metric::hybrid_histogram_1t moonindex_write_stage_us;
    ylt::metric::hybrid_counter_1t moonindex_write_timeouts;
    ylt::metric::hybrid_histogram_2t dfs_posix_read_latency_us;
    ylt::metric::hybrid_histogram_2t dfs_posix_write_latency_us;
    DfsIoSizeBins dfs_posix_read_size_bytes;
    DfsIoSizeBins dfs_posix_write_size_bytes;
    ylt::metric::hybrid_counter_2t dfs_posix_read_ops;
    ylt::metric::hybrid_counter_2t dfs_posix_read_bytes;
    ylt::metric::hybrid_counter_2t dfs_posix_write_ops;
    ylt::metric::hybrid_counter_2t dfs_posix_write_bytes;
    std::chrono::steady_clock::time_point start_time_;

    // One op is one key, matching the SsdMetric convention. Only successful
    // keys are counted here; failures go to RecordReadErrors instead, so
    // ops/bytes stay a clean measure of delivered work.
    void ObserveRead(int64_t key_count, int64_t bytes, uint64_t latency_us) {
        dfs_read_ops.inc(key_count);
        dfs_read_bytes.inc(bytes);
        dfs_read_batch_size_bytes.observe(bytes);
        dfs_read_latency_us.observe(latency_us);
        dfs_read_latency_summary.observe(latency_us);
    }

    void ObserveWrite(int64_t key_count, int64_t bytes, uint64_t latency_us) {
        dfs_write_ops.inc(key_count);
        dfs_write_bytes.inc(bytes);
        dfs_write_batch_size_bytes.observe(bytes);
        dfs_write_latency_us.observe(latency_us);
        dfs_write_latency_summary.observe(latency_us);
    }

    // Staging is the GPU->host copy that precedes a DFS write. It is observed
    // separately because it is neither DFS I/O nor attributable to the DFS
    // backend, yet it sits inside the same put latency window.
    void ObserveWriteStaging(uint64_t latency_us) {
        dfs_write_staging_latency_us.observe(latency_us);
    }

    // error_name is the ErrorCode spelling from toString(); keeping it a string
    // avoids pulling types.h into the metric header.
    void RecordReadErrors(const std::string& error_name, int64_t count = 1) {
        const std::array<std::string, 1> error_label = {error_name};
        {
            std::lock_guard<std::mutex> lock(observed_errors_mutex_);
            observed_read_errors_.insert(error_name);
        }
        dfs_read_errors.inc(error_label, count);
    }

    void RecordWriteErrors(const std::string& error_name, int64_t count = 1) {
        const std::array<std::string, 1> error_label = {error_name};
        {
            std::lock_guard<std::mutex> lock(observed_errors_mutex_);
            observed_write_errors_.insert(error_name);
        }
        dfs_write_errors.inc(error_label, count);
    }

    void RecordSkippedWrites(int64_t count) { dfs_writes_skipped.inc(count); }

    void RecordMoonIndexWrites(const char* stage, size_t count) {
        if (count) {
            moonindex_write_keys.inc({stage}, static_cast<int64_t>(count));
        }
    }

    void ObserveMoonIndexWriteStage(const char* stage, uint64_t us) noexcept {
        try {
            moonindex_write_stage_us.observe({stage}, us);
        } catch (...) {
            // Never interrupt a write or its asynchronous completion.
        }
    }

    // One observation per adapter-level positional I/O call. `path` keeps the
    // three adapter paths apart: averaging across them mixes different copy
    // strategies and cache behaviour, which differ by an order of magnitude.
    //
    // `success` is this call's own return status, not the outcome of the
    // enclosing logical read:
    //  - short transfers are reported per branch, because the adapters judge
    //    them differently: posix ReadAt and aligned DirectReadAt count a short
    //    return as success, while the staged branch and 3FS turn it into
    //    FILE_READ_FAIL/FILE_WRITE_FAIL.
    //  - a BatchGet that times out is not reflected here at all. The timeout
    //    is enforced above the adapter and the read keeps running; if it later
    //    succeeds it lands in the success tail with the full stall time, and
    //    if it never returns it produces no sample. So this label cannot be
    //    used to exclude stalled I/O from the success average.
    //
    // Ops/bytes count attempts, including ones that failed: bytes is the
    // requested length, and a retry after a short transfer counts that
    // remainder again. Real ErrorCode failures are already reported by the
    // backend through RecordReadErrors/RecordWriteErrors, so nothing is
    // recorded there to avoid inventing an error name for that dimension.
    void ObservePosixIo(bool write, const char* path, uint64_t bytes,
                        uint64_t latency_us, bool success) {
        const std::array<std::string, 2> label = {
            path, success ? "success" : "failure"};
        if (write) {
            dfs_posix_write_ops.inc(label);
            dfs_posix_write_bytes.inc(label, static_cast<int64_t>(bytes));
            dfs_posix_write_latency_us.observe(
                label, static_cast<int64_t>(latency_us));
            dfs_posix_write_size_bytes.Observe(label[0], success, bytes);
        } else {
            dfs_posix_read_ops.inc(label);
            dfs_posix_read_bytes.inc(label, static_cast<int64_t>(bytes));
            dfs_posix_read_latency_us.observe(
                label, static_cast<int64_t>(latency_us));
            dfs_posix_read_size_bytes.Observe(label[0], success, bytes);
        }
    }

    void serialize(std::string& str) {
        dfs_read_bytes.serialize(str);
        dfs_write_bytes.serialize(str);
        dfs_read_ops.serialize(str);
        dfs_write_ops.serialize(str);
        SerializeHistogram(dfs_read_batch_size_bytes, str);
        SerializeHistogram(dfs_write_batch_size_bytes, str);
        SerializeHistogram(dfs_read_latency_us, str);
        SerializeHistogram(dfs_write_latency_us, str);
        SerializeHistogram(dfs_write_staging_latency_us, str);
        dfs_read_latency_summary.serialize(str);
        dfs_write_latency_summary.serialize(str);
        dfs_read_errors.serialize(str);
        dfs_write_errors.serialize(str);
        dfs_writes_skipped.serialize(str);
        moonindex_write_keys.serialize(str);
        moonindex_rpc_errors.serialize(str);
        moonindex_throttled.serialize(str);
        moonindex_read_fds.serialize(str);
        moonindex_write_fds.serialize(str);
        moonindex_write_stage_us.serialize(str);
        moonindex_write_timeouts.serialize(str);
        dfs_posix_read_latency_us.serialize(str);
        dfs_posix_write_latency_us.serialize(str);
        const auto& labels = dfs_read_bytes.get_static_labels();
        dfs_posix_read_size_bytes.Serialize(str, false, labels,
                                            dfs_posix_read_bytes);
        dfs_posix_write_size_bytes.Serialize(str, true, labels,
                                             dfs_posix_write_bytes);
        dfs_posix_read_ops.serialize(str);
        dfs_posix_read_bytes.serialize(str);
        dfs_posix_write_ops.serialize(str);
        dfs_posix_write_bytes.serialize(str);
    }

    std::string summary_metrics() {
        std::stringstream ss;
        ss << "=== DFS Metrics Summary ===" << "\n";

        const auto read_bytes = dfs_read_bytes.value();
        const auto write_bytes = dfs_write_bytes.value();
        const auto read_ops = dfs_read_ops.value();
        const auto write_ops = dfs_write_ops.value();
        const auto elapsed_s =
            std::chrono::duration<double>(std::chrono::steady_clock::now() -
                                          start_time_)
                .count();

        ss << format_io_line("DFS Read", read_bytes, read_ops, elapsed_s);
        ss << format_io_line("DFS Write", write_bytes, write_ops, elapsed_s);
        ss << "DFS Writes Skipped: " << dfs_writes_skipped.value() << "\n";
        ss << format_error_line("DFS Read Errors", observed_read_errors_,
                                dfs_read_errors);
        ss << format_error_line("DFS Write Errors", observed_write_errors_,
                                dfs_write_errors);

        ss << "\n" << "=== DFS Latency Summary (microseconds) ===" << "\n";
        ss << "Read: " << format_percentiles(dfs_read_latency_summary) << "\n";
        ss << "Write: " << format_percentiles(dfs_write_latency_summary)
           << "\n";

        return ss.str();
    }

   private:
    static void SerializeHistogram(ylt::metric::histogram_t& hist,
                                   std::string& str);

    std::mutex observed_errors_mutex_;
    std::unordered_set<std::string> observed_read_errors_;
    std::unordered_set<std::string> observed_write_errors_;

    // Reads the label values seen so far so the text summary can enumerate the
    // hybrid counter, mirroring TransferOperationMetric::snapshot_operations.
    std::string format_error_line(
        const std::string& label,
        const std::unordered_set<std::string>& observed,
        ylt::metric::hybrid_counter_1t& counter) {
        std::vector<std::string> names;
        {
            std::lock_guard<std::mutex> lock(observed_errors_mutex_);
            names.assign(observed.begin(), observed.end());
        }
        if (names.empty()) {
            return "";
        }
        std::sort(names.begin(), names.end());

        std::stringstream ss;
        ss << label << ":";
        for (const auto& name : names) {
            const std::array<std::string, 1> error_label = {name};
            ss << " " << name << "=" << counter.value(error_label);
        }
        ss << "\n";
        return ss.str();
    }

    std::string format_io_line(const std::string& label, int64_t bytes,
                               int64_t ops, double elapsed_s) {
        std::stringstream ss;
        ss << label << ": " << byte_size_to_string(bytes) << ", ops=" << ops;
        if (elapsed_s > 0 && bytes > 0) {
            ss << ", throughput="
               << byte_size_to_string(static_cast<int64_t>(bytes / elapsed_s))
               << "/s";
            ss << ", IOPS=" << std::fixed << std::setprecision(1)
               << (ops / elapsed_s);
        }
        ss << "\n";
        return ss.str();
    }

    std::string format_percentiles(ylt::metric::summary_t& summary) {
        double sum = 0;
        uint64_t count = 0;
        auto rates = summary.get_rates(sum, count);
        if (count == 0) {
            return "No data";
        }

        std::stringstream ss;
        ss << std::fixed << std::setprecision(1);
        ss << "count=" << count;
        if (rates.size() >= 1) ss << ", p50=" << rates[0] << "us";
        if (rates.size() >= 2) ss << ", p90=" << rates[1] << "us";
        if (rates.size() >= 3) ss << ", p99=" << rates[2] << "us";
        ss << ", avg=" << (sum / count) << "us";
        return ss.str();
    }
};

#ifdef USE_NOF
// Client-wide NoF metrics, counted per SPDK I/O.
// Bytes and ops count successful completions.
// Errors count submission and completion failures.
struct NofMetric {
    explicit NofMetric(std::map<std::string, std::string> labels = {})
        : nof_read_bytes("mooncake_nof_read_bytes_total",
                         "Total bytes successfully read from NoF", labels),
          nof_write_bytes("mooncake_nof_write_bytes_total",
                          "Total bytes successfully written to NoF", labels),
          nof_read_ops("mooncake_nof_read_ops_total",
                       "Total successful NoF read I/Os", labels),
          nof_write_ops("mooncake_nof_write_ops_total",
                        "Total successful NoF write I/Os", labels),
          nof_read_errors(
              "mooncake_nof_read_errors_total",
              "Failed NoF read I/O attempts (submission or completion)",
              labels),
          nof_write_errors(
              "mooncake_nof_write_errors_total",
              "Failed NoF write I/O attempts (submission or completion)",
              labels) {
        nof_read_bytes.inc(0);
        nof_write_bytes.inc(0);
        nof_read_ops.inc(0);
        nof_write_ops.inc(0);
        nof_read_errors.inc(0);
        nof_write_errors.inc(0);
    }

    ylt::metric::counter_t nof_read_bytes;
    ylt::metric::counter_t nof_write_bytes;
    ylt::metric::counter_t nof_read_ops;
    ylt::metric::counter_t nof_write_ops;
    ylt::metric::counter_t nof_read_errors;
    ylt::metric::counter_t nof_write_errors;

    void ObserveRead(uint64_t bytes) {
        nof_read_ops.inc();
        nof_read_bytes.inc(bytes);
    }

    void ObserveWrite(uint64_t bytes) {
        nof_write_ops.inc();
        nof_write_bytes.inc(bytes);
    }

    void RecordReadErrors() { nof_read_errors.inc(); }

    void RecordWriteErrors() { nof_write_errors.inc(); }

    void serialize(std::string& str) {
        nof_read_bytes.serialize(str);
        nof_write_bytes.serialize(str);
        nof_read_ops.serialize(str);
        nof_write_ops.serialize(str);
        nof_read_errors.serialize(str);
        nof_write_errors.serialize(str);
    }

    std::string summary_metrics() {
        std::stringstream ss;
        ss << "=== NoF Metrics Summary ===\n";
        ss << format_io_line("NoF Read", nof_read_bytes.value(),
                             nof_read_ops.value(), nof_read_errors.value());
        ss << format_io_line("NoF Write", nof_write_bytes.value(),
                             nof_write_ops.value(), nof_write_errors.value());
        return ss.str();
    }

   private:
    std::string format_io_line(const std::string& label, int64_t bytes,
                               int64_t ops, int64_t errors) {
        std::stringstream ss;
        ss << label << ": " << byte_size_to_string(bytes) << ", ops=" << ops
           << ", errors=" << errors << '\n';
        return ss.str();
    }
};

#endif

struct ClientMetricConfig {
    bool enabled = true;
    std::chrono::milliseconds reporting_interval{0};
    bool bandwidth_reporting_enabled = true;

    static ClientMetricConfig FromEnvironment();
};

struct ClientMetric {
    TransferMetric transfer_metric;
    MasterClientMetric master_client_metric;
    TransferOperationMetric transfer_operation_metric;
    DirectStorageMetric direct_storage_metric;
    SsdMetric ssd_metric;
    UnifiedBufferMetric unified_buffer_metric;
    DfsMetric dfs_metric;
#ifdef USE_NOF
    NofMetric nof_metric;
#endif
    AllocatorMetric allocator_metric;
    // Prometheus "info" pattern: the value carries no meaning and is always 1,
    // the version strings ride along as static labels next to any caller
    // supplied labels so a scrape can attribute samples to a concrete build.
    // Shares the `mooncake_build_info` name with the master-side metric; the
    // two are told apart by the scrape target's job/instance labels.
    ylt::metric::gauge_t build_info;
    MasterHeartbeatMetric master_heartbeat_metric;

    /**
     * @brief Creates a ClientMetric instance based on environment variables
     * @return std::unique_ptr<ClientMetric> containing the instance if enabled,
     *         nullptr if disabled
     *
     * Environment variables:
     * - MC_STORE_CLIENT_METRIC: Enable/disable metrics (enabled by default,
     *   set to 0/false to disable)
     * - MC_STORE_CLIENT_METRIC_INTERVAL: Reporting interval in seconds
     *   (default: 0, 0 = collect but don't report)
     */
    static std::unique_ptr<ClientMetric> Create(
        const std::map<std::string, std::string>& labels = {},
        bool master_rpc_metrics_enabled = true);

    void ObserveTransferOperation(TransferOperationKind kind,
                                  const std::string& op_name, uint64_t bytes,
                                  uint64_t latency_us) {
        transfer_operation_metric.Observe(kind, op_name, bytes, latency_us);
    }

    void ObserveDirectAccess(const std::string& source, bool success,
                             uint64_t bytes) {
        direct_storage_metric.ObserveAccess(source, success, bytes);
    }

    void ObservePrefetchedTokens(uint64_t tokens) {
        direct_storage_metric.ObservePrefetchedTokens(tokens);
    }

    void ObserveL4Read(bool prefetch, bool success, uint64_t bytes,
                       double duration_seconds) {
        direct_storage_metric.ObserveL4Read(prefetch, success, bytes,
                                            duration_seconds);
    }

    void ObserveL4Restore(bool prefetched, uint64_t ranges, uint64_t bytes) {
        direct_storage_metric.ObserveL4Restore(prefetched, ranges, bytes);
    }

    void ObserveDirectSessionCache(bool hit) {
        direct_storage_metric.ObserveSessionCache(hit);
    }

    void ObserveDirectSessionCacheEviction() {
        direct_storage_metric.ObserveSessionCacheEviction();
    }

    void ObserveDirectIo(const std::string& operation,
                         const std::string& source, bool success,
                         uint64_t bytes, double duration_seconds) {
        direct_storage_metric.ObserveIo(operation, source, success, bytes,
                                        duration_seconds);
    }

    void serialize(std::string& str);
    std::string summary_metrics();

    uint64_t GetReportingInterval() const { return metrics_interval_seconds_; }

    explicit ClientMetric(uint64_t interval_seconds = 0,
                          const std::map<std::string, std::string>& labels = {},
                          bool bandwidth_reporting_enabled = true,
                          bool master_rpc_metrics_enabled = true);
    ~ClientMetric();

   private:
    struct TransferSnapshot {
        uint64_t read_bytes;
        uint64_t write_bytes;
        std::chrono::steady_clock::time_point timestamp;
    };

    // Metrics reporting thread management
    std::jthread metrics_reporting_thread_;
    std::atomic<bool> should_stop_metrics_thread_{false};
    uint64_t metrics_interval_seconds_{0};
    bool bandwidth_reporting_enabled_{true};
    bool master_rpc_metrics_enabled_{true};
    std::mutex snapshot_mutex_;
    std::optional<TransferSnapshot> last_report_snapshot_;

    void StartMetricsReportingThread();
    void StopMetricsReportingThread();
    std::string BuildBandwidthReport();
};
};  // namespace mooncake
