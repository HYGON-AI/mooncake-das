#include "rpc_metrics_writer.h"

#include <fcntl.h>
#include <unistd.h>

#include <cerrno>
#include <condition_variable>
#include <functional>
#include <mutex>
#include <stdexcept>
#include <system_error>

#include <glog/logging.h>
#if __has_include(<jsoncpp/json/json.h>)
#include <jsoncpp/json/json.h>
#else
#include <json/json.h>
#endif

#include "moonindex/rpc_server.h"

namespace mooncake::moonindex {
namespace {

using Clock = std::chrono::steady_clock;
using Ms = std::chrono::milliseconds;

struct Sample {
    Clock::time_point time;
    RpcMetricsSnapshot snapshot;
};

Sample Capture(const RpcServer& rpc) {
    return {Clock::now(), rpc.MetricsSnapshot()};
}

Json::Value Array(const auto& values) {
    Json::Value array(Json::arrayValue);
    for (auto v : values) array.append(v);
    return array;
}

Json::Value Stage(const LatencyStageSnapshot& stage) {
    Json::Value row;
    row["count"] = stage.count;
    row["sum_us"] = stage.sum_us;
    row["max_us"] = stage.max_us;
    row["buckets"] = Array(stage.buckets);
    return row;
}

Json::Value Method(const RpcMethodMetricsSnapshot& m) {
    Json::Value row;
    row["accepted_total"] = m.accepted_total;
    row["completed_total"] = m.completed_total;
    row["rejected_unavailable_total"] = m.rejected_unavailable_total;
    row["rejected_invalid_params_total"] = m.rejected_invalid_params_total;
    row["rejected_queue_full_total"] = m.rejected_queue_full_total;
    row["rejected_mem_hard_limit_total"] = m.rejected_mem_hard_limit_total;
    row["rejected_epoch_mismatch_total"] = m.rejected_epoch_mismatch_total;
    row["expired_in_queue_total"] = m.expired_in_queue_total;
    row["queue_wait"] = Stage(m.queue_wait);
    row["handler_exec"] = Stage(m.handler_exec);
    row["total"] = Stage(m.total);
    return row;
}

Json::Value Queues(const RpcQueueMetricsSnapshot& q) {
    Json::Value row;
    row["read_queue_depth"] = q.read_queue_depth;
    row["read_in_flight"] = q.read_in_flight;
    row["write_lane_queue_depths"] = Array(q.write_lane_queue_depths);
    row["write_lane_in_flight"] = Array(q.write_lane_in_flight);
    row["write_end_queue_depth"] = q.write_end_queue_depth;
    row["write_end_in_flight"] = q.write_end_in_flight;
    row["invalidate_queue_depth"] = q.invalidate_queue_depth;
    row["invalidate_in_flight"] = q.invalidate_in_flight;
    row["control_queue_depth"] = q.control_queue_depth;
    row["control_in_flight"] = q.control_in_flight;
    return row;
}

std::string Encode(const Sample& sample, const std::string& epoch) {
    using namespace std::chrono;
    Json::Value row;
    const auto elapsed = sample.time.time_since_epoch();
    row["time_ns"] = duration_cast<nanoseconds>(elapsed).count();
    row["epoch"] = epoch;
    row["queues"] = Queues(sample.snapshot.queues);
    for (size_t i = 0; i < kLatencyBucketCount; ++i) {
        row["bucket_upper_us"].append(LatencyBucketUpperBoundUs(i));
    }
    for (size_t i = 0; i < kRpcMethodCount; ++i) {
        const auto method = static_cast<RpcMethod>(i);
        // The compatibility total duplicates the two V2 methods.
        if (method == RpcMethod::kBatchPutEnd) continue;
        row["methods"][RpcMethodName(method)] =
            Method(sample.snapshot.Method(method));
    }
    Json::StreamWriterBuilder writer;
    writer["indentation"] = "";
    return Json::writeString(writer, row) + '\n';
}

void Export(std::stop_token stop, const RpcServer& rpc, const Sample& first,
            const std::string& path, Ms interval) {
    const int flags = O_CREAT | O_EXCL | O_WRONLY | O_CLOEXEC;
    const int fd = ::open(path.c_str(), flags, 0600);
    if (fd < 0) {
        PLOG(WARNING) << "Cannot create RPC metrics file " << path;
        return;
    }
    try {
        const auto epoch = FormatServerEpoch(rpc.local_epoch()).value();
        off_t offset = 0;
        auto append = [&](const Sample& sample) {
            const auto line = Encode(sample, epoch);
            ssize_t n;
            do {
                n = ::write(fd, line.data(), line.size());
            } while (n < 0 && errno == EINTR);
            if (n < 0) throw std::system_error(errno, std::generic_category());
            if (static_cast<size_t>(n) != line.size()) {
                // Preserve complete JSON lines if the disk fills up.
                if (::ftruncate(fd, offset) < 0) {
                    PLOG(WARNING) << "Partial RPC metrics line in " << path;
                }
                throw std::runtime_error("short write");
            }
            offset += n;
        };
        append(first);
        std::mutex mutex;
        std::unique_lock lock(mutex);
        std::condition_variable_any wake;
        while (!stop.stop_requested()) {
            wake.wait_for(lock, stop, interval, [] { return false; });
            if (!stop.stop_requested()) append(Capture(rpc));
        }
        append(Capture(rpc));
    } catch (const std::exception& e) {
        LOG(WARNING) << "RPC metrics export stopped for " << path << ": "
                     << e.what();
    }
    if (::close(fd) < 0) {
        PLOG(WARNING) << "Cannot close RPC metrics file " << path;
    }
}

}  // namespace

RpcMetricsWriter::RpcMetricsWriter(const RpcServer& rpc,
                                   const std::string& path, Ms interval) {
    if (path.empty()) return;
    if (interval <= Ms::zero()) {
        throw std::invalid_argument("invalid RPC metrics interval");
    }
    try {
        // Capture at READY. All encoding and file I/O run off-thread.
        worker_ =
            std::jthread(Export, std::cref(rpc), Capture(rpc), path, interval);
    } catch (const std::exception& e) {
        LOG(WARNING) << "Cannot start RPC metrics export for " << path << ": "
                     << e.what();
    }
}

}  // namespace mooncake::moonindex
