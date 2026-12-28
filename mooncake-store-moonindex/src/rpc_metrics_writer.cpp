#include "rpc_metrics_writer.h"

#include <fcntl.h>
#include <sys/resource.h>
#include <unistd.h>

#include <cerrno>
#include <condition_variable>
#include <fstream>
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

#include "moonindex/object_index.h"
#include "moonindex/rpc_server.h"

namespace mooncake::moonindex {
namespace {

using Clock = std::chrono::steady_clock;
using Ms = std::chrono::milliseconds;
using Sources = RpcMetricsWriter::Sources;

struct Sample {
    Clock::time_point time;
    std::chrono::system_clock::time_point wall;
    RpcMetricsSnapshot snapshot;
};

Sample Capture(const RpcServer& rpc) {
    return {Clock::now(), std::chrono::system_clock::now(),
            rpc.MetricsSnapshot()};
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
    row["write_start_queue_depth"] = q.write_start_queue_depth;
    row["write_start_in_flight"] = q.write_start_in_flight;
    row["write_lane_in_flight"] = Array(q.write_lane_in_flight);
    row["write_end_queue_depth"] = q.write_end_queue_depth;
    row["write_end_in_flight"] = q.write_end_in_flight;
    row["invalidate_queue_depth"] = q.invalidate_queue_depth;
    row["invalidate_in_flight"] = q.invalidate_in_flight;
    row["control_queue_depth"] = q.control_queue_depth;
    row["control_in_flight"] = q.control_in_flight;
    return row;
}

Json::Value Resources(const Sources& sources) {
    Json::Value row;
    auto& rss = row["rss_bytes"];
    auto& peak = row["peak_rss_bytes"];
    auto& cpu = row["cpu_us"];
    uint64_t pages, resident;
    if (std::ifstream("/proc/self/statm") >> pages >> resident) {
        rss = resident * BucketSlabPool::SystemPageSize();
    }
    struct rusage usage{};
    if (::getrusage(RUSAGE_SELF, &usage) == 0) {
        auto micros = [](timeval value) {
            return uint64_t(value.tv_sec) * 1000000 + value.tv_usec;
        };
        cpu = micros(usage.ru_utime) + micros(usage.ru_stime);
        peak = uint64_t(usage.ru_maxrss) * 1024;  // Linux reports KiB.
    }

    row["index_entries"] = sources.index.EntryCount();
    row["directory_bytes"] = sources.index.DirectoryBytes();
    const auto slabs = sources.slabs.Stats();
    row["slab_size"] = Json::UInt64(slabs.slab_size);
    row["active_slabs"] = slabs.active_slabs;
    row["cached_slabs"] = slabs.cached_slabs;
    row["active_bytes"] = slabs.active_bytes;
    row["cached_bytes"] = slabs.cached_bytes;
    row["total_bytes"] = slabs.total_bytes;
    row["os_allocated_slabs_total"] = slabs.os_allocated_slabs_total;
    row["os_unmapped_slabs_total"] = slabs.os_unmapped_slabs_total;
    row["reclaimed_bytes_total"] = slabs.reclaimed_bytes_total;
    auto& used = row["used_bytes"];
    auto& slack = row["fragmentation_bytes"];
    if (const auto arenas = sources.table.TryArenaUsage()) {
        used = arenas->used_bytes;
        slack = arenas->fragmentation_bytes;
    }
    if (const auto* m = sources.index.Metrics()) {
        constexpr auto order = std::memory_order_relaxed;
        row["lookup_batches"] = m->lookup_batches.load(order);
        row["lookup_keys"] = m->lookup_keys.load(order);
        row["lookup_ns"] = m->lookup_ns.load(order);
        row["cleanup_batches"] = m->cleanup_batches.load(order);
        row["cleanup_scanned"] = m->cleanup_scanned.load(order);
        row["cleanup_removed"] = m->cleanup_removed.load(order);
        row["cleanup_ns"] = m->cleanup_ns.load(order);
    }
    return row;
}

std::string Encode(const Sample& sample, const std::string& epoch,
                   const Sources& sources) {
    using namespace std::chrono;
    Json::Value row;
    const auto elapsed = sample.time.time_since_epoch();
    row["time_ns"] = duration_cast<nanoseconds>(elapsed).count();
    const auto wall = sample.wall.time_since_epoch();
    row["wall_ns"] = duration_cast<nanoseconds>(wall).count();
    row["epoch"] = epoch;
    row["resources"] = Resources(sources);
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

void Export(std::stop_token stop, const RpcServer& rpc, Sources sources,
            const Sample& first, const std::string& path, Ms interval) {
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
            const auto line = Encode(sample, epoch, sources);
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

RpcMetricsWriter::RpcMetricsWriter(const RpcServer& rpc, Sources sources,
                                   const std::string& path, Ms interval) {
    if (path.empty()) return;
    if (interval <= Ms::zero()) {
        throw std::invalid_argument("invalid RPC metrics interval");
    }
    try {
        // Capture at READY. All encoding and file I/O run off-thread.
        worker_ = std::jthread(Export, std::cref(rpc), sources, Capture(rpc),
                               path, interval);
    } catch (const std::exception& e) {
        LOG(WARNING) << "Cannot start RPC metrics export for " << path << ": "
                     << e.what();
    }
}

}  // namespace mooncake::moonindex
