#include <glog/logging.h>
#include <gtest/gtest.h>

// csignal must precede coro_http_client.hpp: the bundled ylt's coro_io.hpp
// calls std::signal without including <csignal> itself.
#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdlib>
#include <mutex>
#include <optional>
#include <sstream>
#include <string>
#include <thread>
#include <unordered_set>
#include <vector>
#include <ylt/coro_http/coro_http_client.hpp>

#include "client_metric.h"
#include "common/network.h"
#include "environment_variables.h"
#include "real_client.h"
#include "storage/distributed/fs_adapter.h"
#include "test_server_helpers.h"
#include "version.h"

namespace mooncake::test {
namespace {

struct HttpResponse {
    int status;
    std::string body;
};

HttpResponse FetchUrl(const std::string& url) {
    coro_http::coro_http_client client;
    auto res = client.get(url);
    return HttpResponse{res.status, std::string(res.resp_body)};
}

int GetTestPort(std::unordered_set<int>& used_ports) {
    for (int i = 0; i < 100; ++i) {
        int port = getFreeTcpPort();
        if (port > 0 && port < 65535 && !used_ports.contains(port)) {
            used_ports.insert(port);
            return port;
        }
    }
    return -1;
}

size_t CountOccurrences(const std::string& text, const std::string& needle) {
    if (needle.empty()) return 0;

    size_t count = 0;
    size_t position = 0;
    while ((position = text.find(needle, position)) != std::string::npos) {
        ++count;
        position += needle.size();
    }
    return count;
}

class ScopedEnv {
   public:
    explicit ScopedEnv(const char* name) : name_(name) {
        const char* value = std::getenv(name);
        if (value) old_value_ = value;
    }

    ~ScopedEnv() {
        if (old_value_) {
            setenv(name_, old_value_->c_str(), 1);
        } else {
            unsetenv(name_);
        }
    }

   private:
    const char* name_;
    std::optional<std::string> old_value_;
};

tl::expected<void, ErrorCode> SetupClientWithHttp(
    const std::shared_ptr<RealClient>& client, const std::string& client_addr,
    const std::string& master_addr, bool enable_http, int http_port,
    size_t global_segment_size = 0) {
    return client->setup_internal(
        client_addr, "P2PHANDSHAKE", global_segment_size,
        /*local_buffer_size=*/0, "tcp", "", master_addr, nullptr, "",
        /*local_rpc_port=*/50052, /*enable_ssd_offload=*/false,
        /*start_offload_rpc_server=*/false, /*ssd_offload_path=*/"",
        /*tenant_id=*/"default", enable_http, http_port);
}

}  // namespace

class ClientMetricsTest : public ::testing::Test {
   protected:
    void SetUp() override {
        google::InitGoogleLogging("ClientMetricsTest");
        FLAGS_logtostderr = true;
    }

    void TearDown() override { google::ShutdownGoogleLogging(); }
};

TEST_F(ClientMetricsTest, TransferMetricsSummaryTest) {
    TransferMetric metrics;

    // Test empty metrics
    std::string summary = metrics.summary_metrics();
    EXPECT_TRUE(summary.find("Total Read: 0 B") != std::string::npos);
    EXPECT_TRUE(summary.find("Total Write: 0 B") != std::string::npos);
    EXPECT_TRUE(summary.find("Get: No data") != std::string::npos);
    EXPECT_TRUE(summary.find("Put: No data") != std::string::npos);

    // Add some data
    metrics.total_read_bytes.inc(1024);              // 1KB
    metrics.total_write_bytes.inc(2 * 1024 * 1024);  // 2MB

    // Add latency observations
    metrics.get_latency_us.observe(150);  // 150 microseconds
    metrics.get_latency_us.observe(200);  // 200 microseconds
    metrics.get_latency_us.observe(300);  // 300 microseconds

    metrics.put_latency_us.observe(500);  // 500 microseconds
    metrics.put_latency_us.observe(750);  // 750 microseconds

    summary = metrics.summary_metrics();

    // Check byte formatting
    EXPECT_TRUE(summary.find("Total Read: 1.00 KB") != std::string::npos);
    EXPECT_TRUE(summary.find("Total Write: 2.00 MB") != std::string::npos);
    EXPECT_TRUE(summary.find("Average Read Throughput:") != std::string::npos);
    EXPECT_TRUE(summary.find("Average Write Throughput:") != std::string::npos);

    // Check latency summaries
    EXPECT_TRUE(summary.find("Get: count=3") != std::string::npos);
    EXPECT_TRUE(summary.find("Put: count=2") != std::string::npos);

    // Check percentiles are present
    EXPECT_TRUE(summary.find("p95<") != std::string::npos);
    EXPECT_TRUE(summary.find("max<") != std::string::npos);

    std::cout << "Transfer Metrics Summary:\n" << summary << std::endl;
}

TEST_F(ClientMetricsTest, MasterClientMetricsSummaryTest) {
    MasterClientMetric metrics;

    // Test empty metrics
    std::string summary = metrics.summary_metrics();
    EXPECT_TRUE(summary.find("No RPC calls recorded") != std::string::npos);

    // Add some RPC calls
    std::array<std::string, 1> get_replica_label = {"GetReplicaList"};
    std::array<std::string, 1> mount_segment_label = {"MountSegment"};
    std::array<std::string, 1> unmount_segment_label = {"UnmountSegment"};

    // Simulate RPC calls
    metrics.rpc_count.inc(get_replica_label);
    metrics.rpc_count.inc(get_replica_label);
    metrics.rpc_count.inc(mount_segment_label);
    metrics.rpc_count.inc(unmount_segment_label);

    // Add latency observations
    metrics.rpc_latency.observe(get_replica_label, 200);  // 200 microseconds
    metrics.rpc_latency.observe(get_replica_label, 250);  // 250 microseconds
    metrics.rpc_latency.observe(mount_segment_label, 37789);   // 37.789 ms
    metrics.rpc_latency.observe(unmount_segment_label, 7536);  // 7.536 ms

    summary = metrics.summary_metrics();

    // Check that RPC calls are recorded
    EXPECT_TRUE(summary.find("GetReplicaList: count=2") != std::string::npos);
    EXPECT_TRUE(summary.find("MountSegment: count=1") != std::string::npos);
    EXPECT_TRUE(summary.find("UnmountSegment: count=1") != std::string::npos);

    // Check percentiles are present for RPCs with data
    EXPECT_TRUE(summary.find("p95<") != std::string::npos);
    EXPECT_TRUE(summary.find("max<") != std::string::npos);

    std::cout << "Master Client Metrics Summary:\n" << summary << std::endl;
}

TEST_F(ClientMetricsTest, ClientMetricsSummaryTest) {
    ClientMetric metrics;

    // Add some transfer data
    metrics.transfer_metric.total_read_bytes.inc(5 * 1024 * 1024);    // 5MB
    metrics.transfer_metric.total_write_bytes.inc(10 * 1024 * 1024);  // 10MB

    metrics.transfer_metric.batch_get_latency_us.observe(1500);  // 1.5ms
    metrics.transfer_metric.batch_put_latency_us.observe(2000);  // 2ms

    // Add some RPC data
    std::array<std::string, 1> exist_key_label = {"ExistKey"};
    metrics.master_client_metric.rpc_count.inc(exist_key_label);
    metrics.master_client_metric.rpc_latency.observe(exist_key_label, 180);
    metrics.ObserveTransferOperation(TransferOperationKind::kRead, "get_buffer",
                                     2 * 1024, 220);
    metrics.ObserveTransferOperation(TransferOperationKind::kWrite, "put_batch",
                                     4 * 1024, 420);

    std::string summary = metrics.summary_metrics();

    // Should contain transfer, RPC, and interface metrics
    EXPECT_TRUE(summary.find("Transfer Metrics Summary") != std::string::npos);
    EXPECT_TRUE(summary.find("RPC Metrics Summary") != std::string::npos);
    EXPECT_TRUE(summary.find("Interface Operation Metrics Summary") !=
                std::string::npos);
    EXPECT_TRUE(summary.find("Total Read: 5.00 MB") != std::string::npos);
    EXPECT_TRUE(summary.find("Total Write: 10.00 MB") != std::string::npos);
    EXPECT_TRUE(summary.find("ExistKey: count=1") != std::string::npos);
    EXPECT_TRUE(summary.find("get_buffer: count=1") != std::string::npos);
    EXPECT_TRUE(summary.find("put_batch: count=1") != std::string::npos);
    // The build is named inline so the summary alone identifies the binary.
    EXPECT_TRUE(summary.find("Version: " + GetMooncakeStoreVersion()) !=
                std::string::npos);
    EXPECT_TRUE(summary.find(MOONCAKE_DISPLAY_VERSION) != std::string::npos);

    std::cout << "Full Client Metrics Summary:\n" << summary << std::endl;
}

TEST_F(ClientMetricsTest, DirectStorageMetricSourceClassification) {
    EXPECT_STREQ(DirectStorageMetricSource(ReplicaType::DISK), "dfs");
    EXPECT_STREQ(DirectStorageMetricSource(ReplicaType::DFS), "dfs");
    EXPECT_STREQ(DirectStorageMetricSource(ReplicaType::LOCAL_DISK),
                 "local_disk");
}

TEST_F(ClientMetricsTest, PosixIoMetricsSeparatePathAndResult) {
    ClientMetric metrics(0);
    auto& dfs = metrics.dfs_metric;

    // One sample per adapter call, so sum/count is the per-call latency.
    dfs.ObservePosixIo(/*write=*/false, "direct", 4u << 20, 800, true);
    dfs.ObservePosixIo(/*write=*/false, "direct", 4u << 20, 1200, true);
    dfs.ObservePosixIo(/*write=*/false, "staged", 4096, 50, true);
    // A failed call still counts as an attempt but stays out of the
    // successful-latency average.
    dfs.ObservePosixIo(/*write=*/false, "direct", 4u << 20, 30000, false);

    EXPECT_EQ(dfs.dfs_posix_read_ops.value({"direct", "success"}), 2);
    EXPECT_EQ(dfs.dfs_posix_read_ops.value({"direct", "failure"}), 1);
    EXPECT_EQ(dfs.dfs_posix_read_ops.value({"staged", "success"}), 1);
    EXPECT_EQ(dfs.dfs_posix_read_bytes.value({"direct", "success"}),
              2 * (4u << 20));
    // Staged and direct are never mixed: the labels keep them apart.
    EXPECT_EQ(dfs.dfs_posix_read_bytes.value({"staged", "success"}), 4096);

    dfs.ObservePosixIo(/*write=*/true, "buffered", 1u << 20, 400, true);
    EXPECT_EQ(dfs.dfs_posix_write_ops.value({"buffered", "success"}), 1);
    EXPECT_EQ(dfs.dfs_posix_write_bytes.value({"buffered", "success"}),
              1u << 20);
    EXPECT_EQ(dfs.dfs_posix_read_ops.value({"buffered", "success"}), 0);

    std::string serialized;
    metrics.serialize(serialized);
    // Assert the exported numbers, not just that the series exist: the whole
    // point of the result dimension is that the stalled 30 ms sample stays out
    // of the successful average.
    const auto find_value = [&serialized](const std::string& name,
                                          const std::string& labels) {
        const std::string needle = name + "{" + labels + "} ";
        const auto pos = serialized.find(needle);
        if (pos == std::string::npos) return std::string{};
        const auto start = pos + needle.size();
        const auto end = serialized.find('\n', start);
        return serialized.substr(start, end - start);
    };
    const std::string direct_ok = "path=\"direct\",result=\"success\"";
    const std::string direct_fail = "path=\"direct\",result=\"failure\"";
    EXPECT_EQ(find_value("mooncake_dfs_posix_read_latency_us_sum", direct_ok),
              "2000");
    EXPECT_EQ(find_value("mooncake_dfs_posix_read_latency_us_count", direct_ok),
              "2");
    EXPECT_EQ(
        find_value("mooncake_dfs_posix_read_latency_us_sum", direct_fail),
        "30000");
    EXPECT_EQ(
        find_value("mooncake_dfs_posix_read_latency_us_count", direct_fail),
        "1");
}

TEST_F(ClientMetricsTest, PosixMetricsReservePathAndResultLabels) {
    ClientMetric metrics(
        0, {{"path", "cache"}, {"result", "x"}, {"cluster_id", "test"}});
    const auto check_labels = [&] {
        std::string text;
        metrics.serialize(text);
        std::istringstream samples(text);
        size_t count = 0;
        for (std::string line; std::getline(samples, line);) {
            if (!line.starts_with("mooncake_dfs_posix_")) continue;
            EXPECT_EQ(CountOccurrences(line, "path=\""), 1u) << line;
            EXPECT_EQ(CountOccurrences(line, "result=\""), 1u) << line;
            EXPECT_NE(line.find("cluster_id=\"test\""), std::string::npos)
                << line;
            EXPECT_EQ(line.find("path=\"cache\""), std::string::npos) << line;
            EXPECT_EQ(line.find("result=\"x\""), std::string::npos) << line;
            ++count;
        }
        return count;
    };
    EXPECT_EQ(check_labels(), 28u);
    metrics.dfs_metric.ObservePosixIo(true, "buffered", 4096, 1, true, false);
    metrics.dfs_metric.ObservePosixIo(false, "direct", 4096, 1, true);
    EXPECT_GT(check_labels(), 28u);
}

TEST_F(ClientMetricsTest, PosixWriteDistributionUsesStrictMiBThresholds) {
    constexpr uint64_t mib = 1ULL << 20;
    ClientMetric metrics(0, {{"cluster_id", "test"}});
    auto& dfs = metrics.dfs_metric;
    for (uint64_t n = 1; n <= 4; ++n) {
        dfs.ObservePosixIo(true, "direct", n * mib - 1, 1, true, false);
        dfs.ObservePosixIo(true, "direct", n * mib, 1, true, true);
        dfs.ObservePosixIo(true, "direct", n * mib + 1, 1, true, false);
    }
    dfs.ObservePosixIo(true, "buffered", 4 * mib, 5, false, true);
    std::string text;
    metrics.serialize(text);
    const auto expect = [&](const std::string& name, uint64_t count) {
        const std::string family =
            "mooncake_dfs_posix_write_" + name + "_ops_total";
        EXPECT_EQ(CountOccurrences(text, "# TYPE " + family + " counter\n"),
                  1u);
        EXPECT_EQ(CountOccurrences(text, "\n" + family + "{"), 4u);
        EXPECT_NE(text.find(family +
                            "{cluster_id=\"test\",path=\"direct\","
                            "result=\"success\"} " +
                            std::to_string(count) + "\n"),
                  std::string::npos)
            << family;
    };
    expect("lt_1m", 1);
    expect("lt_2m", 4);
    expect("lt_3m", 7);
    expect("lt_4m", 10);
    expect("4m", 1);
    expect("gt_4m", 1);
    expect("unaligned_512k", 4);
    EXPECT_NE(
        text.find("mooncake_dfs_posix_write_4m_ops_total{cluster_id=\"test\","
                  "path=\"buffered\",result=\"failure\"} 1\n"),
        std::string::npos);
    EXPECT_NE(
        text.find(
            "mooncake_dfs_posix_write_unaligned_512k_ops_total{"
            "cluster_id=\"test\",path=\"buffered\",result=\"failure\"} 1\n"),
        std::string::npos);
    EXPECT_EQ(dfs.dfs_posix_write_ops.value({"direct", "success"}), 12);
    EXPECT_EQ(dfs.dfs_posix_write_bytes.value({"direct", "success"}), 30 * mib);
}

TEST_F(ClientMetricsTest, PosixWriteDistributionIgnoresUnobservedAndStagedIo) {
    DfsMetric dfs;
    const FsIoObservation legacy{true, FsIoPath::kBuffered, 4096, 7, true};
    EXPECT_FALSE(legacy.unaligned_512k.has_value());
    dfs.ObservePosixIo(legacy.write, FsIoPathName(legacy.path), legacy.bytes,
                       legacy.latency_us, legacy.success);
    dfs.ObservePosixIo(true, "staged", 4096, 5, true, true);
    dfs.ObservePosixIo(false, "direct", 4096, 5, true, true);
    EXPECT_EQ(dfs.dfs_posix_write_ops.value({"buffered", "success"}), 1);
    EXPECT_EQ(dfs.dfs_posix_write_ops.value({"staged", "success"}), 1);
    EXPECT_EQ(dfs.dfs_posix_read_ops.value({"direct", "success"}), 1);
    std::string text;
    dfs.serialize(text);
    EXPECT_EQ(
        text.find("mooncake_dfs_posix_write_lt_1m_ops_total{path=\"staged\""),
        std::string::npos);
    EXPECT_NE(text.find("mooncake_dfs_posix_write_lt_1m_ops_total{"
                        "path=\"buffered\",result=\"success\"} 0\n"),
              std::string::npos);
    EXPECT_NE(text.find("mooncake_dfs_posix_write_unaligned_512k_ops_total{"
                        "path=\"direct\",result=\"success\"} 0\n"),
              std::string::npos);
}

TEST_F(ClientMetricsTest, PosixIoPathLabelsAreStable) {
    // Scrape queries key off these spellings, so they must not drift.
    EXPECT_STREQ(FsIoPathName(FsIoPath::kDirect), "direct");
    EXPECT_STREQ(FsIoPathName(FsIoPath::kStaged), "staged");
    EXPECT_STREQ(FsIoPathName(FsIoPath::kBuffered), "buffered");
}

// Regression for the teardown race: a timed-out BatchGet keeps reading on a
// detached thread, so its IoScope can outlive whoever installed the observer.
// The observer must therefore own the state it reports to instead of pointing
// back at its installer, and it must survive the installer being destroyed
// mid-I/O. Failure here is either std::bad_function_call from an emptied
// observer (which a noexcept destructor turns into std::terminate) or a
// use-after-free of the captured state.
TEST_F(ClientMetricsTest, PosixIoObserverOutlivesItsInstaller) {
    class BlockingAdapter : public FileSystemAdapter {
       public:
        void ReadWhileBlocked(
            const std::shared_ptr<std::atomic<bool>>& release) {
            iovec iov{nullptr, 4096};
            // The scope is entered here, mirroring an adapter call that is
            // already past IoScope construction when the owner goes away.
            IoScope scope(this, /*write=*/false, FsIoPath::kDirect,
                          TotalIovBytes(&iov, 1));
            while (!release->load()) std::this_thread::yield();
            scope.MarkSuccess(true);
        }

        tl::expected<void, ErrorCode> DeleteFile(const std::string&) override {
            return {};
        }
        tl::expected<bool, ErrorCode> FileExists(const std::string&) override {
            return true;
        }
        tl::expected<std::vector<std::string>, ErrorCode> ListFiles(
            const std::string&) override {
            return std::vector<std::string>{};
        }
        tl::expected<size_t, ErrorCode> GetFileSize(
            const std::string&) override {
            return size_t{0};
        }
        tl::expected<void, ErrorCode> Init(const std::string&) override {
            return {};
        }
        tl::expected<void, ErrorCode> Shutdown() override { return {}; }
        const char* GetName() const override { return "blocking-fake"; }
    };

    BlockingAdapter adapter;
    auto release = std::make_shared<std::atomic<bool>>(false);

    // Stand-in for Client::metrics_: the owner scope below drops its reference
    // while the read is still blocked, exactly like ~Client during teardown.
    auto metric = std::make_shared<ClientMetric>(0);
    adapter.SetIoObserver([metric](const FsIoObservation& observation) {
        metric->dfs_metric.ObservePosixIo(
            observation.write, FsIoPathName(observation.path),
            observation.bytes, observation.latency_us, observation.success);
    });

    std::thread reader(
        [&adapter, release] { adapter.ReadWhileBlocked(release); });

    // Give the reader time to enter IoScope, then drop the owner's reference.
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    std::weak_ptr<ClientMetric> probe = metric;
    metric.reset();

    // The observer's copy must be what keeps the metric alive now. This is the
    // property the fix buys: the reporting target outlives its installer.
    EXPECT_FALSE(probe.expired());

    release->store(true);
    reader.join();

    // The late observation ran against the captured metric without touching
    // the destroyed owner. The adapter still holds the observer, so the metric
    // stays alive until the adapter goes away -- that is expected, and the
    // point is that nothing here crashed or observed a dangling owner.
    EXPECT_FALSE(probe.expired());
    adapter.SetIoObserver(nullptr);
    EXPECT_TRUE(probe.expired());
}

TEST_F(ClientMetricsTest, WaitingQueueL4MetricsSeparateReadsFromConsumption) {
    ClientMetric metrics(0);
    metrics.ObserveL4Read(true, true, 8192, 0.025);
    metrics.ObserveL4Read(false, false, 4096, 0.050);
    auto& direct = metrics.direct_storage_metric;
    EXPECT_EQ(direct.l4_read_operations_total.value({"prefetch", "success"}),
              1);
    EXPECT_EQ(direct.l4_read_bytes_total.value({"prefetch", "success"}), 8192);
    // A partially failed batch retains its successfully read byte count.
    EXPECT_EQ(direct.l4_read_bytes_total.value({"on_demand", "failure"}), 4096);
    EXPECT_EQ(direct.l4_restore_bytes_total.value({"prefetched"}), 0);

    metrics.ObserveL4Restore(true, 2, 1024);
    metrics.ObserveL4Restore(false, 1, 512);
    EXPECT_EQ(direct.l4_restore_ranges_total.value({"prefetched"}), 2);
    EXPECT_EQ(direct.l4_restore_bytes_total.value({"prefetched"}), 1024);
    EXPECT_EQ(direct.l4_restore_bytes_total.value({"on_demand"}), 512);
    std::string serialized;
    metrics.serialize(serialized);
    EXPECT_NE(serialized.find("mooncake_l4_read_duration_seconds_bucket"),
              std::string::npos);
    EXPECT_NE(serialized.find("mooncake_l4_restore_bytes_total"),
              std::string::npos);
}

TEST_F(ClientMetricsTest, ByteFormattingTest) {
    TransferMetric metrics;

    // Test different byte sizes
    metrics.total_read_bytes.inc(512);  // 512 B
    std::string summary = metrics.summary_metrics();
    EXPECT_TRUE(summary.find("512 B") != std::string::npos);

    metrics.total_read_bytes.inc(1024 - 512);  // Total 1024 B = 1 KB
    summary = metrics.summary_metrics();
    EXPECT_TRUE(summary.find("1.00 KB") != std::string::npos);

    metrics.total_read_bytes.inc(1024 * 1024 - 1024);  // Total 1 MB
    summary = metrics.summary_metrics();
    EXPECT_TRUE(summary.find("1.00 MB") != std::string::npos);

    metrics.total_read_bytes.inc(1024LL * 1024 * 1024 -
                                 1024 * 1024);  // Total 1 GB
    summary = metrics.summary_metrics();
    EXPECT_TRUE(summary.find("1.00 GB") != std::string::npos);
}

TEST_F(ClientMetricsTest, CompareWithSerializedMetrics) {
    ClientMetric metrics;

    // Add some data
    metrics.transfer_metric.total_read_bytes.inc(1024 * 1024);
    metrics.transfer_metric.get_latency_us.observe(200);

    std::array<std::string, 1> get_replica_label = {"GetReplicaList"};
    metrics.master_client_metric.rpc_count.inc(get_replica_label);
    metrics.master_client_metric.rpc_latency.observe(get_replica_label, 250);

    // Get both summary and full serialized metrics
    std::string summary = metrics.summary_metrics();
    std::string serialized;
    metrics.serialize(serialized);

    std::cout << "\n=== Summary Metrics ===" << std::endl;
    std::cout << summary << std::endl;

    std::cout << "\n=== Full Serialized Metrics ===" << std::endl;
    std::cout << serialized << std::endl;

    // Summary should be much shorter and more readable
    EXPECT_LT(summary.length(), serialized.length());
    EXPECT_TRUE(summary.find("count=") != std::string::npos);
    EXPECT_TRUE(summary.find("p95<") != std::string::npos ||
                summary.find("No data") != std::string::npos);
    EXPECT_TRUE(summary.find("max<") != std::string::npos ||
                summary.find("No data") != std::string::npos);
}

TEST_F(ClientMetricsTest, HybridHistogramSerializesEachLabelOnce) {
    ylt::metric::hybrid_histogram_1t histogram(
        "request_latency", "Request latency", {10.0, 20.0}, {}, {"route"});
    histogram.observe({"alpha"}, 5);
    histogram.observe({"beta"}, 15);

    std::string serialized;
    histogram.serialize(serialized);

    EXPECT_EQ(
        CountOccurrences(serialized, "request_latency_bucket{route=\"alpha\","),
        3);
    EXPECT_EQ(
        CountOccurrences(serialized, "request_latency_bucket{route=\"beta\","),
        3);
}

TEST_F(ClientMetricsTest, ZeroSumHybridHistogramPreservesExistingMetrics) {
    ylt::metric::hybrid_histogram_1t histogram(
        "request_latency", "Request latency", {10.0}, {}, {"route"});
    histogram.observe({"idle"}, 0);
    std::string serialized = "existing_metric 1\n";

    histogram.serialize(serialized);

    EXPECT_EQ(serialized.find("existing_metric 1\n"), 0u);
    EXPECT_NE(serialized.find("request_latency_count{route=\"idle\"} 1\n"),
              std::string::npos);
    EXPECT_NE(serialized.find("request_latency_sum{route=\"idle\"} 0\n"),
              std::string::npos);
    EXPECT_NE(serialized.find(
                  "request_latency_bucket{route=\"idle\",le=\"+Inf\"} 1\n"),
              std::string::npos);
}

TEST_F(ClientMetricsTest, EmptyMergedHybridHistogramPreservesExistingMetrics) {
    ylt::metric::hybrid_histogram_1t histogram(
        "request_latency", "Request latency", {10.0}, {}, {"route"});
    const std::array<uint64_t, 2> buckets{};
    histogram.merge({"idle"}, buckets, 0);
    std::string serialized = "existing_metric 1\n";
    histogram.serialize(serialized);
    EXPECT_EQ(serialized, "existing_metric 1\n");
}

TEST_F(ClientMetricsTest, BandwidthSummaryRespectsEnvFlag) {
    ScopedEnv bandwidth_env(
        ClientMetricEnvironmentVariables::MC_STORE_CLIENT_METRIC_BANDWIDTH
            .name);
    setenv(
        ClientMetricEnvironmentVariables::MC_STORE_CLIENT_METRIC_BANDWIDTH.name,
        "0", 1);
    auto metrics = ClientMetric::Create();
    ASSERT_NE(metrics, nullptr);

    metrics->transfer_metric.total_read_bytes.inc(1024);
    std::string summary = metrics->summary_metrics();
    EXPECT_TRUE(summary.find("Average Read Throughput:") == std::string::npos);
}

TEST_F(ClientMetricsTest, SummaryCanOmitMasterRpcMetrics) {
    auto metrics = ClientMetric::Create({}, false);
    ASSERT_NE(metrics, nullptr);

    metrics->ObserveTransferOperation(TransferOperationKind::kRead,
                                      "get_buffer", 1024, 200);
    std::string summary = metrics->summary_metrics();
    std::string serialized;
    metrics->serialize(serialized);

    EXPECT_TRUE(summary.find("RPC Metrics Summary") == std::string::npos);
    EXPECT_TRUE(serialized.find("mooncake_client_rpc_count") ==
                std::string::npos);
}

TEST_F(ClientMetricsTest, SerializeWithDynamicLabels) {
    auto verify = [](const std::string& str) {
        EXPECT_TRUE(str.find("instance_id=\"12345\"") != std::string::npos);
        EXPECT_TRUE(str.find("cluster_id=\"cluster1\"") != std::string::npos);
        EXPECT_TRUE(str.find("replica_id=\"replica1\"") != std::string::npos);
        EXPECT_TRUE(str.find("mount_segment_id=\"mount1\"") !=
                    std::string::npos);
    };

    std::map<std::string, std::string> static_labels = {
        {"instance_id", "12345"},
        {"cluster_id", "cluster1"},
        {"replica_id", "replica1"},
        {"mount_segment_id", "mount1"}};
    std::array<std::string, 1> get_replica_label = {"GetReplicaList"};
    {
        ClientMetric metrics(0, static_labels);
        metrics.transfer_metric.total_read_bytes.inc(1024 * 1024);
        std::string serialized;
        metrics.serialize(serialized);
        verify(serialized);
    }

    {
        ClientMetric metrics(0, static_labels);
        metrics.transfer_metric.get_latency_us.observe(200);
        std::string serialized;
        metrics.serialize(serialized);
        verify(serialized);
    }

    {
        ClientMetric metrics(0, static_labels);
        metrics.master_client_metric.rpc_count.inc(get_replica_label);
        std::string serialized;
        metrics.serialize(serialized);
        verify(serialized);
    }

    {
        ClientMetric metrics(0, static_labels);
        metrics.master_client_metric.rpc_latency.observe(get_replica_label,
                                                         250);
        std::string serialized;
        metrics.serialize(serialized);
        verify(serialized);
    }
}

TEST_F(ClientMetricsTest, SerializeWithoutDynamicLabels) {
    auto verify = [](const std::string& str) {
        EXPECT_TRUE(str.find("instance_id") == std::string::npos);
        EXPECT_TRUE(str.find("cluster_id") == std::string::npos);
        EXPECT_TRUE(str.find("replica_id") == std::string::npos);
        EXPECT_TRUE(str.find("mount_segment_id") == std::string::npos);
    };

    std::array<std::string, 1> get_replica_label = {"GetReplicaList"};
    {
        ClientMetric metrics(0);
        metrics.transfer_metric.total_read_bytes.inc(1024 * 1024);
        std::string serialized;
        metrics.serialize(serialized);
        verify(serialized);
    }

    {
        ClientMetric metrics(0);
        metrics.transfer_metric.get_latency_us.observe(200);
        std::string serialized;
        metrics.serialize(serialized);
        verify(serialized);
    }

    {
        ClientMetric metrics(0);
        metrics.master_client_metric.rpc_count.inc(get_replica_label);
        std::string serialized;
        metrics.serialize(serialized);
        verify(serialized);
    }

    {
        ClientMetric metrics(0);
        metrics.master_client_metric.rpc_latency.observe(get_replica_label,
                                                         250);
        std::string serialized;
        metrics.serialize(serialized);
        verify(serialized);
    }
}

TEST_F(ClientMetricsTest, BuildInfoMetricIsSerialized) {
    ClientMetric metrics(0);

    std::string serialized;
    metrics.serialize(serialized);

    ASSERT_NE(serialized.find("mooncake_build_info{"), std::string::npos)
        << "build info metric missing from serialized output";
    // Label order inside the series is not asserted: only the presence of both
    // labels with the compiled-in values matters for scraping and grouping.
    EXPECT_NE(serialized.find("version=\"" + GetMooncakeStoreVersion() + "\""),
              std::string::npos)
        << "RPC handshake version missing from build info labels";
    EXPECT_NE(serialized.find("display_version=\"" +
                              std::string(MOONCAKE_DISPLAY_VERSION) + "\""),
              std::string::npos)
        << "display version missing from build info labels";

    // Info-style metric: the value is fixed at 1, so exactly one series is
    // emitted and its value follows the closing brace of the label set.
    EXPECT_EQ(CountOccurrences(serialized, "mooncake_build_info{"), 1u);
    const auto metric_pos = serialized.find("mooncake_build_info{");
    const auto brace_end = serialized.find('}', metric_pos);
    ASSERT_NE(brace_end, std::string::npos);
    const auto line_end = serialized.find('\n', brace_end);
    const std::string value_part =
        serialized.substr(brace_end + 1, line_end == std::string::npos
                                             ? std::string::npos
                                             : line_end - brace_end - 1);
    EXPECT_NE(value_part.find('1'), std::string::npos)
        << "build info value should be 1, got:" << value_part;
}

TEST_F(ClientMetricsTest, BuildInfoMetricKeepsCallerLabels) {
    // Caller supplied labels identify the instance; the version labels are
    // added on top of them rather than replacing them.
    std::map<std::string, std::string> static_labels = {
        {"instance_id", "12345"}, {"cluster_id", "cluster1"}};
    ClientMetric metrics(0, static_labels);

    std::string serialized;
    metrics.serialize(serialized);

    const auto metric_pos = serialized.find("mooncake_build_info{");
    ASSERT_NE(metric_pos, std::string::npos);
    const auto brace_end = serialized.find('}', metric_pos);
    ASSERT_NE(brace_end, std::string::npos);
    const std::string labels =
        serialized.substr(metric_pos, brace_end - metric_pos);

    EXPECT_NE(labels.find("instance_id=\"12345\""), std::string::npos);
    EXPECT_NE(labels.find("cluster_id=\"cluster1\""), std::string::npos);
    EXPECT_NE(labels.find("version=\"" + GetMooncakeStoreVersion() + "\""),
              std::string::npos);
}

TEST_F(ClientMetricsTest, HttpMetricsEndpointsReturnData) {
    std::unordered_set<int> used_ports;
    int master_rpc_port = GetTestPort(used_ports);
    int master_http_port = GetTestPort(used_ports);
    int http_port = GetTestPort(used_ports);
    int client_port = GetTestPort(used_ports);
    ASSERT_GT(master_rpc_port, 0);
    ASSERT_GT(master_http_port, 0);
    ASSERT_GT(http_port, 0);
    ASSERT_GT(client_port, 0);

    mooncake::testing::InProcMaster master;
    ASSERT_TRUE(master.Start(mooncake::InProcMasterConfigBuilder()
                                 .set_rpc_port(master_rpc_port)
                                 .set_http_metrics_port(master_http_port)
                                 .set_http_metadata_port(0)
                                 .build()));

    auto client = RealClient::create();
    auto setup_result = SetupClientWithHttp(
        client, "127.0.0.1:" + std::to_string(client_port),
        master.master_address(), /*enable_http=*/true, http_port);
    ASSERT_TRUE(setup_result.has_value()) << toString(setup_result.error());

    auto metrics =
        FetchUrl("http://127.0.0.1:" + std::to_string(http_port) + "/metrics");
    EXPECT_EQ(metrics.status, 200);
    EXPECT_EQ(metrics.body.find("metrics not available"), std::string::npos);
    // A request-only client does not start the storage heartbeat.
    EXPECT_EQ(metrics.body.find("mooncake_client_master_heartbeat_status_ok"),
              std::string::npos);
    EXPECT_EQ(
        metrics.body.find(
            "mooncake_client_master_heartbeat_observation_timestamp_seconds"),
        std::string::npos);

    auto summary = FetchUrl("http://127.0.0.1:" + std::to_string(http_port) +
                            "/metrics/summary");
    EXPECT_EQ(summary.status, 200);
    EXPECT_NE(summary.body.find("Client Metrics Summary"), std::string::npos);

    EXPECT_EQ(client->tearDownAll(), 0);
}

TEST_F(ClientMetricsTest, HeartbeatObservationsUseClientMetricLabels) {
    ClientMetric metrics(
        0, {{"cluster_id", "cluster1"}, {"instance_id", "12345"}});
    auto& heartbeat = metrics.master_heartbeat_metric;
    heartbeat.EndConnection(heartbeat.BeginConnection(), true);
    heartbeat.Observe(heartbeat.BeginObservation(), false, 100.5);
    std::string serialized;
    metrics.serialize(serialized);
    const std::string labels =
        "{cluster_id=\"cluster1\",instance_id=\"12345\"}";
    EXPECT_NE(serialized.find("mooncake_client_master_heartbeat_status_ok" +
                              labels + " 0\n"),
              std::string::npos);
    EXPECT_NE(
        serialized.find(
            "mooncake_client_master_heartbeat_observation_timestamp_seconds" +
            labels + " 100.500000\n"),
        std::string::npos);
}

TEST_F(ClientMetricsTest, HttpHeartbeatMetricsRecoverAfterMasterRestart) {
    ScopedEnv timeout("MC_RPC_TIMEOUT_MS");
    setenv("MC_RPC_TIMEOUT_MS", "200", 1);
    mooncake::testing::InProcMaster master;
    ASSERT_TRUE(master.Start(mooncake::InProcMasterConfigBuilder()
                                 .set_http_metadata_port(0)
                                 .build()));
    std::unordered_set<int> used_ports;
    const int http_port = GetTestPort(used_ports);
    const int client_port = GetTestPort(used_ports);
    ASSERT_GT(http_port, 0);
    ASSERT_GT(client_port, 0);
    auto client = RealClient::create();
    auto setup_result = SetupClientWithHttp(
        client, "127.0.0.1:" + std::to_string(client_port),
        master.master_address(), true, http_port, 16 * 1024 * 1024);
    ASSERT_TRUE(setup_result.has_value()) << toString(setup_result.error());

    const std::string url =
        "http://127.0.0.1:" + std::to_string(http_port) + "/metrics";
    const std::string status_name =
        "mooncake_client_master_heartbeat_status_ok";
    const std::string timestamp_name =
        "mooncake_client_master_heartbeat_observation_timestamp_seconds";
    auto sample = [](const std::string& body, const std::string& name) {
        std::istringstream lines(body);
        std::string line;
        while (std::getline(lines, line)) {
            if (line.starts_with(name + "{") || line.starts_with(name + " "))
                return line;
        }
        return std::string{};
    };
    HttpResponse response;
    auto wait_for = [&](bool known) {
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(15);
        do {
            response = FetchUrl(url);
            if (response.status == 200) {
                const auto status = sample(response.body, status_name);
                const auto timestamp = sample(response.body, timestamp_name);
                if (known ? (status.ends_with(" 1") && !timestamp.empty())
                          : (status.empty() && timestamp.empty()))
                    return true;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        } while (std::chrono::steady_clock::now() < deadline);
        return false;
    };

    ASSERT_TRUE(wait_for(true)) << response.body;
    EXPECT_NE(sample(response.body, status_name).find("client_mode=\"real\""),
              std::string::npos);
    const auto before = std::stod(
        sample(response.body, timestamp_name)
            .substr(sample(response.body, timestamp_name).rfind(' ') + 1));
    master.Stop();
    ASSERT_TRUE(wait_for(false)) << response.body;
    ASSERT_TRUE(
        master.Start(mooncake::InProcMasterConfigBuilder()
                         .set_rpc_port(master.rpc_port())
                         .set_http_metrics_port(master.http_metrics_port())
                         .set_http_metadata_port(0)
                         .build()));
    ASSERT_TRUE(wait_for(true)) << response.body;
    const auto timestamp = sample(response.body, timestamp_name);
    EXPECT_GT(std::stod(timestamp.substr(timestamp.rfind(' ') + 1)), before);
    EXPECT_EQ(client->tearDownAll(), 0);
}

TEST_F(ClientMetricsTest, HttpMetricsConfigParserTrimsWhitespace) {
    std::unordered_set<int> used_ports;
    int master_rpc_port = GetTestPort(used_ports);
    int master_http_port = GetTestPort(used_ports);
    int http_port = GetTestPort(used_ports);
    int client_port = GetTestPort(used_ports);
    ASSERT_GT(master_rpc_port, 0);
    ASSERT_GT(master_http_port, 0);
    ASSERT_GT(http_port, 0);
    ASSERT_GT(client_port, 0);

    mooncake::testing::InProcMaster master;
    ASSERT_TRUE(master.Start(mooncake::InProcMasterConfigBuilder()
                                 .set_rpc_port(master_rpc_port)
                                 .set_http_metrics_port(master_http_port)
                                 .set_http_metadata_port(0)
                                 .build()));

    ConfigDict config = {
        {CONFIG_KEY_LOCAL_HOSTNAME, "127.0.0.1:" + std::to_string(client_port)},
        {CONFIG_KEY_METADATA_SERVER, "P2PHANDSHAKE"},
        {CONFIG_KEY_GLOBAL_SEGMENT_SIZE, "0"},
        {CONFIG_KEY_LOCAL_BUFFER_SIZE, "0"},
        {CONFIG_KEY_PROTOCOL, "tcp"},
        {CONFIG_KEY_MASTER_SERVER_ADDR, master.master_address()},
        {CONFIG_KEY_ENABLE_CLIENT_HTTP_SERVER, " true "},
        {CONFIG_KEY_CLIENT_HTTP_PORT, " " + std::to_string(http_port) + " "},
    };

    auto client = RealClient::create();
    auto setup_result = client->setup_internal(config);
    ASSERT_TRUE(setup_result.has_value()) << toString(setup_result.error());

    auto health =
        FetchUrl("http://127.0.0.1:" + std::to_string(http_port) + "/health");
    EXPECT_EQ(health.status, 200);
    EXPECT_NE(health.body.find("\"status\":\"healthy\""), std::string::npos);

    EXPECT_EQ(client->tearDownAll(), 0);
}

TEST_F(ClientMetricsTest, HttpMetricsConfigParserRejectsInvalidIntegers) {
    const char* invalid_ports[] = {
        "9300x",
        "999999999999999999999999",
    };

    for (const char* invalid_port : invalid_ports) {
        ConfigDict config = {
            {CONFIG_KEY_LOCAL_HOSTNAME, "127.0.0.1:1"},
            {CONFIG_KEY_METADATA_SERVER, "P2PHANDSHAKE"},
            {CONFIG_KEY_GLOBAL_SEGMENT_SIZE, "0"},
            {CONFIG_KEY_LOCAL_BUFFER_SIZE, "0"},
            {CONFIG_KEY_PROTOCOL, "tcp"},
            {CONFIG_KEY_ENABLE_CLIENT_HTTP_SERVER, "true"},
            {CONFIG_KEY_CLIENT_HTTP_PORT, invalid_port},
        };

        auto client = RealClient::create();
        auto setup_result = client->setup_internal(config);
        ASSERT_FALSE(setup_result.has_value()) << invalid_port;
        EXPECT_EQ(setup_result.error(), ErrorCode::INVALID_PARAMS)
            << invalid_port;
    }
}

TEST_F(ClientMetricsTest, HttpMetricsEndpointReturns503WhenMetricsDisabled) {
    ScopedEnv metrics_env("MC_STORE_CLIENT_METRIC");
    setenv("MC_STORE_CLIENT_METRIC", "0", 1);

    std::unordered_set<int> used_ports;
    int master_rpc_port = GetTestPort(used_ports);
    int master_http_port = GetTestPort(used_ports);
    int http_port = GetTestPort(used_ports);
    int client_port = GetTestPort(used_ports);
    ASSERT_GT(master_rpc_port, 0);
    ASSERT_GT(master_http_port, 0);
    ASSERT_GT(http_port, 0);
    ASSERT_GT(client_port, 0);

    mooncake::testing::InProcMaster master;
    ASSERT_TRUE(master.Start(mooncake::InProcMasterConfigBuilder()
                                 .set_rpc_port(master_rpc_port)
                                 .set_http_metrics_port(master_http_port)
                                 .set_http_metadata_port(0)
                                 .build()));

    auto client = RealClient::create();
    auto setup_result = SetupClientWithHttp(
        client, "127.0.0.1:" + std::to_string(client_port),
        master.master_address(), /*enable_http=*/true, http_port);
    ASSERT_TRUE(setup_result.has_value()) << toString(setup_result.error());

    auto metrics =
        FetchUrl("http://127.0.0.1:" + std::to_string(http_port) + "/metrics");
    EXPECT_EQ(metrics.status, 503);
    EXPECT_NE(metrics.body.find("metrics not available"), std::string::npos);

    // `/version` is served without touching the metric collector, so disabling
    // metrics must not take it down along with `/metrics`.
    auto version =
        FetchUrl("http://127.0.0.1:" + std::to_string(http_port) + "/version");
    EXPECT_EQ(version.status, 200);
    EXPECT_NE(
        version.body.find("\"version\":\"" + GetMooncakeStoreVersion() + "\""),
        std::string::npos);
    EXPECT_NE(version.body.find("display_version"), std::string::npos);

    EXPECT_EQ(client->tearDownAll(), 0);
}

TEST_F(ClientMetricsTest, ServiceL4ReportsWithoutClientMetricsOrHttpEndpoint) {
    ScopedEnv metrics_env("MC_STORE_CLIENT_METRIC");
    setenv("MC_STORE_CLIENT_METRIC", "0", 1);
    std::unordered_set<int> used_ports;
    const int rpc_port = GetTestPort(used_ports);
    const int http_port = GetTestPort(used_ports);
    const int client_port = GetTestPort(used_ports);
    ASSERT_GT(rpc_port, 0);
    ASSERT_GT(http_port, 0);
    ASSERT_GT(client_port, 0);
    mooncake::testing::InProcMaster master;
    ASSERT_TRUE(master.Start(mooncake::InProcMasterConfigBuilder()
                                 .set_rpc_port(rpc_port)
                                 .set_http_metrics_port(http_port)
                                 .set_http_metadata_port(0)
                                 .build()));
    auto client = Client::Create("127.0.0.1:" + std::to_string(client_port),
                                 "P2PHANDSHAKE", "tcp", std::nullopt,
                                 master.master_address());
    ASSERT_TRUE(client.has_value());
    EXPECT_FALSE((*client)->MetricsEnabled());
    const std::string endpoint = "198.51.100.61:45304";
    ASSERT_EQ((*client)->SetServiceEndpoint(endpoint), 0);
    (*client)->ObserveL4Read(true, true, 8192, 0.025);
    (*client)->ObserveL4Read(false, false, 4096, 0.050);
    (*client)->ObserveL4Restore(true, 2, 1024);
    (*client)->ObserveL4Restore(false, 1, 512);
    const std::string expected =
        "mooncake_master_service_l4_restore_bytes_total{service_endpoint=\"" +
        endpoint + "\",mode=\"prefetched\"} 1024";
    HttpResponse response{};
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(12);
    do {
        response = FetchUrl("http://127.0.0.1:" + std::to_string(http_port) +
                            "/metrics");
        if (response.body.find(expected) != std::string::npos) break;
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    } while (std::chrono::steady_clock::now() < deadline);
    EXPECT_EQ(response.status, 200);
    EXPECT_NE(response.body.find(expected), std::string::npos) << response.body;
    EXPECT_NE(response.body.find(
                  "mooncake_master_service_l4_read_duration_seconds_bucket"),
              std::string::npos);
    EXPECT_NE(response.body.find("mode=\"on_demand\",result=\"failure\"} 4096"),
              std::string::npos);
    client->reset();
}

TEST_F(ClientMetricsTest, HttpMetricsPortConflictDoesNotFailSetup) {
    std::unordered_set<int> used_ports;
    int master_rpc_port = GetTestPort(used_ports);
    int master_http_port = GetTestPort(used_ports);
    int http_port = GetTestPort(used_ports);
    int first_client_port = GetTestPort(used_ports);
    int second_client_port = GetTestPort(used_ports);
    ASSERT_GT(master_rpc_port, 0);
    ASSERT_GT(master_http_port, 0);
    ASSERT_GT(http_port, 0);
    ASSERT_GT(first_client_port, 0);
    ASSERT_GT(second_client_port, 0);

    mooncake::testing::InProcMaster master;
    ASSERT_TRUE(master.Start(mooncake::InProcMasterConfigBuilder()
                                 .set_rpc_port(master_rpc_port)
                                 .set_http_metrics_port(master_http_port)
                                 .set_http_metadata_port(0)
                                 .build()));

    auto first_client = RealClient::create();
    auto first_setup = SetupClientWithHttp(
        first_client, "127.0.0.1:" + std::to_string(first_client_port),
        master.master_address(), /*enable_http=*/true, http_port);
    ASSERT_TRUE(first_setup.has_value()) << toString(first_setup.error());

    auto second_client = RealClient::create();
    auto second_setup = SetupClientWithHttp(
        second_client, "127.0.0.1:" + std::to_string(second_client_port),
        master.master_address(), /*enable_http=*/true, http_port);
    EXPECT_TRUE(second_setup.has_value()) << toString(second_setup.error());

    EXPECT_EQ(second_client->tearDownAll(), 0);
    EXPECT_EQ(first_client->tearDownAll(), 0);
}

TEST_F(ClientMetricsTest, HttpMetricsAutoPortsKeepEightClientsAccessible) {
    ScopedEnv metrics_env("MC_STORE_CLIENT_METRIC");
    setenv("MC_STORE_CLIENT_METRIC", "1", 1);
    mooncake::testing::InProcMaster master;
    ASSERT_TRUE(master.Start(mooncake::InProcMasterConfigBuilder()
                                 .set_http_metadata_port(0)
                                 .build()));

    // Observe the actual bound ports advertised to users, not preselected ports.
    class PortLogSink : public google::LogSink {
       public:
        PortLogSink() { google::AddLogSink(this); }
        ~PortLogSink() override { google::RemoveLogSink(this); }
        void send(google::LogSeverity, const char*, const char*, int,
                  const struct ::tm*, const char* message, size_t length) override {
            const std::string text(message, length);
            const std::string prefix = "Client HTTP server started on port ";
            const auto offset = text.find(prefix);
            if (offset == std::string::npos) return;
            const int port = std::stoi(text.substr(offset + prefix.size()));
            std::lock_guard<std::mutex> lock(mutex_);
            ports_.push_back(port);
        }
        std::vector<int> ports() {
            std::lock_guard<std::mutex> lock(mutex_);
            return ports_;
        }

       private:
        std::mutex mutex_;
        std::vector<int> ports_;
    } log_sink;

    std::vector<std::shared_ptr<RealClient>> clients;
    // Four TP=2 services share the same network namespace: eight live Clients.
    for (int i = 0; i < 8; ++i) {
        auto client = RealClient::create();
        clients.push_back(client);
        auto setup = SetupClientWithHttp(client, "127.0.0.1",
                                         master.master_address(), true, 0);
        ASSERT_TRUE(setup.has_value()) << toString(setup.error());
        const auto snapshot = client->get_client_metrics();
        ASSERT_TRUE(snapshot.has_value());
        EXPECT_NE(snapshot->find("# HELP"), std::string::npos);
    }
    const auto ports = log_sink.ports();
    ASSERT_EQ(ports.size(), clients.size());
    const std::unordered_set<int> distinct_ports(ports.begin(), ports.end());
    EXPECT_EQ(distinct_ports.size(), clients.size());
    for (int port : ports) {
        ASSERT_GT(port, 0);
        const auto endpoint = "http://127.0.0.1:" + std::to_string(port);
        EXPECT_EQ(FetchUrl(endpoint + "/health").status, 200);
        const auto metrics = FetchUrl(endpoint + "/metrics");
        EXPECT_EQ(metrics.status, 200);
        EXPECT_NE(metrics.body.find("# HELP"), std::string::npos);
    }
    for (auto& client : clients) {
        EXPECT_EQ(client->tearDownAll(), 0);
        EXPECT_FALSE(client->get_client_metrics().has_value());
    }
}

TEST_F(ClientMetricsTest, EmbeddedSnapshotDoesNotRequireHttpListener) {
    ScopedEnv metrics_env("MC_STORE_CLIENT_METRIC");
    setenv("MC_STORE_CLIENT_METRIC", "1", 1);
    mooncake::testing::InProcMaster master;
    ASSERT_TRUE(master.Start(mooncake::InProcMasterConfigBuilder()
                                 .set_http_metadata_port(0)
                                 .build()));
    auto client = RealClient::create();
    EXPECT_FALSE(client->get_client_metrics().has_value());
    auto setup = SetupClientWithHttp(client, "127.0.0.1",
                                     master.master_address(), false, 0);
    ASSERT_TRUE(setup.has_value()) << toString(setup.error());
    ASSERT_TRUE(client->get_client_metrics().has_value());
    EXPECT_NE(client->get_client_metrics()->find("mooncake_build_info"),
              std::string::npos);
    EXPECT_EQ(client->tearDownAll(), 0);
    EXPECT_FALSE(client->get_client_metrics().has_value());
}

TEST_F(ClientMetricsTest, EmbeddedSnapshotCanRaceWithTeardown) {
    ScopedEnv metrics_env("MC_STORE_CLIENT_METRIC");
    setenv("MC_STORE_CLIENT_METRIC", "1", 1);
    mooncake::testing::InProcMaster master;
    ASSERT_TRUE(master.Start(mooncake::InProcMasterConfigBuilder()
                                 .set_http_metadata_port(0)
                                 .build()));
    auto client = RealClient::create();
    ASSERT_TRUE(SetupClientWithHttp(client, "127.0.0.1",
                                    master.master_address(), false, 0)
                    .has_value());
    std::atomic<bool> stopped{false};
    std::atomic<bool> started{false};
    std::atomic<size_t> snapshots{0};
    std::thread reporter([&] {
        while (!stopped.load()) {
            if (client->get_client_metrics()) snapshots.fetch_add(1);
            started.store(true);
        }
    });
    while (!started.load()) std::this_thread::yield();
    const auto result = client->tearDownAll();
    stopped.store(true);
    reporter.join();
    EXPECT_EQ(result, 0);
    EXPECT_GT(snapshots.load(), 0);
    EXPECT_FALSE(client->get_client_metrics().has_value());
}

}  // namespace mooncake::test
