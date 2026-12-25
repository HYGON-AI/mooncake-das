#include <chrono>
#include <csignal>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <limits>
#include <thread>

#include <gflags/gflags.h>
#include <glog/logging.h>

#include "glog_compat.h"
#include "moonindex/config.h"
#include "moonindex/rpc_server.h"
#include "moonindex/types.h"

DEFINE_bool(check, false, "Check MoonIndex server initialization and exit");
DEFINE_string(listen_address, "0.0.0.0", "RPC listen IP address");
DEFINE_int32(listen_port, 50051, "RPC listen port (0 for ephemeral port)");
DEFINE_uint64(bucket_capacity, 0,
              "Cluster-wide bucket capacity in bytes (required to start)");
DEFINE_uint64(alignment, 4096, "Cluster-wide bucket alignment in bytes");
DEFINE_uint32(rpc_io_threads, 4, "Number of coro_rpc IO threads");
DEFINE_uint32(read_pool_threads, 32, "Number of read worker pool threads");
DEFINE_uint32(read_pool_queue_size, 2048, "Read worker pool queue capacity");
DEFINE_uint32(write_lanes, 2, "Number of write allocation lanes per server");
DEFINE_uint32(object_index_shards,
              mooncake::moonindex::kDefaultObjectIndexShards,
              "Number of ObjectIndex shards (power of two in [1, 131072])");
DEFINE_uint32(write_lane_queue_size, 1024, "Per-lane write queue capacity");
DEFINE_uint32(write_end_pool_threads, 4, "Number of BatchPutEnd pool threads");
DEFINE_uint32(write_end_queue_size, 2048, "BatchPutEnd pool queue capacity");
DEFINE_uint32(invalidate_queue_size, 1024,
              "Missing-bucket verification queue capacity");
DEFINE_uint32(max_read_batch_keys, 4096,
              "Maximum keys per BatchGetReplicaList/BatchExistKey request");

namespace {

volatile std::sig_atomic_t g_stop_requested = 0;

void HandleSignal(int /*signum*/) { g_stop_requested = 1; }

mooncake::moonindex::ServerConfig BuildConfigFromFlags() {
    mooncake::moonindex::ServerConfig config;
    config.bucket_capacity = FLAGS_bucket_capacity;
    config.alignment = FLAGS_alignment;
    config.rpc_io_threads = FLAGS_rpc_io_threads;
    config.read_pool_threads = FLAGS_read_pool_threads;
    config.read_pool_queue_size = FLAGS_read_pool_queue_size;
    config.write_lanes_per_server = FLAGS_write_lanes;
    config.object_index_shards = FLAGS_object_index_shards;
    config.write_lane_queue_size = FLAGS_write_lane_queue_size;
    config.write_end_pool_threads = FLAGS_write_end_pool_threads;
    config.write_end_queue_size = FLAGS_write_end_queue_size;
    config.invalidate_queue_size = FLAGS_invalidate_queue_size;
    config.max_read_batch_keys = FLAGS_max_read_batch_keys;
    return config;
}

}  // namespace

int main(int argc, char* argv[]) {
    gflags::ParseCommandLineFlags(&argc, &argv, true);
    mooncake::InitGoogleLoggingOnce(argv[0]);

    if (argc != 1) {
        LOG(ERROR) << "Unexpected positional argument: " << argv[1];
        return EXIT_FAILURE;
    }

    if (FLAGS_listen_port < 0 ||
        FLAGS_listen_port > std::numeric_limits<uint16_t>::max()) {
        LOG(ERROR) << "Invalid --listen_port: " << FLAGS_listen_port;
        return EXIT_FAILURE;
    }

    auto config = BuildConfigFromFlags();

    if (FLAGS_check) {
        if (config.bucket_capacity != 0 && !config.Validate()) {
            LOG(ERROR) << "Invalid MoonIndex ServerConfig flags";
            return EXIT_FAILURE;
        }
        std::cout << "MoonIndex server initialization check passed\n";
        return EXIT_SUCCESS;
    }

    if (!config.Validate()) {
        LOG(ERROR) << "Invalid MoonIndex ServerConfig; ensure "
                      "--bucket_capacity and pool parameters are valid.";
        return EXIT_FAILURE;
    }

    const auto local_epoch = mooncake::moonindex::GenerateServerEpoch();
    const auto epoch_text = mooncake::moonindex::FormatServerEpoch(local_epoch);
    if (!epoch_text) {
        LOG(ERROR) << "Failed to generate canonical server_epoch UUID v4";
        return EXIT_FAILURE;
    }

    mooncake::moonindex::RpcServerOptions options{
        FLAGS_listen_address,
        static_cast<uint16_t>(FLAGS_listen_port),
    };
    mooncake::moonindex::RpcServer server(config, local_epoch, options);
    const auto rc = server.Start(/*mark_ready=*/true);
    if (rc != mooncake::moonindex::ErrorCode::OK) {
        LOG(ERROR) << "Failed to start MoonIndex RPC server on "
                   << options.listen_address << ":" << options.listen_port;
        return EXIT_FAILURE;
    }

    std::signal(SIGINT, HandleSignal);
    std::signal(SIGTERM, HandleSignal);

    LOG(INFO) << "MoonIndex RPC server listening on " << server.listen_address()
              << ":" << server.port() << " epoch=" << *epoch_text
              << " (data-plane handlers stubbed until D2/D3 wiring)";

    while (!g_stop_requested) {
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }

    LOG(INFO) << "Stopping MoonIndex RPC server on port " << server.port();
    server.Stop();
    return EXIT_SUCCESS;
}
