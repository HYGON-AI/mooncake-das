#include <fcntl.h>
#include <unistd.h>

#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <exception>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "client_service.h"
#include "crc32c.h"
#include "host_buffers.h"
#include "moonindex/bucket_file.h"
#include "moonindex/setup.h"
#include "storage/distributed/distributed_storage_backend.h"

namespace mooncake::test {

// The same test peer used by Store's bucket tests. Place barriers on the
// one real writer queue without replacing the backend or the RPC channel.
class DfsBucketClientTest {
   public:
    static void Enqueue(Client& client, std::function<void()> task) {
        client.write_thread_pool_.enqueue(std::move(task));
    }
};

}  // namespace mooncake::test

namespace {

using namespace mooncake;
using namespace std::chrono_literals;
namespace fs = std::filesystem;
constexpr size_t kCount = 32;
constexpr size_t kBytes = 128 * 1024;
constexpr size_t kBatch = kCount * kBytes;
constexpr auto kDfs = ReadSourcePolicy::DFS_ONLY;
using Keys = std::vector<std::string>;

void Check(bool ok, const std::string& message) {
    if (!ok) throw std::runtime_error(message);
}

// All events live in a unique local directory shared by the test processes.
struct Events {
    fs::path dir;

    void Signal(const std::string& name, const std::string& value = "ok") {
        const auto tmp = dir / (name + ".tmp");
        std::ofstream out(tmp);
        out << value << '\n';
        out.close();
        Check(out.good(), "signal failed: " + name);
        fs::rename(tmp, dir / name);
    }

    std::string Wait(const std::string& name) {
        const auto deadline = std::chrono::steady_clock::now() + 15s;
        while (std::chrono::steady_clock::now() < deadline) {
            std::string value;
            if (std::ifstream(dir / name) >> value) return value;
            std::this_thread::sleep_for(5ms);
        }
        throw std::runtime_error("timeout waiting for " + name);
    }
};

std::string Value(size_t index) {
    std::string data(kBytes, '\0');
    for (size_t j = 0; j < data.size(); ++j) {
        data[j] = static_cast<char>(index * 31 + j * 17 + (j >> 12));
    }
    return data;
}

class DfsClient : public Client {
   public:
    DfsClient(const ClientOptions& options, const DfsOptions& dfs)
        : Client("127.0.0.1:" + std::to_string(::getpid() % 30000 + 20000),
                 "P2PHANDSHAKE", "tcp", {}, "default", dfs, options) {
        constexpr size_t capacity = 4 * kBatch;
        SetUnifiedDfsBuffer(ClientBufferAllocator::create(capacity), capacity);
        Check(GetDedicatedDfsBackend() != nullptr, "missing DFS backend");
    }
};

// Observe the actual writer descriptor while the last pwritev has returned
// but the completion group has not yet been assembled.
std::string DirectBucket(const fs::path& directory) {
    for (const auto& entry : fs::directory_iterator("/proc/self/fd")) {
        std::error_code ec;
        const auto path = fs::read_symlink(entry.path(), ec);
        if (ec || path.parent_path() != directory ||
            !path.filename().string().starts_with("bucket_")) {
            continue;
        }
        const int fd = std::stoi(entry.path().filename().string());
        const int flags = ::fcntl(fd, F_GETFL);
        const auto mode = flags & O_ACCMODE;
        Check(flags >= 0 && (flags & O_DIRECT) && mode == O_RDWR,
              "expected O_DIRECT writer");
        std::cout << "direct_fd=" << fd << " flags=" << flags
                  << " file=" << path << std::endl;
        return path.filename().string();
    }
    throw std::runtime_error("no open bucket for registered epoch");
}

struct WriteGate {
    Events events;
    fs::path directory;
    size_t writes = 0;
    std::exception_ptr failure;

    // Both callbacks run on the same worker. An observer cannot propagate
    // exceptions through IoScope's destructor. Check them after the fence.
    void Before() noexcept {
        try {
            events.Wait("start_io");
        } catch (...) {
            failure = std::current_exception();
        }
    }

    void OnIo(const FsIoObservation& io) noexcept {
        if (!io.write || failure) return;
        try {
            Check(io.path == FsIoPath::kDirect && io.success &&
                      io.bytes == kBytes,
                  "unexpected positional write");
            if (++writes == kCount) {
                events.Signal("written", DirectBucket(directory));
                events.Wait("publish");
            }
        } catch (...) {
            failure = std::current_exception();
        }
    }
};

void Write(Client& client, const Keys& keys, Events events,
           const fs::path& directory) {
    events.Wait("reader_ready");
    auto gate = std::make_shared<WriteGate>();
    gate->events = events;
    gate->directory = directory;
    client.GetDedicatedDfsBackend()->SetIoObserver(
        [gate](const FsIoObservation& io) { gate->OnIo(io); });
    std::vector<std::string> values(kCount);
    std::vector<std::vector<Slice>> inputs(kCount);
    for (size_t i = 0; i < kCount; ++i) {
        values[i] = Value(i);
        inputs[i] = {{values[i].data(), kBytes}};
    }
    test::DfsBucketClientTest::Enqueue(client, [gate] { gate->Before(); });
    ReplicateConfig cfg;
    cfg.replica_num = 0;
    cfg.dfs_replica_num = 1;
    const auto put = client.BatchPutWithPolicy(keys, inputs, cfg, {}, false);
    Check(put.size() == kCount, "short BatchPut result");
    for (const auto& item : put) Check(item.has_value(), "BatchPut failed");
    for (auto& data : values) std::fill(data.begin(), data.end(), '!');
    events.Signal("queued");

    // FIFO guarantees that RunAsyncDfsWrite (including V2 Finish) returned.
    auto done = std::make_shared<std::promise<void>>();
    auto ready = done->get_future();
    test::DfsBucketClientTest::Enqueue(client, [done] { done->set_value(); });
    Check(ready.wait_for(30s) == std::future_status::ready, "write timeout");
    if (gate->failure) std::rethrow_exception(gate->failure);
    Check(gate->writes == kCount, "wrong direct write count");
    events.Signal("completed");
    std::cout << "source_reused=1 direct_writes=" << gate->writes
              << " completion_returned=1" << std::endl;
    events.Wait("verified");
}

void CheckPending(Client& client, const Keys& keys, const char* stage) {
    auto exists = client.BatchIsExist(keys, kDfs);
    auto query = client.BatchQuery(keys, kDfs);
    Check(exists.size() == kCount && query.size() == kCount, "short query");
    for (size_t i = 0; i < kCount; ++i) {
        Check(exists[i] && !*exists[i], "expected false before End");
        Check(!query[i] && query[i].error() == ErrorCode::OBJECT_NOT_FOUND,
              "expected a clean miss before End");
    }
    std::cout << "stage=" << stage << " get_misses=32 exist_false=32"
              << std::endl;
}

void CheckDisk(const fs::path& path) {
    // Observer bytes are requested lengths. Independently read the file in
    // the reader process to prove all payloads are present before End.
    std::unique_ptr<char, decltype(&std::free)> buffer(
        static_cast<char*>(std::aligned_alloc(4096, kBatch)), std::free);
    Check(buffer != nullptr, "aligned allocation failed");
    const int fd = ::open(path.c_str(), O_RDONLY | O_DIRECT | O_NOFOLLOW);
    Check(fd >= 0, "cannot directly open written bucket");
    const auto n = ::pread(fd, buffer.get(), kBatch, 0);
    ::close(fd);
    Check(n == static_cast<ssize_t>(kBatch), "short direct disk read");
    for (size_t i = 0; i < kCount; ++i) {
        Check(!std::memcmp(buffer.get() + i * kBytes, Value(i).data(), kBytes),
              "disk value differs from staged source");
    }
    std::cout << "before_end_physical_bytes=" << n << std::endl;
}

void Read(Client& client, Keys keys, Events events, const fs::path& directory,
          const std::string& epoch) {
    std::reverse(keys.begin(), keys.end());
    events.Signal("reader_ready");
    events.Wait("queued");
    CheckPending(client, keys, "before_write");
    events.Signal("start_io");
    const auto file = events.Wait("written");
    CheckDisk(directory / file);
    CheckPending(client, keys, "after_write_before_end");
    events.Signal("publish");
    events.Wait("completed");

    auto mixed = keys;
    mixed.insert(mixed.begin() + 7, "not-written");
    auto exists = client.BatchIsExist(mixed, kDfs);
    Check(exists.size() == mixed.size(), "short existence reply");
    for (size_t i = 0; i < mixed.size(); ++i) {
        Check(exists[i] && *exists[i] == (i != 7), "wrong existence order");
    }
    const auto query = client.BatchQuery(keys, kDfs);
    Check(query.size() == kCount, "short published reply");
    std::vector<QueryResult> locations;
    std::vector<std::string> output(kCount, std::string(kBytes, '\0'));
    std::vector<std::vector<Slice>> buffers(kCount);
    for (size_t i = 0; i < kCount; ++i) {
        const auto& item = query[i];
        const auto index = kCount - 1 - i;
        Check(item && item->replicas.size() == 1 &&
                  item->replicas.front().is_dfs_replica(),
              "missing published DFS location");
        const auto& loc = item->replicas.front().get_dfs_descriptor();
        Check(moonindex::BucketFileName(loc.shard_idx) == file &&
                  loc.file_path == epoch && loc.offset == index * kBytes &&
                  loc.object_size == kBytes && loc.aligned_size == kBytes,
              "wrong bucket, epoch, order, offset or size");
        const auto expected = Value(index);
        Check(item->object_checksum == Crc32cValue(expected.data(), kBytes),
              "published checksum mismatch");
        locations.emplace_back(*item);
        buffers[i] = {{output[i].data(), kBytes}};
    }
    const auto results = client.BatchGet(keys, locations, buffers, true);
    Check(results.size() == kCount, "short BatchGet result");
    for (size_t i = 0; i < kCount; ++i) {
        Check(results[i] && output[i] == Value(kCount - 1 - i),
              "wrong data returned by BatchGet");
    }
    std::cout << "after_end_get=32 exist_true=32 exist_false=1 reversed=1"
              << " crc32c_checked=32 bytes=" << kBatch << std::endl;
    events.Signal("verified");
}

}  // namespace

int main(int argc, char** argv) {
    try {
        Check(argc == 7, "expected role, root, cluster, etcd, epoch, events");
        const std::string role = argv[1], root = argv[2], epoch = argv[5];
        const auto directory = fs::canonical(root) / ("epoch_" + epoch);
        mooncake::moonindex::test::EnableHostBuffers();
        DistributedStorageConfig storage;
        storage.fsdir = root;
        storage.fs_adapter_type = "posix";
        storage.allocator_type = DfsAllocatorType::BUCKET;
        storage.bucket_capacity = 4ULL << 30;
        storage.alignment = 4096;
        storage.direct_write_enabled = true;
        storage.direct_read_enabled = true;
        storage.eviction_enabled = false;
        ClientOptions options;
        constexpr unsigned timeout_ms = 5000;
        ConfigureMoonIndex(options, storage, argv[3], argv[4], "default",
                           timeout_ms);
        DfsOptions dfs;
        dfs.dfs_write_threads = 1;
        DfsClient client(options, dfs);
        std::cout << "role=" << role << " pid=" << ::getpid()
                  << " client_id=" << UuidToString(client.getClientId())
                  << " epoch=" << epoch << std::endl;
        Keys keys;
        for (size_t i = 0; i < kCount; ++i) {
            keys.push_back("b32-" + std::to_string(i));
        }
        Events events{argv[6]};
        if (role == "writer") {
            Write(client, keys, events, directory);
        } else {
            Check(role == "reader", "unknown role");
            Read(client, keys, events, directory, epoch);
        }
        return 0;
    } catch (const std::exception& e) {
        std::cerr << "MoonIndex client failed: " << e.what() << '\n';
        return 1;
    }
}
