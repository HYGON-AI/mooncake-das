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
#include "dfs_process_cases.h"
#include "host_buffers.h"
#include "moonindex/bucket_file.h"
#include "moonindex/dfs_generation.h"
#include "moonindex/setup.h"
#include "storage/distributed/distributed_storage_backend.h"
#include "storage/distributed/posix_fs_adapter.h"
#include "store_metadata.h"

namespace mooncake::test {

// The same test peer used by Store's bucket tests. Place barriers on the
// one real writer queue without replacing the backend or the RPC channel.
class DfsBucketClientTest {
   public:
    static void Enqueue(Client& client, std::function<void()> task) {
        client.write_thread_pool_.enqueue(std::move(task));
    }
    static void DrainBackground(Client& client) {
        client.metadata_client_->DrainBackground();
    }
};

}  // namespace mooncake::test

namespace mooncake::moonindex::test {
using namespace std::chrono_literals;

void Check(bool ok, const std::string& message) {
    if (!ok) throw std::runtime_error(message);
}

void Events::Signal(const std::string& name, const std::string& value) {
    const auto tmp = dir / (name + ".tmp");
    std::ofstream out(tmp);
    out << value << '\n';
    out.close();
    Check(out.good(), "signal failed: " + name);
    std::filesystem::rename(tmp, dir / name);
}

std::string Events::Wait(const std::string& name) {
    const auto deadline = std::chrono::steady_clock::now() + 45s;
    while (std::chrono::steady_clock::now() < deadline) {
        std::string value;
        if (std::ifstream(dir / name) >> value) return value;
        std::this_thread::sleep_for(5ms);
    }
    throw std::runtime_error("timeout waiting for " + name);
}

std::string Value(size_t index) {
    std::string data(kBytes, '\0');
    for (size_t j = 0; j < data.size(); ++j) {
        data[j] = static_cast<char>(index * 31 + j * 17 + (j >> 12));
    }
    return data;
}

}  // namespace mooncake::moonindex::test

namespace {

using namespace mooncake;
using namespace std::chrono_literals;
namespace fs = std::filesystem;
namespace mi = mooncake::moonindex;
constexpr size_t kCount = 32;
constexpr size_t kFailed = 7;
using mi::test::Check;
using mi::test::Events;
using mi::test::kBytes;
using mi::test::Value;
constexpr size_t kBatch = kCount * kBytes;
constexpr mi::DfsLayout kLayout{4ULL << 30, 4096};
constexpr auto kDfs = ReadSourcePolicy::DFS_ONLY;
using Keys = std::vector<std::string>;

void CheckPosition(const DistributedFSDescriptor& loc, size_t index,
                   const std::string& epoch, const std::string& file) {
    const auto owner = mi::ParseServerEpoch(epoch);
    Check(owner && loc.MasterEpoch() == mi::StoreEpoch(*owner) &&
              mi::BucketFileName(loc.shard_idx) == file &&
              loc.file_path == epoch && loc.offset == index * kBytes &&
              loc.object_size == kBytes && loc.aligned_size == kBytes &&
              loc.AllocationGeneration() ==
                  mi::EncodeDfsGeneration(kLayout, loc.shard_idx, loc.offset),
          "wrong allocation at index " + std::to_string(index));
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

    // IoScope calls observers from its destructor. Defer exceptions until
    // after the writer fence.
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

void DrainWriter(Client& client, const mi::test::RpcTrace* trace) {
    // The writer FIFO only guarantees submission, not the V2 replies.
    auto done = std::make_shared<std::promise<void>>();
    auto ready = done->get_future();
    test::DfsBucketClientTest::Enqueue(client, [done] { done->set_value(); });
    Check(ready.wait_for(30s) == std::future_status::ready, "write timeout");
    if (trace) {
        Check(trace->WaitForReplies(30s), "terminal reply timeout");
    } else {
        // Only the unwrapped, single-batch B32 writer can close admission.
        test::DfsBucketClientTest::DrainBackground(client);
    }
}

// Hold the sole worker until Start has returned and the source is reused.
void PutBatch(Client& client, const Keys& keys, size_t first,
              const mi::test::RpcTrace* trace,
              const std::function<void()>& before_io) {
    std::vector<std::string> values(keys.size());
    std::vector<std::vector<Slice>> inputs(keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        values[i] = Value(first + i);
        inputs[i] = {{values[i].data(), kBytes}};
    }
    std::promise<void> release;
    auto start = release.get_future().share();
    test::DfsBucketClientTest::Enqueue(client, [start] { start.wait(); });
    ReplicateConfig cfg;
    cfg.replica_num = 0;
    cfg.dfs_replica_num = 1;
    const auto put = client.BatchPutWithPolicy(keys, inputs, cfg, {}, false);
    Check(put.size() == keys.size(), "short BatchPut result");
    for (const auto& item : put) Check(item.has_value(), "BatchPut failed");
    for (auto& data : values) std::fill(data.begin(), data.end(), '!');
    if (before_io) before_io();
    release.set_value();

    DrainWriter(client, trace);
}

void Write(Client& client, const Keys& keys, Events events,
           const fs::path& directory) {
    events.Wait("reader_ready");
    auto gate = std::make_shared<WriteGate>();
    gate->events = events;
    gate->directory = directory;
    client.GetDedicatedDfsBackend()->SetIoObserver(
        [gate](const FsIoObservation& io) { gate->OnIo(io); });
    PutBatch(client, keys, 0, nullptr, [&] {
        events.Signal("queued");
        events.Wait("start_io");
    });
    if (gate->failure) std::rethrow_exception(gate->failure);
    Check(gate->writes == kCount, "wrong direct write count");
    events.Signal("completed");
    std::cout << "source_reused=1 direct_writes=" << gate->writes
              << " completion_returned=1" << std::endl;
    events.Wait("verified");
}

// With DFE disabled, the one writer issues a direct call per object.
// Inject before the POSIX adapter creates its I/O observer scope.
struct FaultFs final : PosixFsAdapter {
    fs::path file;
    int64_t offset = -1;
    size_t injected = 0;
    size_t writes = 0;

    tl::expected<size_t, ErrorCode> DirectWriteAt(int fd, const iovec* iov,
                                                  int count,
                                                  int64_t pos) override {
        const auto path =
            fs::read_symlink("/proc/self/fd/" + std::to_string(fd));
        const int flags = ::fcntl(fd, F_GETFL);
        Check(path == file && flags >= 0 && (flags & O_DIRECT) &&
                  (flags & O_ACCMODE) == O_RDWR && count == 1 &&
                  iov->iov_len == kBytes,
              "unexpected bucket or direct write");
        if (pos == offset) {
            ++injected;
            std::cout << "inject=FILE_WRITE_FAIL file=" << file
                      << " offset=" << pos << " flags=" << flags << std::endl;
            return tl::unexpected(ErrorCode::FILE_WRITE_FAIL);
        }
        auto n = PosixFsAdapter::DirectWriteAt(fd, iov, count, pos);
        if (n && *n == kBytes) ++writes;
        return n;
    }
};

void CheckAck(const auto& call, size_t count, const UUID& client,
              const UUID& owner) {
    Check(call.client_id == client && call.epoch == owner &&
              call.type == ReplicaType::DFS && call.tenant == "default" &&
              call.items.size() == count && call.reply &&
              call.reply->size() == count,
          "wrong completion identity or size");
    for (const auto& status : *call.reply) {
        Check(status.has_value(), "V2 completion rejected");
    }
}

void CheckAction(const auto& item, const std::string& key,
                 const DistributedFSDescriptor& loc, size_t index) {
    Check(item.key == key && item.dfs_generation == loc.AllocationGeneration(),
          "wrong key or generation for " + key);
    constexpr bool end = requires { item.object_checksum; };
    if constexpr (end) {
        Check(item.object_checksum == Crc32cValue(Value(index).data(), kBytes),
              "wrong End checksum for " + key);
    }
    std::cout << "key=" << key << " bucket=" << loc.shard_idx
              << " offset=" << loc.offset << " gen=" << item.dfs_generation
              << " action=" << (end ? "EndV2" : "RevokeV2") << " status=0\n";
}

void WritePartial(Client& client, const Keys& keys, Events events,
                  const std::string& epoch, const fs::path& directory,
                  FaultFs& io, const mi::test::RpcTrace& trace,
                  const ClientOptions& options) {
    events.Wait("reader_ready");
    const auto id = client.getClientId();
    const auto started = std::chrono::steady_clock::now();
    PutBatch(client, keys, 0, &trace, [&] {
        const auto calls = trace.Snapshot();
        Check(calls.starts.size() == 1 && calls.ends.empty() &&
                  calls.revokes.empty(),
              "expected one Start before I/O");
        const auto& start = calls.starts.front();
        Check(start.client_id == id && start.keys == keys, "wrong Start");
        const auto& target = start.Location(kFailed);
        const auto file = mi::BucketFileName(target.shard_idx).value();
        for (size_t i = 0; i < kCount; ++i) {
            CheckPosition(start.Location(i), i, epoch, file);
        }
        io.file = directory / file;
        io.offset = target.offset;
    });
    const auto calls = trace.Snapshot();
    Check(io.writes == kCount - 1 && io.injected == 1 &&
              calls.starts.size() == 1 && calls.ends.size() == 1 &&
              calls.revokes.size() == 1,
          "expected one failed write and one call per action");
    const auto& start = calls.starts.front();
    const auto& end = calls.ends.front();
    const auto& revoke = calls.revokes.front();
    const auto& old = start.Location(kFailed);
    const auto owner = old.MasterEpoch();
    CheckAck(end, kCount - 1, id, owner);
    CheckAck(revoke, 1, id, owner);
    for (size_t i = 0, j = 0; i < kCount; ++i) {
        if (i == kFailed) {
            CheckAction(revoke.items.front(), keys[i], old, i);
        } else {
            CheckAction(end.items[j++], keys[i], start.Location(i), i);
        }
    }
    std::cout << "partial start_calls=1 allocated=32 end_calls=1 end_ok=31"
              << " revoke_calls=1 revoke_ok=1 direct_writes=31 injected=1"
              << std::endl;
    const auto file = io.file.filename().string();
    events.Signal("completed", file);
    events.Wait("verified");

    const Keys retry{keys[kFailed]};
    PutBatch(client, retry, kCount, &trace, [&] {
        const auto pending = trace.Snapshot();
        Check(pending.starts.size() == 2 && pending.ends.size() == 1 &&
                  pending.revokes.size() == 1,
              "expected one new Start with completion still blocked");
        const auto& next = pending.starts.back();
        Check(next.client_id == id && next.keys == retry, "wrong retry");
        CheckPosition(next.Location(0), kCount, epoch, file);
        // The Server compares Unix seconds. Stay a whole second inside
        // the TTL to distinguish fast revoke from natural replacement.
        const auto elapsed = std::chrono::steady_clock::now() - started;
        Check(elapsed < 29s, "retry could have replaced an expired slot");
        std::cout << "reallocated_ms=" << elapsed / 1ms << std::endl;
        auto index = mi::test::TraceClient(options, id);
        const ObjectMetaV2 stale{retry.front(),
                                 Crc32cValue(Value(kFailed).data(), kBytes),
                                 old.AllocationGeneration()};
        const auto late =
            index->BatchPutEndV2({stale}, ReplicaType::DFS, owner);
        const auto again =
            index->BatchPutRevokeV2(revoke.items, ReplicaType::DFS, owner);
        for (const auto* reply : {&late, &again}) {
            Check(reply->size() == 1 && !reply->front() &&
                      reply->front().error() == ErrorCode::INVALID_WRITE,
                  "stale completion should return INVALID_WRITE");
        }
    });
    const auto done = trace.Snapshot();
    Check(io.writes == kCount && io.injected == 1 && done.starts.size() == 2 &&
              done.ends.size() == 3 && done.revokes.size() == 2,
          "unexpected retry write or RPC count");
    CheckAck(done.ends.back(), 1, id, owner);
    CheckAction(done.ends.back().items.front(), retry.front(),
                done.starts.back().Location(0), kCount);
    const auto elapsed = std::chrono::steady_clock::now() - started;
    std::cout << "retry start_calls=1 stale_end=-700 stale_revoke=-700"
              << " end_ok=1 elapsed_ms=" << elapsed / 1ms << std::endl;
    events.Signal("rewritten");
    events.Wait("retry_verified");
}

void CheckPending(Client& client, const Keys& keys, const char* stage) {
    auto exists = client.BatchIsExist(keys, kDfs);
    auto query = client.BatchQuery(keys, kDfs);
    Check(exists.size() == keys.size() && query.size() == keys.size(),
          "short query");
    for (size_t i = 0; i < keys.size(); ++i) {
        Check(exists[i] && !*exists[i], "expected false before End");
        Check(!query[i] && query[i].error() == ErrorCode::OBJECT_NOT_FOUND,
              "expected a clean miss before End");
    }
    std::cout << "stage=" << stage << " get_misses=" << keys.size()
              << " exist_false=" << keys.size() << std::endl;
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

enum class Batch { Normal, Partial, Single };

void CheckPublished(Client& client, const Keys& keys, const std::string& file,
                    const std::string& epoch, Batch batch, size_t first = 0) {
    auto mixed = keys;
    auto miss = keys.size();
    if (batch == Batch::Normal) {
        miss = 7;
        mixed.insert(mixed.begin() + miss, "not-written");
    } else if (batch == Batch::Partial) {
        miss = kCount - 1 - kFailed;
    }
    auto exists = client.BatchIsExist(mixed, kDfs);
    Check(exists.size() == mixed.size(), "short existence reply");
    for (size_t i = 0; i < mixed.size(); ++i) {
        Check(exists[i] && *exists[i] == (i != miss), "wrong existence order");
    }
    const auto query = client.BatchQuery(keys, kDfs);
    Check(query.size() == keys.size(), "short published reply");
    Keys hits;
    std::vector<QueryResult> locations;
    std::vector<std::string> expected;
    for (size_t i = 0; i < keys.size(); ++i) {
        const auto& item = query[i];
        if (batch == Batch::Partial && i == miss) {
            Check(!item && item.error() == ErrorCode::OBJECT_NOT_FOUND,
                  "revoked key must be a clean miss");
            continue;
        }
        const auto index = batch == Batch::Single ? first : kCount - 1 - i;
        Check(item && item->replicas.size() == 1 &&
                  item->replicas.front().is_dfs_replica(),
              "missing published DFS location");
        const auto& loc = item->replicas.front().get_dfs_descriptor();
        if (file.empty()) {
            Check(loc.file_path == epoch && loc.object_size == kBytes &&
                      loc.aligned_size == kBytes,
                  "bad published replica");
        } else {
            CheckPosition(loc, index, epoch, file);
        }
        expected.push_back(Value(index));
        Check(item->object_checksum ==
                  Crc32cValue(expected.back().data(), kBytes),
              "published checksum mismatch");
        hits.push_back(keys[i]);
        locations.emplace_back(*item);
    }
    std::vector<std::string> output(hits.size(), std::string(kBytes, '\0'));
    std::vector<std::vector<Slice>> buffers(hits.size());
    for (size_t i = 0; i < hits.size(); ++i) {
        buffers[i] = {{output[i].data(), kBytes}};
    }
    const auto results = client.BatchGet(hits, locations, buffers, true);
    Check(results.size() == hits.size(), "short BatchGet result");
    for (size_t i = 0; i < hits.size(); ++i) {
        Check(results[i] && output[i] == expected[i],
              "wrong data returned by BatchGet");
    }
}

void Read(Client& client, Keys keys, Events events, const fs::path& directory,
          const std::string& epoch, bool partial) {
    std::reverse(keys.begin(), keys.end());
    events.Signal("reader_ready");
    if (partial) {
        const auto file = events.Wait("completed");
        CheckPublished(client, keys, file, epoch, Batch::Partial);
        std::cout << "partial get=31 exist_true=31 get_misses=1 exist_false=1"
                  << " reversed=1 crc32c_checked=31 bytes=" << kBatch - kBytes
                  << std::endl;
        events.Signal("verified");
        events.Wait("rewritten");
        CheckPublished(client, {keys[kCount - 1 - kFailed]}, file, epoch,
                       Batch::Single, kCount);
        std::cout << "retry get=1 exist_true=1 crc32c_checked=1 bytes="
                  << kBytes << std::endl;
        events.Signal("retry_verified");
        return;
    }
    events.Wait("queued");
    CheckPending(client, keys, "before_write");
    events.Signal("start_io");
    const auto file = events.Wait("written");
    CheckDisk(directory / file);
    CheckPending(client, keys, "after_write_before_end");
    events.Signal("publish");
    events.Wait("completed");

    CheckPublished(client, keys, file, epoch, Batch::Normal);
    std::cout << "after_end_get=32 exist_true=32 exist_false=1 reversed=1"
              << " crc32c_checked=32 bytes=" << kBatch << std::endl;
    events.Signal("verified");
}

// Consume the first ready bucket to trigger a refill. The fatal callback
// may close the RPC connection before the allocation reply reaches us.
void Collision(mi::test::Case& c) {
    const auto sentinel = std::stoi(c.Wait("sentinel"));
    ReplicateConfig cfg;
    cfg.replica_num = 0;
    cfg.dfs_replica_num = 1;
    auto first = c.index.BatchPutStart({"full"}, {{kBatch}}, cfg);
    Check(first.size() == 1 && first[0], "first allocation failed");
    auto next = c.index.BatchPutStart({"cross"}, {{kBytes}}, cfg);
    const auto calls = c.trace.Snapshot();
    Check(calls.starts.size() == 2 && next.size() == 1,
          "expected two Start calls");
    const auto& full = calls.starts[0].Location(0);
    Check(full.file_path == c.epoch && full.shard_idx != sentinel &&
              full.offset == 0 && full.aligned_size == kBatch,
          "expected a full first bucket");
    if (next.front()) {
        const auto& slot = calls.starts[1].Location(0);
        Check(slot.file_path == c.epoch && slot.offset == 0 &&
                  slot.shard_idx != full.shard_idx &&
                  slot.shard_idx != sentinel,
              "collision file handed out");
    } else {
        const auto error = next.front().error();
        const auto& reply = calls.starts[1].reply;
        const bool closed = !reply &&
                            reply.error() == mi::RpcFailure::Disconnected &&
                            error == ErrorCode::RPC_FAIL;
        Check(closed || error == ErrorCode::DFS_SERVICE_UNAVAILABLE ||
                  error == ErrorCode::DFS_NETWORK_TIMEOUT ||
                  error == ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS ||
                  error == ErrorCode::NO_AVAILABLE_HANDLE,
              "unexpected rollover error");
    }
    std::cout << "collision sentinel=" << sentinel
              << " rollover_ok=" << next.front().has_value() << std::endl;
}

}  // namespace

namespace mooncake::moonindex::test {

void Case::Drain() { DrainWriter(client, &trace); }

void Case::Put(const Keys& keys, size_t first,
               std::function<void()> before_io) {
    PutBatch(client, keys, first, &trace, before_io);
}

void Case::Verify(const std::string& key, size_t value_index) {
    CheckPublished(client, {key}, {}, epoch, ::Batch::Single, value_index);
}

void Case::Miss(const std::string& key) {
    CheckPending(client, {key}, "not_published");
}

}  // namespace mooncake::moonindex::test

int main(int argc, char** argv) {
    try {
        Check(argc == 7 || argc == 8,
              "expected role root cluster etcd epoch events [scenario]");
        const std::string role = argv[1], root = argv[2], epoch = argv[5];
        Check(role == "writer" || role == "reader", "unknown role");
        const std::string mode = argc == 8 ? argv[7] : "";
        const bool partial = mode == "partial";
        using namespace mooncake::moonindex::test;
        void (*run)(Case&) = nullptr;
        if (mode == "allocation") run = Allocation;
        if (mode == "expiry") run = Expiry;
        if (mode == "rollover") run = Rollover;
        if (mode == "collision") run = Collision;
        Check(mode.empty() || partial || run, "unknown scenario");
        const auto directory = fs::canonical(root) / ("epoch_" + epoch);
        mooncake::moonindex::test::EnableHostBuffers();
        DistributedStorageConfig storage;
        storage.fsdir = root;
        storage.fs_adapter_type = "posix";
        storage.allocator_type = DfsAllocatorType::BUCKET;
        storage.bucket_capacity = mode == "rollover" || mode == "collision"
                                      ? kBatch
                                      : kLayout.bucket_capacity;
        storage.alignment = kLayout.alignment;
        storage.direct_write_enabled = true;
        storage.direct_read_enabled = true;
        storage.eviction_enabled = false;
        ClientOptions options;
        constexpr unsigned timeout_ms = 5000;
        std::shared_ptr<mi::test::RpcTrace> trace;
        FaultFs* io = nullptr;
        if (run || (partial && role == "writer")) {
            std::unique_ptr<PosixFsAdapter> adapter;
            if (partial) {
                auto fault = std::make_unique<FaultFs>();
                io = fault.get();
                adapter = std::move(fault);
            } else {
                adapter = std::make_unique<PosixFsAdapter>();
            }
            trace = std::make_shared<mi::test::RpcTrace>();
            options = mi::test::TracedOptions(storage, argv[3], argv[4],
                                              std::move(adapter), trace);
        } else {
            ConfigureMoonIndex(options, storage, argv[3], argv[4], "default",
                               timeout_ms);
        }
        DfsOptions dfs;
        dfs.dfs_write_threads = 1;
        DfsClient client(options, dfs);
        std::cout << "role=" << role << " pid=" << ::getpid()
                  << " client_id=" << UuidToString(client.getClientId())
                  << " epoch=" << epoch << std::endl;
        Events events{argv[6]};
        if (run) {
            auto index = TraceClient(options, client.getClientId());
            auto writes = std::make_shared<std::atomic<size_t>>(0);
            client.GetDedicatedDfsBackend()->SetIoObserver(
                [writes](const FsIoObservation& op) {
                    if (op.write) ++*writes;
                });
            Case c{events, role == "writer", client, *index, *trace, epoch,
                   writes};
            run(c);
            return 0;
        }
        Keys keys;
        const auto prefix = partial ? "partial-" : "b32-";
        for (size_t i = 0; i < kCount; ++i) {
            keys.push_back(prefix + std::to_string(i));
        }
        if (io) {
            WritePartial(client, keys, events, epoch, directory, *io, *trace,
                         options);
        } else if (role == "writer") {
            Write(client, keys, events, directory);
        } else {
            Read(client, keys, events, directory, epoch, partial);
        }
        return 0;
    } catch (const std::exception& e) {
        std::cerr << "MoonIndex client failed: " << e.what() << '\n';
        return 1;
    }
}
