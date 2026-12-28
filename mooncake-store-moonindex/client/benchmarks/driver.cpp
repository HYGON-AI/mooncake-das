#include "driver.h"

#include <unistd.h>

#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <map>
#include <stdexcept>
#include <utility>
#include <vector>

#include "../tests/host_buffers.h"
#include "crc32c.h"
#include "publication.h"
#include "storage/distributed/distributed_storage_backend.h"

namespace mooncake::moonindex::bench {
namespace {

using Code = mooncake::ErrorCode;
using Status = std::vector<Code>;
using Clock = std::chrono::steady_clock;
constexpr auto kDfs = ReadSourcePolicy::DFS_ONLY;

uint64_t ElapsedNs(Clock::time_point start) {
    using namespace std::chrono;
    return duration_cast<nanoseconds>(Clock::now() - start).count();
}

ReplicateConfig DfsOnly() {
    ReplicateConfig cfg;
    cfg.replica_num = 0;
    cfg.dfs_replica_num = 1;
    return cfg;
}

DfsOptions WriterOptions(size_t threads) {
    DfsOptions dfs;
    dfs.dfs_write_threads = threads;
    return dfs;
}

std::string ClientAddress(const Options& cfg) {
    if (!cfg.client_address.empty()) return cfg.client_address;
    return "127.0.0.1:" + std::to_string(::getpid() % 30000 + 20000);
}

class DfsClient final : public Client {
   public:
    DfsClient(const ClientOptions& opts, const Options& cfg, FsIoObserver io)
        : Client(ClientAddress(cfg), "P2PHANDSHAKE", "tcp", {}, "default",
                 WriterOptions(cfg.dfs_write_threads), opts) {
        auto backend = GetDedicatedDfsBackend();
        if (!backend) throw std::runtime_error("missing DFS backend");
        backend->SetIoObserver(std::move(io));
        const auto capacity = cfg.buffer_bytes;
        SetUnifiedDfsBuffer(ClientBufferAllocator::create(capacity), capacity);
    }
};

// Use a stable FNV-1a seed over the entire key, including the numeric suffix.
// The payload is independent of request order, worker and process.
void Fill(void* dst, size_t size, const std::string& key) {
    uint64_t seed = 14695981039346656037ULL;
    for (unsigned char c : key) seed = (seed ^ c) * 1099511628211ULL;
    auto* bytes = static_cast<unsigned char*>(dst);
    for (size_t i = 0; i < size; ++i) {
        const auto lane = seed >> ((i % 8) * 8);
        bytes[i] = static_cast<unsigned char>(lane + i * 17 + (i >> 12));
    }
}

struct Buffers {
    std::vector<std::vector<Slice>> slices;
    // Keep timed-out DFS reads alive until their last in-flight I/O returns.
    std::vector<std::shared_ptr<void>> owners;

    Buffers(size_t count, size_t bytes, size_t alignment) : slices(count) {
        owners.reserve(count);
        for (auto& row : slices) {
            void* ptr = nullptr;
            if (posix_memalign(&ptr, alignment, bytes)) throw std::bad_alloc();
            owners.emplace_back(ptr, std::free);
            row.push_back({ptr, bytes});
        }
    }
};

}  // namespace

struct Engine::Impl {
    const size_t bytes;
    const std::chrono::steady_clock::time_point deadline;
    // Channel callbacks use tracker until the last writer has drained.
    Publication tracker;
    ClientOptions options;
    DfsClient client;
    MoonIndexClient index;

    Impl(const Options& cfg, std::shared_ptr<RpcObserver> observer,
         FsIoObserver io)
        : bytes(cfg.value_bytes),
          deadline(cfg.deadline),
          options(OpenClient(cfg, std::move(observer), tracker)),
          client(options, cfg, std::move(io)),
          index(options.moonindex->router, client.getClientId(),
                options.moonindex->capacity, options.moonindex->alignment,
                options.moonindex->timeout_ms,
                options.moonindex->routing_namespace) {}

    void Put(const Request& req, Status& status, Result& result) {
        using namespace std::chrono;
        Buffers batch(req.keys.size(), bytes, index.alignment());
        for (size_t i = 0; i < req.keys.size(); ++i) {
            Fill(batch.owners[i].get(), bytes, req.keys[i]);
        }
        auto pending = tracker.Watch(req.keys);
        auto start = steady_clock::now();
        auto puts = client.BatchPutWithRouting(req.keys, batch.slices,
                                               DfsOnly(), req.route_hints);
        result.accepted_ns = ElapsedNs(start);
        result.accepted = std::count_if(puts.begin(), puts.end(),
                                        [](auto& p) { return p.has_value(); });
        const auto left =
            duration_cast<milliseconds>(deadline - steady_clock::now());
        const auto terminal = pending->Wait(puts, left);
        result.terminal_ns = ElapsedNs(start);
        for (size_t i = 0; i < status.size(); ++i) {
            if (!terminal.at(i)) status[i] = terminal[i].error();
        }
    }

    void Exist(const Request& req, Status& status) {
        const auto reply =
            client.BatchIsExistWithRouting(req.keys, kDfs, req.route_hints);
        for (size_t i = 0; i < status.size(); ++i) {
            const auto& item = reply.at(i);
            if (!item) {
                status[i] = item.error();
            } else if (*item != req.hits[i]) {
                status[i] = *item ? Code::OBJECT_ALREADY_EXISTS
                                  : Code::OBJECT_NOT_FOUND;
            }
        }
    }

    void Get(const Request& req, Status& status, Result& result) {
        const auto start = Clock::now();
        const auto reply =
            client.BatchQueryWithRouting(req.keys, kDfs, req.route_hints);
        result.query_ns = ElapsedNs(start);
        Keys hits;
        std::vector<QueryResult> locations;
        std::vector<size_t> slots;
        hits.reserve(status.size());
        locations.reserve(status.size());
        slots.reserve(status.size());
        for (size_t i = 0; i < status.size(); ++i) {
            const auto& item = reply.at(i);
            if (!item) {
                if (req.hits[i] || item.error() != Code::OBJECT_NOT_FOUND) {
                    status[i] = item.error();
                }
            } else if (!req.hits[i]) {
                status[i] = Code::OBJECT_ALREADY_EXISTS;
            } else if (item->replicas.size() != 1 ||
                       !item->replicas[0].is_dfs_replica() ||
                       item->replicas[0].get_dfs_descriptor().object_size !=
                           bytes) {
                status[i] = Code::INVALID_REPLICA;
            } else {
                hits.push_back(req.keys[i]);
                locations.push_back(*item);
                slots.push_back(i);
            }
        }
        if (hits.empty()) return;
        Buffers out(hits.size(), bytes, index.alignment());
        const auto read_start = Clock::now();
        auto reads =
            client.BatchGet(hits, locations, out.slices, true, &out.owners);
        result.dfs_read_ns = ElapsedNs(read_start);
        std::string expected(bytes, '\0');
        for (size_t j = 0; j < hits.size(); ++j) {
            const auto i = slots[j];
            if (!reads.at(j)) {
                status[i] = reads[j].error();
                continue;
            }
            Fill(expected.data(), bytes, hits[j]);
            const auto* data = out.owners[j].get();
            if (locations[j].object_checksum != Crc32cValue(data, bytes) ||
                std::memcmp(data, expected.data(), bytes) != 0) {
                status[i] = Code::CHECKSUM_MISMATCH;
            }
        }
    }

    void Revoke(const Request& req, Status& status) {
        std::vector<std::vector<uint64_t>> lengths(req.keys.size(), {bytes});
        auto starts = index.BatchPutStartWithRouting(
            req.keys, lengths, DfsOnly(), req.route_hints);
        struct Group {
            std::vector<RevokeObjectMetaV2> items;
            std::vector<size_t> slots;
        };
        std::map<UUID, Group> groups;
        for (size_t i = 0; i < status.size(); ++i) {
            const auto& item = starts.at(i);
            if (!item) {
                status[i] = item.error();
                continue;
            }
            // Start already checked the DFS descriptor and bound its owner.
            const auto& loc = item->at(0).get_dfs_descriptor();
            auto& group = groups[loc.MasterEpoch()];
            group.items.push_back({req.keys[i], loc.AllocationGeneration()});
            group.slots.push_back(i);
        }
        for (const auto& [epoch, group] : groups) {
            auto reply =
                index.BatchPutRevokeV2(group.items, ReplicaType::DFS, epoch);
            for (size_t j = 0; j < group.slots.size(); ++j) {
                if (!reply.at(j)) status[group.slots[j]] = reply[j].error();
            }
        }
    }
};

Engine::Engine(const Options& cfg, std::shared_ptr<RpcObserver> observer,
               FsIoObserver io) {
    test::EnableHostBuffers();
    impl_ = std::make_unique<Impl>(cfg, std::move(observer), std::move(io));
}

Engine::~Engine() = default;

Result Engine::Run(const Request& req) {
    if (req.keys.empty() || req.hits.size() != req.keys.size()) {
        throw std::invalid_argument("invalid replay batch");
    }
    RpcBatchScope scope(req.id);
    Result result;
    Status status(req.keys.size(), Code::OK);
    if (req.op == "put") {
        impl_->Put(req, status, result);
    } else if (req.op == "get") {
        impl_->Get(req, status, result);
    } else if (req.op == "exist") {
        impl_->Exist(req, status);
    } else if (req.op == "revoke") {
        impl_->Revoke(req, status);
    } else {
        throw std::invalid_argument("unknown replay operation");
    }
    for (size_t i = 0; i < status.size(); ++i) {
        // Late read I/O and best-effort missing feedback can outlive
        // this request. Do not mix their callbacks into the next phase.
        if (status[i] == Code::DFS_BATCH_GET_TIMEOUT ||
            status[i] == Code::FILE_NOT_FOUND) {
            result.detached = true;
        }
        if (status[i] != Code::OK) {
            if (!result.failed) result.error = static_cast<int>(status[i]);
            ++result.failed;
        } else if (req.hits[i]) {
            ++result.ok;
        } else {
            ++result.miss;
        }
    }
    if (req.op == "put" || req.op == "get") {
        result.bytes = result.ok * impl_->bytes;
    }
    return result;
}

}  // namespace mooncake::moonindex::bench
