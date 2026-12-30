#include "client_service.h"
#include "bool_parser.h"
#include "common/client_buffer_allocation.h"
#include "common/network.h"
#include "crc32c.h"
#include "dfs_buffer_usage.h"
#include "device/accelerator_registry.h"
#include "embedded_master.h"
#include "ext/dfe_loader.h"
#include "file_storage.h"
#include "l4/real_client_read_internal.h"
#include "moonindex/bucket_file.h"
#include "moonindex/client.h"
#include "moonindex/dfs_generation.h"
#include "real_client.h"
#include "test_location.h"
#include "host_buffers.h"
#include "storage/distributed/dfs_read_probe.h"
#include "storage/distributed/dfs_root_identity.h"
#include "storage/distributed/dfs_io_timeout.h"
#include "storage/distributed/distributed_storage_backend.h"
#include "storage/distributed/posix_fs_adapter.h"

#include <algorithm>
#include <atomic>
#include <filesystem>
#include <cstring>
#include <cstdlib>
#include <fstream>
#include <functional>
#include <future>
#include <iostream>
#include <mutex>
#include <stdexcept>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <ylt/coro_rpc/coro_rpc_server.hpp>

namespace {
using namespace mooncake;
namespace mi = mooncake::moonindex;
namespace fs = std::filesystem;
using namespace std::chrono_literals;
constexpr char kEpoch[] = "550e8400-e29b-41d4-a716-446655440000";
constexpr char kOther[] = "550e8400-e29b-41d4-a716-446655440001";
constexpr char kThird[] = "550e8400-e29b-41d4-a716-446655440002";
// Exercise the Store's 128-item completion boundary with mixed actions.
constexpr size_t kCount = 129;
constexpr size_t kCapacity = kCount * 4096;
constexpr uint64_t kBucketOne = 1ULL << 32;
constexpr uint64_t kBucketTwo = 2ULL << 32;

void Check(bool ok, const char* what) {
    if (!ok) throw std::runtime_error(what);
}

DfsOptions TestOptions() {
    auto config = DfsOptions::FromEnvironment();
    config.dfs_write_arena_wait_ms = 50;
    return config;
}

class TestClient : public Client {
   public:
    explicit TestClient(const ClientOptions& options, size_t size = 8 << 20,
                        const DfsOptions& dfs = TestOptions())
        : Client("127.0.0.1:31001", "P2PHANDSHAKE", "tcp", {}, "default", dfs,
                 options) {
        auto allocator = ClientBufferAllocator::create(size);
        allocator->SetUsageTracker(usage, DfsBufferUsageKind::kWrite);
        SetUnifiedDfsBuffer(std::move(allocator), size);
    }
    std::shared_ptr<DfsBufferUsageTracker> usage =
        std::make_shared<DfsBufferUsageTracker>();
};

// Test files can be on a filesystem without direct I/O. Keep the actual
// positional writes, zero padding, and independent reader file descriptors.
class TestFs : public PosixFsAdapter {
   public:
    std::atomic<size_t> opens{0}, reads{0}, writes{0};
    bool deny_epoch_reads = false;
    bool reject_direct_write = false;

    tl::expected<int, ErrorCode> OpenFileReadOnly(
        const std::string& path) override {
        ++opens;
        if (deny_epoch_reads && path.find("/epoch_") != std::string::npos) {
            return tl::unexpected(ErrorCode::FILE_OPEN_FAIL);
        }
        return PosixFsAdapter::OpenFileReadOnly(path);
    }
    tl::expected<int, ErrorCode> OpenFileDirectReadWriteExisting(
        const std::string& path) override {
        ++opens;
        if (reject_direct_write) {
            return tl::unexpected(ErrorCode::NOT_SUPPORTED);
        }
        return OpenFileReadWriteExisting(path);
    }
    tl::expected<size_t, ErrorCode> ReadAt(int fd, iovec* iov, int count,
                                           int64_t offset) override {
        ++reads;
        return PosixFsAdapter::ReadAt(fd, iov, count, offset);
    }
    tl::expected<size_t, ErrorCode> DirectWriteAt(int fd, const iovec* iov,
                                                  int count,
                                                  int64_t offset) override {
        ++writes;
        return WriteAt(fd, iov, count, offset);
    }
};

class BucketServer : public mi::Channel {
   public:
    explicit BucketServer(const char* epoch = kEpoch) : epoch(epoch) {}
    const char* epoch;
    std::vector<ErrorCode> start_codes;
    size_t missing_index = 1;
    size_t stride = 4096;
    size_t base_offset = 0;
    std::atomic<int> starts{0};
    std::atomic<uint64_t> read_ms{25000};
    std::atomic<int> feedback{0};
    struct Report {
        UUID client;
        UUID owner;
        mi::Reports reports;
    };
    std::promise<std::vector<ObjectMetaV2>> completed;
    std::promise<std::vector<RevokeObjectMetaV2>> revoked;
    std::promise<Report> reported;
    std::function<void()> before_start_reply;
    std::function<void()> before_terminal_reply;
    std::atomic<int> ends{0}, revokes{0};
    bool drop_end_reply = false;
    UUID writer_id;
    std::vector<std::string> looked_up;
    std::optional<uint32_t> crc;

    mi::BatchReply<mi::Replicas> BatchPutStart(
        mi::Deadline, const mi::ChannelContext& id, const mi::Keys& keys,
        const std::vector<uint64_t>& totals, const ReplicateConfig&,
        const std::string&) override {
        ++starts;
        writer_id = id.client_id;
        mi::Batch<mi::Replicas> result;
        for (size_t i = 0; i < keys.size(); ++i) {
            if (!start_codes.empty() && start_codes.at(i) != ErrorCode::OK) {
                result.emplace_back(tl::unexpected(start_codes[i]));
                continue;
            }
            const int bucket = i == missing_index ? 2 : 1;
            const auto offset = base_offset + i * stride;
            const auto gen =
                mi::EncodeDfsGeneration(id.layout, bucket, offset).value();
            result.emplace_back(
                mi::test::Location(epoch, bucket, offset, totals[i],
                                   ReplicaStatus::PROCESSING, {}, gen));
        }
        if (before_start_reply) before_start_reply();
        return result;
    }
    mi::BatchReply<void> BatchPutEndV2(mi::Deadline,
                                       const mi::ChannelContext& client,
                                       const std::vector<ObjectMetaV2>& metas,
                                       ReplicaType type,
                                       const std::string& tenant,
                                       const UUID& owner) override {
        ++ends;
        Check(owner == mi::StoreEpoch(*mi::ParseServerEpoch(epoch)) &&
                  type == ReplicaType::DFS && tenant == "default" &&
                  client.client_id == writer_id,
              "end identity");
        completed.set_value(metas);
        if (before_terminal_reply) before_terminal_reply();
        if (drop_end_reply) return tl::unexpected(mi::RpcFailure::Timeout);
        return mi::Batch<void>(metas.size());
    }
    mi::BatchReply<void> BatchPutRevokeV2(
        mi::Deadline, const mi::ChannelContext& client,
        const std::vector<RevokeObjectMetaV2>& metas, ReplicaType type,
        const std::string& tenant, const UUID& owner) override {
        ++revokes;
        Check(owner == mi::StoreEpoch(*mi::ParseServerEpoch(epoch)) &&
                  type == ReplicaType::DFS && tenant == "default" &&
                  client.client_id == writer_id,
              "revoke identity");
        revoked.set_value(metas);
        if (before_terminal_reply) before_terminal_reply();
        return mi::Batch<void>(metas.size());
    }
    mi::BatchReply<mi::QueryResponse> BatchGetReplicaList(
        mi::Deadline, const mi::ChannelContext&, const mi::Keys& keys,
        const std::string&, ReadSourcePolicy) override {
        looked_up = keys;
        mi::Batch<mi::QueryResponse> result;
        for (const auto& key : keys) {
            const bool other = key == "other";
            const auto* file = other ? kOther : kEpoch;
            auto replicas =
                mi::test::Location(file, 1, 0, 3, ReplicaStatus::COMPLETE);
            auto sum =
                other ? std::optional<uint32_t>{Crc32cValue("xyz", 3)} : crc;
            result.emplace_back(tl::in_place, std::move(replicas),
                                read_ms.load(), sum);
        }
        return result;
    }
    mi::BatchReply<bool> BatchExistKey(mi::Deadline, const mi::ChannelContext&,
                                       const mi::Keys& keys,
                                       const std::string& tenant,
                                       ReadSourcePolicy) override {
        Check(tenant == "default", "exist tenant");
        mi::Batch<bool> result;
        for (const auto& key : keys) result.emplace_back(key == "a");
        return result;
    }
    mi::BatchReply<mi::Verify> BatchInvalidateDfsBucketsV2(
        mi::Deadline, const mi::ChannelContext& client,
        const mi::Reports& reports, const std::string&,
        const UUID& epoch) override {
        ++feedback;
        reported.set_value({client.client_id, epoch, reports});
        return mi::Batch<mi::Verify>(reports.size(),
                                     mi::Verify::MARKED_CLEANING);
    }
};

// Give each Get one real owner. Assemble both query results only at I/O.
void Select(const std::shared_ptr<mi::ServerRouter>& router, bool other) {
    using M = mi::Member;
    router->Update({{"127.0.0.1:1", *mi::ParseServerEpoch(kEpoch),
                     other ? M::DRAINING : M::READY},
                    {"127.0.0.1:2", *mi::ParseServerEpoch(kOther),
                     other ? M::READY : M::DRAINING}});
}

struct Directory {
    fs::path root = fs::temp_directory_path() / UuidToString(generate_uuid());
    std::string identity = SerializeDfsRootIdentity("test", generate_uuid());
    const size_t capacity;

    explicit Directory(const std::string& other = "xyz",
                       size_t size = kCapacity)
        : capacity(size) {
        Check(fs::create_directory(root), "create root");
        std::ofstream(root / kDfsRootIdentityFileName) << identity;
        Create(kEpoch, 1, std::string(kCapacity, '!'));
        Create(kOther, 1, other);
    }
    fs::path File(const char* epoch, uint32_t bucket = 1) const {
        const mi::BucketKey key{mi::ParseServerEpoch(epoch).value(), bucket};
        return root / mi::BucketRelativePath(key).value();
    }
    void Create(const char* epoch, uint32_t bucket, const std::string& data) {
        mi::PosixBucketFiles files(root.string());
        const mi::BucketKey key{mi::ParseServerEpoch(epoch).value(), bucket};
        Check(!files.EnsureEpochDir(key.server_epoch), "create epoch dir");
        Check(!files.Create(key, capacity).error, "server bucket creation");
        // Never create or resize a file to compensate for a wrong path.
        const auto path = File(epoch, bucket);
        Check(fs::file_size(path) == capacity, "server bucket size");
        std::fstream file(path, std::ios::in | std::ios::out);
        Check((file << data).flush().good(), "seed existing bucket");
    }
    ~Directory() {
        std::error_code ec;
        fs::remove_all(root, ec);
    }
};

ClientOptions Setup(const Directory& dir,
                    const std::shared_ptr<mi::ServerRouter>& router,
                    std::unique_ptr<TestFs> fs = std::make_unique<TestFs>(),
                    bool direct = false, size_t inflight = 8,
                    std::optional<uint64_t> timeout_ms = {}) {
    DistributedStorageConfig config;
    config.fsdir = dir.root.string();
    config.fs_adapter_type = "posix";
    config.allocator_type = DfsAllocatorType::BUCKET;
    config.alignment = 4096;
    config.bucket_capacity = dir.capacity;
    config.max_bucket_count = 16;
    config.direct_write_enabled = true;
    config.direct_read_enabled = direct;
    config.batch_get_max_inflight_batches = inflight;
    if (timeout_ms) config.batch_get_timeout_ms = *timeout_ms;
    auto storage = std::make_shared<DistributedStorageBackend>(
        FileStorageConfig{}, config, std::move(fs), dir.identity);
    Check(storage->Init().has_value(), "storage init");
    ClientOptions options;
    options.moonindex = std::make_shared<MoonIndexOptions>(
        MoonIndexOptions{router, storage, dir.capacity, 4096, 500});
    return options;
}

void CheckTierPolicy(const std::shared_ptr<mi::ServerRouter>& router) {
    MoonIndexClient api(router, {11, 22}, kCapacity, 4096, 500);
    ReplicateConfig dual;
    dual.dfs_replica_num = 1;
    std::atomic<int> calls{0};
    auto put = [&](const ReplicateConfig& tier) {
        ++calls;
        Check(tier.replica_num + tier.dfs_replica_num == 1, "one tier");
        MoonIndexClient::Results<void> result(2);
        result[tier.replica_num] = tl::unexpected(ErrorCode::TRANSFER_FAIL);
        return result;
    };
    auto result = api.BatchPut(dual, 2, true, put);
    Check(calls == 2 && result[0] && result[1], "dual write per-key result");
    result = api.BatchPut(dual, 2, false, put);
    Check(calls == 3 && result[0] && !result[1], "preserve L3 on L4 outage");
    dual.replica_num = 0;
    result = api.BatchPut(dual, 2, false, put);
    Check(calls == 3 && !result[0] &&
              result[0].error() == ErrorCode::DFS_SERVICE_UNAVAILABLE,
          "DFS-only writes require an available backend");
    result = api.BatchPut(dual, 2, true, put);
    Check(calls == 4 && !result[0] && result[1],
          "DFS-only write invoked the memory tier");
}

// Return a valid prefix and a malformed last item over TCP. A prefix from
// a structurally invalid response must never reach the file adapter.
struct BadLocationServer {
    using Wire = mi::MoonIndexRpcContract;
    std::atomic<int> starts{0}, queries{0};
    coro_rpc::coro_rpc_server server{2, 0, "127.0.0.1"};

    template <class T>
    static void SetLocation(const std::string& key, T& item) {
        item.file_path = key == "uuid" ? "invalid" : kEpoch;
        if (key == "epoch") item.file_path = kOther;
        item.shard_idx = key == "bucket" ? 0 : 1;
        if (key == "negative") item.shard_idx = INT32_MIN;
        item.object_size = key == "empty" ? 0 : 3;
        if (key == "oversized") item.object_size = uint64_t{1} << 32;
        item.aligned_size = 4096;
        if (key == "bad-alignment") item.aligned_size = 8192;
        if (key == "unaligned") item.offset = 1;
        if (key == "range") item.offset = kCapacity;
        if (key == "overflow") item.offset = UINT64_MAX - 4095;
    }

    mi::BatchPutStartResponse Start(const mi::BatchPutStartRequest& req) {
        ++starts;
        mi::BatchPutStartResponse response{mi::ErrorCode::OK, 4096, {}, {}};
        for (const auto& entry : req.items) {
            if (entry.key == "short") continue;
            mi::BatchPutStartResult location;
            location.input_index = response.key_status.size();
            SetLocation(entry.key, location);
            response.allocated_items.push_back(std::move(location));
            response.key_status.push_back(mi::ErrorCode::OK);
        }
        return response;
    }

    mi::BatchGetReplicaListResponse Query(
        const mi::BatchGetReplicaListRequest& req) {
        ++queries;
        mi::BatchGetReplicaListResponse response{
            mi::ErrorCode::OK, 0, 25000, {}};
        for (const auto& key : req.keys) {
            if (key == "short") continue;
            mi::GetReplicaListResponse item;
            item.status = mi::ErrorCode::OK;
            SetLocation(key, item);
            if (key == "zero-ttl") response.read_protection_window_ms = 0;
            if (key == "long-ttl") {
                response.read_protection_window_ms = uint64_t{1} << 32;
            }
            if (key == "extra") response.items.push_back(item);
            response.items.push_back(std::move(item));
        }
        return response;
    }

    mi::Member Listen() {
        server.register_handler<&BadLocationServer::Start>(
            this, coro_rpc::func_id<&Wire::BatchPutStart>());
        server.register_handler<&BadLocationServer::Query>(
            this, coro_rpc::func_id<&Wire::BatchGetReplicaList>());
        Check(!server.async_start().hasResult(), "start fault server");
        return {"127.0.0.1:" + std::to_string(server.port()),
                *mi::ParseServerEpoch(kEpoch), mi::Member::READY};
    }
};

void CheckRejectedLocations(Client& client, BadLocationServer& server,
                            TestFs& fs) {
    ReplicateConfig config;
    config.replica_num = 0;
    config.dfs_replica_num = 1;
    const auto opens = fs.opens.load();
    int cases = 0;
    for (const auto* bad :
         {"short", "empty", "uuid", "epoch", "range", "overflow", "bucket",
          "negative", "unaligned", "oversized", "bad-alignment"}) {
        mi::Keys keys{"prefix", bad};
        char a[4] = "abc", b[4] = "def";
        std::vector<std::vector<Slice>> input{{{a, 3}}, {{b, 3}}};
        std::unordered_map<std::string, std::vector<Slice>> output{
            {keys[0], input[0]}, {keys[1], input[1]}};
        auto put = client.BatchPut(keys, input, config);
        auto get = client.BatchGet(keys, output);
        for (const auto* reply : {&put, &get}) {
            Check(reply->size() == 2, "bad response size");
            for (const auto& item : *reply) {
                Check(!item && item.error() == ErrorCode::RPC_FAIL, bad);
            }
        }
        ++cases;
        Check(server.starts == cases && server.queries == cases,
              "missing or repeated RPC");
        Check(fs.opens == opens && !fs.reads && !fs.writes, "unexpected DFS");
        std::cout << "BadLocation " << bad
                  << " Start=1 Get=1 opens=0 reads=0 writes=0\n";
    }
    for (const auto* bad : {"zero-ttl", "long-ttl", "extra"}) {
        char data[] = "???", tail[] = "???";
        std::unordered_map<std::string, std::vector<Slice>> output{
            {"prefix", {{data, 3}}}, {bad, {{tail, 3}}}};
        const auto read = client.BatchGet({"prefix", bad}, output);
        ++cases;
        Check(read.size() == 2 && !read[0] && !read[1] &&
                  read[0].error() == ErrorCode::RPC_FAIL &&
                  read[1].error() == ErrorCode::RPC_FAIL &&
                  server.queries == cases && fs.opens == opens && !fs.reads &&
                  std::string_view(data) == "???",
              bad);
    }
    char data[4]{};
    std::vector<Slice> slices{{data, 3}};
    Check(client.Get("prefix", slices) && fs.reads && fs.opens > opens,
          "positive control did not read");
}

void CheckL3(Client& reader, const std::string& key, std::string_view value) {
    const auto query = reader.Query(key);
    std::string output(value.size(), '?');
    std::vector<Slice> slices{{output.data(), output.size()}};
    Check(query && query->replicas.size() == 1 &&
              query->replicas.front().is_memory_replica() &&
              reader.Get(key, *query, slices) && output == value,
          "independent L3 read lost the original value");
    std::cout << "dual key=" << key << " l3_bytes=" << output.size() << '\n';
}

void CheckDualFailures(Client& reader, const ReplicateConfig& dual,
                       const auto& connect, const std::vector<int>& ports);

void CheckMissingL3(const auto& connect, int port, bool fail_write);

void CheckRouting() {
    Directory dir;
    EmbeddedMaster master;
    Check(master.Start(InProcMasterConfigBuilder().build()), "start Master");
    auto server = std::make_shared<BucketServer>();
    auto router = std::make_shared<mi::ServerRouter>(
        [server](const mi::Member&) { return server; });
    router->Update(
        {{"127.0.0.1:1", *mi::ParseServerEpoch(kEpoch), mi::Member::READY}});

    const auto ports = getFreeTcpPorts(8);
    Check(ports.size() == 8, "client ports");
    auto connect = [&](int port, const ClientOptions& options,
                       const DfsOptions& dfs = DfsOptions::FromEnvironment()) {
        auto result =
            Client::Create("127.0.0.1:" + std::to_string(port), "P2PHANDSHAKE",
                           "tcp", std::nullopt, master.master_address(),
                           nullptr, {}, "default", nullptr, "", dfs, options);
        Check(result && *result, "create client");
        return *result;
    };
    constexpr size_t size = 16 * 1024 * 1024;
    auto release = [](void* p) { free_memory("tcp", p); };
    std::unique_ptr<void, decltype(release)> segment(
        allocate_buffer_allocator_memory(size, "tcp"), release);
    auto provider = connect(ports[0], {});
    auto client = connect(ports[1], Setup(dir, router));
    // The real Master cannot allocate L3 until the first segment mounts.
    CheckMissingL3(connect, ports[6], false);
    CheckMissingL3(connect, ports[7], true);
    Check(segment && provider->MountSegment(segment.get(), size), "mount");
    auto flags = provider->BatchIsExistWithRouting(
        {"legacy", "b", "c"}, ReadSourcePolicy::DEFAULT, {{"head", 0, 3}});
    Check(flags.size() == 3 &&
              std::all_of(flags.begin(), flags.end(),
                          [](const auto& item) {
                              return !item &&
                                     item.error() == ErrorCode::NOT_SUPPORTED;
                          }),
          "plain Master accepted routed existence check");
    const auto unsupported = provider->BatchQueryWithRouting(
        {"legacy"}, ReadSourcePolicy::DEFAULT, {{"head", 0, 1}});
    Check(!unsupported.at(0) &&
              unsupported.at(0).error() == ErrorCode::NOT_SUPPORTED,
          "plain Master silently accepted hints");
    auto usage = std::make_shared<DfsBufferUsageTracker>(size);
    auto allocator = ClientBufferAllocator::create(size);
    allocator->SetUsageTracker(usage, DfsBufferUsageKind::kWrite);
    client->SetUnifiedDfsBuffer(allocator, size);
    {
        BadLocationServer bad;
        auto net =
            std::make_shared<mi::ServerRouter>(mi::MakeRpcChannelFactory());
        net->Update({bad.Listen()});
        auto fs = std::make_unique<TestFs>();
        auto* counters = fs.get();
        auto probe = connect(ports[2], Setup(dir, net, std::move(fs)));
        probe->SetUnifiedDfsBuffer(ClientBufferAllocator::create(size), size);
        CheckRejectedLocations(*probe, bad, *counters);
        Check(net->Shutdown(2s), "fault server drain");
    }

    auto miss = provider->Query("other");
    Check(!miss && miss.error() == ErrorCode::OBJECT_NOT_FOUND,
          "default client must use Master");
    Check(client->IsExist("a").value_or(false), "single-key L4 fallback");
    Select(router, true);
    server->read_ms = 60000;
    auto fallback = client->Query("other");
    Check(fallback && fallback->replicas.front().is_dfs_replica(),
          "single-key DFS query");
    constexpr auto unleased = std::chrono::steady_clock::time_point::max();
    Check(fallback->lease_timeout == unleased, "single DFS lease");
    server->read_ms = 25000;

    Select(router, false);
    auto completion = server->completed.get_future();
    ReplicateConfig dual;
    dual.dfs_replica_num = 1;
    char data[] = "abc";
    std::vector<Slice> input{{data, 3}};
    Check(client->Put("a", input, {}).has_value(), "default dual put");
    Check(completion.wait_for(std::chrono::seconds(5)) ==
              std::future_status::ready,
          "L4 completion");
    auto end = completion.get();
    Check(end.size() == 1 && end[0].dfs_generation == kBucketOne,
          "L4 published");
    Check(provider->IsExist("a").value_or(false), "L3 published");

    const std::vector<std::string> keys{"a", "other"};
    Select(router, true);
    server->looked_up.clear();
    auto query = client->BatchQuery(keys);
    Check(query.size() == 2 && query[0] && query[1] &&
              query[0]->replicas.front().is_memory_replica() &&
              query[1]->replicas.front().is_dfs_replica() &&
              server->looked_up == std::vector<std::string>{"other"},
          "only L3 misses reach MoonIndex");
    Check(query[0]->lease_timeout != unleased &&
              query[1]->lease_timeout == unleased,
          "mixed query changed L3 lease or timed a DFS location");
    const auto now = std::chrono::steady_clock::now();
    for (const auto& item : query) {
        const auto cached = to_cached_query_result_response(item, now);
        const auto restored =
            from_cached_query_result_response(cached, now + 60s);
        Check(restored && !restored->IsLeaseExpired() &&
                  (restored->lease_timeout == unleased) ==
                      item->replicas.front().is_dfs_replica(),
              "cached query lost lease policy");
    }
    char a[4]{}, b[4]{};
    std::vector<std::vector<Slice>> out{{{a, 3}}, {{b, 3}}};
    auto read = client->BatchGet(keys, {*query[0], *query[1]}, out, true);
    Check(read[0] && read[1] && std::string(a) == "abc" &&
              std::string(b) == "xyz",
          "mixed L3/L4 read");

    // Keep an actual Master memory replica across DFS staging failure,
    // hard memory rejection and a saturated server queue.
    Select(router, false);
    usage->ConfigureAdmission(size, 0, 0);
    auto revoke = server->revoked.get_future();
    auto keep_memory = [&](const char* key, ErrorCode start) {
        server->start_codes = {start};
        const auto calls = server->starts.load();
        Check(client->Put(key, input, dual) && server->starts == calls + 1,
              "dual write skipped DFS or lost memory success");
        Check(provider->IsExist(key).value_or(false), "L3 rolled back");
    };
    keep_memory("staging-full", ErrorCode::OK);
    Check(revoke.wait_for(3s) == std::future_status::ready &&
              revoke.get().at(0).key == "staging-full",
          "staging failure did not revoke the DFS allocation");
    keep_memory("memory-limit", ErrorCode::NO_AVAILABLE_HANDLE);
    keep_memory("queue-full", ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    Check(server->ends == 1 && server->revokes == 1,
          "rejected Start produced a completion");
    for (auto key : {"staging-full", "memory-limit", "queue-full"}) {
        CheckL3(*provider, key, "abc");
    }
    CheckDualFailures(*provider, dual, connect, ports);
    Check(provider->UnmountSegment(segment.get(), size).has_value(),
          "unmount");
}

void RoundTrip(bool enabled) {
    Directory dir;
    auto server = std::make_shared<BucketServer>();
    auto router = std::make_shared<mi::ServerRouter>(
        [server](const mi::Member&) { return server; });
    router->Update(
        {{"127.0.0.1:1", *mi::ParseServerEpoch(kEpoch), mi::Member::READY}});
    CheckTierPolicy(router);
    ClientOptions invalid;
    invalid.moonindex = std::make_shared<MoonIndexOptions>();
    bool rejected = false;
    try {
        TestClient bad(invalid);
    } catch (const std::invalid_argument&) {
        rejected = true;
    }
    Check(rejected, "invalid options must not fall back to Master");
    auto fs = std::make_unique<TestFs>();
    auto* counters = fs.get();
    TestClient writer(Setup(dir, router, std::move(fs)));
    TestClient reader(Setup(dir, router));
    Check(!reader.IsL4Only(), "direct construction changed client mode");
    auto completion = server->completed.get_future();
    auto revoke = server->revoked.get_future();
    ReplicateConfig config;
    config.replica_num = 0;
    config.dfs_replica_num = 1;
    char value[] = "abc";
    std::vector<std::vector<Slice>> inputs(kCount, {{value, 3}});
    inputs[0] = {{value, 1}, {value + 1, 2}};
    std::vector<std::string> writes{"a", "missing"};
    for (size_t i = 2; i < kCount; ++i) writes.push_back(std::to_string(i));
    auto upsert = writer.Upsert("a", inputs[0], config);
    Check(!upsert && upsert.error() == ErrorCode::NOT_SUPPORTED,
          "unsupported DFS upsert stays off Master");
    auto accepted =
        enabled ? writer.BatchPutWithPolicy(writes, inputs, config, {}, false)
                : writer.BatchPut(writes, inputs, config);
    Check(accepted.size() == kCount, "enqueue size");
    for (auto& item : accepted) Check(item.has_value(), "enqueue");
    value[0] = '!';
    Check(completion.wait_for(std::chrono::seconds(5)) ==
              std::future_status::ready,
          "completion timeout");
    auto end = completion.get();
    Check(counters->writes > 0, "positive control did not write");
    Check(server->writer_id == writer.getClientId(),
          "use the owning Store client ID");
    // Independent CRC-32C test vector for the three staged bytes.
    const auto expected =
        enabled ? std::optional<uint32_t>{0x364b3fb7u} : std::nullopt;
    Check(revoke.wait_for(3s) == std::future_status::ready, "missing revoke");
    auto failed_items = revoke.get();
    Check(server->ends == 1 && server->revokes == 1 &&
              end.size() == kCount - 1 && failed_items.size() == 1 &&
              failed_items[0].key == "missing" &&
              failed_items[0].dfs_generation == kBucketTwo + 1,
          "129 writes produce exactly two V2 calls");
    for (size_t i = 0; i < end.size(); ++i) {
        const auto index = i == 0 ? 0 : i + 1;
        Check(end[i].key == writes[index] &&
                  end[i].dfs_generation == kBucketOne + index &&
                  end[i].object_checksum == expected,
              "allocated generation, checksum and order");
    }
    server->crc = end[0].object_checksum;
    std::ifstream file(dir.File(kEpoch));
    std::string payload(4096, '!');
    file.read(payload.data(), payload.size());
    Check(payload == "abc" + std::string(4093, '\0'), "padding");
    const std::vector<std::string> keys{"a", "other"};
    auto exists = reader.BatchIsExist(keys, ReadSourcePolicy::DFS_ONLY);
    auto typed = reader.BatchIsExistByReplicaType(keys, ReplicaType::DFS);
    for (const auto& reply : {exists, typed}) {
        Check(reply.size() == 2 && reply[0] && *reply[0] && reply[1] &&
                  !*reply[1],
              "DFS existence routing");
    }
    auto query_both = [&] {
        Select(router, false);
        auto a = reader.BatchQuery({"a"}, ReadSourcePolicy::DFS_ONLY);
        Select(router, true);
        auto b = reader.BatchQuery({"other"}, ReadSourcePolicy::DFS_ONLY);
        Select(router, false);
        a.emplace_back(std::move(b.at(0)));
        return a;
    };
    auto query = query_both();
    Check(query[0] && query[1], "query");
    Check(query[0]->object_checksum == expected, "checksum presence");
    // Keep every other field (including CRC) identical across epochs.
    QueryResult changed(std::vector<Replica::Descriptor>(query[1]->replicas),
                        query[0]->lease_timeout, query[0]->object_checksum);
    Check(l4::CompatibleSessionCacheRefresh(*query[0], *query[0]) &&
              !l4::CompatibleSessionCacheRefresh(*query[0], changed) &&
              !l4::SameGetSessionSnapshot(*query[0], changed),
          "session cache must distinguish bucket creators");
    // CRC covers only three value bytes even with a full aligned buffer.
    char a[4096]{}, b[4]{};
    std::vector<std::vector<Slice>> outputs{{{a, sizeof(a)}}, {{b, 3}}};
    Check(reader.Get("a", *query[0], outputs[0]) && std::string(a) == "abc",
          "single DFS read");
    a[0] = 0;
    auto results =
        reader.BatchGet(keys, {*query[0], *query[1]}, outputs, true);
    Check(results[0] && results[1] && std::string(a) == "abc" &&
              std::string(b) == "xyz",
          "two epochs sharing local bucket 1");
    const auto old = std::chrono::steady_clock::now() - 60s;
    QueryResult expired(std::vector<Replica::Descriptor>(query[0]->replicas),
                        old, server->crc);
    a[0] = 0;
    results = reader.BatchGet(keys, {expired, *query[1]}, outputs);
    Check(results[0] && results[1] && std::string(a) == "abc",
          "old DFS position rejected in a mixed batch");
    server->crc = Crc32cValue("abc", 3) + 1;
    auto corrupt = query_both();
    results = reader.BatchGet(keys, {*corrupt[0], *corrupt[1]}, outputs);
    if (enabled) {
        Check(!results[0] &&
                  results[0].error() == ErrorCode::CHECKSUM_MISMATCH &&
                  results[1],
              "detect a corrupt checksum when enabled");
    } else {
        Check(results[0] && results[1], "skip verification when disabled");
    }
    // Match Store semantics when the writer did not supply a checksum.
    server->crc.reset();
    auto legacy = query_both();
    results = reader.BatchGet(keys, {*legacy[0], *legacy[1]}, outputs);
    Check(results[0] && results[1], "reader accepts an unchecked object");

    const auto& original = legacy[0]->replicas[0].get_dfs_descriptor();
    Check(original.MasterEpoch() ==
                  mi::StoreEpoch(*mi::ParseServerEpoch(kEpoch)) &&
              original.AllocationGeneration() != 0,
          "backend conversion must not strip query credentials");
    auto report = server->reported.get_future();
    auto descriptors = legacy[0]->replicas;
    descriptors.front().get_dfs_descriptor().shard_idx = 2;
    QueryResult missing(std::move(descriptors), old);
    auto failed = reader.Get("missing", missing, outputs[0]);
    Check(!failed && failed.error() == ErrorCode::FILE_NOT_FOUND,
          "missing bucket");
    Check(!fs::exists(dir.File(kEpoch, 2)), "client created a missing bucket");
    Check(
        report.wait_for(std::chrono::seconds(5)) == std::future_status::ready,
        "missing bucket report timeout");
    auto request = report.get();
    Check(request.client == reader.getClientId() &&
              request.reports.size() == 1 &&
              request.owner == mi::StoreEpoch(*mi::ParseServerEpoch(kEpoch)) &&
              request.reports.front().bucket_id == 2,
          "report missing bucket to the correct epoch");
}

// The server receives a request immediately. The test owns its reply
// until it explicitly completes the RPC, with no sleeping RPC worker.
class AsyncBucket final : public BucketServer, public mi::AsyncChannel {
   public:
    using BucketServer::BucketServer;
    using Ack = mi::AsyncDone<void>;
    std::function<void(Ack)> hold;

    mi::AsyncChannel* Async() noexcept override { return this; }
    void SubmitEnd(mi::AsyncRequest<ObjectMetaV2> req, Ack done) override {
        if (++ends == 1) completed.set_value(*req.items);
        Reply(req, std::move(done));
    }
    void SubmitRevoke(mi::AsyncRequest<RevokeObjectMetaV2> req,
                      Ack done) override {
        ++revokes;
        revoked.set_value(*req.items);
        Reply(req, std::move(done));
    }
    std::promise<mi::AsyncDone<mi::Verify>> verification;
    void SubmitMissing(mi::AsyncRequest<mi::Reports::value_type> request,
                       mi::AsyncDone<mi::Verify> done) override {
        ++feedback;
        reported.set_value(
            {request.client.client_id, request.epoch, *request.items});
        verification.set_value(std::move(done));
    }
    void SubmitPing(mi::Deadline, mi::ChannelContext, UUID,
                    std::function<void(bool)> done) override {
        done(false);
    }

   private:
    void Reply(const auto& req, Ack done) {
        Check(req.epoch == mi::StoreEpoch(*mi::ParseServerEpoch(epoch)) &&
                  req.client.client_id == writer_id,
              "wrong asynchronous owner or caller");
        if (hold) {
            hold(std::move(done));
        } else {
            done(mi::Batch<void>(req.items->size()));
        }
        if (before_terminal_reply) before_terminal_reply();
    }
};

// The same two owners and window heads as the routed Session test.
struct WritePeers {
    std::shared_ptr<BucketServer> a = std::make_shared<BucketServer>();
    std::shared_ptr<BucketServer> b = std::make_shared<BucketServer>(kOther);
    std::shared_ptr<mi::ServerRouter> router;
    ReplicateConfig dfs;

    explicit WritePeers(std::shared_ptr<BucketServer> third = {},
                        std::shared_ptr<BucketServer> first_peer = {},
                        std::shared_ptr<BucketServer> second_peer = {}) {
        if (first_peer) a = std::move(first_peer);
        if (second_peer) b = std::move(second_peer);
        dfs.replica_num = 0;
        dfs.dfs_replica_num = 1;
        a->missing_index = b->missing_index = kCount;
        const auto first = mi::ParseServerEpoch(kEpoch).value();
        const auto last = mi::ParseServerEpoch(kThird).value();
        router = std::make_shared<mi::ServerRouter>(
            [first, last, left = a, right = b, third](const mi::Member& m) {
                if (third && m.epoch == last) return third;
                return m.epoch == first ? left : right;
            });
        using M = mi::Member;
        std::vector<M> members{
            {"10.0.0.1:50051", first, M::READY},
            {"10.0.0.2:50051", *mi::ParseServerEpoch(kOther), M::READY}};
        if (third) members.push_back({"10.0.0.3:50051", last, M::READY});
        router->Update(members);
    }
};

template <typename T>
T Await(std::promise<T>& event) {
    auto ready = event.get_future();
    Check(ready.wait_for(5s) == std::future_status::ready, "no completion");
    return ready.get();
}

// Observe the Store adapter boundary. The POSIX adapter can perform more
// than one syscall per range, and read workers need not finish in order.
constexpr size_t kBlock = 4096;
constexpr size_t kMaxVectors = 1024;

class BatchFs final : public TestFs {
   public:
    struct Range {
        int fd;
        size_t offset;
        size_t bytes;
        int vectors;
    };
    bool fail_middle = false;

    tl::expected<size_t, ErrorCode> ReadAt(int fd, iovec* iov, int count,
                                           int64_t offset) override {
        if (Record(fd, iov, count, offset)) {
            return tl::unexpected(ErrorCode::FILE_READ_FAIL);
        }
        return TestFs::ReadAt(fd, iov, count, offset);
    }
    tl::expected<size_t, ErrorCode> DirectWriteAt(int fd, const iovec* iov,
                                                  int count,
                                                  int64_t offset) override {
        if (Record(fd, iov, count, offset)) {
            return tl::unexpected(ErrorCode::FILE_WRITE_FAIL);
        }
        return TestFs::DirectWriteAt(fd, iov, count, offset);
    }

    std::vector<Range> Take() {
        std::lock_guard lock(mutex_);
        std::vector<Range> result;
        result.swap(ranges_);
        std::sort(result.begin(), result.end(),
                  [](auto& a, auto& b) { return a.offset < b.offset; });
        for (const auto& range : result) {
            Check(range.bytes && range.vectors > 0 &&
                      range.vectors <= static_cast<int>(kMaxVectors),
                  "invalid adapter vector count");
        }
        return result;
    }

   private:
    bool Record(int fd, const iovec* iov, int count, int64_t offset) {
        size_t bytes = 0;
        for (int i = 0; i < count; ++i) bytes += iov[i].iov_len;
        const auto start = static_cast<size_t>(offset);
        std::lock_guard lock(mutex_);
        ranges_.push_back({fd, start, bytes, count});
        return fail_middle && start < 5 * kBlock && start + bytes > 3 * kBlock;
    }

    std::mutex mutex_;
    std::vector<Range> ranges_;
};

QueryResult ReadSlot(const Directory& dir, const char* epoch, int bucket,
                     size_t offset, size_t size,
                     std::chrono::steady_clock::time_point deadline) {
    const auto gen =
        mi::EncodeDfsGeneration({dir.capacity, kBlock}, bucket, offset);
    auto replicas = mi::test::Location(
        epoch, bucket, offset, size, ReplicaStatus::COMPLETE, {}, gen.value());
    return QueryResult(std::move(replicas), deadline);
}

void CheckContiguousBatch(uint32_t count, size_t bytes, bool merge_reads) {
    Directory dir("xyz", count * bytes);
    WritePeers peers;
    peers.a->missing_index = count;
    peers.a->stride = bytes;
    auto fs = std::make_unique<BatchFs>();
    auto* io = fs.get();
    TestClient client(Setup(dir, peers.router, std::move(fs)));
    const auto& dfe = ext::DfeProvider::Instance();
    const auto check_ranges = [&](bool merge) {
        const auto ranges = io->Take();
        size_t next = 0;
        bool combined = false;
        for (auto& range : ranges) {
            Check(range.fd == ranges.front().fd && range.offset == next &&
                      range.bytes == bytes * range.vectors,
                  "noncontiguous adapter ranges");
            combined |= range.vectors > 1;
            next += range.bytes;
        }
        Check(next == count * bytes && combined == merge,
              "wrong batch coverage or unexpected fallback");
    };

    mi::Keys keys;
    std::vector<std::string> values(count, std::string(bytes, 0));
    std::vector<std::vector<Slice>> inputs;
    for (size_t i = 0; i < count; ++i) {
        keys.push_back(std::to_string(i));
        std::memset(values[i].data(), 'a' + i % 26, bytes);
        std::memcpy(values[i].data(), &i, sizeof(i));
        inputs.push_back({{values[i].data(), bytes}});
    }
    const auto put = client.BatchPutWithRouting(keys, inputs, peers.dfs,
                                                {{"K1", 0, keys.size()}});
    Check(put.size() == count, "short write result");
    for (auto& item : put) Check(item.has_value(), "batch enqueue");
    const auto end = Await(peers.a->completed);
    Check(end.size() == count && peers.a->ends == 1 && !peers.a->revokes,
          "unexpected contiguous write completion");
    check_ranges(dfe.available());

    std::reverse(keys.begin(), keys.end());
    // Reused positions must not split an otherwise contiguous read.
    const auto until = std::chrono::steady_clock::now() - 60s;
    std::vector<QueryResult> locations;
    std::vector<std::string> out(count, std::string(bytes + 1, '!'));
    std::vector<std::vector<Slice>> buffers;
    for (size_t i = 0; i < count; ++i) {
        const size_t slot = count - i - 1;
        Check(
            end[slot].key == keys[i] &&
                end[slot].dfs_generation == kBucketOne + slot * bytes / kBlock,
            "write results out of order");
        locations.push_back(ReadSlot(dir, kEpoch, 1, slot * bytes, bytes,
                                     until + std::chrono::seconds(i % 2)));
        buffers.push_back({{out[i].data(), bytes}});
    }
    const auto get = client.BatchGet(keys, locations, buffers);
    Check(get.size() == count, "short reverse read result");
    for (size_t i = 0; i < count; ++i) {
        Check(get[i] && out[i].back() == '!' &&
                  out[i].compare(0, bytes, values[count - i - 1]) == 0,
              "wrong reverse scatter or buffer overrun");
    }
    check_ranges(merge_reads);
    std::cout << "Reverse read: " << count << " x " << bytes << " OK\n";
}

void CheckSeparatedRanges(bool merge_reads) {
    // Slots 0,1 and 3,4 are consecutive in A/1. Slot 2 belongs to A/2.
    // Slot 5 is skipped on write and comes from B/1 on read.
    Directory dir(std::string(5 * kBlock, '-') + "f");
    dir.Create(kEpoch, 2, "");
    WritePeers peers;
    peers.a->missing_index = 2;
    peers.a->start_codes.assign(7, ErrorCode::OK);
    peers.a->start_codes[5] = ErrorCode::OBJECT_ALREADY_EXISTS;
    auto fs = std::make_unique<BatchFs>();
    auto* io = fs.get();
    io->fail_middle = true;
    TestClient client(Setup(dir, peers.router, std::move(fs)));
    const auto exists =
        client.BatchIsExist({"a", "missing", "a"}, ReadSourcePolicy::DFS_ONLY);
    Check(exists.size() == 3 && exists[0].value() && !exists[1].value() &&
              exists[2].value() && !io->opens && io->Take().empty(),
          "Exist changed result order or touched a bucket");

    auto check_ranges = [&](bool read, bool merge) {
        const auto ranges = io->Take();
        size_t pos = 0;
        const int first = ranges.at(0).fd;
        for (size_t i = 0; i < 7;) {
            if (i == 5 && !read) {
                ++i;
                continue;
            }
            const auto& range = ranges.at(pos++);
            const size_t span = merge && (i == 0 || i == 3) ? 2 : 1;
            Check(range.offset == i * kBlock && range.bytes == span * kBlock &&
                      (range.fd == first) == (i != 2 && i != 5),
                  "joined a hole, different bucket or different epoch");
            i += span;
        }
        Check(pos == ranges.size(), "range replayed after failure");
    };

    const mi::Keys keys{"a", "b", "c", "d", "e", "skip", "g"};
    char data[] = "abcdefg";
    std::vector<std::vector<Slice>> inputs;
    for (size_t i = 0; i < keys.size(); ++i) inputs.push_back({{data + i, 1}});
    const auto put =
        client.BatchPutWithRouting(keys, inputs, peers.dfs, {{"K1", 0, 7}});
    Check(put.size() == keys.size(), "short mixed write");
    for (auto& item : put) Check(item.has_value(), "mixed write enqueue");
    const auto end = Await(peers.a->completed);
    const auto revoke = Await(peers.a->revoked);
    Check(end.size() == 4 && end[0].key == "a" && end[1].key == "b" &&
              end[2].key == "c" && end[2].dfs_generation == kBucketTwo + 2 &&
              end[3].key == "g" && peers.a->ends == 1,
          "wrong successful V2 actions");
    Check(revoke.size() == 2 && revoke[0].key == "d" && revoke[1].key == "e" &&
              peers.a->revokes == 1,
          "failed write range changed unrelated V2 actions");
    check_ranges(false, ext::DfeProvider::Instance().available());
    std::ifstream file(dir.File(kEpoch));
    for (int i : {2, 3, 4, 5}) {
        Check(file.seekg(i * kBlock).get() == '!', "gap overwritten");
    }

    // Inject locations independently of publication. A missing file before
    // valid requests also tests the mapping from compacted tasks to slots.
    using E = ErrorCode;
    struct Slot {
        const char* key;
        const char* epoch;
        int bucket;
        size_t block;
        E expected;
    };
    const Slot slots[] = {
        {"e", kEpoch, 1, 4, E::FILE_READ_FAIL},
        {"missing", kEpoch, 3, 0, E::FILE_NOT_FOUND},
        {"g", kEpoch, 1, 6, E::OK},
        {"b", kEpoch, 1, 1, E::OK},
        {"f", kOther, 1, 5, E::OK},
        {"d", kEpoch, 1, 3, E::FILE_READ_FAIL},
        {"c", kEpoch, 2, 2, E::OK},
        {"a", kEpoch, 1, 0, E::OK},
    };
    mi::Keys order;
    const auto until = std::chrono::steady_clock::now() + 25s;
    std::vector<QueryResult> locations;
    std::vector<std::string> out(std::size(slots), "??");
    std::vector<std::vector<Slice>> buffers;
    for (size_t i = 0; i < std::size(slots); ++i) {
        const auto& s = slots[i];
        order.emplace_back(s.key);
        locations.push_back(
            ReadSlot(dir, s.epoch, s.bucket, s.block * kBlock, 1, until));
        buffers.push_back({{out[i].data(), 1}});
    }
    const auto read = client.BatchGet(order, locations, buffers);
    Check(read.size() == order.size(), "short mixed read");
    for (size_t i = 0; i < read.size(); ++i) {
        const auto error = slots[i].expected;
        if (error != E::OK) {
            Check(!read[i] && read[i].error() == error && out[i] == "??",
                  "failed read assigned to wrong slot");
        } else {
            Check(read[i] && out[i] == order[i] + "?", "mixed read scatter");
        }
    }
    check_ranges(true, merge_reads);
    auto missing = Await(peers.a->reported);
    Check(missing.reports.size() == 1 && missing.reports[0].bucket_id == 3,
          "failed run reported as a missing bucket");
    std::cout << "Separated ranges and failure isolation OK\n";
}

void CheckVectorLimit() {
    // The padding sink is vector 1025. A following request must still
    // start at the next block and scatter to its own destination.
    Directory dir;
    std::string payload(kMaxVectors, 'x');
    payload.back() = 'y';
    std::fstream file(dir.File(kEpoch), std::ios::in | std::ios::out);
    file << payload;
    file.seekp(kBlock) << 'z';
    Check(file.flush().good(), "seed vector limit test");
    WritePeers peers;
    auto fs = std::make_unique<BatchFs>();
    auto* io = fs.get();
    TestClient client(Setup(dir, peers.router, std::move(fs)));
    std::string out(payload.size() + 1, '?');
    char tail[] = "??";
    std::vector<std::vector<Slice>> buffers{{{tail, 1}}, {}};
    for (size_t i = 0; i < payload.size(); ++i) {
        buffers[1].push_back({out.data() + i, 1});
    }
    const auto until = std::chrono::steady_clock::now() + 25s;
    const auto query = ReadSlot(dir, kEpoch, 1, kBlock, 1, until);
    const auto head = ReadSlot(dir, kEpoch, 1, 0, payload.size(), until);
    const auto get = client.BatchGet({"tail", "head"}, {query, head}, buffers);
    Check(get.size() == 2 && get[0] && get[1] && out == payload + "?" &&
              std::string_view(tail) == "z?",
          "padding or next object corrupted the scatter buffers");
    const auto ranges = io->Take();
    size_t next = 0;
    for (auto& range : ranges) {
        Check(range.offset == next, "wrong offset after vector split");
        next += range.bytes;
    }
    Check(ranges.size() >= 2 && next == 2 * kBlock,
          "incomplete range across vector limit");
    // The same key can have two independent caller buffers.
    char first = '?', second = '?';
    buffers = {{{&first, 1}}, {{&second, 1}}};
    const auto repeated =
        client.BatchGet({"tail", "tail"}, {query, query}, buffers);
    Check(repeated.size() == 2 && repeated[0] && repeated[1] && first == 'z' &&
              second == 'z',
          "duplicate key lost a destination");
}

// A Store batch normally uses one read mode. Exercise the public provider
// contract directly with adjacent ranges sharing an fd but not a mode.
void CheckMixedModes(const ext::DfeProvider& dfe) {
    char bytes[2][kBlock]{};
    mooncake_ext_iovec iov[]{{bytes[0], kBlock}, {bytes[1], kBlock}};
    mooncake_ext_io_request requests[2]{};
    mooncake_ext_io_result results[2]{};
    for (uint32_t i = 0; i < 2; ++i) {
        auto& req = requests[i];
        req.fd = 1;
        req.offset = i * kBlock;
        req.total_size = kBlock;
        req.op = MOONCAKE_EXT_IO_READ;
        req.direct_io = i;
        req.mergeable = 1;
        req.iovecs = &iov[i];
        req.iovec_count = 1;
        req.executor = [](void*, int64_t, mooncake_ext_iovec* vec,
                          uint64_t count, uint64_t offset, uint64_t size,
                          uint32_t, uint32_t direct, uint64_t* done,
                          int32_t*) -> int {
            if (count != 1 || size != kBlock || offset != direct * kBlock) {
                return MOONCAKE_EXT_STATUS_IO_ERROR;
            }
            std::memset(vec->base, 'a' + direct, size);
            *done = size;
            return MOONCAKE_EXT_STATUS_OK;
        };
    }
    Check(dfe.IoBatch(requests, results, 2) &&
              results[0].status == MOONCAKE_EXT_STATUS_OK &&
              results[1].status == MOONCAKE_EXT_STATUS_OK &&
              bytes[0][0] == 'a' && bytes[1][0] == 'b',
          "provider joined buffered and direct reads");
}

void CheckBatchIo() {
    const auto& dfe = ext::DfeProvider::Instance();
    const auto* enabled = std::getenv("MOONCAKE_DFS_BATCH_READ_MERGE_ENABLED");
    const bool merge =
        dfe.available() && enabled && TryParseBool(enabled).value_or(false);
    std::cout << "Batch I/O: dfe=" << dfe.state() << " read_merge=" << merge
              << std::endl;
    CheckContiguousBatch(32, 128 * 1024, merge);
    CheckContiguousBatch(kMaxVectors + 1, kBlock, merge);
    CheckSeparatedRanges(merge);
    CheckVectorLimit();
    if (merge) CheckMixedModes(dfe);
    std::cout << "Batch I/O boundaries OK\n";
}

void CheckStartSkips() {
    WritePeers peers;
    Directory dir;
    auto fs = std::make_unique<TestFs>();
    auto* io = fs.get();
    TestClient client(Setup(dir, peers.router, std::move(fs)));
    using E = ErrorCode;
    char data[] = "abc";
    // Any attempt to copy a skipped slot would fail the whole staging.
    std::vector<std::vector<Slice>> inputs{
        {{data, 1}}, {{nullptr, 1}}, {{nullptr, 1}}, {{data + 2, 1}}};
    const mi::Keys keys{"a", "a", "old", "c"};
    const BatchRouteHints one{{"K1", 0, 4}};
    auto conflict = client.BatchPutWithRouting(keys, inputs, peers.dfs,
                                               {{"K1", 0, 1}, {"K129", 1, 4}});
    for (const auto& item : conflict) {
        Check(!item && item.error() == E::INVALID_PARAMS,
              "inconsistent duplicate route accepted");
    }
    Check(conflict.size() == 4 && !peers.a->starts && !peers.b->starts,
          "inconsistent duplicate reached Start");
    peers.a->start_codes.assign(keys.size(), E::OBJECT_ALREADY_EXISTS);
    peers.a->start_codes[1] = E::REPLICA_IS_NOT_READY;
    auto result = client.BatchPutWithRouting(keys, inputs, peers.dfs, one);
    Check(result.at(0) && !result.at(1) &&
              result[1].error() == E::REPLICA_IS_NOT_READY && result.at(2) &&
              result.at(3) && !client.usage->Snapshot().peak_total_bytes &&
              !io->opens && !peers.a->ends && !peers.a->revokes,
          "all skipped must not stage, write or complete");

    peers.a->start_codes = {E::OK, E::REPLICA_IS_NOT_READY,
                            E::OBJECT_ALREADY_EXISTS, E::OK};
    result = client.BatchPutWithRouting(keys, inputs, peers.dfs, one);
    Check(result.at(0) && !result.at(1) &&
              result[1].error() == E::REPLICA_IS_NOT_READY && result.at(2) &&
              result.at(3),
          "Put lost duplicate status or idempotent success");
    const auto end = Await(peers.a->completed);
    Check(end.size() == 2 && end[0].key == "a" && end[1].key == "c" &&
              end[0].dfs_generation == kBucketOne &&
              end[1].dfs_generation == kBucketOne + 3,
          "only slots 0 and 3 may complete");
    Check(peers.a->starts == 2 && peers.a->ends == 1 && !peers.a->revokes,
          "skip or duplicate triggered an extra RPC");
    std::ifstream file(dir.File(kEpoch));
    Check(file.get() == 'a' && file.seekg(3 * 4096).get() == 'c',
          "wrong source slots staged");
}

void CheckTargetTruncation() {
    WritePeers peers;
    Directory dir;
    TestClient client(Setup(dir, peers.router));
    using E = ErrorCode;
    peers.a->start_codes = {E::OK, E::NO_AVAILABLE_HANDLE,
                            E::NO_AVAILABLE_HANDLE};
    const mi::Keys keys{"a", "fail", "b", "suffix"};
    char data[] = "1234";
    std::vector<std::vector<Slice>> inputs;
    for (size_t i = 0; i < keys.size(); ++i) inputs.push_back({{data + i, 1}});
    const auto result = client.BatchPutWithRouting(
        keys, inputs, peers.dfs, {{"K1", 0, 2}, {"K129", 2, 3}, {"K1", 3, 4}});
    Check(result.at(0) && result.at(2) && !result.at(1) && !result.at(3) &&
              result[1].error() == E::NO_AVAILABLE_HANDLE &&
              result[3].error() == E::NO_AVAILABLE_HANDLE,
          "truncation crossed target boundary");
    const auto left = Await(peers.a->completed);
    const auto right = Await(peers.b->completed);
    Check(left.size() == 1 && left[0].key == "a" && right.size() == 1 &&
              right[0].key == "b" && !peers.a->revokes && !peers.b->revokes &&
              std::ifstream(dir.File(kEpoch)).get() == '1' &&
              std::ifstream(dir.File(kOther)).get() == '3',
          "target prefix or independent owner did not publish");
}

void CheckInterruptedStaging() {
    WritePeers peers;
    Directory dir;
    auto fs = std::make_unique<TestFs>();
    auto* io = fs.get();
    TestClient client(Setup(dir, peers.router, std::move(fs)));
    char data[] = "abc";
    // The failed object already has one copied slice. No prefix may escape.
    std::vector<std::vector<Slice>> inputs{
        {{data, 1}}, {{data + 1, 1}, {nullptr, 1}}, {{data + 2, 1}}};
    const auto result = client.BatchPutWithRouting(
        {"a", "b", "c"}, inputs, peers.dfs,
        {{"K1", 0, 1}, {"K129", 1, 2}, {"K1", 2, 3}});
    Check(result.size() == 3, "missing staging results");
    for (const auto& item : result) {
        Check(!item && item.error() == ErrorCode::TRANSFER_FAIL,
              "partial staging reported success");
    }
    const auto left = Await(peers.a->revoked);
    const auto right = Await(peers.b->revoked);
    Check(left.size() == 2 && left[0].key == "a" && left[1].key == "c" &&
              left[0].dfs_generation == kBucketOne &&
              left[1].dfs_generation == kBucketOne + 1 && right.size() == 1 &&
              right[0].key == "b" && right[0].dfs_generation == kBucketOne &&
              peers.a->revokes == 1 && peers.b->revokes == 1 &&
              !peers.a->ends && !peers.b->ends && !io->opens && !io->writes,
          "interrupted staging must revoke once per owner, without I/O");
    const auto usage = client.usage->Snapshot();
    Check(usage.peak_total_bytes && !usage.total_bytes, "staging leak");
}

void CheckIndependentWriteFailure() {
    constexpr size_t count = 32;
    constexpr size_t bytes = 128 * 1024;
    WritePeers peers;
    Directory dir("xyz", count * bytes);
    // Only the eighth descriptor refers to a missing bucket.
    peers.a->stride = bytes;
    peers.a->missing_index = 7;
    TestClient client(Setup(dir, peers.router));
    std::vector<char> data(count * bytes);
    mi::Keys keys;
    std::vector<std::vector<Slice>> inputs;
    for (size_t i = 0; i < count; ++i) {
        keys.push_back(std::to_string(i));
        auto* start = data.data() + i * bytes;
        std::memset(start, 'A' + i, bytes);
        inputs.push_back({{start, bytes}});
    }
    const auto result = client.BatchPutWithRouting(keys, inputs, peers.dfs,
                                                   {{"K1", 0, keys.size()}});
    Check(result.size() == count, "short B32 result");
    for (const auto& item : result) Check(item.has_value(), "B32 enqueue");
    std::memset(data.data(), 0, data.size());
    const auto end = Await(peers.a->completed);
    const auto revoke = Await(peers.a->revoked);
    Check(peers.a->ends == 1 && peers.a->revokes == 1 && end.size() == 31 &&
              revoke.size() == 1 && revoke.front().key == keys[7] &&
              revoke.front().dfs_generation == kBucketTwo + 7 * (bytes / 4096),
          "B32 must publish 31 and revoke one");
    std::ifstream file(dir.File(kEpoch));
    std::string read(bytes, 0);
    for (size_t i = 0, j = 0; i < count; ++i) {
        if (i == 7) continue;
        Check(end[j].key == keys[i] &&
                  end[j].dfs_generation == kBucketOne + i * (bytes / 4096),
              "B32 completion order");
        file.seekg(i * bytes).read(read.data(), bytes);
        Check(file.good() && read == std::string(bytes, 'A' + i),
              "caller reuse corrupted staged data");
        ++j;
    }
}

class BlockedWriteFs final : public TestFs {
   public:
    std::promise<void> entered, resume;
    bool fail_write = false;

    tl::expected<size_t, ErrorCode> DirectWriteAt(int fd, const iovec* iov,
                                                  int count,
                                                  int64_t offset) override {
        if (attempts.fetch_add(1) == 0) {
            entered.set_value();
            const auto status = resume.get_future().wait_for(8s);
            if (status != std::future_status::ready || fail_write) {
                return tl::unexpected(ErrorCode::FILE_WRITE_FAIL);
            }
        }
        return TestFs::DirectWriteAt(fd, iov, count, offset);
    }
    std::atomic<int> attempts{0};
};

void CheckWriteMetrics(Client& writer, const std::string& outcome) {
    auto* metrics = writer.GetDfsMetricPtr();
    Check(metrics, "missing DFS metrics");
    auto& counts = metrics->moonindex_write_keys;
    // The mock signals RPC receipt before the client records its result.
    const auto until = std::chrono::steady_clock::now() + 2s;
    while (!counts.value({outcome}) &&
           std::chrono::steady_clock::now() < until) {
        std::this_thread::sleep_for(1ms);
    }
    Check(counts.value({"enqueued"}) == 1, "wrong admission count");
    for (auto state : {"published", "revoked", "end_unknown", "revoke_unknown",
                       "end_failed", "revoke_failed"}) {
        Check(counts.value({state}) == (state == outcome),
              "wrong MoonIndex terminal count");
    }
}

void CheckMissingL3(const auto& connect, int port, bool fail_write) {
    Directory dir;
    WritePeers peers;
    Select(peers.router, false);
    auto& server = *peers.a;
    auto fs = std::make_unique<BlockedWriteFs>();
    auto* io = fs.get();
    io->fail_write = fail_write;
    auto writer = connect(port, Setup(dir, peers.router, std::move(fs)));
    Check(writer->SetServiceEndpoint("127.0.0.1:8000") == 0 &&
              writer->SetServiceEndpoint("127.0.0.1:8001") == 0,
          "mixed client retained a Master metrics endpoint");
    constexpr size_t size = 8 << 20;
    writer->SetUnifiedDfsBuffer(ClientBufferAllocator::create(size), size);
    const std::string key = fail_write ? "disk-failed" : "disk-ok";
    char source[] = "abc";
    std::vector<std::vector<Slice>> inputs{{{source, 3}}};
    auto memory = writer->BatchPutWithPolicy({key}, inputs, {}, {}, false);
    Check(!memory.at(0) &&
              memory[0].error() == ErrorCode::NO_AVAILABLE_HANDLE &&
              !server.starts,
          "expected L3 allocation failure without an L4 attempt");

    auto put = std::async(std::launch::async,
                          [&] { return writer->Put(key, inputs[0], {}); });
    Await(io->entered);
    const bool ready = put.wait_for(2s) == std::future_status::ready;
    if (ready) source[0] = '!';
    auto* dfs = writer->GetDfsMetricPtr();
    const bool pending = dfs && !server.ends && !server.revokes &&
                         dfs->moonindex_write_keys.value({"enqueued"}) == 1;
    io->resume.set_value();
    Check(ready && put.get() && pending, "Put waited for background I/O");
    if (fail_write) {
        const auto revoked = Await(server.revoked);
        Check(revoked.size() == 1 && revoked[0].key == key &&
                  revoked[0].dfs_generation == kBucketOne && !server.ends,
              "failed background write was not revoked");
        CheckWriteMetrics(*writer, "revoked");
    } else {
        const auto end = Await(server.completed);
        Check(end.size() == 1 && end[0].key == key && !server.revokes &&
                  end[0].dfs_generation == kBucketOne,
              "accepted L4 write was not published");
        CheckWriteMetrics(*writer, "published");
        server.crc = end[0].object_checksum;
        char out[4]{};
        std::vector<Slice> slices{{out, 3}};
        Check(writer->Get(key, slices) && io->reads == 1 &&
                  std::string_view(out) == "abc",
              "source reuse changed published bytes");
    }
    Check(server.starts == 1 && io->attempts == 1,
          "unexpected retry after L3 failure");
}

void CheckDualFailures(Client& reader, const ReplicateConfig& dual,
                       const auto& connect, const std::vector<int>& ports) {
    enum Fault { WriteFailed, LateWrite, EndTimeout };
    auto run = [&](int port, const std::string& key, Fault fault) {
        Directory dir;
        auto server = std::make_shared<BucketServer>();
        server->drop_end_reply = fault == EndTimeout;
        auto router = std::make_shared<mi::ServerRouter>(
            [server](const mi::Member&) { return server; });
        Select(router, false);
        auto fs = std::make_unique<BlockedWriteFs>();
        auto* io = fs.get();
        io->fail_write = fault == WriteFailed;
        auto dfs = TestOptions();
        if (fault == LateWrite) {
            dfs.dfs_batch_put_timeout_ms = 250;
            dfs.dfs_batch_timeout_fixed_ms = 0;
        } else {
            io->resume.set_value();
        }
        const auto options = Setup(dir, router, std::move(fs));
        auto writer = connect(port, options, dfs);
        constexpr size_t size = 8 << 20;
        writer->SetUnifiedDfsBuffer(ClientBufferAllocator::create(size), size);
        const auto original = "payload-" + key;
        auto value = original;
        std::vector<Slice> slices{{value.data(), value.size()}};
        Check(writer->Put(key, slices, dual).has_value(), "dual Put failed");
        std::fill(value.begin(), value.end(), '!');
        if (fault == LateWrite) {
            Await(io->entered);
            const auto budget = DfsBatchPutTimeoutMs(
                dfs.dfs_batch_put_timeout_ms, original.size(),
                dfs.dfs_batch_timeout_fixed_ms);
            CheckL3(reader, key, original);
            std::this_thread::sleep_for(std::chrono::milliseconds(budget) +
                                        20ms);
            Check(!server->ends && !server->revokes,
                  "completion raced in-flight L4 write");
            io->resume.set_value();
        }
        auto check_action = [&](auto& event) {
            const auto items = Await(event);
            Check(items.size() == 1 && items.front().key == key &&
                      items.front().dfs_generation == kBucketOne,
                  "wrong dual-write completion");
        };
        if (fault == EndTimeout) {
            check_action(server->completed);
            CheckWriteMetrics(*writer, "end_unknown");
        } else {
            check_action(server->revoked);
            CheckWriteMetrics(*writer, "revoked");
        }
        auto* metrics = writer->GetDfsMetricPtr();
        Check(metrics && metrics->moonindex_write_timeouts.value(
                             {"after_dispatch"}) == (fault == LateWrite),
              "DFS write deadline confused with I/O or End error");
        // The channel signals on receipt. Drain the writer before checking
        // whether a lost End reply triggered a retry or a compensating revoke.
        writer.reset();
        Check(server->starts == 1 && server->ends == (fault == EndTimeout) &&
                  server->revokes == (fault != EndTimeout) &&
                  io->attempts == 1 && io->writes == (fault != WriteFailed),
              "unexpected dual-write I/O, retry or completion");
        if (fault != WriteFailed) {
            std::string disk(original.size(), '?');
            std::ifstream file(dir.File(kEpoch));
            file.read(disk.data(), disk.size());
            Check(file.good() && disk == original, "wrong staged L4 bytes");
        }
        CheckL3(reader, key, original);
        std::cout << "dual key=" << key << " end_calls=" << server->ends
                  << " revoke_calls=" << server->revokes << std::endl;
    };
    run(ports[3], "write-failed", WriteFailed);
    run(ports[4], "write-deadline", LateWrite);
    run(ports[5], "end-timeout", EndTimeout);
}

enum class HeldTerminal { End, WriteFailure, StagingFailure, SameBatch };

// K1, K129 and K257 map to A, B and C. Use the same gate to compare
// synchronous custom channels (threads == 0) with background completions.
void CheckTerminalIsolation(HeldTerminal scenario, size_t threads = 0) {
    const bool same = scenario == HeldTerminal::SameBatch;
    const bool failed = scenario == HeldTerminal::WriteFailure;
    const bool unstaged = scenario == HeldTerminal::StagingFailure;
    const bool revoke = failed || unstaged;
    Directory dir;
    dir.Create(kThird, 1, "z");
    std::promise<AsyncBucket::Ack> suspended;
    auto a = std::make_shared<AsyncBucket>();
    auto b = std::make_shared<AsyncBucket>(kOther);
    auto c = threads ? std::make_shared<AsyncBucket>(kThird)
                     : std::make_shared<BucketServer>(kThird);
    WritePeers peers(c, threads ? a : nullptr, threads ? b : nullptr);
    a->hold = [&](auto done) { suspended.set_value(std::move(done)); };
    auto fs = std::make_unique<BlockedWriteFs>();
    auto* io = fs.get();
    io->fail_write = failed;
    io->resume.set_value();  // Only delay the RPC, never the first write.

    std::promise<std::thread::id> entered, second, third;
    std::promise<void> release;
    auto gate = release.get_future();
    std::atomic<bool> timed_out{false};
    peers.a->before_terminal_reply = [&] {
        entered.set_value(std::this_thread::get_id());
        if (!threads) {
            timed_out = gate.wait_for(5s) != std::future_status::ready;
        }
    };
    peers.b->before_terminal_reply = [&] {
        second.set_value(std::this_thread::get_id());
    };
    c->before_terminal_reply = [&] {
        third.set_value(std::this_thread::get_id());
    };
    auto opts = TestOptions();
    opts.dfs_write_threads = threads ? threads : 1;
    TestClient client(Setup(dir, peers.router, std::move(fs)), 8 << 20, opts);
    char data[] = "abc";
    mi::Keys keys{"K1"};
    std::vector<std::vector<Slice>> inputs{{{data, 1}}};
    if (unstaged) inputs[0].push_back({nullptr, 1});
    auto append_healthy = [&] {
        keys.insert(keys.end(), {"K129", "K257"});
        inputs.push_back({{data + 1, 1}});
        inputs.push_back({{data + 2, 1}});
    };
    if (same) append_healthy();
    const auto result = client.BatchPut(keys, inputs, peers.dfs);
    Check(result.size() == keys.size(), "incomplete foreground results");
    for (const auto& item : result) {
        Check(unstaged ? !item && item.error() == ErrorCode::TRANSFER_FAIL
                       : item.has_value(),
              "unexpected foreground result");
    }
    const auto worker = Await(entered);
    Check(peers.a->ends == !revoke && peers.a->revokes == revoke &&
              !client.usage->Snapshot().write_bytes,
          "A did not release staging before the expected terminal RPC");
    if (!same) {
        keys.clear();
        inputs.clear();
        append_healthy();
        const auto queued = client.BatchPut(keys, inputs, peers.dfs);
        Check(queued.size() == 2 && queued[0] && queued[1],
              "B and C were not accepted");
    }
    if (threads) {
        auto ack = Await(suspended);
        Await(second);
        Await(third);
        Check(io->attempts == (unstaged ? 2 : 3) && peers.b->ends && c->ends &&
                  !client.usage->Snapshot().write_bytes,
              "healthy publications waited on the first owner");
        ack(mi::Batch<void>(1));
    } else {
        Check(peers.b->starts == 1 && c->starts == 1 && !peers.b->ends &&
                  !c->ends && io->attempts == (same ? 3 : !unstaged) &&
                  (same || client.usage->Snapshot().write_bytes),
              "sync baseline progressed past the blocked RPC");
        release.set_value();
        Check(Await(second) == worker && Await(third) == worker && !timed_out,
              "expected the same DFS worker to resume after A replied");
    }
    Check(peers.b->ends == 1 && c->ends == 1 && !peers.b->revokes &&
              !c->revokes && !client.usage->Snapshot().write_bytes &&
              std::ifstream(dir.File(kOther)).get() == 'b' &&
              std::ifstream(dir.File(kThird)).get() == 'c',
          "B or C did not write and publish after A replied");
}

enum class SlowAt { BeforeStart, BeforeStaging, BeforeIo };

void CheckEightOutstandingEnds() {
    Directory dir;
    dir.Create(kThird, 1, "z");
    auto a = std::make_shared<AsyncBucket>();
    auto b = std::make_shared<AsyncBucket>(kOther);
    auto c = std::make_shared<AsyncBucket>(kThird);
    WritePeers peers(c, a, b);
    constexpr size_t workers = 8;
    std::vector<std::promise<AsyncBucket::Ack>> replies(workers);
    a->hold = [&](auto done) {
        replies.at(a->ends - 1).set_value(std::move(done));
    };
    auto options = TestOptions();
    options.dfs_write_threads = workers;
    auto opts = Setup(dir, peers.router);
    auto client = std::make_unique<TestClient>(opts, 8 << 20, options);
    std::vector<AsyncBucket::Ack> held;
    char data[] = "abc";
    for (size_t i = 0; i < workers; ++i) {
        a->base_offset = i * a->stride;
        std::vector<std::vector<Slice>> one{{{data, 1}}};
        auto result = client->BatchPutWithRouting(
            {"a-" + std::to_string(i)}, one, peers.dfs, {{"K1", 0, 1}});
        Check(result[0].has_value(), "failed to reserve an independent slot");
        held.push_back(Await(replies[i]));
    }
    std::vector<std::vector<Slice>> both{{{data + 1, 1}}, {{data + 2, 1}}};
    auto result = client->BatchPut({"K129", "K257"}, both, peers.dfs);
    Check(result[0] && result[1] && Await(b->completed)[0].key == "K129" &&
              Await(c->completed)[0].key == "K257" &&
              !client->usage->Snapshot().write_bytes,
          "outstanding End calls exhausted the write pool");
    std::promise<void> closing;
    auto close = std::async(std::launch::async, [&] {
        closing.set_value();
        client.reset();
    });
    Await(closing);
    for (size_t i = workers; --i > 0;) held[i](mi::Batch<void>(1));
    const auto status = close.wait_for(20ms);
    held.front()(mi::Batch<void>(1));
    Check(status == std::future_status::timeout &&
              close.wait_for(5s) == std::future_status::ready &&
              a->ends == workers && !a->revokes,
          "close did not drain exactly the original eight End calls");
    close.get();
}

// Fail A's first End at three controlled points in the next Put. B's
// synchronous reply can hold the sole worker between staging and I/O.
void CheckSlowWriteFilter(SlowAt when, bool checksum = false) {
    Directory dir;
    dir.Create(kThird, 1, "z");
    auto a = std::make_shared<AsyncBucket>();
    auto c = std::make_shared<AsyncBucket>(kThird);
    WritePeers peers(c, a);
    std::promise<AsyncBucket::Ack> suspended;
    a->hold = [&](auto done) {
        if (a->revokes) {
            done(mi::Batch<void>(1));
        } else {
            suspended.set_value(std::move(done));
        }
    };
    auto fs = std::make_unique<BlockedWriteFs>();
    auto* io = fs.get();
    io->resume.set_value();
    auto options = TestOptions();
    options.dfs_write_threads = 1;
    std::promise<void> blocked, release;
    auto gate = release.get_future();
    TestClient client(Setup(dir, peers.router, std::move(fs)), 8 << 20,
                      options);
    char data[] = "abc";
    std::vector<std::vector<Slice>> one{{{data, 1}}};
    Check(client.BatchPut({"K1"}, one, peers.dfs)[0].has_value(),
          "first write was not staged");
    auto finish = Await(suspended);
    auto pause = [&] { finish(tl::unexpected(mi::RpcFailure::Timeout)); };
    const bool queued = when == SlowAt::BeforeIo;
    if (when == SlowAt::BeforeStart) {
        pause();
    } else if (when == SlowAt::BeforeStaging) {
        a->before_start_reply = pause;
    } else {
        peers.b->before_terminal_reply = [&] {
            blocked.set_value();
            gate.wait_for(5s);
        };
        Check(client.BatchPut({"K129"}, one, peers.dfs)[0].has_value(),
              "failed to schedule barrier write");
        Await(blocked);
    }

    std::vector<std::vector<Slice>> both{{{data + 1, 1}}, {{data + 2, 1}}};
    auto put = client.BatchPut({"K1", "K257"}, both, peers.dfs);
    if (queued) {
        pause();
        release.set_value();
    }
    Check(put.size() == 2 && put[1] && put[0].has_value() == queued,
          "wrong per-key admission or retroactive foreground failure");
    if (!queued) {
        Check(put[0].error() == ErrorCode::DFS_SERVICE_UNAVAILABLE,
              "slow destination must fail locally");
    }
    const bool allocated = when != SlowAt::BeforeStart;
    if (allocated) {
        auto undo = Await(a->revoked);
        Check(undo.size() == 1 && undo[0].key == "K1",
              "only the abandoned allocation should be revoked");
    }
    auto published = Await(c->completed);
    Check(published.size() == 1 && published[0].key == "K257" &&
              a->starts == 1 + allocated && a->ends == 1 &&
              a->revokes == allocated && io->attempts == 2 + queued &&
              std::ifstream(dir.File(kEpoch)).get() == 'a' &&
              std::ifstream(dir.File(kThird)).get() == 'c',
          "unexpected I/O, wrong slot or wrong terminal action");
    if (checksum) {
        Check(published[0].object_checksum == Crc32cValue("c", 1),
              "healthy checksum changed after filtering a slow owner");
        auto* metrics = client.GetDfsMetricPtr();
        Check(metrics &&
                  metrics->moonindex_write_keys.value({"skipped_slow"}) == 1,
              "write skipped before I/O counted incorrectly");
    }
    auto rejected = client.BatchPut({"K1"}, one, peers.dfs);
    Check(!rejected[0] && a->starts == 1 + allocated &&
              io->attempts == 2 + queued,
          "a single-target Put bypassed slow owner admission");
}

void CheckPublicationDeadline() {
    WritePeers peers;
    Directory dir;
    auto fs = std::make_unique<BlockedWriteFs>();
    auto* io = fs.get();
    auto options = TestOptions();
    options.dfs_write_threads = 1;
    options.dfs_batch_put_timeout_ms = 250;
    options.dfs_batch_timeout_fixed_ms = 0;
    TestClient client(Setup(dir, peers.router, std::move(fs)), 8 << 20,
                      options);
    char value[] = "new";
    std::vector<std::vector<Slice>> inputs{{{value, 3}}};
    auto put = [&](const char* key, const char* head) {
        auto result = client.BatchPutWithRouting({key}, inputs, peers.dfs,
                                                 {{head, 0, 1}});
        Check(result.at(0).has_value(), "timed batch not enqueued");
    };
    put("slow", "K1");
    Await(io->entered);
    const auto held = client.usage->Snapshot().write_bytes;
    put("queued", "K129");
    value[0] = '!';
    const auto budget =
        DfsBatchPutTimeoutMs(options.dfs_batch_put_timeout_ms, 3,
                             options.dfs_batch_timeout_fixed_ms);
    // Expire both deadlines with the only worker still inside the first I/O.
    std::this_thread::sleep_for(std::chrono::milliseconds(budget) + 20ms);
    const auto retained = client.usage->Snapshot().write_bytes;
    io->resume.set_value();
    Check(held && retained > held, "staging released before I/O returned");
    const auto slow = Await(peers.a->revoked);
    const auto queued = Await(peers.b->revoked);
    Check(slow.at(0).key == "slow" && queued.at(0).key == "queued" &&
              !peers.a->ends && !peers.b->ends && peers.a->revokes == 1 &&
              peers.b->revokes == 1 && !client.usage->Snapshot().total_bytes,
          "timeout changed publication or leaked staging");
    Check(io->attempts == 1 && io->writes == 1 &&
              std::ifstream(dir.File(kEpoch)).get() == 'n' &&
              std::ifstream(dir.File(kOther)).get() == 'x',
          "late success or queue expiry issued the wrong I/O");
}

void StagingFailure() {
    Directory dir;
    auto server = std::make_shared<BucketServer>();
    auto router = std::make_shared<mi::ServerRouter>(
        [server](const mi::Member&) { return server; });
    Select(router, false);
    auto revoke = server->revoked.get_future();
    TestClient writer(Setup(dir, router), 64 * 1024);
    ReplicateConfig config;
    config.replica_num = 0;
    config.dfs_replica_num = 1;
    std::vector<char> data(256 * 1024, 'x');
    std::vector<Slice> input{{data.data(), data.size()}};
    auto result = writer.Put("no-space", input, config);
    Check(!result, "staging should exceed the buffer limit");
    Check(revoke.wait_for(3s) == std::future_status::ready,
          "staging failure must revoke");
    auto items = revoke.get();
    Check(server->ends == 0 && server->revokes == 1 && items.size() == 1 &&
              items.at(0).key == "no-space" &&
              items.at(0).dfs_generation == kBucketOne,
          "staging failure lost the generation or sent twice");
}

void ExpectWriteRevoke(TestClient& client, BucketServer& server) {
    ReplicateConfig config;
    config.replica_num = 0;
    config.dfs_replica_num = 1;
    auto revoked = server.revoked.get_future();
    char data[] = "new";
    std::vector<Slice> input{{data, 3}};
    Check(client.Put("b", input, config).has_value(), "enqueue write");
    Check(revoked.wait_for(3s) == std::future_status::ready, "no revoke");
    const auto items = revoked.get();
    Check(items.size() == 1 && items.front().key == "b" &&
              items.front().dfs_generation == kBucketOne &&
              server.revokes == 1 && !server.ends,
          "failed open must revoke the original allocation once");
}

void CheckUnsupportedDirectWrite() {
    Directory dir;
    auto server = std::make_shared<BucketServer>();
    auto router = std::make_shared<mi::ServerRouter>(
        [server](const mi::Member&) { return server; });
    Select(router, false);
    auto adapter = std::make_unique<TestFs>();
    adapter->reject_direct_write = true;
    auto* io = adapter.get();
    auto writes = std::make_shared<std::atomic<size_t>>(0);
    auto options = Setup(dir, router, std::move(adapter));
    options.moonindex->backend->SetIoObserver(
        [writes](const FsIoObservation& op) {
            if (op.write) ++*writes;
        });
    TestClient client(options);
    ExpectWriteRevoke(client, *server);
    Check(io->opens == 1 && !io->writes && !writes->load(),
          "unsupported direct open fell back to a buffered write");
}

void CheckBucketPaths() {
    Directory dir;
    // A flat file must never satisfy either a read or a write, even
    // when the entire epoch directory has disappeared.
    const auto bucket = dir.File(kEpoch);
    const auto name = std::string("bucket_") + kEpoch + "_000001.data";
    const auto flat = dir.root / name;
    fs::rename(bucket, flat);
    Check(fs::remove(bucket.parent_path()), "remove empty epoch dir");
    auto server = std::make_shared<BucketServer>();
    auto router = std::make_shared<mi::ServerRouter>(
        [server](const mi::Member&) { return server; });
    Select(router, false);
    auto adapter = std::make_unique<TestFs>();
    auto* io = adapter.get();
    TestClient client(Setup(dir, router, std::move(adapter)));
    auto result = client.BatchQuery({"a"}, ReadSourcePolicy::DFS_ONLY);
    Check(result.at(0).has_value(), "query missing epoch");
    char bytes[4]{};
    std::vector<Slice> slices{{bytes, 3}};
    auto read = [&] { return client.Get("a", *result[0], slices); };
    io->deny_epoch_reads = true;
    auto denied = read();
    Check(!denied && denied.error() == ErrorCode::FILE_OPEN_FAIL &&
              io->opens == 1,
          "open failure must reach the caller");
    io->deny_epoch_reads = false;
    auto missing = read();
    Check(!missing && missing.error() == ErrorCode::FILE_NOT_FOUND &&
              io->opens == 2 && !io->reads,
          "missing epoch must not read a flat file");

    ExpectWriteRevoke(client, *server);
    Check(io->opens == 3 && !io->writes, "missing epoch retried or wrote");
    Check(!fs::exists(bucket.parent_path()), "client created epoch dir");
    std::ifstream(flat).read(bytes, 3);
    Check(std::string(bytes) == "!!!", "flat file modified");

    // The creator is draining. Its location still points to its own file.
    dir.Create(kOther, INT32_MAX, "max");
    const auto gen = mi::EncodeDfsGeneration({kCapacity, 4096}, INT32_MAX, 0);
    auto replicas = mi::test::Location(
        kOther, INT32_MAX, 0, 3, ReplicaStatus::COMPLETE, {}, gen.value());
    QueryResult high(std::move(replicas), result[0]->lease_timeout);
    Check(client.Get("last", high, slices) && std::string(bytes) == "max" &&
              server->looked_up == mi::Keys{"a"},
          "maximum bucket id or original epoch lost");

    // A cached bucket cannot bypass the local root identity check.
    const auto reads = io->reads.load();
    std::ofstream(dir.root / kDfsRootIdentityFileName)
        << SerializeDfsRootIdentity("test", generate_uuid());
    auto changed = client.Get("last", high, slices);
    Check(!changed && changed.error() == ErrorCode::DFS_SERVICE_UNAVAILABLE &&
              io->reads == reads,
          "read reached a cached bucket after the root changed");
    const auto opens = io->opens.load();
    std::ofstream(dir.root / kDfsRootIdentityFileName) << dir.identity;
    Check(client.Get("last", high, slices) && io->opens == opens,
          "root mismatch evicted a valid bucket");
}

using mi::test::EnableHostBuffers;

class PausedReadFs : public TestFs {
   public:
    bool missing = false;
    std::atomic<bool> pause{false};
    std::promise<void> blocked, release;

    tl::expected<size_t, ErrorCode> ReadAt(int fd, iovec* iov, int count,
                                           int64_t offset) override {
        auto result = TestFs::ReadAt(fd, iov, count, offset);
        if (pause.exchange(false)) {
            blocked.set_value();
            if (release.get_future().wait_for(5s) !=
                std::future_status::ready) {
                return tl::unexpected(ErrorCode::FILE_READ_FAIL);
            }
        }
        if (missing) return tl::unexpected(ErrorCode::FILE_NOT_FOUND);
        return result;
    }
};

void CheckReadBudget() {
    Directory dir;
    auto server = std::make_shared<BucketServer>();
    auto router = std::make_shared<mi::ServerRouter>(
        [server](const mi::Member&) { return server; });
    Select(router, false);
    {
        auto fs = std::make_unique<PausedReadFs>();
        auto* io = fs.get();
        TestClient client(Setup(dir, router, std::move(fs), false, 1));
        const auto disk = ReadSourcePolicy::DFS_ONLY;
        auto query = client.BatchQuery({"a"}, disk);
        Check(query.at(0).has_value(), "initial lookup");
        io->pause = true;
        auto first = std::async(std::launch::async, [&] {
            char value[3]{};
            std::vector<Slice> slices{{value, 3}};
            return client.Get("a", *query[0], slices);
        });
        Await(io->blocked);

        // Reuse a position after its old TTL, including time queued for
        // the only available DFS slot. Admission must still wait for it.
        server->read_ms = 10;
        auto second = client.BatchQuery({"a"}, disk);
        Check(second.at(0).has_value(), "second lookup");
        const auto& original = *second[0];
        char out[4] = "???";
        std::vector<Slice> slices{{out, 3}};
        const auto reads = io->reads.load();
        auto queued = std::async(std::launch::async, [&] {
            return client.Get("a", original, slices);
        });
        const auto status = queued.wait_for(80ms);
        io->release.set_value();
        Check(first.get().has_value(), "blocking read failed");
        Check(status == std::future_status::timeout && queued.get() &&
                  std::string_view(out) == "!!!" && io->reads == reads + 1,
              "queued read used the old metadata deadline");
        Check(client.Get("a", original, slices) && io->reads == reads + 2,
              "old DFS position could not be reused");
    }
    {
        // With a buffer owner, the original size-scaled DFS timeout still
        // stops waiting. A slow read is not a missing bucket or lease error.
        auto fs = std::make_unique<PausedReadFs>();
        auto* io = fs.get();
        DfsOptions dfs = TestOptions();
        dfs.dfs_batch_timeout_fixed_ms = 0;
        TestClient client(Setup(dir, router, std::move(fs), false, 1, 100),
                          8 << 20, dfs);
        auto query = client.BatchQuery({"a"}, ReadSourcePolicy::DFS_ONLY);
        Check(query.at(0).has_value(), "timed lookup");
        auto bytes = std::make_shared<std::string>(3, '?');
        std::vector<std::shared_ptr<void>> owners{bytes};
        std::vector<std::vector<Slice>> out{{{bytes->data(), 3}}};
        io->pause = true;
        auto read = std::async(std::launch::async, [&] {
            return client.BatchGet({"a"}, {*query[0]}, out, false, &owners);
        });
        Await(io->blocked);
        const auto status = read.wait_for(3s);
        io->release.set_value();
        const auto result = read.get();
        Check(status == std::future_status::ready && !result.at(0) &&
                  result[0].error() == ErrorCode::DFS_BATCH_GET_TIMEOUT &&
                  io->reads == 1,
              "DFS dynamic timeout was lost or replaced by metadata TTL");
        char next[3]{};
        std::vector<Slice> slices{{next, 3}};
        auto latched = client.Get("a", *query[0], slices);
        Check(!latched && latched.error() == ErrorCode::DFS_BATCH_GET_TIMEOUT,
              "DFS timeout must block reads until a successful probe");
        for (size_t i = 0; i < kDfsReadProbeDirectoryNames.size(); ++i) {
            const auto path = dir.root / kDfsReadProbeDirectoryNames[i];
            fs::create_directories(path);
            std::ofstream(path / kDfsReadProbeFileName)
                << BuildDfsReadProbeContents(dir.identity, i);
        }
        Check(client.GetDedicatedDfsBackend()->ProbeRead().has_value(),
              "recover DFS timeout before checking cached FD");
        Check(client.Get("a", *query[0], slices) && io->opens == 1,
              "DFS timeout evicted an existing FD");
    }
    Check(!server->feedback, "successful or timed-out read reported a bucket");
}

class ReadFaultFs final : public TestFs {
   public:
    enum Fault {
        OpenUnsupported,
        BadBuffer,
        Unsupported,
        Short,
        Io,
        DelayedFallback
    };
    explicit ReadFaultFs(Fault fault) : fault(fault) {}
    Fault fault;
    std::atomic<int> direct_reads{0};
    std::atomic<size_t> direct_opens{0};
    std::chrono::steady_clock::time_point deadline;

    tl::expected<int, ErrorCode> OpenFileDirect(
        const std::string& path) override {
        ++direct_opens;
        if (fault == OpenUnsupported) {
            return tl::unexpected(ErrorCode::NOT_SUPPORTED);
        }
        // Exercise direct dispatch independently of host O_DIRECT support.
        return PosixFsAdapter::OpenFileReadOnly(path);
    }

    tl::expected<size_t, ErrorCode> DirectReadAt(int fd, iovec* iov, int count,
                                                 int64_t offset) override {
        ++direct_reads;
        if (offset) return PosixFsAdapter::ReadAt(fd, iov, count, offset);
        switch (fault) {
            case DelayedFallback:
                std::this_thread::sleep_until(deadline);
                [[fallthrough]];
            case BadBuffer:
                return tl::unexpected(ErrorCode::FILE_INVALID_BUFFER);
            case Unsupported:
                return tl::unexpected(ErrorCode::NOT_SUPPORTED);
            case Short:
                // A second read would succeed and hide this short result.
                return size_t{1};
            default:
                return tl::unexpected(ErrorCode::FILE_READ_FAIL);
        }
    }
};

// The CTest environment limits this backend to two reads and one write.
// Fail direct reads at offset zero to exercise the actual buffered fallback.
void CheckFdCaches(bool expand) {
    Directory dir;
    WritePeers peers;
    auto fs = std::make_unique<ReadFaultFs>(ReadFaultFs::BadBuffer);
    auto* io = fs.get();
    auto opts = Setup(dir, peers.router, std::move(fs), true, 8, 0);
    if (expand) {
        // Fit all three read modes/paths and both write paths.
        auto index = std::make_shared<MoonIndexOptions>(*opts.moonindex);
        index->files = mi::BucketFdConfig{3, 2};
        opts.moonindex = std::move(index);
    }
    TestClient client(opts);
    const auto backend = client.GetDedicatedDfsBackend();
    auto slot = [&](const char* epoch, size_t offset) {
        return ReadSlot(dir, epoch, 1, offset, 3, mi::Deadline::max());
    };
    auto write = [&](const char* epoch, bool cold) {
        const auto opens = io->opens.load();
        const auto query = slot(epoch, 0);
        auto d = query.replicas.front().get_dfs_descriptor();
        // BatchWrite consumes the descriptor after PrepareDfsIo: the
        // bucket UUID lives in file_path, without a Store Master epoch.
        d.master_epoch = UUID{};
        char payload[] = "abc";
        auto result = backend->BatchWrite({{"write", d, {{payload, 3}}}});
        Check(result.at(0).has_value(), "write to existing bucket");
        Check(io->opens == opens + cold, "write FD reuse or eviction");
    };
    auto read = [&](const char* epoch, size_t offset, bool direct_open,
                    bool buffered_open) {
        const auto direct = io->direct_opens.load();
        const auto buffered = io->opens.load();
        char bytes[3]{};
        std::vector<Slice> slices{{bytes, 3}};
        auto result = client.Get("read", slot(epoch, offset), slices);
        Check(result && io->direct_opens == direct + direct_open &&
                  io->opens == buffered + buffered_open,
              "read FD reuse or eviction");
        if (!offset) {
            Check(std::string_view(bytes, 3) == "abc", "wrong cached data");
        }
    };

    write(kEpoch, true);
    read(kEpoch, 0, true, true);
    read(kEpoch, 0, false, false);
    // Only the smaller cache evicts A's direct read on opening B.
    read(kOther, kBlock, true, false);
    write(kEpoch, false);
    write(kOther, true);
    read(kOther, kBlock, false, false);
    read(kEpoch, 0, !expand, !expand);

    // Borrowing a different offset hits the same direct FD. Now the
    // buffered FD is the oldest, and only it must reopen on fallback.
    read(kEpoch, kBlock, false, false);
    read(kOther, kBlock, !expand, false);
    client.SetDfsBatchTimeoutFixedMs(123);
    read(kEpoch, 0, false, !expand);
    write(kOther, false);
    write(kEpoch, !expand);
    Check(!peers.a->feedback && !peers.b->feedback && !peers.a->revokes &&
              !peers.b->revokes,
          "capacity eviction sent a report or revoke");
}

void CheckReadFailures() {
    using F = ReadFaultFs;
    using E = ErrorCode;
    Directory dir;
    for (auto fault : {F::OpenUnsupported, F::BadBuffer, F::Unsupported,
                       F::Short, F::Io, F::DelayedFallback}) {
        WritePeers peers;
        {
            auto fs = std::make_unique<F>(fault);
            auto* io = fs.get();
            TestClient client(Setup(dir, peers.router, std::move(fs), true));
            const bool late = fault == F::DelayedFallback;
            io->deadline =
                std::chrono::steady_clock::now() + (late ? 80ms : 5s);
            const auto first = ReadSlot(dir, kEpoch, 1, 0, 3, io->deadline);
            const auto until = late ? io->deadline + 5s : io->deadline;
            const auto second = ReadSlot(dir, kEpoch, 1, 8192, 3, until);
            char a[] = "???", b[] = "???";
            // The first location can age while direct I/O is in progress.
            std::vector<std::vector<Slice>> out{{{b, 3}}, {{a, 3}}};
            const auto result =
                client.BatchGet({"b", "a"}, {second, first}, out);
            Check(result.at(0) && std::string_view(b) == "!!!",
                  "unrelated object lost after direct read error");
            if (fault == F::Short || fault == F::Io) {
                Check(!result[1] && result[1].error() == E::FILE_READ_FAIL &&
                          io->direct_reads == 2 && !io->reads && !io->opens,
                      "unexpected short read retry or buffered fallback");
            } else {
                const bool open = fault == F::OpenUnsupported;
                Check(result.at(1) && std::string_view(a) == "!!!" &&
                          io->opens == 1 && io->reads == (open ? 2 : 1) &&
                          io->direct_reads == (open ? 0 : 2),
                      "direct fallback did not use buffered read only");
            }
            const auto* threads =
                std::getenv("MOONCAKE_DFS_BATCH_READ_THREADS");
            if (late && ext::DfeProvider::Instance().available() && threads &&
                std::string_view(threads) == "1") {
                // The second range still runs after the old metadata
                // deadline, even when both share one DFE worker.
                const int calls = io->direct_reads;
                io->deadline = std::chrono::steady_clock::now() + 100ms;
                const auto x = ReadSlot(dir, kEpoch, 1, 0, 3, io->deadline);
                const auto y = ReadSlot(dir, kEpoch, 1, 8192, 3, io->deadline);
                const auto queued = client.BatchGet({"b", "a"}, {y, x}, out);
                Check(queued.at(0) && queued.at(1) &&
                          io->direct_reads == calls + 2 && io->reads == 2,
                      "metadata age limited queued DFE reads");
            }
        }
        Check(!peers.a->feedback && !peers.b->feedback,
              "read fault reported a missing bucket");
    }
}

class ShortWriteFs final : public TestFs {
   public:
    enum Mode { Aligned, Unaligned, Zero, Unsupported, Late };
    explicit ShortWriteFs(Mode mode) : mode(mode) {}
    Mode mode;
    std::atomic<int> attempts{0}, buffered{0};

    tl::expected<size_t, ErrorCode> WriteAt(int, const iovec*, int,
                                            int64_t) override {
        ++buffered;
        return tl::unexpected(ErrorCode::FILE_WRITE_FAIL);
    }

    tl::expected<size_t, ErrorCode> DirectWriteAt(int fd, const iovec* iov,
                                                  int count,
                                                  int64_t offset) override {
        ++attempts;
        if (offset == 0) {
            if (mode == Zero) return size_t{0};
            if (mode == Unaligned) return size_t{1};
            if (mode == Unsupported) {
                return tl::unexpected(ErrorCode::NOT_SUPPORTED);
            }
            if (mode == Late) std::this_thread::sleep_for(150ms);
            iovec prefix{iov[0].iov_base, kBlock};
            return PosixFsAdapter::WriteAt(fd, &prefix, 1, 0);
        }
        return PosixFsAdapter::WriteAt(fd, iov, count, offset);
    }
};

void CheckWriteProgress() {
    using F = ShortWriteFs;
    for (auto mode :
         {F::Aligned, F::Unaligned, F::Zero, F::Unsupported, F::Late}) {
        WritePeers peers;
        Directory dir;
        auto fs = std::make_unique<F>(mode);
        auto* io = fs.get();
        auto options = TestOptions();
        if (mode == F::Late) {
            options.dfs_batch_put_timeout_ms = 25;
            options.dfs_batch_timeout_fixed_ms = 0;
        }
        TestClient client(Setup(dir, peers.router, std::move(fs)), 8 << 20,
                          options);
        std::string value(kBlock, 'a');
        value.append(kBlock, 'b');
        std::vector<std::vector<Slice>> input{{{value.data(), value.size()}}};
        const BatchRouteHints route{{"K1", 0, 1}};
        const auto result =
            client.BatchPutWithRouting({"a"}, input, peers.dfs, route);
        Check(result.at(0).has_value(), "partial write enqueue failed");
        if (mode == F::Aligned) {
            const auto end = Await(peers.a->completed);
            std::string bytes(value.size(), '?');
            std::ifstream file(dir.File(kEpoch));
            file.read(bytes.data(), bytes.size());
            Check(end.size() == 1 && end[0].key == "a" && bytes == value &&
                      !peers.a->revokes && io->attempts == 2,
                  "aligned write did not resume at the next block");
        } else {
            const auto revoked = Await(peers.a->revoked);
            Check(revoked.size() == 1 && revoked[0].key == "a" &&
                      peers.a->revokes == 1 && !peers.a->ends &&
                      io->attempts == 1,
                  "invalid or expired write progressed or was published");
        }
        Check(!io->buffered, "direct write downgraded to buffered I/O");
    }
}

class RoutedBucket : public BucketServer {
   public:
    explicit RoutedBucket(const char* file) : file(file) {}
    const char* file;
    mi::Keys started;
    mi::Keys checked;
    std::atomic<int> gets{0};
    std::atomic<bool> block_next{false};
    std::promise<void> blocked, release;
    bool stale = false;

    mi::BatchReply<mi::Replicas> BatchPutStart(
        mi::Deadline, const mi::ChannelContext&, const mi::Keys& keys,
        const std::vector<uint64_t>& totals, const ReplicateConfig& config,
        const std::string&) override {
        started = keys;
        Check(keys.size() == 1 && totals == std::vector<uint64_t>{3},
              "unexpected routed put subset");
        Check(config.session_ids && *config.session_ids == keys,
              "per-key metadata lost");
        return mi::Batch<mi::Replicas>{mi::test::Location(
            file, 1, 0, 3, ReplicaStatus::PROCESSING, {}, 1ULL << 32)};
    }

    mi::BatchReply<void> BatchPutEndV2(mi::Deadline, const mi::ChannelContext&,
                                       const std::vector<ObjectMetaV2>& metas,
                                       ReplicaType type, const std::string&,
                                       const UUID& owner) override {
        ++ends;
        Check(type == ReplicaType::DFS && metas.size() == 1 &&
                  owner == mi::StoreEpoch(*mi::ParseServerEpoch(file)) &&
                  metas.front().key == started.front(),
              "wrong completion owner");
        completed.set_value(metas);
        return mi::Batch<void>(metas.size());
    }

    mi::BatchReply<mi::QueryResponse> BatchGetReplicaList(
        mi::Deadline, const mi::ChannelContext&, const mi::Keys& keys,
        const std::string&, ReadSourcePolicy) override {
        ++gets;
        looked_up = keys;
        if (block_next.exchange(false)) {
            blocked.set_value();
            Check(
                release.get_future().wait_for(5s) == std::future_status::ready,
                "blocked refresh timed out");
        }
        mi::Batch<mi::QueryResponse> result;
        for (size_t i = 0; i < keys.size(); ++i) {
            const uint64_t offset = stale ? 4096 : 0;
            auto replica =
                mi::test::Location(file, 1, offset, 3, ReplicaStatus::COMPLETE,
                                   {}, (1ULL << 32) + offset / 4096);
            result.emplace_back(tl::in_place, std::move(replica),
                                read_ms.load(), std::nullopt);
        }
        return result;
    }

    mi::BatchReply<bool> BatchExistKey(mi::Deadline, const mi::ChannelContext&,
                                       const mi::Keys& ids, const std::string&,
                                       ReadSourcePolicy) override {
        checked = ids;
        mi::Batch<bool> result;
        for (const auto& key : ids) {
            result.emplace_back(key != "absent");
        }
        return result;
    }
};

void CheckDelayedLookup() {
    Directory dir;
    auto peer = std::make_shared<RoutedBucket>(kEpoch);
    auto router = std::make_shared<mi::ServerRouter>(
        [peer](const mi::Member&) { return peer; });
    Select(router, false);
    auto fs = std::make_unique<TestFs>();
    auto* io = fs.get();
    TestClient client(Setup(dir, router, std::move(fs)));
    peer->read_ms = 25;
    peer->block_next = true;
    auto lookup = std::async(std::launch::async, [&] {
        return client.BatchQuery({"a"}, ReadSourcePolicy::DFS_ONLY);
    });
    Await(peer->blocked);
    std::this_thread::sleep_for(40ms);
    peer->release.set_value();
    const auto reply = lookup.get();
    Check(reply.at(0) && !reply[0]->IsLeaseExpired(),
          "lookup time limited DFS read");
    char value[3]{};
    std::vector<Slice> slices{{value, 3}};
    const auto read = client.Get("a", *reply[0], slices);
    Check(read && std::string_view(value, 3) == "!!!" && io->reads == 1 &&
              peer->gets == 1 && !peer->feedback,
          "delayed lookup blocked I/O or caused a refresh");
}

void CheckLatePrefetch(RealClient& real, PausedReadFs& io) {
    const mi::Keys one{"K3"};
    const auto disk = ReadSourcePolicy::DFS_ONLY;
    // Both heads select the same physical descriptor. Only the local
    // session revision distinguishes the new owner from the old read.
    auto start = [&](const char* head) {
        auto session = real.batch_get_session_start_with_routing(
            one, disk, {{head, 0, 1}});
        Check(session.codes.at(0) == 0, "prefetch session start");
    };
    start("K1");
    io.pause = true;
    auto blocked = io.blocked.get_future();
    auto prefetch = std::async(std::launch::async, [&] {
        return real.batch_get_session_prefetch(one);
    });
    Check(blocked.wait_for(2s) == std::future_status::ready,
          "prefetch did not reach POSIX read");
    Check(!real.batch_get_session_end(one), "end during prefetch");
    start("K257");
    io.release.set_value();
    auto codes = prefetch.get();
    Check(codes.at(0) == toInt(ErrorCode::INVALID_REPLICA) &&
              real.get_session_prefetch_cache_.empty(),
          "late read populated a replacement session");
    Check(real.batch_get_session_prefetch(one).at(0) == 0 &&
              real.get_session_prefetch_cache_.size() == 1,
          "replacement prefetch did not complete");
    Check(!real.batch_get_session_end(one), "release replacement prefetch");
}

void OpenReadClient(RealClient& real, const ClientOptions& opts,
                    const std::string& offload_path = {}) {
    DfsOptions dfs;
    dfs.local_buffer_size = 8 << 20;
    dfs.unified_buffer_size = 8 << 20;
    dfs.read_chunk_size = dfs.write_chunk_size = 4096;
    auto setup = real.setup_internal(
        "127.0.0.1", "P2PHANDSHAKE", 0, 8 << 20, "tcp", "", "", nullptr, "",
        50052, false, false, offload_path, "default", false,
        DEFAULT_CLIENT_HTTP_PORT, true, false, "", dfs, opts);
    Check(setup && real.client_->IsL4Only(), "read client setup");
}

// Distinct values per slot make a misplaced tail visible even though
// the first and last windows share a single RPC and the same bucket.
class WindowPeer final : public BucketServer {
   public:
    explicit WindowPeer(const char* epoch) : BucketServer(epoch) {}
    bool timeout = false;
    int gets = 0;
    mi::BatchReply<mi::QueryResponse> BatchGetReplicaList(
        mi::Deadline, const mi::ChannelContext&, const mi::Keys& keys,
        const std::string&, ReadSourcePolicy) override {
        ++gets;
        if (timeout) return tl::unexpected(mi::RpcFailure::Timeout);
        mi::Batch<mi::QueryResponse> reply;
        for (const auto& key : keys) {
            const auto slot = std::stoul(key.substr(1)) - 1;
            const bool middle = slot / 128 == 1;
            if (middle != (epoch == kOther)) {
                const auto miss = ErrorCode::OBJECT_NOT_FOUND;
                reply.emplace_back(tl::unexpected(miss));
                continue;
            }
            auto replica = mi::test::Location(
                epoch, 1, slot * kBlock, sizeof(uint32_t),
                ReplicaStatus::COMPLETE, {}, kBucketOne + slot);
            reply.emplace_back(tl::in_place, std::move(replica), 25000,
                               std::nullopt);
        }
        return reply;
    }
};

void CheckWindowReads() {
    EnableHostBuffers();
    constexpr size_t count = 384;
    Directory dir("xyz", count * kBlock);
    auto left = std::make_shared<WindowPeer>(kEpoch);
    auto right = std::make_shared<WindowPeer>(kOther);
    mi::Deadline now{};
    auto router = std::make_shared<mi::ServerRouter>(
        [&](const mi::Member& m) {
            return m.epoch == *mi::ParseServerEpoch(kEpoch) ? left : right;
        },
        [&] { return now; });
    using M = mi::Member;
    const M a{"10.0.0.1:50051", *mi::ParseServerEpoch(kEpoch), M::READY};
    const M b{"10.0.0.2:50051", *mi::ParseServerEpoch(kOther), M::READY};
    router->Update({a, b});

    mi::Keys keys;
    const BatchRouteHints windows{
        {"K1", 0, 128}, {"K129", 128, 256}, {"K257", 256, count}};
    std::vector<uint32_t> bytes(count);
    std::vector<std::vector<void*>> dst;
    std::vector<std::vector<size_t>> sizes(count, {sizeof(uint32_t)});
    {
        const auto mode = std::ios::in | std::ios::out | std::ios::binary;
        std::fstream first(dir.File(kEpoch), mode);
        std::fstream second(dir.File(kOther), mode);
        for (uint32_t i = 0; i < count; ++i) {
            const uint32_t value = i + 1;
            auto& stream = i / 128 == 1 ? second : first;
            stream.seekp(i * kBlock);
            stream.write(reinterpret_cast<const char*>(&value), sizeof(value));
            Check(stream.good(), "write window slot");
            keys.push_back("K" + std::to_string(value));
            dst.push_back({&bytes[i]});
        }
    }

    auto fs = std::make_unique<TestFs>();
    auto* io = fs.get();
    auto opts = Setup(dir, router, std::move(fs));
    auto real = RealClient::create();
    OpenReadClient(*real, opts);
    Check(!real->register_buffer(bytes.data(), count * sizeof(uint32_t)),
          "register window outputs");
    const auto disk = ReadSourcePolicy::DFS_ONLY;
    const mi::Keys sample{"K1", "K129", "K257"};
    const BatchRouteHints heads{{"K1", 0, 1}, {"K129", 1, 2}, {"K257", 2, 3}};
    const std::vector<int> ok(3, 0);
    auto started =
        real->batch_get_session_start_with_routing(sample, disk, heads);
    Check(started.codes == ok, "start window sessions");
    Check(real->batch_get_session_prefetch(sample) == ok,
          "prefetch one item per window");
    right->timeout = true;
    const int timed = toInt(ErrorCode::DFS_NETWORK_TIMEOUT);
    const auto refresh = real->batch_get_session_refresh(sample, disk);
    Check(refresh == std::vector<int>{0, timed, 0} &&
              !real->get_sessions_.count("K129") &&
              !real->get_session_prefetch_cache_.count("K129") &&
              real->get_session_prefetch_cache_.size() == 2,
          "failed refresh retained stale bytes or dropped healthy windows");
    const size_t reads = io->reads;
    auto cached = real->batch_get_into_multi_buffer_ranges(
        {"K1", "K257"}, {dst[0], dst[256]}, {{4}, {4}}, {{0}, {0}});
    Check(cached == std::vector<int>{4, 4} && bytes[0] == 1 &&
              bytes[256] == 257 && io->reads == reads,
          "healthy cached window was reread or misplaced");
    Check(!real->batch_get_session_end(sample), "release window sessions");

    auto read = [&](int middle) {
        std::fill(bytes.begin(), bytes.end(), 0xdeadbeefU);
        auto result = real->batch_get_into_multi_buffers_with_routing(
            keys, dst, sizes, false, windows);
        Check(result.size() == count, "short window result");
        for (size_t i = 0; i < count; ++i) {
            const bool failed = middle < 0 && i / 128 == 1;
            Check(result[i] == (failed ? middle : 4) &&
                      bytes[i] == (failed ? 0xdeadbeefU : i + 1),
                  "wrong window result or destination bytes");
        }
    };
    const int before = right->gets;
    right->timeout = false;
    read(timed);
    Check(right->gets == before, "limited server received a new request");
    now += 1s;
    read(4);
    Check(right->gets == before + 1, "wrong recovery request count");
    right->timeout = true;
    read(timed);
    Check(right->gets == before + 2, "timeout retried");
    router->Update({a});
    read(toInt(ErrorCode::OBJECT_NOT_FOUND));
    Check(right->gets == before + 2, "retired server received a new request");
    Check(!real->unregister_buffer(bytes.data()) && !real->tearDownAll(),
          "window teardown");
}

// A slow verifier must never hold up a read or change its result.
class DelayedVerifier final : public BucketServer {
   public:
    std::promise<void> release;
    mi::BatchReply<mi::Verify> BatchInvalidateDfsBucketsV2(
        mi::Deadline, const mi::ChannelContext& client,
        const mi::Reports& reports, const std::string&,
        const UUID& owner) override {
        ++feedback;
        reported.set_value({client.client_id, owner, reports});
        release.get_future().wait_for(5s);
        return mi::Batch<mi::Verify>{mi::Verify::MARKED_CLEANING,
                                     mi::Verify::ALREADY_CLEANING_OR_DELETED,
                                     mi::Verify::STILL_EXISTS_ON_DFS,
                                     mi::Verify::VERIFY_UNAVAILABLE};
    }
};

void CheckFeedbackWhileWriting() {
    Directory dir;
    auto peer = std::make_shared<AsyncBucket>();
    auto router = std::make_shared<mi::ServerRouter>(
        [peer](const mi::Member&) { return peer; });
    Select(router, false);
    auto opts = TestOptions();
    opts.dfs_write_threads = 1;
    auto client =
        std::make_unique<TestClient>(Setup(dir, router), 8 << 20, opts);
    auto read = [&] {
        std::vector<QueryResult> locations;
        for (int id : {2, 1, 2}) {
            locations.push_back(
                ReadSlot(dir, kEpoch, id, 0, 3, mi::Deadline::max()));
        }
        char data[3][3]{};
        std::vector<std::vector<Slice>> buffers;
        for (auto& bytes : data) buffers.push_back({{bytes, 3}});
        auto result = client->BatchGet({"a", "b", "c"}, locations, buffers);
        Check(result.size() == 3 && !result[0] && result[1] && !result[2] &&
                  result[0].error() == ErrorCode::FILE_NOT_FOUND &&
                  result[2].error() == ErrorCode::FILE_NOT_FOUND &&
                  std::string_view(data[1], 3) == "!!!",
              "pending verification changed the read result");
    };
    read();
    auto report = Await(peer->reported);
    auto reply = Await(peer->verification);
    read();
    Check(peer->feedback == 1 && report.reports.size() == 1 &&
              report.reports[0].bucket_id == 2,
          "feedback should deduplicate without blocking another read");
    char source[] = "xyz";
    std::vector<std::vector<Slice>> input{{{source, 3}}};
    ReplicateConfig dfs;
    dfs.replica_num = 0;
    dfs.dfs_replica_num = 1;
    auto put = client->BatchPut({"put"}, input, dfs);
    Check(put.front() && Await(peer->completed).front().key == "put",
          "pending feedback blocked the only DFS write worker");
    auto close = std::async(std::launch::async, [&] { client.reset(); });
    const auto waiting = close.wait_for(20ms);
    reply(mi::Batch<mi::Verify>{mi::Verify::STILL_EXISTS_ON_DFS});
    Check(waiting == std::future_status::timeout &&
              close.wait_for(3s) == std::future_status::ready,
          "close did not drain pending feedback");
    close.get();
}

void CheckAsyncFeedback() {
    Directory dir;
    auto peer = std::make_shared<DelayedVerifier>();
    auto router = std::make_shared<mi::ServerRouter>(
        [peer](const mi::Member&) { return peer; });
    Select(router, false);
    {
        TestClient client(Setup(dir, router));
        std::vector<QueryResult> locations;
        for (int bucket : {2, 3, 4, 5, 2, 1}) {
            locations.push_back(
                ReadSlot(dir, kEpoch, bucket, 0, 3, mi::Deadline::max()));
        }
        auto read = [&] {
            char data[6][3]{};
            std::vector<std::vector<Slice>> buffers;
            for (auto& bytes : data) buffers.push_back({{bytes, 3}});
            auto result = client.BatchGet({"a", "b", "c", "d", "e", "f"},
                                          locations, buffers);
            for (size_t i = 0; i < 5; ++i) {
                Check(!result.at(i) &&
                          result[i].error() == ErrorCode::FILE_NOT_FOUND,
                      "feedback masked a missing bucket");
            }
            Check(result.at(5) && std::string_view(data[5], 3) == "!!!",
                  "feedback changed a healthy result");
        };
        auto first = std::async(std::launch::async, read);
        auto report = Await(peer->reported);
        auto owner = mi::StoreEpoch(*mi::ParseServerEpoch(kEpoch));
        Check(report.reports.size() == 4 && report.owner == owner,
              "wrong group of missing buckets");
        auto second = std::async(std::launch::async, read);
        const auto one = first.wait_for(1s);
        const auto two = second.wait_for(1s);
        peer->release.set_value();
        first.get();
        second.get();
        Check(one == std::future_status::ready &&
                  two == std::future_status::ready,
              "foreground read waited for feedback");
    }
    Check(peer->feedback == 1, "duplicate feedback work");
}

auto BeginClose(RealClient& real) {
    auto closing =
        std::async(std::launch::async, [&real] { return real.tearDownAll(); });
    const auto limit = std::chrono::steady_clock::now() + 2s;
    while (!real.closed_ && std::chrono::steady_clock::now() < limit) {
        std::this_thread::yield();
    }
    Check(real.closed_, "close did not start");
    return closing;
}

void CheckWriteShutdown() {
    EnableHostBuffers();
    Directory dir;
    WritePeers peers;
    Select(peers.router, false);
    auto& server = *peers.a;
    auto end = server.completed.get_future();
    std::promise<void> entered, resume;
    server.before_start_reply = [&] {
        entered.set_value();
        Await(resume);
    };
    auto fs = std::make_unique<BlockedWriteFs>();
    auto* io = fs.get();
    auto opts = Setup(dir, peers.router, std::move(fs));
    auto real = RealClient::create();
    OpenReadClient(*real, opts);
    auto usage = real->file_storage_->UnifiedBufferUsageTracker();
    const std::string source = "abc";
    auto put = [&] { return real->put("a", source); };
    auto active = std::async(std::launch::async, put);
    Await(entered);
    auto closing = BeginClose(*real);
    const bool waiting = closing.wait_for(20ms) == std::future_status::timeout;
    const auto late = put();
    resume.set_value();
    Check(waiting && late == toInt(ErrorCode::INVALID_PARAMS) &&
              server.starts == 1,
          "close lost an active Put or admitted a late one");
    Await(io->entered);
    const bool accepted = active.wait_for(2s) == std::future_status::ready;
    const bool draining =
        closing.wait_for(20ms) == std::future_status::timeout && usage &&
        usage->Snapshot().write_bytes;
    io->resume.set_value();
    Check(accepted && !active.get() && draining,
          "close did not retain the admitted write");
    Check(closing.wait_for(5s) == std::future_status::ready && !closing.get(),
          "close did not finish after write");
    Check(end.wait_for(0s) == std::future_status::ready &&
              end.get().at(0).key == "a" && server.ends == 1 &&
              !server.revokes && !usage->Snapshot().total_bytes,
          "close returned before publication or leaked staging");
}

// Exercise the real read entry points, not just ServerRouter::Shutdown.
// Keep the backing storage alive to observe any late feedback after close.
void CheckReadShutdown() {
    EnableHostBuffers();
    Directory dir;
    auto peer = std::make_shared<RoutedBucket>(kEpoch);
    auto router = std::make_shared<mi::ServerRouter>(
        [peer](const mi::Member&) { return peer; });
    Select(router, false);
    auto real = RealClient::create();
    const mi::Keys one{"K3"};
    const auto disk = ReadSourcePolicy::DFS_ONLY;
    const auto invalid = toInt(ErrorCode::INVALID_PARAMS);
    enum Mode { Lookup, Single, Batch, Multi, Range, Prefetch, Group, Late };
    for (auto mode :
         {Lookup, Single, Batch, Multi, Range, Prefetch, Group, Late}) {
        auto fs = std::make_unique<PausedReadFs>();
        auto* io = fs.get();
        auto opts = Setup(dir, router, std::move(fs));
        OpenReadClient(*real, opts);
        char out[3]{};
        Check(!real->register_buffer(out, sizeof(out)), "register output");
        if (mode == Range || mode == Prefetch || mode == Group) {
            auto start = real->batch_get_session_start_with_policy(one, disk);
            Check(!start.codes.at(0), "session setup before close");
        }
        peer->block_next = mode == Lookup;
        io->pause = mode != Lookup;
        io->missing = mode == Late;
        auto read = [&]() -> int64_t {
            switch (mode) {
                case Lookup:
                case Single:
                case Late:
                    return real->get_into("K3", out, 3);
                case Batch:
                    return real->batch_get_into(one, {out}, {3}).at(0);
                case Multi:
                    return real
                        ->batch_get_into_multi_buffers_with_routing(
                            one, {{out}}, {{3}}, false, {{"K1", 0, 1}})
                        .at(0);
                case Range:
                    return real
                        ->batch_get_into_multi_buffer_ranges(one, {{out}},
                                                             {{3}}, {{0}})
                        .at(0);
                case Prefetch:
                    return real->batch_get_session_prefetch(one).at(0);
                case Group:
                    return real->batch_get_session_prefetch_batch({one})
                        .at(0)
                        .at(0);
            }
            throw std::logic_error("unexpected read mode");
        };
        auto active = std::async(std::launch::async, read);
        Await(mode == Lookup ? peer->blocked : io->blocked);
        auto closing = BeginClose(*real);
        const int before = peer->gets;
        const auto reads = io->reads.load();
        Check(read() == invalid && peer->gets == before && io->reads == reads,
              "late read entered during shutdown");
        Check(closing.wait_for(20ms) == std::future_status::timeout,
              "closed resources before draining read");
        (mode == Lookup ? peer->release : io->release).set_value();
        const auto result = active.get();
        Check(!closing.get() && !real->tearDownAll(), "repeat close");
        if (mode == Late) {
            const auto missing = toInt(ErrorCode::FILE_NOT_FOUND);
            Check(result == missing && !peer->feedback,
                  "late missing bucket reached the server");
        } else if (mode == Prefetch || mode == Group) {
            Check(!result, "admitted prefetch was cancelled");
        } else {
            Check(result == 3 && std::string_view(out, 3) == "!!!",
                  "admitted read lost its destination");
        }
        Check(real->get_sessions_.empty() &&
                  real->get_session_prefetch_cache_.empty() &&
                  read() == invalid && router->SelectTarget(),
              "close leaked state or stopped shared router");
    }
}

void CheckRoutedSessions() {
    EnableHostBuffers();
    EmbeddedMaster master;
    Check(master.Start(InProcMasterConfigBuilder().build()), "start Master");
    // Both same-numbered files must change for the readback to pass.
    Directory dir("???");
    auto left = std::make_shared<RoutedBucket>(kEpoch);
    auto right = std::make_shared<RoutedBucket>(kOther);
    auto router = std::make_shared<mi::ServerRouter>([&](const mi::Member& m) {
        return m.epoch == *mi::ParseServerEpoch(kEpoch) ? left : right;
    });
    using M = mi::Member;
    const M a{"10.0.0.1:50051", *mi::ParseServerEpoch(kEpoch), M::READY};
    const M b{"10.0.0.2:50051", *mi::ParseServerEpoch(kOther), M::READY};
    router->Update({a, b});

    auto fs = std::make_unique<PausedReadFs>();
    auto* io = fs.get();
    auto opts = Setup(dir, router, std::move(fs));
    // Explicit L3 writes use the transfer engine even on loopback.
    opts.memcpy_enabled = false;
    DfsOptions dfs;
    dfs.local_buffer_size = 1 << 20;
    dfs.unified_buffer_size = 1 << 20;
    dfs.read_chunk_size = dfs.write_chunk_size = 4096;
    auto real = RealClient::create();
    const auto address = master.master_address();
    const auto setup = real->setup_internal(
        "127.0.0.1", "P2PHANDSHAKE", 16 << 20, 1 << 20, "tcp", "", address,
        nullptr, "", 50052, false, false, "", "default", false,
        DEFAULT_CLIENT_HTTP_PORT, true, false, "", dfs, opts);
    Check(setup && !real->client_->IsL4Only(), "routed hybrid setup");
    auto usage = real->file_storage_->UnifiedBufferUsageTracker();
    Check(usage && real->dfs_prefetch_arena_available(), "no routed arena");

    char data[] = "abcxyzmem";
    char output[6]{};
    Check(!real->register_buffer(data, sizeof(data)) &&
              !real->register_buffer(output, sizeof(output)),
          "register test buffers");
    const auto normal = ReadSourcePolicy::DEFAULT;
    const auto disk = ReadSourcePolicy::DFS_ONLY;
    const auto memory = ReadSourcePolicy::MEMORY_ONLY;
    const mi::Keys objects{"K3", "K130"};
    const BatchRouteHints pair{{"K1", 0, 1}, {"K129", 1, 2}};
    const std::vector<int> ok{0, 0};
    ReplicateConfig config;
    config.dfs_replica_num = 1;

    // Reject a malformed dual write before memory or DFS gets an allocation.
    auto bad = real->batch_put_from_multi_buffers_with_routing(
        objects, {{data}, {data + 3}}, {{3}, {3}}, config, {{"K1", 0, 3}});
    Check(bad == std::vector<int>(2, toInt(ErrorCode::INVALID_PARAMS)) &&
              left->started.empty() && right->started.empty(),
          "invalid dual write reached DFS");
    for (const auto& item : real->client_->BatchIsExist(objects, memory)) {
        Check(item && !*item, "invalid dual write reached L3");
    }

    // Only the heads and K6 are in L3. K3 and K130 need different servers.
    const mi::Keys hot{"K1", "K6", "K129"};
    Check(real->batch_put_from_multi_buffers_with_policy_and_routing(
              hot, {{data + 6}, {data + 6}, {data + 6}}, {{3}, {3}, {3}},
              ReplicateConfig{},
              {{"K1", 0, 2}, {"K129", 2, 3}}) == std::vector<int>(3, 0),
          "L3 publication");
    config.replica_num = 0;
    config.session_ids = objects;
    auto done_a = left->completed.get_future();
    auto done_b = right->completed.get_future();
    auto put = real->batch_put_from_multi_buffers_with_policy_and_routing(
        objects, {{data}, {data + 3}}, {{3}, {3}}, config, pair);
    Check(put == ok && done_a.wait_for(5s) == std::future_status::ready &&
              done_b.wait_for(5s) == std::future_status::ready &&
              left->started == mi::Keys{"K3"} &&
              right->started == mi::Keys{"K130"},
          "DFS writes did not reach original owners");

    const mi::Keys all{"K1", "K3", "K6", "K129", "K130"};
    const BatchRouteHints hints{{"K1", 0, 3}, {"K129", 3, 5}};
    auto flags = real->batchIsExistWithRouting(all, {}, hints);
    Check(flags == std::vector<int>(5, 1) && left->checked == mi::Keys{"K3"} &&
              right->checked == mi::Keys{"K130"},
          "L3 existence filtering");
    auto on_memory = real->client_->BatchQueryWithRouting(all, memory, hints);
    Check(on_memory.at(0) && !on_memory.at(1) && on_memory.at(2) &&
              on_memory.at(3) && !on_memory.at(4) && !left->gets &&
              !right->gets,
          "memory-only leaked to L4");
    auto query = real->client_->BatchQueryWithRouting(
        {"K3", "K1", "K130", "K3"}, normal,
        {{"K1", 0, 2}, {"K129", 2, 3}, {"K1", 3, 4}});
    Check(query.size() == 4 && query[0] && query[1] && query[2] && query[3] &&
              query[1]->replicas.front().is_memory_replica() &&
              left->looked_up == mi::Keys{"K3", "K3"} &&
              right->looked_up == mi::Keys{"K130"},
          "duplicate slots or original ordering lost");
    router->Update({});
    auto empty = real->client_->BatchQueryWithRouting(all, normal, hints);
    Check(empty.at(0) && empty.at(2) && empty.at(3) &&
              empty.at(1).error() == ErrorCode::DFS_SERVICE_UNAVAILABLE &&
              empty.at(4).error() == ErrorCode::DFS_SERVICE_UNAVAILABLE,
          "no READY server masked L3 hits");
    router->Update({b, a});

    auto info = real->batch_get_session_start_with_routing(all, normal, hints);
    Check(info.codes == std::vector<int>(5, 0) && !info.all_memory &&
              left->looked_up == mi::Keys{"K3"} &&
              right->looked_up == mi::Keys{"K130"},
          "session start lost filtered heads");
    const mi::Keys reordered{"K130", "missing", "K3", "K6", "K3"};
    const auto invalid = toInt(ErrorCode::INVALID_PARAMS);
    Check(real->batch_get_session_refresh(reordered, disk) ==
                  std::vector<int>{0, invalid, 0, 0, 0} &&
              left->looked_up == mi::Keys{"K3", "K6"} &&
              right->looked_up == mi::Keys{"K130"},
          "refresh lost L3 head, duplicate or missing position");
    auto reads = io->reads.load();
    auto calls = left->gets + right->gets;
    Check(real->batch_get_session_prefetch_batch({{"K130"}, {"K3"}}) ==
                  std::vector<std::vector<int>>{{0}, {0}} &&
              io->reads > reads && left->gets + right->gets == calls,
          "prefetch queried metadata");
    reads = io->reads.load();
    Check(real->batch_get_session_refresh({"K130", "K3"}, disk) == ok,
          "refresh compatible prefetch");
    calls = left->gets + right->gets;
    Check(real->batch_get_into_multi_buffer_ranges(
              objects, {{output}, {output + 3}}, {{3}, {3}}, {{0}, {0}}) ==
                  std::vector<int>{3, 3} &&
              std::string(output, 6) == "abcxyz" && io->reads == reads &&
              left->gets + right->gets == calls,
          "refresh did not reuse the two prefetched buckets");
    right->stale = true;
    Check(real->batch_get_session_refresh({"K130"}, disk) ==
              std::vector<int>{toInt(ErrorCode::INVALID_REPLICA)},
          "changed allocation reused stale bytes");
    Check(real->batch_get_session_end(all) == 0 &&
              usage->Snapshot().total_bytes == 0,
          "prefetch leak");

    // After filtering L3, the gap must stay between two equal heads.
    right->stale = false;
    const mi::Keys mixed{"K1", "K130", "K3", "K6", "K129", "K131"};
    const BatchRouteHints sparse{{"K1", 0, 2}, {"K1", 4, 6}};
    auto gaps =
        real->batch_get_session_start_with_routing(mixed, normal, sparse);
    Check(gaps.codes == std::vector<int>(6, 0) &&
              left->looked_up == mi::Keys{"K130", "K131"} &&
              right->looked_up == mi::Keys{"K3"} &&
              !real->get_sessions_.at("K3").head_key &&
              !real->get_sessions_.at("K6").head_key,
          "gap inherited the previous head after L3 filtering");
    const mi::Keys refresh_keys{"K131", "K3", "K130"};
    Check(real->batch_get_session_refresh(refresh_keys, disk) ==
                  std::vector<int>(3, 0) &&
              left->looked_up == mi::Keys{"K131", "K130"} &&
              right->looked_up == mi::Keys{"K3"},
          "refresh merged equal heads across a gap");
    Check(!real->batch_get_session_end(mixed), "end sparse session");

    // A delayed refresh cannot overwrite the same key's replacement.
    const mi::Keys one{"K3"};
    const BatchRouteHints head{{"K1", 0, 1}};
    Check(real->batch_get_session_start_with_routing(one, disk, head)
                  .codes.front() == 0,
          "race session start");
    left->block_next = true;
    auto waiting = left->blocked.get_future();
    auto refresh = std::async(std::launch::async, [&] {
        return real->batch_get_session_refresh(one, disk);
    });
    Check(waiting.wait_for(2s) == std::future_status::ready,
          "refresh never entered");
    Check(real->batch_get_session_end(one) == 0, "end during refresh");
    Check(
        real->batch_get_session_start_with_routing(one, disk, {{"K257", 0, 1}})
                .codes.front() == 0,
        "replacement session");
    left->release.set_value();
    Check(refresh.get() == std::vector<int>{invalid} &&
              real->get_sessions_.at("K3").head_key &&
              *real->get_sessions_.at("K3").head_key == "K257",
          "old refresh replaced newer session");
    Check(!real->batch_get_session_end(one), "end replacement");
    CheckLatePrefetch(*real, *io);
    left->read_ms = 10;
    reads = io->reads.load();
    auto session =
        real->batch_get_session_start_with_routing(one, disk, {{"K1", 0, 1}});
    Check(session.codes.at(0) == 0, "DFS session");
    std::this_thread::sleep_for(30ms);
    const int lookups = left->gets;
    auto late = real->batch_get_session_prefetch(one);
    Check(late.at(0) == 0 && io->reads > reads && left->gets == lookups &&
              !left->feedback && real->get_session_prefetch_cache_.count("K3"),
          "old metadata blocked prefetch or forced a lookup");
    reads = io->reads.load();
    Check(real->batch_get_session_refresh(one, disk).at(0) == 0,
          "refresh after the legacy TTL");
    std::this_thread::sleep_for(30ms);
    const std::vector<std::vector<void*>> dst{{output}};
    const auto cached =
        real->batch_get_into_multi_buffer_ranges(one, dst, {{3}}, {{0}});
    Check(cached.at(0) == 3 && std::string_view(output, 3) == "abc" &&
              io->reads == reads && left->gets == lookups + 1,
          "cached range read lost after refresh");
    Check(!real->batch_get_session_end(one), "end delayed session");
    left->read_ms = 25000;
    right->stale = false;
    std::memset(output, 0, sizeof(output));
    auto direct = real->batch_get_into_multi_buffers_with_routing(
        objects, {{output}, {output + 3}}, {{3}, {3}}, false, pair);
    Check(
        direct == std::vector<int>{3, 3} && std::string(output, 6) == "abcxyz",
        "direct routed read");
    Check(!real->unregister_buffer(output) && !real->unregister_buffer(data),
          "unregister test buffers");
    Check(!real->tearDownAll(), "routed teardown");
    std::cout << "Routed Store: L3 subset, two DFS owners, duplicate refresh, "
                 "prefetch reuse and retirement passed\n";
}

// A read-only view of the positions from the actual asynchronous End.
class PayloadServer final : public BucketServer {
   public:
    std::unordered_map<std::string, mi::QueryResponse> items;

    mi::BatchReply<mi::QueryResponse> BatchGetReplicaList(
        mi::Deadline, const mi::ChannelContext&, const mi::Keys& keys,
        const std::string&, ReadSourcePolicy) override {
        mi::Batch<mi::QueryResponse> result;
        for (const auto& key : keys) result.emplace_back(items.at(key));
        return result;
    }
};

void CheckRealClientDirectReads() {
    // Let the real POSIX adapter choose aligned vs staged reads even on
    // test filesystems that do not support O_DIRECT.
    struct DirectFs final : TestFs {
        tl::expected<int, ErrorCode> OpenFileDirect(
            const std::string& path) override {
            return OpenFileReadOnly(path);
        }
    };
    EnableHostBuffers();
    Directory dir;
    constexpr size_t bytes = 128 * 1024;
    const mi::Keys keys{"page"};
    auto peer = std::make_shared<PayloadServer>();
    auto loc = mi::test::Location(kEpoch, 1, 0, bytes, ReplicaStatus::COMPLETE,
                                  {}, kBucketOne);
    mi::QueryResponse value{std::move(loc), 25000, std::nullopt};
    peer->items.emplace("page", std::move(value));
    auto router = std::make_shared<mi::ServerRouter>(
        [peer](const mi::Member&) { return peer; });
    Select(router, false);
    std::atomic<int> direct{0}, staged{0};
    auto opts = Setup(dir, router, std::make_unique<DirectFs>(), true);
    auto real = RealClient::create();
    // A regular file is an invalid offload directory. Only the dedicated
    // root and its marker matter for MoonIndex.
    OpenReadClient(*real, opts, dir.File(kEpoch).string());
    opts.moonindex->backend->SetIoObserver([&](const FsIoObservation& op) {
        if (op.path == FsIoPath::kDirect) ++direct;
        if (op.path == FsIoPath::kStaged) ++staged;
    });
    auto pool = real->client_buffer_allocator_;
    Check(reinterpret_cast<uintptr_t>(pool->getBase()) % kBlock == 0,
          "direct read pool base is not aligned");
    // Fragment the pool and use a deliberately unaligned user address.
    auto held = pool->allocate(64);
    Check(held.has_value(), "fragment read pool");
    std::vector<char> data(bytes + 2, '?');
    auto* out = data.data() + 1;
    Check(!real->register_buffer(data.data(), data.size()), "register");
    Check(real->get_into("page", out, bytes) == bytes, "single read");
    Check(real->batch_get_into(keys, {out}, {bytes}).at(0) == bytes,
          "batch read");
    Check(real->batch_get_into_multi_buffers(keys, {{out, out + 1}},
                                             {{1, bytes - 1}}, false)
                  .at(0) == bytes,
          "multi-buffer read");
    auto one = real->get_buffer("page");
    auto batch = real->batch_get_buffer(keys);
    Check(one && one->size() == bytes, "unexpected Get buffer size");
    Check(batch.at(0) && batch[0]->size() == bytes, "bad batch buffer size");
    Check(direct == 5 && !staged, "aligned objects took the bounce path");
    one.reset();
    batch.clear();
    held.reset();

    // The logical object fits, but an extra alignment gap does not.
    // Preserve the staged path instead of failing a previously valid Get.
    std::vector<char> tight(bytes + 1);
    real->client_buffer_allocator_ =
        ClientBufferAllocator::create(tight.data() + 1, bytes);
    std::fill(data.begin(), data.end(), '?');
    Check(real->batch_get_into(keys, {out}, {bytes}).at(0) == bytes &&
              staged == 1,
          "tight read pool lost its staged fallback");
    real->client_buffer_allocator_ = pool;
    Check(data.front() == '?' && data.back() == '?' &&
              std::all_of(out, out + bytes, [](char c) { return c == '!'; }),
          "bad scatter or padding escaped");
    Check(!real->unregister_buffer(data.data()) && !real->tearDownAll(),
          "direct read teardown");
}

class FdFaultFs final : public TestFs {
   public:
    using E = ErrorCode;
    std::atomic<int> direct_opens{0}, closes{0};
    E direct = E::OK, buffered = E::OK, write = E::OK;
    std::atomic<bool> pause_read{false}, pause_write{false};
    std::promise<void> reading, writing, resume;
    std::shared_future<void> gate = resume.get_future();

    tl::expected<int, E> OpenFileDirect(const std::string& path) override {
        ++direct_opens;
        return PosixFsAdapter::OpenFileReadOnly(path);
    }

    tl::expected<void, E> CloseFile(int fd) override {
        auto result = TestFs::CloseFile(fd);
        ++closes;
        return result;
    }

    tl::expected<size_t, E> DirectReadAt(int fd, iovec* iov, int count,
                                         int64_t offset) override {
        if (direct != E::OK) return tl::unexpected(direct);
        return TestFs::ReadAt(fd, iov, count, offset);
    }

    tl::expected<size_t, E> ReadAt(int fd, iovec* iov, int count,
                                   int64_t offset) override {
        if (pause_read.exchange(false)) {
            reading.set_value();
            gate.wait_for(8s);
            return tl::unexpected(E::FILE_NOT_FOUND);
        }
        if (buffered != E::OK) return tl::unexpected(buffered);
        return TestFs::ReadAt(fd, iov, count, offset);
    }

    tl::expected<size_t, E> DirectWriteAt(int fd, const iovec* iov, int count,
                                          int64_t offset) override {
        if (pause_write.exchange(false)) {
            writing.set_value();
            gate.wait_for(8s);
            return tl::unexpected(E::FILE_NOT_FOUND);
        }
        if (write != E::OK) return tl::unexpected(write);
        return TestFs::DirectWriteAt(fd, iov, count, offset);
    }

    void WaitForCloses(int expected) {
        for (int i = 0; i < 400 && closes < expected; ++i) {
            std::this_thread::sleep_for(10ms);
        }
        Check(closes == expected, "wrong idle close count");
    }
};

auto FdSlot(const Directory& dir, const char* epoch = kEpoch,
            size_t offset = 0) {
    auto slot = ReadSlot(dir, epoch, 1, offset, 3, mi::Deadline::max());
    auto d = slot.replicas.front().get_dfs_descriptor();
    d.master_epoch = UUID{};
    return d;
}

void CheckFdIdle(bool with_storage) {
    Directory dir;
    WritePeers peers;
    auto fs = std::make_unique<FdFaultFs>();
    auto* io = fs.get();
    auto opts = Setup(dir, peers.router, std::move(fs), false, 8, 0);
    std::unique_ptr<TestClient> client;
    auto real = RealClient::create();
    if (with_storage) {
        EnableHostBuffers();
        OpenReadClient(*real, opts);
    } else {
        client = std::make_unique<TestClient>(opts);
    }
    const auto backend = opts.moonindex->backend;
    const auto slot = FdSlot(dir);
    auto read = [&] {
        char out[3]{};
        return backend->BatchRead({{"a", slot, {{out, 3}}, {}}}).at(0);
    };
    auto write = [&] {
        char data[] = "new";
        return backend->BatchWrite({{"a", slot, {{data, 3}}}}).at(0);
    };
    const int base = io->closes;
    Check(write() && read(), "warm idle caches");
    io->WaitForCloses(base + 2);
    Check(!peers.a->feedback && !peers.b->feedback && !peers.a->revokes &&
              !peers.b->revokes && !peers.a->starts && !peers.b->starts,
          "idle cleanup issued RPC");
    if (with_storage) {
        Check(!real->tearDownAll(), "detach FileStorage GC");
        // The independently retained backend must resume local scheduling.
        Check(read().has_value(), "read after GC detach");
        io->WaitForCloses(base + 3);
        return;
    }

    // Block the old I/O across a sweep. Another idle bucket closing
    // demonstrates that the sweep ran without any foreground requests.
    io->pause_read = io->pause_write = true;
    auto old_read = std::async(std::launch::async, read);
    auto old_write = std::async(std::launch::async, write);
    Await(io->reading);
    Await(io->writing);
    char out[3]{};
    const auto other = FdSlot(dir, kOther);
    auto probe = backend->BatchRead({{"other", other, {{out, 3}}, {}}});
    Check(probe.at(0).has_value(), "warm other epoch");
    io->WaitForCloses(base + 3);
    const auto before = io->opens.load();
    Check(read() && write() && io->opens == before + 2,
          "sweep failed to retire both borrowed handles");
    io->resume.set_value();
    auto r = old_read.get();
    auto w = old_write.get();
    Check(!r && r.error() == ErrorCode::FILE_NOT_FOUND && !w &&
              w.error() == ErrorCode::FILE_WRITE_FAIL,
          "late file errors not preserved");
    Check(
        io->closes == base + 5 && read() && write() && io->opens == before + 2,
        "late errors evicted replacements or closed twice");
    io->WaitForCloses(base + 7);
}

void CheckFdErrors() {
    using E = ErrorCode;
    Directory dir;
    WritePeers peers;
    Select(peers.router, false);
    auto fs = std::make_unique<FdFaultFs>();
    auto* io = fs.get();
    TestClient client(Setup(dir, peers.router, std::move(fs), true, 8, 0));
    const auto backend = client.GetDedicatedDfsBackend();
    const auto a = FdSlot(dir), b = FdSlot(dir, kOther);
    char out[3]{}, extra[3]{}, data[] = "abc";
    DfsReadRequest read{"a", a, {{out, 3}}, {}};
    DfsReadRequest other{"b", b, {{extra, 3}}, {}};
    DfsReadRequest tail{"tail", FdSlot(dir, kEpoch, kBlock), {{extra, 3}}, {}};
    DfsWriteRequest write{"a", a, {{data, 3}}};
    auto get = [&] { return backend->BatchRead({read}).at(0); };
    auto put = [&] { return backend->BatchWrite({write}).at(0); };
    Check(put() && get() && backend->BatchRead({other}).at(0),
          "warm epoch and mode handles");
    io->direct = E::FILE_INVALID_BUFFER;
    Check(get() && io->opens == 2 && io->direct_opens == 2, "warm fallback");

    // A buffered failure after a direct retry must spare the direct FD.
    io->buffered = E::FILE_NOT_FOUND;
    auto failed = backend->BatchRead({read, tail});
    for (auto& result : failed) {
        Check(!result && result.error() == E::FILE_NOT_FOUND,
              "fallback lost file error");
    }
    io->buffered = E::OK;
    // Both workers can borrow the same FD or the second can arrive
    // after the first invalidates it. The next read must always reopen.
    const auto warm = io->opens.load() + 1;
    Check((warm == 3 || warm == 4) && get() && io->direct_opens == 2 &&
              io->opens == warm,
          "wrong fallback invalidation");

    io->direct = E::FILE_READ_FAIL;
    io->write = E::FILE_WRITE_FAIL;
    Check(!get() && !put(), "generic failure injection");
    io->direct = io->write = E::OK;
    Check(get() && put() && io->direct_opens == 2 && io->opens == warm,
          "generic errors evicted handles");
    io->direct = E::FILE_NOT_FOUND;
    auto missing = backend->BatchRead({read, tail});
    Check(!missing[0] && !missing[1], "missing direct read succeeded");
    io->direct = E::OK;
    Check(backend->BatchRead({other}).at(0) && io->direct_opens == 2,
          "same bucket in another epoch evicted");
    io->direct = E::NOT_SUPPORTED;
    Check(get() && put() && io->direct_opens == 3 && io->opens == warm,
          "direct error evicted buffered or write mode");

    io->write = E::FILE_NOT_FOUND;
    ExpectWriteRevoke(client, *peers.a);
    io->write = E::OK;
    Check(put() && get() && io->opens == warm + 1 && io->direct_opens == 3,
          "write error evicted wrong mode");
    io->direct = E::OK;
    read.range_read = true;
    Check(fs::remove(dir.File(kEpoch)), "unlink range target");
    auto gone = get();
    Check(!gone && gone.error() == E::FILE_NOT_FOUND, "missing range file");
    dir.Create(kEpoch, 1, "new");
    Check(get() && io->direct_opens == 4 && std::string_view(out, 3) == "new",
          "range reused unlinked inode");

    io->direct = E::FILE_NOT_FOUND;
    std::vector<Slice> slices{{out, 3}};
    auto query = ReadSlot(dir, kEpoch, 1, 0, 3, mi::Deadline::max());
    auto result = client.Get("a", query, slices);
    Check(!result && result.error() == E::FILE_NOT_FOUND,
          "read error not propagated");
    auto report = Await(peers.a->reported);
    Check(peers.a->feedback == 1 && !peers.b->feedback &&
              report.owner == mi::StoreEpoch(*mi::ParseServerEpoch(kEpoch)),
          "missing read not reported to original owner");
}

void CheckFdSession() {
    EnableHostBuffers();
    Directory dir;
    dir.Create(kEpoch, 2, "bbb");
    dir.Create(kEpoch, 3, "ccc");
    auto peer = std::make_shared<PayloadServer>();
    const mi::Keys keys{"a", "b", "c"};
    for (size_t i = 0; i < keys.size(); ++i) {
        const int id = static_cast<int>(i + 1);
        auto slot = mi::test::Location(
            kEpoch, id, 0, 3, ReplicaStatus::COMPLETE, {}, id * kBucketOne);
        peer->items.emplace(
            keys[i], mi::QueryResponse{std::move(slot), 25000, std::nullopt});
    }
    auto router = std::make_shared<mi::ServerRouter>(
        [peer](const mi::Member&) { return peer; });
    Select(router, false);
    auto fs = std::make_unique<TestFs>();
    auto* io = fs.get();
    auto real = RealClient::create();
    OpenReadClient(*real, Setup(dir, router, std::move(fs)));
    const auto disk = ReadSourcePolicy::DFS_ONLY;
    char out[3]{};
    Check(!real->register_buffer(out, 3), "register FD cache output");
    auto read = [&](const char* key, bool cold) {
        const auto opens = io->opens.load();
        Check(real->get_into(key, out, 3) == 3 && io->opens == opens + cold,
              "wrong read cache recency");
    };

    auto start = real->batch_get_session_start_with_policy(keys, disk);
    Check(start.codes == std::vector<int>(3, 0) && !io->opens,
          "metadata lookup opened a file");
    Check(!real->batch_get_session_prefetch({"a"}).at(0) && io->opens == 1,
          "prefetch did not cache the read FD");
    read("b", true);
    auto reads = io->reads.load();
    Check(real->batchIsExist({"a"}, ExistOptions{false, disk}).at(0) == 1 &&
              !real->batch_get_session_refresh({"a"}, disk).at(0),
          "exist or refresh");
    auto cached =
        real->batch_get_into_multi_buffer_ranges({"a"}, {{out}}, {{3}}, {{0}});
    Check(cached.at(0) == 3 && std::string_view(out, 3) == "!!!" &&
              io->reads == reads,
          "cached Session read used DFS");
    // Neither metadata nor a memory hit refreshed A. C evicts A.
    read("c", true);
    read("b", false);
    read("a", true);
    // B is now oldest. A real Session prefetch of B makes A oldest.
    reads = io->reads.load();
    auto opens = io->opens.load();
    auto prefetch = real->batch_get_session_prefetch({"b"});
    Check(!prefetch.at(0) && io->reads > reads && io->opens == opens,
          "Session prefetch did not reuse B");
    read("c", true);
    read("b", false);
    Check(!real->batch_get_session_end(keys), "end FD cache sessions");
    Check(!real->unregister_buffer(out) && !real->tearDownAll(),
          "FD cache session teardown");
}

// Read the same objects through the ordinary and Session paths. Put a
// guard on both sides of each destination, including failed objects.
void CheckPayloadReads(RealClient& real, TestFs& io, const mi::Keys& keys,
                       const std::vector<std::string>& values,
                       const std::string& bad = {}) {
    const auto mismatch = toInt(ErrorCode::CHECKSUM_MISMATCH);
    std::vector<int> lengths, status;
    size_t capacity = 0;
    for (size_t i = 0; i < values.size(); ++i) {
        const auto n = values[i].size();
        capacity += n + 2;
        lengths.push_back(keys[i] == bad ? mismatch : static_cast<int>(n));
        status.push_back(keys[i] == bad ? mismatch : 0);
    }
    std::vector<char> bytes(capacity, '?');
    Check(!real.register_buffer(bytes.data(), bytes.size()), "register");
    std::vector<std::vector<void*>> buffers;
    std::vector<std::vector<size_t>> sizes, offsets;
    size_t pos = 0;
    for (const auto& value : values) {
        auto* dst = bytes.data() + pos + 1;
        const auto last = value.size() - 1;
        buffers.push_back({dst, dst + last});
        sizes.push_back({last, 1});
        offsets.push_back({0, last});
        pos += value.size() + 2;
    }
    auto verify = [&] {
        size_t start = 1;
        for (size_t i = 0; i < keys.size(); ++i) {
            const auto* dst = bytes.data() + start;
            const auto n = values[i].size();
            start += n + 2;
            Check(dst[-1] == '?' && dst[n] == '?', "read beyond payload");
            if (keys[i] == bad) {
                Check(
                    std::all_of(dst, dst + n, [](char c) { return c == '?'; }),
                    "corrupt object reached destination");
            } else {
                Check(std::string_view(dst, n) == values[i], "wrong payload");
            }
        }
    };
    const bool tiny = keys.front() == "tiny" && bad.empty();
    if (tiny) {
        const auto before = io.reads.load();
        const auto short_read = real.batch_get_into_multi_buffers(
            {"tiny"}, {{bytes.data() + 1}}, {{2}}, false);
        Check(short_read.at(0) == toInt(ErrorCode::INVALID_PARAMS) &&
                  io.reads == before && bytes[1] == '?',
              "undersized buffer caused a partial read");
        // Extra capacity must not expose the first padding byte.
        sizes.front().back() = 2;
    }
    Check(real.batch_get_into_multi_buffers(keys, buffers, sizes, false) ==
              lengths,
          "ordinary read length or checksum status");
    if (tiny) sizes.front().back() = 1;
    verify();
    std::fill(bytes.begin(), bytes.end(), '?');
    const auto session = real.batch_get_session_start_with_policy(
        keys, ReadSourcePolicy::DFS_ONLY);
    Check(session.codes == std::vector<int>(keys.size(), 0), "session start");
    Check(real.batch_get_session_prefetch(keys) == status,
          "prefetch checksum status");
    const auto reads = io.reads.load();
    if (tiny) {
        auto beyond = real.batch_get_into_multi_buffer_ranges(
            {"tiny"}, {{bytes.data() + 1}}, {{1}}, {{3}});
        Check(beyond.at(0) == toInt(ErrorCode::INVALID_PARAMS) &&
                  io.reads == reads && bytes[1] == '?',
              "session exposed padding through a range");
    }
    mi::Keys valid;
    std::vector<int> expected;
    for (size_t i = 0; i < keys.size(); ++i) {
        const auto& cache = real.get_session_prefetch_cache_;
        if (keys[i] == bad) {
            Check(!cache.count(bad), "corrupt object cached");
            continue;
        }
        Check(cache.at(keys[i]).total_size == values[i].size(),
              "cached padding included in object length");
        const auto slot = valid.size();
        valid.push_back(keys[i]);
        expected.push_back(lengths[i]);
        if (slot != i) {
            buffers[slot] = std::move(buffers[i]);
            sizes[slot] = std::move(sizes[i]);
            offsets[slot] = std::move(offsets[i]);
        }
    }
    buffers.resize(valid.size());
    sizes.resize(valid.size());
    offsets.resize(valid.size());
    Check(real.batch_get_into_multi_buffer_ranges(valid, buffers, sizes,
                                                  offsets) == expected &&
              io.reads == reads,
          "session missed cache or returned padded lengths");
    verify();
    Check(!real.batch_get_session_end(keys) &&
              real.get_session_prefetch_cache_.empty(),
          "session retained a payload");
    Check(!real.unregister_buffer(bytes.data()), "unregister output");
}

void CheckPayloadChecksums(bool enabled) {
    EnableHostBuffers();
    constexpr size_t stride = 128 * 1024;
    Directory dir("xyz", 40 * stride);
    auto server = std::make_shared<PayloadServer>();
    server->missing_index = kCount;
    server->stride = stride;
    auto router = std::make_shared<mi::ServerRouter>(
        [server](const mi::Member&) { return server; });
    Select(router, false);
    auto fs = std::make_unique<TestFs>();
    auto* io = fs.get();
    auto opts = Setup(dir, router, std::move(fs));
    DfsOptions dfs;
    dfs.local_buffer_size = dfs.unified_buffer_size = 32 << 20;
    dfs.read_chunk_size = dfs.write_chunk_size = 1 << 20;
    auto real = RealClient::create();
    const auto setup = real->setup_internal(
        "127.0.0.1", "P2PHANDSHAKE", 0, 32 << 20, "tcp", "", "", nullptr, "",
        50052, false, false, "", "default", false, DEFAULT_CLIENT_HTTP_PORT,
        true, false, "", dfs, opts);
    Check(setup && real->client_->IsL4Only(), "payload client setup");
    mi::Keys keys{"tiny", "page", "tail", "zero", "unchecked"};
    std::vector<std::string> values{"abc", std::string(kBlock, 'p'),
                                    std::string(kBlock + 1, 't'),
                                    "\xab\x9b\xe0\x9b", "plain"};
    Check(Crc32cValue(values[3].data(), values[3].size()) == 0,
          "invalid CRC-32C zero test vector");
    const auto small = keys.size();
    for (int i = 0; i < 32; ++i) {
        keys.push_back("large-" + std::to_string(i));
        values.emplace_back(stride, 'A' + i);
    }
    std::vector<std::vector<Slice>> inputs;
    for (auto& value : values) {
        inputs.push_back(
            {{value.data(), 1}, {value.data() + 1, value.size() - 1}});
    }
    ReplicateConfig dfs_only;
    dfs_only.replica_num = 0;
    dfs_only.dfs_replica_num = 1;
    auto put = enabled ? real->client_->BatchPutWithPolicy(keys, inputs,
                                                           dfs_only, {}, false)
                       : real->client_->BatchPut(keys, inputs, {});
    Check(put.size() == keys.size(), "write result size");
    for (const auto& item : put) Check(item.has_value(), "write enqueue");
    const auto end = Await(server->completed);
    Check(end.size() == keys.size() && !server->revokes, "write outcomes");
    for (size_t i = 0; i < keys.size(); ++i) {
        const auto size = values[i].size();
        const auto crc = Crc32cValue(values[i].data(), size);
        Check(end[i].key == keys[i] &&
                  end[i].dfs_generation == kBucketOne + i * stride / kBlock &&
                  (enabled ? end[i].object_checksum == crc
                           : !end[i].object_checksum),
              "write checksum, position or order");
        auto location = mi::test::Location(kEpoch, 1, i * stride, size,
                                           ReplicaStatus::COMPLETE, {},
                                           end[i].dfs_generation);
        // Model a mixed deployment regardless of the reader's switch.
        std::optional<uint64_t> stored = crc;
        if (keys[i] == "unchecked") stored.reset();
        server->items.emplace(
            keys[i], mi::QueryResponse{std::move(location), 25000, stored});
    }
    mi::Keys large_keys(keys.begin() + small, keys.end());
    std::vector<std::string> large(values.begin() + small, values.end());
    keys.resize(small);
    values.resize(small);
    CheckPayloadReads(*real, *io, large_keys, large);
    CheckPayloadReads(*real, *io, keys, values);
    const auto warm_opens = io->opens.load();

    std::fstream file(dir.File(kEpoch), std::ios::in | std::ios::out);
    auto change = [&](size_t i, size_t offset, char byte) {
        file.seekp(i * stride + offset).put(byte);
        Check(file.flush().good(), "modify test bucket");
    };
    // One damaged object in a contiguous 4 MiB read must not poison
    // the other 31, even if the storage extension merges their I/O.
    large[7].back() ^= 1;
    change(small + 7, stride - 1, large[7].back());
    CheckPayloadReads(*real, *io, large_keys, large,
                      enabled ? large_keys[7] : "");
    for (size_t i : {0, 2, 3}) change(i, values[i].size(), '#');
    CheckPayloadReads(*real, *io, keys, values);
    for (size_t i : {0, 1, 2, 3, 4}) {
        auto& byte = values[i].back();
        byte ^= 1;
        change(i, values[i].size() - 1, byte);
        const auto bad = enabled && keys[i] != "unchecked" ? keys[i] : "";
        CheckPayloadReads(*real, *io, keys, values, bad);
        byte ^= 1;
        change(i, values[i].size() - 1, byte);
    }
    Check(!server->feedback, "checksum failure reported a missing bucket");
    Check(io->opens == warm_opens, "checksum error evicted a bucket FD");
    const auto usage = real->file_storage_->UnifiedBufferUsageTracker();
    Check(usage && !usage->Snapshot().total_bytes, "prefetch buffer leak");
    Check(!real->tearDownAll(), "payload client teardown");
    std::cout << "Payload and prefetch: checksum=" << enabled
              << " boundaries, CRC=0, padding, corruption, B32 OK\n";
}

void CheckL4Health(RealClient& real, const Directory& dir,
                   const std::shared_ptr<mi::ServerRouter>& router) {
    Check(real.health_check() == HC_HEALTHY, "L4 health without Master");
    const auto epoch = *mi::ParseServerEpoch(kEpoch);
    router->Update({{"127.0.0.1:1", epoch, mi::Member::DRAINING}});
    auto offline = real.client_->Query("a");
    Check(real.health_check() != HC_HEALTHY && !offline &&
              offline.error() == ErrorCode::DFS_SERVICE_UNAVAILABLE,
          "draining membership was treated as READY");
    Select(router, false);
    Check(real.health_check() == HC_HEALTHY, "missed READY recovery");
    const auto marker = dir.root / kDfsRootIdentityFileName;
    std::ofstream(marker) << SerializeDfsRootIdentity("bad", generate_uuid());
    Check(real.health_check() != HC_HEALTHY, "changed DFS identity accepted");
    std::ofstream(marker) << dir.identity;
    Check(real.health_check() == HC_HEALTHY, "restored root is unhealthy");
}

void CheckL4Policies(RealClient& real) {
    const mi::Keys keys{"a"};
    auto& client = *real.client_;
    const auto memory = ReadSourcePolicy::MEMORY_ONLY;
    const auto unsupported = [](const auto& reply) {
        return reply.size() == 1 && !reply.front() &&
               reply.front().error() == ErrorCode::NOT_SUPPORTED;
    };
    Check(unsupported(client.BatchQuery(keys, memory)) &&
              unsupported(client.BatchIsExist(keys, memory)) &&
              unsupported(
                  client.BatchIsExistByReplicaType(keys, ReplicaType::MEMORY)),
          "L4-only accepted a memory query");
    auto session = real.batch_get_session_start_with_policy(keys, memory);
    Check(session.codes == std::vector<int>{toInt(ErrorCode::NOT_SUPPORTED)},
          "L4-only accepted a memory session");
    char data[] = "abc";
    std::vector<std::vector<Slice>> inputs{{{data, 3}}};
    ReplicateConfig cfg;
    for (auto n : {0, 1}) {
        cfg.dfs_replica_num = n;
        Check(unsupported(
                  client.BatchPutWithPolicy(keys, inputs, cfg, {}, false)),
              "explicit memory write silently changed tier");
    }
}

void CheckUnifiedBuffer() {
    EnableHostBuffers();
    Directory dir;
    auto server = std::make_shared<BucketServer>();
    auto router = std::make_shared<mi::ServerRouter>(
        [server](const mi::Member&) { return server; });
    auto fs = std::make_unique<TestFs>();
    auto* io = fs.get();
    auto opts = Setup(dir, router, std::move(fs));
    DfsOptions dfs;
    dfs.local_buffer_size = 1 << 20;
    dfs.unified_buffer_size = 1 << 20;
    dfs.read_chunk_size = dfs.write_chunk_size = 4096;
    auto real = RealClient::create();
    auto setup = [&](const std::string& host, const ClientOptions& options) {
        return real->setup_internal(
            host, "P2PHANDSHAKE", 16 << 20, dfs.local_buffer_size, "tcp", "",
            "", nullptr, "", 50052, false, false, "", "default", false,
            DEFAULT_CLIENT_HTTP_PORT, true, false, "", dfs, options);
    };
    // Force a single startup attempt while there are no READY members.
    Check(!setup("127.0.0.1:31001", Setup(dir, router)) &&
              real->health_check() == HC_NOT_INITIALIZED,
          "pure L4 started without READY members");
    Select(router, false);
    Check(setup("127.0.0.1", opts) && real->client_->IsL4Only(),
          "independent L4 setup");
    Check(real->segment_ptrs_.empty() && real->hugepage_segment_ptrs_.empty(),
          "L4-only mounted an L3 segment");
    CheckL4Health(*real, dir, router);
    CheckL4Policies(*real);
    Check(server->starts == 0, "rejected policies allocated DFS space");
    auto info = real->get_dfs_info();
    Check(real->get_dfs_enabled() == 1 && info.enabled &&
              info.root == dir.root.string() && info.fs_adapter == "posix",
          "dedicated backend configuration");
    Check(real->client_->GetDedicatedDfsBackend() == opts.moonindex->backend,
          "dedicated backend replaced");
    auto* dfs_metric = real->client_->GetDfsMetricPtr();
    Check(dfs_metric && dfs_metric->moonindex_read_fds.value() == 0 &&
              dfs_metric->moonindex_write_fds.value() == 0,
          "unopened files counted in cache");
    Check(real->set_service_endpoint("invalid") != 0 &&
              real->set_service_endpoint("127.0.0.1:8000") == 0,
          "L4-only service endpoint compatibility");
    Check(real->dfs_prefetch_arena_available(), "no prefetch arena");
    auto usage = real->file_storage_->UnifiedBufferUsageTracker();
    Check(usage && usage->Snapshot().total_bytes == 0, "arena not empty");
    auto completion = server->completed.get_future();
    const std::string payload = "abc";
    Check(real->put("a", payload) == 0, "default L4 async put");
    Check(completion.wait_for(3s) == std::future_status::ready &&
              completion.get().size() == 1 && io->writes == 1,
          "real completion");
    const auto after_put = usage->Snapshot();
    Check(dfs_metric->moonindex_read_fds.value() == 0 &&
              dfs_metric->moonindex_write_fds.value() == 1,
          "write opened a read cache entry");
    Check(after_put.peak_total_bytes > 0 && !after_put.total_bytes,
          "write did not use and release the unified buffer");
    const std::vector<std::string> keys{"a"};
    const std::vector<int> ok{0};
    auto flags = real->client_->BatchIsExist({"a", "missing"});
    Check(real->isExist("a") == 1 && flags.at(0).value_or(false) &&
              !flags.at(1).value_or(true),
          "default L4 existence check");
    auto session = real->batch_get_session_start_with_sources(keys);
    Check(session.codes == ok && !session.all_memory, "default L4 session");
    Check(real->batch_get_session_refresh(keys) == ok,
          "default L4 session refresh");
    Check(real->batch_get_session_prefetch(keys) == ok, "prefetch");
    const auto cached = usage->Snapshot().prefetch_bytes;
    Check(cached && io->reads == 1, "prefetch did not cache the DFS read");
    char out[3]{};
    Check(real->register_buffer(out, sizeof(out)) == 0, "register output");
    auto read = real->batch_get_into_multi_buffer_ranges(
        keys, {{out}}, {{sizeof(out)}}, {{0}});
    Check(read == std::vector<int>{3} && std::string(out, 3) == payload &&
              io->reads == 1,
          "session did not reuse prefetched bytes");
    Check(real->unregister_buffer(out) == 0, "unregister output");
    Check(real->batch_get_session_end(keys) == 0 &&
              !usage->Snapshot().total_bytes,
          "session leaked prefetched bytes");
    std::cout << "Unified buffer: write peak=" << after_put.peak_total_bytes
              << " cached=" << cached << " reads=" << io->reads
              << " released=" << usage->Snapshot().total_bytes << '\n';
    std::unordered_map<std::string, std::vector<Slice>> buffers;
    buffers["a"] = {{out, sizeof(out)}};
    out[0] = '?';
    Check(real->client_->Get("a", buffers.at("a")) &&
              std::string(out, 3) == payload,
          "default L4 get");
    out[0] = '?';
    Check(real->client_->BatchGet(keys, buffers).at(0) &&
              std::string(out, 3) == payload,
          "default L4 batch get");
    const auto metrics = real->get_client_metrics();
    Check(metrics.has_value(), "no embedded client metrics");
    Check(dfs_metric->moonindex_read_fds.value() == 1 &&
              dfs_metric->moonindex_write_fds.value() == 1,
          "repeated reads must share one handle");
    for (const auto* name : {"mooncake_dfs_read_latency_us_count",
                             "mooncake_dfs_moonindex_read_fd_cache_size",
                             "mooncake_dfs_moonindex_write_fd_cache_size",
                             "mooncake_dfs_write_latency_us_count",
                             "mooncake_dfs_read_batch_size_bytes_count",
                             "mooncake_dfs_write_batch_size_bytes_count",
                             "mooncake_dfs_posix_read_latency_us_count",
                             "mooncake_dfs_posix_write_latency_us_count",
                             "mooncake_dfs_posix_read_size_bytes_count",
                             "mooncake_dfs_posix_write_size_bytes_count",
                             "stage=\"buffer_wait\"", "stage=\"queue\""}) {
        Check(metrics->find(name) != std::string::npos, name);
    }
    Check(dfs_metric->dfs_write_bytes.value() == 3 &&
              dfs_metric->dfs_posix_write_bytes.value(
                  {"buffered", "success"}) == 4096,
          "logical payload and adapter request must stay distinct");
    Check(real->tearDownAll() == 0, "teardown");
    Check(real->health_check() == HC_NOT_INITIALIZED, "health after teardown");
}

}  // namespace

int main(int argc, char** argv) {
    if (argc > 1 && std::string_view(argv[1]) == "idle") {
        CheckFdIdle(false);
        CheckFdIdle(true);
        return 0;
    }
    if (argc > 1 && std::string_view(argv[1]) == "fd_errors") {
        CheckFdErrors();
        return 0;
    }
    if (argc == 3 && std::string_view(argv[1]) == "payload") {
        CheckPayloadChecksums(std::string_view(argv[2]) == "1");
        return 0;
    }
    if (argc > 1 && std::string_view(argv[1]) == "protection") {
        CheckDelayedLookup();
        CheckReadBudget();
        CheckReadFailures();
        CheckWriteProgress();
        std::cout << "Store DFS read timeouts and I/O failures OK\n";
        return 0;
    }
    if (argc > 1 && std::string_view(argv[1]) == "batch") {
        CheckBatchIo();
        CheckRealClientDirectReads();
        return 0;
    }
    if (argc > 1 && std::string_view(argv[1]) == "writes") {
        CheckStartSkips();
        CheckTargetTruncation();
        CheckInterruptedStaging();
        CheckIndependentWriteFailure();
        for (auto scenario :
             {HeldTerminal::End, HeldTerminal::WriteFailure,
              HeldTerminal::StagingFailure, HeldTerminal::SameBatch}) {
            CheckTerminalIsolation(scenario);
            CheckTerminalIsolation(scenario, 1);
            CheckTerminalIsolation(scenario, 8);
        }
        CheckEightOutstandingEnds();
        CheckSlowWriteFilter(SlowAt::BeforeStart);
        CheckSlowWriteFilter(SlowAt::BeforeStaging);
        CheckSlowWriteFilter(SlowAt::BeforeIo);
        CheckPublicationDeadline();
        return 0;
    }
    if (argc > 1 && std::string_view(argv[1]) == "windows") {
        CheckWindowReads();
        return 0;
    }
    if (argc > 1 && std::string_view(argv[1]) == "shutdown") {
        CheckAsyncFeedback();
        CheckFeedbackWhileWriting();
        CheckReadShutdown();
        CheckWriteShutdown();
        return 0;
    }
    if (argc > 1 && std::string_view(argv[1]) == "routed") {
        CheckRoutedSessions();
        return 0;
    }
    if (argc > 1 && std::string_view(argv[1]) == "prefetch") {
        CheckUnifiedBuffer();
        return 0;
    }
    if (argc > 1 && std::string_view(argv[1]) == "fds") {
        CheckFdCaches(false);
        CheckFdCaches(true);
        CheckFdSession();
        return 0;
    }
    if (argc > 1 && std::string_view(argv[1]) == "paths") {
        CheckBucketPaths();
        CheckUnsupportedDirectWrite();
        return 0;
    }
    if (argc > 1 && std::string_view(argv[1]) == "routing") {
        setenv("MC_STORE_CLIENT_METRIC", "1", 1);
        CheckRouting();
        CheckSlowWriteFilter(SlowAt::BeforeIo, true);
        return 0;
    }
    StagingFailure();
    RoundTrip(argc > 1 && std::string_view(argv[1]) == "1");
}
