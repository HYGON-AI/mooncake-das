#include "client_service.h"
#include "common/client_buffer_allocation.h"
#include "common/network.h"
#include "crc32c.h"
#include "dfs_buffer_usage.h"
#include "device/accelerator_registry.h"
#include "embedded_master.h"
#include "file_storage.h"
#include "l4/real_client_read_internal.h"
#include "moonindex/bucket_file.h"
#include "moonindex/client.h"
#include "moonindex/dfs_generation.h"
#include "real_client.h"
#include "test_location.h"
#include "host_buffers.h"
#include "storage/distributed/dfs_root_identity.h"
#include "storage/distributed/dfs_io_timeout.h"
#include "storage/distributed/distributed_storage_backend.h"
#include "storage/distributed/posix_fs_adapter.h"

#include <filesystem>
#include <cstring>
#include <cstdlib>
#include <fstream>
#include <future>
#include <iostream>
#include <stdexcept>
#include <string_view>
#include <thread>
#include <ylt/coro_rpc/coro_rpc_server.hpp>

namespace {
using namespace mooncake;
namespace mi = mooncake::moonindex;
namespace fs = std::filesystem;
using namespace std::chrono_literals;
constexpr char kEpoch[] = "550e8400-e29b-41d4-a716-446655440000";
constexpr char kOther[] = "550e8400-e29b-41d4-a716-446655440001";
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
    std::atomic<int> starts{0};
    struct Report {
        UUID client;
        UUID owner;
        mi::Reports reports;
    };
    std::promise<std::vector<ObjectMetaV2>> completed;
    std::promise<std::vector<RevokeObjectMetaV2>> revoked;
    std::promise<Report> reported;
    std::atomic<int> ends{0}, revokes{0};
    UUID writer_id;
    std::vector<std::string> looked_up;
    std::optional<uint32_t> crc;

    bool Probe() override { return true; }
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
            const auto offset = i * stride;
            const auto gen =
                mi::EncodeDfsGeneration(id.layout, bucket, offset).value();
            result.emplace_back(
                mi::test::Location(epoch, bucket, offset, totals[i],
                                   ReplicaStatus::PROCESSING, {}, gen));
        }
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
            result.emplace_back(tl::in_place, std::move(replicas), 25000, sum);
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
                    std::unique_ptr<TestFs> fs = std::make_unique<TestFs>()) {
    DistributedStorageConfig config;
    config.fsdir = dir.root.string();
    config.fs_adapter_type = "posix";
    config.allocator_type = DfsAllocatorType::BUCKET;
    config.alignment = 4096;
    config.bucket_capacity = dir.capacity;
    config.max_bucket_count = 16;
    config.direct_write_enabled = true;
    config.direct_read_enabled = false;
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
    int calls = 0;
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
        item.aligned_size = 4096;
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
    for (const auto* bad : {"short", "empty", "uuid", "epoch", "range",
                            "overflow", "bucket", "negative", "unaligned"}) {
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
    char data[4]{};
    std::vector<Slice> slices{{data, 3}};
    Check(client.Get("prefix", slices) && fs.reads && fs.opens > opens,
          "positive control did not read");
}

void CheckRouting() {
    Directory dir;
    EmbeddedMaster master;
    Check(master.Start(InProcMasterConfigBuilder().build()), "start Master");
    auto server = std::make_shared<BucketServer>();
    auto router = std::make_shared<mi::ServerRouter>(
        [server](const mi::Member&) { return server; });
    router->Update(
        {{"127.0.0.1:1", *mi::ParseServerEpoch(kEpoch), mi::Member::READY}});

    const auto ports = getFreeTcpPorts(3);
    Check(ports.size() == 3, "client ports");
    auto connect = [&](int port, const ClientOptions& options) {
        auto result = Client::Create(
            "127.0.0.1:" + std::to_string(port), "P2PHANDSHAKE", "tcp",
            std::nullopt, master.master_address(), nullptr, {}, "default",
            nullptr, "", DfsOptions::FromEnvironment(), options);
        Check(result && *result, "create client");
        return *result;
    };
    constexpr size_t size = 16 * 1024 * 1024;
    auto release = [](void* p) { free_memory("tcp", p); };
    std::unique_ptr<void, decltype(release)> segment(
        allocate_buffer_allocator_memory(size, "tcp"), release);
    auto provider = connect(ports[0], {});
    auto client = connect(ports[1], Setup(dir, router));
    Check(segment && provider->MountSegment(segment.get(), size), "mount");
    const auto unsupported = provider->BatchQueryWithRouting(
        {"legacy"}, ReadSourcePolicy::DEFAULT, {{1, "head"}});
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
    auto fallback = client->Query("other");
    Check(fallback && fallback->replicas.front().is_dfs_replica(),
          "single-key DFS query");

    Select(router, false);
    auto completion = server->completed.get_future();
    ReplicateConfig dual;
    dual.dfs_replica_num = 1;
    char data[] = "abc";
    std::vector<Slice> input{{data, 3}};
    Check(client->Put("a", input, dual).has_value(), "dual put");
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
    QueryResult expired(std::vector<Replica::Descriptor>(query[0]->replicas),
                        std::chrono::steady_clock::now(), server->crc);
    results = reader.BatchGet(keys, {expired, *query[1]}, outputs);
    Check(!results[0] &&
              results[0].error() == ErrorCode::BATCH_GET_LEASE_EXPIRED &&
              results[1],
          "expired position does not block a valid read");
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
    QueryResult missing(std::move(descriptors), legacy[0]->lease_timeout);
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

// The same two owners and window heads as the routed Session test.
struct WritePeers {
    std::shared_ptr<BucketServer> a = std::make_shared<BucketServer>();
    std::shared_ptr<BucketServer> b = std::make_shared<BucketServer>(kOther);
    std::shared_ptr<mi::ServerRouter> router;
    ReplicateConfig dfs;

    WritePeers() {
        dfs.replica_num = 0;
        dfs.dfs_replica_num = 1;
        a->missing_index = b->missing_index = kCount;
        const auto first = mi::ParseServerEpoch(kEpoch).value();
        router = std::make_shared<mi::ServerRouter>(
            [first, left = a, right = b](const mi::Member& member) {
                return member.epoch == first ? left : right;
            });
        using M = mi::Member;
        router->Update(
            {M{"10.0.0.1:50051", first, M::READY},
             M{"10.0.0.2:50051", *mi::ParseServerEpoch(kOther), M::READY}});
    }
};

template <typename T>
T Await(std::promise<T>& event) {
    auto ready = event.get_future();
    Check(ready.wait_for(5s) == std::future_status::ready, "no completion");
    return ready.get();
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
    const BatchRouteHints one{{4, "K1"}};
    auto conflict = client.BatchPutWithRouting(keys, inputs, peers.dfs,
                                               {{1, "K1"}, {3, "K129"}});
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
        keys, inputs, peers.dfs, {{2, "K1"}, {1, "K129"}, {1, "K1"}});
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
    const auto result =
        client.BatchPutWithRouting({"a", "b", "c"}, inputs, peers.dfs,
                                   {{1, "K1"}, {1, "K129"}, {1, "K1"}});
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
    const auto result =
        client.BatchPutWithRouting(keys, inputs, peers.dfs, {{count, "K1"}});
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

    tl::expected<size_t, ErrorCode> DirectWriteAt(int fd, const iovec* iov,
                                                  int count,
                                                  int64_t offset) override {
        if (attempts.fetch_add(1) == 0) {
            entered.set_value();
            const auto status = resume.get_future().wait_for(8s);
            if (status != std::future_status::ready) {
                return tl::unexpected(ErrorCode::FILE_WRITE_FAIL);
            }
        }
        return TestFs::DirectWriteAt(fd, iov, count, offset);
    }
    std::atomic<int> attempts{0};
};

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
        auto result =
            client.BatchPutWithRouting({key}, inputs, peers.dfs, {{1, head}});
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
}

using mi::test::EnableHostBuffers;

class PausedReadFs : public TestFs {
   public:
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
        return result;
    }
};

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
            result.emplace_back(tl::in_place, std::move(replica), 25000,
                                std::nullopt);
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

void CheckLatePrefetch(RealClient& real, PausedReadFs& io) {
    const mi::Keys one{"K3"};
    const auto disk = ReadSourcePolicy::DFS_ONLY;
    // Both heads select the same physical descriptor. Only the local
    // session revision distinguishes the new owner from the old read.
    auto start = [&](const char* head) {
        auto session =
            real.batch_get_session_start_with_routing(one, disk, {{1, head}});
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

void CheckRoutedSessions() {
    EnableHostBuffers();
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
    DfsOptions dfs;
    dfs.local_buffer_size = 1 << 20;
    dfs.unified_buffer_size = 1 << 20;
    dfs.read_chunk_size = dfs.write_chunk_size = 4096;
    auto real = RealClient::create();
    Check(real->setup_internal("127.0.0.1", "P2PHANDSHAKE", 16 << 20, 1 << 20,
                               "tcp", "", "", nullptr, "", 50052, false, false,
                               "", "default", false, DEFAULT_CLIENT_HTTP_PORT,
                               true, true, "", dfs, opts)
              .has_value(),
          "routed RealClient setup");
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
    const BatchRouteHints pair{{1, "K1"}, {1, "K129"}};
    const std::vector<int> ok{0, 0};
    ReplicateConfig config;
    config.dfs_replica_num = 1;

    // Reject a malformed dual write before memory or DFS gets an allocation.
    auto bad = real->batch_put_from_multi_buffers_with_routing(
        objects, {{data}, {data + 3}}, {{3}, {3}}, config, {{1, "K1"}});
    Check(bad == std::vector<int>(2, toInt(ErrorCode::INVALID_PARAMS)) &&
              left->started.empty() && right->started.empty(),
          "invalid dual write reached DFS");
    for (const auto& item : real->client_->BatchIsExist(objects, memory)) {
        Check(item && !*item, "invalid dual write reached L3");
    }

    // Only the heads and K6 are in L3. K3 and K130 need different servers.
    const mi::Keys hot{"K1", "K6", "K129"};
    Check(real->batch_put_from_multi_buffers_with_routing(
              hot, {{data + 6}, {data + 6}, {data + 6}}, {{3}, {3}, {3}},
              ReplicateConfig{},
              {{2, "K1"}, {1, "K129"}}) == std::vector<int>(3, 0),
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
    const BatchRouteHints hints{{3, "K1"}, {2, "K129"}};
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
        {{2, "K1"}, {1, "K129"}, {1, "K1"}});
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

    // A delayed refresh cannot overwrite the same key's replacement.
    const mi::Keys one{"K3"};
    const BatchRouteHints head{{1, "K1"}};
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
    Check(real->batch_get_session_start_with_routing(one, disk, {{1, "K257"}})
                  .codes.front() == 0,
          "replacement session");
    left->release.set_value();
    Check(refresh.get() == std::vector<int>{invalid} &&
              real->get_sessions_.at("K3").head_key &&
              *real->get_sessions_.at("K3").head_key == "K257",
          "old refresh replaced newer session");
    Check(!real->batch_get_session_end(one), "end replacement");
    CheckLatePrefetch(*real, *io);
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

void CheckUnifiedBuffer() {
    EnableHostBuffers();
    Directory dir;
    auto server = std::make_shared<BucketServer>();
    auto router = std::make_shared<mi::ServerRouter>(
        [server](const mi::Member&) { return server; });
    Select(router, false);
    auto fs = std::make_unique<TestFs>();
    auto* io = fs.get();
    auto opts = Setup(dir, router, std::move(fs));
    DfsOptions dfs;
    dfs.local_buffer_size = 1 << 20;
    dfs.unified_buffer_size = 1 << 20;
    dfs.read_chunk_size = dfs.write_chunk_size = 4096;
    auto real = RealClient::create();
    auto setup = real->setup_internal(
        "127.0.0.1", "P2PHANDSHAKE", 0, 1 << 20, "tcp", "", "", nullptr, "",
        50052, false, false, "", "default", false, DEFAULT_CLIENT_HTTP_PORT,
        true, true, "", dfs, opts);
    Check(setup.has_value(), "RealClient setup");
    auto info = real->get_dfs_info();
    Check(real->get_dfs_enabled() == 1 && info.enabled &&
              info.root == dir.root.string() && info.fs_adapter == "posix",
          "dedicated backend configuration");
    Check(real->client_->GetDedicatedDfsBackend() == opts.moonindex->backend,
          "dedicated backend replaced");
    Check(real->dfs_prefetch_arena_available(), "no prefetch arena");
    auto usage = real->file_storage_->UnifiedBufferUsageTracker();
    Check(usage && usage->Snapshot().total_bytes == 0, "arena not empty");
    auto completion = server->completed.get_future();
    ReplicateConfig config;
    config.replica_num = 0;
    config.dfs_replica_num = 1;
    const std::string payload = "abc";
    Check(real->put("a", payload, config) == 0, "real async put");
    Check(completion.wait_for(3s) == std::future_status::ready &&
              completion.get().size() == 1 && io->writes == 1,
          "real completion");
    const auto after_put = usage->Snapshot();
    Check(after_put.peak_total_bytes > 0 && !after_put.total_bytes,
          "write did not use and release the unified buffer");
    const std::vector<std::string> keys{"a"};
    const std::vector<int> ok{0};
    auto session = real->batch_get_session_start_with_policy(
        keys, ReadSourcePolicy::DFS_ONLY);
    Check(session.codes == ok, "session start");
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
    Check(real->tearDownAll() == 0, "teardown");
}

}  // namespace

int main(int argc, char** argv) {
    if (argc > 1 && std::string_view(argv[1]) == "writes") {
        CheckStartSkips();
        CheckTargetTruncation();
        CheckInterruptedStaging();
        CheckIndependentWriteFailure();
        CheckPublicationDeadline();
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
    if (argc > 1 && std::string_view(argv[1]) == "paths") {
        CheckBucketPaths();
        CheckUnsupportedDirectWrite();
        return 0;
    }
    if (argc > 1 && std::string_view(argv[1]) == "routing") {
        CheckRouting();
        return 0;
    }
    StagingFailure();
    RoundTrip(argc > 1 && std::string_view(argv[1]) == "1");
}
