#include "client_service.h"
#include "common/client_buffer_allocation.h"
#include "common/network.h"
#include "crc32c.h"
#include "embedded_master.h"
#include "l4/real_client_read_internal.h"
#include "moonindex/client.h"
#include "test_location.h"
#include "storage/distributed/distributed_storage_backend.h"
#include "storage/distributed/posix_fs_adapter.h"

#include <filesystem>
#include <fstream>
#include <future>
#include <iostream>
#include <stdexcept>
#include <string_view>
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
    explicit TestClient(const ClientOptions& options, size_t size = 8 << 20)
        : Client("127.0.0.1:31001", "P2PHANDSHAKE", "tcp", {}, "default",
                 TestOptions(), options) {
        SetUnifiedDfsBuffer(ClientBufferAllocator::create(size), size);
    }
};

// Test files can be on a filesystem without direct I/O. Keep the actual
// positional writes, zero padding, and independent reader file descriptors.
class TestFs : public PosixFsAdapter {
   public:
    std::atomic<size_t> opens{0}, reads{0}, writes{0};

    tl::expected<int, ErrorCode> OpenFileReadOnly(
        const std::string& path) override {
        ++opens;
        return PosixFsAdapter::OpenFileReadOnly(path);
    }
    tl::expected<int, ErrorCode> OpenFileDirectReadWriteExisting(
        const std::string& path) override {
        ++opens;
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
        mi::Deadline, const UUID& id, const mi::Keys& keys,
        const std::vector<uint64_t>& totals, const ReplicateConfig&,
        const std::string&) override {
        writer_id = id;
        mi::Batch<mi::Replicas> result;
        for (size_t i = 0; i < keys.size(); ++i) {
            result.emplace_back(mi::test::Location(
                kEpoch, i == 1 ? 2 : 1, i * 4096ULL, totals[i],
                ReplicaStatus::PROCESSING, {}, 101 + i));
        }
        return result;
    }
    mi::BatchReply<void> BatchPutEndV2(mi::Deadline, const UUID& client,
                                       const std::vector<ObjectMetaV2>& metas,
                                       ReplicaType type,
                                       const std::string& tenant,
                                       const UUID& owner) override {
        ++ends;
        Check(owner == mi::StoreEpoch(*mi::ParseServerEpoch(kEpoch)) &&
                  type == ReplicaType::DFS && tenant == "default" &&
                  client == writer_id,
              "end identity");
        completed.set_value(metas);
        return mi::Batch<void>(metas.size());
    }
    mi::BatchReply<void> BatchPutRevokeV2(
        mi::Deadline, const UUID& client,
        const std::vector<RevokeObjectMetaV2>& metas, ReplicaType type,
        const std::string& tenant, const UUID& owner) override {
        ++revokes;
        Check(owner == mi::StoreEpoch(*mi::ParseServerEpoch(kEpoch)) &&
                  type == ReplicaType::DFS && tenant == "default" &&
                  client == writer_id,
              "revoke identity");
        revoked.set_value(metas);
        return mi::Batch<void>(metas.size());
    }
    mi::BatchReply<mi::QueryResponse> BatchGetReplicaList(
        mi::Deadline, const mi::Keys& keys, const std::string&,
        ReadSourcePolicy) override {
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
    mi::BatchReply<bool> BatchExistKey(mi::Deadline, const mi::Keys& keys,
                                       const std::string&,
                                       ReadSourcePolicy) override {
        mi::Batch<bool> result;
        for (const auto& key : keys) result.emplace_back(key == "a");
        return result;
    }
    mi::BatchReply<mi::Verify> BatchInvalidateDfsBucketsV2(
        mi::Deadline, const UUID& client, const mi::Reports& reports,
        const std::string&, const UUID& epoch) override {
        reported.set_value({client, epoch, reports});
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
    Directory() {
        Check(fs::create_directory(root), "create root");
        std::ofstream(root / kDfsRootIdentityFileName) << "test";
        std::ofstream(File(kEpoch)) << std::string(kCapacity, '!');
        std::ofstream(File(kOther)) << "xyz" << std::string(4093, '\0');
    }
    fs::path File(const std::string& epoch) const {
        return root / ("bucket_" + epoch + "_000001.data");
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
    config.bucket_capacity = kCapacity;
    config.max_bucket_count = 16;
    config.direct_write_enabled = true;
    config.direct_read_enabled = false;
    auto storage = std::make_shared<DistributedStorageBackend>(
        FileStorageConfig{}, config, std::move(fs), "test");
    Check(storage->Init().has_value(), "storage init");
    ClientOptions options;
    options.moonindex = std::make_shared<MoonIndexOptions>(
        MoonIndexOptions{router, storage, kCapacity, 4096, 500});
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
    using Wire = mi::MoonIndexRpcService;
    std::atomic<int> starts{0}, queries{0};
    coro_rpc::coro_rpc_server server{2, 0, "127.0.0.1"};

    static mi::Replicas Location(const std::string& key, ReplicaStatus state) {
        if (key == "empty") return {};
        auto r = mi::test::Location(kEpoch, 1, 0, 3, state);
        auto& desc = r.front().get_dfs_descriptor();
        if (key == "uuid") desc.file_path = "invalid";
        if (key == "epoch") desc.master_epoch = UUID{};
        if (key == "range") desc.offset = kCapacity;
        if (key == "overflow") desc.offset = UINT64_MAX - 4095;
        if (key == "generation") desc.allocation_generation = 0;
        return r;
    }

    mi::Batch<mi::Replicas> Start(const UUID&, const mi::Keys& keys,
                                  const std::vector<uint64_t>&,
                                  const ReplicateConfig&, const std::string&) {
        ++starts;
        mi::Batch<mi::Replicas> result;
        for (const auto& key : keys) {
            if (key != "short") {
                result.emplace_back(Location(key, ReplicaStatus::PROCESSING));
            }
        }
        return result;
    }

    using Queries = mi::Batch<mi::QueryResponse>;
    Queries Query(const mi::Keys& keys, const std::string&, uint8_t) {
        ++queries;
        Queries result;
        for (const auto& key : keys) {
            if (key == "short") continue;
            result.emplace_back(tl::in_place,
                                Location(key, ReplicaStatus::COMPLETE), 25000,
                                std::nullopt);
        }
        return result;
    }

    mi::Member Listen() {
        server.register_handler<&BadLocationServer::Start>(
            this, coro_rpc::func_id<&Wire::BatchPutStart>());
        server.register_handler<&BadLocationServer::Query>(
            this, coro_rpc::func_id<&Wire::BatchGetReplicaListWithPolicy>());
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
                            "overflow", "generation"}) {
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
    client->SetUnifiedDfsBuffer(ClientBufferAllocator::create(size), size);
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
    Check(end.size() == 1 && end[0].dfs_generation == 101, "L4 published");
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
              failed_items[0].dfs_generation == 102,
          "129 writes produce exactly two V2 calls");
    for (size_t i = 0; i < end.size(); ++i) {
        const auto index = i == 0 ? 0 : i + 1;
        Check(end[i].key == writes[index] &&
                  end[i].dfs_generation == 101 + index &&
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
              items.at(0).dfs_generation == 101,
          "staging failure lost the generation or sent twice");
}

}  // namespace

int main(int argc, char** argv) {
    if (argc > 1 && std::string_view(argv[1]) == "routing") {
        CheckRouting();
        return 0;
    }
    StagingFailure();
    RoundTrip(argc > 1 && std::string_view(argv[1]) == "1");
}
