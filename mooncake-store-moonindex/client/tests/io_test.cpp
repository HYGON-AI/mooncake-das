#include "client_service.h"
#include "common/client_buffer_allocation.h"
#include "common/network.h"
#include "crc32c.h"
#include "embedded_master.h"
#include "l4/real_client_read_internal.h"
#include "moonindex/client.h"
#include "storage/distributed/distributed_storage_backend.h"
#include "storage/distributed/posix_fs_adapter.h"

#include <filesystem>
#include <fstream>
#include <future>
#include <stdexcept>
#include <string_view>

namespace {
using namespace mooncake;
namespace mi = mooncake::moonindex;
namespace fs = std::filesystem;
constexpr char kEpoch[] = "550e8400-e29b-41d4-a716-446655440000";
constexpr char kOther[] = "550e8400-e29b-41d4-a716-446655440001";
// Exercise the Store's 128-item completion boundary with mixed actions.
constexpr size_t kCount = 129;
constexpr size_t kCapacity = kCount * 4096;

void Check(bool ok, const char* what) {
    if (!ok) throw std::runtime_error(what);
}

class TestClient : public Client {
   public:
    explicit TestClient(const ClientOptions& options)
        : Client("127.0.0.1:31001", "P2PHANDSHAKE", "tcp", {}, "default",
                 DfsOptions::FromEnvironment(), options) {
        constexpr size_t size = 8 * 1024 * 1024;
        SetUnifiedDfsBuffer(ClientBufferAllocator::create(size), size);
    }
};

// Test files can be on a filesystem without direct I/O. Keep the actual
// positional writes, zero padding, and independent reader file descriptors.
class TestFs : public PosixFsAdapter {
   public:
    tl::expected<int, ErrorCode> OpenFileDirectReadWriteExisting(
        const std::string& path) override {
        return OpenFileReadWriteExisting(path);
    }
    tl::expected<size_t, ErrorCode> DirectWriteAt(int fd, const iovec* iov,
                                                  int count,
                                                  int64_t offset) override {
        return WriteAt(fd, iov, count, offset);
    }
};

class BucketServer : public mi::Channel {
   public:
    std::promise<mi::BatchPutEndRequest> completed;
    std::promise<mi::BatchInvalidateDfsBucketsRequest> reported;
    std::string writer_id;
    std::vector<std::string> looked_up;
    std::optional<uint32_t> crc;

    bool Probe() override { return true; }
    mi::Reply<mi::BatchPutStartResponse> Call(
        const mi::BatchPutStartRequest& request) override {
        writer_id = request.client_id;
        mi::BatchPutStartResponse response;
        response.status = mi::ErrorCode::OK;
        response.alignment = 4096;
        for (uint32_t i = 0; i < request.items.size(); ++i) {
            response.key_status.push_back(mi::ErrorCode::OK);
            response.allocated_items.push_back(
                {i, kEpoch, i == 1 ? 2 : 1, i * 4096ULL, 3, 4096, 1});
        }
        return response;
    }
    mi::Reply<mi::BatchPutEndResponse> Call(
        const mi::BatchPutEndRequest& request) override {
        completed.set_value(request);
        return mi::BatchPutEndResponse{mi::ErrorCode::OK};
    }
    mi::Reply<mi::BatchGetReplicaListResponse> Call(
        const mi::BatchGetReplicaListRequest& request) override {
        looked_up = request.keys;
        mi::BatchGetReplicaListResponse response{
            mi::ErrorCode::OK, 0, 25000, {}};
        for (const auto& key : request.keys) {
            const bool other = key == "other";
            response.items.push_back(
                {mi::ErrorCode::OK, other ? kOther : kEpoch, 1, 0, 3, 4096,
                 other ? std::optional<uint32_t>{Crc32cValue("xyz", 3)}
                       : crc});
        }
        return response;
    }
    mi::Reply<mi::BatchExistKeyResponse> Call(
        const mi::BatchExistKeyRequest& request) override {
        mi::BatchExistKeyResponse result{mi::ErrorCode::OK, {}};
        for (const auto& key : request.keys) {
            result.exists.push_back(key == "a");
        }
        return result;
    }
    mi::Reply<mi::BatchInvalidateDfsBucketsResponse> Call(
        const mi::BatchInvalidateDfsBucketsRequest& request) override {
        reported.set_value(request);
        return mi::BatchInvalidateDfsBucketsResponse{
            mi::ErrorCode::OK,
            {mi::MissingBucketVerifyStatus::MARKED_CLEANING}};
    }
};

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
                    const std::shared_ptr<mi::ServerRouter>& router) {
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
        FileStorageConfig{}, config, std::make_unique<TestFs>(), "test");
    Check(storage->Init().has_value(), "storage init");
    ClientOptions options;
    options.moonindex = std::make_shared<MoonIndexOptions>(
        MoonIndexOptions{router, storage, kCapacity, 4096, 500});
    return options;
}

void CheckTierPolicy(const std::shared_ptr<mi::ServerRouter>& router) {
    MoonIndexClient api(router, "tier-test", kCapacity, 4096, 500);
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

void CheckRouting() {
    Directory dir;
    EmbeddedMaster master;
    Check(master.Start(InProcMasterConfigBuilder().build()), "start Master");
    auto server = std::make_shared<BucketServer>();
    auto router = std::make_shared<mi::ServerRouter>(
        [server](const mi::Member&) { return server; });
    router->Update(
        {{"127.0.0.1:1", *mi::ParseServerEpoch(kEpoch), mi::Member::READY}});

    const auto ports = getFreeTcpPorts(2);
    Check(ports.size() == 2, "client ports");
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

    auto miss = provider->Query("other");
    Check(!miss && miss.error() == ErrorCode::OBJECT_NOT_FOUND,
          "default client must use Master");
    Check(client->IsExist("a").value_or(false), "single-key L4 fallback");
    auto fallback = client->Query("other");
    Check(fallback && fallback->replicas.front().is_dfs_replica(),
          "single-key DFS query");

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
    Check(end.items.size() == 1 && end.items[0].action == mi::PutAction::END,
          "L4 published");
    Check(provider->IsExist("a").value_or(false), "L3 published");

    const std::vector<std::string> keys{"a", "other"};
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
    TestClient writer(Setup(dir, router)), reader(Setup(dir, router));
    auto completion = server->completed.get_future();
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
    Check(server->writer_id == UuidToString(writer.getClientId()),
          "use the owning Store client ID");
    // Independent CRC-32C test vector for the three staged bytes.
    const auto expected =
        enabled ? std::optional<uint32_t>{0x364b3fb7u} : std::nullopt;
    Check(end.items.size() == kCount &&
              end.items[0].action == mi::PutAction::END &&
              end.items[0].object_checksum == expected &&
              end.items[1].action == mi::PutAction::REVOKE &&
              !end.items[1].object_checksum &&
              end.items.back().key == writes.back() &&
              end.items.back().action == mi::PutAction::END &&
              end.items.back().object_checksum == expected,
          "one mixed completion");
    server->crc = end.items[0].object_checksum;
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
    auto query = reader.BatchQuery(keys, ReadSourcePolicy::DFS_ONLY);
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
    auto corrupt = reader.BatchQuery(keys, ReadSourcePolicy::DFS_ONLY);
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
    auto legacy = reader.BatchQuery(keys, ReadSourcePolicy::DFS_ONLY);
    results = reader.BatchGet(keys, {*legacy[0], *legacy[1]}, outputs);
    Check(results[0] && results[1], "reader accepts an unchecked object");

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
    Check(request.client_id == UuidToString(reader.getClientId()) &&
              request.reports.size() == 1 &&
              request.reports.front().server_epoch ==
                  *mi::ParseServerEpoch(kEpoch) &&
              request.reports.front().bucket_id == 2,
          "report missing bucket to the correct epoch");
}

}  // namespace

int main(int argc, char** argv) {
    if (argc > 1 && std::string_view(argv[1]) == "routing") {
        CheckRouting();
        return 0;
    }
    RoundTrip(argc > 1 && std::string_view(argv[1]) == "1");
}
