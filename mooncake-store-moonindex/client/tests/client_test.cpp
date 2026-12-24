#include "moonindex/client.h"

#include <stdexcept>

#include "crc32c.h"

namespace {
namespace mi = mooncake::moonindex;
using mooncake::ErrorCode;
using mooncake::MoonIndexClient;

constexpr char kEpoch[] = "550e8400-e29b-41d4-a716-446655440000";
constexpr char kOther[] = "550e8400-e29b-41d4-a716-446655440001";

void Check(bool ok, const char* message) {
    if (!ok) throw std::runtime_error(message);
}

class Fake final : public mi::Channel {
   public:
    mi::BatchPutStartResponse start;
    mi::BatchPutEndRequest end;
    mi::BatchGetReplicaListResponse read;
    mi::BatchExistKeyResponse exist;
    mi::BatchInvalidateDfsBucketsRequest invalidations;
    int exists_calls = 0;
    int completions = 0;
    bool timeout = false;
    bool healthy = true;
    std::function<void()> on_exist;

    bool Probe() override { return healthy; }
    mi::Reply<mi::BatchPutStartResponse> Call(
        const mi::BatchPutStartRequest& request) override {
        if (request.items.size() != 4 || request.items[0].object_size != 9 ||
            request.items[1].key != request.items[0].key ||
            request.client_id != "client" || request.rpc_timeout_ms != 500) {
            return tl::unexpected(mi::RpcFailure::InvalidResponse);
        }
        return start;
    }
    mi::Reply<mi::BatchPutEndResponse> Call(
        const mi::BatchPutEndRequest& request) override {
        ++completions;
        end = request;
        if (timeout) return tl::unexpected(mi::RpcFailure::Timeout);
        return mi::BatchPutEndResponse{mi::ErrorCode::OK};
    }
    mi::Reply<mi::BatchGetReplicaListResponse> Call(
        const mi::BatchGetReplicaListRequest&) override {
        return read;
    }
    mi::Reply<mi::BatchExistKeyResponse> Call(
        const mi::BatchExistKeyRequest&) override {
        ++exists_calls;
        if (on_exist) on_exist();
        if (timeout) return tl::unexpected(mi::RpcFailure::Timeout);
        return exist;
    }
    mi::Reply<mi::BatchInvalidateDfsBucketsResponse> Call(
        const mi::BatchInvalidateDfsBucketsRequest& request) override {
        invalidations = request;
        mi::BatchInvalidateDfsBucketsResponse response{mi::ErrorCode::OK, {}};
        response.results.resize(request.reports.size());
        return response;
    }
};

std::string Range(const std::string& epoch, const std::string& state) {
    return R"([{"key":"/moonindex/test/servers/127.0.0.1:50051",)"
           R"("value":"{\"server_epoch\":\")" +
           epoch + R"(\",\"state\":\")" + state + R"(\"}"}])";
}

void DiscoveryAndRouting() {
    std::optional<std::string> json;
    std::shared_ptr<Fake> last;
    auto router = std::make_shared<mi::ServerRouter>([&](const auto&) {
        last = std::make_shared<Fake>();
        last->exist = {mi::ErrorCode::OK, {1}};
        return last;
    });
    mi::ServiceDiscovery source(
        "test",
        [&](const std::string& begin, const std::string& end) {
            Check(begin == "/moonindex/test/servers/" &&
                      end == "/moonindex/test/servers0",
                  "incorrect etcd range");
            return json;
        },
        [&](const auto& snapshot) { router->Update(snapshot); });
    MoonIndexClient client(router, "client", 8192, 4096, 500);
    auto call = [&] { return client.BatchExistKey({"key"}).front(); };
    auto unavailable = [&] {
        auto result = call();
        Check(!result && result.error() == ErrorCode::DFS_SERVICE_UNAVAILABLE,
              "no candidate must be unavailable");
    };
    unavailable();
    json = Range(kEpoch, "STARTING");
    Check(source.Refresh(), "starting");
    unavailable();
    json = Range(kEpoch, "READY");
    Check(source.Refresh() && call().value(), "ready");
    auto first = last;
    json.reset();
    Check(!source.Refresh() && call().value(), "keep last known snapshot");
    json = Range("bad", "READY");
    Check(!source.Refresh() && call().value(), "invalid range");
    first->timeout = true;
    auto before = first->exists_calls;
    Check(call().error() == ErrorCode::DFS_NETWORK_TIMEOUT, "timeout");
    unavailable();
    Check(first->exists_calls == before + 1, "no retry");
    first->healthy = false;
    json = Range(kEpoch, "READY");
    Check(source.Refresh(), "re-read same member");
    unavailable();
    first->healthy = true;
    first->timeout = false;
    Check(source.Refresh() && call().value() && first == last, "recovery");
    first->on_exist = [&] {
        json = Range(kOther, "READY");
        Check(source.Refresh(), "replace generation during RPC");
    };
    first->timeout = true;
    Check(call().error() == ErrorCode::DFS_NETWORK_TIMEOUT, "late timeout");
    Check(call().value() && first != last, "new epoch remains available");
    json = Range(kOther, "DRAINING");
    Check(source.Refresh(), "draining");
    unavailable();
    json = Range(kOther, "READY");
    Check(source.Refresh() && call().value(), "rejoin");
    json = "[]";
    Check(source.Refresh(), "empty range");
    unavailable();
    router->Start("test", [](const auto&, const auto&) {
        return Range(kOther, "READY");
    });
    Check(call().value(), "synchronous first refresh");
}

void Protocol() {
    auto a = std::make_shared<Fake>();
    auto b = std::make_shared<Fake>();
    auto router = std::make_shared<mi::ServerRouter>([&](const auto& m) {
        return m.epoch == *mi::ParseServerEpoch(kEpoch) ? a : b;
    });
    auto activate = [&](const char* id) {
        router->Update(
            {{"127.0.0.1:1", *mi::ParseServerEpoch(id), mi::Member::READY}});
    };
    activate(kEpoch);
    MoonIndexClient client(router, "client", 8192, 4096, 500);
    mooncake::ReplicateConfig config;
    config.replica_num = 0;
    config.dfs_replica_num = 1;
    auto reserve = [&] {
        return client.BatchPutStart({"a", "a", "b", "c"},
                                    {{3, 6}, {9}, {1}, {2}}, config);
    };
    using E = mi::ErrorCode;
    a->start = {
        E::OK,
        4096,
        {E::OK, E::REPLICA_IS_NOT_READY, E::OBJECT_ALREADY_EXISTS, E::OK},
        {{3, kEpoch, 2, 0, 2, 4096, 1}, {0, kEpoch, 1, 4096, 9, 4096, 1}}};
    auto items = reserve();
    Check(items[1].error() == ErrorCode::REPLICA_IS_NOT_READY &&
              items[2].error() == ErrorCode::OBJECT_ALREADY_EXISTS,
          "per-key status");
    auto first = items[0].value().front().get_dfs_descriptor();
    auto last = items[3].value().front().get_dfs_descriptor();
    Check(first.offset == 4096 && first.file_path == kEpoch &&
              last.shard_idx == 2,
          "input_index mapping");
    a->start.allocated_items[0] = a->start.allocated_items[1];
    Check(reserve()[0].error() == ErrorCode::RPC_FAIL, "duplicate index");
    a->start.allocated_items[0].input_index = 7;
    Check(reserve()[0].error() == ErrorCode::RPC_FAIL, "bad input index");
    a->start.status = E::INTERNAL_ERROR;
    Check(reserve()[0].error() == ErrorCode::INTERNAL_ERROR, "batch error");

    activate(kOther);
    auto crc = mooncake::Crc32cValue("123456789", 9);
    using Completion = MoonIndexClient::PutCompletion;
    constexpr auto dfs = mooncake::ReplicaType::DFS;
    Completion mixed(client, {"a", "c"}, {first, last});
    mixed.BatchPutRevokeV2({{"c", 0}}, dfs);
    mixed.BatchPutEndV2({{"a", crc, 0}}, dfs);
    Check(b->completions == 0, "no RPC until all groups have been staged");
    Check(mixed.Flush() == ErrorCode::OK && a->completions == 0 &&
              b->completions == 1 && b->end.items.size() == 2,
          "one independent completion");
    const auto& end = b->end.items;
    Check(end[0].server_epoch == *mi::ParseServerEpoch(kEpoch) &&
              end[0].bucket_id == 1 && end[0].offset == 4096 &&
              end[0].action == mi::PutAction::END &&
              end[0].object_checksum == 0xe3069283u &&
              end[1].action == mi::PutAction::REVOKE,
          "preserve location, mixed actions and checksum");
    Completion publish(client, {"a", "c"}, {first, last});
    publish.BatchPutEndV2({{"a", std::nullopt, 0}, {"c", 0, 0}}, dfs);
    Check(publish.Flush() == ErrorCode::OK &&
              b->end.items[0].action == mi::PutAction::END &&
              !b->end.items[0].object_checksum &&
              b->end.items[1].object_checksum == 0,
          "an absent checksum and a zero checksum both publish");
    Completion duplicate(client, {"a", "c"}, {first, last});
    duplicate.BatchPutRevokeV2({{"a", 0}, {"a", 0}}, dfs);
    Check(
        duplicate.Flush() == ErrorCode::INVALID_PARAMS && b->completions == 2,
        "reject duplicate actions before send");
    Completion incomplete(client, {"a", "c"}, {first, last});
    incomplete.BatchPutRevokeV2({{"a", 0}}, dfs);
    Check(
        incomplete.Flush() == ErrorCode::INVALID_PARAMS && b->completions == 2,
        "missing actions cannot revoke a key");
    Completion oversized(client, {"a"}, {first});
    oversized.BatchPutEndV2({{"a", 1ULL << 32, 0}}, dfs);
    Check(
        oversized.Flush() == ErrorCode::INVALID_PARAMS && b->completions == 2,
        "never truncate a legacy CRC64 to CRC-32C");
    b->read = {E::OK,
               0,
               25000,
               {{E::OK, kEpoch, 1, 4096, 9, 4096, crc},
                {E::OBJECT_NOT_FOUND, {}, 0, 0, 0, 0, std::nullopt}}};
    auto get = [&] {
        return client.BatchGetReplicaList({"a", "c"}, "default");
    };
    auto result = get();
    Check(result[0].has_value(), "read hit");
    Check(
        result[0]->lease_ttl_ms == 25000 &&
            result[0]->object_checksum == crc &&
            result[0]->replicas[0].get_dfs_descriptor().file_path == kEpoch &&
            result[1].error() == ErrorCode::OBJECT_NOT_FOUND,
        "query location, checksum and lease");
    b->read.items[0].file_path = "../not-a-uuid";
    Check(get()[0].error() == ErrorCode::RPC_FAIL, "invalid bucket identity");
    b->read.items.pop_back();
    Check(get()[0].error() == ErrorCode::RPC_FAIL, "short response");
    b->exist = {E::OK, {1, 0}};
    auto exists = client.BatchExistKey({"a", "c"});
    Check(exists[0].value() && !exists[1].value(), "existence");
    b->exist.exists = {2};
    Check(client.BatchExistKey({"a"})[0].error() == ErrorCode::RPC_FAIL,
          "invalid existence byte");
    const mi::DfsMissingBucketReport one{*mi::ParseServerEpoch(kEpoch), 1};
    const mi::DfsMissingBucketReport two{*mi::ParseServerEpoch(kOther), 1};
    Check(client.BatchInvalidateDfsBuckets({one, one, two}) == ErrorCode::OK &&
              b->invalidations.reports.size() == 2,
          "missing reports deduplicate on epoch and bucket");
    b->timeout = true;
    Completion revoke(client, {"a"}, {first});
    revoke.BatchPutRevokeV2({{"a", 0}}, dfs);
    Check(revoke.Flush() == ErrorCode::DFS_NETWORK_TIMEOUT &&
              b->end.items.front().action == mi::PutAction::REVOKE &&
              revoke.Flush() == ErrorCode::INVALID_PARAMS &&
              b->completions == 3,
          "an ambiguous completion is never retried");
}

}  // namespace

int main() {
    DiscoveryAndRouting();
    Protocol();
}
