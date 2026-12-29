#include "moonindex/client.h"

#include <future>
#include <iostream>
#include <stdexcept>

#include "client_metric.h"
#include "crc32c.h"
#include "test_location.h"

namespace {
namespace mi = mooncake::moonindex;
using mooncake::ErrorCode;
using mooncake::MoonIndexClient;
using mooncake::ObjectMetaV2;
using mooncake::ReplicaType;
using mooncake::RevokeObjectMetaV2;
using mooncake::UUID;
using namespace std::chrono_literals;

constexpr char kEpoch[] = "550e8400-e29b-41d4-a716-446655440000";
constexpr char kOther[] = "550e8400-e29b-41d4-a716-446655440001";

void Check(bool ok, const char* message) {
    if (!ok) throw std::runtime_error(message);
}

class Fake final : public mi::Channel {
   public:
    mi::AsyncChannel* background = nullptr;
    mi::AsyncChannel* Async() noexcept override { return background; }
    mi::Batch<mi::Replicas> start;
    std::vector<ObjectMetaV2> ends;
    std::vector<RevokeObjectMetaV2> revokes;
    mi::Batch<mi::QueryResponse> read;
    mi::Batch<bool> exist;
    mi::Reports invalidations;
    int exists_calls = 0;
    int completions = 0;
    bool timeout = false;
    std::function<void()> on_exist;

    mi::BatchReply<mi::Replicas> BatchPutStart(
        mi::Deadline deadline, const mi::ChannelContext& id,
        const mi::Keys& keys, const std::vector<uint64_t>& totals,
        const mooncake::ReplicateConfig&, const std::string& tenant) override {
        if (keys.size() != 4 || totals.at(0) != 9 || keys[0] != keys[1] ||
            id.client_id != mooncake::UUID{11, 22} || tenant != "default" ||
            deadline <= std::chrono::steady_clock::now()) {
            return tl::unexpected(mi::RpcFailure::InvalidResponse);
        }
        return start;
    }
    mi::BatchReply<void> BatchPutEndV2(mi::Deadline, const mi::ChannelContext&,
                                       const std::vector<ObjectMetaV2>& metas,
                                       ReplicaType, const std::string&,
                                       const UUID&) override {
        ++completions;
        ends = metas;
        if (timeout) return tl::unexpected(mi::RpcFailure::Timeout);
        return mi::Batch<void>(metas.size());
    }
    mi::BatchReply<void> BatchPutRevokeV2(
        mi::Deadline, const mi::ChannelContext& client,
        const std::vector<RevokeObjectMetaV2>& metas, ReplicaType,
        const std::string&, const UUID&) override {
        ++completions;
        revokes = metas;
        if (timeout) return tl::unexpected(mi::RpcFailure::Timeout);
        return mi::Batch<void>(metas.size());
    }
    mi::BatchReply<mi::QueryResponse> BatchGetReplicaList(
        mi::Deadline, const mi::ChannelContext&, const mi::Keys&,
        const std::string&, mooncake::ReadSourcePolicy) override {
        return read;
    }
    mi::BatchReply<bool> BatchExistKey(mi::Deadline, const mi::ChannelContext&,
                                       const mi::Keys&, const std::string&,
                                       mooncake::ReadSourcePolicy) override {
        ++exists_calls;
        if (on_exist) on_exist();
        if (timeout) return tl::unexpected(mi::RpcFailure::Timeout);
        return exist;
    }
    mi::BatchReply<mi::Verify> BatchInvalidateDfsBucketsV2(
        mi::Deadline, const mi::ChannelContext&, const mi::Reports& reports,
        const std::string&, const UUID&) override {
        invalidations = reports;
        return mi::Batch<mi::Verify>(reports.size(),
                                     mi::Verify::STILL_EXISTS_ON_DFS);
    }
};

std::string Range(const std::string& epoch, const std::string& state) {
    return R"([{"key":"/moonindex/test/servers/127.0.0.1:50051",)"
           R"("value":"{\"server_epoch\":\")" +
           epoch + R"(\",\"state\":\")" + state + R"(\"}"}])";
}

void DiscoveryAndRouting() {
    std::optional<std::string> json;
    mi::Deadline now{};
    std::shared_ptr<Fake> last;
    auto router = std::make_shared<mi::ServerRouter>(
        [&](const auto&) {
            last = std::make_shared<Fake>();
            last->exist = {true};
            return last;
        },
        [&] { return now; });
    mi::ServiceDiscovery source(
        "test",
        [&](const std::string& begin, const std::string& end) {
            Check(begin == "/moonindex/test/servers/" &&
                      end == "/moonindex/test/servers0",
                  "incorrect etcd range");
            return json;
        },
        [&](const auto& snapshot) { router->Update(snapshot); });
    MoonIndexClient client(router, {11, 22}, 8192, 4096, 500);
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
    Check(call().error() == ErrorCode::DFS_NETWORK_TIMEOUT, "fast failure");
    json = Range(kEpoch, "READY");
    Check(source.Refresh(), "re-read same member");
    Check(call().error() == ErrorCode::DFS_NETWORK_TIMEOUT, "still blocked");
    Check(first->exists_calls == before + 1, "no retry");
    first->timeout = false;
    now += 1s;
    Check(call().value() && first == last, "demand recovery");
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

void ShutdownDuringRecovery() {
    mi::Deadline now{};
    auto fake = std::make_shared<Fake>();
    fake->exist = {true};
    auto router = std::make_shared<mi::ServerRouter>(
        [fake](const auto&) { return fake; }, [&] { return now; });
    const mi::Member member{"127.0.0.1:1", *mi::ParseServerEpoch(kEpoch),
                            mi::Member::READY};
    router->Update({member});
    MoonIndexClient client(router, {11, 22}, 8192, 4096, 500);
    fake->on_exist = [] { throw std::runtime_error("local decode error"); };
    Check(client.BatchExistKey({"a"})[0].error() == ErrorCode::RPC_FAIL,
          "channel exception");
    fake->on_exist = {};
    Check(client.BatchExistKey({"a"})[0].value(), "local error evicted peer");
    fake->timeout = true;
    Check(!client.BatchExistKey({"a"})[0], "transport timeout");
    std::promise<void> entered, resume;
    auto released = resume.get_future().share();
    now += 1s;
    fake->timeout = false;
    fake->on_exist = [&] {
        entered.set_value();
        released.wait_for(3s);
    };
    auto retry = std::async(std::launch::async,
                            [&] { return client.BatchExistKey({"b"}); });
    Check(entered.get_future().wait_for(2s) == std::future_status::ready,
          "recovery call not started");
    Check(!router->Shutdown(0ms), "shutdown missed recovery call");
    resume.set_value();
    Check(retry.get()[0].value(), "in-flight request lost");
    Check(router->Shutdown(1s) && !router->SelectTarget(),
          "recovery call republished after shutdown");
    std::cout << "Fake: local errors retained peer, recovery call drained\n";
}

void ShutdownDuringRange() {
    std::promise<void> entered, resume;
    auto release = resume.get_future().share();
    std::atomic<int> created{0};
    mi::ServerRouter router([&](const auto&) {
        ++created;
        return std::make_shared<Fake>();
    });
    auto setup = std::async(std::launch::async, [&] {
        router.Start("test", [&](const auto&, const auto&) {
            entered.set_value();
            release.wait_for(3s);
            return Range(kEpoch, "READY");
        });
    });
    Check(entered.get_future().wait_for(2s) == std::future_status::ready,
          "initial range not entered");
    Check(!router.Shutdown(0ms), "shutdown missed Range");
    resume.set_value();
    setup.get();
    Check(router.Shutdown(1s) && !created && !router.SelectTarget(),
          "late Range published after shutdown");
    std::cout << "Fake: blocked Range drained, late snapshot ignored\n";
}

// A synchronous callback during dispatch, an unknown result after return
// and a retired owner all belong to one allocation batch.
struct Deferred final : mi::AsyncChannel {
    mi::AsyncDone<void> end;
    std::shared_ptr<const std::vector<ObjectMetaV2>> items;
    int calls = 0;
    void SubmitEnd(mi::AsyncRequest<ObjectMetaV2> req,
                   mi::AsyncDone<void> done) override {
        ++calls;
        items = std::move(req.items);
        end = std::move(done);
    }
    void SubmitRevoke(mi::AsyncRequest<RevokeObjectMetaV2> req,
                      mi::AsyncDone<void> done) override {
        ++calls;
        done(mi::Batch<void>(req.items->size()));
    }
    void SubmitMissing(mi::AsyncRequest<mi::Reports::value_type>,
                       mi::AsyncDone<mi::Verify>) override {}
    void SubmitPing(mi::Deadline, mi::ChannelContext, UUID,
                    std::function<void(bool)>) override {}
};

void DetachedCompletion() {
    Deferred background;
    auto peer = std::make_shared<Fake>();
    peer->background = &background;
    auto router =
        std::make_shared<mi::ServerRouter>([&](const auto&) { return peer; });
    const auto epoch = mi::ParseServerEpoch(kEpoch).value();
    router->Update({{"127.0.0.1:1", epoch, mi::Member::READY}});
    MoonIndexClient client(router, {11, 22}, 8192, 4096, 500);
    auto metrics = std::make_shared<mooncake::DfsMetric>();
    auto location = [](const char* id) {
        return mi::test::Location(id, 1, 0, 1,
                                  mooncake::ReplicaStatus::PROCESSING)
            .at(0)
            .get_dfs_descriptor();
    };
    const auto local = location(kEpoch);
    const auto removed = location(kOther);
    size_t called = 0;
    bool correct = false;
    {
        constexpr auto dfs = ReplicaType::DFS;
        mi::Keys keys{"end", "undo", "gone", "bad"};
        std::vector<mooncake::DistributedFSDescriptor> locations{
            local, local, removed, local};
        std::vector<ObjectMetaV2> chunk;
        for (size_t i = 0; i < 128; ++i) {
            keys.push_back(std::to_string(i));
            locations.push_back(local);
            chunk.push_back({keys.back(), i, 1});
        }
        MoonIndexClient::PutCompletion pending(client, keys, locations);
        pending.BatchPutRevokeV2({{"undo", 1}}, dfs, local.MasterEpoch());
        pending.BatchPutEndV2({{"gone", {}, 1}}, dfs, removed.MasterEpoch());
        pending.BatchPutEndV2(chunk, dfs, local.MasterEpoch());
        pending.BatchPutEndV2({{"bad", {}, 2}, {"end", {}, 1}}, dfs,
                              local.MasterEpoch());
        pending.FinishAsync(
            {}, metrics,
            [&](auto ok, auto undo, auto failed, auto revoke_failed) {
                ++called;
                correct = !ok && undo == 1 && failed == 131 && !revoke_failed;
            });
        Check(!called && background.calls == 2 && background.end,
              "premature completion or lost terminal");
        Check(pending.Flush() == ErrorCode::INVALID_PARAMS,
              "second dispatch after async submission");
    }
    Check(background.items && background.items->size() == 129 &&
              background.items->front().key == "end" &&
              background.items->back().object_checksum == 127,
          "detached End lost allocation order or split a single owner");
    background.end(tl::unexpected(mi::RpcFailure::Timeout));
    background.end(mi::Batch<void>(129));
    auto& counts = metrics->moonindex_write_keys;
    Check(called == 1 && correct && counts.value({"revoked"}) == 1 &&
              counts.value({"end_unknown"}) == 129 &&
              counts.value({"end_failed"}) == 2 &&
              !counts.value({"published"}) && !peer->completions,
          "detached completion failed or counted twice");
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
    MoonIndexClient client(router, {11, 22}, 8192, 4096, 500);
    mooncake::ReplicateConfig config;
    config.replica_num = 0;
    config.dfs_replica_num = 1;
    auto reserve = [&] {
        return client.BatchPutStart({"a", "a", "b", "c"},
                                    {{3, 6}, {9}, {1}, {2}}, config);
    };
    using E = ErrorCode;
    using S = mooncake::ReplicaStatus;
    a->start = {mi::test::Location(kEpoch, 1, 4096, 9, S::PROCESSING, {}, 101),
                tl::make_unexpected(E::REPLICA_IS_NOT_READY),
                tl::make_unexpected(E::OBJECT_ALREADY_EXISTS),
                mi::test::Location(kEpoch, 2, 0, 2, S::PROCESSING, {}, 102)};
    auto items = reserve();
    Check(items[1].error() == ErrorCode::REPLICA_IS_NOT_READY &&
              items[2].error() == ErrorCode::OBJECT_ALREADY_EXISTS,
          "per-key status");
    auto first = items[0].value().front().get_dfs_descriptor();
    auto last = items[3].value().front().get_dfs_descriptor();
    Check(first.offset == 4096 && first.file_path == kEpoch &&
              last.shard_idx == 2,
          "ordered result mapping");
    a->start[3] = a->start[0];
    Check(reserve()[0].error() == E::RPC_FAIL, "wrong object size");
    a->start[3] = mi::Replicas{};
    Check(reserve()[0].error() == E::RPC_FAIL, "empty successful allocation");
    a->start.assign(4, tl::make_unexpected(E::INTERNAL_ERROR));
    Check(reserve()[0].error() == E::INTERNAL_ERROR, "batch error");

    auto crc = mooncake::Crc32cValue("123456789", 9);
    using Completion = MoonIndexClient::PutCompletion;
    constexpr auto dfs = ReplicaType::DFS;
    const auto owner = first.MasterEpoch();
    Completion mixed(client, {"a", "c"}, {first, last});
    mixed.BatchPutRevokeV2({{"c", 102}}, dfs, owner);
    mixed.BatchPutEndV2({{"a", crc, 101}}, dfs, owner);
    Check(!a->completions, "no RPC until all groups have been staged");
    const auto old = *mi::ParseServerEpoch(kEpoch);
    const auto next = *mi::ParseServerEpoch(kOther);
    router->Update({{"127.0.0.1:1", old, mi::Member::DRAINING},
                    {"127.0.0.1:2", next, mi::Member::READY}});
    Check(mixed.Flush() == E::OK && a->completions == 2 && !b->completions &&
              a->ends.size() == 1 && a->revokes.size() == 1 &&
              a->ends[0].object_checksum == 0xe3069283u &&
              a->ends[0].dfs_generation == 101 &&
              a->revokes[0].dfs_generation == 102,
          "only the original draining owner gets both actions");
    Completion publish(client, {"a", "c"}, {first, last});
    publish.BatchPutEndV2({{"a", std::nullopt, 101}, {"c", 0, 102}}, dfs,
                          owner);
    Check(publish.Flush() == E::OK && !a->ends[0].object_checksum &&
              a->ends[1].object_checksum == 0,
          "an absent checksum and a zero checksum both publish");
    Completion duplicate(client, {"a", "c"}, {first, last});
    duplicate.BatchPutRevokeV2({{"a", 101}, {"a", 101}}, dfs, owner);
    Check(duplicate.Flush() == E::INVALID_PARAMS && a->completions == 3,
          "reject duplicate actions before send");
    Completion incomplete(client, {"a", "c"}, {first, last});
    incomplete.BatchPutRevokeV2({{"a", 101}}, dfs, owner);
    Check(incomplete.Flush() == E::INVALID_PARAMS && a->completions == 3,
          "missing actions cannot revoke a key");
    Completion wide(client, {"a"}, {first});
    wide.BatchPutEndV2({{"a", 1ULL << 40, 101}}, dfs, owner);
    Check(wide.Flush() == E::OK && a->ends[0].object_checksum == (1ULL << 40),
          "keep the full V2 checksum");
    b->read = {
        mi::QueryResponse{mi::test::Location(kOther, 1, 4096, 9, S::COMPLETE),
                          25000, crc},
        tl::make_unexpected(E::OBJECT_NOT_FOUND)};
    auto get = [&] {
        return client.BatchGetReplicaList({"a", "c"}, "default");
    };
    auto result = get();
    Check(result[0].has_value(), "read hit");
    const auto& location = result[0]->replicas[0].get_dfs_descriptor();
    Check(result[0]->lease_ttl_ms == 25000 &&
              result[0]->object_checksum == crc &&
              location.file_path == kOther &&
              result[1].error() == ErrorCode::OBJECT_NOT_FOUND,
          "query location, checksum and lease");
    auto& dfs_desc = b->read[0]->replicas[0].get_dfs_descriptor();
    dfs_desc.file_path = "../not-a-uuid";
    Check(get()[0].error() == ErrorCode::RPC_FAIL, "invalid bucket identity");
    dfs_desc.file_path = kOther;
    b->read.pop_back();
    Check(get()[0].error() == ErrorCode::RPC_FAIL, "short response");
    b->exist = {true, false};
    auto exists = client.BatchExistKey({"a", "c"});
    Check(exists[0].value() && !exists[1].value(), "existence");
    b->exist.clear();
    Check(client.BatchExistKey({"a"})[0].error() == ErrorCode::RPC_FAIL,
          "short existence response");
    auto verified = client.BatchInvalidateDfsBucketsV2({{1}, {1}, {2}},
                                                       mi::StoreEpoch(next));
    Check(verified.size() == 3 && verified[0] && verified[1] &&
              b->invalidations.size() == 2,
          "missing reports deduplicate within the owner");
    a->timeout = true;
    Completion revoke(client, {"a"}, {first});
    revoke.BatchPutRevokeV2({{"a", 101}}, dfs, owner);
    Check(revoke.Flush() == E::DFS_NETWORK_TIMEOUT &&
              revoke.outcomes()[0].state == Completion::State::Unknown &&
              revoke.Flush() == E::INVALID_PARAMS && a->completions == 5,
          "an ambiguous completion is never retried");
    router->Update({{"127.0.0.1:3", old, mi::Member::READY}});
    Check(!router->FindOwner(owner), "UUID cannot migrate to a new address");
}

}  // namespace

int main() {
    DetachedCompletion();
    DiscoveryAndRouting();
    ShutdownDuringRecovery();
    ShutdownDuringRange();
    Protocol();
}
