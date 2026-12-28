#include "driver.h"

#include <gtest/gtest.h>

#include <cstdlib>
#include <mutex>
#include <utility>
#include <vector>

namespace mooncake::moonindex::bench {
namespace {

struct Counter final : RpcObserver {
    using Calls = std::vector<std::pair<ClientRpcMethod, RpcBatchScope::Id>>;
    std::mutex mutex;
    Calls calls;

    void Observe(const RpcSample& sample) override {
        std::lock_guard lock(mutex);
        calls.emplace_back(sample.method, sample.batch_id);
    }
    Calls Snapshot() {
        std::lock_guard lock(mutex);
        return calls;
    }
};

TEST(Driver, PublishCheckMissAndRevoke) {
    auto root = std::getenv("MI_TEST_ROOT");
    auto cluster = std::getenv("MI_TEST_CLUSTER");
    auto endpoint = std::getenv("MI_TEST_ENDPOINT");
    ASSERT_TRUE(root && cluster && endpoint);
    const Options cfg{root, cluster, endpoint, 4 << 20, 4097, 8 << 20, 5000};
    auto counter = std::make_shared<Counter>();
    Engine engine(cfg, counter, {});
    Request req{0, "prepare", 0, 0, 0, "put", {"a"}, {{"w", 0, 1}}, {true}};
    auto written = engine.Run(req);
    ASSERT_EQ(written.failed, 0u);
    EXPECT_EQ(written.accepted, 1u);
    EXPECT_EQ(written.bytes, cfg.value_bytes);
    ASSERT_TRUE(written.terminal_ns);
    EXPECT_GE(*written.terminal_ns, written.accepted_ns);
    ++req.id;
    req.keys = {"b"};
    req.op = "revoke";
    ASSERT_EQ(engine.Run(req).ok, 1u);
    req.keys = {"b", "a"};
    req.hits = {false, true};
    req.route_hints = {{"w", 0, 2}};
    for (auto op : {"get", "exist"}) {
        ++req.id;
        req.op = op;
        const auto result = engine.Run(req);
        EXPECT_EQ(result.miss, 1u);
        EXPECT_EQ(result.ok, 1u);
        EXPECT_EQ(result.failed, 0u);
        EXPECT_EQ(result.query_ns.has_value(), req.op == "get");
        EXPECT_EQ(result.dfs_read_ns.has_value(), req.op == "get");
        EXPECT_FALSE(result.terminal_ns);
    }
    using M = ClientRpcMethod;
    Counter::Calls expected{
        {M::BatchPutStart, 0},       {M::BatchPutEndV2, 0},
        {M::BatchPutStart, 1},       {M::BatchPutRevokeV2, 1},
        {M::BatchGetReplicaList, 2}, {M::BatchExistKey, 3}};
    EXPECT_EQ(counter->Snapshot(), expected);
    ++req.id;
    req.hits[0] = true;
    EXPECT_EQ(engine.Run(req).failed, 1u);
    ++req.id;
    req.op = "put";
    req.keys = {"a"};
    req.hits = {true};
    req.route_hints.clear();
    EXPECT_EQ(engine.Run(req).failed, 1u);
    expected.emplace_back(M::BatchExistKey, 4);
    expected.emplace_back(M::BatchPutStart, 5);
    EXPECT_EQ(counter->Snapshot(), expected);
    EXPECT_FALSE(RpcBatchScope::Current());
}

}  // namespace
}  // namespace mooncake::moonindex::bench
