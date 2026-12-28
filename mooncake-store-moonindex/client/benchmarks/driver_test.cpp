#include "driver.h"

#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <cstdlib>

namespace mooncake::moonindex::bench {
namespace {

struct Counter final : RpcObserver {
    std::array<std::atomic<size_t>, 6> methods{};
    void Observe(const RpcSample& sample) override {
        if (sample.Attempted()) ++methods[static_cast<size_t>(sample.method)];
    }
    size_t Count(ClientRpcMethod method) const {
        return methods[static_cast<size_t>(method)];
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
    req.keys = {"b"};
    req.op = "revoke";
    ASSERT_EQ(engine.Run(req).ok, 1u);
    req.keys = {"b", "a"};
    req.hits = {false, true};
    req.route_hints = {{"w", 0, 2}};
    for (auto op : {"get", "exist"}) {
        req.op = op;
        const auto result = engine.Run(req);
        EXPECT_EQ(result.miss, 1u);
        EXPECT_EQ(result.ok, 1u);
        EXPECT_EQ(result.failed, 0u);
    }
    using M = ClientRpcMethod;
    EXPECT_EQ(counter->Count(M::BatchPutStart), 2u);
    EXPECT_EQ(counter->Count(M::BatchPutEndV2), 1u);
    EXPECT_EQ(counter->Count(M::BatchPutRevokeV2), 1u);
    EXPECT_EQ(counter->Count(M::BatchGetReplicaList), 1u);
    EXPECT_EQ(counter->Count(M::BatchExistKey), 1u);
    req.hits[0] = true;
    EXPECT_EQ(engine.Run(req).failed, 1u);
    req.op = "put";
    req.keys = {"a"};
    req.hits = {true};
    req.route_hints.clear();
    EXPECT_EQ(engine.Run(req).failed, 1u);
    EXPECT_EQ(counter->Count(M::BatchPutEndV2), 1u);
}

}  // namespace
}  // namespace mooncake::moonindex::bench
