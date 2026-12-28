#include <gtest/gtest.h>

#include <chrono>
#include <functional>
#include <future>
#include <memory>
#include <stdexcept>

#include "read_through.h"

namespace mooncake {
namespace {

using Policy = ReadSourcePolicy;
using Keys = MoonIndexClient::Keys;
using Flags = MoonIndexClient::Results<bool>;
using Rows = MoonIndexClient::Results<GetReplicaListResponse>;

const Keys keys{"hot", "cold", "absent", "failed"};
const BatchRouteHints hints{{"first", 0, 2}, {"second", 2, 4}};

void CheckSubset(const Keys& batch, const BatchRouteHints& routes) {
    EXPECT_EQ(batch, (Keys{"cold", "absent"}));
    ASSERT_EQ(routes.size(), 2u);
    EXPECT_EQ(routes[0].key, "first");
    EXPECT_EQ(routes[1].key, "second");
    for (size_t i = 0; i < routes.size(); ++i) {
        EXPECT_EQ(routes[i].start_idx, i);
        EXPECT_EQ(routes[i].end_idx, i + 1);
    }
}

TEST(MixedRead, ExistPreservesErrorsAndForwardsOnlyMisses) {
    auto local = [] {
        return Flags{true, false, false, tl::unexpected(ErrorCode::RPC_FAIL)};
    };
    auto remote = [](const Keys& batch, const BatchRouteHints& routes) {
        CheckSubset(batch, routes);
        return Flags{true, false};
    };
    auto flags =
        detail::ReadThrough<bool>(keys, Policy::DEFAULT, hints, local, remote);
    ASSERT_EQ(flags.size(), keys.size());
    EXPECT_TRUE(flags[0].value());
    EXPECT_TRUE(flags[1].value());
    EXPECT_FALSE(flags[2].value());
    EXPECT_EQ(flags[3].error(), ErrorCode::RPC_FAIL);
}

TEST(MixedRead, GetPreservesErrorsAndForwardsOnlyMisses) {
    auto miss = tl::unexpected(ErrorCode::OBJECT_NOT_FOUND);
    auto local = [&] {
        return Rows{GetReplicaListResponse({}, 10), miss, miss,
                    tl::unexpected(ErrorCode::RPC_FAIL)};
    };
    auto remote = [&](const Keys& batch, const BatchRouteHints& routes) {
        CheckSubset(batch, routes);
        return Rows{GetReplicaListResponse({}, 20), miss};
    };
    auto rows = detail::ReadThrough<GetReplicaListResponse>(
        keys, Policy::DEFAULT, hints, local, remote);
    ASSERT_EQ(rows.size(), keys.size());
    EXPECT_EQ(rows[0].value().lease_ttl_ms, 10u);
    EXPECT_EQ(rows[1].value().lease_ttl_ms, 20u);
    EXPECT_EQ(rows[2].error(), ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_EQ(rows[3].error(), ErrorCode::RPC_FAIL);
}

TEST(MixedRead, MalformedRepliesNeverShiftResults) {
    int calls = 0;
    auto truncated = [&](const auto&, const auto&) {
        ++calls;
        return Flags{true};
    };
    auto run = [&](const Flags& memory) {
        return detail::ReadThrough<bool>(
            keys, Policy::DEFAULT, hints, [&] { return memory; }, truncated);
    };
    auto short_memory = run({false});
    ASSERT_EQ(short_memory.size(), keys.size());
    for (const auto& item : short_memory) {
        ASSERT_FALSE(item);
        EXPECT_EQ(item.error(), ErrorCode::RPC_FAIL);
    }
    EXPECT_EQ(calls, 0);
    auto short_disk = run(Flags(4, false));
    ASSERT_EQ(short_disk.size(), keys.size());
    for (const auto& item : short_disk) {
        ASSERT_FALSE(item);
        EXPECT_EQ(item.error(), ErrorCode::RPC_FAIL);
    }
    auto mixed = run({false, true, false, true});
    ASSERT_EQ(mixed.size(), keys.size());
    EXPECT_EQ(mixed[0].error(), ErrorCode::RPC_FAIL);
    EXPECT_TRUE(mixed[1].value());
    EXPECT_EQ(mixed[2].error(), ErrorCode::RPC_FAIL);
    EXPECT_TRUE(mixed[3].value());
    EXPECT_EQ(calls, 2);
}

using namespace std::chrono_literals;
using Writes = MoonIndexClient::Results<void>;

class MixedWrite : public ::testing::Test {
   protected:
    MixedWrite() { dual.dfs_replica_num = 1; }

    ReplicateConfig dual;
    MoonIndexClient client{
        std::make_shared<moonindex::ServerRouter>(
            [](const moonindex::Member&) { return nullptr; }),
        {11, 22},
        8 << 20,
        4096,
        500};
};

struct WriteGate {
    std::promise<void> entered, resume, leaving;

    Writes operator()(const ReplicateConfig&) {
        entered.set_value();
        if (resume.get_future().wait_for(5s) != std::future_status::ready) {
            throw std::runtime_error("blocked front end timed out");
        }
        leaving.set_value();
        return Writes(1);
    }
};

TEST_F(MixedWrite, BothStartAndNeitherSuccessCanReturnEarly) {
    for (int first : {0, 1}) {
        SCOPED_TRACE(first);
        WriteGate gates[2];
        auto put = std::async(std::launch::async, [&] {
            return client.BatchPut(dual, 1, true, std::ref(gates[0]),
                                   std::ref(gates[1]));
        });
        for (auto& gate : gates) {
            EXPECT_EQ(gate.entered.get_future().wait_for(2s),
                      std::future_status::ready);
        }
        gates[first].resume.set_value();
        EXPECT_EQ(gates[first].leaving.get_future().wait_for(2s),
                  std::future_status::ready);
        EXPECT_EQ(put.wait_for(50ms), std::future_status::timeout);
        gates[1 - first].resume.set_value();
        ASSERT_EQ(put.wait_for(2s), std::future_status::ready);
        const auto result = put.get();
        ASSERT_EQ(result.size(), 1u);
        EXPECT_TRUE(result[0]);
    }
}

TEST_F(MixedWrite, MergesSuccessFailureAndTimeoutPerKey) {
    auto memory = [](const ReplicateConfig& config) {
        EXPECT_EQ(config.replica_num, 1u);
        EXPECT_EQ(config.dfs_replica_num, 0u);
        Writes result(5);
        result[2] = tl::unexpected(ErrorCode::RPC_TIMEOUT);
        result[3] = tl::unexpected(ErrorCode::TRANSFER_FAIL);
        result[4] = tl::unexpected(ErrorCode::RPC_TIMEOUT);
        return result;
    };
    auto disk = [](const ReplicateConfig& config) {
        EXPECT_EQ(config.replica_num, 0u);
        EXPECT_EQ(config.dfs_replica_num, 1u);
        Writes result(5);
        result[1] = tl::unexpected(ErrorCode::DFS_NETWORK_TIMEOUT);
        result[3] = tl::unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
        result[4] = tl::unexpected(ErrorCode::DFS_NETWORK_TIMEOUT);
        return result;
    };
    const auto result = client.BatchPut(dual, 5, true, memory, disk);
    ASSERT_EQ(result.size(), 5u);
    EXPECT_TRUE(result[0] && result[1] && result[2]);
    ASSERT_FALSE(result[3]);
    EXPECT_EQ(result[3].error(), ErrorCode::NO_AVAILABLE_HANDLE);
    ASSERT_FALSE(result[4]);
    EXPECT_EQ(result[4].error(), ErrorCode::DFS_NETWORK_TIMEOUT);
}

TEST_F(MixedWrite, ShortReplyOrExceptionInvalidatesOnlyThatTier) {
    auto partial = [](const ReplicateConfig&) {
        Writes result(2);
        result[0] = tl::unexpected(ErrorCode::TRANSFER_FAIL);
        return result;
    };
    for (bool throws : {false, true}) {
        auto broken = [throws](const ReplicateConfig&) {
            if (throws) throw std::runtime_error("tier failed");
            return Writes(1);
        };
        auto result = client.BatchPut(dual, 2, true, broken, partial);
        ASSERT_EQ(result.size(), 2u);
        ASSERT_FALSE(result[0]);
        EXPECT_EQ(result[0].error(), ErrorCode::TRANSFER_FAIL);
        EXPECT_TRUE(result[1]);
        result = client.BatchPut(dual, 2, true, partial, broken);
        ASSERT_EQ(result.size(), 2u);
        ASSERT_FALSE(result[0]);
        EXPECT_EQ(result[0].error(),
                  throws ? ErrorCode::INTERNAL_ERROR : ErrorCode::RPC_FAIL);
        EXPECT_TRUE(result[1]);
    }
}

}  // namespace
}  // namespace mooncake
