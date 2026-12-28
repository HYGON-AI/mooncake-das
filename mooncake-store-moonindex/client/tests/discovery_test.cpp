#include <gtest/gtest.h>

#include <atomic>
#include <future>
#include <stdexcept>

#include "moonindex/discovery.h"
#include "moonindex/router.h"

namespace mooncake::moonindex {
namespace {

using namespace std::chrono_literals;
using BatchUpdate = ServiceDiscovery::Batch;
constexpr char prefix[] = "/moonindex/test/servers/";

std::string Row(int id, std::string state = "READY", int weight = 1) {
    std::string key =
        prefix + std::string("127.0.0.") + std::to_string(id) + ":50051";
    std::string start = R"({"key":")" + key + R"(","value":)";
    if (state.empty()) return start + "null}";
    std::string epoch = "550e8400-e29b-41d4-a716-44665544000";
    epoch += std::to_string(id);
    return start + R"("{\"server_epoch\":\")" + epoch + R"(\",\"state\":\")" +
           state + R"(\",\"weight\":)" + std::to_string(weight) + R"(}"})";
}

TEST(Discovery, FullReadsOnlyPublishCompleteCurrentSnapshots) {
    std::optional<BatchUpdate> result;
    std::vector<Member> latest;
    int64_t revision = 0;
    ServiceDiscovery::Source source;
    EXPECT_EQ(source.period, 30s);
    source.read = [&](const std::string& begin, const std::string& end) {
        EXPECT_EQ(begin, prefix);
        EXPECT_EQ(end, "/moonindex/test/servers0");
        return result;
    };
    ServiceDiscovery discovery("test", source, [&](auto& members, auto rev) {
        latest = members;
        revision = rev;
    });
    result = BatchUpdate{11, "[" + Row(2) + "," + Row(1) + "]"};
    discovery.Start();
    ASSERT_EQ(latest.size(), 2u);
    EXPECT_EQ(latest[0].address, "127.0.0.1:50051");
    EXPECT_EQ(revision, 11);
    result.reset();
    EXPECT_FALSE(discovery.Refresh());
    auto alias = Row(2);
    alias.replace(alias.find("2:50051"), 7, "1:050051");
    auto duplicate = Row(1);
    duplicate.replace(duplicate.find("1:50051"), 1, "2");
    const std::vector<std::string> invalid{"null",
                                           "{}",
                                           Row(2, ""),
                                           Row(2, "BAD"),
                                           Row(2, "READY", 0),
                                           Row(1),
                                           duplicate,
                                           alias,
                                           R"({"key":"other","value":"1"})"};
    for (const auto& row : invalid) {
        result = BatchUpdate{12, "[" + Row(1) + "," + row + "]"};
        EXPECT_FALSE(discovery.Refresh()) << row;
    }
    result = BatchUpdate{10, "[]"};
    EXPECT_FALSE(discovery.Refresh());
    EXPECT_EQ(latest.size(), 2u);
    EXPECT_EQ(revision, 11);
    result = BatchUpdate{12, "[" + Row(2, "DRAINING", 3) + "]"};
    ASSERT_TRUE(discovery.Refresh());
    ASSERT_EQ(latest.size(), 1u);
    EXPECT_EQ(latest[0].state, Member::DRAINING);
    EXPECT_EQ(latest[0].weight, 3u);
    result = BatchUpdate{13, "[]"};
    ASSERT_TRUE(discovery.Refresh());
    EXPECT_TRUE(latest.empty());
    EXPECT_EQ(revision, 13);
}

TEST(Discovery, PeriodicReadsRecoverAfterErrorsWithoutExtraQueries) {
    std::atomic<int> reads{0};
    std::promise<void> refreshed;
    ServiceDiscovery::Source source;
    source.period = 30ms;
    source.read = [&](const auto&, const auto&) -> std::optional<BatchUpdate> {
        switch (++reads) {
            case 1:
                return BatchUpdate{1, "[" + Row(1) + "]"};
            case 2:
                return std::nullopt;
            case 3:
                throw std::runtime_error("temporary failure");
            case 4:
                return BatchUpdate{2, "[" + Row(2) + "]"};
            default:
                return std::nullopt;
        }
    };
    auto start = std::chrono::steady_clock::now();
    ServiceDiscovery discovery("test", source, [&](auto& members, auto rev) {
        ASSERT_EQ(members.size(), 1u);
        if (rev == 2) {
            EXPECT_EQ(members.front().address, "127.0.0.2:50051");
            EXPECT_GE(std::chrono::steady_clock::now() - start, 90ms);
            refreshed.set_value();
        }
    });
    discovery.Start();
    EXPECT_EQ(refreshed.get_future().wait_for(2s), std::future_status::ready);
    discovery.RequestStop();
    EXPECT_TRUE(discovery.WaitStopped(std::chrono::steady_clock::now() + 1s));
}

TEST(Discovery, ShutdownDrainsInFlightRangeWithoutPublishingIt) {
    std::promise<void> entered, resume;
    auto gate = resume.get_future().share();
    std::atomic<int> reads{0}, opened{0};
    ServiceDiscovery::Source source;
    source.period = 10ms;
    source.read = [&](const auto&, const auto&) {
        if (++reads == 1) return BatchUpdate{1, "[]"};
        entered.set_value();
        gate.wait_for(3s);
        return BatchUpdate{2, "[" + Row(1) + "]"};
    };
    ServerRouter router([&](const auto&) {
        ++opened;
        return nullptr;
    });
    router.Start("test", source);
    ASSERT_EQ(entered.get_future().wait_for(2s), std::future_status::ready);
    EXPECT_FALSE(router.Shutdown(0ms));
    resume.set_value();
    EXPECT_TRUE(router.Shutdown(2s));
    EXPECT_EQ(opened, 0);
    EXPECT_EQ(reads, 2);
    EXPECT_FALSE(router.Snapshot());
}

}  // namespace
}  // namespace mooncake::moonindex
