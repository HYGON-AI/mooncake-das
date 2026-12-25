#include <gtest/gtest.h>

#include <atomic>
#include <future>
#include <mutex>

#include "moonindex/discovery.h"
#include "moonindex/router.h"

namespace mooncake::moonindex {
namespace {

using namespace std::chrono_literals;
using BatchUpdate = ServiceDiscovery::Batch;
using Notify = ServiceDiscovery::Notify;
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

// Entirely in memory. A saved callback can be replayed after cancel or
// destruction, in addition to the normal ordered event stream.
class Feed {
   public:
    std::mutex mutex;
    std::condition_variable changed;
    std::optional<BatchUpdate> full{BatchUpdate{11, "[" + Row(1) + "]"}};
    std::vector<int64_t> starts;
    std::vector<Notify> callbacks;
    std::vector<Member> latest;
    std::vector<int64_t> published;
    int reads = 0;
    int cancelled = 0;
    bool reject_next = false;

    ServiceDiscovery::Source Source() {
        return {[this](const std::string& begin, const std::string& end) {
                    EXPECT_EQ(begin, prefix);
                    EXPECT_EQ(end, "/moonindex/test/servers0");
                    std::lock_guard lock(mutex);
                    ++reads;
                    changed.notify_all();
                    return full;
                },
                [this](const std::string& key, int64_t rev,
                       Notify notify) -> ServiceDiscovery::Cancel {
                    EXPECT_EQ(key, prefix);
                    std::lock_guard lock(mutex);
                    callbacks.push_back(std::move(notify));
                    starts.push_back(rev);
                    changed.notify_all();
                    if (std::exchange(reject_next, false)) return {};
                    return [this] {
                        std::lock_guard guard(mutex);
                        ++cancelled;
                        changed.notify_all();
                    };
                }};
    }

    ServiceDiscovery::Commit Commit() {
        return [this](const auto& members, int64_t rev) {
            std::lock_guard lock(mutex);
            latest = members;
            published.push_back(rev);
            changed.notify_all();
        };
    }

    template <class Check>
    bool Wait(Check check) {
        std::unique_lock lock(mutex);
        return changed.wait_for(lock, 3s, check);
    }

    Notify Watch(size_t i) {
        std::unique_lock lock(mutex);
        auto ready = [&] { return callbacks.size() > i; };
        if (!changed.wait_for(lock, 3s, ready)) {
            throw std::runtime_error("watch not registered");
        }
        return callbacks[i];
    }
};

TEST(Discovery, AtomicTransactionsOldEventsAndEmptyRange) {
    Feed feed;
    ServiceDiscovery discovery("test", feed.Source(), feed.Commit());
    discovery.Start();
    auto notify = feed.Watch(0);
    notify(BatchUpdate{12, "[" + Row(1, "DRAINING") + "," + Row(2) + "]"});
    ASSERT_TRUE(feed.Wait([&] { return feed.published.back() == 12; }));
    {
        std::lock_guard lock(feed.mutex);
        EXPECT_EQ(feed.starts.front(), 12);
        ASSERT_EQ(feed.latest.size(), 2u);
        EXPECT_EQ(feed.latest.front().state, Member::DRAINING);
        EXPECT_EQ(feed.latest.back().state, Member::READY);
    }
    notify(BatchUpdate{12, "[" + Row(3) + "]"});
    notify(BatchUpdate{9, "[" + Row(2, "") + "]"});
    notify(BatchUpdate{14, "[" + Row(1, "") + "]"});
    ASSERT_TRUE(feed.Wait([&] { return feed.published.back() == 14; }));
    {
        std::lock_guard lock(feed.mutex);
        ASSERT_EQ(feed.latest.size(), 1u);
        EXPECT_EQ(feed.latest.front().address, "127.0.0.2:50051");
        EXPECT_EQ(std::count(feed.published.begin(), feed.published.end(), 12),
                  1);
        feed.full = BatchUpdate{13, "[]"};
    }
    EXPECT_TRUE(discovery.Refresh());
    {
        std::lock_guard lock(feed.mutex);
        EXPECT_EQ(feed.published.back(), 14);
        feed.full = BatchUpdate{15, "[]"};
    }
    ASSERT_TRUE(discovery.Refresh());
    discovery.RequestStop();
    ASSERT_TRUE(discovery.WaitStopped(std::chrono::steady_clock::now() + 2s));
    EXPECT_TRUE(feed.latest.empty());
    EXPECT_EQ(feed.published.back(), 15);
}

TEST(Discovery, BrokenOrCompactedWatchResyncsAndFencesOldCallbacks) {
    Feed feed;
    Notify retired;
    {
        ServiceDiscovery discovery("test", feed.Source(), feed.Commit());
        discovery.Start();
        retired = feed.Watch(0);
        {
            std::lock_guard lock(feed.mutex);
            feed.full.reset();
        }
        retired(std::nullopt);
        ASSERT_TRUE(
            feed.Wait([&] { return feed.reads >= 3 && feed.cancelled == 1; }));
        {
            std::lock_guard lock(feed.mutex);
            EXPECT_EQ(feed.published.back(), 11);
            EXPECT_EQ(feed.latest.size(), 1u);
            // The previous cursor is no longer available. A failed
            // registration must not authorize its future callbacks.
            feed.full = BatchUpdate{50, "[" + Row(2) + "]"};
            feed.reject_next = true;
        }
        auto rejected = feed.Watch(1);
        auto current = feed.Watch(2);
        retired(BatchUpdate{500, "[" + Row(1) + "]"});
        rejected(BatchUpdate{600, "[" + Row(3) + "]"});
        current(BatchUpdate{51, "[" + Row(2, "READY", 2) + "]"});
        ASSERT_TRUE(feed.Wait([&] { return feed.published.back() == 51; }));
        {
            std::lock_guard lock(feed.mutex);
            EXPECT_EQ(feed.starts, (std::vector<int64_t>{12, 51, 51}));
            ASSERT_EQ(feed.latest.size(), 1u);
            EXPECT_EQ(feed.latest[0].weight, 2u);
            feed.full = BatchUpdate{75, "[]"};
        }
        // Reject the whole delta, including the valid deletion.
        auto invalid = "[" + Row(2, "") + "," + Row(3, "READY", 0) + "]";
        current(BatchUpdate{52, invalid});
        feed.Watch(3);
        std::lock_guard lock(feed.mutex);
        EXPECT_EQ(feed.starts.back(), 76);
        EXPECT_TRUE(feed.latest.empty());
        EXPECT_EQ(std::count(feed.published.begin(), feed.published.end(), 52),
                  0);
    }
    retired(BatchUpdate{700, "[]"});
    EXPECT_EQ(feed.cancelled, 3);
}

TEST(Discovery, PollRepairsSilentLossAndKeepsLastGoodStateOnFailure) {
    Feed feed;
    auto source = feed.Source();
    source.period = 20ms;
    feed.full.reset();
    ServiceDiscovery discovery("test", source, feed.Commit());
    discovery.Start();
    ASSERT_TRUE(feed.Wait([&] { return feed.reads >= 2; }));
    {
        std::lock_guard lock(feed.mutex);
        EXPECT_TRUE(feed.published.empty());
        feed.full = BatchUpdate{10, "[" + Row(1) + "]"};
    }
    feed.Watch(0);
    int reads;
    {
        std::lock_guard lock(feed.mutex);
        feed.full.reset();
        reads = feed.reads;
    }
    ASSERT_TRUE(feed.Wait([&] { return feed.reads >= reads + 2; }));
    {
        std::lock_guard lock(feed.mutex);
        ASSERT_EQ(feed.latest.size(), 1u);
        feed.full = BatchUpdate{20, "[]"};
    }
    ASSERT_TRUE(feed.Wait([&] { return feed.published.back() == 20; }));
    std::lock_guard lock(feed.mutex);
    EXPECT_TRUE(feed.latest.empty());
    EXPECT_EQ(feed.starts.size(), 1u);
}

TEST(Discovery, SlowRangeCannotDelayOrUndoANewerWatchRevision) {
    Feed feed;
    auto source = feed.Source();
    auto read = source.read;
    std::promise<void> blocked, release;
    auto gate = release.get_future().share();
    std::atomic<bool> pause{false};
    source.read = [&](const auto& begin, const auto& end) {
        auto result = read(begin, end);
        if (pause.exchange(false)) {
            blocked.set_value();
            gate.wait_for(4s);
        }
        return result;
    };
    ServiceDiscovery discovery("test", source, feed.Commit());
    discovery.Start();
    auto notify = feed.Watch(0);
    pause = true;
    auto slow =
        std::async(std::launch::async, [&] { return discovery.Refresh(); });
    ASSERT_EQ(blocked.get_future().wait_for(2s), std::future_status::ready);
    EXPECT_FALSE(discovery.Refresh());
    notify(BatchUpdate{25, "[" + Row(1, "") + "]"});
    EXPECT_TRUE(feed.Wait([&] { return feed.published.back() == 25; }));
    release.set_value();
    slow.get();
    std::lock_guard lock(feed.mutex);
    EXPECT_EQ(feed.published.back(), 25);
    EXPECT_TRUE(feed.latest.empty());
}

TEST(Discovery, RouterShutdownWaitsForWatchCancellation) {
    std::promise<void> cancelling, release;
    auto gate = release.get_future().share();
    std::promise<Notify> ready;
    ServiceDiscovery::Source source{
        [](auto&, auto&) { return BatchUpdate{1, "[]"}; },
        [&](const auto&, int64_t, Notify notify) {
            ready.set_value(notify);
            return [&] {
                cancelling.set_value();
                gate.wait_for(4s);
            };
        }};
    ServerRouter router([](const Member&) -> std::shared_ptr<Channel> {
        ADD_FAILURE() << "unexpected post-shutdown connection";
        return {};
    });
    router.StartWatching("test", source);
    auto subscription = ready.get_future();
    ASSERT_EQ(subscription.wait_for(2s), std::future_status::ready);
    auto notify = subscription.get();
    EXPECT_FALSE(router.Shutdown(1ms));
    EXPECT_EQ(cancelling.get_future().wait_for(2s), std::future_status::ready);
    notify(BatchUpdate{2, "[" + Row(2) + "]"});
    EXPECT_FALSE(router.Snapshot());
    release.set_value();
    EXPECT_TRUE(router.Shutdown(2s));
    notify(std::nullopt);
    EXPECT_TRUE(router.Shutdown(0ms));
}

}  // namespace
}  // namespace mooncake::moonindex
