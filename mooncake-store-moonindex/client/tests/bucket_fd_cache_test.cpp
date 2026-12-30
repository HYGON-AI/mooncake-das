#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <chrono>
#include <future>
#include <stdexcept>
#include <string>
#include <thread>

#include "bucket_fd_cache.h"
#include "bucket_fd_sweeper.h"
#include "environ.h"

namespace mooncake::moonindex {
namespace {

using namespace std::chrono_literals;
constexpr const char* kRead = "MOONCAKE_MOONINDEX_FD_READ_CAPACITY";
constexpr const char* kWrite = "MOONCAKE_MOONINDEX_FD_WRITE_CAPACITY";
constexpr const char* kIdle = "MOONCAKE_MOONINDEX_FD_IDLE_TIMEOUT_MS";
constexpr const char* kSweep = "MOONCAKE_MOONINDEX_FD_SWEEP_INTERVAL_MS";

TEST(BucketFdConfig, DefaultsIndependentOverridesAndSnapshot) {
    MapEnvironSource source;
    const Environ env(source);
    auto load = [&] { return BucketFdConfig::FromEnvironment(env); };
    const auto defaults = load();
    EXPECT_EQ(defaults.read_capacity, 65536u);
    EXPECT_EQ(defaults.write_capacity, 1024u);
    EXPECT_EQ(defaults.idle_timeout, 60s);
    EXPECT_EQ(defaults.sweep_interval, 5s);

    for (auto key : {kRead, kWrite, kIdle, kSweep}) {
        source.Set(key, "7");
        const auto config = load();
        EXPECT_EQ(config.read_capacity, key == kRead ? 7u : 65536u);
        EXPECT_EQ(config.write_capacity, key == kWrite ? 7u : 1024u);
        EXPECT_EQ(config.idle_timeout, key == kIdle ? 7ms : 60s);
        EXPECT_EQ(config.sweep_interval, key == kSweep ? 7ms : 5s);
        source.Unset(key);
    }
    source.Set(kRead, "3");
    source.Set(kWrite, "1");
    source.Set(kIdle, "7000");
    source.Set(kSweep, "2000");
    auto config = load();
    source.Set(kRead, "4");
    EXPECT_EQ(config.read_capacity, 3u);
    EXPECT_EQ(config.write_capacity, 1u);
    EXPECT_EQ(config.idle_timeout, 7s);
    EXPECT_EQ(config.sweep_interval, 2s);
    EXPECT_EQ(load().read_capacity, 4u);
}

TEST(BucketFdConfig, ExplicitInvalidValuesIdentifyTheSetting) {
    for (auto key : {kRead, kWrite, kIdle, kSweep}) {
        for (auto value : {"", " ", "0", "-1", "abc", "8ms", "1.5",
                           "4294967296", "18446744073709551616"}) {
            SCOPED_TRACE(std::string(key) + "=" + value);
            MapEnvironSource source{{key, value}};
            try {
                BucketFdConfig::FromEnvironment(Environ(source));
                FAIL() << "invalid setting accepted";
            } catch (const std::invalid_argument& error) {
                EXPECT_NE(std::string(error.what()).find(key),
                          std::string::npos);
            }
        }
    }
}

struct ManualClock {
    using time_point = std::chrono::steady_clock::time_point;
    inline static time_point current{};
    static time_point now() { return current; }
};

using Cache = BucketFdCache<int, ManualClock>;

TEST(BucketFdCache, GaugesTrackCachedEntriesOnly) {
    auto read = std::make_shared<Cache::Gauge>("reads", "read handles");
    auto write = std::make_shared<Cache::Gauge>("writes", "write handles");
    {
        Cache reads(2, 60s, read);
        Cache writes(1, 60s, write);
        EXPECT_EQ(read->value(), 0);
        EXPECT_EQ(write->value(), 0);
        Cache::OpenAttempt pending;
        EXPECT_FALSE(reads.Get("A", {}, &pending));
        EXPECT_EQ(read->value(), 0);
        auto old = reads.Get("A", std::make_shared<int>(1));
        auto current = reads.Get("B", std::make_shared<int>(2));
        writes.Get("A", std::make_shared<int>(3));
        writes.Get("C", std::make_shared<int>(4));
        EXPECT_EQ(read->value(), 2);
        EXPECT_EQ(write->value(), 1);
        reads.Invalidate("A", old);
        auto stale = reads.Get("A", std::make_shared<int>(5), &pending);
        EXPECT_TRUE(stale);
        reads.Invalidate("B", old);
        EXPECT_EQ(read->value(), 1);
        ManualClock::current += 60s;
        reads.Sweep();
        EXPECT_EQ(read->value(), 0);
        EXPECT_NE(current, nullptr);
        EXPECT_EQ(write->value(), 1);
    }
    EXPECT_EQ(write->value(), 0);
}

TEST(BucketFdCache, IndependentLruOrderAndCapacity) {
    Cache reads(3, 60s);
    Cache writes(1, 60s);
    auto insert = [](Cache& cache, const char* key) -> std::weak_ptr<int> {
        return cache.Get(key, std::make_shared<int>(1));
    };
    auto x = insert(writes, "X");
    auto a = insert(reads, "A");
    auto b = insert(reads, "B");
    auto c = insert(reads, "C");
    EXPECT_EQ(reads.Get("A"), a.lock());
    auto d = insert(reads, "D");
    EXPECT_TRUE(b.expired());
    EXPECT_FALSE(x.expired());
    auto y = insert(writes, "Y");
    EXPECT_TRUE(x.expired());
    // Inserting two more reads must evict C then A, leaving D.
    insert(reads, "E");
    EXPECT_TRUE(c.expired());
    EXPECT_FALSE(a.expired());
    insert(reads, "F");
    EXPECT_TRUE(a.expired());
    EXPECT_FALSE(d.expired());
    EXPECT_FALSE(y.expired());
}

TEST(BucketFdCache, ExactIdleBoundaryAndLateCompletion) {
    Cache reads(2, 60s);
    int opens = 0;
    auto acquire = [&] {
        auto handle = reads.Get("bucket");
        if (handle) return handle;
        return reads.Get("bucket", std::make_shared<int>(++opens));
    };
    auto& now = ManualClock::current;
    now = {};
    auto in_flight = acquire();
    for (auto t : {40s, 80s}) {
        now = ManualClock::time_point{} + t;
        EXPECT_EQ(acquire(), in_flight);
    }
    EXPECT_EQ(opens, 1);
    now += 59s;
    std::weak_ptr<int> original = in_flight;
    in_flight.reset();  // A completion does not count as another borrow.
    EXPECT_FALSE(original.expired());
    now += 1s;
    EXPECT_EQ(*acquire(), 2);
    EXPECT_TRUE(original.expired());
    now += 60s - 1ms;
    EXPECT_EQ(*acquire(), 2);
    now += 1ms;
    EXPECT_EQ(*acquire(), 2);
    now += 60s;
    EXPECT_EQ(*acquire(), 3);
    EXPECT_EQ(opens, 3);
}

TEST(BucketFdCache, RetiresExpiredTailWithoutClosingBorrowedHandles) {
    Cache cache(3, 7s);
    auto& now = ManualClock::current;
    now = {};
    auto old = cache.Get("A", std::make_shared<int>(1));
    std::weak_ptr<int> b = cache.Get("B", std::make_shared<int>(2));
    now += 1s;
    std::weak_ptr<int> c = cache.Get("C", std::make_shared<int>(3));
    now += 6s;
    EXPECT_FALSE(cache.Get("A"));
    EXPECT_TRUE(b.expired());
    EXPECT_FALSE(c.expired());
    auto fresh = cache.Get("A", std::make_shared<int>(4));
    EXPECT_EQ(*old, 1);
    EXPECT_EQ(*fresh, 4);
    old.reset();
    EXPECT_EQ(cache.Get("A"), fresh);
    now += 1s;
    EXPECT_FALSE(cache.Get("C"));
}

TEST(BucketFdCache, BothTailsExpireWithNoForegroundOperations) {
    for (bool write_first : {true, false}) {
        auto& now = ManualClock::current;
        now = {};
        Cache reads(2, 60s), writes(2, 60s);
        auto& early = write_first ? writes : reads;
        auto& late = write_first ? reads : writes;
        std::weak_ptr<int> a, b;
        for (int t = 0; t <= 80; ++t) {
            now = ManualClock::time_point{} + std::chrono::seconds(t);
            if (t == 1) a = early.Get("A", std::make_shared<int>(1));
            if (t == 20) b = late.Get("B", std::make_shared<int>(2));
            if (t % 5) continue;
            reads.Sweep();
            writes.Sweep();
            if (t >= 5) {
                EXPECT_EQ(a.expired(), t >= 65);
            }
            if (t >= 20) {
                EXPECT_EQ(b.expired(), t >= 80);
            }
        }
    }
    Cache cache(2, 7s);
    std::weak_ptr<int> a = cache.Get("A", std::make_shared<int>(1));
    for (int t = 2; t <= 8; t += 2) {
        ManualClock::current += 2s;
        cache.Sweep();
        EXPECT_EQ(a.expired(), t == 8);
    }
}

TEST(BucketFdCache, InvalidationMatchesKeyAndObjectAcrossColdOpens) {
    Cache cache(5, 60s);
    Cache::OpenAttempt late, other;
    ASSERT_FALSE(cache.Get("A", {}, &late));
    ASSERT_FALSE(cache.Get("B", {}, &other));
    auto first = cache.Get("A", std::make_shared<int>(7));
    cache.Invalidate("B", first);
    EXPECT_EQ(cache.Get("A"), first);
    cache.Invalidate("A", first);
    auto stale = std::make_shared<int>(7);
    cache.Get("A", stale, &late);
    EXPECT_FALSE(cache.Get("A"));
    auto b = cache.Get("B", std::make_shared<int>(8), &other);
    EXPECT_EQ(cache.Get("B"), b);
    auto next = cache.Get("A", std::make_shared<int>(7));
    cache.Invalidate("A", first);
    EXPECT_EQ(cache.Get("A"), next);
    {
        Cache::OpenAttempt failed;
        EXPECT_FALSE(cache.Get("C", {}, &failed));
        cache.Get("C", next);
    }
    EXPECT_EQ(cache.Get("C"), next);
}

TEST(BucketFdCache, SweepReleasesOutsideLockAndDefersBorrowedHandles) {
    Cache cache(4, 7s);
    int closes = 0;
    auto handle = [&] {
        return std::shared_ptr<int>(new int(1), [&](int* value) {
            ++closes;
            delete value;
            EXPECT_FALSE(cache.Get("removed"));
        });
    };
    cache.Get("removed", handle());
    auto borrowed = cache.Get("borrowed", handle());
    ManualClock::current += 7s;
    cache.Sweep();
    EXPECT_EQ(closes, 1);
    EXPECT_FALSE(cache.Get("borrowed"));
    EXPECT_EQ(*borrowed, 1);
    borrowed.reset();
    EXPECT_EQ(closes, 2);
}

TEST(BucketFdSweeper, GcHandoffAndSlowerGcFallback) {
    for (auto period : {10ms, 1000ms}) {
        std::promise<void> fired;
        auto ready = fired.get_future();
        std::atomic<int> calls{0};
        BucketFdSweeper sweeper(100ms, [&] {
            if (++calls == 1) fired.set_value();
        });
        sweeper.BufferGc(period);
        if (period == 10ms) {
            EXPECT_EQ(ready.wait_for(150ms), std::future_status::timeout);
            sweeper.BufferGc(10ms);
            EXPECT_EQ(calls, 1);
            sweeper.BufferGc(10ms);
            EXPECT_EQ(calls, 1);
            sweeper.BufferGc(0ms);
            for (int i = 0; i < 200 && calls < 2; ++i) {
                std::this_thread::sleep_for(5ms);
            }
            EXPECT_GE(calls, 2);
        } else {
            EXPECT_EQ(ready.wait_for(2s), std::future_status::ready);
        }
    }
}

TEST(BucketFdSweeper, ExitDrainsRunningSweepAndCancelsNextTick) {
    std::promise<void> entered, resume, stopping;
    auto gate = resume.get_future();
    std::atomic<int> calls{0};
    auto sweeper = std::make_unique<BucketFdSweeper>(10ms, [&] {
        if (++calls == 1) {
            entered.set_value();
            gate.wait_for(3s);
        }
    });
    ASSERT_EQ(entered.get_future().wait_for(2s), std::future_status::ready);
    auto stop = std::async(std::launch::async, [&] {
        stopping.set_value();
        sweeper.reset();
    });
    stopping.get_future().wait();
    EXPECT_EQ(stop.wait_for(30ms), std::future_status::timeout);
    resume.set_value();
    stop.get();
    std::this_thread::sleep_for(50ms);
    EXPECT_EQ(calls, 1);
}

TEST(BucketFdCache, ConcurrentColdOpensKeepOneHandle) {
    auto gauge = std::make_shared<Cache::Gauge>("cache", "handles");
    Cache cache(1, 60s, gauge);
    std::promise<void> start;
    auto gate = start.get_future().share();
    std::array<std::future<std::shared_ptr<int>>, 8> calls;
    std::array<std::weak_ptr<int>, 8> opened;
    for (size_t i = 0; i < calls.size(); ++i) {
        ASSERT_FALSE(cache.Get("A"));
        auto file = std::make_shared<int>(i);
        opened[i] = file;
        calls[i] = std::async(std::launch::async, [&, file] {
            gate.wait();
            return cache.Get("A", file);
        });
    }
    start.set_value();
    auto winner = calls.front().get();
    for (size_t i = 1; i < calls.size(); ++i) {
        EXPECT_EQ(calls[i].get(), winner);
    }
    EXPECT_EQ(cache.Get("A"), winner);
    EXPECT_EQ(gauge->value(), 1);
    for (size_t i = 0; i < opened.size(); ++i) {
        EXPECT_EQ(opened[i].lock(),
                  i == static_cast<size_t>(*winner) ? winner : nullptr);
    }
}

}  // namespace
}  // namespace mooncake::moonindex
