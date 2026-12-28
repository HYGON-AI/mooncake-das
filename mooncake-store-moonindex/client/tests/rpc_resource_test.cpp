#include <gtest/gtest.h>
#include <ylt/coro_rpc/coro_rpc_server.hpp>

#include <algorithm>
#include <array>
#include <chrono>
#include <filesystem>
#include <future>
#include <iostream>
#include <thread>

#include "master_client.h"
#include "moonindex/client.h"
#include "rpc_pool.h"

namespace mooncake::moonindex {
namespace {
using namespace std::chrono_literals;
namespace fs = std::filesystem;
using Pool = RpcClientPool::ClientPool;
constexpr size_t kEpochs = 3;
using History = std::array<std::weak_ptr<Pool>, kEpochs>;

ServerEpoch Epoch(size_t index = 0) {
    return ServerEpochBytes(
        {0x550e8400e29b41d4ULL, 0xa716446655440000ULL + index});
}

// Both pools start their workers asynchronously. Measure only after every
// executor has actually serviced work, even on a large build machine.
bool Warm(coro_io::io_context_pool& pool) {
    std::vector<std::future<void>> ready;
    for (const auto& executor : pool.get_all_executor()) {
        auto signal = std::make_shared<std::promise<void>>();
        ready.push_back(signal->get_future());
        if (!executor->schedule([signal] { signal->set_value(); })) {
            return false;
        }
    }
    auto deadline = std::chrono::steady_clock::now() + 5s;
    for (auto& future : ready) {
        if (future.wait_until(deadline) != std::future_status::ready) {
            return false;
        }
    }
    return true;
}

struct Peer {
    std::atomic<int> calls{0};
    std::promise<void> blocked, resume;
    BatchExistKeyResponse Exists(const BatchExistKeyRequest& request) {
        ++calls;
        EXPECT_EQ(request.client_id, "33-44");
        if (request.keys.front() == "pause") {
            blocked.set_value();
            resume.get_future().wait_for(5s);
        }
        return {
            ErrorCode::OK, std::vector<uint8_t>(request.keys.size(), 1), {}};
    }
};

struct Sample {
    size_t fds = 0, sockets = 0, threads = 0;
    size_t pools = 0, connections = 0;

    explicit Sample(const History& history) {
        for (const auto& pool : history) {
            if (auto p = pool.lock()) {
                ++pools;
                connections += p->total_client_count();
            }
        }
        for (const auto& fd : fs::directory_iterator("/proc/self/fd")) {
            std::error_code ec;
            const auto name = fs::read_symlink(fd, ec);
            if (ec) continue;
            ++fds;
            if (name.string().starts_with("socket:")) ++sockets;
        }
        threads = std::distance(fs::directory_iterator("/proc/self/task"),
                                fs::directory_iterator{});
    }

    void Print(const char* stage, size_t live) const {
        std::cout << stage << " targets=" << live << " pools=" << pools
                  << " connections=" << connections << " fds=" << fds
                  << " sockets=" << sockets << " threads=" << threads
                  << std::endl;
    }
};

bool Released(const std::weak_ptr<Pool>& pool) {
    for (int i = 0; i < 200 && !pool.expired(); ++i) {
        std::this_thread::sleep_for(5ms);
    }
    return pool.expired();
}

TEST(RpcResources, RepeatedShutdownAndGenerationIsolation) {
    Peer peer;
    coro_rpc::coro_rpc_server server{2, 0, "127.0.0.1"};
    using Wire = MoonIndexRpcContract;
    server.register_handler<&Peer::Exists>(
        &peer, coro_rpc::func_id<&Wire::BatchExistKey>());
    ASSERT_FALSE(server.async_start().hasResult());
    const auto address = "127.0.0.1:" + std::to_string(server.port());
    const auto config = detail::MakeMasterRpcClientPoolConfig();
    ASSERT_TRUE(Warm(GetStoreRpcClientIoContextPool()));
    ASSERT_TRUE(Warm(coro_io::g_io_context_pool()));
    History history{};
    const Sample cold(history);
    // Posting a no-op does not initialize Asio's timer and resolver
    // services. Exercise real connections on all shared executors first.
    const auto warm =
        std::max(GetStoreRpcClientIoContextPool().get_all_executor().size(),
                 coro_io::g_io_context_pool().get_all_executor().size());
    {
        auto router = std::make_shared<ServerRouter>(MakeRpcChannelFactory());
        MoonIndexClient client(router, {33, 44}, 12288, 4096, 2000);
        for (size_t i = 0; i < warm; ++i) {
            router->Update({{address, Epoch(i), Member::READY}});
            ASSERT_TRUE(client.BatchExistKey({"warm"}).at(0).value());
        }
        ASSERT_TRUE(router->Shutdown(2s));
    }
    Sample baseline(history);
    for (int i = 0; i < 200 && baseline.sockets > cold.sockets; ++i) {
        std::this_thread::sleep_for(10ms);
        baseline = Sample(history);
    }
    ASSERT_LE(baseline.sockets, cold.sockets);
    baseline.Print("baseline", 0);
    constexpr int rounds = 12;
    for (int round = 0; round < rounds; ++round) {
        std::weak_ptr<Channel> observed;
        auto router = std::make_shared<ServerRouter>(
            [&, make = MakeRpcChannelFactory()](const Member& member) {
                auto channel = make(member);
                observed = channel;
                return channel;
            });
        auto lifetime = std::make_shared<int>(0);
        std::weak_ptr<int> poller = lifetime;
        router->Start("test",
                      [token = std::move(lifetime)](const auto&, const auto&) {
                          return std::nullopt;
                      });
        ASSERT_FALSE(poller.expired());
        MoonIndexClient client(router, {33, 44}, 12288, 4096, 2000);
        for (size_t i = 0; i < kEpochs; ++i) {
            const Member member{address, Epoch(warm + round * kEpochs + i),
                                Member::READY};
            auto old = observed;
            router->Update({member});
            EXPECT_TRUE(old.expired());
            if (i) {
                ASSERT_TRUE(Released(history[i - 1]));
            }
            ASSERT_FALSE(observed.expired());
            ASSERT_TRUE(client.BatchExistKey({"a"}).at(0).value());
            // This lookup must find the actual pool used by the RPC. A
            // different pool would be empty and fail the next assertion.
            auto lease = RpcPoolLease::Acquire(member, config);
            ASSERT_EQ(lease->pool()->total_client_count(), 1u);
            history[i] = lease->pool();
        }
        if (!round) Sample(history).Print("active", !observed.expired());
        ASSERT_TRUE(router->Shutdown(2s));
        EXPECT_TRUE(observed.expired());
        EXPECT_TRUE(poller.expired());
        EXPECT_FALSE(router->SelectTarget());
        EXPECT_TRUE(router->Shutdown(0ms));
        ASSERT_TRUE(Released(history.back()));
    }
    EXPECT_EQ(peer.calls.load(), warm + rounds * kEpochs);
    // Socket completion may be posted to the shared I/O executor.
    auto idle = Sample(history);
    for (int i = 0; i < 200 && (idle.sockets > baseline.sockets ||
                                idle.fds > baseline.fds);
         ++i) {
        std::this_thread::sleep_for(10ms);
        idle = Sample(history);
    }
    idle.Print("stopped", 0);
    EXPECT_EQ(idle.pools, 0u);
    EXPECT_EQ(idle.connections, 0u);
    EXPECT_LE(idle.sockets, baseline.sockets);
    EXPECT_LE(idle.threads, baseline.threads);
    EXPECT_LE(idle.fds, baseline.fds);
}

TEST(RpcResources, SharedChannelsDrainOldEpochBeforeReclaiming) {
    Peer peer;
    coro_rpc::coro_rpc_server server{2, 0, "127.0.0.1"};
    using Wire = MoonIndexRpcContract;
    server.register_handler<&Peer::Exists>(
        &peer, coro_rpc::func_id<&Wire::BatchExistKey>());
    ASSERT_FALSE(server.async_start().hasResult());
    Member member{"127.0.0.1:" + std::to_string(server.port()), Epoch(),
                  Member::READY};
    const auto config = detail::MakeMasterRpcClientPoolConfig();
    auto first = std::make_shared<ServerRouter>(MakeRpcChannelFactory());
    auto second = std::make_shared<ServerRouter>(MakeRpcChannelFactory());
    first->Update({member});
    second->Update({member});
    MoonIndexClient a(first, {33, 44}, 12288, 4096, 5000);
    MoonIndexClient b(second, {33, 44}, 12288, 4096, 5000);

    auto lease = RpcPoolLease::Acquire(member, config);
    std::weak_ptr<Pool> old = lease->pool();
    ASSERT_TRUE(a.BatchExistKey({"a"}).at(0).value());
    ASSERT_TRUE(b.BatchExistKey({"b"}).at(0).value());
    EXPECT_EQ(lease->pool()->total_client_count(), 1u);
    lease.reset();
    ASSERT_TRUE(first->Shutdown(2s));
    ASSERT_FALSE(old.expired());

    auto pending = std::async(std::launch::async,
                              [&] { return b.BatchExistKey({"pause"}); });
    ASSERT_EQ(peer.blocked.get_future().wait_for(2s),
              std::future_status::ready);
    member.epoch.back() ^= 1;
    second->Update({member});
    ASSERT_FALSE(old.expired());
    auto next = RpcPoolLease::Acquire(member, config);
    EXPECT_NE(old.lock(), next->pool());
    EXPECT_EQ(next->pool()->total_client_count(), 0u);
    peer.resume.set_value();
    ASSERT_TRUE(pending.get().at(0).value());
    EXPECT_TRUE(Released(old));
    ASSERT_TRUE(b.BatchExistKey({"new"}).at(0).value());
    EXPECT_EQ(next->pool()->total_client_count(), 1u);
    std::weak_ptr<Pool> current = next->pool();
    next.reset();
    second->Update({});
    EXPECT_TRUE(Released(current));
    EXPECT_EQ(peer.calls, 4);
}

TEST(RpcResources, DetachedReconnectDisabledAndFailedPoolReleased) {
    coro_rpc::coro_rpc_server server{1, 0, "127.0.0.1"};
    ASSERT_FALSE(server.async_start().hasResult());
    const Member member{"127.0.0.1:" + std::to_string(server.port()), Epoch(),
                        Member::READY};
    server.stop();
    auto config = detail::MakeMasterRpcClientPoolConfig();
    auto router = std::make_shared<ServerRouter>(MakeRpcChannelFactory());
    router->Update({member});
    auto lease = RpcPoolLease::Acquire(member, config);
    const auto& policy = lease->pool()->get_pool_config();
    EXPECT_EQ(policy.connect_retry_count, 0u);
    EXPECT_EQ(policy.reconnect_wait_time, 0ms);
    EXPECT_EQ(policy.host_alive_detect_duration, 0ms);
    std::weak_ptr<Pool> failed = lease->pool();
    lease.reset();
    ASSERT_FALSE(failed.expired());
    MoonIndexClient client(router, {33, 44}, 12288, 4096, 2000);
    EXPECT_FALSE(client.BatchExistKey({"offline"}).at(0));
    router->Update({});
    EXPECT_TRUE(Released(failed));
}

TEST(RpcResources, ConcurrentBorrowersShareOnlyMatchingPolicy) {
    const Member member{"127.0.0.1:50051", Epoch(), Member::READY};
    auto config = detail::MakeMasterRpcClientPoolConfig();
    auto borrow = [&] { return RpcPoolLease::Acquire(member, config); };
    auto start = std::promise<void>();
    auto gate = start.get_future().share();
    std::array<std::future<decltype(borrow())>, 8> workers;
    for (auto& worker : workers) {
        worker = std::async(std::launch::async, [&, gate] {
            gate.wait();
            return borrow();
        });
    }
    start.set_value();
    auto shared = workers[0].get();
    for (size_t i = 1; i < workers.size(); ++i) {
        EXPECT_EQ(workers[i].get(), shared);
    }
    config.client_config.request_timeout_duration += 1ms;
    EXPECT_NE(borrow()->pool(), shared->pool());
    std::weak_ptr<Pool> actual = shared->pool();
    shared.reset();
    EXPECT_TRUE(Released(actual));
}

}  // namespace
}  // namespace mooncake::moonindex
