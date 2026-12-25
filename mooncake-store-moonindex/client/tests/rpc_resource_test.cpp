#include <gtest/gtest.h>
#include <ylt/coro_rpc/coro_rpc_server.hpp>

#include <array>
#include <chrono>
#include <filesystem>
#include <future>
#include <iostream>
#include <thread>

#include "master_client.h"
#include "moonindex/client.h"

namespace mooncake::moonindex {
namespace {
using namespace std::chrono_literals;
namespace fs = std::filesystem;
using Pool = RpcClientPool::ClientPool;
constexpr size_t kEpochs = 3;
using History = std::array<std::weak_ptr<Pool>, kEpochs>;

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
    BatchExistKeyResponse Exists(const BatchExistKeyRequest& request) {
        ++calls;
        EXPECT_EQ(request.client_id, "33-44");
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

TEST(RpcResources, RepeatedShutdownAndGenerationIsolation) {
    Peer peer;
    coro_rpc::coro_rpc_server server{2, 0, "127.0.0.1"};
    using Wire = MoonIndexRpcContract;
    server.register_handler<&Peer::Exists>(
        &peer, coro_rpc::func_id<&Wire::BatchExistKey>());
    ASSERT_FALSE(server.async_start().hasResult());
    const auto address = "127.0.0.1:" + std::to_string(server.port());
    auto config = detail::MakeMasterRpcClientPoolConfig();
    config.connect_retry_count = 0;
    config.reconnect_wait_time = 0ms;
    RpcClientPool registry(GetStoreRpcClientIoContextPool(), config);
    ASSERT_TRUE(Warm(GetStoreRpcClientIoContextPool()));
    ASSERT_TRUE(Warm(coro_io::g_io_context_pool()));
    History history{};
    std::optional<Sample> warm;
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
            const auto epoch = ServerEpochBytes(
                {0x550e8400e29b41d4ULL, 0xa716446655440000ULL + i});
            ASSERT_TRUE(FormatServerEpoch(epoch));
            auto old = observed;
            router->Update({{address, epoch, Member::READY}});
            EXPECT_TRUE(old.expired());
            ASSERT_FALSE(observed.expired());
            ASSERT_TRUE(client.BatchExistKey({"a"}).at(0).value());
            // This lookup must find the actual pool used by the RPC. A
            // different pool would be empty and fail the next assertion.
            auto pool = registry.PoolForAddress(
                address, "moonindex/" + FormatServerEpoch(epoch).value());
            ASSERT_EQ(pool->total_client_count(), 1u);
            if (round) {
                EXPECT_EQ(history[i].lock(), pool);
            }
            for (size_t j = 0; j < i; ++j) EXPECT_NE(history[j].lock(), pool);
            history[i] = pool;
        }
        if (!round) Sample(history).Print("active", !observed.expired());
        ASSERT_TRUE(router->Shutdown(2s));
        EXPECT_TRUE(observed.expired());
        EXPECT_TRUE(poller.expired());
        EXPECT_FALSE(router->SelectTarget());
        EXPECT_TRUE(router->Shutdown(0ms));
        if (!round) {
            warm.emplace(history);
            warm->Print("warm", !observed.expired());
        }
    }
    EXPECT_EQ(peer.calls.load(), rounds * kEpochs);
    const Sample stopped(history);
    stopped.Print("stopped", 0);
    EXPECT_EQ(stopped.pools, kEpochs);
    EXPECT_EQ(stopped.connections, kEpochs);
    EXPECT_LE(stopped.threads, warm->threads);
    EXPECT_LE(stopped.fds, warm->fds);

    // YLT retains pools in the registry, but releases idle connections
    // after at most two sweeps. Observe the real production idle policy.
    const auto limit =
        std::chrono::steady_clock::now() + 2 * config.idle_timeout + 10s;
    auto idle = stopped;
    while (std::chrono::steady_clock::now() < limit) {
        idle = Sample(history);
        if (!idle.connections &&
            idle.sockets + 2 * kEpochs <= stopped.sockets) {
            break;
        }
        std::this_thread::sleep_for(100ms);
    }
    idle.Print("idle", 0);
    EXPECT_EQ(idle.pools, kEpochs);
    EXPECT_EQ(idle.connections, 0u);
    EXPECT_LE(idle.sockets + 2 * kEpochs, stopped.sockets);
    EXPECT_LE(idle.threads, warm->threads);
    EXPECT_LE(idle.fds, warm->fds);
}

}  // namespace
}  // namespace mooncake::moonindex
