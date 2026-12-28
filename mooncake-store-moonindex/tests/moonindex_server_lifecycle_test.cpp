#include <async_simple/coro/SyncAwait.h>
#include <gtest/gtest.h>
#include <ylt/coro_rpc/coro_rpc_client.hpp>

#include <atomic>
#include <chrono>
#include <filesystem>
#include <functional>
#include <future>
#include <iterator>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "moonindex/allocation_lane.h"
#include "moonindex/bucket_pool.h"
#include "moonindex/rpc_contract.h"
#include "moonindex/rpc_server.h"
#include "moonindex/server_lifecycle.h"
#include "scoped_temp_dir.h"

namespace mooncake::moonindex {
namespace {

using async_simple::coro::syncAwait;
using namespace std::chrono_literals;
using Clock = ServerLifecycle::Clock;
using Stage = ServerLifecycle::Stage;
using Result = ServerLifecycle::Result;
namespace fs = std::filesystem;
constexpr auto kOk = ErrorCode::OK;
constexpr auto kUnavailable = ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
const auto kEpoch = *ParseServerEpoch("550e8400-e29b-41d4-a716-446655440000");

template <auto Method, typename Request>
auto Call(uint16_t port, const Request& request) {
    coro_rpc::coro_rpc_client client;
    auto ec = syncAwait(client.connect("127.0.0.1", std::to_string(port)));
    EXPECT_FALSE(ec) << ec.message();
    return syncAwait(client.call<Method>(request));
}

template <typename Predicate>
bool WaitFor(Predicate ready) {
    const auto deadline = Clock::now() + 3s;
    while (!ready()) {
        if (Clock::now() >= deadline) return false;
        std::this_thread::sleep_for(1ms);
    }
    return true;
}

// Use a single creator to make the two startup barriers deterministic.
// Only registration and external health signals are simulated.
struct Startup : BucketFiles {
    explicit Startup(uint32_t count = 1)
        : config{.bucket_capacity = 8192,
                 .write_lanes_per_server = count,
                 .bucket_create_concurrency = 1,
                 .object_index_shards = 16,
                 .rpc_io_threads = 2,
                 .read_pool_threads = 1,
                 .write_end_pool_threads = 1} {
        for (uint32_t i = 0; i < count; ++i) {
            owners.push_back(
                std::make_unique<AllocationLane>(pool, table, index));
            lanes.push_back(owners.back().get());
        }
    }

    ~Startup() override {
        rpc.Stop();
        for (auto* lane : lanes) lane->SealActiveBucket();
        pool.Stop();
    }

    BucketCreation Create(const BucketKey& key, uint64_t size) override {
        return CreateGuarded(key, size, [] { return true; });
    }

    BucketCreation CreateGuarded(
        const BucketKey& key, uint64_t size,
        const std::function<bool()>& can_create) override {
        EXPECT_TRUE(claimed);
        EXPECT_EQ(key.server_epoch, kEpoch);
        if (before_create) before_create(key.bucket_id);
        return files.CreateGuarded(key, size, can_create);
    }

    int Remove(const BucketFile& file,
               const std::function<bool()>& can_remove) override {
        return files.Remove(file, [&] {
            if (before_unlink) before_unlink();
            return can_remove();
        });
    }

    size_t FileCount() const {
        auto dir = root.path() / *EpochDirName(kEpoch);
        return std::distance(fs::directory_iterator(dir),
                             fs::directory_iterator{});
    }

    void ExpectPing(ErrorCode status) const {
        ASSERT_GT(rpc.port(), 0u);
        auto reply =
            Call<&MoonIndexRpcContract::Ping>(rpc.port(), PingRequest{"c"});
        ASSERT_TRUE(reply.has_value());
        EXPECT_EQ(reply->status, status);
    }

    void ExpectStopped(unsigned aborted = 1) const {
        EXPECT_EQ(rpc.GetServingState(), ServingState::STOPPED);
        EXPECT_EQ(rpc.port(), 0u);
        for (auto* lane : lanes) EXPECT_EQ(lane->ActiveBucketId(), 0u);
        EXPECT_EQ(aborts, aborted);
    }

    RpcServiceHandlers Handlers() {
        RpcServiceHandlers handlers;
        handlers.batch_put_start = [this](const RpcCallContext& ctx,
                                          const BatchPutStartRequest& req) {
            if (before_start) before_start();
            return lanes.at(ctx.lane_index)->BatchPutStart(req, ctx.deadline);
        };
        handlers.batch_put_end = [this](const RpcCallContext&,
                                        const BatchPutEndRequest& req) {
            if (before_end) before_end();
            return HandleBatchPutEnd(config, kEpoch, index, req,
                                     [this] { return lease.load(); });
        };
        return handlers;
    }

    ServerConfig config;
    ScopedTempDir root;
    PosixBucketFiles files{root.path().string()};
    std::function<void(uint32_t)> before_create;
    std::function<void()> before_unlink;
    std::function<void()> before_start;
    std::function<void()> before_end;
    std::atomic<bool> claimed{false};
    std::atomic<bool> lease{true};
    std::atomic<bool> mounted{true};
    std::atomic<unsigned> fatals{0};
    BucketPool pool{
        config,
        kEpoch,
        *this,
        {[this] { return lease.load(); }, [this] { return mounted.load(); },
         [this](BucketPool::FatalError) { ++fatals; }}};
    BucketSlabPool slabs;
    LocalBucketTable table{slabs, 8};
    ObjectIndex index{table, config.object_index_shards};
    std::vector<std::unique_ptr<AllocationLane>> owners;
    std::vector<AllocationLane*> lanes;
    RpcServer rpc{config,
                  kEpoch,
                  {"127.0.0.1", 0},
                  Handlers(),
                  {[this] { return lease.load() && !pool.Failed(); }, {}}};
    unsigned claims = 0;
    unsigned publications = 0;
    unsigned aborts = 0;
    std::vector<Stage> writes;
    std::vector<Stage> checks;
    std::function<Result(Stage)> shutdown;
    std::function<Result(Stage)> verify;
    ServerLifecycle::Hooks hooks{
        .register_state =
            [this](Stage stage, Clock::time_point) {
                EXPECT_GT(rpc.port(), 0u);
                if (stage != Stage::ClaimEpoch && stage != Stage::Ready) {
                    writes.push_back(stage);
                    return shutdown ? shutdown(stage) : Result::Confirmed;
                }
                EXPECT_EQ(rpc.GetServingState(), ServingState::STOPPED);
                if (stage == Stage::ClaimEpoch) {
                    ++claims;
                    EXPECT_TRUE(fs::is_empty(root.path()));
                    claimed = true;
                } else {
                    ++publications;
                    EXPECT_EQ(FileCount(), lanes.size() * 3);
                    for (auto* lane : lanes) {
                        EXPECT_NE(lane->ActiveBucketId(), 0u);
                    }
                }
                return Result::Confirmed;
            },
        .verify_registration =
            [this](Stage stage, Clock::time_point) {
                checks.push_back(stage);
                return verify ? verify(stage) : Result::Confirmed;
            },
        .abort_registration = [this] { ++aborts; },
        .lease_valid = [this] { return lease.load(); }};
};

TEST(ServerLifecycleTest, SlowInitialReserveAndLastRefillBlockAdmission) {
    Startup env;
    ASSERT_FALSE(env.root.path().empty());
    std::promise<void> initial, refill, allow_initial, allow_refill;
    env.before_create = [&](uint32_t id) {
        if (id == 2) {
            initial.set_value();
            EXPECT_EQ(allow_initial.get_future().wait_for(5s),
                      std::future_status::ready);
        } else if (id == 3) {
            refill.set_value();
            EXPECT_EQ(allow_refill.get_future().wait_for(5s),
                      std::future_status::ready);
        }
    };
    ServerLifecycle service(env.rpc, env.pool, env.lanes, env.hooks);
    auto starting = std::async(
        std::launch::async, [&] { return service.Start(Clock::now() + 15s); });
    ASSERT_EQ(initial.get_future().wait_for(3s), std::future_status::ready);
    EXPECT_EQ(env.FileCount(), 1u);
    EXPECT_EQ(env.table.Size(), 0u);
    env.ExpectPing(kUnavailable);
    allow_initial.set_value();

    ASSERT_EQ(refill.get_future().wait_for(3s), std::future_status::ready);
    EXPECT_EQ(env.FileCount(), 2u);
    EXPECT_EQ(env.lanes[0]->ActiveBucketId(), 1u);
    env.ExpectPing(kUnavailable);
    allow_refill.set_value();

    ASSERT_EQ(starting.get(), kOk);
    EXPECT_EQ(env.claims, 1u);
    EXPECT_EQ(env.publications, 1u);
    EXPECT_EQ(env.aborts, 0u);
    EXPECT_EQ(env.FileCount(), 3u);
    env.ExpectPing(kOk);
    EXPECT_EQ(service.Start(Clock::now() + 5s), kUnavailable);
    EXPECT_EQ(env.claims, 1u);
}

TEST(ServerLifecycleTest, BothUnknownWritesRequireOwnershipReadback) {
    Startup env(2);
    const auto deadline = Clock::now() + 5s;
    std::vector<Stage> writes, checks;
    env.hooks.register_state = [&](Stage stage, Clock::time_point end) {
        writes.push_back(stage);
        EXPECT_EQ(end, deadline);
        return Result::Unknown;
    };
    env.hooks.verify_registration = [&](Stage stage, Clock::time_point end) {
        checks.push_back(stage);
        EXPECT_EQ(end, deadline);
        env.ExpectPing(kUnavailable);
        if (stage == Stage::ClaimEpoch) {
            EXPECT_TRUE(fs::is_empty(env.root.path()));
            env.claimed = true;
        } else {
            EXPECT_EQ(env.FileCount(), 6u);
            EXPECT_EQ(env.table.Size(), 2u);
            EXPECT_NE(env.lanes[0]->ActiveBucketId(),
                      env.lanes[1]->ActiveBucketId());
        }
        return Result::Confirmed;
    };
    ServerLifecycle service(env.rpc, env.pool, env.lanes, env.hooks);
    ASSERT_EQ(service.Start(deadline), kOk);
    EXPECT_EQ(writes, (std::vector{Stage::ClaimEpoch, Stage::Ready}));
    EXPECT_EQ(checks, writes);
    env.ExpectPing(kOk);
}

TEST(ServerLifecycleTest, UnconfirmedClaimNeverCreatesAnEpochDirectory) {
    for (auto outcome : {Result::Rejected, Result::Unknown}) {
        Startup env;
        env.hooks.verify_registration = {};
        env.hooks.register_state = [&](Stage stage, Clock::time_point) {
            EXPECT_EQ(stage, Stage::ClaimEpoch);
            ++env.claims;
            return outcome;
        };
        ServerLifecycle service(env.rpc, env.pool, env.lanes, env.hooks);
        EXPECT_EQ(service.Start(Clock::now() + 5s), kUnavailable);
        env.ExpectStopped();
        EXPECT_EQ(env.claims, 1u);
        EXPECT_TRUE(fs::is_empty(env.root.path()));
        EXPECT_EQ(service.Start(Clock::now() + 5s), kUnavailable);
    }
}

TEST(ServerLifecycleTest, BadMountAfterClaimRejectsBeforeFirstFile) {
    Startup env;
    env.mounted = false;
    ServerLifecycle service(env.rpc, env.pool, env.lanes, env.hooks);
    EXPECT_EQ(service.Start(Clock::now() + 5s), kUnavailable);
    env.ExpectStopped();
    EXPECT_EQ(env.claims, 1u);
    EXPECT_EQ(env.publications, 0u);
    EXPECT_TRUE(fs::is_empty(env.root.path()));
}

TEST(ServerLifecycleTest, FailedSecondActivationNeverPublishes) {
    Startup env(2);
    auto conflict = env.table.RegisterPrecreated(2, 4096);
    ASSERT_NE(conflict, nullptr);
    ServerLifecycle service(env.rpc, env.pool, env.lanes, env.hooks);
    EXPECT_EQ(service.Start(Clock::now() + 5s), ErrorCode::INTERNAL_ERROR);
    env.ExpectStopped();
    EXPECT_EQ(env.publications, 0u);
    EXPECT_EQ(env.FileCount(), 2u);
    EXPECT_EQ(conflict->State(), LocalBucketState::PRECREATED);
    auto first = env.table.Find(1);
    ASSERT_NE(first, nullptr);
    EXPECT_EQ(first->State(), LocalBucketState::SEALED);
}

TEST(ServerLifecycleTest, UnknownPublicationAndExceptionsPreserveFiles) {
    for (bool throws : {false, true}) {
        Startup env;
        auto write = env.hooks.register_state;
        env.hooks.register_state = [&](Stage stage, Clock::time_point end) {
            auto result = write(stage, end);
            return stage == Stage::Ready ? Result::Unknown : result;
        };
        env.hooks.verify_registration = [&](Stage stage, Clock::time_point) {
            EXPECT_EQ(stage, Stage::Ready);
            env.ExpectPing(kUnavailable);
            if (throws) throw std::runtime_error("readback failed");
            return Result::Unknown;
        };
        ServerLifecycle service(env.rpc, env.pool, env.lanes, env.hooks);
        const auto rc = throws ? ErrorCode::INTERNAL_ERROR : kUnavailable;
        EXPECT_EQ(service.Start(Clock::now() + 5s), rc);
        env.ExpectStopped();
        EXPECT_EQ(env.publications, 1u);
        EXPECT_EQ(env.fatals, 1u);
        EXPECT_EQ(env.FileCount(), 3u);
    }
}

TEST(ServerLifecycleTest, RejectedReadyMayHaveLostEpochOwnership) {
    Startup env;
    auto write = env.hooks.register_state;
    env.hooks.register_state = [&](Stage stage, Clock::time_point end) {
        auto result = write(stage, end);
        return stage == Stage::Ready ? Result::Rejected : result;
    };
    ServerLifecycle service(env.rpc, env.pool, env.lanes, env.hooks);
    EXPECT_EQ(service.Start(Clock::now() + 5s), kUnavailable);
    env.ExpectStopped();
    EXPECT_TRUE(env.checks.empty());
    EXPECT_EQ(env.fatals, 1u);
    EXPECT_EQ(env.FileCount(), 3u);
}

TEST(ServerLifecycleTest, RechecksLeaseAndMountAfterReadyConfirmation) {
    for (bool lose_lease : {false, true}) {
        Startup env;
        auto write = env.hooks.register_state;
        env.hooks.register_state = [&](Stage stage, Clock::time_point end) {
            auto result = write(stage, end);
            if (stage == Stage::Ready) {
                if (lose_lease) {
                    env.lease = false;
                } else {
                    env.mounted = false;
                }
            }
            return result;
        };
        ServerLifecycle service(env.rpc, env.pool, env.lanes, env.hooks);
        EXPECT_EQ(service.Start(Clock::now() + 5s), kUnavailable);
        env.ExpectStopped();
        EXPECT_EQ(env.fatals, lose_lease ? 1u : 0u);
        EXPECT_EQ(env.FileCount(), 3u);
    }
}

TEST(ServerLifecycleTest, InvalidComponentsAndExpiredDeadlineCannotBind) {
    Startup env(2);
    auto check = [&](std::vector<AllocationLane*> lanes) {
        ServerLifecycle service(env.rpc, env.pool, lanes, env.hooks);
        EXPECT_EQ(service.Start(Clock::now() + 5s), ErrorCode::INVALID_PARAMS);
    };
    check({env.lanes[0]});
    check({env.lanes[0], nullptr});
    check({env.lanes[0], env.lanes[0]});
    Startup other;
    check({env.lanes[0], other.lanes[0]});
    ServerLifecycle service(env.rpc, env.pool, env.lanes, env.hooks);
    EXPECT_EQ(service.Start(Clock::now()), ErrorCode::DFS_NETWORK_TIMEOUT);
    EXPECT_EQ(env.rpc.port(), 0u);
    EXPECT_EQ(env.claims, 0u);
    EXPECT_EQ(env.aborts, 0u);
    EXPECT_TRUE(fs::is_empty(env.root.path()));
}

using Contract = MoonIndexRpcContract;
const BatchPutStartRequest kWrite{"c", {{"a", 16}, {"b", 16}}, 5000};
const BatchPutEndV2Request kEnd{"c", kEpoch, {{"a", 1, 0, 7}}};
const BatchPutRevokeV2Request kRevoke{"c", kEpoch, {{"b", 1, 4096}}};

TEST(ServerLifecycleTest, LastStartGetsFullGraceAndOnlySameEpochV2Runs) {
    Startup env;
    std::promise<void> entered, resume;
    env.before_start = [&] {
        entered.set_value();
        EXPECT_EQ(resume.get_future().wait_for(5s), std::future_status::ready);
        // The lifecycle owner is joining this very worker. Metrics must
        // not wait on a lock held by that join.
        const auto queues = env.rpc.MetricsSnapshot().queues;
        EXPECT_EQ(queues.write_lane_in_flight, std::vector<uint64_t>{1});
    };
    env.shutdown = [&](Stage stage) {
        if (stage == Stage::Draining) {
            EXPECT_EQ(env.rpc.GetServingState(), ServingState::READY);
            return Result::Unknown;
        }
        EXPECT_EQ(env.rpc.GetServingState(), ServingState::STOPPED);
        EXPECT_EQ(env.FileCount(), 1u);
        EXPECT_EQ(env.lanes[0]->ActiveBucketId(), 0u);
        return Result::Confirmed;
    };
    ServerLifecycle service(env.rpc, env.pool, env.lanes, env.hooks);
    ASSERT_EQ(service.Start(Clock::now() + 5s), kOk);
    const auto port = env.rpc.port();
    auto active = std::async(std::launch::async, [port] {
        return Call<&Contract::BatchPutStart>(port, kWrite);
    });
    ASSERT_EQ(entered.get_future().wait_for(3s), std::future_status::ready);
    auto stop = std::async(std::launch::async, [&] {
        return service.Stop(Clock::now() + 10s, 500ms);
    });
    ASSERT_TRUE(WaitFor(
        [&] { return env.rpc.GetServingState() == ServingState::DRAINING; }));
    auto denied = Call<&Contract::BatchPutStart>(port, kWrite);
    ASSERT_TRUE(denied.has_value());
    EXPECT_EQ(denied->status, kUnavailable);
    auto get = Call<&Contract::BatchGetReplicaList>(
        port, BatchGetReplicaListRequest{"c", {"a"}, 0});
    ASSERT_TRUE(get.has_value());
    EXPECT_EQ(get->status, kUnavailable);
    auto exist = Call<&Contract::BatchExistKey>(
        port, BatchExistKeyRequest{"c", {"a"}, 0});
    ASSERT_TRUE(exist.has_value());
    EXPECT_EQ(exist->status, kUnavailable);
    const auto stats = env.rpc.MetricsSnapshot();
    for (auto method :
         {RpcMethod::kBatchGetReplicaList, RpcMethod::kBatchExistKey}) {
        EXPECT_EQ(stats.Method(method).accepted_total, 0u);
        EXPECT_EQ(stats.Method(method).rejected_unavailable_total, 1u);
    }

    // Keep this Start in flight longer than the entire grace period.
    EXPECT_EQ(stop.wait_for(550ms), std::future_status::timeout);
    resume.set_value();
    auto start = active.get();
    ASSERT_TRUE(start.has_value());
    ASSERT_EQ(start->status, kOk);
    ASSERT_EQ(start->allocated_items.size(), 2u);
    // All queues may now be empty while the client writes its data.
    EXPECT_EQ(stop.wait_for(20ms), std::future_status::timeout);
    auto foreign = kEnd;
    ++foreign.server_epoch[0];
    auto bad = Call<&Contract::BatchPutEndV2>(port, foreign);
    ASSERT_TRUE(bad.has_value());
    EXPECT_EQ(bad->status, ErrorCode::INVALID_WRITE);
    auto end = Call<&Contract::BatchPutEndV2>(port, kEnd);
    auto revoke = Call<&Contract::BatchPutRevokeV2>(port, kRevoke);
    ASSERT_TRUE(end.has_value() && revoke.has_value());
    EXPECT_EQ(end->key_status, std::vector<ErrorCode>{kOk});
    EXPECT_EQ(revoke->key_status, std::vector<ErrorCode>{kOk});
    EXPECT_EQ(stop.get(), kOk);
    env.ExpectStopped(0);
    EXPECT_TRUE(env.index.Exists("a"));
    EXPECT_FALSE(env.index.Exists("b"));
    EXPECT_EQ(service.Stop(Clock::now() + 5s, 0ms), kOk);
    const std::vector order{Stage::Draining, Stage::Unregister, Stage::Revoke};
    EXPECT_EQ(env.writes, order);
    EXPECT_EQ(env.checks, (std::vector{Stage::Draining, Stage::Draining}));
}

TEST(ServerLifecycleTest, DrainsRunningAndQueuedTerminalsBeforeSealing) {
    Startup env;
    std::promise<void> entered, resume;
    unsigned calls = 0;
    env.before_end = [&] {
        if (++calls == 1) {
            entered.set_value();
            EXPECT_EQ(resume.get_future().wait_for(5s),
                      std::future_status::ready);
        }
        EXPECT_EQ(env.lanes[0]->ActiveBucketId(), 1u);
        EXPECT_EQ(env.rpc.MetricsSnapshot().queues.write_end_in_flight, 1u);
    };
    ServerLifecycle service(env.rpc, env.pool, env.lanes, env.hooks);
    ASSERT_EQ(service.Start(Clock::now() + 5s), kOk);
    ASSERT_EQ(env.lanes[0]->BatchPutStart(kWrite).allocated_items.size(), 2u);
    const auto port = env.rpc.port();
    auto end = std::async(std::launch::async, [port] {
        return Call<&Contract::BatchPutEndV2>(port, kEnd);
    });
    ASSERT_EQ(entered.get_future().wait_for(3s), std::future_status::ready);
    auto revoke = std::async(std::launch::async, [port] {
        return Call<&Contract::BatchPutRevokeV2>(port, kRevoke);
    });
    ASSERT_TRUE(WaitFor([&] {
        return env.rpc.MetricsSnapshot().queues.write_end_queue_depth == 1;
    }));
    auto stop = std::async(std::launch::async, [&] {
        return service.Stop(Clock::now() + 5s, 0ms);
    });
    ASSERT_TRUE(WaitFor(
        [&] { return env.rpc.GetServingState() == ServingState::DRAINING; }));
    EXPECT_EQ(stop.wait_for(20ms), std::future_status::timeout);
    resume.set_value();
    EXPECT_EQ(stop.get(), kOk);
    EXPECT_EQ(calls, 2u);
    EXPECT_TRUE(env.index.Exists("a"));
    EXPECT_FALSE(env.index.Exists("b"));
    auto committed = end.get();
    auto revoked = revoke.get();
    ASSERT_TRUE(committed.has_value() && revoked.has_value());
    EXPECT_EQ(committed->key_status, std::vector<ErrorCode>{kOk});
    EXPECT_EQ(revoked->key_status, std::vector<ErrorCode>{kOk});
}

TEST(ServerLifecycleTest, UnconfirmedDrainNeverUnlinksOrUnregisters) {
    for (auto outcome : {Result::Rejected, Result::Unknown}) {
        Startup env;
        env.shutdown = [=](Stage) { return outcome; };
        env.verify = [](Stage) { return Result::Unknown; };
        ServerLifecycle service(env.rpc, env.pool, env.lanes, env.hooks);
        ASSERT_EQ(service.Start(Clock::now() + 5s), kOk);
        EXPECT_EQ(service.Stop(Clock::now() + 5s, 0ms), kUnavailable);
        EXPECT_EQ(service.Stop(Clock::now() + 5s, 0ms), kUnavailable);
        env.ExpectStopped();
        EXPECT_EQ(env.FileCount(), 3u);
        EXPECT_EQ(env.writes, std::vector{Stage::Draining});
        EXPECT_EQ(env.checks.size(), outcome == Result::Unknown ? 1u : 0u);
    }
}

TEST(ServerLifecycleTest, LossDuringGraceEndsWindowAndPreservesFiles) {
    Startup env;
    ServerLifecycle service(env.rpc, env.pool, env.lanes, env.hooks);
    ASSERT_EQ(service.Start(Clock::now() + 5s), kOk);
    auto stop = std::async(std::launch::async, [&] {
        return service.Stop(Clock::now() + 10s, 5s);
    });
    ASSERT_TRUE(WaitFor(
        [&] { return env.rpc.GetServingState() == ServingState::DRAINING; }));
    env.lease = false;
    EXPECT_EQ(stop.wait_for(2s), std::future_status::ready);
    EXPECT_EQ(stop.get(), kUnavailable);
    env.ExpectStopped();
    EXPECT_EQ(env.writes, std::vector{Stage::Draining});
    EXPECT_TRUE(env.checks.empty());
    EXPECT_EQ(env.FileCount(), 3u);
    EXPECT_EQ(env.fatals, 1u);
}

TEST(ServerLifecycleTest, RechecksOwnershipAndLeaseBeforeCleanup) {
    for (bool during_unlink : {false, true}) {
        Startup env;
        if (during_unlink) {
            env.before_unlink = [&] { env.pool.NotifyLeaseLost(); };
        } else {
            env.verify = [](Stage) { return Result::Rejected; };
        }
        ServerLifecycle service(env.rpc, env.pool, env.lanes, env.hooks);
        ASSERT_EQ(service.Start(Clock::now() + 5s), kOk);
        EXPECT_EQ(service.Stop(Clock::now() + 5s, 0ms), kUnavailable);
        env.ExpectStopped();
        EXPECT_EQ(env.writes, std::vector{Stage::Draining});
        EXPECT_EQ(env.FileCount(), 3u);
    }
}

TEST(ServerLifecycleTest, UncertainDeleteOrLeaseExpirySkipsRevocation) {
    for (bool expired : {false, true}) {
        Startup env;
        env.shutdown = [&](Stage step) {
            if (step != Stage::Unregister) return Result::Confirmed;
            if (!expired) return Result::Unknown;
            env.lease = false;
            return Result::Confirmed;
        };
        env.verify = [](Stage step) {
            return step == Stage::Draining ? Result::Confirmed
                                           : Result::Unknown;
        };
        ServerLifecycle service(env.rpc, env.pool, env.lanes, env.hooks);
        ASSERT_EQ(service.Start(Clock::now() + 5s), kOk);
        EXPECT_EQ(service.Stop(Clock::now() + 5s, 0ms), kUnavailable);
        env.ExpectStopped();
        EXPECT_EQ(env.writes,
                  (std::vector{Stage::Draining, Stage::Unregister}));
        EXPECT_EQ(env.FileCount(), 1u);
    }
}

TEST(ServerLifecycleTest, LeaseAlreadyLostOrRegistrationThrowsStopsOnce) {
    for (bool throws : {false, true}) {
        Startup env;
        env.shutdown = [](Stage) -> Result {
            throw std::runtime_error("lost registration reply");
        };
        ServerLifecycle service(env.rpc, env.pool, env.lanes, env.hooks);
        ASSERT_EQ(service.Start(Clock::now() + 5s), kOk);
        if (!throws) env.lease = false;
        const auto rc = throws ? ErrorCode::INTERNAL_ERROR : kUnavailable;
        EXPECT_EQ(service.Stop(Clock::now() + 5s, 0ms), rc);
        env.ExpectStopped();
        EXPECT_EQ(env.writes.size(), throws ? 1u : 0u);
        EXPECT_EQ(env.FileCount(), 3u);
    }
}

}  // namespace
}  // namespace mooncake::moonindex
