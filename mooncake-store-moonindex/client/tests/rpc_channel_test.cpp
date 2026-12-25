#include <gtest/gtest.h>
#include <ylt/coro_rpc/coro_rpc_server.hpp>

#include <atomic>
#include <chrono>
#include <future>
#include <iostream>
#include <memory>
#include <mutex>

#include "master_client.h"
#include "moonindex/client.h"
#include <rpc_service.h>
#include "test_location.h"
#include "thread_pool.h"
#include "storage/distributed/distributed_storage_backend.h"

namespace mooncake::moonindex {
namespace {

using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
using E = mooncake::ErrorCode;
using Wire = MoonIndexRpcService;

constexpr char kFile[] = "550e8400-e29b-41d4-a716-446655440000";
constexpr UUID kOwner{0x550e8400e29b41d4ULL, 0xa716446655440000ULL};
constexpr UUID kWriter{11, 22};
constexpr UUID kReader{33, 44};
constexpr auto kDfs = ReplicaType::DFS;
constexpr uint64_t kCrc = 3808858755ULL;
const Keys kWrites{"a", "a", "old", "c"};
const Keys kReads{"a", "c", "a"};

ReplicateConfig DfsConfig() {
    ReplicateConfig config;
    config.replica_num = 0;
    config.dfs_replica_num = 1;
    return config;
}

// Independent handlers, registered under the client's method IDs. Reads
// model the M01 snapshot after a is published and c is revoked.
class MockServer {
   public:
    enum Mode {
        Normal,
        Hints,
        Partial,
        Busy,
        Full,
        DelayedEnd,
        DelayedRevoke,
        DelayedFeedback,
        DelayedStart,
        BadVerify,
        MissingGeneration,
        BadEpoch,
        MixedEpochs,
        BadOffset,
        BadTtl,
        Short,
        Delayed,
        ZeroChecksum
    };

    struct Record {
        int ends = 0, revokes = 0, feedback = 0, applied = 0, checked = 0;
        std::vector<ObjectMetaV2> published;
        std::vector<RevokeObjectMetaV2> revoked;
        Reports reports;
    };
    std::mutex mutex;
    Record record;
    Record Calls() {
        std::lock_guard lock(mutex);
        return record;
    }

    UUID owner = kOwner;
    std::atomic<uint64_t> current{101};
    std::atomic<Mode> mode{Normal};
    std::atomic<int> starts{0}, gets{0}, exists{0};
    std::atomic<int> default_gets{0}, default_exists{0};
    std::atomic<int> classic{0};
    std::promise<void> entered;
    std::promise<void> resume;
    std::shared_future<void> released = resume.get_future().share();
    coro_rpc::coro_rpc_server server{2, 0, "127.0.0.1"};

    bool Start() {
        // Catch accidental fallback to the existing Master method IDs.
        using Master = WrappedMasterService;
        server.register_handler<&MockServer::ClassicEnd>(
            this, coro_rpc::func_id<&Master::BatchPutEnd>());
        server.register_handler<&MockServer::ClassicRevoke>(
            this, coro_rpc::func_id<&Master::BatchPutRevoke>());
        server.register_handler<&MockServer::LegacyReport>(
            this, coro_rpc::func_id<&Master::BatchInvalidateDfsBuckets>());
        server.register_handler<&MockServer::End>(
            this, coro_rpc::func_id<&Wire::BatchPutEndV2>());
        server.register_handler<&MockServer::Revoke>(
            this, coro_rpc::func_id<&Wire::BatchPutRevokeV2>());
        const auto feedback =
            coro_rpc::func_id<&Wire::BatchInvalidateDfsBucketsV2>();
        server.register_handler<&MockServer::Missing>(this, feedback);
        server.register_handler<&MockServer::Reserve>(
            this, coro_rpc::func_id<&Wire::BatchPutStart>());
        server.register_handler<&MockServer::Lookup>(
            this, coro_rpc::func_id<&Wire::BatchGetReplicaListWithPolicy>());
        server.register_handler<&MockServer::Contains>(
            this, coro_rpc::func_id<&Wire::BatchExistKeyWithPolicy>());
        server.register_handler<&MockServer::DefaultGet>(
            this, coro_rpc::func_id<&Wire::BatchGetReplicaList>());
        server.register_handler<&MockServer::DefaultExist>(
            this, coro_rpc::func_id<&Wire::BatchExistKey>());
        return !server.async_start().hasResult();
    }

    Batch<void> ClassicEnd(const UUID&, const std::vector<ObjectMeta>&,
                           ReplicaType, const std::string&, const UUID&) {
        ++classic;
        return {};
    }

    Batch<void> ClassicRevoke(const UUID&, const Keys&, ReplicaType,
                              const std::string&, const UUID&) {
        ++classic;
        return {};
    }

    Batch<void> LegacyReport(const UUID&, const Reports&, const std::string&) {
        ++classic;
        return {};
    }

    Member Ready() {
        return {"127.0.0.1:" + std::to_string(server.port()),
                ServerEpochBytes(owner), Member::READY};
    }

    Batch<Replicas> Reserve(const UUID& client, const Keys& keys,
                            const std::vector<uint64_t>& totals,
                            const ReplicateConfig& config,
                            const std::string& tenant) {
        ++starts;
        EXPECT_EQ(client, kWriter);
        EXPECT_EQ(keys, kWrites);
        EXPECT_EQ(totals, (std::vector<uint64_t>{9, 9, 1, 4097}));
        EXPECT_EQ(tenant, "default");
        EXPECT_EQ(config.dfs_replica_num, 1u);
        EXPECT_EQ(config.replica_num, 0u);
        EXPECT_EQ(config.nof_replica_num, 0u);
        const auto fault = mode.load();
        if (fault == DelayedStart) {
            entered.set_value();
            released.wait_for(3s);
        }
        if (fault == Hints) {
            EXPECT_EQ(config.group_ids, kWrites);
            EXPECT_EQ(config.session_ids.value_or(Keys{}), kWrites);
        }
        if (fault == Full) {
            auto full = tl::make_unexpected(E::NO_AVAILABLE_HANDLE);
            return Batch<Replicas>(keys.size(), full);
        }
        constexpr auto pending = ReplicaStatus::PROCESSING;
        auto a = test::Location(kFile, 7, 0, 9, pending, kOwner,
                                fault == MissingGeneration ? 0 : 101);
        auto c = test::Location(kFile, 7, 4096, 4097, pending, kOwner, 102);
        auto& desc = c[0].get_dfs_descriptor();
        if (fault == BadOffset) desc.offset = 8192;
        if (fault == BadEpoch) desc.master_epoch = UUID{};
        if (fault == MixedEpochs) {
            desc.file_path.back() = '1';
            desc.master_epoch = UUID{kOwner.first, kOwner.second + 1};
        }
        Batch<Replicas> result{a, tl::make_unexpected(E::REPLICA_IS_NOT_READY),
                               tl::make_unexpected(E::OBJECT_ALREADY_EXISTS),
                               c};
        if (fault == Partial) {
            result[3] = tl::make_unexpected(E::UNAVAILABLE_IN_CURRENT_STATUS);
        }
        return result;
    }

    Batch<void> End(const UUID& client, const std::vector<ObjectMetaV2>& items,
                    ReplicaType type, const std::string& tenant,
                    const UUID& epoch) {
        EXPECT_EQ(client, kWriter);
        EXPECT_EQ(type, ReplicaType::DFS);
        EXPECT_EQ(tenant, "default");
        EXPECT_EQ(epoch, owner);
        Batch<void> reply(items.size());
        {
            std::lock_guard lock(mutex);
            ++record.ends;
            record.published = items;
            for (size_t i = 0; i < items.size(); ++i) {
                const auto& item = items[i];
                if (item.key == "a" && item.dfs_generation != current) {
                    reply[i] = tl::make_unexpected(E::INVALID_WRITE);
                } else {
                    ++record.applied;
                }
            }
        }
        if (mode == DelayedEnd) {
            entered.set_value();
            released.wait_for(3s);
        }
        if (mode == Short && !reply.empty()) reply.pop_back();
        return reply;
    }

    Batch<void> Revoke(const UUID& client,
                       const std::vector<RevokeObjectMetaV2>& items,
                       ReplicaType type, const std::string& tenant,
                       const UUID& epoch) {
        EXPECT_EQ(client, kWriter);
        EXPECT_EQ(type, ReplicaType::DFS);
        EXPECT_EQ(tenant, "default");
        EXPECT_EQ(epoch, owner);
        std::unique_lock lock(mutex);
        ++record.revokes;
        record.revoked = items;
        Batch<void> reply(items.size());
        for (size_t i = 0; i < items.size(); ++i) {
            if (items[i].key == "a" && items[i].dfs_generation != current) {
                reply[i] = tl::make_unexpected(E::INVALID_WRITE);
            }
        }
        lock.unlock();
        if (mode == DelayedRevoke) released.wait_for(3s);
        return reply;
    }

    Batch<Verify> Missing(const UUID& client, const Reports& reports,
                          const std::string& tenant, const UUID& epoch) {
        EXPECT_EQ(client, kReader);
        EXPECT_EQ(tenant, "default");
        std::unique_lock lock(mutex);
        ++record.feedback;
        record.reports = reports;
        if (epoch != owner) {
            return Batch<Verify>(reports.size(), Verify::VERIFY_UNAVAILABLE);
        }
        Batch<Verify> reply;
        for (const auto& report : reports) {
            if (report.bucket_id <= 0) {
                reply.emplace_back(tl::make_unexpected(E::INVALID_PARAMS));
                continue;
            }
            ++record.checked;
            switch (report.bucket_id) {
                case 7:
                    reply.emplace_back(Verify::MARKED_CLEANING);
                    break;
                case 8:
                    reply.emplace_back(Verify::ALREADY_CLEANING_OR_DELETED);
                    break;
                case 9:
                    reply.emplace_back(Verify::STILL_EXISTS_ON_DFS);
                    break;
                default:
                    reply.emplace_back(Verify::VERIFY_UNAVAILABLE);
            }
        }
        lock.unlock();
        if (mode == DelayedFeedback) released.wait_for(3s);
        if (mode == BadVerify) reply.at(0) = static_cast<Verify>(99);
        if (mode == Short && !reply.empty()) reply.pop_back();
        return reply;
    }

    Batch<QueryResponse> Lookup(const Keys& keys, const std::string& tenant,
                                uint8_t policy) {
        ++gets;
        EXPECT_EQ(keys, kReads);
        EXPECT_EQ(tenant, "default");
        EXPECT_EQ(policy, 2);
        const auto fault = mode.load();
        QueryResponse hit{test::Location(kFile, 7, 0, 9,
                                         ReplicaStatus::COMPLETE, kOwner, 101),
                          fault == BadTtl ? 0ULL : 25000ULL,
                          fault == ZeroChecksum ? 0ULL : kCrc};
        hit.resolved_tenant_id = tenant;
        Batch<QueryResponse> result{
            hit, tl::make_unexpected(E::OBJECT_NOT_FOUND), hit};
        if (fault == Short) result.pop_back();
        return result;
    }

    Batch<bool> Contains(const Keys& keys, const std::string& tenant,
                         uint8_t policy) {
        ++exists;
        EXPECT_EQ(keys, kReads);
        EXPECT_EQ(tenant, "default");
        EXPECT_EQ(policy, 2);
        switch (mode.load()) {
            case Busy:
                return Batch<bool>(
                    keys.size(),
                    tl::make_unexpected(E::UNAVAILABLE_IN_CURRENT_STATUS));
            case Delayed:
                entered.set_value();
                released.wait_for(3s);
                break;
            case Short:
                return {true};
            case Partial:
                return {true, tl::make_unexpected(E::RPC_TIMEOUT), false};
            default:
                break;
        }
        return {true, false, true};
    }

    Batch<QueryResponse> DefaultGet(const Keys& keys,
                                    const std::string& tenant) {
        ++default_gets;
        EXPECT_EQ(tenant, "default");
        return Batch<QueryResponse>(keys.size(),
                                    tl::make_unexpected(E::OBJECT_NOT_FOUND));
    }

    Batch<bool> DefaultExist(const Keys& keys, const std::string& tenant) {
        ++default_exists;
        EXPECT_EQ(tenant, "default");
        return Batch<bool>(keys.size(), false);
    }
};

class RpcChannelTest : public ::testing::Test {
   protected:
    MockServer server;
    ServerRouter::Factory factory = MakeRpcChannelFactory();
    std::shared_ptr<ServerRouter> router =
        std::make_shared<ServerRouter>(factory);
    MoonIndexClient writer{router, kWriter, 12288, 4096, 2000};
    MoonIndexClient reader{router, kReader, 12288, 4096, 2000};

    void SetUp() override {
        ASSERT_TRUE(server.Start());
        router->Update({server.Ready()});
    }

    void TearDown() override { EXPECT_EQ(server.classic.load(), 0); }

    auto Reserve() {
        return writer.BatchPutStart(kWrites, {{3, 6}, {9}, {1}, {4096, 1}},
                                    DfsConfig());
    }

    auto Lookup() { return reader.BatchGetReplicaList(kReads, "default"); }

    auto Exists() { return reader.BatchExistKey(kReads); }
};

TEST_F(RpcChannelTest, M01OrderedStartGetExist) {
    auto items = Reserve();
    ASSERT_EQ(items.size(), 4u);
    ASSERT_TRUE(items[0]);
    ASSERT_TRUE(items[3]);
    ASSERT_FALSE(items[1]);
    ASSERT_FALSE(items[2]);
    EXPECT_EQ(items[1].error(), E::REPLICA_IS_NOT_READY);
    EXPECT_EQ(items[2].error(), E::OBJECT_ALREADY_EXISTS);
    const auto& a = items[0]->at(0).get_dfs_descriptor();
    const auto& c = items[3]->at(0).get_dfs_descriptor();
    EXPECT_EQ(a.MasterEpoch(), kOwner);
    EXPECT_EQ(a.AllocationGeneration(), 101u);
    EXPECT_EQ(a.shard_idx, 7);
    EXPECT_EQ(a.offset, 0u);
    EXPECT_EQ(c.MasterEpoch(), kOwner);
    EXPECT_EQ(c.AllocationGeneration(), 102u);
    EXPECT_EQ(c.offset, 4096u);
    EXPECT_EQ(c.aligned_size, 8192u);

    auto read = Lookup();
    ASSERT_EQ(read.size(), 3u);
    ASSERT_FALSE(read[1]);
    EXPECT_EQ(read[1].error(), E::OBJECT_NOT_FOUND);
    for (size_t i : {0, 2}) {
        ASSERT_TRUE(read[i]);
        EXPECT_EQ(read[i]->lease_ttl_ms, 25000u);
        EXPECT_EQ(read[i]->object_checksum, kCrc);
        EXPECT_EQ(read[i]->resolved_tenant_id.value(), "default");
        const auto& desc = read[i]->replicas.at(0).get_dfs_descriptor();
        EXPECT_EQ(desc.MasterEpoch(), kOwner);
        EXPECT_EQ(desc.AllocationGeneration(), 101u);
        EXPECT_EQ(desc.file_path, kFile);
    }
    auto hits = Exists();
    ASSERT_EQ(hits.size(), 3u);
    EXPECT_TRUE(hits[0].value());
    EXPECT_FALSE(hits[1].value());
    EXPECT_TRUE(hits[2].value());
    EXPECT_EQ(server.starts.load(), 1);
    EXPECT_EQ(server.gets.load(), 1);
    EXPECT_EQ(server.exists.load(), 1);
}

TEST_F(RpcChannelTest, DefaultReadUsesTwoArguments) {
    auto channel = factory(server.Ready());
    const auto deadline = Clock::now() + 2s;
    auto get = channel->BatchGetReplicaList(deadline, kReads, "default",
                                            ReadSourcePolicy::DEFAULT);
    auto exist = channel->BatchExistKey(deadline, kReads, "default",
                                        ReadSourcePolicy::DEFAULT);
    ASSERT_TRUE(get);
    ASSERT_TRUE(exist);
    EXPECT_EQ(get->at(0).error(), E::OBJECT_NOT_FOUND);
    EXPECT_FALSE(exist->at(0).value());
    EXPECT_EQ(server.default_gets.load(), 1);
    EXPECT_EQ(server.default_exists.load(), 1);
    EXPECT_EQ(server.gets.load() + server.exists.load(), 0);
}

TEST_F(RpcChannelTest, PerKeyHintsAndActualOwnerSurviveTheRoundTrip) {
    auto stale = server.Ready();
    stale.epoch.back() ^= 1;
    router->Update({stale});
    server.mode = MockServer::Hints;
    auto config = DfsConfig();
    config.group_ids = kWrites;
    config.session_ids = kWrites;
    const std::vector<std::vector<uint64_t>> sizes{{9}, {9}, {1}, {4097}};
    auto reply = writer.BatchPutStart(kWrites, sizes, config);
    ASSERT_TRUE(reply.at(0));
    const auto& desc = reply.at(0)->at(0).get_dfs_descriptor();
    EXPECT_EQ(desc.MasterEpoch(), kOwner);
    EXPECT_EQ(desc.file_path, kFile);
    EXPECT_EQ(server.starts.load(), 1);
    auto end = writer.BatchPutEndV2({{"a", kCrc, 101}}, kDfs, kOwner);
    EXPECT_TRUE(end.at(0));
    EXPECT_EQ(server.Calls().ends, 1);
}

TEST_F(RpcChannelTest, RejectsInvalidInputsWithoutSending) {
    EXPECT_TRUE(reader.BatchExistKey({}).empty());
    EXPECT_TRUE(reader.BatchGetReplicaList({}, "default").empty());
    EXPECT_TRUE(writer.BatchPutStart({}, {}, DfsConfig()).empty());
    auto bad = writer.BatchPutStart({"a"}, {{UINT64_MAX, 1}}, DfsConfig());
    EXPECT_EQ(bad.at(0).error(), E::INVALID_PARAMS);
    auto tenant = reader.BatchGetReplicaList(kReads, "other");
    EXPECT_EQ(tenant.at(0).error(), E::INVALID_PARAMS);
    auto channel = factory(server.Ready());
    auto expired = channel->BatchExistKey(Clock::now() - 1s, kReads, "default",
                                          ReadSourcePolicy::DFS_ONLY);
    ASSERT_FALSE(expired);
    EXPECT_EQ(expired.error(), RpcFailure::Deadline);
    EXPECT_EQ(server.starts.load() + server.gets.load() + server.exists.load(),
              0);
}

TEST_F(RpcChannelTest, BadReplyFailsWholeTargetWithoutEviction) {
    for (auto mode : {MockServer::MissingGeneration, MockServer::BadEpoch,
                      MockServer::MixedEpochs, MockServer::BadOffset}) {
        server.mode = mode;
        for (const auto& item : Reserve()) {
            ASSERT_FALSE(item);
            EXPECT_EQ(item.error(), E::RPC_FAIL);
        }
    }
    for (auto mode : {MockServer::BadTtl, MockServer::Short}) {
        server.mode = mode;
        EXPECT_EQ(Lookup().at(0).error(), E::RPC_FAIL);
    }
    EXPECT_EQ(Exists().at(0).error(), E::RPC_FAIL);
    server.mode = MockServer::ZeroChecksum;
    auto reply = Lookup();
    ASSERT_TRUE(reply.at(0));
    EXPECT_EQ(reply[0]->object_checksum, 0u);
    EXPECT_EQ(server.starts.load(), 4);
}

TEST_F(RpcChannelTest, OnlyWholeTargetUnavailableTriggersExclusion) {
    server.mode = MockServer::Partial;
    auto items = Reserve();
    EXPECT_TRUE(items.at(0));
    EXPECT_EQ(items.at(3).error(), E::UNAVAILABLE_IN_CURRENT_STATUS);
    auto hits = Exists();
    EXPECT_TRUE(hits.at(0).value());
    EXPECT_EQ(hits.at(1).error(), E::RPC_TIMEOUT);
    EXPECT_FALSE(hits.at(2).value());
    server.mode = MockServer::Normal;
    auto pending = Reserve();
    ASSERT_TRUE(pending.at(0));
    ASSERT_TRUE(pending.at(3));
    server.mode = MockServer::Full;
    EXPECT_EQ(Reserve().at(0).error(), E::NO_AVAILABLE_HANDLE);
    EXPECT_TRUE(Lookup().at(0));
    EXPECT_TRUE(writer.BatchPutEndV2({{"a", kCrc, 101}}, kDfs, kOwner).at(0));
    EXPECT_TRUE(writer.BatchPutRevokeV2({{"c", 102}}, kDfs, kOwner).at(0));
    EXPECT_EQ(server.Calls().ends, 1);
    EXPECT_EQ(server.Calls().revokes, 1);
    server.mode = MockServer::Busy;
    EXPECT_EQ(Exists().at(0).error(), E::UNAVAILABLE_IN_CURRENT_STATUS);
    EXPECT_EQ(Exists().at(0).error(), E::DFS_SERVICE_UNAVAILABLE);
    EXPECT_EQ(server.exists.load(), 2);
    server.mode = MockServer::Normal;
    router->Update({server.Ready()});
    EXPECT_TRUE(Exists().at(0).value());
}

TEST_F(RpcChannelTest, DeadlineIsPerCallerAndNoRetry) {
    ASSERT_TRUE(Exists().at(0).value());
    server.mode = MockServer::Delayed;
    MoonIndexClient short_call(router, kReader, 12288, 4096, 150);
    const auto start = Clock::now();
    auto hits = short_call.BatchExistKey(kReads);
    const auto elapsed = Clock::now() - start;
    server.resume.set_value();
    EXPECT_LT(elapsed, 2s);
    ASSERT_EQ(hits.size(), 3u);
    for (const auto& hit : hits) {
        ASSERT_FALSE(hit);
        EXPECT_EQ(hit.error(), E::DFS_NETWORK_TIMEOUT);
    }
    EXPECT_EQ(Exists().at(0).error(), E::DFS_SERVICE_UNAVAILABLE);
    EXPECT_EQ(server.exists.load(), 2);
    server.mode = MockServer::Normal;
    router->Update({server.Ready()});
    EXPECT_TRUE(Exists().at(0).value());
}

TEST_F(RpcChannelTest, SwitchSingleReadyMember) {
    MockServer second;
    ASSERT_TRUE(second.Start());
    ASSERT_TRUE(Exists().at(0).value());
    router->Update({second.Ready()});
    ASSERT_TRUE(Exists().at(0).value());
    EXPECT_EQ(server.exists.load(), 1);
    EXPECT_EQ(second.exists.load(), 1);
    auto member = second.Ready();
    member.state = Member::DRAINING;
    router->Update({member});
    EXPECT_EQ(Exists().at(0).error(), E::DFS_SERVICE_UNAVAILABLE);
}

TEST_F(RpcChannelTest, DisconnectionIsNotAMiss) {
    const auto member = server.Ready();
    ASSERT_TRUE(Exists().at(0).value());
    server.server.stop();
    auto hits = Exists();
    ASSERT_EQ(hits.size(), kReads.size());
    for (const auto& hit : hits) {
        ASSERT_FALSE(hit);
        EXPECT_EQ(hit.error(), E::RPC_FAIL);
    }
    router->Update({member});
    EXPECT_EQ(Exists().at(0).error(), E::DFS_SERVICE_UNAVAILABLE);
    EXPECT_EQ(server.exists.load(), 1);
}

TEST_F(RpcChannelTest, OldTimeoutDoesNotEvictNewGeneration) {
    server.mode = MockServer::Delayed;
    auto entered = server.entered.get_future();
    MoonIndexClient old(router, kReader, 12288, 4096, 500);
    auto pending = std::async(std::launch::async,
                              [&] { return old.BatchExistKey(kReads); });
    ASSERT_EQ(entered.wait_for(2s), std::future_status::ready);
    auto member = server.Ready();
    member.epoch.back() ^= 1;
    router->Update({member});
    auto hits = pending.get();
    server.mode = MockServer::Normal;
    server.resume.set_value();
    EXPECT_EQ(hits.at(0).error(), E::DFS_NETWORK_TIMEOUT);
    EXPECT_TRUE(Exists().at(0).value());
    EXPECT_EQ(server.exists.load(), 2);
}

TEST_F(RpcChannelTest, ShutdownDrainsRetiredCallsAndRejectsSavedHandles) {
    auto handle = router->SelectTarget();
    ASSERT_TRUE(handle);
    std::weak_ptr<void> retired = handle;
    server.mode = MockServer::Delayed;
    auto entered = server.entered.get_future();
    auto pending = std::async(std::launch::async, [&] { return Exists(); });
    ASSERT_EQ(entered.wait_for(2s), std::future_status::ready);
    router->Update({});
    EXPECT_FALSE(router->Shutdown(0ms));
    router->Update({server.Ready()});
    EXPECT_FALSE(router->SelectTarget());
    EXPECT_FALSE(router->FindOwner(kOwner));
    auto saved = router->CallBatch<&Channel::BatchExistKey>(
        handle, kReads.size(), Clock::now() + 2s, kReads, "default",
        ReadSourcePolicy::DFS_ONLY);
    ASSERT_FALSE(saved);
    EXPECT_EQ(saved.error(), RpcFailure::NoServer);
    handle.reset();
    EXPECT_FALSE(retired.expired());
    auto drain =
        std::async(std::launch::async, [&] { return router->Shutdown(2s); });
    EXPECT_EQ(drain.wait_for(20ms), std::future_status::timeout);
    server.resume.set_value();
    EXPECT_TRUE(pending.get().at(0).value());
    EXPECT_TRUE(drain.get());
    EXPECT_TRUE(retired.expired());
    EXPECT_TRUE(router->Shutdown(0ms));
    EXPECT_EQ(server.exists.load(), 1);
}

using Completion = MoonIndexClient::PutCompletion;
constexpr UUID kNext{kOwner.first, kOwner.second + 1};

TEST_F(RpcChannelTest, ShutdownPreservesPendingEndAndClosesSharedRouter) {
    const auto entries = Reserve();
    const auto a = entries.at(0).value().at(0).get_dfs_descriptor();
    Completion batch(writer, {"a"}, {a});
    batch.BatchPutEndV2({{"a", kCrc, 101}}, kDfs, kOwner);
    server.mode = MockServer::DelayedEnd;
    auto entered = server.entered.get_future();
    auto pending =
        std::async(std::launch::async, [&] { return batch.Flush(); });
    ASSERT_EQ(entered.wait_for(2s), std::future_status::ready);
    EXPECT_FALSE(router->Shutdown(10ms));
    const auto down = E::DFS_SERVICE_UNAVAILABLE;
    EXPECT_EQ(Reserve().at(0).error(), down);
    EXPECT_EQ(Lookup().at(0).error(), down);
    EXPECT_EQ(Exists().at(0).error(), down);
    auto end = writer.BatchPutEndV2({{"a", kCrc, 101}}, kDfs, kOwner);
    auto revoke = writer.BatchPutRevokeV2({{"c", 102}}, kDfs, kOwner);
    auto feedback = reader.BatchInvalidateDfsBucketsV2({{7}}, kOwner);
    EXPECT_EQ(end.at(0).error(), down);
    EXPECT_EQ(revoke.at(0).error(), down);
    EXPECT_EQ(feedback.at(0).error(), down);
    server.resume.set_value();
    EXPECT_TRUE(router->Shutdown(2s));
    EXPECT_EQ(pending.get(), E::OK);
    EXPECT_EQ(batch.outcomes().at(0).state, Completion::State::Confirmed);
    EXPECT_EQ(server.starts.load(), 1);
    EXPECT_EQ(server.gets.load() + server.exists.load(), 0);
    const auto calls = server.Calls();
    EXPECT_EQ(calls.applied, 1);
    EXPECT_EQ(calls.ends, 1);
    EXPECT_EQ(calls.revokes + calls.feedback, 0);
}

TEST_F(RpcChannelTest, M01EndRevokeRemainOnDrainingOwner) {
    auto allocations = Reserve();
    const auto a = allocations.at(0).value().at(0).get_dfs_descriptor();
    const auto c = allocations.at(3).value().at(0).get_dfs_descriptor();
    MockServer second;
    second.owner = kNext;
    ASSERT_TRUE(second.Start());
    auto draining = server.Ready();
    draining.state = Member::DRAINING;
    router->Update({draining, second.Ready()});
    ASSERT_TRUE(Exists().at(0).value());
    EXPECT_EQ(second.exists.load(), 1);

    Completion batch(writer, {"a", "c"}, {a, c});
    batch.BatchPutRevokeV2({{"c", 102}}, kDfs, kOwner);
    batch.BatchPutEndV2({{"a", kCrc, 101}}, kDfs, kOwner);
    EXPECT_EQ(server.Calls().ends + server.Calls().revokes, 0);
    EXPECT_EQ(batch.Flush(), E::OK);
    EXPECT_EQ(batch.Flush(), E::INVALID_PARAMS);
    auto calls = server.Calls();
    EXPECT_EQ(calls.ends, 1);
    EXPECT_EQ(calls.revokes, 1);
    ASSERT_EQ(calls.published.size(), 1u);
    ASSERT_EQ(calls.revoked.size(), 1u);
    EXPECT_EQ(calls.published[0].key, "a");
    EXPECT_EQ(calls.published[0].object_checksum, kCrc);
    EXPECT_EQ(calls.published[0].dfs_generation, 101u);
    EXPECT_EQ(calls.revoked[0].key, "c");
    EXPECT_EQ(calls.revoked[0].dfs_generation, 102u);
    EXPECT_EQ(second.Calls().ends + second.Calls().revokes, 0);
}

TEST_F(RpcChannelTest, StaleCompletionKeepsOtherResultsAndCounters) {
    auto entries = Reserve();
    const auto a = entries.at(0).value().at(0).get_dfs_descriptor();
    const auto c = entries.at(3).value().at(0).get_dfs_descriptor();
    server.current = 103;
    Completion batch(writer, {"a", "c"}, {a, c});
    batch.BatchPutEndV2({{"c", 0, 102}, {"a", std::nullopt, 101}}, kDfs,
                        kOwner);
    size_t end = 0, revoke = 0, end_fail = 0, revoke_fail = 0;
    batch.Finish(end, revoke, end_fail, revoke_fail);
    batch.Finish(end, revoke, end_fail, revoke_fail);
    EXPECT_EQ(end, 1u);
    EXPECT_EQ(end_fail, 1u);
    EXPECT_EQ(revoke + revoke_fail, 0u);
    EXPECT_EQ(batch.outcomes()[0].error, E::INVALID_WRITE);
    EXPECT_EQ(batch.outcomes()[1].error, E::OK);
    EXPECT_EQ(batch.outcomes()[0].state, Completion::State::Confirmed);
    auto calls = server.Calls();
    EXPECT_EQ(calls.ends, 1);
    EXPECT_EQ(calls.applied, 1);
    EXPECT_EQ(calls.revokes, 0);
    ASSERT_EQ(calls.published.size(), 2u);
    EXPECT_FALSE(calls.published[0].object_checksum);
    EXPECT_EQ(calls.published[1].object_checksum, 0u);
}

TEST_F(RpcChannelTest, InvalidCredentialsNeverFallBack) {
    auto entries = Reserve();
    auto a = entries.at(0).value().at(0).get_dfs_descriptor();
    auto c = entries.at(3).value().at(0).get_dfs_descriptor();
    Completion zero(writer, {"a"}, {a});
    zero.BatchPutEndV2({{"a", kCrc, 0}}, kDfs, kOwner);
    EXPECT_EQ(zero.Flush(), E::INVALID_PARAMS);
    Completion wrong(writer, {"c"}, {c});
    wrong.BatchPutRevokeV2({{"c", 102}}, kDfs, kNext);
    EXPECT_EQ(wrong.Flush(), E::INVALID_PARAMS);
    Completion missing(writer, {"a"}, {a});
    missing.BatchPutEndV2({{"a", kCrc, 101}}, kDfs, {});
    EXPECT_EQ(missing.Flush(), E::INVALID_PARAMS);
    EXPECT_EQ(server.Calls().ends + server.Calls().revokes, 0);

    Completion mixed(writer, {"a", "c"}, {a, c});
    mixed.BatchPutRevokeV2({{"a", 0}, {"c", 102}}, kDfs, kOwner);
    EXPECT_EQ(mixed.Flush(), E::INVALID_PARAMS);
    EXPECT_EQ(mixed.outcomes().at(0).state, Completion::State::NotSent);
    EXPECT_EQ(mixed.outcomes().at(1).error, E::OK);
    auto calls = server.Calls();
    ASSERT_EQ(calls.revoked.size(), 1u);
    EXPECT_EQ(calls.revoked[0].dfs_generation, 102u);
    EXPECT_EQ(calls.revokes, 1);
}

TEST_F(RpcChannelTest, DirectV2RejectsInvalidItemsAndKeepsOrder) {
    ASSERT_TRUE(Reserve().at(0));
    auto end = writer.BatchPutEndV2(
        {{"a", kCrc, 101}, {"bad", 0, 0}, {"c", 0, 102}}, kDfs, kOwner);
    ASSERT_EQ(end.size(), 3u);
    EXPECT_TRUE(end.at(0));
    EXPECT_EQ(end.at(1).error(), E::INVALID_PARAMS);
    EXPECT_TRUE(end.at(2));
    server.current = 103;
    auto stale = writer.BatchPutRevokeV2({{"a", 101}}, kDfs, kOwner);
    EXPECT_EQ(stale.at(0).error(), E::INVALID_WRITE);
    EXPECT_TRUE(writer.BatchPutRevokeV2({}, kDfs, kOwner).empty());
    auto absent = writer.BatchPutEndV2({{"a", 0, 101}}, kDfs, {});
    EXPECT_EQ(absent.at(0).error(), E::INVALID_PARAMS);
    auto zero = writer.BatchPutRevokeV2({{"a", 0}}, kDfs, kOwner);
    EXPECT_EQ(zero.at(0).error(), E::INVALID_PARAMS);
    auto calls = server.Calls();
    EXPECT_EQ(calls.ends, 1);
    EXPECT_EQ(calls.revokes, 1);
    EXPECT_EQ(calls.published.size(), 2u);
}

TEST_F(RpcChannelTest, InternalChunksDoNotSplitTerminalRpcs) {
    Keys keys;
    std::vector<DistributedFSDescriptor> locations;
    std::vector<ObjectMetaV2> first;
    for (size_t i = 0; i < 129; ++i) {
        keys.push_back("key-" + std::to_string(i));
        auto d = test::Location(kFile, 7 + i / 64, (i % 64) * 4096, 9,
                                ReplicaStatus::PROCESSING, kOwner, 1001 + i);
        locations.push_back(d.at(0).get_dfs_descriptor());
        if (i != 1 && i < 128) {
            first.push_back({keys.back(), 0, 1001 + i});
        }
    }
    Completion batch(writer, keys, locations);
    batch.BatchPutEndV2(first, kDfs, kOwner);
    batch.BatchPutRevokeV2({{keys[1], 1002}}, kDfs, kOwner);
    EXPECT_EQ(server.Calls().ends + server.Calls().revokes, 0);
    batch.BatchPutEndV2({{keys.back(), 0, 1129}}, kDfs, kOwner);
    EXPECT_EQ(batch.Flush(), E::OK);
    auto calls = server.Calls();
    EXPECT_EQ(calls.ends, 1);
    EXPECT_EQ(calls.revokes, 1);
    ASSERT_EQ(calls.published.size(), 128u);
    ASSERT_EQ(calls.revoked.size(), 1u);
    EXPECT_EQ(calls.revoked[0].dfs_generation, 1002u);
    EXPECT_EQ(calls.published.back().dfs_generation, 1129u);
    std::cout << "Completion: input=" << keys.size()
              << " peer=" << server.Ready().address << " epoch=" << kFile
              << " end=" << calls.ends
              << " published=" << calls.published.size()
              << " revoke=" << calls.revokes
              << " revoked=" << calls.revoked.size()
              << " classic=" << server.classic.load() << '\n';
}

TEST_F(RpcChannelTest, MixedOwnersReceiveOnlyTheirOwnActions) {
    MockServer second;
    second.owner = kNext;
    ASSERT_TRUE(second.Start());
    router->Update({server.Ready(), second.Ready()});
    Keys keys{"one", "two", "three", "four"};
    std::vector<DistributedFSDescriptor> locations;
    constexpr auto pending = ReplicaStatus::PROCESSING;
    for (auto id : {kOwner, kNext, kNext, kOwner}) {
        const auto file = FormatServerEpoch(ServerEpochBytes(id)).value();
        auto d = test::Location(file.c_str(), 7, 0, 9, pending, id,
                                101 + locations.size());
        locations.push_back(d.at(0).get_dfs_descriptor());
    }
    Completion batch(writer, keys, locations);
    batch.BatchPutEndV2({{"two", 1, 102}}, kDfs, kNext);
    batch.BatchPutEndV2({{"one", 1, 101}}, kDfs, kOwner);
    batch.BatchPutRevokeV2({{"three", 103}}, kDfs, kNext);
    batch.BatchPutRevokeV2({{"four", 104}}, kDfs, kOwner);
    EXPECT_EQ(batch.Flush(), E::OK);
    auto a = server.Calls();
    auto b = second.Calls();
    EXPECT_EQ(a.ends, 1);
    EXPECT_EQ(a.revokes, 1);
    EXPECT_EQ(b.ends, 1);
    EXPECT_EQ(b.revokes, 1);
    EXPECT_EQ(a.published.at(0).key, "one");
    EXPECT_EQ(a.revoked.at(0).key, "four");
    EXPECT_EQ(b.published.at(0).key, "two");
    EXPECT_EQ(b.revoked.at(0).key, "three");
}

TEST_F(RpcChannelTest, RestartDropsOldActionsAndFeedback) {
    auto entries = Reserve();
    auto a = entries.at(0).value().at(0).get_dfs_descriptor();
    auto c = entries.at(3).value().at(0).get_dfs_descriptor();
    auto next = server.Ready();
    next.epoch = ServerEpochBytes(kNext);
    router->Update({next});
    Completion batch(writer, {"a", "c"}, {a, c});
    batch.BatchPutEndV2({{"a", kCrc, 101}}, kDfs, kOwner);
    batch.BatchPutRevokeV2({{"c", 102}}, kDfs, kOwner);
    EXPECT_EQ(batch.Flush(), E::DFS_SERVICE_UNAVAILABLE);
    auto result = reader.BatchInvalidateDfsBucketsV2({{7}}, kOwner);
    EXPECT_EQ(result.at(0).error(), E::DFS_SERVICE_UNAVAILABLE);
    auto calls = server.Calls();
    EXPECT_EQ(calls.ends + calls.revokes + calls.feedback, 0);
}

TEST_F(RpcChannelTest, DelayedEndDoesNotRetryOrRevokePublishedItem) {
    auto entries = Reserve();
    auto a = entries.at(0).value().at(0).get_dfs_descriptor();
    auto c = entries.at(3).value().at(0).get_dfs_descriptor();
    MoonIndexClient short_writer(router, kWriter, 12288, 4096, 250);
    Completion batch(short_writer, {"a", "c"}, {a, c});
    batch.BatchPutEndV2({{"a", kCrc, 101}}, kDfs, kOwner);
    batch.BatchPutRevokeV2({{"c", 102}}, kDfs, kOwner);
    server.mode = MockServer::DelayedEnd;
    auto entered = server.entered.get_future();
    auto sent = std::async(std::launch::async, [&] { return batch.Flush(); });
    ASSERT_EQ(entered.wait_for(2s), std::future_status::ready);
    EXPECT_EQ(batch.Flush(), E::INVALID_PARAMS);
    sent.wait_for(350ms);
    server.resume.set_value();
    EXPECT_EQ(sent.get(), E::DFS_NETWORK_TIMEOUT);
    EXPECT_EQ(batch.outcomes().at(0).state, Completion::State::Unknown);
    EXPECT_EQ(batch.outcomes().at(1).error, E::OK);
    EXPECT_EQ(batch.Flush(), E::INVALID_PARAMS);
    auto calls = server.Calls();
    EXPECT_EQ(calls.applied, 1);
    EXPECT_EQ(calls.ends, 1);
    EXPECT_EQ(calls.revokes, 1);
    ASSERT_EQ(calls.revoked.size(), 1u);
    EXPECT_EQ(calls.revoked[0].key, "c");
}

TEST_F(RpcChannelTest, DelayedRevokeIsUnknownAndNeverRetried) {
    const auto entries = Reserve();
    const auto c = entries.at(3).value().at(0).get_dfs_descriptor();
    MoonIndexClient short_writer(router, kWriter, 12288, 4096, 200);
    Completion batch(short_writer, {"c"}, {c});
    batch.BatchPutRevokeV2({{"c", 102}}, kDfs, kOwner);
    server.mode = MockServer::DelayedRevoke;
    auto status = batch.Flush();
    server.resume.set_value();
    EXPECT_EQ(status, E::DFS_NETWORK_TIMEOUT);
    EXPECT_EQ(batch.outcomes().at(0).state, Completion::State::Unknown);
    EXPECT_EQ(batch.Flush(), E::INVALID_PARAMS);
    const auto calls = server.Calls();
    EXPECT_EQ(calls.revokes, 1);
    EXPECT_EQ(calls.ends, 0);
    ASSERT_EQ(calls.revoked.size(), 1u);
    EXPECT_EQ(calls.revoked[0].dfs_generation, 102u);
}

TEST_F(RpcChannelTest, DelayedFeedbackIsNeverRetriedOrRedirected) {
    ASSERT_TRUE(Lookup().at(0));
    MockServer second;
    second.owner = kNext;
    ASSERT_TRUE(second.Start());
    router->Update({server.Ready(), second.Ready()});
    MoonIndexClient short_reader(router, kReader, 12288, 4096, 200);
    server.mode = MockServer::DelayedFeedback;
    auto reply = short_reader.BatchInvalidateDfsBucketsV2({{7}, {7}}, kOwner);
    server.resume.set_value();
    ASSERT_EQ(reply.size(), 2u);
    for (const auto& item : reply) {
        ASSERT_FALSE(item);
        EXPECT_EQ(item.error(), E::DFS_NETWORK_TIMEOUT);
    }
    EXPECT_EQ(server.Calls().feedback, 1);
    EXPECT_EQ(server.Calls().checked, 1);
    EXPECT_EQ(second.Calls().feedback, 0);
}

TEST_F(RpcChannelTest, TimeoutBeforeAllocationReplyNeverTriggersCompletion) {
    server.mode = MockServer::DelayedStart;
    MoonIndexClient short_writer(router, kWriter, 12288, 4096, 200);
    auto result = short_writer.BatchPutStart(kWrites, {{9}, {9}, {1}, {4097}},
                                             DfsConfig());
    server.resume.set_value();
    for (const auto& item : result) {
        EXPECT_EQ(item.error(), E::DFS_NETWORK_TIMEOUT);
    }
    EXPECT_EQ(server.starts.load(), 1);
    EXPECT_EQ(server.Calls().ends + server.Calls().revokes, 0);
}

TEST_F(RpcChannelTest, FeedbackReturnsOrderedStatusAndDeduplicates) {
    ASSERT_TRUE(Lookup().at(0));
    auto result =
        reader.BatchInvalidateDfsBucketsV2({{7}, {8}, {9}, {10}, {7}}, kOwner);
    ASSERT_EQ(result.size(), 5u);
    EXPECT_EQ(result[0].value(), Verify::MARKED_CLEANING);
    EXPECT_EQ(result[1].value(), Verify::ALREADY_CLEANING_OR_DELETED);
    EXPECT_EQ(result[2].value(), Verify::STILL_EXISTS_ON_DFS);
    EXPECT_EQ(result[3].value(), Verify::VERIFY_UNAVAILABLE);
    EXPECT_EQ(result[4].value(), result[0].value());
    auto calls = server.Calls();
    EXPECT_EQ(calls.feedback, 1);
    EXPECT_EQ(calls.checked, 4);
    ASSERT_EQ(calls.reports.size(), 4u);
    for (int i = 0; i < 4; ++i) {
        EXPECT_EQ(calls.reports[i].bucket_id, 7 + i);
    }
    auto invalid = reader.BatchInvalidateDfsBucketsV2({{0}, {9}}, kOwner);
    EXPECT_EQ(invalid.at(0).error(), E::INVALID_PARAMS);
    EXPECT_EQ(invalid.at(1).value(), Verify::STILL_EXISTS_ON_DFS);
    auto no_epoch = reader.BatchInvalidateDfsBucketsV2({{7}}, {});
    EXPECT_EQ(no_epoch.at(0).error(), E::INVALID_PARAMS);
    EXPECT_EQ(server.Calls().feedback, 2);
}

TEST_F(RpcChannelTest, ForcedStaleAndInvalidReportsReachVerifier) {
    auto raw = factory(server.Ready());
    auto stale = raw->BatchInvalidateDfsBucketsV2(
        Clock::now() + 2s, kReader, {{7}, {8}, {9}, {10}}, "default", kNext);
    ASSERT_TRUE(stale);
    ASSERT_EQ(stale->size(), 4u);
    for (const auto& item : *stale) {
        EXPECT_EQ(item.value(), Verify::VERIFY_UNAVAILABLE);
    }
    EXPECT_EQ(server.Calls().checked, 0);
    auto invalid = raw->BatchInvalidateDfsBucketsV2(
        Clock::now() + 2s, kReader, {{0}, {9}}, "default", kOwner);
    ASSERT_TRUE(invalid);
    EXPECT_EQ(invalid->at(0).error(), E::INVALID_PARAMS);
    EXPECT_EQ(invalid->at(1).value(), Verify::STILL_EXISTS_ON_DFS);
    EXPECT_EQ(server.Calls().checked, 1);
}

TEST_F(RpcChannelTest, MalformedV2RepliesAreNotSuccess) {
    auto entries = Reserve();
    auto a = entries.at(0).value().at(0).get_dfs_descriptor();
    Completion batch(writer, {"a"}, {a});
    batch.BatchPutEndV2({{"a", kCrc, 101}}, kDfs, kOwner);
    server.mode = MockServer::Short;
    EXPECT_EQ(batch.Flush(), E::RPC_FAIL);
    EXPECT_EQ(batch.outcomes().at(0).state, Completion::State::Unknown);
    EXPECT_EQ(server.Calls().ends, 1);
    for (auto mode : {MockServer::Short, MockServer::BadVerify}) {
        server.mode = mode;
        auto result = reader.BatchInvalidateDfsBucketsV2({{7}}, kOwner);
        EXPECT_EQ(result.at(0).error(), E::RPC_FAIL);
    }
    EXPECT_EQ(server.Calls().feedback, 2);
}

TEST_F(RpcChannelTest, FeedbackGroupsByOwnerAndSkipsExpiredRequests) {
    MockServer second;
    second.owner = kNext;
    ASSERT_TRUE(second.Start());
    router->Update({server.Ready(), second.Ready()});
    auto api =
        std::make_shared<MoonIndexClient>(router, kReader, 12288, 4096, 2000);
    const auto make = [](UUID id, int bucket) {
        DfsReadRequest request{};
        request.descriptor.file_path =
            FormatServerEpoch(ServerEpochBytes(id)).value();
        request.descriptor.shard_idx = bucket;
        request.read_deadline = Clock::now() + 10s;
        return request;
    };
    auto expired = make(kOwner, 9);
    expired.read_deadline = Clock::now() - 1s;
    const auto missing = tl::make_unexpected(E::FILE_NOT_FOUND);
    const auto stale = tl::make_unexpected(E::DFS_STALE_HANDLE);
    ThreadPool workers(1);
    api->ReportMissing({make(kOwner, 7), make(kNext, 7), make(kOwner, 7),
                        expired, make(kOwner, 8)},
                       {missing, stale, missing, missing,
                        tl::make_unexpected(E::CHECKSUM_MISMATCH)},
                       workers);
    workers.stop();
    for (auto* service : {&server, &second}) {
        auto calls = service->Calls();
        EXPECT_EQ(calls.feedback, 1);
        ASSERT_EQ(calls.reports.size(), 1u);
        EXPECT_EQ(calls.reports[0].bucket_id, 7);
    }
}

}  // namespace
}  // namespace mooncake::moonindex
