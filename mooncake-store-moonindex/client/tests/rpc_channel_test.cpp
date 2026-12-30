#include <gtest/gtest.h>
#include <ylt/coro_rpc/coro_rpc_server.hpp>

#include <atomic>
#include <chrono>
#include <future>
#include <iostream>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <thread>
#include <utility>
#include <vector>

#include "client_metric.h"
#include "embedded_master.h"
#include "master_client.h"
#include "moonindex/client.h"
#include "moonindex/rpc_observer.h"
#include <rpc_service.h>
#include "test_location.h"
#include "thread_pool.h"
#include "storage/distributed/distributed_storage_backend.h"

namespace mooncake::moonindex {
namespace {

using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
using E = mooncake::ErrorCode;
using Wire = MoonIndexRpcContract;

constexpr char kFile[] = "550e8400-e29b-41d4-a716-446655440000";
constexpr UUID kOwner{0x550e8400e29b41d4ULL, 0xa716446655440000ULL};
constexpr UUID kWriter{11, 22};
constexpr UUID kReader{33, 44};
constexpr auto kDfs = ReplicaType::DFS;
const ChannelContext kCaller{kReader, {12288, 4096}};
constexpr uint64_t kFirst = 7ULL << 32;
constexpr uint64_t kSecond = kFirst + 1;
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
        Partial,
        Busy,
        Full,
        DelayedEnd,
        DelayedRevoke,
        DelayedFeedback,
        DelayedStart,
        BadVerify,
        MissingLocation,
        DuplicateIndex,
        BadIndex,
        BadBool,
        BadAlignment,
        BadEpoch,
        MixedEpochs,
        BadOffset,
        BadTtl,
        AllMiss,
        Short,
        Delayed,
        ZeroChecksum
    };

    struct Record {
        int ends = 0, revokes = 0, feedback = 0, applied = 0, checked = 0;
        std::vector<BatchPutEndV2Item> published;
        std::vector<BatchPutRevokeV2Item> revoked;
        std::vector<DfsMissingBucketReport> reports;
    };
    std::mutex mutex;
    Record record;
    Record Calls() {
        std::lock_guard lock(mutex);
        return record;
    }

    UUID owner = kOwner;
    std::atomic<uint64_t> current_offset{0};
    std::atomic<uint64_t> window_ms{25000};
    std::atomic<Mode> mode{Normal};
    std::atomic<int> starts{0}, gets{0}, exists{0};
    std::atomic<int> classic{0};
    std::atomic<bool> stale_ping{false};
    std::promise<void> entered;
    std::promise<void> first_report;
    std::promise<void> resume;
    std::shared_future<void> released = resume.get_future().share();
    coro_rpc::coro_rpc_server server{2, 0, "127.0.0.1"};

    bool Start() {
        server.register_handler<&MockServer::Ping>(
            this, coro_rpc::func_id<&Wire::Ping>());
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
            coro_rpc::func_id<&Wire::BatchInvalidateDfsBuckets>();
        server.register_handler<&MockServer::Missing>(this, feedback);
        server.register_handler<&MockServer::Reserve>(
            this, coro_rpc::func_id<&Wire::BatchPutStart>());
        server.register_handler<&MockServer::Lookup>(
            this, coro_rpc::func_id<&Wire::BatchGetReplicaList>());
        server.register_handler<&MockServer::Contains>(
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

    PingResponse Ping(const PingRequest&) {
        return {ErrorCode::OK,
                stale_ping ? ServerEpoch{} : ServerEpochBytes(owner)};
    }

    BatchPutStartResponse Reserve(const BatchPutStartRequest& request) {
        ++starts;
        EXPECT_EQ(request.client_id, UuidToString(kWriter));
        EXPECT_GT(request.rpc_timeout_ms, 0u);
        Keys keys;
        std::vector<uint64_t> totals;
        for (const auto& entry : request.items) {
            keys.push_back(entry.key);
            totals.push_back(entry.object_size);
        }
        EXPECT_EQ(keys, kWrites);
        EXPECT_EQ(totals, (std::vector<uint64_t>{9, 9, 1, 4097}));
        const auto fault = mode.load();
        if (fault == DelayedStart) {
            entered.set_value();
            released.wait_for(3s);
        }
        if (fault == Full) return {ErrorCode::NO_AVAILABLE_HANDLE, 0, {}, {}};
        BatchPutStartResponse result{
            ErrorCode::OK,
            4096,
            {ErrorCode::OK, ErrorCode::REPLICA_IS_NOT_READY,
             ErrorCode::OBJECT_ALREADY_EXISTS, ErrorCode::OK},
            {{3, kFile, 7, 4096, 4097, 8192, 12345},
             {0, kFile, 7, 0, 9, 4096, 12345}}};
        auto& c = result.allocated_items.front();
        if (fault == BadOffset) c.offset = 8192;
        if (fault == BadEpoch) c.file_path.clear();
        if (fault == MixedEpochs) c.file_path.back() = '1';
        if (fault == DuplicateIndex) c.input_index = 0;
        if (fault == BadIndex) c.input_index = 4;
        if (fault == BadAlignment) result.alignment = 8192;
        if (fault == MissingLocation) result.allocated_items.pop_back();
        if (fault == Partial) {
            result.key_status[3] = ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
            result.allocated_items.erase(result.allocated_items.begin());
        }
        return result;
    }

    BatchPutEndResponse End(const BatchPutEndV2Request& req) {
        EXPECT_EQ(req.client_id, UuidToString(kWriter));
        EXPECT_EQ(StoreEpoch(req.server_epoch), owner);
        BatchPutEndResponse reply{ErrorCode::OK, {}};
        {
            std::lock_guard lock(mutex);
            ++record.ends;
            record.published = req.items;
            for (const auto& item : req.items) {
                if (item.key == "a" && item.offset != current_offset.load()) {
                    reply.key_status.push_back(ErrorCode::INVALID_WRITE);
                } else {
                    reply.key_status.push_back(ErrorCode::OK);
                    ++record.applied;
                }
            }
        }
        if (mode == DelayedEnd) {
            entered.set_value();
            released.wait_for(3s);
        }
        if (mode == Short) reply.key_status.clear();
        return reply;
    }

    BatchPutEndResponse Revoke(const BatchPutRevokeV2Request& req) {
        EXPECT_EQ(req.client_id, UuidToString(kWriter));
        EXPECT_EQ(StoreEpoch(req.server_epoch), owner);
        std::unique_lock lock(mutex);
        ++record.revokes;
        record.revoked = req.items;
        BatchPutEndResponse reply{ErrorCode::OK, {}};
        for (const auto& item : req.items) {
            const bool stale =
                item.key == "a" && item.offset != current_offset.load();
            reply.key_status.push_back(stale ? ErrorCode::INVALID_WRITE
                                             : ErrorCode::OK);
        }
        lock.unlock();
        if (mode == DelayedRevoke) released.wait_for(3s);
        return reply;
    }

    BatchInvalidateDfsBucketsResponse Missing(
        const BatchInvalidateDfsBucketsRequest& req) {
        EXPECT_EQ(req.client_id, UuidToString(kReader));
        EXPECT_EQ(req.reason, "dfs_read_missing");
        std::unique_lock lock(mutex);
        record.reports = req.reports;
        if (++record.feedback == 1) first_report.set_value();
        BatchInvalidateDfsBucketsResponse reply{ErrorCode::OK, {}, {}};
        for (const auto& report : req.reports) {
            if (StoreEpoch(report.server_epoch) != owner) {
                reply.results.push_back(Verify::VERIFY_UNAVAILABLE);
                continue;
            }
            ++record.checked;
            switch (report.bucket_id) {
                case 7:
                    reply.results.push_back(Verify::MARKED_CLEANING);
                    break;
                case 8:
                    reply.results.push_back(
                        Verify::ALREADY_CLEANING_OR_DELETED);
                    break;
                case 9:
                    reply.results.push_back(Verify::STILL_EXISTS_ON_DFS);
                    break;
                default:
                    reply.results.push_back(Verify::VERIFY_UNAVAILABLE);
            }
        }
        lock.unlock();
        if (mode == DelayedFeedback) released.wait_for(3s);
        if (mode == BadVerify) reply.results.at(0) = static_cast<Verify>(99);
        if (mode == Short) reply.results.clear();
        return reply;
    }

    BatchGetReplicaListResponse Lookup(
        const BatchGetReplicaListRequest& request) {
        ++gets;
        EXPECT_EQ(request.client_id, UuidToString(kReader));
        EXPECT_EQ(request.keys, kReads);
        EXPECT_GT(request.rpc_timeout_ms, 0u);
        const auto fault = mode.load();
        const uint32_t crc = fault == ZeroChecksum ? 0 : kCrc;
        GetReplicaListResponse hit{ErrorCode::OK, kFile, 7, 0, 9, 4096, crc};
        GetReplicaListResponse miss;
        miss.status = ErrorCode::OBJECT_NOT_FOUND;
        BatchGetReplicaListResponse result{
            ErrorCode::OK,
            1900000000,
            fault == BadTtl ? 0u : window_ms.load(),
            {hit, miss, hit}};
        if (fault == Short) result.items.pop_back();
        if (fault == AllMiss) result.items.assign(kReads.size(), miss);
        if (fault == MixedEpochs) result.items.back().file_path.back() = '1';
        return result;
    }

    BatchExistKeyResponse Contains(const BatchExistKeyRequest& req) {
        ++exists;
        EXPECT_EQ(req.client_id, UuidToString(kReader));
        EXPECT_EQ(req.keys, kReads);
        EXPECT_GT(req.rpc_timeout_ms, 0u);
        switch (mode.load()) {
            case Busy:
                return {ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS, {}, {}};
            case Delayed:
                entered.set_value();
                released.wait_for(3s);
                break;
            case Short:
                return {ErrorCode::OK, {1}, {}};
            case Partial: {
                BatchExistKeyResponse result{ErrorCode::OK, {1, 0, 0}, {}};
                result.key_status =
                    std::vector{ErrorCode::OK, ErrorCode::DFS_NETWORK_TIMEOUT,
                                ErrorCode::OK};
                return result;
            }
            case BadBool:
                return {ErrorCode::OK, {1, 2, 0}, {}};
            default:
                break;
        }
        return {ErrorCode::OK, {1, 0, 1}, {}};
    }
};

class RpcChannelTest : public ::testing::Test {
   protected:
    RpcChannelTest() = default;
    explicit RpcChannelTest(ServerRouter::Factory make)
        : factory(std::move(make)) {}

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

class RpcTimingTest : public RpcChannelTest {
   protected:
    using Method = ClientRpcMethod;

    struct Recorder final : RpcObserver {
        std::vector<RpcSample> samples;
        bool fail = false;

        void Observe(const RpcSample& sample) override {
            samples.push_back(sample);
            if (fail) throw std::runtime_error("observer failed");
        }
    };

    explicit RpcTimingTest(
        std::shared_ptr<Recorder> log = std::make_shared<Recorder>())
        : RpcChannelTest(MakeRpcChannelFactory(log)),
          recorder(std::move(log)) {}

    std::shared_ptr<Recorder> recorder;
};

TEST_F(RpcTimingTest, RecordsFiveMethodsAndFeedbackPerWireBatch) {
    RpcBatchScope scope(42);
    const auto before = Clock::now();
    ASSERT_TRUE(Reserve().at(0));
    auto end = writer.BatchPutEndV2({{"a", kCrc, kFirst}, {"", 0, kFirst}},
                                    kDfs, kOwner);
    EXPECT_TRUE(end.at(0));
    EXPECT_EQ(end.at(1).error(), E::INVALID_PARAMS);
    auto revoke = writer.BatchPutRevokeV2({{"c", kSecond}}, kDfs, kOwner);
    EXPECT_TRUE(revoke.at(0));
    EXPECT_EQ(Lookup().at(1).error(), E::OBJECT_NOT_FOUND);
    EXPECT_FALSE(Exists().at(1).value());
    auto feedback = reader.BatchInvalidateDfsBucketsV2({{7}, {7}}, kOwner);
    EXPECT_EQ(feedback.at(1).value(), Verify::MARKED_CLEANING);
    const auto after = Clock::now();

    const auto& samples = recorder->samples;
    ASSERT_EQ(samples.size(), 6u);
    for (size_t i = 0; i < 5; ++i) EXPECT_EQ(samples[i].batch_id, 42u);
    EXPECT_FALSE(samples[5].batch_id);
    auto previous = before;
    const auto member = server.Ready();
    for (const auto& sample : samples) {
        EXPECT_TRUE(sample.Attempted());
        EXPECT_EQ(sample.address, member.address);
        EXPECT_EQ(sample.epoch, member.epoch);
        EXPECT_GE(sample.start, previous);
        EXPECT_GT(sample.latency, 0ns);
        previous = sample.start + sample.latency;
        EXPECT_EQ(sample.key_count,
                  sample.succeeded + sample.misses + sample.failed);
    }
    EXPECT_LE(previous, after);
    EXPECT_EQ(samples[0].method, Method::BatchPutStart);
    EXPECT_EQ(samples[0].key_count, kWrites.size());
    EXPECT_EQ(samples[0].outcome, RpcOutcome::ItemError);
    EXPECT_EQ(samples[0].succeeded, 2u);
    EXPECT_EQ(samples[0].failed, 2u);
    EXPECT_EQ(samples[1].method, Method::BatchPutEndV2);
    EXPECT_EQ(samples[2].method, Method::BatchPutRevokeV2);
    EXPECT_EQ(samples[5].method, Method::BatchInvalidateDfsBuckets);
    for (auto i : {1, 2, 5}) {
        EXPECT_EQ(samples[i].key_count, 1u);
        EXPECT_EQ(samples[i].outcome, RpcOutcome::Success);
        EXPECT_EQ(samples[i].succeeded, 1u);
    }
    EXPECT_EQ(samples[3].method, Method::BatchGetReplicaList);
    EXPECT_EQ(samples[4].method, Method::BatchExistKey);
    for (auto i : {3, 4}) {
        EXPECT_EQ(samples[i].outcome, RpcOutcome::Miss);
        EXPECT_EQ(samples[i].status, ErrorCode::OK);
        EXPECT_EQ(samples[i].key_count, kReads.size());
        EXPECT_EQ(samples[i].succeeded, 2u);
        EXPECT_EQ(samples[i].misses, 1u);
    }
}

TEST_F(RpcTimingTest, SeparatesBusinessErrorsBadRepliesAndDisconnects) {
    server.mode = MockServer::Busy;
    EXPECT_EQ(Exists().at(0).error(), E::UNAVAILABLE_IN_CURRENT_STATUS);
    server.mode = MockServer::Partial;
    EXPECT_EQ(Exists().at(1).error(), E::DFS_NETWORK_TIMEOUT);
    server.mode = MockServer::BadBool;
    EXPECT_EQ(Exists().at(1).error(), E::RPC_FAIL);
    server.server.stop();
    EXPECT_EQ(Exists().at(0).error(), E::RPC_FAIL);
    EXPECT_EQ(server.exists.load(), 3);

    const auto& samples = recorder->samples;
    ASSERT_EQ(samples.size(), 4u);
    EXPECT_EQ(samples[0].outcome, RpcOutcome::BatchError);
    EXPECT_EQ(samples[0].status, ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    EXPECT_EQ(samples[0].failed, kReads.size());
    EXPECT_EQ(samples[1].outcome, RpcOutcome::ItemError);
    EXPECT_EQ(samples[1].status, ErrorCode::DFS_NETWORK_TIMEOUT);
    EXPECT_EQ(samples[1].succeeded, 1u);
    EXPECT_EQ(samples[1].failed, 1u);
    EXPECT_EQ(samples[1].misses, 1u);
    EXPECT_EQ(samples[2].outcome, RpcOutcome::InvalidResponse);
    EXPECT_TRUE(samples[2].Attempted());
    EXPECT_EQ(samples[3].outcome, RpcOutcome::Disconnected);
    EXPECT_TRUE(samples[3].Attempted());
}

TEST_F(RpcTimingTest, OnlyWireTimeoutCountsDuringSuppression) {
    ASSERT_TRUE(Exists().at(0).value());
    server.mode = MockServer::Delayed;
    auto metrics = std::make_shared<ClientMetric>();
    MoonIndexClient short_call(router, kReader, 12288, 4096, 200, "default",
                               metrics);
    auto result = short_call.BatchExistKey(kReads);
    server.mode = MockServer::Normal;
    server.resume.set_value();
    ASSERT_FALSE(result.at(0));
    EXPECT_EQ(result.at(0).error(), E::DFS_NETWORK_TIMEOUT);
    EXPECT_EQ(short_call.BatchExistKey(kReads).at(0).error(),
              E::DFS_NETWORK_TIMEOUT);
    EXPECT_EQ(server.exists.load(), 2);
    const std::string name = "MoonIndex.BatchExistKey";
    EXPECT_EQ(metrics->master_client_metric.rpc_count.value({name}), 1);
    auto& dfs = metrics->dfs_metric;
    EXPECT_EQ(dfs.moonindex_rpc_errors.value({name, "timeout"}), 1);
    EXPECT_EQ(dfs.moonindex_throttled.value({name, "network_timeout"}), 1);

    const auto& samples = recorder->samples;
    ASSERT_EQ(samples.size(), 3u);
    EXPECT_EQ(samples[1].method, Method::BatchExistKey);
    EXPECT_EQ(samples[1].outcome, RpcOutcome::Timeout);
    EXPECT_TRUE(samples[1].Attempted());
    EXPECT_GT(samples[1].latency, 0ns);
    EXPECT_EQ(samples[2].method, Method::BatchExistKey);
    EXPECT_EQ(samples[2].outcome, RpcOutcome::Throttled);
    EXPECT_FALSE(samples[2].Attempted());
    EXPECT_EQ(samples[2].latency, 0ns);
}

TEST_F(RpcTimingTest, LocalValidationAndExpiredBudgetDoNotCountAsRpc) {
    EXPECT_TRUE(reader.BatchExistKey({}).empty());
    auto invalid = reader.BatchGetReplicaList(kReads, "other");
    EXPECT_EQ(invalid.at(0).error(), E::INVALID_PARAMS);
    EXPECT_TRUE(recorder->samples.empty());
    auto expired = router->CallBatch<&Channel::BatchExistKey>(
        router->SelectTarget(), kReads.size(), Clock::now() - 1s, kCaller,
        kReads, "default", ReadSourcePolicy::DFS_ONLY);
    ASSERT_FALSE(expired);
    EXPECT_EQ(expired.error(), RpcFailure::Deadline);
    EXPECT_EQ(server.exists.load() + server.gets.load(), 0);
    ASSERT_EQ(recorder->samples.size(), 1u);
    const auto& sample = recorder->samples.front();
    EXPECT_EQ(sample.outcome, RpcOutcome::NotSent);
    EXPECT_FALSE(sample.Attempted());
    EXPECT_EQ(sample.latency, 0ns);
}

TEST_F(RpcTimingTest, MixedEpochsCountOncePerTargetReply) {
    auto metrics = std::make_shared<ClientMetric>();
    MoonIndexClient put_client(router, kWriter, 12288, 4096, 2000, "default",
                               metrics);
    MoonIndexClient get_client(router, kReader, 12288, 4096, 2000, "default",
                               metrics);
    auto start = [&] {
        return put_client.BatchPutStart(kWrites, {{3, 6}, {9}, {1}, {4096, 1}},
                                        DfsConfig());
    };
    server.mode = MockServer::MixedEpochs;
    const auto writes = start();
    ASSERT_EQ(writes.size(), kWrites.size());
    for (const auto& item : writes) {
        ASSERT_FALSE(item);
        EXPECT_EQ(item.error(), E::RPC_FAIL);
    }
    const auto reads = get_client.BatchGetReplicaList(kReads, "default");
    ASSERT_EQ(reads.size(), kReads.size());
    for (const auto& item : reads) {
        ASSERT_FALSE(item);
        EXPECT_EQ(item.error(), E::RPC_FAIL);
    }
    ASSERT_EQ(recorder->samples.size(), 2u);
    for (const auto& sample : recorder->samples) {
        EXPECT_EQ(sample.outcome, RpcOutcome::InvalidResponse);
    }

    // A normal reply can mix hits with misses or existing keys.
    server.mode = MockServer::Normal;
    ASSERT_TRUE(start().at(0));
    ASSERT_TRUE(get_client.BatchGetReplicaList(kReads, "default").at(0));
    for (const auto* name :
         {"MoonIndex.BatchPutStart", "MoonIndex.BatchGetReplicaList"}) {
        EXPECT_EQ(metrics->master_client_metric.rpc_count.value({name}), 2);
        EXPECT_EQ(metrics->dfs_metric.moonindex_rpc_errors.value(
                      {name, "invalid_response"}),
                  1);
    }
}

TEST_F(RpcTimingTest, SharedChannelAttributesMetricsToEachCaller) {
    auto channel = MakeRpcChannelFactory()(server.Ready());
    auto first = kCaller;
    auto second = kCaller;
    first.metrics = std::make_shared<ClientMetric>();
    second.metrics = std::make_shared<ClientMetric>();
    const auto exists = [&](const ChannelContext& client) {
        return channel->BatchExistKey(Clock::now() + 2s, client, kReads,
                                      "default", ReadSourcePolicy::DFS_ONLY);
    };
    ASSERT_TRUE(exists(first));
    ASSERT_TRUE(exists(kCaller));  // Metrics disabled.
    server.mode = MockServer::Busy;
    ASSERT_TRUE(exists(second));
    server.mode = MockServer::BadBool;
    ASSERT_FALSE(exists(second));

    const std::string method = "MoonIndex.BatchExistKey";
    auto& a = *first.metrics;
    auto& b = *second.metrics;
    EXPECT_NE(b.master_client_metric.summary_metrics().find(method),
              std::string::npos);
    EXPECT_EQ(a.master_client_metric.rpc_count.value({method}), 1);
    EXPECT_EQ(b.master_client_metric.rpc_count.value({method}), 2);
    EXPECT_EQ(a.dfs_metric.moonindex_rpc_errors.label_value_count(), 0u);
    auto& errors = b.dfs_metric.moonindex_rpc_errors;
    EXPECT_EQ(errors.value({method, "batch_error"}), 1);
    EXPECT_EQ(errors.value({method, "invalid_response"}), 1);
    std::string snapshot;
    b.serialize(snapshot);
    EXPECT_NE(snapshot.find("mooncake_client_rpc_latency_count{"
                            "rpc_name=\"MoonIndex.BatchExistKey\"} 2\n"),
              std::string::npos);
}

TEST_F(RpcTimingTest, ObserverFailureAndDefaultFactoryPreserveResults) {
    recorder->fail = true;
    auto observed = Exists();
    auto plain = MakeRpcChannelFactory()(server.Ready());
    auto result = plain->BatchExistKey(Clock::now() + 2s, kCaller, kReads,
                                       "default", ReadSourcePolicy::DFS_ONLY);
    ASSERT_TRUE(result);
    EXPECT_EQ(observed, *result);
    EXPECT_EQ(observed, (Batch<bool>{true, false, true}));
    EXPECT_EQ(server.exists.load(), 2);
    EXPECT_EQ(recorder->samples.size(), 1u);
}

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
    EXPECT_EQ(a.AllocationGeneration(), kFirst);
    EXPECT_EQ(a.shard_idx, 7);
    EXPECT_EQ(a.offset, 0u);
    EXPECT_EQ(c.MasterEpoch(), kOwner);
    EXPECT_EQ(c.AllocationGeneration(), kSecond);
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
        EXPECT_EQ(desc.AllocationGeneration(), kFirst);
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

TEST_F(RpcTimingTest, ValidatesReadWindowEvenWhenAllKeysMiss) {
    server.mode = MockServer::AllMiss;
    auto metrics = std::make_shared<ClientMetric>();
    MoonIndexClient client(router, kReader, 12288, 4096, 2000, "default",
                           metrics);
    const auto lookup = [&] {
        return client.BatchGetReplicaList(kReads, "default");
    };
    const auto name = "MoonIndex.BatchGetReplicaList";
    auto& errors = metrics->dfs_metric.moonindex_rpc_errors;
    for (auto ttl : {uint64_t{0}, uint64_t{UINT32_MAX} + 1}) {
        server.window_ms = ttl;
        const auto result = lookup();
        ASSERT_EQ(result.size(), kReads.size());
        for (const auto& item : result) {
            ASSERT_FALSE(item);
            EXPECT_EQ(item.error(), E::RPC_FAIL);
        }
        ASSERT_FALSE(recorder->samples.empty());
        EXPECT_EQ(recorder->samples.back().outcome,
                  RpcOutcome::InvalidResponse);
    }
    EXPECT_EQ(errors.value({name, "invalid_response"}), 2);

    server.window_ms = UINT32_MAX;
    const auto misses = lookup();
    ASSERT_EQ(misses.size(), kReads.size());
    for (const auto& item : misses) {
        ASSERT_FALSE(item);
        EXPECT_EQ(item.error(), E::OBJECT_NOT_FOUND);
    }
    ASSERT_EQ(recorder->samples.size(), 3u);
    EXPECT_EQ(recorder->samples.back().outcome, RpcOutcome::Miss);
    EXPECT_EQ(metrics->master_client_metric.rpc_count.value({name}), 3);
    EXPECT_EQ(errors.value({name, "invalid_response"}), 2);
}

TEST_F(RpcChannelTest, PreservesCompatibleReadWindowField) {
    for (uint64_t ttl : {1u, 5000u, 25000u, 60000u, UINT32_MAX}) {
        server.window_ms = ttl;
        const auto read = Lookup();
        ASSERT_EQ(read.size(), 3u);
        for (auto i : {0, 2}) {
            ASSERT_TRUE(read[i]);
            EXPECT_EQ(read[i]->lease_ttl_ms, ttl);
        }
        EXPECT_EQ(read[1].error(), E::OBJECT_NOT_FOUND);
    }
    server.window_ms = uint64_t{UINT32_MAX} + 1;
    for (const auto& item : Lookup()) {
        ASSERT_FALSE(item);
        EXPECT_EQ(item.error(), E::RPC_FAIL);
    }
    EXPECT_EQ(server.gets, 6);
}

TEST_F(RpcChannelTest, DefaultAndDfsReadShareNativeRoutes) {
    auto channel = factory(server.Ready());
    const auto deadline = Clock::now() + 2s;
    auto get = channel->BatchGetReplicaList(
        deadline, kCaller, kReads, "default", ReadSourcePolicy::DEFAULT);
    auto exist = channel->BatchExistKey(deadline, kCaller, kReads, "default",
                                        ReadSourcePolicy::DEFAULT);
    ASSERT_TRUE(get);
    ASSERT_TRUE(exist);
    EXPECT_EQ(get->at(1).error(), E::OBJECT_NOT_FOUND);
    EXPECT_FALSE(exist->at(1).value());
    EXPECT_EQ(server.gets.load(), 1);
    EXPECT_EQ(server.exists.load(), 1);
    auto memory = channel->BatchExistKey(deadline, kCaller, kReads, "default",
                                         ReadSourcePolicy::MEMORY_ONLY);
    ASSERT_TRUE(memory);
    EXPECT_EQ(memory->at(0).error(), E::INVALID_PARAMS);
    EXPECT_EQ(server.exists.load(), 1);
}

TEST_F(RpcChannelTest, StoreHintsStayLocalAndActualOwnerIsUsed) {
    auto stale = server.Ready();
    stale.epoch.back() ^= 1;
    router->Update({stale});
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
    auto end = writer.BatchPutEndV2({{"a", kCrc, kFirst}}, kDfs, kOwner);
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
    auto expired =
        channel->BatchExistKey(Clock::now() - 1s, kCaller, kReads, "default",
                               ReadSourcePolicy::DFS_ONLY);
    ASSERT_FALSE(expired);
    EXPECT_EQ(expired.error(), RpcFailure::Deadline);
    EXPECT_EQ(server.starts.load() + server.gets.load() + server.exists.load(),
              0);
}

TEST_F(RpcChannelTest, BadReplyFailsWholeTargetWithoutEviction) {
    for (auto mode : {MockServer::MissingLocation, MockServer::BadEpoch,
                      MockServer::DuplicateIndex, MockServer::BadIndex,
                      MockServer::BadAlignment, MockServer::MixedEpochs,
                      MockServer::BadOffset}) {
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
    EXPECT_EQ(server.starts.load(), 7);
    server.mode = MockServer::BadBool;
    EXPECT_EQ(Exists().at(1).error(), E::RPC_FAIL);
}

TEST_F(RpcChannelTest, BusinessErrorsDoNotSuppressTraffic) {
    server.mode = MockServer::Partial;
    auto items = Reserve();
    EXPECT_TRUE(items.at(0));
    EXPECT_EQ(items.at(3).error(), E::UNAVAILABLE_IN_CURRENT_STATUS);
    auto hits = Exists();
    EXPECT_TRUE(hits.at(0).value());
    EXPECT_EQ(hits.at(1).error(), E::DFS_NETWORK_TIMEOUT);
    EXPECT_FALSE(hits.at(2).value());
    server.mode = MockServer::Normal;
    auto pending = Reserve();
    ASSERT_TRUE(pending.at(0));
    ASSERT_TRUE(pending.at(3));
    server.mode = MockServer::Full;
    EXPECT_EQ(Reserve().at(0).error(), E::NO_AVAILABLE_HANDLE);
    EXPECT_TRUE(Lookup().at(0));
    EXPECT_TRUE(
        writer.BatchPutEndV2({{"a", kCrc, kFirst}}, kDfs, kOwner).at(0));
    EXPECT_TRUE(writer.BatchPutRevokeV2({{"c", kSecond}}, kDfs, kOwner).at(0));
    EXPECT_EQ(server.Calls().ends, 1);
    EXPECT_EQ(server.Calls().revokes, 1);
    server.mode = MockServer::Busy;
    EXPECT_EQ(Exists().at(0).error(), E::UNAVAILABLE_IN_CURRENT_STATUS);
    EXPECT_EQ(Exists().at(0).error(), E::UNAVAILABLE_IN_CURRENT_STATUS);
    EXPECT_EQ(server.exists.load(), 3);
    server.mode = MockServer::Normal;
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
    EXPECT_EQ(Exists().at(0).error(), E::DFS_NETWORK_TIMEOUT);
    server.mode = MockServer::Normal;
    router->Update({server.Ready()});
    EXPECT_EQ(Exists().at(0).error(), E::DFS_NETWORK_TIMEOUT);
    EXPECT_EQ(server.exists.load(), 2);
    std::this_thread::sleep_for(1s);
    EXPECT_TRUE(Exists().at(0).value());
    EXPECT_EQ(server.exists.load(), 3);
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
    EXPECT_EQ(Exists().at(0).error(), E::RPC_FAIL);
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
        handle, kReads.size(), Clock::now() + 2s, kCaller, kReads, "default",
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

template <class T, class Submit>
auto StartBackground(Submit submit) {
    auto signal = std::make_shared<std::promise<T>>();
    auto future = signal->get_future();
    submit([signal](T reply) { signal->set_value(std::move(reply)); });
    return future;
}

const ChannelContext kAsyncWriter{kWriter, {12288, 4096}};

auto EndRequest(UUID owner, Deadline deadline) {
    using Items = std::vector<ObjectMetaV2>;
    return AsyncRequest<ObjectMetaV2>{
        deadline, kAsyncWriter, owner,
        std::make_shared<const Items>(Items{{"a", kCrc, kFirst}}), 73};
}

TEST_F(RpcChannelTest, HeldEndDoesNotBlockAnotherProcess) {
    EmbeddedMaster master;
    ASSERT_TRUE(master.Start(InProcMasterConfigBuilder().build()));
    MasterClient legacy(kReader);
    ASSERT_EQ(legacy.Connect(master.master_address()), E::OK);
    MockServer other;
    other.owner = kNext;
    ASSERT_TRUE(other.Start());
    router->Update({server.Ready(), other.Ready()});
    const auto limit = Clock::now() + 2s;
    server.mode = MockServer::DelayedEnd;
    auto first = StartBackground<BatchReply<void>>([&](auto done) {
        router->SubmitEnd(EndRequest(kOwner, limit), std::move(done));
    });
    auto entered = server.entered.get_future();
    ASSERT_EQ(entered.wait_until(limit), std::future_status::ready);
    EXPECT_EQ(first.wait_for(0ms), std::future_status::timeout);
    auto second = StartBackground<BatchReply<void>>([&](auto done) {
        router->SubmitEnd(EndRequest(kNext, limit), std::move(done));
    });
    // Both clients use the same Store I/O pool. A real Master miss must
    // arrive before the first End is released, even with one I/O thread.
    auto lookup = std::async(std::launch::async, [&] {
        return legacy.BatchExistKey({"legacy-miss"});
    });
    EXPECT_EQ(second.wait_until(limit), std::future_status::ready);
    EXPECT_EQ(lookup.wait_until(limit), std::future_status::ready);
    EXPECT_EQ(first.wait_for(0ms), std::future_status::timeout);
    // Retire both handles. The router must still see the suspended RPC.
    router->Update({});
    EXPECT_FALSE(router->Shutdown(1ms));
    server.resume.set_value();
    ASSERT_TRUE(router->Shutdown(3s));
    ASSERT_EQ(first.wait_for(0ms), std::future_status::ready);
    ASSERT_EQ(second.wait_for(0ms), std::future_status::ready);
    ASSERT_TRUE(first.get().value().at(0));
    ASSERT_TRUE(second.get().value().at(0));
    auto reply = lookup.get();
    ASSERT_EQ(reply.size(), 1u);
    ASSERT_TRUE(reply.front().has_value());
    EXPECT_FALSE(*reply.front());
    EXPECT_EQ(server.Calls().ends, 1);
    EXPECT_EQ(other.Calls().ends, 1);
}

TEST_F(RpcTimingTest, BackgroundEndUsesOwnedRequestAndOriginalBatch) {
    auto result = StartBackground<BatchReply<void>>([&](auto done) {
        router->SubmitEnd(EndRequest(kOwner, Clock::now() + 2s),
                          std::move(done));
    });
    ASSERT_EQ(result.wait_for(3s), std::future_status::ready);
    ASSERT_TRUE(result.get().value().at(0));
    ASSERT_TRUE(router->Shutdown(2s));
    const auto record = server.Calls();
    ASSERT_EQ(record.published.size(), 1u);
    EXPECT_EQ(record.published[0].bucket_id, 7);
    EXPECT_EQ(record.published[0].object_checksum, kCrc);
    ASSERT_EQ(recorder->samples.size(), 1u);
    EXPECT_EQ(recorder->samples.front().batch_id, 73);
    EXPECT_EQ(recorder->samples.front().method, Method::BatchPutEndV2);
}

TEST_F(RpcChannelTest, BackgroundV2ValidatesWireResultsAndProbeEpoch) {
    auto ping = [&] {
        auto result = StartBackground<bool>([&](auto done) {
            router->SubmitPing(Clock::now() + 2s, kAsyncWriter, kOwner,
                               std::move(done));
        });
        const auto status = result.wait_for(3s);
        return status == std::future_status::ready && result.get();
    };
    EXPECT_TRUE(ping());
    server.stale_ping = true;
    EXPECT_FALSE(ping());
    auto revoke = StartBackground<BatchReply<void>>([&](auto done) {
        using Items = std::vector<RevokeObjectMetaV2>;
        auto items =
            std::make_shared<Items>(Items{{"a", kSecond}, {"c", kSecond}});
        router->SubmitRevoke(
            {Clock::now() + 2s, kAsyncWriter, kOwner, std::move(items)},
            std::move(done));
    });
    ASSERT_EQ(revoke.wait_for(3s), std::future_status::ready);
    const auto statuses = revoke.get().value();
    ASSERT_EQ(statuses.size(), 2u);
    EXPECT_EQ(statuses[0].error(), E::INVALID_WRITE);
    EXPECT_TRUE(statuses[1]);
    const auto reports = std::make_shared<const Reports>(Reports{{7}, {9}});
    auto feedback = [&] {
        return StartBackground<BatchReply<Verify>>([&](auto done) {
            const auto deadline = Clock::now() + 2s;
            router->SubmitMissing({deadline, kCaller, kOwner, reports},
                                  std::move(done));
        });
    };
    auto result = feedback();
    ASSERT_EQ(result.wait_for(3s), std::future_status::ready);
    const auto checked = result.get().value();
    ASSERT_EQ(checked.size(), 2u);
    EXPECT_EQ(checked[0].value(), Verify::MARKED_CLEANING);
    EXPECT_EQ(checked[1].value(), Verify::STILL_EXISTS_ON_DFS);
    server.mode = MockServer::Short;
    auto short_reply = feedback();
    ASSERT_EQ(short_reply.wait_for(3s), std::future_status::ready);
    EXPECT_EQ(short_reply.get().error(), RpcFailure::InvalidResponse);
    EXPECT_EQ(server.Calls().feedback, 2);
    EXPECT_EQ(server.Calls().revokes, 1);
}

TEST_F(RpcChannelTest, BackgroundTimeoutDoesNotReplayOrRevoke) {
    server.mode = MockServer::DelayedEnd;
    auto result = StartBackground<BatchReply<void>>([&](auto done) {
        router->SubmitEnd(EndRequest(kOwner, Clock::now() + 300ms),
                          std::move(done));
    });
    ASSERT_EQ(result.wait_for(2s), std::future_status::ready);
    server.resume.set_value();
    EXPECT_EQ(result.get().error(), RpcFailure::Timeout);
    ASSERT_TRUE(router->Shutdown(2s));
    const auto record = server.Calls();
    EXPECT_EQ(record.ends, 1);
    EXPECT_EQ(record.applied, 1);
    EXPECT_EQ(record.revokes, 0);
}

TEST_F(RpcChannelTest, ShutdownPreservesPendingEndAndClosesSharedRouter) {
    const auto entries = Reserve();
    const auto a = entries.at(0).value().at(0).get_dfs_descriptor();
    Completion batch(writer, {"a"}, {a});
    batch.BatchPutEndV2({{"a", kCrc, kFirst}}, kDfs, kOwner);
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
    auto end = writer.BatchPutEndV2({{"a", kCrc, kFirst}}, kDfs, kOwner);
    auto revoke = writer.BatchPutRevokeV2({{"c", kSecond}}, kDfs, kOwner);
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
    batch.BatchPutRevokeV2({{"c", kSecond}}, kDfs, kOwner);
    batch.BatchPutEndV2({{"a", kCrc, kFirst}}, kDfs, kOwner);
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
    EXPECT_EQ(calls.published[0].offset, 0u);
    EXPECT_EQ(calls.revoked[0].key, "c");
    EXPECT_EQ(calls.revoked[0].offset, 4096u);
    EXPECT_EQ(second.Calls().ends + second.Calls().revokes, 0);
}

TEST_F(RpcChannelTest, StaleCompletionKeepsOtherResultsAndCounters) {
    auto entries = Reserve();
    const auto a = entries.at(0).value().at(0).get_dfs_descriptor();
    const auto c = entries.at(3).value().at(0).get_dfs_descriptor();
    server.current_offset = 8192;
    Completion batch(writer, {"a", "c"}, {a, c});
    batch.BatchPutEndV2({{"c", 0, kSecond}, {"a", std::nullopt, kFirst}}, kDfs,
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
    wrong.BatchPutRevokeV2({{"c", kSecond}}, kDfs, kNext);
    EXPECT_EQ(wrong.Flush(), E::INVALID_PARAMS);
    Completion missing(writer, {"a"}, {a});
    missing.BatchPutEndV2({{"a", kCrc, kFirst}}, kDfs, {});
    EXPECT_EQ(missing.Flush(), E::INVALID_PARAMS);
    EXPECT_EQ(server.Calls().ends + server.Calls().revokes, 0);

    Completion mixed(writer, {"a", "c"}, {a, c});
    mixed.BatchPutRevokeV2({{"a", 0}, {"c", kSecond}}, kDfs, kOwner);
    EXPECT_EQ(mixed.Flush(), E::INVALID_PARAMS);
    EXPECT_EQ(mixed.outcomes().at(0).state, Completion::State::NotSent);
    EXPECT_EQ(mixed.outcomes().at(1).error, E::OK);
    auto calls = server.Calls();
    ASSERT_EQ(calls.revoked.size(), 1u);
    EXPECT_EQ(calls.revoked[0].offset, 4096u);
    EXPECT_EQ(calls.revokes, 1);
}

TEST_F(RpcChannelTest, DirectV2RejectsInvalidItemsAndKeepsOrder) {
    ASSERT_TRUE(Reserve().at(0));
    auto end = writer.BatchPutEndV2(
        {{"a", kCrc, kFirst}, {"bad", 0, 0}, {"c", 0, kSecond}}, kDfs, kOwner);
    ASSERT_EQ(end.size(), 3u);
    EXPECT_TRUE(end.at(0));
    EXPECT_EQ(end.at(1).error(), E::INVALID_PARAMS);
    EXPECT_TRUE(end.at(2));
    server.current_offset = 8192;
    auto stale = writer.BatchPutRevokeV2({{"a", kFirst}}, kDfs, kOwner);
    EXPECT_EQ(stale.at(0).error(), E::INVALID_WRITE);
    EXPECT_TRUE(writer.BatchPutRevokeV2({}, kDfs, kOwner).empty());
    auto absent = writer.BatchPutEndV2({{"a", 0, kFirst}}, kDfs, {});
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
        const auto bucket = 7 + i / 2;
        const auto gen = (uint64_t{bucket} << 32) + i % 2;
        auto d = test::Location(kFile, bucket, (i % 2) * 4096, 9,
                                ReplicaStatus::PROCESSING, kOwner, gen);
        locations.push_back(d.at(0).get_dfs_descriptor());
        if (i != 1 && i < 128) {
            first.push_back({keys.back(), 0, gen});
        }
    }
    Completion batch(writer, keys, locations);
    batch.BatchPutEndV2(first, kDfs, kOwner);
    batch.BatchPutRevokeV2({{keys[1], kSecond}}, kDfs, kOwner);
    EXPECT_EQ(server.Calls().ends + server.Calls().revokes, 0);
    batch.BatchPutEndV2({{keys.back(), 0, 71ULL << 32}}, kDfs, kOwner);
    EXPECT_EQ(batch.Flush(), E::OK);
    auto calls = server.Calls();
    EXPECT_EQ(calls.ends, 1);
    EXPECT_EQ(calls.revokes, 1);
    ASSERT_EQ(calls.published.size(), 128u);
    ASSERT_EQ(calls.revoked.size(), 1u);
    EXPECT_EQ(calls.revoked[0].offset, 4096u);
    EXPECT_EQ(calls.published.back().bucket_id, 71u);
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
        const bool second_position = locations.size() >= 2;
        auto d =
            test::Location(file.c_str(), 7, second_position ? 4096 : 0, 9,
                           pending, id, second_position ? kSecond : kFirst);
        locations.push_back(d.at(0).get_dfs_descriptor());
    }
    Completion batch(writer, keys, locations);
    batch.BatchPutEndV2({{"two", 1, kFirst}}, kDfs, kNext);
    batch.BatchPutEndV2({{"one", 1, kFirst}}, kDfs, kOwner);
    batch.BatchPutRevokeV2({{"three", kSecond}}, kDfs, kNext);
    batch.BatchPutRevokeV2({{"four", kSecond}}, kDfs, kOwner);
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
    batch.BatchPutEndV2({{"a", kCrc, kFirst}}, kDfs, kOwner);
    batch.BatchPutRevokeV2({{"c", kSecond}}, kDfs, kOwner);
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
    batch.BatchPutEndV2({{"a", kCrc, kFirst}}, kDfs, kOwner);
    batch.BatchPutRevokeV2({{"c", kSecond}}, kDfs, kOwner);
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
    batch.BatchPutRevokeV2({{"c", kSecond}}, kDfs, kOwner);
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
    EXPECT_EQ(calls.revoked[0].offset, 4096u);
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
    server.mode = MockServer::Normal;
    router->Update({server.Ready()});
    EXPECT_TRUE(Exists().at(0).value());
    EXPECT_EQ(server.exists.load(), 1);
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
        Clock::now() + 2s, kCaller, {{7}, {8}, {9}, {10}}, "default", kNext);
    ASSERT_TRUE(stale);
    ASSERT_EQ(stale->size(), 4u);
    for (const auto& item : *stale) {
        EXPECT_EQ(item.value(), Verify::VERIFY_UNAVAILABLE);
    }
    EXPECT_EQ(server.Calls().checked, 0);
    auto invalid = raw->BatchInvalidateDfsBucketsV2(
        Clock::now() + 2s, kCaller, {{0}, {9}}, "default", kOwner);
    ASSERT_TRUE(invalid);
    EXPECT_EQ(invalid->at(0).error(), E::INVALID_PARAMS);
    EXPECT_EQ(invalid->at(1).value(), Verify::STILL_EXISTS_ON_DFS);
    EXPECT_EQ(server.Calls().checked, 1);
}

TEST_F(RpcChannelTest, MalformedV2RepliesAreNotSuccess) {
    auto entries = Reserve();
    auto a = entries.at(0).value().at(0).get_dfs_descriptor();
    Completion batch(writer, {"a"}, {a});
    batch.BatchPutEndV2({{"a", kCrc, kFirst}}, kDfs, kOwner);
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

TEST_F(RpcChannelTest, FeedbackGroupsByOwnerAndFiltersNonMissingErrors) {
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
        return request;
    };
    const auto missing = tl::make_unexpected(E::FILE_NOT_FOUND);
    const auto stale = tl::make_unexpected(E::DFS_STALE_HANDLE);
    ThreadPool workers(1);
    api->ReportMissing({make(kOwner, 7), make(kNext, 7), make(kOwner, 7),
                        make(kOwner, 9), make(kOwner, 10), make(kOwner, 8)},
                       {missing, missing, missing, missing, stale,
                        tl::make_unexpected(E::CHECKSUM_MISMATCH)},
                       workers);
    workers.stop();
    // Both calls progress on the RPC pool, independently of the DFS pool.
    for (auto* peer : {&server, &second}) {
        auto observed = peer->first_report.get_future();
        ASSERT_EQ(observed.wait_for(3s), std::future_status::ready);
    }
    const auto first = server.Calls();
    EXPECT_EQ(first.feedback, 1);
    ASSERT_EQ(first.reports.size(), 2u);
    EXPECT_EQ(first.reports[0].bucket_id, 7);
    EXPECT_EQ(first.reports[1].bucket_id, 9);
    const auto other = second.Calls();
    EXPECT_EQ(other.feedback, 1);
    ASSERT_EQ(other.reports.size(), 1u);
    EXPECT_EQ(other.reports[0].bucket_id, 7);
}

}  // namespace
}  // namespace mooncake::moonindex
