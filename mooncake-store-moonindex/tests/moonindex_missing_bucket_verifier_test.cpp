#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <future>
#include <limits>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include <ylt/coro_rpc/coro_rpc_client.hpp>

#include "moonindex/allocation_lane.h"
#include "moonindex/bucket_arena.h"
#include "moonindex/bucket_pool.h"
#include "moonindex/config.h"
#include "moonindex/data_handlers.h"
#include "moonindex/local_bucket_table.h"
#include "moonindex/missing_bucket_verifier.h"
#include "moonindex/object_index.h"
#include "moonindex/rpc_contract.h"
#include "moonindex/rpc_server.h"
#include "moonindex/types.h"

#ifdef __linux__
#include "dfs_filesystem.h"
#include "moonindex/server_mount.h"
#include "scoped_temp_dir.h"
#endif

namespace mooncake::moonindex {
namespace {

using namespace std::chrono_literals;
using Clock = MissingBucketVerifier::Clock;
using Verify = MissingBucketVerifyStatus;

constexpr uint64_t kBucketCapacity = 64 * 1024;
constexpr uint64_t kAlignment = 4096;

ServerEpoch MakeEpoch(const char* text) {
    auto parsed = ParseServerEpoch(text);
    EXPECT_TRUE(parsed.has_value());
    return parsed.value_or(ServerEpoch{});
}

const ServerEpoch kLocalEpoch =
    MakeEpoch("11111111-1111-4111-8111-111111111111");
const ServerEpoch kOtherEpoch =
    MakeEpoch("22222222-2222-4222-8222-222222222222");

ServerConfig MakeTestConfig() {
    ServerConfig config;
    config.bucket_capacity = kBucketCapacity;
    config.alignment = kAlignment;
    config.write_lanes_per_server = 1;
    config.object_index_shards = 16;
    config.rpc_io_threads = 1;
    config.read_pool_threads = 2;
    config.read_pool_queue_size = 32;
    config.write_lane_queue_size = 32;
    config.write_end_pool_threads = 2;
    config.write_end_queue_size = 32;
    config.invalidate_queue_size = 32;
    config.server_missing_bucket_cooldown_ms = 10000;
    return config;
}

class FakeClock {
   public:
    Clock::time_point Now() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return now_;
    }

    void Advance(std::chrono::milliseconds delta) {
        std::lock_guard<std::mutex> lock(mutex_);
        now_ += delta;
    }

   private:
    mutable std::mutex mutex_;
    Clock::time_point now_{Clock::time_point(1000s)};
};

template <auto Method, typename Req>
auto CallRpc(uint16_t port, const Req& req) {
    coro_rpc::coro_rpc_client client;
    auto ec = async_simple::coro::syncAwait(
        client.connect("127.0.0.1", std::to_string(port)));
    EXPECT_EQ(ec, coro_rpc::errc::ok);
    return async_simple::coro::syncAwait(client.call<Method>(req));
}

TEST(MissingBucketVerifierTest, LocalRepairRequiresTwoTrustedMissingProbes) {
    using Probe = BucketFileProbeStatus;
    BucketSlabPool slabs;
    LocalBucketTable table(slabs);
    FakeClock clock;
    for (uint32_t id = 1; id <= 5; ++id) {
        ASSERT_NE(table.RegisterActive(id, kBucketCapacity, 100), nullptr);
    }
    ASSERT_TRUE(table.Seal(5, 101, clock.Now(), false));
    unsigned client_probes = 0;
    MissingBucketVerifier verifier(MakeTestConfig(), kLocalEpoch, table,
                                   {.probe_bucket_file =
                                        [&](const BucketKey&) {
                                            ++client_probes;
                                            return Probe::kMissing;
                                        },
                                    .now_mono = [&] { return clock.Now(); }});

    bool serving = true;
    std::vector<uint32_t> retired;
    std::vector<unsigned> calls(6);
    MissingBucketVerifier::Hooks local;
    local.lease_valid = [&] { return serving; };
    local.probe_bucket_file = [&](const BucketKey& key) {
        EXPECT_EQ(key.server_epoch, kLocalEpoch);
        const auto id = key.bucket_id;
        const auto n = ++calls.at(id);
        if (id == 1 && n == 2) return Probe::kExists;
        if (id == 2 && n == 2) return Probe::kUnavailable;
        if (id == 3) return Probe::kUnavailable;
        if (id == 4 && n == 2) serving = false;
        return Probe::kMissing;
    };
    local.on_bucket_retired = [&](uint32_t id, Clock::time_point) {
        EXPECT_TRUE(serving);
        retired.push_back(id);
    };
    for (uint32_t id = 1; id <= 4; ++id) {
        EXPECT_FALSE(verifier.VerifyLocalMissing(id, local));
        EXPECT_EQ(table.Find(id)->State(), LocalBucketState::ACTIVE);
    }
    EXPECT_TRUE(retired.empty());
    EXPECT_FALSE(verifier.VerifyLocalMissing(5, local));
    EXPECT_EQ(calls, (std::vector<unsigned>{0, 2, 2, 1, 2, 0}));
    serving = true;
    EXPECT_TRUE(verifier.VerifyLocalMissing(5, local));
    EXPECT_EQ(calls[5], 2u);
    EXPECT_EQ(table.Find(5)->State(), LocalBucketState::RETIRING);
    EXPECT_FALSE(verifier.VerifyLocalMissing(5, local));
    EXPECT_EQ(calls[5], 2u);

    // A client report shares the cooldown after a local probe error.
    auto reply = verifier.HandleBatch(RpcCallContext{},
                                      {"c", {{kLocalEpoch, 2}}, "missing"});
    ASSERT_EQ(reply.status, ErrorCode::OK);
    ASSERT_EQ(reply.results.size(), 1u);
    EXPECT_EQ(reply.results[0], Verify::VERIFY_UNAVAILABLE);
    EXPECT_EQ(client_probes, 0u);
    clock.Advance(10s);
    EXPECT_TRUE(verifier.VerifyLocalMissing(2, local));
    EXPECT_EQ(calls[2], 4u);
    EXPECT_EQ(retired, (std::vector<uint32_t>{5, 2}));
}

TEST(MissingBucketVerifierTest, LocalGuardFencesRetirementUnderBucketLock) {
    BucketSlabPool slabs;
    LocalBucketTable table(slabs);
    ASSERT_NE(table.RegisterActive(1, kBucketCapacity, 100), nullptr);
    RetireRequest request;
    request.allow_active = true;
    request.can_retire = [] { return false; };
    EXPECT_EQ(table.TryRetire(1, request), RetireResult::kUnauthorized);
    EXPECT_EQ(table.Find(1)->State(), LocalBucketState::ACTIVE);
}

TEST(MissingBucketVerifierTest, FourReplyStatusesAndBucketStates) {
    BucketSlabPool slabs;
    LocalBucketTable table(slabs);
    FakeClock clock;

    ASSERT_NE(table.RegisterActive(1, kBucketCapacity, 100), nullptr);
    ASSERT_NE(table.RegisterActive(2, kBucketCapacity, 100), nullptr);
    ASSERT_TRUE(table.Seal(2, 101, clock.Now(), /*low_utilization=*/false));
    ASSERT_NE(table.RegisterActive(3, kBucketCapacity, 100), nullptr);
    ASSERT_NE(table.RegisterActive(4, kBucketCapacity, 100), nullptr);
    ASSERT_NE(table.RegisterActive(5, kBucketCapacity, 100), nullptr);
    ASSERT_NE(table.RegisterActive(6, kBucketCapacity, 100), nullptr);
    ASSERT_NE(table.RegisterPrecreated(7, kBucketCapacity), nullptr);

    RetireRequest retire_req;
    retire_req.allow_active = true;
    retire_req.check_submission_protection = false;
    ASSERT_EQ(table.TryRetire(5, retire_req), RetireResult::kRetired);
    ASSERT_EQ(table.TryRetire(6, retire_req), RetireResult::kRetired);
    ASSERT_TRUE(table.MarkCleaning(6));

    std::vector<uint32_t> probed_ids;
    std::vector<uint32_t> retired_callbacks;

    MissingBucketVerifier verifier(
        MakeTestConfig(), kLocalEpoch, table,
        {.probe_bucket_file =
             [&](const BucketKey& key) {
                 EXPECT_EQ(key.server_epoch, kLocalEpoch);
                 probed_ids.push_back(key.bucket_id);
                 if (key.bucket_id == 1 || key.bucket_id == 2) {
                     return BucketFileProbeStatus::kMissing;
                 }
                 if (key.bucket_id == 3) {
                     return BucketFileProbeStatus::kExists;
                 }
                 return BucketFileProbeStatus::kUnavailable;
             },
         .on_bucket_retired =
             [&](uint32_t bucket_id, Clock::time_point) {
                 retired_callbacks.push_back(bucket_id);
             },
         .now_mono = [&] { return clock.Now(); }});

    RpcCallContext ctx{};
    // Empty batch succeeds without touching disk.
    auto empty = verifier.HandleBatch(ctx, {"c1", {}, "dfs_read_missing"});
    EXPECT_EQ(empty.status, ErrorCode::OK);
    EXPECT_TRUE(empty.results.empty());

    // Advance only 1s (< 33s submission protection); SEALED bucket 2 must still
    // retire immediately once ENOENT is confirmed.
    clock.Advance(1000ms);
    const uint32_t overflow_id =
        static_cast<uint32_t>(std::numeric_limits<int32_t>::max()) + 1u;
    BatchInvalidateDfsBucketsRequest req{
        "c1",
        {{kLocalEpoch, 1},
         {kLocalEpoch, 2},
         {kLocalEpoch, 3},
         {kLocalEpoch, 4},
         {kLocalEpoch, 5},
         {kLocalEpoch, 6},
         {kLocalEpoch, 7},
         {kLocalEpoch, 999},
         {kLocalEpoch, 0},
         {kLocalEpoch, overflow_id}},
        "dfs_read_missing"};
    auto resp = verifier.HandleBatch(ctx, req);
    ASSERT_EQ(resp.status, ErrorCode::OK);
    EXPECT_EQ(resp.results,
              (std::vector<Verify>{Verify::MARKED_CLEANING,
                                   Verify::MARKED_CLEANING,
                                   Verify::STILL_EXISTS_ON_DFS,
                                   Verify::VERIFY_UNAVAILABLE,
                                   Verify::ALREADY_CLEANING_OR_DELETED,
                                   Verify::ALREADY_CLEANING_OR_DELETED,
                                   Verify::VERIFY_UNAVAILABLE,
                                   Verify::ALREADY_CLEANING_OR_DELETED,
                                   Verify::VERIFY_UNAVAILABLE,
                                   Verify::VERIFY_UNAVAILABLE}));

    EXPECT_EQ(probed_ids, (std::vector<uint32_t>{1, 1, 2, 2, 3, 4}));
    EXPECT_EQ(retired_callbacks, (std::vector<uint32_t>{1, 2}));
    EXPECT_EQ(table.Find(1)->State(), LocalBucketState::RETIRING);
    EXPECT_EQ(table.Find(2)->State(), LocalBucketState::RETIRING);
    EXPECT_EQ(table.Find(3)->State(), LocalBucketState::ACTIVE);
    EXPECT_EQ(table.Find(4)->State(), LocalBucketState::ACTIVE);
    EXPECT_EQ(table.Find(7)->State(), LocalBucketState::PRECREATED);

    // Repeating reports for newly retired buckets returns
    // ALREADY_CLEANING_OR_DELETED in memory with zero additional disk probes.
    auto again = verifier.HandleBatch(
        ctx, {"c2", {{kLocalEpoch, 1}, {kLocalEpoch, 2}}, "dfs_read_missing"});
    ASSERT_EQ(again.status, ErrorCode::OK);
    EXPECT_EQ(again.results,
              (std::vector<Verify>{Verify::ALREADY_CLEANING_OR_DELETED,
                                   Verify::ALREADY_CLEANING_OR_DELETED}));
    EXPECT_EQ(probed_ids.size(), 6u);

    const auto metrics = verifier.MetricsSnapshot();
    EXPECT_EQ(metrics.marked_cleaning_total, 2u);
    EXPECT_EQ(metrics.already_cleaning_or_deleted_total, 5u);
    EXPECT_EQ(metrics.still_exists_total, 1u);
    EXPECT_EQ(metrics.verify_unavailable_total, 4u);
    EXPECT_EQ(metrics.disk_probes_total, 6u);
}

TEST(MissingBucketVerifierTest, CrossEpochRejectedWithoutDiskProbe) {
    BucketSlabPool slabs;
    LocalBucketTable table(slabs);
    ASSERT_NE(table.RegisterActive(1, kBucketCapacity, 100), nullptr);

    std::atomic<int> probes{0};
    MissingBucketVerifier verifier(
        MakeTestConfig(), kLocalEpoch, table,
        {.probe_bucket_file = [&](const BucketKey&) {
            ++probes;
            return BucketFileProbeStatus::kMissing;
        }});

    RpcCallContext ctx{};
    auto pure_cross = verifier.HandleBatch(
        ctx, {"c1", {{kOtherEpoch, 1}}, "dfs_read_missing"});
    ASSERT_EQ(pure_cross.status, ErrorCode::OK);
    EXPECT_EQ(pure_cross.results,
              (std::vector<Verify>{Verify::VERIFY_UNAVAILABLE}));

    auto mixed = verifier.HandleBatch(
        ctx, {"c1", {{kLocalEpoch, 1}, {kOtherEpoch, 2}}, "dfs_read_missing"});
    ASSERT_EQ(mixed.status, ErrorCode::OK);
    EXPECT_EQ(mixed.results, (std::vector<Verify>{Verify::VERIFY_UNAVAILABLE,
                                                  Verify::VERIFY_UNAVAILABLE}));

    EXPECT_EQ(probes.load(), 0);
    EXPECT_EQ(table.Find(1)->State(), LocalBucketState::ACTIVE);
}

TEST(MissingBucketVerifierTest, InBatchDedupAndTenSecondCooldown) {
    BucketSlabPool slabs;
    LocalBucketTable table(slabs);
    FakeClock clock;
    ASSERT_NE(table.RegisterActive(10, kBucketCapacity, 100), nullptr);
    ASSERT_NE(table.RegisterActive(11, kBucketCapacity, 100), nullptr);

    BucketFileProbeStatus status_10 = BucketFileProbeStatus::kExists;
    BucketFileProbeStatus status_11 = BucketFileProbeStatus::kUnavailable;
    std::atomic<int> probes_10{0};
    std::atomic<int> probes_11{0};

    MissingBucketVerifier verifier(
        MakeTestConfig(), kLocalEpoch, table,
        {.probe_bucket_file =
             [&](const BucketKey& key) {
                 if (key.bucket_id == 10) {
                     ++probes_10;
                     return status_10;
                 }
                 ++probes_11;
                 return status_11;
             },
         .now_mono = [&] { return clock.Now(); }});

    RpcCallContext ctx{};
    // Duplicate bucket 10 inside one batch probes once and preserves order.
    auto r1 = verifier.HandleBatch(
        ctx,
        {"c1",
         {{kLocalEpoch, 10}, {kLocalEpoch, 11}, {kLocalEpoch, 10}},
         "dfs_read_missing"});
    ASSERT_EQ(r1.status, ErrorCode::OK);
    EXPECT_EQ(r1.results, (std::vector<Verify>{Verify::STILL_EXISTS_ON_DFS,
                                               Verify::VERIFY_UNAVAILABLE,
                                               Verify::STILL_EXISTS_ON_DFS}));
    EXPECT_EQ(probes_10.load(), 1);
    EXPECT_EQ(probes_11.load(), 1);

    // At 9999 ms both buckets are still within the 10 s cooldown window.
    clock.Advance(9999ms);
    status_10 = BucketFileProbeStatus::kMissing;
    status_11 = BucketFileProbeStatus::kMissing;
    auto r2 = verifier.HandleBatch(
        ctx,
        {"c2", {{kLocalEpoch, 10}, {kLocalEpoch, 11}}, "dfs_read_missing"});
    ASSERT_EQ(r2.status, ErrorCode::OK);
    EXPECT_EQ(r2.results, (std::vector<Verify>{Verify::STILL_EXISTS_ON_DFS,
                                               Verify::VERIFY_UNAVAILABLE}));
    EXPECT_EQ(probes_10.load(), 1);
    EXPECT_EQ(probes_11.load(), 1);
    EXPECT_EQ(verifier.MetricsSnapshot().cooldown_hits_total, 2u);

    // If bucket 11 is retired externally during cooldown, in-memory state takes
    // precedence and immediately returns ALREADY_CLEANING_OR_DELETED.
    RetireRequest retire_req;
    retire_req.allow_active = true;
    retire_req.check_submission_protection = false;
    ASSERT_EQ(table.TryRetire(11, retire_req), RetireResult::kRetired);
    auto r3 = verifier.HandleBatch(
        ctx, {"c3", {{kLocalEpoch, 11}}, "dfs_read_missing"});
    ASSERT_EQ(r3.status, ErrorCode::OK);
    EXPECT_EQ(r3.results,
              (std::vector<Verify>{Verify::ALREADY_CLEANING_OR_DELETED}));
    EXPECT_EQ(probes_11.load(), 1);

    // At 10000 ms cooldown expires; bucket 10 re-probes and now retires.
    clock.Advance(1ms);
    auto r4 = verifier.HandleBatch(
        ctx, {"c4", {{kLocalEpoch, 10}}, "dfs_read_missing"});
    ASSERT_EQ(r4.status, ErrorCode::OK);
    EXPECT_EQ(r4.results, (std::vector<Verify>{Verify::MARKED_CLEANING}));
    EXPECT_EQ(probes_10.load(), 3);
    EXPECT_EQ(table.Find(10)->State(), LocalBucketState::RETIRING);
}

TEST(MissingBucketVerifierTest, ConcurrentSingleFlightDeduplicatesDiskProbes) {
    BucketSlabPool slabs;
    LocalBucketTable table(slabs);
    FakeClock clock;
    ASSERT_NE(table.RegisterActive(1, kBucketCapacity, 100), nullptr);
    ASSERT_NE(table.RegisterActive(2, kBucketCapacity, 100), nullptr);

    std::mutex gate_mutex;
    std::condition_variable gate_cv;
    bool entered = false;
    bool release = false;

    std::atomic<int> probes_1{0};
    std::atomic<int> probes_2{0};
    std::atomic<int> retired_2{0};

    MissingBucketVerifier verifier(
        MakeTestConfig(), kLocalEpoch, table,
        {.probe_bucket_file =
             [&](const BucketKey& key) {
                 {
                     std::unique_lock<std::mutex> lock(gate_mutex);
                     entered = true;
                     gate_cv.notify_all();
                     gate_cv.wait(lock, [&] { return release; });
                 }
                 if (key.bucket_id == 1) {
                     ++probes_1;
                     return BucketFileProbeStatus::kExists;
                 }
                 ++probes_2;
                 return BucketFileProbeStatus::kMissing;
             },
         .on_bucket_retired =
             [&](uint32_t bucket_id, Clock::time_point) {
                 if (bucket_id == 2) {
                     ++retired_2;
                 }
             },
         .now_mono = [&] { return clock.Now(); }});

    constexpr int kThreads = 8;
    // Case 1: concurrent reports for an existing bucket trigger 1 disk probe.
    std::vector<std::future<BatchInvalidateDfsBucketsResponse>> f1;
    f1.reserve(kThreads);
    for (int i = 0; i < kThreads; ++i) {
        f1.push_back(std::async(std::launch::async, [&, i] {
            return verifier.HandleBatch(
                RpcCallContext{},
                {"c" + std::to_string(i), {{kLocalEpoch, 1}}, "missing"});
        }));
    }
    {
        std::unique_lock<std::mutex> lock(gate_mutex);
        ASSERT_TRUE(
            gate_cv.wait_for(lock, 5s, [&] { return entered; }));
        std::this_thread::sleep_for(20ms);
        release = true;
    }
    gate_cv.notify_all();
    for (auto& fut : f1) {
        auto resp = fut.get();
        ASSERT_EQ(resp.status, ErrorCode::OK);
        EXPECT_EQ(resp.results,
                  (std::vector<Verify>{Verify::STILL_EXISTS_ON_DFS}));
    }
    EXPECT_EQ(probes_1.load(), 1);
    EXPECT_EQ(table.Find(1)->State(), LocalBucketState::ACTIVE);

    // Case 2: concurrent reports for a missing bucket share two probes.
    // exactly 1 caller observes MARKED_CLEANING, others ALREADY_CLEANING...
    {
        std::lock_guard<std::mutex> lock(gate_mutex);
        entered = false;
        release = false;
    }
    std::vector<std::future<BatchInvalidateDfsBucketsResponse>> f2;
    f2.reserve(kThreads);
    for (int i = 0; i < kThreads; ++i) {
        f2.push_back(std::async(std::launch::async, [&, i] {
            return verifier.HandleBatch(
                RpcCallContext{},
                {"c" + std::to_string(i), {{kLocalEpoch, 2}}, "missing"});
        }));
    }
    {
        std::unique_lock<std::mutex> lock(gate_mutex);
        ASSERT_TRUE(
            gate_cv.wait_for(lock, 5s, [&] { return entered; }));
        std::this_thread::sleep_for(20ms);
        release = true;
    }
    gate_cv.notify_all();
    int marked = 0;
    int already = 0;
    for (auto& fut : f2) {
        auto resp = fut.get();
        ASSERT_EQ(resp.status, ErrorCode::OK);
        ASSERT_EQ(resp.results.size(), 1u);
        if (resp.results[0] == Verify::MARKED_CLEANING) {
            ++marked;
        } else if (resp.results[0] == Verify::ALREADY_CLEANING_OR_DELETED) {
            ++already;
        } else {
            ADD_FAILURE() << "Unexpected status: "
                          << static_cast<int>(resp.results[0]);
        }
    }
    EXPECT_EQ(probes_2.load(), 2);
    EXPECT_EQ(marked, 1);
    EXPECT_EQ(already, kThreads - 1);
    EXPECT_EQ(retired_2.load(), 1);
    EXPECT_EQ(table.Find(2)->State(), LocalBucketState::RETIRING);
}

TEST(MissingBucketVerifierTest, LeaseLossAbortsWithoutRetiring) {
    BucketSlabPool slabs;
    LocalBucketTable table(slabs);
    ASSERT_NE(table.RegisterActive(1, kBucketCapacity, 100), nullptr);

    std::atomic<bool> lease_ok{false};
    std::atomic<int> probes{0};
    std::atomic<int> retired{0};

    MissingBucketVerifier verifier(
        MakeTestConfig(), kLocalEpoch, table,
        {.lease_valid = [&] { return lease_ok.load(); },
         .probe_bucket_file =
             [&](const BucketKey&) {
                 ++probes;
                 lease_ok.store(false);
                 return BucketFileProbeStatus::kMissing;
             },
         .on_bucket_retired = [&](uint32_t, Clock::time_point) { ++retired; }});

    RpcCallContext ctx{};
    // Already lost before entry -> 0 probes.
    auto r1 = verifier.HandleBatch(
        ctx, {"c1", {{kLocalEpoch, 1}}, "dfs_read_missing"});
    EXPECT_EQ(r1.status, ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    EXPECT_EQ(probes.load(), 0);

    // Lost during slow ENOENT probe -> refuses to retire.
    lease_ok.store(true);
    auto r2 = verifier.HandleBatch(
        ctx, {"c1", {{kLocalEpoch, 1}}, "dfs_read_missing"});
    EXPECT_EQ(r2.status, ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    EXPECT_EQ(probes.load(), 1);
    EXPECT_EQ(retired.load(), 0);
    EXPECT_EQ(table.Find(1)->State(), LocalBucketState::ACTIVE);
}

#ifdef __linux__
namespace fs = std::filesystem;

constexpr auto kAllowedEnv = "MOONCAKE_DFS_ALLOWED_FS_TYPES";
constexpr auto kCluster = "test-w1";
constexpr auto kMarkerFile = ".mooncake_dfs_root_identity";
constexpr auto kMarkerBody = "mooncake-dfs-root-identity-v1\ntest-w1\n11-22\n";

class PosixMissingBucketTest : public ::testing::Test {
   protected:
    ScopedTempDir temp;
    fs::path root = temp.path() / "buckets";
    fs::path marker = root / kMarkerFile;
    std::optional<std::string> prev_allowed;

    void SetUp() override {
        if (auto* env = std::getenv(kAllowedEnv)) {
            prev_allowed = env;
        }
        ASSERT_FALSE(temp.path().empty());
        ASSERT_TRUE(fs::create_directory(root));
        const auto fs_type = ReadDfsFilesystemType(root.string());
        ASSERT_FALSE(fs_type.empty());
        ASSERT_EQ(::setenv(kAllowedEnv, fs_type.c_str(), 1), 0);
        std::ofstream(marker) << kMarkerBody;
    }

    void TearDown() override {
        if (prev_allowed) {
            EXPECT_EQ(::setenv(kAllowedEnv, prev_allowed->c_str(), 1), 0);
        } else {
            EXPECT_EQ(::unsetenv(kAllowedEnv), 0);
        }
    }
};

TEST_F(PosixMissingBucketTest, ServerMountProbeHandlesMountAndNonEnoentErrors) {
    ServerMount mount(root.string(), kCluster);
    const BucketKey key{kLocalEpoch, 1};
    // Before Start(), probe must report unavailable.
    EXPECT_EQ(mount.ProbeBucketFile(key), BucketFileProbeStatus::kUnavailable);
    ASSERT_TRUE(mount.Start());

    const auto epoch_dir = root / EpochDirName(kLocalEpoch).value();
    const auto bucket_path = epoch_dir / BucketFileName(1).value();

    // Missing parent cannot establish absence of a particular file.
    EXPECT_EQ(mount.ProbeBucketFile(key), BucketFileProbeStatus::kUnavailable);

    // Create epoch dir and bucket file -> kExists.
    ASSERT_TRUE(fs::create_directory(epoch_dir));
    {
        std::ofstream out(bucket_path);
        out << "data";
    }
    EXPECT_EQ(mount.ProbeBucketFile(key), BucketFileProbeStatus::kExists);

    // Replace bucket file with symlink -> kUnavailable (not ENOENT).
    ASSERT_TRUE(fs::remove(bucket_path));
    fs::create_symlink(marker, bucket_path);
    EXPECT_EQ(mount.ProbeBucketFile(key), BucketFileProbeStatus::kUnavailable);

    // Replace bucket file with directory -> kUnavailable.
    ASSERT_TRUE(fs::remove(bucket_path));
    ASSERT_TRUE(fs::create_directory(bucket_path));
    EXPECT_EQ(mount.ProbeBucketFile(key), BucketFileProbeStatus::kUnavailable);

    // Remove bucket file -> confirmed ENOENT -> kMissing.
    ASSERT_TRUE(fs::remove(bucket_path));
    EXPECT_EQ(mount.ProbeBucketFile(key), BucketFileProbeStatus::kMissing);

    // Replace epoch dir with a regular file -> openat(O_DIRECTORY) ENOTDIR
    // (non-ENOENT, works identically even under root) -> kUnavailable.
    ASSERT_TRUE(fs::remove(epoch_dir));
    {
        std::ofstream out(epoch_dir);
        out << "not-a-dir";
    }
    EXPECT_EQ(mount.ProbeBucketFile(key), BucketFileProbeStatus::kUnavailable);

    // Replace epoch dir with symlink -> ELOOP -> kUnavailable.
    ASSERT_TRUE(fs::remove(epoch_dir));
    fs::create_symlink(root, epoch_dir);
    EXPECT_EQ(mount.ProbeBucketFile(key), BucketFileProbeStatus::kUnavailable);
    ASSERT_TRUE(fs::remove(epoch_dir));

    ASSERT_TRUE(fs::create_directory(epoch_dir));
    // Tampered root identity marker -> kUnavailable even when file is absent.
    std::ofstream(marker) << "mooncake-dfs-root-identity-v1\ntest-w1\n11-99\n";
    EXPECT_EQ(mount.ProbeBucketFile(key), BucketFileProbeStatus::kUnavailable);
    std::ofstream(marker) << kMarkerBody;
    EXPECT_EQ(mount.ProbeBucketFile(key), BucketFileProbeStatus::kMissing);

    // Disallowed fs type -> mount check fails -> kUnavailable.
    const auto saved_type = ReadDfsFilesystemType(root.string());
    ASSERT_EQ(::setenv(kAllowedEnv, "unrelated_fs_type", 1), 0);
    EXPECT_EQ(mount.ProbeBucketFile(key), BucketFileProbeStatus::kUnavailable);
    ASSERT_EQ(::setenv(kAllowedEnv, saved_type.c_str(), 1), 0);
    EXPECT_EQ(mount.ProbeBucketFile(key), BucketFileProbeStatus::kMissing);

    // Root directory swapped with a new dir carrying identical marker ->
    // inode mismatch -> kUnavailable.
    const auto moved = temp.path() / "moved_root";
    fs::rename(root, moved);
    ASSERT_TRUE(fs::create_directory(root));
    std::ofstream(root / kMarkerFile) << kMarkerBody;
    EXPECT_EQ(mount.ProbeBucketFile(key), BucketFileProbeStatus::kUnavailable);

    // Restore original root -> recovers.
    ASSERT_TRUE(fs::remove(root / kMarkerFile));
    ASSERT_TRUE(fs::remove(root));
    fs::rename(moved, root);
    EXPECT_EQ(mount.ProbeBucketFile(key), BucketFileProbeStatus::kMissing);

    mount.Stop();
    EXPECT_EQ(mount.ProbeBucketFile(key), BucketFileProbeStatus::kUnavailable);
}

TEST_F(PosixMissingBucketTest, RpcServerEndToEndRetiresActiveAndRollsLane) {
    ServerMount mount(root.string(), kCluster);
    ASSERT_TRUE(mount.Start());

    ServerConfig config = MakeTestConfig();
    FakeClock clock;
    PosixBucketFiles files(root.string());
    BucketPool pool(
        config, kLocalEpoch, files,
        {.lease_valid = [] { return true; },
         .mount_healthy = [&] { return mount.Healthy(); },
         .on_fatal = [](BucketPool::FatalError) {
             ADD_FAILURE() << "Unexpected fatal bucket pool error";
         }});
    ASSERT_EQ(pool.Start(), ErrorCode::OK);
    ASSERT_EQ(pool.WaitUntilReady(Clock::now() + 5s), ErrorCode::OK);

    BucketSlabPool slabs;
    LocalBucketTable table(slabs);
    ObjectIndex index(table, config.object_index_shards);
    AllocationLane lane(pool, table, index);
    ASSERT_EQ(lane.ActivateInitialBucket(Clock::now() + 5s), ErrorCode::OK);
    const uint32_t first_bucket = lane.ActiveBucketId();
    ASSERT_GT(first_bucket, 0u);

    std::atomic<uint32_t> retired_hook_id{0};
    MissingBucketVerifier verifier(
        config, kLocalEpoch, table,
        {.lease_valid = [&] { return pool.LeaseValidForAllocation(); },
         .probe_bucket_file =
             [&](const BucketKey& key) {
                 return mount.ProbeBucketFile(key);
             },
         .on_bucket_retired =
             [&](uint32_t id, Clock::time_point) { retired_hook_id.store(id); },
         .now_mono = [&] { return clock.Now(); }});

    auto handlers = MakeDataHandlers(pool, index, {&lane});
    handlers.batch_invalidate_dfs_buckets =
        [&verifier](const RpcCallContext& ctx,
                    const BatchInvalidateDfsBucketsRequest& req) {
            return verifier.HandleBatch(ctx, req);
        };

    RpcRuntimeHooks rpc_hooks;
    rpc_hooks.lease_valid = [&] { return pool.LeaseValidForAllocation(); };
    RpcServer server(config, kLocalEpoch, {"127.0.0.1", 0}, std::move(handlers),
                     std::move(rpc_hooks));
    ASSERT_EQ(server.Start(/*mark_ready=*/true), ErrorCode::OK);
    const uint16_t port = server.port();

    // Put & commit key "k1" into the active bucket.
    auto start_r = CallRpc<&MoonIndexRpcContract::BatchPutStart>(
        port, BatchPutStartRequest{"c1", {{"k1", 128}}, 5000});
    ASSERT_TRUE(start_r.has_value());
    ASSERT_EQ(start_r->status, ErrorCode::OK);
    ASSERT_EQ(start_r->allocated_items.size(), 1u);
    EXPECT_EQ(start_r->allocated_items[0].shard_idx,
              static_cast<int32_t>(first_bucket));

    auto end_r = CallRpc<&MoonIndexRpcContract::BatchPutEndV2>(
        port, BatchPutEndV2Request{
                  "c1",
                  kLocalEpoch,
                  {{"k1", first_bucket, start_r->allocated_items[0].offset,
                    42}}});
    ASSERT_TRUE(end_r.has_value());
    ASSERT_EQ(end_r->status, ErrorCode::OK);
    EXPECT_EQ(end_r->key_status, (std::vector<ErrorCode>{ErrorCode::OK}));

    // Real file exists -> STILL_EXISTS_ON_DFS, k1 remains readable.
    auto inv1 = CallRpc<&MoonIndexRpcContract::BatchInvalidateDfsBuckets>(
        port, BatchInvalidateDfsBucketsRequest{
                  "c1", {{kLocalEpoch, first_bucket}}, "dfs_read_missing"});
    ASSERT_TRUE(inv1.has_value());
    ASSERT_EQ(inv1->status, ErrorCode::OK);
    EXPECT_EQ(inv1->results,
              (std::vector<Verify>{Verify::STILL_EXISTS_ON_DFS}));
    EXPECT_EQ(table.Find(first_bucket)->State(), LocalBucketState::ACTIVE);

    auto get1 = CallRpc<&MoonIndexRpcContract::BatchGetReplicaList>(
        port, BatchGetReplicaListRequest{"c1", {"k1"}, 5000});
    ASSERT_TRUE(get1.has_value());
    ASSERT_EQ(get1->status, ErrorCode::OK);
    EXPECT_EQ(get1->items[0].status, ErrorCode::OK);

    // Cross-epoch report is rejected by RpcDispatcher without hitting disk.
    auto inv_cross = CallRpc<&MoonIndexRpcContract::BatchInvalidateDfsBuckets>(
        port, BatchInvalidateDfsBucketsRequest{
                  "c1", {{kOtherEpoch, first_bucket}}, "dfs_read_missing"});
    ASSERT_TRUE(inv_cross.has_value());
    ASSERT_EQ(inv_cross->status, ErrorCode::OK);
    EXPECT_EQ(inv_cross->results,
              (std::vector<Verify>{Verify::VERIFY_UNAVAILABLE}));

    // Physically delete the bucket file; within 10s cooldown it stays cached.
    const auto bucket_path =
        root / BucketRelativePath({kLocalEpoch, first_bucket}).value();
    ASSERT_TRUE(fs::remove(bucket_path));
    auto inv_cool = CallRpc<&MoonIndexRpcContract::BatchInvalidateDfsBuckets>(
        port, BatchInvalidateDfsBucketsRequest{
                  "c2", {{kLocalEpoch, first_bucket}}, "dfs_read_missing"});
    ASSERT_TRUE(inv_cool.has_value());
    EXPECT_EQ(inv_cool->results,
              (std::vector<Verify>{Verify::STILL_EXISTS_ON_DFS}));

    // Advance past 10s cooldown -> real stat ENOENT -> retires ACTIVE bucket!
    clock.Advance(10000ms);
    auto inv2 = CallRpc<&MoonIndexRpcContract::BatchInvalidateDfsBuckets>(
        port, BatchInvalidateDfsBucketsRequest{
                  "c3", {{kLocalEpoch, first_bucket}}, "dfs_read_missing"});
    ASSERT_TRUE(inv2.has_value());
    ASSERT_EQ(inv2->status, ErrorCode::OK);
    EXPECT_EQ(inv2->results, (std::vector<Verify>{Verify::MARKED_CLEANING}));
    EXPECT_EQ(retired_hook_id.load(), first_bucket);
    EXPECT_EQ(table.Find(first_bucket)->State(), LocalBucketState::RETIRING);

    // Immediate logical invalidation: reads return MISS / 0.
    auto get2 = CallRpc<&MoonIndexRpcContract::BatchGetReplicaList>(
        port, BatchGetReplicaListRequest{"c1", {"k1"}, 5000});
    ASSERT_TRUE(get2.has_value());
    ASSERT_EQ(get2->status, ErrorCode::OK);
    EXPECT_EQ(get2->items[0].status, ErrorCode::OBJECT_NOT_FOUND);

    auto exist2 = CallRpc<&MoonIndexRpcContract::BatchExistKey>(
        port, BatchExistKeyRequest{"c1", {"k1"}, 5000});
    ASSERT_TRUE(exist2.has_value());
    ASSERT_EQ(exist2->status, ErrorCode::OK);
    EXPECT_EQ(exist2->exists, (std::vector<uint8_t>{0}));

    // Subsequent write automatically rolls over to a fresh bucket from pool.
    auto start2 = CallRpc<&MoonIndexRpcContract::BatchPutStart>(
        port, BatchPutStartRequest{"c1", {{"k2", 128}}, 5000});
    ASSERT_TRUE(start2.has_value());
    ASSERT_EQ(start2->status, ErrorCode::OK);
    ASSERT_EQ(start2->allocated_items.size(), 1u);
    EXPECT_NE(start2->allocated_items[0].shard_idx,
              static_cast<int32_t>(first_bucket));

    // Another report for the already-retired bucket returns ALREADY_CLEANING...
    auto inv3 = CallRpc<&MoonIndexRpcContract::BatchInvalidateDfsBuckets>(
        port, BatchInvalidateDfsBucketsRequest{
                  "c4", {{kLocalEpoch, first_bucket}}, "dfs_read_missing"});
    ASSERT_TRUE(inv3.has_value());
    EXPECT_EQ(inv3->results,
              (std::vector<Verify>{Verify::ALREADY_CLEANING_OR_DELETED}));

    server.Stop();
    pool.Stop();
    mount.Stop();
}
#endif

}  // namespace
}  // namespace mooncake::moonindex
