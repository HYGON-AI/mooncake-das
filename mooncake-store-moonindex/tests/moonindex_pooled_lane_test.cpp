#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <iterator>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "moonindex/allocation_lane.h"
#include "moonindex/bucket_pool.h"
#include "scoped_temp_dir.h"

namespace mooncake::moonindex {
namespace {

using Clock = AllocationLane::Clock;
using namespace std::chrono_literals;
namespace fs = std::filesystem;
constexpr auto kOk = ErrorCode::OK;
constexpr auto kUnavailable = ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
const auto kEpoch = *ParseServerEpoch("550e8400-e29b-41d4-a716-446655440000");

class PooledLaneTest : public ::testing::Test {
   protected:
    ScopedTempDir root;
    PosixBucketFiles files{root.path().string()};
    ServerConfig config{.bucket_capacity = 8192,
                        .write_lanes_per_server = 1,
                        .bucket_create_concurrency = 1,
                        .object_index_shards = 16};
    BucketSlabPool slabs;
    LocalBucketTable table{slabs, 8};
    ObjectIndex index{table, config.object_index_shards};
    std::atomic<bool> lease{true};
    std::atomic<bool> mounted{true};
    std::atomic<unsigned> lost{0};

    void SetUp() override { ASSERT_FALSE(root.path().empty()); }

    BucketPool::Hooks Hooks() {
        return {.lease_valid = [this] { return lease.load(); },
                .mount_healthy = [this] { return mounted.load(); },
                .on_fatal =
                    [this](BucketPool::FatalError reason) {
                        EXPECT_EQ(reason, BucketPool::FatalError::LeaseLost);
                        ++lost;
                    }};
    }

    BucketPool MakePool(BucketFiles& backend) {
        return BucketPool(config, kEpoch, backend, Hooks());
    }

    fs::path Path(uint32_t id) const {
        return root.path() / BucketRelativePath({kEpoch, id}).value();
    }

    size_t FileCount() const {
        fs::directory_iterator entries(root.path() / *EpochDirName(kEpoch));
        return std::distance(entries, fs::directory_iterator{});
    }

    void Start(BucketPool& pool) {
        ASSERT_EQ(pool.Start(), kOk);
        ASSERT_EQ(pool.WaitUntilReady(Clock::now() + 5s), kOk);
        ASSERT_EQ(FileCount(), config.ReadyBucketTarget());
        ASSERT_EQ(table.Size(), 0u);
    }
};

TEST_F(PooledLaneTest, TwoLanesActivateOnceAndRefillSharedReserve) {
    config.write_lanes_per_server = 2;
    config.bucket_create_concurrency = 2;
    auto pool = MakePool(files);
    AllocationLane left(pool, table, index), right(pool, table, index);
    EXPECT_EQ(left.ActivateInitialBucket(), kUnavailable);
    ASSERT_NO_FATAL_FAILURE(Start(pool));

    auto activate = std::async(std::launch::async,
                               [&] { return left.ActivateInitialBucket(); });
    const auto rc = right.ActivateInitialBucket();
    ASSERT_EQ(activate.get(), kOk);
    ASSERT_EQ(rc, kOk);
    const auto a = left.ActiveBucketId();
    const auto b = right.ActiveBucketId();
    ASSERT_NE(a, b);
    ASSERT_EQ(left.ActivateInitialBucket(), kOk);
    EXPECT_EQ(left.ActiveBucketId(), a);
    ASSERT_EQ(pool.WaitUntilReady(Clock::now() + 5s), kOk);
    EXPECT_EQ(FileCount(), 6u);
    EXPECT_EQ(table.Size(), 2u);
    for (auto id : {a, b}) {
        EXPECT_TRUE(pool.SnapshotForReconcile().CanCheck(id));
        auto bucket = table.Find(id);
        ASSERT_NE(bucket, nullptr);
        const auto snap = bucket->Snapshot();
        EXPECT_EQ(snap.state, LocalBucketState::ACTIVE);
        EXPECT_GT(snap.activated_at_s, 0u);
        EXPECT_EQ(snap.last_hit_sec, snap.activated_at_s);
        EXPECT_EQ(snap.append_tail, 0u);
        EXPECT_EQ(fs::file_size(Path(id)), config.bucket_capacity);
    }
    EXPECT_TRUE(left.SealActiveBucket());
    EXPECT_TRUE(right.SealActiveBucket());
    pool.Stop();
    EXPECT_EQ(FileCount(), 2u);
    EXPECT_TRUE(fs::exists(Path(a)));
    EXPECT_TRUE(fs::exists(Path(b)));
    EXPECT_EQ(lost, 0u);
}

TEST_F(PooledLaneTest, FullBucketSealsAndBothBucketsAcceptCompletion) {
    auto pool = MakePool(files);
    AllocationLane lane(pool, table, index);
    ASSERT_NO_FATAL_FAILURE(Start(pool));
    ASSERT_EQ(lane.ActivateInitialBucket(), kOk);
    const auto old_id = lane.ActiveBucketId();
    ASSERT_EQ(pool.WaitUntilReady(Clock::now() + 5s), kOk);
    EXPECT_EQ(FileCount(), 3u);

    const auto result =
        lane.BatchPutStart({"c", {{"a", 4096}, {"b", 4096}, {"c", 4096}}});
    ASSERT_EQ(result.status, kOk);
    ASSERT_EQ(result.key_status, std::vector<ErrorCode>(3, kOk));
    ASSERT_EQ(result.allocated_items.size(), 3u);
    const auto new_id = lane.ActiveBucketId();
    ASSERT_NE(old_id, new_id);
    EXPECT_EQ(lane.RolloverCount(), 1u);
    auto old = table.Find(old_id);
    auto fresh = table.Find(new_id);
    ASSERT_NE(old, nullptr);
    ASSERT_NE(fresh, nullptr);
    EXPECT_EQ(old->State(), LocalBucketState::SEALED);
    EXPECT_EQ(old->AppendTail(), config.bucket_capacity);
    EXPECT_GT(old->Snapshot().sealed_at_s, 0u);
    EXPECT_EQ(fresh->State(), LocalBucketState::ACTIVE);
    EXPECT_EQ(fresh->AppendTail(), 4096u);

    BatchPutEndRequest end;
    end.client_id = "c";
    for (size_t i = 0; i < 3; ++i) {
        const auto& item = result.allocated_items[i];
        const auto id = static_cast<uint32_t>(item.shard_idx);
        const std::string key(1, 'a' + i);
        ASSERT_EQ(item.input_index, i);
        ASSERT_EQ(item.file_path, *FormatServerEpoch(kEpoch));
        ASSERT_EQ(id, i == 2 ? new_id : old_id);
        ASSERT_EQ(item.offset, i == 1 ? 4096u : 0u);
        EXPECT_FALSE(index.Exists(key));
        std::fstream file(Path(id), std::ios::in | std::ios::out);
        const std::string data(4096, key.front());
        ASSERT_TRUE(file.seekp(item.offset).write(data.data(), data.size()));
        file.close();
        ASSERT_TRUE(file);
        end.items.push_back({key, kEpoch, id, item.offset,
                             i == 1 ? PutAction::REVOKE : PutAction::END,
                             std::nullopt});
    }
    auto done = HandleBatchPutEnd(config, kEpoch, index, end);
    ASSERT_EQ(done.status, kOk);
    EXPECT_EQ(done.key_status, std::vector<ErrorCode>(3, kOk));
    EXPECT_FALSE(index.Exists("b"));
    for (const auto& key : {"a", "c"}) {
        const auto meta = index.Lookup(key, 1);
        ASSERT_TRUE(meta);
        std::ifstream file(Path(meta->bucket_id));
        std::string data(meta->object_size, '\0');
        ASSERT_TRUE(file.seekg(meta->offset).read(data.data(), data.size()));
        EXPECT_EQ(data, std::string(4096, key[0]));
    }
    EXPECT_EQ(old->ValidBytes(), 4096u);
    EXPECT_EQ(fresh->ValidBytes(), 4096u);
    EXPECT_TRUE(lane.SealActiveBucket());
    pool.Stop();
    EXPECT_EQ(FileCount(), 2u);
    EXPECT_EQ(fs::file_size(Path(old_id)), config.bucket_capacity);
    EXPECT_EQ(fs::file_size(Path(new_id)), config.bucket_capacity);
}

TEST_F(PooledLaneTest, FailedActivationDoesNotRecycleOrDeleteHandoff) {
    auto pool = MakePool(files);
    AllocationLane lane(pool, table, index);
    ASSERT_NO_FATAL_FAILURE(Start(pool));
    // One creator makes the first handoff deterministic. Refuse its layout.
    auto conflict = table.RegisterPrecreated(1, config.bucket_capacity * 2);
    ASSERT_NE(conflict, nullptr);
    EXPECT_EQ(lane.ActivateInitialBucket(), ErrorCode::INTERNAL_ERROR);
    EXPECT_EQ(lane.ActiveBucketId(), 0u);
    EXPECT_EQ(conflict->State(), LocalBucketState::PRECREATED);
    ASSERT_EQ(lane.ActivateInitialBucket(), kOk);
    const auto next = lane.ActiveBucketId();
    EXPECT_NE(next, 1u);
    EXPECT_TRUE(lane.SealActiveBucket());
    pool.Stop();
    EXPECT_EQ(FileCount(), 2u);
    EXPECT_TRUE(fs::exists(Path(1)));
    EXPECT_TRUE(fs::exists(Path(next)));
}

TEST_F(PooledLaneTest, RolloverCannotReopenSealedBucket) {
    auto pool = MakePool(files);
    AllocationLane lane(pool, table, index);
    ASSERT_NO_FATAL_FAILURE(Start(pool));
    ASSERT_EQ(lane.ActivateInitialBucket(), kOk);
    auto conflict = table.RegisterActive(2, config.bucket_capacity, 1);
    ASSERT_NE(conflict, nullptr);
    ASSERT_TRUE(conflict->Seal(2, Clock::now(), false));

    const auto result =
        lane.BatchPutStart({"c", {{"a", 8192}, {"b", 1}, {"c", 1}}});
    constexpr auto err = ErrorCode::INTERNAL_ERROR;
    ASSERT_EQ(result.status, kOk);
    EXPECT_EQ(result.key_status, (std::vector<ErrorCode>{kOk, err, err}));
    ASSERT_EQ(result.allocated_items.size(), 1u);
    EXPECT_EQ(result.allocated_items.front().shard_idx, 1);
    EXPECT_EQ(index.EntryCount(), 1u);
    EXPECT_EQ(lane.ActiveBucketId(), 0u);
    EXPECT_EQ(lane.RolloverCount(), 0u);
    EXPECT_EQ(conflict->State(), LocalBucketState::SEALED);
    EXPECT_EQ(conflict->AppendTail(), 0u);

    ASSERT_EQ(pool.WaitUntilReady(Clock::now() + 5s), kOk);
    const auto retry = lane.BatchPutStart({"c", {{"b", 1}, {"c", 1}}});
    ASSERT_EQ(retry.key_status, std::vector<ErrorCode>(2, kOk));
    EXPECT_EQ(lane.ActiveBucketId(), 3u);
    EXPECT_EQ(lane.RolloverCount(), 1u);
    EXPECT_TRUE(lane.SealActiveBucket());
    pool.Stop();
    EXPECT_EQ(FileCount(), 3u);
    EXPECT_TRUE(fs::exists(Path(2)));
}

// Keep the real pool and POSIX backend. Delay just the first refill so
// the two initial buckets can run out while a request is in progress.
class SlowRefill : public BucketFiles {
   public:
    explicit SlowRefill(PosixBucketFiles& files) : files_(files) {}

    BucketCreation Create(const BucketKey& key, uint64_t size) override {
        return CreateGuarded(key, size, [] { return true; });
    }

    BucketCreation CreateGuarded(
        const BucketKey& key, uint64_t size,
        const std::function<bool()>& can_create) override {
        if (key.bucket_id == 3) {
            blocked.set_value();
            EXPECT_EQ(resume.get_future().wait_for(5s),
                      std::future_status::ready);
        }
        return files_.CreateGuarded(key, size, can_create);
    }

    int Remove(const BucketFile& file,
               const std::function<bool()>& can_remove) override {
        return files_.Remove(file, can_remove);
    }

    std::promise<void> blocked;
    std::promise<void> resume;

   private:
    PosixBucketFiles& files_;
};

TEST_F(PooledLaneTest, TimeoutKeepsPrefixAndRetryUsesLateRefill) {
    SlowRefill slow(files);
    auto pool = MakePool(slow);
    AllocationLane lane(pool, table, index);
    ASSERT_NO_FATAL_FAILURE(Start(pool));
    ASSERT_EQ(lane.ActivateInitialBucket(), kOk);
    ASSERT_EQ(slow.blocked.get_future().wait_for(2s),
              std::future_status::ready);

    // The absolute RPC deadline wins over both the request's original
    // timeout and the pool's default 200 ms rollover budget.
    constexpr auto empty = ErrorCode::NO_AVAILABLE_HANDLE;
    const auto start = Clock::now();
    const auto result = lane.BatchPutStart(
        {"c", {{"a", 8192}, {"b", 8192}, {"c", 1}, {"d", 1}}, 3000},
        start + 35ms);
    const auto elapsed = Clock::now() - start;
    EXPECT_GE(elapsed, 35ms);
    EXPECT_LT(elapsed, 200ms);
    ASSERT_EQ(result.status, kOk);
    EXPECT_EQ(result.key_status,
              (std::vector<ErrorCode>{kOk, kOk, empty, empty}));
    ASSERT_EQ(result.allocated_items.size(), 2u);
    EXPECT_EQ(lane.ActiveBucketId(), 0u);
    EXPECT_EQ(lane.RolloverCount(), 1u);
    EXPECT_EQ(index.EntryCount(), 2u);
    for (uint32_t i = 0; i < 2; ++i) {
        const auto& item = result.allocated_items[i];
        EXPECT_EQ(item.input_index, i);
        ASSERT_EQ(item.shard_idx, static_cast<int32_t>(i + 1));
        auto old = table.Find(i + 1);
        ASSERT_NE(old, nullptr);
        EXPECT_EQ(old->State(), LocalBucketState::SEALED);
        EXPECT_EQ(old->AppendTail(), config.bucket_capacity);
    }
    const auto done = HandleBatchPutEnd(
        config, kEpoch, index,
        {{{"a", kEpoch, 1, 0, PutAction::END, std::nullopt},
          {"b", kEpoch, 2, 0, PutAction::REVOKE, std::nullopt}},
         "c"});
    ASSERT_EQ(done.status, kOk);
    EXPECT_EQ(done.key_status, std::vector<ErrorCode>(2, kOk));
    EXPECT_TRUE(index.Exists("a"));
    EXPECT_FALSE(index.Exists("b"));

    const BatchPutStartRequest suffix{"c", {{"c", 1}, {"d", 1}}, 3000};
    const auto again = Clock::now();
    const auto retry = lane.BatchPutStart(suffix);
    const auto waited = Clock::now() - again;
    EXPECT_GE(waited, 200ms);
    EXPECT_LT(waited, 2s);
    EXPECT_EQ(retry.key_status, std::vector<ErrorCode>(2, empty));
    EXPECT_TRUE(retry.allocated_items.empty());
    EXPECT_EQ(lane.ActiveBucketId(), 0u);
    EXPECT_EQ(lane.RolloverCount(), 1u);

    slow.resume.set_value();
    ASSERT_EQ(pool.WaitUntilReady(Clock::now() + 5s), kOk);
    const auto recovered = lane.BatchPutStart(suffix);
    ASSERT_EQ(recovered.status, kOk);
    ASSERT_EQ(recovered.key_status, std::vector<ErrorCode>(2, kOk));
    ASSERT_EQ(recovered.allocated_items.size(), 2u);
    EXPECT_EQ(lane.ActiveBucketId(), 3u);
    EXPECT_EQ(lane.RolloverCount(), 2u);
    EXPECT_EQ(recovered.allocated_items[0].shard_idx, 3);
    EXPECT_EQ(recovered.allocated_items[0].offset, 0u);
    EXPECT_EQ(recovered.allocated_items[1].offset, 4096u);
    EXPECT_TRUE(lane.SealActiveBucket());
    pool.Stop();
    EXPECT_EQ(FileCount(), 3u);
}

TEST_F(PooledLaneTest, StopCancelsRefillAndFencesActiveLane) {
    SlowRefill slow(files);
    auto pool = MakePool(slow);
    AllocationLane lane(pool, table, index);
    ASSERT_NO_FATAL_FAILURE(Start(pool));
    ASSERT_EQ(lane.ActivateInitialBucket(), kOk);
    ASSERT_EQ(slow.blocked.get_future().wait_for(2s),
              std::future_status::ready);
    const auto id = lane.ActiveBucketId();
    auto stopping = std::async(std::launch::async, [&] { pool.Stop(); });
    EXPECT_EQ(pool.WaitUntilReady(Clock::now() + 2s), kUnavailable);
    EXPECT_EQ(lane.BatchPutStart({"c", {{"a", 1}}}).status, kUnavailable);
    slow.resume.set_value();
    stopping.get();
    EXPECT_EQ(index.EntryCount(), 0u);
    EXPECT_EQ(FileCount(), 1u);
    EXPECT_TRUE(fs::exists(Path(id)));
    EXPECT_EQ(lost, 0u);
}

TEST_F(PooledLaneTest, UnhealthyMountRefusesRolloverUntilRecovery) {
    auto pool = MakePool(files);
    AllocationLane lane(pool, table, index);
    ASSERT_NO_FATAL_FAILURE(Start(pool));
    ASSERT_EQ(lane.ActivateInitialBucket(), kOk);
    const auto full = lane.BatchPutStart({"c", {{"full", 8192}}});
    ASSERT_EQ(full.key_status, std::vector<ErrorCode>{kOk});
    const auto old = table.Find(lane.ActiveBucketId());
    ASSERT_NE(old, nullptr);
    ASSERT_EQ(old->State(), LocalBucketState::ACTIVE);

    mounted = false;
    const BatchPutStartRequest req{"c", {{"new", 1}, {"tail", 1}}};
    const auto failed = lane.BatchPutStart(req);
    ASSERT_EQ(failed.status, kOk);
    EXPECT_EQ(failed.key_status, std::vector<ErrorCode>(2, kUnavailable));
    EXPECT_TRUE(failed.allocated_items.empty());
    EXPECT_EQ(old->State(), LocalBucketState::SEALED);
    EXPECT_EQ(lane.ActiveBucketId(), 0u);
    EXPECT_EQ(index.EntryCount(), 1u);

    mounted = true;
    const auto recovered = lane.BatchPutStart(req);
    ASSERT_EQ(recovered.key_status, std::vector<ErrorCode>(2, kOk));
    EXPECT_NE(lane.ActiveBucketId(), old->BucketId());
    EXPECT_EQ(old->State(), LocalBucketState::SEALED);
    EXPECT_EQ(lost, 0u);
}

TEST_F(PooledLaneTest, ActiveLaneSharesIrreversibleLeaseFence) {
    auto pool = MakePool(files);
    AllocationLane lane(pool, table, index);
    ASSERT_NO_FATAL_FAILURE(Start(pool));
    ASSERT_EQ(lane.ActivateInitialBucket(), kOk);
    const auto active = table.Find(lane.ActiveBucketId());
    ASSERT_NE(active, nullptr);
    ASSERT_EQ(pool.WaitUntilReady(Clock::now() + 5s), kOk);

    lease = false;
    const BatchPutStartRequest req{"c", {{"a", 1}}};
    EXPECT_EQ(lane.BatchPutStart(req).status, kUnavailable);
    lease = true;
    EXPECT_EQ(lane.ActivateInitialBucket(), kUnavailable);
    EXPECT_EQ(lane.BatchPutStart(req).status, kUnavailable);
    EXPECT_EQ(active->AppendTail(), 0u);
    EXPECT_EQ(index.EntryCount(), 0u);
    pool.Stop();
    EXPECT_EQ(lost, 1u);
    EXPECT_EQ(FileCount(), 3u);
}

TEST_F(PooledLaneTest, LeaseLossAtHandoffSuppressesEntireReply) {
    auto hooks = Hooks();
    const auto caller = std::this_thread::get_id();
    bool armed = false;
    hooks.mount_healthy = [&] {
        // Only the foreground Acquire observes this injection. A worker
        // cannot trip it before the first item has been reserved.
        if (std::this_thread::get_id() == caller && armed) lease = false;
        return true;
    };
    BucketPool pool(config, kEpoch, files, hooks);
    AllocationLane lane(pool, table, index);
    ASSERT_NO_FATAL_FAILURE(Start(pool));
    ASSERT_EQ(lane.ActivateInitialBucket(), kOk);
    ASSERT_EQ(pool.WaitUntilReady(Clock::now() + 5s), kOk);

    armed = true;
    const auto result = lane.BatchPutStart({"c", {{"a", 8192}, {"b", 1}}});
    EXPECT_EQ(result.status, kUnavailable);
    EXPECT_TRUE(result.key_status.empty());
    EXPECT_TRUE(result.allocated_items.empty());
    EXPECT_EQ(index.EntryCount(), 1u);
    EXPECT_FALSE(index.Exists("a"));
    EXPECT_EQ(lane.ActiveBucketId(), 0u);
    pool.Stop();
    EXPECT_EQ(lost, 1u);
    EXPECT_EQ(FileCount(), 3u);
}

}  // namespace
}  // namespace mooncake::moonindex
