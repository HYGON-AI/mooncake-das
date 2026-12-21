#include <gtest/gtest.h>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <future>
#include <set>

#ifndef _WIN32
#include <cstdlib>
#include <filesystem>
#include <fstream>
#endif

#include "moonindex/bucket_pool.h"

namespace mooncake::moonindex {

class BucketPoolTestPeer {
   public:
    static void StartAtLastId(BucketPool& pool) { pool.next_id_ = INT32_MAX; }
};

namespace {

using namespace std::chrono_literals;
using Clock = BucketPool::Clock;
using FatalError = BucketPool::FatalError;
const auto kEpoch = *ParseServerEpoch("550e8400-e29b-41d4-a716-446655440000");

TEST(BucketFileTest, CanonicalNames) {
    EXPECT_EQ(BucketFileName({kEpoch, 1}),
              "bucket_550e8400-e29b-41d4-a716-446655440000_000001.data");
    EXPECT_EQ(BucketFileName({kEpoch, INT32_MAX}),
              "bucket_550e8400-e29b-41d4-a716-446655440000_2147483647.data");
    auto other = kEpoch;
    ++other[0];
    EXPECT_NE(BucketFileName({other, 1}), BucketFileName({kEpoch, 1}));
    EXPECT_FALSE(BucketFileName({{}, 1}));
    EXPECT_FALSE(BucketFileName({kEpoch, 0}));
    EXPECT_FALSE(BucketFileName({kEpoch, uint32_t{INT32_MAX} + 1}));
}

class BucketPoolTest : public ::testing::Test, public BucketFiles {
   protected:
    ServerConfig config{.bucket_capacity = 4096};
    std::atomic<bool> lease{true};
    std::atomic<bool> mounted{true};
    std::atomic<unsigned> creates{0};
    std::atomic<unsigned> failures{0};
    std::atomic<FatalError> reason{};
    std::mutex removed_mutex;
    std::set<uint32_t> removed;
    std::function<int(uint32_t)> create_error = [](uint32_t) { return 0; };

    BucketPool MakePool() {
        return BucketPool(
            config, kEpoch, *this,
            {[this] { return lease.load(); }, [this] { return mounted.load(); },
             [this](FatalError error) {
                 reason = error;
                 ++failures;
             }});
    }

    BucketCreation Create(const BucketKey& key, uint64_t capacity) override {
        EXPECT_EQ(capacity, config.bucket_capacity);
        EXPECT_EQ(key.server_epoch, kEpoch);
        ++creates;
        const int error = create_error(key.bucket_id);
        if (error == EEXIST) {
            return {error, std::nullopt};
        }
        return {error, BucketFile{key, 1, key.bucket_id}};
    }

    int Remove(const BucketFile& file,
               const std::function<bool()>& can_remove) override {
        EXPECT_TRUE(can_remove());
        std::lock_guard lock(removed_mutex);
        EXPECT_TRUE(removed.insert(file.key.bucket_id).second);
        return 0;
    }
};

TEST_F(BucketPoolTest, RejectsInvalidCapacityBeforeCreation) {
    config.bucket_capacity = uint64_t{1} << 63;
    auto pool = MakePool();
    EXPECT_EQ(pool.Start(), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(creates, 0u);
}

TEST_F(BucketPoolTest, ConcurrentLanesRefillAndTransferOwnershipOnce) {
    auto pool = MakePool();
    ASSERT_EQ(pool.Start(), ErrorCode::OK);
    ASSERT_EQ(pool.WaitUntilReady(Clock::now() + 5s), ErrorCode::OK);
    EXPECT_EQ(creates, 4u);
    auto lane = [&pool] {
        std::vector<uint32_t> ids;
        for (int i = 0; i < 12; ++i) {
            BucketKey key;
            if (pool.Acquire(Clock::now() + 5s, key) != ErrorCode::OK) {
                break;
            }
            EXPECT_EQ(key.server_epoch, kEpoch);
            ids.push_back(key.bucket_id);
        }
        return ids;
    };
    auto second = std::async(std::launch::async, lane);
    auto first_ids = lane();
    auto second_ids = second.get();
    std::set<uint32_t> ids(first_ids.begin(), first_ids.end());
    ids.insert(second_ids.begin(), second_ids.end());
    EXPECT_EQ(ids.size(), 24u);
    ASSERT_EQ(pool.WaitUntilReady(Clock::now() + 5s), ErrorCode::OK);
    pool.Stop();
    EXPECT_EQ(creates, 28u);
    EXPECT_EQ(removed.size(), 4u);
    for (auto id : ids) {
        EXPECT_FALSE(removed.contains(id));
    }
    EXPECT_EQ(pool.Start(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
}

TEST_F(BucketPoolTest, LastIdCanBeTakenOnceWithoutWraparound) {
    auto pool = MakePool();
    BucketPoolTestPeer::StartAtLastId(pool);
    ASSERT_EQ(pool.Start(), ErrorCode::OK);
    BucketKey key;
    EXPECT_EQ(pool.Acquire(Clock::now() + 2s, key), ErrorCode::OK);
    EXPECT_EQ(key.bucket_id, INT32_MAX);
    EXPECT_EQ(pool.Acquire(Clock::now() + 2s, key),
              ErrorCode::NO_AVAILABLE_HANDLE);
    pool.Stop();
    EXPECT_EQ(creates, 1u);
    EXPECT_TRUE(removed.empty());
}

TEST_F(BucketPoolTest, EmptyPoolHonorsBothBudgetsAndKeepsLateCreation) {
    std::promise<void> resume;
    auto gate = resume.get_future().share();
    create_error = [&](uint32_t) {
        gate.wait_for(5s);
        return 0;
    };
    auto pool = MakePool();
    ASSERT_EQ(pool.Start(), ErrorCode::OK);
    BucketKey key;
    auto start = Clock::now();
    EXPECT_EQ(pool.Acquire(start + 30ms, key), ErrorCode::NO_AVAILABLE_HANDLE);
    EXPECT_GE(Clock::now() - start, 30ms);
    EXPECT_LT(Clock::now() - start, 200ms);
    start = Clock::now();
    EXPECT_EQ(pool.Acquire(start + 5s, key), ErrorCode::NO_AVAILABLE_HANDLE);
    EXPECT_GE(Clock::now() - start, 200ms);
    EXPECT_LT(Clock::now() - start, 2s);
    EXPECT_EQ(creates, 2u);
    resume.set_value();
    ASSERT_EQ(pool.WaitUntilReady(Clock::now() + 5s), ErrorCode::OK);
    EXPECT_EQ(pool.Acquire(Clock::now(), key), ErrorCode::NO_AVAILABLE_HANDLE);
    EXPECT_EQ(key.bucket_id, 0u);
    EXPECT_EQ(pool.Acquire(Clock::now() + 1s, key), ErrorCode::OK);
}

TEST_F(BucketPoolTest, PartialFileFailureBacksOffThenRecovers) {
    config.bucket_create_concurrency = 1;
    config.bucket_rollover_wait_ms = 3000;
    create_error = [](uint32_t id) { return id == 1 ? ENOSPC : 0; };
    auto pool = MakePool();
    auto start = Clock::now();
    ASSERT_EQ(pool.Start(), ErrorCode::OK);
    BucketKey key;
    EXPECT_EQ(pool.Acquire(start + 3s, key), ErrorCode::NO_AVAILABLE_HANDLE);
    EXPECT_EQ(pool.Acquire(start + 3s, key), ErrorCode::NO_AVAILABLE_HANDLE);
    EXPECT_LT(Clock::now() - start, 1s);
    EXPECT_EQ(creates, 1u);
    ASSERT_EQ(pool.WaitUntilReady(start + 5s), ErrorCode::OK);
    EXPECT_GE(Clock::now() - start, 1s);
    EXPECT_EQ(pool.Acquire(Clock::now() + 1s, key), ErrorCode::OK);
    EXPECT_EQ(key.bucket_id, 2u);
    pool.Stop();
    EXPECT_TRUE(removed.contains(1));
    EXPECT_FALSE(removed.contains(2));
    EXPECT_EQ(failures, 0u);
}

TEST_F(BucketPoolTest, CollisionDisablesEpochAndRetainsFiles) {
    config.bucket_create_concurrency = 1;
    create_error = [](uint32_t id) { return id == 2 ? EEXIST : 0; };
    auto pool = MakePool();
    ASSERT_EQ(pool.Start(), ErrorCode::OK);
    EXPECT_EQ(pool.WaitUntilReady(Clock::now() + 5s),
              ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    BucketKey key;
    EXPECT_EQ(pool.Acquire(Clock::now() + 1s, key),
              ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    pool.Stop();
    EXPECT_EQ(creates, 2u);
    EXPECT_EQ(failures, 1u);
    EXPECT_EQ(reason, FatalError::NameCollision);
    EXPECT_TRUE(removed.empty());
}

TEST_F(BucketPoolTest, LeaseLostDuringCreationDiscardsResultWithoutDeleting) {
    create_error = [&](uint32_t) {
        lease = false;
        return 0;
    };
    auto pool = MakePool();
    ASSERT_EQ(pool.Start(), ErrorCode::OK);
    EXPECT_EQ(pool.WaitUntilReady(Clock::now() + 5s),
              ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    pool.Stop();
    EXPECT_EQ(failures, 1u);
    EXPECT_EQ(reason, FatalError::LeaseLost);
    EXPECT_TRUE(removed.empty());
}

TEST_F(BucketPoolTest, LeaseLostBeforeHandoffIsTerminal) {
    auto pool = MakePool();
    ASSERT_EQ(pool.Start(), ErrorCode::OK);
    ASSERT_EQ(pool.WaitUntilReady(Clock::now() + 5s), ErrorCode::OK);
    lease = false;
    BucketKey key;
    EXPECT_EQ(pool.Acquire(Clock::now() + 1s, key),
              ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    lease = true;
    EXPECT_EQ(pool.Start(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    pool.Stop();
    EXPECT_EQ(failures, 1u);
    EXPECT_TRUE(removed.empty());
}

TEST_F(BucketPoolTest, UnhealthyMountPreventsCleanup) {
    auto pool = MakePool();
    ASSERT_EQ(pool.Start(), ErrorCode::OK);
    ASSERT_EQ(pool.WaitUntilReady(Clock::now() + 5s), ErrorCode::OK);
    mounted = false;
    pool.Stop();
    EXPECT_TRUE(removed.empty());
}

TEST_F(BucketPoolTest, StopWakesWaiterBeforeBlockedWorkerReturns) {
    std::promise<void> resume;
    auto gate = resume.get_future().share();
    create_error = [&](uint32_t) {
        gate.wait_for(5s);
        return 0;
    };
    auto pool = MakePool();
    ASSERT_EQ(pool.Start(), ErrorCode::OK);
    auto waiting = std::async(std::launch::async, [&] {
        return pool.WaitUntilReady(Clock::now() + 5s);
    });
    EXPECT_EQ(waiting.wait_for(50ms), std::future_status::timeout);
    auto stopping = std::async(std::launch::async, [&] { pool.Stop(); });
    EXPECT_EQ(waiting.wait_for(1s), std::future_status::ready);
    resume.set_value();
    stopping.get();
    EXPECT_EQ(waiting.get(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    EXPECT_EQ(removed.size(), creates.load());
}

#ifndef _WIN32
TEST(BucketFileTest, ExclusiveCreateAndGuardedRemoval) {
    char temp[] = "/tmp/moonindex-XXXXXX";
    ASSERT_NE(::mkdtemp(temp), nullptr);
    const std::filesystem::path dir(temp);
    PosixBucketFiles files(temp);
    const BucketKey key{kEpoch, 1};
    const auto path = dir / *BucketFileName(key);
    EXPECT_EQ(files.Create(key, UINT64_MAX).error, EINVAL);
    auto created = files.Create(key, 8192);
    ASSERT_EQ(created.error, 0);
    ASSERT_TRUE(created.owned);
    EXPECT_EQ(std::filesystem::file_size(path), 8192u);
    std::ofstream(path, std::ios::in | std::ios::out) << "preserve";
    auto collision = files.Create(key, 4096);
    EXPECT_EQ(collision.error, EEXIST);
    EXPECT_FALSE(collision.owned);
    EXPECT_EQ(std::filesystem::file_size(path), 8192u);
    std::string data(8, ' ');
    std::ifstream(path).read(data.data(), data.size());
    EXPECT_EQ(data, "preserve");
    EXPECT_EQ(files.Remove(*created.owned, [] { return false; }), ECANCELED);
    std::filesystem::rename(path, dir / "original");
    std::ofstream(path) << "other";
    EXPECT_EQ(files.Remove(*created.owned, [] { return true; }), ESTALE);
    EXPECT_TRUE(std::filesystem::remove(path));
    std::filesystem::rename(dir / "original", path);
    EXPECT_EQ(files.Remove(*created.owned, [] { return true; }), 0);
    EXPECT_TRUE(std::filesystem::remove(dir));
}
#endif

}  // namespace
}  // namespace mooncake::moonindex
