#include <gtest/gtest.h>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <future>
#include <set>

#ifndef _WIN32
#include <filesystem>
#include <fstream>

#include "scoped_temp_dir.h"
#endif

#include "moonindex/bucket_pool.h"

namespace mooncake::moonindex {

class BucketPoolTestPeer {
   public:
    static void StartAtLastId(BucketPool& pool) { pool.next_id_ = INT32_MAX; }

    static size_t Ready(BucketPool& pool) {
        std::lock_guard lock(pool.mutex_);
        return pool.ready_.size();
    }

    static uint64_t Failures(BucketPool& pool) {
        std::lock_guard lock(pool.mutex_);
        return pool.failure_sequence_;
    }

    static bool WaitForIdle(BucketPool& pool) {
        std::unique_lock lock(pool.mutex_);
        return pool.cv_.wait_for(lock, std::chrono::seconds(2),
                                 [&] { return pool.in_flight_ == 0; });
    }

    static bool WaitForFailure(BucketPool& pool) {
        std::unique_lock lock(pool.mutex_);
        return pool.cv_.wait_for(lock, std::chrono::seconds(2), [&] {
            return pool.state_ == BucketPool::State::Failed;
        });
    }

    // Advance the actual retry gate without sleeping through the 30s cap.
    static void AdvanceRetry(BucketPool& pool, uint64_t failures,
                             std::chrono::seconds delay) {
        std::unique_lock lock(pool.mutex_);
        ASSERT_TRUE(pool.cv_.wait_for(lock, std::chrono::seconds(2), [&] {
            return pool.failure_sequence_ == failures;
        }));
        const auto remaining = pool.retry_after_ - BucketPool::Clock::now();
        EXPECT_LE(remaining, delay);
        EXPECT_GT(remaining, delay - std::chrono::seconds(1));
        pool.retry_after_ = {};
        pool.cv_.notify_all();
    }
};

namespace {

using namespace std::chrono_literals;
using Clock = BucketPool::Clock;
using FatalError = BucketPool::FatalError;
const auto kEpoch = *ParseServerEpoch("550e8400-e29b-41d4-a716-446655440000");

TEST(BucketFileTest, CanonicalNames) {
    EXPECT_EQ(EpochDirName(kEpoch),
              "epoch_550e8400-e29b-41d4-a716-446655440000");
    EXPECT_FALSE(EpochDirName({}));

    EXPECT_EQ(BucketFileName(1), "bucket_000001.data");
    EXPECT_EQ(BucketFileName(INT32_MAX), "bucket_2147483647.data");
    EXPECT_FALSE(BucketFileName(0));
    EXPECT_FALSE(BucketFileName(uint32_t{INT32_MAX} + 1));

    EXPECT_EQ(BucketRelativePath({kEpoch, 1}),
              "epoch_550e8400-e29b-41d4-a716-446655440000/bucket_000001.data");
    EXPECT_EQ(
        BucketRelativePath({kEpoch, INT32_MAX}),
        "epoch_550e8400-e29b-41d4-a716-446655440000/bucket_2147483647.data");
    auto other = kEpoch;
    ++other[0];
    EXPECT_NE(EpochDirName(other), EpochDirName(kEpoch));
    EXPECT_NE(BucketRelativePath({other, 1}), BucketRelativePath({kEpoch, 1}));
    EXPECT_FALSE(BucketRelativePath({{}, 1}));
    EXPECT_FALSE(BucketRelativePath({kEpoch, 0}));
    EXPECT_FALSE(BucketRelativePath({kEpoch, uint32_t{INT32_MAX} + 1}));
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
    std::function<bool()> health = [this] { return mounted.load(); };
    std::function<bool(const std::function<bool()>&)> allow_resize;
    std::function<void()> before_unlink;

    BucketPool MakePool() {
        return BucketPool(config, kEpoch, *this,
                          {[this] { return lease.load(); }, health,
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
        // ENOSPC fails at open. EFBIG fails after open, during resize.
        if (error == EEXIST || error == ENOSPC) {
            return {error, std::nullopt};
        }
        return {error, BucketFile{key, 1, key.bucket_id}};
    }

    BucketCreation CreateGuarded(
        const BucketKey& key, uint64_t capacity,
        const std::function<bool()>& can_create) override {
        auto result = BucketFiles::CreateGuarded(key, capacity, can_create);
        if (result.owned && allow_resize && !allow_resize(can_create)) {
            result.error = ECANCELED;
        }
        return result;
    }

    int Remove(const BucketFile& file,
               const std::function<bool()>& can_remove) override {
        if (before_unlink) before_unlink();
        if (!can_remove()) return ECANCELED;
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

TEST_F(BucketPoolTest, StartupRequiresHealthyMountAndLease) {
    auto pool = MakePool();
    mounted = false;
    EXPECT_EQ(pool.Start(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    EXPECT_EQ(creates, 0u);
    EXPECT_EQ(failures, 0u);
    mounted = true;
    lease = false;
    EXPECT_EQ(pool.Start(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    EXPECT_EQ(reason, FatalError::LeaseLost);
    EXPECT_EQ(failures, 1u);
    lease = true;
    EXPECT_EQ(pool.Start(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    pool.Stop();
    EXPECT_EQ(creates, 0u);
}

TEST_F(BucketPoolTest, ProtectsBucketFromCreationThroughHandoff) {
    config.bucket_create_concurrency = 1;
    auto pool = MakePool();
    create_error = [&](uint32_t id) {
        const auto snapshot = pool.SnapshotForReconcile();
        EXPECT_TRUE(snapshot.protected_ids.contains(id));
        EXPECT_FALSE(snapshot.CanCheck(id));
        EXPECT_FALSE(pool.CanRemoveOrphan(id));
        return 0;
    };
    ASSERT_EQ(pool.Start(), ErrorCode::OK);
    ASSERT_EQ(pool.WaitUntilReady(Clock::now() + 5s), ErrorCode::OK);
    const auto before = pool.SnapshotForReconcile();
    EXPECT_EQ(before.protected_ids.size(), config.ReadyBucketTarget());
    EXPECT_FALSE(before.CanCheck(before.next_id));
    EXPECT_FALSE(pool.CanRemoveOrphan(before.next_id));
    BucketKey key;
    ASSERT_EQ(pool.Acquire(Clock::now() + 1s, key), ErrorCode::OK);
    const auto during = pool.SnapshotForReconcile();
    EXPECT_FALSE(during.CanCheck(key.bucket_id));
    EXPECT_FALSE(pool.CanRemoveOrphan(key.bucket_id));
    pool.FinishHandoff(key.bucket_id);
    EXPECT_FALSE(during.CanCheck(key.bucket_id));
    EXPECT_TRUE(pool.SnapshotForReconcile().CanCheck(key.bucket_id));
    EXPECT_TRUE(pool.CanRemoveOrphan(key.bucket_id));
    pool.Stop();
    EXPECT_FALSE(pool.CanRemoveOrphan(key.bucket_id));
}

TEST_F(BucketPoolTest, BadMountBlocksReadyAndHandoffUntilRecovery) {
    auto pool = MakePool();
    ASSERT_EQ(pool.Start(), ErrorCode::OK);
    ASSERT_EQ(pool.WaitUntilReady(Clock::now() + 5s), ErrorCode::OK);
    mounted = false;
    BucketKey out{kEpoch, 71};
    EXPECT_EQ(pool.WaitUntilReady(Clock::now() + 1s),
              ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    EXPECT_EQ(pool.Acquire(Clock::now() + 1s, out),
              ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    EXPECT_EQ(out.bucket_id, 71u);
    EXPECT_EQ(BucketPoolTestPeer::Ready(pool), config.ReadyBucketTarget());
    mounted = true;
    ASSERT_EQ(pool.Acquire(Clock::now() + 1s, out), ErrorCode::OK);
    ASSERT_EQ(pool.WaitUntilReady(Clock::now() + 5s), ErrorCode::OK);
    pool.Stop();
    EXPECT_FALSE(removed.contains(out.bucket_id));
    EXPECT_EQ(failures, 0u);
}

TEST_F(BucketPoolTest, MountLostDuringCreateDiscardsUncertainFile) {
    config.bucket_create_concurrency = 1;
    std::promise<void> lost;
    create_error = [&](uint32_t id) {
        if (id == 1) {
            mounted = false;
            lost.set_value();
        }
        return 0;
    };
    auto pool = MakePool();
    ASSERT_EQ(pool.Start(), ErrorCode::OK);
    ASSERT_EQ(lost.get_future().wait_for(2s), std::future_status::ready);
    ASSERT_TRUE(BucketPoolTestPeer::WaitForIdle(pool));
    EXPECT_EQ(pool.WaitUntilReady(Clock::now() + 1s),
              ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    EXPECT_EQ(BucketPoolTestPeer::Ready(pool), 0u);
    EXPECT_EQ(creates, 1u);
    EXPECT_TRUE(pool.SnapshotForReconcile().CanCheck(1));
    mounted = true;
    ASSERT_EQ(pool.WaitUntilReady(Clock::now() + 5s), ErrorCode::OK);
    BucketKey key;
    ASSERT_EQ(pool.Acquire(Clock::now() + 1s, key), ErrorCode::OK);
    EXPECT_EQ(key.bucket_id, 2u);
    pool.Stop();
    EXPECT_FALSE(removed.contains(1));
    EXPECT_FALSE(removed.contains(2));
    EXPECT_EQ(failures, 0u);
}

TEST_F(BucketPoolTest, FastMountRecoveryDoesNotReclassifyCancelledResize) {
    config.bucket_create_concurrency = 1;
    std::promise<void> recovered;
    allow_resize = [&](const auto& can_create) {
        if (creates != 1) return can_create();
        mounted = false;
        const bool allowed = can_create();
        mounted = true;
        recovered.set_value();
        return allowed;
    };
    auto pool = MakePool();
    ASSERT_EQ(pool.Start(), ErrorCode::OK);
    ASSERT_EQ(recovered.get_future().wait_for(2s), std::future_status::ready);
    ASSERT_EQ(pool.WaitUntilReady(Clock::now() + 5s), ErrorCode::OK);
    EXPECT_EQ(BucketPoolTestPeer::Failures(pool), 0u);
    BucketKey key;
    ASSERT_EQ(pool.Acquire(Clock::now() + 1s, key), ErrorCode::OK);
    EXPECT_EQ(key.bucket_id, 2u);
    pool.Stop();
    EXPECT_FALSE(removed.contains(1));
    EXPECT_FALSE(removed.contains(2));
}

TEST_F(BucketPoolTest, LossDuringHealthCheckFencesHandoff) {
    const auto caller = std::this_thread::get_id();
    std::atomic<bool> invalidate{false};
    health = [&] {
        if (std::this_thread::get_id() == caller && invalidate) {
            lease = false;
        }
        return true;
    };
    auto pool = MakePool();
    ASSERT_EQ(pool.Start(), ErrorCode::OK);
    ASSERT_EQ(pool.WaitUntilReady(Clock::now() + 5s), ErrorCode::OK);
    invalidate = true;
    BucketKey key{};
    EXPECT_EQ(pool.Acquire(Clock::now() + 1s, key),
              ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    EXPECT_EQ(key.bucket_id, 0u);
    pool.Stop();
    EXPECT_TRUE(removed.empty());
    EXPECT_EQ(failures, 1u);
    EXPECT_EQ(reason, FatalError::LeaseLost);
}

TEST_F(BucketPoolTest, FullPoolNoticesLeaseLossWithoutANewRequest) {
    config.lease_watchdog_interval_ms = 10;
    auto pool = MakePool();
    ASSERT_EQ(pool.Start(), ErrorCode::OK);
    ASSERT_EQ(pool.WaitUntilReady(Clock::now() + 5s), ErrorCode::OK);
    mounted = false;
    lease = false;
    EXPECT_TRUE(BucketPoolTestPeer::WaitForFailure(pool));
    pool.Stop();
    EXPECT_EQ(failures, 1u);
    EXPECT_EQ(reason, FatalError::LeaseLost);
    EXPECT_TRUE(removed.empty());
}

TEST_F(BucketPoolTest, LostLeaseWakesWaiterDuringBlockedCreate) {
    config.bucket_create_concurrency = 1;
    config.lease_watchdog_interval_ms = 10;
    std::promise<void> entered, resume;
    auto gate = resume.get_future().share();
    create_error = [&](uint32_t) {
        entered.set_value();
        gate.wait_for(5s);
        return 0;
    };
    auto pool = MakePool();
    ASSERT_EQ(pool.Start(), ErrorCode::OK);
    ASSERT_EQ(entered.get_future().wait_for(2s), std::future_status::ready);
    auto waiting = std::async(std::launch::async, [&] {
        return pool.WaitUntilReady(Clock::now() + 4s);
    });
    EXPECT_EQ(waiting.wait_for(30ms), std::future_status::timeout);
    lease = false;
    EXPECT_EQ(waiting.wait_for(1s), std::future_status::ready);
    resume.set_value();
    EXPECT_EQ(waiting.get(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    pool.Stop();
    EXPECT_EQ(failures, 1u);
    EXPECT_EQ(reason, FatalError::LeaseLost);
    EXPECT_TRUE(removed.empty());
}

TEST_F(BucketPoolTest, WatchdogFencesStartupDuringMountCheck) {
    BucketPool* starting = nullptr;
    health = [&] {
        starting->NotifyLeaseLost();
        return true;
    };
    auto pool = MakePool();
    starting = &pool;
    EXPECT_EQ(pool.Start(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    EXPECT_EQ(pool.Start(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    EXPECT_EQ(failures, 1u);
    EXPECT_EQ(reason, FatalError::LeaseLost);
    EXPECT_EQ(creates, 0u);
}

TEST_F(BucketPoolTest, WatchdogFencesBlockedWorkersAndNotifiesOnce) {
    std::promise<void> blocked, release;
    auto gate = release.get_future().share();
    std::atomic<int> entered{0};
    create_error = [&](uint32_t) {
        if (++entered == 2) blocked.set_value();
        gate.wait_for(5s);
        return 0;
    };
    auto pool = MakePool();
    ASSERT_EQ(pool.Start(), ErrorCode::OK);
    ASSERT_EQ(blocked.get_future().wait_for(2s), std::future_status::ready);
    // The local snapshot can lag a definitive lease loss notification.
    pool.NotifyLeaseLost();
    pool.NotifyLeaseLost();
    EXPECT_EQ(failures, 1u);
    EXPECT_EQ(reason, FatalError::LeaseLost);
    BucketKey key{};
    EXPECT_EQ(pool.Acquire(Clock::now() + 1s, key),
              ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    release.set_value();
    pool.Stop();
    EXPECT_TRUE(removed.empty());
    EXPECT_EQ(creates, 2u);
    EXPECT_EQ(failures, 1u);
}

TEST_F(BucketPoolTest, WatchdogCancelsCleanupAlreadyInProgress) {
    auto pool = MakePool();
    ASSERT_EQ(pool.Start(), ErrorCode::OK);
    ASSERT_EQ(pool.WaitUntilReady(Clock::now() + 5s), ErrorCode::OK);
    before_unlink = [&] { pool.NotifyLeaseLost(); };
    pool.Stop();
    EXPECT_TRUE(removed.empty());
    EXPECT_EQ(failures, 1u);
    EXPECT_EQ(reason, FatalError::LeaseLost);
}

TEST_F(BucketPoolTest, MountLostImmediatelyBeforeUnlinkPreservesFiles) {
    auto pool = MakePool();
    ASSERT_EQ(pool.Start(), ErrorCode::OK);
    ASSERT_EQ(pool.WaitUntilReady(Clock::now() + 5s), ErrorCode::OK);
    before_unlink = [&] { mounted = false; };
    pool.Stop();
    EXPECT_FALSE(mounted);
    EXPECT_TRUE(removed.empty());
    EXPECT_EQ(failures, 0u);
}

TEST_F(BucketPoolTest, LeaseLostImmediatelyBeforeUnlinkIsFatalOnce) {
    auto pool = MakePool();
    ASSERT_EQ(pool.Start(), ErrorCode::OK);
    ASSERT_EQ(pool.WaitUntilReady(Clock::now() + 5s), ErrorCode::OK);
    before_unlink = [&] { lease = false; };
    pool.Stop();
    EXPECT_FALSE(lease);
    EXPECT_EQ(failures, 1u);
    EXPECT_EQ(reason, FatalError::LeaseLost);
    EXPECT_TRUE(removed.empty());
}

TEST_F(BucketPoolTest, ConcurrentLanesRefillAndTransferOwnershipOnce) {
    const uint64_t target = config.ReadyBucketTarget();
    auto pool = MakePool();
    ASSERT_EQ(pool.Start(), ErrorCode::OK);
    ASSERT_EQ(pool.WaitUntilReady(Clock::now() + 5s), ErrorCode::OK);
    EXPECT_EQ(creates, target);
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
    EXPECT_EQ(creates, 24u + target);
    EXPECT_EQ(removed.size(), target);
    for (auto id : ids) {
        EXPECT_FALSE(removed.contains(id));
    }
    EXPECT_EQ(pool.Start(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
}

TEST_F(BucketPoolTest, LastIdCanBeTakenOnceWithoutWraparound) {
    config.bucket_rollover_wait_ms = 3000;
    auto pool = MakePool();
    BucketPoolTestPeer::StartAtLastId(pool);
    ASSERT_EQ(pool.Start(), ErrorCode::OK);
    BucketKey key;
    EXPECT_EQ(pool.Acquire(Clock::now() + 2s, key), ErrorCode::OK);
    EXPECT_EQ(key.bucket_id, INT32_MAX);
    const auto start = Clock::now();
    EXPECT_EQ(pool.Acquire(start + 2s, key), ErrorCode::NO_AVAILABLE_HANDLE);
    EXPECT_LT(Clock::now() - start, 1s);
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
    create_error = [](uint32_t id) { return id == 1 ? EFBIG : 0; };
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

TEST_F(BucketPoolTest, LiveRetryBoundsAndConfiguredReadyTarget) {
    config.write_lanes_per_server = 2;
    config.ready_buckets_per_lane = 3;
    config.bucket_create_concurrency = 1;
    config.runtime = std::make_shared<RuntimeConfig>(config);
    create_error = [&](uint32_t id) {
        if (id > 2) return 0;
        auto next = config.Current();
        next.bucket_create_retry_min_ms = id == 1 ? 3000 : 1000;
        next.bucket_create_retry_max_ms = id == 1 ? 8000 : 2000;
        config.runtime->Publish(std::make_shared<const ServerConfig>(next));
        return ENOSPC;
    };
    auto pool = MakePool();
    ASSERT_EQ(pool.Start(), ErrorCode::OK);
    ASSERT_NO_FATAL_FAILURE(BucketPoolTestPeer::AdvanceRetry(pool, 1, 3s));
    ASSERT_NO_FATAL_FAILURE(BucketPoolTestPeer::AdvanceRetry(pool, 2, 2s));
    ASSERT_EQ(pool.WaitUntilReady(Clock::now() + 5s), ErrorCode::OK);
    EXPECT_EQ(pool.ReadyCount(), 6u);
    pool.Stop();
}

TEST_F(BucketPoolTest, DiskFullBackoffCapsAndFailedIdsStayConsumed) {
    config.bucket_create_concurrency = 1;
    create_error = [](uint32_t id) { return id <= 7 ? ENOSPC : 0; };
    auto pool = MakePool();
    ASSERT_EQ(pool.Start(), ErrorCode::OK);
    unsigned attempt = 0;
    for (auto delay : {1s, 2s, 4s, 8s, 16s, 30s, 30s}) {
        ASSERT_NO_FATAL_FAILURE(
            BucketPoolTestPeer::AdvanceRetry(pool, ++attempt, delay));
    }
    ASSERT_EQ(pool.WaitUntilReady(Clock::now() + 5s), ErrorCode::OK);
    BucketKey key;
    ASSERT_EQ(pool.Acquire(Clock::now() + 1s, key), ErrorCode::OK);
    EXPECT_EQ(key.bucket_id, 8u);
    pool.Stop();
    for (uint32_t id = 1; id <= 8; ++id) EXPECT_FALSE(removed.contains(id));
    EXPECT_EQ(failures, 0u);
}

TEST_F(BucketPoolTest, LateSuccessCannotCancelBackoffOrDuplicateProbe) {
    // Two creates are in flight. The second fails before the first
    // returns. Only one recovery probe may run after the backoff.
    config.lease_watchdog_interval_ms = 10;
    std::promise<void> release_first, probing, finish;
    auto first = release_first.get_future().share();
    auto gate = finish.get_future().share();
    create_error = [&](uint32_t id) {
        if (id == 1) first.wait_for(5s);
        if (id == 2) return ENOSPC;
        if (id == 3) {
            probing.set_value();
            gate.wait_for(5s);
        }
        return 0;
    };
    auto pool = MakePool();
    ASSERT_EQ(pool.Start(), ErrorCode::OK);
    ASSERT_NO_FATAL_FAILURE(BucketPoolTestPeer::AdvanceRetry(pool, 1, 1s));
    release_first.set_value();
    ASSERT_EQ(probing.get_future().wait_for(2s), std::future_status::ready);
    EXPECT_EQ(pool.WaitUntilReady(Clock::now() + 60ms),
              ErrorCode::NO_AVAILABLE_HANDLE);
    EXPECT_EQ(creates, 3u);
    EXPECT_EQ(BucketPoolTestPeer::Ready(pool), 1u);
    finish.set_value();
    ASSERT_EQ(pool.WaitUntilReady(Clock::now() + 5s), ErrorCode::OK);
    pool.Stop();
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
TEST(BucketFileTest, RechecksBeforeMkdirOpenAndResize) {
    ScopedTempDir temp;
    ASSERT_FALSE(temp.path().empty());
    PosixBucketFiles files(temp.path().string());
    const BucketKey key{kEpoch, 1};
    const auto path = temp.path() / *BucketRelativePath(key);
    const auto dir = path.parent_path();

    auto denied = files.CreateGuarded(key, 4096, [] { return false; });
    EXPECT_EQ(denied.error, ECANCELED);
    EXPECT_FALSE(std::filesystem::exists(dir));
    auto no_open = files.CreateGuarded(
        key, 4096, [&] { return !std::filesystem::exists(dir); });
    EXPECT_EQ(no_open.error, ECANCELED);
    EXPECT_TRUE(std::filesystem::is_directory(dir));
    EXPECT_FALSE(std::filesystem::exists(path));
    auto no_resize = files.CreateGuarded(
        key, 4096, [&] { return !std::filesystem::exists(path); });
    ASSERT_EQ(no_resize.error, ECANCELED);
    ASSERT_TRUE(no_resize.owned);
    EXPECT_EQ(std::filesystem::file_size(path), 0u);
    EXPECT_EQ(files.Remove(*no_resize.owned, [] { return false; }), ECANCELED);
    EXPECT_TRUE(std::filesystem::exists(path));
}

TEST(BucketFileTest, ExclusiveCreateAndGuardedRemoval) {
    ScopedTempDir temp;
    ASSERT_FALSE(temp.path().empty());
    const auto& dir = temp.path();
    PosixBucketFiles files(dir.string());
    const BucketKey key{kEpoch, 1};
    const auto epoch_dir = dir / *EpochDirName(kEpoch);
    const auto path = dir / *BucketRelativePath(key);

    EXPECT_EQ(files.Create(key, 0).error, EINVAL);
    EXPECT_EQ(files.Create(key, UINT64_MAX).error, EINVAL);
    EXPECT_EQ(files.EnsureEpochDir({}), EINVAL);

    auto created = files.Create(key, 8192);
    ASSERT_EQ(created.error, 0);
    ASSERT_TRUE(created.owned);
    EXPECT_TRUE(std::filesystem::is_directory(epoch_dir));
    EXPECT_EQ(std::filesystem::file_size(path), 8192u);
    EXPECT_EQ(files.EnsureEpochDir(kEpoch), 0);

    // Same bucket_id under a different epoch lives in an isolated directory.
    auto other_epoch = kEpoch;
    ++other_epoch[0];
    const BucketKey other_key{other_epoch, 1};
    auto other_created = files.Create(other_key, 4096);
    ASSERT_EQ(other_created.error, 0);
    ASSERT_TRUE(other_created.owned);
    const auto other_path = dir / *BucketRelativePath(other_key);
    EXPECT_EQ(std::filesystem::file_size(other_path), 4096u);

    std::ofstream(path, std::ios::in | std::ios::out) << "preserve";
    auto collision = files.Create(key, 4096);
    EXPECT_EQ(collision.error, EEXIST);
    EXPECT_FALSE(collision.owned);
    EXPECT_EQ(std::filesystem::file_size(path), 8192u);
    std::string data(8, ' ');
    std::ifstream(path).read(data.data(), data.size());
    EXPECT_EQ(data, "preserve");

    EXPECT_EQ(files.Remove(*created.owned, [] { return false; }), ECANCELED);
    std::filesystem::rename(path, epoch_dir / "original");
    std::ofstream(path) << "other";
    EXPECT_EQ(files.Remove(*created.owned, [] { return true; }), ESTALE);
    EXPECT_TRUE(std::filesystem::remove(path));
    std::filesystem::rename(epoch_dir / "original", path);
    EXPECT_EQ(files.Remove(*created.owned, [] { return true; }), 0);
    EXPECT_FALSE(std::filesystem::exists(path));
    EXPECT_TRUE(std::filesystem::is_directory(epoch_dir));
    EXPECT_EQ(files.Remove(*created.owned, [] { return true; }), ENOENT);
    EXPECT_EQ(files.Remove(*other_created.owned, [] { return true; }), 0);
}

TEST(BucketFileTest, EpochDirSafetyAndTrailingSlashRoot) {
    ScopedTempDir temp;
    ASSERT_FALSE(temp.path().empty());
    const auto& dir = temp.path();

    // Missing mount root must never be synthesized by mkdir.
    const auto missing_root = dir / "unmounted_root";
    PosixBucketFiles missing_files(missing_root.string());
    EXPECT_EQ(missing_files.EnsureEpochDir(kEpoch), ENOENT);
    EXPECT_EQ(missing_files.Create({kEpoch, 1}, 4096).error, ENOENT);
    EXPECT_FALSE(std::filesystem::exists(missing_root));

    // A regular file at epoch_{uuid} must fail with ENOTDIR, never EEXIST.
    PosixBucketFiles files(dir.string() + "/");
    const auto epoch_entry = dir / *EpochDirName(kEpoch);
    std::ofstream(epoch_entry) << "blocker";
    EXPECT_EQ(files.EnsureEpochDir(kEpoch), ENOTDIR);
    auto blocked = files.Create({kEpoch, 1}, 4096);
    EXPECT_EQ(blocked.error, ENOTDIR);
    EXPECT_FALSE(blocked.owned);
    EXPECT_EQ(files.Remove(BucketFile{{kEpoch, 1}, 1, 1}, [] { return true; }),
              ESTALE);
    EXPECT_TRUE(std::filesystem::remove(epoch_entry));

    // A symlink at epoch_{uuid} must never be followed or reported as EEXIST.
    const auto symlink_target = dir / "elsewhere";
    ASSERT_TRUE(std::filesystem::create_directory(symlink_target));
    std::filesystem::create_directory_symlink(symlink_target, epoch_entry);
    const int link_dir_err = files.EnsureEpochDir(kEpoch);
    EXPECT_TRUE(link_dir_err == ELOOP || link_dir_err == ENOTDIR);
    auto link_created = files.Create({kEpoch, 1}, 4096);
    EXPECT_TRUE(link_created.error == ELOOP || link_created.error == ENOTDIR);
    EXPECT_FALSE(link_created.owned);
    EXPECT_TRUE(std::filesystem::is_empty(symlink_target));
    EXPECT_EQ(files.Remove(BucketFile{{kEpoch, 1}, 1, 1}, [] { return true; }),
              ESTALE);
    EXPECT_TRUE(std::filesystem::remove(epoch_entry));

    // Trailing slash on root works for creation and cleanup.
    auto created = files.Create({kEpoch, 1}, 4096);
    ASSERT_EQ(created.error, 0);
    ASSERT_TRUE(created.owned);
    const auto bucket_path = dir / *BucketRelativePath({kEpoch, 1});
    EXPECT_EQ(std::filesystem::file_size(bucket_path), 4096u);
    EXPECT_EQ(files.Remove(*created.owned, [] { return true; }), 0);
}

TEST(BucketPoolPosixTest, UnhealthyStartLeavesRootUntouchedAndCanRetry) {
    ScopedTempDir temp;
    ASSERT_FALSE(temp.path().empty());
    PosixBucketFiles files(temp.path().string());
    ServerConfig config{.bucket_capacity = 4096};
    std::atomic<bool> mounted{false};
    BucketPool pool(config, kEpoch, files,
                    {[] { return true; }, [&] { return mounted.load(); },
                     [](FatalError) { ADD_FAILURE() << "unexpected fatal"; }});
    EXPECT_EQ(pool.Start(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    EXPECT_TRUE(std::filesystem::is_empty(temp.path()));
    mounted = true;
    ASSERT_EQ(pool.Start(), ErrorCode::OK);
    ASSERT_EQ(pool.WaitUntilReady(Clock::now() + 5s), ErrorCode::OK);
    mounted = false;
    pool.Stop();
    const auto dir = temp.path() / *EpochDirName(kEpoch);
    auto entries = std::filesystem::directory_iterator(dir);
    EXPECT_EQ(std::distance(entries, std::filesystem::directory_iterator{}),
              config.ReadyBucketTarget());
}

TEST(BucketPoolPosixTest, ConcurrentPoolCreatesInEpochDirAndCleansUnhanded) {
    ScopedTempDir temp;
    ASSERT_FALSE(temp.path().empty());
    const auto& dir = temp.path();

    ServerConfig config{.bucket_capacity = 4096};
    PosixBucketFiles files(dir.string());
    std::atomic<unsigned> fatal_calls{0};
    BucketPool pool(
        config, kEpoch, files,
        {[] { return true; }, [] { return true; },
         [&](FatalError) { ++fatal_calls; }});

    ASSERT_EQ(pool.Start(), ErrorCode::OK);
    ASSERT_EQ(pool.WaitUntilReady(Clock::now() + 5s), ErrorCode::OK);

    const auto epoch_dir = dir / *EpochDirName(kEpoch);
    ASSERT_TRUE(std::filesystem::is_directory(epoch_dir));
    BucketKey acquired;
    ASSERT_EQ(pool.Acquire(Clock::now() + 5s, acquired), ErrorCode::OK);
    EXPECT_EQ(acquired.server_epoch, kEpoch);
    ASSERT_EQ(pool.WaitUntilReady(Clock::now() + 5s), ErrorCode::OK);

    pool.Stop();
    EXPECT_EQ(fatal_calls.load(), 0u);
    EXPECT_TRUE(std::filesystem::is_directory(epoch_dir));

    const auto acquired_path = dir / *BucketRelativePath(acquired);
    EXPECT_TRUE(std::filesystem::exists(acquired_path));
    EXPECT_EQ(std::filesystem::file_size(acquired_path), 4096u);

    size_t remaining_files = 0;
    for (const auto& entry : std::filesystem::directory_iterator(epoch_dir)) {
        EXPECT_EQ(entry.path(), acquired_path);
        ++remaining_files;
    }
    EXPECT_EQ(remaining_files, 1u);
}

TEST(BucketPoolPosixTest, PreexistingBucketCollisionTriggersFatalAndPreserves) {
    ScopedTempDir temp;
    ASSERT_FALSE(temp.path().empty());
    const auto& dir = temp.path();

    PosixBucketFiles files(dir.string());
    ASSERT_EQ(files.EnsureEpochDir(kEpoch), 0);
    const auto existing_path = dir / *BucketRelativePath({kEpoch, 1});
    std::ofstream(existing_path) << "existing";

    ServerConfig config{.bucket_capacity = 4096,
                        .bucket_create_concurrency = 1};
    std::atomic<unsigned> fatal_calls{0};
    std::atomic<FatalError> fatal_reason{};
    BucketPool pool(
        config, kEpoch, files,
        {[] { return true; }, [] { return true; }, [&](FatalError reason) {
             fatal_reason = reason;
             ++fatal_calls;
         }});

    ASSERT_EQ(pool.Start(), ErrorCode::OK);
    EXPECT_EQ(pool.WaitUntilReady(Clock::now() + 5s),
              ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    pool.Stop();

    EXPECT_EQ(fatal_calls.load(), 1u);
    EXPECT_EQ(fatal_reason.load(), FatalError::NameCollision);
    std::string content;
    std::ifstream(existing_path) >> content;
    EXPECT_EQ(content, "existing");
}
#endif

}  // namespace
}  // namespace mooncake::moonindex
