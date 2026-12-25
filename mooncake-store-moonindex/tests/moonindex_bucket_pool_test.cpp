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
class ScopedTempDir {
   public:
    ScopedTempDir() {
        char tmpl[] = "/tmp/moonindex-XXXXXX";
        char* created = ::mkdtemp(tmpl);
        if (created != nullptr) {
            path_ = created;
        }
    }
    ~ScopedTempDir() {
        if (!path_.empty()) {
            std::error_code ec;
            std::filesystem::remove_all(path_, ec);
        }
    }

    const std::filesystem::path& path() const { return path_; }

   private:
    std::filesystem::path path_;
};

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
