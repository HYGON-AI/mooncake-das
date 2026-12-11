#include <fcntl.h>
#include <glog/logging.h>
#include <gtest/gtest.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <future>
#include <iterator>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <thread>
#include <type_traits>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include <ylt/struct_pb.hpp>

#include "crc32c.h"
#include "immutable_bucket_allocator_test_peer.h"
#include "master_metric_manager.h"
#include "replica.h"
#include "storage/distributed/bucket_entry_layout.h"
#include "storage/distributed/immutable_bucket_allocator.h"
#include "storage/distributed/shard_allocator.h"
#include "storage/distributed/distributed_storage_backend.h"
#include "storage/distributed/dfs_allocator_interface.h"
#include "storage/distributed/posix_fs_adapter.h"
#include "storage/distributed/dfs_log_limiter.h"

namespace mooncake::test {

namespace {

class TempDir {
   public:
    explicit TempDir(const std::string& prefix) {
        static std::atomic<int64_t> counter{0};
        path_ = std::filesystem::temp_directory_path() /
                (prefix + "_" + std::to_string(::getpid()) + "_" +
                 std::to_string(++counter));
        path_str_ = path_.string();
        std::filesystem::create_directories(path_);
    }

    ~TempDir() {
        std::error_code ec;
        std::filesystem::remove_all(path_, ec);
    }

    TempDir(const TempDir&) = delete;
    TempDir& operator=(const TempDir&) = delete;

    const std::string& path() const { return path_str_; }

    std::string file(const std::string& name) const {
        return (path_ / name).string();
    }

   private:
    std::filesystem::path path_;
    std::string path_str_;
};

class ScopedBucketPrecreateLogCapture : public google::LogSink {
   public:
    ScopedBucketPrecreateLogCapture() { google::AddLogSink(this); }
    ~ScopedBucketPrecreateLogCapture() override { google::RemoveLogSink(this); }

    void send(google::LogSeverity severity, const char* full_filename,
              const char* base_filename, int line, const struct ::tm* tm_time,
              const char* message, size_t message_len) override {
        (void)severity;
        (void)full_filename;
        (void)base_filename;
        (void)line;
        (void)tm_time;
        const std::string text(message, message_len);
        std::lock_guard<std::mutex> lock(mutex_);
        if (text.find("Failed to delete bucket") != std::string::npos) {
            cleanup_messages_.push_back(text);
        }
        if (text.find("Failed to precreate DFS bucket") == std::string::npos) {
            return;
        }
        messages_.push_back(text);
    }

    std::vector<std::string> messages() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return messages_;
    }

    std::vector<std::string> cleanup_messages() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return cleanup_messages_;
    }

   private:
    mutable std::mutex mutex_;
    std::vector<std::string> messages_;
    std::vector<std::string> cleanup_messages_;
};

constexpr uint64_t kAlignment = 4096;
constexpr uint64_t kBucketCapacity = 64 * 1024;

TEST(DfsLogLimiterTest, IndependentSitesCountSuppressedMessagesAcrossWindows) {
    DfsLogLimiter first;
    DfsLogLimiter second;
    const auto now = DfsLogLimiter::Clock::now();
    ASSERT_EQ(first.ShouldLog(now), std::optional<uint64_t>(0));
    EXPECT_EQ(second.ShouldLog(now), std::optional<uint64_t>(0));
    for (int i = 0; i < 100; ++i) {
        EXPECT_FALSE(first.ShouldLog(now + std::chrono::seconds(29)));
    }
    EXPECT_EQ(first.ShouldLog(now + std::chrono::seconds(30)),
              std::optional<uint64_t>(100));
    EXPECT_EQ(second.ShouldLog(now + std::chrono::seconds(30)),
              std::optional<uint64_t>(0));
}

TEST(DfsLogLimiterTest, ConcurrentFailuresShareOneSiteQuota) {
    DfsLogLimiter limiter;
    const auto now = DfsLogLimiter::Clock::now();
    std::atomic<int> logged{0};
    std::vector<std::thread> workers;
    for (int i = 0; i < 8; ++i) {
        workers.emplace_back([&] {
            for (int j = 0; j < 100; ++j) {
                if (limiter.ShouldLog(now)) ++logged;
            }
        });
    }
    for (auto& worker : workers) worker.join();
    EXPECT_EQ(logged.load(), 1);
    EXPECT_EQ(limiter.ShouldLog(now + std::chrono::seconds(30)),
              std::optional<uint64_t>(799));
}

template <typename T, typename = void>
struct HasBucketGeneration : std::false_type {};

template <typename T>
struct HasBucketGeneration<
    T, std::void_t<decltype(std::declval<T&>().bucket_generation)>>
    : std::true_type {};

static_assert(!HasBucketGeneration<PersistedBucketMetadata>::value);

DistributedStorageConfig MakeBucketConfig(const std::string& fsdir,
                                          uint64_t bucket_capacity,
                                          int64_t max_bucket_count) {
    DistributedStorageConfig config;
    config.fsdir = fsdir;
    config.fs_adapter_type = "posix";
    config.allocator_type = DfsAllocatorType::BUCKET;
    config.bucket_capacity = bucket_capacity;
    config.bucket_recovery_enabled = true;
    config.max_bucket_count = max_bucket_count;
    config.ready_bucket_target = 0;
    config.bucket_delete_concurrency = 0;
    config.alignment = kAlignment;
    config.bucket_batch_alignment = 0;
    config.single_tenant = true;
    config.eviction_enabled = false;
    config.eviction_high_watermark = 0.9;
    config.eviction_low_watermark = 0.7;
    config.deferred_free_duration = std::chrono::seconds(0);
    config.eviction_check_interval = std::chrono::seconds(1);
    // Shard fields still have to validate; they are unused in bucket mode.
    config.shard_count = 1;
    config.shard_capacity = bucket_capacity;
    return config;
}

DistributedStorageConfig MakeShardConfig(const std::string& fsdir,
                                         int shard_count,
                                         uint64_t shard_capacity) {
    DistributedStorageConfig config;
    config.fsdir = fsdir;
    config.fs_adapter_type = "posix";
    config.allocator_type = DfsAllocatorType::SHARD;
    config.shard_count = shard_count;
    config.shard_capacity = shard_capacity;
    config.alignment = kAlignment;
    config.single_tenant = true;
    config.eviction_enabled = false;
    config.deferred_free_duration = std::chrono::seconds(0);
    config.eviction_check_interval = std::chrono::seconds(1);
    return config;
}

// Bucket descriptors now point directly at the aligned entry/object start.
uint64_t EntryStartOf(const DistributedFSDescriptor& desc) {
    return desc.offset;
}

std::string BucketMetaFile(const TempDir& tmp, int64_t bucket_id) {
    return tmp.file("bucket_" +
                    ImmutableBucketAllocator::FormatBucketId(bucket_id) + ".meta");
}

// Seals the current active bucket, which is the only moment its `.meta` file is
// written. The filler object is sized so that it only fits into an empty
// bucket, forcing the allocator to roll over instead of appending.
std::optional<DistributedFSDescriptor> RollOverActiveBucket(
    ImmutableBucketAllocator& alloc, const std::string& filler_key,
    uint64_t bucket_capacity) {
    auto desc = alloc.Allocate(filler_key, bucket_capacity);
    if (!desc) return std::nullopt;
    return *desc;
}

std::optional<int64_t> ReadDfsBucketCreateFailureTotal() {
    const std::string serialized =
        MasterMetricManager::instance().serialize_metrics();
    const std::string line_prefix =
        "dfs_bucket_create_total{result=\"failure\"} ";
    size_t line_begin = 0;
    while (line_begin < serialized.size()) {
        const size_t line_end = serialized.find('\n', line_begin);
        if (serialized.compare(line_begin, line_prefix.size(), line_prefix) ==
            0) {
            const size_t value_begin = line_begin + line_prefix.size();
            const size_t value_end = line_end == std::string::npos
                                         ? serialized.size()
                                         : line_end;
            return std::stoll(
                serialized.substr(value_begin, value_end - value_begin));
        }
        if (line_end == std::string::npos) break;
        line_begin = line_end + 1;
    }
    return std::nullopt;
}

}  // namespace

// ---------------------------------------------------------------------------
// ImmutableBucketAllocator: allocation
// ---------------------------------------------------------------------------

TEST(ImmutableBucketAllocatorTest, AllocateReturnsBucketIdAndObjectOffset) {
    TempDir tmp("bucket_alloc");
    ImmutableBucketAllocator alloc;
    ASSERT_TRUE(alloc.Init(MakeBucketConfig(tmp.path(), kBucketCapacity, 8)));
    EXPECT_TRUE(alloc.IsInitialized());
    EXPECT_EQ(alloc.Type(), DfsAllocatorType::BUCKET);

    const std::string key = "key1";
    auto desc = alloc.Allocate(key, 100);
    ASSERT_TRUE(desc.has_value()) << toString(desc.error());

    // The object begins at the aligned entry start; no key header is stored in
    // the data file.
    EXPECT_EQ(EntryStartOf(*desc), 0u);
    EXPECT_EQ(desc->offset, 0u);
    EXPECT_EQ(desc->object_size, 100u);
    EXPECT_EQ(desc->aligned_size, kAlignment);
    EXPECT_EQ(desc->shard_idx, 0);
    EXPECT_NE(desc->file_path.find("bucket_"), std::string::npos);
    EXPECT_NE(desc->file_path.find(".data"), std::string::npos);

    // The data file must be preallocated to the full bucket capacity.
    EXPECT_TRUE(std::filesystem::exists(desc->file_path));
    EXPECT_EQ(std::filesystem::file_size(desc->file_path), kBucketCapacity);
}

TEST(ImmutableBucketAllocatorTest, AllocateRejectsInvalidRequests) {
    TempDir tmp("bucket_alloc_invalid");
    ImmutableBucketAllocator alloc;
    ASSERT_TRUE(alloc.Init(MakeBucketConfig(tmp.path(), kBucketCapacity, 8)));

    auto empty_key = alloc.Allocate("", 100);
    ASSERT_FALSE(empty_key.has_value());
    EXPECT_EQ(empty_key.error(), ErrorCode::INVALID_PARAMS);

    auto zero_size = alloc.Allocate("k", 0);
    ASSERT_FALSE(zero_size.has_value());
    EXPECT_EQ(zero_size.error(), ErrorCode::INVALID_PARAMS);

    // An object larger than one bucket can never be placed contiguously.
    auto too_large = alloc.Allocate("k", kBucketCapacity + 1);
    ASSERT_FALSE(too_large.has_value());
    EXPECT_EQ(too_large.error(), ErrorCode::INVALID_PARAMS);

    // A duplicate key must not silently create a second live allocation. The
    // allocator reports it as OBJECT_ALREADY_EXISTS so a batch caller can
    // distinguish "this one key is taken" from a malformed request.
    ASSERT_TRUE(alloc.Allocate("dup", 100).has_value());
    auto duplicate = alloc.Allocate("dup", 100);
    ASSERT_FALSE(duplicate.has_value());
    EXPECT_EQ(duplicate.error(), ErrorCode::OBJECT_ALREADY_EXISTS);
}

// Keep the startup bucket available, then pause every background refill. The
// shared state stays alive in the hook until the allocator joins its workers;
// releasing on scope exit also makes fatal test assertions safe.
class ScopedBucketRefillPause {
   public:
    explicit ScopedBucketRefillPause(ImmutableBucketAllocator& allocator) {
        allocator.SetBeforeBucketPreallocateHookForTesting([state = state_] {
            std::unique_lock<std::mutex> lock(state->mutex);
            if (++state->calls == 1) return;
            state->blocked = true;
            state->cv.notify_all();
            state->cv.wait(lock, [&] { return state->released; });
        });
    }

    ~ScopedBucketRefillPause() { Release(); }

    bool WaitUntilBlocked() {
        std::unique_lock<std::mutex> lock(state_->mutex);
        return state_->cv.wait_for(lock, std::chrono::seconds(2),
                                   [&] { return state_->blocked; });
    }

    void Release() {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->released = true;
        state_->cv.notify_all();
    }

   private:
    struct State {
        std::mutex mutex;
        std::condition_variable cv;
        int calls = 0;
        bool blocked = false;
        bool released = false;
    };
    std::shared_ptr<State> state_ = std::make_shared<State>();
};

TEST(ImmutableBucketAllocatorTest,
     StalledRefillTimesOutRollsBackAndRecoversWithoutCancellingCreation) {
    TempDir tmp("bucket_refill_timeout");
    auto config = MakeBucketConfig(tmp.path(), kBucketCapacity, 8);
    config.ready_bucket_target = 1;
    config.bucket_create_concurrency = 1;
    config.bucket_allocation_timeout_ms = 50;
    ImmutableBucketAllocator alloc;
    ScopedBucketRefillPause pause(alloc);
    ASSERT_TRUE(alloc.Init(config));

    // Reserve in bucket 0, then block trying to place the second object. A
    // timeout must roll back the first reservation as well.
    auto batch = std::async(std::launch::async, [&] {
        return alloc.BatchAllocate({{"partial", kBucketCapacity / 2},
                                    {"needs_next", kBucketCapacity}});
    });
    const bool refill_blocked = pause.WaitUntilBlocked();
    const auto status = batch.wait_for(std::chrono::seconds(1));
    const auto state = ImmutableBucketAllocatorTestPeer::PoolWaitState(alloc);
    // Unblock before asserting/getting so a regression cannot hang teardown.
    pause.Release();
    const auto results = batch.get();

    ASSERT_TRUE(refill_blocked);
    ASSERT_EQ(status, std::future_status::ready);
    EXPECT_EQ(state.first, 0u);
    EXPECT_EQ(state.second, 1u);  // Timeout did not cancel/reset the creator.
    ASSERT_EQ(results.size(), 2u);
    EXPECT_FALSE(results[0].success);
    EXPECT_FALSE(results[1].success);
    EXPECT_EQ(results[1].error, ErrorCode::DFS_SERVICE_UNAVAILABLE);
    EXPECT_EQ(alloc.GetUsedBytes(), 0u);
    ASSERT_TRUE(ImmutableBucketAllocatorTestPeer::WaitForReadyBucket(alloc));
    // The timed-out batch left no key-index entry or pending reservation.
    auto retried = alloc.Allocate("partial", kBucketCapacity / 2);
    ASSERT_TRUE(retried.has_value());
    EXPECT_TRUE(alloc.MarkCommitted("partial", *retried));
}

TEST(ImmutableBucketAllocatorTest, StalledRefillReleasesConcurrentAllocators) {
    TempDir tmp("bucket_refill_concurrent_timeout");
    auto config = MakeBucketConfig(tmp.path(), kBucketCapacity, 8);
    config.ready_bucket_target = 1;
    config.bucket_create_concurrency = 1;
    config.bucket_allocation_timeout_ms = 50;
    ImmutableBucketAllocator alloc;
    ScopedBucketRefillPause pause(alloc);
    ASSERT_TRUE(alloc.Init(config));
    ASSERT_TRUE(alloc.Allocate("first", kBucketCapacity).has_value());
    ASSERT_TRUE(pause.WaitUntilBlocked());

    using AllocationResult = decltype(alloc.Allocate("", 0));
    std::vector<std::future<AllocationResult>> requests;
    for (int i = 0; i < 16; ++i) {
        requests.push_back(std::async(std::launch::async, [&, i] {
            return alloc.Allocate("waiter_" + std::to_string(i), kAlignment);
        }));
    }
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    bool all_returned = true;
    for (auto& request : requests) {
        all_returned &=
            request.wait_until(deadline) == std::future_status::ready;
    }
    const auto state = ImmutableBucketAllocatorTestPeer::PoolWaitState(alloc);
    pause.Release();
    for (auto& request : requests) {
        const auto result = request.get();
        EXPECT_FALSE(result.has_value());
        if (!result) {
            EXPECT_EQ(result.error(), ErrorCode::DFS_SERVICE_UNAVAILABLE);
        }
    }
    EXPECT_TRUE(all_returned);
    EXPECT_EQ(state.first, 0u);
    EXPECT_EQ(state.second, 1u);
}

TEST(ImmutableBucketAllocatorTest, RefillCompletingWithinBudgetServesWaiters) {
    TempDir tmp("bucket_refill_before_deadline");
    auto config = MakeBucketConfig(tmp.path(), kBucketCapacity, 8);
    config.ready_bucket_target = 1;
    config.bucket_create_concurrency = 1;
    config.bucket_allocation_timeout_ms = 1000;
    ImmutableBucketAllocator alloc;
    ScopedBucketRefillPause pause(alloc);
    ASSERT_TRUE(alloc.Init(config));
    ASSERT_TRUE(alloc.Allocate("first", kBucketCapacity).has_value());
    ASSERT_TRUE(pause.WaitUntilBlocked());
    auto next = std::async(std::launch::async,
                           [&] { return alloc.Allocate("next", kAlignment); });
    pause.Release();
    auto result = next.get();
    ASSERT_TRUE(result.has_value());
    EXPECT_NE(result->shard_idx, 0);
    EXPECT_EQ(ImmutableBucketAllocatorTestPeer::PoolWaitState(alloc).first, 0u);
}

TEST(ImmutableBucketAllocatorTest,
     RetirePreservesInflightSynchronousBucketCreationState) {
    TempDir tmp("bucket_retire_inflight_creation");
    auto config = MakeBucketConfig(tmp.path(), kBucketCapacity, 8);
    ASSERT_EQ(config.ready_bucket_target, 0u);

    ImmutableBucketAllocator alloc;
    ASSERT_TRUE(alloc.Init(config));

    std::mutex hook_mutex;
    std::condition_variable hook_cv;
    bool creation_started = false;
    bool allow_creation = false;
    alloc.SetBeforeBucketPreallocateHookForTesting([&] {
        std::unique_lock<std::mutex> lock(hook_mutex);
        creation_started = true;
        hook_cv.notify_all();
        hook_cv.wait(lock, [&] { return allow_creation; });
    });

    std::vector<BatchAllocateResult> retired_results;
    std::thread allocation([&] {
        retired_results = alloc.BatchAllocate({{"retired_key", kAlignment}});
    });

    bool reached_preallocate = false;
    {
        std::unique_lock<std::mutex> lock(hook_mutex);
        reached_preallocate = hook_cv.wait_for(
            lock, std::chrono::seconds(2), [&] { return creation_started; });
    }
    if (!reached_preallocate) {
        {
            std::lock_guard<std::mutex> lock(hook_mutex);
            allow_creation = true;
        }
        hook_cv.notify_all();
        allocation.join();
        FAIL() << "allocation did not reach the preallocation hook";
        return;
    }

    auto replacement = alloc.RetireAndCreateReplacementAllocator();
    const bool replacement_initialized =
        replacement != nullptr && replacement->Init(config).has_value();

    auto rejected = alloc.Allocate("post_retire", kAlignment);
    const bool post_retire_rejected =
        !rejected.has_value() &&
        rejected.error() == ErrorCode::DFS_SERVICE_UNAVAILABLE;

    {
        std::lock_guard<std::mutex> lock(hook_mutex);
        allow_creation = true;
    }
    hook_cv.notify_all();
    allocation.join();

    ASSERT_NE(replacement, nullptr);
    ASSERT_TRUE(replacement_initialized);
    EXPECT_TRUE(post_retire_rejected);
    ASSERT_EQ(retired_results.size(), 1u);
    EXPECT_FALSE(retired_results[0].success);
    EXPECT_EQ(retired_results[0].error,
              ErrorCode::DFS_SERVICE_UNAVAILABLE);

    auto replacement_allocation =
        replacement->Allocate("replacement_key", kAlignment);
    ASSERT_TRUE(replacement_allocation.has_value())
        << toString(replacement_allocation.error());
    EXPECT_EQ(replacement_allocation->shard_idx, 1);
}

std::string BucketDataFile(const TempDir& tmp, int64_t bucket_id) {
    return tmp.file("bucket_" +
                    ImmutableBucketAllocator::FormatBucketId(bucket_id) + ".data");
}

bool WriteBucketMetadata(const TempDir& tmp, PersistedBucketMetadata snapshot) {
    snapshot.checksum = 0;
    std::string checksum_payload;
    struct_pb::to_pb(snapshot, checksum_payload);
    snapshot.checksum =
        Crc32cValue(checksum_payload.data(), checksum_payload.size());
    std::string payload;
    struct_pb::to_pb(snapshot, payload);

    const std::string path = BucketMetaFile(tmp, snapshot.bucket_id);
    const int fd = ::open(path.c_str(), O_CREAT | O_TRUNC | O_WRONLY, 0644);
    if (fd < 0) return false;
    const ssize_t written = ::pwrite(fd, payload.data(), payload.size(), 0);
    const int close_result = ::close(fd);
    return written == static_cast<ssize_t>(payload.size()) && close_result == 0;
}

bool CreateBucketDataFile(const TempDir& tmp, int64_t bucket_id,
                          uint64_t capacity) {
    const std::string path = BucketDataFile(tmp, bucket_id);
    const int fd = ::open(path.c_str(), O_CREAT | O_TRUNC | O_WRONLY, 0644);
    if (fd < 0) return false;
    const int truncate_result = ::ftruncate(fd, static_cast<off_t>(capacity));
    const int close_result = ::close(fd);
    return truncate_result == 0 && close_result == 0;
}

PersistedBucketMetadata MakeMetadataSnapshot(
    int64_t bucket_id, std::string key, uint64_t entry_offset,
    uint64_t generation, uint32_t version = kBucketMetadataVersion) {
    PersistedBucketEntry entry;
    entry.key = std::move(key);
    entry.entry_offset = entry_offset;
    entry.key_size = entry.key.size();
    entry.value_size = 100;
    entry.reserved_size = kAlignment;
    entry.generation = generation;
    entry.state = static_cast<int32_t>(BucketEntryState::COMMITTED);

    PersistedBucketMetadata snapshot;
    snapshot.version = version;
    snapshot.bucket_id = bucket_id;
    snapshot.capacity = kBucketCapacity;
    snapshot.alignment = kAlignment;
    snapshot.append_offset = entry_offset + entry.reserved_size;
    snapshot.entries.push_back(std::move(entry));
    return snapshot;
}

TEST(ImmutableBucketAllocatorTest, KeyLengthDoesNotAffectReservedSize) {
    TempDir tmp("bucket_key_length");
    ImmutableBucketAllocator alloc;
    ASSERT_TRUE(alloc.Init(MakeBucketConfig(tmp.path(), kBucketCapacity, 8)));

    auto short_key = alloc.Allocate("a", 100);
    auto long_key = alloc.Allocate(std::string(1024, 'k'), 100);
    ASSERT_TRUE(short_key.has_value());
    ASSERT_TRUE(long_key.has_value());
    EXPECT_EQ(short_key->aligned_size, kAlignment);
    EXPECT_EQ(long_key->aligned_size, short_key->aligned_size);
    EXPECT_EQ(short_key->offset, 0u);
    EXPECT_EQ(long_key->offset, kAlignment);
}

TEST(ImmutableBucketAllocatorTest, UninitializedAllocatorReportsUnavailable) {
    ImmutableBucketAllocator alloc;
    EXPECT_FALSE(alloc.IsInitialized());
    auto desc = alloc.Allocate("k", 100);
    ASSERT_FALSE(desc.has_value());
    EXPECT_EQ(desc.error(), ErrorCode::DFS_SERVICE_UNAVAILABLE);
}

TEST(ImmutableBucketAllocatorTest,
     BackgroundPrecreateFailuresAreRateLimitedAndRetry) {
    TempDir tmp("bucket_precreate_failure_rate_limit");
    auto config = MakeBucketConfig(tmp.path(), kBucketCapacity, 8);
    config.ready_bucket_target = 1;
    config.bucket_create_concurrency = 1;

    ImmutableBucketAllocator alloc;
    ASSERT_TRUE(alloc.Init(config));
    const auto failures_before = ReadDfsBucketCreateFailureTotal();
    ASSERT_TRUE(failures_before.has_value());

    // Replace the initialized directory with a file. PreallocateFile now fails
    // deterministically even when the test runs with elevated privileges.
    std::filesystem::remove_all(tmp.path());
    {
        std::ofstream blocker(tmp.path());
        ASSERT_TRUE(blocker.good());
    }

    ScopedBucketPrecreateLogCapture log_capture;
    auto allocated = alloc.Allocate("precreate_retry", 100);
    ASSERT_TRUE(allocated.has_value());

    const auto first_deadline = std::chrono::steady_clock::now() +
                                std::chrono::seconds(3);
    auto first_failures = ReadDfsBucketCreateFailureTotal();
    while ((!first_failures || *first_failures == *failures_before) &&
           std::chrono::steady_clock::now() < first_deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
        first_failures = ReadDfsBucketCreateFailureTotal();
    }
    ASSERT_TRUE(first_failures.has_value());
    ASSERT_GT(*first_failures, *failures_before);

    // Exhaust the active bucket, then keep requesting space during backoff.
    // Previously every allocation cleared the deadline and retried metadata I/O.
    for (int i = 0; i < 200; ++i) {
        (void)alloc.Allocate("backoff_" + std::to_string(i), kBucketCapacity);
    }
    const auto immediate_failures = ReadDfsBucketCreateFailureTotal();
    ASSERT_TRUE(immediate_failures.has_value());
    EXPECT_EQ(*immediate_failures, *first_failures);
    EXPECT_TRUE(log_capture.cleanup_messages().empty());

    const auto deadline = std::chrono::steady_clock::now() +
                          std::chrono::seconds(5);
    auto failures_after = first_failures;
    while (std::chrono::steady_clock::now() < deadline) {
        failures_after = ReadDfsBucketCreateFailureTotal();
        if (failures_after && *failures_after >= *failures_before + 3) break;
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    ASSERT_TRUE(failures_after.has_value());
    EXPECT_GE(*failures_after, *failures_before + 3);
    EXPECT_LE(*failures_after, *failures_before + 3);
    const auto messages = log_capture.messages();
    // Another test may have already used this process-wide warning quota.
    EXPECT_LE(messages.size(), 1u);
    for (const auto& message : messages) {
        EXPECT_NE(message.find("suppressed="), std::string::npos);
    }
    EXPECT_TRUE(log_capture.cleanup_messages().empty());

    // Recovery is driven by the worker's next timed retry, without resetting it.
    std::filesystem::remove(tmp.path());
    std::filesystem::create_directory(tmp.path());
    const auto recovery_deadline = std::chrono::steady_clock::now() +
                                   std::chrono::seconds(6);
    bool recovered = false;
    while (std::chrono::steady_clock::now() < recovery_deadline) {
        auto retry = alloc.Allocate("after_recovery", kBucketCapacity);
        if (retry) {
            EXPECT_NE(retry->file_path, allocated->file_path);
            recovered = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    EXPECT_TRUE(recovered);

}

TEST(ImmutableBucketAllocatorTest, InitRejectsInvalidConfiguration) {
    TempDir tmp("bucket_init_invalid");

    {
        auto config = MakeBucketConfig(tmp.path(), 0, 8);
        ImmutableBucketAllocator alloc;
        auto result = alloc.Init(config);
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
    }
    {
        // max_bucket_count must be > 0: it is the fixed watermark denominator.
        auto config = MakeBucketConfig(tmp.path(), kBucketCapacity, 0);
        ImmutableBucketAllocator alloc;
        auto result = alloc.Init(config);
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
    }
    {
        auto config = MakeBucketConfig(tmp.path(), kBucketCapacity, 8);
        config.alignment = 3000;  // not a power of two
        ImmutableBucketAllocator alloc;
        auto result = alloc.Init(config);
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
    }
    {
        auto config = MakeBucketConfig(tmp.path(), kBucketCapacity, 8);
        config.eviction_low_watermark = 0.95;
        config.eviction_high_watermark = 0.9;
        ImmutableBucketAllocator alloc;
        auto result = alloc.Init(config);
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
    }
    {
        auto config = MakeBucketConfig(tmp.path(), kBucketCapacity, 8);
        config.fs_adapter_type = "nonexistent";
        ImmutableBucketAllocator alloc;
        auto result = alloc.Init(config);
        ASSERT_FALSE(result.has_value());
    }
}

TEST(ImmutableBucketAllocatorTest, MultipleObjectsShareBucketWithDistinctOffsets) {
    TempDir tmp("bucket_multi");
    ImmutableBucketAllocator alloc;
    ASSERT_TRUE(alloc.Init(MakeBucketConfig(tmp.path(), kBucketCapacity, 8)));

    std::vector<std::pair<std::string, DistributedFSDescriptor>> allocations;
    for (int i = 0; i < 4; ++i) {
        const std::string key = "key" + std::to_string(i);
        auto desc = alloc.Allocate(key, 100);
        ASSERT_TRUE(desc.has_value()) << "allocation " << i;
        allocations.emplace_back(key, *desc);
    }

    // All four fit in the first bucket, at strictly increasing, aligned,
    // non-overlapping entry starts.
    uint64_t previous_end = 0;
    for (const auto& [key, desc] : allocations) {
        EXPECT_EQ(desc.shard_idx, 0) << "key=" << key;
        const uint64_t entry_start = EntryStartOf(desc);
        EXPECT_EQ(entry_start % kAlignment, 0u) << "key=" << key;
        EXPECT_EQ(entry_start, previous_end) << "key=" << key;
        previous_end = entry_start + desc.aligned_size;
    }
    EXPECT_EQ(alloc.GetBucketCount(), 1u);
}

TEST(ImmutableBucketAllocatorTest, BucketRolloverCreatesNewBucket) {
    TempDir tmp("bucket_rollover");
    // Capacity for exactly two 4096-byte entries.
    const uint64_t capacity = 2 * kAlignment;
    ImmutableBucketAllocator alloc;
    ASSERT_TRUE(alloc.Init(MakeBucketConfig(tmp.path(), capacity, 8)));

    std::vector<int> bucket_ids;
    for (int i = 0; i < 5; ++i) {
        auto desc = alloc.Allocate("k" + std::to_string(i), 100);
        ASSERT_TRUE(desc.has_value()) << "allocation " << i;
        bucket_ids.push_back(desc->shard_idx);
    }

    EXPECT_EQ(bucket_ids[0], 0);
    EXPECT_EQ(bucket_ids[1], 0);
    EXPECT_EQ(bucket_ids[2], 1);  // rolled over
    EXPECT_EQ(bucket_ids[3], 1);
    EXPECT_EQ(bucket_ids[4], 2);
    EXPECT_EQ(alloc.GetBucketCount(), 3u);
}

TEST(ImmutableBucketAllocatorTest, MaxBucketCountIsEnforced) {
    TempDir tmp("bucket_max_count");
    const uint64_t capacity = kAlignment;  // one entry per bucket
    ImmutableBucketAllocator alloc;
    ASSERT_TRUE(alloc.Init(MakeBucketConfig(tmp.path(), capacity, 2)));

    ASSERT_TRUE(alloc.Allocate("k0", 100).has_value());
    ASSERT_TRUE(alloc.Allocate("k1", 100).has_value());
    auto exhausted = alloc.Allocate("k2", 100);
    ASSERT_FALSE(exhausted.has_value());
    EXPECT_EQ(exhausted.error(), ErrorCode::NO_AVAILABLE_HANDLE);
    EXPECT_EQ(alloc.GetBucketCount(), 2u);
}

// ---------------------------------------------------------------------------
// ImmutableBucketAllocator: BatchAllocate
// ---------------------------------------------------------------------------

TEST(ImmutableBucketAllocatorTest, BatchAllocateIsContiguous) {
    TempDir tmp("bucket_batch");
    ImmutableBucketAllocator alloc;
    ASSERT_TRUE(alloc.Init(MakeBucketConfig(tmp.path(), kBucketCapacity, 8)));

    std::vector<BatchAllocateRequest> requests;
    for (int i = 0; i < 4; ++i) {
        requests.push_back({"batch_key_" + std::to_string(i), 100});
    }

    auto results = alloc.BatchAllocate(requests);
    ASSERT_EQ(results.size(), requests.size());

    uint64_t expected_start = 0;
    for (size_t i = 0; i < results.size(); ++i) {
        ASSERT_TRUE(results[i].success) << "entry " << i;
        EXPECT_EQ(results[i].key, requests[i].key);
        EXPECT_EQ(results[i].descriptor.shard_idx, 0);
        const uint64_t entry_start = EntryStartOf(results[i].descriptor);
        // Contiguity: each entry begins exactly where the previous one ended.
        EXPECT_EQ(entry_start, expected_start) << "entry " << i;
        expected_start = entry_start + results[i].descriptor.aligned_size;
    }
}

TEST(ImmutableBucketAllocatorTest, ConcurrentBatchesDoNotInterleave) {
    TempDir tmp("bucket_batch_concurrent");
    ImmutableBucketAllocator alloc;
    ASSERT_TRUE(alloc.Init(MakeBucketConfig(tmp.path(), 4 * 1024 * 1024, 16)));

    constexpr int kThreads = 4;
    constexpr int kKeysPerBatch = 8;
    std::vector<std::vector<BatchAllocateResult>> per_thread(kThreads);
    std::vector<std::thread> threads;
    for (int t = 0; t < kThreads; ++t) {
        threads.emplace_back([&alloc, &per_thread, t]() {
            std::vector<BatchAllocateRequest> requests;
            for (int i = 0; i < kKeysPerBatch; ++i) {
                requests.push_back(
                    {"t" + std::to_string(t) + "_k" + std::to_string(i), 1024});
            }
            per_thread[t] = alloc.BatchAllocate(requests);
        });
    }
    for (auto& thread : threads) thread.join();

    // Every batch must occupy one contiguous run within a single bucket, with
    // no other batch's entry inside its span.
    struct Span {
        int bucket_id;
        uint64_t begin;
        uint64_t end;
    };
    std::vector<Span> spans;
    for (int t = 0; t < kThreads; ++t) {
        ASSERT_EQ(per_thread[t].size(), static_cast<size_t>(kKeysPerBatch));
        uint64_t expected_start = 0;
        int bucket_id = -1;
        uint64_t begin = 0;
        for (int i = 0; i < kKeysPerBatch; ++i) {
            const auto& result = per_thread[t][i];
            ASSERT_TRUE(result.success) << "thread " << t << " entry " << i;
            const uint64_t entry_start = EntryStartOf(result.descriptor);
            if (i == 0) {
                bucket_id = result.descriptor.shard_idx;
                begin = entry_start;
            } else {
                EXPECT_EQ(result.descriptor.shard_idx, bucket_id)
                    << "thread " << t << " spilled to another bucket";
                EXPECT_EQ(entry_start, expected_start)
                    << "thread " << t << " entry " << i << " is not contiguous";
            }
            expected_start = entry_start + result.descriptor.aligned_size;
        }
        spans.push_back({bucket_id, begin, expected_start});
    }

    for (size_t a = 0; a < spans.size(); ++a) {
        for (size_t b = a + 1; b < spans.size(); ++b) {
            if (spans[a].bucket_id != spans[b].bucket_id) continue;
            const bool disjoint = spans[a].end <= spans[b].begin ||
                                  spans[b].end <= spans[a].begin;
            EXPECT_TRUE(disjoint)
                << "batches " << a << " and " << b << " overlap in bucket "
                << spans[a].bucket_id;
        }
    }
}

TEST(ImmutableBucketAllocatorTest, BatchLargerThanBucketSpansBuckets) {
    TempDir tmp("bucket_batch_too_big");
    const uint64_t capacity = 2 * kAlignment;
    ImmutableBucketAllocator alloc;
    ASSERT_TRUE(alloc.Init(MakeBucketConfig(tmp.path(), capacity, 8)));

    // The batch is larger than one bucket, but each object fits. Pack the first
    // two entries into bucket 0 and continue with the complete third object in
    // bucket 1; no object is split across files.
    std::vector<BatchAllocateRequest> requests{
        {"a", 100}, {"b", 100}, {"c", 100}};
    auto results = alloc.BatchAllocate(requests);
    ASSERT_EQ(results.size(), 3u);
    for (const auto& result : results) EXPECT_TRUE(result.success);
    EXPECT_EQ(results[0].descriptor.shard_idx, 0);
    EXPECT_EQ(results[1].descriptor.shard_idx, 0);
    EXPECT_EQ(results[2].descriptor.shard_idx, 1);
    EXPECT_EQ(EntryStartOf(results[0].descriptor), 0u);
    EXPECT_EQ(EntryStartOf(results[1].descriptor), kAlignment);
    EXPECT_EQ(EntryStartOf(results[2].descriptor), 0u);
}

TEST(ImmutableBucketAllocatorTest, BatchRollsOverToNewBucketWhenActiveIsFull) {
    TempDir tmp("bucket_batch_rollover");
    const uint64_t capacity = 4 * kAlignment;
    ImmutableBucketAllocator alloc;
    ASSERT_TRUE(alloc.Init(MakeBucketConfig(tmp.path(), capacity, 8)));

    // Fill three of four slots in bucket 0.
    for (int i = 0; i < 3; ++i) {
        ASSERT_TRUE(alloc.Allocate("pre" + std::to_string(i), 100).has_value());
    }

    // A 2-entry batch fills the remaining slot in bucket 0 and puts the
    // second complete object at offset 0 in bucket 1.
    std::vector<BatchAllocateRequest> requests{{"x", 100}, {"y", 100}};
    auto results = alloc.BatchAllocate(requests);
    ASSERT_EQ(results.size(), 2u);
    ASSERT_TRUE(results[0].success);
    ASSERT_TRUE(results[1].success);
    EXPECT_EQ(results[0].descriptor.shard_idx, 0);
    EXPECT_EQ(results[1].descriptor.shard_idx, 1);
    EXPECT_EQ(EntryStartOf(results[0].descriptor), kAlignment * 3);
    EXPECT_EQ(EntryStartOf(results[1].descriptor), 0u);
}

TEST(ImmutableBucketAllocatorTest, BatchAllocateRejectsBadRequestsAtomically) {
    TempDir tmp("bucket_batch_invalid");
    ImmutableBucketAllocator alloc;
    ASSERT_TRUE(alloc.Init(MakeBucketConfig(tmp.path(), kBucketCapacity, 8)));

    // Duplicate keys inside one batch.
    {
        std::vector<BatchAllocateRequest> requests{{"same", 10}, {"same", 10}};
        auto results = alloc.BatchAllocate(requests);
        ASSERT_EQ(results.size(), 2u);
        for (const auto& result : results) {
            EXPECT_FALSE(result.success);
            EXPECT_EQ(result.error, ErrorCode::INVALID_PARAMS);
        }
        EXPECT_FALSE(alloc.GetBucketIdForKey("same").has_value());
    }
    // Zero size anywhere in the batch fails the whole batch.
    {
        std::vector<BatchAllocateRequest> requests{{"ok", 10}, {"bad", 0}};
        auto results = alloc.BatchAllocate(requests);
        ASSERT_EQ(results.size(), 2u);
        EXPECT_FALSE(results[0].success);
        EXPECT_FALSE(results[1].success);
        EXPECT_FALSE(alloc.GetBucketIdForKey("ok").has_value());
    }
    // Empty batch is a no-op.
    {
        auto results = alloc.BatchAllocate({});
        EXPECT_TRUE(results.empty());
    }
}

// ---------------------------------------------------------------------------
// ImmutableBucketAllocator: Free / MarkCommitted
// ---------------------------------------------------------------------------

TEST(ImmutableBucketAllocatorTest, FreeTombstonesEntryAndAllowsReuseOfKey) {
    TempDir tmp("bucket_free");
    ImmutableBucketAllocator alloc;
    ASSERT_TRUE(alloc.Init(MakeBucketConfig(tmp.path(), kBucketCapacity, 8)));

    auto first = alloc.Allocate("k", 100);
    ASSERT_TRUE(first.has_value());
    ASSERT_TRUE(alloc.GetBucketIdForKey("k").has_value());

    alloc.Free("k", *first);
    EXPECT_FALSE(alloc.GetBucketIdForKey("k").has_value());

    // Buckets are append-only, so the key can be reallocated but not at the
    // same offset: the freed space is only reclaimed by whole-bucket eviction.
    auto second = alloc.Allocate("k", 100);
    ASSERT_TRUE(second.has_value());
    EXPECT_NE(second->offset, first->offset);
}

TEST(ImmutableBucketAllocatorTest, StaleFreeDoesNotDropNewAllocation) {
    TempDir tmp("bucket_stale_free");
    ImmutableBucketAllocator alloc;
    ASSERT_TRUE(alloc.Init(MakeBucketConfig(tmp.path(), kBucketCapacity, 8)));

    auto first = alloc.Allocate("k", 100);
    ASSERT_TRUE(first.has_value());
    alloc.Free("k", *first);
    auto second = alloc.Allocate("k", 100);
    ASSERT_TRUE(second.has_value());

    // A late Free carrying the superseded descriptor must be a no-op.
    alloc.Free("k", *first);
    auto bucket_id = alloc.GetBucketIdForKey("k");
    ASSERT_TRUE(bucket_id.has_value());
    EXPECT_EQ(*bucket_id, second->shard_idx);

    // A descriptor with a mismatching size must also be rejected.
    auto tampered = *second;
    tampered.object_size += 1;
    alloc.Free("k", tampered);
    EXPECT_TRUE(alloc.GetBucketIdForKey("k").has_value());

    // The genuine descriptor still frees it.
    alloc.Free("k", *second);
    EXPECT_FALSE(alloc.GetBucketIdForKey("k").has_value());
}

TEST(ImmutableBucketAllocatorTest, MarkCommittedValidatesDescriptorIdentity) {
    TempDir tmp("bucket_commit");
    ImmutableBucketAllocator alloc;
    ASSERT_TRUE(alloc.Init(MakeBucketConfig(tmp.path(), kBucketCapacity, 8)));

    auto desc = alloc.Allocate("k", 100);
    ASSERT_TRUE(desc.has_value());

    auto wrong = *desc;
    wrong.offset += kAlignment;
    EXPECT_FALSE(alloc.MarkCommitted("k", wrong));
    EXPECT_FALSE(alloc.MarkCommitted("other_key", *desc));

    EXPECT_TRUE(alloc.MarkCommitted("k", *desc));
    // Idempotent: a duplicate PutEnd for the same generation still succeeds.
    EXPECT_TRUE(alloc.MarkCommitted("k", *desc));
}

// ---------------------------------------------------------------------------
// ImmutableBucketAllocator: metadata persistence and recovery
// ---------------------------------------------------------------------------

TEST(ImmutableBucketAllocatorTest, MetadataIsPersistedWhenBucketIsSealed) {
    TempDir tmp("bucket_persist");
    ImmutableBucketAllocator alloc;
    ASSERT_TRUE(alloc.Init(MakeBucketConfig(tmp.path(), kBucketCapacity, 8)));

    auto desc = alloc.Allocate("persisted", 100);
    ASSERT_TRUE(desc.has_value());

    // The active bucket keeps its metadata in memory only: no file at all, and
    // in particular none of the legacy slot/log/temp companions.
    const std::string meta_path = BucketMetaFile(tmp, 0);
    EXPECT_FALSE(std::filesystem::exists(meta_path));
    EXPECT_FALSE(std::filesystem::exists(meta_path + ".0"));
    EXPECT_FALSE(std::filesystem::exists(meta_path + ".1"));
    EXPECT_FALSE(std::filesystem::exists(meta_path + ".log"));
    EXPECT_FALSE(std::filesystem::exists(meta_path + ".tmp"));

    // Rolling over to the next bucket seals bucket 0 and writes its one and
    // only metadata file.
    ASSERT_TRUE(
        RollOverActiveBucket(alloc, "filler", kBucketCapacity).has_value());
    ASSERT_TRUE(std::filesystem::exists(meta_path));
    EXPECT_GT(std::filesystem::file_size(meta_path), 0u);
    EXPECT_FALSE(std::filesystem::exists(meta_path + ".0"));
    EXPECT_FALSE(std::filesystem::exists(meta_path + ".1"));
    EXPECT_FALSE(std::filesystem::exists(meta_path + ".log"));
}

TEST(ImmutableBucketAllocatorTest, MetadataRoundTripKeepsEntryGenerationAndKey) {
    TempDir tmp("bucket_metadata_schema");
    {
        ImmutableBucketAllocator alloc;
        ASSERT_TRUE(
            alloc.Init(MakeBucketConfig(tmp.path(), kBucketCapacity, 8)));
        auto desc = alloc.Allocate("metadata_key", 100);
        ASSERT_TRUE(desc.has_value());
        ASSERT_TRUE(alloc.MarkCommitted("metadata_key", *desc));
        ASSERT_TRUE(
            RollOverActiveBucket(alloc, "filler", kBucketCapacity).has_value());
    }

    const std::string meta_path = BucketMetaFile(tmp, 0);
    const size_t size = std::filesystem::file_size(meta_path);
    std::string payload(size, '\0');
    const int fd = ::open(meta_path.c_str(), O_RDONLY);
    ASSERT_GE(fd, 0);
    ASSERT_EQ(::pread(fd, payload.data(), payload.size(), 0),
              static_cast<ssize_t>(payload.size()));
    ASSERT_EQ(::close(fd), 0);

    PersistedBucketMetadata snapshot;
    struct_pb::from_pb(snapshot, payload);
    EXPECT_EQ(snapshot.version, kBucketMetadataVersion);
    EXPECT_EQ(snapshot.version, 5u);
    ASSERT_FALSE(snapshot.entries.empty());
    EXPECT_EQ(snapshot.entries[0].key, "metadata_key");
    EXPECT_GT(snapshot.entries[0].generation, 0u);
}

TEST(ImmutableBucketAllocatorTest, RecoveryRejectsOldMetadataVersion) {
    TempDir tmp("bucket_old_metadata");
    auto old_snapshot =
        MakeMetadataSnapshot(0, "old_key", 0, 7, kBucketMetadataVersion - 1);
    ASSERT_TRUE(CreateBucketDataFile(tmp, 0, kBucketCapacity));
    ASSERT_TRUE(WriteBucketMetadata(tmp, std::move(old_snapshot)));

    ImmutableBucketAllocator recovered;
    ASSERT_TRUE(
        recovered.Init(MakeBucketConfig(tmp.path(), kBucketCapacity, 8)));
    EXPECT_TRUE(recovered.TakeRecoveredReplicas().empty());
    EXPECT_FALSE(std::filesystem::exists(BucketDataFile(tmp, 0)));
    EXPECT_FALSE(std::filesystem::exists(BucketMetaFile(tmp, 0)));
}

TEST(ImmutableBucketAllocatorTest, RecoveryChoosesLargestEntryGeneration) {
    TempDir tmp("bucket_duplicate_generation");
    ASSERT_TRUE(CreateBucketDataFile(tmp, 0, kBucketCapacity));
    ASSERT_TRUE(CreateBucketDataFile(tmp, 1, kBucketCapacity));
    ASSERT_TRUE(
        WriteBucketMetadata(tmp, MakeMetadataSnapshot(0, "duplicate", 0, 10)));
    ASSERT_TRUE(
        WriteBucketMetadata(tmp, MakeMetadataSnapshot(1, "duplicate", 0, 11)));

    ImmutableBucketAllocator recovered;
    ASSERT_TRUE(
        recovered.Init(MakeBucketConfig(tmp.path(), kBucketCapacity, 8)));
    auto replicas = recovered.TakeRecoveredReplicas();
    ASSERT_EQ(replicas.size(), 1u);
    EXPECT_EQ(replicas[0].key, "duplicate");
    EXPECT_EQ(replicas[0].descriptor.shard_idx, 1);
}

TEST(ImmutableBucketAllocatorTest, RecoveryBreaksGenerationTiesByLocation) {
    TempDir tmp("bucket_duplicate_tie");
    ASSERT_TRUE(CreateBucketDataFile(tmp, 0, kBucketCapacity));
    ASSERT_TRUE(CreateBucketDataFile(tmp, 1, kBucketCapacity));
    ASSERT_TRUE(WriteBucketMetadata(
        tmp, MakeMetadataSnapshot(0, "duplicate", kAlignment, 10)));
    ASSERT_TRUE(
        WriteBucketMetadata(tmp, MakeMetadataSnapshot(1, "duplicate", 0, 10)));

    ImmutableBucketAllocator recovered;
    ASSERT_TRUE(
        recovered.Init(MakeBucketConfig(tmp.path(), kBucketCapacity, 8)));
    auto replicas = recovered.TakeRecoveredReplicas();
    ASSERT_EQ(replicas.size(), 1u);
    EXPECT_EQ(replicas[0].descriptor.shard_idx, 1);
    EXPECT_EQ(replicas[0].descriptor.offset, 0u);
}

TEST(ImmutableBucketAllocatorTest, RecoveryRestoresOnlyCommittedEntries) {
    TempDir tmp("bucket_recover");
    DistributedFSDescriptor committed_desc;
    {
        ImmutableBucketAllocator alloc;
        ASSERT_TRUE(
            alloc.Init(MakeBucketConfig(tmp.path(), kBucketCapacity, 8)));
        auto committed = alloc.Allocate("committed", 100);
        ASSERT_TRUE(committed.has_value());
        committed_desc = *committed;
        ASSERT_TRUE(alloc.MarkCommitted("committed", committed_desc));

        auto pending = alloc.Allocate("pending", 100);
        ASSERT_TRUE(pending.has_value());
        // Deliberately not committed: it simulates a crash after PutStart but
        // before the DFS data write was confirmed.

        // Seal bucket 0 so that its metadata reaches disk at all. The filler
        // lands in bucket 1, which stays active and is therefore discarded.
        ASSERT_TRUE(
            RollOverActiveBucket(alloc, "filler", kBucketCapacity).has_value());
    }

    ImmutableBucketAllocator recovered;
    ASSERT_TRUE(
        recovered.Init(MakeBucketConfig(tmp.path(), kBucketCapacity, 8)));

    auto replicas = recovered.TakeRecoveredReplicas();
    ASSERT_EQ(replicas.size(), 1u);
    EXPECT_EQ(replicas[0].key, "committed");
    EXPECT_EQ(replicas[0].descriptor.offset, committed_desc.offset);
    EXPECT_EQ(replicas[0].descriptor.object_size, committed_desc.object_size);
    EXPECT_EQ(replicas[0].descriptor.aligned_size, committed_desc.aligned_size);
    EXPECT_EQ(replicas[0].descriptor.shard_idx, committed_desc.shard_idx);
    EXPECT_EQ(replicas[0].descriptor.file_path, committed_desc.file_path);
    // The recovered descriptor must keep the allocation identity it was
    // reserved with. A zero here would let a later completion match on the
    // layout fields alone and address a re-reservation of the same slot.
    EXPECT_NE(replicas[0].descriptor.AllocationGeneration(), 0u);
    EXPECT_EQ(replicas[0].descriptor.AllocationGeneration(),
              committed_desc.AllocationGeneration());

    EXPECT_TRUE(recovered.GetBucketIdForKey("committed").has_value());
    // The uncommitted entry must not come back as readable.
    EXPECT_FALSE(recovered.GetBucketIdForKey("pending").has_value());
    // The bucket that was still active at shutdown had no metadata, so its data
    // file was reclaimed and its uncommitted filler is gone as well.
    EXPECT_FALSE(recovered.GetBucketIdForKey("filler").has_value());
    EXPECT_EQ(recovered.GetBucketCount(), 1u);

    // A recovered bucket is sealed, so new allocations never append to it.
    auto fresh = recovered.Allocate("fresh", 100);
    ASSERT_TRUE(fresh.has_value());
    EXPECT_NE(fresh->shard_idx, committed_desc.shard_idx);
}

TEST(ImmutableBucketAllocatorTest, RecoveryDoesNotRevivedFreedKeys) {
    TempDir tmp("bucket_recover_tombstone");
    {
        ImmutableBucketAllocator alloc;
        ASSERT_TRUE(
            alloc.Init(MakeBucketConfig(tmp.path(), kBucketCapacity, 8)));
        auto desc = alloc.Allocate("gone", 100);
        ASSERT_TRUE(desc.has_value());
        ASSERT_TRUE(alloc.MarkCommitted("gone", *desc));
        // Seal the bucket first, so that "gone" is actually on disk and the
        // tombstone has something to invalidate.
        ASSERT_TRUE(
            RollOverActiveBucket(alloc, "filler", kBucketCapacity).has_value());
        ASSERT_TRUE(std::filesystem::exists(BucketMetaFile(tmp, 0)));

        alloc.Free("gone", *desc);
        // Free() defers its metadata write so it never fsyncs under a caller's
        // lock; make the tombstone durable before simulating the restart.
        EXPECT_GE(alloc.FlushDirtyMetadata(), 1u);
    }

    ImmutableBucketAllocator recovered;
    ASSERT_TRUE(
        recovered.Init(MakeBucketConfig(tmp.path(), kBucketCapacity, 8)));
    EXPECT_TRUE(recovered.TakeRecoveredReplicas().empty());
    EXPECT_FALSE(recovered.GetBucketIdForKey("gone").has_value());
}

TEST(ImmutableBucketAllocatorTest, DestructorFlushesDeferredTombstones) {
    TempDir tmp("bucket_dtor_flush");
    {
        ImmutableBucketAllocator alloc;
        ASSERT_TRUE(
            alloc.Init(MakeBucketConfig(tmp.path(), kBucketCapacity, 8)));
        auto desc = alloc.Allocate("gone", 100);
        ASSERT_TRUE(desc.has_value());
        ASSERT_TRUE(alloc.MarkCommitted("gone", *desc));
        ASSERT_TRUE(
            RollOverActiveBucket(alloc, "filler", kBucketCapacity).has_value());
        alloc.Free("gone", *desc);
        // No explicit flush: a clean shutdown must persist it anyway.
    }

    ImmutableBucketAllocator recovered;
    ASSERT_TRUE(
        recovered.Init(MakeBucketConfig(tmp.path(), kBucketCapacity, 8)));
    EXPECT_TRUE(recovered.TakeRecoveredReplicas().empty());
    EXPECT_FALSE(recovered.GetBucketIdForKey("gone").has_value());
}

TEST(ImmutableBucketAllocatorTest, FlushDirtyMetadataIsIdempotent) {
    TempDir tmp("bucket_flush_idempotent");
    ImmutableBucketAllocator alloc;
    ASSERT_TRUE(alloc.Init(MakeBucketConfig(tmp.path(), kBucketCapacity, 8)));

    // Nothing dirty yet.
    EXPECT_EQ(alloc.FlushDirtyMetadata(), 0u);

    auto desc = alloc.Allocate("k", 100);
    ASSERT_TRUE(desc.has_value());
    // The active bucket is never written, so allocating leaves nothing to
    // flush.
    EXPECT_EQ(alloc.FlushDirtyMetadata(), 0u);

    // Sealing writes the metadata inline, which also leaves nothing pending.
    ASSERT_TRUE(
        RollOverActiveBucket(alloc, "filler", kBucketCapacity).has_value());
    EXPECT_EQ(alloc.FlushDirtyMetadata(), 0u);

    // Freeing from the sealed bucket dirties it again.
    alloc.Free("k", *desc);
    EXPECT_GE(alloc.FlushDirtyMetadata(), 1u);
    // A second flush has nothing left to write.
    EXPECT_EQ(alloc.FlushDirtyMetadata(), 0u);
}

TEST(ImmutableBucketAllocatorTest, RecoveryRejectsCorruptAndTruncatedMetadata) {
    // Corrupt checksum: the whole bucket is discarded, never partially trusted.
    {
        TempDir tmp("bucket_recover_corrupt");
        std::string meta_path;
        std::string data_path;
        {
            ImmutableBucketAllocator alloc;
            ASSERT_TRUE(
                alloc.Init(MakeBucketConfig(tmp.path(), kBucketCapacity, 8)));
            auto desc = alloc.Allocate("k", 100);
            ASSERT_TRUE(desc.has_value());
            ASSERT_TRUE(alloc.MarkCommitted("k", *desc));
            ASSERT_TRUE(RollOverActiveBucket(alloc, "filler", kBucketCapacity)
                            .has_value());
            meta_path = BucketMetaFile(tmp, 0);
            data_path = desc->file_path;
            ASSERT_TRUE(std::filesystem::exists(meta_path));
        }
        // Flip bytes in the middle of the payload.
        {
            const int fd = ::open(meta_path.c_str(), O_RDWR);
            ASSERT_GE(fd, 0);
            const auto size = std::filesystem::file_size(meta_path);
            std::vector<char> buffer(size);
            ASSERT_EQ(::pread(fd, buffer.data(), size, 0),
                      static_cast<ssize_t>(size));
            for (size_t i = size / 2; i < size; ++i) {
                buffer[i] = static_cast<char>(~buffer[i]);
            }
            ASSERT_EQ(::pwrite(fd, buffer.data(), size, 0),
                      static_cast<ssize_t>(size));
            ::close(fd);
        }

        ImmutableBucketAllocator recovered;
        ASSERT_TRUE(
            recovered.Init(MakeBucketConfig(tmp.path(), kBucketCapacity, 8)));
        EXPECT_TRUE(recovered.TakeRecoveredReplicas().empty());
        EXPECT_FALSE(recovered.GetBucketIdForKey("k").has_value());
        // Metadata that cannot be verified makes the data unusable: a cache
        // miss is always cheaper than serving bytes nobody can validate, so
        // both files go away.
        EXPECT_FALSE(std::filesystem::exists(data_path));
        EXPECT_FALSE(std::filesystem::exists(meta_path));
    }

    // Truncated metadata file.
    {
        TempDir tmp("bucket_recover_truncated");
        std::string meta_path;
        std::string data_path;
        {
            ImmutableBucketAllocator alloc;
            ASSERT_TRUE(
                alloc.Init(MakeBucketConfig(tmp.path(), kBucketCapacity, 8)));
            auto desc = alloc.Allocate("k", 100);
            ASSERT_TRUE(desc.has_value());
            ASSERT_TRUE(alloc.MarkCommitted("k", *desc));
            ASSERT_TRUE(RollOverActiveBucket(alloc, "filler", kBucketCapacity)
                            .has_value());
            meta_path = BucketMetaFile(tmp, 0);
            data_path = desc->file_path;
            ASSERT_TRUE(std::filesystem::exists(meta_path));
        }
        ASSERT_EQ(::truncate(meta_path.c_str(), 3), 0);

        ImmutableBucketAllocator recovered;
        ASSERT_TRUE(
            recovered.Init(MakeBucketConfig(tmp.path(), kBucketCapacity, 8)));
        EXPECT_TRUE(recovered.TakeRecoveredReplicas().empty());
        EXPECT_FALSE(std::filesystem::exists(data_path));
        EXPECT_FALSE(std::filesystem::exists(meta_path));
    }

    // Missing data file: the metadata can never describe anything readable
    // again, so the leftover `.meta` is reclaimed instead of reported forever.
    {
        TempDir tmp("bucket_recover_no_data");
        std::string data_path;
        {
            ImmutableBucketAllocator alloc;
            ASSERT_TRUE(
                alloc.Init(MakeBucketConfig(tmp.path(), kBucketCapacity, 8)));
            auto desc = alloc.Allocate("k", 100);
            ASSERT_TRUE(desc.has_value());
            ASSERT_TRUE(alloc.MarkCommitted("k", *desc));
            ASSERT_TRUE(RollOverActiveBucket(alloc, "filler", kBucketCapacity)
                            .has_value());
            data_path = desc->file_path;
        }
        std::filesystem::remove(data_path);

        ImmutableBucketAllocator recovered;
        ASSERT_TRUE(
            recovered.Init(MakeBucketConfig(tmp.path(), kBucketCapacity, 8)));
        EXPECT_TRUE(recovered.TakeRecoveredReplicas().empty());
        EXPECT_FALSE(recovered.GetBucketIdForKey("k").has_value());
        EXPECT_FALSE(std::filesystem::exists(BucketMetaFile(tmp, 0)));
    }
}

TEST(ImmutableBucketAllocatorTest, NarrowedCapacityDiscardsIncompatibleBuckets) {
    TempDir tmp("bucket_recover_narrowed");
    std::string data_path;
    {
        ImmutableBucketAllocator alloc;
        ASSERT_TRUE(
            alloc.Init(MakeBucketConfig(tmp.path(), kBucketCapacity, 8)));
        auto desc = alloc.Allocate("k", 100);
        ASSERT_TRUE(desc.has_value());
        ASSERT_TRUE(alloc.MarkCommitted("k", *desc));
        ASSERT_TRUE(
            RollOverActiveBucket(alloc, "filler", kBucketCapacity).has_value());
        data_path = desc->file_path;
    }
    ASSERT_TRUE(std::filesystem::exists(data_path));
    ASSERT_TRUE(std::filesystem::exists(BucketMetaFile(tmp, 0)));

    // Restarting with a smaller bucket_capacity makes the persisted metadata
    // incompatible, so the entries inside can no longer be located reliably.
    // Reclaim the bucket rather than keeping unusable bytes around forever.
    ImmutableBucketAllocator recovered;
    ASSERT_TRUE(
        recovered.Init(MakeBucketConfig(tmp.path(), kBucketCapacity / 2, 8)));
    EXPECT_TRUE(recovered.TakeRecoveredReplicas().empty());
    EXPECT_FALSE(recovered.GetBucketIdForKey("k").has_value());
    EXPECT_FALSE(std::filesystem::exists(data_path));
    EXPECT_FALSE(std::filesystem::exists(BucketMetaFile(tmp, 0)));

    // Discarded ids are still retired so stale descriptors from the previous
    // run can never alias a freshly created bucket.
    auto desc = recovered.Allocate("fresh", 100);
    ASSERT_TRUE(desc.has_value());
    EXPECT_GT(desc->shard_idx, 1);
}

TEST(ImmutableBucketAllocatorTest, RecoveryRemovesOrphanDataFiles) {
    TempDir tmp("bucket_recover_orphan");
    const std::string orphan = tmp.file(
        "bucket_" + ImmutableBucketAllocator::FormatBucketId(7) + ".data");
    {
        const int fd = ::open(orphan.c_str(), O_CREAT | O_WRONLY, 0644);
        ASSERT_GE(fd, 0);
        ::close(fd);
    }
    ASSERT_TRUE(std::filesystem::exists(orphan));

    ImmutableBucketAllocator recovered;
    ASSERT_TRUE(
        recovered.Init(MakeBucketConfig(tmp.path(), kBucketCapacity, 8)));
    // A data file with no valid metadata is unreachable, so it is reclaimed.
    EXPECT_FALSE(std::filesystem::exists(orphan));
    // Bucket ids must not be reused after an orphan at a higher id.
    auto desc = recovered.Allocate("k", 100);
    ASSERT_TRUE(desc.has_value());
    EXPECT_GT(desc->shard_idx, 7);
}

TEST(ImmutableBucketAllocatorTest, RecoveryContinuesInterruptedEviction) {
    TempDir tmp("bucket_recover_evicting");
    // Older versions wrote an eviction marker. Continue honoring those files
    // when recovering after an upgrade, although new evictions write no marker.
    std::string meta_path;
    std::string data_path;
    {
        ImmutableBucketAllocator alloc;
        ASSERT_TRUE(
            alloc.Init(MakeBucketConfig(tmp.path(), kBucketCapacity, 8)));
        auto desc = alloc.Allocate("k", 100);
        ASSERT_TRUE(desc.has_value());
        ASSERT_TRUE(alloc.MarkCommitted("k", *desc));
        ASSERT_TRUE(
            RollOverActiveBucket(alloc, "filler", kBucketCapacity).has_value());
        data_path = desc->file_path;
        meta_path = BucketMetaFile(tmp, 0);
        ASSERT_TRUE(std::filesystem::exists(meta_path));
    }

    {
        // Load, set evicting, recompute the checksum, and overwrite the single
        // metadata file. This models a durable marker publication that was not
        // followed by the data delete.
        const auto size = std::filesystem::file_size(meta_path);
        std::string payload(size, '\0');
        const int fd = ::open(meta_path.c_str(), O_RDWR);
        ASSERT_GE(fd, 0);
        ASSERT_EQ(::pread(fd, payload.data(), size, 0),
                  static_cast<ssize_t>(size));
        PersistedBucketMetadata snapshot;
        struct_pb::from_pb(snapshot, payload);
        snapshot.evicting = true;
        snapshot.checksum = 0;
        std::string rechecked;
        struct_pb::to_pb(snapshot, rechecked);
        snapshot.checksum = Crc32cValue(rechecked.data(), rechecked.size());
        std::string final_payload;
        struct_pb::to_pb(snapshot, final_payload);
        ASSERT_EQ(::ftruncate(fd, 0), 0);
        ASSERT_EQ(::pwrite(fd, final_payload.data(), final_payload.size(), 0),
                  static_cast<ssize_t>(final_payload.size()));
        ::close(fd);
    }

    ImmutableBucketAllocator recovered;
    ASSERT_TRUE(
        recovered.Init(MakeBucketConfig(tmp.path(), kBucketCapacity, 8)));
    // The eviction is finished rather than the entries being resurrected.
    EXPECT_TRUE(recovered.TakeRecoveredReplicas().empty());
    EXPECT_FALSE(std::filesystem::exists(data_path));
    EXPECT_FALSE(std::filesystem::exists(meta_path));
}

TEST(ImmutableBucketAllocatorTest, RecoveryPreservesBucketIdSequence) {
    TempDir tmp("bucket_recover_ids");
    const uint64_t capacity = kAlignment;  // one entry per bucket
    {
        ImmutableBucketAllocator alloc;
        ASSERT_TRUE(alloc.Init(MakeBucketConfig(tmp.path(), capacity, 8)));
        for (int i = 0; i < 3; ++i) {
            auto desc = alloc.Allocate("k" + std::to_string(i), 100);
            ASSERT_TRUE(desc.has_value());
            ASSERT_TRUE(alloc.MarkCommitted("k" + std::to_string(i), *desc));
        }
    }

    ImmutableBucketAllocator recovered;
    ASSERT_TRUE(recovered.Init(MakeBucketConfig(tmp.path(), capacity, 8)));
    // Buckets 0 and 1 were sealed by the rollovers; bucket 2 was still active
    // at shutdown, so it has no metadata and its data file is reclaimed.
    EXPECT_EQ(recovered.GetBucketCount(), 2u);
    EXPECT_EQ(recovered.TakeRecoveredReplicas().size(), 2u);
    EXPECT_FALSE(std::filesystem::exists(BucketMetaFile(tmp, 2)));
    EXPECT_FALSE(std::filesystem::exists(tmp.file(
        "bucket_" + ImmutableBucketAllocator::FormatBucketId(2) + ".data")));

    // Ids of discarded buckets must not be reused either.
    auto desc = recovered.Allocate("after", 100);
    ASSERT_TRUE(desc.has_value());
    EXPECT_EQ(desc->shard_idx, 3);
}

TEST(ImmutableBucketAllocatorTest, RecoveryDisabledReclaimsFilesAndUsesFreshBudget) {
    TempDir tmp("bucket_no_recovery");
    auto config = MakeBucketConfig(tmp.path(), kAlignment, 8);
    config.ready_bucket_target = 0;
    {
        ImmutableBucketAllocator alloc;
        ASSERT_TRUE(alloc.Init(config));
        auto old = alloc.Allocate("same_key", 100);
        ASSERT_TRUE(old.has_value());
        ASSERT_TRUE(alloc.MarkCommitted("same_key", *old));
        ASSERT_TRUE(alloc.Allocate("unsealed", 100).has_value());
    }
    // Include corrupt metadata, a metadata-only ID and an orphan data file.
    std::ofstream(tmp.file("bucket_000041.meta")) << "corrupt metadata";
    std::ofstream(tmp.file("bucket_000042.data")) << "orphan data";
    std::vector<std::string> old_files;
    for (const auto& entry : std::filesystem::directory_iterator(tmp.path())) {
        old_files.push_back(entry.path().string());
    }

    config.bucket_recovery_enabled = false;
    config.max_bucket_count = 2;
    {
        ImmutableBucketAllocator alloc;
        ASSERT_TRUE(alloc.Init(config));
        EXPECT_TRUE(alloc.TakeRecoveredReplicas().empty());
        EXPECT_FALSE(alloc.GetBucketIdForKey("same_key").has_value());
        EXPECT_EQ(alloc.GetBucketCount(), 0u);
        EXPECT_EQ(alloc.GetUsedBytes(), 0u);
        EXPECT_EQ(alloc.GetTotalCapacity(), 2 * kAlignment);

        auto first = alloc.Allocate("same_key", 100);
        ASSERT_TRUE(first.has_value());
        EXPECT_EQ(first->shard_idx, 43);
        ASSERT_TRUE(alloc.MarkCommitted("same_key", *first));
        auto second = alloc.Allocate("new_key", 100);
        ASSERT_TRUE(second.has_value());
        EXPECT_EQ(second->shard_idx, 44);
        ASSERT_TRUE(alloc.MarkCommitted("new_key", *second));
        EXPECT_EQ(alloc.GetBucketCount(), 2u);
        EXPECT_EQ(alloc.GetUsedBytes(), 2 * kAlignment);
        EXPECT_FALSE(alloc.Allocate("over_budget", 100).has_value());

        auto pending = alloc.PrepareEvictionForAllocationFailure();
        ASSERT_FALSE(pending.Empty());
        EXPECT_EQ(pending.bucket_id(), first->shard_idx);
        EXPECT_TRUE(alloc.CommitEviction(std::move(pending)));
        EXPECT_FALSE(std::filesystem::exists(first->file_path));
    }
    // Recovery was disabled for the second run, so its startup sweep reclaims
    // every scanned bucket file. The allocator destructor above joins that
    // sweep before returning, so none of the old files survive.
    for (const auto& path : old_files) {
        EXPECT_FALSE(std::filesystem::exists(path)) << path;
    }

    // A metadata-only ID also reserves its name without loading its payload.
    std::ofstream(tmp.file("bucket_000050.meta")) << "still not metadata";
    ImmutableBucketAllocator next;
    ASSERT_TRUE(next.Init(config));
    auto descriptor = next.Allocate("same_key", 100);
    ASSERT_TRUE(descriptor.has_value());
    EXPECT_EQ(descriptor->shard_idx, 51);
    EXPECT_TRUE(next.TakeRecoveredReplicas().empty());
}

// ---------------------------------------------------------------------------
// ImmutableBucketAllocator: eviction
// ---------------------------------------------------------------------------

namespace {

DistributedStorageConfig MakeEvictionConfig(const std::string& fsdir,
                                            uint64_t bucket_capacity,
                                            int64_t max_bucket_count) {
    auto config = MakeBucketConfig(fsdir, bucket_capacity, max_bucket_count);
    config.eviction_enabled = true;
    config.eviction_high_watermark = 0.5;
    config.eviction_low_watermark = 0.25;
    return config;
}

}  // namespace

TEST(ImmutableBucketAllocatorTest, PrepareEvictionSkipsActiveBucket) {
    TempDir tmp("bucket_evict_active");
    const uint64_t capacity = kAlignment;
    ImmutableBucketAllocator alloc;
    ASSERT_TRUE(alloc.Init(MakeEvictionConfig(tmp.path(), capacity, 4)));

    // Only one bucket exists and it is the active one, so nothing is evictable
    // even though usage is above the high watermark.
    auto desc = alloc.Allocate("k0", 100);
    ASSERT_TRUE(desc.has_value());
    auto pending = alloc.PrepareEviction();
    EXPECT_TRUE(pending.Empty());
    EXPECT_LT(pending.bucket_id(), 0);
}

TEST(ImmutableBucketAllocatorTest, CommitEvictionDeletesBucketAndFrees) {
    TempDir tmp("bucket_evict_commit");
    const uint64_t capacity = kAlignment;
    ImmutableBucketAllocator alloc;
    auto config = MakeEvictionConfig(tmp.path(), capacity, 4);
    config.ready_bucket_target = 0;
    ASSERT_TRUE(alloc.Init(config));

    std::vector<DistributedFSDescriptor> descs;
    for (int i = 0; i < 3; ++i) {
        auto desc = alloc.Allocate("k" + std::to_string(i), 100);
        ASSERT_TRUE(desc.has_value()) << "allocation " << i;
        ASSERT_TRUE(alloc.MarkCommitted("k" + std::to_string(i), *desc));
        descs.push_back(*desc);
    }
    EXPECT_EQ(alloc.GetBucketCount(), 3u);

    auto pending = alloc.PrepareEviction();
    ASSERT_FALSE(pending.Empty());
    // Bucket 0 is the coldest non-active bucket.
    EXPECT_EQ(pending.bucket_id(), 0);
    ASSERT_EQ(pending.Candidates().size(), 1u);
    const auto& candidate = pending.Candidates()[0];
    EXPECT_EQ(candidate.key, "k0");
    // Eviction candidates omit file_path to avoid per-key heap allocations,
    // matching replica metadata on the integer layout fields.
    EXPECT_TRUE(candidate.descriptor.file_path.empty());
    EXPECT_EQ(candidate.descriptor.offset, descs[0].offset);
    EXPECT_EQ(candidate.descriptor.object_size, descs[0].object_size);
    EXPECT_EQ(candidate.descriptor.aligned_size, descs[0].aligned_size);
    EXPECT_EQ(candidate.descriptor.shard_idx, descs[0].shard_idx);

    const std::string data_path = descs[0].file_path;
    ASSERT_TRUE(std::filesystem::exists(data_path));

    EXPECT_TRUE(alloc.CommitEviction(std::move(pending)));
    EXPECT_FALSE(std::filesystem::exists(data_path));
    EXPECT_EQ(alloc.GetBucketCount(), 2u);
    EXPECT_FALSE(alloc.GetBucketIdForKey("k0").has_value());
    // Surviving buckets are untouched.
    EXPECT_TRUE(alloc.GetBucketIdForKey("k1").has_value());
    EXPECT_TRUE(alloc.GetBucketIdForKey("k2").has_value());
}

TEST(ImmutableBucketAllocatorTest, EvictionDoesNotRewriteMetadata) {
    for (const bool invalidate : {false, true}) {
        SCOPED_TRACE(invalidate);
        TempDir tmp("bucket_evict_no_metadata_write");
        auto config = MakeEvictionConfig(tmp.path(), kAlignment, 4);
        config.ready_bucket_target = 0;
        ImmutableBucketAllocator alloc;
        ASSERT_TRUE(alloc.Init(config));

        auto victim = alloc.Allocate("victim", 100);
        ASSERT_TRUE(victim.has_value());
        // Seal the victim while its entry is still PENDING, then dirty its
        // metadata by committing. Prepare must not flush that change.
        auto active = alloc.Allocate("active", 100);
        ASSERT_TRUE(active.has_value());
        alloc.FlushDirtyMetadata();
        // Allocation may already have flushed the sealed bucket.
        ASSERT_TRUE(
            std::filesystem::exists(BucketMetaFile(tmp, victim->shard_idx)));
        ASSERT_TRUE(alloc.MarkCommitted("victim", *victim));
        const auto meta_path = BucketMetaFile(tmp, victim->shard_idx);
        const auto saved_path = tmp.file("saved_metadata");
        // Retain the inode after deletion so a marker rewrite stays observable.
        std::filesystem::create_hard_link(meta_path, saved_path);
        const auto read_saved = [&]() {
            std::ifstream input(saved_path, std::ios::binary);
            return std::string(std::istreambuf_iterator<char>(input),
                               std::istreambuf_iterator<char>());
        };
        const auto original = read_saved();
        ASSERT_FALSE(original.empty());

        auto pending = invalidate ? alloc.PrepareInvalidation(victim->shard_idx)
                                  : alloc.PrepareEviction();
        ASSERT_EQ(pending.bucket_id(), victim->shard_idx);
        EXPECT_EQ(read_saved(), original);
        ASSERT_TRUE(alloc.CommitEviction(std::move(pending)));
        EXPECT_EQ(read_saved(), original);
        EXPECT_FALSE(std::filesystem::exists(meta_path));
        EXPECT_FALSE(std::filesystem::exists(victim->file_path));
        EXPECT_EQ(alloc.GetBucketCount(), 1u);
    }
}

TEST(ImmutableBucketAllocatorTest, AbortEvictionRestoresBucketUnchanged) {
    TempDir tmp("bucket_evict_abort");
    const uint64_t capacity = kAlignment;
    ImmutableBucketAllocator alloc;
    ASSERT_TRUE(alloc.Init(MakeEvictionConfig(tmp.path(), capacity, 4)));

    for (int i = 0; i < 3; ++i) {
        auto desc = alloc.Allocate("k" + std::to_string(i), 100);
        ASSERT_TRUE(desc.has_value());
        ASSERT_TRUE(alloc.MarkCommitted("k" + std::to_string(i), *desc));
    }

    auto pending = alloc.PrepareEviction();
    ASSERT_FALSE(pending.Empty());
    const int64_t bucket_id = pending.bucket_id();
    alloc.AbortEviction(std::move(pending));

    // Nothing was dropped.
    EXPECT_EQ(alloc.GetBucketCount(), 3u);
    EXPECT_TRUE(alloc.GetBucketIdForKey("k0").has_value());

    // A rejected bucket must become selectable again, and the next round should
    // reach a different (colder) bucket first.
    auto next = alloc.PrepareEviction();
    ASSERT_FALSE(next.Empty());
    EXPECT_NE(next.bucket_id(), bucket_id);
    alloc.AbortEviction(std::move(next));
}

TEST(ImmutableBucketAllocatorTest, UnresolvedPendingEvictionSelfAborts) {
    TempDir tmp("bucket_evict_dtor");
    const uint64_t capacity = kAlignment;
    ImmutableBucketAllocator alloc;
    ASSERT_TRUE(alloc.Init(MakeEvictionConfig(tmp.path(), capacity, 4)));

    for (int i = 0; i < 3; ++i) {
        auto desc = alloc.Allocate("k" + std::to_string(i), 100);
        ASSERT_TRUE(desc.has_value());
        ASSERT_TRUE(alloc.MarkCommitted("k" + std::to_string(i), *desc));
    }

    int64_t bucket_id = -1;
    {
        auto pending = alloc.PrepareEviction();
        ASSERT_FALSE(pending.Empty());
        bucket_id = pending.bucket_id();
        // Dropped without Commit or Abort: the destructor must unfreeze it.
    }
    EXPECT_EQ(alloc.GetBucketCount(), 3u);
    auto again = alloc.PrepareEviction();
    ASSERT_FALSE(again.Empty());
    EXPECT_EQ(again.bucket_id(), bucket_id);
    alloc.AbortEviction(std::move(again));
}

TEST(ImmutableBucketAllocatorTest, CommitAndAbortEvictionAreIdempotent) {
    TempDir tmp("bucket_evict_idempotent");
    const uint64_t capacity = kAlignment;
    ImmutableBucketAllocator alloc;
    auto config = MakeEvictionConfig(tmp.path(), capacity, 4);
    config.ready_bucket_target = 0;
    ASSERT_TRUE(alloc.Init(config));

    for (int i = 0; i < 3; ++i) {
        auto desc = alloc.Allocate("k" + std::to_string(i), 100);
        ASSERT_TRUE(desc.has_value());
        ASSERT_TRUE(alloc.MarkCommitted("k" + std::to_string(i), *desc));
    }

    auto pending = alloc.PrepareEviction();
    ASSERT_FALSE(pending.Empty());
    EXPECT_TRUE(alloc.CommitEviction(std::move(pending)));
    EXPECT_EQ(alloc.GetBucketCount(), 2u);
    // Committing (or aborting) the already-resolved transaction is a no-op.
    EXPECT_FALSE(alloc.CommitEviction(std::move(pending)));
    alloc.AbortEviction(std::move(pending));
    EXPECT_EQ(alloc.GetBucketCount(), 2u);
}

TEST(ImmutableBucketAllocatorTest, AllocationFailureEvictionBypassesLowWatermark) {
    TempDir tmp("bucket_evict_allocation_failure");
    constexpr uint64_t capacity = 10 * kAlignment;
    ImmutableBucketAllocator alloc;
    auto config = MakeEvictionConfig(tmp.path(), capacity, 4);
    config.eviction_high_watermark = 0.9;
    config.eviction_low_watermark = 0.7;
    ASSERT_TRUE(alloc.Init(config));

    // Each batch consumes six aligned entries, so four buckets fill only 60%
    // of the fixed denominator and the ordinary watermark scan is empty.
    for (int batch = 0; batch < 4; ++batch) {
        std::vector<BatchAllocateRequest> requests;
        for (int i = 0; i < 6; ++i) {
            requests.push_back(
                {"key_" + std::to_string(batch) + "_" + std::to_string(i),
                 100});
        }
        auto results = alloc.BatchAllocate(requests);
        for (const auto& result : results) {
            ASSERT_TRUE(result.success);
            ASSERT_TRUE(alloc.MarkCommitted(result.key, result.descriptor));
        }
    }
    // Twenty-four entries pack into 10 + 10 + 4 slots instead of four
    // six-entry buckets. Utilization is still below the configured watermark,
    // so retain coverage for the allocation-failure override.
    EXPECT_EQ(alloc.GetBucketCount(), 3u);
    EXPECT_TRUE(alloc.PrepareEviction().Empty());
    auto pending = alloc.PrepareEvictionForAllocationFailure();
    ASSERT_FALSE(pending.Empty());
    alloc.CommitEviction(std::move(pending));
    EXPECT_EQ(alloc.GetBucketCount(), 2u);

    auto retry = alloc.BatchAllocate({{"after_eviction", 100}});
    ASSERT_EQ(retry.size(), 1u);
    EXPECT_TRUE(retry[0].success);
}

TEST(ImmutableBucketAllocatorTest, EvictionCandidatesExcludeFreedKeys) {
    TempDir tmp("bucket_evict_freed");
    const uint64_t capacity = 2 * kAlignment;
    ImmutableBucketAllocator alloc;
    ASSERT_TRUE(alloc.Init(MakeEvictionConfig(tmp.path(), capacity, 4)));

    // Bucket 0 gets two keys; free one of them.
    auto a = alloc.Allocate("a", 100);
    ASSERT_TRUE(a.has_value());
    auto b = alloc.Allocate("b", 100);
    ASSERT_TRUE(b.has_value());
    ASSERT_EQ(a->shard_idx, 0);
    ASSERT_EQ(b->shard_idx, 0);
    ASSERT_TRUE(alloc.MarkCommitted("a", *a));
    ASSERT_TRUE(alloc.MarkCommitted("b", *b));
    alloc.Free("a", *a);

    // Fill more buckets so bucket 0 is no longer active and usage is high.
    for (int i = 0; i < 4; ++i) {
        auto desc = alloc.Allocate("f" + std::to_string(i), 100);
        ASSERT_TRUE(desc.has_value());
        ASSERT_TRUE(alloc.MarkCommitted("f" + std::to_string(i), *desc));
    }

    auto pending = alloc.PrepareEviction();
    ASSERT_FALSE(pending.Empty());
    ASSERT_EQ(pending.bucket_id(), 0);
    // Only the live key is reported: a tombstoned entry is already invisible to
    // the master and must not be validated again.
    ASSERT_EQ(pending.Candidates().size(), 1u);
    EXPECT_EQ(pending.Candidates()[0].key, "b");
    alloc.AbortEviction(std::move(pending));
}

TEST(ImmutableBucketAllocatorTest, EvictionUsesFixedCapacityDenominator) {
    TempDir tmp("bucket_evict_watermark");
    const uint64_t capacity = kAlignment;
    ImmutableBucketAllocator alloc;
    ASSERT_TRUE(alloc.Init(MakeEvictionConfig(tmp.path(), capacity, 8)));

    // Total capacity stays max_bucket_count * bucket_capacity regardless of how
    // many buckets exist, so deleting one lowers usage instead of shrinking the
    // denominator in lockstep (which would never converge).
    EXPECT_EQ(alloc.GetTotalCapacity(), 8u * capacity);
    EXPECT_EQ(alloc.GetUsedBytes(), 0u);

    for (int i = 0; i < 5; ++i) {
        auto desc = alloc.Allocate("k" + std::to_string(i), 100);
        ASSERT_TRUE(desc.has_value());
        ASSERT_TRUE(alloc.MarkCommitted("k" + std::to_string(i), *desc));
    }
    EXPECT_EQ(alloc.GetTotalCapacity(), 8u * capacity);
    const uint64_t used_before = alloc.GetUsedBytes();
    EXPECT_EQ(used_before, 5u * kAlignment);

    auto pending = alloc.PrepareEviction();
    ASSERT_FALSE(pending.Empty());
    alloc.CommitEviction(std::move(pending));
    EXPECT_EQ(alloc.GetTotalCapacity(), 8u * capacity);
    EXPECT_LT(alloc.GetUsedBytes(), used_before);
}

TEST(ImmutableBucketAllocatorTest, FreePendingReservationMakesBucketEvictable) {
    TempDir tmp("bucket_free_pending");
    const uint64_t capacity = 2 * kAlignment;
    ImmutableBucketAllocator alloc;
    auto config = MakeEvictionConfig(tmp.path(), capacity, 4);
    config.ready_bucket_target = 0;
    ASSERT_TRUE(alloc.Init(config));

    auto descriptor = alloc.Allocate("pending", 100);
    ASSERT_TRUE(descriptor.has_value());
    auto committed = alloc.Allocate("committed", 100);
    ASSERT_TRUE(committed.has_value());
    auto next = alloc.Allocate("next", 100);
    ASSERT_TRUE(next.has_value());

    alloc.Free("committed", *committed);
    auto blocked = alloc.PrepareEvictionForLowUtilization(0.6);
    EXPECT_LT(blocked.bucket_id(), 0);
    EXPECT_TRUE(blocked.Empty());

    alloc.Free("pending", *descriptor);
    auto pending = alloc.PrepareEvictionForLowUtilization(0.6);
    ASSERT_GE(pending.bucket_id(), 0);
    EXPECT_TRUE(pending.Empty());
    EXPECT_TRUE(pending.Candidates().empty());
    EXPECT_EQ(pending.bucket_id(), descriptor->shard_idx);
    EXPECT_TRUE(alloc.CommitEviction(std::move(pending)));
}

TEST(ImmutableBucketAllocatorTest, LowUtilizationEvictionIgnoresGlobalWatermark) {
    TempDir tmp("bucket_evict_low_utilization");
    const uint64_t capacity = kAlignment;
    ImmutableBucketAllocator alloc;
    auto config = MakeEvictionConfig(tmp.path(), capacity, 8);
    config.eviction_high_watermark = 0.9;
    config.eviction_low_watermark = 0.8;
    ASSERT_TRUE(alloc.Init(config));

    auto first = alloc.Allocate("first", 100);
    ASSERT_TRUE(first.has_value());
    ASSERT_TRUE(alloc.MarkCommitted("first", *first));
    auto second = alloc.Allocate("second", 100);
    ASSERT_TRUE(second.has_value());
    ASSERT_TRUE(alloc.MarkCommitted("second", *second));
    alloc.Free("first", *first);

    EXPECT_LT(alloc.GetUsedBytes(), alloc.GetTotalCapacity() * 0.9);
    auto pending = alloc.PrepareEvictionForLowUtilization(0.05);
    ASSERT_GE(pending.bucket_id(), 0);
    EXPECT_TRUE(pending.Empty());
    EXPECT_TRUE(pending.Candidates().empty());
    EXPECT_EQ(pending.bucket_id(), first->shard_idx);
    ASSERT_TRUE(alloc.CommitEviction(std::move(pending)));
    EXPECT_FALSE(alloc.GetBucketIdForKey("first").has_value());
    EXPECT_TRUE(alloc.GetBucketIdForKey("second").has_value());
}

TEST(ImmutableBucketAllocatorTest, LowUtilizationEvictionSkipsHealthyBucket) {
    TempDir tmp("bucket_skip_low_utilization");
    const uint64_t capacity = kAlignment;
    ImmutableBucketAllocator alloc;
    ASSERT_TRUE(alloc.Init(MakeEvictionConfig(tmp.path(), capacity, 8)));

    auto first = alloc.Allocate("first", 100);
    ASSERT_TRUE(first.has_value());
    ASSERT_TRUE(alloc.MarkCommitted("first", *first));
    auto second = alloc.Allocate("second", 100);
    ASSERT_TRUE(second.has_value());
    ASSERT_TRUE(alloc.MarkCommitted("second", *second));

    auto pending = alloc.PrepareEvictionForLowUtilization(0.05);
    EXPECT_TRUE(pending.Empty());
}

TEST(ImmutableBucketAllocatorTest, EvictionStopsAtLowWatermark) {
    TempDir tmp("bucket_evict_low");
    const uint64_t capacity = kAlignment;
    ImmutableBucketAllocator alloc;
    ASSERT_TRUE(alloc.Init(MakeEvictionConfig(tmp.path(), capacity, 8)));

    // Two of eight buckets used = 25% == low watermark, below high (50%), so
    // eviction should not start.
    for (int i = 0; i < 2; ++i) {
        auto desc = alloc.Allocate("k" + std::to_string(i), 100);
        ASSERT_TRUE(desc.has_value());
    }
    auto pending = alloc.PrepareEviction();
    EXPECT_TRUE(pending.Empty());
}

TEST(ImmutableBucketAllocatorTest, EvictionDisabledYieldsNoCandidates) {
    TempDir tmp("bucket_evict_disabled");
    const uint64_t capacity = kAlignment;
    auto config = MakeEvictionConfig(tmp.path(), capacity, 2);
    config.eviction_enabled = false;
    ImmutableBucketAllocator alloc;
    ASSERT_TRUE(alloc.Init(config));
    EXPECT_FALSE(alloc.IsEvictionEnabled());
}

TEST(ImmutableBucketAllocatorTest,
     LogicalEvictionRetainsQuotaAndRetriesDeletion) {
    for (const bool fail_meta : {false, true}) {
        SCOPED_TRACE(fail_meta);
        TempDir tmp("bucket_deferred_retry");
        ImmutableBucketAllocator alloc;
        ASSERT_TRUE(alloc.Init(MakeEvictionConfig(tmp.path(), kAlignment, 2)));
        auto old = alloc.Allocate("victim", 100);
        ASSERT_TRUE(old);
        ASSERT_TRUE(alloc.MarkCommitted("victim", *old));
        ASSERT_TRUE(alloc.Allocate("active", 100));
        alloc.FlushDirtyMetadata();
        auto pending = alloc.PrepareEvictionForAllocationFailure();
        ASSERT_EQ(pending.bucket_id(), 0);
        auto logical = alloc.CommitEvictionLogical(std::move(pending));
        ASSERT_TRUE(logical);
        EXPECT_EQ(alloc.GetBucketCount(), 2u);
        const auto used = alloc.GetUsedBytes();
        EXPECT_FALSE(alloc.GetBucketIdForKey("victim"));
        EXPECT_FALSE(alloc.MarkCommitted("victim", *old));
        alloc.Free("victim", *old);
        EXPECT_TRUE(alloc.PrepareInvalidation(0).Empty());
        EXPECT_TRUE(alloc.PrepareEvictionForAllocationFailure().Empty());
        EXPECT_FALSE(alloc.Allocate("no_space", 100));
        alloc.DeferDeletion(
            std::move(*logical),
            std::chrono::system_clock::now() + std::chrono::hours(1));
        EXPECT_EQ(alloc.RetryFailedEvictions(), 0u);
        EXPECT_TRUE(std::filesystem::exists(old->file_path));
        EXPECT_EQ(alloc.GetUsedBytes(), used);

        // A nonempty directory at a file path makes real POSIX deletion fail.
        const auto blocked =
            fail_meta ? BucketMetaFile(tmp, 0) : old->file_path;
        std::filesystem::rename(blocked, blocked + ".backup");
        std::filesystem::create_directory(blocked);
        std::ofstream(blocked + "/child") << "block deletion";
        ImmutableBucketAllocatorTestPeer::ExpireDeletions(alloc);
        EXPECT_EQ(alloc.RetryFailedEvictions(), 0u);
        EXPECT_EQ(alloc.GetBucketCount(), 2u);
        EXPECT_EQ(alloc.GetUsedBytes(), used);
        EXPECT_FALSE(alloc.Allocate("still_full", 100));
        std::filesystem::remove_all(blocked);
        std::filesystem::rename(blocked + ".backup", blocked);
        ImmutableBucketAllocatorTestPeer::ExpireDeletions(alloc);
        EXPECT_EQ(alloc.RetryFailedEvictions(), 1u);
        EXPECT_EQ(alloc.RetryFailedEvictions(), 0u);
        EXPECT_EQ(alloc.GetBucketCount(), 1u);
        EXPECT_LT(alloc.GetUsedBytes(), used);
        EXPECT_FALSE(std::filesystem::exists(old->file_path));
        auto replacement = alloc.Allocate("victim", 100);
        ASSERT_TRUE(replacement);
        EXPECT_NE(replacement->file_path, old->file_path);
        alloc.Free("victim", *old);
        EXPECT_TRUE(alloc.MarkCommitted("victim", *replacement));
    }
}

class DeleteCountingAdapter : public PosixFsAdapter {
   public:
    std::string blocked;
    std::atomic<size_t> calls{0};
    std::atomic<size_t> mtime_calls{0};
    tl::expected<void, ErrorCode> DeleteFile(const std::string& path) override {
        ++calls;
        if (path == blocked)
            return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
        return PosixFsAdapter::DeleteFile(path);
    }
    tl::expected<void, ErrorCode> UpdateFileMtime(
        const std::string& path) override {
        ++mtime_calls;
        return PosixFsAdapter::UpdateFileMtime(path);
    }
};

int64_t DeleteMetric(const std::string& name) {
    const auto text = MasterMetricManager::instance().serialize_metrics();
    const auto prefix = "\n" + name + " ";
    const auto pos = text.find(prefix);
    EXPECT_NE(pos, std::string::npos) << name;
    return pos == std::string::npos
               ? -1
               : std::stoll(text.substr(pos + prefix.size()));
}

TEST(ImmutableBucketAllocatorTest, DeleteBackoffAndPendingMetrics) {
    TempDir tmp("bucket_backoff");
    ImmutableBucketAllocator alloc;
    ASSERT_TRUE(alloc.Init(MakeEvictionConfig(tmp.path(), kAlignment, 2)));
    auto adapter = std::make_unique<DeleteCountingAdapter>();
    ASSERT_TRUE(adapter->Init(tmp.path()));
    auto* io = adapter.get();
    ImmutableBucketAllocatorTestPeer::SetAdapter(alloc, std::move(adapter));
    const auto count = DeleteMetric("dfs_bucket_pending_delete_count");
    const auto bytes = DeleteMetric("dfs_bucket_pending_delete_bytes");
    const auto failures = DeleteMetric("dfs_bucket_delete_failures_total");
    for (const auto* key : {"a", "b"}) {
        auto desc = alloc.Allocate(key, 100);
        ASSERT_TRUE(desc);
        ASSERT_TRUE(alloc.MarkCommitted(key, *desc));
    }
    const auto used = alloc.GetUsedBytes();
    auto first = alloc.CommitEvictionLogical(alloc.PrepareInvalidation(0));
    auto second = alloc.CommitEvictionLogical(alloc.PrepareInvalidation(1));
    ASSERT_TRUE(first);
    ASSERT_TRUE(second);
    EXPECT_EQ(DeleteMetric("dfs_bucket_pending_delete_count"), count + 2);
    EXPECT_EQ(DeleteMetric("dfs_bucket_pending_delete_bytes"), bytes + used);
    io->blocked = BucketMetaFile(tmp, 0);
    const auto before = std::chrono::steady_clock::now();
    EXPECT_FALSE(alloc.DeleteEvictedBucket(std::move(*first)));
    EXPECT_GE(ImmutableBucketAllocatorTestPeer::RetryState(alloc, 0).second,
              before + std::chrono::seconds(1));
    const auto calls = io->calls.load();
    // A far-future deadline makes the skip assertion independent of scheduling.
    ImmutableBucketAllocatorTestPeer::PostponeRetry(alloc, 0);
    EXPECT_EQ(alloc.RetryFailedEvictions(), 0u);
    EXPECT_EQ(io->calls.load(), calls);
    EXPECT_EQ(DeleteMetric("dfs_bucket_delete_failures_total"), failures + 1);
    alloc.DeferDeletion(std::move(*second),
                        std::chrono::system_clock::time_point{});
    EXPECT_EQ(alloc.RetryFailedEvictions(),
              1u);  // b proceeds while a backs off.
    EXPECT_EQ(alloc.GetUsedBytes(), used - kAlignment);
    int attempted = 1;
    for (const int delay : {2, 4, 8, 16, 32, 60, 60, 60}) {
        ImmutableBucketAllocatorTestPeer::ExpireDeletions(alloc);
        const auto start = std::chrono::steady_clock::now();
        EXPECT_EQ(alloc.RetryFailedEvictions(), 0u);
        const auto end = std::chrono::steady_clock::now();
        const auto state =
            ImmutableBucketAllocatorTestPeer::RetryState(alloc, 0);
        EXPECT_GE(state.second, start + std::chrono::seconds(delay));
        EXPECT_LE(state.second, end + std::chrono::seconds(delay));
        EXPECT_LE(state.first, 7);
        EXPECT_EQ(DeleteMetric("dfs_bucket_delete_failures_total"),
                  failures + ++attempted);
        EXPECT_EQ(alloc.GetUsedBytes(), kAlignment);
        EXPECT_EQ(DeleteMetric("dfs_bucket_pending_delete_bytes"),
                  bytes + kAlignment);
    }
    io->blocked.clear();
    // Both files already absent still count as successful finalization, not
    // failures.
    std::filesystem::remove(tmp.file("bucket_000000.data"));
    std::filesystem::remove(BucketMetaFile(tmp, 0));
    ImmutableBucketAllocatorTestPeer::ExpireDeletions(alloc);
    EXPECT_EQ(alloc.RetryFailedEvictions(), 1u);
    EXPECT_EQ(alloc.RetryFailedEvictions(), 0u);
    EXPECT_EQ(alloc.GetUsedBytes(), 0u);
    EXPECT_EQ(DeleteMetric("dfs_bucket_pending_delete_count"), count);
    EXPECT_EQ(DeleteMetric("dfs_bucket_pending_delete_bytes"), bytes);
    EXPECT_EQ(DeleteMetric("dfs_bucket_delete_failures_total"),
              failures + attempted);
}

TEST(ImmutableBucketAllocatorTest,
     PreparedEvictionRechecksDeleteFailureBacklog) {
    TempDir tmp("bucket_backlog_commit");
    ImmutableBucketAllocator alloc;
    ASSERT_TRUE(alloc.Init(MakeEvictionConfig(tmp.path(), kAlignment, 6)));
    std::vector<DistributedFSDescriptor> descriptors;
    for (const auto* key : {"a", "b", "c", "d", "active"}) {
        auto desc = alloc.Allocate(key, 100);
        ASSERT_TRUE(desc);
        ASSERT_TRUE(alloc.MarkCommitted(key, *desc));
        descriptors.push_back(*desc);
    }
    auto first = alloc.CommitEvictionLogical(
        alloc.PrepareEvictionForAllocationFailure());
    auto second = alloc.CommitEvictionLogical(
        alloc.PrepareEvictionForAllocationFailure());
    ASSERT_TRUE(first);
    ASSERT_TRUE(second);
    const auto future =
        std::chrono::system_clock::now() + std::chrono::hours(1);
    alloc.DeferDeletion(std::move(*first), future);
    alloc.DeferDeletion(std::move(*second), future);
    // Lease-only pending deletions do not block another candidate.
    auto pending = alloc.PrepareEvictionForAllocationFailure();
    ASSERT_EQ(pending.bucket_id(), descriptors[2].shard_idx);
    auto moved = std::move(pending);
    pending = std::move(moved);
    const auto used = alloc.GetUsedBytes();
    auto adapter = std::make_unique<DeleteCountingAdapter>();
    ASSERT_TRUE(adapter->Init(tmp.path()));
    auto* io = adapter.get();
    ImmutableBucketAllocatorTestPeer::SetAdapter(alloc, std::move(adapter));
    for (int i = 0; i < 2; ++i) {
        io->blocked = BucketMetaFile(tmp, descriptors[i].shard_idx);
        ImmutableBucketAllocatorTestPeer::ExpireDeletions(alloc);
        auto token = ImmutableBucketAllocatorTestPeer::DeletionToken(
            alloc, descriptors[i].shard_idx);
        EXPECT_FALSE(alloc.DeleteEvictedBucket(std::move(token)));
        ImmutableBucketAllocatorTestPeer::PostponeRetry(
            alloc, descriptors[i].shard_idx);
    }
    EXPECT_FALSE(alloc.CommitEvictionLogical(std::move(pending)));
    EXPECT_EQ(alloc.GetUsedBytes(), used);
    // Preparing the exact bucket proves rejection restored its unfrozen state.
    auto invalidation = alloc.PrepareInvalidation(descriptors[2].shard_idx);
    ASSERT_EQ(invalidation.bucket_id(), descriptors[2].shard_idx);
    auto invalidation_moved = std::move(invalidation);
    invalidation = std::move(invalidation_moved);
    auto logical = alloc.CommitEvictionLogical(std::move(invalidation));
    ASSERT_TRUE(logical);
    io->blocked.clear();
    EXPECT_TRUE(alloc.DeleteEvictedBucket(std::move(*logical)));
    auto replacement = alloc.Allocate("c", 100);
    ASSERT_TRUE(replacement);
    ASSERT_TRUE(alloc.MarkCommitted("c", *replacement));
    alloc.Free("c", descriptors[2]);
    EXPECT_TRUE(alloc.MarkCommitted("c", *replacement));
    EXPECT_EQ(alloc.PrepareEvictionForAllocationFailure().bucket_id(), -1);
    ImmutableBucketAllocatorTestPeer::ExpireDeletions(alloc);
    EXPECT_EQ(alloc.RetryFailedEvictions(), 2u);
    auto resumed = alloc.PrepareEvictionForAllocationFailure();
    EXPECT_EQ(resumed.bucket_id(), descriptors[3].shard_idx);
}

TEST(ImmutableBucketAllocatorTest, StaleDeletionCandidatesRecheckBackoff) {
    TempDir tmp("bucket_backoff_stale");
    ImmutableBucketAllocator alloc;
    ASSERT_TRUE(alloc.Init(MakeEvictionConfig(tmp.path(), kAlignment, 2)));
    auto desc = alloc.Allocate("victim", 100);
    ASSERT_TRUE(desc);
    ASSERT_TRUE(alloc.MarkCommitted("victim", *desc));
    auto adapter = std::make_unique<DeleteCountingAdapter>();
    ASSERT_TRUE(adapter->Init(tmp.path()));
    auto* io = adapter.get();
    io->blocked = BucketMetaFile(tmp, 0);
    ImmutableBucketAllocatorTestPeer::SetAdapter(alloc, std::move(adapter));
    auto logical = alloc.CommitEvictionLogical(alloc.PrepareInvalidation(0));
    ASSERT_TRUE(logical);
    // These tokens were collected before the failing attempt installs backoff.
    auto stale = ImmutableBucketAllocatorTestPeer::DeletionToken(alloc, 0);
    auto stale2 = ImmutableBucketAllocatorTestPeer::DeletionToken(alloc, 0);
    EXPECT_FALSE(alloc.DeleteEvictedBucket(std::move(*logical)));
    ImmutableBucketAllocatorTestPeer::PostponeRetry(alloc, 0);
    const auto failures = DeleteMetric("dfs_bucket_delete_failures_total");
    const auto calls = io->calls.load();
    std::unique_lock gate(
        ImmutableBucketAllocatorTestPeer::DeletionMutex(alloc));
    std::promise<void> queued;
    auto worker = std::async(std::launch::async, [&] {
        queued.set_value();
        return alloc.DeleteEvictedBucket(std::move(stale));
    });
    queued.get_future().wait();
    gate.unlock();
    EXPECT_FALSE(worker.get());
    EXPECT_EQ(io->calls.load(), calls);
    EXPECT_EQ(DeleteMetric("dfs_bucket_delete_failures_total"), failures);
    const auto pending = DeleteMetric("dfs_bucket_pending_delete_count");
    auto replacement = alloc.RetireAndCreateReplacementAllocator();
    EXPECT_EQ(DeleteMetric("dfs_bucket_pending_delete_count"), pending - 1);
    ASSERT_TRUE(
        replacement->Init(MakeEvictionConfig(tmp.path(), kAlignment, 2)));
    EXPECT_FALSE(alloc.DeleteEvictedBucket(std::move(stale2)));
    EXPECT_EQ(io->calls.load(), calls);
    EXPECT_EQ(DeleteMetric("dfs_bucket_pending_delete_count"), pending - 1);
}

TEST(ImmutableBucketAllocatorTest,
     LogicalCommitFailureCanAbortAndRetirementCancelsDeletion) {
    TempDir tmp("bucket_logical_abort");
    ImmutableBucketAllocator alloc;
    ImmutableBucketAllocator other;
    ASSERT_TRUE(alloc.Init(MakeEvictionConfig(tmp.path(), kAlignment, 2)));
    auto desc = alloc.Allocate("victim", 100);
    ASSERT_TRUE(desc);
    ASSERT_TRUE(alloc.MarkCommitted("victim", *desc));
    ASSERT_TRUE(alloc.Allocate("active", 100));
    auto pending = alloc.PrepareEvictionForAllocationFailure();
    EXPECT_FALSE(other.CommitEvictionLogical(std::move(pending)));
    alloc.AbortEviction(std::move(pending));
    auto retry = alloc.PrepareEvictionForAllocationFailure();
    ASSERT_EQ(retry.bucket_id(), 0);
    auto logical = alloc.CommitEvictionLogical(std::move(retry));
    ASSERT_TRUE(logical);
    auto replacement = alloc.RetireAndCreateReplacementAllocator();
    EXPECT_FALSE(alloc.DeleteEvictedBucket(std::move(*logical)));
    EXPECT_EQ(alloc.RetryFailedEvictions(), 0u);
    EXPECT_TRUE(std::filesystem::exists(desc->file_path));
}

TEST(ImmutableBucketAllocatorTest, DeferredEvictionCanRecoverIntactMetadata) {
    TempDir tmp("bucket_deferred_restart");
    auto config = MakeEvictionConfig(tmp.path(), kAlignment, 4);
    config.bucket_recovery_enabled = true;
    {
        ImmutableBucketAllocator alloc;
        ASSERT_TRUE(alloc.Init(config));
        auto desc = alloc.Allocate("victim", 100);
        ASSERT_TRUE(desc);
        ASSERT_TRUE(alloc.MarkCommitted("victim", *desc));
        ASSERT_TRUE(alloc.Allocate("active", 100));
        alloc.FlushDirtyMetadata();
        auto pending = alloc.PrepareEvictionForAllocationFailure();
        auto logical = alloc.CommitEvictionLogical(std::move(pending));
        ASSERT_TRUE(logical);
        alloc.DeferDeletion(
            std::move(*logical),
            std::chrono::system_clock::now() + std::chrono::hours(1));
    }
    ImmutableBucketAllocator restarted;
    ASSERT_TRUE(restarted.Init(config));
    auto replicas = restarted.TakeRecoveredReplicas();
    ASSERT_EQ(replicas.size(), 1u);
    EXPECT_EQ(replicas[0].key, "victim");
}

TEST(ImmutableBucketAllocatorTest, ReadableDescriptorSurvivesConcurrentEviction) {
    TempDir tmp("bucket_evict_inflight");
    const uint64_t capacity = kAlignment;
    ImmutableBucketAllocator alloc;
    ASSERT_TRUE(alloc.Init(MakeEvictionConfig(tmp.path(), capacity, 4)));

    std::vector<DistributedFSDescriptor> descs;
    for (int i = 0; i < 3; ++i) {
        auto desc = alloc.Allocate("k" + std::to_string(i), 100);
        ASSERT_TRUE(desc.has_value());
        ASSERT_TRUE(alloc.MarkCommitted("k" + std::to_string(i), *desc));
        descs.push_back(*desc);
    }

    auto pending = alloc.PrepareEviction();
    ASSERT_FALSE(pending.Empty());
    // While the transaction is open, the bucket's files are still present, so a
    // reader that already holds a descriptor can complete its I/O. Deletion
    // only happens in CommitEviction, after the master dropped the replica.
    EXPECT_TRUE(std::filesystem::exists(descs[0].file_path));
    alloc.AbortEviction(std::move(pending));
    EXPECT_TRUE(std::filesystem::exists(descs[0].file_path));
}

TEST(ImmutableBucketAllocatorTest, MetadataFlushCannotOutliveEvictedBucket) {
    TempDir tmp("bucket_flush_evict_race");
    const uint64_t capacity = kAlignment;
    ImmutableBucketAllocator alloc;
    ASSERT_TRUE(alloc.Init(MakeEvictionConfig(tmp.path(), capacity, 4)));

    auto victim_desc = alloc.Allocate("victim", 100);
    ASSERT_TRUE(victim_desc.has_value());
    ASSERT_TRUE(alloc.MarkCommitted("victim", *victim_desc));
    auto active_desc = alloc.Allocate("active", 100);
    ASSERT_TRUE(active_desc.has_value());

    auto pending = alloc.PrepareEviction();
    ASSERT_FALSE(pending.Empty());
    ASSERT_EQ(pending.bucket_id(), 0);
    const std::string data_path = victim_desc->file_path;
    const std::string meta_path = BucketMetaFile(tmp, 0);

    // Dirty the frozen bucket, then race a new flush against deletion. A
    // captured flush must not recreate metadata after this BucketState is gone.
    alloc.Free("victim", *victim_desc);
    std::atomic<bool> start{false};
    std::thread flusher([&]() {
        while (!start.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        (void)alloc.FlushDirtyMetadata();
    });
    std::thread evictor(
        [&alloc, &start, pending = std::move(pending)]() mutable {
            while (!start.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            alloc.CommitEviction(std::move(pending));
        });
    start.store(true, std::memory_order_release);
    flusher.join();
    evictor.join();

    EXPECT_FALSE(std::filesystem::exists(data_path));
    EXPECT_FALSE(std::filesystem::exists(meta_path));
    EXPECT_FALSE(alloc.GetBucketIdForKey("victim").has_value());
}

// ---------------------------------------------------------------------------
// Concurrency
// ---------------------------------------------------------------------------

TEST(ImmutableBucketAllocatorTest, ConcurrentAllocateProducesDisjointRegions) {
    TempDir tmp("bucket_concurrent_alloc");
    ImmutableBucketAllocator alloc;
    ASSERT_TRUE(alloc.Init(MakeBucketConfig(tmp.path(), 4 * 1024 * 1024, 32)));

    constexpr int kThreads = 8;
    constexpr int kPerThread = 32;
    std::vector<std::vector<std::pair<std::string, DistributedFSDescriptor>>>
        per_thread(kThreads);
    std::vector<std::thread> threads;
    for (int t = 0; t < kThreads; ++t) {
        threads.emplace_back([&alloc, &per_thread, t]() {
            for (int i = 0; i < kPerThread; ++i) {
                const std::string key =
                    "t" + std::to_string(t) + "_" + std::to_string(i);
                auto desc = alloc.Allocate(key, 512);
                if (desc.has_value()) {
                    per_thread[t].emplace_back(key, *desc);
                }
            }
        });
    }
    for (auto& thread : threads) thread.join();

    // Collect every reserved region and assert no two overlap.
    struct Region {
        int bucket_id;
        uint64_t begin;
        uint64_t end;
    };
    std::vector<Region> regions;
    size_t total = 0;
    for (const auto& thread_results : per_thread) {
        total += thread_results.size();
        for (const auto& [key, desc] : thread_results) {
            const uint64_t begin = EntryStartOf(desc);
            regions.push_back(
                {desc.shard_idx, begin, begin + desc.aligned_size});
        }
    }
    EXPECT_EQ(total, static_cast<size_t>(kThreads * kPerThread));

    std::sort(regions.begin(), regions.end(),
              [](const Region& lhs, const Region& rhs) {
                  if (lhs.bucket_id != rhs.bucket_id) {
                      return lhs.bucket_id < rhs.bucket_id;
                  }
                  return lhs.begin < rhs.begin;
              });
    for (size_t i = 1; i < regions.size(); ++i) {
        if (regions[i].bucket_id != regions[i - 1].bucket_id) continue;
        EXPECT_GE(regions[i].begin, regions[i - 1].end)
            << "overlapping regions in bucket " << regions[i].bucket_id;
    }
}

TEST(ImmutableBucketAllocatorTest, ConcurrentFreeAndUpdateAccessAreSafe) {
    TempDir tmp("bucket_concurrent_free");
    ImmutableBucketAllocator alloc;
    ASSERT_TRUE(alloc.Init(MakeBucketConfig(tmp.path(), 1024 * 1024, 16)));

    constexpr int kKeys = 64;
    std::vector<std::pair<std::string, DistributedFSDescriptor>> allocations;
    for (int i = 0; i < kKeys; ++i) {
        const std::string key = "k" + std::to_string(i);
        auto desc = alloc.Allocate(key, 512);
        ASSERT_TRUE(desc.has_value());
        ASSERT_TRUE(alloc.MarkCommitted(key, *desc));
        allocations.emplace_back(key, *desc);
    }

    std::vector<std::thread> threads;
    threads.emplace_back([&alloc, &allocations]() {
        for (const auto& [key, desc] : allocations) {
            alloc.UpdateAccess(key, desc);
        }
    });
    threads.emplace_back([&alloc, &allocations]() {
        for (const auto& [key, desc] : allocations) {
            alloc.Free(key, desc);
        }
    });
    threads.emplace_back([&alloc, &allocations]() {
        // Duplicate frees must be harmless.
        for (const auto& [key, desc] : allocations) {
            alloc.Free(key, desc);
        }
    });
    for (auto& thread : threads) thread.join();

    for (const auto& [key, desc] : allocations) {
        (void)desc;
        EXPECT_FALSE(alloc.GetBucketIdForKey(key).has_value()) << "key=" << key;
    }
}

// ---------------------------------------------------------------------------
// Polymorphic use through the interface, and SHARD compatibility
// ---------------------------------------------------------------------------

TEST(DfsAllocatorInterfaceTest, BothImplementationsWorkPolymorphically) {
    TempDir bucket_dir("iface_bucket");
    TempDir shard_dir("iface_shard");

    std::vector<std::unique_ptr<DfsAllocatorInterface>> allocators;
    {
        auto bucket = std::make_unique<ImmutableBucketAllocator>();
        ASSERT_TRUE(bucket->Init(
            MakeBucketConfig(bucket_dir.path(), kBucketCapacity, 8)));
        allocators.push_back(std::move(bucket));
    }
    {
        auto shard = std::make_unique<ShardAllocator>();
        ASSERT_TRUE(
            shard->Init(MakeShardConfig(shard_dir.path(), 4, 1024 * 1024)));
        allocators.push_back(std::move(shard));
    }

    for (auto& allocator : allocators) {
        EXPECT_TRUE(allocator->IsInitialized());
        auto desc = allocator->Allocate("poly_key", 100);
        ASSERT_TRUE(desc.has_value()) << "type=" << ToString(allocator->Type());
        EXPECT_EQ(desc->object_size, 100u);
        EXPECT_GT(desc->aligned_size, 0u);
        EXPECT_GT(allocator->GetTotalCapacity(), 0u);

        allocator->UpdateAccess("poly_key", *desc);
        allocator->Free("poly_key", *desc);

        std::vector<BatchAllocateRequest> requests{{"poly_a", 100},
                                                   {"poly_b", 100}};
        auto results = allocator->BatchAllocate(requests);
        ASSERT_EQ(results.size(), 2u);
        for (size_t i = 0; i < results.size(); ++i) {
            EXPECT_TRUE(results[i].success)
                << "type=" << ToString(allocator->Type()) << " entry " << i;
            EXPECT_EQ(results[i].key, requests[i].key);
        }
    }
}

TEST(ShardAllocatorCompatTest, ShardBehaviourIsUnchanged) {
    TempDir tmp("shard_compat");
    ShardAllocator alloc;
    ASSERT_TRUE(alloc.Init(MakeShardConfig(tmp.path(), 4, 1024 * 1024)));
    EXPECT_EQ(alloc.Type(), DfsAllocatorType::SHARD);

    auto desc = alloc.Allocate("key1", 100);
    ASSERT_TRUE(desc.has_value());
    // SHARD keeps its original descriptor semantics: the value offset itself is
    // alignment-aligned and shard_idx is a shard index.
    EXPECT_EQ(desc->aligned_size, kAlignment);
    EXPECT_EQ(desc->offset % kAlignment, 0u);
    EXPECT_GE(desc->shard_idx, 0);
    EXPECT_LT(desc->shard_idx, 4);
    EXPECT_NE(desc->file_path.find("dfs_shard_"), std::string::npos);

    // The original offset/shard_idx API still works alongside the new one.
    alloc.UpdateAccess("key1", desc->shard_idx, desc->offset);
    alloc.Free(desc->offset, desc->aligned_size, desc->shard_idx, "key1");
    EXPECT_TRUE(alloc.Allocate("key2", 100).has_value());

    EXPECT_EQ(ShardAllocator::FormatShardIdx(0, 64), "00");
    EXPECT_EQ(ShardAllocator::FormatShardIdx(63, 64), "63");
}

TEST(ShardAllocatorCompatTest, BatchAllocateIsAllOrNothing) {
    TempDir tmp("shard_batch");
    ShardAllocator alloc;
    // One shard with room for three aligned allocations; the fourth must
    // fail and roll back the successful reservations.
    ASSERT_TRUE(alloc.Init(MakeShardConfig(tmp.path(), 1, 3 * kAlignment)));

    std::vector<BatchAllocateRequest> requests{
        {"a", 100}, {"b", 100}, {"c", 100}, {"d", 100}};
    auto results = alloc.BatchAllocate(requests);
    ASSERT_EQ(results.size(), requests.size());

    const bool any_failed =
        std::any_of(results.begin(), results.end(),
                    [](const BatchAllocateResult& r) { return !r.success; });
    if (any_failed) {
        // On failure nothing stays reserved, so a fresh single allocation can
        // still use the space that was rolled back.
        for (const auto& result : results) {
            EXPECT_FALSE(result.success);
        }
        EXPECT_TRUE(alloc.Allocate("after_rollback", 100).has_value());
    }
}

// ---------------------------------------------------------------------------
// Configuration selection
// ---------------------------------------------------------------------------

TEST(DfsAllocatorConfigTest, ParsesAndRejectsAllocatorTypes) {
    EXPECT_EQ(ParseDfsAllocatorType("shard"), DfsAllocatorType::SHARD);
    EXPECT_EQ(ParseDfsAllocatorType("SHARD"), DfsAllocatorType::SHARD);
    EXPECT_EQ(ParseDfsAllocatorType("bucket"), DfsAllocatorType::BUCKET);
    EXPECT_EQ(ParseDfsAllocatorType("BUCKET"), DfsAllocatorType::BUCKET);
    // Unknown names must be reported, not silently mapped to SHARD.
    EXPECT_FALSE(ParseDfsAllocatorType("shrad").has_value());
    EXPECT_FALSE(ParseDfsAllocatorType("").has_value());

    EXPECT_STREQ(ToString(DfsAllocatorType::SHARD), "shard");
    EXPECT_STREQ(ToString(DfsAllocatorType::BUCKET), "bucket");
}

TEST(DfsAllocatorConfigTest, DefaultsToShardAndValidatesBucketFields) {
    DistributedStorageConfig config;
    // SHARD remains the default so existing deployments do not change mode.
    EXPECT_EQ(config.allocator_type, DfsAllocatorType::SHARD);
    EXPECT_TRUE(config.allocator_type_valid);

    TempDir tmp("config_validate");
    auto bucket = MakeBucketConfig(tmp.path(), kBucketCapacity, 8);
    EXPECT_TRUE(bucket.Validate());
    EXPECT_TRUE(bucket.ValidateForAllocator());
    EXPECT_TRUE(bucket.ValidateForBucketAllocator());

    auto misaligned = bucket;
    misaligned.bucket_capacity = kAlignment + 1;
    EXPECT_FALSE(misaligned.ValidateForBucketAllocator());

    auto too_many = bucket;
    too_many.max_bucket_count = kMaxBucketId + 1;
    EXPECT_FALSE(too_many.ValidateForBucketAllocator());

    auto capped_ready_pool = bucket;
    capped_ready_pool.max_bucket_count = 2;
    capped_ready_pool.ready_bucket_target = 4;
    EXPECT_TRUE(capped_ready_pool.ValidateForBucketAllocator());

    auto negative_ready_pool = bucket;
    negative_ready_pool.ready_bucket_target = -1;
    EXPECT_FALSE(negative_ready_pool.ValidateForBucketAllocator());

    for (const int timeout_ms : {0, -1}) {
        auto invalid_timeout = bucket;
        invalid_timeout.bucket_allocation_timeout_ms = timeout_ms;
        EXPECT_FALSE(invalid_timeout.ValidateForBucketAllocator());
    }

    const std::string formatted = bucket.FormatStr();
    EXPECT_NE(formatted.find("allocator_type=bucket"), std::string::npos);
    EXPECT_NE(formatted.find("bucket_capacity="), std::string::npos);
}

// ---------------------------------------------------------------------------
// Entry layout helper
// ---------------------------------------------------------------------------

TEST(BucketEntryLayoutTest, ComputesAlignedEntriesAndRejectsOverflow) {
    const uint64_t alignment = 4096;

    auto layout = ComputeBucketEntryLayout(0, 100, alignment);
    ASSERT_TRUE(layout.has_value());
    EXPECT_EQ(layout->offset, 0u);
    EXPECT_EQ(layout->object_size, 100u);
    EXPECT_EQ(layout->aligned_size, alignment);
    EXPECT_EQ(layout->end(), alignment);

    // A non-aligned cursor is rounded up to the next boundary.
    auto next = ComputeBucketEntryLayout(1, 100, alignment);
    ASSERT_TRUE(next.has_value());
    EXPECT_EQ(next->offset, alignment);

    // Invalid inputs.
    EXPECT_FALSE(ComputeBucketEntryLayout(0, 0, alignment).has_value());
    EXPECT_FALSE(ComputeBucketEntryLayout(0, 100, 0).has_value());
    EXPECT_FALSE(ComputeBucketEntryLayout(0, 100, 3000).has_value());

    // Overflow must be rejected rather than wrapping around.
    constexpr uint64_t kMax = std::numeric_limits<uint64_t>::max();
    EXPECT_FALSE(ComputeBucketEntryLayout(0, kMax, alignment).has_value());
    EXPECT_FALSE(ComputeBucketEntryLayout(kMax, 100, alignment).has_value());

    EXPECT_FALSE(CheckedAlignUp(kMax, alignment).has_value());
    EXPECT_TRUE(IsValidBucketAlignment(4096));
    EXPECT_FALSE(IsValidBucketAlignment(0));
    EXPECT_FALSE(IsValidBucketAlignment(3000));

    EXPECT_TRUE(IsValidBucketBatchAlignment(512 * 1024, 4096,
                                            256 * 1024 * 1024));
    EXPECT_FALSE(IsValidBucketBatchAlignment(3 * 1024 * 1024, 4096,
                                             256 * 1024 * 1024));
    EXPECT_FALSE(IsValidBucketBatchAlignment(512 * 1024, 1024 * 1024,
                                             256 * 1024 * 1024));
    EXPECT_FALSE(IsValidBucketBatchAlignment(512 * 1024, 4096,
                                             300 * 1024 * 1024 + 4096));
}

TEST(BucketEntryLayoutTest, RebuildMatchesComputeAndRejectsMisalignment) {
    const uint64_t alignment = 4096;
    auto computed = ComputeBucketEntryLayout(alignment, 200, alignment);
    ASSERT_TRUE(computed.has_value());

    auto rebuilt =
        RebuildBucketEntryLayout(computed->offset, 200, alignment);
    ASSERT_TRUE(rebuilt.has_value());
    EXPECT_EQ(rebuilt->offset, computed->offset);
    EXPECT_EQ(rebuilt->aligned_size, computed->aligned_size);

    // A recorded entry start that is not aligned indicates corrupt metadata.
    EXPECT_FALSE(RebuildBucketEntryLayout(1, 200, alignment).has_value());
}

TEST(BucketEntryLayoutTest, DescriptorConstructionIsCentralized) {
    const uint64_t alignment = 4096;
    auto layout = ComputeBucketEntryLayout(0, 100, alignment);
    ASSERT_TRUE(layout.has_value());

    auto desc =
        MakeBucketDescriptor("/tmp/bucket_000001.data", *layout, 1);
    EXPECT_EQ(desc.file_path, "/tmp/bucket_000001.data");
    EXPECT_EQ(desc.offset, layout->offset);
    EXPECT_EQ(desc.object_size, 100u);
    EXPECT_EQ(desc.aligned_size, layout->aligned_size);
    EXPECT_EQ(desc.shard_idx, 1);
    EXPECT_EQ(desc.offset % alignment, 0u);
}

// ---------------------------------------------------------------------------
// Metadata durability boundary: what an abrupt restart keeps and what it drops
// ---------------------------------------------------------------------------

TEST(BucketMetadataDurabilityTest, AbruptRestartDropsTheActiveBucket) {
    TempDir tmp("bucket_crash_active");
    const pid_t child = ::fork();
    ASSERT_GE(child, 0);
    if (child == 0) {
        ImmutableBucketAllocator alloc;
        if (!alloc.Init(MakeBucketConfig(tmp.path(), kBucketCapacity, 8))) {
            ::_exit(10);
        }
        auto first = alloc.Allocate("crash_a", 100);
        auto second = alloc.Allocate("crash_b", 100);
        if (!first || !second || !alloc.MarkCommitted("crash_a", *first) ||
            !alloc.MarkCommitted("crash_b", *second)) {
            ::_exit(11);
        }
        // Simulate a process crash: the bucket is still active, so its metadata
        // only ever existed in memory and the destructor never runs.
        ::_exit(0);
    }
    int status = 0;
    ASSERT_EQ(::waitpid(child, &status, 0), child);
    ASSERT_TRUE(WIFEXITED(status));
    ASSERT_EQ(WEXITSTATUS(status), 0);

    const std::string data_path = tmp.file(
        "bucket_" + ImmutableBucketAllocator::FormatBucketId(0) + ".data");
    ASSERT_TRUE(std::filesystem::exists(data_path));
    ASSERT_FALSE(std::filesystem::exists(BucketMetaFile(tmp, 0)));

    ImmutableBucketAllocator recovered;
    ASSERT_TRUE(
        recovered.Init(MakeBucketConfig(tmp.path(), kBucketCapacity, 8)));
    // Losing the single active bucket is the accepted trade-off for keeping the
    // put path free of metadata I/O. Its data file must not be left behind.
    EXPECT_TRUE(recovered.TakeRecoveredReplicas().empty());
    EXPECT_FALSE(recovered.GetBucketIdForKey("crash_a").has_value());
    EXPECT_FALSE(recovered.GetBucketIdForKey("crash_b").has_value());
    EXPECT_FALSE(std::filesystem::exists(data_path));
}

TEST(BucketMetadataDurabilityTest, AbruptRestartKeepsSealedBuckets) {
    TempDir tmp("bucket_crash_sealed");
    const pid_t child = ::fork();
    ASSERT_GE(child, 0);
    if (child == 0) {
        ImmutableBucketAllocator alloc;
        if (!alloc.Init(MakeBucketConfig(tmp.path(), kBucketCapacity, 8))) {
            ::_exit(20);
        }
        auto desc = alloc.Allocate("sealed_key", 100);
        if (!desc || !alloc.MarkCommitted("sealed_key", *desc)) ::_exit(21);
        // Rolling over seals bucket 0 and writes its `.meta` inline, before any
        // destructor could run.
        if (!RollOverActiveBucket(alloc, "filler", kBucketCapacity)) {
            ::_exit(22);
        }
        ::_exit(0);
    }
    int status = 0;
    ASSERT_EQ(::waitpid(child, &status, 0), child);
    ASSERT_TRUE(WIFEXITED(status));
    ASSERT_EQ(WEXITSTATUS(status), 0);

    ASSERT_TRUE(std::filesystem::exists(BucketMetaFile(tmp, 0)));

    ImmutableBucketAllocator recovered;
    ASSERT_TRUE(
        recovered.Init(MakeBucketConfig(tmp.path(), kBucketCapacity, 8)));
    auto replicas = recovered.TakeRecoveredReplicas();
    ASSERT_EQ(replicas.size(), 1u);
    EXPECT_EQ(replicas[0].key, "sealed_key");
    EXPECT_TRUE(recovered.GetBucketIdForKey("sealed_key").has_value());
}

TEST(BucketMetadataDurabilityTest, EachBucketOwnsExactlyOneMetadataFile) {
    TempDir tmp("bucket_one_meta_per_bucket");
    const uint64_t capacity = 4 * kAlignment;  // four entries per bucket
    ImmutableBucketAllocator alloc;
    ASSERT_TRUE(alloc.Init(MakeBucketConfig(tmp.path(), capacity, 16)));

    for (int i = 0; i < 20; ++i) {
        const std::string key = "obj_" + std::to_string(i);
        auto desc = alloc.Allocate(key, 100);
        ASSERT_TRUE(desc.has_value());
        ASSERT_TRUE(alloc.MarkCommitted(key, *desc));
    }

    // Bucket files have one `.meta` companion, alongside the master-owned DFS
    // root marker; there are no logs, snapshot slots, or rename temporaries.
    std::set<std::string> data_ids;
    std::set<std::string> meta_ids;
    bool found_root_marker = false;
    for (const auto& entry : std::filesystem::directory_iterator(tmp.path())) {
        const std::string name = entry.path().filename().string();
        if (name == kDfsRootMarkerFileName) {
            found_root_marker = true;
            continue;
        }
        ASSERT_EQ(name.rfind("bucket_", 0), 0u);
        const std::string id = name.substr(7, 6);
        const std::string suffix = name.substr(13);
        if (suffix == ".data") {
            data_ids.insert(id);
        } else if (suffix == ".meta") {
            meta_ids.insert(id);
        } else {
            FAIL() << "Unexpected file in the bucket directory: " << name;
        }
    }
    EXPECT_TRUE(found_root_marker);
    ASSERT_FALSE(meta_ids.empty());
    // Only the still-active bucket has data without metadata.
    EXPECT_EQ(data_ids.size(), meta_ids.size() + 1);
    for (const auto& id : meta_ids) {
        EXPECT_EQ(data_ids.count(id), 1u);
    }
}

TEST(BucketMetadataDurabilityTest, FlushRacesWithConcurrentAllocateAndCommit) {
    TempDir tmp("bucket_flush_race");
    // A small capacity makes buckets roll over constantly, so sealing (which
    // writes metadata inline) runs while other threads keep allocating.
    constexpr uint64_t kEntriesPerBucket = 8;
    auto config =
        MakeBucketConfig(tmp.path(), kEntriesPerBucket * kAlignment, 64);
    ImmutableBucketAllocator alloc;
    ASSERT_TRUE(alloc.Init(config));

    constexpr int kThreads = 6;
    constexpr int kPerThread = 20;
    std::atomic<bool> start{false};
    std::vector<std::thread> writers;
    for (int t = 0; t < kThreads; ++t) {
        writers.emplace_back([&alloc, &start, t]() {
            while (!start.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            for (int i = 0; i < kPerThread; ++i) {
                const std::string key =
                    "race_" + std::to_string(t) + "_" + std::to_string(i);
                auto desc = alloc.Allocate(key, 100);
                if (desc) {
                    EXPECT_TRUE(alloc.MarkCommitted(key, *desc));
                }
            }
        });
    }
    std::thread flusher([&alloc, &start]() {
        start.store(true, std::memory_order_release);
        for (int i = 0; i < 80; ++i) {
            (void)alloc.FlushDirtyMetadata();
            std::this_thread::yield();
        }
    });
    for (auto& writer : writers) writer.join();
    flusher.join();
    (void)alloc.FlushDirtyMetadata();

    // Every sealed bucket must be recoverable in full. Only the one bucket that
    // is still active at this point has no metadata, so at most its entries are
    // missing.
    constexpr size_t kTotal = kThreads * kPerThread;
    ImmutableBucketAllocator recovered;
    ASSERT_TRUE(recovered.Init(config));
    const size_t restored = recovered.TakeRecoveredReplicas().size();
    EXPECT_GE(restored, kTotal - kEntriesPerBucket);
    EXPECT_LE(restored, kTotal);
}

TEST(ImmutableBucketAllocatorTest,
     RecoveryDisabledSkipsMetaIoAndKeepsCountersExact) {
    TempDir tmp("bucket_no_recovery_p0");
    auto config = MakeEvictionConfig(tmp.path(), 4 * kAlignment, 6);
    config.bucket_recovery_enabled = false;
    config.posix_write_context_enabled = false;

    ImmutableBucketAllocator alloc;
    ASSERT_TRUE(alloc.Init(config));
    auto adapter = std::make_unique<DeleteCountingAdapter>();
    ASSERT_TRUE(adapter->Init(tmp.path()));
    auto* io = adapter.get();
    ImmutableBucketAllocatorTestPeer::SetAdapter(alloc, std::move(adapter));

    auto b0 = alloc.Allocate("k0", 100);
    ASSERT_TRUE(b0);
    ASSERT_TRUE(alloc.MarkCommitted("k0", *b0));
    EXPECT_EQ(alloc.GetUsedBytes(), kAlignment);

    // Roll over to buckets 1..5 (6 live buckets total); sealing must not create
    // `.meta` files.
    auto b1 = alloc.Allocate("k1", 4 * kAlignment);
    ASSERT_TRUE(b1);
    ASSERT_TRUE(alloc.MarkCommitted("k1", *b1));
    auto b2 = alloc.Allocate("k2", 4 * kAlignment);
    ASSERT_TRUE(b2);
    ASSERT_TRUE(alloc.MarkCommitted("k2", *b2));
    auto b3 = alloc.Allocate("k3", 4 * kAlignment);
    ASSERT_TRUE(b3);
    ASSERT_TRUE(alloc.MarkCommitted("k3", *b3));
    auto b4 = alloc.Allocate("k4", 4 * kAlignment);
    ASSERT_TRUE(b4);
    ASSERT_TRUE(alloc.MarkCommitted("k4", *b4));
    auto b5 = alloc.Allocate("k5", 2 * kAlignment);
    ASSERT_TRUE(b5);
    ASSERT_TRUE(alloc.MarkCommitted("k5", *b5));
    EXPECT_EQ(alloc.FlushDirtyMetadata(), 0u);
    for (int id = 0; id <= 5; ++id) {
        EXPECT_FALSE(std::filesystem::exists(BucketMetaFile(tmp, id)));
    }
    EXPECT_EQ(alloc.GetUsedBytes(), 19 * kAlignment);

    // Batch allocation rollback (k_rollback reserved in b5, then rolled back
    // when k_overflow hits max_bucket_count) restores append_offset and bytes.
    auto batch_fail =
        alloc.BatchAllocate({{"k_rollback", 100}, {"k_overflow", 4 * kAlignment}});
    ASSERT_EQ(batch_fail.size(), 2u);
    EXPECT_FALSE(batch_fail[0].success);
    EXPECT_FALSE(batch_fail[1].success);
    EXPECT_EQ(alloc.GetUsedBytes(), 19 * kAlignment);

    // Freeing k0 leaves live_bytes == 0 while append_offset == kAlignment.
    alloc.Free("k0", *b0);
    EXPECT_EQ(alloc.FlushDirtyMetadata(), 0u);
    EXPECT_FALSE(std::filesystem::exists(BucketMetaFile(tmp, 0)));
    EXPECT_EQ(alloc.GetUsedBytes(), 19 * kAlignment);

    // Discarding an empty missing bucket subtracts its append_offset too.
    EXPECT_TRUE(alloc.DiscardMissingBucketIfEmpty(b0->shard_idx));
    EXPECT_EQ(alloc.GetUsedBytes(), 18 * kAlignment);

    // When bucket_recovery_enabled is false, DeleteEvictedBucket only unlinks
    // the `.data` file (1 DeleteFile call, not 2).
    const auto calls_before_delete = io->calls.load();
    auto p1 = alloc.PrepareEvictionForAllocationFailure();
    ASSERT_EQ(p1.bucket_id(), b1->shard_idx);
    ASSERT_TRUE(alloc.CommitEviction(std::move(p1)));
    EXPECT_EQ(io->calls.load(), calls_before_delete + 1);
    EXPECT_EQ(alloc.GetUsedBytes(), 14 * kAlignment);

    // Two failed deletions saturate the backlog; retrying clears it.
    auto l2 = alloc.CommitEvictionLogical(alloc.PrepareInvalidation(b2->shard_idx));
    auto l3 = alloc.CommitEvictionLogical(alloc.PrepareInvalidation(b3->shard_idx));
    ASSERT_TRUE(l2 && l3);
    io->blocked = b2->file_path;
    EXPECT_FALSE(alloc.DeleteEvictedBucket(std::move(*l2)));
    io->blocked = b3->file_path;
    EXPECT_FALSE(alloc.DeleteEvictedBucket(std::move(*l3)));
    EXPECT_TRUE(alloc.PrepareEvictionForAllocationFailure().Empty());

    io->blocked.clear();
    ImmutableBucketAllocatorTestPeer::ExpireDeletions(alloc);
    EXPECT_EQ(alloc.RetryFailedEvictions(), 2u);
    EXPECT_EQ(alloc.GetUsedBytes(), 6 * kAlignment);
    EXPECT_FALSE(alloc.PrepareEvictionForAllocationFailure().Empty());

    auto replacement = alloc.RetireAndCreateReplacementAllocator();
    EXPECT_EQ(alloc.GetUsedBytes(), 0u);
}

TEST(ImmutableBucketAllocatorTest,
     RecoveryDisabledSkipsAllFlushIoEvenWithWriteContextEnabled) {
    // Recovery disabled means nothing a flush would write can ever be read back:
    // no `.meta` is recovered, and the seal-time mtime has no consumer. The
    // flush must therefore do no filesystem I/O at all, including the mtime
    // ioctl that write-context mode would otherwise hand to the master. This is
    // what keeps a bucket rollover, which flushes inline on the allocating
    // thread, free of blocking calls into a possibly stalled filesystem.
    TempDir tmp("bucket_no_recovery_no_flush_io");
    auto config = MakeEvictionConfig(tmp.path(), 2 * kAlignment, 4);
    config.bucket_recovery_enabled = false;
    config.posix_write_context_enabled = true;
    config.fs_adapter_type = "posix";

    ImmutableBucketAllocator alloc;
    ASSERT_TRUE(alloc.Init(config));
    auto adapter = std::make_unique<DeleteCountingAdapter>();
    ASSERT_TRUE(adapter->Init(tmp.path()));
    auto* io = adapter.get();
    ImmutableBucketAllocatorTestPeer::SetAdapter(alloc, std::move(adapter));

    auto b0 = alloc.Allocate("k0", 100);
    ASSERT_TRUE(b0);
    ASSERT_TRUE(alloc.MarkCommitted("k0", *b0));
    // Rollover seals bucket 0, the point at which a write-context build would
    // have marked its mtime dirty.
    auto b1 = alloc.Allocate("k1", 2 * kAlignment);
    ASSERT_TRUE(b1);
    ASSERT_TRUE(alloc.MarkCommitted("k1", *b1));

    // No `.meta`, no fsync, no mtime ioctl: nothing was even queued. The
    // mtime counter is the signal that distinguishes this from a build that
    // still refreshes the seal-time mtime under write-context mode, where the
    // flushed count would also read zero.
    EXPECT_EQ(alloc.FlushDirtyMetadata(), 0u);
    EXPECT_EQ(io->mtime_calls.load(), 0u);
    EXPECT_FALSE(std::filesystem::exists(BucketMetaFile(tmp, 0)));
    EXPECT_FALSE(std::filesystem::exists(BucketMetaFile(tmp, 1)));

    // Freeing a sealed bucket sets meta_dirty via MarkMetaDirtyLocked; the
    // flush must still short-circuit instead of writing anything.
    alloc.Free("k0", *b0);
    EXPECT_EQ(alloc.FlushDirtyMetadata(), 0u);
    EXPECT_EQ(io->mtime_calls.load(), 0u);
    EXPECT_FALSE(std::filesystem::exists(BucketMetaFile(tmp, 0)));
    // Only eviction unlinks data files; this flush counted no deletes either.
    EXPECT_EQ(io->calls.load(), 0u);
}

TEST(ImmutableBucketAllocatorTest,
     LowUtilizationIndexTracksSealedFreedRecoveredAndDemotedBuckets) {
    TempDir tmp("bucket_low_util_index");
    auto config = MakeEvictionConfig(tmp.path(), 4 * kAlignment, 8);
    config.low_utilization_threshold = 0.5;
    config.eviction_high_watermark = 0.95;
    config.eviction_low_watermark = 0.85;

    int64_t sparse_on_seal_id = -1;
    {
        ImmutableBucketAllocator alloc;
        ASSERT_TRUE(alloc.Init(config));

        // Empty sparse index returns immediately when no bucket is sparse.
        EXPECT_LT(alloc.PrepareEvictionForLowUtilization(0.5).bucket_id(), 0);

        // Bucket 0 has 1/4 = 25% live bytes (< 50%), becomes sparse as soon as
        // rollover seals it (without calling Free).
        auto b0 = alloc.Allocate("sparse_on_seal", 100);
        ASSERT_TRUE(b0);
        ASSERT_TRUE(alloc.MarkCommitted("sparse_on_seal", *b0));
        sparse_on_seal_id = b0->shard_idx;

        // Bucket 1 is 100% full (not sparse); rollover seals bucket 0.
        auto b1 = alloc.Allocate("full_then_free", 4 * kAlignment);
        ASSERT_TRUE(b1);
        ASSERT_TRUE(alloc.MarkCommitted("full_then_free", *b1));

        // Bucket 2 is active and 100% full; rollover seals bucket 1.
        auto b2 = alloc.Allocate("active_full", 4 * kAlignment);
        ASSERT_TRUE(b2);
        ASSERT_TRUE(alloc.MarkCommitted("active_full", *b2));

        // Seal-time sparsity: bucket 0 is selected immediately.
        auto p0 = alloc.PrepareEvictionForLowUtilization(0.5);
        ASSERT_EQ(p0.bucket_id(), sparse_on_seal_id);
        // Only bucket 0 is sparse right now, so a second prepare returns empty.
        EXPECT_LT(alloc.PrepareEvictionForLowUtilization(0.5).bucket_id(), 0);
        // Abort with demote=true returns bucket 0 to the back of the index.
        alloc.AbortEviction(std::move(p0));

        // Freeing bucket 1 drops its utilization to 0% (< 50%) and adds it to
        // the sparse index.
        alloc.Free("full_then_free", *b1);

        // AbortEviction(demote=true) must rotate past the rejected bucket:
        // bucket 0 is picked first, demoted to back, then bucket 1 is picked.
        auto first = alloc.PrepareEvictionForLowUtilization(0.5);
        ASSERT_EQ(first.bucket_id(), sparse_on_seal_id);
        alloc.AbortEviction(std::move(first));

        auto second = alloc.PrepareEvictionForLowUtilization(0.5);
        ASSERT_EQ(second.bucket_id(), b1->shard_idx);
        // Evict bucket 1; bucket 0 remains and is persisted for recovery check.
        ASSERT_TRUE(alloc.CommitEviction(std::move(second)));
        (void)alloc.FlushDirtyMetadata();
    }

    // Recovery must re-index recovered sparse sealed buckets (bucket 0).
    ImmutableBucketAllocator recovered;
    ASSERT_TRUE(recovered.Init(config));
    auto recovered_sparse = recovered.PrepareEvictionForLowUtilization(0.5);
    ASSERT_EQ(recovered_sparse.bucket_id(), sparse_on_seal_id);
    ASSERT_TRUE(recovered.CommitEviction(std::move(recovered_sparse)));
    // Once the last sparse bucket is evicted, empty index returns immediately.
    EXPECT_LT(recovered.PrepareEvictionForLowUtilization(0.5).bucket_id(), 0);
}

namespace {

class BarrierDeleteAdapter : public PosixFsAdapter {
   public:
    explicit BarrierDeleteAdapter(size_t target_concurrent)
        : target_concurrent_(target_concurrent) {}

    tl::expected<void, ErrorCode> DeleteFile(const std::string& path) override {
        ++calls_;
        if (path == blocked_path_) {
            return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
        }
        if (wait_for_barrier_ && path.ends_with(".data")) {
            std::unique_lock<std::mutex> lock(mu_);
            ++active_;
            max_active_ = std::max(max_active_, active_);
            if (active_ >= target_concurrent_) {
                barrier_reached_ = true;
                cv_.notify_all();
            } else {
                cv_.wait_for(lock, std::chrono::seconds(5),
                             [this] { return barrier_reached_; });
            }
            --active_;
        }
        return PosixFsAdapter::DeleteFile(path);
    }

    void DisableBarrier() {
        std::lock_guard<std::mutex> lock(mu_);
        wait_for_barrier_ = false;
        barrier_reached_ = true;
        cv_.notify_all();
    }

    void SetBlockedPath(std::string path) {
        std::lock_guard<std::mutex> lock(mu_);
        blocked_path_ = std::move(path);
    }

    size_t max_active() const {
        std::lock_guard<std::mutex> lock(mu_);
        return max_active_;
    }

    size_t calls() const { return calls_.load(); }

   private:
    size_t target_concurrent_;
    mutable std::mutex mu_;
    std::condition_variable cv_;
    bool wait_for_barrier_ = true;
    bool barrier_reached_ = false;
    size_t active_ = 0;
    size_t max_active_ = 0;
    std::string blocked_path_;
    std::atomic<size_t> calls_{0};
};

}  // namespace

TEST(ImmutableBucketAllocatorTest,
     AsyncDeleteWorkersDeleteConcurrentlyAndRespectEffectiveWatermark) {
    TempDir tmp("bucket_async_delete_concurrent");
    auto config = MakeEvictionConfig(tmp.path(), kAlignment, 6);
    config.bucket_delete_concurrency = 4;
    config.eviction_high_watermark = 0.5;
    config.eviction_low_watermark = 0.25;

    ImmutableBucketAllocator alloc;
    ASSERT_TRUE(alloc.Init(config));
    auto adapter = std::make_unique<BarrierDeleteAdapter>(2);
    ASSERT_TRUE(adapter->Init(tmp.path()));
    auto* io = adapter.get();
    ImmutableBucketAllocatorTestPeer::SetAdapter(alloc, std::move(adapter));

    std::vector<DistributedFSDescriptor> descs;
    for (int i = 0; i < 4; ++i) {
        auto desc = alloc.Allocate("k" + std::to_string(i), 100);
        ASSERT_TRUE(desc);
        ASSERT_TRUE(alloc.MarkCommitted("k" + std::to_string(i), *desc));
        descs.push_back(*desc);
    }
    EXPECT_EQ(alloc.GetUsedBytes(), 4 * kAlignment);

    // Enqueue 2 bucket deletes; BarrierDeleteAdapter requires both workers to
    // run DeleteFile concurrently on different bucket stripes to pass.
    // Meanwhile effective watermark drops to 2/6 <= 0.25 + epsilon? Wait: 2/6
    // = 0.33 > 0.25, then 3rd drops effective usage to 1/6 <= 0.25, stopping
    // over-eviction!
    for (int i = 0; i < 3; ++i) {
        auto pending = alloc.PrepareEviction();
        ASSERT_FALSE(pending.Empty());
        auto logical = alloc.CommitEvictionLogical(std::move(pending));
        ASSERT_TRUE(logical);
        ASSERT_TRUE(alloc.EnqueueDeleteEvictedBucket(std::move(*logical)));
    }
    // Effective usage is now 1/6 (below low watermark 0.25), so PrepareEviction
    // stops even while async deletes are still finishing.
    EXPECT_TRUE(alloc.PrepareEviction().Empty());

    ImmutableBucketAllocatorTestPeer::WaitForAsyncDeletes(alloc);
    EXPECT_GE(io->max_active(), 2u);
    EXPECT_EQ(alloc.GetUsedBytes(), kAlignment);
    EXPECT_EQ(alloc.GetBucketCount(), 1u);
}

TEST(ImmutableBucketAllocatorTest,
     AsyncDeleteFailureBacksOffAndRetireStopsSafely) {
    TempDir tmp("bucket_async_delete_fail_retire");
    auto config = MakeEvictionConfig(tmp.path(), kAlignment, 4);
    config.bucket_delete_concurrency = 2;

    ImmutableBucketAllocator alloc;
    ASSERT_TRUE(alloc.Init(config));
    auto adapter = std::make_unique<BarrierDeleteAdapter>(2);
    ASSERT_TRUE(adapter->Init(tmp.path()));
    adapter->DisableBarrier();
    auto* io = adapter.get();
    ImmutableBucketAllocatorTestPeer::SetAdapter(alloc, std::move(adapter));

    auto d0 = alloc.Allocate("k0", 100);
    auto d1 = alloc.Allocate("k1", 100);
    auto d2 = alloc.Allocate("k2", 100);
    ASSERT_TRUE(d0 && d1 && d2);
    ASSERT_TRUE(alloc.MarkCommitted("k0", *d0));
    ASSERT_TRUE(alloc.MarkCommitted("k1", *d1));
    ASSERT_TRUE(alloc.MarkCommitted("k2", *d2));

    // Failing async delete records failure backoff and releases in-flight
    // accounting so RetryFailedEvictions can retry later.
    io->SetBlockedPath(d0->file_path);
    auto l0 = alloc.CommitEvictionLogical(alloc.PrepareEvictionForAllocationFailure());
    ASSERT_TRUE(l0);
    ASSERT_TRUE(alloc.EnqueueDeleteEvictedBucket(std::move(*l0)));
    ImmutableBucketAllocatorTestPeer::WaitForAsyncDeletes(alloc);
    EXPECT_EQ(ImmutableBucketAllocatorTestPeer::RetryState(alloc, d0->shard_idx).first, 1);
    EXPECT_EQ(alloc.GetUsedBytes(), 3 * kAlignment);
    // Single async failure brakes further regular eviction, while forced
    // eviction tolerates one bad bucket.
    EXPECT_TRUE(alloc.PrepareEviction().Empty());
    auto forced = alloc.PrepareEvictionForAllocationFailure();
    EXPECT_EQ(forced.bucket_id(), d1->shard_idx);
    alloc.AbortEviction(std::move(forced));

    io->SetBlockedPath({});
    ImmutableBucketAllocatorTestPeer::ExpireDeletions(alloc);
    EXPECT_EQ(alloc.RetryFailedEvictions(), 1u);
    EXPECT_EQ(alloc.GetUsedBytes(), 2 * kAlignment);

    // Enqueue a delete then immediately retire; workers must drain/stop cleanly
    // and never touch files after RetireAndCreateReplacementAllocator returns.
    auto l1 = alloc.CommitEvictionLogical(alloc.PrepareEvictionForAllocationFailure());
    ASSERT_TRUE(l1);
    auto stale_token =
        ImmutableBucketAllocatorTestPeer::DeletionToken(alloc, d2->shard_idx);
    ASSERT_TRUE(alloc.EnqueueDeleteEvictedBucket(std::move(*l1)));
    auto replacement = alloc.RetireAndCreateReplacementAllocator();
    const size_t calls_after_retire = io->calls();
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    EXPECT_EQ(io->calls(), calls_after_retire);
    EXPECT_EQ(alloc.GetUsedBytes(), 0u);
    EXPECT_FALSE(alloc.EnqueueDeleteEvictedBucket(std::move(stale_token)));
}

namespace {

class GatedDeleteAdapter : public PosixFsAdapter {
   public:
    tl::expected<void, ErrorCode> DeleteFile(const std::string& path) override {
        if (path.ends_with(".data")) {
            std::unique_lock<std::mutex> lock(mu_);
            ++entered_;
            cv_.notify_all();
            cv_.wait(lock, [this] { return !paused_; });
        }
        return PosixFsAdapter::DeleteFile(path);
    }

    void WaitUntilEntered(size_t count) {
        std::unique_lock<std::mutex> lock(mu_);
        cv_.wait(lock, [this, count] { return entered_ >= count; });
    }

    void ReleaseDeletes() {
        std::lock_guard<std::mutex> lock(mu_);
        paused_ = false;
        cv_.notify_all();
    }

   private:
    std::mutex mu_;
    std::condition_variable cv_;
    bool paused_ = true;
    size_t entered_ = 0;
};

}  // namespace

TEST(ImmutableBucketAllocatorTest,
     WaitForAnyAsyncDeleteCompletionAndBackpressureWait) {
    TempDir tmp("bucket_async_wait_bp");
    auto config = MakeEvictionConfig(tmp.path(), kAlignment, 20);
    config.bucket_delete_concurrency = 1;
    config.eviction_high_watermark = 0.5;
    config.eviction_low_watermark = 0.05;

    ImmutableBucketAllocator alloc;
    ASSERT_TRUE(alloc.Init(config));
    auto adapter = std::make_unique<GatedDeleteAdapter>();
    ASSERT_TRUE(adapter->Init(tmp.path()));
    auto* io = adapter.get();
    ImmutableBucketAllocatorTestPeer::SetAdapter(alloc, std::move(adapter));

    // Nothing in flight returns false immediately.
    EXPECT_FALSE(
        alloc.WaitForAnyAsyncDeleteCompletion(std::chrono::milliseconds(50)));

    for (int i = 0; i < 18; ++i) {
        auto desc = alloc.Allocate("k" + std::to_string(i), 100);
        ASSERT_TRUE(desc);
        ASSERT_TRUE(alloc.MarkCommitted("k" + std::to_string(i), *desc));
    }

    // Saturate the async in-flight window (max(1 * 2, 16) = 16) while paused.
    for (int i = 0; i < 16; ++i) {
        auto pending = alloc.PrepareEviction();
        ASSERT_FALSE(pending.Empty());
        auto logical = alloc.CommitEvictionLogical(std::move(pending));
        ASSERT_TRUE(logical);
        ASSERT_TRUE(alloc.EnqueueDeleteEvictedBucket(std::move(*logical)));
    }
    io->WaitUntilEntered(1);
    EXPECT_FALSE(
        alloc.WaitForAnyAsyncDeleteCompletion(std::chrono::milliseconds(20)));

    // 17th PrepareEviction waits for an in-flight slot instead of returning
    // empty prematurely; WaitForAnyAsyncDeleteCompletion also wakes up on
    // physical deletion.
    auto next_prepare = std::async(std::launch::async,
                                   [&] { return alloc.PrepareEviction(); });
    auto completion_waiter = std::async(std::launch::async, [&] {
        return alloc.WaitForAnyAsyncDeleteCompletion(
            std::chrono::milliseconds(2000));
    });
    EXPECT_EQ(next_prepare.wait_for(std::chrono::milliseconds(20)),
              std::future_status::timeout);

    io->ReleaseDeletes();
    EXPECT_TRUE(completion_waiter.get());
    auto prepared = next_prepare.get();
    EXPECT_FALSE(prepared.Empty());
    alloc.AbortEviction(std::move(prepared));

    // Enqueue one more and confirm WaitForAnyAsyncDeleteCompletion wakes up.
    auto last_logical = alloc.CommitEvictionLogical(alloc.PrepareEviction());
    ASSERT_TRUE(last_logical);
    ASSERT_TRUE(alloc.EnqueueDeleteEvictedBucket(std::move(*last_logical)));
    ImmutableBucketAllocatorTestPeer::WaitForAsyncDeletes(alloc);
    EXPECT_EQ(alloc.GetBucketCount(), 1u);
}


TEST(ImmutableBucketAllocatorTest,
     ConcurrentFlushDirtyMetadataNeverLosesMarkCommittedOrFree) {
    TempDir tmp("bucket_concurrent_flush_dirty");
    auto config = MakeBucketConfig(tmp.path(), 64 * kAlignment, 16);
    config.bucket_recovery_enabled = true;
    config.ready_bucket_target = 0;

    constexpr int kKeys = 400;
    std::vector<std::pair<std::string, DistributedFSDescriptor>> entries;
    std::unordered_set<std::string> expected_committed;
    {
        ImmutableBucketAllocator alloc;
        ASSERT_TRUE(alloc.Init(config));

        entries.reserve(kKeys);
        for (int i = 0; i < kKeys; ++i) {
            std::string key = (i % 2 == 0)
                                  ? ("cf_" + std::to_string(i))
                                  : ("concurrent_flush_long_key_" +
                                     std::to_string(i));
            auto desc = alloc.Allocate(key, 128);
            ASSERT_TRUE(desc.has_value()) << i;
            entries.emplace_back(std::move(key), *desc);
        }
        // Seal bucket 0 while entries are still PENDING.
        ASSERT_TRUE(
            RollOverActiveBucket(alloc, "seal_trigger_filler", 64 * kAlignment)
                .has_value());

        std::atomic<bool> stop_flush{false};
        std::vector<std::thread> flushers;
        for (int t = 0; t < 2; ++t) {
            flushers.emplace_back([&] {
                while (!stop_flush.load(std::memory_order_acquire)) {
                    (void)alloc.FlushDirtyMetadata();
                    std::this_thread::yield();
                }
            });
        }

        // Concurrently transition half to COMMITTED and half to TOMBSTONE
        // while FlushDirtyMetadata runs in parallel.
        std::vector<std::thread> mutators;
        for (int t = 0; t < 4; ++t) {
            mutators.emplace_back([&, t] {
                for (int i = t; i < kKeys; i += 4) {
                    if (i % 3 == 0) {
                        alloc.Free(entries[i].first, entries[i].second);
                    } else {
                        EXPECT_TRUE(alloc.MarkCommitted(entries[i].first,
                                                        entries[i].second));
                    }
                }
            });
        }
        for (auto& m : mutators) m.join();
        stop_flush.store(true, std::memory_order_release);
        for (auto& f : flushers) f.join();

        (void)alloc.FlushDirtyMetadata();

        for (int i = 0; i < kKeys; ++i) {
            if (i % 3 != 0) expected_committed.insert(entries[i].first);
        }
    }

    // Recovery must observe every COMMITTED entry and zero freed ones.
    ImmutableBucketAllocator recovered;
    ASSERT_TRUE(recovered.Init(config));
    auto replicas = recovered.TakeRecoveredReplicas();
    std::unordered_set<std::string> recovered_keys;
    for (const auto& r : replicas) {
        recovered_keys.insert(r.key);
    }
    EXPECT_EQ(recovered_keys, expected_committed);
}

TEST(ImmutableBucketAllocatorTest,
     HighConcurrencyReadWriteRolloverFlushAndEviction) {
    TempDir tmp("bucket_high_concurrency_stress");
    auto config = MakeBucketConfig(tmp.path(), 8 * kAlignment, 12);
    config.ready_bucket_target = 2;
    config.bucket_create_concurrency = 2;
    config.bucket_delete_concurrency = 2;
    config.bucket_recovery_enabled = true;
    config.eviction_enabled = true;
    config.eviction_high_watermark = 0.5;
    config.eviction_low_watermark = 0.25;
    config.low_utilization_threshold = 0.5;
    config.bucket_allocation_timeout_ms = 2000;

    ImmutableBucketAllocator alloc;
    ASSERT_TRUE(alloc.Init(config));

    constexpr size_t kSlots = 64;
    struct Slot {
        std::mutex mu;
        std::string key;
        DistributedFSDescriptor desc;
        bool valid = false;
    };
    std::vector<Slot> slots(kSlots);

    std::atomic<bool> stop{false};
    std::atomic<uint64_t> seq{0};
    std::atomic<size_t> alloc_successes{0};
    std::atomic<size_t> evict_commits{0};

    std::vector<std::thread> workers;
    // Writers: batch allocate (mix of short SSO & long heap keys, plus
    // occasional duplicate-key / rollback-inducing batches), MarkCommitted, Free.
    for (int w = 0; w < 4; ++w) {
        workers.emplace_back([&, w] {
            while (!stop.load(std::memory_order_acquire)) {
                const uint64_t batch_id = seq.fetch_add(1, std::memory_order_relaxed);
                std::vector<BatchAllocateRequest> reqs;
                reqs.reserve(3);
                for (int k = 0; k < 3; ++k) {
                    const uint64_t id = batch_id * 3 + static_cast<uint64_t>(k);
                    std::string key =
                        ((id & 1u) == 0)
                            ? ("s" + std::to_string(id))
                            : ("stress_long_heap_key_" + std::to_string(w) +
                               "_" + std::to_string(id));
                    reqs.push_back({std::move(key), 100 + (id % 512)});
                }
                auto results = alloc.BatchAllocate(reqs);
                for (size_t i = 0; i < results.size(); ++i) {
                    if (!results[i].success) continue;
                    alloc_successes.fetch_add(1, std::memory_order_relaxed);
                    const size_t slot_idx =
                        (batch_id * 3 + i + static_cast<uint64_t>(w) * 17) %
                        kSlots;
                    // Commit most entries; leave a few to be freed while PENDING.
                    if ((batch_id + i) % 7 != 0) {
                        (void)alloc.MarkCommitted(results[i].key,
                                                  results[i].descriptor);
                    }
                    std::optional<std::pair<std::string, DistributedFSDescriptor>>
                        replaced;
                    {
                        std::lock_guard<std::mutex> lk(slots[slot_idx].mu);
                        if (slots[slot_idx].valid) {
                            replaced = std::make_pair(slots[slot_idx].key,
                                                      slots[slot_idx].desc);
                        }
                        slots[slot_idx].key = results[i].key;
                        slots[slot_idx].desc = results[i].descriptor;
                        slots[slot_idx].valid = true;
                    }
                    if (replaced) {
                        alloc.Free(replaced->first, replaced->second);
                    }
                }
            }
        });
    }

    // Readers: hot UpdateAccess, GetBucketIdForKey, GetUsedBytes, GetBucketCount.
    for (int r = 0; r < 4; ++r) {
        workers.emplace_back([&, r] {
            size_t idx = static_cast<size_t>(r) * 7;
            while (!stop.load(std::memory_order_acquire)) {
                idx = (idx + 1) % kSlots;
                std::string key;
                DistributedFSDescriptor desc;
                bool valid = false;
                {
                    std::lock_guard<std::mutex> lk(slots[idx].mu);
                    if (slots[idx].valid) {
                        key = slots[idx].key;
                        desc = slots[idx].desc;
                        valid = true;
                    }
                }
                if (valid) {
                    alloc.UpdateAccess(key, desc);
                    (void)alloc.GetBucketIdForKey(key);
                    (void)alloc.HasBucket(desc.shard_idx);
                    (void)alloc.IsBucketEvicting(desc.shard_idx);
                }
                (void)alloc.GetUsedBytes();
                (void)alloc.GetBucketCount();
                (void)alloc.GetBucketIdSnapshot();
            }
        });
    }

    // Maintenance: FlushDirtyMetadata + Eviction (prepare, abort, commit, async delete).
    workers.emplace_back([&] {
        uint64_t round = 0;
        while (!stop.load(std::memory_order_acquire)) {
            (void)alloc.FlushDirtyMetadata();
            auto pending =
                (++round % 5 == 0)
                    ? alloc.PrepareEvictionForLowUtilization(0.5)
                    : alloc.PrepareEviction();
            if (!pending.Empty()) {
                if (round % 4 == 0) {
                    alloc.AbortEviction(std::move(pending));
                } else {
                    auto logical =
                        alloc.CommitEvictionLogical(std::move(pending));
                    if (logical) {
                        evict_commits.fetch_add(1, std::memory_order_relaxed);
                        (void)alloc.EnqueueDeleteEvictedBucket(
                            std::move(*logical));
                    }
                }
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
    });

    std::this_thread::sleep_for(std::chrono::milliseconds(300));
    stop.store(true, std::memory_order_release);
    for (auto& w : workers) w.join();

    ImmutableBucketAllocatorTestPeer::WaitForAsyncDeletes(alloc);
    (void)alloc.FlushDirtyMetadata();

    EXPECT_GT(alloc_successes.load(), 0u);
    EXPECT_GT(evict_commits.load(), 0u);

    // Free any remaining tracked slots cleanly and verify no stale index keys.
    for (auto& slot : slots) {
        std::lock_guard<std::mutex> lk(slot.mu);
        if (slot.valid) {
            alloc.Free(slot.key, slot.desc);
            EXPECT_FALSE(alloc.GetBucketIdForKey(slot.key).has_value());
            slot.valid = false;
        }
    }
}

TEST(ImmutableBucketAllocatorTest, HighConcurrencyOperationsWithRetirement) {
    TempDir tmp("bucket_high_concurrency_retire");
    auto config = MakeBucketConfig(tmp.path(), 4 * kAlignment, 10);
    config.ready_bucket_target = 2;
    config.bucket_create_concurrency = 2;
    config.bucket_delete_concurrency = 2;
    config.bucket_recovery_enabled = true;
    config.eviction_enabled = true;
    config.eviction_high_watermark = 0.5;
    config.eviction_low_watermark = 0.25;
    config.bucket_allocation_timeout_ms = 500;

    ImmutableBucketAllocator alloc;
    ASSERT_TRUE(alloc.Init(config));

    std::atomic<bool> stop{false};
    std::atomic<uint64_t> seq{0};
    std::vector<std::thread> workers;

    for (int w = 0; w < 4; ++w) {
        workers.emplace_back([&, w] {
            while (!stop.load(std::memory_order_acquire)) {
                const uint64_t id = seq.fetch_add(1, std::memory_order_relaxed);
                std::string k = "retire_stress_" + std::to_string(w) + "_" +
                                std::to_string(id);
                auto res = alloc.BatchAllocate({{k, 256}});
                if (!res.empty() && res[0].success) {
                    (void)alloc.MarkCommitted(k, res[0].descriptor);
                    alloc.UpdateAccess(k, res[0].descriptor);
                    if (id % 2 == 0) {
                        alloc.Free(k, res[0].descriptor);
                    }
                }
            }
        });
    }

    workers.emplace_back([&] {
        while (!stop.load(std::memory_order_acquire)) {
            (void)alloc.FlushDirtyMetadata();
            auto pending = alloc.PrepareEviction();
            if (!pending.Empty()) {
                auto logical = alloc.CommitEvictionLogical(std::move(pending));
                if (logical) {
                    (void)alloc.EnqueueDeleteEvictedBucket(
                        std::move(*logical));
                }
            }
        }
    });

    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    auto replacement = alloc.RetireAndCreateReplacementAllocator();
    stop.store(true, std::memory_order_release);
    for (auto& w : workers) w.join();

    ASSERT_NE(replacement, nullptr);
    EXPECT_FALSE(alloc.IsInitialized());
    EXPECT_EQ(alloc.GetUsedBytes(), 0u);
    EXPECT_EQ(alloc.GetBucketCount(), 0u);

    TempDir tmp2("bucket_high_concurrency_retire_replacement");
    auto config2 = config;
    config2.fsdir = tmp2.path();
    ASSERT_TRUE(replacement->Init(config2));
    auto desc = replacement->Allocate("after_retire", 256);
    ASSERT_TRUE(desc.has_value()) << toString(desc.error());
    EXPECT_TRUE(replacement->MarkCommitted("after_retire", *desc));
}

TEST(ImmutableBucketAllocatorTest,
     ConcurrentSameKeyBatchAllocateAcrossRolloversMaintainsSingleOwner) {
    TempDir tmp("bucket_concurrent_same_key_rollover");
    auto config = MakeBucketConfig(tmp.path(), 2 * kAlignment, 6);
    config.ready_bucket_target = 0;
    config.bucket_create_concurrency = 2;
    config.bucket_delete_concurrency = 0;
    config.bucket_recovery_enabled = true;
    config.eviction_enabled = true;
    config.eviction_high_watermark = 0.5;
    config.eviction_low_watermark = 0.1;
    config.bucket_allocation_timeout_ms = 5;

    ImmutableBucketAllocator alloc;
    ASSERT_TRUE(alloc.Init(config));

    constexpr size_t kKeyCount = 10;
    std::vector<std::string> keys;
    keys.reserve(kKeyCount);
    for (size_t i = 0; i < kKeyCount; ++i) {
        if (i % 2 == 0) {
            keys.push_back("ck_" + std::to_string(i));
        } else {
            keys.push_back("concurrent_rollover_long_key_" +
                           std::to_string(i));
        }
    }

    struct Slot {
        std::mutex mu;
        DistributedFSDescriptor desc;
        bool valid = false;
    };
    std::vector<Slot> slots(kKeyCount);

    std::atomic<bool> stop{false};
    std::atomic<uint64_t> round_seq{0};
    std::atomic<size_t> alloc_successes{0};
    std::atomic<size_t> evict_commits{0};

    std::vector<std::thread> workers;
    for (int w = 0; w < 4; ++w) {
        workers.emplace_back([&, w] {
            while (!stop.load(std::memory_order_acquire)) {
                const uint64_t round =
                    round_seq.fetch_add(1, std::memory_order_relaxed);
                // 3-key batches in 2-slot buckets force rollovers, partial
                // OBJECT_ALREADY_EXISTS outcomes, and mid-batch rollbacks.
                std::vector<BatchAllocateRequest> reqs;
                std::vector<size_t> batch_key_indices;
                reqs.reserve(3);
                batch_key_indices.reserve(3);
                const size_t base =
                    static_cast<size_t>(round * 3 + static_cast<uint64_t>(w)) %
                    kKeyCount;
                for (size_t k = 0; k < 3; ++k) {
                    const size_t key_idx = (base + k) % kKeyCount;
                    batch_key_indices.push_back(key_idx);
                    reqs.push_back({keys[key_idx], 128});
                }

                auto results = alloc.BatchAllocate(reqs);
                for (size_t i = 0; i < results.size(); ++i) {
                    const size_t key_idx = batch_key_indices[i];
                    if (!results[i].success) {
                        continue;
                    }
                    alloc_successes.fetch_add(1, std::memory_order_relaxed);
                    if ((round + i) % 4 == 0) {
                        // Exercise Free() of a PENDING entry.
                        alloc.Free(keys[key_idx], results[i].descriptor);
                        continue;
                    }
                    if (!alloc.MarkCommitted(keys[key_idx],
                                             results[i].descriptor)) {
                        alloc.Free(keys[key_idx], results[i].descriptor);
                        continue;
                    }
                    std::optional<DistributedFSDescriptor> stale;
                    {
                        std::lock_guard<std::mutex> lk(slots[key_idx].mu);
                        if (slots[key_idx].valid) {
                            stale = slots[key_idx].desc;
                        }
                        slots[key_idx].desc = results[i].descriptor;
                        slots[key_idx].valid = true;
                    }
                    if (stale) {
                        alloc.Free(keys[key_idx], *stale);
                    }
                    if ((round + i) % 3 == 0) {
                        std::optional<DistributedFSDescriptor> to_free;
                        {
                            std::lock_guard<std::mutex> lk(slots[key_idx].mu);
                            if (slots[key_idx].valid &&
                                slots[key_idx].desc.AllocationGeneration() ==
                                    results[i]
                                        .descriptor.AllocationGeneration()) {
                                to_free = slots[key_idx].desc;
                                slots[key_idx].valid = false;
                            }
                        }
                        if (to_free) {
                            alloc.Free(keys[key_idx], *to_free);
                        }
                    }
                }
            }
        });
    }

    workers.emplace_back([&] {
        while (!stop.load(std::memory_order_acquire)) {
            (void)alloc.FlushDirtyMetadata();
            auto pending = alloc.PrepareEviction();
            if (pending.bucket_id() >= 0 &&
                alloc.CommitEviction(std::move(pending))) {
                evict_commits.fetch_add(1, std::memory_order_relaxed);
            } else {
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
        }
    });

    std::this_thread::sleep_for(std::chrono::milliseconds(150));
    stop.store(true, std::memory_order_release);
    for (auto& w : workers) w.join();

    EXPECT_GT(alloc_successes.load(), 0u);
    EXPECT_GT(evict_commits.load(), 0u);

    // Every contended key may be live in at most one bucket, and no bucket
    // may be left with stuck PENDING entries from a lost cross-bucket race.
    const auto audit =
        ImmutableBucketAllocatorTestPeer::AuditLiveKeysAndPending(alloc);
    EXPECT_TRUE(audit.non_zero_pending_buckets.empty());
    for (const auto& [key, bucket_ids] : audit.live_buckets) {
        EXPECT_EQ(bucket_ids.size(), 1u) << "key=" << key;
        if (!bucket_ids.empty()) {
            EXPECT_EQ(alloc.GetBucketIdForKey(key), bucket_ids.front())
                << "key=" << key;
        }
    }

    // Every sealed bucket must be selectable and evictable (pending_entries == 0).
    // Check `bucket_id() < 0` rather than `Empty()` because a bucket whose
    // entries were all freed has 0 live candidates while still needing eviction.
    size_t drained_sealed = 0;
    for (size_t attempt = 0; attempt < 32; ++attempt) {
        auto pending = alloc.PrepareEvictionForAllocationFailure();
        if (pending.bucket_id() < 0) break;
        ASSERT_TRUE(alloc.CommitEviction(std::move(pending)));
        ++drained_sealed;
    }
    EXPECT_GE(drained_sealed, audit.sealed_bucket_count);
    EXPECT_LE(alloc.GetBucketCount(), 1u);

    // Free any remaining live entries and confirm key_index_ is completely clean.
    for (size_t i = 0; i < kKeyCount; ++i) {
        std::optional<DistributedFSDescriptor> rem;
        {
            std::lock_guard<std::mutex> lk(slots[i].mu);
            if (slots[i].valid) {
                rem = slots[i].desc;
                slots[i].valid = false;
            }
        }
        if (rem) {
            alloc.Free(keys[i], *rem);
        }
        EXPECT_FALSE(alloc.GetBucketIdForKey(keys[i]).has_value())
            << "key=" << keys[i];
    }
}

TEST(ImmutableBucketAllocatorTest,
     BatchScopeKeepsFreeImmediateAndAggregatesSparseTracking) {
    TempDir tmp("bucket_batch_maintenance");
    auto config = MakeBucketConfig(tmp.path(), 8 * kAlignment, 8);
    config.bucket_recovery_enabled = false;
    config.low_utilization_threshold = 0.5;
    ImmutableBucketAllocator alloc;
    ASSERT_TRUE(alloc.Init(config));
    std::vector<BatchAllocateRequest> requests;
    for (int i = 0; i < 8; ++i)
        requests.push_back({"batch_" + std::to_string(i), 128});
    auto entries = alloc.BatchAllocate(requests);
    for (size_t i = 0; i < entries.size(); ++i) {
        ASSERT_TRUE(entries[i].success);
        ASSERT_TRUE(
            alloc.MarkCommitted(requests[i].key, entries[i].descriptor));
    }
    auto next = alloc.Allocate("next", 128);
    ASSERT_TRUE(next);
    const auto id = entries.front().descriptor.shard_idx;
    ASSERT_FALSE(ImmutableBucketAllocatorTestPeer::IsSparse(alloc, id));
    {
        ImmutableBucketAllocator::BatchScope scope(&alloc);
        for (size_t i = 0; i < 6; ++i) {
            alloc.Free(requests[i].key, entries[i].descriptor);
            EXPECT_FALSE(alloc.GetBucketIdForKey(requests[i].key));
        }
        EXPECT_EQ(ImmutableBucketAllocatorTestPeer::BatchSizes(scope),
                  (std::tuple<size_t, size_t, size_t>{1, 0, 1}));
        EXPECT_FALSE(ImmutableBucketAllocatorTestPeer::IsSparse(alloc, id));
        scope.Flush();
        EXPECT_TRUE(ImmutableBucketAllocatorTestPeer::IsSparse(alloc, id));
        EXPECT_TRUE(
            alloc.MarkCommitted(requests[7].key, entries[7].descriptor));
    }
    auto bucket = ImmutableBucketAllocatorTestPeer::Bucket(alloc, id);
    ASSERT_NE(bucket, nullptr);
    EXPECT_EQ(bucket->pending_entries.load(), 0u);
    EXPECT_EQ(bucket->live_bytes.load(), 2 * kAlignment);
}

TEST(ImmutableBucketAllocatorTest,
     BatchAccessFallsBackFromStaleRepresentativeAndOwnsKeys) {
    TempDir tmp("bucket_batch_access");
    auto config = MakeBucketConfig(tmp.path(), kAlignment, 8);
    config.bucket_recovery_enabled = false;
    ImmutableBucketAllocator alloc;
    ASSERT_TRUE(alloc.Init(config));
    auto entry = alloc.Allocate("long_owned_access_key", 128);
    ASSERT_TRUE(entry);
    ASSERT_TRUE(alloc.MarkCommitted("long_owned_access_key", *entry));
    ASSERT_TRUE(alloc.Allocate("next", 128));
    auto bucket =
        ImmutableBucketAllocatorTestPeer::Bucket(alloc, entry->shard_idx);
    ASSERT_NE(bucket, nullptr);
    bucket->last_access_ns.store(0);
    bucket->last_lru_touch_ns.store(0);
    auto stale = *entry;
    stale.offset += kAlignment;
    {
        ImmutableBucketAllocator::BatchScope scope(&alloc);
        alloc.UpdateAccess("missing", stale);
        alloc.UpdateAccess(std::string("long_owned_access_key"), *entry);
        EXPECT_EQ(bucket->last_access_ns.load(), 0);
        scope.Flush();
        EXPECT_GT(bucket->last_access_ns.load(), 0);
    }
}

TEST(ImmutableBucketAllocatorTest,
     BatchScopeRejectsDetachedAndRetiredCachedBuckets) {
    TempDir tmp("bucket_batch_detached");
    auto config = MakeBucketConfig(tmp.path(), 8 * kAlignment, 8);
    config.bucket_recovery_enabled = false;
    ImmutableBucketAllocator alloc;
    ASSERT_TRUE(alloc.Init(config));
    auto old = alloc.Allocate("old", 128);
    ASSERT_TRUE(old);
    {
        ImmutableBucketAllocator::BatchScope scope(&alloc);
        ASSERT_TRUE(alloc.MarkCommitted("old", *old));
        auto pinned =
            ImmutableBucketAllocatorTestPeer::Bucket(alloc, old->shard_idx);
        alloc.Free("old", *old);
        std::filesystem::remove(BucketDataFile(tmp, old->shard_idx));
        ASSERT_TRUE(alloc.DiscardMissingBucketIfEmpty(old->shard_idx));
        ASSERT_TRUE(pinned->detached.load());
        EXPECT_FALSE(alloc.MarkCommitted("old", *old));
        auto fresh = alloc.Allocate("old", 128);
        ASSERT_TRUE(fresh);
        EXPECT_NE(fresh->shard_idx, old->shard_idx);
        EXPECT_TRUE(alloc.MarkCommitted("old", *fresh));
        alloc.Free("old", *old);
        EXPECT_EQ(alloc.GetBucketIdForKey("old"), fresh->shard_idx);
        auto retired = alloc.RetireAndCreateReplacementAllocator();
        EXPECT_FALSE(alloc.MarkCommitted("old", *fresh));
        scope.Flush();
        EXPECT_EQ(alloc.GetBucketCount(), 0u);
    }
}

TEST(ImmutableBucketAllocatorTest, FreeDefersIndexRehashUntilMaintenance) {
    TempDir tmp("bucket_deferred_shrink");
    auto config = MakeBucketConfig(tmp.path(), 8 * kAlignment, 8);
    config.bucket_recovery_enabled = false;
    ImmutableBucketAllocator alloc;
    ASSERT_TRUE(alloc.Init(config));
    auto entry = alloc.Allocate("shrink", 128);
    ASSERT_TRUE(entry);
    const auto capacity =
        ImmutableBucketAllocatorTestPeer::IndexCapacity(alloc, "shrink", 8192);
    alloc.Free("shrink", *entry);
    EXPECT_FALSE(alloc.GetBucketIdForKey("shrink"));
    EXPECT_EQ(ImmutableBucketAllocatorTestPeer::IndexCapacity(alloc, "shrink"),
              capacity);
    alloc.MaintainKeyIndex();
    EXPECT_LT(ImmutableBucketAllocatorTestPeer::IndexCapacity(alloc, "shrink"),
              capacity);
}

TEST(ImmutableBucketAllocatorTest,
     EvictionBudgetMakesProgressAndForcedScanFindsVictim) {
    TempDir tmp("bucket_eviction_budget");
    auto config = MakeBucketConfig(tmp.path(), kAlignment, 320);
    config.bucket_recovery_enabled = false;
    config.eviction_enabled = true;
    ImmutableBucketAllocator alloc;
    ASSERT_TRUE(alloc.Init(config));
    for (int i = 0; i < 300; ++i)
        ASSERT_TRUE(alloc.Allocate("pending_" + std::to_string(i), 128));
    auto victim = alloc.Allocate("victim", 128);
    ASSERT_TRUE(victim);
    ASSERT_TRUE(alloc.MarkCommitted("victim", *victim));
    ASSERT_TRUE(alloc.Allocate("active", 128));
    EXPECT_TRUE(alloc.PrepareEviction().Empty());
    auto pending = alloc.PrepareEviction();
    ASSERT_FALSE(pending.Empty());
    EXPECT_EQ(pending.bucket_id(), victim->shard_idx);
    alloc.AbortEviction(std::move(pending));
    auto forced = alloc.PrepareEvictionForAllocationFailure();
    ASSERT_FALSE(forced.Empty());
    EXPECT_EQ(forced.bucket_id(), victim->shard_idx);
    alloc.AbortEviction(std::move(forced));
}

TEST(ImmutableBucketAllocatorTest, BatchCheckpointBoundsRequestState) {
    TempDir tmp("bucket_batch_bounded");
    auto config = MakeBucketConfig(tmp.path(), kAlignment, 160);
    config.bucket_recovery_enabled = false;
    ImmutableBucketAllocator alloc;
    ASSERT_TRUE(alloc.Init(config));
    ImmutableBucketAllocator::BatchScope scope(&alloc);
    for (int i = 0; i < 140; ++i) {
        auto key = "bounded_" + std::to_string(i);
        auto entry = alloc.Allocate(key, 128);
        ASSERT_TRUE(entry);
        ASSERT_TRUE(alloc.MarkCommitted(key, *entry));
        scope.Checkpoint();
        EXPECT_LT(
            std::get<0>(ImmutableBucketAllocatorTestPeer::BatchSizes(scope)),
            128u);
    }
}

TEST(ImmutableBucketAllocatorTest,
     NestedBatchScopesKeepAllocatorIdentitiesSeparate) {
    TempDir first_dir("bucket_scope_first");
    TempDir second_dir("bucket_scope_second");
    auto first_config = MakeBucketConfig(first_dir.path(), 8 * kAlignment, 8);
    auto second_config = MakeBucketConfig(second_dir.path(), 8 * kAlignment, 8);
    first_config.bucket_recovery_enabled = false;
    second_config.bucket_recovery_enabled = false;
    first_config.low_utilization_threshold = 0.5;
    second_config.low_utilization_threshold = 0.5;
    ImmutableBucketAllocator first, second;
    ASSERT_TRUE(first.Init(first_config));
    ASSERT_TRUE(second.Init(second_config));
    auto a = first.Allocate("same_key", 128);
    auto b = second.Allocate("same_key", 128);
    ASSERT_TRUE(a);
    ASSERT_TRUE(b);
    ASSERT_EQ(a->shard_idx, b->shard_idx);
    ASSERT_TRUE(first.Allocate("seal", 8 * kAlignment));
    ASSERT_TRUE(second.Allocate("seal", 8 * kAlignment));
    ImmutableBucketAllocator::BatchScope outer(&first);
    ASSERT_TRUE(first.MarkCommitted("same_key", *a));
    {
        ImmutableBucketAllocator::BatchScope inner(&second);
        ASSERT_TRUE(second.MarkCommitted("same_key", *b));
        second.Free("same_key", *b);
        EXPECT_FALSE(second.GetBucketIdForKey("same_key"));
        EXPECT_TRUE(first.GetBucketIdForKey("same_key"));
    }
    first.Free("same_key", *a);
    EXPECT_EQ(std::get<2>(ImmutableBucketAllocatorTestPeer::BatchSizes(outer)),
              1u);
    EXPECT_FALSE(first.GetBucketIdForKey("same_key"));
}

TEST(ImmutableBucketAllocatorTest,
     ConcurrentBatchScopesKeepCommitAndFreeConsistent) {
    TempDir tmp("bucket_concurrent_scopes");
    auto config = MakeBucketConfig(tmp.path(), 32 * kAlignment, 32);
    config.bucket_recovery_enabled = false;
    config.low_utilization_threshold = 0.5;
    ImmutableBucketAllocator alloc;
    ASSERT_TRUE(alloc.Init(config));
    std::atomic<int> failures{0};
    std::vector<std::thread> workers;
    for (int worker = 0; worker < 4; ++worker) {
        workers.emplace_back([&, worker] {
            ImmutableBucketAllocator::BatchScope scope(&alloc);
            for (int i = 0; i < 128; ++i) {
                const auto key =
                    "scope_" + std::to_string(worker) + "_" + std::to_string(i);
                auto entry = alloc.Allocate(key, 128);
                if (!entry) {
                    ++failures;
                    continue;
                }
                if (!alloc.MarkCommitted(key, *entry)) ++failures;
                alloc.UpdateAccess(key, *entry);
                alloc.Free(key, *entry);
                alloc.Free(key, *entry);
                if (alloc.GetBucketIdForKey(key)) ++failures;
                scope.Checkpoint();
            }
        });
    }
    for (auto& worker : workers) worker.join();
    EXPECT_EQ(failures.load(), 0);
    for (const auto id : alloc.GetBucketIdSnapshot()->bucket_ids) {
        auto bucket = ImmutableBucketAllocatorTestPeer::Bucket(alloc, id);
        ASSERT_NE(bucket, nullptr);
        EXPECT_EQ(bucket->pending_entries.load(), 0u);
        EXPECT_EQ(bucket->live_bytes.load(), 0u);
    }
}

}  // namespace mooncake::test
