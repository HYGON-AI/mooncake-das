#pragma once

#include <string>
#include <tuple>
#include <unordered_map>
#include <utility>
#include <vector>

#include "storage/distributed/immutable_bucket_allocator.h"

namespace mooncake::test {
class ImmutableBucketAllocatorTestPeer {
   public:
    using RetirementAllocation = ImmutableBucketAllocator::RetirementAllocation;
    using RetirementAllocationHook =
        ImmutableBucketAllocator::RetirementAllocationHook;

    static void SetRetirementAllocationHook(
        ImmutableBucketAllocator& allocator,
        const RetirementAllocationHook* hook) {
        allocator.retirement_allocation_hook_for_testing_.store(
            hook, std::memory_order_release);
    }

    static auto Bucket(ImmutableBucketAllocator& allocator, int64_t id) {
        return allocator.FindRequestBucket(id);
    }

    static bool HasSpaceLocked(ImmutableBucketAllocator& allocator,
                               const ImmutableBucketAllocator::BucketPtr& bucket,
                               uint64_t required) {
        return allocator.BucketHasSpaceLocked(*bucket, required);
    }

    static auto ReserveLocked(ImmutableBucketAllocator& allocator,
                              const ImmutableBucketAllocator::BucketPtr& bucket,
                              const std::string& key, uint64_t size) {
        return allocator.ReserveInBucketLocked(*bucket, key, size);
    }

    static void RollbackLocked(ImmutableBucketAllocator& allocator,
                               const ImmutableBucketAllocator::BucketPtr& bucket,
                               const std::string& key,
                               const DistributedFSDescriptor& descriptor) {
        allocator.UnreserveInBucketLocked(*bucket, key, descriptor);
    }

    static uint64_t NextGeneration(const ImmutableBucketAllocator& allocator) {
        return allocator.next_generation_.load();
    }

    static bool IsSparse(ImmutableBucketAllocator& allocator, int64_t id) {
        std::lock_guard<std::mutex> lock(allocator.lru_mutex_);
        return allocator.low_utilization_index_.contains(id);
    }

    static auto BatchSizes(const ImmutableBucketAllocator::BatchScope& scope) {
        return std::tuple{scope.buckets_.size(), scope.accesses_.size(),
                          scope.sparse_.size()};
    }

    static size_t IndexCapacity(ImmutableBucketAllocator& allocator,
                                const std::string& key, size_t reserve = 0) {
        auto& index = allocator.key_index_;
        auto& shard = index.shards_[index.ShardIndex(key)];
        std::unique_lock<std::shared_mutex> lock(shard.lock);
        if (reserve) shard.map.rehash(reserve);
        return shard.map.bucket_count();
    }

    static auto PoolWaitState(ImmutableBucketAllocator& allocator) {
        std::lock_guard<std::mutex> lock(allocator.pool_mutex_);
        return std::pair{allocator.waiting_allocators_,
                         allocator.bucket_creations_in_flight_};
    }

    static bool WaitForReadyBucket(ImmutableBucketAllocator& allocator) {
        std::unique_lock<std::mutex> lock(allocator.pool_mutex_);
        return allocator.bucket_pool_cv_.wait_for(
            lock, std::chrono::seconds(2),
            [&] { return !allocator.ready_bucket_ids_.empty(); });
    }

    static auto& DeletionMutex(ImmutableBucketAllocator& allocator) {
        return allocator.metadata_io_root_mutex_;
    }

    static void WaitForAsyncDeletes(ImmutableBucketAllocator& allocator) {
        allocator.WaitForPendingAsyncDeletes();
    }

    static void SetAdapter(ImmutableBucketAllocator& allocator,
                           std::unique_ptr<FileSystemAdapter> adapter) {
        allocator.fs_adapter_ = std::move(adapter);
    }

    static auto RetryState(ImmutableBucketAllocator& allocator, int64_t id) {
        ImmutableBucketAllocator::BucketPtr bucket;
        {
            std::shared_lock<std::shared_mutex> buckets_lock(
                allocator.buckets_mutex_);
            bucket = allocator.buckets_.at(id);
        }
        std::shared_lock<std::shared_mutex> bucket_lock(bucket->mutex);
        return std::pair{bucket->delete_failures, bucket->delete_retry_after};
    }

    static void PostponeRetry(ImmutableBucketAllocator& allocator, int64_t id) {
        ImmutableBucketAllocator::BucketPtr bucket;
        {
            std::shared_lock<std::shared_mutex> buckets_lock(
                allocator.buckets_mutex_);
            bucket = allocator.buckets_.at(id);
        }
        std::unique_lock<std::shared_mutex> bucket_lock(bucket->mutex);
        bucket->delete_retry_after =
            std::chrono::steady_clock::now() + std::chrono::hours(1);
    }

    static ImmutableBucketAllocator::EvictedBucket DeletionToken(
        ImmutableBucketAllocator& allocator, int64_t id) {
        std::shared_lock<std::shared_mutex> buckets_lock(
            allocator.buckets_mutex_);
        ImmutableBucketAllocator::EvictedBucket token;
        token.bucket_id_ = id;
        token.identity_ = allocator.buckets_.at(id);
        return token;
    }

    static void ExpireDeletions(ImmutableBucketAllocator& allocator) {
        std::vector<ImmutableBucketAllocator::BucketPtr> snapshot;
        {
            std::shared_lock<std::shared_mutex> buckets_lock(
                allocator.buckets_mutex_);
            snapshot.reserve(allocator.buckets_.size());
            for (const auto& [id, bucket] : allocator.buckets_) {
                (void)id;
                snapshot.push_back(bucket);
            }
        }
        for (const auto& bucket : snapshot) {
            if (!bucket->evicting.load(std::memory_order_acquire)) continue;
            std::unique_lock<std::shared_mutex> bucket_lock(bucket->mutex);
            if (bucket->delete_after) {
                bucket->delete_after = std::chrono::system_clock::time_point{};
                bucket->delete_retry_after =
                    std::chrono::steady_clock::time_point{};
            }
        }
    }

    struct LiveKeyBucketAudit {
        std::unordered_map<std::string, std::vector<int64_t>> live_buckets;
        std::vector<std::pair<int64_t, uint64_t>> non_zero_pending_buckets;
        size_t sealed_bucket_count = 0;
    };

    static LiveKeyBucketAudit AuditLiveKeysAndPending(
        ImmutableBucketAllocator& allocator) {
        LiveKeyBucketAudit audit;
        std::vector<ImmutableBucketAllocator::BucketPtr> snapshot;
        {
            std::shared_lock<std::shared_mutex> buckets_lock(
                allocator.buckets_mutex_);
            snapshot.reserve(allocator.buckets_.size());
            for (const auto& [id, bucket] : allocator.buckets_) {
                (void)id;
                snapshot.push_back(bucket);
            }
        }
        for (const auto& bucket : snapshot) {
            std::shared_lock<std::shared_mutex> bucket_lock(bucket->mutex);
            if (bucket->sealed.load(std::memory_order_acquire)) {
                ++audit.sealed_bucket_count;
            }
            const uint64_t pending =
                bucket->pending_entries.load(std::memory_order_acquire);
            if (pending != 0) {
                audit.non_zero_pending_buckets.emplace_back(bucket->bucket_id,
                                                            pending);
            }
            for (const auto& [key, entry] : bucket->entries) {
                const int32_t st = entry.state.load(std::memory_order_acquire);
                if (st == static_cast<int32_t>(BucketEntryState::PENDING) ||
                    st == static_cast<int32_t>(BucketEntryState::COMMITTED)) {
                    audit.live_buckets[key].push_back(bucket->bucket_id);
                }
            }
        }
        return audit;
    }
};
}  // namespace mooncake::test
