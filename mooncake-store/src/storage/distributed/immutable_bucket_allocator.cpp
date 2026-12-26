#include "storage/distributed/immutable_bucket_allocator.h"

#include "ext/dfe_loader.h"
#include "storage/distributed/bucket_entry_layout.h"
#include "storage/distributed/dfs_log_limiter.h"

#include <glog/logging.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <iomanip>
#include <limits>
#include <sstream>
#include <stdexcept>
#include <system_error>
#include <tuple>
#include <unordered_set>
#include <utility>

#include <ylt/struct_pb.hpp>

#include "common/shrink_buckets.h"
#include "crc32c.h"
#include "bool_parser.h"
#include "master_metric_manager.h"
#include "config/distributed_storage_config.h"
#include "storage/distributed/posix_fs_adapter.h"
#ifdef USE_3FS
#include "storage/distributed/hf3fs_adapter.h"
#endif

namespace mooncake {

namespace {

constexpr const char* kBucketFilePrefix = "bucket_";
constexpr const char* kBucketDataSuffix = ".data";
constexpr const char* kBucketMetaSuffix = ".meta";
constexpr auto kBucketCreationRetryDelay = std::chrono::seconds(1);

int64_t CurrentTimeNs() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
               std::chrono::steady_clock::now().time_since_epoch())
        .count();
}

bool IsLive(BucketEntryState state) {
    return state == BucketEntryState::PENDING ||
           state == BucketEntryState::COMMITTED;
}

bool IsLiveInt(int32_t state) {
    return state == static_cast<int32_t>(BucketEntryState::PENDING) ||
           state == static_cast<int32_t>(BucketEntryState::COMMITTED);
}

bool IsKnownEntryState(int32_t state) {
    return state == static_cast<int32_t>(BucketEntryState::PENDING) ||
           state == static_cast<int32_t>(BucketEntryState::COMMITTED) ||
           state == static_cast<int32_t>(BucketEntryState::TOMBSTONE);
}

template <typename T>
T SaturatingSubAtomic(std::atomic<T>& target, T delta) noexcept {
    T cur = target.load(std::memory_order_relaxed);
    while (true) {
        const T next = cur >= delta ? cur - delta : T{0};
        if (target.compare_exchange_weak(cur, next, std::memory_order_acq_rel,
                                         std::memory_order_relaxed)) {
            return next;
        }
    }
}

uint32_t ComputeMetadataChecksum(PersistedBucketMetadata snapshot) {
    // The checksum covers the serialized form with the checksum field zeroed,
    // so verification can recompute it the same way after loading.
    snapshot.checksum = 0;
    std::string payload;
    struct_pb::to_pb(snapshot, payload);
    return Crc32cValue(payload.data(), payload.size());
}

/**
 * @brief Extract the bucket id from a `bucket_<id><suffix>` file name.
 */
std::optional<int64_t> ParseBucketFileName(const std::string& name,
                                           const char* suffix) {
    const std::string prefix(kBucketFilePrefix);
    const std::string tail(suffix);
    if (name.size() <= prefix.size() + tail.size()) return std::nullopt;
    if (name.compare(0, prefix.size(), prefix) != 0) return std::nullopt;
    if (name.compare(name.size() - tail.size(), tail.size(), tail) != 0) {
        return std::nullopt;
    }

    const std::string digits =
        name.substr(prefix.size(), name.size() - prefix.size() - tail.size());
    if (digits.empty() ||
        !std::all_of(digits.begin(), digits.end(),
                     [](unsigned char c) { return std::isdigit(c) != 0; })) {
        return std::nullopt;
    }
    try {
        const long long value = std::stoll(digits);
        if (value < 0 || value > kMaxBucketId) return std::nullopt;
        return static_cast<int64_t>(value);
    } catch (const std::exception&) {
        return std::nullopt;
    }
}

}  // namespace

thread_local ImmutableBucketAllocator::BatchScope*
    ImmutableBucketAllocator::batch_scope_ = nullptr;

ImmutableBucketAllocator::BatchScope::BatchScope(
    ImmutableBucketAllocator* allocator)
    : allocator_(allocator), previous_(batch_scope_) {
    batch_scope_ = this;
}

ImmutableBucketAllocator::BatchScope::~BatchScope() {
    try {
        Flush();
    } catch (const std::exception& error) {
        LOG(ERROR) << "DFS batch maintenance failed: " << error.what();
    }
    batch_scope_ = previous_;
}

void ImmutableBucketAllocator::BatchScope::Checkpoint() {
    if (++operations_ >= kMaxEntries || accesses_.size() >= kMaxEntries ||
        buckets_.size() >= kMaxEntries || sparse_.size() >= kMaxEntries) {
        Flush();
    }
}

void ImmutableBucketAllocator::BatchScope::Flush() {
    if (allocator_ && allocator_->IsInitialized()) {
        // Keep the observed request order between buckets. Failed stale
        // representatives do not suppress later valid accesses to that bucket.
        std::unordered_set<int64_t> touched;
        touched.reserve(accesses_.size());
        for (const auto& access : accesses_) {
            const auto id = access.descriptor.shard_idx;
            if (!touched.contains(id) && allocator_->UpdateAccessImmediate(
                                             access.key, access.descriptor)) {
                touched.insert(id);
            }
        }
        for (const auto& [id, bucket] : sparse_) {
            (void)id;
            if (!bucket->detached.load(std::memory_order_acquire))
                allocator_->TrackLowUtilization(*bucket);
        }
    }
    accesses_.clear();
    sparse_.clear();
    buckets_.clear();
    operations_ = 0;
}

void ImmutableBucketAllocator::MaintainKeyIndex() {
    if (IsInitialized()) key_index_.ShrinkPending();
}

ImmutableBucketAllocator::BucketPtr ImmutableBucketAllocator::FindRequestBucket(
    int64_t bucket_id) {
    auto* scope = batch_scope_;
    if (!scope || scope->allocator_ != this) return FindBucket(bucket_id);
    const auto cached = scope->buckets_.find(bucket_id);
    if (cached != scope->buckets_.end()) {
        if (!cached->second->detached.load(std::memory_order_acquire))
            return cached->second;
        scope->buckets_.erase(cached);
    }
    auto bucket = FindBucket(bucket_id);
    if (bucket && scope->buckets_.size() < BatchScope::kMaxEntries)
        scope->buckets_.emplace(bucket_id, bucket);
    return bucket;
}

ImmutableBucketAllocator::PendingEviction::~PendingEviction() {
    // An unresolved transaction must not leave the bucket frozen forever.
    // Note: `owner_` must still be set when AbortEviction is entered, because
    // that is how it recognises the transaction as its own; clearing it here
    // first would make the abort a silent no-op. AbortEviction clears it.
    if (owner_ != nullptr) {
        owner_->AbortEviction(std::move(*this), /*demote=*/false);
    }
}

ImmutableBucketAllocator::PendingEviction::PendingEviction(
    PendingEviction&& other) noexcept
    : owner_(std::exchange(other.owner_, nullptr)),
      bucket_id_(std::exchange(other.bucket_id_, -1)),
      invalidation_(other.invalidation_),
      force_one_(other.force_one_),
      bucket_identity_(std::move(other.bucket_identity_)),
      candidates_(std::move(other.candidates_)) {
    other.candidates_.clear();
}

ImmutableBucketAllocator::PendingEviction&
ImmutableBucketAllocator::PendingEviction::operator=(
    PendingEviction&& other) noexcept {
    if (this != &other) {
        if (owner_ != nullptr) {
            PendingEviction discarded;
            discarded.owner_ = std::exchange(owner_, nullptr);
            discarded.bucket_id_ = bucket_id_;
            discarded.bucket_identity_ = std::move(bucket_identity_);
            discarded.candidates_ = std::move(candidates_);
            discarded.owner_->AbortEviction(std::move(discarded),
                                            /*demote=*/false);
        }
        owner_ = std::exchange(other.owner_, nullptr);
        bucket_id_ = std::exchange(other.bucket_id_, -1);
        invalidation_ = other.invalidation_;
        force_one_ = other.force_one_;
        bucket_identity_ = std::move(other.bucket_identity_);
        candidates_ = std::move(other.candidates_);
        other.candidates_.clear();
    }
    return *this;
}

ImmutableBucketAllocator::~ImmutableBucketAllocator() {
    initialized_.store(false, std::memory_order_release);
    StopBucketWorkers();

    // A clean shutdown must not leave a sealed bucket's metadata unwritten.
    // The still-active bucket is deliberately left unpersisted: its data is
    // discarded on the next start, which is the accepted trade-off for keeping
    // the hot path free of metadata I/O.
    FlushDirtyMetadata();

    std::vector<int64_t> ready_bucket_ids;
    {
        std::lock_guard<std::mutex> pool_lock(pool_mutex_);
        {
            std::shared_lock<std::shared_mutex> buckets_lock(buckets_mutex_);
            for (const auto& [id, state] : buckets_) {
                if (state->evicting.load(std::memory_order_acquire)) {
                    MasterMetricManager::instance()
                        .add_dfs_bucket_pending_deletion(
                            -1, -static_cast<int64_t>(state->append_offset.load(
                                    std::memory_order_relaxed)));
                }
            }
        }
        ready_bucket_ids = DetachReadyBucketsLocked();
        UpdateBucketPoolMetricsLocked();
    }
    for (const int64_t bucket_id : ready_bucket_ids) {
        DeleteBucketFiles(bucket_id);
    }
    if (fs_adapter_) fs_adapter_->Shutdown();
}

std::string ImmutableBucketAllocator::FormatBucketId(int64_t bucket_id) {
    char buf[32];
    const int n = std::snprintf(buf, sizeof(buf), "%06lld",
                                static_cast<long long>(bucket_id));
    if (n <= 0) return {};
    return std::string(buf, static_cast<size_t>(n));
}

std::string ImmutableBucketAllocator::BucketDataPath(int64_t bucket_id) const {
    return fsdir_ + "/" + kBucketFilePrefix + FormatBucketId(bucket_id) +
           kBucketDataSuffix;
}

std::string ImmutableBucketAllocator::BucketMetaPath(int64_t bucket_id) const {
    return fsdir_ + "/" + kBucketFilePrefix + FormatBucketId(bucket_id) +
           kBucketMetaSuffix;
}

std::string ImmutableBucketAllocator::ResolveFilePath(int shard_idx) const {
    if (shard_idx < 0 || fsdir_.empty()) {
        return {};
    }
    return BucketDataPath(static_cast<int64_t>(shard_idx));
}

tl::expected<void, ErrorCode> ImmutableBucketAllocator::Init(
    const DistributedStorageConfig& config) {
    if (initialized_.load(std::memory_order_acquire)) return {};

    if (!config.ValidateForAllocator()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (!config.ValidateForBucketAllocator() ||
        config.bucket_capacity >
            static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    fsdir_ = config.fsdir;
    fs_adapter_type_ = config.fs_adapter_type;
    bucket_capacity_ = config.bucket_capacity;
    alignment_ = config.alignment;
    max_bucket_count_.store(config.max_bucket_count, std::memory_order_release);
    ready_bucket_target_ = static_cast<size_t>(config.ready_bucket_target);
    bucket_create_concurrency_ =
        static_cast<size_t>(config.bucket_create_concurrency);
    bucket_delete_concurrency_ =
        static_cast<size_t>(config.bucket_delete_concurrency);
    bucket_allocation_timeout_ms_.store(config.bucket_allocation_timeout_ms,
                                       std::memory_order_release);
    eviction_enabled_ = config.eviction_enabled;
    eviction_high_watermark_ = config.eviction_high_watermark;
    eviction_low_watermark_ = config.eviction_low_watermark;
    low_utilization_threshold_ = (config.low_utilization_threshold > 0.0 &&
                                  config.low_utilization_threshold < 1.0)
                                     ? config.low_utilization_threshold
                                     : 0.0;
    eviction_check_interval_seconds_.store(
        config.eviction_check_interval.count(), std::memory_order_release);
    provider_seal_notification_enabled_ =
        config.fs_adapter_type == "posix" &&
        mooncake::ext::DfeProvider::Instance().available() &&
        ([] {
            const char* raw =
                std::getenv("MOONCAKE_DFS_POSIX_WRITE_CONTEXT_ENABLED");
            if (raw == nullptr || *raw == '\0') return true;
            const auto parsed = TryParseBool(raw);
            return parsed.value_or(true);
        })();
    bucket_recovery_enabled_ = config.bucket_recovery_enabled;

    std::error_code ec;
    if (!std::filesystem::is_directory(fsdir_, ec) || ec) {
        LOG(ERROR) << "DFS bucket directory must already exist: " << fsdir_;
        return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
    }

    if (config.fs_adapter_type == "posix") {
        fs_adapter_ = std::make_unique<PosixFsAdapter>();
    } else if (config.fs_adapter_type == "hf3fs") {
#ifdef USE_3FS
        fs_adapter_ = std::make_unique<Hf3fsAdapter>();
#else
        LOG(ERROR) << "The hf3fs DFS adapter requires Mooncake to be built "
                      "with the USE_3FS compile-time option (-DUSE_3FS=ON)";
        return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
#endif
    }
    if (!fs_adapter_) {
        LOG(ERROR) << "Unsupported DFS fs adapter type "
                   << config.fs_adapter_type;
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    auto adapter_init = fs_adapter_->Init(fsdir_);
    if (!adapter_init) {
        LOG(ERROR) << "Failed to initialize DFS fs adapter "
                   << config.fs_adapter_type << " for fsdir=" << fsdir_
                   << ", error=" << adapter_init.error();
        fs_adapter_.reset();
        return tl::make_unexpected(adapter_init.error());
    }

    const std::string root_marker_path = fsdir_ + "/" + kDfsRootMarkerFileName;
    auto marker_result = EnsureDfsRootMarker(*fs_adapter_, root_marker_path);
    if (!marker_result) {
        LOG(ERROR) << "Failed to ensure DFS root marker " << root_marker_path
                   << ": " << marker_result.error();
        fs_adapter_->Shutdown();
        fs_adapter_.reset();
        return marker_result;
    }

    auto recovered = RecoverFromDisk(bucket_recovery_enabled_);
    if (!recovered) {
        fs_adapter_->Shutdown();
        fs_adapter_.reset();
        return recovered;
    }

    const size_t recovered_bucket_count = GetBucketCount();
    {
        std::lock_guard<std::mutex> lock(pool_mutex_);
        stop_bucket_workers_ = false;
    }
    size_t initial_ready_target = 0;
    ErrorCode initial_creation_error = ErrorCode::OK;
    if (ready_bucket_target_ > 0) {
        {
            std::lock_guard<std::mutex> lock(pool_mutex_);
            bucket_creation_retry_after_ =
                std::chrono::steady_clock::time_point::min();
            initial_ready_target = EffectiveReadyTargetLocked();
            initialization_creations_remaining_ = initial_ready_target;
            UpdateBucketPoolMetricsLocked();
        }

        try {
            bucket_create_workers_.reserve(bucket_create_concurrency_);
            for (size_t i = 0; i < bucket_create_concurrency_; ++i) {
                bucket_create_workers_.emplace_back(
                    &ImmutableBucketAllocator::BucketCreateWorker, this);
            }
            // Publish only after every worker started, so a runtime tuning
            // update can never re-enable the background path on a half-built
            // pool.
            bucket_create_worker_count_.store(bucket_create_workers_.size(),
                                              std::memory_order_release);
        } catch (const std::system_error& e) {
            LOG(ERROR) << "Failed to start DFS bucket creation workers: "
                       << e.what();
            StopBucketWorkers();
            std::vector<int64_t> ready_bucket_ids;
            {
                std::lock_guard<std::mutex> lock(pool_mutex_);
                ready_bucket_ids = DetachReadyBucketsLocked();
                UpdateBucketPoolMetricsLocked();
            }
            for (const int64_t bucket_id : ready_bucket_ids) {
                DeleteBucketFiles(bucket_id);
            }
            fs_adapter_->Shutdown();
            fs_adapter_.reset();
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        }

        if (initial_ready_target > 0) {
            std::unique_lock<std::mutex> lock(pool_mutex_);
            bucket_pool_cv_.notify_all();
            bucket_pool_cv_.wait(lock, [this, initial_ready_target] {
                return stop_bucket_workers_ ||
                       ready_bucket_ids_.size() >= initial_ready_target ||
                       (initialization_creations_remaining_ == 0 &&
                        bucket_creations_in_flight_ == 0);
            });
            initialization_creations_remaining_ = 0;
            if (ready_bucket_ids_.size() < initial_ready_target) {
                initial_creation_error = last_bucket_creation_error_;
                if (!ready_bucket_ids_.empty()) {
                    LOG(WARNING)
                        << "DFS ready bucket pool initialized below target, "
                        << "ready_count=" << ready_bucket_ids_.size()
                        << ", target=" << initial_ready_target
                        << ", last_error=" << initial_creation_error;
                }
            }
            bucket_pool_cv_.notify_all();
        }

        if (initial_ready_target > 0) {
            std::lock_guard<std::mutex> lock(pool_mutex_);
            if (ready_bucket_ids_.empty()) {
                if (initial_creation_error == ErrorCode::OK) {
                    initial_creation_error = ErrorCode::FILE_WRITE_FAIL;
                }
            } else {
                initial_creation_error = ErrorCode::OK;
            }
        }
    } else {
        std::lock_guard<std::mutex> lock(pool_mutex_);
        UpdateBucketPoolMetricsLocked();
    }

    if (initial_creation_error != ErrorCode::OK) {
        LOG(ERROR) << "Failed to initialize DFS ready bucket pool, target="
                   << initial_ready_target
                   << ", error=" << initial_creation_error;
        StopBucketWorkers();
        std::vector<int64_t> ready_bucket_ids;
        {
            std::lock_guard<std::mutex> lock(pool_mutex_);
            ready_bucket_ids = DetachReadyBucketsLocked();
            UpdateBucketPoolMetricsLocked();
        }
        for (const int64_t bucket_id : ready_bucket_ids) {
            DeleteBucketFiles(bucket_id);
        }
        fs_adapter_->Shutdown();
        fs_adapter_.reset();
        return tl::make_unexpected(initial_creation_error);
    }

    if (bucket_delete_concurrency_ > 0) {
        try {
            bucket_delete_workers_.reserve(bucket_delete_concurrency_);
            for (size_t i = 0; i < bucket_delete_concurrency_; ++i) {
                bucket_delete_workers_.emplace_back(
                    &ImmutableBucketAllocator::BucketDeleteWorker, this);
            }
        } catch (const std::system_error& e) {
            LOG(ERROR) << "Failed to start DFS bucket deletion workers: "
                       << e.what();
            StopBucketWorkers();
            std::vector<int64_t> ready_bucket_ids;
            {
                std::lock_guard<std::mutex> lock(pool_mutex_);
                ready_bucket_ids = DetachReadyBucketsLocked();
                UpdateBucketPoolMetricsLocked();
            }
            for (const int64_t bucket_id : ready_bucket_ids) {
                DeleteBucketFiles(bucket_id);
            }
            fs_adapter_->Shutdown();
            fs_adapter_.reset();
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        }
    }

    initialized_.store(true, std::memory_order_release);

    // Recovery may have rewritten in-memory state (legacy format upgrade,
    // PENDING entries demoted to tombstones). Persist that immediately so the
    // next start reads exactly what this process believes.
    const size_t rewritten = FlushDirtyMetadata();

    size_t ready_bucket_count = 0;
    {
        std::lock_guard<std::mutex> pool_lock(pool_mutex_);
        // Heartbeats also carry runtime configuration before any bucket exists.
        if (!GetBucketIdSnapshot()) {
            std::unique_lock<std::shared_mutex> buckets_lock(buckets_mutex_);
            PublishBucketIdSnapshotLocked();
        }
        ready_bucket_count = ready_bucket_ids_.size();
    }
    LOG(INFO) << "DFS bucket allocator initialized, fsdir=" << fsdir_
              << ", bucket_capacity=" << bucket_capacity_
              << ", alignment=" << alignment_
              << ", max_bucket_count="
              << max_bucket_count_.load(std::memory_order_relaxed)
              << ", ready_bucket_target=" << ready_bucket_target_
              << ", bucket_create_concurrency=" << bucket_create_concurrency_
              << ", bucket_delete_concurrency=" << bucket_delete_concurrency_
              << ", recovered_buckets=" << recovered_bucket_count
              << ", ready_buckets=" << ready_bucket_count
              << ", recovered_replicas=" << recovered_replicas_.size()
              << ", rewritten_buckets=" << rewritten;
    return {};
}

std::unique_ptr<ImmutableBucketAllocator>
ImmutableBucketAllocator::RetireAndCreateReplacementAllocator() {
    const auto* allocation_hook =
        retirement_allocation_hook_for_testing_.load(std::memory_order_acquire);

    // Swap out heavy containers under locks and destroy them outside all locks.
    // Declare `retired_buckets` before `retired_key_shards` so the non-owning
    // `string_view` keys in `retired_key_shards` are destroyed first.
    std::unordered_map<int64_t, BucketPtr> retired_buckets;
    if (allocation_hook) {
        (*allocation_hook)(RetirementAllocation::kRetiredKeyShards);
    }
    std::vector<ShardedKeyIndex::ShardMap> retired_key_shards(
        ShardedKeyIndex::kShards);
    std::deque<EvictedBucket> retired_delete_queue;
    std::vector<RecoveredReplica> retired_recovered;

    // Prepare the scratch containers first so a failure leaves the live
    // allocator untouched and avoids running a replacement's shutdown path.
    if (allocation_hook) {
        (*allocation_hook)(RetirementAllocation::kReplacement);
    }
    auto replacement = std::make_unique<ImmutableBucketAllocator>();

    initialized_.store(false, std::memory_order_release);
    StopBucketWorkers();

    // No bucket from the old directory is valid in the replacement root. Do
    // not run normal eviction cleanup here: an fd may still name an unlinked
    // file from the deleted directory, while paths in the recreated root may
    // already belong to the replacement generation.
    {
        std::unique_lock<std::shared_mutex> metadata_lock(
            metadata_io_root_mutex_);
        std::lock_guard<std::mutex> pool_lock(pool_mutex_);
        std::unique_lock<std::shared_mutex> buckets_lock(buckets_mutex_);

        // Drain writers before snapshotting generations or swapping out the
        // non-owning index. Later holders of a pinned bucket see detached
        // under the same lock. Hold only one bucket lock at a time.
        for (const auto& [id, bucket] : buckets_) {
            (void)id;
            std::unique_lock<std::shared_mutex> bucket_lock(bucket->mutex);
            bucket->detached.store(true, std::memory_order_release);
        }

        replacement->next_bucket_id_ = next_bucket_id_;
        replacement->next_generation_.store(
            next_generation_.load(std::memory_order_acquire),
            std::memory_order_relaxed);

        ready_bucket_ids_.clear();
        retired_delete_queue.swap(delete_queue_);
        key_index_.SwapOut(retired_key_shards);
        retired_buckets.swap(buckets_);
        SyncBucketCountLocked();
        PublishBucketIdSnapshotLocked();
        retired_recovered.swap(recovered_replicas_);

        {
            std::lock_guard<std::mutex> lru_lock(lru_mutex_);
            lru_list_.clear();
            lru_index_.clear();
            low_utilization_buckets_.clear();
            low_utilization_index_.clear();
        }

        active_bucket_id_.store(-1, std::memory_order_release);
        total_used_bytes_.store(0, std::memory_order_release);
        evicting_bucket_count_.store(0, std::memory_order_release);
        failed_delete_bucket_count_.store(0, std::memory_order_release);
        async_deletes_in_flight_ = 0;
        async_delete_bytes_.store(0, std::memory_order_release);
        async_delete_completion_seq_ = 0;
        // Keep bucket ids and entry generations monotonic across recovery.
        // An RPC that completed against the old allocator immediately before
        // the master's exclusive recovery barrier may be stamped with the new
        // epoch by its wrapper. Never let that stale path alias a new bucket.
        eviction_active_ = false;
        UpdateBucketPoolMetricsLocked();
        // StopBucketWorkers() deliberately leaves the stop flag set. Calls
        // that passed the initialized_ check before retirement may still be
        // waiting for pool_mutex_ or own an in-flight creation reservation.
        // Wake them without resetting their state: each call must release its
        // own counters and observe DFS_SERVICE_UNAVAILABLE.
        bucket_pool_cv_.notify_all();
        delete_cv_.notify_all();
    }

    for (const auto& [id, state] : retired_buckets) {
        (void)id;
        if (state->evicting.load(std::memory_order_acquire)) {
            MasterMetricManager::instance().add_dfs_bucket_pending_deletion(
                -1, -static_cast<int64_t>(
                        state->append_offset.load(std::memory_order_relaxed)));
        }
    }
    // Explicitly tear down key views before the owning BucketState maps.
    retired_delete_queue.clear();
    for (auto& shard : retired_key_shards) {
        shard.clear();
    }
    retired_buckets.clear();
    retired_recovered.clear();

    // Keep the adapter alive with the retired allocator. A maintenance path
    // may already be inside an adapter call using a borrowed pointer, and a
    // synchronous creation may still own a reservation while outside
    // pool_mutex_. It may finish and discard that file, but the latched stop
    // state prevents any new reservation. Shutting the adapter down here would
    // race both.
    return replacement;
}

ImmutableBucketAllocator::BucketPtr ImmutableBucketAllocator::FindBucket(
    int64_t bucket_id) const {
    std::shared_lock<std::shared_mutex> lock(buckets_mutex_);
    auto it = buckets_.find(bucket_id);
    if (it == buckets_.end()) return nullptr;
    return it->second;
}

PersistedBucketMetadata ImmutableBucketAllocator::SnapshotLocked(
    const BucketState& bucket) const {
    PersistedBucketMetadata snapshot;
    snapshot.version = kBucketMetadataVersion;
    snapshot.bucket_id = bucket.bucket_id;
    snapshot.capacity = bucket.capacity;
    snapshot.alignment = alignment_;
    snapshot.append_offset = bucket.append_offset.load(std::memory_order_acquire);
    snapshot.entries.reserve(bucket.entries.size());
    for (const auto& [key, entry] : bucket.entries) {
        PersistedBucketEntry persisted;
        persisted.key = key;
        persisted.entry_offset = entry.entry_offset;
        persisted.key_size = entry.key_size;
        persisted.value_size = entry.value_size;
        persisted.reserved_size = entry.reserved_size;
        persisted.generation = entry.generation;
        persisted.state = entry.state.load(std::memory_order_acquire);
        snapshot.entries.push_back(std::move(persisted));
    }
    // Deterministic order keeps the serialized bytes (and hence the checksum)
    // stable for identical logical state, which makes tests reproducible.
    std::sort(
        snapshot.entries.begin(), snapshot.entries.end(),
        [](const PersistedBucketEntry& lhs, const PersistedBucketEntry& rhs) {
            if (lhs.entry_offset != rhs.entry_offset) {
                return lhs.entry_offset < rhs.entry_offset;
            }
            return lhs.key < rhs.key;
        });
    snapshot.checksum = ComputeMetadataChecksum(snapshot);
    return snapshot;
}

void ImmutableBucketAllocator::MarkMetaDirty(BucketState& bucket) const {
    // An active bucket has no `.meta` file yet and is not supposed to get one,
    // so there is nothing to keep in sync until it is sealed. Sealing sets the
    // flag itself, which is what makes the first write happen.
    if (bucket_recovery_enabled_ &&
        bucket.sealed.load(std::memory_order_acquire)) {
        bucket.meta_dirty.store(true, std::memory_order_release);
    }
}

void ImmutableBucketAllocator::SealActiveBucketLocked() {
    const int64_t old_active_id =
        active_bucket_id_.exchange(-1, std::memory_order_acq_rel);
    if (old_active_id < 0) return;
    BucketPtr old_active = FindBucket(old_active_id);
    if (!old_active) return;
    {
        std::unique_lock<std::shared_mutex> bucket_lock(old_active->mutex);
        if (old_active->sealed.load(std::memory_order_relaxed)) return;
        // Publish dirty flags before setting `sealed` so FlushDirtyMetadata
        // never observes `sealed == true` with `meta_dirty == false` for a
        // freshly sealed bucket.
        if (bucket_recovery_enabled_) {
            old_active->meta_dirty.store(true, std::memory_order_release);
        }
        if (MtimeRefreshOnSeal()) {
            old_active->mtime_dirty.store(true, std::memory_order_release);
        }
        old_active->sealed.store(true, std::memory_order_release);
    }
    TrackLowUtilization(*old_active);
}

tl::expected<void, ErrorCode> ImmutableBucketAllocator::PersistMetadata(
    const PersistedBucketMetadata& snapshot) {
    if (!fs_adapter_) {
        return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
    }

    std::string payload;
    try {
        struct_pb::to_pb(snapshot, payload);
    } catch (const std::exception& e) {
        LOG(ERROR) << "Failed to serialize bucket metadata, bucket_id="
                   << snapshot.bucket_id << ", error=" << e.what();
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }

    const std::string meta_path = BucketMetaPath(snapshot.bucket_id);
    bool meta_existed = false;
    auto meta_exists_result = fs_adapter_->FileExists(meta_path);
    if (meta_exists_result) meta_existed = *meta_exists_result;

    // Overwrite the bucket's single `.meta` file in place: one file per bucket
    // is the point, so no temporary file and no rename are involved. A torn
    // rewrite loses this bucket's metadata entirely, and recovery then removes
    // its data file - the accepted failure mode.
    auto write_result = fs_adapter_->WriteFile(
        meta_path, std::span<const char>(payload.data(), payload.size()));
    if (!write_result) {
        static DfsLogLimiter log_limiter;
        if (auto suppressed = log_limiter.ShouldLog()) {
            LOG(ERROR) << "Failed to write bucket metadata " << meta_path
                       << ", error=" << write_result.error()
                       << ", suppressed=" << *suppressed;
        }
        return tl::make_unexpected(write_result.error());
    }
    if (*write_result != payload.size()) {
        static DfsLogLimiter log_limiter;
        if (auto suppressed = log_limiter.ShouldLog()) {
            LOG(ERROR) << "Short write of bucket metadata " << meta_path
                       << ", expected=" << payload.size()
                       << ", actual=" << *write_result
                       << ", suppressed=" << *suppressed;
        }
        return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
    }

    auto sync_file = fs_adapter_->SyncFile(meta_path);
    if (!sync_file) {
        static DfsLogLimiter log_limiter;
        if (auto suppressed = log_limiter.ShouldLog()) {
            LOG(ERROR) << "Failed to fsync bucket metadata " << meta_path
                       << ", error=" << sync_file.error()
                       << ", suppressed=" << *suppressed;
        }
        return tl::make_unexpected(sync_file.error());
    }

    // Creating a directory entry needs one directory sync. Rewriting an
    // existing file changes no namespace metadata and deliberately avoids that
    // DFS lock.
    if (!meta_existed) {
        auto sync_dir = fs_adapter_->SyncDirectory(fsdir_);
        if (!sync_dir) {
            static DfsLogLimiter log_limiter;
            if (auto suppressed = log_limiter.ShouldLog()) {
                LOG(ERROR) << "Failed to fsync DFS bucket directory " << fsdir_
                           << ", error=" << sync_dir.error()
                           << ", suppressed=" << *suppressed;
            }
            return tl::make_unexpected(sync_dir.error());
        }
    }
    return {};
}

void ImmutableBucketAllocator::DeleteBucketFiles(int64_t bucket_id) {
    if (!fs_adapter_) return;
    auto meta_result = fs_adapter_->DeleteFile(BucketMetaPath(bucket_id));
    if (!meta_result && meta_result.error() != ErrorCode::FILE_NOT_FOUND) {
        static DfsLogLimiter log_limiter;
        if (auto suppressed = log_limiter.ShouldLog()) {
            LOG(ERROR) << "Failed to delete bucket metadata file for bucket_id="
                       << bucket_id << ", error=" << meta_result.error()
                       << ", suppressed=" << *suppressed;
        }
    }
    auto data_result = fs_adapter_->DeleteFile(BucketDataPath(bucket_id));
    if (!data_result && data_result.error() != ErrorCode::FILE_NOT_FOUND) {
        static DfsLogLimiter log_limiter;
        if (auto suppressed = log_limiter.ShouldLog()) {
            LOG(ERROR) << "Failed to delete bucket data file for bucket_id="
                       << bucket_id << ", error=" << data_result.error()
                       << ", suppressed=" << *suppressed;
        }
    }
}

// === bucket lifecycle ===

size_t ImmutableBucketAllocator::EffectiveReadyTargetLocked() const {
    const size_t ready_count = ready_bucket_ids_.size();
    const size_t total_count = bucket_count_.load(std::memory_order_acquire);
    const size_t non_ready_count =
        total_count >= ready_count ? total_count - ready_count : 0;
    const int64_t max_buckets =
        max_bucket_count_.load(std::memory_order_relaxed);
    if (max_buckets > 0 &&
        non_ready_count >= static_cast<size_t>(max_buckets)) {
        return 0;
    }
    const size_t available =
        max_buckets > 0 ? static_cast<size_t>(max_buckets) - non_ready_count
                        : ready_bucket_target_;
    return std::min(ready_bucket_target_, available);
}

bool ImmutableBucketAllocator::CanReserveBucketCreationLocked() const {
    if (stop_bucket_workers_ || next_bucket_id_ > kMaxBucketId) return false;
    const int64_t max_buckets =
        max_bucket_count_.load(std::memory_order_relaxed);
    return max_buckets <= 0 ||
           bucket_count_.load(std::memory_order_acquire) +
                   bucket_creations_in_flight_ <
               static_cast<size_t>(max_buckets);
}

std::optional<ImmutableBucketAllocator::BucketCreationReservation>
ImmutableBucketAllocator::ReserveBucketCreationLocked() {
    if (!CanReserveBucketCreationLocked()) return std::nullopt;
    BucketCreationReservation reservation;
    reservation.bucket_id = next_bucket_id_++;
    ++bucket_creations_in_flight_;
    try {
        UpdateBucketPoolMetricsLocked();
    } catch (...) {
        --bucket_creations_in_flight_;
        throw;
    }
    return reservation;
}

void ImmutableBucketAllocator::FinishBucketCreationLocked(bool synchronous) {
    CHECK_GT(bucket_creations_in_flight_, 0);
    --bucket_creations_in_flight_;
    if (synchronous) synchronous_creation_in_flight_ = false;
    bucket_pool_cv_.notify_all();
}

void ImmutableBucketAllocator::RollbackBucketPublicationLocked(
    int64_t bucket_id, const BucketPtr& bucket) {
    auto ready_it =
        std::find(ready_bucket_ids_.begin(), ready_bucket_ids_.end(), bucket_id);
    if (ready_it != ready_bucket_ids_.end()) ready_bucket_ids_.erase(ready_it);
    RemoveFromLru(bucket_id);
    RemoveFromLowUtilization(bucket_id);
    int64_t expected_active = bucket_id;
    active_bucket_id_.compare_exchange_strong(expected_active, -1,
                                              std::memory_order_acq_rel,
                                              std::memory_order_relaxed);
    BucketPtr erased;
    {
        std::unique_lock<std::shared_mutex> buckets_lock(buckets_mutex_);
        auto it = buckets_.find(bucket_id);
        if (it != buckets_.end() && it->second == bucket) {
            it->second->detached.store(true, std::memory_order_release);
            erased = std::move(it->second);
            buckets_.erase(it);
            SyncBucketCountLocked();
            PublishBucketIdSnapshotLocked();
        }
    }
    if (erased) {
        SubUsedBytes(erased->append_offset.load(std::memory_order_relaxed));
        erased.reset();
    }
}

bool ImmutableBucketAllocator::BucketHasSpaceLocked(
    const BucketState& bucket, uint64_t required,
    uint64_t allocation_alignment) const {
    if (bucket.detached.load(std::memory_order_acquire)) return false;
    const uint64_t alignment =
        allocation_alignment == 0 ? alignment_ : allocation_alignment;
    auto entry_start = CheckedAlignUp(
        bucket.append_offset.load(std::memory_order_acquire), alignment);
    if (!entry_start || *entry_start > bucket.capacity ||
        required > bucket.capacity - *entry_start) {
        return false;
    }
    return true;
}

bool ImmutableBucketAllocator::ActiveBucketHasSpaceLocked(
    uint64_t required, BucketPtr* bucket,
    uint64_t allocation_alignment) const {
    const int64_t active_id =
        active_bucket_id_.load(std::memory_order_acquire);
    if (active_id < 0) return false;
    BucketPtr active = FindBucket(active_id);
    if (!active || active->ready.load(std::memory_order_acquire) ||
        active->sealed.load(std::memory_order_acquire) ||
        active->frozen.load(std::memory_order_acquire) ||
        active->evicting.load(std::memory_order_acquire)) {
        return false;
    }
    if (!BucketHasSpaceLocked(*active, required, allocation_alignment)) {
        return false;
    }
    if (bucket != nullptr) *bucket = std::move(active);
    return true;
}

void ImmutableBucketAllocator::RequestRefillLocked() {
    // Waiting allocations must not bypass an existing failure backoff.
    bucket_pool_cv_.notify_all();
}

void ImmutableBucketAllocator::RecordBucketCreationFailureLocked(ErrorCode error) {
    ++bucket_creation_failure_sequence_;
    last_bucket_creation_error_ = error;
    bucket_creation_retry_after_ =
        std::chrono::steady_clock::now() + bucket_creation_retry_delay_;
    bucket_creation_retry_delay_ =
        std::min(bucket_creation_retry_delay_ * 2, std::chrono::seconds(30));
}

ImmutableBucketAllocator::BucketPtr
ImmutableBucketAllocator::PromoteReadyBucketLocked() {
    while (!ready_bucket_ids_.empty()) {
        const int64_t bucket_id = ready_bucket_ids_.front();
        ready_bucket_ids_.pop_front();
        BucketPtr bucket = FindBucket(bucket_id);
        if (!bucket || !bucket->ready.load(std::memory_order_acquire)) continue;

        SealActiveBucketLocked();
        bucket->ready.store(false, std::memory_order_release);
        active_bucket_id_.store(bucket_id, std::memory_order_release);
        const int64_t now_ns = CurrentTimeNs();
        TouchLru(bucket_id, now_ns, bucket.get());
        UpdateBucketPoolMetricsLocked();
        RequestRefillLocked();
        return bucket;
    }
    UpdateBucketPoolMetricsLocked();
    return nullptr;
}

std::vector<int64_t> ImmutableBucketAllocator::DetachReadyBucketsLocked() {
    std::vector<int64_t> bucket_ids;
    std::vector<BucketPtr> erased_buckets;
    bucket_ids.reserve(ready_bucket_ids_.size());
    erased_buckets.reserve(ready_bucket_ids_.size());
    {
        std::unique_lock<std::shared_mutex> buckets_lock(buckets_mutex_);
        for (const int64_t bucket_id : ready_bucket_ids_) {
            auto it = buckets_.find(bucket_id);
            if (it == buckets_.end() ||
                !it->second->ready.load(std::memory_order_acquire)) {
                continue;
            }
            bucket_ids.push_back(bucket_id);
            SubUsedBytes(
                it->second->append_offset.load(std::memory_order_relaxed));
            it->second->detached.store(true, std::memory_order_release);
            erased_buckets.push_back(std::move(it->second));
            buckets_.erase(it);
        }
        SyncBucketCountLocked();
    }
    ready_bucket_ids_.clear();
    erased_buckets.clear();
    return bucket_ids;
}

void ImmutableBucketAllocator::UpdateBucketPoolMetricsLocked() const {
    MasterMetricManager::instance().set_dfs_bucket_pool_state(
        ready_bucket_ids_.size(), bucket_creations_in_flight_,
        static_cast<uint64_t>(ready_bucket_ids_.size()) * bucket_capacity_);
}

std::mutex& ImmutableBucketAllocator::MetadataIoStripe(int64_t bucket_id) {
    const size_t idx =
        bucket_id < 0
            ? 0
            : static_cast<size_t>(bucket_id) % kMetadataIoStripeCount;
    return metadata_io_stripes_[idx];
}

void ImmutableBucketAllocator::StopBucketWorkers() {
    std::vector<std::shared_ptr<void>> drained_identities;
    {
        std::lock_guard<std::mutex> lock(pool_mutex_);
        stop_bucket_workers_ = true;
        // Clear the published worker count together with the stop flag so a
        // concurrent tuning update cannot re-enable the ready pool while the
        // workers are shutting down.
        bucket_create_worker_count_.store(0, std::memory_order_release);
        initialization_creations_remaining_ = 0;
        drained_identities.reserve(delete_queue_.size());
        while (!delete_queue_.empty()) {
            auto& pending = delete_queue_.front();
            BucketPtr bucket = FindBucket(pending.bucket_id_);
            if (bucket && bucket.get() == pending.identity_.get() &&
                bucket->delete_in_flight.exchange(false,
                                                  std::memory_order_acq_rel)) {
                if (async_deletes_in_flight_ > 0) --async_deletes_in_flight_;
                SaturatingSubAtomic(
                    async_delete_bytes_,
                    bucket->append_offset.load(std::memory_order_relaxed));
            }
            drained_identities.push_back(std::move(pending.identity_));
            delete_queue_.pop_front();
        }
        bucket_pool_cv_.notify_all();
        delete_cv_.notify_all();
    }
    drained_identities.clear();
    for (auto& worker : bucket_create_workers_) {
        if (worker.joinable()) worker.join();
    }
    bucket_create_workers_.clear();
    for (auto& worker : bucket_delete_workers_) {
        if (worker.joinable()) worker.join();
    }
    bucket_delete_workers_.clear();
    // The legacy sweep deletes files through the fs adapter, so it must finish
    // before the adapter is shut down.
    if (legacy_cleanup_worker_.joinable()) {
        legacy_cleanup_worker_.join();
    }
}

void ImmutableBucketAllocator::BucketDeleteWorker() {
    std::unique_lock<std::mutex> lock(pool_mutex_);
    while (true) {
        delete_cv_.wait(lock, [this] {
            return stop_bucket_workers_ || !delete_queue_.empty();
        });
        if (stop_bucket_workers_ && delete_queue_.empty()) break;

        EvictedBucket bucket = std::move(delete_queue_.front());
        delete_queue_.pop_front();
        const int64_t bucket_id = bucket.bucket_id_;
        // Keep only the raw address for identity comparison so no BucketPtr
        // destructor ever runs after re-acquiring pool_mutex_.
        const void* expected_identity = bucket.identity_.get();
        lock.unlock();

        auto result = DeleteEvictedBucket(std::move(bucket));

        BucketPtr retained;
        lock.lock();
        if (!result) {
            retained = FindBucket(bucket_id);
            if (retained && retained.get() == expected_identity &&
                retained->delete_in_flight.exchange(
                    false, std::memory_order_acq_rel)) {
                if (async_deletes_in_flight_ > 0) --async_deletes_in_flight_;
                SaturatingSubAtomic(
                    async_delete_bytes_,
                    retained->append_offset.load(std::memory_order_relaxed));
            }
        }
        delete_cv_.notify_all();
        if (retained) {
            lock.unlock();
            retained.reset();
            lock.lock();
        }
    }
}

void ImmutableBucketAllocator::WaitForPendingAsyncDeletes() {
    std::unique_lock<std::mutex> lock(pool_mutex_);
    delete_cv_.wait(lock, [this] {
        return stop_bucket_workers_ ||
               (delete_queue_.empty() && async_deletes_in_flight_ == 0);
    });
}

void ImmutableBucketAllocator::LegacyCleanupWorker(
    std::vector<int64_t> bucket_ids) {
    // Deleting these files needs no allocator lock: every id is below
    // next_bucket_id_, so no bucket this process creates or evicts reuses a
    // name in this list, and DeleteBucketFiles() touches only the fs adapter.
    // DeleteBucketFiles() tolerates an already-absent `.meta` or `.data`, so an
    // id that was recorded from only one of the two files - or whose file was
    // removed before the sweep reached it - is not a failure.
    for (const int64_t bucket_id : bucket_ids) {
        DeleteBucketFiles(bucket_id);
    }
    LOG(INFO) << "DFS legacy bucket cleanup finished, buckets="
              << bucket_ids.size();
}

void ImmutableBucketAllocator::BucketCreateWorker() {
    std::unique_lock<std::mutex> lock(pool_mutex_);
    const auto needs_creation = [this] {
        return CanReserveBucketCreationLocked() &&
               ready_bucket_ids_.size() + bucket_creations_in_flight_ <
                   EffectiveReadyTargetLocked();
    };

    while (!stop_bucket_workers_) {
        while (!stop_bucket_workers_ && !needs_creation()) {
            bucket_pool_cv_.wait(lock);
        }
        if (stop_bucket_workers_) break;

        const auto now = std::chrono::steady_clock::now();
        if (initialization_creations_remaining_ == 0 &&
            now < bucket_creation_retry_after_) {
            const auto retry_after = bucket_creation_retry_after_;
            bucket_pool_cv_.wait_until(
                lock, retry_after, [this, retry_after, &needs_creation] {
                    return stop_bucket_workers_ ||
                           initialization_creations_remaining_ > 0 ||
                           bucket_creation_retry_after_ < retry_after ||
                           !needs_creation();
                });
            continue;
        }

        std::optional<BucketCreationReservation> reservation;
        int64_t reserved_bucket_id = -1;
        BucketPtr bucket;
        const bool initialization_attempt =
            initialization_creations_remaining_ > 0;
        bool initialization_consumed = false;
        try {
            reservation = ReserveBucketCreationLocked();
            if (!reservation) continue;
            reserved_bucket_id = reservation->bucket_id;
            if (initialization_attempt) {
                --initialization_creations_remaining_;
                initialization_consumed = true;
            }

            // After a failure, allow only one worker to retry per deadline.
            if (!initialization_attempt &&
                last_bucket_creation_error_ != ErrorCode::OK) {
                bucket_creation_retry_after_ = std::chrono::steady_clock::now() +
                                               bucket_creation_retry_delay_;
            }

            lock.unlock();
            const auto create_started = std::chrono::steady_clock::now();
            if (before_bucket_preallocate_hook_for_testing_) {
                before_bucket_preallocate_hook_for_testing_();
            }
            auto preallocated = fs_adapter_->PreallocateFile(
                BucketDataPath(reserved_bucket_id), bucket_capacity_);
            const auto create_latency_us =
                std::chrono::duration_cast<std::chrono::microseconds>(
                    std::chrono::steady_clock::now() - create_started)
                    .count();
            MasterMetricManager::instance()
                .observe_dfs_bucket_create_latency_us(create_latency_us);
            lock.lock();

            const int64_t max_buckets =
                max_bucket_count_.load(std::memory_order_relaxed);
            const bool within_target =
                ready_bucket_ids_.size() + bucket_creations_in_flight_ <=
                EffectiveReadyTargetLocked();
            bool within_capacity = false;
            bool publish = false;
            if (preallocated && within_target && !stop_bucket_workers_) {
                std::unique_lock<std::shared_mutex> buckets_lock(
                    buckets_mutex_);
                within_capacity =
                    max_buckets <= 0 ||
                    buckets_.size() + bucket_creations_in_flight_ <=
                        static_cast<size_t>(max_buckets);
                publish = within_capacity;
                if (publish) {
                    bucket = std::make_shared<BucketState>();
                    bucket->bucket_id = reserved_bucket_id;
                    bucket->capacity = bucket_capacity_;
                    bucket->last_access_ns.store(CurrentTimeNs(),
                                                 std::memory_order_relaxed);
                    bucket->ready.store(true, std::memory_order_release);
                    const bool inserted =
                        buckets_.emplace(bucket->bucket_id, bucket).second;
                    if (!inserted) {
                        throw std::runtime_error("duplicate bucket id");
                    }
                    SyncBucketCountLocked();
                    PublishBucketIdSnapshotLocked();
                }
            }
            bool delete_file = false;
            const char* result = "failure";
            if (publish) {
                ready_bucket_ids_.push_back(bucket->bucket_id);
                bucket_creation_retry_after_ =
                    std::chrono::steady_clock::time_point::min();
                bucket_creation_retry_delay_ = kBucketCreationRetryDelay;
                last_bucket_creation_error_ = ErrorCode::OK;
                result = "success";
            } else if (preallocated) {
                delete_file = true;
                result = "discarded";
            } else {
                delete_file = preallocated.error() != ErrorCode::FILE_OPEN_FAIL;
                RecordBucketCreationFailureLocked(preallocated.error());
            }

            FinishBucketCreationLocked(/*synchronous=*/false);
            reservation.reset();
            const size_t ready_count = ready_bucket_ids_.size();
            const size_t in_flight = bucket_creations_in_flight_;
            const int64_t max_bucket_count = max_buckets;
            UpdateBucketPoolMetricsLocked();
            bucket.reset();
            lock.unlock();

            MasterMetricManager::instance().inc_dfs_bucket_create_total(result);
            if (!preallocated) {
                static DfsLogLimiter precreate_log_limiter;
                if (auto suppressed = precreate_log_limiter.ShouldLog()) {
                    LOG(WARNING)
                        << "Failed to precreate DFS bucket, bucket_id="
                        << reserved_bucket_id
                        << ", error=" << preallocated.error()
                        << ", ready_count=" << ready_count
                        << ", in_flight=" << in_flight
                        << ", max_bucket_count=" << max_bucket_count
                        << ", suppressed=" << *suppressed;
                }
            } else if (!publish) {
                VLOG(1)
                    << "Discarded precreated DFS bucket after state change, "
                    << "bucket_id=" << reserved_bucket_id;
            }
            if (delete_file) DeleteBucketFiles(reserved_bucket_id);

            lock.lock();
        } catch (...) {
            if (!lock.owns_lock()) lock.lock();
            if (initialization_attempt && !initialization_consumed) {
                --initialization_creations_remaining_;
            }
            if (reservation) {
                RollbackBucketPublicationLocked(reserved_bucket_id, bucket);
                FinishBucketCreationLocked(/*synchronous=*/false);
            }
            RecordBucketCreationFailureLocked(ErrorCode::INTERNAL_ERROR);
            bucket_pool_cv_.notify_all();
            bucket.reset();
            lock.unlock();
            if (reservation) DeleteBucketFiles(reserved_bucket_id);
            LOG(ERROR) << "Unexpected exception while creating DFS bucket; "
                          "the ready bucket pool will retry";
            lock.lock();
        }
    }
}

tl::expected<ImmutableBucketAllocator::BucketPtr, ErrorCode>
ImmutableBucketAllocator::CreateBucketUnlocked(
    std::unique_lock<std::mutex>& lock) {
    std::optional<BucketCreationReservation> reservation;
    try {
        reservation = ReserveBucketCreationLocked();
    } catch (...) {
        LOG(ERROR) << "Unexpected exception while reserving a DFS bucket";
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    if (!reservation) {
        if (next_bucket_id_ > kMaxBucketId) {
            LOG(ERROR) << "DFS bucket id space exhausted, next_bucket_id="
                       << next_bucket_id_;
        }
        return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
    }
    synchronous_creation_in_flight_ = true;

    ErrorCode error = ErrorCode::OK;
    BucketPtr bucket;
    bool preallocated = false;
    bool publish = false;
    try {
        lock.unlock();
        if (before_bucket_preallocate_hook_for_testing_) {
            before_bucket_preallocate_hook_for_testing_();
        }
        const auto create_started = std::chrono::steady_clock::now();
        auto result = fs_adapter_->PreallocateFile(
            BucketDataPath(reservation->bucket_id), bucket_capacity_);
        preallocated = result.has_value();
        if (!result) error = result.error();
        const auto create_latency_us =
            std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now() - create_started)
                .count();
        MasterMetricManager::instance().observe_dfs_bucket_create_latency_us(
            create_latency_us);
        lock.lock();

        const int64_t max_buckets =
            max_bucket_count_.load(std::memory_order_relaxed);
        bool within_capacity = false;
        if (preallocated && !stop_bucket_workers_) {
            std::unique_lock<std::shared_mutex> buckets_lock(buckets_mutex_);
            within_capacity =
                max_buckets <= 0 ||
                buckets_.size() + bucket_creations_in_flight_ <=
                    static_cast<size_t>(max_buckets);
            publish = within_capacity;
            if (publish) {
                bucket = std::make_shared<BucketState>();
                bucket->bucket_id = reservation->bucket_id;
                bucket->capacity = bucket_capacity_;
                bucket->last_access_ns.store(CurrentTimeNs(),
                                             std::memory_order_relaxed);
                const bool inserted =
                    buckets_.emplace(bucket->bucket_id, bucket).second;
                if (!inserted) throw std::runtime_error("duplicate bucket id");
                SyncBucketCountLocked();
                PublishBucketIdSnapshotLocked();
            }
        }
        if (publish) {
            SealActiveBucketLocked();
            active_bucket_id_.store(bucket->bucket_id,
                                    std::memory_order_release);
            TouchLru(bucket->bucket_id,
                     bucket->last_access_ns.load(std::memory_order_relaxed),
                     bucket.get());
        } else if (stop_bucket_workers_) {
            error = ErrorCode::DFS_SERVICE_UNAVAILABLE;
        } else if (preallocated) {
            error = ErrorCode::NO_AVAILABLE_HANDLE;
        }
    } catch (...) {
        if (!lock.owns_lock()) lock.lock();
        RollbackBucketPublicationLocked(reservation->bucket_id, bucket);
        FinishBucketCreationLocked(/*synchronous=*/true);
        UpdateBucketPoolMetricsLocked();
        bucket.reset();
        lock.unlock();
        DeleteBucketFiles(reservation->bucket_id);
        lock.lock();
        LOG(ERROR) << "Unexpected exception while publishing DFS bucket "
                   << reservation->bucket_id;
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }

    FinishBucketCreationLocked(/*synchronous=*/true);
    UpdateBucketPoolMetricsLocked();

    lock.unlock();
    MasterMetricManager::instance().inc_dfs_bucket_create_total(
        publish ? "success" : (preallocated ? "discarded" : "failure"));
    if (!publish && (preallocated || error != ErrorCode::FILE_OPEN_FAIL)) {
        DeleteBucketFiles(reservation->bucket_id);
    }
    if (publish) FlushDirtyMetadata();
    lock.lock();

    if (!publish) {
        if (!preallocated) {
            static DfsLogLimiter log_limiter;
            if (auto suppressed = log_limiter.ShouldLog()) {
                LOG(ERROR) << "Failed to create DFS bucket "
                           << reservation->bucket_id << ", error=" << error
                           << ", suppressed=" << *suppressed;
            }
        }
        return tl::make_unexpected(error);
    }
    return bucket;
}

tl::expected<ImmutableBucketAllocator::BucketPtr, ErrorCode>
ImmutableBucketAllocator::EnsureActiveBucket(
    uint64_t required, std::chrono::steady_clock::time_point deadline,
    uint64_t allocation_alignment, int64_t batch_timeout_ms) {
    if (required > bucket_capacity_) {
        // Refuse rather than spill across buckets: the caller asked for one
        // contiguous region and no bucket can ever satisfy it.
        LOG(ERROR) << "DFS EnsureActiveBucket rejected: object exceeds "
                   << "bucket capacity, required=" << required
                   << ", bucket_capacity=" << bucket_capacity_;
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    std::unique_lock<std::mutex> lock(pool_mutex_);
    std::optional<std::chrono::steady_clock::time_point> rollover_started;
    bool pool_exhaustion_recorded = false;
    const int64_t timeout_ms = batch_timeout_ms;
    const auto timed_out = [&]() {
        static DfsLogLimiter timeout_log_limiter;
        if (auto suppressed = timeout_log_limiter.ShouldLog()) {
            LOG(WARNING) << "DFS bucket allocation wait timed out, timeout_ms="
                         << timeout_ms << ", ready_count="
                         << ready_bucket_ids_.size()
                         << ", in_flight=" << bucket_creations_in_flight_
                         << ", waiting_allocators=" << waiting_allocators_
                         << ", suppressed=" << *suppressed;
        }
        return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
    };
    const auto observe_rollover = [&rollover_started] {
        if (!rollover_started) return;
        const auto latency_us =
            std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now() - *rollover_started)
                .count();
        MasterMetricManager::instance().observe_dfs_bucket_rollover_latency_us(
            latency_us);
    };

    while (true) {
        BucketPtr active;
        if (ActiveBucketHasSpaceLocked(required, &active, allocation_alignment)) {
            observe_rollover();
            return active;
        }
        if (!rollover_started &&
            active_bucket_id_.load(std::memory_order_relaxed) >= 0) {
            rollover_started = std::chrono::steady_clock::now();
        }
        if (stop_bucket_workers_) {
            observe_rollover();
            return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
        }

        if (ready_bucket_target_ == 0) {
            if (synchronous_creation_in_flight_) {
                const bool ready =
                    bucket_pool_cv_.wait_until(lock, deadline, [this] {
                        return stop_bucket_workers_ ||
                               !synchronous_creation_in_flight_;
                    });
                if (!ready) {
                    observe_rollover();
                    return timed_out();
                }
                continue;
            }
            auto created = CreateBucketUnlocked(lock);
            if (!created) {
                observe_rollover();
                return tl::make_unexpected(created.error());
            }
            continue;
        }

        if (!ready_bucket_ids_.empty()) {
            auto promoted = PromoteReadyBucketLocked();
            if (promoted) {
                // Persist the bucket just sealed by the promotion before the
                // allocation returns, preserving the existing crash boundary.
                lock.unlock();
                FlushDirtyMetadata();
                lock.lock();
                continue;
            }
        }

        if (!CanReserveBucketCreationLocked() &&
            bucket_creations_in_flight_ == 0) {
            observe_rollover();
            return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
        }

        if (!pool_exhaustion_recorded) {
            pool_exhaustion_recorded = true;
            MasterMetricManager::instance()
                .inc_dfs_bucket_pool_exhausted_total();
            static DfsLogLimiter pool_log_limiter;
            if (auto suppressed = pool_log_limiter.ShouldLog()) {
                LOG(WARNING)
                    << "DFS ready bucket pool exhausted, ready_count="
                    << ready_bucket_ids_.size()
                    << ", in_flight=" << bucket_creations_in_flight_
                    << ", waiting_allocators=" << waiting_allocators_
                    << ", active_bucket_id="
                    << active_bucket_id_.load(std::memory_order_relaxed)
                    << ", max_bucket_count="
                    << max_bucket_count_.load(std::memory_order_relaxed)
                    << ", suppressed=" << *suppressed;
            }
        }

        if (bucket_creations_in_flight_ == 0 &&
            std::chrono::steady_clock::now() < bucket_creation_retry_after_) {
            observe_rollover();
            return tl::make_unexpected(last_bucket_creation_error_);
        }
        const uint64_t failure_sequence = bucket_creation_failure_sequence_;
        RequestRefillLocked();
        ++waiting_allocators_;
        const auto wait_started = std::chrono::steady_clock::now();
        const bool ready = bucket_pool_cv_.wait_until(
            lock, deadline,
            [this, required, allocation_alignment, failure_sequence] {
                return stop_bucket_workers_ ||
                       ActiveBucketHasSpaceLocked(required, nullptr,
                                                  allocation_alignment) ||
                       !ready_bucket_ids_.empty() ||
                       (bucket_creation_failure_sequence_ != failure_sequence &&
                        bucket_creations_in_flight_ == 0) ||
                       (!CanReserveBucketCreationLocked() &&
                        bucket_creations_in_flight_ == 0);
            });
        --waiting_allocators_;
        const auto wait_latency_us =
            std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now() - wait_started)
                .count();
        MasterMetricManager::instance().observe_dfs_bucket_pool_wait_latency_us(
            wait_latency_us);

        if (!ready) {
            observe_rollover();
            return timed_out();
        }
        if (stop_bucket_workers_) {
            observe_rollover();
            return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
        }
        if (ready_bucket_ids_.empty() &&
            !ActiveBucketHasSpaceLocked(required, nullptr, allocation_alignment) &&
            bucket_creations_in_flight_ == 0 &&
            bucket_creation_failure_sequence_ != failure_sequence) {
            const ErrorCode error = last_bucket_creation_error_ == ErrorCode::OK
                                        ? ErrorCode::FILE_WRITE_FAIL
                                        : last_bucket_creation_error_;
            observe_rollover();
            return tl::make_unexpected(error);
        }
    }
}

tl::expected<ImmutableBucketAllocator::BucketPtr, ErrorCode>
ImmutableBucketAllocator::ApplyBatchPlacement(
    BucketPtr bucket, std::unique_lock<std::shared_mutex>& bucket_lock,
    uint64_t object_size, std::chrono::steady_clock::time_point deadline,
    int64_t batch_timeout_ms) {
    // Bucket placement is a private-extension policy and only the POSIX data
    // plane consumes it; the DFE IO path is selected for POSIX buckets alone.
    // Other adapters would pay padding with no benefit, so keep them compact
    // and never load the provider from this path. The provider lookup is
    // lock-free and cheap, so re-checking per placement is fine.
    if (fs_adapter_type_ != "posix") return bucket;
    const auto& dfe = mooncake::ext::DfeProvider::Instance();
    if (!dfe.available()) return bucket;

    const uint64_t cur_offset =
        bucket->append_offset.load(std::memory_order_acquire);
    uint64_t placement_offset = cur_offset;
    uint64_t placement_alignment = 0;
    bool placement_fits = false;
    if (!dfe.AlignBatchOffset(cur_offset, bucket->capacity, object_size,
                              &placement_offset, &placement_alignment,
                              &placement_fits)) {
        // The provider declined this roll: keep compact placement.
        return bucket;
    }
    const bool alignment_usable = IsUsableBatchAlignment(placement_alignment);
    if (placement_alignment != 0 && !alignment_usable) {
        ReportBatchAlignment(placement_alignment, /*applied=*/false);
    }

    if (!placement_fits) {
        if (!alignment_usable) return bucket;
        // Release `bucket_lock` before acquiring `pool_mutex_` inside
        // EnsureActiveBucket to preserve lock hierarchy.
        bucket_lock.unlock();
        bucket.reset();

        while (true) {
            auto bucket_result = EnsureActiveBucket(
                object_size, deadline, placement_alignment, batch_timeout_ms);
            if (!bucket_result) {
                return tl::make_unexpected(bucket_result.error());
            }
            BucketPtr next_bucket = std::move(bucket_result.value());
            std::unique_lock<std::shared_mutex> next_lock(next_bucket->mutex);
            if (next_bucket->sealed.load(std::memory_order_acquire) ||
                next_bucket->frozen.load(std::memory_order_acquire) ||
                next_bucket->evicting.load(std::memory_order_acquire) ||
                !BucketHasSpaceLocked(*next_bucket, object_size)) {
                continue;
            }
            bucket = std::move(next_bucket);
            bucket_lock = std::move(next_lock);
            break;
        }

        const uint64_t next_offset =
            bucket->append_offset.load(std::memory_order_acquire);
        uint64_t retry_offset = next_offset;
        uint64_t ignored_alignment = 0;
        bool retry_fits = false;
        if (!dfe.available() ||
            !dfe.AlignBatchOffset(next_offset, bucket->capacity, object_size,
                                  &retry_offset, &ignored_alignment,
                                  &retry_fits)) {
            return bucket;
        }
        const bool retry_valid =
            retry_fits && IsValidBucketAlignment(alignment_) &&
            retry_offset >= next_offset && retry_offset % alignment_ == 0 &&
            retry_offset <= bucket->capacity &&
            object_size <= bucket->capacity - retry_offset;
        if (!retry_valid) return bucket;
        placement_offset = retry_offset;
    } else {
        if (!alignment_usable) return bucket;
        const bool offset_valid =
            IsValidBucketAlignment(alignment_) &&
            placement_offset >= cur_offset &&
            placement_offset % alignment_ == 0 &&
            placement_offset <= bucket->capacity &&
            object_size <= bucket->capacity - placement_offset;
        if (!offset_valid) {
            static DfsLogLimiter log_limiter;
            if (auto suppressed = log_limiter.ShouldLog()) {
                LOG(WARNING) << "DFS extension returned an unusable bucket "
                                "placement; falling back to compact placement, "
                             << "bucket_id=" << bucket->bucket_id
                             << ", offset=" << placement_offset
                             << ", append_offset=" << cur_offset
                             << ", object_size=" << object_size
                             << ", capacity=" << bucket->capacity
                             << ", suppressed=" << *suppressed;
            }
            return bucket;
        }
    }

    const uint64_t base_offset =
        bucket->append_offset.load(std::memory_order_acquire);
    if (placement_offset > base_offset) {
        // Keep this padding if the batch later fails. EnsureActiveBucket may
        // allow another batch to append and commit entries in this bucket; the
        // padding cannot then be safely distinguished during rollback.
        AddUsedBytes(placement_offset - base_offset);
        bucket->append_offset.store(placement_offset,
                                    std::memory_order_release);
    }
    ReportBatchAlignment(placement_alignment, /*applied=*/true);
    return bucket;
}

bool ImmutableBucketAllocator::IsUsableBatchAlignment(
    uint64_t placement_alignment) const {
    return placement_alignment != 0 &&
           IsValidBucketAlignment(placement_alignment) &&
           placement_alignment >= alignment_ &&
           placement_alignment <= bucket_capacity_ &&
           bucket_capacity_ % placement_alignment == 0;
}

void ImmutableBucketAllocator::ReportBatchAlignment(
    uint64_t reported_alignment, bool applied) {
    // Zero means the provider switched placement off; nothing to report.
    if (reported_alignment == 0 ||
        batch_alignment_logged_.exchange(true, std::memory_order_acq_rel)) {
        return;
    }
    if (applied) {
        LOG(INFO) << "DFS batch placement from extension, batch_alignment="
                  << reported_alignment << ", alignment=" << alignment_
                  << ", bucket_capacity=" << bucket_capacity_;
        return;
    }
    LOG(WARNING) << "DFS bucket batch alignment is incompatible with the "
                    "bucket geometry; disabling batch alignment, "
                 << "batch_alignment=" << reported_alignment
                 << ", alignment=" << alignment_
                 << ", bucket_capacity=" << bucket_capacity_;
}

void ImmutableBucketAllocator::TouchLru(int64_t bucket_id, int64_t now_ns,
                                        const BucketState* bucket) {
    std::lock_guard<std::mutex> lock(lru_mutex_);
    TouchLruLocked(bucket_id, now_ns, bucket);
}

void ImmutableBucketAllocator::TouchLruLocked(int64_t bucket_id, int64_t now_ns,
                                              const BucketState* bucket) {
    if (bucket != nullptr &&
        (bucket->detached.load(std::memory_order_acquire) ||
         bucket->frozen.load(std::memory_order_acquire) ||
         bucket->evicting.load(std::memory_order_acquire))) {
        return;
    }
    auto index_it = lru_index_.find(bucket_id);
    if (index_it != lru_index_.end()) {
        lru_list_.splice(lru_list_.begin(), lru_list_, index_it->second);
    } else {
        lru_list_.push_front(bucket_id);
        try {
            lru_index_.emplace(bucket_id, lru_list_.begin());
        } catch (...) {
            lru_list_.pop_front();
            throw;
        }
    }
    if (bucket != nullptr) {
        const_cast<BucketState*>(bucket)->last_access_ns.store(
            now_ns, std::memory_order_relaxed);
    }
}

void ImmutableBucketAllocator::RemoveFromLru(int64_t bucket_id) {
    std::lock_guard<std::mutex> lock(lru_mutex_);
    RemoveFromLruLocked(bucket_id);
}

void ImmutableBucketAllocator::RemoveFromLruLocked(int64_t bucket_id) {
    auto index_it = lru_index_.find(bucket_id);
    if (index_it == lru_index_.end()) return;
    lru_list_.erase(index_it->second);
    lru_index_.erase(index_it);
}

bool ImmutableBucketAllocator::IsLowUtilization(const BucketState& bucket,
                                                double threshold) const {
    return threshold > 0.0 && threshold < 1.0 && bucket.capacity > 0 &&
           static_cast<double>(
               bucket.live_bytes.load(std::memory_order_relaxed)) /
                   static_cast<double>(bucket.capacity) <
               threshold;
}

void ImmutableBucketAllocator::TrackLowUtilization(const BucketState& bucket,
                                                   bool front) {
    if (low_utilization_threshold_ <= 0.0 ||
        low_utilization_threshold_ >= 1.0 ||
        !bucket.sealed.load(std::memory_order_acquire) ||
        bucket.detached.load(std::memory_order_acquire) ||
        bucket.evicting.load(std::memory_order_acquire) ||
        bucket.frozen.load(std::memory_order_acquire) ||
        !IsLowUtilization(bucket, low_utilization_threshold_)) {
        return;
    }
    std::lock_guard<std::mutex> lock(lru_mutex_);
    TrackLowUtilizationLocked(bucket, front);
}

void ImmutableBucketAllocator::TrackLowUtilizationLocked(
    const BucketState& bucket, bool front) {
    if (!bucket.sealed.load(std::memory_order_acquire) ||
        bucket.detached.load(std::memory_order_acquire) ||
        bucket.evicting.load(std::memory_order_acquire) ||
        bucket.frozen.load(std::memory_order_acquire) ||
        !IsLowUtilization(bucket, low_utilization_threshold_)) {
        return;
    }
    if (low_utilization_index_.find(bucket.bucket_id) !=
        low_utilization_index_.end()) {
        return;
    }
    if (front) {
        low_utilization_buckets_.push_front(bucket.bucket_id);
        try {
            low_utilization_index_.emplace(bucket.bucket_id,
                                           low_utilization_buckets_.begin());
        } catch (...) {
            low_utilization_buckets_.pop_front();
            throw;
        }
    } else {
        low_utilization_buckets_.push_back(bucket.bucket_id);
        try {
            low_utilization_index_.emplace(
                bucket.bucket_id, std::prev(low_utilization_buckets_.end()));
        } catch (...) {
            low_utilization_buckets_.pop_back();
            throw;
        }
    }
}

void ImmutableBucketAllocator::RemoveFromLowUtilization(int64_t bucket_id) {
    std::lock_guard<std::mutex> lock(lru_mutex_);
    RemoveFromLowUtilizationLocked(bucket_id);
}

void ImmutableBucketAllocator::RemoveFromLowUtilizationLocked(
    int64_t bucket_id) {
    auto index_it = low_utilization_index_.find(bucket_id);
    if (index_it == low_utilization_index_.end()) return;
    low_utilization_buckets_.erase(index_it->second);
    low_utilization_index_.erase(index_it);
}

tl::expected<DistributedFSDescriptor, ErrorCode>
ImmutableBucketAllocator::ReserveInBucketLocked(BucketState& bucket,
                                                const std::string& key,
                                                uint64_t size) {
    const uint64_t cur_offset =
        bucket.append_offset.load(std::memory_order_acquire);
    auto layout = ComputeBucketEntryLayout(cur_offset, size, alignment_);
    if (!layout) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (layout->end() > bucket.capacity) {
        return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
    }

    auto existing_it = bucket.entries.find(key);
    if (existing_it != bucket.entries.end() &&
        IsLiveInt(existing_it->second.state.load(std::memory_order_acquire))) {
        return tl::make_unexpected(ErrorCode::OBJECT_ALREADY_EXISTS);
    }

    const uint64_t gen =
        next_generation_.fetch_add(1, std::memory_order_relaxed);
    std::unordered_map<std::string, BucketEntry>::iterator entry_it;
    const bool reusing_tombstone = existing_it != bucket.entries.end();
    if (reusing_tombstone) {
        // Reused TOMBSTONE slots already own a stable node string in
        // `bucket.entries`; atomically claim the index slot before mutating
        // entry metadata, tombstones, offsets, or byte counters.
        if (const auto claimed = key_index_.TryClaim(
                std::string_view(existing_it->first), bucket.bucket_id);
            claimed.has_value()) {
            return tl::make_unexpected(ErrorCode::OBJECT_ALREADY_EXISTS);
        }
        entry_it = existing_it;
        // Reuse the existing TOMBSTONE slot in place so BucketEntry's atomic
        // state is never moved or copy-assigned.
        entry_it->second.entry_offset = layout->offset;
        entry_it->second.key_size = key.size();
        entry_it->second.value_size = size;
        entry_it->second.reserved_size = layout->aligned_size;
        entry_it->second.generation = gen;
        entry_it->second.state.store(
            static_cast<int32_t>(BucketEntryState::PENDING),
            std::memory_order_release);
        SaturatingSubAtomic(bucket.tombstones, uint64_t{1});
    } else {
        entry_it = bucket.entries
                       .try_emplace(key, layout->offset, key.size(), size,
                                    layout->aligned_size, gen,
                                    BucketEntryState::PENDING)
                       .first;
        if (const auto claimed = key_index_.TryClaim(
                std::string_view(entry_it->first), bucket.bucket_id);
            claimed.has_value()) {
            bucket.entries.erase(entry_it);
            return tl::make_unexpected(ErrorCode::OBJECT_ALREADY_EXISTS);
        }
    }

    AddUsedBytes(layout->end() - cur_offset);
    bucket.append_offset.store(layout->end(), std::memory_order_release);
    bucket.live_bytes.fetch_add(layout->aligned_size,
                                std::memory_order_relaxed);
    bucket.pending_entries.fetch_add(1, std::memory_order_acq_rel);

    MarkMetaDirty(bucket);

    return MakeBucketDescriptor(*layout, bucket.bucket_id, gen);
}

void ImmutableBucketAllocator::UnreserveInBucketLocked(
    BucketState& bucket, const std::string& key,
    const DistributedFSDescriptor& descriptor) {
    // Retirement may have reset accounting between FindBucket and locking.
    if (bucket.detached.load(std::memory_order_acquire)) return;

    auto entry_it = bucket.entries.find(key);
    if (entry_it == bucket.entries.end()) return;
    const auto& entry = entry_it->second;
    if (entry.state.load(std::memory_order_acquire) !=
            static_cast<int32_t>(BucketEntryState::PENDING) ||
        entry.value_size != descriptor.object_size ||
        entry.reserved_size != descriptor.aligned_size ||
        entry.key_size != key.size() ||
        entry.entry_offset != descriptor.offset ||
        (descriptor.AllocationGeneration() != 0 &&
         entry.generation != descriptor.AllocationGeneration())) {
        return;
    }

    const uint64_t entry_end = entry.entry_offset + entry.reserved_size;
    const uint64_t cur_offset =
        bucket.append_offset.load(std::memory_order_acquire);
    if (cur_offset == entry_end) {
        SubUsedBytes(cur_offset - entry.entry_offset);
        bucket.append_offset.store(entry.entry_offset,
                                   std::memory_order_release);
    } else {
        // Another reservation now sits past `entry_end`, so leave the middle
        // hole accounted in append_offset/total_used_bytes_ until eviction.
        static DfsLogLimiter hole_log_limiter;
        if (auto suppressed = hole_log_limiter.ShouldLog()) {
            LOG(WARNING) << "DFS unreserve skipped append_offset rewind due "
                            "to trailing reservation, bucket_id="
                         << bucket.bucket_id << ", key=" << key
                         << ", entry_end=" << entry_end
                         << ", append_offset=" << cur_offset
                         << ", suppressed=" << *suppressed;
        }
    }
    SaturatingSubAtomic(bucket.live_bytes, entry.reserved_size);
    TrackLowUtilization(bucket);

    SaturatingSubAtomic(bucket.pending_entries, uint64_t{1});

    MarkMetaDirty(bucket);

    // Must remove from key_index_ before erasing from bucket.entries so the
    // non-owning std::string_view key never dangles. `TryClaim` ensures
    // key_index_ only points to this node when mapped to `bucket.bucket_id`.
    key_index_.EraseIfMatches(std::string_view(entry_it->first),
                              bucket.bucket_id);
    bucket.entries.erase(entry_it);
}

ImmutableBucketAllocator::BucketEntry*
ImmutableBucketAllocator::FindMatchingEntryInBucketLocked(
    BucketState& bucket, const std::string& key,
    const DistributedFSDescriptor& desc, bool verify_key_index) {
    auto fail = [&key, &desc](const char* reason) -> BucketEntry* {
        LOG(ERROR) << "DFS entry match failed: reason=" << reason
                   << ", key=" << key << ", bucket_id=" << desc.shard_idx
                   << ", offset=" << desc.offset;
        return nullptr;
    };

    if (verify_key_index) {
        const auto indexed_bucket = key_index_.FindBucket(key);
        if (!indexed_bucket) return fail("key_not_indexed");
        if (*indexed_bucket != bucket.bucket_id) {
            return fail("key_index_bucket_mismatch");
        }
    }

    auto entry_it = bucket.entries.find(key);
    if (entry_it == bucket.entries.end()) return fail("bucket_entry_not_found");

    auto& entry = entry_it->second;
    if (entry.value_size != desc.object_size) {
        return fail("object_size_mismatch");
    }
    if (entry.reserved_size != desc.aligned_size) {
        return fail("aligned_size_mismatch");
    }
    if (entry.key_size != key.size()) return fail("key_size_mismatch");
    if (desc.AllocationGeneration() != 0 &&
        entry.generation != desc.AllocationGeneration()) {
        return fail("generation_mismatch");
    }
    auto layout = RebuildBucketEntryLayout(entry.entry_offset, entry.value_size,
                                           alignment_);
    if (!layout) return fail("invalid_entry_layout");
    if (layout->offset != desc.offset) return fail("offset_mismatch");
    return &entry;
}

// === allocation ===

tl::expected<DistributedFSDescriptor, ErrorCode>
ImmutableBucketAllocator::Allocate(const std::string& key, uint64_t size) {
    if (!initialized_.load(std::memory_order_acquire)) {
        return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
    }
    if (key.empty() || size == 0) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    BatchAllocateRequest request{key, size};
    auto results = BatchAllocate({request});
    if (results.size() != 1) {
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    if (!results[0].success) {
        return tl::make_unexpected(results[0].error);
    }
    return results[0].descriptor;
}

std::vector<BatchAllocateResult> ImmutableBucketAllocator::BatchAllocate(
    const std::vector<BatchAllocateRequest>& requests) {
    // Never restart the wait budget on wakeup, a new key, or bucket rollover.
    // The timeout is snapshotted once, so a concurrent tuning update only
    // affects the next BatchAllocate call, and the timeout log reports the
    // value this batch actually used.
    const int64_t batch_timeout_ms =
        bucket_allocation_timeout_ms_.load(std::memory_order_acquire);
    const auto deadline = std::chrono::steady_clock::now() +
                          std::chrono::milliseconds(batch_timeout_ms);
    std::vector<BatchAllocateResult> results;
    results.reserve(requests.size());
    for (const auto& request : requests) {
        results.push_back(
            BatchAllocateResult{request.key, {}, false, ErrorCode::OK});
    }
    if (requests.empty()) return results;

    auto fail_all = [&results](ErrorCode error) {
        for (auto& result : results) {
            result.success = false;
            result.error = error;
            result.descriptor = DistributedFSDescriptor{};
        }
    };
    if (!initialized_.load(std::memory_order_acquire)) {
        fail_all(ErrorCode::DFS_SERVICE_UNAVAILABLE);
        return results;
    }

    // Pre-check key index under per-shard shared locks before touching
    // pool_mutex_ or active->mutex. Any key that arrives concurrently during
    // rollover will be caught by ReserveInBucketLocked's second check.
    std::vector<bool> prechecked_exists(requests.size(), false);
    std::vector<BucketEntryLayout> object_layouts;
    object_layouts.reserve(requests.size());
    size_t already_exists_count = 0;

    // Validate request shape before changing allocator state. A batch may span
    // buckets, but one object must always fit in one bucket. Any failure here is
    // terminal for the whole batch, so the reserve loop below can iterate every
    // request that survived.
    for (size_t i = 0; i < requests.size(); ++i) {
        const auto& request = requests[i];
        if (request.key.empty() || request.size == 0) {
            fail_all(ErrorCode::INVALID_PARAMS);
            return results;
        }
        for (size_t j = 0; j < i; ++j) {
            if (requests[j].key == request.key) {
                LOG(ERROR) << "Duplicate key " << request.key
                           << " in DFS batch allocate request";
                fail_all(ErrorCode::INVALID_PARAMS);
                return results;
            }
        }
        auto layout = ComputeBucketEntryLayout(0, request.size, alignment_);
        if (!layout || layout->aligned_size > bucket_capacity_) {
            LOG(ERROR) << "DFS object for key " << request.key
                       << " exceeds bucket capacity, object_size="
                       << request.size << ", reserved_size="
                       << (layout ? layout->aligned_size : 0)
                       << ", bucket_capacity=" << bucket_capacity_;
            fail_all(ErrorCode::INVALID_PARAMS);
            return results;
        }
        object_layouts.push_back(*layout);
    }

    for (size_t i = 0; i < requests.size(); ++i) {
        if (key_index_.Contains(requests[i].key)) {
            prechecked_exists[i] = true;
            results[i].success = false;
            results[i].descriptor = DistributedFSDescriptor{};
            results[i].error = ErrorCode::OBJECT_ALREADY_EXISTS;
            ++already_exists_count;
        }
    }

    struct Reservation {
        size_t request_index = 0;
        int64_t bucket_id = -1;
        BucketPtr bucket_identity;
    };
    std::vector<Reservation> reserved;
    reserved.reserve(requests.size());
    // Track the bucket in which this batch last reserved an entry. A batch
    // asks the private provider for placement only when it enters a different
    // bucket; without the provider, the normal per-entry alignment is used.
    int64_t aligned_bucket_id = -1;

    // Mark every not-yet-resolved request as a generic failure so a later break
    // leaves no slot at its default OK.
    auto fail_remaining = [&](size_t from_index) {
        for (size_t i = from_index; i < requests.size(); ++i) {
            results[i].success = false;
            results[i].descriptor = DistributedFSDescriptor{};
            if (results[i].error == ErrorCode::OK) {
                results[i].error = ErrorCode::NO_AVAILABLE_HANDLE;
            }
        }
    };

    BucketPtr current_bucket;
    std::unique_lock<std::shared_mutex> current_bucket_lock;
    bool touched_lru_in_current = false;

    const auto release_current_bucket = [&]() {
        if (touched_lru_in_current && current_bucket) {
            TouchLru(current_bucket->bucket_id, CurrentTimeNs(),
                     current_bucket.get());
            touched_lru_in_current = false;
        }
        if (current_bucket_lock.owns_lock()) {
            current_bucket_lock.unlock();
        }
        current_bucket.reset();
    };

    // Append-pack in request order. Hold one bucket's exclusive lock across
    // contiguous reservations in that bucket; release it before acquiring
    // pool_mutex_ when rolling over to a new bucket.
    for (size_t index = 0; index < requests.size(); ++index) {
        if (prechecked_exists[index]) continue;
        const auto& request = requests[index];
        const uint64_t required = object_layouts[index].aligned_size;

        bool bucket_ready = false;
        while (true) {
            if (current_bucket_lock.owns_lock()) {
                if (!current_bucket->sealed.load(std::memory_order_acquire) &&
                    !current_bucket->frozen.load(std::memory_order_acquire) &&
                    !current_bucket->evicting.load(std::memory_order_acquire) &&
                    BucketHasSpaceLocked(*current_bucket, required)) {
                    bucket_ready = true;
                    break;
                }
                release_current_bucket();
            }

            auto bucket_result = EnsureActiveBucket(
                required, deadline, /*allocation_alignment=*/0,
                batch_timeout_ms);
            if (!bucket_result) {
                static DfsLogLimiter log_limiter;
                if (auto suppressed = log_limiter.ShouldLog()) {
                    LOG(ERROR) << "DFS batch allocate active bucket failed: key="
                               << request.key << ", reserved_size=" << required
                               << ", error=" << bucket_result.error()
                               << ", suppressed=" << *suppressed;
                }
                results[index].success = false;
                results[index].descriptor = DistributedFSDescriptor{};
                results[index].error = bucket_result.error();
                fail_remaining(index + 1);
                break;
            }
            BucketPtr candidate = std::move(bucket_result.value());
            std::unique_lock<std::shared_mutex> candidate_lock(
                candidate->mutex);
            if (candidate->sealed.load(std::memory_order_acquire) ||
                candidate->frozen.load(std::memory_order_acquire) ||
                candidate->evicting.load(std::memory_order_acquire) ||
                !BucketHasSpaceLocked(*candidate, required)) {
                continue;
            }
            current_bucket = std::move(candidate);
            current_bucket_lock = std::move(candidate_lock);
            if (current_bucket->bucket_id != aligned_bucket_id) {
                auto placed = ApplyBatchPlacement(
                    current_bucket, current_bucket_lock, required, deadline,
                    batch_timeout_ms);
                if (!placed) {
                    if (current_bucket_lock.owns_lock()) {
                        current_bucket_lock.unlock();
                    }
                    current_bucket.reset();
                    results[index].success = false;
                    results[index].descriptor = DistributedFSDescriptor{};
                    results[index].error = placed.error();
                    fail_remaining(index + 1);
                    break;
                }
                current_bucket = std::move(placed.value());
                aligned_bucket_id = current_bucket->bucket_id;
                if (!current_bucket_lock.owns_lock() ||
                    current_bucket->sealed.load(std::memory_order_acquire) ||
                    current_bucket->frozen.load(std::memory_order_acquire) ||
                    current_bucket->evicting.load(std::memory_order_acquire) ||
                    !BucketHasSpaceLocked(*current_bucket, required)) {
                    if (current_bucket_lock.owns_lock()) {
                        current_bucket_lock.unlock();
                    }
                    current_bucket.reset();
                    continue;
                }
            }
            bucket_ready = true;
            break;
        }
        if (!bucket_ready) break;

        auto descriptor =
            ReserveInBucketLocked(*current_bucket, request.key, request.size);
        if (!descriptor) {
            results[index].success = false;
            results[index].descriptor = DistributedFSDescriptor{};
            results[index].error = descriptor.error();
            if (descriptor.error() == ErrorCode::OBJECT_ALREADY_EXISTS) {
                ++already_exists_count;
                continue;
            }
            LOG(ERROR) << "DFS batch allocate reserve failed: key="
                       << request.key << ", size=" << request.size
                       << ", bucket_id=" << current_bucket->bucket_id
                       << ", append_offset="
                       << current_bucket->append_offset.load(
                              std::memory_order_relaxed)
                       << ", error=" << descriptor.error();
            fail_remaining(index + 1);
            break;
        }
        results[index].descriptor = std::move(descriptor.value());
        results[index].success = true;
        results[index].error = ErrorCode::OK;
        reserved.push_back({index, current_bucket->bucket_id, current_bucket});
        touched_lru_in_current = true;
    }

    if (reserved.size() + already_exists_count == requests.size()) {
        release_current_bucket();
        // Reservations live in memory only: no metadata I/O happens on this
        // path, which is the whole point of deferring persistence to the moment
        // a bucket is sealed.
        return results;
    }

    // Roll back in reverse reservation order, holding at most one bucket lock
    // at a time: bucket->mutex -> key_shards_[s].lock / lru_mutex_.
    const auto mark_rolled_back = [&](size_t request_index) {
        results[request_index].success = false;
        results[request_index].descriptor = DistributedFSDescriptor{};
        if (results[request_index].error == ErrorCode::OK) {
            results[request_index].error = ErrorCode::NO_AVAILABLE_HANDLE;
        }
    };

    size_t end = reserved.size();
    if (current_bucket_lock.owns_lock() && current_bucket) {
        // Keep holding current_bucket_lock across trailing reservations in this
        // bucket so append_offset can rewind without racing another writer.
        while (end > 0 &&
               reserved[end - 1].bucket_id == current_bucket->bucket_id &&
               reserved[end - 1].bucket_identity.get() ==
                   current_bucket.get()) {
            const size_t req_idx = reserved[end - 1].request_index;
            UnreserveInBucketLocked(*current_bucket, requests[req_idx].key,
                                    results[req_idx].descriptor);
            mark_rolled_back(req_idx);
            --end;
        }
    }
    release_current_bucket();

    while (end > 0) {
        const int64_t group_bucket_id = reserved[end - 1].bucket_id;
        const BucketState* group_identity =
            reserved[end - 1].bucket_identity.get();
        size_t start = end - 1;
        while (start > 0 && reserved[start - 1].bucket_id == group_bucket_id &&
               reserved[start - 1].bucket_identity.get() == group_identity) {
            --start;
        }

        BucketPtr bucket = FindBucket(group_bucket_id);
        if (bucket && bucket.get() == group_identity) {
            std::unique_lock<std::shared_mutex> bucket_lock(bucket->mutex);
            for (size_t i = end; i > start; --i) {
                const size_t req_idx = reserved[i - 1].request_index;
                UnreserveInBucketLocked(*bucket, requests[req_idx].key,
                                        results[req_idx].descriptor);
                mark_rolled_back(req_idx);
            }
        } else {
            for (size_t i = end; i > start; --i) {
                mark_rolled_back(reserved[i - 1].request_index);
            }
        }
        end = start;
    }

    return results;
}

bool ImmutableBucketAllocator::MarkCommitted(
    const std::string& key, const DistributedFSDescriptor& descriptor) {
    if (!initialized_.load(std::memory_order_acquire)) {
        LOG(ERROR) << "DFS commit rejected: reason=allocator_not_initialized"
                   << ", key=" << key << ", bucket_id=" << descriptor.shard_idx;
        return false;
    }
    if (descriptor.shard_idx < 0) {
        LOG(ERROR) << "DFS entry match failed: reason=invalid_bucket_id"
                   << ", key=" << key << ", bucket_id=" << descriptor.shard_idx
                   << ", offset=" << descriptor.offset;
        return false;
    }

    const int64_t bucket_id = static_cast<int64_t>(descriptor.shard_idx);
    BucketPtr bucket = FindRequestBucket(bucket_id);
    if (!bucket) {
        LOG(ERROR) << "DFS entry match failed: reason=bucket_not_found"
                   << ", key=" << key << ", bucket_id=" << descriptor.shard_idx
                   << ", offset=" << descriptor.offset;
        return false;
    }

    std::shared_lock<std::shared_mutex> bucket_lock(bucket->mutex);
    if (bucket->detached.load(std::memory_order_acquire) ||
        bucket->evicting.load(std::memory_order_acquire)) {
        LOG(ERROR) << "DFS commit rejected: reason=bucket_evicting"
                   << ", key=" << key << ", bucket_id=" << descriptor.shard_idx;
        return false;
    }
    auto* entry = FindMatchingEntryInBucketLocked(*bucket, key, descriptor,
                                                  /*verify_key_index=*/true);
    if (entry == nullptr) return false;

    int32_t expected = static_cast<int32_t>(BucketEntryState::PENDING);
    if (!entry->state.compare_exchange_strong(
            expected, static_cast<int32_t>(BucketEntryState::COMMITTED),
            std::memory_order_acq_rel, std::memory_order_acquire)) {
        if (expected == static_cast<int32_t>(BucketEntryState::COMMITTED)) {
            // Idempotent: a duplicate PutEnd for the same generation succeeds.
            return true;
        }
        LOG(ERROR) << "DFS commit rejected: reason=invalid_entry_state"
                   << ", key=" << key << ", bucket_id=" << descriptor.shard_idx
                   << ", state=" << expected;
        return false;
    }
    SaturatingSubAtomic(bucket->pending_entries, uint64_t{1});
    // PutEnd never touches a file. For the active bucket the transition is
    // simply part of the state that gets written when the bucket is sealed; for
    // an already sealed bucket (a reservation that committed after the switch)
    // the flag schedules a rewrite on the maintenance path.
    MarkMetaDirty(*bucket);
    return true;
}

void ImmutableBucketAllocator::Free(const std::string& key,
                                    const DistributedFSDescriptor& descriptor) {
    if (!initialized_.load(std::memory_order_acquire)) return;
    if (descriptor.shard_idx < 0) {
        LOG(ERROR) << "DFS entry match failed: reason=invalid_bucket_id"
                   << ", key=" << key << ", bucket_id=" << descriptor.shard_idx
                   << ", offset=" << descriptor.offset;
        return;
    }

    const int64_t bucket_id = static_cast<int64_t>(descriptor.shard_idx);
    BucketPtr bucket = FindRequestBucket(bucket_id);
    if (!bucket) return;

    std::shared_lock<std::shared_mutex> bucket_lock(bucket->mutex);
    if (bucket->detached.load(std::memory_order_acquire) ||
        bucket->evicting.load(std::memory_order_acquire))
        return;

    auto* entry = FindMatchingEntryInBucketLocked(*bucket, key, descriptor,
                                                  /*verify_key_index=*/false);
    if (entry == nullptr) {
        // Stale Free from a superseded generation: ignore it so it cannot
        // drop the allocation that replaced it.
        return;
    }

    const bool freed = key_index_.EraseIfMatchesAndApply(key, bucket_id, [&] {
        int32_t cur_state = entry->state.load(std::memory_order_acquire);
        while (IsLiveInt(cur_state)) {
            if (entry->state.compare_exchange_weak(
                    cur_state,
                    static_cast<int32_t>(BucketEntryState::TOMBSTONE),
                    std::memory_order_acq_rel, std::memory_order_acquire)) {
                if (cur_state ==
                    static_cast<int32_t>(BucketEntryState::PENDING)) {
                    SaturatingSubAtomic(bucket->pending_entries, uint64_t{1});
                }
                bucket->tombstones.fetch_add(1, std::memory_order_relaxed);
                SaturatingSubAtomic(bucket->live_bytes, entry->reserved_size);
                MarkMetaDirty(*bucket);
                return true;
            }
        }
        return false;
    });
    if (!freed) return;
    auto* scope = batch_scope_;
    if (scope && scope->allocator_ == this &&
        scope->sparse_.size() < BatchScope::kMaxEntries) {
        // Active/high-utilization buckets never needed LRU maintenance. Keep
        // that fast path free of request-context allocations as well.
        if (bucket->sealed.load(std::memory_order_acquire) &&
            IsLowUtilization(*bucket, low_utilization_threshold_)) {
            scope->sparse_.try_emplace(bucket_id, bucket);
        }
    } else {
        TrackLowUtilization(*bucket);
    }
}

size_t ImmutableBucketAllocator::FlushDirtyMetadata() {
    // With recovery disabled nothing here is ever recovered: no `.meta` file is
    // written, and the seal-time mtime refresh has no consumer either.
    if (!fs_adapter_ || !bucket_recovery_enabled_) {
        return 0;
    }

    struct PendingWrite {
        int64_t bucket_id = -1;
        BucketPtr bucket_identity;
    };
    std::vector<PendingWrite> pending;
    {
        std::shared_lock<std::shared_mutex> buckets_lock(buckets_mutex_);
        pending.reserve(buckets_.size());
        for (const auto& [bucket_id, bucket] : buckets_) {
            // An unsealed bucket is deliberately never written: it is still
            // being appended to, and its data is discarded on the next start.
            if (!bucket->sealed.load(std::memory_order_acquire) ||
                bucket->evicting.load(std::memory_order_acquire)) {
                continue;
            }
            const bool write_metadata =
                bucket->meta_dirty.load(std::memory_order_acquire);
            const bool touch_mtime =
                bucket_recovery_enabled_ &&
                bucket->mtime_dirty.load(std::memory_order_acquire);
            if (!write_metadata && !touch_mtime) {
                continue;
            }
            pending.push_back({bucket_id, bucket});
        }
    }
    if (pending.empty()) return 0;

    // Deterministic order keeps concurrent flushes from interleaving writes to
    // the same bucket in an unpredictable sequence.
    std::sort(pending.begin(), pending.end(),
              [](const PendingWrite& lhs, const PendingWrite& rhs) {
                  return lhs.bucket_id < rhs.bucket_id;
              });

    // Phase 1: serialize and persist every dirty `.meta` under MetadataIoStripe
    // so concurrent FlushDirtyMetadata() calls on the same bucket can never
    // write snapshots out of order.
    std::vector<PendingWrite> mtime_items;
    mtime_items.reserve(pending.size());
    size_t flushed = 0;
    for (const auto& item : pending) {
        std::shared_lock<std::shared_mutex> root_lock(
            metadata_io_root_mutex_);
        std::lock_guard<std::mutex> metadata_lock(
            MetadataIoStripe(item.bucket_id));

        BucketPtr bucket = FindBucket(item.bucket_id);
        if (!bucket || bucket.get() != item.bucket_identity.get() ||
            bucket->evicting.load(std::memory_order_acquire) ||
            !bucket->sealed.load(std::memory_order_acquire)) {
            continue;
        }

        bool write_metadata = false;
        bool touch_mtime = false;
        PersistedBucketMetadata snapshot;
        {
            std::shared_lock<std::shared_mutex> bucket_lock(bucket->mutex);
            if (bucket->evicting.load(std::memory_order_acquire)) {
                continue;
            }
            // Clear dirty flags BEFORE SnapshotLocked while holding
            // shared_lock(bucket->mutex). Any concurrent MarkCommitted/Free
            // either sets meta_dirty after our exchange (caught by the next
            // flush) or had its entry.state release-store precede our
            // acq_rel exchange (visible to SnapshotLocked).
            write_metadata =
                bucket->meta_dirty.exchange(false, std::memory_order_acq_rel);
            touch_mtime =
                bucket_recovery_enabled_ &&
                bucket->mtime_dirty.exchange(false, std::memory_order_acq_rel);
            if (write_metadata) {
                snapshot = SnapshotLocked(*bucket);
            }
        }

        if (write_metadata) {
            auto persisted = PersistMetadata(snapshot);
            if (!persisted) {
                // Put the flags back so a later tick retries the `.meta` write;
                // the mtime refresh rides along with it.
                BucketPtr current = FindBucket(item.bucket_id);
                if (current && current.get() == item.bucket_identity.get()) {
                    current->meta_dirty.store(true, std::memory_order_release);
                    if (touch_mtime) {
                        current->mtime_dirty.store(true,
                                                   std::memory_order_release);
                    }
                }
                continue;
            }
            ++flushed;
        }
        if (touch_mtime) mtime_items.push_back(item);
    }

    // Phase 2: refresh mtime on the sealed data files, one open per bucket.
    for (const auto& item : mtime_items) {
        BucketPtr bucket = FindBucket(item.bucket_id);
        const bool still_ours =
            bucket && bucket.get() == item.bucket_identity.get() &&
            !bucket->evicting.load(std::memory_order_acquire) &&
            !bucket->frozen.load(std::memory_order_acquire);
        if (!still_ours) continue;

        const int status = mooncake::ext::DfeProvider::Instance().SealBucket(
            BucketDataPath(item.bucket_id));
        if (status != MOONCAKE_EXT_STATUS_OK) {
            if (status == MOONCAKE_EXT_STATUS_UNAVAILABLE ||
                status == MOONCAKE_EXT_STATUS_DISABLED ||
                status == MOONCAKE_EXT_STATUS_NOT_SUPPORTED) {
                if (!provider_seal_notification_enabled_.exchange(
                        false, std::memory_order_acq_rel)) {
                    break;
                }
            }
            static DfsLogLimiter log_limiter;
            if (auto suppressed = log_limiter.ShouldLog()) {
                LOG(WARNING) << "Failed to finalize DFS bucket, bucket_id="
                             << item.bucket_id << ", status=" << status
                             << ", suppressed=" << *suppressed;
            }
            if (status == MOONCAKE_EXT_STATUS_UNAVAILABLE ||
                status == MOONCAKE_EXT_STATUS_DISABLED ||
                status == MOONCAKE_EXT_STATUS_NOT_SUPPORTED) {
                break;
            }
        }
    }
    return flushed;
}

void ImmutableBucketAllocator::UpdateAccess(
    const std::string& key, const DistributedFSDescriptor& descriptor) {
    if (!IsInitialized() || descriptor.shard_idx < 0 ||
        descriptor.shard_idx ==
            active_bucket_id_.load(std::memory_order_relaxed))
        return;
    auto* scope = batch_scope_;
    if (scope && scope->allocator_ == this &&
        scope->accesses_.size() < BatchScope::kMaxEntries) {
        scope->accesses_.push_back({key, descriptor});
        return;
    }
    UpdateAccessImmediate(key, descriptor);
}

bool ImmutableBucketAllocator::UpdateAccessImmediate(
    const std::string& key, const DistributedFSDescriptor& descriptor) {
    if (!IsInitialized() || descriptor.shard_idx < 0) return true;
    const int64_t bucket_id = descriptor.shard_idx;
    if (bucket_id == active_bucket_id_.load(std::memory_order_relaxed))
        return true;
    auto bucket = FindRequestBucket(bucket_id);
    if (!bucket) return false;
    const int64_t now_ns = CurrentTimeNs();
    constexpr int64_t kLruTouchIntervalNs = 1'000'000'000LL;
    int64_t prev_touch =
        bucket->last_lru_touch_ns.load(std::memory_order_relaxed);
    if (prev_touch != 0 && now_ns - prev_touch < kLruTouchIntervalNs)
        return true;
    {
        std::shared_lock<std::shared_mutex> lock(bucket->mutex);
        if (bucket->detached.load(std::memory_order_acquire) ||
            bucket->frozen.load(std::memory_order_acquire) ||
            bucket->evicting.load(std::memory_order_acquire))
            return true;
        auto* entry =
            FindMatchingEntryInBucketLocked(*bucket, key, descriptor, false);
        if (!entry || !IsLiveInt(entry->state.load(std::memory_order_acquire)))
            return false;
        if (!bucket->last_lru_touch_ns.compare_exchange_strong(
                prev_touch, now_ns, std::memory_order_acq_rel,
                std::memory_order_relaxed))
            return true;
    }
    TouchLru(bucket_id, now_ns, bucket.get());
    return true;
}

uint64_t ImmutableBucketAllocator::GetTotalCapacity() const {
    // A fixed denominator: watermarks must not move as buckets come and go,
    // or deleting a bucket would shrink capacity in lockstep with usage and
    // eviction would never converge.
    const int64_t max_buckets =
        max_bucket_count_.load(std::memory_order_acquire);
    if (max_buckets > 0) {
        return static_cast<uint64_t>(max_buckets) * bucket_capacity_;
    }
    return static_cast<uint64_t>(
               bucket_count_.load(std::memory_order_acquire)) *
           bucket_capacity_;
}

uint64_t ImmutableBucketAllocator::UsedBytesLocked() const {
    // Physical reservation, not live bytes: an append-only bucket keeps its
    // whole reserved prefix until the bucket itself is evicted.
    return total_used_bytes_.load(std::memory_order_relaxed);
}

uint64_t ImmutableBucketAllocator::GetUsedBytes() const {
    return total_used_bytes_.load(std::memory_order_acquire);
}

tl::expected<ImmutableBucketAllocator::MaxBucketCountResult, ErrorCode>
ImmutableBucketAllocator::SetMaxBucketCount(int64_t new_max_bucket_count) {
    if (new_max_bucket_count < 0 ||
        (new_max_bucket_count > 0 &&
         static_cast<uint64_t>(new_max_bucket_count) >
             std::numeric_limits<uint64_t>::max() / bucket_capacity_)) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    std::vector<int64_t> removed_ready_buckets;
    std::vector<BucketPtr> erased_buckets;
    int64_t old = 0;
    {
        std::lock_guard<std::mutex> pool_lock(pool_mutex_);
        old = max_bucket_count_.load(std::memory_order_relaxed);
        max_bucket_count_.store(new_max_bucket_count,
                                std::memory_order_release);

        if (new_max_bucket_count > 0 && !ready_bucket_ids_.empty()) {
            std::unique_lock<std::shared_mutex> buckets_lock(buckets_mutex_);
            while (buckets_.size() >
                       static_cast<size_t>(new_max_bucket_count) &&
                   !ready_bucket_ids_.empty()) {
                const int64_t bucket_id = ready_bucket_ids_.back();
                ready_bucket_ids_.pop_back();
                auto it = buckets_.find(bucket_id);
                if (it == buckets_.end() ||
                    !it->second->ready.load(std::memory_order_acquire)) {
                    continue;
                }
                SubUsedBytes(
                    it->second->append_offset.load(std::memory_order_relaxed));
                it->second->detached.store(true, std::memory_order_release);
                erased_buckets.push_back(std::move(it->second));
                buckets_.erase(it);
                SyncBucketCountLocked();
                removed_ready_buckets.push_back(bucket_id);
            }
            if (!removed_ready_buckets.empty()) {
                PublishBucketIdSnapshotLocked();
            }
        }
        if (new_max_bucket_count > old) {
            bucket_creation_retry_after_ =
                std::chrono::steady_clock::time_point::min();
        }
        UpdateBucketPoolMetricsLocked();
    }
    erased_buckets.clear();

    bucket_pool_cv_.notify_all();
    return MaxBucketCountResult{old, std::move(removed_ready_buckets)};
}

ImmutableBucketAllocator::RuntimeTuning
ImmutableBucketAllocator::GetRuntimeTuning() const {
    RuntimeTuning tuning;
    std::lock_guard<std::mutex> lock(pool_mutex_);
    tuning.ready_bucket_target = static_cast<int64_t>(ready_bucket_target_);
    tuning.bucket_allocation_timeout_ms =
        bucket_allocation_timeout_ms_.load(std::memory_order_acquire);
    tuning.eviction_high_watermark = eviction_high_watermark_;
    tuning.eviction_low_watermark = eviction_low_watermark_;
    tuning.eviction_check_interval_seconds =
        eviction_check_interval_seconds_.load(std::memory_order_acquire);
    return tuning;
}

tl::expected<ImmutableBucketAllocator::RuntimeTuningResult, ErrorCode>
ImmutableBucketAllocator::ApplyRuntimeTuning(const RuntimeTuningUpdate& update,
                                             std::string* error_message) {
    const auto invalid = [error_message](std::string message) {
        if (error_message != nullptr) *error_message = message;
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    };
    if (update.ready_bucket_target.has_value() &&
        *update.ready_bucket_target <= 0) {
        return invalid("ready_bucket_target must be positive");
    }
    if (update.bucket_allocation_timeout_ms.has_value() &&
        (*update.bucket_allocation_timeout_ms <= 0 ||
         *update.bucket_allocation_timeout_ms >
             kMaxDfsRuntimeBucketAllocationTimeoutMs)) {
        return invalid("bucket_allocation_timeout_ms must be in [1, 600000]");
    }
    if (update.eviction_check_interval_seconds.has_value() &&
        (*update.eviction_check_interval_seconds <= 0 ||
         *update.eviction_check_interval_seconds >
             kMaxDfsRuntimeEvictionIntervalSeconds)) {
        return invalid(
            "eviction_check_interval_seconds must be in [1, 3600]");
    }
    const auto valid_watermark = [](double value) {
        return value >= 0.0 && value <= 1.0;
    };
    if (update.eviction_high_watermark.has_value() &&
        !valid_watermark(*update.eviction_high_watermark)) {
        return invalid("eviction_high_watermark must be in [0, 1]");
    }
    if (update.eviction_low_watermark.has_value() &&
        !valid_watermark(*update.eviction_low_watermark)) {
        return invalid("eviction_low_watermark must be in [0, 1]");
    }
    RuntimeTuning previous;
    RuntimeTuning applied;
    {
        std::lock_guard<std::mutex> lock(pool_mutex_);
        if (!initialized_.load(std::memory_order_acquire)) {
            if (error_message != nullptr) {
                *error_message = "bucket allocator is not initialized";
            }
            return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        }
        previous.ready_bucket_target =
            static_cast<int64_t>(ready_bucket_target_);
        previous.bucket_allocation_timeout_ms =
            bucket_allocation_timeout_ms_.load(std::memory_order_acquire);
        previous.eviction_high_watermark = eviction_high_watermark_;
        previous.eviction_low_watermark = eviction_low_watermark_;
        previous.eviction_check_interval_seconds =
            eviction_check_interval_seconds_.load(std::memory_order_acquire);

        const double next_high = update.eviction_high_watermark.value_or(
            eviction_high_watermark_);
        const double next_low =
            update.eviction_low_watermark.value_or(eviction_low_watermark_);
        // Cross-field validation uses the merged result, so updating only one
        // side is checked against the other side's current value.
        if (!(next_low >= 0.0 && next_low < next_high && next_high <= 1.0)) {
            return invalid("eviction_low_watermark must be less than "
                           "eviction_high_watermark");
        }

        const size_t previous_ready_target = ready_bucket_target_;
        // max_bucket_count_ <= 0 means unlimited, so it cannot bound the
        // ready target. Only a positive cap imposes a ceiling.
        const int64_t max_buckets =
            max_bucket_count_.load(std::memory_order_relaxed);
        if (update.ready_bucket_target.has_value() && max_buckets > 0 &&
            *update.ready_bucket_target > max_buckets) {
            return invalid("ready_bucket_target cannot exceed "
                           "max_bucket_count");
        }
        if (update.ready_bucket_target.has_value() &&
            *update.ready_bucket_target > 0 &&
            (bucket_create_worker_count_.load(std::memory_order_acquire) == 0 ||
             stop_bucket_workers_)) {
            // Keep the worker-availability check under pool_mutex_:
            // StopBucketWorkers changes both flags under this lock, so a
            // concurrent update cannot enable a ready pool after its workers
            // have started shutting down.
            if (error_message != nullptr) {
                *error_message =
                    "ready_bucket_target requires active bucket creation "
                    "workers";
            }
            return tl::make_unexpected(
                ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
        }
        if (update.ready_bucket_target.has_value()) {
            ready_bucket_target_ =
                static_cast<size_t>(*update.ready_bucket_target);
        }
        if (update.bucket_allocation_timeout_ms.has_value()) {
            bucket_allocation_timeout_ms_.store(
                *update.bucket_allocation_timeout_ms,
                std::memory_order_release);
        }
        if (update.eviction_high_watermark.has_value()) {
            eviction_high_watermark_ = *update.eviction_high_watermark;
        }
        if (update.eviction_low_watermark.has_value()) {
            eviction_low_watermark_ = *update.eviction_low_watermark;
        }
        if (update.eviction_check_interval_seconds.has_value()) {
            eviction_check_interval_seconds_.store(
                *update.eviction_check_interval_seconds,
                std::memory_order_release);
        }
        // A larger ready target needs worker wakeups; a cleared creation
        // backoff lets them run on the next refill request.
        if (ready_bucket_target_ > previous_ready_target) {
            bucket_creation_retry_after_ =
                std::chrono::steady_clock::time_point::min();
        }
        UpdateBucketPoolMetricsLocked();
        applied.ready_bucket_target =
            static_cast<int64_t>(ready_bucket_target_);
        applied.bucket_allocation_timeout_ms =
            bucket_allocation_timeout_ms_.load(std::memory_order_acquire);
        applied.eviction_high_watermark = eviction_high_watermark_;
        applied.eviction_low_watermark = eviction_low_watermark_;
        applied.eviction_check_interval_seconds =
            eviction_check_interval_seconds_.load(std::memory_order_acquire);
    }

    bucket_pool_cv_.notify_all();
    LOG(INFO) << "Dynamic DFS bucket tuning applied"
              << ", ready_bucket_target=" << previous.ready_bucket_target << "->"
              << applied.ready_bucket_target
              << ", bucket_allocation_timeout_ms="
              << previous.bucket_allocation_timeout_ms << "->"
              << applied.bucket_allocation_timeout_ms
              << ", eviction_high_watermark="
              << previous.eviction_high_watermark << "->"
              << applied.eviction_high_watermark
              << ", eviction_low_watermark=" << previous.eviction_low_watermark
              << "->" << applied.eviction_low_watermark
              << ", eviction_check_interval_seconds="
              << previous.eviction_check_interval_seconds << "->"
              << applied.eviction_check_interval_seconds;
    return RuntimeTuningResult{std::move(previous), std::move(applied)};
}

void ImmutableBucketAllocator::DeleteBucketFilesForRuntimeTuning(
    int64_t bucket_id) {
    DeleteBucketFiles(bucket_id);
}

size_t ImmutableBucketAllocator::GetBucketCount() const {
    return bucket_count_.load(std::memory_order_acquire);
}

uint64_t ImmutableBucketAllocator::GetFileCount() const {
    return static_cast<uint64_t>(GetBucketCount());
}

std::shared_ptr<const ImmutableBucketAllocator::BucketIdSnapshot>
ImmutableBucketAllocator::GetBucketIdSnapshot() const {
    return std::atomic_load_explicit(&bucket_id_snapshot_,
                                     std::memory_order_acquire);
}

bool ImmutableBucketAllocator::DiscardMissingBucketIfEmpty(int64_t bucket_id) {
    BucketPtr erased;
    {
        std::shared_lock<std::shared_mutex> root_lock(
            metadata_io_root_mutex_);
        std::lock_guard<std::mutex> metadata_lock(MetadataIoStripe(bucket_id));
        {
            std::lock_guard<std::mutex> pool_lock(pool_mutex_);
            std::unique_lock<std::shared_mutex> buckets_lock(buckets_mutex_);
            auto it = buckets_.find(bucket_id);
            if (it == buckets_.end()) return true;

            const BucketPtr& bucket = it->second;
            {
                std::unique_lock<std::shared_mutex> bucket_lock(bucket->mutex);
                if (bucket->live_bytes.load(std::memory_order_acquire) != 0 ||
                    bucket->frozen.load(std::memory_order_acquire)) {
                    return false;
                }
                bucket->detached.store(true, std::memory_order_release);
            }

            auto ready_it = std::find(ready_bucket_ids_.begin(),
                                      ready_bucket_ids_.end(), bucket_id);
            if (ready_it != ready_bucket_ids_.end()) {
                ready_bucket_ids_.erase(ready_it);
            }
            SubUsedBytes(bucket->append_offset.load(std::memory_order_relaxed));
            erased = std::move(it->second);
            buckets_.erase(it);
            SyncBucketCountLocked();
            PublishBucketIdSnapshotLocked();
            buckets_lock.unlock();

            int64_t expected_active = bucket_id;
            active_bucket_id_.compare_exchange_strong(
                expected_active, -1, std::memory_order_acq_rel,
                std::memory_order_relaxed);
            RemoveFromLru(bucket_id);
            RemoveFromLowUtilization(bucket_id);
            UpdateBucketPoolMetricsLocked();
        }
        erased.reset();
        // The data file was already observed missing. Remove a possible stale
        // metadata file and wake the refill worker so discarded ready capacity
        // is replaced.
        DeleteBucketFiles(bucket_id);
    }
    bucket_pool_cv_.notify_all();
    return true;
}

void ImmutableBucketAllocator::PublishBucketIdSnapshotLocked() {
    auto snapshot = std::make_shared<BucketIdSnapshot>();
    snapshot->version = bucket_snapshot_version_.load(
                            std::memory_order_relaxed) +
                        1;
    snapshot->bucket_ids.reserve(buckets_.size());
    for (const auto& [bucket_id, bucket] : buckets_) {
        snapshot->bucket_ids.push_back(bucket_id);
    }
    bucket_snapshot_version_.store(snapshot->version,
                                   std::memory_order_relaxed);
    std::atomic_store_explicit(
        &bucket_id_snapshot_,
        std::shared_ptr<const BucketIdSnapshot>(std::move(snapshot)),
        std::memory_order_release);
}

std::optional<int64_t> ImmutableBucketAllocator::GetBucketIdForKey(
    const std::string& key) const {
    return key_index_.FindBucket(key);
}

std::vector<ImmutableBucketAllocator::RecoveredReplica>
ImmutableBucketAllocator::TakeRecoveredReplicas() {
    std::lock_guard<std::mutex> lock(pool_mutex_);
    return std::move(recovered_replicas_);
}

// === eviction ===

ImmutableBucketAllocator::PendingEviction
ImmutableBucketAllocator::PrepareEviction() {
    return PrepareEvictionInternal(/*force_one=*/false);
}

ImmutableBucketAllocator::PendingEviction
ImmutableBucketAllocator::PrepareInvalidation(int64_t bucket_id) {
    return PrepareInvalidationInternal(bucket_id);
}

bool ImmutableBucketAllocator::HasBucket(int64_t bucket_id) const {
    std::shared_lock<std::shared_mutex> lock(buckets_mutex_);
    return buckets_.contains(bucket_id);
}

bool ImmutableBucketAllocator::IsBucketEvicting(int64_t bucket_id) const {
    BucketPtr bucket = FindBucket(bucket_id);
    return bucket && bucket->evicting.load(std::memory_order_acquire);
}

tl::expected<bool, ErrorCode>
ImmutableBucketAllocator::IsBucketDataFilePresent(int64_t bucket_id) const {
    if (bucket_id < 0) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    const auto root_present = fs_adapter_->FileExists(fsdir_);
    if (!root_present || !*root_present) {
        LOG(WARNING) << "Cannot verify DFS bucket directory " << fsdir_
                     << ": filesystem is unavailable";
        return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
    }
    return fs_adapter_->FileExists(BucketDataPath(bucket_id));
}

ImmutableBucketAllocator::PendingEviction
ImmutableBucketAllocator::PrepareInvalidationInternal(int64_t bucket_id) {
    PendingEviction pending;
    if (!initialized_.load(std::memory_order_acquire) || bucket_id < 0) {
        return pending;
    }

    BucketPtr victim;
    {
        std::lock_guard<std::mutex> pool_lock(pool_mutex_);
        victim = FindBucket(bucket_id);
        if (!victim) return pending;

        std::unique_lock<std::shared_mutex> write_lock(victim->mutex);
        if (victim->frozen.load(std::memory_order_relaxed) ||
            victim->evicting.load(std::memory_order_relaxed) ||
            victim->pending_entries.load(std::memory_order_acquire) != 0) {
            return pending;
        }
        const bool was_active =
            active_bucket_id_.load(std::memory_order_relaxed) == bucket_id;
        victim->frozen.store(true, std::memory_order_release);
        if (!victim->sealed.load(std::memory_order_acquire)) {
            if (bucket_recovery_enabled_) {
                victim->meta_dirty.store(true, std::memory_order_release);
            }
            if (provider_seal_notification_enabled_.load(
                    std::memory_order_acquire)) {
                victim->mtime_dirty.store(true, std::memory_order_release);
            }
            victim->sealed.store(true, std::memory_order_release);
        }
        if (was_active) {
            active_bucket_id_.store(-1, std::memory_order_release);
            RequestRefillLocked();
        }
    }

    std::vector<DfsAllocatorInterface::EvictionCandidate> candidates;
    {
        std::shared_lock<std::shared_mutex> read_lock(victim->mutex);
        const size_t entry_count = victim->entries.size();
        const uint64_t tombstones =
            victim->tombstones.load(std::memory_order_relaxed);
        candidates.reserve(entry_count > tombstones ? entry_count - tombstones
                                                    : 0);
        for (const auto& [key, entry] : victim->entries) {
            if (!IsLiveInt(entry.state.load(std::memory_order_acquire))) {
                continue;
            }
            auto layout = RebuildBucketEntryLayout(entry.entry_offset,
                                                   entry.value_size, alignment_);
            if (!layout) {
                LOG(ERROR) << "Skipping DFS invalidation of bucket " << bucket_id
                           << ": entry for key " << key
                           << " has an inconsistent layout";
                read_lock.unlock();
                std::unique_lock<std::shared_mutex> write_lock(victim->mutex);
                victim->frozen.store(false, std::memory_order_release);
                return pending;
            }
            DfsAllocatorInterface::EvictionCandidate candidate;
            candidate.key = key;
            candidate.shard_idx = static_cast<int>(bucket_id);
            candidate.offset = layout->offset;
            candidate.descriptor =
                MakeBucketDescriptor(*layout, bucket_id, entry.generation);
            candidates.push_back(std::move(candidate));
        }
    }

    {
        std::lock_guard<std::mutex> lru_lock(lru_mutex_);
        RemoveFromLruLocked(bucket_id);
        RemoveFromLowUtilizationLocked(bucket_id);
    }

    pending.invalidation_ = true;
    pending.owner_ = this;
    pending.bucket_id_ = bucket_id;
    pending.bucket_identity_ = std::move(victim);
    pending.candidates_ = std::move(candidates);
    return pending;
}

ImmutableBucketAllocator::PendingEviction
ImmutableBucketAllocator::PrepareEvictionForAllocationFailure() {
    return PrepareEvictionInternal(/*force_one=*/true);
}

ImmutableBucketAllocator::PendingEviction
ImmutableBucketAllocator::PrepareEvictionForLowUtilization(double threshold) {
    if (threshold <= 0.0 || threshold >= 1.0) {
        return {};
    }
    return PrepareEvictionInternal(/*force_one=*/false, threshold);
}

bool ImmutableBucketAllocator::DeleteFailureBacklogFull(bool force_one) const {
    // Async regular eviction brakes on the first unrecovered failure so a
    // filesystem outage cannot drain Master metadata across many buckets at
    // once. Forced (synchronous) and sync-mode paths keep tolerating one bad
    // bucket (limit 2).
    const size_t limit =
        (!force_one && bucket_delete_concurrency_ > 0) ? 1 : 2;
    return failed_delete_bucket_count_.load(std::memory_order_acquire) >= limit;
}

ImmutableBucketAllocator::PendingEviction
ImmutableBucketAllocator::PrepareEvictionInternal(
    bool force_one, double low_utilization_threshold) {
    PendingEviction pending;
    if (!initialized_.load(std::memory_order_acquire)) return pending;

    const bool prioritize_low_utilization =
        low_utilization_threshold > 0.0 && low_utilization_threshold < 1.0;
    const bool use_low_utilization_index =
        prioritize_low_utilization && low_utilization_threshold_ > 0.0 &&
        low_utilization_threshold_ < 1.0 &&
        low_utilization_threshold <= low_utilization_threshold_;

    {
        std::unique_lock<std::mutex> lock(pool_mutex_);
        const size_t max_inflight_deletes =
            bucket_delete_concurrency_ > 0
                ? std::max<size_t>(bucket_delete_concurrency_ * 2, 16)
                : 0;
        if (!force_one && max_inflight_deletes > 0) {
            delete_cv_.wait(lock, [this, max_inflight_deletes] {
                return !initialized_.load(std::memory_order_acquire) ||
                       stop_bucket_workers_ || DeleteFailureBacklogFull() ||
                       async_deletes_in_flight_ < max_inflight_deletes;
            });
            if (!initialized_.load(std::memory_order_acquire) ||
                stop_bucket_workers_) {
                return pending;
            }
        }
        if (DeleteFailureBacklogFull(force_one)) return pending;

        const int64_t max_buckets =
            max_bucket_count_.load(std::memory_order_relaxed);
        const uint64_t capacity =
            max_buckets > 0
                ? static_cast<uint64_t>(max_buckets) * bucket_capacity_
                : static_cast<uint64_t>(
                      bucket_count_.load(std::memory_order_acquire)) *
                      bucket_capacity_;
        if (capacity == 0) return pending;

        const uint64_t total_used = UsedBytesLocked();
        const uint64_t deleting_bytes =
            async_delete_bytes_.load(std::memory_order_acquire);
        const uint64_t effective_used =
            total_used >= deleting_bytes ? total_used - deleting_bytes : 0;
        const double usage =
            static_cast<double>(effective_used) / static_cast<double>(capacity);
        if (!force_one && !prioritize_low_utilization) {
            if (usage >= eviction_high_watermark_) {
                eviction_active_ = true;
            }
            if (!eviction_active_) return pending;
            if (usage <= eviction_low_watermark_) {
                eviction_active_ = false;
                return pending;
            }
        }
    }

    BucketPtr victim;
    constexpr size_t kCandidateChunk = 64;
    size_t remaining;
    {
        std::lock_guard<std::mutex> lock(lru_mutex_);
        remaining = use_low_utilization_index ? low_utilization_buckets_.size()
                                              : lru_list_.size();
    }
    while (!victim && remaining > 0) {
        std::vector<int64_t> candidate_ids;
        candidate_ids.reserve(kCandidateChunk);
        {
            std::lock_guard<std::mutex> lru_lock(lru_mutex_);
            auto& list = use_low_utilization_index ? low_utilization_buckets_
                                                   : lru_list_;
            auto& index =
                use_low_utilization_index ? low_utilization_index_ : lru_index_;
            auto& next = use_low_utilization_index ? low_utilization_scan_next_
                                                   : lru_scan_next_;
            if (list.empty()) break;
            auto it = use_low_utilization_index ? list.begin()
                                                : std::prev(list.end());
            if (next) {
                const auto saved = index.find(*next);
                if (saved != index.end()) it = saved->second;
            }
            const size_t visits =
                std::min({remaining, kCandidateChunk, list.size()});
            const int64_t active =
                active_bucket_id_.load(std::memory_order_relaxed);
            for (size_t visited = 0; visited < visits; ++visited) {
                if (*it != active) candidate_ids.push_back(*it);
                if (use_low_utilization_index) {
                    if (++it == list.end()) it = list.begin();
                } else {
                    if (it == list.begin()) it = list.end();
                    --it;
                }
            }
            next = *it;  // Store an ID, never an iterator across unlocks.
            remaining -= visits;
        }

        for (const int64_t candidate_id : candidate_ids) {
            if (candidate_id ==
                active_bucket_id_.load(std::memory_order_acquire)) {
                continue;
            }
            BucketPtr candidate = FindBucket(candidate_id);
            if (!candidate) continue;
            if (candidate->ready.load(std::memory_order_acquire) ||
                candidate->frozen.load(std::memory_order_acquire) ||
                candidate->evicting.load(std::memory_order_acquire) ||
                candidate->pending_entries.load(std::memory_order_acquire) !=
                    0) {
                continue;
            }
            if (prioritize_low_utilization &&
                !IsLowUtilization(*candidate, low_utilization_threshold)) {
                continue;
            }

            std::unique_lock<std::shared_mutex> write_lock(candidate->mutex);
            if (candidate_id ==
                    active_bucket_id_.load(std::memory_order_acquire) ||
                candidate->ready.load(std::memory_order_relaxed) ||
                candidate->frozen.load(std::memory_order_relaxed) ||
                candidate->evicting.load(std::memory_order_relaxed) ||
                candidate->pending_entries.load(std::memory_order_acquire) !=
                    0) {
                continue;
            }
            if (prioritize_low_utilization &&
                !IsLowUtilization(*candidate, low_utilization_threshold)) {
                continue;
            }

            candidate->frozen.store(true, std::memory_order_release);
            // If the master rejects eviction, normal maintenance can persist
            // this sealed state; preparing eviction itself does no metadata
            // I/O.
            if (!candidate->sealed.load(std::memory_order_acquire)) {
                if (bucket_recovery_enabled_) {
                    candidate->meta_dirty.store(true,
                                                std::memory_order_release);
                }
                if (provider_seal_notification_enabled_.load(
                        std::memory_order_acquire)) {
                    candidate->mtime_dirty.store(true,
                                                 std::memory_order_release);
                }
                candidate->sealed.store(true, std::memory_order_release);
            }
            victim = std::move(candidate);
            break;
        }
    }
    if (!victim) return pending;

    std::vector<DfsAllocatorInterface::EvictionCandidate> candidates;
    {
        // Downgrade to shared_lock while copying entries; frozen == true prevents
        // new allocations, while concurrent Free/Flush only take shared_lock.
        std::shared_lock<std::shared_mutex> read_lock(victim->mutex);
        const size_t entry_count = victim->entries.size();
        const uint64_t tombstones =
            victim->tombstones.load(std::memory_order_relaxed);
        candidates.reserve(entry_count > tombstones ? entry_count - tombstones
                                                    : 0);
        for (const auto& [key, entry] : victim->entries) {
            if (!IsLiveInt(entry.state.load(std::memory_order_acquire))) {
                continue;
            }
            auto layout = RebuildBucketEntryLayout(entry.entry_offset,
                                                   entry.value_size, alignment_);
            if (!layout) {
                LOG(ERROR) << "Skipping DFS eviction of bucket "
                           << victim->bucket_id << ": entry for key " << key
                           << " has an inconsistent layout";
                read_lock.unlock();
                std::unique_lock<std::shared_mutex> write_lock(victim->mutex);
                victim->frozen.store(false, std::memory_order_release);
                return pending;
            }
            DfsAllocatorInterface::EvictionCandidate candidate;
            candidate.key = key;
            candidate.shard_idx = static_cast<int>(victim->bucket_id);
            candidate.offset = layout->offset;
            candidate.descriptor = MakeBucketDescriptor(
                *layout, victim->bucket_id, entry.generation);
            candidates.push_back(std::move(candidate));
        }
    }

    {
        std::lock_guard<std::mutex> lru_lock(lru_mutex_);
        // Successful selection starts the next round at the cold end again.
        (use_low_utilization_index ? low_utilization_scan_next_
                                   : lru_scan_next_)
            .reset();
        RemoveFromLruLocked(victim->bucket_id);
        RemoveFromLowUtilizationLocked(victim->bucket_id);
    }

    pending.owner_ = this;
    pending.force_one_ = force_one;
    pending.bucket_id_ = victim->bucket_id;
    pending.bucket_identity_ = std::move(victim);
    pending.candidates_ = std::move(candidates);
    return pending;
}

tl::expected<ImmutableBucketAllocator::EvictedBucket, ErrorCode>
ImmutableBucketAllocator::CommitEvictionLogical(PendingEviction&& pending) {
    if (!initialized_.load(std::memory_order_acquire) ||
        pending.owner_ != this || pending.bucket_id_ < 0) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    BucketPtr victim = FindBucket(pending.bucket_id_);
    if (!victim || victim.get() != pending.bucket_identity_.get()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    {
        std::unique_lock<std::shared_mutex> bucket_lock(victim->mutex);
        if (!initialized_.load(std::memory_order_acquire) ||
            !victim->frozen.load(std::memory_order_acquire) ||
            victim->evicting.load(std::memory_order_relaxed) ||
            victim->pending_entries.load(std::memory_order_acquire) != 0) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        // Already committed buckets may still fail later; this gates new
        // commits only.
        if (!pending.invalidation_ &&
            DeleteFailureBacklogFull(pending.force_one_)) {
            bucket_lock.unlock();
            AbortEviction(std::move(pending), /*demote=*/false);
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        victim->evicting.store(true, std::memory_order_release);
    }

    evicting_bucket_count_.fetch_add(1, std::memory_order_acq_rel);
    RemoveFromLowUtilization(pending.bucket_id_);
    MasterMetricManager::instance().add_dfs_bucket_pending_deletion(
        1, static_cast<int64_t>(
               victim->append_offset.load(std::memory_order_relaxed)));

    key_index_.BatchEraseIfMatches(pending.bucket_id_, pending.candidates_);

    EvictedBucket bucket;
    bucket.bucket_id_ = pending.bucket_id_;
    bucket.identity_ = std::move(pending.bucket_identity_);
    pending.owner_ = nullptr;
    return bucket;
}

tl::expected<void, ErrorCode> ImmutableBucketAllocator::DeleteEvictedBucket(
    EvictedBucket&& bucket) {
    if (bucket.bucket_id_ < 0) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    const int64_t bucket_id = bucket.bucket_id_;
    BucketPtr erased;
    {
        // Serialize with metadata flush per bucket stripe and root retirement.
        // A retired token must never touch paths that may now belong to a
        // replacement filesystem root.
        std::shared_lock<std::shared_mutex> root_lock(
            metadata_io_root_mutex_);
        std::lock_guard<std::mutex> metadata_lock(MetadataIoStripe(bucket_id));
        {
            BucketPtr state = FindBucket(bucket_id);
            if (!initialized_.load(std::memory_order_acquire) || !state ||
                state.get() != bucket.identity_.get() ||
                !state->evicting.load(std::memory_order_acquire)) {
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            }
            std::shared_lock<std::shared_mutex> bucket_lock(state->mutex);
            if ((state->delete_after &&
                 *state->delete_after > std::chrono::system_clock::now()) ||
                state->delete_retry_after > std::chrono::steady_clock::now()) {
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            }
        }

        const std::string data_path = BucketDataPath(bucket_id);
        const std::string meta_path =
            bucket_recovery_enabled_ ? BucketMetaPath(bucket_id) : std::string{};
        for (const auto& path : {meta_path, data_path}) {
            if (path.empty()) continue;
            auto deleted = fs_adapter_->DeleteFile(path);
            if (!deleted && deleted.error() != ErrorCode::FILE_NOT_FOUND) {
                BucketPtr state = FindBucket(bucket_id);
                if (state && state.get() == bucket.identity_.get()) {
                    std::unique_lock<std::shared_mutex> bucket_lock(
                        state->mutex);
                    if (state->delete_failures == 0) {
                        failed_delete_bucket_count_.fetch_add(
                            1, std::memory_order_acq_rel);
                    }
                    // Saturate at seven failures: 1, 2, 4, 8, 16, 32, then 60s.
                    state->delete_failures =
                        std::min<int>(state->delete_failures + 1, 7);
                    auto delay = std::chrono::seconds(1);
                    for (int i = 1; i < state->delete_failures; ++i) {
                        delay = std::min(delay * 2, std::chrono::seconds(60));
                    }
                    state->delete_retry_after =
                        std::chrono::steady_clock::now() + delay;
                    if (!state->delete_after) {
                        state->delete_after =
                            std::chrono::system_clock::time_point{};
                    }
                }
                MasterMetricManager::instance()
                    .inc_dfs_bucket_delete_failures();
                static DfsLogLimiter log_limiter;
                if (auto suppressed = log_limiter.ShouldLog()) {
                    LOG(ERROR)
                        << "DFS bucket deletion failed; capacity reserved for "
                           "retry"
                        << ", bucket_id=" << bucket_id << ", path=" << path
                        << ", error=" << deleted.error()
                        << ", suppressed=" << *suppressed;
                }
                return tl::make_unexpected(deleted.error());
            }
        }

        {
            std::unique_lock<std::shared_mutex> buckets_lock(buckets_mutex_);
            auto it = buckets_.find(bucket_id);
            if (it != buckets_.end() &&
                it->second.get() == bucket.identity_.get()) {
                it->second->detached.store(true, std::memory_order_release);
                erased = std::move(it->second);
                buckets_.erase(it);
                SyncBucketCountLocked();
                PublishBucketIdSnapshotLocked();
            }
        }
        if (erased) {
            const uint64_t append_offset =
                erased->append_offset.load(std::memory_order_relaxed);
            SubUsedBytes(append_offset);
            const bool was_delete_in_flight =
                erased->delete_in_flight.exchange(false,
                                                  std::memory_order_acq_rel);
            bool had_delete_failures = false;
            {
                std::shared_lock<std::shared_mutex> bucket_lock(erased->mutex);
                had_delete_failures = erased->delete_failures != 0;
            }
            if (erased->evicting.load(std::memory_order_acquire)) {
                SaturatingSubAtomic(evicting_bucket_count_, size_t{1});
                if (had_delete_failures) {
                    SaturatingSubAtomic(failed_delete_bucket_count_, size_t{1});
                }
            }
            MasterMetricManager::instance().add_dfs_bucket_pending_deletion(
                -1, -static_cast<int64_t>(append_offset));
            RemoveFromLowUtilization(bucket_id);
            {
                std::lock_guard<std::mutex> pool_lock(pool_mutex_);
                if (was_delete_in_flight) {
                    if (async_deletes_in_flight_ > 0) {
                        --async_deletes_in_flight_;
                    }
                    SaturatingSubAtomic(async_delete_bytes_, append_offset);
                }
                ++async_delete_completion_seq_;
                UpdateBucketPoolMetricsLocked();
            }
        }
    }
    // Destroy the bucket state outside all allocator and I/O locks.
    bucket.identity_.reset();
    erased.reset();
    bucket_pool_cv_.notify_all();
    delete_cv_.notify_all();
    LOG(INFO) << "Evicted DFS bucket " << bucket_id;
    return {};
}

tl::expected<void, ErrorCode>
ImmutableBucketAllocator::EnqueueDeleteEvictedBucket(EvictedBucket&& bucket) {
    if (bucket_delete_concurrency_ == 0) {
        return DeleteEvictedBucket(std::move(bucket));
    }
    if (bucket.bucket_id_ < 0) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    {
        std::lock_guard<std::mutex> lock(pool_mutex_);
        BucketPtr state = FindBucket(bucket.bucket_id_);
        if (!initialized_.load(std::memory_order_acquire) ||
            stop_bucket_workers_ || !state ||
            state.get() != bucket.identity_.get() ||
            !state->evicting.load(std::memory_order_acquire)) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        bool expected = false;
        if (!state->delete_in_flight.compare_exchange_strong(
                expected, true, std::memory_order_acq_rel,
                std::memory_order_acquire)) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        ++async_deletes_in_flight_;
        async_delete_bytes_.fetch_add(
            state->append_offset.load(std::memory_order_relaxed),
            std::memory_order_acq_rel);
        delete_queue_.push_back(std::move(bucket));
    }
    delete_cv_.notify_all();
    return {};
}

bool ImmutableBucketAllocator::WaitForAnyAsyncDeleteCompletion(
    std::chrono::milliseconds timeout) {
    std::unique_lock<std::mutex> lock(pool_mutex_);
    if (!initialized_.load(std::memory_order_acquire) ||
        stop_bucket_workers_ || async_deletes_in_flight_ == 0) {
        return false;
    }
    const uint64_t start_seq = async_delete_completion_seq_;
    return delete_cv_.wait_for(lock, timeout, [this, start_seq] {
        if (async_delete_completion_seq_ > start_seq) return true;
        return !initialized_.load(std::memory_order_acquire) ||
               stop_bucket_workers_ || async_deletes_in_flight_ == 0;
    }) && async_delete_completion_seq_ > start_seq;
}

void ImmutableBucketAllocator::DeferDeletion(
    EvictedBucket&& bucket, std::chrono::system_clock::time_point not_before) {
    BucketPtr state = FindBucket(bucket.bucket_id_);
    if (state && state.get() == bucket.identity_.get() &&
        state->evicting.load(std::memory_order_acquire)) {
        std::unique_lock<std::shared_mutex> bucket_lock(state->mutex);
        state->delete_after =
            std::max(state->delete_after.value_or(
                         std::chrono::system_clock::time_point{}),
                     not_before);
    }
    bucket.identity_.reset();
}

size_t ImmutableBucketAllocator::RetryFailedEvictions() {
    if (evicting_bucket_count_.load(std::memory_order_acquire) == 0) return 0;

    std::vector<BucketPtr> snapshot;
    {
        std::shared_lock<std::shared_mutex> buckets_lock(buckets_mutex_);
        snapshot.reserve(buckets_.size());
        for (const auto& [id, state] : buckets_) {
            (void)id;
            if (state->evicting.load(std::memory_order_acquire) &&
                !state->delete_in_flight.load(std::memory_order_acquire)) {
                snapshot.push_back(state);
            }
        }
    }

    std::vector<EvictedBucket> retries;
    const auto now = std::chrono::system_clock::now();
    const auto steady_now = std::chrono::steady_clock::now();
    for (auto& state : snapshot) {
        if (!state->evicting.load(std::memory_order_acquire) ||
            state->delete_in_flight.load(std::memory_order_acquire)) {
            continue;
        }
        bool eligible = false;
        {
            std::shared_lock<std::shared_mutex> bucket_lock(state->mutex);
            eligible = state->delete_after && *state->delete_after <= now &&
                       state->delete_retry_after <= steady_now;
        }
        if (!eligible) continue;
        EvictedBucket bucket;
        bucket.bucket_id_ = state->bucket_id;
        bucket.identity_ = std::move(state);
        retries.push_back(std::move(bucket));
    }
    snapshot.clear();

    size_t completed = 0;
    for (auto& bucket : retries) {
        if (DeleteEvictedBucket(std::move(bucket))) ++completed;
    }
    return completed;
}

bool ImmutableBucketAllocator::CommitEviction(PendingEviction&& pending) {
    auto logical = CommitEvictionLogical(std::move(pending));
    return logical && DeleteEvictedBucket(std::move(*logical)).has_value();
}

void ImmutableBucketAllocator::AbortEviction(PendingEviction&& pending) {
    AbortEviction(std::move(pending), /*demote=*/true);
}

void ImmutableBucketAllocator::AbortEviction(PendingEviction&& pending,
                                             bool demote) {
    auto* owner = std::exchange(pending.owner_, nullptr);
    if (owner != this) return;

    const int64_t bucket_id = pending.bucket_id_;
    auto bucket_identity = std::move(pending.bucket_identity_);
    pending.candidates_.clear();
    if (bucket_id < 0 || !bucket_identity) return;

    BucketPtr bucket = FindBucket(bucket_id);
    if (!bucket || bucket.get() != bucket_identity.get()) {
        return;
    }

    std::unique_lock<std::shared_mutex> bucket_lock(bucket->mutex);
    if (bucket->evicting.load(std::memory_order_acquire)) return;
    bucket->frozen.store(false, std::memory_order_release);

    std::lock_guard<std::mutex> lru_lock(lru_mutex_);
    TrackLowUtilizationLocked(*bucket, /*front=*/!demote);
    if (lru_index_.find(bucket_id) != lru_index_.end()) return;

    if (demote) {
        lru_list_.push_front(bucket_id);
        lru_index_[bucket_id] = lru_list_.begin();
    } else {
        lru_list_.push_back(bucket_id);
        lru_index_[bucket_id] = std::prev(lru_list_.end());
    }
}

// === recovery ===

tl::expected<void, ErrorCode> ImmutableBucketAllocator::RecoverFromDisk(
    bool recover_metadata) {
    auto files = fs_adapter_->ListFiles(fsdir_);
    if (!files) {
        if (recover_metadata && files.error() == ErrorCode::FILE_NOT_FOUND) {
            return {};
        }
        LOG(ERROR) << "Failed to list DFS bucket directory " << fsdir_
                   << ", error=" << files.error();
        return tl::make_unexpected(files.error());
    }

    std::vector<int64_t> meta_ids;
    std::vector<int64_t> data_ids;
    int64_t max_seen_id = -1;
    for (const auto& name : *files) {
        if (auto id = ParseBucketFileName(name, kBucketMetaSuffix)) {
            meta_ids.push_back(*id);
            max_seen_id = std::max(max_seen_id, *id);
        } else if (auto data_id =
                       ParseBucketFileName(name, kBucketDataSuffix)) {
            data_ids.push_back(*data_id);
            max_seen_id = std::max(max_seen_id, *data_id);
        }
        // Anything else - including `.meta.0`/`.meta.1` snapshot slots,
        // `.meta.log` and `.meta.tmp.*` leftovers from older layouts - is
        // deliberately ignored.
    }
    if (!recover_metadata) {
        // Recovery is disabled: the files found above are invisible to this
        // process's allocation and eviction state, so nothing would ever
        // reclaim them and they would keep occupying the DFS directory. Record
        // the id sequence, then delete exactly the scanned ids off the startup
        // path so a large legacy directory does not stall initialization.
        next_bucket_id_ = std::max(next_bucket_id_, max_seen_id + 1);
        std::unordered_set<int64_t> legacy_ids(meta_ids.begin(), meta_ids.end());
        legacy_ids.insert(data_ids.begin(), data_ids.end());
        std::vector<int64_t> sweep(legacy_ids.begin(), legacy_ids.end());
        if (sweep.empty()) {
            LOG(INFO) << "DFS bucket recovery disabled; no legacy bucket files "
                         "to delete, next_bucket_id="
                      << next_bucket_id_;
            return {};
        }
        LOG(INFO) << "DFS bucket recovery disabled; deleting " << sweep.size()
                  << " legacy bucket(s) in the background, next_bucket_id="
                  << next_bucket_id_;
        try {
            // `sweep` is passed by value so the catch block below can still
            // reclaim the files if the worker thread cannot be started.
            legacy_cleanup_worker_ = std::thread(
                &ImmutableBucketAllocator::LegacyCleanupWorker, this, sweep);
        } catch (const std::system_error& e) {
            LOG(WARNING) << "Failed to start DFS legacy bucket cleanup worker: "
                         << e.what() << ", deleting synchronously";
            for (const int64_t bucket_id : sweep) {
                DeleteBucketFiles(bucket_id);
            }
        }
        return {};
    }
    std::sort(meta_ids.begin(), meta_ids.end());

    uint64_t max_generation = 0;
    // Buckets already reclaimed by this pass: their metadata could not be
    // trusted, so both files were deleted. A cache entry that cannot be proven
    // correct is worse than a miss - the reader would recompute it anyway,
    // while serving unverifiable bytes would silently corrupt the result.
    // Tracked only so the orphan sweep below does not report them a second
    // time.
    std::unordered_set<int64_t> discarded_ids;
    struct RecoveryWinner {
        uint64_t generation = 0;
        int64_t bucket_id = -1;
        uint64_t entry_offset = 0;
    };
    // Resolve duplicates by the lexicographically greatest
    // (generation, bucket_id, entry_offset). The location tie-breaker makes the
    // result independent of unordered_map and filesystem traversal order.
    std::unordered_map<std::string, RecoveryWinner> winners;

    for (const int64_t bucket_id : meta_ids) {
        const std::string meta_path = BucketMetaPath(bucket_id);
        PersistedBucketMetadata snapshot;
        bool valid = false;
        auto file_size = fs_adapter_->GetFileSize(meta_path);
        if (file_size) {
            std::string payload(*file_size, '\0');
            bool read_ok = true;
            if (*file_size > 0) {
                auto read = fs_adapter_->ReadFile(meta_path, payload.data(),
                                                  payload.size());
                read_ok = read && *read == payload.size();
            }
            if (read_ok) {
                try {
                    struct_pb::from_pb(snapshot, payload);
                    valid =
                        snapshot.version == kBucketMetadataVersion &&
                        ComputeMetadataChecksum(snapshot) == snapshot.checksum;
                } catch (...) {
                    valid = false;
                }
            }
        }
        if (!valid || snapshot.bucket_id != bucket_id) {
            LOG(ERROR)
                << "Discarding DFS bucket " << bucket_id
                << ": no valid metadata snapshot, so none of its data can"
                   " be proven correct";
            DeleteBucketFiles(bucket_id);
            discarded_ids.insert(bucket_id);
            continue;
        }

        if (snapshot.alignment != alignment_) {
            LOG(ERROR) << "Discarding DFS bucket " << bucket_id
                       << ": metadata alignment " << snapshot.alignment
                       << " does not match configured " << alignment_
                       << ", so entry offsets cannot be recomputed";
            DeleteBucketFiles(bucket_id);
            discarded_ids.insert(bucket_id);
            continue;
        }
        if (snapshot.capacity == 0 || snapshot.capacity > bucket_capacity_) {
            LOG(ERROR) << "Discarding DFS bucket " << bucket_id
                       << ": metadata capacity " << snapshot.capacity
                       << " is incompatible with configured "
                       << bucket_capacity_;
            DeleteBucketFiles(bucket_id);
            discarded_ids.insert(bucket_id);
            continue;
        }
        if (snapshot.append_offset > snapshot.capacity) {
            LOG(ERROR) << "Discarding DFS bucket " << bucket_id
                       << ": append_offset " << snapshot.append_offset
                       << " exceeds capacity " << snapshot.capacity;
            DeleteBucketFiles(bucket_id);
            discarded_ids.insert(bucket_id);
            continue;
        }
        if (snapshot.evicting) {
            // The marker says the data file was being deleted; finish the job
            // rather than exposing entries whose data may already be gone.
            LOG(INFO) << "Completing interrupted eviction of DFS bucket "
                      << bucket_id;
            DeleteBucketFiles(bucket_id);
            discarded_ids.insert(bucket_id);
            continue;
        }

        auto data_size = fs_adapter_->GetFileSize(BucketDataPath(bucket_id));
        if (!data_size) {
            // Either the data file is gone or it cannot even be sized. Both
            // leave the metadata describing bytes nobody can verify, so the
            // whole bucket goes away instead of being reported every restart.
            LOG(WARNING) << "Discarding DFS bucket " << bucket_id
                         << ": data file is missing or unreadable, error="
                         << data_size.error();
            DeleteBucketFiles(bucket_id);
            discarded_ids.insert(bucket_id);
            continue;
        }

        auto bucket = std::make_shared<BucketState>();
        bucket->bucket_id = bucket_id;
        bucket->capacity = snapshot.capacity;
        bucket->append_offset = 0;
        bucket->live_bytes = 0;
        bucket->last_access_ns = CurrentTimeNs();
        // Everything on disk was written at seal time, so a recovered bucket is
        // sealed by definition and its `.meta` already matches this state.
        bucket->sealed = true;
        bucket->meta_dirty = false;

        bool bucket_ok = true;
        for (const auto& persisted : snapshot.entries) {
            max_generation = std::max(max_generation, persisted.generation + 1);
            if (!IsKnownEntryState(persisted.state)) {
                LOG(ERROR) << "Discarding DFS bucket " << bucket_id
                           << ": entry for key " << persisted.key
                           << " has unknown state " << persisted.state;
                bucket_ok = false;
                break;
            }
            if (persisted.key.empty() ||
                persisted.key_size != persisted.key.size()) {
                LOG(ERROR) << "Discarding DFS bucket " << bucket_id
                           << ": entry key size mismatch";
                bucket_ok = false;
                break;
            }
            auto layout = RebuildBucketEntryLayout(
                persisted.entry_offset, persisted.value_size, alignment_);
            if (!layout || layout->aligned_size != persisted.reserved_size ||
                layout->end() > snapshot.capacity) {
                LOG(ERROR) << "Discarding DFS bucket " << bucket_id
                           << ": entry for key " << persisted.key
                           << " has an out-of-range or inconsistent layout";
                bucket_ok = false;
                break;
            }

            auto [entry_it, inserted] = bucket->entries.try_emplace(
                persisted.key, persisted.entry_offset, persisted.key_size,
                persisted.value_size, persisted.reserved_size,
                persisted.generation,
                static_cast<BucketEntryState>(persisted.state));
            if (!inserted) {
                entry_it->second.entry_offset = persisted.entry_offset;
                entry_it->second.key_size = persisted.key_size;
                entry_it->second.value_size = persisted.value_size;
                entry_it->second.reserved_size = persisted.reserved_size;
                entry_it->second.generation = persisted.generation;
                entry_it->second.state.store(persisted.state,
                                             std::memory_order_relaxed);
            }

            // Keep the space reserved even for dead entries: the offsets of
            // later entries depend on it.
            bucket->append_offset.store(
                std::max(bucket->append_offset.load(std::memory_order_relaxed),
                         layout->end()),
                std::memory_order_relaxed);
            if (static_cast<BucketEntryState>(persisted.state) ==
                BucketEntryState::PENDING) {
                bucket->pending_entries.fetch_add(1, std::memory_order_relaxed);
            }
        }
        if (!bucket_ok) {
            DeleteBucketFiles(bucket_id);
            discarded_ids.insert(bucket_id);
            continue;
        }

        // The persisted append_offset is authoritative when it is at least as
        // large as what the entries imply (it also covers rolled-back space).
        bucket->append_offset.store(
            std::max(bucket->append_offset.load(std::memory_order_relaxed),
                     snapshot.append_offset),
            std::memory_order_relaxed);

        if (bucket->append_offset.load(std::memory_order_relaxed) >
            bucket->capacity) {
            LOG(ERROR) << "Discarding DFS bucket " << bucket_id
                       << ": persisted append_offset "
                       << bucket->append_offset.load(std::memory_order_relaxed)
                       << " exceeds capacity " << bucket->capacity;
            DeleteBucketFiles(bucket_id);
            discarded_ids.insert(bucket_id);
            continue;
        }

        // Settle the final state of every entry. A PENDING entry's data was
        // never confirmed durable, so it must not come back as readable; only
        // COMMITTED entries survive.
        for (auto& [key, entry] : bucket->entries) {
            const auto state = static_cast<BucketEntryState>(
                entry.state.load(std::memory_order_relaxed));
            if (state == BucketEntryState::COMMITTED) {
                auto layout = RebuildBucketEntryLayout(
                    entry.entry_offset, entry.value_size, alignment_);
                if (!layout ||
                    layout->end() > static_cast<uint64_t>(*data_size)) {
                    LOG(ERROR) << "Dropping committed DFS entry for key " << key
                               << " in bucket " << bucket_id
                               << ": it extends past the data file end";
                    entry.state.store(
                        static_cast<int32_t>(BucketEntryState::TOMBSTONE),
                        std::memory_order_relaxed);
                    bucket->tombstones.fetch_add(1, std::memory_order_relaxed);
                    bucket->meta_dirty.store(true, std::memory_order_relaxed);
                    continue;
                }
                bucket->live_bytes.fetch_add(entry.reserved_size,
                                             std::memory_order_relaxed);
                continue;
            }
            if (state == BucketEntryState::PENDING) {
                SaturatingSubAtomic(bucket->pending_entries, uint64_t{1});
            }
            entry.state.store(static_cast<int32_t>(BucketEntryState::TOMBSTONE),
                              std::memory_order_relaxed);
            bucket->tombstones.fetch_add(1, std::memory_order_relaxed);
            bucket->meta_dirty.store(true, std::memory_order_relaxed);
        }

        for (const auto& [key, entry] : bucket->entries) {
            if (static_cast<BucketEntryState>(
                    entry.state.load(std::memory_order_relaxed)) !=
                BucketEntryState::COMMITTED) {
                continue;
            }
            auto winner_it = winners.find(key);
            const auto candidate =
                std::tie(entry.generation, bucket_id, entry.entry_offset);
            if (winner_it == winners.end()) {
                winners[key] = {entry.generation, bucket_id,
                                entry.entry_offset};
            } else if (candidate > std::tie(winner_it->second.generation,
                                            winner_it->second.bucket_id,
                                            winner_it->second.entry_offset)) {
                LOG(WARNING)
                    << "DFS key " << key << " found in buckets "
                    << winner_it->second.bucket_id << " and " << bucket_id
                    << "; keeping the greater generation/location "
                       "tuple";
                winner_it->second = {entry.generation, bucket_id,
                                     entry.entry_offset};
            } else {
                LOG(WARNING) << "DFS key " << key << " in bucket " << bucket_id
                             << " is superseded by bucket "
                             << winner_it->second.bucket_id;
            }
        }

        AddUsedBytes(bucket->append_offset.load(std::memory_order_relaxed));
        buckets_.emplace(bucket_id, std::move(bucket));
        SyncBucketCountLocked();
    }

    // Drop entries that lost the duplicate-key race, then index the winners.
    for (auto& [bucket_id, bucket] : buckets_) {
        for (auto& [key, entry] : bucket->entries) {
            if (static_cast<BucketEntryState>(
                    entry.state.load(std::memory_order_relaxed)) !=
                BucketEntryState::COMMITTED) {
                continue;
            }
            auto winner_it = winners.find(key);
            if (winner_it == winners.end() ||
                winner_it->second.bucket_id != bucket_id ||
                winner_it->second.entry_offset != entry.entry_offset) {
                entry.state.store(
                    static_cast<int32_t>(BucketEntryState::TOMBSTONE),
                    std::memory_order_relaxed);
                bucket->tombstones.fetch_add(1, std::memory_order_relaxed);
                bucket->meta_dirty.store(true, std::memory_order_relaxed);
                SaturatingSubAtomic(bucket->live_bytes, entry.reserved_size);
                continue;
            }
            key_index_.InsertOrAssign(std::string_view(key), bucket_id);

            auto layout = RebuildBucketEntryLayout(
                entry.entry_offset, entry.value_size, alignment_);
            if (!layout) continue;
            // Carry the recovered generation too. Without it a recovered
            // descriptor would read back as generation 0, which
            // FindMatchingEntryInBucketLocked treats as "not supplied" and
            // matches on the layout fields alone, so a later Free or
            // MarkCommitted built from it could address a different allocation
            // of the same key in the same slot.
            recovered_replicas_.push_back(RecoveredReplica{
                key,
                MakeBucketDescriptor(*layout, bucket_id, entry.generation)});
        }
    }

    // A data file with no `.meta` at all is the signature of a crash while the
    // bucket was still active: its metadata only lived in memory, so nothing
    // can ever address the data again. Reclaim it. Buckets rejected above were
    // already deleted, so they are skipped here to avoid a duplicate log line.
    for (const int64_t data_id : data_ids) {
        if (buckets_.count(data_id) > 0) continue;
        if (discarded_ids.count(data_id) > 0) continue;
        LOG(WARNING) << "Removing orphaned DFS bucket data file for bucket_id="
                     << data_id << " (no metadata, lost on an unclean restart)";
        DeleteBucketFiles(data_id);
    }

    next_bucket_id_ = std::max(next_bucket_id_, max_seen_id + 1);
    const uint64_t cur_gen = next_generation_.load(std::memory_order_relaxed);
    next_generation_.store(
        std::max(cur_gen, std::max<uint64_t>(1, max_generation)),
        std::memory_order_relaxed);

    // Every recovered bucket is sealed, so none of them is resumed: the next
    // allocation opens a fresh bucket. This is what keeps a sealed bucket's
    // `.meta` final, written once when the bucket stopped growing. The cost is
    // the unused tail of the bucket that was active before the restart.
    active_bucket_id_.store(-1, std::memory_order_relaxed);

    // Seed the LRU newest-first so recovered buckets have a defined order.
    std::vector<int64_t> ordered;
    ordered.reserve(buckets_.size());
    for (const auto& [bucket_id, bucket] : buckets_) {
        (void)bucket;
        ordered.push_back(bucket_id);
    }
    std::sort(ordered.begin(), ordered.end());
    for (const int64_t bucket_id : ordered) {
        lru_list_.push_front(bucket_id);
        lru_index_[bucket_id] = lru_list_.begin();
        TrackLowUtilizationLocked(*buckets_.at(bucket_id));
    }

    PublishBucketIdSnapshotLocked();
    return {};
}

}  // namespace mooncake
