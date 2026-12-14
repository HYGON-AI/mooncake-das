// Companion object implementation for MasterService (L4 decoupling).
//
// P2 scope: behavior-neutral skeleton. See master_l4_extension.h.

#include "l4/master/master_l4_extension.h"
#include "l4/master/master_dfs_eviction_runner.h"
#include "l4/master/master_dfs_root_guard_runner.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <exception>
#include <memory>
#include <mutex>
#include <string>
#include <thread>

#include "storage/distributed/kvcs/kvcs_capacity_provider.h"
#include "storage/distributed/dfs_allocator_interface.h"
#include "storage/distributed/immutable_bucket_allocator.h"

#include "glog/logging.h"
#include "master_service.h"
#include "random.h"
#include "storage/distributed/dfs_log_limiter.h"

namespace mooncake {
namespace l4 {

MasterL4Extension::MasterL4Extension(MasterService* master)
    : master_(master),
      dfs_eviction_runner_(std::make_unique<MasterDfsEvictionRunner>(master)),
      dfs_root_guard_runner_(std::make_unique<MasterDfsRootGuardRunner>(master)) {}

MasterL4Extension::~MasterL4Extension() = default;

void MasterL4Extension::OnMasterStop() {
    // Single stop hook: MasterService's destructor calls this first. Today it
    // stops the DFS retry thread; future L4-owned threads are stopped here too
    // before MasterService state is torn down.
    StopDfsRetryThread();
}

void MasterL4Extension::StartDfsRetryThreadIfNeeded() {
    // Thin wrapper over the companion's own retry-thread members.
    // Behavior is byte-identical to the inline block it replaces (see
    // master_service.cpp constructor tail). Memory orders are preserved.
    if (dfs_retry_needed_.load(std::memory_order_acquire)) {
        dfs_retry_running_.store(true, std::memory_order_release);
        dfs_retry_thread_ =
            std::thread(&MasterL4Extension::DfsRetryThreadFunc, this);
    }
}

void MasterL4Extension::StopDfsRetryThread() {
    dfs_retry_running_.store(false, std::memory_order_release);
    dfs_retry_cv_.notify_all();
    if (dfs_retry_thread_.joinable()) {
        dfs_retry_thread_.join();
    }
}

void MasterL4Extension::NotifyDfsRetryNeeded(bool needed) {
    dfs_retry_needed_.store(needed, std::memory_order_release);
}

std::optional<DfsRootBinding> MasterL4Extension::MaybeBuildDfsRootBinding() {
    // Ping hot path: non-blocking probe over the root guard. Never waits on
    // DFS I/O. Byte-identical to the inline block previously at
    // master_service.cpp ~8997-9005.
    std::unique_lock root_lock(DfsRootGuardMutexRef(), std::try_to_lock);
    if (!root_lock.owns_lock() || !IsDfsRootGuardReady() ||
        IsDfsRootRecoveryNeeded() || IsDfsRootIdentityRepairPending()) {
        return std::nullopt;
    }
    const UUID epoch = master_->GetDfsMasterEpoch();
    if (epoch == UUID{} || GetDfsRootGuardIdentity().empty()) {
        return std::nullopt;
    }
    return DfsRootBinding{GetDfsRootGuardIdentity(), epoch};
}

bool MasterL4Extension::IsDfsRootRecoveryInProgress() const {
    return dfs_root_recovery_in_progress_.load(std::memory_order_acquire);
}

bool MasterL4Extension::TryBeginDfsRootRecovery() {
    bool expected = false;
    return dfs_root_recovery_in_progress_.compare_exchange_strong(
        expected, true, std::memory_order_acq_rel);
}

void MasterL4Extension::ResetDfsRootRecovery() {
    dfs_root_recovery_in_progress_.store(false, std::memory_order_release);
}

std::chrono::seconds MasterL4Extension::GetDfsRootGuardInterval() const {
    return dfs_root_guard_interval_;
}

void MasterL4Extension::SetDfsRootGuardInterval(std::chrono::seconds value) {
    dfs_root_guard_interval_ = value;
}

std::chrono::seconds MasterL4Extension::GetDfsHealthProbeTtl() const {
    return dfs_health_probe_ttl_;
}

void MasterL4Extension::SetDfsHealthProbeTtl(std::chrono::seconds value) {
    dfs_health_probe_ttl_ = value;
}

std::chrono::seconds MasterL4Extension::GetDfsHealthProbeCleanupInterval()
    const {
    return dfs_health_probe_cleanup_interval_;
}

void MasterL4Extension::SetDfsHealthProbeCleanupInterval(
    std::chrono::seconds value) {
    dfs_health_probe_cleanup_interval_ = value;
}

uint32_t MasterL4Extension::GetDfsHeartbeatIntervalSeconds() const {
    return dfs_heartbeat_interval_seconds_.load(std::memory_order_acquire);
}

void MasterL4Extension::SetDfsHeartbeatIntervalSeconds(uint32_t value) {
    dfs_heartbeat_interval_seconds_.store(value, std::memory_order_release);
}

uint32_t MasterL4Extension::ExchangeDfsHeartbeatIntervalSeconds(
    uint32_t new_interval) {
    return dfs_heartbeat_interval_seconds_.exchange(new_interval,
                                                   std::memory_order_acq_rel);
}

uint64_t MasterL4Extension::GetDfsBatchTimeoutFixedMs() const {
    return dfs_batch_timeout_fixed_ms_.load(std::memory_order_acquire);
}

void MasterL4Extension::SetDfsBatchTimeoutFixedMs(uint64_t value) {
    dfs_batch_timeout_fixed_ms_.store(value, std::memory_order_release);
}

uint64_t MasterL4Extension::ExchangeDfsBatchTimeoutFixedMs(
    uint64_t new_timeout_ms) {
    return dfs_batch_timeout_fixed_ms_.exchange(new_timeout_ms,
                                                std::memory_order_acq_rel);
}

bool MasterL4Extension::IsDfsRootGuardReady() const {
    return dfs_root_guard_ready_;
}

void MasterL4Extension::SetDfsRootGuardReady(bool value) {
    dfs_root_guard_ready_ = value;
}

bool MasterL4Extension::IsDfsRootRecoveryNeeded() const {
    return master_->dfs_root_recovery_needed_;
}

void MasterL4Extension::SetDfsRootRecoveryNeeded(bool value) {
    master_->dfs_root_recovery_needed_ = value;
}

bool MasterL4Extension::IsDfsRootIdentityRepairPending() const {
    return dfs_root_identity_repair_pending_;
}

void MasterL4Extension::SetDfsRootIdentityRepairPending(bool value) {
    dfs_root_identity_repair_pending_ = value;
}

const std::string& MasterL4Extension::GetDfsRootGuardPath() const {
    return dfs_root_guard_path_;
}

void MasterL4Extension::SetDfsRootGuardPath(std::string value) {
    dfs_root_guard_path_ = std::move(value);
}

const std::string& MasterL4Extension::GetDfsRootGuardIdentity() const {
    return dfs_root_guard_identity_;
}

void MasterL4Extension::SetDfsRootGuardIdentity(std::string value) {
    dfs_root_guard_identity_ = std::move(value);
}

uint64_t MasterL4Extension::GetDfsRootGuardInode() const {
    return dfs_root_guard_inode_;
}

void MasterL4Extension::SetDfsRootGuardInode(uint64_t value) {
    dfs_root_guard_inode_ = value;
}

bool MasterL4Extension::IsDfsRootReplacementLostData() const {
    return dfs_root_replacement_lost_data_;
}

void MasterL4Extension::SetDfsRootReplacementLostData(bool value) {
    dfs_root_replacement_lost_data_ = value;
}

std::mutex& MasterL4Extension::DfsRootGuardMutexRef() {
    return master_->dfs_root_guard_mutex_;
}

uint64_t MasterL4Extension::GetDfsRootGuardDevice() const {
    return master_->dfs_root_guard_device_;
}

void MasterL4Extension::SetDfsRootGuardDevice(uint64_t value) {
    master_->dfs_root_guard_device_ = value;
}

std::mutex& MasterL4Extension::DfsEpochMutexRef() {
    return dfs_epoch_mutex_;
}

const UUID& MasterL4Extension::GetDfsSnapshotEpoch() const {
    return dfs_snapshot_epoch_;
}

void MasterL4Extension::SetDfsSnapshotEpoch(UUID value) {
    dfs_snapshot_epoch_ = std::move(value);
}

const std::string& MasterL4Extension::GetDfsRootIdentity() const {
    return dfs_root_identity_;
}

std::string& MasterL4Extension::DfsRootIdentityRef() {
    return dfs_root_identity_;
}

double MasterL4Extension::GetDfsBucketLowUtilizationThreshold() const {
    return dfs_bucket_low_utilization_threshold_;
}

void MasterL4Extension::SetDfsBucketLowUtilizationThreshold(double value) {
    dfs_bucket_low_utilization_threshold_ = value;
}

int MasterL4Extension::GetDfsBucketLowUtilizationEvictionsPerTick() const {
    return dfs_bucket_low_utilization_evictions_per_tick_;
}

void MasterL4Extension::SetDfsBucketLowUtilizationEvictionsPerTick(int value) {
    dfs_bucket_low_utilization_evictions_per_tick_ = value;
}

int MasterL4Extension::GetDfsBucketLowUtilizationAttemptsPerTick() const {
    return dfs_bucket_low_utilization_attempts_per_tick_;
}

void MasterL4Extension::SetDfsBucketLowUtilizationAttemptsPerTick(int value) {
    dfs_bucket_low_utilization_attempts_per_tick_ = value;
}

int MasterL4Extension::GetDfsEvictionConcurrency() const {
    return dfs_eviction_concurrency_;
}

void MasterL4Extension::SetDfsEvictionConcurrency(int value) {
    dfs_eviction_concurrency_ = value;
}

bool MasterL4Extension::IsDfsKvcsEvictionEnabled() const {
    return master_->dfs_kvcs_eviction_enabled_;
}

void MasterL4Extension::SetDfsKvcsEvictionEnabled(bool value) {
    master_->dfs_kvcs_eviction_enabled_ = value;
}

double MasterL4Extension::GetDfsKvcsEvictionHighWatermark() const {
    return master_->dfs_kvcs_eviction_high_watermark_;
}

void MasterL4Extension::SetDfsKvcsEvictionHighWatermark(double value) {
    master_->dfs_kvcs_eviction_high_watermark_ = value;
}

double MasterL4Extension::GetDfsKvcsEvictionLowWatermark() const {
    return master_->dfs_kvcs_eviction_low_watermark_;
}

void MasterL4Extension::SetDfsKvcsEvictionLowWatermark(double value) {
    master_->dfs_kvcs_eviction_low_watermark_ = value;
}

KvcsCapacityProvider* MasterL4Extension::GetDfsKvcsCapacityProvider() const {
    return master_->dfs_kvcs_capacity_provider_.get();
}

bool MasterL4Extension::HasDfsKvcsCapacityProvider() const {
    return master_->dfs_kvcs_capacity_provider_ != nullptr;
}

void MasterL4Extension::SetDfsKvcsCapacityProvider(
    std::unique_ptr<KvcsCapacityProvider> value) {
    master_->dfs_kvcs_capacity_provider_ = std::move(value);
}

std::mutex& MasterL4Extension::DfsKvcsUsageMutexRef() {
    return master_->dfs_kvcs_usage_mutex_;
}

const DfsUsageSnapshot& MasterL4Extension::GetDfsKvcsUsage() const {
    return master_->dfs_kvcs_usage_;
}

void MasterL4Extension::SetDfsKvcsUsage(const DfsUsageSnapshot& value) {
    master_->dfs_kvcs_usage_ = value;
}

DfsAllocatorInterface* MasterL4Extension::GetDfsAllocator() const {
    return master_->dfs_allocator_.get();
}

bool MasterL4Extension::HasDfsAllocator() const {
    return master_->dfs_allocator_.get() != nullptr;
}

void MasterL4Extension::SetDfsAllocator(DfsAllocatorInterface* ptr) {
    master_->dfs_allocator_.store(ptr);
}

void MasterL4Extension::SetDfsAllocatorOwner(
    std::unique_ptr<DfsAllocatorInterface> value) {
    master_->dfs_allocator_owner_ = std::move(value);
}

std::vector<std::unique_ptr<DfsAllocatorInterface>>&
MasterL4Extension::RetiredDfsAllocatorsRef() {
    return master_->retired_dfs_allocators_;
}

ImmutableBucketAllocator* MasterL4Extension::GetBucketAllocator() const {
    return master_->bucket_allocator_.get();
}

bool MasterL4Extension::HasBucketAllocator() const {
    return master_->bucket_allocator_.get() != nullptr;
}

void MasterL4Extension::SetBucketAllocator(ImmutableBucketAllocator* ptr) {
    master_->bucket_allocator_.store(ptr);
}

bool MasterL4Extension::RunDfsEviction(
    bool force_one, std::optional<int64_t> invalidated_bucket_id,
    double low_utilization_threshold, int low_utilization_eviction_limit,
    int low_utilization_attempt_limit) {
    return dfs_eviction_runner_->Run(
        force_one, invalidated_bucket_id, low_utilization_threshold,
        low_utilization_eviction_limit, low_utilization_attempt_limit);
}

bool MasterL4Extension::ValidateDfsRootFilesystem(const std::string& root,
                                                    int root_fd) const {
    // Delegated to MasterDfsRootGuardRunner in unit56.
    return dfs_root_guard_runner_->ValidateFilesystem(root, root_fd);
}

bool MasterL4Extension::PublishDfsRootIdentity(const std::string& root,
                                                 const std::string& identity) {
    // Forwarded to Runner (unit59 migrated function body; helpers promoted to
    // dfs_root_guard_types.h).
    return dfs_root_guard_runner_->PublishIdentity(root, identity);
}

bool MasterL4Extension::InitializeDfsRootGuard(const std::string& root,
                                                const std::string& identity) {
    // Forwarded to Runner (unit60 migrated function body).
    return dfs_root_guard_runner_->InitializeGuard(root, identity);
}

bool MasterL4Extension::PrepareDfsRootForInitialization(
    const DistributedStorageConfig& dfs_config) {
    // Forwarded to Runner (unit62 migrated function body).
    return dfs_root_guard_runner_->PrepareRootForInitialization(dfs_config);
}

bool MasterL4Extension::ShouldHandleWriteStart(const ReplicateConfig& config) const {
    // P5 unit70: routing skeleton. Currently returns false so PutStart
    // continues on the MasterService path. Future units flip to real DFS
    // bucket conditions (dfs_replica_num > 0 && HasBucketAllocator()).
    return false;
}

std::mutex& MasterL4Extension::DfsEvictionLeaseMutexRef() {
    return dfs_eviction_lease_mutex_;
}

std::mutex& MasterL4Extension::DfsBucketRecoveryMutexRef() {
    return dfs_bucket_recovery_mutex_;
}

std::mutex& MasterL4Extension::DfsRuntimeTuningMutexRef() {
    return dfs_runtime_tuning_mutex_;
}

std::optional<int64_t>& MasterL4Extension::DfsRuntimeMaxBucketCountRef() {
    return dfs_runtime_max_bucket_count_;
}

std::chrono::seconds MasterL4Extension::GetDfsKvcsCapacityCheckInterval() const {
    return dfs_kvcs_capacity_check_interval_;
}

void MasterL4Extension::SetDfsKvcsCapacityCheckInterval(std::chrono::seconds value) {
    dfs_kvcs_capacity_check_interval_ = value;
}

uint32_t MasterL4Extension::GetDfsEvictionActiveScopeCount() const {
    return dfs_eviction_active_scope_count_.load(std::memory_order_acquire);
}

void MasterL4Extension::AddDfsEvictionActiveScopeCount(uint32_t delta) {
    dfs_eviction_active_scope_count_.fetch_add(delta, std::memory_order_release);
}

void MasterL4Extension::SubDfsEvictionActiveScopeCount(uint32_t delta) {
    dfs_eviction_active_scope_count_.fetch_sub(delta, std::memory_order_release);
}

uint8_t MasterL4Extension::GetDfsFilterMode() const {
    return dfs_filter_mode_.load(std::memory_order_acquire);
}

uint8_t MasterL4Extension::ExchangeDfsFilterMode(uint8_t new_mode) {
    return dfs_filter_mode_.exchange(new_mode, std::memory_order_acq_rel);
}

void MasterL4Extension::DfsRetryThreadFunc() {
    constexpr auto kInitialRetryInterval = std::chrono::seconds(5);
    constexpr auto kMaxRetryInterval = std::chrono::seconds(60);
    auto retry_interval = kInitialRetryInterval;
    while (dfs_retry_running_.load(std::memory_order_acquire)) {
        const int jitter_percent = randomUniform<int>(-10, 10);
        const auto wait_interval = std::chrono::milliseconds(
            std::chrono::duration_cast<std::chrono::milliseconds>(
                retry_interval)
                .count() *
            (100 + jitter_percent) / 100);
        std::unique_lock lock(dfs_retry_mutex_);
        if (dfs_retry_cv_.wait_for(lock, wait_interval, [this] {
                return !dfs_retry_running_.load(std::memory_order_acquire);
            })) {
            break;
        }
        lock.unlock();

        if (!dfs_retry_needed_.load(std::memory_order_acquire)) break;
        try {
            MasterServiceConfig retry_config;
            // The runtime snapshot policy is fixed at construction. Retry the
            // same configured allocator against the current DFS environment.
            retry_config.enable_ha = !ShouldRestoreFromBucketMetadata();
            const MasterService::DfsInitResult result =
                master_->InitDfsAllocatorFromEnvironment(retry_config);
            if (result != MasterService::DfsInitResult::kRetryableFailure)
                break;
        } catch (const std::exception& e) {
            static DfsLogLimiter retry_log_limiter;
            if (auto suppressed = retry_log_limiter.ShouldLog()) {
                LOG(WARNING)
                    << "DFS allocator retry threw an exception, error="
                    << e.what() << ", suppressed=" << *suppressed;
            }
        }
        if (!dfs_retry_needed_.load(std::memory_order_acquire)) break;
        retry_interval = std::min(retry_interval * 2, kMaxRetryInterval);
    }
}

}  // namespace l4
}  // namespace mooncake
