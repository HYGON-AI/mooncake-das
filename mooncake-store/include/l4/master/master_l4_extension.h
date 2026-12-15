#pragma once

// Companion object for MasterService (L4 decoupling, pattern A: companion
// pimpl + single friend).
//
// The extension is created unconditionally at construction and owns L4-specific
// recovery, root guard, eviction, write, and read-cooperation state.

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "storage/distributed/dfs_io_timeout.h"
#include "storage/distributed/dfs_root_identity.h"
#include "segment/usage.h"
#include "types.h"

namespace mooncake {

class MasterService;
class KvcsCapacityProvider;
class DfsAllocatorInterface;
class ImmutableBucketAllocator;
struct DistributedStorageConfig;
struct ReplicateConfig;

namespace l4 {

/**
 * @brief Single companion object owned by MasterService.
 *
 * The master delegates L4-specific work through this object. It is the only
 * friend the extension uses to reach MasterService internals; no L4-specific
 * mutex/thread/map is added to the mainline class.
 */
class MasterL4Extension {
   public:
    explicit MasterL4Extension(MasterService* master);
    ~MasterL4Extension();

    /**
     * @brief Shutdown hook invoked from MasterService's destructor.
     *
     * Stops the DFS allocator retry thread before MasterService state is torn
     * down.
     */
    void OnMasterStop();

    // --- DFS allocator retry thread accessors ---
    //
    // Thin wrappers that forward to MasterService's existing retry-thread
    // members. State still lives in MasterService; these accessors isolate
    // the call sites from the underlying storage.
    // companion object without touching call sites again.

    /** @brief Start the retry thread if a retry is pending. */
    void StartDfsRetryThreadIfNeeded();

    /** @brief Stop and join the retry thread. */
    void StopDfsRetryThread();

    /** @brief Update whether the DFS retry thread has work pending. */
    void NotifyDfsRetryNeeded(bool needed);

    /**
     * @brief Build the DFS root binding for the Ping hot path, if eligible.
     *
     * Encapsulates the try_to_lock probe over MasterService's
     * dfs_root_guard_mutex_ and the ready/identity checks. Returns
     * std::nullopt when the lock cannot be taken without blocking or the root
     * guard is not ready, so the Ping path never waits on DFS I/O.
     */
    std::optional<DfsRootBinding> MaybeBuildDfsRootBinding();

    /**
     * @brief Whether a DFS root recovery is currently in progress.
     *
     * Read-only guard accessor over MasterService's
     * dfs_root_recovery_in_progress_ flag. Used by master hot paths
     * (allocation, eviction, Ping, prefetch) to short-circuit DFS work while
     * the root is being revalidated. Memory order is acquire, matching the
     * original inline loads.
     */
    bool IsDfsRootRecoveryInProgress() const;

    /**
     * @brief Current DFS replica filter mode bitmask.
     *
     * Read-only accessor over MasterService's dfs_filter_mode_ atomic. Callers
     * keep their existing `& 1` masking inline; this only collapses the
     * acquire-load boundary. Memory order is acquire, matching the original
     * inline loads.
     */
    uint8_t GetDfsFilterMode() const;

    /**
     * @brief Atomically set the filter mode, returning the previous value.
     *
     * acq_rel memory order, identical to the former inline exchange(). Used
     * by SetDfsFilterMode's runtime-update RPC handler.
     */
    uint8_t ExchangeDfsFilterMode(uint8_t new_mode);

    /**
     * @brief Try to acquire the DFS root recovery flag via CAS.
     * @return true if this caller won the race (flag went false->true);
     *         false if another recovery is already in progress.
     *
     * acq_rel memory order, identical to the former inline
     * compare_exchange_strong in RecoverDfsRootAfterReplacement.
     */
    bool TryBeginDfsRootRecovery();

    /**
     * @brief Release the DFS root recovery flag (store false, release).
     *
     * Called from the RAII reset guard when RecoverDfsRootAfterReplacement
     * returns (any path). Behavior byte-identical to the former inline
     * flag.store(false, release) in the RecoveryFlagReset destructor.
     */
    void ResetDfsRootRecovery();

    /**
     * @brief Current DFS root guard reconciliation interval.
     *
     * Used by the eviction thread timer to compute the next
     * ReconcileDfsRootFiles deadline. State lives in this companion object
     * (moved from MasterService).
     */
    std::chrono::seconds GetDfsRootGuardInterval() const;

    /**
     * @brief Set the DFS root guard reconciliation interval.
     *
     * Called once during MasterService construction, after reading
     * MOONCAKE_DFS_ROOT_GUARD_INTERVAL_SECONDS.
     */
    void SetDfsRootGuardInterval(std::chrono::seconds value);

    /**
     * @brief Current DFS health probe TTL.
     *
     * Used by the write-probe cleanup round (ReconcileDfsRootFiles) and the
     * initialization log line. State lives in this companion object (moved
     * from MasterService in 17).
     */
    std::chrono::seconds GetDfsHealthProbeTtl() const;

    /**
     * @brief Set the DFS health probe TTL.
     *
     * Called once during MasterService construction, after normalizing
     * MOONCAKE_DFS_HEALTH_PROBE_TTL_SECONDS.
     */
    void SetDfsHealthProbeTtl(std::chrono::seconds value);

    /**
     * @brief Current DFS health probe cleanup interval.
     *
     * Used to schedule the next ReconcileDfsRootFiles cleanup round and in
     * the initialization log. State lives in this companion object (moved
     * from MasterService in 17).
     */
    std::chrono::seconds GetDfsHealthProbeCleanupInterval() const;

    /**
     * @brief Set the DFS health probe cleanup interval.
     *
     * Called once during MasterService construction, after normalizing
     * MOONCAKE_DFS_HEALTH_PROBE_CLEANUP_INTERVAL_SECONDS.
     */
    void SetDfsHealthProbeCleanupInterval(std::chrono::seconds value);

    /**
     * @brief Current DFS heartbeat interval in seconds.
     *
     * Used by the initialization log and the DFS bucket snapshot response.
     * State lives in this companion object. Memory order is acquire, matching
     * the original inline loads.
     */
    uint32_t GetDfsHeartbeatIntervalSeconds() const;

    /**
     * @brief Set the DFS heartbeat interval in seconds (release store).
     *
     * Called once during MasterService construction, after reading
     * MOONCAKE_OFFLOAD_DFS_HEARTBEAT_INTERVAL_SECONDS. Memory order is
     * release, matching the original inline store.
     */
    void SetDfsHeartbeatIntervalSeconds(uint32_t value);

    /**
     * @brief Atomically swap the DFS heartbeat interval, returning the
     * previous value.
     *
     * acq_rel memory order, identical to the former inline exchange() in
     * MasterService::SetDfsHeartbeatInterval.
     */
    uint32_t ExchangeDfsHeartbeatIntervalSeconds(uint32_t new_interval);

    /**
     * @brief Current DFS batch timeout fixed budget in milliseconds.
     *
     * Used by the initialization log and the DFS bucket snapshot response.
     * State lives in this companion object. Memory order is acquire, matching
     * the original inline loads.
     */
    uint64_t GetDfsBatchTimeoutFixedMs() const;

    /**
     * @brief Set the DFS batch timeout fixed budget in milliseconds
     * (release store).
     *
     * Called once during MasterService construction, after reading
     * MOONCAKE_DFS_BATCH_TIMEOUT_FIXED_MS. Memory order is release, matching
     * the original inline store.
     */
    void SetDfsBatchTimeoutFixedMs(uint64_t value);

    /**
     * @brief Atomically swap the DFS batch timeout fixed budget, returning
     * the previous value.
     *
     * acq_rel memory order, identical to the former inline exchange() in
     * MasterService::SetDfsBatchTimeoutFixedMs.
     */
    uint64_t ExchangeDfsBatchTimeoutFixedMs(uint64_t new_timeout_ms);

    /**
     * @brief Whether the DFS root guard has been successfully initialized.
     *
     * Physical member of MasterL4Extension (migrated from MasterService). Used by MaybeBuildDfsRootBinding (Ping hot path) and
     * ReconcileDfsRootFiles.
     */
    bool IsDfsRootGuardReady() const;

    /** @brief Set the DFS root guard ready flag. */
    void SetDfsRootGuardReady(bool value);

    /**
     * @brief Whether DFS root recovery is currently needed.
     *
     * Read-only accessor over MasterService's dfs_root_recovery_needed_.
     * Used by MaybeBuildDfsRootBinding, ReconcileDfsRootFiles, and the test
     * peer (master_service_test_peer.h reads it directly). State still lives
     * in MasterService while the test peer accesses it directly.
     */
    bool IsDfsRootRecoveryNeeded() const;

    /** @brief Set the DFS root recovery needed flag. */
    void SetDfsRootRecoveryNeeded(bool value);

    /**
     * @brief Whether DFS root identity repair is pending.
     *
     * Physical member of MasterL4Extension (migrated from MasterService). Used by MaybeBuildDfsRootBinding and ReconcileDfsRootFiles.
     */
    bool IsDfsRootIdentityRepairPending() const;

    /** @brief Set the DFS root identity repair pending flag. */
    void SetDfsRootIdentityRepairPending(bool value);

    /**
     * @brief Current DFS root guard filesystem path.
     *
     * Physical member of MasterL4Extension (migrated from MasterService). Used by ReconcileDfsRootFiles to snapshot the root path
     * under the guard mutex.
     */
    const std::string& GetDfsRootGuardPath() const;

    /** @brief Set the DFS root guard filesystem path. */
    void SetDfsRootGuardPath(std::string value);

    /**
     * @brief Current DFS root guard identity string.
     *
     * Physical member of MasterL4Extension (migrated from MasterService). Used by MaybeBuildDfsRootBinding (Ping hot path) and
     * ReconcileDfsRootFiles.
     */
    const std::string& GetDfsRootGuardIdentity() const;

    /** @brief Set the DFS root guard identity string. */
    void SetDfsRootGuardIdentity(std::string value);

    /**
     * @brief Current DFS root guard inode number.
     *
     * Physical member of MasterL4Extension (migrated from MasterService). Used by ReconcileDfsRootFiles to snapshot the expected
     * inode under the guard mutex.
     */
    uint64_t GetDfsRootGuardInode() const;

    /** @brief Set the DFS root guard inode number. */
    void SetDfsRootGuardInode(uint64_t value);

    /**
     * @brief Whether the DFS root replacement lost data.
     *
     * Physical member of MasterL4Extension (migrated from MasterService). Used by RecoverDfsRootAfterReplacement to fold the
     * lost-data flag into the current state and update it.
     */
    bool IsDfsRootReplacementLostData() const;

    /** @brief Set the DFS root replacement lost data flag. */
    void SetDfsRootReplacementLostData(bool value);

    /**
     * @brief Mutable reference to the DFS root guard mutex.
     *
     * Reference accessor over MasterService's dfs_root_guard_mutex_. Needed
     * because callers construct std::lock_guard / std::unique_lock directly
     * on the mutex; returning by value would copy-construct the lock guard
     * on a temporary (deleted for std::mutex). The member itself still lives
     * in MasterService because the test peer locks
     * service.dfs_root_guard_mutex_ directly, so it cannot physically move
     * until that test is updated.
     */
    std::mutex& DfsRootGuardMutexRef();

    /**
     * @brief Current DFS root guard device number.
     *
     * Read-only accessor over MasterService's dfs_root_guard_device_. Used by
     * InitializeDfsRootGuard to seed the expected device and by
     * ReconcileDfsRootFiles to snapshot it under the guard mutex. State still
     * lives in MasterService because the test peer increments
     * service.dfs_root_guard_device_ directly, so it cannot physically move
     * until that test is updated.
     */
    uint64_t GetDfsRootGuardDevice() const;

    /** @brief Set the DFS root guard device number. */
    void SetDfsRootGuardDevice(uint64_t value);

    /**
     * @brief Mutable reference to the DFS snapshot epoch mutex.
     *
     * Physical member of MasterL4Extension (migrated from MasterService). Callers construct std::lock_guard<std::mutex> directly.
     */
    std::mutex& DfsEpochMutexRef();

    /**
     * @brief Current DFS snapshot epoch.
     *
     * Physical member of MasterL4Extension (migrated from MasterService). Used by master_service_l4.cpp to publish and read the epoch.
     */
    const UUID& GetDfsSnapshotEpoch() const;

    /** @brief Set the DFS snapshot epoch. */
    void SetDfsSnapshotEpoch(UUID value);

    /**
     * @brief Current DFS root identity.
     *
     * Physical member of MasterL4Extension (migrated from MasterService). Used by InitializeDfsRootGuard validation, the dfs_config
     * snapshot, and ReadExpectedDfsRootFile match check.
     */
    const std::string& GetDfsRootIdentity() const;

    /**
     * @brief Mutable reference to the DFS root identity.
     *
     * EnsureDfsRootIdentity writes the freshly-generated identity through a
     * non-const std::string& out-parameter (see master_service_l4.cpp ~1291).
     * Returning a mutable reference preserves that by-reference write-back
     * semantics byte-for-byte, including exception path ordering. Physical
     * member of MasterL4Extension (migrated from MasterService).
     */
    std::string& DfsRootIdentityRef();

    /**
     * @brief Low-utilization eviction threshold.
     *
     * getter/setter over MasterService's
     * dfs_bucket_low_utilization_threshold_ (double, range [0.0, 1.0]).
     */
    double GetDfsBucketLowUtilizationThreshold() const;
    void SetDfsBucketLowUtilizationThreshold(double value);

    /**
     * @brief Low-utilization eviction per-tick evictions limit.
     *
     * getter/setter over MasterService's
     * dfs_bucket_low_utilization_evictions_per_tick_ (int).
     */
    int GetDfsBucketLowUtilizationEvictionsPerTick() const;
    void SetDfsBucketLowUtilizationEvictionsPerTick(int value);

    /**
     * @brief Low-utilization eviction per-tick attempts limit.
     *
     * getter/setter over MasterService's
     * dfs_bucket_low_utilization_attempts_per_tick_ (int).
     */
    int GetDfsBucketLowUtilizationAttemptsPerTick() const;
    void SetDfsBucketLowUtilizationAttemptsPerTick(int value);

    /**
     * @brief DFS eviction worker pool concurrency.
     *
     * getter/setter over MasterService's dfs_eviction_concurrency_
     * (int, clamped into [1, kMaxDfsEvictionConcurrency]).
     */
    int GetDfsEvictionConcurrency() const;
    void SetDfsEvictionConcurrency(int value);

    /**
     * @brief Whether KVCS eviction is enabled.
     *
     * getter/setter over MasterService's dfs_kvcs_eviction_enabled_
     * (bool). Note: test peer writes this member directly.
     */
    bool IsDfsKvcsEvictionEnabled() const;
    void SetDfsKvcsEvictionEnabled(bool value);

    /**
     * @brief KVCS eviction high watermark.
     *
     * getter/setter over MasterService's
     * dfs_kvcs_eviction_high_watermark_ (double, range [0.0, 1.0]).
     */
    double GetDfsKvcsEvictionHighWatermark() const;
    void SetDfsKvcsEvictionHighWatermark(double value);

    /**
     * @brief KVCS eviction low watermark.
     *
     * getter/setter over MasterService's
     * dfs_kvcs_eviction_low_watermark_ (double, range [0.0, 1.0]).
     */
    double GetDfsKvcsEvictionLowWatermark() const;
    void SetDfsKvcsEvictionLowWatermark(double value);

    /**
     * @brief Raw pointer to the KVCS capacity provider, or nullptr.
     *
     * raw pointer accessor over MasterService's
     * dfs_kvcs_capacity_provider_ (std::unique_ptr<KvcsCapacityProvider>).
     * Used for ->GetCapacity() and ->DeleteObject() call chains.
     */
    KvcsCapacityProvider* GetDfsKvcsCapacityProvider() const;

    /**
     * @brief Whether the KVCS capacity provider is installed.
     */
    bool HasDfsKvcsCapacityProvider() const;

    /**
     * @brief Assign (take ownership of) a new KVCS capacity provider.
     */
    void SetDfsKvcsCapacityProvider(std::unique_ptr<KvcsCapacityProvider> value);

    /**
     * @brief Mutex guarding the KVCS usage snapshot.
     *
     * mutable reference to MasterService's dfs_kvcs_usage_mutex_.
     */
    std::mutex& DfsKvcsUsageMutexRef();

    /**
     * @brief Current KVCS usage snapshot.
     *
     * getter over MasterService's dfs_kvcs_usage_ (DfsUsageSnapshot).
     */
    const DfsUsageSnapshot& GetDfsKvcsUsage() const;

    /**
     * @brief Assign a new KVCS usage snapshot.
     *
     * setter over MasterService's dfs_kvcs_usage_.
     */
    void SetDfsKvcsUsage(const DfsUsageSnapshot& value);

    /**
     * @brief Raw pointer to the current DFS allocator, or nullptr.
     *
     * loads MasterService's dfs_allocator_ atomic.
     */
    DfsAllocatorInterface* GetDfsAllocator() const;

    /**
     * @brief Whether a DFS allocator is installed and initialized.
     */
    bool HasDfsAllocator() const;

    /**
     * @brief Store a new allocator pointer into the atomic borrow slot.
     */
    void SetDfsAllocator(DfsAllocatorInterface* ptr);

    /**
     * @brief Assign (take ownership of) a new DFS allocator.
     */
    void SetDfsAllocatorOwner(std::unique_ptr<DfsAllocatorInterface> value);

    /**
     * @brief Take ownership of the current DFS allocator.
     */
    std::unique_ptr<DfsAllocatorInterface> TakeDfsAllocatorOwner();

    /**
     * @brief Mutable reference to the retired allocator generations vector.
     *
     * mutable reference to MasterService's retired_dfs_allocators_.
     */
    std::vector<std::unique_ptr<DfsAllocatorInterface>>&
    RetiredDfsAllocatorsRef();

    /**
     * @brief Raw pointer to the current bucket allocator, or nullptr.
     *
     * loads MasterService's bucket_allocator_ atomic.
     */
    ImmutableBucketAllocator* GetBucketAllocator() const;

    /**
     * @brief Whether a bucket allocator is installed.
     */
    bool HasBucketAllocator() const;

    /**
     * @brief Store a new bucket allocator pointer into the atomic borrow slot.
     */
    void SetBucketAllocator(ImmutableBucketAllocator* ptr);

    /**
     * @brief Run one DFS bucket eviction cycle.
     *
     * Delegates to the owned MasterDfsEvictionRunner. The original function
     * body remains in MasterService::RunBucketDfsEvictionImpl.
     */
    bool RunDfsEviction(
        bool force_one,
        std::optional<int64_t> invalidated_bucket_id = std::nullopt,
        double low_utilization_threshold = -1.0,
        int low_utilization_eviction_limit = -1,
        int low_utilization_attempt_limit = -1);

    /**
     * @brief Validate the DFS root filesystem mount.
     *
     * Forwards to MasterDfsRootGuardRunner::ValidateFilesystem.
     */
    bool ValidateDfsRootFilesystem(const std::string& root, int root_fd = -1) const;

    /**
     * @brief Publish the DFS root identity file.
     *
     * Delegates to MasterDfsRootGuardRunner::PublishIdentity; helpers are
     * defined in dfs_root_guard_types.h.
     */
    bool PublishDfsRootIdentity(const std::string& root, const std::string& identity);

    /**
     * @brief Initialize the DFS root guard state.
     *
     * Delegates to MasterDfsRootGuardRunner::InitializeGuard (60 migrated
     * function body to Runner).
     */
    bool InitializeDfsRootGuard(const std::string& root, const std::string& identity);

    /**
     * @brief Prepare the DFS root for initialization.
     *
     * Delegates to MasterDfsRootGuardRunner::PrepareRootForInitialization
     * (62 migrated function body to Runner).
     */
    bool PrepareDfsRootForInitialization(const DistributedStorageConfig& dfs_config);

    /**
     * @brief Returns true if L4 owns this PutStart call (DFS bucket mode).
     *
     * Returns whether the extension should handle the request; future implementations
     * evaluate dfs_replica_num > 0 && bucket allocator conditions here.
     */
    bool ShouldHandleWriteStart(const ReplicateConfig& config) const;

    /**
     * @brief Mutex guarding bucket recovery critical sections.
     *
     * Physical member of MasterL4Extension (migrated from MasterService in
     * 43).
     */
    std::mutex& DfsBucketRecoveryMutexRef();

    /**
     * @brief Mutex guarding runtime bucket tuning knobs.
     *
     * Physical member of MasterL4Extension (migrated from MasterService in
     * 43). Used by SetDfsMaxBucketCount and SetDfsBucketTuning.
     */
    std::mutex& DfsRuntimeTuningMutexRef();

    /**
     * @brief Mutable reference to the runtime max bucket count override.
     *
     * Physical member of MasterL4Extension (migrated from MasterService in
     * 37). std::optional<int64_t>.
     */
    std::optional<int64_t>& DfsRuntimeMaxBucketCountRef();

    /**
     * @brief KVCS capacity check interval.
     *
     * Physical member of MasterL4Extension (migrated from MasterService in
     * 36). std::chrono::seconds.
     */
    std::chrono::seconds GetDfsKvcsCapacityCheckInterval() const;
    void SetDfsKvcsCapacityCheckInterval(std::chrono::seconds value);

    /**
     * @brief Mutable reference to the "first legacy-root scan pending" flag.
     *
     * CleanupRound takes this flag by reference and clears it on the first
     * successful scan, so the next round skips the one-time legacy-root pass.
     * Returning a mutable reference preserves that by-reference write-back
     * semantics byte-for-byte; the flag itself now lives in this companion
     * object (moved from MasterService).
     */
    bool& DfsHealthProbeInitialScanPendingRef() {
        return dfs_health_probe_initial_scan_pending_;
    }

    /**
     * @brief Mutable reference to the next write-probe cleanup deadline.
     *
     * ReconcileDfsRootFiles compares this deadline against steady_clock::now()
     * and re-arms it after each cleanup round. Returning a mutable reference
     * preserves both the comparison and the assignment byte-for-byte; the
     * deadline itself now lives in this companion object (moved from
     * MasterService).
     */
    std::chrono::steady_clock::time_point& NextDfsHealthProbeCleanupRef() {
        return next_dfs_health_probe_cleanup_;
    }

    /**
     * @brief Whether to restore DFS replicas from bucket metadata after
     * snapshot recovery. Read-only accessor used by the retry thread config
     * and by the MasterService recovery path.
     */
    bool ShouldRestoreFromBucketMetadata() const {
        return dfs_restore_from_bucket_metadata_;
    }

    /**
     * @brief Set the restore-from-bucket-metadata flag. Called once during
     * InitDfsAllocatorFromEnvironment (from MasterService).
     */
    void SetRestoreFromBucketMetadata(bool value) {
        dfs_restore_from_bucket_metadata_ = value;
    }

   private:
    /**
     * @brief DFS allocator retry thread entry point.
     *
     * Moved here from MasterService::DfsAllocatorRetryThreadFunc. All access
     * to MasterService retry members goes through master_ (the extension is a
     * friend of MasterService). The thread is joined in OnMasterStop() before
     * MasterService state is torn down, so master_ is always valid here.
     */
    void DfsRetryThreadFunc();

    // DFS allocator retry thread state. Moved from MasterService in 4;
    // all access is confined to this companion object. Memory orders are
    // preserved byte-for-byte (see master_l4_extension.cpp).
    std::atomic<bool> dfs_retry_running_{false};
    std::atomic<bool> dfs_retry_needed_{false};
    std::thread dfs_retry_thread_;
    std::mutex dfs_retry_mutex_;
    std::condition_variable dfs_retry_cv_;

    // DFS replica filter mode. Moved from MasterService. Bit 1
    // filters DFS allocation/existence checks; Get may still read DFS. The
    // load and exchange use acquire/acq_rel respectively, unchanged.
    std::atomic<uint8_t> dfs_filter_mode_{0};

    // DFS root recovery gating flag. Moved from MasterService.
    // CAS acquisition uses acq_rel; RAII reset uses store(release).
    std::atomic<bool> dfs_root_recovery_in_progress_{false};

    // Whether DFS replicas should be restored from bucket metadata after
    // snapshot recovery. Moved from MasterService. Plain bool:
    // set once during InitDfsAllocatorFromEnvironment, read afterwards.
    bool dfs_restore_from_bucket_metadata_{true};

    // DFS root guard reconciliation interval. Moved from MasterService
    // 12. Default 5 seconds, matching the former inline initializer. Set
    // once during MasterService construction via SetDfsRootGuardInterval; read
    // by the eviction thread timer via GetDfsRootGuardInterval.
    std::chrono::seconds dfs_root_guard_interval_{5};

    // DFS write-probe "first legacy-root scan pending" flag. Moved from
    // MasterService in 15. Default true, matching the former inline
    // initializer. CleanupRound takes it by reference and clears it on the
    // first successful scan; exposed via DfsHealthProbeInitialScanPendingRef().
    bool dfs_health_probe_initial_scan_pending_{true};

    // Next write-probe cleanup deadline. Moved from MasterService
    // 16. Default-constructed (epoch); seeded during MasterService
    // construction to (now + cleanup_interval) and re-armed by
    // ReconcileDfsRootFiles after each round. Exposed via
    // NextDfsHealthProbeCleanupRef().
    std::chrono::steady_clock::time_point next_dfs_health_probe_cleanup_{};

    // DFS write-probe TTL. Moved from MasterService in 17. Default
    // 3600 seconds, matching the former inline initializer. Set once during
    // MasterService construction via SetDfsHealthProbeTtl; read by
    // ReconcileDfsRootFiles CleanupRound and the initialization log line.
    std::chrono::seconds dfs_health_probe_ttl_{3600};

    // DFS write-probe cleanup interval. Moved from MasterService
    // 17. Default 7200 seconds, matching the former inline initializer.
    // Set once during MasterService construction via
    // SetDfsHealthProbeCleanupInterval; used to seed and re-arm
    // next_dfs_health_probe_cleanup_.
    std::chrono::seconds dfs_health_probe_cleanup_interval_{7200};

    // DFS heartbeat interval in seconds. Moved from MasterService
    // . Default 30 seconds, matching the former inline initializer.
    // Set once during MasterService construction via
    // SetDfsHeartbeatIntervalSeconds; updated at runtime via
    // ExchangeDfsHeartbeatIntervalSeconds.
    std::atomic<uint32_t> dfs_heartbeat_interval_seconds_{30};

    // DFS batch timeout fixed budget in milliseconds. Moved from MasterService
    // in . Default kDefaultDfsBatchTimeoutFixedMs, matching the former
    // inline initializer. Set once during MasterService construction via
    // SetDfsBatchTimeoutFixedMs; updated at runtime via
    // ExchangeDfsBatchTimeoutFixedMs.
    std::atomic<uint64_t> dfs_batch_timeout_fixed_ms_{
        kDefaultDfsBatchTimeoutFixedMs};

    // Low-utilization eviction knobs. Migrated from MasterService
    // 35. Defaults match the former inline initializers in
    // master_service.h.
    double dfs_bucket_low_utilization_threshold_{0.05};
    int dfs_bucket_low_utilization_evictions_per_tick_{1};
    int dfs_bucket_low_utilization_attempts_per_tick_{8};
    int dfs_eviction_concurrency_{8};

    // KVCS capacity check interval. Migrated from MasterService
    // 36. Default {5} seconds matches the former inline initializer.
    std::chrono::seconds dfs_kvcs_capacity_check_interval_{5};

    // Runtime max bucket count override. Migrated from MasterService
    // 37. std::optional<int64_t>, no inline initializer (default empty).
    std::optional<int64_t> dfs_runtime_max_bucket_count_;

    // DFS root guard path and identity. Migrated from MasterService
    // . std::string, no inline initializer (default empty).
    std::string dfs_root_guard_path_;
    std::string dfs_root_guard_identity_;

    // DFS root guard inode and replacement lost-data flag. Migrated from
    // MasterService in . Defaults match former inline initializers.
    uint64_t dfs_root_guard_inode_{0};
    bool dfs_root_replacement_lost_data_{false};

    // DFS root guard ready and identity repair pending flags. Migrated from
    // MasterService in . bool{false} matches former inline init.
    bool dfs_root_guard_ready_{false};
    bool dfs_root_identity_repair_pending_{false};

    // Persisted identity token for the configured DFS root. Migrated from
    // MasterService in 41. std::string, no inline initializer.
    std::string dfs_root_identity_;

    // DFS snapshot epoch and its guard mutex. Migrated from MasterService in
    // . UUID default {} matches former inline initializer.
    mutable std::mutex dfs_epoch_mutex_;
    UUID dfs_snapshot_epoch_{};

    // Bucket recovery and runtime tuning mutexes.
    std::mutex dfs_bucket_recovery_mutex_;
    std::mutex dfs_runtime_tuning_mutex_;

    // Non-owning back-pointer. The extension never outlives the master, so a
    // raw pointer is safe and avoids a reference cycle.
    MasterService* master_;

    // DFS bucket eviction runner. The function body is kept here so eviction
    // state and dispatch remain together.
    std::unique_ptr<class MasterDfsEvictionRunner> dfs_eviction_runner_;

    // DFS root guard runner for filesystem validation and root recovery.
    std::unique_ptr<class MasterDfsRootGuardRunner> dfs_root_guard_runner_;
};

}  // namespace l4
}  // namespace mooncake
