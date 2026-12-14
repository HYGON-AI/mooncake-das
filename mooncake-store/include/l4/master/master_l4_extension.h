#pragma once

// Companion object for MasterService (L4 decoupling, pattern A: companion
// pimpl + single friend).
//
// P2 scope: behavior-neutral skeleton. The extension is created unconditionally
// at construction (D2: no MOONCAKE_L4_* switch) but currently holds no state and
// changes no behavior. It is the anchor into which bucket recovery / root
// guard / eviction / write / read-cooperation state moves during P3-P6, one
// code block at a time, so that each migration unit can be compiled and
// behavior-verified instead of moving ~80 members and 169 call sites at once.
//
// Until state is moved here, MasterService keeps all existing DFS members; the
// header convergence target (<=15 net lines) is reached incrementally in P3/P4
// as the code blocks themselves are relocated.

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>

#include "storage/distributed/dfs_io_timeout.h"
#include "storage/distributed/dfs_root_identity.h"
#include "types.h"

namespace mooncake {

class MasterService;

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
     * Currently a no-op; future phases stop L4-owned background threads here
     * before MasterService state is torn down.
     */
    void OnMasterStop();

    // --- DFS allocator retry thread accessors (P3 unit 1) ---
    //
    // Thin wrappers that forward to MasterService's existing retry-thread
    // members. State still lives in MasterService in this phase; these
    // accessors isolate the call sites so the members can move into the
    // companion object in a later unit without touching call sites again.

    /** @brief Start the retry thread if a retry is pending. */
    void StartDfsRetryThreadIfNeeded();

    /** @brief Stop and join the retry thread. */
    void StopDfsRetryThread();

    /** @brief Mark a retry as needed and wake the retry thread. */
    void NotifyDfsRetryNeeded(bool needed);

    /**
     * @brief Build the DFS root binding for the Ping hot path, if eligible.
     *
     * Encapsulates the try_to_lock probe over MasterService's
     * dfs_root_guard_mutex_ and the ready/identity checks. Returns
     * std::nullopt when the lock cannot be taken without blocking or the root
     * guard is not ready, so the Ping path never waits on DFS I/O. Behavior is
     * byte-identical to the inline block it replaces (master_service.cpp
     * ~8997-9005).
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
     * (moved from MasterService in P3 unit12).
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
     * from MasterService in P3 unit17).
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
     * from MasterService in P3 unit17).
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
     * State lives in this companion object (moved from MasterService in P3
     * unit19). Memory order is acquire, matching the original inline loads.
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
     * State lives in this companion object (moved from MasterService in P3
     * unit19). Memory order is acquire, matching the original inline loads.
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
     * Read-only accessor over MasterService's dfs_root_guard_ready_. Used by
     * MaybeBuildDfsRootBinding (Ping hot path) and ReconcileDfsRootFiles.
     * State still lives in MasterService in this phase (Route A); test peer
     * (master_service_test_peer.h) reads it directly, so the member cannot
     * physically move until that test is updated.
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
     * in MasterService in this phase (Route A).
     */
    bool IsDfsRootRecoveryNeeded() const;

    /** @brief Set the DFS root recovery needed flag. */
    void SetDfsRootRecoveryNeeded(bool value);

    /**
     * @brief Whether DFS root identity repair is pending.
     *
     * Read-only accessor over MasterService's dfs_root_identity_repair_pending_.
     * Used by MaybeBuildDfsRootBinding and ReconcileDfsRootFiles. State still
     * lives in MasterService in this phase (Route A).
     */
    bool IsDfsRootIdentityRepairPending() const;

    /** @brief Set the DFS root identity repair pending flag. */
    void SetDfsRootIdentityRepairPending(bool value);

    /**
     * @brief Current DFS root guard filesystem path.
     *
     * Read-only accessor over MasterService's dfs_root_guard_path_. Used by
     * ReconcileDfsRootFiles to snapshot the root path under the guard mutex.
     * State still lives in MasterService in this phase (Route A).
     */
    const std::string& GetDfsRootGuardPath() const;

    /** @brief Set the DFS root guard filesystem path. */
    void SetDfsRootGuardPath(std::string value);

    /**
     * @brief Current DFS root guard identity string.
     *
     * Read-only accessor over MasterService's dfs_root_guard_identity_. Used
     * by MaybeBuildDfsRootBinding (Ping hot path) and ReconcileDfsRootFiles.
     * State still lives in MasterService in this phase (Route A).
     */
    const std::string& GetDfsRootGuardIdentity() const;

    /** @brief Set the DFS root guard identity string. */
    void SetDfsRootGuardIdentity(std::string value);

    /**
     * @brief Current DFS root guard inode number.
     *
     * Read-only accessor over MasterService's dfs_root_guard_inode_. Used by
     * ReconcileDfsRootFiles to snapshot the expected inode under the guard
     * mutex. State still lives in MasterService in this phase (Route A).
     */
    uint64_t GetDfsRootGuardInode() const;

    /** @brief Set the DFS root guard inode number. */
    void SetDfsRootGuardInode(uint64_t value);

    /**
     * @brief Whether the DFS root replacement lost data.
     *
     * Read-only accessor over MasterService's dfs_root_replacement_lost_data_.
     * Used by RecoverDfsRootAfterReplacement to fold the lost-data flag into
     * the current state and update it. State still lives in MasterService in
     * this phase (Route A).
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
     * in MasterService in this phase (Route A): the test peer locks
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
     * lives in MasterService in this phase (Route A): the test peer increments
     * service.dfs_root_guard_device_ directly, so it cannot physically move
     * until that test is updated.
     */
    uint64_t GetDfsRootGuardDevice() const;

    /** @brief Set the DFS root guard device number. */
    void SetDfsRootGuardDevice(uint64_t value);

    /**
     * @brief Mutable reference to the DFS snapshot epoch mutex.
     *
     * Reference accessor over MasterService's dfs_epoch_mutex_. Needed because
     * callers construct std::lock_guard<std::mutex> directly on the mutex.
     * State still lives in MasterService in this phase (Route A).
     */
    std::mutex& DfsEpochMutexRef();

    /**
     * @brief Current DFS snapshot epoch.
     *
     * Read-only accessor over MasterService's dfs_snapshot_epoch_. Used by
     * master_service_l4.cpp to publish and read the epoch. State still lives in
     * MasterService in this phase (Route A).
     */
    const UUID& GetDfsSnapshotEpoch() const;

    /** @brief Set the DFS snapshot epoch. */
    void SetDfsSnapshotEpoch(UUID value);

    /**
     * @brief Current DFS root identity.
     *
     * Read-only accessor over MasterService's dfs_root_identity_. Used by
     * InitializeDfsRootGuard validation, the dfs_config snapshot, and
     * ReadExpectedDfsRootFile match check. State still lives in MasterService
     * in this phase (Route A).
     */
    const std::string& GetDfsRootIdentity() const;

    /**
     * @brief Mutable reference to the DFS root identity.
     *
     * EnsureDfsRootIdentity writes the freshly-generated identity through a
     * non-const std::string& out-parameter (see master_service_l4.cpp ~1291).
     * Returning a mutable reference preserves that by-reference write-back
     * semantics byte-for-byte, including exception path ordering. State still
     * lives in MasterService in this phase (Route A).
     */
    std::string& DfsRootIdentityRef();

    /**
     * @brief Mutable reference to the "first legacy-root scan pending" flag.
     *
     * CleanupRound takes this flag by reference and clears it on the first
     * successful scan, so the next round skips the one-time legacy-root pass.
     * Returning a mutable reference preserves that by-reference write-back
     * semantics byte-for-byte; the flag itself now lives in this companion
     * object (moved from MasterService in P3 unit15).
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
     * MasterService in P3 unit16).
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

    // DFS allocator retry thread state. Moved from MasterService in P3 unit4;
    // all access is confined to this companion object. Memory orders are
    // preserved byte-for-byte (see master_l4_extension.cpp).
    std::atomic<bool> dfs_retry_running_{false};
    std::atomic<bool> dfs_retry_needed_{false};
    std::thread dfs_retry_thread_;
    std::mutex dfs_retry_mutex_;
    std::condition_variable dfs_retry_cv_;

    // DFS replica filter mode. Moved from MasterService in P3 unit8. Bit 1
    // filters DFS allocation/existence checks; Get may still read DFS. The
    // load and exchange use acquire/acq_rel respectively, unchanged.
    std::atomic<uint8_t> dfs_filter_mode_{0};

    // DFS root recovery gating flag. Moved from MasterService in P3 unit9.
    // CAS acquisition uses acq_rel; RAII reset uses store(release).
    std::atomic<bool> dfs_root_recovery_in_progress_{false};

    // Whether DFS replicas should be restored from bucket metadata after
    // snapshot recovery. Moved from MasterService in P3 unit10. Plain bool:
    // set once during InitDfsAllocatorFromEnvironment, read afterwards.
    bool dfs_restore_from_bucket_metadata_{true};

    // DFS root guard reconciliation interval. Moved from MasterService in P3
    // unit12. Default 5 seconds, matching the former inline initializer. Set
    // once during MasterService construction via SetDfsRootGuardInterval; read
    // by the eviction thread timer via GetDfsRootGuardInterval.
    std::chrono::seconds dfs_root_guard_interval_{5};

    // DFS write-probe "first legacy-root scan pending" flag. Moved from
    // MasterService in P3 unit15. Default true, matching the former inline
    // initializer. CleanupRound takes it by reference and clears it on the
    // first successful scan; exposed via DfsHealthProbeInitialScanPendingRef().
    bool dfs_health_probe_initial_scan_pending_{true};

    // Next write-probe cleanup deadline. Moved from MasterService in P3
    // unit16. Default-constructed (epoch); seeded during MasterService
    // construction to (now + cleanup_interval) and re-armed by
    // ReconcileDfsRootFiles after each round. Exposed via
    // NextDfsHealthProbeCleanupRef().
    std::chrono::steady_clock::time_point next_dfs_health_probe_cleanup_{};

    // DFS write-probe TTL. Moved from MasterService in P3 unit17. Default
    // 3600 seconds, matching the former inline initializer. Set once during
    // MasterService construction via SetDfsHealthProbeTtl; read by
    // ReconcileDfsRootFiles CleanupRound and the initialization log line.
    std::chrono::seconds dfs_health_probe_ttl_{3600};

    // DFS write-probe cleanup interval. Moved from MasterService in P3
    // unit17. Default 7200 seconds, matching the former inline initializer.
    // Set once during MasterService construction via
    // SetDfsHealthProbeCleanupInterval; used to seed and re-arm
    // next_dfs_health_probe_cleanup_.
    std::chrono::seconds dfs_health_probe_cleanup_interval_{7200};

    // DFS heartbeat interval in seconds. Moved from MasterService in P3
    // unit19. Default 30 seconds, matching the former inline initializer.
    // Set once during MasterService construction via
    // SetDfsHeartbeatIntervalSeconds; updated at runtime via
    // ExchangeDfsHeartbeatIntervalSeconds.
    std::atomic<uint32_t> dfs_heartbeat_interval_seconds_{30};

    // DFS batch timeout fixed budget in milliseconds. Moved from MasterService
    // in P3 unit19. Default kDefaultDfsBatchTimeoutFixedMs, matching the former
    // inline initializer. Set once during MasterService construction via
    // SetDfsBatchTimeoutFixedMs; updated at runtime via
    // ExchangeDfsBatchTimeoutFixedMs.
    std::atomic<uint64_t> dfs_batch_timeout_fixed_ms_{
        kDefaultDfsBatchTimeoutFixedMs};

    // Non-owning back-pointer. The extension never outlives the master, so a
    // raw pointer is safe and avoids a reference cycle.
    MasterService* master_;
};

}  // namespace l4
}  // namespace mooncake
