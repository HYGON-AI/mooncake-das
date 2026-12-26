#pragma once

#include <utility>
#include <future>
#include <thread>

#include "master_service.h"
#include "immutable_bucket_allocator_test_peer.h"
#include "storage/distributed/immutable_bucket_allocator.h"

namespace mooncake::test {

// The single test access boundary for MasterService. Keep test-only inspection,
// mutation and synchronous drivers here, not in the production service API.
// Raw state accessors do not acquire locks. Callers must preserve the service's
// lock order; synchronous drivers must not race their background workers.
class MasterServiceTestPeer {
   public:
    static void SetDfsAllocator(MasterService& service,
                         DfsAllocatorInterface* allocator) {
        service.dfs_allocator_.store(allocator);
    }

    static ImmutableBucketAllocator& BucketAllocator(MasterService& service) {
        return *service.bucket_allocator_;
    }

    static bool RecoverDfsRoot(MasterService& service, const std::string& root,
                               const std::string& identity) {
        return service.RecoverDfsRootAfterReplacement(root, identity);
    }

    static std::vector<int64_t> GetTrackedDfsBucketIds(MasterService& service) {
        auto snapshot = service.bucket_allocator_->GetBucketIdSnapshot();
        return snapshot ? snapshot->bucket_ids : std::vector<int64_t>{};
    }

    static std::optional<bool> HasDfsReplicaInMetadata(MasterService& service,
                                                const std::string& key) {
        std::shared_lock<std::shared_mutex> snapshot_lock(
            service.master_state_mutex_);
        MasterService::MetadataAccessorRO accessor(
            &service,
            service.MakeObjectIdentityForRequest(key, TenantId::Default()));
        if (!accessor.Exists()) return std::nullopt;
        return accessor.Get().HasReplica(
            [](const Replica& replica) { return replica.is_dfs_replica(); });
    }

    static void SetDfsRootRecoveryBeforeCommitHook(MasterService& service,
                                            std::function<void()> hook) {
        service.dfs_root_recovery_before_commit_hook_ = std::move(hook);
    }

    static void SetDfsBatchReservationHook(MasterService& service,
                                    std::function<void()> hook) {
        service.dfs_batch_reservation_hook_ = std::move(hook);
    }

    static void SetDfsRootStatErrorForTesting(MasterService& service, int error) {
        service.dfs_root_stat_error_for_testing_.store(
            error, std::memory_order_release);
    }

    static void ReconcileDfsRootFiles(MasterService& service) {
        service.ReconcileDfsRootFiles();
    }

    static void ChangeExpectedDfsDevice(MasterService& service) {
        std::lock_guard lock(service.dfs_root_guard_mutex_);
        ++service.dfs_root_guard_device_;
    }

    static bool PublishDfsRootIdentity(MasterService& service,
                                       const std::string& root,
                                       const std::string& identity) {
        return service.PublishDfsRootIdentity(root, identity);
    }

    static bool PrepareDfsRootForInitialization(
        MasterService& service, const DistributedStorageConfig& config) {
        return service.PrepareDfsRootForInitialization(config);
    }

    static void SetDfsIdentityBeforePublishHook(MasterService& service,
                                                std::function<void()> hook) {
        service.dfs_root_identity_before_publish_hook_ = std::move(hook);
    }

    static bool IsDfsEnabled(const MasterService& service) {
        return service.enable_dfs_.load(std::memory_order_acquire);
    }

    static bool IsDfsRootRecoveryNeeded(MasterService& service) {
        std::lock_guard lock(service.dfs_root_guard_mutex_);
        return service.dfs_root_recovery_needed_;
    }

    static bool IsDfsRootRecoveryInProgress(const MasterService& service) {
        return service.dfs_root_recovery_in_progress_.load(
            std::memory_order_acquire);
    }

    static void RequestMemoryEviction(MasterService& service) {
        service.need_mem_eviction_ = true;
    }

    static bool SetProcessingKeyForTest(MasterService& service, const std::string& key, bool processing) {
        auto hold = WriteObject(service, ObjectIdentity{TenantId::Default(), key});
        if (!hold) return false;
        hold->state().is_processing = processing;
        return true;
    }
    static std::optional<std::chrono::system_clock::time_point> GetLeaseTimeoutForTest(
        MasterService& service, const std::string& key,
        const TenantId& tenant = TenantId::Default()) {
        auto hold = ReadObject(service, ObjectIdentity{service.ResolveRequestTenantId(tenant), key});
        if (!hold) return std::nullopt;
        SpinLocker lock(&hold->metadata().lock);
        return hold->metadata().EvictionDeadline();
    }
    struct ObjectWriteState {
        bool is_processing = false;
        std::optional<uint64_t> checksum;
        bool has_memory_replica = false;
        bool has_dfs_replica = false;
        uint64_t dfs_generation = 0;
    };

    static std::optional<ObjectWriteState> GetObjectWriteStateForTest(
        const MasterService& service, const std::string& key,
        const TenantId& tenant = TenantId::Default()) {
        auto hold = ReadObject(
            service,
            ObjectIdentity{service.ResolveRequestTenantId(tenant), key});
        if (!hold) return std::nullopt;
        const auto& metadata = hold->metadata();
        SpinLocker lock(&metadata.lock);
        ObjectWriteState state;
        state.is_processing = hold->state().is_processing;
        state.checksum = metadata.GetPart(0).checksum();
        metadata.VisitReplicas(
            [](const Replica&) { return true; },
            [&state](const Replica& replica) {
                state.has_memory_replica =
                    state.has_memory_replica || replica.is_memory_replica();
                if (replica.is_dfs_replica()) {
                    state.has_dfs_replica = true;
                    state.dfs_generation = replica.get_dfs_descriptor()
                                               .AllocationGeneration();
                }
            });
        return state;
    }

    static bool DuringDfsEvictionAfterValidation(MasterService& service, const std::function<void()>& action,
        bool* physically_freed = nullptr) {
        bool reached = false;
        service.dfs_bucket_after_validation_hook_ = [&] {
            if (reached) return;
            reached = true;
            action();
        };
        // Hold another shared owner across the entire transaction, including
        // metadata removal. Any exclusive master commit would deadlock this
        // deterministic test (bounded by the native test runner's timeout).
        std::promise<void> held;
        std::promise<void> release;
        auto released = release.get_future();
        std::thread holder([&] {
            std::shared_lock<std::shared_mutex> lock(
                service.master_state_mutex_);
            held.set_value();
            released.wait();
        });
        held.get_future().wait();
        if (physically_freed) {
            *physically_freed = service.RunBucketDfsEvictionInternal(true);
        } else {
            service.RunDfsEvictionForTesting();
        }
        release.set_value();
        holder.join();
        service.dfs_bucket_after_validation_hook_ = {};
        return reached;
    }

    static void ExpireDfsDeletions(MasterService& service) {
        ImmutableBucketAllocatorTestPeer::ExpireDeletions(
            *service.bucket_allocator_);
    }

    static void PostponeDfsRetry(MasterService& service, int64_t bucket_id) {
        ImmutableBucketAllocatorTestPeer::PostponeRetry(
            *service.bucket_allocator_, bucket_id);
    }

    static size_t RetryDfsDeletions(MasterService& service) {
        return service.bucket_allocator_->RetryFailedEvictions();
    }

    static void StopEviction(MasterService& service) {
        service.eviction_running_ = false;
        if (service.eviction_thread_.joinable())
            service.eviction_thread_.join();
        if (service.dfs_eviction_thread_.joinable())
            service.dfs_eviction_thread_.join();
    }

    static bool RunBucketDfsEviction(MasterService& service, bool force_one) {
        return service.RunBucketDfsEvictionInternal(force_one);
    }

    static bool RunLowUtilizationBucketEviction(MasterService& service) {
        return service.RunBucketDfsEvictionInternal(false, std::nullopt, 0.75);
    }

    static uint64_t GetDfsUsedBytes(MasterService& service) {
        return service.bucket_allocator_->GetUsedBytes();
    }

    static size_t DfsEvictionWorkerCount(const MasterService& service) {
        return service.dfs_eviction_worker_pool_.WorkerCount();
    }

    static uint64_t DfsEvictionParallelRunCount(const MasterService& service) {
        return service.dfs_eviction_worker_pool_.ParallelRunCount();
    }

    static bool RunDfsEvictionWorkerTask(MasterService& service,
                                         std::function<void(size_t)> task) {
        auto& pool = service.dfs_eviction_worker_pool_;
        return pool.Run(pool.WorkerCount(), task);
    }

    static void StopDfsEvictionWorkerPool(MasterService& service) {
        service.dfs_eviction_worker_pool_.Stop();
    }

    static bool InvalidateDfsBucket(MasterService& service, int64_t bucket_id) {
        return service.RunBucketDfsEvictionInternal(false, bucket_id);
    }

    static bool HasPendingDfsInvalidation(MasterService& service,
                                          int64_t bucket_id) {
        std::lock_guard<std::mutex> lock(
            service.invalidated_dfs_buckets_mutex_);
        return service.invalidated_dfs_buckets_.contains(bucket_id);
    }

    explicit MasterServiceTestPeer(MasterService& service)
        : service_(service) {}

    size_t RunWeightReconciliationForTesting(uint64_t now_ms,
                                             size_t limit = 32) {
        return service_.weight_manager_.ReconcileWeightMetadataStoreOnce(now_ms,
                                                                         limit);
    }

    bool DropWeightGroupMemberForTesting(const WeightRevisionIdentity& identity,
                                         const std::string& key) {
        return service_
            .RemoveObject(key, TenantId(identity.tenant_id), true, true)
            .has_value();
    }

    using MetadataAccessorRO = MasterService::MetadataAccessorRO;
    using MetadataAccessorRW = MasterService::MetadataAccessorRW;
    using ObjectIdentity = MasterService::ObjectIdentity;
    using ObjectMetadata = mooncake::ObjectMetadata;
    using PromotionQueueResult = mooncake::PromotionQueueResult;
    using PromotionTask = mooncake::PromotionTask;
    using NamespaceEvictionResult = MasterService::NamespaceEvictionResult;

    static constexpr auto kDynamicReplicationWindowEntryLimit =
        DynamicReplicationController::kWindowEntryLimit;
    static constexpr auto kMaxPromotionExecutionFailures =
        MasterService::kMaxPromotionExecutionFailures;
    static constexpr auto kPromotionCandidateMaxRetries =
        PromotionCandidateTracker::kMaxRetries;

    ErrorCode SetBatchOpLogBackendForTesting(
        std::shared_ptr<HaKvBackend> backend);

    void SetBatchOpLogWriterFactoryForTesting(
        MasterService::BatchOpLogWriterFactory factory);

    // The OpLog payload built from one object's metadata, so a suite can name
    // the fields that payload carries.
    static std::string SerializeMetadataForOpLogForTesting(
        MasterService& service, const ObjectMetadata& metadata);
    static std::string
    SerializeMetadataForOpLogFromReplicaDescriptorsForTesting(
        MasterService& service, const ObjectMetadata& metadata,
        const std::vector<Replica::Descriptor>& replicas);

    // Drive one eviction cycle synchronously, without the periodic worker.
    void RunBatchEvictForTesting(double evict_ratio_target,
                                 double evict_ratio_lowerbound);

    void RunNoFBatchEvictForTesting(double evict_ratio_target,
                                    double evict_ratio_lowerbound);

    void RunDfsEvictionForTesting();

    void ConfigureKvcsCapacityForTesting(
        std::unique_ptr<KvcsCapacityProvider> provider, bool eviction_enabled,
        double high_watermark, double low_watermark);

    void RefreshKvcsDfsUsageForTesting();

    // Queue one segment through the private HTTP metadata cleanup path, as the
    // client monitor does when a client times out.
    void CleanupHttpMetadataForTesting(const std::string& segment_name);

    // Segments waiting in the remote HTTP metadata cleanup queue.
    size_t HttpMetadataCleanupQueueSizeForTesting() const;

    // Drive one tenant watermark eviction pass without the periodic worker.
    void RunTenantEvictForTesting();

    // The service's walk over the namespaces that hold objects.
    void VisitNamespaces(
        const std::function<void(const TenantId&, metadata::Namespace&)>& visit)
        const {
        service_.VisitNamespaces(visit);
    }

    // Enable epoch bookkeeping without starting a live KV event publisher.
    void SetKvTenantEpochTrackingForTesting(bool enabled);

    // Called once per tenant RemoveAll has finished removing. Tests can commit
    // into a tenant the walk already passed to pin the interleaving.
    void SetRemoveAllTenantHookForTesting(
        std::function<void(const TenantId&)> hook);

    // Counts of published clears and clears suppressed by a concurrent commit.
    uint64_t GetKvClearedPublishedForTesting() const;

    uint64_t GetKvClearedSuppressedForTesting() const;

    void SetNoFProbeFnForTesting(MasterService::NoFProbeFn fn);

    size_t GetMountedNoFSegmentCountForTesting();

    bool IsNoFSegmentMountedForTesting(const UUID& segment_id);

    std::optional<uint32_t> GetNoFHeartbeatFailureCountForTesting(
        const UUID& segment_id);

    size_t RunPromotionCandidateRetryForTesting();

    size_t CountCandidatesForTesting(const TenantId& tenant_id);

    void ResetCandidateBackoffsForTesting();

    size_t SoftPinHeapSize() const;

    size_t SoftPinRegistrationCount() const;

    static auto& AllocationStrategy(MasterService& service) {
        return service.allocation_strategy_;
    }
    static const auto& AllocationStrategy(const MasterService& service) {
        return service.allocation_strategy_;
    }

    static auto& BatchOplogStorage(MasterService& service) {
        return service.batch_oplog_storage_;
    }
    static const auto& BatchOplogStorage(const MasterService& service) {
        return service.batch_oplog_storage_;
    }

    static auto& ClientLivenessRecords(MasterService& service) {
        return service.client_liveness_records_;
    }
    static const auto& ClientLivenessRecords(const MasterService& service) {
        return service.client_liveness_records_;
    }

    static auto& ClientMutex(MasterService& service) {
        return service.client_mutex_;
    }
    static const auto& ClientMutex(const MasterService& service) {
        return service.client_mutex_;
    }

    static auto& DynamicReplicationWindows(MasterService& service) {
        return service.dynamic_replication_.windows_;
    }
    static const auto& DynamicReplicationWindows(const MasterService& service) {
        return service.dynamic_replication_.windows_;
    }

    // A replica-action lease is recorded per tenant and keyed by proposal id,
    // so a caller names both.
    static std::optional<ReplicaActionLease> FindDynamicReplicationLease(
        MasterService& service, const TenantId& tenant_id,
        const UUID& proposal_id) {
        return service.dynamic_replication_.FindLease(tenant_id, proposal_id);
    }

    // A tenant keeps a lease table only while one of its leases is in flight.
    static bool HasDynamicReplicationLeaseTable(
        const DynamicReplicationController& controller,
        const TenantId& tenant_id) {
        std::lock_guard<std::mutex> lock(controller.lease_mutex_);
        return controller.leases_.contains(tenant_id);
    }

    static auto& EnableDfs(MasterService& service) {
        return service.enable_dfs_;
    }
    static const auto& EnableDfs(const MasterService& service) {
        return service.enable_dfs_;
    }

    static auto& DfsAllocator(MasterService& service) {
        return service.dfs_allocator_;
    }
    static const auto& DfsAllocator(const MasterService& service) {
        return service.dfs_allocator_;
    }

    static bool UsesKvcs(const MasterService& service) {
        return service.use_kvcs_;
    }

    static auto& EnableOplog(MasterService& service) {
        return service.enable_oplog_;
    }
    static const auto& EnableOplog(const MasterService& service) {
        return service.enable_oplog_;
    }

    static auto& EvictionRunning(MasterService& service) {
        return service.eviction_running_;
    }
    static const auto& EvictionRunning(const MasterService& service) {
        return service.eviction_running_;
    }

    static auto& EvictionThread(MasterService& service) {
        return service.eviction_thread_;
    }
    static const auto& EvictionThread(const MasterService& service) {
        return service.eviction_thread_;
    }

    static auto& LocalSsdManager(MasterService& service) {
        return service.local_ssd_manager_;
    }
    static const auto& LocalSsdManager(const MasterService& service) {
        return service.local_ssd_manager_;
    }

    static std::unique_ptr<MasterService> CreateWithMetadataStripeCount(
        const MasterServiceConfig& config, size_t stripe_count) {
        return std::unique_ptr<MasterService>(
            new MasterService(config, stripe_count));
    }

    // One namespace per tenant id written to, owning that tenant's object
    // route and its group index.
    static auto& Namespaces(MasterService& service) {
        return service.namespaces_;
    }
    static const auto& Namespaces(const MasterService& service) {
        return service.namespaces_;
    }

    static void SetBeforeNamespaceCreateHook(MasterService& service,
                                             std::function<void()> hook) {
        service.before_namespace_create_hook_ = std::move(hook);
    }

    // The object under `object_id`, held shared or exclusively for the
    // caller's scope the way a request path holds it; nullopt when that
    // tenant is absent or the key holds no object. A test parks a path that
    // must take the key by keeping the write guard.
    static std::optional<route::ReadGuard> ReadObject(
        const MasterService& service, const ObjectIdentity& object_id) {
        const metadata::Namespace* ns =
            service.namespaces_.Lookup(object_id.tenant_id);
        return ns == nullptr ? std::nullopt
                             : ns->objects.Read(object_id.user_key);
    }
    static std::optional<route::WriteGuard> WriteObject(
        MasterService& service, const ObjectIdentity& object_id) {
        metadata::Namespace* ns =
            service.namespaces_.Lookup(object_id.tenant_id);
        return ns == nullptr ? std::nullopt
                             : ns->objects.Write(object_id.user_key);
    }

    static auto& NeedMemEviction(MasterService& service) {
        return service.need_mem_eviction_;
    }
    static const auto& NeedMemEviction(const MasterService& service) {
        return service.need_mem_eviction_;
    }

    static auto& NofSegmentManager(MasterService& service) {
        return service.nof_segment_manager_;
    }
    static const auto& NofSegmentManager(const MasterService& service) {
        return service.nof_segment_manager_;
    }

    static auto& OrderedOplogWriter(MasterService& service) {
        return service.ordered_oplog_writer_;
    }
    static const auto& OrderedOplogWriter(const MasterService& service) {
        return service.ordered_oplog_writer_;
    }

    static auto& PromotionAdmissionThreshold(MasterService& service) {
        return service.promotion_admission_threshold_;
    }
    static const auto& PromotionAdmissionThreshold(
        const MasterService& service) {
        return service.promotion_admission_threshold_;
    }

    static auto& PromotionCandidateCount(MasterService& service) {
        return service.promotion_candidates_.count_;
    }
    static const auto& PromotionCandidateCount(const MasterService& service) {
        return service.promotion_candidates_.count_;
    }

    static auto& PromotionInFlight(MasterService& service) {
        return service.promotion_in_flight_;
    }
    static const auto& PromotionInFlight(const MasterService& service) {
        return service.promotion_in_flight_;
    }

    static auto& ReplicaCleanupWorker(MasterService& service) {
        return service.replica_cleanup_worker_;
    }
    static const auto& ReplicaCleanupWorker(const MasterService& service) {
        return service.replica_cleanup_worker_;
    }

    static auto& RootFsDir(MasterService& service) {
        return service.root_fs_dir_;
    }
    static const auto& RootFsDir(const MasterService& service) {
        return service.root_fs_dir_;
    }

    static auto& SegmentManager(MasterService& service) {
        return service.segment_manager_;
    }
    static const auto& SegmentManager(const MasterService& service) {
        return service.segment_manager_;
    }

    static auto& MasterStateMutex(MasterService& service) {
        return service.master_state_mutex_;
    }
    static const auto& MasterStateMutex(const MasterService& service) {
        return service.master_state_mutex_;
    }

    // Restore lifecycle (RFC #4700, slice 1).
    static MasterService::RestoreLifecycleState GetRestoreLifecycleState(
        MasterService& service) {
        return service.lifecycle_state_.load(std::memory_order_acquire);
    }

    // Force a lifecycle state so worker-admission can be tested without
    // running a real promotion restore.
    static void SetRestoreLifecycleStateForTesting(
        MasterService& service, MasterService::RestoreLifecycleState state) {
        service.lifecycle_state_.store(state, std::memory_order_release);
    }

    bool AdmitsBusinessWorkersForTesting() const {
        return service_.AdmitsBusinessWorkers();
    }

    static auto& SoftPinDeadlineIndex(MasterService& service) {
        return service.soft_pin_deadline_index_;
    }
    static const auto& SoftPinDeadlineIndex(const MasterService& service) {
        return service.soft_pin_deadline_index_;
    }

    static auto& TaskManager(MasterService& service) {
        return service.task_manager_;
    }
    static const auto& TaskManager(const MasterService& service) {
        return service.task_manager_;
    }

    static auto& TenantQuotaPolicyMutex(MasterService& service) {
        return service.tenant_quota_policy_->manager_.policy_mutex_;
    }
    static const auto& TenantQuotaPolicyMutex(const MasterService& service) {
        return service.tenant_quota_policy_->manager_.policy_mutex_;
    }

    static auto& TenantQuotaPolicyStore(MasterService& service) {
        return service.tenant_quota_policy_->manager_.policy_store_;
    }
    static const auto& TenantQuotaPolicyStore(const MasterService& service) {
        return service.tenant_quota_policy_->manager_.policy_store_;
    }

    static auto& TenantQuotaRecomputeMutex(MasterService& service) {
        return service.tenant_quota_policy_->manager_.recompute_mutex_;
    }
    static const auto& TenantQuotaRecomputeMutex(const MasterService& service) {
        return service.tenant_quota_policy_->manager_.recompute_mutex_;
    }

    static auto& TenantQuotaTable(MasterService& service) {
        return service.tenant_quota_policy_->manager_.table_;
    }
    static const auto& TenantQuotaTable(const MasterService& service) {
        return service.tenant_quota_policy_->manager_.table_;
    }

    static auto& WeightMetadata(MasterService& service) {
        return service.weight_manager_.weight_metadata_;
    }
    static auto& WeightManager(MasterService& service) {
        return service.weight_manager_;
    }
    static const auto& WeightMetadata(const MasterService& service) {
        return service.weight_manager_.weight_metadata_;
    }

    auto AddReplicaForRetainedClient(const UUID& client_id,
                                     const std::string& key,
                                     const TenantId& tenant_id,
                                     Replica& replica)
        -> tl::expected<bool, ErrorCode> {
        return service_.AddReplicaForRetainedClient(client_id, key, tenant_id,
                                                    replica);
    }

    tl::expected<uint64_t, ErrorCode> AppendOpLogVisibleBeforeDurable(
        OpType type, const std::string& tenant_id, const std::string& key,
        const std::string& payload) {
        return service_.AppendOpLogVisibleBeforeDurable(type, tenant_id, key,
                                                        payload);
    }

    tl::expected<OpLogEntry, ErrorCode> AppendOpLogWithDurableFinalize(
        OpType type, const std::string& tenant_id, const std::string& key,
        const std::string& payload,
        MasterService::DurableFinalizeCallback callback) {
        return service_.AppendOpLogWithDurableFinalize(
            type, tenant_id, key, payload, std::move(callback));
    }

    void CleanupExpiredDynamicReplicationState() {
        service_.CleanupExpiredDynamicReplicationState();
    }

    void CleanupExpiredSoftPins(
        const std::chrono::system_clock::time_point& now) {
        service_.CleanupExpiredSoftPins(now);
    }

    // The caller holds the key exclusively, as through MetadataAccessorRW.
    void ClearDynamicReplicationStateForKey(const TenantId& tenant_id,
                                            const std::string& key,
                                            route::ObjectState& state) {
        service_.dynamic_replication_.ClearPendingLocked(tenant_id, key, state);
    }

    void ClearLocalDiskHandlesOwnedBy(const UUID& owner) {
        service_.ClearLocalDiskHandlesOwnedBy(owner);
    }

    void ClearInvalidHandles() { service_.ClearInvalidHandles(); }

    void DiscardExpiredProcessingReplicas(
        const TenantId& tenant_id,
        const std::chrono::system_clock::time_point& now) {
        if (const metadata::Namespace* ns =
                service_.namespaces_.Lookup(tenant_id)) {
            service_.DiscardExpiredProcessingReplicas(*ns, now);
        }
    }

    uint32_t DynamicReplicationAdmissionMinHits() const {
        return service_.dynamic_replication_.AdmissionMinHits();
    }

    static int64_t DynamicReplicationNowMs() {
        return DynamicReplicationController::NowMs();
    }

    uint64_t DynamicReplicationVersionEpoch(
        const ObjectMetadata& metadata) const {
        return DynamicReplicationController::VersionEpoch(metadata);
    }

    // Submits a dynamic replica proposal under the shared state lock that
    // SubmitReplicaActionProposalLocked expects.
    tl::expected<ReplicaActionLease, ErrorCode> SubmitReplicaActionProposal(
        const ReplicaActionProposal& proposal) {
        std::shared_lock<std::shared_mutex> lock(service_.master_state_mutex_);
        return service_.SubmitReplicaActionProposalLocked(proposal);
    }

    size_t EraseReplicasWithCacheTotalAccounting(
        MetadataAccessorRW& accessor,
        const std::function<bool(const Replica&)>& pred_fn,
        std::vector<ReplicaID>* erased_replica_ids = nullptr) {
        return service_.EraseReplicasWithCacheTotalAccounting(
            accessor, pred_fn, erased_replica_ids);
    }

    NamespaceEvictionResult EvictNamespaceMemory(const TenantId& tenant_id,
                                                 uint64_t target_bytes) {
        return service_.EvictNamespaceMemory(tenant_id, target_bytes);
    }

    void FinalizeExpiredProcessingReplicasAfterDurable(
        route::ObjectRef object, const OpLogEntry& durable_entry,
        const std::chrono::system_clock::time_point& ttl) {
        service_.FinalizeExpiredProcessingReplicasAfterDurable(
            std::move(object), durable_entry, ttl);
    }

    void FinalizeMetadataEraseAfterDurable(route::ObjectRef object,
                                           const TenantId& tenant_id) {
        service_.FinalizeMetadataEraseAfterDurable(std::move(object),
                                                   tenant_id);
    }

    void FinalizeRemovedReplicasAfterDurable(
        const OpLogEntry& durable_entry,
        const std::vector<ReplicaID>& replica_ids) {
        service_.FinalizeRemovedReplicasAfterDurable(durable_entry,
                                                     replica_ids);
    }

    std::shared_ptr<ClientLivenessRecord> FindClientRecord(
        const UUID& client_id) const {
        return service_.FindClientRecord(client_id);
    }

    // Resolves the namespace, creating it through the table's factory on first
    // use; the factory hangs the namespace policy's attachment (the tenant's
    // quota account) on it.
    metadata::Namespace& GetOrCreateNamespace(const TenantId& tenant_id) {
        return service_.namespaces_.GetOrCreate(tenant_id);
    }

    // The tenant's one stable quota account; multi-tenancy only.
    mooncake::TenantQuotaAccount& TenantQuotaAccount(
        const TenantId& tenant_id) {
        return service_.tenant_quota_policy_->manager_.AccountFor(tenant_id);
    }

    bool IsReplicaReadable(const Replica& replica) const {
        return service_.IsReplicaReadable(replica);
    }

    static std::vector<std::string> KvMediaForMetadata(
        const ObjectMetadata& metadata) {
        return MasterService::KvMediaForMetadata(metadata);
    }

    static std::vector<std::string> KvMediaForRemoval(
        const ObjectMetadata& metadata) {
        return MasterService::KvMediaForRemoval(metadata);
    }

    void LoadTenantQuotaPoliciesFromStoreOrThrow() {
        service_.tenant_quota_policy_->manager_.LoadPoliciesOrThrow();
    }

    ObjectIdentity MakeObjectIdentityForRequest(
        const std::string& user_key, const TenantId& tenant_id) const {
        return service_.MakeObjectIdentityForRequest(user_key, tenant_id);
    }

    bool ObserveDynamicReplicationAccess(const ObjectIdentity& object_id) {
        return service_.dynamic_replication_.ObserveAccess(object_id.tenant_id,
                                                           object_id.user_key);
    }

    bool ProcessClientOffboardingJob(ClientOffboardingJob& job) {
        return service_.ProcessClientOffboardingJob(job);
    }

    tl::expected<void, ErrorCode> PushOffloadingQueue(
        const ObjectIdentity& object_id, Replica& replica,
        std::vector<UUID>* mirror_clients = nullptr) {
        return service_.PushOffloadingQueue(object_id, replica, mirror_clients);
    }

    const TenantId& ResolveRequestTenantId(const TenantId& tenant_id) const {
        return service_.ResolveRequestTenantId(tenant_id);
    }

    size_t RunPromotionCandidateRetry() {
        return service_.RunPromotionCandidateRetry();
    }

    PromotionQueueResult TryPushPromotionQueue(const ObjectIdentity& object_id,
                                               bool record_candidate = true) {
        return service_.TryPushPromotionQueue(object_id, record_candidate);
    }

   private:
    MasterService& service_;
};

}  // namespace mooncake::test
