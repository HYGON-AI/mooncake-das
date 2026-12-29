#pragma once

#include "client_service.h"

namespace mooncake {

struct DfsReadRequest;
struct DfsWriteRequest;
namespace moonindex {
struct RoutingSnapshot;
}

// Synchronous metadata phase only. DFS workers retain the allocated
// descriptors, never this view of the caller's hints.
struct BatchRouteContext {
    const BatchRouteHints& hints;
    std::shared_ptr<const moonindex::RoutingSnapshot> snapshot;
    std::shared_ptr<moonindex::WriteBatch> write{};
};

// Per-client data-path interface. The default implementation forwards to
// MasterClient. Mount, HA and administrative RPCs remain on MasterClient.
class StoreMetadataClient {
   public:
    using Keys = std::vector<std::string>;
    using Buffers = std::vector<std::vector<Slice>>;
    using Replicas = std::vector<Replica::Descriptor>;
    using Locations = std::vector<DistributedFSDescriptor>;
    using Checksums = std::vector<std::optional<uint64_t>>;
    using WritePlan = std::shared_ptr<moonindex::WriteBatch>;
    using TimePoint = std::chrono::steady_clock::time_point;
    using OnFinish =
        std::function<void(TimePoint, size_t, size_t, size_t, size_t)>;
    template <class T>
    using Result = tl::expected<T, ErrorCode>;
    template <class T>
    using Results = std::vector<Result<T>>;

    explicit StoreMetadataClient(Client& client);
    virtual ~StoreMetadataClient() = default;
    static std::unique_ptr<StoreMetadataClient> Create(
        Client& client, const ClientOptions& options);

    virtual Result<GetReplicaListResponse> GetReplicaList(
        const std::string& key);
    virtual Results<GetReplicaListResponse> BatchGetReplicaList(
        const Keys& keys, const std::string& tenant, ReadSourcePolicy policy);
    virtual Result<bool> ExistKey(const std::string& key);
    virtual Results<bool> BatchExistKey(const Keys& keys,
                                        ReadSourcePolicy policy);
    virtual Results<bool> BatchExistKeyByReplicaType(const Keys& keys,
                                                     ReplicaType type);
    virtual Results<Replicas> BatchPutStart(
        const Keys& keys, const std::vector<std::vector<uint64_t>>& lengths,
        const ReplicateConfig& config);

    virtual Result<void> Get(const std::string& key, const QueryResult& query,
                             std::vector<Slice>& slices);
    virtual Result<void> Put(const std::string& key,
                             std::vector<Slice>& slices,
                             const ReplicateConfig& config);
    virtual Results<void> BatchPut(const Keys& keys, Buffers& slices,
                                   const ReplicateConfig& config,
                                   const Client::WriteBufferStager& stager,
                                   bool group, bool explicit_policy);
    virtual Results<GetReplicaListResponse> BatchGetReplicaListWithRouting(
        const Keys& keys, const std::string& tenant, ReadSourcePolicy policy,
        const BatchRouteHints& hints);
    virtual Results<bool> BatchExistKeyWithRouting(
        const Keys& keys, ReadSourcePolicy policy,
        const BatchRouteHints& hints);
    virtual Results<void> BatchPutWithRouting(
        const Keys& keys, Buffers& slices, const ReplicateConfig& config,
        const Client::WriteBufferStager& stager, bool group,
        bool explicit_policy, const BatchRouteHints& hints);
    virtual Results<Replicas> BatchPutStartWithRouting(
        const Keys& keys, const std::vector<std::vector<uint64_t>>& lengths,
        const ReplicateConfig& config, const BatchRouteContext& route);
    // Only the asynchronous MoonIndex adapter queues missing reports.
    virtual void StopMissingReports() {}
    virtual void ReportMissing(const std::vector<DfsReadRequest>& requests,
                               const Results<void>& results);
    virtual Result<void> VerifyRead(const DfsReadRequest& request,
                                    std::optional<uint64_t> expected);
    virtual void ChecksumWrites(const std::vector<DfsWriteRequest>&,
                                Checksums&) {}
    // Only adapt the backend's copy. Query results and asynchronous
    // completion contexts retain the original allocation credentials.
    virtual bool PrepareDfsIo(DistributedFSDescriptor&) const { return true; }
    virtual bool AllowWrite(const WritePlan&, const UUID&) const {
        return true;
    }
    virtual void DrainBackground() {}

    // One writer per allocation batch. A provider can defer the per-group
    // response until Finish, without retrying partially published work.
    class Completion {
       public:
        virtual ~Completion() = default;
        virtual std::optional<Results<void>> BatchPutEndV2(
            const std::vector<ObjectMetaV2>& metas, ReplicaType type,
            const UUID& epoch) = 0;
        virtual std::optional<Results<void>> BatchPutRevokeV2(
            const std::vector<RevokeObjectMetaV2>& metas, ReplicaType type,
            const UUID& epoch) = 0;
        virtual void Finish(size_t&, size_t&, size_t&, size_t&) {}
        // True transfers completion to the provider, including inline
        // replies. False leaves Finish and accounting with the worker.
        virtual bool FinishAsync(OnFinish) { return false; }
    };
    virtual std::unique_ptr<Completion> BeginCompletion(
        const Keys& keys, const Locations& locations);
    virtual std::unique_ptr<Completion> BeginCompletion(
        const Keys& keys, const Locations& locations, const WritePlan&) {
        return BeginCompletion(keys, locations);
    }

    // Same-node transfers only accept memory replicas. Decide once per
    // batch whether the DFS path must handle any part of the read.
    struct ReadPlan {
        bool ready;
        bool same_node;
    };
    virtual ReadPlan PlanRead(const std::vector<QueryResult>&, bool same_node,
                              bool has_submitter) const {
        return {has_submitter, same_node};
    }
    virtual bool Ready() const { return true; }

    struct DfsPolicy {
        bool master_managed = true;
        bool retry_stale_reads = true;
        bool split_writes = true;
        bool foreground_checksum = true;
        bool range_reads = true;

        bool MasterOwnsWrite(const ReplicateConfig& config) const {
            return master_managed || !config.dfs_replica_num;
        }
    };
    const DfsPolicy& dfs() const { return policy_; }

    // Only MoonIndex's immutable DFS locations are unleased. Preserve the
    // Master's original lease for L3 hits, including mixed batches.
    TimePoint LeaseTimeout(TimePoint start,
                           const GetReplicaListResponse& reply) const {
        if (!policy_.master_managed && reply.replicas.size() == 1 &&
            reply.replicas.front().is_dfs_replica()) {
            return TimePoint::max();
        }
        return start + std::chrono::milliseconds(reply.lease_ttl_ms);
    }

   protected:
    DfsPolicy policy_;
    Client& client_;
    MasterClient& master_;
    bool WriteReady() const;
    std::shared_ptr<DfsMetric> SharedDfsMetric() const;
    ThreadPool& Workers();
    Results<void> SubmitDfsOnly(const Keys& keys, const Buffers& slices,
                                const ReplicateConfig& config,
                                const BatchRouteContext& route);
    virtual void Revoke(Keys, Locations) {}
    virtual void Revoke(Keys keys, Locations locations, const WritePlan&) {
        Revoke(std::move(keys), std::move(locations));
    }
    bool ChecksumEnabled() const;

   private:
    static std::unique_ptr<StoreMetadataClient> MakeMoonIndex(
        Client& client, const MoonIndexOptions& options);
    // PutOperation is private to client_service.cpp. Only staged entries
    // belong to the async worker. Revoke the remaining allocations here.
    template <class Operations>
    void FinishStaging(Operations& ops, const WritePlan& write) {
        Keys failed;
        std::vector<DistributedFSDescriptor> locations;
        for (auto& op : ops) {
            if (op.replicas.empty()) continue;
            if (op.transfer_summary.dfs_completion_deferred) {
                op.SetSuccess();
                continue;
            }
            failed.push_back(op.key);
            locations.push_back(op.replicas.front().get_dfs_descriptor());
            auto error = op.transfer_summary.first_error;
            if (error == ErrorCode::OK) error = ErrorCode::TRANSFER_FAIL;
            op.SetError(error, "DFS staging failed");
        }
        if (!failed.empty()) {
            Revoke(std::move(failed), std::move(locations), write);
        }
    }
};

}  // namespace mooncake
