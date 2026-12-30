#pragma once

#include <atomic>
#include <functional>
#include <mutex>
#include <optional>
#include <string_view>
#include <unordered_map>

#include "batch_route_hints.h"
#include "moonindex/bucket_fd_config.h"
#include "moonindex/router.h"
#include "rpc_types.h"

namespace mooncake {

namespace moonindex {
class WriteGate;
class WriteBatch;
}  // namespace moonindex

class MasterClient;
class ThreadPool;
class QueryResult;
class DistributedStorageBackend;
struct DfsReadRequest;
struct DfsWriteRequest;
struct DfsMetric;
struct EffectiveDfsConfig;

struct MoonIndexSetup;

// Each client binds its own initialized POSIX backend at construction.
struct MoonIndexOptions {
    std::shared_ptr<moonindex::ServerRouter> router;
    std::shared_ptr<DistributedStorageBackend> backend;
    uint64_t capacity = 0;
    uint64_t alignment = 0;
    uint32_t timeout_ms = 0;
    std::string routing_namespace = "default";
    std::shared_ptr<const MoonIndexSetup> setup{};
    // A manually injected backend can still use the process settings.
    std::optional<moonindex::BucketFdConfig> files{};
};

// L4-only adapter for the Store client.
class MoonIndexClient : public std::enable_shared_from_this<MoonIndexClient> {
   public:
    template <typename T>
    using Results = std::vector<tl::expected<T, ErrorCode>>;
    using Keys = std::vector<std::string>;
    using Replicas = std::vector<Replica::Descriptor>;

    MoonIndexClient(std::shared_ptr<moonindex::ServerRouter> router,
                    UUID client_id, uint64_t capacity, uint64_t alignment,
                    uint32_t timeout_ms);
    MoonIndexClient(std::shared_ptr<moonindex::ServerRouter> router,
                    UUID client_id, uint64_t capacity, uint64_t alignment,
                    uint32_t timeout_ms, std::string routing_namespace,
                    std::shared_ptr<ClientMetric> metrics = {});

    Results<Replicas> BatchPutStart(
        const Keys& keys,
        const std::vector<std::vector<uint64_t>>& slice_lengths,
        const ReplicateConfig& config);
    Results<GetReplicaListResponse> BatchGetReplicaList(
        const Keys& keys, const std::string& tenant_id,
        ReadSourcePolicy policy = ReadSourcePolicy::DFS_ONLY);
    Results<bool> BatchExistKey(
        const Keys& keys,
        ReadSourcePolicy policy = ReadSourcePolicy::DFS_ONLY);

    // Hints only affect local routing. Empty hints use the full key.
    Results<Replicas> BatchPutStartWithRouting(
        const Keys& keys,
        const std::vector<std::vector<uint64_t>>& slice_lengths,
        const ReplicateConfig& config, const BatchRouteHints& hints);
    Results<GetReplicaListResponse> BatchGetReplicaListWithRouting(
        const Keys& keys, const std::string& tenant, ReadSourcePolicy policy,
        const BatchRouteHints& hints);
    Results<bool> BatchExistKeyWithRouting(const Keys& keys,
                                           ReadSourcePolicy policy,
                                           const BatchRouteHints& hints);
    [[nodiscard]] Results<void> BatchPutEndV2(
        const std::vector<ObjectMetaV2>& items, ReplicaType type,
        const UUID& dfs_epoch);
    [[nodiscard]] Results<void> BatchPutRevokeV2(
        const std::vector<RevokeObjectMetaV2>& items, ReplicaType type,
        const UUID& dfs_epoch);

    // One instance per allocation batch. Stage the same V2 groups as
    // MasterClient. The first Flush or Finish sends the staged actions.
    class PutCompletion {
       public:
        PutCompletion(const MoonIndexClient& client, const Keys& keys,
                      const std::vector<DistributedFSDescriptor>& locations);
        PutCompletion(const PutCompletion&) = delete;
        PutCompletion& operator=(const PutCompletion&) = delete;

        void BatchPutEndV2(const std::vector<ObjectMetaV2>& metas,
                           ReplicaType type, const UUID& epoch);
        void BatchPutRevokeV2(const std::vector<RevokeObjectMetaV2>& metas,
                              ReplicaType type, const UUID& epoch);
        // The result order is the allocation order, not the callback order.
        enum class State { NotSent, Confirmed, Unknown };
        struct Outcome {
            ErrorCode error = ErrorCode::INVALID_PARAMS;
            State state = State::NotSent;
        };
        const std::vector<Outcome>& outcomes() const { return outcomes_; }
        [[nodiscard]] ErrorCode Flush();
        void Finish(size_t& end_ok, size_t& revoke_ok, size_t& end_failed,
                    size_t& revoke_failed);
        // The worker can release this writer as soon as the groups are
        // submitted. The callback receives the four Finish counts by value.
        using OnFinish = std::function<void(size_t, size_t, size_t, size_t)>;
        void FinishAsync(std::shared_ptr<moonindex::WriteBatch> batch,
                         std::shared_ptr<DfsMetric> metric, OnFinish done);
        void Observe(DfsMetric* metric) const;

       private:
        template <class Dispatch>
        void DispatchGroups(Dispatch dispatch, bool save_indices = true);
        ErrorCode SendGroups();
        void Add(const std::string& key, uint64_t generation, ReplicaType type,
                 const UUID& epoch, moonindex::PutAction action,
                 std::optional<uint64_t> checksum);

        std::shared_ptr<moonindex::ServerRouter> router_;
        struct Item {
            std::string key;
            UUID owner;
            uint64_t generation;
            std::optional<moonindex::PutAction> action;
            std::optional<uint64_t> checksum;
        };
        moonindex::ChannelContext context_;
        uint32_t timeout_ms_;
        std::vector<Item> items_;
        std::vector<Outcome> outcomes_;
        // Views remain stable after construction.
        std::unordered_map<std::string_view, size_t> pending_;
        size_t end_count_ = 0;
        bool valid_ = true;
        std::atomic<bool> sealed_{false};
    };

    [[nodiscard]] Results<moonindex::Verify> BatchInvalidateDfsBucketsV2(
        const moonindex::Reports& reports, const UUID& dfs_epoch);

    Results<GetReplicaListResponse> Query(MasterClient& master,
                                          const Keys& keys,
                                          const std::string& tenant,
                                          ReadSourcePolicy policy);
    Results<bool> Exist(MasterClient& master, const Keys& keys,
                        ReadSourcePolicy policy);
    Results<GetReplicaListResponse> QueryWithRouting(
        MasterClient& master, const Keys& keys, const std::string& tenant,
        ReadSourcePolicy policy, const BatchRouteHints& hints);
    Results<bool> ExistWithRouting(MasterClient& master, const Keys& keys,
                                   ReadSourcePolicy policy,
                                   const BatchRouteHints& hints);
    using PutTier = std::function<Results<void>(const ReplicateConfig&)>;
    Results<void> BatchPut(ReplicateConfig config, size_t count,
                           bool can_write_dfs, const PutTier& put);
    Results<void> BatchPut(ReplicateConfig config, size_t count,
                           bool can_write_dfs, const PutTier& memory,
                           const PutTier& dfs);
    bool AttachStorage(DistributedStorageBackend& backend,
                       EffectiveDfsConfig* effective = nullptr);
    bool AttachStorage(DistributedStorageBackend& backend,
                       EffectiveDfsConfig* effective,
                       const moonindex::BucketFdConfig& files);
    static bool SameBucketCreator(const DistributedFSDescriptor& left,
                                  const DistributedFSDescriptor& right);
    static bool OnlyDfs(const std::vector<QueryResult>& queries);
    static void ChecksumWrites(
        const std::vector<DfsWriteRequest>& requests,
        std::vector<std::optional<uint64_t>>& checksums);
    static tl::expected<void, ErrorCode> VerifyRead(
        const DfsReadRequest& request, std::optional<uint64_t> expected);

    // Per client. Other clients can still use the same router.
    void StopMissingReports() { reports_ = ReportState::Stopped; }
    void ReportMissing(const std::vector<DfsReadRequest>& requests,
                       const Results<void>& results, ThreadPool& pool);
    uint64_t alignment() const { return context_.layout.alignment; }

   private:
    friend class MoonIndexMetadataClient;
    using Snapshot = std::shared_ptr<const moonindex::RoutingSnapshot>;
    Results<Replicas> StartOnSnapshot(
        const Keys& keys, const std::vector<std::vector<uint64_t>>& lengths,
        const ReplicateConfig& config, const BatchRouteHints& hints,
        const Snapshot& snapshot,
        const std::shared_ptr<moonindex::WriteBatch>& batch = {});
    Results<GetReplicaListResponse> GetOnSnapshot(const Keys& keys,
                                                  const std::string& tenant,
                                                  ReadSourcePolicy policy,
                                                  const BatchRouteHints& hints,
                                                  const Snapshot& snapshot);
    Results<bool> ExistOnSnapshot(const Keys& keys, ReadSourcePolicy policy,
                                  const BatchRouteHints& hints,
                                  const Snapshot& snapshot);
    struct BucketFiles;
    struct Foreground;
    std::once_flag foreground_once_;
    std::shared_ptr<Foreground> foreground_;
    std::shared_ptr<moonindex::ServerRouter> router_;
    moonindex::ChannelContext context_;
    uint32_t timeout_ms_;
    const std::string routing_namespace_;
    std::shared_ptr<moonindex::WriteGate> write_gate_;
    std::shared_ptr<RpcDrainGuard> background_ =
        std::make_shared<RpcDrainGuard>();
    enum class ReportState { Idle, Pending, Stopped };
    struct MissingBatch;
    std::atomic<ReportState> reports_{ReportState::Idle};
    void FinishReports();
};

}  // namespace mooncake
