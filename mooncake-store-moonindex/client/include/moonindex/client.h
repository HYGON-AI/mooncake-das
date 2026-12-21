#pragma once

#include <atomic>
#include <functional>
#include <string_view>
#include <unordered_map>

#include "moonindex/router.h"
#include "rpc_types.h"

namespace mooncake {

class MasterClient;
class ThreadPool;
class QueryResult;
class DistributedStorageBackend;
struct DfsReadRequest;
struct DfsWriteRequest;

// Each client binds its own initialized POSIX backend at construction.
struct MoonIndexOptions {
    std::shared_ptr<moonindex::ServerRouter> router;
    std::shared_ptr<DistributedStorageBackend> backend;
    uint64_t capacity = 0;
    uint64_t alignment = 0;
    uint32_t timeout_ms = 0;
};

// L4-only adapter for the Store client.
class MoonIndexClient : public std::enable_shared_from_this<MoonIndexClient> {
   public:
    template <typename T>
    using Results = std::vector<tl::expected<T, ErrorCode>>;
    using Keys = std::vector<std::string>;
    using Replicas = std::vector<Replica::Descriptor>;

    MoonIndexClient(std::shared_ptr<moonindex::ServerRouter> router,
                    std::string client_id, uint64_t capacity,
                    uint64_t alignment, uint32_t timeout_ms);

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
    // One instance per allocation batch. Stage the same V2 groups as
    // MasterClient. Only Flush sends a request and reports its status.
    class PutCompletion {
       public:
        PutCompletion(const MoonIndexClient& client, const Keys& keys,
                      const std::vector<DistributedFSDescriptor>& locations);
        PutCompletion(const PutCompletion&) = delete;
        PutCompletion& operator=(const PutCompletion&) = delete;

        void BatchPutEndV2(const std::vector<ObjectMetaV2>& metas,
                           ReplicaType type, const UUID& epoch = {});
        void BatchPutRevokeV2(const std::vector<RevokeObjectMetaV2>& metas,
                              ReplicaType type, const UUID& epoch = {});
        [[nodiscard]] ErrorCode Flush();
        void Finish(size_t& end_ok, size_t& revoke_ok, size_t& end_failed,
                    size_t& revoke_failed);

       private:
        void Add(const std::string& key, uint64_t generation, ReplicaType type,
                 const UUID& epoch, moonindex::PutAction action,
                 std::optional<uint64_t> checksum);

        std::shared_ptr<moonindex::ServerRouter> router_;
        moonindex::BatchPutEndRequest request_;
        // Views refer to stable keys owned by request_.
        std::unordered_map<std::string_view, size_t> pending_;
        size_t published_ = 0;
        bool valid_ = true;
    };
    ErrorCode BatchInvalidateDfsBuckets(
        std::vector<moonindex::DfsMissingBucketReport> reports);

    Results<GetReplicaListResponse> Query(MasterClient& master,
                                          const Keys& keys,
                                          const std::string& tenant,
                                          ReadSourcePolicy policy);
    Results<bool> Exist(MasterClient& master, const Keys& keys,
                        ReadSourcePolicy policy);
    Results<void> BatchPut(
        ReplicateConfig config, size_t count, bool ready,
        const std::function<Results<void>(const ReplicateConfig&)>& put);
    bool AttachStorage(DistributedStorageBackend& backend);
    static bool SameBucketCreator(const DistributedFSDescriptor& left,
                                  const DistributedFSDescriptor& right);
    static bool OnlyDfs(const std::vector<QueryResult>& queries);
    static void ChecksumWrites(
        const std::vector<DfsWriteRequest>& requests,
        std::vector<std::optional<uint64_t>>& checksums);
    static tl::expected<void, ErrorCode> VerifyRead(
        const DfsReadRequest& request, std::optional<uint64_t> expected);

    void ReportMissing(const std::vector<DfsReadRequest>& requests,
                       const Results<void>& results, ThreadPool& pool);
    uint64_t alignment() const { return alignment_; }

   private:
    friend class MoonIndexMetadataClient;
    struct BucketFiles;
    void Revoke(Keys keys, std::vector<DistributedFSDescriptor> locations,
                ThreadPool& pool);
    std::shared_ptr<moonindex::ServerRouter> router_;
    std::string client_id_;
    uint64_t capacity_;
    uint64_t alignment_;
    uint32_t timeout_ms_;
    std::atomic<bool> reporting_{false};
};

}  // namespace mooncake
