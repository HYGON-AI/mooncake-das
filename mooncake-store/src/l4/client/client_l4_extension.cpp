#include "l4/client/client_l4_extension.h"

#include "client_service.h"
#include "storage/distributed/distributed_storage_backend.h"

namespace mooncake {
namespace l4 {

ClientL4Extension::ClientL4Extension(Client* client) : client_(client) {}

ClientL4Extension::~ClientL4Extension() = default;

void ClientL4Extension::OnClientStop() {
    // Background write threads and asynchronous DFS queues are stopped by the
    // client lifecycle.
}

bool ClientL4Extension::ShouldHandleBatchPut(const ReplicateConfig& config) const {
    // Active routing. Returns true when the call is a DFS bucket
    // write (dfs_replica_num > 0 + bucket allocator type). The L4 BatchPut
    // method currently forwards to BatchPutInternal(), so behavior is unchanged
    // even though the route is now active.
    if (config.dfs_replica_num == 0) return false;
    if (!client_->dfs_storage_backend_) return false;
    return client_->dfs_storage_backend_->GetAllocatorType() ==
           DfsAllocatorType::BUCKET;
}

std::vector<tl::expected<void, ErrorCode>> ClientL4Extension::BatchPut(
    const std::vector<ObjectKey>& keys,
    std::vector<std::vector<Slice>>& batched_slices,
    const ReplicateConfig& config,
    const std::function<tl::expected<std::vector<Slice>, ErrorCode>(
        const std::vector<Slice>&)>& stager,
    bool group_by_target) {
    // Forwards to the original DFS bucket write implementation.
    return client_->BatchPutInternal(keys, batched_slices, config, stager, group_by_target);
}

std::vector<tl::expected<void, ErrorCode>> ClientL4Extension::BatchUpsert(
    const std::vector<ObjectKey>& keys,
    std::vector<std::vector<Slice>>& batched_slices,
    const ReplicateConfig& config,
    const std::function<tl::expected<std::vector<Slice>, ErrorCode>(
        const std::vector<Slice>&)>& stager,
    bool group_by_target) {
    // Forwards to the original DFS bucket upsert implementation.
    return client_->BatchUpsertInternal(keys, batched_slices, config, stager, group_by_target);
}

bool ClientL4Extension::ShouldHandleBatchGet() const {
    return false;
}

bool ClientL4Extension::ShouldHandleGet() const {
    return false;
}

tl::expected<void, ErrorCode> ClientL4Extension::Get(
    const std::string& object_key, const QueryResult& query_result,
    std::vector<Slice>& slices) {
    return client_->GetInternal(object_key, query_result, slices);
}

std::vector<tl::expected<void, ErrorCode>> ClientL4Extension::BatchGet(
    const std::vector<std::string>& object_keys,
    const std::vector<QueryResult>& query_results,
    std::vector<std::vector<Slice>>& batched_slices,
    bool prefer_alloc_in_same_node,
    const std::vector<std::shared_ptr<void>>* dfs_buffer_owners,
    bool group_by_target) {
    return client_->BatchGetInternal(object_keys, query_results, batched_slices,
                                     prefer_alloc_in_same_node,
                                     dfs_buffer_owners, group_by_target);
}

}  // namespace l4
}  // namespace mooncake
