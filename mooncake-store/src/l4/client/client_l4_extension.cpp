#include "l4/client/client_l4_extension.h"

#include "client_service.h"
#include "storage/distributed/distributed_storage_backend.h"

namespace mooncake {
namespace l4 {

ClientL4Extension::ClientL4Extension(Client* client) : client_(client) {}

ClientL4Extension::~ClientL4Extension() = default;

void ClientL4Extension::OnClientStop() {
    // No-op in skeleton phase. Future P5 phases will stop background write
    // threads / drain async DFS write queues here.
}

bool ClientL4Extension::ShouldHandleBatchPut(const ReplicateConfig& config) const {
    // P5 unit69: active routing. Returns true when the call is a DFS bucket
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
    // P5 unit66: forward to original implementation. Future units move the
    // DFS bucket write body into this method incrementally.
    return client_->BatchPutInternal(keys, batched_slices, config, stager, group_by_target);
}

std::vector<tl::expected<void, ErrorCode>> ClientL4Extension::BatchUpsert(
    const std::vector<ObjectKey>& keys,
    std::vector<std::vector<Slice>>& batched_slices,
    const ReplicateConfig& config,
    const std::function<tl::expected<std::vector<Slice>, ErrorCode>(
        const std::vector<Slice>&)>& stager,
    bool group_by_target) {
    // P5 unit67: forward to original implementation. Future units move the
    // DFS bucket upsert body into this method incrementally.
    return client_->BatchUpsertInternal(keys, batched_slices, config, stager, group_by_target);
}

}  // namespace l4
}  // namespace mooncake
