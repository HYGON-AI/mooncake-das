#include "l4/storage/dfs_backend_l4_extension.h"

#include "storage/distributed/distributed_storage_backend.h"

namespace mooncake {
namespace l4::storage {

DistributedStorageBackendL4Extension::DistributedStorageBackendL4Extension(
    DistributedStorageBackend* backend)
    : backend_(backend) {}

DistributedStorageBackendL4Extension::~DistributedStorageBackendL4Extension() =
default;

bool DistributedStorageBackendL4Extension::ShouldHandleBatchRead() const {
    return false;
}

std::vector<tl::expected<void, ErrorCode>>
DistributedStorageBackendL4Extension::BatchRead(
    const std::vector<DfsReadRequest>& requests) {
    return backend_->BatchReadInternal(requests);
}

}  // namespace l4::storage
}  // namespace mooncake
