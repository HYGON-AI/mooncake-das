#pragma once

#include <memory>
#include <vector>

#include "types.h"
#include "ylt/util/tl/expected.hpp"

namespace mooncake {

class DistributedStorageBackend;
struct DfsReadRequest;

namespace l4::storage {

class DistributedStorageBackendL4Extension {
   public:
    explicit DistributedStorageBackendL4Extension(
        DistributedStorageBackend* backend);
    ~DistributedStorageBackendL4Extension();

    DistributedStorageBackendL4Extension(
        const DistributedStorageBackendL4Extension&) = delete;
    DistributedStorageBackendL4Extension& operator=(
        const DistributedStorageBackendL4Extension&) = delete;

    bool ShouldHandleBatchRead() const;
    std::vector<tl::expected<void, ErrorCode>> BatchRead(
        const std::vector<DfsReadRequest>& requests);

   private:
    DistributedStorageBackend* backend_;
};

}  // namespace l4::storage
}  // namespace mooncake
