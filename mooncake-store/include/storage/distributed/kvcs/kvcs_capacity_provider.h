#pragma once

#include <cstdint>
#include <memory>
#include <string>

#include <ylt/util/tl/expected.hpp>

#include "segment/usage.h"
#include "storage/distributed/object_dfs_capacity_provider.h"
#include "types.h"

namespace mooncake {

class KvcsDriver;
struct KvcsEfcTarget;

class KvcsCapacityProvider final : public ObjectDfsCapacityProvider {
   public:
    KvcsCapacityProvider(uint32_t mountpoint_index, std::string mountpoint_id,
                         std::unique_ptr<KvcsDriver> driver);
    ~KvcsCapacityProvider() override;

    tl::expected<DfsUsageSnapshot, ErrorCode> GetCapacity() override;
    tl::expected<void, ErrorCode> DeleteObject(
        const std::string& logical_key) override;

   private:
    uint32_t mountpoint_index_;
    std::string mountpoint_id_;
    std::unique_ptr<KvcsDriver> driver_;
};

tl::expected<std::unique_ptr<KvcsCapacityProvider>, ErrorCode>
CreateKvcsCapacityProvider(const KvcsEfcTarget& target);

}  // namespace mooncake
