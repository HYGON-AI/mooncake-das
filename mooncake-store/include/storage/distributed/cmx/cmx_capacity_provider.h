#pragma once

#include <memory>
#include <string>

#include <ylt/util/tl/expected.hpp>

#include "storage/distributed/cmx/cmx_config.h"
#include "storage/distributed/object_dfs_capacity_provider.h"
#include "types.h"

namespace mooncake {

class CmxDriver;

class CmxCapacityProvider final : public ObjectDfsCapacityProvider {
   public:
    explicit CmxCapacityProvider(std::unique_ptr<CmxDriver> driver);
    ~CmxCapacityProvider() override;

    tl::expected<DfsUsageSnapshot, ErrorCode> GetCapacity() override;
    tl::expected<void, ErrorCode> DeleteObject(
        const std::string& logical_key) override;

   private:
    std::unique_ptr<CmxDriver> driver_;
};

tl::expected<std::unique_ptr<CmxCapacityProvider>, ErrorCode>
CreateCmxCapacityProvider(const CmxConfig& config);

}  // namespace mooncake
