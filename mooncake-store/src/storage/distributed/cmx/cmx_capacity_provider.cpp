#include "storage/distributed/cmx/cmx_capacity_provider.h"

#include <array>
#include <utility>

#include "storage/distributed/cmx/cmx_driver.h"
#include "storage/distributed/cmx/cmx_sdk_driver.h"

namespace mooncake {

CmxCapacityProvider::CmxCapacityProvider(std::unique_ptr<CmxDriver> driver)
    : driver_(std::move(driver)) {}

CmxCapacityProvider::~CmxCapacityProvider() {
    if (driver_) {
        driver_->Shutdown();
    }
}

tl::expected<DfsUsageSnapshot, ErrorCode> CmxCapacityProvider::GetCapacity() {
    if (!driver_) return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    auto initialized = driver_->Init();
    if (!initialized) return tl::make_unexpected(initialized.error());
    auto stat = driver_->GetCapacity();
    if (!stat) return tl::make_unexpected(stat.error());
    if (stat->total_bytes == 0 || stat->used_bytes > stat->total_bytes) {
        return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
    }
    return DfsUsageSnapshot{.enabled = true,
                            .used_bytes = stat->used_bytes,
                            .capacity_bytes = stat->total_bytes,
                            .file_count = 0};
}

tl::expected<void, ErrorCode> CmxCapacityProvider::DeleteObject(
    const std::string& logical_key) {
    if (!driver_ || logical_key.empty()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto initialized = driver_->Init();
    if (!initialized) return tl::make_unexpected(initialized.error());
    auto encoded = EncodeCmxKey(logical_key, driver_->KeyPrefix());
    if (!IsCmxKeyStringSafe(encoded, driver_->MaxKeySize())) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    const std::array<ObjectKey, 1> keys{std::move(encoded)};
    auto deleted = driver_->BatchDelete(keys);
    if (deleted.size() != 1) {
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    return std::move(deleted.front());
}

tl::expected<std::unique_ptr<CmxCapacityProvider>, ErrorCode>
CreateCmxCapacityProvider(const CmxConfig& config) {
    auto driver = CreateCmxSdkDriver(config);
    if (!driver) return tl::make_unexpected(driver.error());
    return std::make_unique<CmxCapacityProvider>(std::move(*driver));
}

}  // namespace mooncake
