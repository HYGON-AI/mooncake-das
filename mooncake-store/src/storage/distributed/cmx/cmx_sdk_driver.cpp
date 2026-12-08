#include "storage/distributed/cmx/cmx_sdk_driver.h"

#include <glog/logging.h>

#include "storage/distributed/cmx/cmx_driver.h"

#ifdef MOONCAKE_HAVE_CMX_SDK
// Include vendor CMX-SDK headers here once the SDK package is available.
#endif

namespace mooncake {

tl::expected<std::unique_ptr<CmxDriver>, ErrorCode> CreateCmxSdkDriver(
    const CmxConfig& config) {
    if (!config.Validate()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
#ifdef MOONCAKE_HAVE_CMX_SDK
    // TODO(cmx): instantiate CmxSdkDriver backed by CMX-SDK once headers/libs
    // are integrated into the build environment.
    LOG(ERROR) << "CMX SDK driver is not implemented yet";
    return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
#else
    return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
#endif
}

}  // namespace mooncake
