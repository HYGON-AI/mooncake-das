#pragma once

#include <memory>

#include <ylt/util/tl/expected.hpp>

#include "storage/distributed/cmx/cmx_config.h"
#include "types.h"

namespace mooncake {

class CmxDriver;

tl::expected<std::unique_ptr<CmxDriver>, ErrorCode> CreateCmxSdkDriver(
    const CmxConfig& config);

}  // namespace mooncake
