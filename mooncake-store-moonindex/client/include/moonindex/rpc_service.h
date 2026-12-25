#pragma once

#include <cstdint>
#include <string>
#include <vector>

#include <rpc_types.h>

#include "moonindex/rpc_contract.h"

namespace mooncake::moonindex {

using Keys = std::vector<std::string>;
using Replicas = std::vector<Replica::Descriptor>;
using QueryResponse = mooncake::GetReplicaListResponse;
using Reports = std::vector<mooncake::DfsMissingBucketReport>;
using Verify = MissingBucketVerifyStatus;

template <class T>
using Batch = std::vector<tl::expected<T, mooncake::ErrorCode>>;

}  // namespace mooncake::moonindex
