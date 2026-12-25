#pragma once

#include <cstdint>
#include <string>
#include <vector>

#include <rpc_types.h>

#include "moonindex/rpc_types.h"

namespace mooncake::moonindex {

using Keys = std::vector<std::string>;
using Replicas = std::vector<Replica::Descriptor>;
using QueryResponse = mooncake::GetReplicaListResponse;
using Reports = std::vector<mooncake::DfsMissingBucketReport>;
using Verify = MissingBucketVerifyStatus;

template <class T>
using Batch = std::vector<tl::expected<T, mooncake::ErrorCode>>;

// Client-side M01 declarations. Both the sender and the loopback service
// derive their YLT method IDs from these exact member function pointers.
// Keep Store headers out of the standalone MoonIndex server target.
struct MoonIndexRpcService {
    Batch<Replicas> BatchPutStart(const UUID& client_id, const Keys& keys,
                                  const std::vector<uint64_t>& totals,
                                  const ReplicateConfig& config,
                                  const std::string& tenant_id);

    Batch<void> BatchPutEndV2(const UUID& client_id,
                              const std::vector<ObjectMetaV2>& items,
                              ReplicaType type, const std::string& tenant_id,
                              const UUID& dfs_epoch);
    Batch<void> BatchPutRevokeV2(const UUID& client_id,
                                 const std::vector<RevokeObjectMetaV2>& items,
                                 ReplicaType type, const std::string& tenant,
                                 const UUID& dfs_epoch);
    Batch<Verify> BatchInvalidateDfsBucketsV2(const UUID& client_id,
                                              const Reports& reports,
                                              const std::string& tenant_id,
                                              const UUID& dfs_epoch);

    Batch<QueryResponse> BatchGetReplicaList(const Keys& keys,
                                             const std::string& tenant_id);
    Batch<QueryResponse> BatchGetReplicaListWithPolicy(
        const Keys& keys, const std::string& tenant_id, uint8_t policy);

    Batch<bool> BatchExistKey(const Keys& keys, const std::string& tenant_id);
    Batch<bool> BatchExistKeyWithPolicy(const Keys& keys,
                                        const std::string& tenant_id,
                                        uint8_t policy);
};

}  // namespace mooncake::moonindex
