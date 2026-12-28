#pragma once

#include "moonindex/rpc_types.h"

namespace mooncake::moonindex {

// Shared coro_rpc wire contract anchoring coro_rpc::func_id for both Client
// and Server without coupling either side to the other's implementation.
struct MoonIndexRpcContract {
    PingResponse Ping(const PingRequest&) { return {}; }

    BatchPutStartResponse BatchPutStart(const BatchPutStartRequest&) {
        return {};
    }
    BatchPutEndResponse BatchPutEndV2(const BatchPutEndV2Request&) {
        return {};
    }
    BatchPutEndResponse BatchPutRevokeV2(const BatchPutRevokeV2Request&) {
        return {};
    }
    BatchGetReplicaListResponse BatchGetReplicaList(
        const BatchGetReplicaListRequest&) {
        return {};
    }
    BatchExistKeyResponse BatchExistKey(const BatchExistKeyRequest&) {
        return {};
    }
    BatchInvalidateDfsBucketsResponse BatchInvalidateDfsBuckets(
        const BatchInvalidateDfsBucketsRequest&) {
        return {};
    }

    ReportBucketSummaryResponse ReportBucketSummary(
        const ReportBucketSummaryRequest&) {
        return {};
    }
    ApplyEvictionPolicyResponse ApplyEvictionPolicy(
        const ApplyEvictionPolicyRequest&) {
        return {};
    }
};

}  // namespace mooncake::moonindex
