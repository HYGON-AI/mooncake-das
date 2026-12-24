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
    BatchPutEndResponse BatchPutEnd(const BatchPutEndRequest&) { return {}; }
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
    EvictBucketsResponse EvictBuckets(const EvictBucketsRequest&) { return {}; }
};

}  // namespace mooncake::moonindex
