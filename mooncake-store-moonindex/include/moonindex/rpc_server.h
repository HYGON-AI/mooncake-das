#pragma once

#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>

#include <ylt/coro_rpc/coro_rpc_server.hpp>

#include "moonindex/config.h"
#include "moonindex/error_code.h"
#include "moonindex/rpc_dispatcher.h"
#include "moonindex/rpc_metrics.h"
#include "moonindex/rpc_types.h"
#include "moonindex/types.h"

namespace mooncake::moonindex {

struct RpcServerOptions {
    std::string listen_address = "0.0.0.0";
    uint16_t listen_port = 50051;
    bool packed_keys = false;
    size_t packed_max_batch_key_bytes = packed::kDefaultMaxPackedBatchKeyBytes;
};

// coro_rpc listener wiring MoonIndexRpcContract routes to RpcDispatcher.
class RpcServer {
   public:
    RpcServer(const ServerConfig& config, const ServerEpoch& local_epoch,
              RpcServerOptions options, RpcServiceHandlers handlers = {},
              RpcRuntimeHooks hooks = {});
    ~RpcServer();

    RpcServer(const RpcServer&) = delete;
    RpcServer& operator=(const RpcServer&) = delete;

    // Starts worker pools and binds the listener. Set mark_ready=true only when
    // no external readiness barrier (e.g., D4 etcd registration) is needed.
    ErrorCode Start(bool mark_ready = false);
    void Stop();

    // Called by the lifecycle owner, never by a worker. Keep the listener
    // alive while admitted requests finish and their RPC contexts reply.
    bool BeginDraining() { return dispatcher_.BeginDraining(); }
    void FinishDraining() { dispatcher_.FinishDraining(); }

    void SetServingState(ServingState state);
    ServingState GetServingState() const;

    uint16_t port() const {
        return bound_port_.load(std::memory_order_acquire);
    }
    const std::string& listen_address() const {
        return options_.listen_address;
    }
    const ServerEpoch& local_epoch() const { return local_epoch_; }
    const ServerConfig& Config() const { return config_; }
    RpcMetricsSnapshot MetricsSnapshot() const;

   private:
    void PackedBatchPutStart(coro_rpc::context<BatchPutStartResponse> ctx,
                             packed::Start request);
    void PackedBatchPutEndV2(coro_rpc::context<BatchPutEndResponse> ctx,
                             packed::TerminalWire<packed::EndItem> request);
    void PackedBatchPutRevokeV2(
        coro_rpc::context<BatchPutEndResponse> ctx,
        packed::TerminalWire<packed::RevokeItem> request);
    void PackedBatchGetReplicaList(
        coro_rpc::context<BatchGetReplicaListResponse> ctx,
        packed::Read request);
    void PackedBatchExistKey(coro_rpc::context<BatchExistKeyResponse> ctx,
                             packed::Read request);
    void HandlePing(coro_rpc::context<PingResponse> ctx, PingRequest request);
    void HandleBatchPutStart(coro_rpc::context<BatchPutStartResponse> ctx,
                             BatchPutStartRequest request);
    void HandleBatchPutEndV2(coro_rpc::context<BatchPutEndResponse> ctx,
                             BatchPutEndV2Request request);
    void HandleBatchPutRevokeV2(coro_rpc::context<BatchPutEndResponse> ctx,
                                BatchPutRevokeV2Request request);
    void HandleBatchGetReplicaList(
        coro_rpc::context<BatchGetReplicaListResponse> ctx,
        BatchGetReplicaListRequest request);
    void HandleBatchExistKey(coro_rpc::context<BatchExistKeyResponse> ctx,
                             BatchExistKeyRequest request);
    void HandleBatchInvalidateDfsBuckets(
        coro_rpc::context<BatchInvalidateDfsBucketsResponse> ctx,
        BatchInvalidateDfsBucketsRequest request);
    void HandleReportBucketSummary(
        coro_rpc::context<ReportBucketSummaryResponse> ctx,
        ReportBucketSummaryRequest request);
    void HandleApplyEvictionPolicy(
        coro_rpc::context<ApplyEvictionPolicyResponse> ctx,
        ApplyEvictionPolicyRequest request);

    const ServerConfig config_;
    const ServerEpoch local_epoch_;
    const RpcServerOptions options_;

    mutable std::mutex lifecycle_mutex_;
    bool started_ = false;
    std::atomic<uint16_t> bound_port_{0};

    // Keep dispatcher_ declared before server_ so server_ I/O threads always
    // stop and destruct before dispatcher_ is torn down.
    const bool packed_ready_;
    RpcDispatcher dispatcher_;
    std::unique_ptr<coro_rpc::coro_rpc_server> server_;
};

}  // namespace mooncake::moonindex
