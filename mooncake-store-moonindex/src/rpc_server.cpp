#include "moonindex/rpc_server.h"

#include <chrono>
#include <exception>
#include <utility>

#include <glog/logging.h>
#include <ylt/util/utils.hpp>

#include "moonindex/rpc_contract.h"

namespace mooncake::moonindex {
namespace {

template <typename Response>
RpcDispatcher::ReplyCallback<Response> MakeReply(
    coro_rpc::context<Response> ctx) {
    return [ctx = std::move(ctx)](Response response) mutable {
        ctx.response_msg(std::move(response));
    };
}

}  // namespace

RpcServer::RpcServer(const ServerConfig& config, const ServerEpoch& local_epoch,
                     RpcServerOptions options, RpcServiceHandlers handlers,
                     RpcRuntimeHooks hooks)
    : config_(config),
      local_epoch_(local_epoch),
      options_(std::move(options)),
      packed_ready_(handlers.batch_put_start && handlers.batch_put_end &&
                    handlers.batch_get_replica_list &&
                    handlers.batch_exist_key &&
                    handlers.packed_batch_put_start &&
                    handlers.packed_batch_put_end &&
                    handlers.packed_batch_get_replica_list &&
                    handlers.packed_batch_exist_key),
      dispatcher_(config_, local_epoch_, std::move(handlers),
                  std::move(hooks)) {}

RpcServer::~RpcServer() { Stop(); }

ErrorCode RpcServer::Start(bool mark_ready) {
    std::lock_guard<std::mutex> lock(lifecycle_mutex_);
    if (started_) {
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }
    if (!config_.Validate() || !FormatServerEpoch(local_epoch_) ||
        options_.listen_address.empty() ||
        (options_.packed_keys &&
         (!packed_ready_ || options_.packed_max_batch_key_bytes == 0))) {
        return ErrorCode::INVALID_PARAMS;
    }

    const ErrorCode dispatch_rc = dispatcher_.Start();
    if (dispatch_rc != ErrorCode::OK) {
        return dispatch_rc;
    }

    try {
        server_ = std::make_unique<coro_rpc::coro_rpc_server>(
            config_.rpc_io_threads, options_.listen_port,
            options_.listen_address, std::chrono::seconds(0),
            /*is_enable_tcp_no_delay=*/true);

        server_->register_handler<&RpcServer::HandlePing>(
            this, coro_rpc::func_id<&MoonIndexRpcContract::Ping>());
        using Contract = MoonIndexRpcContract;
        if (options_.packed_keys) {
            server_->register_handler<&RpcServer::PackedBatchPutStart>(
                this, coro_rpc::func_id<&Contract::BatchPutStart>());
            server_->register_handler<&RpcServer::PackedBatchPutEndV2>(
                this, coro_rpc::func_id<&Contract::BatchPutEndV2>());
            server_->register_handler<&RpcServer::PackedBatchPutRevokeV2>(
                this, coro_rpc::func_id<&Contract::BatchPutRevokeV2>());
            server_->register_handler<&RpcServer::PackedBatchGetReplicaList>(
                this, coro_rpc::func_id<&Contract::BatchGetReplicaList>());
            server_->register_handler<&RpcServer::PackedBatchExistKey>(
                this, coro_rpc::func_id<&Contract::BatchExistKey>());
        } else {
            server_->register_handler<&RpcServer::HandleBatchPutStart>(
                this, coro_rpc::func_id<&Contract::BatchPutStart>());
            server_->register_handler<&RpcServer::HandleBatchPutEndV2>(
                this, coro_rpc::func_id<&Contract::BatchPutEndV2>());
            server_->register_handler<&RpcServer::HandleBatchPutRevokeV2>(
                this, coro_rpc::func_id<&Contract::BatchPutRevokeV2>());
            server_->register_handler<&RpcServer::HandleBatchGetReplicaList>(
                this, coro_rpc::func_id<&Contract::BatchGetReplicaList>());
            server_->register_handler<&RpcServer::HandleBatchExistKey>(
                this, coro_rpc::func_id<&Contract::BatchExistKey>());
        }
        server_->register_handler<&RpcServer::HandleBatchInvalidateDfsBuckets>(
            this, coro_rpc::func_id<
                      &MoonIndexRpcContract::BatchInvalidateDfsBuckets>());
        server_->register_handler<&RpcServer::HandleReportBucketSummary>(
            this,
            coro_rpc::func_id<&MoonIndexRpcContract::ReportBucketSummary>());
        server_->register_handler<&RpcServer::HandleApplyEvictionPolicy>(
            this, coro_rpc::func_id<&Contract::ApplyEvictionPolicy>());

        if (mark_ready) {
            dispatcher_.SetServingState(ServingState::READY);
        }

        auto start_future = server_->async_start();
        if (start_future.hasResult() || server_->get_errc()) {
            const auto ec = server_->get_errc();
            LOG(ERROR) << "Failed to listen MoonIndex RPC server on "
                       << options_.listen_address << ":" << options_.listen_port
                       << ": " << ec.message();
            dispatcher_.SetServingState(ServingState::STOPPED);
            dispatcher_.Stop();
            server_->stop();
            server_.reset();
            return ErrorCode::INTERNAL_ERROR;
        }

        bound_port_.store(server_->port(), std::memory_order_release);
        started_ = true;
        return ErrorCode::OK;
    } catch (const std::exception& e) {
        LOG(ERROR) << "Exception starting MoonIndex RPC server: " << e.what();
    } catch (...) {
        LOG(ERROR) << "Unknown exception starting MoonIndex RPC server";
    }

    dispatcher_.SetServingState(ServingState::STOPPED);
    dispatcher_.Stop();
    if (server_) {
        server_->stop();
        server_.reset();
    }
    return ErrorCode::INTERNAL_ERROR;
}

void RpcServer::Stop() {
    std::lock_guard<std::mutex> lock(lifecycle_mutex_);
    dispatcher_.SetServingState(ServingState::STOPPED);
    // Drain/stop all worker pools while coro_rpc_server IO threads remain alive
    // so every in-flight coro_rpc::context replies and releases safely.
    dispatcher_.Stop();
    if (server_) {
        server_->stop();
        server_.reset();
    }
    bound_port_.store(0, std::memory_order_release);
    started_ = false;
}

void RpcServer::SetServingState(ServingState state) {
    dispatcher_.SetServingState(state);
}

ServingState RpcServer::GetServingState() const {
    return dispatcher_.GetServingState();
}

RpcMetricsSnapshot RpcServer::MetricsSnapshot() const {
    return dispatcher_.MetricsSnapshot();
}

void RpcServer::HandlePing(coro_rpc::context<PingResponse> ctx,
                           PingRequest request) {
    dispatcher_.DispatchPing(std::move(request), MakeReply(std::move(ctx)));
}

void RpcServer::HandleBatchPutStart(
    coro_rpc::context<BatchPutStartResponse> ctx,
    BatchPutStartRequest request) {
    dispatcher_.DispatchBatchPutStart(std::move(request),
                                      MakeReply(std::move(ctx)));
}

void RpcServer::HandleBatchPutEndV2(coro_rpc::context<BatchPutEndResponse> ctx,
                                    BatchPutEndV2Request request) {
    constexpr auto action = PutAction::END;
    BatchPutEndRequest req;
    req.client_id = std::move(request.client_id);
    req.items.reserve(request.items.size());
    for (auto& item : request.items) {
        req.items.push_back({std::move(item.key), request.server_epoch,
                             item.bucket_id, item.offset, action,
                             item.object_checksum});
    }
    dispatcher_.DispatchBatchPutEnd(std::move(req), MakeReply(std::move(ctx)),
                                    action);
}

void RpcServer::HandleBatchPutRevokeV2(
    coro_rpc::context<BatchPutEndResponse> ctx,
    BatchPutRevokeV2Request request) {
    constexpr auto action = PutAction::REVOKE;
    BatchPutEndRequest req;
    req.client_id = std::move(request.client_id);
    req.items.reserve(request.items.size());
    for (auto& item : request.items) {
        req.items.push_back({std::move(item.key), request.server_epoch,
                             item.bucket_id, item.offset, action,
                             std::nullopt});
    }
    dispatcher_.DispatchBatchPutEnd(std::move(req), MakeReply(std::move(ctx)),
                                    action);
}

void RpcServer::HandleBatchGetReplicaList(
    coro_rpc::context<BatchGetReplicaListResponse> ctx,
    BatchGetReplicaListRequest request) {
    dispatcher_.DispatchBatchGetReplicaList(std::move(request),
                                            MakeReply(std::move(ctx)));
}

void RpcServer::HandleBatchExistKey(
    coro_rpc::context<BatchExistKeyResponse> ctx,
    BatchExistKeyRequest request) {
    dispatcher_.DispatchBatchExistKey(std::move(request),
                                      MakeReply(std::move(ctx)));
}

void RpcServer::HandleBatchInvalidateDfsBuckets(
    coro_rpc::context<BatchInvalidateDfsBucketsResponse> ctx,
    BatchInvalidateDfsBucketsRequest request) {
    dispatcher_.DispatchBatchInvalidateDfsBuckets(std::move(request),
                                                  MakeReply(std::move(ctx)));
}

void RpcServer::HandleReportBucketSummary(
    coro_rpc::context<ReportBucketSummaryResponse> ctx,
    ReportBucketSummaryRequest request) {
    dispatcher_.DispatchReportBucketSummary(std::move(request),
                                            MakeReply(std::move(ctx)));
}

void RpcServer::HandleApplyEvictionPolicy(
    coro_rpc::context<ApplyEvictionPolicyResponse> ctx,
    ApplyEvictionPolicyRequest request) {
    dispatcher_.DispatchApplyEvictionPolicy(std::move(request),
                                            MakeReply(std::move(ctx)));
}

void RpcServer::PackedBatchPutStart(
    coro_rpc::context<BatchPutStartResponse> ctx, packed::Start request) {
    dispatcher_.DispatchPackedBatchPutStart(std::move(request),
                                            options_.packed_max_batch_key_bytes,
                                            MakeReply(std::move(ctx)));
}

void RpcServer::PackedBatchPutEndV2(
    coro_rpc::context<BatchPutEndResponse> ctx,
    packed::TerminalWire<packed::EndItem> request) {
    dispatcher_.DispatchPackedBatchPutEnd(std::move(request),
                                          options_.packed_max_batch_key_bytes,
                                          MakeReply(std::move(ctx)),
                                          PutAction::END);
}

void RpcServer::PackedBatchPutRevokeV2(
    coro_rpc::context<BatchPutEndResponse> ctx,
    packed::TerminalWire<packed::RevokeItem> request) {
    dispatcher_.DispatchPackedBatchPutEnd(std::move(request),
                                          options_.packed_max_batch_key_bytes,
                                          MakeReply(std::move(ctx)),
                                          PutAction::REVOKE);
}

void RpcServer::PackedBatchGetReplicaList(
    coro_rpc::context<BatchGetReplicaListResponse> ctx, packed::Read request) {
    dispatcher_.DispatchPackedBatchGetReplicaList(
        std::move(request), options_.packed_max_batch_key_bytes,
        MakeReply(std::move(ctx)));
}

void RpcServer::PackedBatchExistKey(
    coro_rpc::context<BatchExistKeyResponse> ctx, packed::Read request) {
    dispatcher_.DispatchPackedBatchExistKey(std::move(request),
                                            options_.packed_max_batch_key_bytes,
                                            MakeReply(std::move(ctx)));
}

}  // namespace mooncake::moonindex
