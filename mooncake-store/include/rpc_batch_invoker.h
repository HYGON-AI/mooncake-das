#pragma once

#include <async_simple/coro/Lazy.h>
#include <async_simple/coro/SyncAwait.h>
#include <glog/logging.h>
#include <ylt/util/tl/expected.hpp>

#include <algorithm>
#include <chrono>
#include <memory>
#include <optional>
#include <utility>
#include <vector>

#include "rpc_client_io_context.h"
#include "types.h"

namespace mooncake::detail {

// A successful RPC can contain any mix of per-item successes and errors.
// Only the caller knows the input size and how to expose transport failures.
template <class T>
using BatchRpcReply =
    tl::expected<std::vector<tl::expected<T, ErrorCode>>, coro_rpc::rpc_error>;

using BatchDeadline = std::chrono::steady_clock::time_point;

inline std::chrono::milliseconds BatchBudget(BatchDeadline deadline,
                                             std::chrono::milliseconds limit) {
    using Ms = std::chrono::milliseconds;
    const auto left =
        std::chrono::ceil<Ms>(deadline - std::chrono::steady_clock::now());
    return limit.count() > 0 ? std::min(left, limit) : left;
}

// A connection may become available after the local budget has expired.
// Satisfy YLT's two-stage send contract without issuing a wire request.
template <class Batch>
async_simple::coro::Lazy<coro_rpc::async_rpc_result<Batch>>
ExpiredBatchReply() {
    co_return coro_rpc::unexpected<coro_rpc::rpc_error>{
        coro_rpc::rpc_error{coro_rpc::errc::operation_canceled}};
}

template <class Batch>
async_simple::coro::Lazy<
    async_simple::coro::Lazy<coro_rpc::async_rpc_result<Batch>>>
ExpiredBatchRequest() {
    co_return ExpiredBatchReply<Batch>();
}

// The caller owns admission and draining. Both native MoonIndex responses
// and Store vectors share the same connection and single-send path.
template <auto Method, class Response, class OnResponse, class... A>
tl::expected<Response, coro_rpc::rpc_error> SendRpcOnce(
    std::shared_ptr<RpcClientPool::ClientPool> pool,
    std::optional<BatchDeadline> deadline, OnResponse on_response,
    A&&... args) {
    using Result = tl::expected<Response, coro_rpc::rpc_error>;
    if (!pool) {
        return tl::make_unexpected(
            coro_rpc::rpc_error{coro_rpc::errc::not_connected});
    }
    return async_simple::coro::syncAwait(
        [&]() -> async_simple::coro::Lazy<Result> {
            using Client = coro_rpc::coro_rpc_client;
            std::optional<Client::config> config;
            if (deadline) {
                config = pool->get_pool_config().client_config;
                auto& timeout = config->connect_timeout_duration;
                timeout = BatchBudget(*deadline, timeout);
                if (timeout.count() <= 0) {
                    co_return tl::make_unexpected(coro_rpc::rpc_error{
                        coro_rpc::errc::operation_canceled});
                }
            }
            auto send = [&](coro_io::client_reuse_hint, Client& client) {
                if (!deadline) {
                    return client.send_request<Method>(
                        std::forward<A>(args)...);
                }
                auto left =
                    BatchBudget(*deadline, config->request_timeout_duration);
                if (left.count() <= 0) {
                    return ExpiredBatchRequest<Response>();
                }
                coro_rpc::request_config_t cfg{};
                cfg.request_timeout_duration = left;
                // Pass request options out of band, without an attachment
                // placeholder in the business argument list.
                return client.send_request<Method>(cfg,
                                                   std::forward<A>(args)...);
            };
            // Keep one owner for the move-only Lazy across suspension.
            // GCC 11 destroys the conditional temporary twice when awaited
            // directly.
            auto operation = config ? pool->send_request(send, *config)
                                    : pool->send_request(send);
            auto pending = co_await std::move(operation);
            if (!pending) {
                LOG(ERROR) << "Client not available";
                co_return tl::make_unexpected(
                    coro_rpc::rpc_error{coro_rpc::errc::not_connected});
            }
            auto reply = co_await std::move(pending.value());
            if (!reply) {
                LOG(ERROR) << "Batch RPC call failed: " << reply.error().msg;
                co_return tl::make_unexpected(std::move(reply.error()));
            }
            on_response();
            co_return std::move(reply->result());
        }());
}

template <auto Method, class T, class OnResponse, class... A>
BatchRpcReply<T> SendBatchOnce(std::shared_ptr<RpcClientPool::ClientPool> pool,
                               std::optional<BatchDeadline> deadline,
                               OnResponse on_response, A&&... args) {
    using Batch = typename BatchRpcReply<T>::value_type;
    return SendRpcOnce<Method, Batch>(std::move(pool), deadline,
                                      std::move(on_response),
                                      std::forward<A>(args)...);
}

}  // namespace mooncake::detail
