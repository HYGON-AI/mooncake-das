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

// The coroutine owns its arguments by default. Keep the two YLT
// operations in one frame, including the callback used to borrow a client.
template <auto Method, class Response, class OnResponse, class... A>
async_simple::coro::Lazy<tl::expected<Response, coro_rpc::rpc_error>>
SendRpcOnceAsync(std::shared_ptr<RpcClientPool::ClientPool> pool,
                 std::optional<BatchDeadline> deadline, OnResponse on_response,
                 A... args) {
    if (!pool) {
        co_return tl::make_unexpected(
            coro_rpc::rpc_error{coro_rpc::errc::not_connected});
    }
    using Client = coro_rpc::coro_rpc_client;
    std::optional<Client::config> config;
    if (deadline) {
        config = pool->get_pool_config().client_config;
        auto& timeout = config->connect_timeout_duration;
        timeout = BatchBudget(*deadline, timeout);
        if (timeout.count() <= 0) {
            co_return tl::make_unexpected(
                coro_rpc::rpc_error{coro_rpc::errc::operation_canceled});
        }
    }
    auto send = [&](coro_io::client_reuse_hint, Client& client) {
        if (!deadline) {
            return client.send_request<Method>(std::forward<A>(args)...);
        }
        auto left = BatchBudget(*deadline, config->request_timeout_duration);
        if (left.count() <= 0) {
            return ExpiredBatchRequest<Response>();
        }
        coro_rpc::request_config_t cfg{};
        cfg.request_timeout_duration = left;
        // Pass request options out of band, without an attachment
        // placeholder in the business argument list.
        return client.send_request<Method>(cfg, std::forward<A>(args)...);
    };
    // Keep one owner for the move-only Lazy across suspension.
    // GCC 11 destroys the conditional temporary twice when awaited
    // directly.
    auto operation =
        config ? pool->send_request(send, *config) : pool->send_request(send);
    auto pending = co_await std::move(operation);
    if (!pending) {
        co_return tl::make_unexpected(
            coro_rpc::rpc_error{coro_rpc::errc::not_connected});
    }
    auto reply = co_await std::move(pending.value());
    if (!reply) {
        co_return tl::make_unexpected(std::move(reply.error()));
    }
    on_response();
    co_return std::move(reply->result());
}

// Only the synchronous wrapper borrows the caller's arguments. They live
// through syncAwait, so forwarding a Store vector never copies its contents.
template <auto Method, class Response, class OnResponse, class... A>
tl::expected<Response, coro_rpc::rpc_error> SendRpcOnce(
    std::shared_ptr<RpcClientPool::ClientPool> pool,
    std::optional<BatchDeadline> deadline, OnResponse on_response,
    A&&... args) {
    // Keep diagnostics on the calling thread. Async callers handle
    // failures through their observers, without logging on a shared I/O
    // worker for every timeout during an outage.
    auto result = async_simple::coro::syncAwait(
        SendRpcOnceAsync<Method, Response, OnResponse&, A&&...>(
            std::move(pool), deadline, on_response, std::forward<A>(args)...));
    if (!result && result.error().code != coro_rpc::errc::operation_canceled) {
        if (result.error().code == coro_rpc::errc::not_connected) {
            LOG(ERROR) << "Client not available";
        } else {
            LOG(ERROR) << "Batch RPC call failed: " << result.error().msg;
        }
    }
    return result;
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
