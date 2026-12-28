// Link the real scheduler to a deterministic offline engine only in CTest.
#include "driver.h"

#include <algorithm>
#include <chrono>
#include <stdexcept>
#include <utility>

namespace mooncake::moonindex::bench {

struct Engine::Impl {
    Options config;
    std::shared_ptr<RpcObserver> recorder;
};

Engine::Engine(const Options& cfg, std::shared_ptr<RpcObserver> sink,
               FsIoObserver)
    : impl_(std::make_unique<Impl>(Impl{cfg, std::move(sink)})) {}

Engine::~Engine() = default;

Result Engine::Run(const Request& req) {
    if (impl_->config.cluster == "stop" && req.id == 1) {
        throw std::runtime_error("injected abort");
    }
    const auto n = req.keys.size();
    Result result;
    result.detached = impl_->config.cluster == "detached";
    result.ok = std::count(req.hits.begin(), req.hits.end(), true);
    result.miss = n - result.ok;
    if (req.op == "put") {
        result.accepted = n;
        result.terminal_ns = 0;
    }
    if (req.op == "get") {
        result.query_ns = 0;
        if (result.ok) result.dfs_read_ns = 0;
    }
    if (req.op == "put" || req.op == "get") {
        result.bytes = result.ok * impl_->config.value_bytes;
    }

    auto emit = [&](ClientRpcMethod method) {
        const auto start = std::chrono::steady_clock::now();
        const bool local = impl_->config.client_address.empty();
        RpcSample sample{method, local ? "offline" : "127.0.0.1:50051", n,
                         start};
        sample.batch_id = req.id;
        sample.epoch =
            ParseServerEpoch("00000000-0000-4000-8000-000000000001").value();
        sample.succeeded = result.ok;
        sample.misses = result.miss;
        sample.outcome = result.miss ? RpcOutcome::Miss : RpcOutcome::Success;
        impl_->recorder->Observe(sample);
    };
    using M = ClientRpcMethod;
    if (req.op == "get") {
        emit(M::BatchGetReplicaList);
    } else if (req.op == "exist") {
        emit(M::BatchExistKey);
    } else {
        emit(M::BatchPutStart);
        emit(req.op == "put" ? M::BatchPutEndV2 : M::BatchPutRevokeV2);
    }
    return result;
}

}  // namespace mooncake::moonindex::bench
