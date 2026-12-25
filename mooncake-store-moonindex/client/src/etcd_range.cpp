#include "moonindex/discovery.h"

#include <cstdlib>
#include <stdexcept>

#include "etcd_helper.h"
#ifdef STORE_USE_ETCD
#include "libetcd_wrapper.h"
#endif

namespace mooncake::moonindex {
namespace {
using Discovery = ServiceDiscovery;

#ifdef STORE_USE_ETCD
void Receive(void* ctx, const char*, size_t, const char* data, size_t size,
             int kind, long long revision) noexcept {
    auto& notify = *static_cast<Discovery::Notify*>(ctx);
    try {
        if (kind == 3 && data) {
            notify(Discovery::Batch{revision, std::string(data, size)});
            return;
        }
    } catch (...) {
        // Never propagate an exception through the cgo trampoline.
    }
    try {
        notify(std::nullopt);
    } catch (...) {
        LOG(ERROR) << "MoonIndex Watch reset notification failed";
    }
}

Discovery::Cancel Subscribe(const std::string& prefix, int64_t start,
                            Discovery::Notify notify) {
    auto ctx = std::make_shared<Discovery::Notify>(std::move(notify));
    // Prepare the cleanup before registering a raw pointer with cgo.
    Discovery::Cancel cancel = [key = prefix, ctx]() mutable {
        EtcdStoreStopBatchWatch(key.data(), key.size(), ctx.get());
    };
    char* error = nullptr;
    auto rc = EtcdStoreWatchBatches(const_cast<char*>(prefix.data()),
                                    prefix.size(), start, ctx.get(),
                                    reinterpret_cast<void*>(&Receive), &error);
    if (rc != 0) {
        LOG(WARNING) << "MoonIndex Watch failed at " << start << ": "
                     << (error ? error : "unknown");
        std::free(error);
        return {};
    }
    return cancel;
}
#endif

}  // namespace

Discovery::Source EtcdMembership(std::string endpoints) {
#ifndef STORE_USE_ETCD
    throw std::invalid_argument("MoonIndex discovery requires STORE_USE_ETCD");
#else
    Discovery::Source source;
    source.read =
        [endpoints = std::move(endpoints)](
            const std::string& begin,
            const std::string& end) -> std::optional<Discovery::Batch> {
        // Never reset the Store singleton. Master HA may share it.
        if (endpoints.empty() || EtcdHelper::ConnectToEtcdStoreClient(
                                     endpoints) != mooncake::ErrorCode::OK) {
            return std::nullopt;
        }
        std::string rows;
        EtcdRevisionId revision{};
        auto status =
            EtcdHelper::GetRangeAsJson(begin.data(), begin.size(), end.data(),
                                       end.size(), 0, rows, revision);
        if (status != mooncake::ErrorCode::OK) return std::nullopt;
        return Discovery::Batch{revision, std::move(rows)};
    };
    source.watch = Subscribe;
    return source;
#endif
}

Discovery::Range EtcdRange(std::string endpoints) {
    auto source = EtcdMembership(std::move(endpoints));
    return
        [read = std::move(source.read)](
            const auto& begin, const auto& end) -> std::optional<std::string> {
            auto result = read(begin, end);
            if (!result) return std::nullopt;
            return std::move(result->rows);
        };
}

}  // namespace mooncake::moonindex
