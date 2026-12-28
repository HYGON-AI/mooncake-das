#include "moonindex/discovery.h"

#include <stdexcept>

#include "etcd_helper.h"

namespace mooncake::moonindex {
using Discovery = ServiceDiscovery;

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
        if (status != mooncake::ErrorCode::OK || revision <= 0) {
            return std::nullopt;
        }
        return Discovery::Batch{revision, std::move(rows)};
    };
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
