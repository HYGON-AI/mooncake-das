#include "moonindex/discovery.h"

#include "etcd_helper.h"

namespace mooncake::moonindex {

ServiceDiscovery::Range EtcdRange(std::string endpoints) {
    return [endpoints = std::move(endpoints)](
               const std::string& begin,
               const std::string& end) -> std::optional<std::string> {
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
        return rows;
    };
}

}  // namespace mooncake::moonindex
