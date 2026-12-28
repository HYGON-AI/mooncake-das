#pragma once

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <map>
#include <memory>
#include <mutex>

#include "moonindex/router.h"
#include "moonindex/rpc_server.h"

namespace mooncake::moonindex::test {

// Two independent index tables behind production dispatchers and TCP pools.
// Only a matching V2 End makes an entry visible to Get and Exist.
struct RoutePeer {
    struct Entry {
        uint64_t offset;
        uint64_t size;
        bool published = false;
    };
    std::mutex mutex;
    std::map<std::string, Entry> entries;
    std::atomic<int> starts{}, ends{}, gets{}, exists{};
    std::atomic<uint32_t> exist_budget_ms{};
    std::unique_ptr<RpcServer> server;

    Member Listen(const std::string& file) {
        RpcServiceHandlers handlers;
        handlers.batch_put_start = [this, file](const RpcCallContext&,
                                                const auto& req) {
            std::lock_guard lock(mutex);
            ++starts;
            BatchPutStartResponse out{ErrorCode::OK, 4096, {}, {}};
            for (const auto& item : req.items) {
                const auto i = static_cast<uint32_t>(out.key_status.size());
                auto offset = entries.size() * 4096ULL;
                auto added =
                    entries.emplace(item.key, Entry{offset, item.object_size});
                EXPECT_TRUE(added.second);
                out.key_status.push_back(ErrorCode::OK);
                out.allocated_items.push_back(
                    {i, file, 7, offset, item.object_size, 4096, 1});
            }
            std::reverse(out.allocated_items.begin(),
                         out.allocated_items.end());
            return out;
        };
        handlers.batch_put_end = [this](const RpcCallContext&,
                                        const BatchPutEndRequest& req) {
            std::lock_guard lock(mutex);
            ++ends;
            BatchPutEndResponse out{ErrorCode::OK, {}};
            for (const auto& item : req.items) {
                auto& entry = entries.at(item.key);
                EXPECT_EQ(item.action, PutAction::END);
                EXPECT_EQ(item.offset, entry.offset);
                EXPECT_EQ(item.bucket_id, 7u);
                EXPECT_FALSE(entry.published);
                entry.published = true;
                out.key_status.push_back(ErrorCode::OK);
            }
            return out;
        };
        handlers.batch_get_replica_list =
            [this, file](const RpcCallContext&,
                         const BatchGetReplicaListRequest& req) {
                std::lock_guard lock(mutex);
                ++gets;
                BatchGetReplicaListResponse out{ErrorCode::OK, 0, 25000, {}};
                for (const auto& key : req.keys) {
                    auto it = entries.find(key);
                    if (it == entries.end() || !it->second.published) {
                        auto& miss = out.items.emplace_back();
                        miss.status = ErrorCode::OBJECT_NOT_FOUND;
                        continue;
                    }
                    const auto& entry = it->second;
                    out.items.push_back({ErrorCode::OK, file, 7, entry.offset,
                                         entry.size, 4096, std::nullopt});
                }
                return out;
            };
        handlers.batch_exist_key = [this](const RpcCallContext&,
                                          const BatchExistKeyRequest& req) {
            std::lock_guard lock(mutex);
            exist_budget_ms = req.rpc_timeout_ms;
            ++exists;
            BatchExistKeyResponse out{ErrorCode::OK, {}};
            for (const auto& key : req.keys) {
                const auto it = entries.find(key);
                out.exists.push_back(it != entries.end() &&
                                     it->second.published);
            }
            return out;
        };
        ServerConfig config;
        config.alignment = 4096;
        config.bucket_capacity = 4096 * 256;
        config.read_pool_threads = 2;
        server = std::make_unique<RpcServer>(
            config, ParseServerEpoch(file).value(),
            RpcServerOptions{"127.0.0.1", 0}, std::move(handlers));
        EXPECT_EQ(server->Start(true), ErrorCode::OK);
        return {"127.0.0.1:" + std::to_string(server->port()),
                server->local_epoch(), Member::READY};
    }
};

}  // namespace mooncake::moonindex::test
