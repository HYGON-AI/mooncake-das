#pragma once

// Companion object for Client (L4 decoupling, pattern A: companion pimpl +
// single friend).
//
// The extension is created unconditionally at construction and owns L4-specific
// bucket put, batch write, asynchronous DFS write, and staging buffer state.

#include <functional>
#include <memory>
#include <vector>

#include "types.h"
#include "replica.h"
#include "ylt/util/tl/expected.hpp"

namespace mooncake {

class Client;
class QueryResult;
struct ReplicateConfig;

namespace l4 {

/**
 * @brief Single companion object owned by Client.
 *
 * The client delegates L4-specific write work through this object. It is the
 * only friend the extension uses to reach Client internals; no L4-specific
 * mutex/thread/map is added to the mainline class.
 */
class ClientL4Extension {
   public:
    explicit ClientL4Extension(Client* client);
    ~ClientL4Extension();

    // Disable copy and move
    ClientL4Extension(const ClientL4Extension&) = delete;
    ClientL4Extension& operator=(const ClientL4Extension&) = delete;

    /**
     * @brief Shutdown hook invoked from Client's destructor.
     *
     * Provides the shutdown hook for L4-owned client state before Client is
     * torn down.
     */
    void OnClientStop();

    /**
     * @brief Returns true if L4 owns this BatchPut call (DFS bucket mode).
     *
     * Uses the effective DFS configuration attached to the client.
     */
    bool ShouldHandleBatchPut(const ReplicateConfig& config) const;

    /**
     * @brief L4-side BatchPut entry, invoked when ShouldHandleBatchPut() is true.
     *
     * Currently forwards to Client::BatchPutInternal().
     */
    std::vector<tl::expected<void, ErrorCode>> BatchPut(
        const std::vector<ObjectKey>& keys,
        std::vector<std::vector<Slice>>& batched_slices,
        const ReplicateConfig& config,
        const std::function<tl::expected<std::vector<Slice>, ErrorCode>(
            const std::vector<Slice>&)>& stager,
        bool group_by_target);

    /**
     * @brief L4-side BatchUpsert entry, invoked when ShouldHandleBatchPut() is true.
     *
     * Currently forwards to Client::BatchUpsertInternal().
     */
    std::vector<tl::expected<void, ErrorCode>> BatchUpsert(
        const std::vector<ObjectKey>& keys,
        std::vector<std::vector<Slice>>& batched_slices,
        const ReplicateConfig& config,
        const std::function<tl::expected<std::vector<Slice>, ErrorCode>(
            const std::vector<Slice>&)>& stager,
        bool group_by_target);

    /**
     * @brief Returns true if L4 owns this BatchGet call (DFS bucket mode).
     *
     * Returns whether the extension should handle the request; future implementations
     * evaluate dfs_replica_num > 0 && bucket allocator conditions here.
     */
    bool ShouldHandleBatchGet() const;
    bool ShouldHandleGet() const;

    tl::expected<void, ErrorCode> Get(
        const std::string& object_key, const QueryResult& query_result,
        std::vector<Slice>& slices);

    std::vector<tl::expected<void, ErrorCode>> BatchGet(
        const std::vector<std::string>& object_keys,
        const std::vector<QueryResult>& query_results,
        std::vector<std::vector<Slice>>& batched_slices,
        bool prefer_alloc_in_same_node,
        const std::vector<std::shared_ptr<void>>* dfs_buffer_owners,
        bool group_by_target);

   private:
    Client* client_;  // non-owning
};

}  // namespace l4
}  // namespace mooncake
