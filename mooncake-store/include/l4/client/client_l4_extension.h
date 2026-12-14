#pragma once

// Companion object for Client (L4 decoupling, pattern A: companion pimpl +
// single friend).
//
// P5 scope: behavior-neutral skeleton. The extension is created unconditionally
// at construction (D2: no MOONCAKE_L4_* switch) but currently holds no state
// and changes no behavior. It is the anchor into which bucket put / BatchPut /
// async DFS write / staging buffer state moves during P5, one code block at a
// time, so that each migration unit can be compiled and behavior-verified
// instead of moving ~40 members and 169 call sites at once.
//
// Until state is moved here, Client keeps all existing DFS write members; the
// header convergence target (<=15 net lines) is reached incrementally in P5/P6
// as the code blocks themselves are relocated.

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
     * Currently a no-op; future phases stop L4-owned background threads here
     * before Client state is torn down.
     */
    void OnClientStop();

    /**
     * @brief Returns true if L4 owns this BatchPut call (DFS bucket mode).
     *
     * Currently returns false; P5 gradually moves DFS bucket write logic here.
     */
    bool ShouldHandleBatchPut(const ReplicateConfig& config) const;

    /**
     * @brief L4-side BatchPut entry, invoked when ShouldHandleBatchPut() is true.
     *
     * Currently forwards to Client::BatchPutInternal(); future units move the
     * DFS bucket write body here incrementally.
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
     * Currently forwards to Client::BatchUpsertInternal(); future units move the
     * DFS bucket upsert body here incrementally.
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
     * P6 unit71: routing skeleton. Currently returns false; future units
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
