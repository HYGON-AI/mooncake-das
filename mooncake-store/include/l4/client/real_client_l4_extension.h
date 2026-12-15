#pragma once

// Companion object for RealClient (L4 decoupling, pattern A: companion pimpl +
// single friend).
//
// The extension is created unconditionally at construction and owns L4-specific
// batch put, batch upsert, and asynchronous DFS write state.

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "types.h"
#include "ylt/util/tl/expected.hpp"

namespace mooncake {

class RealClient;
struct GetSessionStartResult;
enum class ReadSourcePolicy : uint8_t;

namespace l4 {

/**
 * @brief Single companion object owned by RealClient.
 *
 * The real client delegates L4-specific write work through this object.
 */
class RealClientL4Extension {
   public:
    explicit RealClientL4Extension(RealClient* client);
    ~RealClientL4Extension();

    // Disable copy and move
    RealClientL4Extension(const RealClientL4Extension&) = delete;
    RealClientL4Extension& operator=(const RealClientL4Extension&) = delete;

    /**
     * @brief Shutdown hook invoked from RealClient's destructor.
     */
    void OnRealClientStop();

    bool ShouldHandleBatchGetInto() const;
    std::vector<tl::expected<int64_t, ErrorCode>> BatchGetInto(
        const std::vector<std::string>& keys,
        const std::vector<void*>& buffers, const std::vector<size_t>& sizes);
    bool ShouldHandleBatchGetIntoMultiBuffers() const;
    std::vector<tl::expected<int64_t, ErrorCode>> BatchGetIntoMultiBuffers(
        const std::vector<std::string>& keys,
        const std::vector<std::vector<void*>>& all_buffers,
        const std::vector<std::vector<size_t>>& all_sizes,
        bool prefer_alloc_in_same_node);
    bool ShouldHandleBatchGetIntoMultiBufferRanges() const;
    std::vector<int> BatchGetIntoMultiBufferRanges(
        const std::vector<std::string>& keys,
        const std::vector<std::vector<void*>>& all_buffers,
        const std::vector<std::vector<size_t>>& all_sizes,
        const std::vector<std::vector<size_t>>& all_src_offsets);
    bool ShouldHandleBatchGetSessionStartWithPolicy() const;
    GetSessionStartResult BatchGetSessionStartWithPolicy(
        const std::vector<std::string>& keys, ReadSourcePolicy source_policy);
    bool ShouldHandleBatchGetSessionRefresh() const;
    std::vector<int> BatchGetSessionRefresh(
        const std::vector<std::string>& keys, ReadSourcePolicy policy);
    bool ShouldHandleBatchGetSessionPrefetch() const;
    std::vector<int> BatchGetSessionPrefetch(
        const std::vector<std::string>& keys);
    bool ShouldHandleBatchGetSessionPrefetchBatch() const;
    std::vector<std::vector<int>> BatchGetSessionPrefetchBatch(
        const std::vector<std::vector<std::string>>& requests);
    bool ShouldHandleAllGetSessionsMemory() const;
    bool AllGetSessionsMemory(
        const std::vector<std::string>& keys) const;
    bool ShouldHandleBatchGetSessionEnd() const;
    int BatchGetSessionEnd(const std::vector<std::string>& keys);

   private:
    RealClient* client_;  // non-owning
};

}  // namespace l4
}  // namespace mooncake
