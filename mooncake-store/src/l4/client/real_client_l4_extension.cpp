#include "l4/client/real_client_l4_extension.h"

#include "real_client.h"

namespace mooncake {
namespace l4 {

RealClientL4Extension::RealClientL4Extension(RealClient* client) : client_(client) {}

RealClientL4Extension::~RealClientL4Extension() = default;

void RealClientL4Extension::OnRealClientStop() {
    // No-op in skeleton phase. Future P5 phases will stop background write
    // threads / drain async DFS write queues here.
}

bool RealClientL4Extension::ShouldHandleBatchGetInto() const {
    return false;
}

std::vector<tl::expected<int64_t, ErrorCode>>
RealClientL4Extension::BatchGetInto(
    const std::vector<std::string>& keys, const std::vector<void*>& buffers,
    const std::vector<size_t>& sizes) {
    return client_->batch_get_into_internal(keys, buffers, sizes);
}

bool RealClientL4Extension::ShouldHandleBatchGetIntoMultiBuffers() const {
    return false;
}

std::vector<tl::expected<int64_t, ErrorCode>>
RealClientL4Extension::BatchGetIntoMultiBuffers(
    const std::vector<std::string>& keys,
    const std::vector<std::vector<void*>>& all_buffers,
    const std::vector<std::vector<size_t>>& all_sizes,
    bool prefer_alloc_in_same_node) {
    return client_->batch_get_into_multi_buffers_internal(
        keys, all_buffers, all_sizes, prefer_alloc_in_same_node);
}

bool RealClientL4Extension::ShouldHandleBatchGetIntoMultiBufferRanges() const {
    return false;
}

std::vector<int> RealClientL4Extension::BatchGetIntoMultiBufferRanges(
    const std::vector<std::string>& keys,
    const std::vector<std::vector<void*>>& all_buffers,
    const std::vector<std::vector<size_t>>& all_sizes,
    const std::vector<std::vector<size_t>>& all_src_offsets) {
    return client_->batch_get_into_multi_buffer_ranges_internal(
        keys, all_buffers, all_sizes, all_src_offsets);
}

bool RealClientL4Extension::ShouldHandleBatchGetSessionStartWithPolicy() const {
    return false;
}

GetSessionStartResult RealClientL4Extension::BatchGetSessionStartWithPolicy(
    const std::vector<std::string>& keys, ReadSourcePolicy source_policy) {
    return client_->batch_get_session_start_with_policy_internal(keys,
                                                                  source_policy);
}

bool RealClientL4Extension::ShouldHandleBatchGetSessionRefresh() const {
    return false;
}

std::vector<int> RealClientL4Extension::BatchGetSessionRefresh(
    const std::vector<std::string>& keys, ReadSourcePolicy policy) {
    return client_->batch_get_session_refresh_internal(keys, policy);
}

bool RealClientL4Extension::ShouldHandleBatchGetSessionPrefetch() const {
    return false;
}

std::vector<int> RealClientL4Extension::BatchGetSessionPrefetch(
    const std::vector<std::string>& keys) {
    return client_->PrefetchSessionKeys<false>(keys, nullptr);
}

bool RealClientL4Extension::ShouldHandleBatchGetSessionPrefetchBatch() const {
    return false;
}

std::vector<std::vector<int>>
RealClientL4Extension::BatchGetSessionPrefetchBatch(
    const std::vector<std::vector<std::string>>& requests) {
    std::vector<std::string> keys;
    std::vector<size_t> request_ids;
    for (size_t i = 0; i < requests.size(); ++i) {
        keys.insert(keys.end(), requests[i].begin(), requests[i].end());
        request_ids.insert(request_ids.end(), requests[i].size(), i);
    }
    const auto flat_results = client_->PrefetchSessionKeys<true>(
        keys, &request_ids);
    std::vector<std::vector<int>> results;
    size_t offset = 0;
    for (const auto& request : requests) {
        results.emplace_back(flat_results.begin() + offset,
                             flat_results.begin() + offset + request.size());
        offset += request.size();
    }
    return results;
}

bool RealClientL4Extension::ShouldHandleAllGetSessionsMemory() const {
    return false;
}

bool RealClientL4Extension::AllGetSessionsMemory(
    const std::vector<std::string>& keys) const {
    return client_->all_get_sessions_memory_internal(keys);
}

bool RealClientL4Extension::ShouldHandleBatchGetSessionEnd() const {
    return false;
}

int RealClientL4Extension::BatchGetSessionEnd(
    const std::vector<std::string>& keys) {
    return client_->batch_get_session_end_internal(keys);
}

}  // namespace l4
}  // namespace mooncake
