// Compile the original call sites alongside the public hints header.
#include "batch_route_hints.h"

#include <concepts>

#include "real_client.h"
#ifdef MOONCAKE_WITH_MOONINDEX
#include "moonindex/client.h"
#endif

namespace mooncake {
namespace {

using Keys = std::vector<std::string>;
using Buffers = std::vector<std::vector<Slice>>;
using Codes = std::vector<int>;
template <class T>
using Results = std::vector<tl::expected<T, ErrorCode>>;

// RealClient's multi-buffer helper binds both methods by address.
using Stager = Client::WriteBufferStager;
using Write = Results<void> (Client::*)(const Keys&, Buffers&,
                                        const ReplicateConfig&, const Stager&,
                                        bool);
[[maybe_unused]] constexpr Write put = &Client::BatchPut;
[[maybe_unused]] constexpr Write policy_put = &Client::BatchPutWithPolicy;

static_assert(requires(Client& client, const Keys& keys, Buffers& buffers,
                       const ReplicateConfig& config) {
    { client.BatchPut(keys, buffers, config) } -> std::same_as<Results<void>>;
    { client.BatchQuery(keys) } -> std::same_as<Results<QueryResult>>;
    {
        client.BatchQuery(keys, "default")
    } -> std::same_as<Results<QueryResult>>;
    { client.BatchIsExist(keys) } -> std::same_as<Results<bool>>;
});

static_assert(requires(RealClient& client, const Keys& keys,
                       const std::vector<std::vector<void*>>& buffers,
                       const std::vector<std::vector<size_t>>& sizes) {
    {
        client.batch_put_from_multi_buffers(keys, buffers, sizes)
    } -> std::same_as<Codes>;
    {
        client.batch_get_into_multi_buffers(keys, buffers, sizes, false)
    } -> std::same_as<Codes>;
    { client.batch_get_session_start(keys) } -> std::same_as<Codes>;
    {
        client.batch_get_session_start_with_sources(keys)
    } -> std::same_as<GetSessionStartResult>;
    { client.batch_get_session_refresh(keys) } -> std::same_as<Codes>;
    { client.batchIsExist(keys, ExistOptions{}) } -> std::same_as<Codes>;
});

#ifdef MOONCAKE_WITH_MOONINDEX
using Replicas = MoonIndexClient::Replicas;
using Response = GetReplicaListResponse;
static_assert(requires(MoonIndexClient& client, const Keys& keys,
                       const std::vector<std::vector<uint64_t>>& lengths,
                       const ReplicateConfig& config) {
    {
        client.BatchPutStart(keys, lengths, config)
    } -> std::same_as<Results<Replicas>>;
    {
        client.BatchGetReplicaList(keys, "default")
    } -> std::same_as<Results<Response>>;
    { client.BatchExistKey(keys) } -> std::same_as<Results<bool>>;
});
#endif

}  // namespace
}  // namespace mooncake
