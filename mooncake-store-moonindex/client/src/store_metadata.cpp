#include "store_metadata.h"

#include <algorithm>
#include <stdexcept>

#include "storage/distributed/distributed_storage_backend.h"

namespace mooncake {

StoreMetadataClient::StoreMetadataClient(Client& client)
    : client_(client), master_(client.master_client_) {}

std::unique_ptr<StoreMetadataClient> StoreMetadataClient::Create(
    Client& client, const ClientOptions& options) {
    if (!options.moonindex) {
        return std::make_unique<StoreMetadataClient>(client);
    }
#ifdef MOONCAKE_WITH_MOONINDEX
    return MakeMoonIndex(client, *options.moonindex);
#else
    throw std::invalid_argument("MoonIndex requires WITH_MOONINDEX=ON");
#endif
}

auto StoreMetadataClient::GetReplicaList(const std::string& key)
    -> Result<GetReplicaListResponse> {
    return master_.GetReplicaList(key);
}

auto StoreMetadataClient::BatchGetReplicaList(const Keys& keys,
                                              const std::string& tenant,
                                              ReadSourcePolicy policy)
    -> Results<GetReplicaListResponse> {
    return master_.BatchGetReplicaList(keys, tenant, policy);
}

auto StoreMetadataClient::ExistKey(const std::string& key) -> Result<bool> {
    return master_.ExistKey(key);
}

auto StoreMetadataClient::BatchExistKey(const Keys& keys,
                                        ReadSourcePolicy policy)
    -> Results<bool> {
    return master_.BatchExistKey(keys, policy);
}

auto StoreMetadataClient::BatchExistKeyByReplicaType(const Keys& keys,
                                                     ReplicaType type)
    -> Results<bool> {
    return master_.BatchExistKeyByReplicaType(keys, type);
}

auto StoreMetadataClient::BatchPutStart(
    const Keys& keys, const std::vector<std::vector<uint64_t>>& lengths,
    const ReplicateConfig& config) -> Results<Replicas> {
    return master_.BatchPutStart(keys, lengths, config);
}

auto StoreMetadataClient::Get(const std::string& key, const QueryResult& query,
                              std::vector<Slice>& slices) -> Result<void> {
    auto result = client_.GetImpl(key, query, slices);
    if (result || result.error() != ErrorCode::DFS_STALE_HANDLE) return result;
    auto refreshed = client_.Query(key);
    if (!refreshed) return tl::unexpected(refreshed.error());
    auto retry = client_.PrepareDfsReadRetry(query, *refreshed);
    if (!retry) return tl::unexpected(retry.error());
    return client_.GetImpl(key, *retry, slices);
}

auto StoreMetadataClient::Put(const std::string& key,
                              std::vector<Slice>& slices,
                              const ReplicateConfig& config) -> Result<void> {
    return client_.PutImpl(key, slices, config);
}

auto StoreMetadataClient::BatchPut(const Keys& keys, Buffers& slices,
                                   const ReplicateConfig& config,
                                   const Client::WriteBufferStager& stager,
                                   bool group, bool explicit_policy)
    -> Results<void> {
    if (explicit_policy) {
        return client_.BatchPutWithPolicyImpl(keys, slices, config, stager,
                                              group);
    }
    return client_.BatchPutImpl(keys, slices, config, stager, group);
}

// A caller explicitly supplying hints must not accidentally fall through
// to an ordinary Master. Keep the unhinted virtual entry points intact.
auto StoreMetadataClient::BatchGetReplicaListWithRouting(
    const Keys& keys, const std::string& tenant, ReadSourcePolicy policy,
    const BatchRouteHints& hints) -> Results<GetReplicaListResponse> {
    if (hints.empty()) return BatchGetReplicaList(keys, tenant, policy);
    return {keys.size(), tl::unexpected(ErrorCode::NOT_SUPPORTED)};
}

auto StoreMetadataClient::BatchExistKeyWithRouting(
    const Keys& keys, ReadSourcePolicy policy, const BatchRouteHints& routes)
    -> Results<bool> {
    if (routes.empty()) return BatchExistKey(keys, policy);
    auto error = tl::unexpected(ErrorCode::NOT_SUPPORTED);
    return Results<bool>(keys.size(), error);
}

auto StoreMetadataClient::BatchPutWithRouting(
    const Keys& keys, Buffers& slices, const ReplicateConfig& config,
    const Client::WriteBufferStager& stager, bool group, bool explicit_policy,
    const BatchRouteHints& hints) -> Results<void> {
    if (hints.empty()) {
        return BatchPut(keys, slices, config, stager, group, explicit_policy);
    }
    return {keys.size(), tl::unexpected(ErrorCode::NOT_SUPPORTED)};
}

auto StoreMetadataClient::BatchPutStartWithRouting(
    const Keys& keys, const std::vector<std::vector<uint64_t>>&,
    const ReplicateConfig&, const BatchRouteContext&) -> Results<Replicas> {
    return {keys.size(), tl::unexpected(ErrorCode::NOT_SUPPORTED)};
}

bool StoreMetadataClient::WriteReady() const {
    return client_.DfsWriteAllowed() && client_.unified_buffer_allocator_;
}

std::shared_ptr<DfsMetric> StoreMetadataClient::SharedDfsMetric() const {
    const auto& metrics = client_.metrics_;
    if (!metrics) return {};
    return {metrics, &metrics->dfs_metric};
}

bool StoreMetadataClient::ChecksumEnabled() const {
    return client_.object_checksum_enabled_;
}

ThreadPool& StoreMetadataClient::Workers() {
    return client_.write_thread_pool_;
}

void StoreMetadataClient::ReportMissing(
    const std::vector<DfsReadRequest>& requests,
    const Results<void>& results) {
    std::vector<DfsMissingBucketReport> reports;
    for (size_t i = 0; i < results.size(); ++i) {
        if (!results[i] && results[i].error() == ErrorCode::FILE_NOT_FOUND) {
            reports.push_back({requests[i].descriptor.shard_idx});
        }
    }
    if (reports.empty()) return;
    std::sort(reports.begin(), reports.end(),
              [](const auto& a, const auto& b) {
                  return a.bucket_id < b.bucket_id;
              });
    auto same = [](const auto& a, const auto& b) {
        return a.bucket_id == b.bucket_id;
    };
    reports.erase(std::unique(reports.begin(), reports.end(), same),
                  reports.end());
    const auto reply = master_.BatchInvalidateDfsBuckets(reports);
    if (reply.size() != reports.size()) {
        LOG(WARNING) << "DFS bucket invalidation response size mismatch: "
                     << "expected " << reports.size() << ", got "
                     << reply.size();
    }
    for (size_t i = 0; i < std::min(reply.size(), reports.size()); ++i) {
        if (!reply[i]) {
            LOG(WARNING) << "Failed to invalidate missing DFS bucket: "
                         << reports[i].bucket_id
                         << ", error: " << toString(reply[i].error());
        }
    }
}

auto StoreMetadataClient::VerifyRead(const DfsReadRequest& request,
                                     std::optional<uint64_t> expected)
    -> Result<void> {
    return client_.VerifyObjectChecksum(
        request.key, request.slices, request.descriptor.object_size, expected);
}

auto StoreMetadataClient::BeginCompletion(const Keys&, const Locations&)
    -> std::unique_ptr<Completion> {
    class MasterCompletion final : public Completion {
       public:
        explicit MasterCompletion(MasterClient& master) : master_(master) {}

        std::optional<Results<void>> BatchPutEndV2(
            const std::vector<ObjectMetaV2>& metas, ReplicaType type,
            const UUID& epoch) override {
            return master_.BatchPutEndV2(metas, type, epoch);
        }

        std::optional<Results<void>> BatchPutRevokeV2(
            const std::vector<RevokeObjectMetaV2>& metas, ReplicaType type,
            const UUID& epoch) override {
            return master_.BatchPutRevokeV2(metas, type, epoch);
        }

       private:
        MasterClient& master_;
    };
    return std::make_unique<MasterCompletion>(master_);
}

}  // namespace mooncake
