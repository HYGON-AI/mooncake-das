#include "moonindex/client.h"
#include "moonindex/setup.h"

#include <algorithm>
#include <map>
#include <stdexcept>

#include "store_metadata.h"
#include "crc32c.h"
#include "storage/distributed/distributed_storage_backend.h"

namespace mooncake {
namespace {

// The POSIX backend reads into host slices. Writes have already been
// staged from the caller's buffers. Neither side includes bucket padding.
template <class Request>
std::optional<uint32_t> Checksum(const Request& request) {
    Crc32c crc;
    uint64_t remaining = request.descriptor.object_size;
    for (const auto& slice : request.slices) {
        if (!remaining) break;
        const auto n = std::min<uint64_t>(slice.size, remaining);
        if (!n) continue;
        if (!slice.ptr) return std::nullopt;
        crc.Extend(slice.ptr, n);
        remaining -= n;
    }
    if (remaining) return std::nullopt;
    return crc.Final();
}

template <class T, class Local, class Remote, class Miss>
MoonIndexClient::Results<T> Read(const MoonIndexClient::Keys& keys,
                                 ReadSourcePolicy policy,
                                 const BatchRouteHints& hints, Local local,
                                 Remote remote, Miss miss) {
    // DFS-only requests are validated while building the route plan.
    if (!IsValidReadSourcePolicy(policy) ||
        (policy != ReadSourcePolicy::DFS_ONLY &&
         !ValidateBatchRouteHints(keys, hints))) {
        return MoonIndexClient::Results<T>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }
    if (policy == ReadSourcePolicy::DFS_ONLY) return remote(keys, hints);
    auto result = local();
    if (result.size() != keys.size()) {
        return MoonIndexClient::Results<T>(
            keys.size(), tl::unexpected(ErrorCode::RPC_FAIL));
    }
    if (policy == ReadSourcePolicy::MEMORY_ONLY) return result;

    // Only explicit misses fall through. Keep L3 errors and hits intact.
    MoonIndexClient::Keys missing;
    std::vector<size_t> indices;
    for (size_t i = 0; i < result.size(); ++i) {
        if (!miss(result[i])) continue;
        missing.push_back(keys[i]);
        indices.push_back(i);
    }
    if (missing.empty()) return result;
    auto query = [&]() -> MoonIndexClient::Results<T> {
        if (hints.empty() || missing.size() == keys.size()) {
            return remote(missing, hints);
        }
        auto subset = ProjectBatchRouteHints(hints, keys.size(), indices);
        if (!subset) {
            return {missing.size(), tl::unexpected(ErrorCode::INVALID_PARAMS)};
        }
        return remote(missing, *subset);
    };
    auto fallback = query();
    for (size_t i = 0; i < missing.size(); ++i) {
        if (fallback.size() == missing.size()) {
            result[indices[i]] = std::move(fallback[i]);
        } else {
            result[indices[i]] = tl::unexpected(ErrorCode::RPC_FAIL);
        }
    }
    return result;
}

}  // namespace

class MoonIndexMetadataClient final : public StoreMetadataClient {
   public:
    MoonIndexMetadataClient(Client& client,
                            std::shared_ptr<MoonIndexClient> index)
        : StoreMetadataClient(client), index_(std::move(index)) {
        policy_.master_managed = false;
        policy_.retry_stale_reads = false;
        policy_.split_writes = false;
        policy_.foreground_checksum = false;
        policy_.range_reads = false;
    }

    Result<GetReplicaListResponse> GetReplicaList(
        const std::string& key) override {
        auto result = BatchGetReplicaList({key}, client_.tenant_id(),
                                          ReadSourcePolicy::DEFAULT);
        return std::move(result.front());
    }

    Results<GetReplicaListResponse> BatchGetReplicaList(
        const Keys& keys, const std::string& tenant,
        ReadSourcePolicy policy) override {
        return index_->Query(master_, keys, tenant, policy);
    }

    Results<GetReplicaListResponse> BatchGetReplicaListWithRouting(
        const Keys& keys, const std::string& tenant, ReadSourcePolicy policy,
        const BatchRouteHints& hints) override {
        return index_->QueryWithRouting(master_, keys, tenant, policy, hints);
    }

    Result<bool> ExistKey(const std::string& key) override {
        return BatchExistKey({key}, ReadSourcePolicy::DEFAULT).front();
    }

    Results<bool> BatchExistKey(const Keys& keys,
                                ReadSourcePolicy policy) override {
        return index_->Exist(master_, keys, policy);
    }

    Results<bool> BatchExistKeyWithRouting(
        const Keys& keys, ReadSourcePolicy policy,
        const BatchRouteHints& hints) override {
        return index_->ExistWithRouting(master_, keys, policy, hints);
    }

    Results<bool> BatchExistKeyByReplicaType(const Keys& keys,
                                             ReplicaType type) override {
        if (type == ReplicaType::DFS) return index_->BatchExistKey(keys);
        return master_.BatchExistKeyByReplicaType(keys, type);
    }

    Results<Replicas> BatchPutStart(
        const Keys& keys, const std::vector<std::vector<uint64_t>>& lengths,
        const ReplicateConfig& config) override {
        if (config.dfs_replica_num) {
            return index_->BatchPutStart(keys, lengths, config);
        }
        return master_.BatchPutStart(keys, lengths, config);
    }

    Results<Replicas> BatchPutStartWithRouting(
        const Keys& keys, const std::vector<std::vector<uint64_t>>& lengths,
        const ReplicateConfig& config,
        const BatchRouteContext& route) override {
        return index_->StartOnSnapshot(keys, lengths, config, route.hints,
                                       route.snapshot);
    }

    ReadPlan PlanRead(const std::vector<QueryResult>& queries, bool same_node,
                      bool has_submitter) const override {
        if (same_node) {
            same_node = std::none_of(
                queries.begin(), queries.end(), [](const auto& query) {
                    return std::any_of(
                        query.replicas.begin(), query.replicas.end(),
                        [](const auto& r) { return r.is_dfs_replica(); });
                });
        }
        return {has_submitter || index_->OnlyDfs(queries), same_node};
    }

    Result<void> Get(const std::string& key, const QueryResult& query,
                     std::vector<Slice>& slices) override {
        if (query.replicas.empty() ||
            !query.replicas.front().is_dfs_replica()) {
            return StoreMetadataClient::Get(key, query, slices);
        }
        Buffers batch{slices};
        return client_.BatchGet({key}, {query}, batch).front();
    }

    Result<void> Put(const std::string& key, std::vector<Slice>& slices,
                     const ReplicateConfig& config) override {
        if (!config.dfs_replica_num && !ForceDfs()) {
            return StoreMetadataClient::Put(key, slices, config);
        }
        Buffers batch{slices};
        return client_.BatchPut({key}, batch, config).front();
    }

    Results<void> BatchPut(const Keys& keys, Buffers& slices,
                           const ReplicateConfig& config,
                           const Client::WriteBufferStager& stager, bool group,
                           bool explicit_policy) override {
        return BatchPutWithRouting(keys, slices, config, stager, group,
                                   explicit_policy, {});
    }

    Results<void> BatchPutWithRouting(const Keys& keys, Buffers& slices,
                                      const ReplicateConfig& config,
                                      const Client::WriteBufferStager& stager,
                                      bool group, bool explicit_policy,
                                      const BatchRouteHints& hints) override {
        // A bad table must not publish the memory half of a dual write.
        if (!ValidateBatchRouteHints(keys, hints)) {
            return {keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS)};
        }
        if (!config.dfs_replica_num && (explicit_policy || !ForceDfs())) {
            return StoreMetadataClient::BatchPut(keys, slices, config, stager,
                                                 group, explicit_policy);
        }
        if (config.replica_num > 1 || config.dfs_replica_num > 1 ||
            config.nof_replica_num || keys.size() != slices.size() ||
            !config.ValidSessionIds(keys.size()) ||
            !config.HasValidKeyHints(keys.size())) {
            return {keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS)};
        }
        const BatchRouteContext route{hints, index_->router_->Snapshot()};
        auto put = [&](const ReplicateConfig& tier) {
            if (!tier.replica_num) {
                return SubmitDfsOnly(keys, slices, tier, route);
            }
            return StoreMetadataClient::BatchPut(keys, slices, tier, stager,
                                                 group, true);
        };
        auto policy = config;
        policy.dfs_replica_num = 1;
        return index_->BatchPut(std::move(policy), keys.size(), WriteReady(),
                                put);
    }

    void StopMissingReports() override { index_->StopMissingReports(); }

    void ReportMissing(const std::vector<DfsReadRequest>& requests,
                       const Results<void>& results) override {
        index_->ReportMissing(requests, results, Workers());
    }

    Result<void> VerifyRead(const DfsReadRequest& request,
                            std::optional<uint64_t> expected) override {
        if (!ChecksumEnabled()) return {};
        return index_->VerifyRead(request, expected);
    }

    void ChecksumWrites(const std::vector<DfsWriteRequest>& requests,
                        Checksums& checksums) override {
        index_->ChecksumWrites(requests, checksums);
    }

    bool PrepareDfsIo(DistributedFSDescriptor& desc) const override {
        const auto epoch = moonindex::ParseServerEpoch(desc.file_path);
        if (!epoch || moonindex::StoreEpoch(*epoch) != desc.MasterEpoch() ||
            !desc.AllocationGeneration()) {
            return false;
        }
        // AttachStorage requires a dedicated, locally bound backend.
        // Keep file_path and the generation intact for bucket resolution.
        desc.master_epoch = UUID{};
        return true;
    }

    std::unique_ptr<Completion> BeginCompletion(
        const Keys& keys, const Locations& locations) override {
        return std::make_unique<IndexCompletion>(*index_, keys, locations);
    }

   private:
    class IndexCompletion final : public Completion {
       public:
        IndexCompletion(MoonIndexClient& index, const Keys& keys,
                        const Locations& locations)
            : batch_(index, keys, locations) {}

        std::optional<Results<void>> BatchPutEndV2(
            const std::vector<ObjectMetaV2>& metas, ReplicaType type,
            const UUID& epoch) override {
            batch_.BatchPutEndV2(metas, type, epoch);
            return std::nullopt;
        }
        std::optional<Results<void>> BatchPutRevokeV2(
            const std::vector<RevokeObjectMetaV2>& metas, ReplicaType type,
            const UUID& epoch) override {
            batch_.BatchPutRevokeV2(metas, type, epoch);
            return std::nullopt;
        }
        void Finish(size_t& end_ok, size_t& revoke_ok, size_t& end_failed,
                    size_t& revoke_failed) override {
            batch_.Finish(end_ok, revoke_ok, end_failed, revoke_failed);
        }

       private:
        MoonIndexClient::PutCompletion batch_;
    };

    void Revoke(Keys keys, Locations locations) override {
        index_->Revoke(std::move(keys), std::move(locations), Workers());
    }

    std::shared_ptr<MoonIndexClient> index_;
};

std::unique_ptr<StoreMetadataClient> StoreMetadataClient::MakeMoonIndex(
    Client& client, const MoonIndexOptions& input) {
    auto options = input.setup ? OpenMoonIndex(*input.setup) : input;
    auto index = std::make_shared<MoonIndexClient>(
        options.router, client.getClientId(), options.capacity,
        options.alignment, options.timeout_ms,
        std::move(options.routing_namespace));
    const auto& backend = options.backend;
    EffectiveDfsConfig effective;
    if (!backend || !TenantId(client.tenant_id()).IsDefault() ||
        !index->AttachStorage(*backend, &effective)) {
        throw std::invalid_argument("Invalid MoonIndex tenant or backend");
    }
    // RealClient uses the effective layout to provision the shared arena.
    client.effective_dfs_config_ = std::move(effective);
    client.SetDfsWriteAlignment(index->alignment());
    backend->SetBatchTimeoutFixedMs(client.GetDfsBatchTimeoutFixedMs());
    client.dfs_storage_backend_ = backend;
    return std::make_unique<MoonIndexMetadataClient>(client, std::move(index));
}

bool MoonIndexClient::OnlyDfs(const std::vector<QueryResult>& queries) {
    return std::all_of(queries.begin(), queries.end(), [](const auto& q) {
        return q.replicas.size() == 1 && q.replicas.front().is_dfs_replica();
    });
}

void MoonIndexClient::ChecksumWrites(
    const std::vector<DfsWriteRequest>& requests,
    std::vector<std::optional<uint64_t>>& checksums) {
    for (size_t i = 0; i < requests.size(); ++i) {
        // Store CRC-32C in the optional 64-bit V2 checksum field.
        const auto crc = Checksum(requests[i]);
        if (!crc) throw std::invalid_argument("Invalid staged DFS slices");
        checksums.at(i) = *crc;
    }
}

tl::expected<void, ErrorCode> MoonIndexClient::VerifyRead(
    const DfsReadRequest& request, std::optional<uint64_t> expected) {
    if (!expected) return {};
    auto actual = Checksum(request);
    if (!actual) return tl::unexpected(ErrorCode::INVALID_PARAMS);
    if (*actual != *expected) {
        return tl::unexpected(ErrorCode::CHECKSUM_MISMATCH);
    }
    return {};
}

MoonIndexClient::Results<GetReplicaListResponse> MoonIndexClient::Query(
    MasterClient& master, const Keys& keys, const std::string& tenant,
    ReadSourcePolicy policy) {
    return QueryWithRouting(master, keys, tenant, policy, {});
}

MoonIndexClient::Results<GetReplicaListResponse>
MoonIndexClient::QueryWithRouting(MasterClient& master, const Keys& keys,
                                  const std::string& tenant,
                                  ReadSourcePolicy policy,
                                  const BatchRouteHints& hints) {
    Snapshot snapshot;
    if (policy != ReadSourcePolicy::MEMORY_ONLY) {
        snapshot = router_->Snapshot();
    }
    return Read<GetReplicaListResponse>(
        keys, policy, hints,
        [&] {
            return master.BatchGetReplicaList(keys, tenant,
                                              ReadSourcePolicy::MEMORY_ONLY);
        },
        [&](const Keys& subset, const BatchRouteHints& routes) {
            return GetOnSnapshot(subset, tenant, ReadSourcePolicy::DFS_ONLY,
                                 routes, snapshot);
        },
        [](const auto& item) {
            return !item && item.error() == ErrorCode::OBJECT_NOT_FOUND;
        });
}

MoonIndexClient::Results<bool> MoonIndexClient::Exist(
    MasterClient& master, const Keys& keys, ReadSourcePolicy policy) {
    return ExistWithRouting(master, keys, policy, {});
}

MoonIndexClient::Results<bool> MoonIndexClient::ExistWithRouting(
    MasterClient& master, const Keys& keys, ReadSourcePolicy policy,
    const BatchRouteHints& hints) {
    Snapshot snapshot;
    if (policy != ReadSourcePolicy::MEMORY_ONLY) {
        snapshot = router_->Snapshot();
    }
    return Read<bool>(
        keys, policy, hints,
        [&] {
            return master.BatchExistKey(keys, ReadSourcePolicy::MEMORY_ONLY);
        },
        [&](const Keys& subset, const BatchRouteHints& routes) {
            return ExistOnSnapshot(subset, ReadSourcePolicy::DFS_ONLY, routes,
                                   snapshot);
        },
        [](const auto& item) { return item && !*item; });
}

MoonIndexClient::Results<void> MoonIndexClient::BatchPut(
    ReplicateConfig config, size_t count, bool ready,
    const std::function<Results<void>(const ReplicateConfig&)>& put) {
    if (config.prefer_alloc_in_same_node) {
        return {count, tl::unexpected(ErrorCode::INVALID_PARAMS)};
    }
    // The Store entry point has already validated replica counts and keys.
    // Keep L3 publication independent of L4 admission and completion.
    Results<void> memory;
    if (config.replica_num) {
        auto local = config;
        local.dfs_replica_num = 0;
        memory = put(local);
        if (memory.size() != count) {
            return {count, tl::unexpected(ErrorCode::RPC_FAIL)};
        }
    }
    if (!ready) {
        if (config.replica_num) return memory;
        return {count, tl::unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE)};
    }
    config.replica_num = 0;
    auto result = put(config);
    if (result.size() != count) {
        result.assign(count, tl::unexpected(ErrorCode::RPC_FAIL));
    }
    for (size_t i = 0; i < memory.size(); ++i) {
        if (memory[i]) result[i] = {};
    }
    return result;
}

void MoonIndexClient::Revoke(Keys keys,
                             std::vector<DistributedFSDescriptor> locations,
                             ThreadPool& pool) {
    try {
        pool.enqueue([self = shared_from_this(), keys = std::move(keys),
                      locations = std::move(locations)] {
            try {
                PutCompletion completion(*self, keys, locations);
                if (keys.size() != locations.size()) return;
                for (size_t i = 0; i < keys.size(); ++i) {
                    const auto& desc = locations[i];
                    completion.BatchPutRevokeV2(
                        {{keys[i], desc.AllocationGeneration()}},
                        ReplicaType::DFS, desc.MasterEpoch());
                }
                auto status = completion.Flush();
                if (status != ErrorCode::OK) {
                    LOG(WARNING) << "MoonIndex revoke failed: " << status;
                }
            } catch (const std::exception& e) {
                LOG(WARNING) << "MoonIndex revoke failed: " << e.what();
            }
        });
    } catch (const std::exception& e) {
        LOG(WARNING) << "MoonIndex revoke queue unavailable: " << e.what();
    }
}

void MoonIndexClient::FinishReports() {
    // Completion must never reopen admission after StopMissingReports.
    auto expected = ReportState::Pending;
    reports_.compare_exchange_strong(expected, ReportState::Idle);
}

void MoonIndexClient::ReportMissing(
    const std::vector<DfsReadRequest>& requests, const Results<void>& results,
    ThreadPool& pool) {
    if (results.size() != requests.size() || reports_ != ReportState::Idle) {
        return;
    }
    std::map<UUID, moonindex::Reports> reports;
    for (size_t i = 0; i < results.size(); ++i) {
        // A stale root binding is not evidence that a bucket disappeared.
        // The POSIX bucket reader maps file-level ESTALE to FILE_NOT_FOUND.
        if (results[i] || results[i].error() != ErrorCode::FILE_NOT_FOUND) {
            continue;
        }
        const auto& desc = requests[i].descriptor;
        auto epoch = moonindex::ParseServerEpoch(desc.file_path);
        if (epoch && desc.shard_idx > 0) {
            auto& batch = reports[moonindex::StoreEpoch(*epoch)];
            batch.push_back({desc.shard_idx});
        }
    }
    // Best effort, at most one pending report per client.
    auto idle = ReportState::Idle;
    if (reports.empty() ||
        !reports_.compare_exchange_strong(idle, ReportState::Pending)) {
        return;
    }
    try {
        pool.enqueue([self = shared_from_this(), groups = std::move(reports)] {
            struct OnExit {
                MoonIndexClient& client;
                ~OnExit() { client.FinishReports(); }
            } done{*self};
            for (const auto& [owner, buckets] : groups) {
                // Admit each owner separately. A call already admitted
                // finishes normally, even if close starts during its RPC.
                if (self->reports_ == ReportState::Stopped) break;
                try {
                    // V2 deduplicates bucket IDs and verifies the owner.
                    auto replies =
                        self->BatchInvalidateDfsBucketsV2(buckets, owner);
                    for (const auto& item : replies) {
                        if (!item) {
                            LOG(WARNING) << "MoonIndex missing bucket RPC: "
                                         << item.error();
                            break;
                        }
                    }
                } catch (const std::exception& e) {
                    LOG(WARNING) << "MoonIndex report failed: " << e.what();
                } catch (...) {
                    LOG(WARNING) << "MoonIndex report failed";
                }
            }
        });
    } catch (const std::exception& e) {
        FinishReports();
        LOG(WARNING) << "MoonIndex report queue unavailable: " << e.what();
    }
}

}  // namespace mooncake
