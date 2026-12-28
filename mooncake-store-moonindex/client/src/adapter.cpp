#include "moonindex/client.h"
#include "moonindex/route_plan.h"
#include "moonindex/setup.h"

#include <algorithm>
#include <latch>
#include <map>
#include <semaphore>
#include <stdexcept>

#include "read_through.h"
#include "store_metadata.h"
#include "crc32c.h"
#include "device/accelerator_registry.h"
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

    bool Ready() const override {
        const auto snapshot = index_->router_->Snapshot();
        if (!snapshot || snapshot->ready.empty()) return false;
        // Recheck the bound root without writing a probe or opening a bucket.
        const auto backend = client_.GetDedicatedDfsBackend();
        return backend && backend->IsInitialized() &&
               backend->TryEnsureInitialized().has_value();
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
        return BatchGetReplicaListWithRouting(keys, tenant, policy, {});
    }

    Results<GetReplicaListResponse> BatchGetReplicaListWithRouting(
        const Keys& keys, const std::string& tenant, ReadSourcePolicy policy,
        const BatchRouteHints& hints) override {
        auto source = ReadPolicy(policy);
        if (!source) return {keys.size(), tl::unexpected(source.error())};
        return index_->QueryWithRouting(master_, keys, tenant, *source, hints);
    }

    Result<bool> ExistKey(const std::string& key) override {
        return BatchExistKey({key}, ReadSourcePolicy::DEFAULT).front();
    }

    Results<bool> BatchExistKey(const Keys& keys,
                                ReadSourcePolicy policy) override {
        return BatchExistKeyWithRouting(keys, policy, {});
    }

    Results<bool> BatchExistKeyWithRouting(
        const Keys& keys, ReadSourcePolicy policy,
        const BatchRouteHints& hints) override {
        auto source = ReadPolicy(policy);
        if (!source) {
            return Results<bool>(keys.size(), tl::unexpected(source.error()));
        }
        return index_->ExistWithRouting(master_, keys, *source, hints);
    }

    Results<bool> BatchExistKeyByReplicaType(const Keys& keys,
                                             ReplicaType type) override {
        if (type == ReplicaType::DFS) return index_->BatchExistKey(keys);
        if (client_.IsL4Only()) {
            return Results<bool>(keys.size(),
                                 tl::unexpected(ErrorCode::NOT_SUPPORTED));
        }
        return master_.BatchExistKeyByReplicaType(keys, type);
    }

    Results<Replicas> BatchPutStart(
        const Keys& keys, const std::vector<std::vector<uint64_t>>& lengths,
        const ReplicateConfig& config) override {
        if (config.dfs_replica_num) {
            return index_->BatchPutStart(keys, lengths, config);
        }
        if (client_.IsL4Only()) {
            return {keys.size(), tl::unexpected(ErrorCode::NOT_SUPPORTED)};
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
        if (client_.IsL4Only()) return {index_->OnlyDfs(queries), false};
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
            if (client_.IsL4Only()) {
                return tl::unexpected(ErrorCode::NOT_SUPPORTED);
            }
            return StoreMetadataClient::Get(key, query, slices);
        }
        Buffers batch{slices};
        return client_.BatchGet({key}, {query}, batch).front();
    }

    Result<void> Put(const std::string& key, std::vector<Slice>& slices,
                     const ReplicateConfig& config) override {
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
        const bool l4_only = client_.IsL4Only();
        if (!l4_only && explicit_policy && !config.dfs_replica_num) {
            return StoreMetadataClient::BatchPut(keys, slices, config, stager,
                                                 group, true);
        }
        if (config.replica_num > 1 || config.dfs_replica_num > 1 ||
            config.nof_replica_num || keys.size() != slices.size() ||
            (!config.replica_num && !config.dfs_replica_num) ||
            !config.ValidSessionIds(keys.size()) ||
            !config.HasValidKeyHints(keys.size())) {
            return {keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS)};
        }
        if (l4_only && explicit_policy && config.replica_num) {
            return {keys.size(), tl::unexpected(ErrorCode::NOT_SUPPORTED)};
        }
        const BatchRouteContext route{hints, index_->router_->Snapshot()};
        // Both paths make their own operation descriptors. Only the L3
        // path calls the remote-transfer stager or changes staged slices.
        auto memory = [&](const ReplicateConfig& tier) {
            return StoreMetadataClient::BatchPut(keys, slices, tier, stager,
                                                 group, explicit_policy);
        };
        auto dfs = [&](const ReplicateConfig& tier) {
            return SubmitDfsOnly(keys, slices, tier, route);
        };
        auto policy = config;
        if (l4_only) policy.replica_num = 0;
        policy.dfs_replica_num = 1;
        return index_->BatchPut(std::move(policy), keys.size(), WriteReady(),
                                memory, dfs);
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
        return std::make_unique<IndexCompletion>(*index_, keys, locations,
                                                 client_.GetDfsMetricPtr());
    }

   private:
    Result<ReadSourcePolicy> ReadPolicy(ReadSourcePolicy policy) const {
        if (client_.IsL4Only()) {
            if (policy == ReadSourcePolicy::MEMORY_ONLY) {
                return tl::unexpected(ErrorCode::NOT_SUPPORTED);
            }
            if (policy == ReadSourcePolicy::DEFAULT) {
                return ReadSourcePolicy::DFS_ONLY;
            }
        }
        return policy;
    }

    class IndexCompletion final : public Completion {
       public:
        IndexCompletion(MoonIndexClient& index, const Keys& keys,
                        const Locations& locations, DfsMetric* metric)
            : batch_(index, keys, locations), metric_(metric) {}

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
            batch_.Observe(metric_);
        }

       private:
        MoonIndexClient::PutCompletion batch_;
        DfsMetric* metric_;
    };

    void Revoke(Keys keys, Locations locations) override {
        index_->Revoke(std::move(keys), std::move(locations), Workers(),
                       client_.GetDfsMetricPtr());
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
    if (!backend || !TenantId(client.tenant_id()).IsDefault()) {
        throw std::invalid_argument("Invalid MoonIndex tenant or backend");
    }
    const bool attached =
        options.files
            ? index->AttachStorage(*backend, &effective, *options.files)
            : index->AttachStorage(*backend, &effective);
    if (!attached) {
        throw std::invalid_argument("Invalid MoonIndex storage or FD cache");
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
    return detail::ReadThrough<GetReplicaListResponse>(
        keys, policy, hints,
        [&] {
            return master.BatchGetReplicaList(keys, tenant,
                                              ReadSourcePolicy::MEMORY_ONLY);
        },
        [&](const Keys& subset, const BatchRouteHints& routes) {
            return GetOnSnapshot(subset, tenant, ReadSourcePolicy::DFS_ONLY,
                                 routes, snapshot);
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
    return detail::ReadThrough<bool>(
        keys, policy, hints,
        [&] {
            return master.BatchExistKey(keys, ReadSourcePolicy::MEMORY_ONLY);
        },
        [&](const Keys& subset, const BatchRouteHints& routes) {
            return ExistOnSnapshot(subset, ReadSourcePolicy::DFS_ONLY, routes,
                                   snapshot);
        });
}

// A blocked Master must not occupy the DFS or routing workers needed to
// finish this or another batch. Bound submissions as well as worker count.
struct MoonIndexClient::Foreground {
    static constexpr int limit = 4;
    std::counting_semaphore<limit> slots{limit};
    ThreadPool pool{limit};

    template <class Run>
    void Start(Run run, std::latch& done) {
        // Capture the caller's devices before transferring control to the
        // reusable worker. No particular accelerator runtime is required.
        const auto runtime =
            device::GetAcceleratorRegistry().RuntimeAccelerators();
        std::vector<std::pair<const device::AcceleratorDevice*, int32_t>>
            contexts;
        for (auto* device : runtime.Devices()) {
            const auto id = device->CurrentDeviceId();
            if (id >= 0) contexts.emplace_back(device, id);
        }
        auto worker = [this, run, contexts = std::move(contexts), &done] {
            try {
                for (auto [device, id] : contexts) device->SetContext(id);
                run();
            } catch (...) {
                LOG(WARNING) << "MoonIndex memory worker failed";
            }
            slots.release();
            done.count_down();
        };
        slots.acquire();
        try {
            pool.enqueue(std::move(worker));
        } catch (...) {
            slots.release();
            throw;
        }
    }
};

auto MoonIndexClient::BatchPut(ReplicateConfig config, size_t count,
                               bool can_write_dfs, const PutTier& put)
    -> Results<void> {
    return BatchPut(std::move(config), count, can_write_dfs, put, put);
}

auto MoonIndexClient::BatchPut(ReplicateConfig config, size_t count,
                               bool can_write_dfs, const PutTier& memory,
                               const PutTier& dfs) -> Results<void> {
    using E = ErrorCode;
    if (!count) return {};
    if (!config.replica_num && config.prefer_alloc_in_same_node) {
        return {count, tl::unexpected(E::INVALID_PARAMS)};
    }
    // Never let one tier unwind past borrowed slices on the other. Defer
    // allocations for malformed replies until both callbacks have exited.
    using Reply = std::optional<Results<void>>;
    auto invoke = [](auto call) noexcept -> Reply {
        try {
            return call();
        } catch (const std::exception& e) {
            LOG(WARNING) << "MoonIndex put callback failed: " << e.what();
        } catch (...) {
            LOG(WARNING) << "MoonIndex put callback failed";
        }
        return std::nullopt;
    };
    auto normalize = [count](Reply reply) -> Results<void> {
        if (!reply) return {count, tl::unexpected(E::INTERNAL_ERROR)};
        if (reply->size() != count) {
            return {count, tl::unexpected(E::RPC_FAIL)};
        }
        return std::move(*reply);
    };
    config.dfs_replica_num = 1;
    auto stage = [&] { return dfs(config); };
    if (!config.replica_num) {
        if (!can_write_dfs)
            return {count, tl::unexpected(E::DFS_SERVICE_UNAVAILABLE)};
        return normalize(invoke(stage));
    }

    auto local = config;
    local.dfs_replica_num = 0;
    config.replica_num = 0;
    config.prefer_alloc_in_same_node = false;
    Reply l3, l4;
    if (can_write_dfs) {
        std::latch done(1);
        try {
            std::call_once(foreground_once_, [this] {
                foreground_ = std::make_shared<Foreground>();
            });
            foreground_->Start([&] { l3 = memory(local); }, done);
        } catch (...) {
            LOG(WARNING) << "MoonIndex memory worker unavailable";
            done.count_down();
        }
        l4 = invoke(stage);
        done.wait();
    } else {
        l3 = invoke([&] { return memory(local); });
        l4.emplace(count, tl::unexpected(E::DFS_SERVICE_UNAVAILABLE));
    }

    auto first = normalize(std::move(l3));
    auto result = normalize(std::move(l4));
    std::map<std::pair<E, E>, size_t> failures;
    for (size_t i = 0; i < count; ++i) {
        if (first[i]) {
            result[i] = {};
        } else if (!result[i]) {
            ++failures[{first[i].error(), result[i].error()}];
            if (!can_write_dfs) result[i] = first[i];
        }
    }
    for (const auto& [errors, n] : failures) {
        LOG(WARNING) << "MoonIndex dual write failed keys=" << n
                     << " L3=" << errors.first << " L4=" << errors.second;
    }
    return result;
}

void MoonIndexClient::Revoke(Keys keys,
                             std::vector<DistributedFSDescriptor> locations,
                             ThreadPool& pool, DfsMetric* metric) {
    try {
        pool.enqueue([self = shared_from_this(), keys = std::move(keys),
                      locations = std::move(locations), metric] {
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
                completion.Observe(metric);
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
