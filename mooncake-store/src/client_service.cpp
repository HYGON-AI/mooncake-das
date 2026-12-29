#include "client_service.h"
#include "store_metadata.h"
#include "storage/distributed/dfs_log_limiter.h"
#include "storage/distributed/dfs_root_identity.h"

#include <boost/algorithm/string.hpp>
#include <glog/logging.h>

#include "ascii_string.h"
#include "allocator.h"
#include "segment.h"
#include "nof/nof_runtime.h"

#include <csignal>
#include <algorithm>
#include <cassert>
#include <charconv>
#include <cerrno>
#include <cctype>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <cstdlib>
#include <filesystem>
#include <iomanip>
#include <iterator>
#include <limits>
#include <map>
#include <numeric>
#if defined(__linux__)
#include <numa.h>
#endif
#include <optional>
#include <ranges>
#include <span>
#include <stdexcept>
#include <string_view>
#include <sched.h>
#include <thread>
#include <set>
#include <utility>
#include <vector>
#include <ylt/struct_json/json_reader.h>
#include <boost/asio/ip/address.hpp>

#include "transfer_engine.h"
#include "topology.h"
#include "transfer_task.h"
#include "transport/transport.h"
#include "config.h"
#include "ha/leadership/leader_coordinator_factory.h"
#ifdef MOONCAKE_ENABLE_TEST_FAILPOINTS
#include "ha/oplog/oplog_test_failpoint.h"
#endif
#include "types.h"
#include "client_buffer.h"
#include "common/network.h"
#include "config/client_host_identity_config.h"
#include "config/client_object_checksum_config.h"
#include "replica_selection.h"
#include "rpc_types.h"
#include "local_hot_cache.h"
#include "config/client_auto_discovery_config.h"
#include "device/accelerator_registry.h"
#ifdef USE_INTRA_NVLINK
#include "gpu_vendor/intra_nvlink.h"
#endif
#include "crc_checksum.h"
#include "environ.h"
#include "environment_variables.h"
#include "storage/distributed/dfs_io_timeout.h"
#include "config/client_numa_config.h"
#include "storage/distributed/distributed_storage_backend.h"


namespace mooncake {

std::optional<size_t> GetTransportRegistrationLimit(
    const std::string& protocol) {
    if (protocol == "efa" || protocol == "cxi") {
        return globalConfig().max_mr_size;
    }
    if (protocol == "ub") {
        return globalConfig().max_seg_size;
    }
    return std::nullopt;
}

namespace {

UUID DfsWriteEpoch(const std::vector<Replica::Descriptor>& replicas) {
    for (const auto& replica : replicas) {
        if (replica.is_dfs_replica()) {
            return replica.get_dfs_descriptor().MasterEpoch();
        }
    }
    return {};
}

// The DFS allocation this write owns. Returned by the master in the PutStart
// descriptor and echoed back on PutEnd/PutRevoke, so a completion that arrives
// after the key was rewritten is rejected instead of acting on the successor.
std::optional<uint64_t> DfsAllocationGeneration(
    const std::vector<Replica::Descriptor>& replicas) {
    for (const auto& replica : replicas) {
        if (replica.is_dfs_replica()) {
            return replica.get_dfs_descriptor().AllocationGeneration();
        }
    }
    return std::nullopt;
}

template <typename Item, typename Rpc>
std::vector<tl::expected<void, ErrorCode>> FinalizeSessionsByEpoch(
    const std::vector<Item>& items, const std::vector<UUID>& epochs,
    Rpc&& rpc) {
    if (epochs.empty()) return rpc(items, UUID{});
    std::vector<tl::expected<void, ErrorCode>> results(
        items.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    if (epochs.size() != items.size()) return results;
    std::map<UUID, std::vector<size_t>> groups;
    for (size_t i = 0; i < items.size(); ++i) groups[epochs[i]].push_back(i);
    for (const auto& [epoch, indices] : groups) {
        std::vector<Item> group;
        group.reserve(indices.size());
        for (auto i : indices) group.push_back(items[i]);
        auto responses = rpc(group, epoch);
        for (size_t i = 0; i < indices.size(); ++i) {
            results[indices[i]] =
                responses.size() == indices.size()
                    ? std::move(responses[i])
                    : tl::expected<void, ErrorCode>(
                          tl::unexpected(ErrorCode::RPC_FAIL));
        }
    }
    return results;
}

constexpr size_t kObjectChecksumD2HChunkSize = 8 * 1024 * 1024;
constexpr auto kInitialLeaderReadyTimeout = std::chrono::seconds(30);

class ScopedObjectChecksumBuffer {
   public:
    ScopedObjectChecksumBuffer(PinnedBufferPool& pool, size_t size)
        : pool_(pool), buffer_(pool_.Acquire(size)) {}

    ~ScopedObjectChecksumBuffer() { pool_.Release(std::move(buffer_)); }

    char* data() const { return buffer_.data; }

   private:
    PinnedBufferPool& pool_;
    PinnedBufferPool::Buffer buffer_;
};

int GetCurrentNumaSocketId() {
#if defined(__linux__)
    if (numa_available() < 0) {
        return 0;
    }
    int cpu = sched_getcpu();
    if (cpu < 0) {
        return 0;
    }
    int node = numa_node_of_cpu(cpu);
    return node < 0 ? 0 : node;
#else
    // libnuma is Linux-only; default to socket 0 elsewhere.
    return 0;
#endif
}

// Backing slot for Client::SetDefaultNofInitiatorFactoryForTesting.
std::function<std::shared_ptr<NVMeoFInitiator>()>&
DefaultNofInitiatorFactoryForTestingSlot() {
    static std::function<std::shared_ptr<NVMeoFInitiator>()> factory;
    return factory;
}

struct ContiguousSliceRange {
    void* ptr = nullptr;
    size_t size = 0;
};

std::optional<ContiguousSliceRange> GetContiguousSliceRange(
    std::span<const Slice> slices) {
    if (slices.empty()) {
        return std::nullopt;
    }

    uintptr_t expected_ptr = 0;
    uintptr_t start_ptr = 0;
    size_t total_size = 0;
    for (size_t i = 0; i < slices.size(); ++i) {
        const auto& slice = slices[i];
        if (slice.ptr == nullptr) {
            return std::nullopt;
        }

        const auto current_ptr = reinterpret_cast<uintptr_t>(slice.ptr);
        if (i == 0) {
            start_ptr = current_ptr;
            expected_ptr = current_ptr;
        } else if (current_ptr != expected_ptr) {
            return std::nullopt;
        }

        if (slice.size > std::numeric_limits<size_t>::max() - total_size) {
            return std::nullopt;
        }
        if (slice.size > std::numeric_limits<uintptr_t>::max() - current_ptr) {
            return std::nullopt;
        }

        total_size += slice.size;
        expected_ptr = current_ptr + slice.size;
    }

    if (total_size == 0) {
        return std::nullopt;
    }

    return ContiguousSliceRange{.ptr = reinterpret_cast<void*>(start_ptr),
                                .size = total_size};
}

ErrorCode ScatterFragmentError(const Status& status) {
    return status.IsInvalidArgument() ? ErrorCode::INVALID_PARAMS
                                      : ErrorCode::TRANSFER_FAIL;
}

void MarkScatterOperationFailure(
    std::vector<tl::expected<int64_t, ErrorCode>>& results,
    const std::vector<std::optional<ErrorCode>>& entry_errors,
    const Status& status) {
    const auto error = ScatterFragmentError(status);
    for (size_t i = 0; i < results.size(); ++i) {
        if (results[i].has_value() && !entry_errors[i].has_value()) {
            results[i] = tl::unexpected(error);
        }
    }
}

// Collects the fragments of many ranged entries into a single scatter submit.
//
// One submit per entry would hand the transport one tiny transfer per key per
// layer; batching them lets the transport coalesce every fragment bound for the
// same segment into one transfer, which is what keeps layer-wise sessions at
// full bandwidth.
//
// ScatterTransferRange holds non-owning spans, so the offset/length storage
// lives here and must outlive the submit. Both vectors are reserved to the
// exact fragment count up front so pushes never reallocate under a live span.
class ScatterRangeBuilder {
   public:
    explicit ScatterRangeBuilder(size_t fragment_count)
        : zero_offsets_(fragment_count, 0) {
        remote_offsets_.reserve(fragment_count);
        lengths_.reserve(fragment_count);
        ranges_.reserve(fragment_count);
    }

    // `error_slot` is shared by every fragment of one entry and keeps the first
    // failure. Callbacks run on the waiting thread, so no locking is needed.
    void Add(TransferRequest::OpCode opcode, const std::string& remote_segment,
             uint64_t remote_base, size_t remote_size, const Slice& slice,
             uint64_t remote_offset, std::optional<ErrorCode>* error_slot) {
        const size_t index = remote_offsets_.size();
        remote_offsets_.push_back(static_cast<size_t>(remote_offset));
        lengths_.push_back(slice.size);
        ranges_.push_back(TransferEngine::ScatterTransferRange{
            .opcode = opcode,
            .remote_segment = remote_segment,
            .remote_base_offset = remote_base,
            .remote_size = remote_size,
            .local_buffer = slice.ptr,
            .local_capacity = slice.size,
            .local_offsets = std::span<const size_t>(&zero_offsets_[index], 1),
            .remote_offsets =
                std::span<const size_t>(&remote_offsets_[index], 1),
            .lengths = std::span<const size_t>(&lengths_[index], 1),
            .on_fragment_complete =
                [error_slot](size_t, const Status& status) {
                    if (!status.ok() && !error_slot->has_value()) {
                        *error_slot = ScatterFragmentError(status);
                    }
                },
        });
    }

    void Add(TransferRequest::OpCode opcode,
             const AllocatedBuffer::Descriptor& handle, const Slice& slice,
             uint64_t remote_offset, std::optional<ErrorCode>* error_slot) {
        Add(opcode, handle.transport_endpoint_, handle.buffer_address_,
            static_cast<size_t>(handle.size_), slice, remote_offset,
            error_slot);
    }

    bool empty() const { return ranges_.empty(); }

    const std::vector<TransferEngine::ScatterTransferRange>& ranges() const {
        return ranges_;
    }

   private:
    std::vector<size_t> zero_offsets_;
    std::vector<size_t> remote_offsets_;
    std::vector<size_t> lengths_;
    std::vector<TransferEngine::ScatterTransferRange> ranges_;
};

void CompleteScatterRanges(
    Client& client, ScatterRangeBuilder& builder,
    std::vector<tl::expected<int64_t, ErrorCode>>& results,
    const std::vector<std::optional<ErrorCode>>& entry_errors,
    const char* submit_fail_msg, const char* entry_fail_prefix) {
    if (builder.empty()) {
        return;
    }
    auto operation = client.SubmitScatter(builder.ranges());
    if (!operation) {
        LOG(ERROR) << submit_fail_msg;
        for (auto& result : results) {
            if (result.has_value()) {
                result = tl::unexpected(ErrorCode::TRANSFER_FAIL);
            }
        }
        return;
    }
    (void)operation->wait();
    for (size_t i = 0; i < results.size(); ++i) {
        if (!results[i].has_value() || !entry_errors[i].has_value()) {
            continue;
        }
        LOG(ERROR) << entry_fail_prefix << ", entry=" << i
                   << ", error=" << static_cast<int>(entry_errors[i].value());
        results[i] = tl::unexpected(entry_errors[i].value());
    }
}

struct ReplicaTransferSummary {
    size_t allocated_memory_replicas = 0;
    size_t allocated_nof_replicas = 0;
    size_t allocated_dfs_replicas = 0;
    size_t successful_memory_transfers = 0;
    size_t successful_nof_transfers = 0;
    size_t successful_dfs_transfers = 0;
    size_t failed_memory_transfers = 0;
    size_t failed_nof_transfers = 0;
    size_t failed_dfs_transfers = 0;
    ErrorCode first_error = ErrorCode::OK;
    // Set when the DFS replica's PutEnd/PutRevoke has been handed to the
    // background write task (BUCKET mode). FinalizeBatchPut must then leave the
    // DFS replica alone: sending its own End would publish data that has not
    // been written yet, and a Revoke would fight the task's completion.
    bool dfs_completion_deferred = false;

    void RecordAllocatedReplica(const Replica::Descriptor& replica) {
        if (replica.is_memory_replica()) {
            ++allocated_memory_replicas;
        } else if (replica.is_nof_replica()) {
            ++allocated_nof_replicas;
        } else if (replica.is_dfs_replica()) {
            ++allocated_dfs_replicas;
        }
    }

    void RecordSuccess(ReplicaType replica_type) {
        if (replica_type == ReplicaType::MEMORY) {
            ++successful_memory_transfers;
        } else if (replica_type == ReplicaType::NOF_SSD) {
            ++successful_nof_transfers;
        } else if (replica_type == ReplicaType::DFS) {
            ++successful_dfs_transfers;
        }
    }

    void RecordFailure(ReplicaType replica_type, ErrorCode error) {
        if (replica_type == ReplicaType::MEMORY) {
            ++failed_memory_transfers;
        } else if (replica_type == ReplicaType::NOF_SSD) {
            ++failed_nof_transfers;
        } else if (replica_type == ReplicaType::DFS) {
            ++failed_dfs_transfers;
        }
        if (first_error == ErrorCode::OK) {
            first_error = error;
        }
    }
};

bool NonDfsTransfersSucceeded(const ReplicaTransferSummary& summary) {
    return summary.successful_memory_transfers ==
               summary.allocated_memory_replicas &&
           summary.successful_nof_transfers == summary.allocated_nof_replicas &&
           summary.failed_memory_transfers == 0 &&
           summary.failed_nof_transfers == 0;
}

bool AllAllocatedTransfersSucceeded(const ReplicaTransferSummary& summary) {
    return NonDfsTransfersSucceeded(summary) &&
           summary.successful_dfs_transfers == summary.allocated_dfs_replicas &&
           summary.failed_dfs_transfers == 0;
}

// `allow_missing_memory` accepts a DFS-only object, which the master produces
// when the memory segments are exhausted and the write degrades to its DFS
// replica. It requires every requested DFS replica to be present, so a
// degraded object is only accepted when the fallback actually landed.
bool HasExpectedReplicaAllocation(const ReplicateConfig& config,
                                  const ReplicaTransferSummary& summary,
                                  bool allow_missing_dfs = false,
                                  bool allow_missing_memory = false) {
    if (config.nof_replica_num == 0 && config.dfs_replica_num == 0) {
        return summary.allocated_memory_replicas > 0;
    }
    if (DetermineReplicaWriteMode(config) ==
        ReplicaWriteMode::FLEXIBLE_DUAL_REPLICA) {
        return summary.allocated_memory_replicas +
                   summary.allocated_nof_replicas >
               0;
    }
    if (allow_missing_dfs && config.dfs_replica_num == 1 &&
        summary.allocated_dfs_replicas == 0) {
        return summary.allocated_memory_replicas == config.replica_num &&
               summary.allocated_nof_replicas == config.nof_replica_num;
    }
    if (allow_missing_memory && config.dfs_replica_num == 1 &&
        summary.allocated_memory_replicas == 0) {
        return summary.allocated_nof_replicas == config.nof_replica_num &&
               summary.allocated_dfs_replicas == config.dfs_replica_num;
    }
    return summary.allocated_memory_replicas == config.replica_num &&
           summary.allocated_nof_replicas == config.nof_replica_num &&
           summary.allocated_dfs_replicas == config.dfs_replica_num;
}

std::optional<ErrorCode> ValidatePreferSameNodeWriteConfig(
    const ReplicateConfig& config) {
    if (config.nof_replica_num > 0) {
        LOG(ERROR) << "prefer_alloc_in_same_node is not supported with "
                      "NoF replicas";
        return ErrorCode::INVALID_PARAMS;
    }
    if (config.replica_num != 1) {
        LOG(ERROR) << "prefer_alloc_in_same_node is not supported with "
                      "replica_num != 1";
        return ErrorCode::INVALID_PARAMS;
    }

    return std::nullopt;
}

// success describes whether the overall put should succeed. Reliable modes
// require all allocated replicas to complete. Flexible dual-replica mode only
// requires one replica type to succeed, so success may be true while
// revoke_type is also set for the failed side.
struct FinalizeDecision {
    std::optional<ReplicaType> end_type;
    std::optional<ReplicaType> revoke_type;
    bool success = false;
    ErrorCode error = ErrorCode::OK;
};

FinalizeDecision DetermineFinalizeDecision(
    const ReplicateConfig& config, const ReplicaTransferSummary& summary,
    bool allow_missing_dfs = false, bool allow_memory_only_fallback = false,
    bool allow_missing_memory = false) {
    const auto write_mode = DetermineReplicaWriteMode(config);
    const bool allocation_satisfied = HasExpectedReplicaAllocation(
        config, summary, allow_missing_dfs, allow_missing_memory);

    const bool dfs_deferred = summary.dfs_completion_deferred;
    if (dfs_deferred && summary.allocated_memory_replicas > 0 &&
        summary.allocated_nof_replicas > 0) {
        LOG(ERROR) << "Deferred DFS completion combined with both MEMORY and "
                      "NoF replicas is not supported";
    }
    // Preserve a completed local tier when an allocated DFS write fails on any
    // backend. Missing DFS allocation is degradable only for callers that
    // explicitly enable the bucket-mode memory-only fallback. A local tier
    // must actually exist for this to mean anything: on a DFS-only object
    // there is nothing to preserve, and reporting success would publish
    // nothing at all.
    const bool has_local_tier = summary.allocated_memory_replicas > 0 ||
                                summary.allocated_nof_replicas > 0;
    const bool best_effort_dfs_failure =
        allow_missing_dfs && config.dfs_replica_num == 1 && !dfs_deferred &&
        has_local_tier && NonDfsTransfersSucceeded(summary) &&
        ((allow_memory_only_fallback &&
          summary.allocated_dfs_replicas == 0) ||
         (summary.allocated_dfs_replicas == 1 &&
          summary.successful_dfs_transfers == 0 &&
          summary.failed_dfs_transfers > 0));
    // Return the replica type(s) owned by this finalize call whose transfers
    // succeeded. Deferred DFS completion stays owned by the background task.
    const auto successful_type = [&]() -> std::optional<ReplicaType> {
        const bool memory_succeeded =
            summary.allocated_memory_replicas > 0 &&
            summary.successful_memory_transfers ==
                summary.allocated_memory_replicas &&
            summary.failed_memory_transfers == 0;
        const bool nof_succeeded =
            summary.allocated_nof_replicas > 0 &&
            summary.successful_nof_transfers == summary.allocated_nof_replicas &&
            summary.failed_nof_transfers == 0;
        const bool dfs_succeeded =
            !dfs_deferred && summary.allocated_dfs_replicas > 0 &&
            summary.successful_dfs_transfers == summary.allocated_dfs_replicas &&
            summary.failed_dfs_transfers == 0;
        const size_t successful_types = static_cast<size_t>(memory_succeeded) +
                                        static_cast<size_t>(nof_succeeded) +
                                        static_cast<size_t>(dfs_succeeded);
        if (successful_types == 0) return std::nullopt;
        if (successful_types > 1) return ReplicaType::ALL;
        if (memory_succeeded) return ReplicaType::MEMORY;
        if (nof_succeeded) return ReplicaType::NOF_SSD;
        return ReplicaType::DFS;
    };

    // Return the replica type(s) still owned by this finalize call whose
    // transfers failed. A deferred DFS replica is excluded because the
    // background task owns its eventual End/Revoke.
    const auto failed_type = [&]() -> std::optional<ReplicaType> {
        const bool memory_failed =
            summary.allocated_memory_replicas > 0 &&
            summary.successful_memory_transfers <
                summary.allocated_memory_replicas;
        const bool nof_failed =
            summary.allocated_nof_replicas > 0 &&
            summary.successful_nof_transfers < summary.allocated_nof_replicas;
        const bool dfs_failed =
            !dfs_deferred && summary.allocated_dfs_replicas > 0 &&
            summary.successful_dfs_transfers < summary.allocated_dfs_replicas;
        const size_t failed_types = static_cast<size_t>(memory_failed) +
                                    static_cast<size_t>(nof_failed) +
                                    static_cast<size_t>(dfs_failed);
        if (failed_types == 0) return std::nullopt;
        if (failed_types > 1) return ReplicaType::ALL;
        if (memory_failed) return ReplicaType::MEMORY;
        if (nof_failed) return ReplicaType::NOF_SSD;
        return ReplicaType::DFS;
    };

    if (write_mode != ReplicaWriteMode::FLEXIBLE_DUAL_REPLICA) {
        const bool all_transfers_succeeded =
            AllAllocatedTransfersSucceeded(summary);
        if (allocation_satisfied && all_transfers_succeeded) {
            return {.end_type = successful_type(),
                    .revoke_type = std::nullopt,
                    .success = true,
                    .error = ErrorCode::OK};
        }
        if (best_effort_dfs_failure) {
            return {.end_type = successful_type(),
                    .revoke_type = failed_type(),
                    .success = true,
                    .error = ErrorCode::OK};
        }
        if (!dfs_deferred) {
            return {.end_type = std::nullopt,
                    .revoke_type = ReplicaType::ALL,
                    .success = false,
                    .error = allocation_satisfied
                                 ? (summary.first_error == ErrorCode::OK
                                        ? ErrorCode::TRANSFER_FAIL
                                        : summary.first_error)
                                 : ErrorCode::NO_AVAILABLE_HANDLE};
        }
        return {.end_type = successful_type(),
                .revoke_type = failed_type(),
                .success = false,
                .error = allocation_satisfied
                             ? (summary.first_error == ErrorCode::OK
                                    ? ErrorCode::TRANSFER_FAIL
                                    : summary.first_error)
                             : ErrorCode::NO_AVAILABLE_HANDLE};
    }

    const bool memory_succeeded = summary.successful_memory_transfers > 0;
    const bool nof_succeeded = summary.successful_nof_transfers > 0;

    if (memory_succeeded && nof_succeeded) {
        return {.end_type = successful_type(),
                .revoke_type = std::nullopt,
                .success = true,
                .error = ErrorCode::OK};
    }
    if (memory_succeeded) {
        return {.end_type = ReplicaType::MEMORY,
                .revoke_type = ReplicaType::NOF_SSD,
                .success = true,
                .error = ErrorCode::OK};
    }
    if (nof_succeeded) {
        return {.end_type = ReplicaType::NOF_SSD,
                .revoke_type = ReplicaType::MEMORY,
                .success = true,
                .error = ErrorCode::OK};
    }

    return {.end_type = successful_type(),
            .revoke_type = failed_type(),
            .success = false,
            .error = summary.first_error == ErrorCode::OK
                         ? ErrorCode::NO_AVAILABLE_HANDLE
                         : summary.first_error};
}

}  // namespace

[[nodiscard]] size_t CalculateSliceSize(const std::vector<Slice>& slices) {
    size_t slice_size = 0;
    for (const auto& slice : slices) {
        slice_size += slice.size;
    }
    return slice_size;
}

[[nodiscard]] size_t CalculateSliceSize(std::span<const Slice> slices) {
    size_t slice_size = 0;
    for (const auto& slice : slices) {
        slice_size += slice.size;
    }
    return slice_size;
}

DfsOptions::DfsOptions() {
    const FileStorageConfig defaults;
    storage_backend_type = defaults.storage_backend_type;
    local_buffer_size = defaults.local_buffer_size;
    unified_buffer_size = defaults.unified_buffer_size;
    dfs_read_arena_wait_ms = defaults.dfs_read_arena_wait_ms;
    read_chunk_size = defaults.read_chunk_size;
    write_chunk_size = defaults.write_chunk_size;
    prefetch_capacity_ratio = defaults.prefetch_capacity_ratio;
    read_protection_chunks = defaults.read_protection_chunks;
    write_protection_chunks = defaults.write_protection_chunks;
}

FileStorageConfig DfsOptions::BuildFileStorageConfig(
    FileStorageConfig config) const {
    config.local_buffer_size = local_buffer_size;
    config.unified_buffer_size = unified_buffer_size;
    config.dfs_read_arena_wait_ms = dfs_read_arena_wait_ms;
    config.read_chunk_size = read_chunk_size;
    config.write_chunk_size = write_chunk_size;
    config.prefetch_capacity_ratio = prefetch_capacity_ratio;
    config.read_protection_chunks = read_protection_chunks;
    config.write_protection_chunks = write_protection_chunks;
    config.storage_backend_type = storage_backend_type;
    config.distributed_storage_config.reset();
    if (storage_backend_type == StorageBackendType::kDistributed) {
        config.distributed_storage_config = distributed_storage_config;
        config.distributed_storage_config->batch_timeout_fixed_ms =
            dfs_batch_timeout_fixed_ms;
    }
    return config;
}

DfsOptions DfsOptions::FromEnvironment(const FileStorageConfig& config) {
    DfsOptions options;
    options.force_dfs_one_replica =
        DistributedStorageConfig::IsReplicaEnabledFromEnvironment();
    options.dfs_batch_put_timeout_ms =
        Environ::ReadOr(DistributedStorageEnvironmentVariables::
                            MOONCAKE_DFS_BATCH_PUT_TIMEOUT_MS,
                        options.dfs_batch_put_timeout_ms);
    options.dfs_write_arena_wait_ms = std::max<int64_t>(
        Environ::ReadOr(
            FileStorageEnvironmentVariables::MC_STORE_DFS_WRITE_ARENA_WAIT_MS,
            options.dfs_write_arena_wait_ms),
        0);
    options.dfs_pinned_pool_bytes = Environ::ReadOr(
        DistributedStorageEnvironmentVariables::MC_STORE_DFS_PINNED_POOL_BYTES,
        options.dfs_pinned_pool_bytes);
    const auto threads = Environ::Read(
        FileStorageEnvironmentVariables::MC_STORE_DFS_WRITE_THREADS);
    if (threads && *threads > 0) options.dfs_write_threads = *threads;

    constexpr EnvironmentVariable<size_t> streams_option{
        "MC_STORE_DFS_H2D_STREAMS"};
    const auto streams = Environ::Read(streams_option);
    if (streams && (*streams == 1 || *streams == 2 || *streams == 4)) {
        options.dfs_h2d_streams = *streams;
    }
    options.storage_backend_type = config.storage_backend_type;
    options.local_buffer_size = config.local_buffer_size;
    options.unified_buffer_size = config.unified_buffer_size;
    options.dfs_read_arena_wait_ms = config.dfs_read_arena_wait_ms;
    options.read_chunk_size = config.read_chunk_size;
    options.write_chunk_size = config.write_chunk_size;
    options.prefetch_capacity_ratio = config.prefetch_capacity_ratio;
    options.read_protection_chunks = config.read_protection_chunks;
    options.write_protection_chunks = config.write_protection_chunks;
    // Capture legacy defaults once; Client resolves Master-owned fields
    // separately after connecting.
    options.distributed_storage_config =
        DistributedStorageConfig::FromEnvironment();
    options.dfs_batch_timeout_fixed_ms =
        options.distributed_storage_config.batch_timeout_fixed_ms;
    return options;
}

bool DfsOptions::Validate(bool validate_storage_resources) const {
    switch (storage_backend_type) {
        case StorageBackendType::kFilePerKey:
        case StorageBackendType::kBucket:
        case StorageBackendType::kOffsetAllocator:
        case StorageBackendType::kDistributed:
        case StorageBackendType::kNvmeKv:
            break;
        default:
            LOG(ERROR)
                << "Invalid storage_backend_type for Client initialization";
            return false;
    }
    if (dfs_write_arena_wait_ms < 0 || dfs_write_threads == 0 ||
        (dfs_h2d_streams != 1 && dfs_h2d_streams != 2 &&
         dfs_h2d_streams != 4)) {
        LOG(ERROR) << "Invalid Client DFS execution options: "
                      "dfs_write_arena_wait_ms must be >= 0, "
                      "dfs_write_threads must be > 0, "
                      "dfs_h2d_streams must be 1, 2 or 4";
        return false;
    }
    if (write_chunk_size <= 0) return false;
    if (!std::isfinite(prefetch_capacity_ratio) ||
        prefetch_capacity_ratio < 0.0 || prefetch_capacity_ratio > 1.0) {
        LOG(ERROR) << "Invalid Client DFS prefetch capacity ratio: "
                   << prefetch_capacity_ratio;
        return false;
    }
    if (read_protection_chunks < 1 || write_protection_chunks < 1) {
        LOG(ERROR) << "Invalid Client DFS buffer protection chunks: "
                      "read="
                   << read_protection_chunks
                   << ", write=" << write_protection_chunks;
        return false;
    }
    if (!validate_storage_resources) return true;
    if (local_buffer_size <= 0 || read_chunk_size <= 0 ||
        dfs_read_arena_wait_ms < 0 || unified_buffer_size < 0) {
        LOG(ERROR) << "Invalid Client DFS buffer or chunk options";
        return false;
    }
    return true;
}

Client::Client(const std::string& local_hostname,
               const std::string& metadata_connstring,
               const std::string& protocol,
               const std::map<std::string, std::string>& labels,
               const std::string& tenant_id)
    : Client(local_hostname, metadata_connstring, protocol, labels, tenant_id,
             DfsOptions::FromEnvironment()) {}

Client::Client(const std::string& local_hostname,
               const std::string& metadata_connstring,
               const std::string& protocol,
               const std::map<std::string, std::string>& labels,
               const std::string& tenant_id, const DfsOptions& options,
               const ClientOptions& client_options)
    : Client(local_hostname, metadata_connstring, protocol, labels, tenant_id,
             options, client_options, false) {}

Client::Client(const std::string& local_hostname,
               const std::string& metadata_connstring,
               const std::string& protocol,
               const std::map<std::string, std::string>& labels,
               const std::string& tenant_id, const DfsOptions& options,
               const ClientOptions& client_options, bool l4_only)
    : client_id_(generate_uuid()),
      metrics_(ClientMetric::Create(merge_labels(labels))),
      master_client_(client_id_,
                     metrics_ ? &metrics_->master_client_metric : nullptr,
                     tenant_id),
      local_hostname_(local_hostname),
      host_id_(
          ClientHostIdentityConfig::FromEnvironment(local_hostname).host_id),
      metadata_connstring_(metadata_connstring),
      protocol_(protocol),
      object_checksum_enabled_(
          ClientObjectChecksumConfig::IsEnabledAtFirstUse()),
      l4_only_(l4_only),
      dfs_batch_put_timeout_ms_(options.dfs_batch_put_timeout_ms),
      dfs_batch_timeout_fixed_ms_(options.dfs_batch_timeout_fixed_ms),
      dfs_write_arena_wait_(options.dfs_write_arena_wait_ms),
      dfs_write_chunk_size_(options.write_chunk_size),
      dfs_write_alignment_(kDefaultDfsAlignment),
      pinned_buffer_pool_(
          std::make_shared<PinnedBufferPool>(options.dfs_pinned_pool_bytes)),
      write_thread_pool_(options.dfs_write_threads),
      client_options_(client_options),
      dfs_options_(options),
      task_thread_pool_(l4_only ? 0 : 4),
      task_running_(!l4_only) {
    if (!options.Validate(false)) {
        throw std::invalid_argument("Invalid Client DFS execution options");
    }
    if (l4_only && !client_options.moonindex) {
        throw std::invalid_argument("L4-only mode requires MoonIndex");
    }
    metadata_client_ = StoreMetadataClient::Create(*this, client_options);
    LOG(INFO) << "client_id=" << client_id_;
    if (!host_id_.empty()) {
        LOG(INFO) << "client_id=" << client_id_ << ", host_id=" << host_id_;
    }
    if (object_checksum_enabled_) {
        LOG(INFO) << "Object checksum validation is enabled";
    }
    LOG(INFO) << "DFS BatchPut timeout baseline: "
              << dfs_batch_put_timeout_ms_ << " ms, fixed budget: "
              << dfs_batch_timeout_fixed_ms_.load(std::memory_order_relaxed)
              << " ms (0 baseline disables)";

    LOG(INFO) << "DFS write buffer, chunk_size=" << dfs_write_chunk_size_;

    if (metrics_) {
        if (metrics_->GetReportingInterval() > 0) {
            LOG(INFO) << "Client metrics enabled with reporting thread started "
                         "(interval: "
                      << metrics_->GetReportingInterval() << "s)";
        } else {
            LOG(INFO)
                << "Client metrics enabled but reporting disabled (interval=0)";
        }
    } else {
        LOG(INFO) << "Client metrics disabled (set MC_STORE_CLIENT_METRIC=1 to "
                     "enable)";
    }
}

void Client::StopMissingReports() { metadata_client_->StopMissingReports(); }

bool Client::MoonIndexReady() const { return metadata_client_->Ready(); }

Client::~Client() {
    StopMissingReports();
    StopDfsWritesAndBufferLogging();

    // The I/O observer holds the metric by value, not `this`, so a late
    // observation from a detached timed-out read is safe after this point and
    // needs no detach here. Clearing it would instead race with those reads.

    task_poll_running_ = false;
    if (task_poll_thread_.joinable()) {
        task_poll_thread_.join();
    }

    storage_heartbeat_running_ = false;
    if (storage_heartbeat_thread_.joinable()) {
        storage_heartbeat_thread_.join();
    }

    leader_monitor_running_ = false;
    if (leader_monitor_thread_.joinable()) {
        leader_monitor_thread_.join();
    }

    {
        std::lock_guard<std::mutex> lock(graceful_unmount_timer_mutex_);
        graceful_unmount_timer_stopping_ = true;
    }
    graceful_unmount_timer_cv_.notify_all();

    // Stop queued timer/task callbacks before tearing down segment state.
    task_running_ = false;
    task_thread_pool_.stop();

    // Make copies to avoid modifying while iterating
    std::vector<Segment> mounted_segments_copy;
    std::vector<Segment> gracefully_unmounting_segments_copy;
    std::vector<std::pair<UUID, std::function<void(const UUID&)>>>
        graceful_cleanup_callbacks;
    {
        std::lock_guard<std::mutex> lock(mounted_segments_mutex_);
        mounted_segments_copy.reserve(mounted_segments_.size());
        for (auto& entry : mounted_segments_) {
            mounted_segments_copy.emplace_back(entry.second);
        }
        for (auto& entry : gracefully_unmounting_segments_) {
            gracefully_unmounting_segments_copy.emplace_back(entry.second);
        }
        graceful_cleanup_callbacks.reserve(
            graceful_unmount_cleanup_callbacks_.size());
        for (auto& entry : graceful_unmount_cleanup_callbacks_) {
            graceful_cleanup_callbacks.emplace_back(entry.first,
                                                    std::move(entry.second));
        }
        graceful_unmount_cleanup_callbacks_.clear();
    }

    // Unmount mounted segments: notify master + local cleanup
    for (auto& segment : mounted_segments_copy) {
        auto result =
            UnmountSegment(reinterpret_cast<void*>(segment.base), segment.size);
        if (!result) {
            LOG(ERROR) << "Failed to unmount segment in destructor: "
                       << toString(result.error());
        }
    }

    // Unregister gracefully unmounting segments: master already has timer
    for (auto& segment : gracefully_unmounting_segments_copy) {
        int rc = transfer_engine_->unregisterLocalMemory(
            reinterpret_cast<void*>(segment.base));
        if (rc != 0 && rc != ERR_ADDRESS_NOT_REGISTERED) {
            LOG(ERROR) << "Failed to unregister transfer buffer in destructor: "
                       << rc;
        }
    }

    // Clear any remaining segments
    {
        std::lock_guard<std::mutex> lock(mounted_segments_mutex_);
        mounted_segments_.clear();
        gracefully_unmounting_segments_.clear();
    }

    for (auto& entry : graceful_cleanup_callbacks) {
        if (entry.second) {
            entry.second(entry.first);
        }
    }

    // Stop hot cache handler before unregistering/freeing its backing memory.
    hot_cache_handler_.reset();
    UnregisterLocalHotCacheMemory();
    hot_cache_.reset();
}

ReplicateConfig Client::AttachConfig(const ReplicateConfig& config) const {
    ReplicateConfig client_cfg = config;
    if (dfs_storage_backend_ && dfs_storage_backend_->UsesKvcs()) {
        // KVCS is represented by one Mooncake DFS descriptor. The adapter
        // independently handles target placement and provider replicas, so a
        // Mooncake replica count greater than one must not create a policy the
        // single target descriptor cannot satisfy.
        client_cfg.dfs_replica_num = 1;
    }
    if (!host_id_.empty()) {
        client_cfg.host_id = host_id_;
    }
    if (!DfsWriteAllowed()) {
        client_cfg.dfs_replica_num = 0;
    } else if (dfs_options_.force_dfs_one_replica) {
        client_cfg.dfs_replica_num = 1;
    }
    // Declare that this client can consume a DFS-only topology. The bit
    // describes the client, not the master: it says the client understands a
    // result with no MEMORY replica and can finalize such a write with the
    // generation-fenced completion. Whether a write may actually degrade is
    // decided by the master from its own live state, so a connection made
    // while DFS was disabled does not freeze this client into the strict
    // behaviour after DFS comes back.
    client_cfg.supports_dfs_only_fallback = true;
    return client_cfg;
}

// Validate the Master-owned DFS identity and layout before applying it to this
// Client's local options.
static bool ValidateMasterDfsConfig(const DfsConfig& master_dfs_config) {
    if (master_dfs_config.fsdir.empty() ||
        !std::filesystem::path(master_dfs_config.fsdir).is_absolute()) {
        LOG(ERROR) << "Invalid Master DFS fsdir: " << master_dfs_config.fsdir;
        return false;
    }
    if (master_dfs_config.root_identity.empty() ||
        master_dfs_config.root_identity.size() > kMaxDfsRootIdentitySize) {
        LOG(ERROR) << "Invalid Master DFS root_identity length: "
                   << master_dfs_config.root_identity.size();
        return false;
    }
    if (master_dfs_config.fs_adapter_type != "posix" &&
        master_dfs_config.fs_adapter_type != "hf3fs") {
        LOG(ERROR) << "Unsupported Master DFS fs_adapter_type: "
                   << master_dfs_config.fs_adapter_type
                   << " (expected posix or hf3fs)";
        return false;
    }
    if (master_dfs_config.allocator_type != DfsAllocatorType::BUCKET) {
        LOG(ERROR) << "Unsupported Master DFS allocator_type: "
                   << ToString(master_dfs_config.allocator_type)
                   << " (expected bucket)";
        return false;
    }
    return true;
}

bool Client::ApplyMasterDfsConfig(const DfsConfig& master_dfs_config) {
    if (!ValidateMasterDfsConfig(master_dfs_config)) return false;

    const bool has_local_mount_mapping =
        !dfs_options_.descriptor_root_dir.empty();
    if (has_local_mount_mapping) {
        if (dfs_options_.descriptor_root_dir != master_dfs_config.fsdir ||
            dfs_options_.distributed_storage_config.fsdir.empty() ||
            !std::filesystem::path(
                 dfs_options_.distributed_storage_config.fsdir)
                 .is_absolute()) {
            LOG(ERROR) << "DFS local mount mapping must identify the Master "
                          "root and an absolute local path";
            return false;
        }
    }

    // Preserve local execution settings while replacing Master-owned fields.
    auto merged_storage = dfs_options_.distributed_storage_config;
    merged_storage.fsdir = has_local_mount_mapping
                               ? dfs_options_.distributed_storage_config.fsdir
                               : master_dfs_config.fsdir;
    merged_storage.fs_adapter_type = master_dfs_config.fs_adapter_type;
    merged_storage.allocator_type = master_dfs_config.allocator_type;
    merged_storage.allocator_type_valid = true;
    merged_storage.alignment = master_dfs_config.alignment;
    merged_storage.bucket_capacity = master_dfs_config.bucket_capacity;
    merged_storage.max_bucket_count = master_dfs_config.max_bucket_count;
    merged_storage.single_tenant = master_dfs_config.single_tenant;
    merged_storage.batch_timeout_fixed_ms =
        dfs_options_.dfs_batch_timeout_fixed_ms;
    if (!merged_storage.Validate()) {
        LOG(ERROR) << "Invalid Master DFS layout or local execution options";
        return false;
    }
    effective_dfs_config_ = EffectiveDfsConfig{std::move(merged_storage),
                                               master_dfs_config.root_identity,
                                               master_dfs_config.fsdir};
    dfs_write_alignment_ =
        effective_dfs_config_->distributed_storage_config.alignment;
    return true;
}

FileStorageConfig Client::BuildFileStorageConfig(FileStorageConfig base) const {
    auto config = dfs_options_.BuildFileStorageConfig(std::move(base));
    if (effective_dfs_config_) {
        config.storage_backend_type = StorageBackendType::kDistributed;
        config.distributed_storage_config =
            effective_dfs_config_->distributed_storage_config;
    }
    return config;
}

std::optional<SegmentLocality> Client::DiscoverSegmentLocality(
    const Topology& topology, const std::string& location) {
    if (!location.starts_with("cpu:")) return std::nullopt;
    int32_t node = -1;
    const auto value = std::string_view(location).substr(4);
    const auto [end, error] =
        std::from_chars(value.data(), value.data() + value.size(), node);
    if (error != std::errc{} || end != value.data() + value.size() || node < 0)
        return std::nullopt;
    const auto matrix = topology.getMatrix();
    const auto entry = matrix.find(location);
    return SegmentLocality{node, entry == matrix.end()
                                     ? std::vector<std::string>{}
                                     : entry->second.preferred_hca};
}

Client::HcaAffinity Client::MakeHcaAffinity(
    const Topology& topology, std::vector<SegmentBufferInfo> buffers) {
    auto matrix = topology.getMatrix();
    for (auto& [location, entry] : matrix) {
        auto& hcas = entry.preferred_hca;
        std::sort(hcas.begin(), hcas.end());
        hcas.erase(std::unique(hcas.begin(), hcas.end()), hcas.end());
    }
    return
        [matrix = std::move(matrix), buffers = std::move(buffers)](
            std::span<const Slice> slices) -> const std::vector<std::string>& {
            static const std::vector<std::string> empty;
            const std::vector<std::string>* common = nullptr;
            for (const auto& slice : slices) {
                if (slice.size == 0) continue;
                if (!slice.ptr) return empty;
                const auto address = reinterpret_cast<uintptr_t>(slice.ptr);
                std::string location;
                for (const auto& buffer : buffers) {
                    if (address < buffer.addr) continue;
                    const auto offset = address - buffer.addr;
                    if (offset >= buffer.length ||
                        slice.size > buffer.length - offset)
                        continue;
                    location = buffer.location;
                    SegmentsLocationInfo segments;
                    if (parseSegmentsLocation(location, segments)) {
                        location = resolveSegmentsLocation(
                            segments, buffer.length, offset);
                        if (location !=
                            resolveSegmentsLocation(segments, buffer.length,
                                                    offset + slice.size - 1))
                            return empty;
                    }
                    break;
                }
                const auto entry = matrix.find(location);
                if (entry == matrix.end() ||
                    entry->second.preferred_hca.empty())
                    return empty;
                if (!common)
                    common = &entry->second.preferred_hca;
                else if (*common != entry->second.preferred_hca)
                    return empty;
            }
            return common ? *common : empty;
        };
}

Client::HcaAffinity Client::MakeHcaAffinity() const {
    if (protocol_ != "rdma" || !StoreHcaAffinityEnabled() || !transfer_engine_)
        return {};
    const auto topology = transfer_engine_->getLocalTopology();
    std::vector<SegmentBufferInfo> buffers;
    if (!topology ||
        transfer_engine_->getSegmentBuffers(LOCAL_SEGMENT_ID, buffers) != 0)
        return {};
    return MakeHcaAffinity(*topology, std::move(buffers));
}

void Client::AttachHcaAffinity(ReplicateConfig& config,
                               const std::vector<Slice>& slices) const {
    if (config.preferred_hca_names) return;
    if (auto infer = MakeHcaAffinity()) {
        auto hcas = infer(slices);
        if (!hcas.empty()) config.preferred_hca_names = std::move(hcas);
    }
}

ErrorCode Client::ReadReplicaSelector::operator()(
    const std::vector<Replica::Descriptor>& replicas,
    std::span<const Slice> destinations, Replica::Descriptor& result) {
    // No topology copies, registration lookups or callback allocations for
    // disabled affinity, non-RDMA clients or single-copy reads.
    if (!StoreHcaAffinityEnabled() || client_->protocol_ != "rdma" ||
        replicas.size() <= 1) {
        return client_->FindFirstCompleteReplica(replicas, result);
    }
    if (!initialized_) {
        initialized_ = true;
        if (auto infer = client_->MakeHcaAffinity()) {
            context_ = std::make_unique<Context>(std::move(infer),
                                                 client_->GetLocalEndpoints());
        }
    }
    if (!context_) return client_->FindFirstCompleteReplica(replicas, result);
    const auto& hcas = context_->infer(destinations);
    if (hcas.empty())
        return client_->FindFirstCompleteReplica(replicas, result);
    const auto* selected =
        SelectBestReplica(replicas, context_->endpoints, hcas);
    if (!selected) return ErrorCode::INVALID_REPLICA;
    result = *selected;
    return ErrorCode::OK;
}

static std::vector<std::string> ParseDeviceNames(std::string_view value) {
    std::vector<std::string> devices;
    boost::split(devices, std::string(value), boost::is_any_of(","),
                 boost::token_compress_on);
    for (auto& device : devices) {
        device = std::string(TrimAsciiWhitespace(device));
    }
    return devices;
}

tl::expected<std::optional<ha::HABackendSpec>, ErrorCode> ParseHABackendSpec(
    const std::string& master_server_entry) {
    const auto delimiter_pos = master_server_entry.find("://");
    if (delimiter_pos == std::string::npos) {
        return std::optional<ha::HABackendSpec>{std::nullopt};
    }

    auto backend_type =
        ha::ParseHABackendType(master_server_entry.substr(0, delimiter_pos));
    if (!backend_type.has_value()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    auto availability = ha::ValidateHABackendAvailability(backend_type.value());
    if (availability != ErrorCode::OK) {
        return tl::make_unexpected(availability);
    }

    return std::optional<ha::HABackendSpec>{ha::HABackendSpec{
        .type = backend_type.value(),
        .connstring = master_server_entry.substr(delimiter_pos + 3),
        .cluster_namespace = "",
    }};
}

tl::expected<void, ErrorCode> CheckRegisterMemoryParams(
    const void* addr, size_t length, const std::string& protocol) {
    if (addr == nullptr) {
        LOG(ERROR) << "addr is nullptr";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (length == 0) {
        LOG(ERROR) << "length is 0";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (auto limit = GetTransportRegistrationLimit(protocol);
        limit.has_value() && length > *limit) {
        LOG(ERROR) << "length " << length << " exceeds registration limit "
                   << *limit << " for protocol " << protocol;
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    return {};
}

ErrorCode Client::ConnectToMaster(const std::string& master_server_entry) {
    auto ha_backend_spec = ParseHABackendSpec(master_server_entry);
    if (!ha_backend_spec) {
        LOG(ERROR) << "Invalid HA backend entry: " << master_server_entry;
        return ha_backend_spec.error();
    }

    if (ha_backend_spec.value().has_value()) {
        auto coordinator =
            ha::CreateLeaderCoordinator(ha_backend_spec.value().value());
        if (!coordinator) {
            LOG(ERROR) << "Failed to create HA backend coordinator: "
                       << toString(coordinator.error());
            return coordinator.error();
        }

        auto master_view = ha::ReadCurrentViewOrWaitForReady(
            *coordinator.value(), kInitialLeaderReadyTimeout);
        if (!master_view) {
            LOG(ERROR) << "Failed to discover a ready master view: "
                       << toString(master_view.error());
            return master_view.error();
        }
        if (!master_view->has_value()) {
            // An absent ready view can mean either no elected leader or an
            // elected leader whose endpoint is still hidden during recovery.
            LOG(ERROR) << "No master became ready within "
                       << kInitialLeaderReadyTimeout.count() << " seconds";
            return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
        }

        auto err = SwitchLeader(master_view->value());
        if (err != ErrorCode::OK) {
            LOG(ERROR) << "Failed to connect to master";
            return err;
        }

        leader_coordinator_ = std::move(coordinator.value());
        direct_master_address_.clear();
        if (!leader_monitor_running_.exchange(true)) {
            leader_monitor_thread_ =
                std::thread([this]() { this->LeaderMonitorThreadMain(); });
        }
        return ErrorCode::OK;
    } else {
        auto err = ConnectMasterEndpoint(master_server_entry);
        if (err != ErrorCode::OK) {
            return err;
        }
        direct_master_address_ = master_server_entry;
        {
            std::lock_guard<std::mutex> lock(leader_switch_mutex_);
            current_master_view_.reset();
        }
        last_ping_success_.store(true);
        return ErrorCode::OK;
    }
}

void Client::EnterHaRuntimeMode() {
    if (!leader_coordinator_) {
        return;
    }

    master_client_.EnableHaConnectionPolicy();
}

ErrorCode Client::ConnectMasterEndpoint(const std::string& address) {
    if (!metrics_) return master_client_.Connect(address);

    return metrics_->master_heartbeat_metric.ObserveConnect(
        [this, &address] { return master_client_.Connect(address); });
}

ErrorCode Client::SwitchLeader(const ha::MasterView& target_view) {
    std::lock_guard<std::mutex> lock(leader_switch_mutex_);

    if (current_master_view_.has_value()) {
        const auto& current_view = current_master_view_.value();
        if (target_view.view_version < current_view.view_version) {
            return ErrorCode::OK;
        }

        if (target_view.view_version == current_view.view_version &&
            target_view.leader_address == current_view.leader_address &&
            last_ping_success_.load()) {
            return ErrorCode::OK;
        }
    }

    auto err = ConnectMasterEndpoint(target_view.leader_address);
    if (err != ErrorCode::OK) {
        last_ping_success_.store(false);
        return err;
    }

    current_master_view_ = target_view;
    last_ping_success_.store(true);
    return ErrorCode::OK;
}

void Client::LeaderMonitorThreadMain() {
    // WaitForViewChange now blocks on a backend watch and returns as soon as
    // leadership actually changes, so this timeout no longer drives polling
    // cadence -- it is only a periodic re-sync safety net that re-reads the
    // current view in case a watch event was missed (e.g. a connection blip).
    // Keeping it long (30s instead of 1s) collapses steady-state backend load
    // from ~1 read/sec/client to ~1 read/30s/client without affecting failover
    // responsiveness, which is driven by the watch.
    constexpr auto kViewChangeTimeout = std::chrono::milliseconds(30000);
    constexpr auto kErrorRetryInterval = std::chrono::milliseconds(1000);

    while (leader_monitor_running_.load()) {
        std::optional<ViewVersionId> known_version;
        {
            std::lock_guard<std::mutex> lock(leader_switch_mutex_);
            if (current_master_view_.has_value()) {
                known_version = current_master_view_->view_version;
            }
        }

        auto view_change = leader_coordinator_->WaitForViewChange(
            known_version, kViewChangeTimeout);
        if (!view_change) {
            LOG(WARNING) << "Failed to wait for leader view change: "
                         << toString(view_change.error());
            std::this_thread::sleep_for(kErrorRetryInterval);
            continue;
        }

        if (!view_change->changed || !view_change->current_view.has_value()) {
            // A warming leader owns master_view without exposing a routable
            // endpoint. Acknowledge the empty observation so the next wait
            // blocks on the ready-value update instead of spinning on the old
            // view version.
            if (view_change->changed &&
                !view_change->current_view.has_value()) {
                std::lock_guard<std::mutex> lock(leader_switch_mutex_);
                // Do not let a stale empty watch result erase a newer view
                // installed concurrently by the heartbeat recovery path.
                const bool still_on_observed_view =
                    known_version.has_value()
                        ? current_master_view_.has_value() &&
                              current_master_view_->view_version ==
                                  known_version.value()
                        : !current_master_view_.has_value();
                if (still_on_observed_view) {
                    current_master_view_.reset();
                }
            }
            continue;
        }

        auto err = SwitchLeader(view_change->current_view.value());
        if (err != ErrorCode::OK) {
            LOG(WARNING) << "Failed to switch to leader "
                         << view_change->current_view->leader_address << ": "
                         << toString(err);
            std::this_thread::sleep_for(kErrorRetryInterval);
        }
    }
}

void Client::EnsureStorageControlPlaneStarted() {
    if (!storage_heartbeat_running_.exchange(true)) {
        storage_heartbeat_thread_ =
            std::thread([this]() { this->StorageHeartbeatThreadMain(); });
    }

    if (!task_poll_running_.exchange(true)) {
        task_poll_thread_ =
            std::thread([this]() { this->TaskPollThreadMain(); });
    }
}

ErrorCode Client::InitTransferEngine(
    const std::string& local_hostname, const std::string& metadata_connstring,
    const std::string& protocol,
    const std::optional<std::string>& device_names) {
    return InitTransferEngine(local_hostname, metadata_connstring, protocol,
                              device_names, "");
}

ErrorCode Client::InitTransferEngine(
    const std::string& local_hostname, const std::string& metadata_connstring,
    const std::string& protocol, const std::optional<std::string>& device_names,
    const std::string& metadata_cluster_id) {
    // TEs created through the Store entry (Client::Create ->
    // InitTransferEngine) are tagged so ascend_direct can resolve a per-role
    // link config (e.g. Store=RoCE/D2H, P2P=HCCS/D2D). The flag only needs to
    // be live while the ascend transport is installed below; reset it on every
    // exit path. Assumes TE inits are serialized within the process.
    struct StoreTeInitGuard {
        ~StoreTeInitGuard() { globalConfig().ascend_store_te_init = false; }
    } store_te_init_guard;
    if (protocol == "ascend") {
        globalConfig().ascend_store_te_init = true;
    }

    // Check if using TENT mode - TENT handles transport configuration
    // internally. Use the engine's own check rather than the raw env var:
    // if Mooncake was built without USE_TENT, the env var has no effect on
    // the TransferEngine, so the store must still install transports.
    bool use_tent = transfer_engine_->isUsingTent();

    bool auto_discover = false;
    if (!use_tent) {
        auto config = ClientAutoDiscoveryConfig::FromEnvironment(
            protocol, device_names.has_value());
        auto_discover = config.enabled;
        transfer_engine_->setAutoDiscover(
            {.enabled = auto_discover, .protocol = protocol});

        // Honor filters when auto-discovery is enabled; otherwise warn once
        if (auto_discover) {
            LOG(INFO)
                << "Transfer engine auto discovery is enabled for protocol: "
                << protocol;
        }

        config.LoadFiltersFromEnvironment();
        if (auto_discover) {
            transfer_engine_->setWhitelistFilters(std::move(config.filters));
        }
    }

    if (protocol == "ascend" || protocol == "ubshmem") {
        const char* ascend_use_fabric_mem =
            std::getenv("ASCEND_ENABLE_USE_FABRIC_MEM");
        if (ascend_use_fabric_mem) {
            globalConfig().ascend_use_fabric_mem = true;
        }
    }
    if (protocol == "sunrise_link") {
        const char* sunrise_use_device_mem_env =
            std::getenv("SUNRISE_USE_DEVICE_MEM");
        if (sunrise_use_device_mem_env) {
            globalConfig().sunrise_use_device_mem = true;
            LOG(INFO) << "SUNRISE_USE_DEVICE_MEM enabled: segments will be "
                      << "allocated in device memory via tangMalloc";
        }
    }
    auto [hostname, port] = parseHostNameWithPort(local_hostname);
    // Keep the protocol already selected by setAutoDiscover().
    int rc = transfer_engine_->init(
        metadata_connstring, local_hostname, hostname, port, "",
        metadata_cluster_id,
        client_options_.transfer_engine.value_or(TransferEngineOptions{}));
    if (rc != 0) {
        LOG(ERROR) << "Failed to initialize transfer engine, rc=" << rc;
        return ErrorCode::INTERNAL_ERROR;
    }

    // TENT mode: Skip manual transport installation - TENT handles this
    // internally
    if (use_tent) {
        LOG(INFO)
            << "Using TENT mode - transport configuration handled internally";
        if (device_names.has_value()) {
            LOG(INFO)
                << "Note: device_names parameter is ignored in TENT mode. "
                << "Configure devices via TENT config file or environment "
                   "variables.";
        }
        return ErrorCode::OK;
    }

    if (!auto_discover) {
        LOG(INFO) << "Transfer engine auto discovery is disabled for protocol: "
                  << protocol;

        Transport* transport = nullptr;

        if (protocol == "rdma" || protocol == "efa") {
            if (!device_names.has_value() || device_names->empty()) {
                LOG(ERROR) << "RDMA protocol requires device names when auto "
                              "discovery is disabled";
                return ErrorCode::INVALID_PARAMS;
            }

            LOG(INFO) << "Using specified RDMA devices: "
                      << device_names.value();

            std::vector<std::string> devices =
                ParseDeviceNames(device_names.value());

            // Manually discover topology with specified devices only
            auto topology = transfer_engine_->getLocalTopology();
            if (topology) {
                topology->discover(devices);
                LOG(INFO) << "Topology discovery complete with specified "
                             "devices. Found "
                          << topology->getHcaList().size() << " HCAs";
            }

            transport = transfer_engine_->installTransport(protocol, nullptr);
            if (!transport) {
                LOG(ERROR) << "Failed to install RDMA transport with specified "
                              "devices";
                return ErrorCode::INTERNAL_ERROR;
            }
        } else if (protocol == "tcp") {
            if (device_names.has_value()) {
                LOG(WARNING)
                    << "TCP protocol does not use device names, ignoring";
            }

            try {
                transport = transfer_engine_->installTransport("tcp", nullptr);
            } catch (std::exception& e) {
                LOG(ERROR) << "tcp_transport_install_failed error_message=\""
                           << e.what() << "\"";
                return ErrorCode::INTERNAL_ERROR;
            }

            if (!transport) {
                LOG(ERROR) << "Failed to install TCP transport";
                return ErrorCode::INTERNAL_ERROR;
            }
        } else if (protocol == "nvlink" || protocol == "ascend" ||
                   protocol == "ubshmem" || protocol == "sunrise_link") {
            if (device_names.has_value()) {
                LOG(WARNING) << protocol
                             << " protocol does not use device names, ignoring";
            }
            try {
                transport =
                    transfer_engine_->installTransport(protocol, nullptr);
            } catch (std::exception& e) {
                LOG(ERROR) << protocol
                           << "_transport_install_failed error_message=\""
                           << e.what() << "\"";
                return ErrorCode::INTERNAL_ERROR;
            }

            if (!transport) {
                LOG(ERROR) << "Failed to install " << protocol << " transport";
                return ErrorCode::INTERNAL_ERROR;
            }
        } else if (protocol == "cxl") {
            if (device_names.has_value()) {
                LOG(WARNING) << "CXL protocol does not use device "
                                "names, ignoring";
            }
            try {
                transport = transfer_engine_->installTransport("cxl", nullptr);
            } catch (std::exception& e) {
                LOG(ERROR) << "cxl_transport_install_failed error_message=\""
                           << e.what() << "\"";
                return ErrorCode::INTERNAL_ERROR;
            }

            if (!transport) {
                LOG(ERROR) << "Failed to install CXL transport";
                return ErrorCode::INTERNAL_ERROR;
            }
        } else if (protocol == "cxi") {
            try {
                transport = transfer_engine_->installTransport("cxi", nullptr);
            } catch (std::exception& e) {
                LOG(ERROR) << "cxi_transport_install_failed error_message=\""
                           << e.what() << "\"";
            }
        } else if (protocol == "ub") {
            auto deviceName = device_names.value_or("bonding_dev_0");
            LOG(ERROR) << "ub protocol entable device names is " << deviceName;
            auto devices = ParseDeviceNames(deviceName);
            auto topology = transfer_engine_->getLocalTopology();
            if (topology) {
                topology->discover(devices);
                LOG(INFO) << "Topology discovery complete with specified "
                             "devices. Found "
                          << topology->getHcaList().size() << " HCAs";
            }
            transport = transfer_engine_->installTransport("ub", nullptr);
            if (!transport) {
                LOG(ERROR) << "Failed to install ub transport with specified "
                              "devices";
                return ErrorCode::INTERNAL_ERROR;
            }
        } else if (protocol == "nvlink_intra") {
#ifdef USE_INTRA_NVLINK
            LOG(INFO) << "Using intra-NVLink protocol.";
            transport =
                transfer_engine_->installTransport("nvlink_intra", nullptr);
            if (!transport) {
                LOG(ERROR) << "Failed to install nvlink_intra transport.";
                return ErrorCode::INTERNAL_ERROR;
            }
#else
            LOG(ERROR)
                << "--protocol=nvlink_intra requires USE_INTRA_NVLINK=ON, "
                   "please rebuild mooncake from source.";
            return ErrorCode::INVALID_PARAMS;
#endif
        } else {
            LOG(ERROR) << "unsupported_protocol protocol=" << protocol;
            return ErrorCode::INVALID_PARAMS;
        }
    }

    return ErrorCode::OK;
}

void Client::InitTransferSubmitter() {
    // Initialize TransferSubmitter after transfer engine is ready
    // Keep using logical local_hostname for name-based behaviors; endpoint is
    // used separately where needed.
    // Unconditional; no NofWorkerPool is created when nof_initiator_ is null.
    const int numa_socket_id =
        ClientNumaConfig::FromEnvironment().socket_id.value_or(
            GetCurrentNumaSocketId());
    // ClientMetric::nof_metric exists only in USE_NOF builds.
    NofMetric* nof_metric = nullptr;
#ifdef USE_NOF
    nof_metric = metrics_ ? &metrics_->nof_metric : nullptr;
#endif
    transfer_submitter_ = std::make_unique<TransferSubmitter>(
        *transfer_engine_, storage_backend_, local_hostname_,
        metrics_ ? &metrics_->transfer_metric : nullptr, numa_socket_id,
        nof_initiator_, nof_metric, client_options_.memcpy_enabled);
}

void Client::SetDefaultNofInitiatorFactoryForTesting(
    std::function<std::shared_ptr<NVMeoFInitiator>()> factory) {
    DefaultNofInitiatorFactoryForTestingSlot() = std::move(factory);
}

std::shared_ptr<NVMeoFInitiator> Client::GetNofInitiatorForTesting() const {
    return nof_initiator_;
}

std::optional<std::shared_ptr<Client>> Client::Create(
    const std::string& local_hostname, const std::string& metadata_connstring,
    const std::string& protocol, const std::optional<std::string>& device_names,
    const std::string& master_server_entry,
    const std::shared_ptr<TransferEngine>& transfer_engine,
    std::map<std::string, std::string> labels, const std::string& tenant_id,
    std::shared_ptr<NVMeoFInitiator> nof_initiator) {
    return Create(local_hostname, metadata_connstring, protocol, device_names,
                  master_server_entry, transfer_engine, std::move(labels),
                  tenant_id, std::move(nof_initiator), "");
}

std::optional<std::shared_ptr<Client>> Client::Create(
    const std::string& local_hostname, const std::string& metadata_connstring,
    const std::string& protocol, const std::optional<std::string>& device_names,
    const std::string& master_server_entry,
    const std::shared_ptr<TransferEngine>& transfer_engine,
    std::map<std::string, std::string> labels, const std::string& tenant_id,
    std::shared_ptr<NVMeoFInitiator> nof_initiator,
    const std::string& metadata_cluster_id) {
    return Create(local_hostname, metadata_connstring, protocol, device_names,
                  master_server_entry, transfer_engine, std::move(labels),
                  tenant_id, std::move(nof_initiator), metadata_cluster_id,
                  DfsOptions::FromEnvironment());
}

std::optional<std::shared_ptr<Client>> Client::Create(
    const std::string& local_hostname, const std::string& metadata_connstring,
    const std::string& protocol, const std::optional<std::string>& device_names,
    const std::string& master_server_entry,
    const std::shared_ptr<TransferEngine>& transfer_engine,
    std::map<std::string, std::string> labels, const std::string& tenant_id,
    std::shared_ptr<NVMeoFInitiator> nof_initiator,
    const std::string& metadata_cluster_id, const DfsOptions& options,
    const std::optional<ClientOptions>& client_options) {
    if (transfer_engine && client_options && client_options->transfer_engine) {
        LOG(ERROR)
            << "Explicit transfer_engine options require a Client-owned engine";
        return std::nullopt;
    }
    const auto runtime =
        client_options ? *client_options : ClientOptions::FromEnvironment();
    const bool l4_only = runtime.moonindex && master_server_entry.empty();
    if (!options.Validate(false)) return std::nullopt;
    // Reused engines retain their metadata mode. In particular, P2PHANDSHAKE
    // must publish the engine's actual endpoint rather than the Store hostname.
    const auto& resolved_metadata =
        transfer_engine && metadata_connstring.empty()
            ? transfer_engine->getMetadataConnectionString()
            : metadata_connstring;
    std::shared_ptr<Client> client;
    try {
        client.reset(new Client(local_hostname, resolved_metadata, protocol,
                                labels, tenant_id, options, runtime, l4_only));
    } catch (const std::invalid_argument& e) {
        LOG(ERROR) << "Invalid client configuration: " << e.what();
        return std::nullopt;
    }
    if (!nof_initiator) {
        // nullptr means "use the process default", not "disable NoF" —
        // existing callers keep the pre-parameter behavior. Explicit disable
        // is MC_NOF_BACKEND=none; explicit injection is a non-null initiator.
        auto& factory = DefaultNofInitiatorFactoryForTestingSlot();
        nof_initiator = factory ? factory() : CreateNofRuntime().initiator;
    }
    client->nof_initiator_ = std::move(nof_initiator);

    // An unconnected MasterClient rejects RPCs locally, including admin
    // methods. Skip Master discovery and L3 registration in L4-only mode.
    if (l4_only && !client->MoonIndexReady()) {
        LOG(ERROR) << "MoonIndex is not ready for L4-only mode";
        return std::nullopt;
    }
    if (!l4_only && !client->InitializeMaster(master_server_entry)) {
        return std::nullopt;
    }

    // this only performs RPC calls
    if (protocol == "rpc_only") {
        LOG(INFO) << "Use rpc only. Skip initializing transfer engine.";
        return client;
    }

    // Initialize transfer engine
    if (transfer_engine == nullptr) {
        client->transfer_engine_ = std::make_shared<TransferEngine>();
        const auto err = client->InitTransferEngine(
            local_hostname, metadata_connstring, protocol, device_names,
            metadata_cluster_id);
        if (err != ErrorCode::OK) {
            LOG(ERROR) << "Failed to initialize transfer engine";
            return std::nullopt;
        }
    } else {
        client->transfer_engine_ = transfer_engine;
        LOG(INFO) << "Use existing transfer engine instance. Skip its "
                     "initialization.";
    }

    client->InitTransferSubmitter();
    if (!l4_only && client->InitLocalHotCache() != ErrorCode::OK) {
        LOG(ERROR) << "Failed to initialize local hot cache";
    }

    return client;
}

bool Client::InitializeMaster(const std::string& master_server_entry) {
    if (ConnectToMaster(master_server_entry) != ErrorCode::OK) return false;

    auto config_response = master_client_.GetStorageConfig();
    if (!config_response || !config_response->dfs_config.has_value()) {
        LOG(ERROR)
            << "Master storage config unavailable or DFS extension missing";
        return false;
    }
    const auto& config = *config_response;
    const auto& master_dfs_config = config.dfs_config.value();
    if (metadata_client_->dfs().master_managed && master_dfs_config.enabled &&
        !ApplyMasterDfsConfig(master_dfs_config))
        return false;
    if (config.fsdir.empty()) {
        LOG(INFO) << "Storage root directory is not set. persisting data is "
                     "disabled.";
    } else {
        size_t pos = config.fsdir.find_last_of('/');
        if (pos != std::string::npos) {
            std::string storage_root_dir = config.fsdir.substr(0, pos);
            std::string fs_subdir = config.fsdir.substr(pos + 1);
            LOG(INFO) << "Storage root directory is: " << storage_root_dir;
            LOG(INFO) << "Fs subdir is: " << fs_subdir;
            LOG(INFO) << "Disk eviction enabled: "
                      << config.enable_disk_eviction;
            LOG(INFO) << "Quota bytes: " << config.quota_bytes;
            // Initialize storage backend with config from master
            auto prep_err = PrepareStorageBackend(storage_root_dir, fs_subdir,
                                                  config.enable_disk_eviction,
                                                  config.quota_bytes);
            if (prep_err != ErrorCode::OK) {
                LOG(ERROR) << "Failed to initialize storage backend: "
                           << prep_err
                           << ". Persistence was requested via storage config "
                              "but is unavailable.";
                return false;
            }
        } else {
            LOG(ERROR) << "Invalid fsdir format: " << config.fsdir;
            return false;
        }
    }

    EnterHaRuntimeMode();
    return true;
}

tl::expected<void, ErrorCode> Client::Get(const std::string& object_key,
                                          std::vector<Slice>& slices) {
    auto query_result = Query(object_key);
    if (!query_result) {
        return tl::unexpected(query_result.error());
    }
    return Get(object_key, query_result.value(), slices);
}

std::vector<tl::expected<void, ErrorCode>> Client::BatchGet(
    const std::vector<std::string>& object_keys,
    std::unordered_map<std::string, std::vector<Slice>>& slices) {
    auto batched_query_results = BatchQuery(object_keys);

    // If any queries failed, return error results immediately for failed
    // queries
    std::vector<tl::expected<void, ErrorCode>> results;
    results.reserve(object_keys.size());

    std::vector<QueryResult> valid_query_results;
    std::vector<size_t> valid_indices;
    std::vector<std::string> valid_keys;

    for (size_t i = 0; i < batched_query_results.size(); ++i) {
        if (batched_query_results[i]) {
            valid_query_results.emplace_back(batched_query_results[i].value());
            valid_indices.emplace_back(i);
            valid_keys.emplace_back(object_keys[i]);
            results.emplace_back();  // placeholder for successful results
        } else {
            results.emplace_back(
                tl::unexpected(batched_query_results[i].error()));
        }
    }

    // If we have any valid queries, process them
    if (!valid_keys.empty()) {
        std::unordered_map<std::string, std::vector<Slice>> valid_slices;
        for (const auto& key : valid_keys) {
            auto it = slices.find(key);
            if (it != slices.end()) {
                valid_slices[key] = it->second;
            }
        }

        auto valid_results =
            BatchGet(valid_keys, valid_query_results, valid_slices);

        // Merge results back
        for (size_t i = 0; i < valid_indices.size(); ++i) {
            results[valid_indices[i]] = valid_results[i];
        }
    }

    return results;
}

tl::expected<
    std::unordered_map<UUID, std::vector<std::string>, boost::hash<UUID>>,
    ErrorCode>
Client::BatchQueryIp(const std::vector<UUID>& client_ids) {
    auto result = master_client_.BatchQueryIp(client_ids);
    return result;
}

tl::expected<std::unordered_map<std::string, std::vector<Replica::Descriptor>>,
             ErrorCode>
Client::QueryByRegex(const std::string& str) {
    auto result = master_client_.GetReplicaListByRegex(str);
    return result;
}

tl::expected<QueryResult, ErrorCode> Client::Query(
    const std::string& object_key) {
    std::chrono::steady_clock::time_point start_time =
        std::chrono::steady_clock::now();
    auto result = metadata_client_->GetReplicaList(object_key);
    if (!result) {
        return tl::unexpected(result.error());
    }
    const auto expiry = metadata_client_->LeaseTimeout(start_time, *result);
    return tl::expected<QueryResult, ErrorCode>(
        tl::in_place, std::move(result->replicas), expiry,
        result->object_checksum, result->resolved_tenant_id);
}

tl::expected<QueryResult, ErrorCode> Client::QueryReadOnly(
    const std::string& object_key) {
    std::chrono::steady_clock::time_point start_time =
        std::chrono::steady_clock::now();
    auto result = master_client_.GetReplicaListReadOnly(object_key);
    if (!result) {
        return tl::unexpected(result.error());
    }
    // The admin read-only path grants no lease: pin the expiry to now so the
    // caller cannot mistake this metadata for a lease-protected one.
    return QueryResult(std::move(result.value().replicas), start_time,
                       result.value().object_checksum);
}

std::vector<tl::expected<QueryResult, ErrorCode>> Client::BatchQuery(
    const std::vector<std::string>& object_keys,
    ReadSourcePolicy source_policy) {
    return BatchQuery(object_keys, master_client_.tenant_id(), source_policy);
}

std::vector<tl::expected<QueryResult, ErrorCode>> Client::BatchQuery(
    const std::vector<std::string>& object_keys, const std::string& tenant_id,
    ReadSourcePolicy source_policy) {
    return BatchQueryWithRouting(object_keys, tenant_id, source_policy, {});
}

StoreMetadataClient::Results<QueryResult> Client::BatchQueryWithRouting(
    const std::vector<std::string>& keys, ReadSourcePolicy policy,
    const BatchRouteHints& hints) {
    return BatchQueryWithRouting(keys, tenant_id(), policy, hints);
}

StoreMetadataClient::Results<QueryResult> Client::BatchQueryWithRouting(
    const std::vector<std::string>& object_keys, const std::string& tenant_id,
    ReadSourcePolicy source_policy, const BatchRouteHints& hints) {
    std::chrono::steady_clock::time_point start_time =
        std::chrono::steady_clock::now();
    auto response = metadata_client_->BatchGetReplicaListWithRouting(
        object_keys, tenant_id, source_policy, hints);

    // Check if we got the expected number of responses
    if (response.size() != object_keys.size()) {
        LOG(ERROR) << "BatchQuery response size mismatch. Expected: "
                   << object_keys.size() << ", Got: " << response.size();
        // Return vector of RPC_FAIL errors
        std::vector<tl::expected<QueryResult, ErrorCode>> results;
        results.reserve(object_keys.size());
        for (size_t i = 0; i < object_keys.size(); ++i) {
            results.emplace_back(tl::unexpected(ErrorCode::RPC_FAIL));
        }
        return results;
    }
    std::vector<tl::expected<QueryResult, ErrorCode>> results;
    results.reserve(response.size());
    for (size_t i = 0; i < response.size(); ++i) {
        if (response[i]) {
            auto& reply = *response[i];
            const auto expiry =
                metadata_client_->LeaseTimeout(start_time, reply);
            results.emplace_back(tl::in_place, std::move(reply.replicas),
                                 expiry, reply.object_checksum,
                                 reply.resolved_tenant_id);
        } else {
            results.emplace_back(tl::unexpected(response[i].error()));
        }
    }
    return results;
}

std::vector<tl::expected<QueryResult, ErrorCode>> Client::BatchQueryReadOnly(
    const std::vector<std::string>& object_keys) {
    return BatchQueryReadOnly(object_keys, master_client_.tenant_id());
}

std::vector<tl::expected<QueryResult, ErrorCode>> Client::BatchQueryReadOnly(
    const std::vector<std::string>& object_keys, const std::string& tenant_id) {
    std::chrono::steady_clock::time_point start_time =
        std::chrono::steady_clock::now();
    auto response =
        master_client_.BatchGetReplicaListReadOnly(object_keys, tenant_id);

    // Check if we got the expected number of responses
    if (response.size() != object_keys.size()) {
        LOG(ERROR) << "BatchQueryReadOnly response size mismatch. Expected: "
                   << object_keys.size() << ", Got: " << response.size();
        // Return vector of RPC_FAIL errors
        std::vector<tl::expected<QueryResult, ErrorCode>> results;
        results.reserve(object_keys.size());
        for (size_t i = 0; i < object_keys.size(); ++i) {
            results.emplace_back(tl::unexpected(ErrorCode::RPC_FAIL));
        }
        return results;
    }
    std::vector<tl::expected<QueryResult, ErrorCode>> results;
    results.reserve(response.size());
    for (size_t i = 0; i < response.size(); ++i) {
        if (response[i]) {
            // No lease granted on the read-only path: expiry pinned to now.
            results.emplace_back(
                QueryResult(std::move(response[i].value().replicas), start_time,
                            response[i].value().object_checksum));
        } else {
            results.emplace_back(tl::unexpected(response[i].error()));
        }
    }
    return results;
}

tl::expected<uint64_t, ErrorCode> Client::ComputeObjectChecksumForSlices(
    const std::string& object_key, const std::vector<Slice>& slices,
    size_t object_size, bool staged_for_dfs) {
    CrcChecksum checksum;
    size_t remaining = object_size;
    auto runtime_accelerator =
        device::GetAcceleratorRegistry().RuntimeAccelerators();
    std::unique_ptr<ScopedObjectChecksumBuffer> staging;

    for (const auto& slice : slices) {
        const size_t bytes = std::min(slice.size, remaining);
        if (bytes == 0) {
            continue;
        }
        if (slice.ptr == nullptr) {
            LOG(ERROR) << "object_checksum_null_slice key=" << object_key;
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        }

        if (staged_for_dfs ||
            !runtime_accelerator.FindDeviceForPointer(slice.ptr)) {
            checksum.Update(slice.ptr, bytes);
            remaining -= bytes;
            continue;
        }

        if (!staging) {
            staging = std::make_unique<ScopedObjectChecksumBuffer>(
                *pinned_buffer_pool_,
                std::min(kObjectChecksumD2HChunkSize, object_size));
        }
        size_t offset = 0;
        while (offset < bytes) {
            const size_t chunk =
                std::min(kObjectChecksumD2HChunkSize, bytes - offset);
            const auto* source = static_cast<const char*>(slice.ptr) + offset;
            if (!runtime_accelerator.CopyToHost(staging->data(), source,
                                                chunk)) {
                LOG(ERROR) << "object_checksum_d2h_failed key=" << object_key
                           << " size=" << chunk;
                return tl::unexpected(ErrorCode::TRANSFER_FAIL);
            }
            checksum.Update(staging->data(), chunk);
            offset += chunk;
        }
        remaining -= bytes;
    }

    if (remaining != 0) {
        LOG(ERROR) << "object_checksum_slices_too_small key=" << object_key
                   << " missing_bytes=" << remaining;
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    return checksum.Finalize();
}

tl::expected<void, ErrorCode> Client::VerifyObjectChecksum(
    const std::string& object_key, const std::vector<Slice>& slices,
    size_t object_size, std::optional<uint64_t> expected_checksum) {
    if (!object_checksum_enabled_) {
        return {};
    }
    if (!expected_checksum.has_value()) {
        VLOG(1) << "object_checksum_absent key=" << object_key;
        return {};
    }

    auto actual_checksum =
        ComputeObjectChecksumForSlices(object_key, slices, object_size);
    if (!actual_checksum) {
        return tl::unexpected(actual_checksum.error());
    }
    if (*actual_checksum != *expected_checksum) {
        LOG(ERROR) << "object_checksum_mismatch key=" << object_key
                   << " expected=" << *expected_checksum
                   << " actual=" << *actual_checksum;
        return tl::unexpected(ErrorCode::CHECKSUM_MISMATCH);
    }
    return {};
}

tl::expected<std::vector<std::string>, ErrorCode> Client::BatchReplicaClear(
    const std::vector<std::string>& object_keys, const UUID& client_id,
    const std::string& segment_name) {
    auto result =
        master_client_.BatchReplicaClear(object_keys, client_id, segment_name);
    return result;
}

tl::expected<void, ErrorCode> Client::Get(const std::string& object_key,
                                          const QueryResult& query_result,
                                          std::vector<Slice>& slices) {
    return metadata_client_->Get(object_key, query_result, slices);
}

tl::expected<void, ErrorCode> Client::GetImpl(const std::string& object_key,
                                              const QueryResult& query_result,
                                              std::vector<Slice>& slices) {
    // Find the first complete replica
    Replica::Descriptor replica;
    ErrorCode err =
        MakeReadReplicaSelector()(query_result.replicas, slices, replica);
    if (err != ErrorCode::OK) {
        if (err == ErrorCode::INVALID_REPLICA) {
            LOG(ERROR) << "no_complete_replicas_found key=" << object_key;
        }
        return tl::unexpected(err);
    }

    // Check local hot cache and update replica descriptor if cache hit
    bool cache_used = false;
    if (hot_cache_ && replica.is_memory_replica()) {
        cache_used = RedirectToHotCache(object_key, replica);
    }

    auto t0_get = std::chrono::steady_clock::now();
    if (replica.is_dfs_replica()) {
        err = ReadDfsReplica(object_key, replica, slices);
    } else {
        err = TransferRead(replica, slices);
    }

    if (replica.is_dfs_replica() && err == ErrorCode::FILE_NOT_FOUND) {
        metadata_client_->ReportMissing(
            {{object_key, replica.get_dfs_descriptor(), {}, nullptr}},
            {tl::unexpected(err)});
    }

    // Release the cache block after transfer completes (memcpy is done)
    if (hot_cache_ && cache_used) {
        hot_cache_->ReleaseHotKey(object_key);
    }

    auto us_get = std::chrono::duration_cast<std::chrono::microseconds>(
                      std::chrono::steady_clock::now() - t0_get)
                      .count();
    if (metrics_) {
        metrics_->transfer_metric.get_latency_us.observe(us_get);
    }

    if (err != ErrorCode::OK) {
        if (replica.is_memory_replica() || replica.is_dfs_replica()) {
            RecordServiceReadFailure(replica.is_memory_replica()
                                         ? ReplicaType::MEMORY
                                         : ReplicaType::DFS);
        }
        if (err == ErrorCode::OBJECT_NOT_FOUND) {
            ReconcileMissingKvcsReplica(object_key, query_result, replica);
        }
        LOG(ERROR) << "transfer_read_failed key=" << object_key;
        return tl::unexpected(err);
    }

    auto checksum_result =
        VerifyObjectChecksum(object_key, slices, calculate_total_size(replica),
                             query_result.object_checksum);
    if (!checksum_result) {
        if (replica.is_memory_replica() || replica.is_dfs_replica()) {
            RecordServiceReadFailure(replica.is_memory_replica()
                                         ? ReplicaType::MEMORY
                                         : ReplicaType::DFS);
        }
        // add checksum err for single-key
        auto* dfs_metric = GetDfsMetricPtr();
        if (replica.is_dfs_replica() && dfs_metric) {
            dfs_metric->RecordReadErrors(toString(checksum_result.error()));
        }
        return tl::unexpected(checksum_result.error());
    }

    // Frequency admission: only promote frequently accessed keys to hot cache.
    // Skip when cache_used — data was already served from local cache, no need
    // to re-promote or increment the CMS counter.
    if (ShouldAdmitToHotCache(object_key, cache_used)) {
        ProcessSlicesAsync(object_key, slices, replica);
    }

    if (query_result.IsLeaseExpired()) {
        LOG(WARNING) << "lease_expired_before_data_transfer_completed key="
                     << object_key;
        return tl::unexpected(ErrorCode::LEASE_EXPIRED);
    }
    // Log cache hit statistics
    if (hot_cache_ && replica.is_memory_replica()) {
        VLOG(1) << "Get completed: key=" << object_key
                << " cache_hit=" << (cache_used ? 1 : 0);
    }

    return {};
}

tl::expected<void, ErrorCode> Client::Get(const std::string& object_key,
                                          const QueryResult& query_result,
                                          std::vector<Slice>& slices,
                                          uint64_t src_offset) {
    Replica::Descriptor replica;
    ErrorCode err =
        MakeReadReplicaSelector()(query_result.replicas, slices, replica);
    if (err != ErrorCode::OK) {
        if (err == ErrorCode::INVALID_REPLICA) {
            LOG(ERROR) << "no_complete_replicas_found key=" << object_key;
        }
        return tl::unexpected(err);
    }
    if (!replica.is_memory_replica()) {
        LOG(ERROR) << "Range read only supported for memory replicas, key="
                   << object_key;
        return tl::unexpected(ErrorCode::INVALID_REPLICA);
    }

    auto t0_get = std::chrono::steady_clock::now();
    err = TransferReadRange(replica, slices, src_offset);
    auto us_get = std::chrono::duration_cast<std::chrono::microseconds>(
                      std::chrono::steady_clock::now() - t0_get)
                      .count();
    if (metrics_) {
        metrics_->transfer_metric.get_latency_us.observe(us_get);
    }

    if (err != ErrorCode::OK) {
        RecordServiceReadFailure(ReplicaType::MEMORY);
        LOG(ERROR) << "transfer_read_range_failed key=" << object_key;
        return tl::unexpected(err);
    }
    if (query_result.IsLeaseExpired()) {
        LOG(WARNING) << "lease_expired_before_data_transfer_completed key="
                     << object_key;
        return tl::unexpected(ErrorCode::LEASE_EXPIRED);
    }
    return {};
}

std::optional<TransferEngine::ScatterTransferOperation> Client::SubmitScatter(
    const std::vector<TransferEngine::ScatterTransferRange>& transfers,
    TransferIntent intent) {
    if (!transfer_engine_) {
        LOG(ERROR) << "TransferSubmitter not initialized";
        return std::nullopt;
    }
    auto mutable_transfers = transfers;
    for (auto& transfer : mutable_transfers)
        transfer.intent_type = static_cast<int>(intent);
    return transfer_engine_->submitScatter(mutable_transfers);
}

std::optional<StoreScatterTransferOperation> Client::SubmitScatterNative(
    const std::vector<TransferEngine::ScatterTransferRange>& transfers,
    TransferIntent intent) {
    if (!transfer_submitter_) {
        LOG(ERROR) << "TransferSubmitter not initialized";
        return std::nullopt;
    }
    return transfer_submitter_->submitNativeScatter(transfers, intent);
}

struct BatchGetOperation {
    std::vector<Replica::Descriptor> replicas;
    std::vector<std::vector<Slice>> batched_slices;
    std::vector<size_t> key_indexes;
    std::vector<bool> cache_used;  // Track which keys used cache
    std::vector<TransferFuture> futures;
};

std::vector<tl::expected<void, ErrorCode>> Client::BatchGetWhenPreferSameNode(
    const std::vector<std::string>& object_keys,
    const std::vector<QueryResult>& query_results,
    std::vector<std::vector<Slice>>& batched_slices) {
    std::vector<tl::expected<void, ErrorCode>> results;
    results.resize(object_keys.size());

    std::unordered_map<std::string, BatchGetOperation> seg_to_op_map{};
    for (size_t i = 0; i < object_keys.size(); ++i) {
        const auto& key = object_keys[i];
        const auto& replica_list = query_results[i].replicas;
        if (batched_slices[i].empty()) {
            LOG(ERROR) << "Slices are empty for key: " << key
                       << ", operation_index=" << i;
            results[i] = tl::unexpected(ErrorCode::INVALID_PARAMS);
            continue;
        }
        Replica::Descriptor replica;
        ErrorCode err = FindFirstCompleteReplica(replica_list, replica);
        if (err != ErrorCode::OK) {
            if (err == ErrorCode::INVALID_REPLICA) {
                LOG(ERROR) << "no_complete_replicas_found key=" << key;
            }
            results[i] = tl::unexpected(err);
            continue;
        }
        if (!replica.is_memory_replica()) {
            results[i] = tl::unexpected(ErrorCode::INVALID_REPLICA);
            continue;
        }

        // Check local hot cache and update replica descriptor if cache hit
        bool cache_used = false;
        if (hot_cache_ && replica.is_memory_replica()) {
            cache_used = RedirectToHotCache(key, replica);
        }

        auto& memory_descriptor = replica.get_memory_descriptor();
        if (memory_descriptor.buffer_descriptor.size_ == 0) {
            results[i] = tl::unexpected(ErrorCode::INVALID_REPLICA);
            continue;
        }
        auto& buffer_descriptor = memory_descriptor.buffer_descriptor;
        auto seg = buffer_descriptor.transport_endpoint_;
        auto& op = seg_to_op_map[seg];
        op.replicas.emplace_back(replica);
        op.batched_slices.emplace_back(batched_slices[i]);
        op.key_indexes.emplace_back(i);
        op.cache_used.emplace_back(cache_used);
    }
    for (auto& seg_to_op : seg_to_op_map) {
        auto& op = seg_to_op.second;
        auto future = transfer_submitter_->submit_batch(
            op.replicas, op.batched_slices, TransferRequest::READ);
        if (!future) {
            for (size_t idx = 0; idx < op.key_indexes.size(); ++idx) {
                auto index = op.key_indexes[idx];
                if (hot_cache_ && idx < op.cache_used.size() &&
                    op.cache_used[idx]) {
                    hot_cache_->ReleaseHotKey(object_keys[index]);
                }
                RecordServiceReadFailure(ReplicaType::MEMORY);
                results[index] = tl::unexpected(ErrorCode::TRANSFER_FAIL);
                LOG(ERROR) << "Failed to submit transfer operation for key: "
                           << object_keys[index];
            }
            continue;
        }
        op.futures.emplace_back(std::move(*future));
    }
    for (auto& seg_to_op : seg_to_op_map) {
        auto& op = seg_to_op.second;
        if (op.futures.empty()) {
            continue;
        }
        ErrorCode result = op.futures[0].get();
        if (result != ErrorCode::OK) {
            for (size_t idx = 0; idx < op.key_indexes.size(); ++idx) {
                auto index = op.key_indexes[idx];
                // Release cache block even on failure (memcpy may have started)
                if (hot_cache_ && idx < op.cache_used.size() &&
                    op.cache_used[idx]) {
                    hot_cache_->ReleaseHotKey(object_keys[index]);
                }
                RecordServiceReadFailure(ReplicaType::MEMORY);
                results[index] = tl::unexpected(ErrorCode::TRANSFER_FAIL);
                LOG(ERROR) << "Failed to submit transfer operation for key: "
                           << object_keys[index];
            }
        } else {
            for (size_t idx = 0; idx < op.key_indexes.size(); ++idx) {
                auto index = op.key_indexes[idx];
                VLOG(1) << "Transfer completed successfully for key: "
                        << object_keys[index];

                // Release the cache block after transfer completes (memcpy is
                // done)
                if (hot_cache_ && idx < op.cache_used.size() &&
                    op.cache_used[idx]) {
                    hot_cache_->ReleaseHotKey(object_keys[index]);
                }

                auto checksum_result = VerifyObjectChecksum(
                    object_keys[index], op.batched_slices[idx],
                    calculate_total_size(op.replicas[idx]),
                    query_results[index].object_checksum);
                if (!checksum_result) {
                    RecordServiceReadFailure(ReplicaType::MEMORY);
                    results[index] = tl::unexpected(checksum_result.error());
                    continue;
                }
                results[index] = {};

                // Frequency admission: only promote frequently accessed keys.
                // Skip when cache was used (data served from local cache).
                if (idx < op.replicas.size() &&
                    idx < op.batched_slices.size() &&
                    ShouldAdmitToHotCache(
                        object_keys[index],
                        idx < op.cache_used.size() && op.cache_used[idx])) {
                    ProcessSlicesAsync(object_keys[index],
                                       op.batched_slices[idx],
                                       op.replicas[idx]);
                }
            }
        }
    }
    return results;
}

std::vector<tl::expected<void, ErrorCode>> Client::BatchGet(
    const std::vector<std::string>& object_keys,
    const std::vector<QueryResult>& query_results,
    std::unordered_map<std::string, std::vector<Slice>>& slices,
    bool prefer_alloc_in_same_node,
    const std::unordered_map<std::string, std::shared_ptr<void>>*
        dfs_buffer_owners, bool group_by_target) {
    std::vector<std::vector<Slice>> batched_slices;
    batched_slices.reserve(object_keys.size());
    std::vector<std::shared_ptr<void>> aligned_buffer_owners;
    if (dfs_buffer_owners != nullptr) {
        aligned_buffer_owners.reserve(object_keys.size());
    }
    for (const auto& key : object_keys) {
        auto slices_it = slices.find(key);
        batched_slices.push_back(slices_it == slices.end()
                                     ? std::vector<Slice>{}
                                     : slices_it->second);
        if (dfs_buffer_owners != nullptr) {
            auto owner_it = dfs_buffer_owners->find(key);
            aligned_buffer_owners.push_back(
                owner_it == dfs_buffer_owners->end() ? nullptr
                                                     : owner_it->second);
        }
    }
    return BatchGet(object_keys, query_results, batched_slices,
                    prefer_alloc_in_same_node,
                    dfs_buffer_owners == nullptr ? nullptr
                                                 : &aligned_buffer_owners, group_by_target);
}

std::vector<tl::expected<void, ErrorCode>> Client::BatchGet(
    const std::vector<std::string>& object_keys,
    const std::vector<QueryResult>& query_results,
    std::vector<std::vector<Slice>>& batched_slices,
    bool prefer_alloc_in_same_node,
    const std::vector<std::shared_ptr<void>>* dfs_buffer_owners, bool group_by_target) {
    auto results =
        BatchGetImpl(object_keys, query_results, batched_slices,
                     prefer_alloc_in_same_node, dfs_buffer_owners, group_by_target);
    if (!metadata_client_->dfs().retry_stale_reads) return results;
    std::vector<std::string> retry_keys;
    std::vector<size_t> retry_indices;
    for (size_t i = 0; i < results.size(); ++i) {
        if (!results[i] && results[i].error() == ErrorCode::DFS_STALE_HANDLE) {
            retry_keys.push_back(object_keys[i]);
            retry_indices.push_back(i);
        }
    }
    if (retry_keys.empty()) return results;
    auto refreshed = BatchQuery(retry_keys);
    if (refreshed.size() != retry_keys.size()) {
        for (auto i : retry_indices)
            results[i] = tl::unexpected(ErrorCode::RPC_FAIL);
        return results;
    }
    std::vector<std::string> valid_keys;
    std::vector<QueryResult> valid_queries;
    std::vector<std::vector<Slice>> valid_slices;
    std::vector<std::shared_ptr<void>> valid_buffer_owners;
    std::vector<size_t> valid_indices;
    for (size_t i = 0; i < refreshed.size(); ++i) {
        if (!refreshed[i]) {
            results[retry_indices[i]] = tl::unexpected(refreshed[i].error());
            continue;
        }
        auto retry =
            PrepareDfsReadRetry(query_results[retry_indices[i]], *refreshed[i]);
        if (!retry) {
            results[retry_indices[i]] = tl::unexpected(retry.error());
            continue;
        }
        valid_keys.push_back(retry_keys[i]);
        valid_queries.push_back(std::move(*retry));
        valid_slices.push_back(batched_slices[retry_indices[i]]);
        if (dfs_buffer_owners != nullptr) {
            valid_buffer_owners.push_back(
                (*dfs_buffer_owners)[retry_indices[i]]);
        }
        valid_indices.push_back(retry_indices[i]);
    }
    if (!valid_keys.empty()) {
        auto retried = BatchGetImpl(
            valid_keys, valid_queries, valid_slices, prefer_alloc_in_same_node,
            dfs_buffer_owners == nullptr ? nullptr : &valid_buffer_owners, group_by_target);
        for (size_t i = 0; i < retried.size(); ++i)
            results[valid_indices[i]] = std::move(retried[i]);
    }
    return results;
}

std::vector<tl::expected<void, ErrorCode>> Client::BatchGetImpl(
    const std::vector<std::string>& object_keys,
    const std::vector<QueryResult>& query_results,
    std::vector<std::vector<Slice>>& batched_slices,
    bool prefer_alloc_in_same_node,
    const std::vector<std::shared_ptr<void>>* dfs_buffer_owners, bool group_by_target) {
    const auto plan = metadata_client_->PlanRead(
        query_results, prefer_alloc_in_same_node,
        transfer_submitter_ != nullptr);
    if (!plan.ready) {
        LOG(ERROR) << "TransferSubmitter not initialized";
        std::vector<tl::expected<void, ErrorCode>> results;
        results.reserve(object_keys.size());
        for (size_t i = 0; i < object_keys.size(); ++i) {
            if (i < query_results.size()) {
                Replica::Descriptor replica;
                if (FindFirstCompleteReplica(query_results[i].replicas,
                                             replica) == ErrorCode::OK &&
                    (replica.is_memory_replica() ||
                     replica.is_dfs_replica())) {
                    RecordServiceReadFailure(
                        replica.is_memory_replica() ? ReplicaType::MEMORY
                                                    : ReplicaType::DFS);
                }
            }
            results.emplace_back(tl::unexpected(ErrorCode::INVALID_PARAMS));
        }
        return results;
    }

    // Validate input size consistency
    if (query_results.size() != object_keys.size() ||
        batched_slices.size() != object_keys.size() ||
        (dfs_buffer_owners != nullptr &&
         dfs_buffer_owners->size() != object_keys.size())) {
        LOG(ERROR) << "BatchGet operation-aligned input size mismatch: keys="
                   << object_keys.size()
                   << ", query_results=" << query_results.size()
                   << ", batched_slices=" << batched_slices.size()
                   << ", buffer_owners="
                   << (dfs_buffer_owners == nullptr
                           ? 0
                           : dfs_buffer_owners->size());
        std::vector<tl::expected<void, ErrorCode>> results;
        results.reserve(object_keys.size());
        for (size_t i = 0; i < object_keys.size(); ++i) {
            results.emplace_back(tl::unexpected(ErrorCode::INVALID_PARAMS));
        }
        return results;
    }
    if (plan.same_node) {
        auto results = BatchGetWhenPreferSameNode(
            object_keys, query_results, batched_slices);
        auto now = std::chrono::steady_clock::now();
        for (size_t i = 0; i < object_keys.size(); ++i) {
            if (results[i].has_value() &&
                query_results[i].IsLeaseExpired(now)) {
                results[i] = tl::unexpected(ErrorCode::LEASE_EXPIRED);
            }
        }
        return results;
    }

    // Collect all transfer operations for parallel execution
    // Tuple: (index, key, future, replica, cache_used)
    std::vector<std::tuple<size_t, std::string, TransferFuture,
                           Replica::Descriptor, bool>>
        pending_transfers;
    struct TargetReadGroup {
        std::vector<size_t> indexes;
        std::vector<Replica::Descriptor> replicas;
        std::vector<std::vector<Slice>> slices;
        std::vector<bool> cache_used;
    };
    std::unordered_map<std::string, TargetReadGroup> target_groups;
    std::vector<DfsReadRequest> dfs_read_requests;
    std::vector<size_t> dfs_read_indices;
    std::vector<Replica::Descriptor> dfs_read_replicas;
    std::vector<tl::expected<void, ErrorCode>> results(object_keys.size());
    // Record batch get transfer latency (Submit + Wait)
    auto t0_batch_get = std::chrono::steady_clock::now();

    // Collect cache hit statistics for the entire batch
    size_t total_cache_hits = 0;

    auto select_replica = MakeReadReplicaSelector();
    // Submit all transfers in parallel
    for (size_t i = 0; i < object_keys.size(); ++i) {
        const auto& key = object_keys[i];
        const auto& query_result = query_results[i];
        auto& object_slices = batched_slices[i];
        if (object_slices.empty()) {
            LOG(ERROR) << "Slices are empty for key: " << key
                       << ", operation_index=" << i;
            results[i] = tl::unexpected(ErrorCode::INVALID_PARAMS);
            continue;
        }

        // Select a complete replica for this key's destination.
        Replica::Descriptor replica;
        ErrorCode err =
            select_replica(query_result.replicas, object_slices, replica);
        if (err != ErrorCode::OK) {
            if (err == ErrorCode::INVALID_REPLICA) {
                LOG(ERROR) << "no_complete_replicas_found key=" << key;
            }
            results[i] = tl::unexpected(err);
            continue;
        }

        bool cache_used = false;
        if (hot_cache_ && replica.is_memory_replica()) {
            cache_used = RedirectToHotCache(key, replica);
            if (cache_used) {
                total_cache_hits++;
            }
        }

        // Submit transfer operation asynchronously
        std::optional<TransferFuture> future;
        if (replica.is_dfs_replica()) {
            if (!DfsReadAllowed()) {
                RecordServiceReadFailure(ReplicaType::DFS);
                results[i] =
                    tl::unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
                continue;
            }
            if (!dfs_storage_backend_) {
                LOG(ERROR) << "DFS backend is not initialized";
                RecordServiceReadFailure(ReplicaType::DFS);
                if (auto* dfs_metric = GetDfsMetricPtr()) {
                    dfs_metric->RecordReadErrors(
                        toString(ErrorCode::DFS_SERVICE_UNAVAILABLE));
                }
                results[i] = tl::unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
                continue;
            }
            const auto& desc = replica.get_dfs_descriptor();
            std::shared_ptr<void> buffer_owner;
            if (dfs_buffer_owners != nullptr) {
                buffer_owner = (*dfs_buffer_owners)[i];
            }
            dfs_read_requests.push_back(
                DfsReadRequest{key, desc, object_slices,
                               std::move(buffer_owner)});
            if (!metadata_client_->dfs().master_managed &&
                !metadata_client_->PrepareDfsIo(
                    dfs_read_requests.back().descriptor)) {
                dfs_read_requests.pop_back();
                results[i] = tl::unexpected(ErrorCode::INVALID_PARAMS);
                continue;
            }
            dfs_read_indices.push_back(i);
            dfs_read_replicas.push_back(replica);
            continue;
        } else if (replica.is_nof_replica()) {
            auto contiguous_range = GetContiguousSliceRange(object_slices);
            if (!contiguous_range.has_value()) {
                LOG(ERROR) << "NoF transfer requires contiguous slices";
                results[i] = tl::unexpected(ErrorCode::INVALID_PARAMS);
                continue;
            }
            future = transfer_submitter_->submit(
                replica, object_slices, TransferRequest::READ,
                contiguous_range->ptr, contiguous_range->size,
                TransferIntent::kForegroundGet);
        } else if (group_by_target && replica.is_memory_replica() &&
                   CalculateSliceSize(object_slices) ==
                       replica.get_memory_descriptor()
                           .buffer_descriptor.size_) {
            // A size mismatch would fail the whole group in submit_batch, so
            // such a key stays on the per-key path and fails alone.
            auto& group =
                target_groups[replica.get_memory_descriptor()
                                  .buffer_descriptor.transport_endpoint_];
            group.indexes.push_back(i);
            group.replicas.push_back(replica);
            group.slices.push_back(object_slices);
            group.cache_used.push_back(cache_used);
            continue;
        } else {
            future = transfer_submitter_->submit(
                replica, object_slices, TransferRequest::READ, nullptr, 0,
                TransferIntent::kForegroundGet);
        }
        if (!future) {
            // Release cache block if submit failed
            if (hot_cache_ && cache_used) {
                hot_cache_->ReleaseHotKey(key);
            }
            LOG(ERROR) << "Failed to submit transfer operation for key: "
                       << key;
            if (replica.is_memory_replica()) {
                RecordServiceReadFailure(ReplicaType::MEMORY);
            }
            results[i] = tl::unexpected(ErrorCode::TRANSFER_FAIL);
            continue;
        }

        VLOG(1) << "Submitted transfer for key " << key
                << " using strategy: " << static_cast<int>(future->strategy());

        pending_transfers.emplace_back(i, key, std::move(*future), replica,
                                       cache_used);
    }

    for (auto& [endpoint, group] : target_groups) {
        auto future = transfer_submitter_->submit_batch(
            group.replicas, group.slices, TransferRequest::READ,
            TransferIntent::kForegroundGet);
        for (size_t j = 0; j < group.indexes.size(); ++j) {
            const size_t index = group.indexes[j];
            const auto& key = object_keys[index];
            if (!future) {
                if (hot_cache_ && group.cache_used[j]) {
                    hot_cache_->ReleaseHotKey(key);
                }
                LOG(ERROR) << "Failed to submit batch transfer to " << endpoint
                           << " for key: " << key;
                results[index] = tl::unexpected(ErrorCode::TRANSFER_FAIL);
                continue;
            }
            pending_transfers.emplace_back(index, key, future->share(),
                                           group.replicas[j],
                                           group.cache_used[j]);
        }
        VLOG(1) << "Submitted batch read of " << group.indexes.size()
                << " keys from " << endpoint;
    }

    if (!dfs_read_requests.empty()) {
        auto* dfs_metric = GetDfsMetricPtr();
        const auto dfs_read_start = std::chrono::steady_clock::now();
        auto dfs_results = dfs_storage_backend_->BatchRead(dfs_read_requests);
        const auto dfs_read_latency_us = elapsed_us_since(dfs_read_start);
        int64_t dfs_success_keys = 0;
        uint64_t dfs_success_bytes = 0;
        if (dfs_results.size() != dfs_read_requests.size()) {
            LOG(ERROR) << "DFS BatchRead response size mismatch: expected "
                       << dfs_read_requests.size() << ", got "
                       << dfs_results.size();
            for (size_t index : dfs_read_indices) {
                RecordServiceReadFailure(ReplicaType::DFS);
                results[index] = tl::unexpected(ErrorCode::INTERNAL_ERROR);
            }
            if (dfs_metric) {
                dfs_metric->RecordReadErrors(
                    toString(ErrorCode::INTERNAL_ERROR),
                    static_cast<int64_t>(dfs_read_indices.size()));
            }
        } else {
            for (size_t i = 0; i < dfs_results.size(); ++i) {
                const size_t index = dfs_read_indices[i];
                const auto& request = dfs_read_requests[i];
                if (!dfs_results[i]) {
                    RecordServiceReadFailure(ReplicaType::DFS);
                    LOG(WARNING) << "DFS read failed, action=batch_read, key="
                                 << request.key
                                 << ", offset=" << request.descriptor.offset
                                 << ", size=" << request.descriptor.object_size
                                 << ", error=" << dfs_results[i].error();
                    if (dfs_metric) {
                        dfs_metric->RecordReadErrors(
                            toString(dfs_results[i].error()));
                    }
                    results[index] = tl::unexpected(dfs_results[i].error());
                    if (dfs_results[i].error() == ErrorCode::OBJECT_NOT_FOUND) {
                        ReconcileMissingKvcsReplica(request.key,
                                                    query_results[index],
                                                    dfs_read_replicas[i]);
                    }
                    continue;
                }
                // The I/O itself delivered these bytes, so they count even if
                // the checksum below rejects the payload; a checksum mismatch
                // is additionally recorded as an error so the two are
                // distinguishable.
                ++dfs_success_keys;
                dfs_success_bytes += request.descriptor.object_size;
                auto checksum_result = metadata_client_->VerifyRead(
                    request, query_results[index].object_checksum);
                if (!checksum_result) {
                    RecordServiceReadFailure(ReplicaType::DFS);
                    if (dfs_metric) {
                        dfs_metric->RecordReadErrors(
                            toString(checksum_result.error()));
                    }
                    results[index] = tl::unexpected(checksum_result.error());
                    continue;
                }
                results[index] = {};
            }
            metadata_client_->ReportMissing(dfs_read_requests, dfs_results);
        }
        if (dfs_metric && dfs_success_keys > 0) {
            dfs_metric->ObserveRead(dfs_success_keys,
                                    static_cast<int64_t>(dfs_success_bytes),
                                    dfs_read_latency_us);
        }
        VLOG(1) << "DFS batch read finished, action=batch_read, requested="
                << dfs_read_requests.size()
                << ", succeeded=" << dfs_success_keys
                << ", bytes=" << dfs_success_bytes
                << ", latency_us=" << dfs_read_latency_us;
    }

    // Wait for all transfers to complete
    for (auto& [index, key, future, stored_replica, cache_used] :
         pending_transfers) {
        ErrorCode result = future.get();

        // Release the cache block after transfer completes (memcpy is done)
        if (hot_cache_ && cache_used) {
            hot_cache_->ReleaseHotKey(key);
        }
        if (result != ErrorCode::OK) {
            if (stored_replica.is_memory_replica()) {
                RecordServiceReadFailure(ReplicaType::MEMORY);
            }
            LOG(ERROR) << "Transfer failed for key: " << key
                       << " with error: " << static_cast<int>(result);
            results[index] = tl::unexpected(result);
        } else {
            VLOG(1) << "Transfer completed successfully for key: " << key;
            auto checksum_result = VerifyObjectChecksum(
                key, batched_slices[index],
                calculate_total_size(stored_replica),
                query_results[index].object_checksum);
            if (!checksum_result) {
                if (stored_replica.is_memory_replica() ||
                    stored_replica.is_dfs_replica()) {
                    RecordServiceReadFailure(
                        stored_replica.is_memory_replica() ? ReplicaType::MEMORY
                                                           : ReplicaType::DFS);
                }
                results[index] = tl::unexpected(checksum_result.error());
                continue;
            }
            results[index] = {};

            // Frequency admission: only promote frequently accessed keys.
            // Skip when cache was used (data served from local cache).
            if (hot_cache_) {
                if (ShouldAdmitToHotCache(key, cache_used)) {
                    ProcessSlicesAsync(key, batched_slices[index],
                                       stored_replica);
                }
            }
        }
    }

    auto now = std::chrono::steady_clock::now();
    size_t non_dfs_lease_expired_keys = 0;
    for (const auto& [index, key, future, replica, cache_used] :
         pending_transfers) {
        if (results[index].has_value() &&
            query_results[index].IsLeaseExpired(now)) {
            ++non_dfs_lease_expired_keys;
            results[index] = tl::unexpected(ErrorCode::BATCH_GET_LEASE_EXPIRED);
        }
    }
    if (non_dfs_lease_expired_keys != 0) {
        LOG(WARNING) << "BatchGet: non-DFS replicas expired, num_keys="
                     << non_dfs_lease_expired_keys;
    }
    // Only validated reads from an initialized immutable bucket survive expiry.
    const bool immutable_bucket =
        dfs_storage_backend_ && dfs_storage_backend_->IsInitialized() &&
        dfs_storage_backend_->GetAllocatorType() == DfsAllocatorType::BUCKET;
    for (size_t index : dfs_read_indices) {
        if (results[index].has_value() && !immutable_bucket &&
            query_results[index].IsLeaseExpired(now)) {
            results[index] = tl::unexpected(ErrorCode::BATCH_GET_LEASE_EXPIRED);
        }
    }

    auto us_batch_get = std::chrono::duration_cast<std::chrono::microseconds>(
                            std::chrono::steady_clock::now() - t0_batch_get)
                            .count();
    if (metrics_) {
        metrics_->transfer_metric.batch_get_latency_us.observe(us_batch_get);
    }

    // Log overall cache hit statistics for the entire batch
    if (hot_cache_) {
        VLOG(1) << "BatchGet completed: num_keys=" << object_keys.size()
                << " total_cache_hits=" << total_cache_hits;
    } else {
        VLOG(1) << "BatchGet completed for " << object_keys.size() << " keys";
    }
    return results;
}

bool Client::RedirectToHotCache(const std::string& key,
                                Replica::Descriptor& replica) {
    if (!replica.is_memory_replica() || !hot_cache_) {
        return false;
    }

    auto& mem_desc = replica.get_memory_descriptor();
    HotMemBlock* blk = hot_cache_->GetHotKey(key);
    if (blk == nullptr) {
        return false;
    }

    if (mem_desc.buffer_descriptor.size_ != blk->size) {
        LOG(ERROR) << "Cache hit but size mismatch for key: " << key;
        return false;
    }

    mem_desc.buffer_descriptor.transport_endpoint_ =
        (metadata_connstring_ == P2PHANDSHAKE) ? GetTransportEndpoint()
                                               : local_hostname_;
    mem_desc.buffer_descriptor.buffer_address_ =
        reinterpret_cast<uintptr_t>(blk->addr);
    return true;
}

tl::expected<void, ErrorCode> Client::Put(const ObjectKey& key,
                                          std::vector<Slice>& slices,
                                          const ReplicateConfig& config) {
    return metadata_client_->Put(key, slices, config);
}

tl::expected<void, ErrorCode> Client::PutImpl(const ObjectKey& key,
                                              std::vector<Slice>& slices,
                                              const ReplicateConfig& config) {
    ReplicateConfig client_cfg = AttachConfig(config);
    if (protocol_ == "cxl") {
        client_cfg.preferred_segment = local_hostname_;
    }
    const bool service_dual_write_eligible =
        client_cfg.replica_num > 0 && client_cfg.dfs_replica_num > 0;

    std::optional<uint64_t> object_checksum;
    if (object_checksum_enabled_) {
        auto checksum_result = ComputeObjectChecksumForSlices(
            key, slices, CalculateSliceSize(slices));
        if (!checksum_result) {
            if (service_dual_write_eligible &&
                checksum_result.error() != ErrorCode::INVALID_PARAMS) {
                RecordServiceDualWrite(false, false);
            }
            return tl::unexpected(checksum_result.error());
        }
        object_checksum = *checksum_result;
    }

    // Prepare slice lengths
    std::vector<size_t> slice_lengths;
    for (size_t i = 0; i < slices.size(); ++i) {
        slice_lengths.emplace_back(slices[i].size);
    }

    AttachHcaAffinity(client_cfg, slices);
    if (protocol_ == "cxl") {
        client_cfg.preferred_segment = local_hostname_;
    }

    if (hot_cache_) {
        hot_cache_->RemoveHotKey(key);
    }

    // Start put operation
    auto start_result = master_client_.PutStart(key, slice_lengths, client_cfg);
    if (!start_result &&
        start_result.error() == ErrorCode::OBJECT_ALREADY_EXISTS &&
        healDanglingLocalDiskReplica(key) == DiskReplicaHealResult::kEvicted) {
        start_result = master_client_.PutStart(key, slice_lengths, client_cfg);
    }
    if (!start_result) {
        ErrorCode err = start_result.error();
        if (err == ErrorCode::OBJECT_ALREADY_EXISTS) {
            VLOG(1) << "object_already_exists key=" << key;
            return {};
        }
        if (service_dual_write_eligible && err != ErrorCode::INVALID_PARAMS) {
            RecordServiceDualWrite(false, false);
        }
        if (err == ErrorCode::NO_AVAILABLE_HANDLE) {
            LOG(WARNING) << "Failed to start put operation for key=" << key
                         << PUT_NO_SPACE_HELPER_STR;
        } else {
            LOG(ERROR) << "Failed to start put operation for key=" << key
                       << ": " << toString(err);
        }
        return tl::unexpected(err);
    }

    ReplicaTransferSummary transfer_summary;
    for (const auto& replica : start_result.value()) {
        transfer_summary.RecordAllocatedReplica(replica);
    }

    // Record Put transfer latency (all replicas)
    auto t0_put = std::chrono::steady_clock::now();

    // We must deal with disk replica first, then the disk putrevoke/putend can
    // be called surely
    if (storage_backend_) {
        for (auto it = start_result.value().rbegin();
             it != start_result.value().rend(); ++it) {
            const auto& replica = *it;
            if (replica.is_disk_replica()) {
                // Store to local file if storage backend is available
                auto disk_descriptor = replica.get_disk_descriptor();
                PutToLocalFile(key, slices, disk_descriptor);
                break;  // Only one disk replica is needed
            }
        }
    }

    for (const auto& replica : start_result.value()) {
        if (replica.is_memory_replica() || replica.is_nof_replica()) {
            // Transfer data using allocated handles from all replicas
            const auto replica_type = replica.is_memory_replica()
                                          ? ReplicaType::MEMORY
                                          : ReplicaType::NOF_SSD;
            ErrorCode transfer_err = TransferWrite(replica, slices);
            if (transfer_err != ErrorCode::OK) {
                transfer_summary.RecordFailure(replica_type, transfer_err);
                continue;
            }
            transfer_summary.RecordSuccess(replica_type);
        }
    }

    if (transfer_summary.allocated_dfs_replicas > 0 &&
        NonDfsTransfersSucceeded(transfer_summary)) {
        std::vector<std::string> dfs_keys;
        std::vector<const std::vector<Slice>*> dfs_slices;
        std::vector<DistributedFSDescriptor> dfs_descriptors;
        for (const auto& replica : start_result.value()) {
            if (!replica.is_dfs_replica()) {
                continue;
            }
            dfs_keys.push_back(key);
            dfs_slices.push_back(&slices);
            dfs_descriptors.push_back(replica.get_dfs_descriptor());
        }
        for (auto dfs_result : WriteDfsReplicas(dfs_keys, dfs_slices,
                                                dfs_descriptors, nullptr,
                                                dfs_write_arena_wait_)) {
            if (dfs_result == ErrorCode::OK) {
                transfer_summary.RecordSuccess(ReplicaType::DFS);
            } else {
                transfer_summary.RecordFailure(ReplicaType::DFS, dfs_result);
            }
        }
    } else if (transfer_summary.allocated_dfs_replicas > 0) {
        // A DFS replica was allocated but is abandoned because a peer replica
        // failed first. Without this counter the write simply disappears: no
        // error is recorded against DFS and no I/O is attempted. Counted per
        // key, matching SubmitDfsWrites.
        VLOG(1) << "Skipping DFS write, action=skip, key=" << key
                << ", reason=non_dfs_transfer_failed";
        if (auto* dfs_metric = GetDfsMetricPtr()) {
            dfs_metric->RecordSkippedWrites(1);
        }
    }

    if (service_dual_write_eligible) {
        RecordServiceDualWrite(
            transfer_summary.successful_memory_transfers ==
                client_cfg.replica_num,
            transfer_summary.successful_dfs_transfers ==
                client_cfg.dfs_replica_num);
    }

    auto us_put = std::chrono::duration_cast<std::chrono::microseconds>(
                      std::chrono::steady_clock::now() - t0_put)
                      .count();
    if (metrics_) {
        metrics_->transfer_metric.put_latency_us.observe(us_put);
    }

    const auto finalize_decision =
        DetermineFinalizeDecision(client_cfg, transfer_summary,
                                  /*allow_missing_dfs=*/true,
                                  /*allow_memory_only_fallback=*/
                                      dfs_storage_backend_ &&
                                      dfs_storage_backend_->GetAllocatorType() ==
                                          DfsAllocatorType::BUCKET,
                                  /*allow_missing_memory=*/true);

    if (finalize_decision.success && finalize_decision.revoke_type ==
                                      ReplicaType::DFS) {
        static DfsLogLimiter log_limiter;
        if (auto suppressed = log_limiter.ShouldLog()) {
            LOG(WARNING) << "Put degraded to memory-only for key " << key
                         << ", suppressed=" << *suppressed;
        }
    }

    std::optional<ErrorCode> finalize_error;
    const uint64_t dfs_generation =
        DfsAllocationGeneration(*start_result).value_or(0);
    if (finalize_decision.end_type.has_value()) {
        auto end_result = master_client_.PutEndV2(
            ObjectMetaV2{key, object_checksum, dfs_generation},
            *finalize_decision.end_type, DfsWriteEpoch(*start_result));
        if (!end_result) {
            finalize_error = end_result.error();
            LOG(ERROR) << "Failed to end put operation: " << *finalize_error;
        }
    }

    if (finalize_decision.revoke_type.has_value()) {
        auto revoke_result = master_client_.PutRevokeV2(
            RevokeObjectMetaV2{key, dfs_generation},
            *finalize_decision.revoke_type, DfsWriteEpoch(*start_result));
        if (!revoke_result) {
            if (!finalize_error.has_value()) {
                finalize_error = revoke_result.error();
            }
            LOG(ERROR) << "Failed to revoke put operation: "
                       << toString(revoke_result.error());
        }
    }
    if (finalize_error.has_value()) {
        return tl::unexpected(*finalize_error);
    }

    if (!finalize_decision.success) {
        return tl::unexpected(finalize_decision.error);
    }

    return {};
}

namespace {

// Every COMPLETE replica in the list is a LOCAL_DISK replica owned by this
// client, so nothing else can serve reads for the key.
bool HasOnlyClientLocalDiskReplicas(
    const std::vector<Replica::Descriptor>& replicas, const UUID& client_id) {
    bool has_local_disk = false;
    for (const auto& replica : replicas) {
        if (replica.status != ReplicaStatus::COMPLETE) {
            continue;
        }
        if (replica.is_local_disk_replica() &&
            replica.get_local_disk_descriptor().client_id == client_id) {
            has_local_disk = true;
            continue;
        }
        // A completed replica owned elsewhere (memory, remote disk, DFS) can
        // still serve reads, so there is nothing for this client to heal.
        return false;
    }
    return has_local_disk;
}

}  // namespace

Client::DiskReplicaHealResult Client::healDanglingLocalDiskReplica(
    const ObjectKey& key) {
    auto replicas = master_client_.GetReplicaList(key);
    if (!replicas ||
        !HasOnlyClientLocalDiskReplicas(replicas->replicas, client_id_) ||
        !local_disk_probe_fn_) {
        return DiskReplicaHealResult::kNotDangling;
    }
    // A physical SSD wipe can leave master metadata naming a completed entry
    // whose backing file is gone (issue #3709).
    // Reporting success for a Put on top of it would store nothing. Ask the
    // installed probe (the offload file storage owned by RealClient) whether
    // the file is still there. Only a proven-gone answer evicts; present or
    // unknown (transport/config trouble) keeps the old idempotent path, so a
    // healthy replica can never be evicted by mistake.
    const std::optional<bool> file_gone = local_disk_probe_fn_(key);
    if (file_gone == false) {
        return DiskReplicaHealResult::kPresent;
    }
    if (file_gone != true) {
        return DiskReplicaHealResult::kUnknown;
    }
    auto evicted =
        master_client_.EvictDiskReplica(key, ReplicaType::LOCAL_DISK);
    if (!evicted) {
        LOG(WARNING) << "Failed to evict dangling LOCAL_DISK replica for key="
                     << key << ": " << toString(evicted.error());
        return DiskReplicaHealResult::kUnknown;
    }
    LOG(WARNING) << "Evicted dangling LOCAL_DISK replica for key=" << key
                 << " (backing file already gone)";
    return DiskReplicaHealResult::kEvicted;
}

tl::expected<void, ErrorCode> Client::Upsert(const ObjectKey& key,
                                             std::vector<Slice>& slices,
                                             const ReplicateConfig& config) {
    ReplicateConfig client_cfg = AttachConfig(config);
    if (IsL4Only() || !metadata_client_->dfs().MasterOwnsWrite(client_cfg)) {
        return tl::unexpected(ErrorCode::NOT_SUPPORTED);
    }
    if (protocol_ == "cxl") {
        client_cfg.preferred_segment = local_hostname_;
    }
    const bool service_dual_write_eligible =
        client_cfg.replica_num > 0 && client_cfg.dfs_replica_num > 0;

    std::optional<uint64_t> object_checksum;
    if (object_checksum_enabled_) {
        auto checksum_result = ComputeObjectChecksumForSlices(
            key, slices, CalculateSliceSize(slices));
        if (!checksum_result) {
            if (service_dual_write_eligible &&
                checksum_result.error() != ErrorCode::INVALID_PARAMS) {
                RecordServiceDualWrite(false, false);
            }
            return tl::unexpected(checksum_result.error());
        }
        object_checksum = *checksum_result;
    }

    // Prepare slice lengths
    std::vector<size_t> slice_lengths;
    for (size_t i = 0; i < slices.size(); ++i) {
        slice_lengths.emplace_back(slices[i].size);
    }

    AttachHcaAffinity(client_cfg, slices);
    if (protocol_ == "cxl") {
        client_cfg.preferred_segment = local_hostname_;
    }

    if (hot_cache_) {
        hot_cache_->RemoveHotKey(key);
    }

    // Start upsert operation
    auto start_result =
        master_client_.UpsertStart(key, slice_lengths, client_cfg);
    if (!start_result) {
        ErrorCode err = start_result.error();
        if (service_dual_write_eligible && err != ErrorCode::INVALID_PARAMS) {
            RecordServiceDualWrite(false, false);
        }
        if (err == ErrorCode::NO_AVAILABLE_HANDLE) {
            LOG(WARNING) << "Failed to start upsert operation for key=" << key
                         << PUT_NO_SPACE_HELPER_STR;
        } else {
            LOG(ERROR) << "Failed to start upsert operation for key=" << key
                       << ": " << toString(err);
        }
        return tl::unexpected(err);
    }

    ReplicaTransferSummary transfer_summary;
    for (const auto& replica : start_result.value()) {
        transfer_summary.RecordAllocatedReplica(replica);
    }

    // Record transfer latency
    auto t0 = std::chrono::steady_clock::now();

    // Handle disk replicas first
    if (storage_backend_) {
        for (auto it = start_result.value().rbegin();
             it != start_result.value().rend(); ++it) {
            const auto& replica = *it;
            if (replica.is_disk_replica()) {
                auto disk_descriptor = replica.get_disk_descriptor();
                PutToLocalFile(key, slices, disk_descriptor);
                break;
            }
        }
    }

    // Transfer to memory and NoF replicas first.
    for (const auto& replica : start_result.value()) {
        if (replica.is_memory_replica() || replica.is_nof_replica()) {
            const auto replica_type = replica.is_memory_replica()
                                          ? ReplicaType::MEMORY
                                          : ReplicaType::NOF_SSD;
            ErrorCode transfer_err = TransferWrite(replica, slices);
            if (transfer_err != ErrorCode::OK) {
                transfer_summary.RecordFailure(replica_type, transfer_err);
                continue;
            }
            transfer_summary.RecordSuccess(replica_type);
        }
    }

    if (transfer_summary.allocated_dfs_replicas > 0 &&
        NonDfsTransfersSucceeded(transfer_summary)) {
        std::vector<std::string> dfs_keys;
        std::vector<const std::vector<Slice>*> dfs_slices;
        std::vector<DistributedFSDescriptor> dfs_descriptors;
        for (const auto& replica : start_result.value()) {
            if (!replica.is_dfs_replica()) {
                continue;
            }
            dfs_keys.push_back(key);
            dfs_slices.push_back(&slices);
            dfs_descriptors.push_back(replica.get_dfs_descriptor());
        }
        for (auto dfs_result : WriteDfsReplicas(dfs_keys, dfs_slices,
                                                dfs_descriptors, nullptr,
                                                dfs_write_arena_wait_)) {
            if (dfs_result == ErrorCode::OK) {
                transfer_summary.RecordSuccess(ReplicaType::DFS);
            } else {
                transfer_summary.RecordFailure(ReplicaType::DFS, dfs_result);
            }
        }
    } else if (transfer_summary.allocated_dfs_replicas > 0) {
        // Same abandoned-write case as in Put: the DFS replica was allocated
        // but a peer replica failed first, so no I/O is attempted and no DFS
        // error is recorded. Counted per key, matching SubmitDfsWrites.
        VLOG(1) << "Skipping DFS write, action=skip, key=" << key
                << ", reason=non_dfs_transfer_failed";
        if (auto* dfs_metric = GetDfsMetricPtr()) {
            dfs_metric->RecordSkippedWrites(1);
        }
    }

    if (service_dual_write_eligible) {
        RecordServiceDualWrite(
            transfer_summary.successful_memory_transfers ==
                client_cfg.replica_num,
            transfer_summary.successful_dfs_transfers ==
                client_cfg.dfs_replica_num);
    }

    auto us = std::chrono::duration_cast<std::chrono::microseconds>(
                  std::chrono::steady_clock::now() - t0)
                  .count();
    if (metrics_) {
        metrics_->transfer_metric.put_latency_us.observe(us);
    }

    const auto finalize_decision =
        DetermineFinalizeDecision(client_cfg, transfer_summary);
    std::optional<ErrorCode> finalize_error;
    if (finalize_decision.end_type.has_value()) {
        auto end_result = master_client_.UpsertEnd(
            ObjectMeta{key, object_checksum}, *finalize_decision.end_type,
            DfsWriteEpoch(*start_result));
        if (!end_result) {
            finalize_error = end_result.error();
            LOG(ERROR) << "Failed to end upsert operation: " << *finalize_error;
        }
    }
    if (finalize_decision.revoke_type.has_value()) {
        auto revoke_result = master_client_.UpsertRevoke(
            key, *finalize_decision.revoke_type, DfsWriteEpoch(*start_result));
        if (!revoke_result) {
            if (!finalize_error.has_value()) {
                finalize_error = revoke_result.error();
            }
            LOG(ERROR) << "Failed to revoke upsert operation: "
                       << toString(revoke_result.error());
        }
    }
    if (finalize_error.has_value()) {
        return tl::unexpected(*finalize_error);
    }
    if (!finalize_decision.success) {
        return tl::unexpected(finalize_decision.error);
    }

    // Success-side invalidation: a concurrent read between the pre-upsert
    // RemoveHotKey() and UpsertEnd could have read the old value and submitted
    // an async hot-cache fill with a still-valid token. Invalidate again now
    // that the new value is committed so that stale fill cannot publish.
    if (hot_cache_) {
        hot_cache_->RemoveHotKey(key);
    }

    return {};
}





// TODO: `client.cpp` is too long, consider split it into multiple files
enum class PutOperationState {
    PENDING,
    MASTER_FAILED,
    TRANSFER_FAILED,
    FINALIZE_FAILED,
    SUCCESS
};

class PutOperation {
   public:
    struct PendingTransferRecord {
        ReplicaType replica_type;
        TransferFuture future;

        PendingTransferRecord(ReplicaType type,
                              TransferFuture&& transfer_future)
            : replica_type(type), future(std::move(transfer_future)) {}
    };

    PutOperation(std::string_view k, const std::vector<Slice>& s)
        : key(k), slices(s) {
        // Initialize with a pending error state to ensure result is always set
        result = tl::unexpected(ErrorCode::INTERNAL_ERROR);
    }

    std::string key;
    std::vector<Slice> slices;
    std::optional<uint64_t> object_checksum;
    std::vector<std::vector<Slice>> batched_slices;

    // Enhanced state tracking
    PutOperationState state = PutOperationState::PENDING;
    tl::expected<void, ErrorCode> result;
    std::vector<Replica::Descriptor> replicas;
    std::vector<PendingTransferRecord> pending_transfers;

    size_t requested_memory_replicas = 0;
    size_t requested_nof_replicas = 0;
    size_t requested_dfs_replicas = 0;
    bool service_dual_write_eligible = false;
    bool service_metric_recorded = false;
    bool service_metric_excluded = false;
    ReplicaTransferSummary transfer_summary;

    // Error context for debugging
    std::optional<std::string> failure_context;
    // Helper methods for robust state management
    void SetSuccess() {
        state = PutOperationState::SUCCESS;
        result = {};
        failure_context.reset();
    }

    void SetTerminalError(ErrorCode error, PutOperationState terminal_state,
                          const std::string& context = "") {
        state = terminal_state;
        result = tl::unexpected(error);
        if (!context.empty()) {
            failure_context = context;
        }
    }

    void SetError(ErrorCode error, const std::string& context = "") {
        result = tl::unexpected(error);
        if (!context.empty()) {
            failure_context = toString(error) + ": " + context + "; " +
                              failure_context.value_or("");
        }

        // Update state based on current processing stage
        if (replicas.empty()) {
            state = PutOperationState::MASTER_FAILED;
        } else if (pending_transfers.empty()) {
            state = PutOperationState::TRANSFER_FAILED;
        } else {
            state = PutOperationState::FINALIZE_FAILED;
        }
    }

    void AppendFailureContext(const std::string& context) {
        if (context.empty()) {
            return;
        }
        if (!failure_context.has_value()) {
            failure_context = context;
            return;
        }
        failure_context = *failure_context + "; " + context;
    }

    void InitializeRequestedReplicas(const ReplicateConfig& config) {
        requested_memory_replicas = config.replica_num;
        requested_nof_replicas = config.nof_replica_num;
        requested_dfs_replicas = config.dfs_replica_num;
        service_dual_write_eligible = requested_memory_replicas > 0 &&
                                      requested_dfs_replicas > 0;
    }

    ReplicateConfig ToReplicateConfig() const {
        ReplicateConfig config;
        config.replica_num = requested_memory_replicas;
        config.nof_replica_num = requested_nof_replicas;
        config.dfs_replica_num = requested_dfs_replicas;
        return config;
    }

    void RecordAllocatedReplicas() {
        transfer_summary = ReplicaTransferSummary{};
        for (const auto& replica : replicas) {
            transfer_summary.RecordAllocatedReplica(replica);
        }
    }

    bool IsResolved() const { return state != PutOperationState::PENDING; }

    bool IsSuccessful() const {
        return state == PutOperationState::SUCCESS && result.has_value();
    }
};

std::vector<PutOperation> Client::CreatePutOperations(
    const std::vector<ObjectKey>& keys,
    const std::vector<std::vector<Slice>>& batched_slices,
    const ReplicateConfig& config) {
    std::vector<PutOperation> ops;
    ops.reserve(keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        ops.emplace_back(keys[i], batched_slices[i]);
        ops.back().InitializeRequestedReplicas(config);
    }
    return ops;
}

void Client::RecordBatchServiceDualWriteMetrics(
    std::vector<PutOperation>& ops) {
    for (auto& op : ops) {
        if (!op.service_dual_write_eligible || op.service_metric_recorded ||
            op.service_metric_excluded ||
            op.transfer_summary.dfs_completion_deferred) {
            continue;
        }
        if (!op.result.has_value() &&
            op.result.error() == ErrorCode::OBJECT_ALREADY_EXISTS) {
            continue;
        }

        const bool memory_succeeded =
            op.transfer_summary.successful_memory_transfers ==
            op.requested_memory_replicas;
        const bool dfs_succeeded =
            op.transfer_summary.successful_dfs_transfers ==
            op.requested_dfs_replicas;
        RecordServiceDualWrite(memory_succeeded, dfs_succeeded);
        op.service_metric_recorded = true;
    }
}

void Client::ComputeBatchObjectChecksums(std::vector<PutOperation>& ops) {
    for (auto& op : ops) {
        ComputePutObjectChecksum(op, op.slices);
    }
}

void Client::ComputePutObjectChecksum(PutOperation& op,
                                      const std::vector<Slice>& slices,
                                      bool staged_for_dfs) {
    if (!object_checksum_enabled_ || op.IsResolved() ||
        op.object_checksum.has_value()) {
        return;
    }
    try {
        auto checksum_result = ComputeObjectChecksumForSlices(
            op.key, slices, CalculateSliceSize(op.slices), staged_for_dfs);
        if (!checksum_result) {
            if (checksum_result.error() == ErrorCode::INVALID_PARAMS) {
                op.service_metric_excluded = true;
            }
            op.SetTerminalError(checksum_result.error(),
                                op.replicas.empty()
                                    ? PutOperationState::MASTER_FAILED
                                    : PutOperationState::TRANSFER_FAILED,
                                "Object checksum calculation failed");
            return;
        }
        op.object_checksum = *checksum_result;
    } catch (const std::exception& e) {
        op.SetTerminalError(
            ErrorCode::INTERNAL_ERROR,
            op.replicas.empty() ? PutOperationState::MASTER_FAILED
                                : PutOperationState::TRANSFER_FAILED,
            "Object checksum calculation threw: " + std::string(e.what()));
    }
}

ReplicateConfig Client::AttachBatchHcaAffinity(
    const ReplicateConfig& config, const std::vector<PutOperation>& ops,
    const std::vector<size_t>& indices) const {
    if (!StoreHcaAffinityEnabled()) return config;
    auto request = config.ForKeySubset(indices);
    if (request.preferred_hca_names || request.per_key_preferred_hca_names)
        return request;
    if (auto infer = MakeHcaAffinity()) {
        std::vector<std::vector<std::string>> hints;
        bool has_hint = false;
        for (auto index : indices) {
            hints.push_back(infer(ops[index].slices));
            has_hint |= !hints.back().empty();
        }
        if (has_hint) request.per_key_preferred_hca_names = std::move(hints);
    }
    return request;
}

void Client::healDanglingLocalDiskBatchStarts(
    std::vector<PutOperation>& ops, const std::vector<size_t>& active_indices,
    const std::vector<size_t>& already_exists,
    const std::vector<std::string>& keys,
    const std::vector<std::vector<uint64_t>>& slice_lengths,
    const ReplicateConfig& config) {
    if (already_exists.empty() || !local_disk_probe_fn_) {
        return;
    }
    std::vector<std::string> candidate_keys;
    candidate_keys.reserve(already_exists.size());
    for (size_t i : already_exists) {
        candidate_keys.emplace_back(keys[i]);
    }
    // One round trip for the whole subset: a healthy idempotent batch pays a
    // single batched query and no evictions, and the per-key work left over
    // is a local filesystem probe.
    auto replica_lists = master_client_.BatchGetReplicaList(candidate_keys);
    if (replica_lists.size() != candidate_keys.size()) {
        return;
    }
    std::vector<std::string> evict_keys;
    std::vector<size_t> evict_positions;
    for (size_t j = 0; j < candidate_keys.size(); ++j) {
        if (!replica_lists[j] || !HasOnlyClientLocalDiskReplicas(
                                     replica_lists[j]->replicas, client_id_)) {
            continue;
        }
        const std::optional<bool> file_gone =
            local_disk_probe_fn_(candidate_keys[j]);
        if (file_gone != true) {
            continue;
        }
        evict_keys.emplace_back(candidate_keys[j]);
        evict_positions.emplace_back(j);
    }
    if (evict_keys.empty()) {
        return;
    }
    auto evicted = master_client_.BatchEvictDiskReplica(
        evict_keys, ReplicaType::LOCAL_DISK);
    if (evicted.size() != evict_keys.size()) {
        return;
    }
    std::vector<std::string> retry_keys;
    std::vector<std::vector<uint64_t>> retry_slices;
    std::vector<size_t> retry_positions;
    std::vector<size_t> retry_config_indices;
    for (size_t j = 0; j < evict_keys.size(); ++j) {
        if (!evicted[j]) {
            LOG(WARNING) << "Failed to evict dangling LOCAL_DISK replica for "
                         << "key=" << evict_keys[j] << ": "
                         << toString(evicted[j].error());
            continue;
        }
        LOG(WARNING) << "Evicted dangling LOCAL_DISK replica for key="
                     << evict_keys[j] << " (backing file already gone)";
        retry_positions.emplace_back(evict_positions[j]);
        retry_config_indices.push_back(already_exists[evict_positions[j]]);
        retry_keys.emplace_back(keys[already_exists[evict_positions[j]]]);
        retry_slices.emplace_back(
            slice_lengths[already_exists[evict_positions[j]]]);
    }
    if (retry_keys.empty()) {
        return;
    }
    const auto retry_config =
        config.group_ids || config.session_ids ||
                config.residency_affinity_ids ||
                config.per_key_preferred_hca_names
            ? std::make_optional(config.ForKeySubset(retry_config_indices))
            : std::nullopt;
    auto retry_responses = master_client_.BatchPutStart(
        retry_keys, retry_slices, retry_config ? *retry_config : config);
    if (retry_responses.size() != retry_keys.size()) {
        return;
    }
    for (size_t r = 0; r < retry_keys.size(); ++r) {
        auto& op = ops[active_indices[already_exists[retry_positions[r]]]];
        if (!retry_responses[r]) {
            // OBJECT_ALREADY_EXISTS again means another writer won the race;
            // the idempotent skip applies. Any other error is reported as is.
            if (retry_responses[r].error() !=
                ErrorCode::OBJECT_ALREADY_EXISTS) {
                op.SetTerminalError(retry_responses[r].error(),
                                    PutOperationState::MASTER_FAILED,
                                    "Master failed to start put operation");
            }
            continue;
        }
        op.replicas = std::move(retry_responses[r].value());
        op.RecordAllocatedReplicas();
        if (!HasExpectedReplicaAllocation(config, op.transfer_summary,
                                          /*allow_missing_dfs=*/false,
                                          /*allow_missing_memory=*/true)) {
            op.SetTerminalError(ErrorCode::NO_AVAILABLE_HANDLE,
                                PutOperationState::MASTER_FAILED,
                                "Allocated replicas do not satisfy "
                                "requested replica policy");
        }
    }
}

void Client::StartBatchPut(std::vector<PutOperation>& ops,
                           const ReplicateConfig& base_config,
                           const BatchRouteContext* route) {
    std::vector<std::string> keys;
    std::vector<std::vector<uint64_t>> slice_lengths;
    std::vector<size_t> active_indices;

    keys.reserve(ops.size());
    slice_lengths.reserve(ops.size());
    active_indices.reserve(ops.size());

    if (hot_cache_) {
        std::vector<std::string> hot_keys;
        hot_keys.reserve(ops.size());
        for (const auto& op : ops) hot_keys.emplace_back(op.key);
        hot_cache_->RemoveHotKeys(hot_keys);
    }

    for (size_t i = 0; i < ops.size(); ++i) {
        const auto& op = ops[i];
        if (op.IsResolved()) {
            continue;
        }
        active_indices.emplace_back(i);
        keys.emplace_back(op.key);

        std::vector<uint64_t> slice_sizes;
        slice_sizes.reserve(op.slices.size());
        for (const auto& slice : op.slices) {
            slice_sizes.emplace_back(slice.size);
        }
        slice_lengths.emplace_back(std::move(slice_sizes));
    }

    if (active_indices.empty()) {
        return;
    }

    std::optional<ReplicateConfig> active_config;
    if (StoreHcaAffinityEnabled()) {
        active_config =
            AttachBatchHcaAffinity(base_config, ops, active_indices);
    } else if (active_indices.size() != ops.size() &&
               (base_config.group_ids || base_config.session_ids ||
                base_config.residency_affinity_ids ||
                base_config.per_key_preferred_hca_names)) {
        active_config = base_config.ForKeySubset(active_indices);
    }
    const auto& config = active_config ? *active_config : base_config;
    // Both positions and configuration now refer to the compact batch.
    // Project the original runs even when there are no per-key Store hints.
    auto start = [&](const ReplicateConfig& cfg) {
        if (!route) {
            return metadata_client_->BatchPutStart(keys, slice_lengths, cfg);
        }
        if (route->hints.empty() || active_indices.size() == ops.size()) {
            return metadata_client_->BatchPutStartWithRouting(
                keys, slice_lengths, cfg, *route);
        }
        auto subset =
            ProjectBatchRouteHints(route->hints, ops.size(), active_indices);
        if (!subset) {
            return StoreMetadataClient::Results<StoreMetadataClient::Replicas>(
                keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
        }
        BatchRouteContext compact{*subset, route->snapshot, route->write};
        return metadata_client_->BatchPutStartWithRouting(keys, slice_lengths,
                                                          cfg, compact);
    };
    auto start_responses = start(config);

    // Ensure response size matches request size
    if (start_responses.size() != active_indices.size()) {
        LOG(ERROR) << "BatchPutStart response size mismatch: expected "
                   << active_indices.size() << ", got "
                   << start_responses.size();
        for (size_t index : active_indices) {
            auto& op = ops[index];
            op.SetError(ErrorCode::RPC_FAIL,
                        "BatchPutStart response size mismatch");
        }
        return;
    }

    // Process individual responses with robust error handling
    std::vector<size_t> already_exists;
    for (size_t i = 0; i < active_indices.size(); ++i) {
        auto& op = ops[active_indices[i]];
        op.InitializeRequestedReplicas(config);
        if (!start_responses[i]) {
            if (start_responses[i].error() == ErrorCode::INVALID_PARAMS) {
                op.service_metric_excluded = true;
            }
            if (start_responses[i].error() ==
                ErrorCode::OBJECT_ALREADY_EXISTS) {
                // Decided after the heal pass below: retried when the
                // replica proves dangling, or the idempotent skip that
                // CollectResults already grants.
                already_exists.emplace_back(i);
                continue;
            }
            op.SetTerminalError(start_responses[i].error(),
                                PutOperationState::MASTER_FAILED,
                                "Master failed to start put operation");
        } else {
            op.replicas = std::move(start_responses[i].value());
            op.RecordAllocatedReplicas();
            if (!HasExpectedReplicaAllocation(config, op.transfer_summary,
                                              /*allow_missing_dfs=*/true,
                                              /*allow_missing_memory=*/true)) {
                op.SetTerminalError(ErrorCode::NO_AVAILABLE_HANDLE,
                                    PutOperationState::MASTER_FAILED,
                                    "Allocated replicas do not satisfy "
                                    "requested replica policy");
                continue;
            }
            // Operation continues to next stage - result remains INTERNAL_ERROR
            // until fully successful
            VLOG(1) << "Successfully started put for key " << op.key << " with "
                    << op.replicas.size() << " replicas";
        }
    }

    if (metadata_client_->dfs().MasterOwnsWrite(config)) {
        healDanglingLocalDiskBatchStarts(ops, active_indices, already_exists,
                                         keys, slice_lengths, config);
    }
    for (size_t i : already_exists) {
        auto& op = ops[active_indices[i]];
        if (!op.IsResolved() && op.replicas.empty()) {
            op.SetTerminalError(ErrorCode::OBJECT_ALREADY_EXISTS,
                                PutOperationState::MASTER_FAILED,
                                "Master failed to start put operation");
        }
    }
}

void Client::StartBatchUpsert(std::vector<PutOperation>& ops,
                              const ReplicateConfig& base_config) {
    std::vector<std::string> keys;
    std::vector<std::vector<uint64_t>> slice_lengths;
    std::vector<size_t> active_indices;

    keys.reserve(ops.size());
    slice_lengths.reserve(ops.size());
    active_indices.reserve(ops.size());

    if (hot_cache_) {
        std::vector<std::string> hot_keys;
        hot_keys.reserve(ops.size());
        for (const auto& op : ops) hot_keys.emplace_back(op.key);
        hot_cache_->RemoveHotKeys(hot_keys);
    }

    for (size_t i = 0; i < ops.size(); ++i) {
        const auto& op = ops[i];
        if (op.IsResolved()) {
            continue;
        }
        active_indices.emplace_back(i);
        keys.emplace_back(op.key);

        std::vector<uint64_t> slice_sizes;
        slice_sizes.reserve(op.slices.size());
        for (const auto& slice : op.slices) {
            slice_sizes.emplace_back(slice.size);
        }
        slice_lengths.emplace_back(std::move(slice_sizes));
    }

    if (active_indices.empty()) {
        return;
    }

    std::optional<ReplicateConfig> active_config;
    if (StoreHcaAffinityEnabled()) {
        active_config =
            AttachBatchHcaAffinity(base_config, ops, active_indices);
    } else if (active_indices.size() != ops.size() &&
               (base_config.group_ids || base_config.session_ids ||
                base_config.residency_affinity_ids ||
                base_config.per_key_preferred_hca_names)) {
        active_config = base_config.ForKeySubset(active_indices);
    }
    const auto& config = active_config ? *active_config : base_config;
    auto start_responses =
        master_client_.BatchUpsertStart(keys, slice_lengths, config);

    // Ensure response size matches request size
    if (start_responses.size() != active_indices.size()) {
        LOG(ERROR) << "BatchUpsertStart response size mismatch: expected "
                   << active_indices.size() << ", got "
                   << start_responses.size();
        for (size_t index : active_indices) {
            auto& op = ops[index];
            op.SetError(ErrorCode::RPC_FAIL,
                        "BatchUpsertStart response size mismatch");
        }
        return;
    }

    // Process individual responses with robust error handling
    for (size_t i = 0; i < active_indices.size(); ++i) {
        auto& op = ops[active_indices[i]];
        op.InitializeRequestedReplicas(config);
        if (!start_responses[i]) {
            if (start_responses[i].error() == ErrorCode::INVALID_PARAMS) {
                op.service_metric_excluded = true;
            }
            op.SetTerminalError(start_responses[i].error(),
                                PutOperationState::MASTER_FAILED,
                                "Master failed to start upsert operation");
        } else {
            op.replicas = std::move(start_responses[i].value());
            op.RecordAllocatedReplicas();
            if (!HasExpectedReplicaAllocation(config, op.transfer_summary)) {
                op.SetTerminalError(ErrorCode::NO_AVAILABLE_HANDLE,
                                    PutOperationState::MASTER_FAILED,
                                    "Allocated replicas do not satisfy "
                                    "requested replica policy");
                continue;
            }
            VLOG(1) << "Successfully started upsert for key " << op.key
                    << " with " << op.replicas.size() << " replicas";
        }
    }
}

void Client::SubmitTransfers(std::vector<PutOperation>& ops,
                             bool group_by_target) {
    if (std::all_of(ops.begin(), ops.end(),
                    [](const PutOperation& op) { return op.IsResolved(); })) {
        return;
    }
    if (!transfer_submitter_) {
        LOG(ERROR) << "TransferSubmitter not initialized";
        for (auto& op : ops) {
            if (op.IsResolved()) {
                continue;
            }
            op.SetTerminalError(ErrorCode::INVALID_PARAMS,
                                PutOperationState::TRANSFER_FAILED,
                                "TransferSubmitter not initialized");
        }
        return;
    }

    struct TargetWriteGroup {
        std::vector<Replica::Descriptor> replicas;
        std::vector<std::vector<Slice>> slices;
        std::vector<PutOperation*> ops;
    };
    std::unordered_map<std::string, TargetWriteGroup> target_groups;

    for (auto& op : ops) {
        // Skip operations that already failed in previous stages
        if (op.IsResolved()) {
            continue;
        }

        // Skip operations that don't have replicas (failed in StartBatchPut)
        if (op.replicas.empty()) {
            op.SetTerminalError(ErrorCode::INTERNAL_ERROR,
                                PutOperationState::MASTER_FAILED,
                                "No replicas available for transfer");
            continue;
        }

        // We must deal with disk replica first, then the disk putrevoke/putend
        // can be called surely
        if (storage_backend_) {
            for (auto it = op.replicas.rbegin(); it != op.replicas.rend();
                 ++it) {
                const auto& replica = *it;
                if (replica.is_disk_replica()) {
                    auto disk_descriptor = replica.get_disk_descriptor();
                    PutToLocalFile(op.key, op.slices, disk_descriptor);
                    break;  // Only one disk replica is needed
                }
            }
        }

        for (size_t replica_idx = 0; replica_idx < op.replicas.size();
             ++replica_idx) {
            const auto& replica = op.replicas[replica_idx];
            if (group_by_target && replica.is_memory_replica() &&
                CalculateSliceSize(op.slices) ==
                    replica.get_memory_descriptor().buffer_descriptor.size_) {
                // A size mismatch would fail the whole group in submit_batch,
                // so such a replica stays on the per-key path and fails alone.
                auto& group =
                    target_groups[replica.get_memory_descriptor()
                                      .buffer_descriptor.transport_endpoint_];
                group.replicas.push_back(replica);
                group.slices.push_back(op.slices);
                group.ops.push_back(&op);
                continue;
            }
            if (replica.is_memory_replica() || replica.is_nof_replica()) {
                const auto replica_type = replica.is_memory_replica()
                                              ? ReplicaType::MEMORY
                                              : ReplicaType::NOF_SSD;
                std::optional<TransferFuture> submit_result;
                if (replica.is_nof_replica()) {
                    auto contiguous_range = GetContiguousSliceRange(op.slices);
                    if (!contiguous_range.has_value()) {
                        std::string failure_context =
                            "NoF transfer requires contiguous slices for "
                            "replica " +
                            std::to_string(replica_idx);
                        op.transfer_summary.RecordFailure(
                            replica_type, ErrorCode::INVALID_PARAMS);
                        op.AppendFailureContext(failure_context);
                        continue;
                    }
                    submit_result = transfer_submitter_->submit(
                        replica, op.slices, TransferRequest::WRITE,
                        contiguous_range->ptr, contiguous_range->size,
                        TransferIntent::kUnspecified);
                } else {
                    submit_result = transfer_submitter_->submit(
                        replica, op.slices, TransferRequest::WRITE, nullptr, 0,
                        TransferIntent::kUnspecified);
                }

                if (!submit_result) {
                    std::string failure_context =
                        "Failed to submit transfer for replica " +
                        std::to_string(replica_idx);
                    op.transfer_summary.RecordFailure(replica_type,
                                                      ErrorCode::TRANSFER_FAIL);
                    op.AppendFailureContext(failure_context);
                    continue;
                }

                op.pending_transfers.emplace_back(
                    replica_type, std::move(submit_result.value()));
            }
        }

        VLOG(1) << "Submitted " << op.pending_transfers.size()
                << " transfers for key " << op.key;
    }

    for (auto& [endpoint, group] : target_groups) {
        auto submit_result = transfer_submitter_->submit_batch(
            group.replicas, group.slices, TransferRequest::WRITE,
            TransferIntent::kUnspecified);
        for (auto* op : group.ops) {
            if (!submit_result) {
                op->transfer_summary.RecordFailure(ReplicaType::MEMORY,
                                                   ErrorCode::TRANSFER_FAIL);
                op->AppendFailureContext("Failed to submit batch transfer to " +
                                         endpoint);
                continue;
            }
            op->pending_transfers.emplace_back(ReplicaType::MEMORY,
                                               submit_result->share());
        }
        VLOG(1) << "Submitted batch write of " << group.ops.size()
                << " replicas to " << endpoint;
    }
}

void Client::WaitForTransfers(std::vector<PutOperation>& ops,
                              bool drain_sources) {
    for (auto& op : ops) {
        // Skip operations that already failed or completed
        if (op.IsResolved()) {
            continue;
        }

        for (size_t i = 0; i < op.pending_transfers.size(); ++i) {
            auto& pending_transfer = op.pending_transfers[i];
            auto& future = pending_transfer.future;
            auto transfer_result =
                drain_sources ? future.getAndDrain() : future.get();
            if (transfer_result != ErrorCode::OK) {
                op.transfer_summary.RecordFailure(pending_transfer.replica_type,
                                                  transfer_result);
                std::string error_context =
                    "Transfer " + std::to_string(i) + " failed";
                op.AppendFailureContext(error_context);
            } else {
                op.transfer_summary.RecordSuccess(
                    pending_transfer.replica_type);
            }
        }

        VLOG(1) << "Transfers finished for key " << op.key << ", success(mem="
                << op.transfer_summary.successful_memory_transfers
                << ", nof=" << op.transfer_summary.successful_nof_transfers
                << "), fail(mem=" << op.transfer_summary.failed_memory_transfers
                << ", nof=" << op.transfer_summary.failed_nof_transfers << ")";
    }
}

std::vector<ErrorCode> Client::WriteDfsReplicas(
    const std::vector<std::string>& keys,
    const std::vector<const std::vector<Slice>*>& slice_lists,
    const std::vector<DistributedFSDescriptor>& descriptors,
    std::shared_ptr<DistributedStorageBackend> backend,
    std::chrono::milliseconds staging_wait) {
    if (keys.size() != slice_lists.size() ||
        keys.size() != descriptors.size()) {
        return std::vector<ErrorCode>(keys.size(), ErrorCode::INVALID_PARAMS);
    }
    if (keys.empty()) {
        return {};
    }
    if (!backend) backend = dfs_storage_backend_;
    if (!backend) {
        LOG(ERROR) << "DFS backend is unavailable for synchronous write";
        if (auto* dfs_metric = GetDfsMetricPtr()) {
            dfs_metric->RecordWriteErrors(toString(ErrorCode::DFS_SERVICE_UNAVAILABLE), static_cast<int64_t>(keys.size()));
        }
        return std::vector<ErrorCode>(keys.size(),
                                      ErrorCode::DFS_SERVICE_UNAVAILABLE);
    }

    auto* dfs_metric = GetDfsMetricPtr();
    std::vector<ErrorCode> results(keys.size(), ErrorCode::OK);
    std::vector<DfsWriteRequest> requests;
    std::vector<size_t> request_indices;
    std::vector<std::unique_ptr<BufferHandle>> staging_buffers;
    requests.reserve(keys.size());
    request_indices.reserve(keys.size());

    auto runtime_accelerator =
        device::GetAcceleratorRegistry().RuntimeAccelerators();
    const auto staging_deadline =
        staging_wait == std::chrono::milliseconds::max()
            ? std::chrono::steady_clock::time_point::max()
            : std::chrono::steady_clock::now() + staging_wait;
    const auto remaining_wait = [&]() -> std::chrono::milliseconds {
        if (staging_wait == std::chrono::milliseconds::max()) {
            return staging_wait;
        }
        return std::chrono::duration_cast<std::chrono::milliseconds>(std::max(
            staging_deadline - std::chrono::steady_clock::now(),
            std::chrono::steady_clock::duration::zero()));
    };
    const auto flush_requests = [&]() {
        if (requests.empty()) return;
        const auto write_started = std::chrono::steady_clock::now();
        auto write_results = backend->BatchWrite(requests);
        const double write_duration_seconds =
            std::chrono::duration<double>(std::chrono::steady_clock::now() -
                                          write_started)
                .count();
        uint64_t successful_bytes = 0;
        int64_t successful_keys = 0;
        bool batch_succeeded = write_results.size() == requests.size();
        if (!batch_succeeded) {
            LOG(ERROR) << "DFS BatchWrite response size mismatch: expected "
                       << requests.size() << ", got " << write_results.size();
            for (size_t index : request_indices) {
                results[index] = ErrorCode::INTERNAL_ERROR;
            }
        } else {
            for (size_t request = 0; request < write_results.size();
                 ++request) {
                results[request_indices[request]] =
                    write_results[request]
                        ? ErrorCode::OK
                        : write_results[request].error();
                if (write_results[request]) {
                    ++successful_keys;
                    for (const auto& slice : requests[request].slices) {
                        successful_bytes += slice.size;
                    }
                }
            }
        }
        if (dfs_metric) {
            if (successful_keys > 0) dfs_metric->ObserveWrite(successful_keys, successful_bytes, static_cast<uint64_t>(write_duration_seconds * 1e6));
        }
        ObserveDirectIo("write", DirectStorageMetricSource(ReplicaType::DFS),
                        batch_succeeded &&
                            std::all_of(write_results.begin(),
                                        write_results.end(),
                                        [](const auto& result) {
                                            return result.has_value();
                                        }),
                        successful_bytes, write_duration_seconds);
        requests.clear();
        request_indices.clear();
        staging_buffers.clear();
    };
    for (size_t i = 0; i < keys.size(); ++i) {
        if (slice_lists[i] == nullptr) {
            results[i] = ErrorCode::INVALID_PARAMS;
            continue;
        }

        // Validate every slice up front. Rejecting a bad argument here avoids
        // staging a buffer, flushing pending requests, or even waiting out the
        // arena timeout only to report INVALID_PARAMS afterwards.
        size_t payload_size = 0;
        bool size_overflow = false;
        bool invalid_slice = false;
        for (const auto& slice : *slice_lists[i]) {
            if (slice.size != 0 && slice.ptr == nullptr) {
                LOG(ERROR) << "Null slice for synchronous DFS write of key "
                           << keys[i];
                invalid_slice = true;
                break;
            }
            if (slice.size >
                std::numeric_limits<size_t>::max() - payload_size) {
                size_overflow = true;
                break;
            }
            payload_size += slice.size;
        }
        if (invalid_slice) {
            results[i] = ErrorCode::INVALID_PARAMS;
            continue;
        }
        if (size_overflow || payload_size == 0) {
            results[i] = ErrorCode::INVALID_PARAMS;
            continue;
        }

        // Only objects that mix in device memory need staging: their GPU
        // slices must be copied to host anyway, and staging the whole object
        // once keeps every slice pointing into the same allocation for the
        // lifetime of the write. A purely host object keeps referencing the
        // caller's slices, so it never consumes unified buffer space and is
        // not limited by it.
        bool has_device_slice = false;
        for (const auto& slice : *slice_lists[i]) {
            if (slice.size != 0 && slice.ptr != nullptr &&
                runtime_accelerator.FindDeviceForPointer(slice.ptr) !=
                    nullptr) {
                has_device_slice = true;
                break;
            }
        }
        if (!has_device_slice) {
            std::vector<Slice> host_slices;
            host_slices.reserve(slice_lists[i]->size());
            for (const auto& slice : *slice_lists[i]) {
                host_slices.emplace_back(slice);
            }
            requests.push_back(
                DfsWriteRequest{keys[i], descriptors[i], std::move(host_slices)});
            request_indices.push_back(i);
            continue;
        }

        bool retry_after_flush = true;
        for (;;) {
            std::vector<Slice> host_slices;
            host_slices.reserve(slice_lists[i]->size());
            bool staging_succeeded = true;
            bool flushed_for_retry = false;
            bool request_exceeds_limit = false;
            bool stage_timed_out = false;
            auto staging_buffer =
                unified_buffer_allocator_
                    ? unified_buffer_allocator_->allocate_aligned_wait(
                          payload_size, dfs_write_alignment_,
                          DfsBufferUsageKind::kWrite,
                          requests.empty() ? remaining_wait()
                                           : std::chrono::milliseconds::zero(),
                          &stage_timed_out, &request_exceeds_limit)
                    : std::nullopt;
            if (!staging_buffer && !requests.empty() && retry_after_flush &&
                !request_exceeds_limit) {
                flush_requests();
                retry_after_flush = false;
                flushed_for_retry = true;
            } else if (!staging_buffer) {
                results[i] = ErrorCode::NO_AVAILABLE_HANDLE;
                LOG(ERROR) << "DFS_UNIFIED_BUFFER_ALLOCATION_FAILED kind=write "
                           << "mode=synchronous size=" << payload_size
                           << " reason="
                           << (request_exceeds_limit
                                   ? "request_exceeds_limit"
                                   : (stage_timed_out ? "timeout"
                                                      : "allocator_failure"))
                           << ", "
                           << DescribeUnifiedBufferState(unified_buffer_allocator_);
                ObserveUnifiedDfsBufferAllocationFailure(
                    DfsBufferUsageKind::kWrite);
                staging_succeeded = false;
            }
            if (flushed_for_retry) continue;
            if (!staging_succeeded) break;

            const auto staging_start = std::chrono::steady_clock::now();
            char* staging_base = static_cast<char*>(staging_buffer->ptr());
            size_t staging_offset = 0;
            for (const auto& slice : *slice_lists[i]) {
                // Null pointers were rejected before the staging attempt.
                device::PointerInfo info{};
                auto* device = slice.ptr == nullptr
                                   ? nullptr
                                   : runtime_accelerator.FindDeviceForPointer(
                                         slice.ptr, &info);
                char* destination = staging_base + staging_offset;
                if (device != nullptr) {
                    device->SetContext(info.device_id);
                    if (!device->Copy(destination, slice.ptr, slice.size,
                                      device::CopyDirection::kDeviceToHost)) {
                        LOG(ERROR) << "DFS D2H staging failed for key "
                                   << keys[i];
                        results[i] = ErrorCode::TRANSFER_FAIL;
                        staging_succeeded = false;
                        break;
                    }
                } else if (slice.size != 0) {
                    std::memcpy(destination, slice.ptr, slice.size);
                }
                host_slices.emplace_back(Slice{destination, slice.size});
                staging_offset += slice.size;
            }
            if (dfs_metric) dfs_metric->ObserveWriteStaging(elapsed_us_since(staging_start));
            if (!staging_succeeded) break;

            requests.push_back(
                DfsWriteRequest{keys[i], descriptors[i], std::move(host_slices)});
            request_indices.push_back(i);
            staging_buffers.push_back(
                std::make_unique<BufferHandle>(std::move(*staging_buffer)));
            break;
        }
    }

    flush_requests();
    if (dfs_metric) {
        for (auto result : results) {
            if (result != ErrorCode::OK) dfs_metric->RecordWriteErrors(toString(result));
        }
    }
    return results;
}

void Client::SubmitDfsWrites(std::vector<PutOperation>& ops, bool is_upsert,
                             bool allow_async, const DfsWritePlan& write) {
    const auto dfs_started = std::chrono::steady_clock::now();
    auto backend = dfs_storage_backend_;
    uint64_t total_dfs_payload_bytes = 0;
    for (const auto& op : ops) {
        if (op.IsResolved() ||
            op.transfer_summary.allocated_dfs_replicas == 0 ||
            !NonDfsTransfersSucceeded(op.transfer_summary)) {
            continue;
        }
        for (const auto& slice : op.slices) {
            SaturatingAddBytes(slice.size, &total_dfs_payload_bytes);
        }
    }
    const auto timeout_ms = DfsBatchPutTimeoutMs(
        dfs_batch_put_timeout_ms_, total_dfs_payload_bytes,
        dfs_batch_timeout_fixed_ms_.load(std::memory_order_acquire));
    const auto deadline =
        dfs_batch_put_timeout_ms_ == 0
            ? std::chrono::steady_clock::time_point::max()
            : DfsIoDeadlineFromNow(timeout_ms);
    const bool async_write =
        allow_async && backend &&
        backend->GetAllocatorType() == DfsAllocatorType::BUCKET;
    if (!async_write || !metadata_client_->dfs().split_writes) {
        std::vector<size_t> all_indices(ops.size());
        std::iota(all_indices.begin(), all_indices.end(), 0);
        SubmitDfsWriteChunk(ops, all_indices, is_upsert, allow_async, deadline,
                            nullptr, nullptr, dfs_started, timeout_ms, write);
        return;
    }

    auto* dfs_metric = GetDfsMetricPtr();
    const size_t chunk_limit = dfs_write_chunk_size_;
    std::vector<std::vector<size_t>> chunks;
    std::vector<size_t> chunk;
    size_t chunk_bytes = 0;
    uint64_t total_payload_bytes = 0;
    const auto flush_chunk = [&]() {
        if (!chunk.empty()) {
            chunks.push_back(std::move(chunk));
            chunk.clear();
            chunk_bytes = 0;
        }
    };

    for (size_t i = 0; i < ops.size(); ++i) {
        auto& op = ops[i];
        if (op.IsResolved() ||
            op.transfer_summary.allocated_dfs_replicas == 0) {
            continue;
        }
        if (!NonDfsTransfersSucceeded(op.transfer_summary)) {
            if (dfs_metric) dfs_metric->RecordSkippedWrites(1);
            continue;
        }
        size_t object_bytes = 0;
        bool overflow = false;
        for (const auto& slice : op.slices) {
            if (slice.size > std::numeric_limits<size_t>::max() - object_bytes) {
                overflow = true;
                break;
            }
            object_bytes += slice.size;
        }
        if (overflow || object_bytes > chunk_limit) {
            op.transfer_summary.RecordFailure(ReplicaType::DFS,
                                              ErrorCode::TRANSFER_FAIL);
            op.AppendFailureContext("DFS object exceeds staging chunk limit");
            if (dfs_metric) {
                dfs_metric->RecordWriteErrors(
                    toString(ErrorCode::TRANSFER_FAIL));
            }
            continue;
        }
        if (total_payload_bytes <=
            std::numeric_limits<uint64_t>::max() - object_bytes) {
            total_payload_bytes += object_bytes;
        } else {
            total_payload_bytes = std::numeric_limits<uint64_t>::max();
        }
        if (!chunk.empty() && object_bytes > chunk_limit - chunk_bytes) {
            flush_chunk();
        }
        chunk.push_back(i);
        chunk_bytes += object_bytes;
    }
    flush_chunk();

    if (dfs_read_trace_enabled()) {
        LOG(INFO) << "Async DFS write batch: total_payload_bytes="
                  << total_payload_bytes << ", chunks=" << chunks.size()
                  << ", chunk_limit_bytes=" << chunk_limit
                  << ", timeout_ms=" << timeout_ms;
    }

    for (size_t chunk_index = 0; chunk_index < chunks.size(); ++chunk_index) {
        bool staging_timed_out = false;
        bool staging_exceeds_limit = false;
        SubmitDfsWriteChunk(ops, chunks[chunk_index], is_upsert, allow_async,
                            deadline, &staging_timed_out,
                            &staging_exceeds_limit, dfs_started, timeout_ms,
                            write);
        if (staging_exceeds_limit) {
            LOG(WARNING) << "DFS staging request exceeds the unified buffer "
                            "limit; refusing chunk "
                         << chunk_index;
            continue;
        }
        if (staging_timed_out) {
            LOG(WARNING) << "DFS write staging allocation wait timed out; "
                         << "refusing remaining "
                         << chunks.size() - chunk_index - 1 << " chunks";
            for (size_t remaining = chunk_index + 1;
                 remaining < chunks.size(); ++remaining) {
                for (const size_t op_index : chunks[remaining]) {
                    auto& op = ops[op_index];
                    if (!op.IsResolved() &&
                        op.transfer_summary.allocated_dfs_replicas > 0) {
                        op.transfer_summary.RecordFailure(
                            ReplicaType::DFS, ErrorCode::TRANSFER_FAIL);
                        op.AppendFailureContext(
                            "DFS staging allocation wait timed out");
                        if (dfs_metric) {
                            dfs_metric->RecordWriteErrors(
                                toString(ErrorCode::TRANSFER_FAIL));
                        }
                    }
                }
            }
            break;
        }
    }
}

void Client::FinalizeBatchPut(std::vector<PutOperation>& ops,
                              bool allow_memory_only_fallback) {
    // All allocations in this Start batch came from the same master. Fence
    // finalization even when a group contains memory-only objects as well.
    UUID dfs_epoch{};
    for (const auto& op : ops) {
        const auto epoch = DfsWriteEpoch(op.replicas);
        if (epoch != UUID{}) {
            dfs_epoch = epoch;
            break;
        }
    }

    struct BatchFinalizeGroup {
        std::vector<std::string> keys;
        std::vector<size_t> indices;
        // Per-key DFS allocation identity, echoed back so the master can drop
        // a completion whose allocation the key has already replaced. 0 means
        // the op had no DFS replica.
        std::vector<uint64_t> dfs_generations;
    };

    BatchFinalizeGroup end_all_group;
    BatchFinalizeGroup end_memory_group;
    BatchFinalizeGroup end_nof_group;
    BatchFinalizeGroup end_dfs_group;
    BatchFinalizeGroup revoke_all_group;
    BatchFinalizeGroup revoke_memory_group;
    BatchFinalizeGroup revoke_nof_group;
    BatchFinalizeGroup revoke_dfs_group;

    std::vector<size_t> pending_finalize_actions(ops.size(), 0);
    std::vector<bool> should_succeed(ops.size(), false);
    std::vector<ErrorCode> terminal_errors(ops.size(), ErrorCode::OK);
    std::vector<std::optional<ErrorCode>> finalize_rpc_errors(ops.size());

    auto add_group_entry = [&ops](BatchFinalizeGroup& group,
                                  const std::string& key, size_t index) {
        group.keys.emplace_back(key);
        group.indices.emplace_back(index);
        group.dfs_generations.emplace_back(
            DfsAllocationGeneration(ops[index].replicas).value_or(0));
    };

    auto add_finalize_action =
        [&](const std::optional<ReplicaType>& replica_type, bool is_end,
            const std::string& key, size_t index) {
            if (!replica_type.has_value()) {
                return;
            }
            switch (*replica_type) {
                case ReplicaType::ALL:
                    add_group_entry(is_end ? end_all_group : revoke_all_group,
                                    key, index);
                    ++pending_finalize_actions[index];
                    break;
                case ReplicaType::MEMORY:
                    add_group_entry(
                        is_end ? end_memory_group : revoke_memory_group, key,
                        index);
                    ++pending_finalize_actions[index];
                    break;
                case ReplicaType::NOF_SSD:
                    add_group_entry(is_end ? end_nof_group : revoke_nof_group,
                                    key, index);
                    ++pending_finalize_actions[index];
                    break;
                case ReplicaType::DFS:
                    add_group_entry(is_end ? end_dfs_group : revoke_dfs_group,
                                    key, index);
                    ++pending_finalize_actions[index];
                    break;
                default:
                    LOG(ERROR) << "Unexpected replica type in batch finalize: "
                               << *replica_type;
                    finalize_rpc_errors[index] = ErrorCode::INVALID_PARAMS;
                    break;
            }
        };

    auto complete_finalize_action = [&](size_t index) {
        if (pending_finalize_actions[index] > 0) {
            --pending_finalize_actions[index];
        }
    };

    auto allocated_revoke_type = [](const ReplicaTransferSummary& summary) {
        const size_t types =
            static_cast<size_t>(summary.allocated_memory_replicas > 0) +
            static_cast<size_t>(summary.allocated_nof_replicas > 0) +
            static_cast<size_t>(summary.allocated_dfs_replicas > 0);
        if (types != 1) {
            return ReplicaType::ALL;
        }
        if (summary.allocated_memory_replicas > 0) {
            return ReplicaType::MEMORY;
        }
        return summary.allocated_nof_replicas > 0 ? ReplicaType::NOF_SSD
                                                  : ReplicaType::DFS;
    };

    for (size_t i = 0; i < ops.size(); ++i) {
        auto& op = ops[i];
        if (op.IsResolved()) {
            if (!op.IsSuccessful() && !op.replicas.empty()) {
                terminal_errors[i] = op.result.has_value()
                                         ? ErrorCode::INTERNAL_ERROR
                                         : op.result.error();
                add_finalize_action(allocated_revoke_type(op.transfer_summary),
                                    false, op.key, i);
            }
            continue;
        }
        if (op.replicas.empty()) {
            op.SetTerminalError(ErrorCode::INTERNAL_ERROR,
                                PutOperationState::MASTER_FAILED,
                                "Operation has no replicas to finalize");
            continue;
        }

        const auto finalize_decision = DetermineFinalizeDecision(
            op.ToReplicateConfig(), op.transfer_summary,
            /*allow_missing_dfs=*/true, allow_memory_only_fallback,
            /*allow_missing_memory=*/true);
        should_succeed[i] = finalize_decision.success;
        terminal_errors[i] = finalize_decision.error;
        add_finalize_action(finalize_decision.end_type, true, op.key, i);
        const auto revoke_type =
            finalize_decision.revoke_type == ReplicaType::ALL
                ? std::optional<ReplicaType>(
                      allocated_revoke_type(op.transfer_summary))
                : finalize_decision.revoke_type;
        add_finalize_action(revoke_type, false, op.key, i);
    }

    auto process_end_group = [&](BatchFinalizeGroup& group,
                                 ReplicaType replica_type) {
        if (group.keys.empty()) {
            return;
        }
        std::vector<ObjectMetaV2> object_metas;
        object_metas.reserve(group.indices.size());
        for (size_t i = 0; i < group.indices.size(); ++i) {
            object_metas.emplace_back(ObjectMetaV2{
                group.keys[i], ops[group.indices[i]].object_checksum,
                group.dfs_generations[i]});
        }
        auto responses = master_client_.BatchPutEndV2(object_metas,
                                                      replica_type, dfs_epoch);
        if (responses.size() != group.keys.size()) {
            for (size_t idx : group.indices) {
                finalize_rpc_errors[idx] = ErrorCode::RPC_FAIL;
                complete_finalize_action(idx);
            }
            return;
        }
        for (size_t i = 0; i < responses.size(); ++i) {
            const size_t op_idx = group.indices[i];
            if (!responses[i]) {
                finalize_rpc_errors[op_idx] = responses[i].error();
                LOG(ERROR) << "Failed to BatchPutEnd key " << group.keys[i]
                           << ": " << toString(responses[i].error());
                complete_finalize_action(op_idx);
                continue;
            }
            complete_finalize_action(op_idx);
        }
    };

    auto process_revoke_group = [&](BatchFinalizeGroup& group,
                                    ReplicaType replica_type,
                                    bool best_effort = false) {
        if (group.keys.empty()) {
            return;
        }
        std::vector<RevokeObjectMetaV2> object_metas;
        object_metas.reserve(group.keys.size());
        for (size_t i = 0; i < group.keys.size(); ++i) {
            object_metas.emplace_back(RevokeObjectMetaV2{
                group.keys[i], group.dfs_generations[i]});
        }
        auto responses = master_client_.BatchPutRevokeV2(
            object_metas, replica_type, dfs_epoch);
        if (responses.size() != group.keys.size()) {
            for (size_t idx : group.indices) {
                if (!best_effort) {
                    finalize_rpc_errors[idx] = ErrorCode::RPC_FAIL;
                }
                complete_finalize_action(idx);
            }
            return;
        }
        for (size_t i = 0; i < responses.size(); ++i) {
            const size_t op_idx = group.indices[i];
            if (!responses[i]) {
                if (!best_effort) {
                    finalize_rpc_errors[op_idx] = responses[i].error();
                }
                LOG(ERROR) << "Failed to BatchPutRevoke key " << group.keys[i]
                           << ": " << toString(responses[i].error());
                complete_finalize_action(op_idx);
                continue;
            }
            complete_finalize_action(op_idx);
        }
    };

    process_end_group(end_all_group, ReplicaType::ALL);
    process_end_group(end_memory_group, ReplicaType::MEMORY);
    process_end_group(end_nof_group, ReplicaType::NOF_SSD);
    process_end_group(end_dfs_group, ReplicaType::DFS);
    process_revoke_group(revoke_all_group, ReplicaType::ALL);
    process_revoke_group(revoke_memory_group, ReplicaType::MEMORY);
    process_revoke_group(revoke_nof_group, ReplicaType::NOF_SSD);
    // A DFS cleanup failure must not turn an already published memory replica
    // into a failed BatchPut. The master reclaims a stranded PROCESSING DFS
    // replica through its put-start timeout.
    process_revoke_group(revoke_dfs_group, ReplicaType::DFS,
                         /*best_effort=*/true);

    auto append_finalize_error_context = [&](PutOperation& op, size_t index) {
        if (finalize_rpc_errors[index].has_value()) {
            op.AppendFailureContext("Batch finalization RPC failed: " +
                                    toString(*finalize_rpc_errors[index]));
        }
        if (pending_finalize_actions[index] != 0) {
            op.AppendFailureContext(
                "Operation has unfinished finalize actions");
        }
    };

    for (size_t i = 0; i < ops.size(); ++i) {
        auto& op = ops[i];
        if (op.IsResolved()) {
            if (!op.IsSuccessful()) {
                append_finalize_error_context(op, i);
            }
            continue;
        }
        if (finalize_rpc_errors[i].has_value() ||
            pending_finalize_actions[i] != 0) {
            if (!should_succeed[i] && terminal_errors[i] != ErrorCode::OK) {
                append_finalize_error_context(op, i);
                op.SetTerminalError(
                    terminal_errors[i], PutOperationState::TRANSFER_FAILED,
                    op.failure_context.value_or(
                        "Replica transfer failed before finalize"));
            } else if (finalize_rpc_errors[i].has_value()) {
                op.SetTerminalError(*finalize_rpc_errors[i],
                                    PutOperationState::FINALIZE_FAILED,
                                    "Batch finalization RPC failed");
            } else {
                op.SetTerminalError(
                    ErrorCode::INTERNAL_ERROR,
                    PutOperationState::FINALIZE_FAILED,
                    "Operation has unfinished finalize actions");
            }
            continue;
        }
        if (should_succeed[i]) {
            op.SetSuccess();
            continue;
        }
        op.SetTerminalError(terminal_errors[i],
                            PutOperationState::TRANSFER_FAILED,
                            op.failure_context.value_or(
                                "Replica transfer failed before finalize"));
    }
}

void Client::FinalizeBatchUpsert(std::vector<PutOperation>& ops) {
    // All allocations in this Start batch came from the same master. Fence
    // finalization even when a group contains memory-only objects as well.
    UUID dfs_epoch{};
    for (const auto& op : ops) {
        const auto epoch = DfsWriteEpoch(op.replicas);
        if (epoch != UUID{}) {
            dfs_epoch = epoch;
            break;
        }
    }

    std::vector<ObjectMeta> successful_object_metas;
    std::vector<size_t> successful_indices;
    std::vector<std::string> failed_keys;
    std::vector<size_t> failed_indices;

    successful_object_metas.reserve(ops.size());
    successful_indices.reserve(ops.size());
    failed_keys.reserve(ops.size());
    failed_indices.reserve(ops.size());

    for (size_t i = 0; i < ops.size(); ++i) {
        auto& op = ops[i];
        if (!op.IsResolved() && !op.replicas.empty() &&
            HasExpectedReplicaAllocation(op.ToReplicateConfig(),
                                         op.transfer_summary) &&
            AllAllocatedTransfersSucceeded(op.transfer_summary)) {
            successful_object_metas.emplace_back(
                ObjectMeta{op.key, op.object_checksum});
            successful_indices.emplace_back(i);
            continue;
        }

        if (!op.IsResolved() && !op.replicas.empty()) {
            const auto error = op.transfer_summary.first_error == ErrorCode::OK
                                   ? ErrorCode::TRANSFER_FAIL
                                   : op.transfer_summary.first_error;
            op.SetTerminalError(
                error, PutOperationState::TRANSFER_FAILED,
                op.failure_context.value_or(
                    "Replica transfer failed before upsert finalize"));
        }
        if (!op.IsSuccessful() && !op.replicas.empty()) {
            failed_keys.emplace_back(op.key);
            failed_indices.emplace_back(i);
        }
    }

    // Process successful operations
    std::vector<std::string> finalized_keys;
    if (!successful_object_metas.empty()) {
        finalized_keys.reserve(successful_object_metas.size());
        auto end_responses =
            master_client_.BatchUpsertEnd(successful_object_metas, dfs_epoch);
        if (end_responses.size() != successful_object_metas.size()) {
            LOG(ERROR) << "BatchUpsertEnd response size mismatch: expected "
                       << successful_object_metas.size() << ", got "
                       << end_responses.size();
            for (size_t idx : successful_indices) {
                ops[idx].SetError(ErrorCode::RPC_FAIL,
                                  "BatchUpsertEnd response size mismatch");
            }
        } else {
            for (size_t i = 0; i < end_responses.size(); ++i) {
                const size_t op_idx = successful_indices[i];
                if (!end_responses[i]) {
                    LOG(ERROR) << "Failed to finalize upsert for key "
                               << successful_object_metas[i].key << ": "
                               << toString(end_responses[i].error());
                    ops[op_idx].SetError(end_responses[i].error(),
                                         "BatchUpsertEnd failed");
                } else {
                    ops[op_idx].SetSuccess();
                    finalized_keys.emplace_back(successful_object_metas[i].key);
                    VLOG(1) << "Successfully completed upsert for key "
                            << successful_object_metas[i].key;
                }
            }
        }
    }

    // Success-side invalidation for finalized upserts only: a concurrent read
    // between StartBatchUpsert()'s pre-invalidation and BatchUpsertEnd could
    // have read the old value and submitted an async hot-cache fill with a
    // still-valid token. Invalidate again now that the new values are
    // committed so those stale fills cannot publish.
    if (hot_cache_ && !finalized_keys.empty()) {
        hot_cache_->RemoveHotKeys(finalized_keys);
    }

    // Process failed operations that need cleanup
    if (!failed_keys.empty()) {
        auto revoke_responses =
            master_client_.BatchUpsertRevoke(failed_keys, dfs_epoch);
        if (revoke_responses.size() != failed_keys.size()) {
            LOG(ERROR) << "BatchUpsertRevoke response size mismatch: expected "
                       << failed_keys.size() << ", got "
                       << revoke_responses.size();
            for (size_t idx : failed_indices) {
                ops[idx].SetError(ErrorCode::RPC_FAIL,
                                  "BatchUpsertRevoke response size mismatch");
            }
        } else {
            for (size_t i = 0; i < revoke_responses.size(); ++i) {
                const size_t op_idx = failed_indices[i];
                if (!revoke_responses[i]) {
                    LOG(ERROR)
                        << "Failed to revoke upsert for key " << failed_keys[i]
                        << ": " << toString(revoke_responses[i].error());
                    std::string original_context =
                        ops[op_idx].failure_context.value_or("unknown error");
                    ops[op_idx].failure_context =
                        original_context + "; revoke also failed";
                } else {
                    LOG(INFO) << "Successfully revoked failed upsert for key "
                              << failed_keys[i];
                }
            }
        }
    }

    // Ensure all operations have definitive results
    for (auto& op : ops) {
        if (!op.IsResolved()) {
            op.SetError(ErrorCode::INTERNAL_ERROR,
                        "Operation not resolved after finalization");
            LOG(ERROR) << "Operation for key " << op.key
                       << " was not properly resolved";
        }
    }
}

std::vector<tl::expected<void, ErrorCode>> Client::CollectResults(
    const std::vector<PutOperation>& ops) {
    constexpr size_t kMaxFailureSamplesPerError = 3;
    struct FailureSummary {
        size_t count = 0;
        std::vector<std::string> key_samples;
    };

    std::vector<tl::expected<void, ErrorCode>> results;
    results.reserve(ops.size());

    int no_available_handle_count = 0;
    std::map<ErrorCode, FailureSummary> failures;
    for (const auto& op : ops) {
        // With the new structure, result is always set (never nullopt)
        results.emplace_back(op.result);
        auto& result = results.back();

        // Additional validation and logging for debugging
        if (!result.has_value()) {
            // If error == object already exist, consider as ok (Put semantics).
            // UpsertStart never returns this error, so this branch is
            // unreachable for BatchUpsert — kept for BatchPut compatibility.
            if (result.error() == ErrorCode::OBJECT_ALREADY_EXISTS) {
                result = {};
                continue;
            }
            if (result.error() == ErrorCode::NO_AVAILABLE_HANDLE) {
                no_available_handle_count++;
            } else {
                auto& summary = failures[result.error()];
                ++summary.count;
                if (summary.key_samples.size() < kMaxFailureSamplesPerError) {
                    summary.key_samples.push_back(
                        op.key + (op.failure_context
                                      ? " (" + *op.failure_context + ")"
                                      : ""));
                }
            }
        } else {
            VLOG(1) << "Operation for key " << op.key
                    << " completed successfully";
        }
    }
    if (no_available_handle_count > 0) {
        LOG(WARNING) << "BatchPut failed for " << no_available_handle_count
                     << " keys" << PUT_NO_SPACE_HELPER_STR;
    }
    for (const auto& [error, summary] : failures) {
        LOG(ERROR) << "BatchPut failed for " << summary.count
                   << " keys, error=" << toString(error) << ", sample_keys="
                   << boost::algorithm::join(summary.key_samples, ",");
    }

    return results;
}

void Client::StageWriteBuffersForRemoteReplicas(
    std::vector<PutOperation>& ops, const WriteBufferStager& stager) {
    if (!stager) return;

    for (auto& op : ops) {
        if (op.IsResolved() || op.replicas.empty() ||
            std::all_of(op.replicas.begin(), op.replicas.end(),
                        [this](const Replica::Descriptor& replica) {
                            return CanUseLocalMemcpy(replica);
                        })) {
            continue;
        }
        auto staged_slices = stager(op.slices);
        if (!staged_slices) {
            if (staged_slices.error() == ErrorCode::INVALID_PARAMS) {
                op.service_metric_excluded = true;
            }
            op.SetError(staged_slices.error(),
                        "Failed to stage non-local write buffers");
            continue;
        }
        op.slices = std::move(*staged_slices);
        VLOG(1) << "Staged write buffers for non-local replica, key=" << op.key;
    }
}

std::vector<tl::expected<void, ErrorCode>> Client::BatchWriteWhenPreferSameNode(
    std::vector<PutOperation>& ops, bool is_upsert) {
    auto t0 = std::chrono::steady_clock::now();
    std::unordered_map<std::string, PutOperation> seg_to_ops{};
    for (auto& op : ops) {
        if (op.IsResolved()) {
            continue;
        }
        if (op.replicas.empty()) {
            op.SetError(ErrorCode::INTERNAL_ERROR,
                        "No replicas available for transfer");
            continue;
        }
        auto replica = op.replicas[0];
        if (!replica.is_memory_replica()) {
            op.SetError(ErrorCode::INVALID_PARAMS, "only memory is supported.");
            continue;
        }
        auto& memory_descriptor = replica.get_memory_descriptor();
        if (memory_descriptor.buffer_descriptor.size_ == 0) {
            op.SetError(ErrorCode::INVALID_PARAMS, "buffer size is 0.");
            continue;
        }
        auto& buffer_descriptor = memory_descriptor.buffer_descriptor;
        auto seg = buffer_descriptor.transport_endpoint_;
        if (seg_to_ops.find(seg) == seg_to_ops.end()) {
            seg_to_ops.emplace(seg, PutOperation(op.key, op.slices));
        }
        // multiple replica-slices
        seg_to_ops.at(seg).batched_slices.emplace_back(op.slices);
        seg_to_ops.at(seg).replicas.emplace_back(replica);
    }
    std::vector<PutOperation> merged_ops;
    merged_ops.reserve(seg_to_ops.size());
    for (auto& seg_to_op : seg_to_ops) {
        auto& op = seg_to_op.second;
        bool all_transfers_submitted = true;
        std::string failure_context;
        merged_ops.emplace_back(op.key, op.slices);
        auto& merged_op = merged_ops.back();
        merged_op.replicas = op.replicas;
        merged_op.transfer_summary.allocated_memory_replicas = 1;
        auto submit_result = transfer_submitter_->submit_batch(
            op.replicas, op.batched_slices, TransferRequest::WRITE);
        if (!submit_result) {
            failure_context = "Failed to submit batch transfer";
            all_transfers_submitted = false;
        } else {
            merged_op.pending_transfers.emplace_back(
                ReplicaType::MEMORY, std::move(submit_result.value()));
        }
        if (!all_transfers_submitted) {
            LOG(ERROR) << "Transfer submission failed for key " << op.key
                       << ": " << failure_context;
            merged_op.transfer_summary.RecordFailure(ReplicaType::MEMORY,
                                                     ErrorCode::TRANSFER_FAIL);
            merged_op.failure_context = failure_context;
            merged_op.pending_transfers.clear();
        } else {
            VLOG(1) << "Successfully submitted "
                    << merged_op.pending_transfers.size()
                    << " transfers for key " << merged_ops.back().key;
        }
    }
    WaitForTransfers(merged_ops);
    for (auto& op : merged_ops) {
        auto& memory_descriptor = op.replicas[0].get_memory_descriptor();
        auto& buffer_descriptor = memory_descriptor.buffer_descriptor;
        auto seg = buffer_descriptor.transport_endpoint_;
        seg_to_ops.at(seg).transfer_summary = op.transfer_summary;
        seg_to_ops.at(seg).failure_context = op.failure_context;
    }
    for (auto& op : ops) {
        if (op.IsResolved()) {
            continue;
        }
        auto& memory_descriptor = op.replicas[0].get_memory_descriptor();
        auto& buffer_descriptor = memory_descriptor.buffer_descriptor;
        auto seg = buffer_descriptor.transport_endpoint_;
        op.transfer_summary.successful_memory_transfers =
            seg_to_ops.at(seg).transfer_summary.successful_memory_transfers > 0
                ? 1
                : 0;
        op.transfer_summary.failed_memory_transfers =
            seg_to_ops.at(seg).transfer_summary.failed_memory_transfers > 0 ? 1
                                                                            : 0;
        op.transfer_summary.first_error =
            seg_to_ops.at(seg).transfer_summary.first_error;
        op.failure_context = seg_to_ops.at(seg).failure_context;
    }
    // Puts may write asynchronously in bucket mode.
    SubmitDfsWrites(ops, /*is_upsert=*/false, /*allow_async=*/true);
    auto us = std::chrono::duration_cast<std::chrono::microseconds>(
                  std::chrono::steady_clock::now() - t0)
                  .count();
    if (metrics_) {
        metrics_->transfer_metric.batch_put_latency_us.observe(us);
    }
    RecordBatchServiceDualWriteMetrics(ops);
    if (is_upsert) {
        FinalizeBatchUpsert(ops);
    } else {
        const bool allow_memory_only_fallback =
            dfs_storage_backend_ &&
            dfs_storage_backend_->GetAllocatorType() ==
                DfsAllocatorType::BUCKET;
        FinalizeBatchPut(ops, allow_memory_only_fallback);
    }
    return CollectResults(ops);
}

std::vector<tl::expected<void, ErrorCode>> Client::BatchPut(
    const std::vector<ObjectKey>& keys,
    std::vector<std::vector<Slice>>& batched_slices,
    const ReplicateConfig& config) {
    return BatchPut(keys, batched_slices, config, {});
}

std::vector<tl::expected<void, ErrorCode>> Client::BatchPut(
    const std::vector<ObjectKey>& keys,
    std::vector<std::vector<Slice>>& batched_slices,
    const ReplicateConfig& config, const WriteBufferStager& stager,
    bool group_by_target) {
    return metadata_client_->BatchPut(keys, batched_slices, config, stager,
                                      group_by_target, false);
}

StoreMetadataClient::Results<void> StoreMetadataClient::SubmitDfsOnly(
    const Keys& keys, const Buffers& slices, const ReplicateConfig& config,
    const BatchRouteContext& route) {
    auto ops = client_.CreatePutOperations(keys, slices, config);
    client_.StartBatchPut(ops, config, &route);
    client_.SubmitDfsWrites(ops, false, true, route.write);
    FinishStaging(ops, route.write);
    return client_.CollectResults(ops);
}

std::vector<tl::expected<void, ErrorCode>> Client::BatchPutWithRouting(
    const std::vector<ObjectKey>& keys, StoreMetadataClient::Buffers& slices,
    const ReplicateConfig& config, const BatchRouteHints& hints) {
    return BatchPutWithRouting(keys, slices, config, {}, false, hints);
}

std::vector<tl::expected<void, ErrorCode>> Client::BatchPutWithRouting(
    const std::vector<ObjectKey>& keys, StoreMetadataClient::Buffers& slices,
    const ReplicateConfig& config, const WriteBufferStager& stager, bool group,
    const BatchRouteHints& hints) {
    return metadata_client_->BatchPutWithRouting(keys, slices, config, stager,
                                                 group, false, hints);
}

StoreMetadataClient::Results<void> Client::BatchPutWithPolicyAndRouting(
    const std::vector<ObjectKey>& keys, StoreMetadataClient::Buffers& slices,
    const ReplicateConfig& config, const WriteBufferStager& stager, bool group,
    const BatchRouteHints& hints) {
    return metadata_client_->BatchPutWithRouting(keys, slices, config, stager,
                                                 group, true, hints);
}

std::vector<tl::expected<void, ErrorCode>> Client::BatchPutImpl(
    const std::vector<ObjectKey>& keys,
    std::vector<std::vector<Slice>>& batched_slices,
    const ReplicateConfig& config, const WriteBufferStager& stager,
    bool group_by_target) {
    if (!config.ValidSessionIds(keys.size()) ||
        !config.HasValidKeyHints(keys.size())) {
        return std::vector<tl::expected<void, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }
    ReplicateConfig client_cfg = AttachConfig(config);
    const bool master_dfs = metadata_client_->dfs().master_managed;
    if (!master_dfs) {
        // MoonIndex owns the separate DFS submission. Even a forced legacy
        // DFS replica must not turn this memory request into a second write.
        client_cfg.dfs_replica_num = 0;
        client_cfg.supports_dfs_only_fallback = false;
        client_cfg.backfill_missing_replicas = true;
    }
    if (protocol_ == "cxl") {
        client_cfg.preferred_segment = local_hostname_;
    }
    std::vector<PutOperation> ops =
        CreatePutOperations(keys, batched_slices, client_cfg);
    const bool reuse_dfs_staging =
        object_checksum_enabled_ && !client_cfg.prefer_alloc_in_same_node &&
        client_cfg.dfs_replica_num > 0 && dfs_storage_backend_ &&
        dfs_storage_backend_->GetAllocatorType() == DfsAllocatorType::BUCKET;
    if (reuse_dfs_staging || (!master_dfs && !object_checksum_enabled_)) {
        // A bad source must never publish an uninitialized memory replica
        // while the independent DFS branch rejects the same input.
        for (auto& op : ops) {
            for (const auto& slice : op.slices) {
                if (slice.size != 0 && slice.ptr == nullptr) {
                    op.service_metric_excluded = true;
                    op.SetTerminalError(ErrorCode::INVALID_PARAMS,
                                        PutOperationState::MASTER_FAILED,
                                        "Write has a null slice");
                    break;
                }
            }
        }
    }
    if (!reuse_dfs_staging) ComputeBatchObjectChecksums(ops);
    if (client_cfg.prefer_alloc_in_same_node) {
        if (auto err = ValidatePreferSameNodeWriteConfig(client_cfg)) {
            return std::vector<tl::expected<void, ErrorCode>>(
                keys.size(), tl::unexpected(*err));
        }
    }
    StartBatchPut(ops, client_cfg);
    StageWriteBuffersForRemoteReplicas(ops, stager);

    auto t0 = std::chrono::steady_clock::now();
    SubmitTransfers(ops,
                    group_by_target || client_cfg.prefer_alloc_in_same_node);
    // An enqueued MoonIndex write can make the combined result successful
    // even after an L3 timeout. L3 must first release the caller's buffers.
    WaitForTransfers(ops, !master_dfs);
    if (master_dfs) SubmitDfsWrites(ops);
    // Covers missing DFS allocations, staging/enqueue failures and skipped
    // DFS writes. Already computed checksums (including zero) are preserved.
    if (reuse_dfs_staging) ComputeBatchObjectChecksums(ops);
    auto us = std::chrono::duration_cast<std::chrono::microseconds>(
                  std::chrono::steady_clock::now() - t0)
                  .count();
    if (metrics_) {
        metrics_->transfer_metric.batch_put_latency_us.observe(us);
    }

    RecordBatchServiceDualWriteMetrics(ops);
    const bool allow_memory_only_fallback =
        dfs_storage_backend_ &&
        dfs_storage_backend_->GetAllocatorType() == DfsAllocatorType::BUCKET;
    FinalizeBatchPut(ops, allow_memory_only_fallback);
    return CollectResults(ops);
}

std::vector<tl::expected<void, ErrorCode>> Client::BatchPutWithPolicy(
    const std::vector<ObjectKey>& keys,
    std::vector<std::vector<Slice>>& batched_slices,
    const ReplicateConfig& config, const WriteBufferStager& stager,
    bool group_by_target) {
    return metadata_client_->BatchPut(keys, batched_slices, config, stager,
                                      group_by_target, true);
}

std::vector<tl::expected<void, ErrorCode>> Client::BatchPutWithPolicyImpl(
    const std::vector<ObjectKey>& keys,
    std::vector<std::vector<Slice>>& batched_slices,
    const ReplicateConfig& config, const WriteBufferStager& stager,
    bool group_by_target) {
    const bool l3 = config.replica_num == 1;
    const bool l4 = config.dfs_replica_num == 1;
    if ((!l3 && !l4) || config.replica_num > 1 || config.dfs_replica_num > 1 ||
        config.nof_replica_num != 0 || keys.size() != batched_slices.size() ||
        !config.ValidSessionIds(keys.size()) ||
        !config.HasValidKeyHints(keys.size())) {
        return std::vector<tl::expected<void, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }
    if (l4 && (!dfs_storage_backend_ || !DfsWriteAllowed())) {
        return std::vector<tl::expected<void, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE));
    }

    ReplicateConfig client_cfg = config;
    client_cfg.supports_dfs_only_fallback = true;
    client_cfg.backfill_missing_replicas = true;
    if (!host_id_.empty()) {
        client_cfg.host_id = host_id_;
    }
    if (protocol_ == "cxl") {
        client_cfg.preferred_segment = local_hostname_;
    }
    if (client_cfg.prefer_alloc_in_same_node) {
        if (auto err = ValidatePreferSameNodeWriteConfig(client_cfg)) {
            return std::vector<tl::expected<void, ErrorCode>>(
                keys.size(), tl::unexpected(*err));
        }
    }
    auto ops = CreatePutOperations(keys, batched_slices, client_cfg);
    for (auto& op : ops) {
        if (op.IsResolved()) continue;
        if (op.slices.empty() || std::any_of(op.slices.begin(), op.slices.end(),
                                             [](const Slice& slice) {
                                                 return slice.ptr == nullptr;
                                             })) {
            op.SetTerminalError(ErrorCode::INVALID_PARAMS,
                                PutOperationState::TRANSFER_FAILED,
                                "Invalid explicit write buffers");
        }
    }
    ComputeBatchObjectChecksums(ops);
    StartBatchPut(ops, client_cfg);
    for (auto& op : ops) {
        if (op.IsResolved()) continue;
        if (std::any_of(op.replicas.begin(), op.replicas.end(),
                        [this](const Replica::Descriptor& replica) {
                            return CanUseLocalMemcpy(replica);
                        })) {
            op.SetTerminalError(
                ErrorCode::NOT_SUPPORTED, PutOperationState::TRANSFER_FAILED,
                "Local memcpy is not supported for replica-policy writes");
        }
    }
    StageWriteBuffersForRemoteReplicas(ops, stager);

    const auto start = std::chrono::steady_clock::now();
    SubmitTransfers(ops,
                    group_by_target || client_cfg.prefer_alloc_in_same_node);
    WaitForTransfers(ops, !metadata_client_->dfs().master_managed);
    if (l4) {
        SubmitDfsWrites(ops);
    }
    if (metrics_) {
        metrics_->transfer_metric.batch_put_latency_us.observe(
            std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now() - start)
                .count());
    }
    RecordBatchServiceDualWriteMetrics(ops);
    const bool allow_memory_only_fallback =
        dfs_storage_backend_ &&
        dfs_storage_backend_->GetAllocatorType() == DfsAllocatorType::BUCKET;
    FinalizeBatchPut(ops, allow_memory_only_fallback);
    return CollectResults(ops);
}

// Defined after PutOperation: std::vector<PutOperation> must be instantiated
// on a complete type (clang-based compilers diagnose this; GCC defers it).
std::vector<tl::expected<void, ErrorCode>> Client::BatchUpsert(
    const std::vector<ObjectKey>& keys,
    std::vector<std::vector<Slice>>& batched_slices,
    const ReplicateConfig& config) {
    return BatchUpsert(keys, batched_slices, config, {});
}

std::vector<tl::expected<void, ErrorCode>> Client::BatchUpsert(
    const std::vector<ObjectKey>& keys,
    std::vector<std::vector<Slice>>& batched_slices,
    const ReplicateConfig& config, const WriteBufferStager& stager,
    bool group_by_target) {
    if (!config.ValidSessionIds(keys.size()) ||
        !config.HasValidKeyHints(keys.size())) {
        return std::vector<tl::expected<void, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }
    ReplicateConfig client_cfg = AttachConfig(config);
    if (protocol_ == "cxl") {
        client_cfg.preferred_segment = local_hostname_;
    }
    if (IsL4Only() || !metadata_client_->dfs().MasterOwnsWrite(client_cfg)) {
        return {keys.size(), tl::unexpected(ErrorCode::NOT_SUPPORTED)};
    }
    std::vector<PutOperation> ops = CreatePutOperations(keys, batched_slices, client_cfg);
    ComputeBatchObjectChecksums(ops);
    if (client_cfg.prefer_alloc_in_same_node) {
        if (auto err = ValidatePreferSameNodeWriteConfig(client_cfg)) {
            return std::vector<tl::expected<void, ErrorCode>>(
                keys.size(), tl::unexpected(*err));
        }
    }

    StartBatchUpsert(ops, client_cfg);
    StageWriteBuffersForRemoteReplicas(ops, stager);
    auto t0 = std::chrono::steady_clock::now();
    SubmitTransfers(ops,
                    group_by_target || client_cfg.prefer_alloc_in_same_node);
    WaitForTransfers(ops);
    SubmitDfsWrites(ops, /*is_upsert=*/true, /*allow_async=*/false);
    auto us = std::chrono::duration_cast<std::chrono::microseconds>(
                  std::chrono::steady_clock::now() - t0)
                  .count();
    if (metrics_) {
        metrics_->transfer_metric.batch_put_latency_us.observe(us);
    }

    RecordBatchServiceDualWriteMetrics(ops);
    FinalizeBatchUpsert(ops);
    return CollectResults(ops);
}

std::vector<tl::expected<std::vector<Replica::Descriptor>, ErrorCode>>
Client::StartBatchPutForSizes(const std::vector<std::string>& keys,
                              const std::vector<uint64_t>& object_sizes,
                              const ReplicateConfig& config) {
    std::vector<tl::expected<std::vector<Replica::Descriptor>, ErrorCode>>
        results(keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    if (!config.ValidSessionIds(keys.size()) ||
        !config.HasValidKeyHints(keys.size())) {
        return results;
    }
    if (keys.size() != object_sizes.size()) {
        LOG(ERROR) << "StartBatchPutForSizes size mismatch: keys="
                   << keys.size() << ", sizes=" << object_sizes.size();
        return results;
    }

    ReplicateConfig client_cfg = AttachConfig(config);
    if (protocol_ == "cxl") {
        client_cfg.preferred_segment = local_hostname_;
    }

    if (IsL4Only() || !metadata_client_->dfs().MasterOwnsWrite(client_cfg)) {
        return {keys.size(), tl::unexpected(ErrorCode::NOT_SUPPORTED)};
    }
    std::vector<std::vector<Slice>> batched_slices(keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        batched_slices[i] = {Slice{nullptr, object_sizes[i]}};
    }
    std::vector<PutOperation> ops =
        CreatePutOperations(keys, batched_slices, client_cfg);
    StartBatchPut(ops, client_cfg);

    for (size_t i = 0; i < ops.size(); ++i) {
        if (ops[i].IsResolved()) {
            results[i] = tl::unexpected(ops[i].result.error());
            continue;
        }
        results[i] = std::move(ops[i].replicas);
    }
    return results;
}

std::vector<tl::expected<void, ErrorCode>> Client::BatchPutEnd(
    const std::vector<ObjectMeta>& object_metas, ReplicaType replica_type,
    const std::vector<UUID>& dfs_epochs) {
    if (IsL4Only()) {
        return {object_metas.size(), tl::unexpected(ErrorCode::NOT_SUPPORTED)};
    }
    return FinalizeSessionsByEpoch(
        object_metas, dfs_epochs, [&](const auto& group, const UUID& epoch) {
            return master_client_.BatchPutEnd(group, replica_type, epoch);
        });
}

std::vector<tl::expected<void, ErrorCode>> Client::BatchPutRevoke(
    const std::vector<std::string>& keys, ReplicaType replica_type,
    const std::vector<UUID>& dfs_epochs) {
    if (IsL4Only()) {
        return {keys.size(), tl::unexpected(ErrorCode::NOT_SUPPORTED)};
    }
    return FinalizeSessionsByEpoch(
        keys, dfs_epochs, [&](const auto& group, const UUID& epoch) {
            return master_client_.BatchPutRevoke(group, replica_type, epoch);
        });
}

tl::expected<void, ErrorCode> Client::Remove(const ObjectKey& key, bool force) {
    if (IsL4Only()) return tl::unexpected(ErrorCode::NOT_SUPPORTED);
    if (dfs_storage_backend_ && dfs_storage_backend_->UsesKvcs()) {
        auto results = BatchRemove({key}, force);
        if (results.size() != 1)
            return tl::unexpected(ErrorCode::INTERNAL_ERROR);
        return std::move(results.front());
    }

    if (hot_cache_) {
        hot_cache_->BumpKeyGeneration(key);
    }
    auto result = master_client_.Remove(key, force);
    // if (storage_backend_) {
    //     storage_backend_->RemoveFile(key);
    // }
    if (!result) {
        return tl::unexpected(result.error());
    }
    if (hot_cache_) {
        hot_cache_->RemoveHotKey(key);
    }
    return {};
}

tl::expected<long, ErrorCode> Client::RemoveByRegex(const ObjectKey& str,
                                                    bool force) {
    // KVCS has no provider-side key listing or conditional bulk delete yet.
    // Removing only Master metadata would skip provider cleanup.
    if (IsL4Only() ||
        (dfs_storage_backend_ && dfs_storage_backend_->UsesKvcs()))
        return tl::unexpected(ErrorCode::NOT_SUPPORTED);
    if (hot_cache_) {
        hot_cache_->BumpCacheEpoch();
    }

    auto result = master_client_.RemoveByRegex(str, force);
    // if (storage_backend_) {
    //     storage_backend_->RemoveByRegex(str);
    // }
    if (!result) {
        return tl::unexpected(result.error());
    }
    if (result.value() > 0 && hot_cache_) {
        hot_cache_->BumpCacheEpoch();
        hot_cache_->RemoveHotKeysByRegex(str);
    }
    return result.value();
}

tl::expected<long, ErrorCode> Client::RemoveAll(bool force) {
    if (IsL4Only() ||
        (dfs_storage_backend_ && dfs_storage_backend_->UsesKvcs()))
        return tl::unexpected(ErrorCode::NOT_SUPPORTED);
    if (hot_cache_) {
        hot_cache_->BumpCacheEpoch();
    }

    auto result = master_client_.RemoveAll(force);
    // The master can retain protected objects. Local disk cleanup must use
    // per-object eviction, not an unconditional wipe of this client's files.
    if (result && result.value() > 0 && hot_cache_) {
        hot_cache_->RemoveAllHotKeys();
    }
    return result;
}

std::vector<tl::expected<void, ErrorCode>> Client::BatchRemove(
    const std::vector<ObjectKey>& keys, bool force) {
    if (IsL4Only()) {
        return {keys.size(), tl::unexpected(ErrorCode::NOT_SUPPORTED)};
    }
    if (hot_cache_) {
        hot_cache_->BumpKeyGenerations(keys);
    }

    auto results = master_client_.BatchRemove(keys, force);

    const size_t result_count = std::min(keys.size(), results.size());
    std::vector<std::string> removed_keys;
    std::vector<size_t> removed_indices;
    removed_keys.reserve(result_count);
    removed_indices.reserve(result_count);
    for (size_t i = 0; i < result_count; ++i) {
        if (results[i]) {
            removed_keys.emplace_back(keys[i]);
            removed_indices.push_back(i);
        }
    }

    if (dfs_storage_backend_ && dfs_storage_backend_->UsesKvcs() &&
        !removed_keys.empty()) {
        const auto deleted =
            dfs_storage_backend_->BatchDeleteObjects(removed_keys);
        if (deleted.size() != removed_keys.size()) {
            for (size_t index : removed_indices) {
                results[index] = tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
            }
        } else {
            for (size_t i = 0; i < deleted.size(); ++i) {
                if (!deleted[i]) results[removed_indices[i]] = deleted[i];
            }
        }
    }

    if (hot_cache_ && !removed_keys.empty())
        hot_cache_->RemoveHotKeys(removed_keys);

    return results;
}

tl::expected<void, ErrorCode> Client::EvictDiskReplica(
    const std::string& key, ReplicaType replica_type) {
    return master_client_.EvictDiskReplica(key, replica_type);
}

tl::expected<void, ErrorCode> Client::EvictDiskReplica(
    const std::string& key, const std::string& tenant_id,
    ReplicaType replica_type) {
    return master_client_.EvictDiskReplica(key, tenant_id, replica_type);
}

tl::expected<bool, ErrorCode> Client::EvictDiskReplicaIfCurrent(
    const std::string& key, const std::string& tenant_id,
    ReplicaType replica_type, ReplicaID expected_replica_id) {
    return master_client_.EvictDiskReplicaIfCurrent(
        key, tenant_id, replica_type, expected_replica_id);
}

std::vector<tl::expected<void, ErrorCode>> Client::BatchEvictDiskReplica(
    const std::vector<std::string>& keys, ReplicaType replica_type) {
    return master_client_.BatchEvictDiskReplica(keys, replica_type);
}

std::vector<tl::expected<void, ErrorCode>> Client::BatchEvictDiskReplica(
    const std::vector<std::string>& keys, const std::string& tenant_id,
    ReplicaType replica_type) {
    return master_client_.BatchEvictDiskReplica(keys, tenant_id, replica_type);
}

std::vector<int> Client::GetNicNumaNodes() const {
    std::set<int> nodes;
    if (!transfer_engine_) return {};
    auto topo = transfer_engine_->getLocalTopology();
    if (!topo) return {};
    for (auto& [name, entry] : topo->getMatrix()) {
        if (name.rfind("cpu:", 0) != 0 || entry.preferred_hca.empty()) continue;
        int node = std::stoi(name.substr(4));
        nodes.insert(node);
    }
    return {nodes.begin(), nodes.end()};
}

tl::expected<void, ErrorCode> Client::MountSegment(
    const void* buffer, size_t size, const std::string& protocol,
    const std::string& location) {
    auto result = MountSegmentAndGetId(buffer, size, protocol, location);
    if (!result) {
        return tl::unexpected(result.error());
    }
    return {};
}

tl::expected<void, ErrorCode> Client::UnmountSegmentImpl(
    std::unordered_map<UUID, Segment, boost::hash<UUID>>::iterator it) {
    auto unmount_result = master_client_.UnmountSegment(it->second.id);
    if (!unmount_result) {
        ErrorCode err = unmount_result.error();
        LOG(ERROR) << "Failed to unmount segment from master: "
                   << toString(err);
        return tl::unexpected(err);
    }

    int rc = transfer_engine_->unregisterLocalMemory(
        reinterpret_cast<void*>(it->second.base));
    if (rc != 0) {
        LOG(ERROR) << "Failed to unregister transfer buffer with transfer "
                      "engine ret is "
                   << rc;
        if (rc != ERR_ADDRESS_NOT_REGISTERED) {
            return tl::unexpected(ErrorCode::INTERNAL_ERROR);
        }
        // Otherwise, the segment is already unregistered from transfer
        // engine, we can continue
    }

    mounted_segments_.erase(it);
    return {};
}

tl::expected<void, ErrorCode> Client::UnmountSegment(const void* buffer,
                                                     size_t size) {
    if (IsL4Only()) return tl::unexpected(ErrorCode::NOT_SUPPORTED);
    std::lock_guard<std::mutex> lock(mounted_segments_mutex_);
    auto segment = mounted_segments_.end();

    for (auto it = mounted_segments_.begin(); it != mounted_segments_.end();
         ++it) {
        if (it->second.base == reinterpret_cast<uintptr_t>(buffer) &&
            it->second.size == size) {
            segment = it;
            break;
        }
    }
    if (segment == mounted_segments_.end()) {
        LOG(ERROR) << "segment_not_found base=" << buffer << " size=" << size;
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }

    return UnmountSegmentImpl(segment);
}

tl::expected<UUID, ErrorCode> Client::MountSegmentAndGetId(
    const void* buffer, size_t size, const std::string& protocol,
    const std::string& location) {
    if (IsL4Only()) return tl::unexpected(ErrorCode::NOT_SUPPORTED);
    auto check_result = CheckRegisterMemoryParams(buffer, size, protocol);
    if (!check_result) {
        return tl::unexpected(check_result.error());
    }

    UUID segment_id;
    {
        std::lock_guard<std::mutex> lock(mounted_segments_mutex_);

        // Check if the segment overlaps with any existing segment
        for (auto& it : mounted_segments_) {
            auto& mtseg = it.second;
            uintptr_t l1 = reinterpret_cast<uintptr_t>(mtseg.base);
            uintptr_t r1 = reinterpret_cast<uintptr_t>(mtseg.size) + l1;
            uintptr_t l2 = reinterpret_cast<uintptr_t>(buffer);
            uintptr_t r2 = reinterpret_cast<uintptr_t>(size) + l2;
            if (std::max(l1, l2) < std::min(r1, r2)) {
                LOG(ERROR) << "segment_overlaps base1=" << mtseg.base
                           << " size1=" << mtseg.size << " base2=" << buffer
                           << " size2=" << size;
                return tl::unexpected(ErrorCode::INVALID_PARAMS);
            }
        }

        int rc = transfer_engine_->registerLocalMemory((void*)buffer, size,
                                                       location, true, true);
        if (rc != 0) {
            LOG(ERROR) << "register_local_memory_failed base=" << buffer
                       << " size=" << size << ", error=" << rc;
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        }

        Segment segment;
        segment.id = generate_uuid();
        segment.name = local_hostname_;
        segment.base = reinterpret_cast<uintptr_t>(buffer);
        segment.size = size;
        segment.protocol = protocol;
        segment.host_id = host_id_;
        if (protocol == "rdma" && StoreHcaAffinityEnabled()) {
            if (auto topology = transfer_engine_->getLocalTopology()) {
                segment.locality = DiscoverSegmentLocality(*topology, location);
            }
        }
        if (metadata_connstring_ == P2PHANDSHAKE) {
            segment.te_endpoint = transfer_engine_->getLocalIpAndPort();
        } else {
            segment.te_endpoint = local_hostname_;
        }

        auto mount_result = master_client_.MountSegment(segment);
        if (!mount_result) {
            ErrorCode err = mount_result.error();
            LOG(ERROR) << "mount_segment_to_master_failed base=" << buffer
                       << " size=" << size << ", error=" << err;
            return tl::unexpected(err);
        }

        segment_id = segment.id;
        mounted_segments_[segment_id] = segment;
    }

    EnsureStorageControlPlaneStarted();
    return segment_id;
}

tl::expected<void, ErrorCode> Client::UnmountSegmentById(
    const UUID& segment_id, uint64_t grace_period_ms,
    std::function<void(const UUID&)> cleanup_callback) {
    if (IsL4Only()) return tl::unexpected(ErrorCode::NOT_SUPPORTED);
    std::lock_guard<std::mutex> lock(mounted_segments_mutex_);
    auto segment = mounted_segments_.find(segment_id);
    if (segment == mounted_segments_.end()) {
        LOG(ERROR) << "segment_not_found id=" << UuidToString(segment_id);
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }

    if (grace_period_ms == 0) {
        return UnmountSegmentImpl(segment);
    }

    auto result =
        master_client_.GracefulUnmountSegment(segment_id, grace_period_ms);
    if (!result) {
        ErrorCode err = result.error();
        LOG(ERROR) << "Failed to graceful unmount segment from master: "
                   << toString(err);
        return tl::unexpected(err);
    }

    gracefully_unmounting_segments_.emplace(segment->first, segment->second);
    if (cleanup_callback) {
        graceful_unmount_cleanup_callbacks_[segment->first] =
            std::move(cleanup_callback);
    }
    mounted_segments_.erase(segment);
    StartGracefulUnmountTimer(segment_id, grace_period_ms);
    return {};
}

bool Client::WaitForGracefulUnmountDelay(std::chrono::milliseconds delay) {
    std::unique_lock<std::mutex> lock(graceful_unmount_timer_mutex_);
    return graceful_unmount_timer_cv_.wait_for(
        lock, delay, [this]() { return graceful_unmount_timer_stopping_; });
}

void Client::StartGracefulUnmountTimer(const UUID& segment_id,
                                       uint64_t grace_period_ms) {
    auto delay =
        std::chrono::milliseconds(grace_period_ms) + std::chrono::seconds(10);
    task_thread_pool_.enqueue([this, segment_id, delay]() {
        if (this->WaitForGracefulUnmountDelay(delay)) {
            return;
        }
        this->OnGracefulUnmountTimer(segment_id, /*retry_left=*/3);
    });
}

void Client::OnGracefulUnmountTimer(const UUID& segment_id, int retry_left) {
    // Query master to confirm the segment has been removed
    {
        std::lock_guard<std::mutex> lock(mounted_segments_mutex_);
        auto it = gracefully_unmounting_segments_.find(segment_id);
        if (it == gracefully_unmounting_segments_.end()) {
            // Already cleaned up (e.g. by destructor)
            return;
        }
    }

    auto status = master_client_.QuerySegmentStatusById(segment_id);
    bool removed = false;
    if (!status) {
        if (status.error() == ErrorCode::SEGMENT_NOT_FOUND) {
            removed = true;
        } else {
            LOG(WARNING) << "Failed to query graceful unmount segment status: "
                         << toString(status.error());
        }
    } else if (status.value() == SegmentStatus::UNDEFINED) {
        removed = true;
    }

    if (removed) {
        std::function<void(const UUID&)> cleanup_callback;
        {
            std::lock_guard<std::mutex> lock(mounted_segments_mutex_);
            auto it = gracefully_unmounting_segments_.find(segment_id);
            if (it != gracefully_unmounting_segments_.end()) {
                int rc = transfer_engine_->unregisterLocalMemory(
                    reinterpret_cast<void*>(it->second.base));
                if (rc != 0 && rc != ERR_ADDRESS_NOT_REGISTERED) {
                    LOG(ERROR)
                        << "Failed to unregister TE MR for graceful unmount: "
                        << rc;
                }
                gracefully_unmounting_segments_.erase(it);
            }
            auto callback_it =
                graceful_unmount_cleanup_callbacks_.find(segment_id);
            if (callback_it != graceful_unmount_cleanup_callbacks_.end()) {
                cleanup_callback = std::move(callback_it->second);
                graceful_unmount_cleanup_callbacks_.erase(callback_it);
            }
        }
        if (cleanup_callback) {
            cleanup_callback(segment_id);
        }
        return;
    }

    if (retry_left > 0) {
        try {
            task_thread_pool_.enqueue([this, segment_id, retry_left]() {
                if (this->WaitForGracefulUnmountDelay(
                        std::chrono::seconds(10))) {
                    return;
                }
                this->OnGracefulUnmountTimer(segment_id, retry_left - 1);
            });
        } catch (const std::runtime_error& e) {
            VLOG(1) << "Skip graceful unmount retry enqueue: " << e.what();
        }
    } else {
        LOG(WARNING) << "Graceful unmount cleanup timeout for segment "
                     << UuidToString(segment_id);
    }
}

tl::expected<void, ErrorCode> Client::RegisterLocalMemory(
    void* addr, size_t length, const std::string& location,
    bool remote_accessible, bool update_metadata) {
    auto check_result = CheckRegisterMemoryParams(addr, length, protocol_);
    if (!check_result) {
        return tl::unexpected(check_result.error());
    }
    if (this->transfer_engine_->registerLocalMemory(
            addr, length, location, remote_accessible, update_metadata) != 0) {
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    return {};
}

tl::expected<void, ErrorCode> Client::unregisterLocalMemory(
    void* addr, bool update_metadata) {
    const int rc =
        transfer_engine_->unregisterLocalMemory(addr, update_metadata);
    if (rc != 0) {
        // Distinguish "not registered" from real failures so callers can
        // tell an already-cleaned buffer apart from a live registration
        // whose deregistration failed.
        return tl::unexpected(rc == ERR_ADDRESS_NOT_REGISTERED
                                  ? ErrorCode::NOT_REGISTERED
                                  : ErrorCode::INVALID_PARAMS);
    }
    return {};
}

tl::expected<bool, ErrorCode> Client::IsExist(const std::string& key) {
    return metadata_client_->ExistKey(key);
}

tl::expected<bool, ErrorCode> Client::ProbeKey(const std::string& key) {
    auto result = master_client_.ProbeKey(key);
    return result;
}

std::vector<tl::expected<bool, ErrorCode>> Client::BatchIsExist(
    const std::vector<std::string>& keys, ReadSourcePolicy source_policy) {
    return BatchIsExistWithRouting(keys, source_policy, {});
}

std::vector<tl::expected<bool, ErrorCode>> Client::BatchIsExistWithRouting(
    const std::vector<std::string>& keys, ReadSourcePolicy source_policy,
    const BatchRouteHints& hints) {
    if (!IsValidReadSourcePolicy(source_policy)) {
        return std::vector<tl::expected<bool, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }
    auto response =
        metadata_client_->BatchExistKeyWithRouting(keys, source_policy, hints);

    // Check if we got the expected number of responses
    if (response.size() != keys.size()) {
        LOG(ERROR) << "BatchExistKey response size mismatch. Expected: "
                   << keys.size() << ", Got: " << response.size();
        // Return vector of RPC_FAIL errors
        std::vector<tl::expected<bool, ErrorCode>> results;
        results.reserve(keys.size());
        for (size_t i = 0; i < keys.size(); ++i) {
            results.emplace_back(tl::unexpected(ErrorCode::RPC_FAIL));
        }
        return results;
    }

    // Return the response directly as it's already in the correct
    // format
    return response;
}

std::vector<tl::expected<bool, ErrorCode>> Client::BatchProbeKey(
    const std::vector<std::string>& keys, const GrantLeasePolicy& policy) {
    auto response = master_client_.BatchProbeKey(keys, policy);

    // Check if we got the expected number of responses
    if (response.size() != keys.size()) {
        LOG(ERROR) << "BatchProbeKey response size mismatch. Expected: "
                   << keys.size() << ", Got: " << response.size();
        // Return vector of RPC_FAIL errors
        std::vector<tl::expected<bool, ErrorCode>> results;
        results.reserve(keys.size());
        for (size_t i = 0; i < keys.size(); ++i) {
            results.emplace_back(tl::unexpected(ErrorCode::RPC_FAIL));
        }
        return results;
    }

    return response;
}

WeightRpcResult<WeightRevisionMetadata> Client::BeginWeightImport(
    const BeginWeightImportRequest& request) {
    return master_client_.BeginWeightImport(request);
}

WeightRpcResult<WeightRevisionMetadata> Client::CommitWeightImport(
    const CommitWeightImportRequest& request) {
    return master_client_.CommitWeightImport(request);
}

WeightRpcResult<WeightRevisionMetadata> Client::AbortWeightImport(
    const AbortWeightImportRequest& request) {
    return master_client_.AbortWeightImport(request);
}

WeightRpcResult<WeightRevisionView> Client::GetWeightRevision(
    const GetWeightRevisionRequest& request) {
    return master_client_.GetWeightRevision(request);
}

WeightRpcResult<ListWeightRevisionsResponse> Client::ListWeightRevisions(
    const ListWeightRevisionsRequest& request) {
    return master_client_.ListWeightRevisions(request);
}

WeightRpcResult<WeightRevisionLease> Client::AcquireWeightRevisionLease(
    const AcquireWeightRevisionLeaseRequest& request) {
    return master_client_.AcquireWeightRevisionLease(request);
}

WeightRpcResult<WeightRevisionLease> Client::RenewWeightRevisionLease(
    const RenewWeightRevisionLeaseRequest& request) {
    return master_client_.RenewWeightRevisionLease(request);
}

WeightRpcResult<void> Client::ReleaseWeightRevisionLease(
    const ReleaseWeightRevisionLeaseRequest& request) {
    return master_client_.ReleaseWeightRevisionLease(request);
}

WeightRpcResult<WeightResidencyOperation> Client::StartWeightResidencyOperation(
    const StartWeightResidencyOperationRequest& request) {
    return master_client_.StartWeightResidencyOperation(request);
}

WeightRpcResult<WeightResidencyOperation> Client::QueryWeightOperation(
    const QueryWeightOperationRequest& request) {
    return master_client_.QueryWeightOperation(request);
}

WeightRpcResult<WeightRevisionMetadata> Client::DeleteWeightRevision(
    const DeleteWeightRevisionRequest& request) {
    return master_client_.DeleteWeightRevision(request);
}

void* Client::GetBaseAddr() { return transfer_engine_->getBaseAddr(); }

tl::expected<void, ErrorCode> Client::MountLocalDiskSegment(
    bool enable_offloading) {
    if (IsL4Only()) return tl::unexpected(ErrorCode::NOT_SUPPORTED);
    auto response =
        master_client_.MountLocalDiskSegment(client_id_, enable_offloading);

    if (!response) {
        LOG(ERROR) << "MountLocalDiskSegment failed, error code is "
                   << response.error();
        return response;
    }

    EnsureStorageControlPlaneStarted();
    return response;
}

tl::expected<void, ErrorCode> Client::UnmountLocalDiskSegment() {
    if (IsL4Only()) return tl::unexpected(ErrorCode::NOT_SUPPORTED);
    auto response = master_client_.UnmountLocalDiskSegment(client_id_);
    if (!response) {
        LOG(ERROR) << "UnmountLocalDiskSegment failed, error code is "
                   << response.error();
    }
    return response;
}

tl::expected<void, ErrorCode> Client::OffloadObjectHeartbeat(
    bool enable_offloading, std::vector<OffloadTaskItem>& offloading_objects) {
    auto response =
        master_client_.OffloadObjectHeartbeat(client_id_, enable_offloading);
    if (!response) {
        LOG(ERROR) << "OffloadObjectHeartbeat failed, error code is "
                   << response.error();
        return tl::make_unexpected(response.error());
    }
    offloading_objects = std::move(response.value());
    return {};
}

tl::expected<bool, ErrorCode> Client::PollRemoveAll() {
    return master_client_.PollRemoveAll();
}

tl::expected<void, ErrorCode> Client::ReportSsdCapacity(
    int64_t ssd_total_capacity_bytes) {
    auto response =
        master_client_.ReportSsdCapacity(client_id_, ssd_total_capacity_bytes);
    if (!response) {
        LOG(ERROR) << "ReportSsdCapacity failed, error code is "
                   << response.error();
        return tl::make_unexpected(response.error());
    }
    return {};
}

tl::expected<void, ErrorCode> Client::BatchGetOffloadObject(
    const std::string& transfer_engine_addr,
    const std::vector<std::string>& keys,
    const std::vector<uintptr_t>& pointers,
    const std::unordered_map<std::string, std::vector<Slice>>& batch_slices) {
    return BatchGetOffloadObject(
        transfer_engine_addr, keys, pointers, batch_slices,
        OffloadBufferAccess::kTransferEngine, TransferIntent::kForegroundGet);
}

tl::expected<void, ErrorCode> Client::BatchGetOffloadObject(
    const std::string& transfer_engine_addr,
    const std::vector<std::string>& keys,
    const std::vector<uintptr_t>& pointers,
    const std::unordered_map<std::string, std::vector<Slice>>& batch_slices,
    OffloadBufferAccess buffer_access, TransferIntent intent) {
    auto future = transfer_submitter_->submit_batch_get_offload_object(
        transfer_engine_addr, keys, pointers, batch_slices, buffer_access,
        intent);
    if (!future) {
        LOG(ERROR) << "Failed to submit transfer operation";
        return tl::make_unexpected(ErrorCode::TRANSFER_FAIL);
    }
    VLOG(1) << "Using transfer strategy: " << future->strategy();
    auto result = future->get();
    if (result != ErrorCode::OK) {
        LOG(ERROR) << "Transfer failed, error code is " << result;
        return tl::make_unexpected(result);
    }
    return {};
}

tl::expected<void, ErrorCode> Client::NotifyOffloadSuccess(
    const std::vector<std::string>& keys,
    const std::vector<StorageObjectMetadata>& metadatas) {
    auto response =
        master_client_.NotifyOffloadSuccess(client_id_, keys, metadatas);
    return response;
}

tl::expected<void, ErrorCode> Client::NotifyOffloadSuccess(
    const std::vector<OffloadTaskItem>& tasks,
    const std::vector<StorageObjectMetadata>& metadatas) {
    return master_client_.NotifyOffloadSuccess(client_id_, tasks, metadatas);
}

void Client::SetDfsStorageBackend(
    std::shared_ptr<DistributedStorageBackend> backend) {
    SetDfsStorageBackend(std::move(backend), {});
}

void Client::SetDfsStorageBackend(
    std::shared_ptr<DistributedStorageBackend> backend,
    const std::string& /*descriptor_root_dir*/) {
    if (!metadata_client_->dfs().master_managed) {
        LOG(ERROR) << "Cannot replace a dedicated DFS backend";
        return;
    }
    if (backend) {
        backend->SetBatchTimeoutFixedMs(GetDfsBatchTimeoutFixedMs());
        backend->SetMasterEpochProvider(
            master_client_.MakeDfsMasterEpochProvider());
        // Report per-call positional I/O so a scrape can derive the adapter
        // level average latency and IO size. The callback captures the metric
        // by value, never `this`: a timed-out BatchGet keeps reading on a
        // detached thread after the foreground call returns, so an observation
        // can outlive this Client. The shared_ptr keeps the metric alive until
        // that last I/O finishes. It only touches DfsMetric's atomics and must
        // never take service_metrics_mutex_, which is on the reporting path.
        if (metrics_) {
            std::shared_ptr<ClientMetric> metric = metrics_;
            backend->SetIoObserver(
                [metric = std::move(metric)](const FsIoObservation& o) {
                    metric->dfs_metric.ObservePosixIo(
                        o.write, FsIoPathName(o.path), o.bytes, o.latency_us,
                        o.success);
                });
        }
    }
    std::atomic_store_explicit(&heartbeat_dfs_backend_, backend,
                               std::memory_order_release);
    dfs_storage_backend_ = std::move(backend);
    EnsureStorageControlPlaneStarted();
}

uint64_t Client::GetDfsBatchReadAdmissionByteLimit() const {
    return dfs_storage_backend_
               ? dfs_storage_backend_->BatchReadAdmissionByteLimit()
               : std::numeric_limits<uint64_t>::max();
}

tl::expected<void, ErrorCode> Client::PromotionObjectHeartbeat(
    std::vector<PromotionTaskItem>& promotion_objects) {
    auto response = master_client_.PromotionObjectHeartbeat(client_id_);
    if (!response) {
        return tl::make_unexpected(response.error());
    }
    promotion_objects = std::move(response.value());
    return {};
}

tl::expected<void, ErrorCode> Client::RegisterPrefetchTask(
    const std::string& object_key, const std::string& tenant_id) {
    // Default (empty) means this client's own tenant; a delegated prefetch
    // carries the requester's tenant explicitly.
    return master_client_.RegisterPrefetchTask(
        client_id_, object_key,
        tenant_id.empty() ? master_client_.tenant_id() : tenant_id);
}

tl::expected<PromotionAllocStartResponse, ErrorCode>
Client::PromotionAllocStart(
    const std::string& key, uint64_t size,
    const std::vector<std::string>& preferred_segments) {
    return master_client_.PromotionAllocStart(client_id_, key, size,
                                              preferred_segments);
}

tl::expected<PromotionAllocStartResponse, ErrorCode>
Client::PromotionAllocStart(
    const std::string& key, const std::string& tenant_id, uint64_t size,
    const std::vector<std::string>& preferred_segments) {
    return master_client_.PromotionAllocStart(client_id_, key, tenant_id, size,
                                              preferred_segments);
}

tl::expected<void, ErrorCode> Client::NotifyPromotionSuccess(
    const std::string& key) {
    return master_client_.NotifyPromotionSuccess(client_id_, key);
}

tl::expected<void, ErrorCode> Client::NotifyPromotionSuccess(
    const std::string& key, const std::string& tenant_id) {
    return master_client_.NotifyPromotionSuccess(client_id_, key, tenant_id);
}

tl::expected<void, ErrorCode> Client::NotifyPromotionFailure(
    const std::string& key) {
    return master_client_.NotifyPromotionFailure(client_id_, key);
}

tl::expected<void, ErrorCode> Client::NotifyPromotionFailure(
    const std::string& key, const std::string& tenant_id) {
    return master_client_.NotifyPromotionFailure(client_id_, key, tenant_id);
}

ErrorCode Client::PromotionWrite(const Replica::Descriptor& memory_descriptor,
                                 std::vector<Slice>& slices) {
    return TransferWrite(memory_descriptor, slices);
}

tl::expected<UUID, ErrorCode> Client::CreateCopyTask(
    const std::string& key, const std::vector<std::string>& targets) {
    return master_client_.CreateCopyTask(key, targets);
}

tl::expected<UUID, ErrorCode> Client::CreateCopyTask(
    const std::string& key, const std::string& tenant_id,
    const std::vector<std::string>& targets) {
    return master_client_.CreateCopyTask(key, tenant_id, targets);
}

tl::expected<UUID, ErrorCode> Client::CreateMoveTask(
    const std::string& key, const std::string& source,
    const std::string& target) {
    return master_client_.CreateMoveTask(key, source, target);
}

tl::expected<UUID, ErrorCode> Client::CreateMoveTask(
    const std::string& key, const std::string& tenant_id,
    const std::string& source, const std::string& target) {
    return master_client_.CreateMoveTask(key, tenant_id, source, target);
}

tl::expected<void, ErrorCode> Client::ExecuteReplicaTransfer(
    const std::string& key, const std::string& action_name,
    std::function<tl::expected<void, ErrorCode>()> end_fn,
    std::function<tl::expected<void, ErrorCode>()> revoke_fn,
    const Replica::Descriptor& source,
    const std::vector<Replica::Descriptor>& targets) {
    auto revoke_lambda = [&]() {
        auto revoke_result = revoke_fn();
        if (!revoke_result.has_value()) {
            LOG(WARNING) << "action=replica_" << action_name << "_revoke_failed"
                         << ", key=" << key
                         << ", error_code=" << revoke_result.error();
        }
    };

    // currently only memory source replica is supported
    if (!source.is_memory_replica()) {
        LOG(ERROR) << "action=replica_" << action_name << "_failed"
                   << ", key=" << key << ", error=invalid_replica_type";
        revoke_lambda();
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }

    // Validate that source replica is in local memory
    if (!IsReplicaOnLocalMemory(source)) {
        LOG(ERROR) << "action=replica_" << action_name << "_failed"
                   << ", key=" << key
                   << ", error=source_replica_not_in_local_memory";
        revoke_lambda();
        return tl::unexpected(ErrorCode::REPLICA_NOT_IN_LOCAL_MEMORY);
    }

    // Split the source replica into slices for transfer
    // This avoids data copy because the source replica is already in memory
    const auto& buffer_descriptor =
        source.get_memory_descriptor().buffer_descriptor;
    void* buffer = reinterpret_cast<void*>(buffer_descriptor.buffer_address_);
    auto slices = split_into_slices(buffer, buffer_descriptor.size_);

    // Transfer to each target
    for (const auto& target : targets) {
        const auto result =
            target.is_dfs_replica()
                ? WriteDfsReplicas({key}, {&slices},
                                   {target.get_dfs_descriptor()}, nullptr,
                                   dfs_write_arena_wait_)
                      .front()
                : TransferWrite(target, slices, TransferIntent::kMigration);
        if (result != ErrorCode::OK) {
            revoke_lambda();
            return tl::unexpected(ErrorCode::TRANSFER_FAIL);
        }
    }

    // Call end function to finalize
    auto end_result = end_fn();
    if (!end_result.has_value()) {
        revoke_lambda();
        return tl::unexpected(end_result.error());
    }

    return {};
}

tl::expected<void, ErrorCode> Client::Copy(
    const std::string& key, const std::string& source,
    const std::vector<std::string>& targets) {
    return Copy(key, master_client_.tenant_id(), source, targets);
}

tl::expected<void, ErrorCode> Client::Copy(
    const std::string& key, const std::string& tenant_id,
    const std::string& source, const std::vector<std::string>& targets) {
    return Copy(key, tenant_id, source, targets, UUID{}, 0);
}

tl::expected<void, ErrorCode> Client::Copy(
    const std::string& key, const std::string& tenant_id,
    const std::string& source, const std::vector<std::string>& targets,
    const UUID& dynamic_replication_lease_id,
    uint64_t dynamic_replication_version_epoch) {
    LOG(INFO) << "action=replica_copy_start" << ", key=" << key
              << ", targets_count=" << targets.size();

    // Call CopyStart first - it validates existence and allocates replicas
    auto start_result =
        dynamic_replication_lease_id == UUID{}
            ? master_client_.CopyStart(key, tenant_id, source, targets)
            : master_client_.DynamicReplicaCopyStart(
                  key, tenant_id, source, targets, dynamic_replication_lease_id,
                  dynamic_replication_version_epoch);
    if (!start_result.has_value()) {
        ErrorCode error = start_result.error();
        if (dynamic_replication_lease_id != UUID{} &&
            error == ErrorCode::OBJECT_ALREADY_EXISTS) {
            LOG(INFO) << "action=replica_copy_skipped"
                      << ", key=" << key
                      << ", info=target_replicas_already_exist";
            return {};
        }
        LOG(ERROR) << "action=replica_copy_failed" << ", key=" << key
                   << ", source=" << source << ", error=copy_start_failed"
                   << ", error_code=" << error;
        return tl::unexpected(error);
    }

    const auto& response = start_result.value();
    if (response.targets.empty()) {
        LOG(INFO) << "action=replica_copy_skipped" << ", key=" << key
                  << ", info=target_replicas_already_exist";
        // Target replicas already exist, consider it success
        auto copy_end_result =
            dynamic_replication_lease_id == UUID{}
                ? master_client_.CopyEnd(key, tenant_id)
                : master_client_.DynamicReplicaCopyEnd(
                      key, tenant_id, dynamic_replication_lease_id,
                      dynamic_replication_version_epoch);
        if (!copy_end_result.has_value()) {
            ErrorCode error = copy_end_result.error();
            LOG(ERROR) << "action=replica_copy_failed" << ", key=" << key
                       << ", error=copy_end_failed" << ", error_code=" << error;
            return tl::unexpected(error);
        }
        return {};
    }

    auto copy_end = [&]() {
        return dynamic_replication_lease_id == UUID{}
                   ? master_client_.CopyEnd(key, tenant_id)
                   : master_client_.DynamicReplicaCopyEnd(
                         key, tenant_id, dynamic_replication_lease_id,
                         dynamic_replication_version_epoch);
    };
    auto copy_revoke = [&]() {
        return dynamic_replication_lease_id == UUID{}
                   ? master_client_.CopyRevoke(key, tenant_id)
                   : master_client_.DynamicReplicaCopyRevoke(
                         key, tenant_id, dynamic_replication_lease_id,
                         dynamic_replication_version_epoch);
    };
    auto result = ExecuteReplicaTransfer(key, "copy", copy_end, copy_revoke,
                                         response.source, response.targets);

    if (result.has_value()) {
        LOG(INFO) << "action=replica_copy_success" << ", key=" << key
                  << ", target_count=" << response.targets.size();
    }

    return result;
}

tl::expected<void, ErrorCode> Client::Move(const std::string& key,
                                           const std::string& source,
                                           const std::string& target) {
    return Move(key, master_client_.tenant_id(), source, target);
}

tl::expected<void, ErrorCode> Client::Move(const std::string& key,
                                           const std::string& tenant_id,
                                           const std::string& source,
                                           const std::string& target) {
    LOG(INFO) << "action=replica_move_start" << ", key=" << key
              << ", source_segment=" << source << ", target_segment=" << target;

    // Call MoveStart first - it validates existence and allocates replica if
    // needed
    auto move_start_result =
        master_client_.MoveStart(key, tenant_id, source, target);
    if (!move_start_result.has_value()) {
        ErrorCode error = move_start_result.error();
        LOG(ERROR) << "action=replica_move_failed" << ", key=" << key
                   << ", error=move_start_failed" << ", error_code=" << error;
        // MoveStart already validated existence, so we just return the error
        return tl::unexpected(error);
    }

    const auto& response = move_start_result.value();
    if (!response.target.has_value()) {
        LOG(INFO) << "action=replica_move_skipped" << ", key=" << key
                  << ", info=target_replica_already_exists";
        // Target already exists, consider it success
        auto move_end_result = master_client_.MoveEnd(key, tenant_id);
        if (!move_end_result.has_value()) {
            ErrorCode error = move_end_result.error();
            LOG(ERROR) << "action=replica_move_failed" << ", key=" << key
                       << ", error=move_end_failed" << ", error_code=" << error;
            return tl::unexpected(error);
        }
        return {};
    }

    std::vector<Replica::Descriptor> targets = {response.target.value()};

    auto result = ExecuteReplicaTransfer(
        key, "move", [&]() { return master_client_.MoveEnd(key, tenant_id); },
        [&]() { return master_client_.MoveRevoke(key, tenant_id); },
        response.source, targets);

    if (result.has_value()) {
        LOG(INFO) << "action=replica_move_success" << ", key=" << key
                  << ", source_segment=" << source
                  << ", target_segment=" << target;
    }

    return result;
}

tl::expected<QueryTaskResponse, ErrorCode> Client::QueryTask(
    const UUID& task_id) {
    return master_client_.QueryTask(task_id);
}

tl::expected<std::vector<TaskAssignment>, ErrorCode> Client::FetchTasks(
    size_t batch_size) {
    return master_client_.FetchTasks(batch_size);
}

tl::expected<void, ErrorCode> Client::MarkTaskToComplete(
    const TaskCompleteRequest& update_request) {
    return master_client_.MarkTaskToComplete(update_request);
}

ErrorCode Client::PrepareStorageBackend(const std::string& storage_root_dir,
                                        const std::string& fsdir,
                                        bool enable_eviction,
                                        uint64_t quota_bytes) {
    // Initialize storage backend
    auto backend_result =
        StorageBackend::Create(storage_root_dir, fsdir, enable_eviction);
    if (!backend_result) {
        LOG(ERROR) << "Failed to create storage backend: "
                   << backend_result.error();
        return backend_result.error();
    }
    // Initialize into a local first and only publish to storage_backend_
    // after a successful Init(): users of storage_backend_ only null-check
    // it, so it must never point to a backend whose Init() failed (using it
    // before successful Init() is undefined behavior). If Init() throws,
    // stack unwinding destroys the local and storage_backend_ stays clean.
    auto backend = std::move(backend_result.value());
    auto init_result = backend->Init(quota_bytes);
    if (!init_result) {
        LOG(ERROR) << "Failed to initialize StorageBackend. Error: "
                   << init_result.error() << ". The backend will be unusable.";
        return init_result.error();
    }
    storage_backend_ = std::move(backend);
    return ErrorCode::OK;
}

void Client::PutToLocalFile(const std::string& key,
                            const std::vector<Slice>& slices,
                            const DiskDescriptor& disk_descriptor) {
    if (!storage_backend_) return;

    size_t total_size = 0;
    for (const auto& slice : slices) {
        total_size += slice.size;
    }

    std::string path = disk_descriptor.file_path;

    // Synchronous D2H staging + copy into std::string.
    // Done on the calling thread to guarantee GPU buffers are still valid
    // (BatchPut has not yet returned to Python, so blocks are not reused).
    std::string value;
    value.reserve(total_size);
    auto runtime_accelerator =
        device::GetAcceleratorRegistry().RuntimeAccelerators();

    for (const auto& slice : slices) {
        device::PointerInfo info{};
        auto* device =
            runtime_accelerator.FindDeviceForPointer(slice.ptr, &info);
        if (device) {
            device->SetContext(info.device_id);
            auto buf = pinned_buffer_pool_->Acquire(slice.size);
            if (!device->Copy(buf.data, slice.ptr, slice.size,
                              device::CopyDirection::kDeviceToHost)) {
                LOG(ERROR) << "D2H copy failed for key: " << key
                           << ", triggering PutRevoke for disk replica";
                pinned_buffer_pool_->Release(std::move(buf));
                // Must revoke to avoid phantom replica in master
                auto revoke_result =
                    master_client_.PutRevoke(key, ReplicaType::DISK);
                if (!revoke_result) {
                    LOG(ERROR)
                        << "Failed to revoke put operation for key: " << key;
                }
                return;
            }
            value.append(buf.data, slice.size);
            pinned_buffer_pool_->Release(std::move(buf));
        } else {
            value.append(static_cast<char*>(slice.ptr), slice.size);
        }
    }

    // Async StoreObject + PutEnd (unchanged from original)
    write_thread_pool_.enqueue([this, backend = storage_backend_, key,
                                value = std::move(value), path] {
        ReplicaType replica_type = ReplicaType::DISK;
        // Store the object
        const auto io_started = std::chrono::steady_clock::now();
        auto store_result = backend->StoreObject(
            path, value, key,
            [this, replica_type](const std::vector<std::string>& evicted_keys)
                -> tl::expected<void, ErrorCode> {
                auto evict_results = master_client_.BatchEvictDiskReplica(
                    evicted_keys, replica_type);
                if (evict_results.size() != evicted_keys.size()) {
                    return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
                }
                for (size_t i = 0; i < evict_results.size(); ++i) {
                    if (!evict_results[i]) {
                        if (evict_results[i].error() ==
                            ErrorCode::OBJECT_NOT_FOUND) {
                            VLOG(1) << "Master no longer tracks evicted key: "
                                    << evicted_keys[i];
                            continue;
                        }
                        LOG(WARNING)
                            << "Failed to notify master about evicted key: "
                            << evicted_keys[i]
                            << ", error: " << evict_results[i].error();
                        return tl::make_unexpected(evict_results[i].error());
                    }
                }
                return {};
            });
        const double io_duration_seconds =
            std::chrono::duration<double>(std::chrono::steady_clock::now() -
                                          io_started)
                .count();
        // Legacy DISK and DFS replicas share the same direct-storage metric
        // source. LOCAL_DISK replicas are the separate local-disk source.
        ObserveDirectIo("write", DirectStorageMetricSource(replica_type),
                        store_result.has_value(),
                        store_result ? value.size() : 0, io_duration_seconds);

        if (!store_result) {
            // If storage failed, revoke the put operation
            LOG(ERROR) << "Failed to store object for key: " << key;
            auto revoke_result = master_client_.PutRevoke(key, replica_type);
            if (!revoke_result) {
                LOG(ERROR) << "Failed to revoke put operation for key: " << key;
            }
            return;
        }

        // If storage succeeded, end the put operation
        auto end_result =
            master_client_.PutEnd(ObjectMeta{key, std::nullopt}, replica_type);
        if (!end_result) {
            LOG(ERROR) << "Failed to end put operation for key: " << key;
        }
    });
}

ErrorCode Client::TransferData(const Replica::Descriptor& replica_descriptor,
                               std::vector<Slice>& slices,
                               TransferRequest::OpCode op_code,
                               TransferIntent intent) {
    if (!transfer_submitter_) {
        LOG(ERROR) << "TransferSubmitter not initialized";
        return ErrorCode::INVALID_PARAMS;
    }

    std::optional<TransferFuture> future;
    if (replica_descriptor.is_nof_replica()) {
        auto contiguous_range = GetContiguousSliceRange(slices);
        if (!contiguous_range.has_value()) {
            LOG(ERROR) << "NoF transfer requires contiguous slices";
            return ErrorCode::INVALID_PARAMS;
        }
        future = transfer_submitter_->submit(replica_descriptor, slices,
                                             op_code, contiguous_range->ptr,
                                             contiguous_range->size, intent);
    } else {
        future = transfer_submitter_->submit(replica_descriptor, slices,
                                             op_code, nullptr, 0, intent);
    }
    if (!future) {
        LOG(ERROR) << "Failed to submit transfer operation";
        return ErrorCode::TRANSFER_FAIL;
    }

    VLOG(1) << "Using transfer strategy: " << future->strategy();

    return future->get();
}

std::optional<TransferFuture> Client::SubmitRangeRead(
    const Replica::Descriptor& replica_descriptor, std::vector<Slice>& slices,
    uint64_t src_offset) {
    if (!transfer_submitter_) {
        LOG(ERROR) << "TransferSubmitter not initialized";
        return std::nullopt;
    }
    return transfer_submitter_->submitRangeRead(
        replica_descriptor, slices, src_offset, TransferIntent::kForegroundGet);
}

std::optional<TransferFuture> Client::SubmitRangeWrite(
    const Replica::Descriptor& replica_descriptor, std::vector<Slice>& slices,
    uint64_t dst_offset) {
    if (!transfer_submitter_) {
        LOG(ERROR) << "TransferSubmitter not initialized";
        return std::nullopt;
    }
    return transfer_submitter_->submitRangeWrite(
        replica_descriptor, slices, dst_offset, TransferIntent::kUnspecified);
}

std::vector<tl::expected<int64_t, ErrorCode>> Client::BatchTransferReadRanges(
    const std::vector<Replica::Descriptor>& replicas,
    const std::vector<std::vector<Slice>>& slices,
    const std::vector<std::vector<uint64_t>>& src_offsets,
    TransferIntent intent, std::span<const QueryResult* const> query_results) {
    std::vector<tl::expected<int64_t, ErrorCode>> results(
        replicas.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    if (replicas.size() != slices.size() ||
        replicas.size() != src_offsets.size() ||
        (!query_results.empty() && query_results.size() != replicas.size())) {
        LOG(ERROR) << "BatchTransferReadRanges size mismatch: replicas="
                   << replicas.size() << ", slices=" << slices.size()
                   << ", offsets=" << src_offsets.size();
        return results;
    }

    size_t fragment_count = 0;
    for (const auto& entry : slices) {
        fragment_count += entry.size();
    }

    auto select_replica = MakeReadReplicaSelector();
    // Every fragment of every entry goes into one scatter submit so the
    // transport sees the whole layer at once instead of one transfer per key.
    ScatterRangeBuilder builder(fragment_count);
    std::vector<std::optional<ErrorCode>> entry_errors(replicas.size());
    for (size_t i = 0; i < replicas.size(); ++i) {
        if (slices[i].size() != src_offsets[i].size()) {
            LOG(ERROR) << "BatchTransferReadRanges fragment count mismatch, "
                       << "entry=" << i << ", slices=" << slices[i].size()
                       << ", offsets=" << src_offsets[i].size();
            continue;  // results[i] stays INVALID_PARAMS
        }
        if (!replicas[i].is_memory_replica()) {
            LOG(ERROR) << "Range read requires a memory replica, entry=" << i;
            continue;
        }

        Replica::Descriptor selected;
        const auto* selected_replica = &replicas[i];
        int64_t transferred = 0;
        for (size_t j = 0; j < slices[i].size(); ++j) {
            if (!query_results.empty() && query_results[i]) {
                if (select_replica(query_results[i]->replicas,
                                   std::span<const Slice>(&slices[i][j], 1),
                                   selected) != ErrorCode::OK ||
                    !selected.is_memory_replica()) {
                    entry_errors[i] = ErrorCode::INVALID_REPLICA;
                    break;
                }
                selected_replica = &selected;
            }
            const auto& handle =
                selected_replica->get_memory_descriptor().buffer_descriptor;
            builder.Add(TransferRequest::READ, handle, slices[i][j],
                        src_offsets[i][j], &entry_errors[i]);
            transferred += static_cast<int64_t>(slices[i][j].size);
        }
        results[i] = entry_errors[i]
                         ? tl::expected<int64_t, ErrorCode>(
                               tl::unexpected(*entry_errors[i]))
                         : tl::expected<int64_t, ErrorCode>(transferred);
    }

    CompleteScatterRanges(*this, builder, results, entry_errors,
                          "Failed to submit batch range read",
                          "Range read failed");
    return results;
}

std::vector<tl::expected<int64_t, ErrorCode>>
Client::BatchTransferReadOffloadRanges(
    const std::string& transfer_engine_addr,
    const std::vector<uint64_t>& remote_bases,
    const std::vector<size_t>& remote_sizes,
    const std::vector<std::vector<Slice>>& slices,
    const std::vector<std::vector<uint64_t>>& src_offsets) {
    std::vector<tl::expected<int64_t, ErrorCode>> results(
        remote_bases.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    if (remote_bases.size() != remote_sizes.size() ||
        remote_bases.size() != slices.size() ||
        remote_bases.size() != src_offsets.size()) {
        LOG(ERROR) << "BatchTransferReadOffloadRanges size mismatch: bases="
                   << remote_bases.size() << ", sizes=" << remote_sizes.size()
                   << ", slices=" << slices.size()
                   << ", offsets=" << src_offsets.size();
        return results;
    }

    size_t fragment_count = 0;
    for (const auto& entry : slices) {
        fragment_count += entry.size();
    }

    ScatterRangeBuilder builder(fragment_count);
    std::vector<std::optional<ErrorCode>> entry_errors(remote_bases.size());
    for (size_t i = 0; i < remote_bases.size(); ++i) {
        if (slices[i].size() != src_offsets[i].size()) {
            LOG(ERROR)
                << "BatchTransferReadOffloadRanges fragment count mismatch, "
                << "entry=" << i << ", slices=" << slices[i].size()
                << ", offsets=" << src_offsets[i].size();
            continue;
        }
        int64_t transferred = 0;
        for (size_t j = 0; j < slices[i].size(); ++j) {
            builder.Add(TransferRequest::READ, transfer_engine_addr,
                        remote_bases[i], remote_sizes[i], slices[i][j],
                        src_offsets[i][j], &entry_errors[i]);
            transferred += static_cast<int64_t>(slices[i][j].size);
        }
        results[i] = transferred;  // optimistic; corrected on await
    }

    if (builder.empty()) {
        return results;
    }

    auto operation = SubmitScatterNative(builder.ranges());
    if (!operation) {
        LOG(ERROR) << "Failed to submit batch offload range read";
        for (auto& result : results) {
            if (result.has_value()) {
                result = tl::unexpected(ErrorCode::TRANSFER_FAIL);
            }
        }
        return results;
    }
    const auto status = operation->wait();
    if (!status.ok()) {
        LOG(ERROR) << "Batch offload range read scatter operation failed: "
                   << status.ToString();
        MarkScatterOperationFailure(results, entry_errors, status);
    }

    for (size_t i = 0; i < results.size(); ++i) {
        if (!results[i].has_value()) {
            continue;
        }
        if (entry_errors[i].has_value()) {
        LOG(ERROR) << "Offload range read failed, entry=" << i
                   << ", error=" << static_cast<int>(entry_errors[i].value());
        results[i] = tl::unexpected(entry_errors[i].value());
        }
    }
    return results;
}

std::vector<tl::expected<int64_t, ErrorCode>> Client::BatchTransferWriteRanges(
    const std::vector<std::vector<Replica::Descriptor>>& replicas_per_entry,
    const std::vector<std::vector<Slice>>& slices,
    const std::vector<std::vector<uint64_t>>& dst_offsets,
    TransferIntent intent) {
    std::vector<tl::expected<int64_t, ErrorCode>> results(
        replicas_per_entry.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    if (replicas_per_entry.size() != slices.size() ||
        replicas_per_entry.size() != dst_offsets.size()) {
        LOG(ERROR) << "BatchTransferWriteRanges size mismatch: entries="
                   << replicas_per_entry.size() << ", slices=" << slices.size()
                   << ", offsets=" << dst_offsets.size();
        return results;
    }

    size_t fragment_count = 0;
    for (size_t i = 0; i < replicas_per_entry.size(); ++i) {
        for (const auto& replica : replicas_per_entry[i]) {
            if (replica.is_memory_replica()) {
                fragment_count += slices[i].size();
            }
        }
    }

    // One scatter submit covers every replica of every entry, so replication
    // fans out inside a single transfer instead of one submit per fragment.
    ScatterRangeBuilder builder(fragment_count);
    std::vector<std::optional<ErrorCode>> entry_errors(
        replicas_per_entry.size());
    for (size_t i = 0; i < replicas_per_entry.size(); ++i) {
        if (slices[i].size() != dst_offsets[i].size()) {
            LOG(ERROR) << "BatchTransferWriteRanges fragment count mismatch, "
                       << "entry=" << i << ", slices=" << slices[i].size()
                       << ", offsets=" << dst_offsets[i].size();
            continue;  // results[i] stays INVALID_PARAMS
        }

        // Logical bytes: counted once per fragment, not per replica.
        int64_t transferred = 0;
        for (const auto& slice : slices[i]) {
            transferred += static_cast<int64_t>(slice.size);
        }
        bool submitted = false;
        for (const auto& replica : replicas_per_entry[i]) {
            if (!replica.is_memory_replica()) {
                continue;
            }
            const auto& handle =
                replica.get_memory_descriptor().buffer_descriptor;
            for (size_t j = 0; j < slices[i].size(); ++j) {
                builder.Add(TransferRequest::WRITE, handle, slices[i][j],
                            dst_offsets[i][j], &entry_errors[i]);
                submitted = true;
            }
        }
        if (!submitted) {
            results[i] = tl::unexpected(ErrorCode::INVALID_REPLICA);
            continue;
        }
        results[i] = transferred;  // optimistic; corrected on await
    }

    if (builder.empty()) {
        return results;
    }

    auto operation = SubmitScatterNative(builder.ranges(), intent);
    if (!operation) {
        LOG(ERROR) << "Failed to submit batch range write";
        for (auto& result : results) {
            if (result.has_value()) {
                result = tl::unexpected(ErrorCode::TRANSFER_FAIL);
            }
        }
        return results;
    }
    const auto status = operation->wait();
    if (!status.ok()) {
        LOG(ERROR) << "Batch range write scatter operation failed: "
                   << status.ToString();
        MarkScatterOperationFailure(results, entry_errors, status);
    }

    for (size_t i = 0; i < results.size(); ++i) {
        if (!results[i].has_value() || !entry_errors[i].has_value()) {
            continue;
        }
        LOG(ERROR) << "Range write failed, entry=" << i
                   << ", error=" << static_cast<int>(entry_errors[i].value());
        results[i] = tl::unexpected(entry_errors[i].value());
    }
    return results;
}

ErrorCode Client::TransferReadInternal(
    const Replica::Descriptor& replica_descriptor, std::vector<Slice>& slices,
    uint64_t src_offset) {
    auto future = SubmitRangeRead(replica_descriptor, slices, src_offset);
    if (!future) {
        LOG(ERROR) << "Failed to submit range read operation";
        return ErrorCode::TRANSFER_FAIL;
    }

    VLOG(1) << "Using transfer strategy: " << future->strategy();

    return future->get();
}

ErrorCode Client::TransferWrite(const Replica::Descriptor& replica_descriptor,
                                std::vector<Slice>& slices,
                                TransferIntent intent) {
    return TransferData(replica_descriptor, slices, TransferRequest::WRITE,
                        intent);
}

ErrorCode Client::TransferWriteRange(
    const Replica::Descriptor& replica_descriptor, std::vector<Slice>& slices,
    uint64_t dst_offset) {
    auto future = SubmitRangeWrite(replica_descriptor, slices, dst_offset);
    if (!future) {
        LOG(ERROR) << "Failed to submit range write operation";
        return ErrorCode::TRANSFER_FAIL;
    }

    VLOG(1) << "Using transfer strategy: " << future->strategy();
    return future->get();
}

ErrorCode Client::TransferRead(const Replica::Descriptor& replica_descriptor,
                               std::vector<Slice>& slices,
                               TransferIntent intent) {
    size_t total_size = 0;
    if (replica_descriptor.is_memory_replica()) {
        auto& mem_desc = replica_descriptor.get_memory_descriptor();
        total_size = mem_desc.buffer_descriptor.size_;
    } else if (replica_descriptor.is_nof_replica()) {
        auto& nof_desc = replica_descriptor.get_nof_descriptor();
        total_size = nof_desc.buffer_descriptor.size_;
    } else if (replica_descriptor.is_disk_replica()) {
        auto& disk_desc = replica_descriptor.get_disk_descriptor();
        total_size = disk_desc.object_size;
    } else if (replica_descriptor.is_local_disk_replica()) {
        auto& disk_desc = replica_descriptor.get_local_disk_descriptor();
        total_size = disk_desc.object_size;
    } else if (replica_descriptor.is_dfs_replica()) {
        total_size = replica_descriptor.get_dfs_descriptor().object_size;
    }

    size_t slices_size = CalculateSliceSize(slices);
    if (slices_size < total_size) {
        LOG(ERROR) << "Slice size " << slices_size << " is smaller than total "
                   << "size " << total_size;
        return ErrorCode::INVALID_PARAMS;
    }

    if (replica_descriptor.is_dfs_replica()) {
        LOG(ERROR) << "DFS reads require object key context";
        return ErrorCode::INVALID_REPLICA;
    }

    return TransferData(replica_descriptor, slices, TransferRequest::READ,
                        intent);
}

ErrorCode Client::ReadDfsReplica(const std::string& key,
                                 const Replica::Descriptor& replica_descriptor,
                                 std::vector<Slice>& slices) {
    if (!replica_descriptor.is_dfs_replica()) {
        return ErrorCode::INVALID_REPLICA;
    }
    if (!DfsReadAllowed()) {
        return ErrorCode::DFS_SERVICE_UNAVAILABLE;
    }
    if (!dfs_storage_backend_) {
        LOG(ERROR) << "DFS backend is not initialized";
        if (auto* dfs_metric = GetDfsMetricPtr()) {
            dfs_metric->RecordReadErrors(
                toString(ErrorCode::DFS_SERVICE_UNAVAILABLE));
        }
        return ErrorCode::DFS_SERVICE_UNAVAILABLE;
    }

    auto* dfs_metric = GetDfsMetricPtr();
    const auto& desc = replica_descriptor.get_dfs_descriptor();
    std::vector<DfsReadRequest> requests{
        DfsReadRequest{key, desc, slices, nullptr}};
    const auto read_start = std::chrono::steady_clock::now();
    auto results = dfs_storage_backend_->BatchRead(requests);
    const auto read_latency_us = elapsed_us_since(read_start);
    if (results.size() != 1) {
        LOG(ERROR) << "DFS BatchRead response size mismatch for key " << key;
        if (dfs_metric) {
            dfs_metric->RecordReadErrors(toString(ErrorCode::INTERNAL_ERROR));
        }
        return ErrorCode::INTERNAL_ERROR;
    }
    if (!results[0]) {
        LOG(ERROR) << "DFS read failed, action=read, key=" << key
                   << ", offset=" << desc.offset
                   << ", size=" << desc.object_size
                   << ", latency_us=" << read_latency_us
                   << ", error=" << results[0].error();
        if (dfs_metric) {
            dfs_metric->RecordReadErrors(toString(results[0].error()));
        }
        return results[0].error();
    }
    if (dfs_metric) {
        dfs_metric->ObserveRead(1, static_cast<int64_t>(desc.object_size),
                                read_latency_us);
    }
    VLOG(1) << "DFS read finished, action=read, key=" << key
            << ", offset=" << desc.offset << ", size=" << desc.object_size
            << ", latency_us=" << read_latency_us;
    return ErrorCode::OK;
}

void Client::ReconcileMissingKvcsReplica(
    const std::string& key, const QueryResult& query_result,
    const Replica::Descriptor& replica_descriptor) {
    if (!dfs_storage_backend_ || !dfs_storage_backend_->UsesKvcs() ||
        !replica_descriptor.is_dfs_replica()) {
        return;
    }
    if (!query_result.resolved_tenant_id.has_value()) {
        LOG(WARNING) << "Cannot reconcile missing KVCS replica without "
                        "resolved tenant, key="
                     << key;
        return;
    }

    auto evicted = master_client_.EvictDiskReplicaIfCurrent(
        key, *query_result.resolved_tenant_id, ReplicaType::DFS,
        replica_descriptor.id);
    if (!evicted) {
        LOG(WARNING) << "Failed to reconcile missing KVCS replica, key=" << key
                     << ", replica_id=" << replica_descriptor.id
                     << ", error=" << toString(evicted.error());
    } else if (!*evicted) {
        VLOG(1) << "KVCS replica was replaced before miss reconciliation, key="
                << key << ", replica_id=" << replica_descriptor.id;
    }
}

std::vector<tl::expected<void, ErrorCode>> Client::BatchReadFileReplicaRanges(
    const std::vector<std::string>& keys,
    const std::vector<Replica::Descriptor>& replicas,
    const std::vector<Slice>& windows,
    const std::vector<uint64_t>& value_offsets) {
    std::vector<tl::expected<void, ErrorCode>> results(
        keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    if (keys.size() != replicas.size() || keys.size() != windows.size() ||
        keys.size() != value_offsets.size()) {
        LOG(ERROR) << "BatchReadFileReplicaRanges size mismatch";
        return results;
    }

    std::vector<DfsReadRequest> dfs_requests;
    std::vector<size_t> dfs_indexes;
    for (size_t i = 0; i < keys.size(); ++i) {
        if (windows[i].size >
            static_cast<size_t>(std::numeric_limits<int64_t>::max())) {
            continue;
        }
        if (replicas[i].is_disk_replica()) {
            if (!storage_backend_) {
                LOG(ERROR) << "Storage backend is not initialized";
                results[i] = tl::unexpected(ErrorCode::INTERNAL_ERROR);
                continue;
            }
            if (value_offsets[i] >
                static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
                continue;
            }
            std::vector<Slice> slices{windows[i]};
            auto loaded = storage_backend_->LoadObject(
                replicas[i].get_disk_descriptor().file_path, slices,
                static_cast<int64_t>(windows[i].size),
                static_cast<int64_t>(value_offsets[i]));
            results[i] = loaded ? tl::expected<void, ErrorCode>{}
                                : tl::unexpected(loaded.error());
            continue;
        }
        if (!replicas[i].is_dfs_replica()) {
            results[i] = tl::unexpected(ErrorCode::INVALID_REPLICA);
            continue;
        }
        if (!metadata_client_->dfs().range_reads) {
            results[i] = tl::unexpected(ErrorCode::NOT_SUPPORTED);
            continue;
        }
        if (!dfs_storage_backend_) {
            LOG(ERROR) << "DFS backend is not initialized";
            results[i] = tl::unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
            if (auto* dfs_metric = GetDfsMetricPtr()) {
                dfs_metric->RecordReadErrors(
                    toString(ErrorCode::DFS_SERVICE_UNAVAILABLE));
            }
            continue;
        }
        dfs_requests.push_back(DfsReadRequest{keys[i],
                                              replicas[i].get_dfs_descriptor(),
                                              {windows[i]},
                                              nullptr,
                                              value_offsets[i],
                                              true});
        dfs_indexes.push_back(i);
        results[i] = {};
    }

    if (dfs_requests.empty()) return results;

    // Same counters as Get/BatchGet. Bytes are the window that was read,
    // not the full object: a layer transfers only that window.
    auto* dfs_metric = GetDfsMetricPtr();
    const auto dfs_read_start = std::chrono::steady_clock::now();
    auto dfs_results = dfs_storage_backend_->BatchRead(dfs_requests);
    const auto dfs_read_latency_us = elapsed_us_since(dfs_read_start);
    if (dfs_results.size() != dfs_requests.size()) {
        LOG(ERROR) << "DFS BatchRead response size mismatch: expected "
                   << dfs_requests.size() << ", got " << dfs_results.size();
        for (size_t index : dfs_indexes) {
            results[index] = tl::unexpected(ErrorCode::INTERNAL_ERROR);
        }
        if (dfs_metric) {
            dfs_metric->RecordReadErrors(
                toString(ErrorCode::INTERNAL_ERROR),
                static_cast<int64_t>(dfs_indexes.size()));
        }
        return results;
    }

    int64_t dfs_success_keys = 0;
    int64_t dfs_success_bytes = 0;
    for (size_t j = 0; j < dfs_results.size(); ++j) {
        const size_t index = dfs_indexes[j];
        if (!dfs_results[j]) {
            LOG(ERROR) << "DFS range read failed, action=range_read, key="
                       << keys[index] << ", error=" << dfs_results[j].error();
            results[index] = tl::unexpected(dfs_results[j].error());
            if (dfs_metric) {
                dfs_metric->RecordReadErrors(toString(dfs_results[j].error()));
            }
            continue;
        }
        ++dfs_success_keys;
        dfs_success_bytes += static_cast<int64_t>(windows[index].size);
    }
    if (dfs_metric && dfs_success_keys > 0) {
        dfs_metric->ObserveRead(dfs_success_keys, dfs_success_bytes,
                                dfs_read_latency_us);
    }
    return results;
}

ErrorCode Client::TransferReadRange(
    const Replica::Descriptor& replica_descriptor, std::vector<Slice>& slices,
    uint64_t src_offset) {
    return TransferReadInternal(replica_descriptor, slices, src_offset);
}

void Client::PollAndDispatchTasks() {
    if (!task_running_.load()) return;
    auto fetch_result = FetchTasks(kTaskBatchSize);
    if (fetch_result.has_value()) {
        const auto& tasks = fetch_result.value();
        if (!tasks.empty()) {
            LOG(INFO) << "action=task_poll_success"
                      << ", task_count=" << tasks.size();
            for (const auto& task_assignment : tasks) {
                SubmitTask(task_assignment);
            }
        }
    } else {
        ErrorCode error = fetch_result.error();
        // RPC failures are expected during connection failures.
        if (error != ErrorCode::RPC_FAIL) {
            LOG(WARNING) << "action=task_poll_failed"
                         << ", error_code=" << error;
        }
    }
}

void Client::TaskPollThreadMain() {
    const auto poll_interval = std::chrono::milliseconds(1000);

    while (task_poll_running_.load()) {
        PollAndDispatchTasks();
        std::this_thread::sleep_for(poll_interval);
    }
}

void Client::SubmitTask(const TaskAssignment& assignment) {
    if (!task_running_.load()) {
        LOG(WARNING) << "action=task_rejected" << ", task_id=" << assignment.id
                     << ", reason=executor_stopped";
        return;
    }

    // Construct ClientTask from TaskAssignment
    ClientTask client_task;
    client_task.assignment = assignment;
    client_task.retry_count = 0;

    task_thread_pool_.enqueue(
        [this, client_task]() { ExecuteTask(client_task); });
}

void Client::ExecuteTask(const ClientTask& client_task) {
    const auto& assignment = client_task.assignment;
    ErrorCode result = ErrorCode::OK;

    try {
        switch (assignment.type) {
            case TaskType::REPLICA_COPY: {
                ReplicaCopyPayload payload;
                struct_json::from_json(payload, assignment.payload);
                const UUID dynamic_lease_id{
                    payload.dynamic_replication_lease_id_high,
                    payload.dynamic_replication_lease_id_low};
                auto copy_result =
                    Copy(payload.key, payload.tenant_id, payload.source,
                         payload.targets, dynamic_lease_id,
                         payload.dynamic_replication_version_epoch);
                if (copy_result.has_value()) {
                    result = ErrorCode::OK;
                } else {
                    result = copy_result.error();
                }
                break;
            }
            case TaskType::REPLICA_MOVE: {
                ReplicaMovePayload payload;
                struct_json::from_json(payload, assignment.payload);
                auto move_result = Move(payload.key, payload.tenant_id,
                                        payload.source, payload.target);
                if (move_result.has_value()) {
                    result = ErrorCode::OK;
                } else {
                    result = move_result.error();
                }
                break;
            }
            default:
                LOG(ERROR) << "action=task_execution_failed"
                           << ", task_id=" << assignment.id
                           << ", error=unknown_task_type"
                           << ", task_type=" << assignment.type;
                result = ErrorCode::INVALID_PARAMS;
                break;
        }
    } catch (const std::exception& e) {
        LOG(ERROR) << "action=task_execution_failed"
                   << ", task_id=" << assignment.id << ", error=exception"
                   << ", exception=" << e.what();
        result = ErrorCode::INTERNAL_ERROR;
    }

    if (result == ErrorCode::OK) {
        TaskCompleteRequest complete_request;
        complete_request.id = assignment.id;
        complete_request.status = TaskStatus::SUCCESS;
        complete_request.message = "Task completed successfully";
        auto complete_result =
            master_client_.MarkTaskToComplete(complete_request);
        if (!complete_result.has_value()) {
            LOG(WARNING) << "action=task_complete_failed"
                         << ", task_id=" << assignment.id
                         << ", error_code=" << complete_result.error();
        }
    } else {
        uint32_t current_retry_count = client_task.retry_count;
        // Only retry on allocation failures (NO_AVAILABLE_HANDLE)
        // Other errors (e.g., OBJECT_NOT_FOUND, REPLICA_NOT_FOUND) should
        // not be retried
        bool should_retry =
            (result == ErrorCode::NO_AVAILABLE_HANDLE) &&
            (current_retry_count < assignment.max_retry_attempts);

        if (should_retry) {
            ClientTask retry_task = client_task;
            retry_task.increment_retry();

            const auto retry_delay =
                std::chrono::milliseconds(50 * (current_retry_count + 1));
            std::this_thread::sleep_for(retry_delay);

            LOG(WARNING) << "action=task_execution_failed_retry"
                         << ", task_id=" << assignment.id
                         << ", error_code=" << result
                         << ", retry_count=" << current_retry_count
                         << ", max_retry_count="
                         << assignment.max_retry_attempts << ", will_retry=true"
                         << ", retry_delay=" << retry_delay.count() << "ms";

            task_thread_pool_.enqueue(
                [this, retry_task]() { ExecuteTask(retry_task); });
        } else {
            LOG(ERROR) << "action=task_execution_failed"
                       << ", task_id=" << assignment.id
                       << ", error_code=" << result
                       << ", retry_count=" << current_retry_count
                       << ", max_retry_count=" << assignment.max_retry_attempts;
            TaskCompleteRequest complete_request;
            complete_request.id = assignment.id;
            complete_request.status = TaskStatus::FAILED;
            complete_request.message =
                toString(result) + " (max retries reached: " +
                std::to_string(assignment.max_retry_attempts) + ")";
            auto complete_result =
                master_client_.MarkTaskToComplete(complete_request);
            if (!complete_result.has_value()) {
                LOG(WARNING) << "action=task_complete_failed"
                             << ", task_id=" << assignment.id
                             << ", error_code=" << complete_result.error();
            }
        }
    }
}

void Client::StorageHeartbeatThreadMain() {
    // How many failed pings before reconnecting via the HA coordinator
    const int max_ping_fail_count = 3;
    // How long to wait for next ping after success
    const int success_ping_interval_ms = 1000;
    // How long to wait for next ping after failure
    const int fail_ping_interval_ms = 1000;
    // Increment after a ping failure, reset after a ping success
    int ping_fail_count = 0;

    auto remount_segment = [this]() {
        // This lock must be held until the remount rpc is finished,
        // otherwise there will be corner cases, e.g., a segment is
        // unmounted successfully first, and then remounted again in
        // this thread.
        std::lock_guard<std::mutex> lock(mounted_segments_mutex_);
        std::vector<Segment> segments;
        for (auto it : mounted_segments_) {
            auto& segment = it.second;
            segments.emplace_back(segment);
        }
        auto remount_result = master_client_.ReMountSegment(segments);
        if (!remount_result) {
            ErrorCode err = remount_result.error();
            LOG(ERROR) << "Failed to remount segments: " << err;
        }
        // Re-publish Transfer Engine segment descriptors to the HTTP
        // metadata server.  When Master (which hosts the HTTP metadata
        // server in the same process) is killed and restarted, all
        // in-memory KV entries are lost.  ReMountSegment above only
        // restores Master-side allocation state; it does NOT write back
        // the transport-level segment descriptors.  Without this, remote
        // peers get HTTP 404 when querying our segment descriptor and
        // data transfers fail.
        auto metadata = transfer_engine_->getMetadata();
        if (metadata) {
            int rc = metadata->updateLocalSegmentDesc();
            if (rc != 0) {
                LOG(ERROR) << "Failed to re-publish segment descriptor "
                           << "to metadata server, rc=" << rc
                           << ", will retry in next heartbeat cycle";
                segment_desc_publish_pending_.store(true);
            } else {
                segment_desc_publish_pending_.store(false);
            }
            // Also re-publish RPC meta entry (mooncake/rpc_meta/<hostname>).
            // Remote peers need this to locate our RDMA RPC port for
            // handshake.  Like segment descriptors, this entry is lost
            // when the HTTP metadata server is cleared on Master restart.
            rc = metadata->rePublishRpcMetaEntry(local_hostname_);
            if (rc != 0) {
                LOG(ERROR) << "Failed to re-publish RPC meta entry "
                           << "to metadata server, rc=" << rc
                           << ", will retry in next heartbeat cycle";
                rpc_meta_publish_pending_.store(true);
            } else {
                rpc_meta_publish_pending_.store(false);
            }
        }
        // Note: LOCAL_DISK segment remount is NOT done here.
        // It is handled by FileStorage::Heartbeat() when it detects
        // SEGMENT_NOT_FOUND, which also triggers ScanMeta to
        // re-register offloaded object metadata.
    };
    // Use another thread to remount segments to avoid blocking the ping
    // thread
    std::future<void> remount_segment_future;

    while (storage_heartbeat_running_.load()) {
        // Join the remount segment thread if it is ready
        if (remount_segment_future.valid() &&
            remount_segment_future.wait_for(std::chrono::seconds(0)) ==
                std::future_status::ready) {
            remount_segment_future = std::future<void>();
        }

        auto ping_result = metrics_
                               ? metrics_->master_heartbeat_metric.ObservePing(
                                     [this] { return master_client_.Ping(); })
                               : master_client_.Ping();
        if (ping_result) {
            // Reset ping failure count
            ping_fail_count = 0;
            last_ping_success_.store(true);
            auto& ping_response = ping_result.value();
            if (ping_response.dfs_root_binding.has_value()) {
                if (auto backend = std::atomic_load_explicit(
                        &heartbeat_dfs_backend_, std::memory_order_acquire)) {
                    if (!backend->UpdateDfsRootBinding(
                            *ping_response.dfs_root_binding)) {
                        LOG(WARNING) << "Rejected DFS root binding from Ping";
                    }
                }
            }
            if (ping_response.client_status == ClientStatus::NEED_REMOUNT &&
                !remount_segment_future.valid()) {
                // Ensure at most one remount segment thread is running
                remount_segment_future =
                    std::async(std::launch::async, remount_segment);
            } else if (segment_desc_publish_pending_.load() &&
                       !remount_segment_future.valid()) {
                // Previous remount succeeded but updateLocalSegmentDesc()
                // failed (e.g. transient HTTP error).  Retry it directly
                // without re-running ReMountSegment.
                auto metadata = transfer_engine_->getMetadata();
                if (metadata) {
                    int rc = metadata->updateLocalSegmentDesc();
                    if (rc != 0) {
                        LOG(ERROR)
                            << "Retry: failed to re-publish segment "
                            << "descriptor to metadata server, rc=" << rc;
                    } else {
                        LOG(INFO) << "Retry: successfully re-published "
                                  << "segment descriptor to metadata server";
                        segment_desc_publish_pending_.store(false);
                    }
                }
            } else if (rpc_meta_publish_pending_.load() &&
                       !remount_segment_future.valid()) {
                // Previous remount succeeded but rePublishRpcMetaEntry()
                // failed.  Retry it directly.
                auto metadata = transfer_engine_->getMetadata();
                if (metadata) {
                    int rc = metadata->rePublishRpcMetaEntry(local_hostname_);
                    if (rc != 0) {
                        LOG(ERROR)
                            << "Retry: failed to re-publish RPC "
                            << "meta entry to metadata server, rc=" << rc;
                    } else {
                        LOG(INFO) << "Retry: successfully re-published "
                                  << "RPC meta entry to metadata server";
                        rpc_meta_publish_pending_.store(false);
                    }
                }
            }

            std::this_thread::sleep_for(
                std::chrono::milliseconds(success_ping_interval_ms));
            continue;
        }

        ping_fail_count++;
        last_ping_success_.store(false);
        if (ping_fail_count < max_ping_fail_count) {
            LOG(ERROR) << "Failed to ping master";
            std::this_thread::sleep_for(
                std::chrono::milliseconds(fail_ping_interval_ms));
            continue;
        }

        // Exceeded ping failure threshold. Reconnect based on mode.
        if (leader_coordinator_) {
            LOG(ERROR)
                << "Failed to ping master for " << ping_fail_count
                << " times; fetching latest master view and reconnecting";
            auto current_view = leader_coordinator_->ReadCurrentView();
            if (!current_view) {
                LOG(ERROR) << "Failed to get new master view: "
                           << toString(current_view.error());
                std::this_thread::sleep_for(
                    std::chrono::milliseconds(fail_ping_interval_ms));
                continue;
            }
            if (!current_view.value().has_value()) {
                LOG(WARNING) << "No active master view is published yet";
                std::this_thread::sleep_for(
                    std::chrono::milliseconds(fail_ping_interval_ms));
                continue;
            }

            const auto& next_view = current_view.value().value();
            auto err = SwitchLeader(next_view);
            if (err != ErrorCode::OK) {
                LOG(ERROR) << "Failed to connect to master "
                           << next_view.leader_address << ": " << toString(err);
                std::this_thread::sleep_for(
                    std::chrono::milliseconds(fail_ping_interval_ms));
                continue;
            }

            LOG(INFO) << "Reconnected to master " << next_view.leader_address;
            ping_fail_count = 0;
        } else {
            const std::string current_master_address = direct_master_address_;
            LOG(ERROR) << "Failed to ping master for " << ping_fail_count
                       << " times (non-HA); reconnecting to "
                       << current_master_address;
            auto err = ConnectMasterEndpoint(current_master_address);
            if (err != ErrorCode::OK) {
                LOG(ERROR) << "Reconnect failed to " << current_master_address
                           << ": " << toString(err);
                std::this_thread::sleep_for(
                    std::chrono::milliseconds(fail_ping_interval_ms));
                continue;
            }
            LOG(INFO) << "Reconnected to master " << current_master_address;
            last_ping_success_.store(true);
            ping_fail_count = 0;
        }
    }
    // Explicitly wait for the remount segment thread to finish
    if (remount_segment_future.valid()) {
        remount_segment_future.wait();
    }
}

ErrorCode Client::FindFirstCompleteReplica(
    const std::vector<Replica::Descriptor>& replica_list,
    Replica::Descriptor& replica) const {
    // Find the first complete replica
    for (size_t i = 0; i < replica_list.size(); ++i) {
        if (replica_list[i].status == ReplicaStatus::COMPLETE) {
            replica = replica_list[i];
            return ErrorCode::OK;
        }
    }

    // No complete replica found
    return ErrorCode::INVALID_REPLICA;
}

tl::expected<Replica::Descriptor, ErrorCode> Client::GetPreferredReplica(
    const std::vector<Replica::Descriptor>& replica_list) {
    if (replica_list.empty()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (mounted_segments_.empty() || replica_list.size() == 1) {
        return replica_list[0];
    }

    std::unordered_set<std::string> local_endpoints;
    {
        std::lock_guard<std::mutex> lock(mounted_segments_mutex_);
        for (const auto& [segment_id, segment] : mounted_segments_) {
            local_endpoints.insert(segment.te_endpoint);
        }
    }

    // Prefer local MEMORY replicas first
    for (const auto& rep : replica_list) {
        if (rep.is_memory_replica()) {
            const auto& mem_desc = rep.get_memory_descriptor();
            const std::string& endpoint =
                mem_desc.buffer_descriptor.transport_endpoint_;
            if (local_endpoints.count(endpoint)) {
                return rep;
            }
        }
    }

    // Then prefer local NOF_SSD replicas
    for (const auto& rep : replica_list) {
        if (rep.is_nof_replica()) {
            const auto& nof_desc = rep.get_nof_descriptor();
            const std::string& endpoint =
                nof_desc.buffer_descriptor.transport_endpoint_;
            if (local_endpoints.count(endpoint)) {
                return rep;
            }
        }
    }

    return replica_list[0];
}

ErrorCode Client::InitLocalHotCache() {
    hot_cache_handler_.reset();
    UnregisterLocalHotCacheMemory();
    hot_cache_.reset();
    admission_sketch_.reset();

    if (object_checksum_enabled_) {
        return ErrorCode::OK;
    }

    const auto config = LocalHotCacheConfig::FromEnvironment();
    if (config.total_size_bytes == 0) {
        return ErrorCode::OK;
    }

    size_t thread_num = 2;

    // Enable hot cache
    {
        hot_cache_ = std::make_shared<LocalHotCache>(
            config.total_size_bytes, config.block_size_bytes, config.use_shm);
        // Check if cache initialization was successful
        if (hot_cache_->GetCacheSize() == 0) {
            LOG(ERROR)
                << "Local hot cache creation failed: no blocks allocated. "
                << "total_cache=" << config.total_size_bytes;
            hot_cache_.reset();
            hot_cache_handler_.reset();
            admission_sketch_.reset();
            return ErrorCode::INVALID_PARAMS;
        }

        // For shm-backed (HugeTLB) hot caches, ShmHelper::allocate rounds the
        // mapping up to hugepage granularity while GetTotalSize() reports the
        // logical size, so registering the logical size could end an MR inside
        // the last huge page (madvise MADV_DONTFORK then fails with EINVAL).
        // Register the full segment instead, same rule as
        // RealClient::register_buffer_internal.
        size_t hot_cache_reg_size = hot_cache_->GetTotalSize();
        if (auto shm_seg = hot_cache_->GetShmSegment()) {
            hot_cache_reg_size = shm_seg->size;
        }
        int rc = transfer_engine_->registerLocalMemory(
            hot_cache_->GetBaseAddress(), hot_cache_reg_size, kWildcardLocation,
            true, true);
        if (rc != 0) {
            LOG(ERROR)
                << "Failed to register local hot cache memory with transfer "
                   "engine, base="
                << hot_cache_->GetBaseAddress()
                << ", size=" << hot_cache_->GetTotalSize() << ", ret=" << rc;
            hot_cache_.reset();
            hot_cache_handler_.reset();
            admission_sketch_.reset();
            hot_cache_memory_registered_ = false;
            return ErrorCode::INVALID_PARAMS;
        }
        hot_cache_memory_registered_ = true;

        LOG(INFO) << "Local hot cache enabled with cache size="
                  << config.total_size_bytes
                  << ", block size=" << config.block_size_bytes
                  << ", block amount=" << hot_cache_->GetCacheSize()
                  << ", shm=" << (config.use_shm ? "on" : "off")
                  << ", transfer engine registered=on";
        // Create async handler with 2 worker threads
        hot_cache_handler_ =
            std::make_unique<LocalHotCacheHandler>(hot_cache_, thread_num);
        admission_sketch_ = std::make_unique<CountMinSketch>();
        admission_threshold_ = config.admission_threshold;
    }
    return ErrorCode::OK;
}

void Client::UnregisterLocalHotCacheMemory() {
    if (!(hot_cache_ && hot_cache_memory_registered_)) {
        return;
    }
    if (!transfer_engine_) {
        hot_cache_memory_registered_ = false;
        return;
    }

    int rc = transfer_engine_->unregisterLocalMemory(
        hot_cache_->GetBaseAddress(), true);
    if (rc != 0 && rc != ERR_ADDRESS_NOT_REGISTERED) {
        LOG(ERROR)
            << "Failed to unregister local hot cache memory from transfer "
               "engine, base="
            << hot_cache_->GetBaseAddress()
            << ", size=" << hot_cache_->GetTotalSize() << ", ret=" << rc;
    }
    hot_cache_memory_registered_ = false;
}

void Client::ProcessSlicesAsync(const std::string& key,
                                const std::vector<Slice>& slices,
                                const Replica::Descriptor& replica) {
    if (!(hot_cache_ && replica.is_memory_replica())) {
        return;
    }

    // Skip local data unless hot cache is in shm mode (shared with dummy
    // clients who need local data cached for zero-copy access).
    if (!hot_cache_->IsShm() && IsReplicaOnLocalMemory(replica)) {
        return;
    }

    // The writeback copies out of the read destination with a host memcpy
    // (LocalHotCacheHandler::SubmitPutTask), so a slice that landed in device
    // memory (e.g. batch_get_into into CUDA buffers) would fault the reader.
    // Device-resident results are not cached through this path.
    auto runtime_accelerator =
        device::GetAcceleratorRegistry().RuntimeAccelerators();
    size_t device_dest_slices = 0;
    // Identify TE transfer slices (non-local) and submit async put tasks
    for (size_t i = 0; i < slices.size(); ++i) {
        if (runtime_accelerator.FindDeviceForPointer(slices[i].ptr) !=
            nullptr) {
            ++device_dest_slices;
            continue;
        }
        if (!hot_cache_handler_->SubmitPutTask(key, slices[i])) {
            LOG(ERROR) << "Failed to submit hot cache put task for key=" << key
                       << " slice_idx=" << i;
            return;
        }
    }
    if (device_dest_slices > 0) {
        LOG(INFO) << "Skipped hot-cache writeback for " << device_dest_slices
                  << " device-resident slice(s), key=" << key;
    }
}

bool Client::IsReplicaOnLocalMemory(const Replica::Descriptor& replica) {
    if (!replica.is_memory_replica()) {
        return false;
    }
    const auto replica_transfer_endpoint =
        replica.get_memory_descriptor().buffer_descriptor.transport_endpoint_;
    // Fast paths first: lock-free comparisons against this client's own
    // endpoint/hostname.
    if (metadata_connstring_ == P2PHANDSHAKE) {
        if (replica_transfer_endpoint == GetTransportEndpoint()) {
            return true;
        }
    } else if (local_hostname_ == replica_transfer_endpoint) {
        return true;
    }
    // Fallback: the replica's endpoint may address one of this client's
    // mounted segments by segment name or TE endpoint (e.g. when the writer
    // published the segment under a name different from local_hostname_).
    std::lock_guard<std::mutex> lock(mounted_segments_mutex_);
    for (const auto& [segment_id, segment] : mounted_segments_) {
        if (replica_transfer_endpoint == segment.name ||
            replica_transfer_endpoint == segment.te_endpoint) {
            return true;
        }
    }
    return false;
}

std::vector<tl::expected<bool, ErrorCode>> Client::BatchIsExistByReplicaType(
    const std::vector<std::string>& keys, ReplicaType replica_type) {
    auto response =
        metadata_client_->BatchExistKeyByReplicaType(keys, replica_type);

    if (response.size() != keys.size()) {
        LOG(ERROR) << "BatchExistKeyByReplicaType response size mismatch. "
                   << "Expected: " << keys.size() << ", Got: "
                   << response.size();
        std::vector<tl::expected<bool, ErrorCode>> results;
        results.reserve(keys.size());
        for (size_t i = 0; i < keys.size(); ++i) {
            results.emplace_back(tl::unexpected(ErrorCode::RPC_FAIL));
        }
        return results;
    }

    return response;
}

ReplicateConfig Client::AttachHostId(const ReplicateConfig& config) const {
    ReplicateConfig client_cfg = config;
    if (dfs_storage_backend_ && dfs_storage_backend_->UsesKvcs()) {
        // KVCS is represented by one Mooncake DFS descriptor. The adapter
        // independently handles target placement and provider replicas, so a
        // Mooncake replica count greater than one must not create a policy the
        // single target descriptor cannot satisfy.
        client_cfg.dfs_replica_num = 1;
    }
    if (!host_id_.empty()) {
        client_cfg.host_id = host_id_;
    }
    return client_cfg;
}

void Client::SubmitDfsWriteChunk(
    std::vector<PutOperation>& ops, const std::vector<size_t>& chunk_indices,
    bool is_upsert, bool allow_async,
    std::chrono::steady_clock::time_point deadline, bool* staging_timed_out_out,
    bool* staging_exceeds_limit_out,
    std::chrono::steady_clock::time_point dfs_started, uint64_t timeout_ms,
    const DfsWritePlan& write) {
    if (staging_timed_out_out) *staging_timed_out_out = false;
    if (staging_exceeds_limit_out) *staging_exceeds_limit_out = false;
    std::vector<std::string> keys;
    std::vector<const std::vector<Slice>*> slice_lists;
    std::vector<DistributedFSDescriptor> descriptors;
    std::vector<size_t> op_indices;
    auto* dfs_metric = GetDfsMetricPtr();
    int64_t skipped_writes = 0;
    size_t blocked_writes = 0;
    std::map<UUID, bool> allowed;
    const bool bucket_mode =
        dfs_storage_backend_ != nullptr &&
        dfs_storage_backend_->GetAllocatorType() == DfsAllocatorType::BUCKET;

    for (size_t i : chunk_indices) {
        auto& op = ops[i];
        if (op.IsResolved() ||
            op.transfer_summary.allocated_dfs_replicas == 0) {
            continue;
        }
        // A DFS replica was allocated but is abandoned because a peer replica
        // failed first. Without this counter the write simply disappears: no
        // error is recorded against DFS and no I/O is attempted.
        if (!NonDfsTransfersSucceeded(op.transfer_summary)) {
            ++skipped_writes;
            VLOG(1) << "Skipping DFS write, action=skip, key=" << op.key
                    << ", reason=non_dfs_transfer_failed";
            continue;
        }
        // In BUCKET mode, an incomplete requested topology will be revoked.
        // Skipping the DFS write keeps that revoke unambiguous instead of
        // racing a background completion. A memory-exhausted object is the
        // exception: its DFS replica is the whole object, so it must still be
        // written.
        if (bucket_mode &&
            !HasExpectedReplicaAllocation(op.ToReplicateConfig(),
                                          op.transfer_summary,
                                          /*allow_missing_dfs=*/false,
                                          /*allow_missing_memory=*/true)) {
            continue;
        }

        auto dfs_it = std::find_if(op.replicas.begin(), op.replicas.end(),
                                   [](const Replica::Descriptor& replica) {
                                       return replica.is_dfs_replica();
                                   });
        if (dfs_it == op.replicas.end()) {
            op.transfer_summary.RecordFailure(ReplicaType::DFS,
                                              ErrorCode::INVALID_REPLICA);
            op.AppendFailureContext("Allocated DFS replica has no descriptor");
            if (dfs_metric) {
                dfs_metric->RecordWriteErrors(
                    toString(ErrorCode::INVALID_REPLICA));
            }
            continue;
        }
        const auto& dfs = dfs_it->get_dfs_descriptor();
        if (write) {
            const auto owner = dfs.MasterEpoch();
            auto [it, first] = allowed.try_emplace(owner);
            if (first) it->second = metadata_client_->AllowWrite(write, owner);
            if (!it->second) {
                ++blocked_writes;
                op.transfer_summary.RecordFailure(
                    ReplicaType::DFS, ErrorCode::DFS_SERVICE_UNAVAILABLE);
                // Keep the allocation for FinishStaging to revoke.
                continue;
            }
        }
        keys.push_back(op.key);
        slice_lists.push_back(&op.slices);
        descriptors.push_back(dfs);
        op_indices.push_back(i);
    }
    if (dfs_metric && skipped_writes > 0) {
        dfs_metric->RecordSkippedWrites(skipped_writes);
    }
    if (dfs_metric && blocked_writes) {
        dfs_metric->RecordMoonIndexWrites("skipped_slow", blocked_writes);
    }

    if (keys.empty()) return;

    auto backend = dfs_storage_backend_;
    if (!backend) {
        // No backend: fail every affected key here instead of queueing a task
        // that would dereference a null pointer.
        LOG(ERROR) << "DFS backend is unavailable; failing " << keys.size()
                   << " DFS writes";
        if (dfs_metric) dfs_metric->RecordWriteErrors(toString(ErrorCode::DFS_SERVICE_UNAVAILABLE), static_cast<int64_t>(op_indices.size()));
        for (const size_t index : op_indices) {
            auto& op = ops[index];
            op.transfer_summary.RecordFailure(
                ReplicaType::DFS, ErrorCode::DFS_SERVICE_UNAVAILABLE);
            op.AppendFailureContext("DFS backend is not initialized");
        }
        return;
    }

    // Restore the allocator's original contract: BUCKET writes are staged and
    // asynchronous, while SHARD writes remain synchronous. The configured
    // deadline limits publication of an asynchronous DFS replica; it does not
    // turn every allocator into a detached write path.
    const bool async_write =
        allow_async && backend->GetAllocatorType() == DfsAllocatorType::BUCKET;
    if (!async_write) {
        // The staging wait must fit inside the BatchPut deadline, otherwise
        // a short MOONCAKE_DFS_BATCH_PUT_TIMEOUT_MS would be ignored and the
        // caller would block for the full arena wait instead of returning
        // on time. Mirror the asynchronous path's min(arena_wait, left).
        const auto sync_staging_wait = [&]() -> std::chrono::milliseconds {
            if (deadline == std::chrono::steady_clock::time_point::max()) {
                return dfs_write_arena_wait_;
            }
            const auto left =
                std::chrono::duration_cast<std::chrono::milliseconds>(
                    std::max(deadline - std::chrono::steady_clock::now(),
                             std::chrono::steady_clock::duration::zero()));
            return std::min(dfs_write_arena_wait_, left);
        }();
        auto results = WriteDfsReplicas(keys, slice_lists, descriptors, nullptr,
                                        sync_staging_wait);
        for (size_t i = 0; i < results.size(); ++i) {
            auto& op = ops[op_indices[i]];
            if (results[i] == ErrorCode::OK) {
                op.transfer_summary.RecordSuccess(ReplicaType::DFS);
            } else {
                op.transfer_summary.RecordFailure(ReplicaType::DFS, results[i]);
                op.AppendFailureContext("Synchronous DFS write failed: " +
                                        toString(results[i]));
            }
        }
        return;
    }

    std::shared_ptr<AsyncDfsWriteContext> context;
    bool staged = false;
    bool staging_allocation_timed_out = false;
    bool staging_request_exceeds_limit = false;
    try {
        context = std::make_shared<AsyncDfsWriteContext>();
        context->deadline = deadline;
        // All chunks share the DFS entry time and the same deadline budget.
        context->submission_started = dfs_started;
        context->timeout_ms = timeout_ms;
        context->keys = keys;
        context->descriptors = descriptors;
        context->write = write;
        context->backend = std::move(backend);
        context->unified_buffer_allocator = unified_buffer_allocator_;
        if (!context->unified_buffer_allocator) {
            LOG(ERROR) << "DFS_UNIFIED_BUFFER_ALLOCATION_FAILED kind=write "
                          "mode=asynchronous reason=allocator_unavailable";
            ObserveUnifiedDfsBufferAllocationFailure(
                DfsBufferUsageKind::kWrite);
            throw std::runtime_error("Unified DFS buffer is unavailable");
        }
        size_t payload_size = 0;
        for (const auto* slices : slice_lists) {
            if (!slices) {
                throw std::runtime_error("DFS write staging size overflow");
            }
            const size_t slice_size = CalculateSliceSize(*slices);
            if (payload_size >
                std::numeric_limits<size_t>::max() - slice_size) {
                throw std::runtime_error("DFS write staging size overflow");
            }
            payload_size += slice_size;
        }
        const bool deadline_expired =
            deadline != std::chrono::steady_clock::time_point::max() &&
            deadline <= std::chrono::steady_clock::now();
        const auto staging_wait =
            deadline_expired
                ? std::chrono::milliseconds::zero()
                : deadline == std::chrono::steady_clock::time_point::max()
                      ? dfs_write_arena_wait_
                      : std::min(
                            dfs_write_arena_wait_,
                            std::chrono::duration_cast<std::chrono::milliseconds>(
                                deadline - std::chrono::steady_clock::now()));
        if (deadline_expired) staging_allocation_timed_out = true;
        const auto alloc_started = std::chrono::steady_clock::now();
        context->staging_buffer =
            context->unified_buffer_allocator->allocate_aligned_wait(
                payload_size, dfs_write_alignment_, DfsBufferUsageKind::kWrite,
                staging_wait, &staging_allocation_timed_out,
                &staging_request_exceeds_limit);
        context->buffer_wait_us = elapsed_us_since(alloc_started);
        if (!context->staging_buffer) {
            static DfsLogLimiter allocation_timing_limiter;
            const bool trace = dfs_read_trace_enabled();
            const auto suppressed = trace
                                        ? std::optional<uint64_t>{0}
                                        : allocation_timing_limiter.ShouldLog();
            if (suppressed) {
                const auto remaining_ms =
                    deadline == std::chrono::steady_clock::time_point::max()
                        ? int64_t{-1}
                        : std::max<int64_t>(
                              0,
                              std::chrono::duration_cast<
                                  std::chrono::milliseconds>(
                                  deadline - std::chrono::steady_clock::now())
                                  .count());
                LOG(WARNING)
                    << "DFS write timing: phase=buffer_allocation_failed"
                    << ", keys=" << keys.size()
                    << ", buffer_wait_us=" << context->buffer_wait_us
                    << ", deadline_ms=" << timeout_ms
                    << ", remaining_ms=" << remaining_ms
                    << ", arena_wait_limit_ms=" << dfs_write_arena_wait_.count()
                    << ", effective_wait_ms=" << staging_wait.count()
                    << ", allocation_timed_out=" << staging_allocation_timed_out
                    << ", request_exceeds_limit="
                    << staging_request_exceeds_limit
                    << ", suppressed=" << *suppressed;
            }
            LOG(ERROR) << "DFS_UNIFIED_BUFFER_ALLOCATION_FAILED kind=write "
                          "mode=asynchronous size="
                       << payload_size
                       << (staging_request_exceeds_limit
                               ? " reason=request_exceeds_limit"
                               : (staging_allocation_timed_out
                                      ? " reason=timeout"
                                      : " reason=allocator_failure"))
                       << ", "
                       << DescribeUnifiedBufferState(
                              context->unified_buffer_allocator);
            ObserveUnifiedDfsBufferAllocationFailure(
                DfsBufferUsageKind::kWrite);
            throw std::runtime_error("Unified DFS write buffer unavailable");
        }
        context->is_upsert = is_upsert;
        context->object_checksums.resize(keys.size());
        context->service_dual_writes.resize(keys.size());
        for (size_t i = 0; i < op_indices.size(); ++i) {
            const auto& op = ops[op_indices[i]];
            auto& metric = context->service_dual_writes[i];
            metric.eligible = op.service_dual_write_eligible;
            metric.memory_succeeded =
                op.transfer_summary.successful_memory_transfers ==
                op.requested_memory_replicas;
            metric.requested_dfs_replicas = op.requested_dfs_replicas;
        }
        const auto staging_start = std::chrono::steady_clock::now();
        staged = StageDfsWriteData(*context, slice_lists);
        context->staging_us = elapsed_us_since(staging_start);
        if (dfs_metric) dfs_metric->ObserveWriteStaging(context->staging_us);
    } catch (const std::exception& e) {
        LOG(ERROR) << "Failed to stage async DFS write: " << e.what();
    }
    if (!staged) {
        if (dfs_metric) dfs_metric->RecordWriteErrors(toString(ErrorCode::TRANSFER_FAIL), static_cast<int64_t>(op_indices.size()));
        for (const size_t index : op_indices) {
            auto& op = ops[index];
            op.transfer_summary.RecordFailure(
                ReplicaType::DFS, ErrorCode::TRANSFER_FAIL);
            op.AppendFailureContext(
                staging_request_exceeds_limit
                    ? "DFS staging request exceeds the unified buffer limit"
                    : (staging_allocation_timed_out
                           ? "DFS staging allocation wait timed out"
                           : "Failed to stage DFS write data"));
        }
        if (staging_timed_out_out) {
            *staging_timed_out_out = staging_allocation_timed_out;
        }
        if (staging_exceeds_limit_out) {
            *staging_exceeds_limit_out = staging_request_exceeds_limit;
        }
        return;
    }

    // No End may run until the foreground CRC is ready, even if DFS I/O
    // finishes before the memory replicas are finalized.
    bool checksums_ready = true;
    const bool compute_crc = metadata_client_->dfs().foreground_checksum;
    for (size_t i = 0; compute_crc && i < op_indices.size(); ++i) {
        auto& op = ops[op_indices[i]];
        ComputePutObjectChecksum(op, context->slices[i], true);
        context->object_checksums[i] = op.object_checksum;
        if (op.IsResolved()) checksums_ready = false;
    }
    if (!checksums_ready) {
        for (const size_t index : op_indices) {
            ops[index].transfer_summary.RecordFailure(ReplicaType::DFS,
                                                      ErrorCode::TRANSFER_FAIL);
        }
        // FinalizeBatchPut revokes all allocations for terminal CRC errors.
        return;
    }

    {
        std::lock_guard<std::mutex> lock(dfs_inflight_mutex_);
        if (dfs_writes_shutting_down_.load(std::memory_order_acquire)) {
            LOG(ERROR) << "Client is shutting down; refusing " << keys.size()
                       << " async DFS writes";
            for (const size_t index : op_indices) {
                auto& op = ops[index];
                op.transfer_summary.RecordFailure(
                    ReplicaType::DFS, ErrorCode::DFS_SERVICE_UNAVAILABLE);
                op.AppendFailureContext("Client is shutting down");
            }
            return;
        }
        ++dfs_inflight_writes_;
    }

    auto release_inflight = [this]() {
        std::lock_guard<std::mutex> lock(dfs_inflight_mutex_);
        if (dfs_inflight_writes_ > 0) --dfs_inflight_writes_;
        dfs_inflight_cv_.notify_all();
    };

    for (const auto& metric : context->service_dual_writes) {
        if (metric.eligible) BeginServiceDualWritePending();
    }

    try {
        {
            std::lock_guard<std::mutex> lock(service_metrics_mutex_);
            if (!service_metrics_snapshot_.service_endpoint.empty() &&
                context->deadline !=
                    std::chrono::steady_clock::time_point::max()) {
                service_pending_writes_.push_back(context);
            }
        }
#ifdef MOONCAKE_ENABLE_TEST_FAILPOINTS
        TestFailPoint::Wait("dfs_write_before_enqueue");
#endif
        context->enqueued_at = std::chrono::steady_clock::now();
        write_thread_pool_.enqueue([this, context, release_inflight]() {
            try {
                RunAsyncDfsWrite(context);
            } catch (const std::exception& e) {
                LOG(ERROR) << "Async DFS write task threw: " << e.what();
                CompleteAsyncDfsWriteMetrics(context, {});
            } catch (...) {
                LOG(ERROR) << "Async DFS write task threw an unknown exception";
                CompleteAsyncDfsWriteMetrics(context, {});
            }
            release_inflight();
        });
    } catch (const std::exception& e) {
        // Enqueue may fail after the reporter has already settled the deadline.
        LOG(ERROR) << "Failed to enqueue async DFS write: " << e.what();
        release_inflight();
        const bool metrics_already_settled =
            context->service_metrics_settled.exchange(true);
        if (!metrics_already_settled) {
            for (const auto& metric : context->service_dual_writes) {
                if (metric.eligible) CancelServiceDualWritePending();
            }
        }
        for (const size_t index : op_indices) {
            auto& op = ops[index];
            if (metrics_already_settled && op.service_dual_write_eligible) {
                // The reporter owns this completion; the foreground must not
                // count it again when it handles the rejected write.
                op.service_metric_recorded = true;
            }
            op.transfer_summary.RecordFailure(
                ReplicaType::DFS, ErrorCode::DFS_SERVICE_UNAVAILABLE);
            op.AppendFailureContext("Failed to enqueue async DFS write");
        }
        return;
    }

    // The foreground never waits for DFS I/O in BUCKET mode. Publish the
    // successful local tier now; the background task exclusively owns DFS
    // End/Revoke and applies the deadline only to DFS publication.
    for (size_t i = 0; i < op_indices.size(); ++i) {
        auto& op = ops[op_indices[i]];
        op.transfer_summary.RecordSuccess(ReplicaType::DFS);
        op.transfer_summary.dfs_completion_deferred = true;
    }
    if (dfs_metric && !metadata_client_->dfs().master_managed) {
        dfs_metric->RecordMoonIndexWrites("enqueued", op_indices.size());
    }
}

}  // namespace mooncake
