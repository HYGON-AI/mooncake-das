#include "storage_backend.h"

#include <algorithm>
#include <cmath>
#include <filesystem>
#include <limits>
#include <locale>
#include <sstream>
#include <string>
#include <sys/stat.h>
#include <unistd.h>

#include "bool_parser.h"
#include "config.h"
#include "config/distributed_storage_config.h"
#include "environ.h"
#include "environment_variables.h"

namespace mooncake {

namespace {

double ParseDiskEvictionRatioOr(const std::string& raw_value,
                                double default_value) {
    if (raw_value.empty()) {
        return default_value;
    }

    std::istringstream stream(raw_value);
    stream.imbue(std::locale::classic());

    double value = 0.0;
    stream >> value;
    if (stream.fail()) {
        return default_value;
    }
    if (!stream.eof() || !std::isfinite(value) || value <= 0.0 || value > 1.0) {
        return default_value;
    }
    return value;
}

// FabricMem host allocations must be 1GiB-aligned. Zero and negative sizes
// are left alone. A positive size that is already a multiple of 1GiB stays
// unchanged; any other positive size rounds up to the next boundary.
int64_t AlignUpToOneGiB(int64_t size) {
    constexpr int64_t kOneGiB = static_cast<int64_t>(kGB);
    if (size <= 0) return size;
    const int64_t remainder = size % kOneGiB;
    if (remainder == 0) return size;
    const int64_t padding = kOneGiB - remainder;
    if (size > std::numeric_limits<int64_t>::max() - padding) return size;
    return size + padding;
}

bool ParseStrictBoolOr(const std::string& raw_value, bool default_value) {
    return TryParseBool(raw_value, {.token_set = BoolTokenSet::kTrueFalse,
                                    .trim_ascii_whitespace = false})
        .value_or(default_value);
}

}  // namespace

FileStorageConfig FileStorageConfig::FromEnvironment() {
    FileStorageConfig config;
    using Variables = FileStorageEnvironmentVariables;

    const auto storage_backend_descriptor =
        Environ::ReadOr(Variables::MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR,
                        std::string{"bucket_storage_backend"});

    if (storage_backend_descriptor == "bucket_storage_backend") {
        config.storage_backend_type = StorageBackendType::kBucket;
    } else if (storage_backend_descriptor == "file_per_key_storage_backend") {
        config.storage_backend_type = StorageBackendType::kFilePerKey;
    } else if (storage_backend_descriptor ==
               "offset_allocator_storage_backend") {
        config.storage_backend_type = StorageBackendType::kOffsetAllocator;
    } else if (storage_backend_descriptor == "distributed_storage_backend") {
        config.storage_backend_type = StorageBackendType::kDistributed;
    } else if (storage_backend_descriptor == "nvme_kv_storage_backend") {
        config.storage_backend_type = StorageBackendType::kNvmeKv;
    } else {
        LOG(ERROR) << "Unknown storage backend.";
    }

    config.storage_filepath = Environ::ReadOr(
        Variables::MOONCAKE_OFFLOAD_FILE_STORAGE_PATH, config.storage_filepath);

    config.local_buffer_size =
        Environ::ReadOr(Variables::MOONCAKE_OFFLOAD_LOCAL_BUFFER_SIZE_BYTES,
                        config.local_buffer_size);
    // FabricMem host allocations must be 1GiB-aligned. Round the resolved
    // size up to that boundary. An aligned size stays unchanged.
    if (globalConfig().ascend_use_fabric_mem) {
        config.local_buffer_size = AlignUpToOneGiB(config.local_buffer_size);
    }

    config.unified_buffer_size = Environ::ReadOr(
        Variables::MC_STORE_DFS_UNIFIED_BUFFER_SIZE_BYTES,
        config.unified_buffer_size);
    config.dfs_read_arena_wait_ms = std::max<int64_t>(
        Environ::ReadOr(Variables::MC_STORE_DFS_READ_ARENA_WAIT_MS,
                        config.dfs_read_arena_wait_ms),
        0);
    config.read_chunk_size = Environ::ReadOr(
        Variables::MC_STORE_DFS_READ_CHUNK_SIZE_BYTES, config.read_chunk_size);
    config.write_chunk_size = Environ::ReadOr(
        Variables::MC_STORE_DFS_WRITE_CHUNK_SIZE_BYTES, config.write_chunk_size);
    config.read_protection_chunks = Environ::ReadOr(
        Variables::MC_STORE_DFS_READ_PROTECTION_CHUNKS,
        config.read_protection_chunks);
    config.write_protection_chunks = Environ::ReadOr(
        Variables::MC_STORE_DFS_WRITE_PROTECTION_CHUNKS,
        config.write_protection_chunks);
    constexpr int64_t kDefaultDfsChunkSize = 1LL * 1024 * 1024 * 1024;
    if (config.read_chunk_size <= 0) config.read_chunk_size = kDefaultDfsChunkSize;
    if (config.write_chunk_size <= 0) {
        config.write_chunk_size = kDefaultDfsChunkSize;
    }
    if (config.read_protection_chunks <= 0) config.read_protection_chunks = 4;
    if (config.write_protection_chunks <= 0) {
        config.write_protection_chunks = 1;
    }
    const auto prefetch_ratio = Environ::ReadOr(
        Variables::MC_STORE_DFS_PREFETCH_CAPACITY_RATIO,
        std::to_string(config.prefetch_capacity_ratio));
    std::istringstream ratio_stream(prefetch_ratio);
    ratio_stream.imbue(std::locale::classic());
    double parsed_ratio = 0.0;
    ratio_stream >> parsed_ratio;
    if (ratio_stream.fail() || !ratio_stream.eof() ||
        !std::isfinite(parsed_ratio) || parsed_ratio < 0.0 ||
        parsed_ratio > 1.0) {
        LOG(ERROR) << Variables::MC_STORE_DFS_PREFETCH_CAPACITY_RATIO.name
                   << " must be a number in [0, 1], got " << prefetch_ratio;
    } else {
        config.prefetch_capacity_ratio = parsed_ratio;
    }

    const auto legacy_scanmeta_iterator_keys_limit =
        Environ::ReadOr(Variables::MOONCAKE_SCANMETA_ITERATOR_KEYS_LIMIT,
                        config.scanmeta_iterator_keys_limit);
    config.scanmeta_iterator_keys_limit = Environ::ReadOr(
        Variables::MOONCAKE_OFFLOAD_SCANMETA_ITERATOR_KEYS_LIMIT,
        legacy_scanmeta_iterator_keys_limit);

    config.total_keys_limit = Environ::ReadOr(
        Variables::MOONCAKE_OFFLOAD_TOTAL_KEYS_LIMIT, config.total_keys_limit);

    config.total_size_limit =
        Environ::ReadOr(Variables::MOONCAKE_OFFLOAD_TOTAL_SIZE_LIMIT_BYTES,
                        config.total_size_limit);

    config.heartbeat_interval_seconds =
        Environ::ReadOr(Variables::MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS,
                        config.heartbeat_interval_seconds);
    config.client_buffer_gc_interval_seconds = Environ::ReadOr(
        Variables::MOONCAKE_OFFLOAD_CLIENT_BUFFER_GC_INTERVAL_SECONDS,
        config.client_buffer_gc_interval_seconds);

    config.client_buffer_gc_ttl_ms =
        Environ::ReadOr(Variables::MOONCAKE_OFFLOAD_CLIENT_BUFFER_GC_TTL_MS,
                        config.client_buffer_gc_ttl_ms);

    const auto enable_disk_watermark_eviction = Environ::ReadOr(
        Variables::MOONCAKE_OFFLOAD_ENABLE_DISK_WATERMARK_EVICTION,
        std::string{config.enable_disk_watermark_eviction ? "true" : "false"});
    config.enable_disk_watermark_eviction = ParseStrictBoolOr(
        enable_disk_watermark_eviction, config.enable_disk_watermark_eviction);

    const auto high_watermark_ratio = Environ::ReadOr(
        Variables::MOONCAKE_OFFLOAD_DISK_EVICTION_HIGH_WATERMARK_RATIO,
        std::string{});
    const auto high_watermark_ratio_or_alias =
        high_watermark_ratio.empty()
            ? Environ::ReadOr(
                  Variables::MOONCAKE_DISK_EVICTION_HIGH_WATERMARK_RATIO,
                  std::string{})
            : high_watermark_ratio;
    config.disk_eviction_high_watermark_ratio =
        ParseDiskEvictionRatioOr(high_watermark_ratio_or_alias,
                                 config.disk_eviction_high_watermark_ratio);

    const auto low_watermark_ratio = Environ::ReadOr(
        Variables::MOONCAKE_OFFLOAD_DISK_EVICTION_LOW_WATERMARK_RATIO,
        std::string{});
    const auto low_watermark_ratio_or_alias =
        low_watermark_ratio.empty()
            ? Environ::ReadOr(
                  Variables::MOONCAKE_DISK_EVICTION_LOW_WATERMARK_RATIO,
                  std::string{})
            : low_watermark_ratio;
    config.disk_eviction_low_watermark_ratio = ParseDiskEvictionRatioOr(
        low_watermark_ratio_or_alias, config.disk_eviction_low_watermark_ratio);

    const auto legacy_use_uring =
        Environ::ReadOr(Variables::MOONCAKE_USE_URING, std::string{"false"});
    const auto use_uring = Environ::ReadOr(
        Variables::MOONCAKE_OFFLOAD_USE_URING, legacy_use_uring);
    config.use_uring = ParseStrictBoolOr(use_uring, false);

    return config;
}

bool FileStorageConfig::ValidatePath(std::string path,
                                     bool require_available) const {
    if (path.empty()) {
        LOG(ERROR) << "FileStorageConfig: storage_filepath is invalid";
        return false;
    }
    namespace fs = std::filesystem;
    // 1. Must be an absolute path
    if (!fs::path(path).is_absolute()) {
        LOG(ERROR)
            << "FileStorageConfig: storage_filepath must be an absolute path: "
            << path;
        return false;
    }

    // 2. Check if the path contains ".." components that could lead to path
    // traversal (static check)
    fs::path p(path);
    for (const auto& component : p) {
        if (component == "..") {
            LOG(ERROR) << "FileStorageConfig: path traversal is not allowed: "
                       << path;
            return false;
        }
    }

    // Reject an existing symlink even when runtime availability checks are
    // deferred for distributed storage.
    struct stat lstat_buf;
    if (::lstat(path.c_str(), &lstat_buf) == 0 && S_ISLNK(lstat_buf.st_mode)) {
        LOG(ERROR) << "FileStorageConfig: symbolic link is not allowed: "
                   << path;
        return false;
    }

    struct stat stat_buf;
    const bool path_exists = ::stat(path.c_str(), &stat_buf) == 0;
    if (!require_available) {
        if (path_exists && !S_ISDIR(stat_buf.st_mode)) {
            LOG(ERROR)
                << "FileStorageConfig: storage_filepath is not a directory: "
                << path;
            return false;
        }
        if (!path_exists || ::access(path.c_str(), W_OK) != 0) {
            LOG(WARNING)
                << "FileStorageConfig: distributed storage_filepath is not "
                   "currently writable; deferring availability to DFS "
                   "backend initialization and health probes: "
                << path;
        }
        return true;
    }

    // 3. Use stat() to check if the path exists
    if (!path_exists) {
        LOG(ERROR) << "FileStorageConfig: storage_filepath does not exist: "
                   << path;
        return false;
    }
    // Path exists — check if it is a directory
    if (!S_ISDIR(stat_buf.st_mode)) {
        LOG(ERROR) << "FileStorageConfig: storage_filepath is not a directory: "
                   << path;
        return false;
    }

    // (Optional) Check write permission
    if (::access(path.c_str(), W_OK) != 0) {
        LOG(ERROR) << "FileStorageConfig: no write permission on directory: "
                   << path;
        return false;
    }

    return true;
}

bool FileStorageConfig::Validate() const {
    if (distributed_storage_config &&
        storage_backend_type != StorageBackendType::kDistributed) {
        LOG(ERROR)
            << "FileStorageConfig: explicit distributed settings require a "
               "distributed backend";
        return false;
    }
    if (dfs_read_arena_wait_ms < 0) {
        LOG(ERROR) << "FileStorageConfig: dfs_read_arena_wait_ms must be >= 0";
        return false;
    }
    const bool require_storage_path_available =
        storage_backend_type != StorageBackendType::kDistributed;
    const bool uses_object_dfs_replica =
        storage_backend_type == StorageBackendType::kDistributed &&
        (distributed_storage_config
             ? distributed_storage_config->UsesObjectDfsReplica()
             : DistributedStorageConfig::FromEnvironment()
                   .UsesObjectDfsReplica());
    if (!uses_object_dfs_replica &&
        !ValidatePath(storage_filepath, require_storage_path_available)) {
        return false;
    }
    if (total_keys_limit <= 0) {
        LOG(ERROR) << "FileStorageConfig: total_keys_limit must > 0";
        return false;
    }
    if (total_size_limit == 0) {
        LOG(ERROR) << "FileStorageConfig: total_size_limit should not be zero";
        return false;
    }
    if (unified_buffer_size < 0) {
        LOG(ERROR) << "FileStorageConfig: unified_buffer_size must be >= 0";
        return false;
    }
    if (read_protection_chunks < 1 || write_protection_chunks < 1) {
        LOG(ERROR) << "FileStorageConfig: buffer protection chunks must be "
                      ">= 1, read="
                   << read_protection_chunks
                   << ", write=" << write_protection_chunks;
        return false;
    }
    if (!std::isfinite(prefetch_capacity_ratio) ||
        prefetch_capacity_ratio < 0.0 || prefetch_capacity_ratio > 1.0) {
        LOG(ERROR) << "FileStorageConfig: prefetch_capacity_ratio must be in "
                      "[0, 1], got "
                   << prefetch_capacity_ratio;
        return false;
    }
    if (heartbeat_interval_seconds <= 0) {
        LOG(ERROR) << "FileStorageConfig: heartbeat_interval_seconds must > 0";
        return false;
    }
    if (disk_eviction_low_watermark_ratio <= 0.0 ||
        disk_eviction_low_watermark_ratio > 1.0) {
        LOG(ERROR) << "FileStorageConfig: "
                   << "disk_eviction_low_watermark_ratio must be in (0, 1]";
        return false;
    }
    if (disk_eviction_high_watermark_ratio <= 0.0 ||
        disk_eviction_high_watermark_ratio > 1.0) {
        LOG(ERROR) << "FileStorageConfig: "
                   << "disk_eviction_high_watermark_ratio must be in (0, 1]";
        return false;
    }
    if (disk_eviction_low_watermark_ratio >=
        disk_eviction_high_watermark_ratio) {
        LOG(ERROR) << "FileStorageConfig: "
                   << "disk_eviction_low_watermark_ratio must be lower than "
                   << "disk_eviction_high_watermark_ratio";
        return false;
    }
    return true;
}

}  // namespace mooncake
