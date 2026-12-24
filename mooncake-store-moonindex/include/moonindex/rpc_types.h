#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include "moonindex/error_code.h"
#include "moonindex/types.h"

namespace mooncake::moonindex {

// struct_pack serializes these aggregates in declaration order. Absolute times
// are Unix seconds. RPC budgets and protection windows are durations in ms.
struct BatchPutStartItem {
    ObjectKey key;
    uint64_t object_size = 0;
};

struct BatchPutStartRequest {
    std::string client_id;
    std::vector<BatchPutStartItem> items;
    uint32_t rpc_timeout_ms = 0;
};

struct BatchPutStartResult {
    uint32_t input_index = 0;
    std::string file_path;  // Creating server's UUID, without a directory.
    int32_t shard_idx = 0;  // Local bucket ID, 1..INT32_MAX.
    uint64_t offset = 0;
    uint64_t object_size = 0;
    uint64_t aligned_size = 0;
    uint64_t put_start_time_s = 0;
};

struct BatchPutStartResponse {
    // OK means key_status is authoritative, even for a truncated batch.
    // A batch error grants no locations.
    ErrorCode status = ErrorCode::INTERNAL_ERROR;
    uint64_t alignment = 0;
    // One per input. Later duplicates get -703, existing objects get -705.
    std::vector<ErrorCode> key_status;
    // Only OK entries, mapped back to the request by input_index.
    std::vector<BatchPutStartResult> allocated_items;
};

enum class PutAction : uint8_t { END = 0, REVOKE = 1 };

struct BatchPutEndItem {
    ObjectKey key;
    ServerEpoch server_epoch{};  // Original allocation, even across servers.
    uint32_t bucket_id = 0;
    uint64_t offset = 0;
    PutAction action = PutAction::REVOKE;
    // Absent if disabled or revoked. Zero is a valid CRC-32C.
    std::optional<uint32_t> object_checksum;
};

struct BatchPutEndRequest {
    std::vector<BatchPutEndItem> items;  // Mixed actions and buckets.
};

struct BatchPutEndResponse {
    ErrorCode status = ErrorCode::INTERNAL_ERROR;
};

struct BatchGetReplicaListRequest {
    std::string client_id;
    std::vector<ObjectKey> keys;
    uint32_t rpc_timeout_ms = 0;
};

struct GetReplicaListResponse {
    ErrorCode status = ErrorCode::INTERNAL_ERROR;  // OK or OBJECT_NOT_FOUND.
    std::string file_path;  // Same UUID and bucket convention as PutStart.
    int32_t shard_idx = 0;
    uint64_t offset = 0;
    uint64_t object_size = 0;
    uint64_t aligned_size = 0;
    std::optional<uint32_t> object_checksum;
};

struct BatchGetReplicaListResponse {
    ErrorCode status = ErrorCode::INTERNAL_ERROR;
    uint64_t read_lease_deadline_s = 0;
    uint64_t read_protection_window_ms = 0;
    std::vector<GetReplicaListResponse> items;  // In original key order.
};

struct BatchExistKeyRequest {
    std::string client_id;
    std::vector<ObjectKey> keys;
    uint32_t rpc_timeout_ms = 0;
};

struct BatchExistKeyResponse {
    ErrorCode status = ErrorCode::INTERNAL_ERROR;
    // One byte per key (0 or 1). A batch failure is never a cache miss.
    std::vector<uint8_t> exists;
};

struct DfsMissingBucketReport {
    ServerEpoch server_epoch{};
    uint32_t bucket_id = 0;
};

struct BatchInvalidateDfsBucketsRequest {
    std::string client_id;
    std::vector<DfsMissingBucketReport> reports;
    std::string reason;
};

enum class MissingBucketVerifyStatus : uint8_t {
    MARKED_CLEANING = 0,
    ALREADY_CLEANING_OR_DELETED = 1,
    STILL_EXISTS_ON_DFS = 2,
    VERIFY_UNAVAILABLE = 3,
};

struct BatchInvalidateDfsBucketsResponse {
    ErrorCode status = ErrorCode::INTERNAL_ERROR;
    std::vector<MissingBucketVerifyStatus> results;
};

}  // namespace mooncake::moonindex
