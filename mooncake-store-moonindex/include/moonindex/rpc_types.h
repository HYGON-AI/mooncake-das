#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include <ylt/struct_pack/compatible.hpp>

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

// Two distinct V2 routes, one allocating process per batch. The channel
// decodes the Store generation into the exact location reserved by the lane.
struct BatchPutEndV2Item {
    ObjectKey key;
    uint32_t bucket_id = 0;
    uint64_t offset = 0;
    std::optional<uint64_t> object_checksum;
};

struct BatchPutRevokeV2Item {
    ObjectKey key;
    uint32_t bucket_id = 0;
    uint64_t offset = 0;
};

struct BatchPutEndV2Request {
    std::string client_id;
    ServerEpoch server_epoch{};
    std::vector<BatchPutEndV2Item> items;
};

struct BatchPutRevokeV2Request {
    std::string client_id;
    ServerEpoch server_epoch{};
    std::vector<BatchPutRevokeV2Item> items;
};

// Private to the existing terminal queue. The RPC route sets the action.
enum class PutAction : uint8_t { END = 0, REVOKE = 1 };

struct BatchPutEndItem {
    ObjectKey key;
    ServerEpoch server_epoch{};  // Original allocating server's epoch.
    uint32_t bucket_id = 0;
    uint64_t offset = 0;
    PutAction action = PutAction::REVOKE;
    // Absent if disabled or revoked. Zero is a valid CRC-32C.
    std::optional<uint64_t> object_checksum;

    // Call while holding the full key's stripe lock through the mutation.
    [[nodiscard]] ErrorCode CheckPending(BucketEntryState state,
                                         uint32_t current_bucket,
                                         uint64_t current_offset) const {
        return state == BucketEntryState::PENDING &&
                       bucket_id == current_bucket && offset == current_offset
                   ? ErrorCode::OK
                   : ErrorCode::INVALID_WRITE;
    }
};

struct BatchPutEndRequest {
    std::vector<BatchPutEndItem> items;
    std::string client_id;
};

struct BatchPutEndResponse {
    ErrorCode status = ErrorCode::INTERNAL_ERROR;
    // Required for V2 success, one result per input in request order.
    std::vector<ErrorCode> key_status;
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
    // Omit for all-success replies and original MoonIndex peers.
    struct_pack::compatible<std::vector<ErrorCode>, 1> key_status{};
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
    MARKED_CLEANING = 0,  // Single-owner: owner verified ENOENT -> RETIRING.
    ALREADY_CLEANING_OR_DELETED = 1,
    STILL_EXISTS_ON_DFS = 2,
    VERIFY_UNAVAILABLE = 3,
};

struct BatchInvalidateDfsBucketsResponse {
    ErrorCode status = ErrorCode::INTERNAL_ERROR;
    std::vector<MissingBucketVerifyStatus> results;
    struct_pack::compatible<std::vector<ErrorCode>, 1> key_status{};
};

struct PingRequest {
    std::string client_id;
};

struct PingResponse {
    ErrorCode status = ErrorCode::INTERNAL_ERROR;
    ServerEpoch server_epoch{};
};

// Compact 12-byte sealed bucket summary (eviction.md section 4.1).
// Bit 31 of sealed_age_and_flags marks low-utilization buckets; bits 0..30
// hold sealed age in seconds (saturated at kSealedSummaryMaxAgeSeconds).
constexpr uint32_t kSealedSummaryLowUtilFlag = 1u << 31;
constexpr uint32_t kSealedSummaryMaxAgeSeconds = kSealedSummaryLowUtilFlag - 1u;

struct SealedBucketSummary {
    uint32_t bucket_id = 0;
    uint32_t last_hit_offset_s = 0;  // Age relative to report_time_s.
    uint32_t sealed_age_and_flags = 0;
};
static_assert(sizeof(SealedBucketSummary) == 12);

constexpr uint32_t PackSealedAgeAndFlags(uint32_t sealed_age_s,
                                         bool is_low_utilization) {
    const uint32_t clamped = sealed_age_s > kSealedSummaryMaxAgeSeconds
                                 ? kSealedSummaryMaxAgeSeconds
                                 : sealed_age_s;
    return is_low_utilization ? (clamped | kSealedSummaryLowUtilFlag) : clamped;
}

constexpr uint32_t UnpackSealedAgeSeconds(uint32_t sealed_age_and_flags) {
    return sealed_age_and_flags & kSealedSummaryMaxAgeSeconds;
}

constexpr bool IsSealedSummaryLowUtilization(uint32_t sealed_age_and_flags) {
    return (sealed_age_and_flags & kSealedSummaryLowUtilFlag) != 0;
}

struct ReportBucketSummaryRequest {
    uint64_t leader_term = 0;
    std::string server_id;
    ServerEpoch server_epoch{};
    uint64_t report_seq = 0;
    uint64_t report_time_s = 0;
    uint32_t active_buckets = 0;
    uint32_t precreated_buckets = 0;
    uint32_t cleaning_backlog = 0;
    std::vector<SealedBucketSummary> sealed_buckets;
};

struct ReportBucketSummaryResponse {
    ErrorCode status = ErrorCode::INTERNAL_ERROR;
    uint64_t leader_term = 0;
};

struct EvictBucketsRequest {
    uint64_t leader_term = 0;
    ServerEpoch target_epoch{};  // Must match receiving owner's local epoch.
    std::vector<uint32_t> bucket_ids;
};

struct EvictBucketsResponse {
    ErrorCode status = ErrorCode::INTERNAL_ERROR;
    uint32_t accepted_count = 0;
    uint32_t skipped_count = 0;
};

}  // namespace mooncake::moonindex
