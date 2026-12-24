#pragma once

#include <cstdint>

namespace mooncake::moonindex {

struct ServerConfig {
    uint64_t bucket_capacity = 0;  // Required cluster-wide size in bytes.
    uint64_t alignment = 4096;
    uint32_t write_lanes_per_server = 2;
    uint32_t bucket_create_concurrency = 2;
    uint32_t bucket_rollover_wait_ms = 200;

    uint32_t max_tx_keys_per_sub_batch = 256;
    uint64_t max_tx_metadata_bytes = 256 * 1024;
    uint32_t pending_ttl_ms = 30000;

    uint32_t max_read_batch_keys = 4096;
    uint32_t max_db_read_chunk_keys = 256;
    uint32_t read_protection_window_ms = 25000;
    uint32_t gc_retire_grace_period_ms = 30000;
    uint32_t clock_skew_grace_ms = 3000;

    uint64_t ReadyBucketTarget() const { return 2ULL * write_lanes_per_server; }
    bool Validate() const;
};

}  // namespace mooncake::moonindex
