#include "moonindex/config.h"

#include <bit>

namespace mooncake::moonindex {

bool ServerConfig::Validate() const {
    if (alignment < 4096 || !std::has_single_bit(alignment) ||
        bucket_capacity < alignment || bucket_capacity % alignment != 0) {
        return false;
    }
    if (write_lanes_per_server == 0 || bucket_create_concurrency == 0 ||
        bucket_rollover_wait_ms == 0 || max_tx_keys_per_sub_batch == 0 ||
        max_tx_metadata_bytes == 0 || pending_ttl_ms == 0 ||
        max_read_batch_keys == 0 || max_db_read_chunk_keys == 0) {
        return false;
    }
    // Widen before adding so large budgets cannot wrap into a valid window.
    return read_protection_window_ms > 0 &&
           gc_retire_grace_period_ms >=
               uint64_t{read_protection_window_ms} + clock_skew_grace_ms;
}

}  // namespace mooncake::moonindex
