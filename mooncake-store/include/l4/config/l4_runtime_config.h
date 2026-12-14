#pragma once

// Central place for L4 tuning-parameter read-back.
//
// D2 contract: this is NOT a feature-flag holder. It carries only runtime tuning
// parameters whose defaults, clamps and warning text must stay byte-identical
// to the current branch (distributed_storage_config.cpp). Scene routing (whether
// an entry is handled by the companion object) is decided by already-existing
// caller variables, never here.
//
// P1 scope: skeleton only. The consuming read sites in
// distributed_storage_config.cpp are NOT migrated in P1 (that file's intrusion
// budget is 0; consumption moves in P3-P6). This struct exists so the moving
// code has a single, documented target; until then no production path calls
// L4RuntimeConfig::Current().

#include <cstdint>

namespace mooncake::l4 {

/**
 * @brief Read-back snapshot of DFS bucket tuning parameters.
 *
 * Defaults match DistributedStorageConfig field initializers exactly so the
 * future migration of read sites is behavior-equivalent.
 */
struct L4RuntimeConfig {
    // Mirror of DistributedStorageConfig fields (include/config/
    // distributed_storage_config.h). Keep these initializers in sync with
    // that header; this struct does not own the defaults, it documents them.
    int64_t max_bucket_count = 256;
    int ready_bucket_target = 4;
    int bucket_create_concurrency = 2;
    int bucket_delete_concurrency = 8;
    int eviction_concurrency = 8;
    int bucket_allocation_timeout_ms = 25000;
    double low_utilization_threshold = 0.05;
    int low_utilization_evictions_per_tick = 1;
    int low_utilization_eviction_attempts_per_tick = 8;

    /**
     * @brief Resolve tuning parameters from the environment.
     *
     * Read paths default, clamp and warn exactly as distributed_storage_config
     * does today, so callers observe identical behavior after migration.
     *
     * @return the resolved configuration snapshot.
     */
    static L4RuntimeConfig Current();
};

}  // namespace mooncake::l4
