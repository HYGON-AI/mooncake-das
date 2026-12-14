// Central L4 tuning-parameter read-back. See l4_runtime_config.h for the
// contract. P1 scope: behavior-equivalent mirror of the bucket-tuning reads
// in distributed_storage_config.cpp. The current branch still reads these from
// DistributedStorageConfig; this file gives the future-moved code a single,
// documented target whose defaults, clamps and warning text are byte-identical.

#include "l4/config/l4_runtime_config.h"

#include <cmath>

#include <glog/logging.h>

#include "environ.h"
#include "l4/config/l4_env_vars.h"

namespace mooncake::l4 {

L4RuntimeConfig L4RuntimeConfig::Current() {
    L4RuntimeConfig config;
    const auto& env = Environ::Process();

    config.max_bucket_count = env.GetTypedOr(
        L4EnvVars::MOONCAKE_DFS_MAX_BUCKET_COUNT, config.max_bucket_count);
    config.ready_bucket_target = env.GetTypedOr(
        L4EnvVars::MOONCAKE_DFS_READY_BUCKET_COUNT, config.ready_bucket_target);
    config.bucket_create_concurrency = env.GetTypedOr(
        L4EnvVars::MOONCAKE_DFS_BUCKET_CREATE_CONCURRENCY,
        config.bucket_create_concurrency);
    config.bucket_delete_concurrency = env.GetTypedOr(
        L4EnvVars::MOONCAKE_DFS_BUCKET_DELETE_CONCURRENCY,
        config.bucket_delete_concurrency);
    config.eviction_concurrency = env.GetTypedOr(
        L4EnvVars::MOONCAKE_DFS_EVICTION_CONCURRENCY,
        config.eviction_concurrency);
    config.bucket_allocation_timeout_ms = env.GetTypedOr(
        L4EnvVars::MOONCAKE_DFS_BUCKET_ALLOCATION_TIMEOUT_MS,
        config.bucket_allocation_timeout_ms);

    // low_utilization_threshold is read via GetDouble (silent empty fallback)
    // in distributed_storage_config.cpp; keep the same diagnostics.
    config.low_utilization_threshold = Environ::GetDouble(
        "MOONCAKE_DFS_BUCKET_LOW_UTILIZATION_THRESHOLD",
        config.low_utilization_threshold);
    const bool valid_low_utilization_threshold =
        std::isfinite(config.low_utilization_threshold) &&
        config.low_utilization_threshold >= 0.0 &&
        config.low_utilization_threshold < 1.0;
    if (!valid_low_utilization_threshold) {
        LOG(WARNING) << "Invalid MOONCAKE_DFS_BUCKET_LOW_UTILIZATION_THRESHOLD="
                     << config.low_utilization_threshold
                     << "; using default 0.05";
        config.low_utilization_threshold = 0.05;
    }
    config.low_utilization_evictions_per_tick = env.GetTypedOr(
        L4EnvVars::MOONCAKE_DFS_BUCKET_LOW_UTILIZATION_EVICTIONS_PER_TICK,
        config.low_utilization_evictions_per_tick);
    if (config.low_utilization_evictions_per_tick < 0) {
        LOG(WARNING)
            << "Invalid MOONCAKE_DFS_BUCKET_LOW_UTILIZATION_EVICTIONS_PER_TICK="
            << config.low_utilization_evictions_per_tick
            << "; using default 1";
        config.low_utilization_evictions_per_tick = 1;
    }
    config.low_utilization_eviction_attempts_per_tick = env.GetTypedOr(
        L4EnvVars::MOONCAKE_DFS_BUCKET_LOW_UTILIZATION_ATTEMPTS_PER_TICK,
        config.low_utilization_eviction_attempts_per_tick);
    if (config.low_utilization_eviction_attempts_per_tick < 1) {
        LOG(WARNING)
            << "Invalid MOONCAKE_DFS_BUCKET_LOW_UTILIZATION_ATTEMPTS_PER_TICK="
            << config.low_utilization_eviction_attempts_per_tick
            << "; using default 8";
        config.low_utilization_eviction_attempts_per_tick = 8;
    }

    return config;
}

}  // namespace mooncake::l4
