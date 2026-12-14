#pragma once

// L4-side environment variable declarations.
//
// These mirror the DFS bucket tuning variables the customization already
// reads today (see mooncake-common/include/environment_variables.h, struct
// DistributedStorageEnvironmentVariables). They exist so that newly-created
// L4 code reads tuning parameters from one, documented place instead of
// scattering std::getenv / Environ::ReadOr calls across l4/ sources.
//
// D2 contract: this header declares ONLY EXISTING variable names. It adds no
// MOONCAKE_L4_* switch and no module enable flag. Scene routing is decided by
// the caller's already-existing variables (enable_dfs_, UsesDfsBucketAllocator(),
// config.dfs_replica_num, ...), never by anything defined here.

#include "environment_variable.h"

namespace mooncake::l4 {

// Re-declare the shared helper locally. environment_variables.h #undefs the
// macro at end of translation, so the raw EnvironmentVariable<T> form is used
// here to keep l4/ self-contained.
#define L4_DEFINE_ENV_VAR(Type, Name) \
    inline static constexpr ::mooncake::EnvironmentVariable<Type> Name { #Name }

// Tuning parameters consumed by the bucket allocator / recovery / eviction
// flows that move into l4/ during P3-P4. The names are byte-identical to the
// ones used by distributed_storage_config.cpp today; default values, clamps and
// warning text live in l4_runtime_config.h/.cpp.
struct L4EnvVars {
    L4_DEFINE_ENV_VAR(int64_t, MOONCAKE_DFS_MAX_BUCKET_COUNT);
    L4_DEFINE_ENV_VAR(int, MOONCAKE_DFS_READY_BUCKET_COUNT);
    L4_DEFINE_ENV_VAR(int, MOONCAKE_DFS_BUCKET_CREATE_CONCURRENCY);
    L4_DEFINE_ENV_VAR(int, MOONCAKE_DFS_BUCKET_DELETE_CONCURRENCY);
    L4_DEFINE_ENV_VAR(int, MOONCAKE_DFS_EVICTION_CONCURRENCY);
    L4_DEFINE_ENV_VAR(int, MOONCAKE_DFS_BUCKET_ALLOCATION_TIMEOUT_MS);
    L4_DEFINE_ENV_VAR(int,
                      MOONCAKE_DFS_BUCKET_LOW_UTILIZATION_EVICTIONS_PER_TICK);
    L4_DEFINE_ENV_VAR(int,
                      MOONCAKE_DFS_BUCKET_LOW_UTILIZATION_ATTEMPTS_PER_TICK);
};

#undef L4_DEFINE_ENV_VAR

}  // namespace mooncake::l4
