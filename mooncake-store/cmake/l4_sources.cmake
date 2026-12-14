# Concentrated source list for the L4 decoupling tree (mooncake-store).
#
# Populated incrementally across P0-P6. Mainline src/CMakeLists.txt consumes
# these three variables via the ≤5-line hook required by the L4 decoupling
# spec. No option switch: the L4 sources are always part of the build.
#
# Naming convention: paths are relative to mooncake-store/src/.

set(MOONCAKE_L4_SHARED_SOURCES
    l4/config/l4_runtime_config.cpp
    l4/storage/dfs_backend_l4_extension.cpp
    l4/storage/dfs_backend_l4_read.cpp)

set(MOONCAKE_L4_MASTER_SOURCES
    l4/master/master_l4_extension.cpp
    l4/master/master_dfs_eviction_runner.cpp
    l4/master/master_dfs_root_guard_runner.cpp)

set(MOONCAKE_L4_CLIENT_SOURCES
    l4/client/client_l4_extension.cpp
    l4/client/real_client_l4_extension.cpp)
