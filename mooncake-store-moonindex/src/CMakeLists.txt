add_library(moonindex_types STATIC types.cpp config.cpp bucket_path.cpp)
target_include_directories(moonindex_types
                           PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/../include)

find_package(Threads REQUIRED)
add_library(moonindex_bucket_pool STATIC bucket_file.cpp bucket_pool.cpp)
target_link_libraries(
  moonindex_bucket_pool
  PUBLIC moonindex_types Threads::Threads
  PRIVATE glog::glog)

add_library(
  moonindex_index STATIC
  bucket_arena.cpp local_bucket_table.cpp object_index.cpp allocation_lane.cpp
  ../../mooncake-common/src/ext/dfe_loader.cpp
  ../../mooncake-common/src/ext/shared_library.cpp)
target_link_libraries(
  moonindex_index
  PUBLIC moonindex_types yalantinglibs::yalantinglibs Threads::Threads
  PRIVATE moonindex_bucket_pool glog::glog ${CMAKE_DL_LIBS})

add_library(moonindex_gc_policy STATIC gc_policy.cpp gc_reports.cpp
                                       gc_selection.cpp)
target_link_libraries(moonindex_gc_policy PUBLIC moonindex_types
                                                 Threads::Threads)

add_library(moonindex_rpc STATIC rpc_metrics.cpp rpc_dispatcher.cpp
                                 rpc_server.cpp)
target_link_libraries(
  moonindex_rpc
  PUBLIC moonindex_types asio_shared yalantinglibs::yalantinglibs
         Threads::Threads
  PRIVATE moonindex_gc_policy glog::glog)

add_library(moonindex_lifecycle STATIC server_lifecycle.cpp)
target_link_libraries(
  moonindex_lifecycle
  PUBLIC moonindex_rpc moonindex_index moonindex_bucket_pool
  PRIVATE glog::glog)

add_library(
  moonindex_data_handlers STATIC
  data_handlers.cpp
  directory_reconciler.cpp
  gc_coordinator.cpp
  local_memory_guard.cpp
  local_reclaim_executor.cpp
  missing_bucket_verifier.cpp
  prometheus_metrics.cpp)
target_link_libraries(
  moonindex_data_handlers
  PUBLIC moonindex_rpc moonindex_index moonindex_gc_policy
  PRIVATE moonindex_bucket_pool glog::glog)

add_library(moonindex_settings STATIC server_settings.cpp http_server.cpp
                                      server_cli.cpp)
target_link_libraries(
  moonindex_settings
  PUBLIC moonindex_types
  PRIVATE moonindex_index asio_shared yalantinglibs::yalantinglibs
          JsonCpp::JsonCpp glog::glog gflags::gflags)

add_executable(moonindex_server server.cpp)
target_link_libraries(moonindex_server PRIVATE moonindex_rpc moonindex_settings
                                               gflags::gflags glog::glog)

if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
  add_library(moonindex_mount STATIC
              server_mount.cpp ../../mooncake-common/src/dfs_mount_health.cpp)
  target_link_libraries(
    moonindex_mount
    PUBLIC moonindex_types
    PRIVATE Threads::Threads)
  if(TARGET build_etcd_wrapper)
    set(etcd_dir "${CMAKE_BINARY_DIR}/mooncake-common/etcd")
    add_library(moonindex_registration STATIC etcd_registration.cpp
                                              etcd_gc_backend.cpp)
    add_dependencies(moonindex_registration build_etcd_wrapper)
    target_include_directories(moonindex_registration BEFORE
                               PRIVATE "${etcd_dir}")
    target_link_libraries(
      moonindex_registration
      PUBLIC moonindex_lifecycle moonindex_data_handlers
      PRIVATE "${etcd_dir}/libetcd_wrapper.so" JsonCpp::JsonCpp glog::glog)
    target_compile_definitions(moonindex_server PRIVATE MOONINDEX_WITH_ETCD)
    target_link_libraries(
      moonindex_server PRIVATE moonindex_registration moonindex_mount
                               moonindex_data_handlers)
  endif()
endif()
