add_library(moonindex_types STATIC types.cpp config.cpp bucket_path.cpp)
target_include_directories(moonindex_types
                           PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/../include)

find_package(Threads REQUIRED)
add_library(moonindex_bucket_pool STATIC bucket_file.cpp bucket_pool.cpp)
target_link_libraries(
  moonindex_bucket_pool
  PUBLIC moonindex_types Threads::Threads
  PRIVATE glog::glog)

add_library(moonindex_index STATIC bucket_arena.cpp local_bucket_table.cpp
                                   object_index.cpp allocation_lane.cpp)
target_link_libraries(
  moonindex_index
  PUBLIC moonindex_types yalantinglibs::yalantinglibs Threads::Threads
  PRIVATE moonindex_bucket_pool glog::glog)

add_library(moonindex_rpc STATIC rpc_metrics.cpp rpc_dispatcher.cpp
                                 rpc_server.cpp)
target_link_libraries(
  moonindex_rpc
  PUBLIC moonindex_types asio_shared yalantinglibs::yalantinglibs
         Threads::Threads
  PRIVATE glog::glog)

add_library(moonindex_lifecycle STATIC server_lifecycle.cpp)
target_link_libraries(
  moonindex_lifecycle
  PUBLIC moonindex_rpc moonindex_index moonindex_bucket_pool
  PRIVATE glog::glog)

add_executable(moonindex_server server.cpp)
target_link_libraries(moonindex_server PRIVATE moonindex_rpc gflags::gflags
                                               glog::glog)
