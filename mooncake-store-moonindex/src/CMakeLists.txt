add_library(moonindex_types STATIC types.cpp config.cpp)
target_include_directories(moonindex_types
                           PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/../include)

add_executable(moonindex_server server.cpp)
target_link_libraries(moonindex_server PRIVATE moonindex_types gflags::gflags
                                               glog::glog)
