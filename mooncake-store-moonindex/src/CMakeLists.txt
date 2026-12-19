add_executable(moonindex_server server.cpp)
target_link_libraries(moonindex_server PRIVATE gflags::gflags glog::glog)
