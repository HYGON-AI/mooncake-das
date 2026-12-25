add_executable(moonindex_types_test moonindex_types_test.cpp)
target_link_libraries(
  moonindex_types_test PRIVATE moonindex_types yalantinglibs::yalantinglibs
                               gtest_main)
add_test(NAME moonindex_types_test COMMAND moonindex_types_test)

add_executable(moonindex_bucket_pool_test moonindex_bucket_pool_test.cpp)
target_link_libraries(moonindex_bucket_pool_test PRIVATE moonindex_bucket_pool
                                                         gtest_main)
add_test(NAME moonindex_bucket_pool_test COMMAND moonindex_bucket_pool_test)

add_executable(moonindex_rpc_server_test moonindex_rpc_server_test.cpp)
target_link_libraries(moonindex_rpc_server_test PRIVATE moonindex_rpc
                                                        gtest_main)
add_test(NAME moonindex_rpc_server_test COMMAND moonindex_rpc_server_test)

add_executable(moonindex_bucket_arena_test moonindex_bucket_arena_test.cpp)
target_link_libraries(moonindex_bucket_arena_test PRIVATE moonindex_index
                                                          gtest_main)
add_test(NAME moonindex_bucket_arena_test COMMAND moonindex_bucket_arena_test)

add_executable(moonindex_object_index_test moonindex_object_index_test.cpp)
target_link_libraries(moonindex_object_index_test PRIVATE moonindex_index
                                                          gtest_main)
add_test(NAME moonindex_object_index_test COMMAND moonindex_object_index_test)

add_executable(moonindex_allocation_lane_test
               moonindex_allocation_lane_test.cpp)
target_link_libraries(moonindex_allocation_lane_test PRIVATE moonindex_index
                                                             gtest_main)
add_test(NAME moonindex_allocation_lane_test
         COMMAND moonindex_allocation_lane_test)

add_test(NAME moonindex_check COMMAND moonindex_server --check)

add_test(NAME moonindex_start_unavailable COMMAND moonindex_server)
add_test(NAME moonindex_unknown_flag COMMAND moonindex_server --check --unknown)
add_test(NAME moonindex_extra_argument COMMAND moonindex_server --check extra)
set_tests_properties(moonindex_start_unavailable moonindex_unknown_flag
                     moonindex_extra_argument PROPERTIES WILL_FAIL TRUE)
