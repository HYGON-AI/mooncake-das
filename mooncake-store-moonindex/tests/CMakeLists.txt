add_executable(moonindex_types_test moonindex_types_test.cpp)
target_link_libraries(
  moonindex_types_test PRIVATE moonindex_types yalantinglibs::yalantinglibs
                               gtest_main)
add_test(NAME moonindex_types_test COMMAND moonindex_types_test)

add_executable(
  moonindex_gc_policy_test gc_policy_test.cpp gc_reports_test.cpp
                           gc_selection_test.cpp gc_snapshot_test.cpp)
target_link_libraries(moonindex_gc_policy_test
                      PRIVATE moonindex_gc_policy moonindex_index gtest_main)
add_test(NAME moonindex_gc_policy_test COMMAND moonindex_gc_policy_test)

add_executable(moonindex_gc_rpc_test gc_rpc_test.cpp)
target_link_libraries(
  moonindex_gc_rpc_test PRIVATE moonindex_rpc moonindex_gc_policy
                                moonindex_index gtest_main)
add_test(NAME moonindex_gc_rpc_test COMMAND moonindex_gc_rpc_test)
set_tests_properties(moonindex_gc_rpc_test PROPERTIES TIMEOUT 60)

add_executable(moonindex_gc_accuracy_test gc_accuracy_test.cpp)
target_link_libraries(
  moonindex_gc_accuracy_test PRIVATE moonindex_gc_policy
                                     yalantinglibs::yalantinglibs gtest_main)
add_test(NAME moonindex_gc_accuracy_test COMMAND moonindex_gc_accuracy_test)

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

if(NOT WIN32)
  add_executable(moonindex_settings_test moonindex_settings_test.cpp)
  target_link_libraries(
    moonindex_settings_test PRIVATE moonindex_settings gflags::gflags
                                    JsonCpp::JsonCpp asio_shared gtest_main)
  add_test(NAME moonindex_settings_test COMMAND moonindex_settings_test)
  set_tests_properties(moonindex_settings_test PROPERTIES TIMEOUT 30)

  add_executable(moonindex_pooled_lane_test moonindex_pooled_lane_test.cpp)
  target_link_libraries(
    moonindex_pooled_lane_test PRIVATE moonindex_index moonindex_bucket_pool
                                       gtest_main)
  add_test(NAME moonindex_pooled_lane_test COMMAND moonindex_pooled_lane_test)

  add_executable(moonindex_server_lifecycle_test
                 moonindex_server_lifecycle_test.cpp)
  target_link_libraries(moonindex_server_lifecycle_test
                        PRIVATE moonindex_lifecycle gtest_main)
  add_test(NAME moonindex_server_lifecycle_test
           COMMAND moonindex_server_lifecycle_test)

  add_executable(moonindex_data_handlers_test moonindex_data_handlers_test.cpp)
  target_link_libraries(
    moonindex_data_handlers_test PRIVATE moonindex_data_handlers
                                         moonindex_lifecycle gtest_main)
  add_test(NAME moonindex_data_handlers_test
           COMMAND moonindex_data_handlers_test)

  add_executable(moonindex_missing_bucket_verifier_test
                 moonindex_missing_bucket_verifier_test.cpp)
  target_link_libraries(
    moonindex_missing_bucket_verifier_test
    PRIVATE moonindex_data_handlers moonindex_lifecycle gtest_main)
  if(TARGET moonindex_mount)
    target_link_libraries(moonindex_missing_bucket_verifier_test
                          PRIVATE moonindex_mount)
  endif()
  add_test(NAME moonindex_missing_bucket_verifier_test
           COMMAND moonindex_missing_bucket_verifier_test)

  add_executable(moonindex_local_reclaim_executor_test
                 moonindex_local_reclaim_executor_test.cpp)
  target_link_libraries(
    moonindex_local_reclaim_executor_test
    PRIVATE moonindex_data_handlers moonindex_lifecycle gtest_main)
  if(TARGET moonindex_mount)
    target_link_libraries(moonindex_local_reclaim_executor_test
                          PRIVATE moonindex_mount)
  endif()
  add_test(NAME moonindex_local_reclaim_executor_test
           COMMAND moonindex_local_reclaim_executor_test)

  add_executable(moonindex_local_memory_guard_test
                 moonindex_local_memory_guard_test.cpp)
  target_link_libraries(
    moonindex_local_memory_guard_test PRIVATE moonindex_data_handlers
                                              moonindex_lifecycle gtest_main)
  add_test(NAME moonindex_local_memory_guard_test
           COMMAND moonindex_local_memory_guard_test)

  add_executable(moonindex_gc_coordinator_test
                 moonindex_gc_coordinator_test.cpp)
  target_link_libraries(
    moonindex_gc_coordinator_test PRIVATE moonindex_data_handlers
                                          moonindex_lifecycle gtest_main)
  add_test(NAME moonindex_gc_coordinator_test
           COMMAND moonindex_gc_coordinator_test)

  add_executable(moonindex_directory_reconciler_test
                 moonindex_directory_reconciler_test.cpp)
  target_link_libraries(
    moonindex_directory_reconciler_test PRIVATE moonindex_data_handlers
                                                moonindex_lifecycle gtest_main)
  if(TARGET moonindex_mount)
    target_link_libraries(moonindex_directory_reconciler_test
                          PRIVATE moonindex_mount)
  endif()
  add_test(NAME moonindex_directory_reconciler_test
           COMMAND moonindex_directory_reconciler_test)

  add_executable(moonindex_observability_test moonindex_observability_test.cpp)
  target_link_libraries(
    moonindex_observability_test PRIVATE moonindex_data_handlers
                                         moonindex_lifecycle gtest_main)
  if(TARGET moonindex_mount)
    target_link_libraries(moonindex_observability_test PRIVATE moonindex_mount)
  endif()
  add_test(NAME moonindex_observability_test
           COMMAND moonindex_observability_test)
endif()

if(TARGET moonindex_mount)
  add_executable(moonindex_server_mount_test moonindex_server_mount_test.cpp)
  target_link_libraries(moonindex_server_mount_test PRIVATE moonindex_mount
                                                            gtest_main)
  add_test(NAME moonindex_mount_test COMMAND moonindex_server_mount_test)
endif()

if(TARGET moonindex_registration)
  add_test(NAME moonindex_bad_metrics_port COMMAND moonindex_server --check
                                                   --metrics_port=65536)
  add_test(NAME moonindex_bad_metrics_host COMMAND moonindex_server --check
                                                   --metrics_host=)
  add_test(NAME moonindex_metrics_disabled COMMAND moonindex_server --check
                                                   --noenable_metrics)
  set_tests_properties(moonindex_bad_metrics_port moonindex_bad_metrics_host
                       PROPERTIES WILL_FAIL TRUE)

  add_executable(moonindex_registration_test moonindex_registration_test.cpp)
  add_dependencies(moonindex_registration_test build_etcd_wrapper)
  set(etcd_dir "${CMAKE_BINARY_DIR}/mooncake-common/etcd")
  target_include_directories(moonindex_registration_test BEFORE
                             PRIVATE "${etcd_dir}")
  target_link_libraries(moonindex_registration_test
                        PRIVATE moonindex_registration gtest_main)
  find_program(ETCD_TEST_EXECUTABLE NAMES etcd)
  find_program(MOONINDEX_TEST_PYTHON NAMES python3)
  if(ETCD_TEST_EXECUTABLE AND MOONINDEX_TEST_PYTHON)
    add_test(
      NAME moonindex_registration_test
      COMMAND
        "${MOONINDEX_TEST_PYTHON}" "${CMAKE_CURRENT_SOURCE_DIR}/etcd_test.py"
        "${ETCD_TEST_EXECUTABLE}" $<TARGET_FILE:moonindex_registration_test>)
    set_tests_properties(moonindex_registration_test PROPERTIES TIMEOUT 90)
    add_test(
      NAME moonindex_server_process
      COMMAND
        "${MOONINDEX_TEST_PYTHON}"
        "${CMAKE_CURRENT_SOURCE_DIR}/server_process_test.py"
        "${ETCD_TEST_EXECUTABLE}" $<TARGET_FILE:moonindex_server>)
    set_tests_properties(moonindex_server_process PROPERTIES TIMEOUT 90)
  endif()
endif()

add_test(NAME moonindex_check COMMAND moonindex_server --check)
add_test(NAME moonindex_allocator_log COMMAND moonindex_server --check
                                              --logtostderr)
if(STORE_USE_JEMALLOC)
  string(
    CONCAT allocator_pattern "MoonIndex allocator jemalloc [0-9]+[.]"
           ".*background_thread=.*dirty_decay_ms=4321, muzzy_decay_ms=5678")
  set_tests_properties(
    moonindex_allocator_log
    PROPERTIES ENVIRONMENT
               "MALLOC_CONF=dirty_decay_ms:4321,muzzy_decay_ms:5678"
               PASS_REGULAR_EXPRESSION "${allocator_pattern}")
else()
  set_tests_properties(
    moonindex_allocator_log
    PROPERTIES PASS_REGULAR_EXPRESSION
               "MoonIndex allocator jemalloc disabled at build time")
endif()

add_test(NAME moonindex_start_unavailable COMMAND moonindex_server)
add_test(NAME moonindex_unknown_flag COMMAND moonindex_server --check --unknown)
add_test(NAME moonindex_extra_argument COMMAND moonindex_server --check extra)
set_tests_properties(moonindex_start_unavailable moonindex_unknown_flag
                     moonindex_extra_argument PROPERTIES WILL_FAIL TRUE)
