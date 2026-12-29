# Store always needs the default MasterClient forwarding implementation.
target_sources(mooncake_store_client_objects PRIVATE src/store_metadata.cpp)
target_include_directories(mooncake_store_client_objects PRIVATE include)

# The public hints and existing Store calls must work with either backend.
if(BUILD_UNIT_TESTS)
  add_executable(client_options_test tests/client_options_test.cpp)
  target_link_libraries(client_options_test PRIVATE mooncake_store gtest_main)
  add_test(NAME client_options_test COMMAND client_options_test)

  add_executable(batch_route_hints_test tests/batch_route_hints_test.cpp
                                        tests/batch_route_compat_test.cpp)
  target_link_libraries(batch_route_hints_test PRIVATE mooncake_store
                                                       gtest_main)
  add_test(NAME batch_route_hints_test COMMAND batch_route_hints_test)
endif()

if(NOT WITH_MOONINDEX)
  return()
endif()

# Keep the server and its wire types independent of Store.
set_property(TARGET moonindex_types PROPERTY POSITION_INDEPENDENT_CODE ON)
target_compile_definitions(mooncake_store_shared_objects
                           PUBLIC MOONCAKE_WITH_MOONINDEX)

target_sources(
  mooncake_store_client_objects
  PRIVATE src/discovery.cpp
          src/etcd_range.cpp
          src/setup.cpp
          src/router.cpp
          src/route_plan.cpp
          src/client.cpp
          src/write_gate.cpp
          src/rpc_channel.cpp
          src/adapter.cpp
          src/bucket_files.cpp)
target_link_libraries(mooncake_store_client_objects PRIVATE moonindex_types
                                                            Mooncake::xxhash)
target_include_directories(mooncake_store PUBLIC include)
target_compile_definitions(mooncake_store PUBLIC MOONCAKE_WITH_MOONINDEX)
target_link_libraries(mooncake_store PUBLIC moonindex_types)

if(STORE_USE_ETCD AND TARGET moonindex_registration)
  if(BUILD_BENCHMARK OR BUILD_UNIT_TESTS)
    add_subdirectory(benchmarks)
  endif()
endif()

if(BUILD_UNIT_TESTS)
  # Explicitly requested by the two-server Python integration test only.
  if(STORE_USE_ETCD)
    pybind11_add_module(_moonindex_test MODULE EXCLUDE_FROM_ALL NO_EXTRAS
                        tests/python_fixture.cpp)
    target_link_libraries(_moonindex_test PRIVATE mooncake_store moonindex_rpc
                                                  gtest)
  endif()

  add_executable(moonindex_fd_cache_test tests/bucket_fd_cache_test.cpp)
  target_include_directories(moonindex_fd_cache_test PRIVATE src)
  target_link_libraries(moonindex_fd_cache_test PRIVATE mooncake_store
                                                        gtest_main)
  add_test(NAME moonindex_fd_cache_test COMMAND moonindex_fd_cache_test)
  set_tests_properties(moonindex_fd_cache_test PROPERTIES TIMEOUT 30)

  add_executable(moonindex_route_plan_test tests/route_plan_test.cpp
                                           tests/discovery_test.cpp)
  target_include_directories(moonindex_route_plan_test PRIVATE src)
  target_link_libraries(moonindex_route_plan_test
                        PRIVATE mooncake_store Mooncake::xxhash gtest_main)
  add_test(NAME moonindex_route_plan_test COMMAND moonindex_route_plan_test)
  add_executable(moonindex_write_gate_test tests/write_gate_test.cpp)
  target_link_libraries(moonindex_write_gate_test PRIVATE mooncake_store
                                                          gtest_main)
  add_test(NAME moonindex_write_gate_test COMMAND moonindex_write_gate_test)
  add_executable(moonindex_modes_test tests/client_modes_test.cpp)
  target_include_directories(moonindex_modes_test PRIVATE src)
  target_link_libraries(moonindex_modes_test PRIVATE mooncake_store gtest_main)
  add_test(NAME moonindex_modes_test COMMAND moonindex_modes_test)
  set_tests_properties(moonindex_modes_test PROPERTIES TIMEOUT 45)
  set_tests_properties(moonindex_route_plan_test PROPERTIES TIMEOUT 45)

  add_executable(moonindex_rpc_interop_test tests/rpc_interop_test.cpp)
  target_link_libraries(moonindex_rpc_interop_test
                        PRIVATE mooncake_store moonindex_rpc gtest_main)
  add_test(NAME moonindex_rpc_interop_test COMMAND moonindex_rpc_interop_test)
  set_tests_properties(moonindex_rpc_interop_test
                       PROPERTIES ENVIRONMENT "MC_RPC_PROTOCOL=tcp" TIMEOUT 45)

  add_executable(moonindex_rpc_channel_test tests/rpc_channel_test.cpp)
  target_link_libraries(moonindex_rpc_channel_test PRIVATE mooncake_store
                                                           gtest_main)
  add_test(NAME moonindex_rpc_channel_test COMMAND moonindex_rpc_channel_test)
  set_tests_properties(moonindex_rpc_channel_test
                       PROPERTIES ENVIRONMENT "MC_RPC_PROTOCOL=tcp" TIMEOUT 45)
  add_test(
    NAME moonindex_single_io_test
    COMMAND moonindex_rpc_channel_test
            --gtest_filter=RpcChannelTest.HeldEndDoesNotBlockAnotherProcess)
  set_tests_properties(
    moonindex_single_io_test
    PROPERTIES ENVIRONMENT
               "MC_RPC_PROTOCOL=tcp;MC_STORE_RPC_CLIENT_IO_THREADS=1" TIMEOUT
               30)

  if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
    # Wrap only the adapter in the test executable, including shared builds.
    add_executable(
      moonindex_posix_test
      tests/posix_fault_test.cpp
      ../../mooncake-store/src/storage/distributed/posix_fs_adapter.cpp)
    target_link_libraries(moonindex_posix_test PRIVATE mooncake_store
                                                       gtest_main)
    target_link_options(
      moonindex_posix_test PRIVATE "-Wl,--wrap=open" "-Wl,--wrap=preadv"
      "-Wl,--wrap=pread" "-Wl,--wrap=pwritev")
    add_test(NAME moonindex_posix_test COMMAND moonindex_posix_test)

    add_executable(moonindex_rpc_resource_test tests/rpc_resource_test.cpp)
    target_include_directories(moonindex_rpc_resource_test PRIVATE src)
    target_link_libraries(moonindex_rpc_resource_test PRIVATE mooncake_store
                                                              gtest_main)
    add_test(NAME moonindex_rpc_resource_test
             COMMAND moonindex_rpc_resource_test)
    set_tests_properties(
      moonindex_rpc_resource_test PROPERTIES ENVIRONMENT "MC_RPC_PROTOCOL=tcp"
                                             TIMEOUT 100)
  endif()

  add_executable(moonindex_client_test tests/client_test.cpp)
  target_link_libraries(moonindex_client_test PRIVATE mooncake_store)
  add_test(NAME moonindex_client_test COMMAND moonindex_client_test)

  if(STORE_USE_ETCD AND TARGET moonindex_registration)
    add_executable(
      moonindex_dfs_process_client
      tests/dfs_process_client.cpp tests/dfs_process_allocation.cpp
      tests/dfs_process_expiry.cpp tests/dfs_process_rollover.cpp)
    target_link_libraries(moonindex_dfs_process_client PRIVATE mooncake_store)
    if(ETCD_TEST_EXECUTABLE AND MOONINDEX_TEST_PYTHON)
      function(add_dfs_process_test name)
        add_test(
          NAME ${name}
          COMMAND
            "${MOONINDEX_TEST_PYTHON}"
            "${CMAKE_CURRENT_SOURCE_DIR}/tests/dfs_process_test.py"
            "${ETCD_TEST_EXECUTABLE}" $<TARGET_FILE:moonindex_server>
            $<TARGET_FILE:moonindex_dfs_process_client> ${ARGN})
        set_tests_properties(
          ${name} PROPERTIES TIMEOUT 120 SKIP_RETURN_CODE 77 ENVIRONMENT
                             "PYTHONDONTWRITEBYTECODE=1")
      endfunction()
      add_dfs_process_test(moonindex_dfs_process)
      add_dfs_process_test(moonindex_dfs_partial partial)
      add_dfs_process_test(moonindex_dfs_allocation allocation)
      add_dfs_process_test(moonindex_dfs_expiry expiry)
      add_dfs_process_test(moonindex_dfs_rollover rollover)
      add_dfs_process_test(moonindex_dfs_collision collision)
      set_tests_properties(moonindex_dfs_expiry PROPERTIES LABELS "slow")
    endif()
  endif()

  add_executable(moonindex_io_test tests/io_test.cpp)
  target_link_libraries(moonindex_io_test PRIVATE mooncake_store
                                                  moonindex_bucket_pool)
  add_test(NAME moonindex_io_test
           COMMAND ${CMAKE_COMMAND} -E env --unset=MOONCAKE_STORE_CHECKSUM
                   $<TARGET_FILE:moonindex_io_test> off)
  add_test(NAME moonindex_metadata_routing COMMAND moonindex_io_test routing)
  add_test(NAME moonindex_bucket_paths COMMAND moonindex_io_test paths)
  add_test(NAME moonindex_fd_cache_io COMMAND moonindex_io_test fds)
  add_test(NAME moonindex_fd_idle COMMAND moonindex_io_test idle)
  add_test(NAME moonindex_fd_errors COMMAND moonindex_io_test fd_errors)
  set_tests_properties(
    moonindex_fd_idle moonindex_fd_errors
    PROPERTIES TIMEOUT 30 ENVIRONMENT "MOONCAKE_STORE_CHECKSUM=0")
  set_property(
    TEST moonindex_fd_idle
    APPEND
    PROPERTY ENVIRONMENT "MOONCAKE_MOONINDEX_FD_IDLE_TIMEOUT_MS=120"
             "MOONCAKE_MOONINDEX_FD_SWEEP_INTERVAL_MS=1000")
  set_property(
    TEST moonindex_fd_errors
    APPEND
    PROPERTY ENVIRONMENT "MOONCAKE_MOONINDEX_FD_READ_CAPACITY=8"
             "MOONCAKE_MOONINDEX_FD_WRITE_CAPACITY=2")
  set_tests_properties(moonindex_fd_cache_io PROPERTIES TIMEOUT 30)
  set_property(
    TEST moonindex_fd_cache_io
    PROPERTY ENVIRONMENT "MOONCAKE_STORE_CHECKSUM=0"
             "MOONCAKE_MOONINDEX_FD_READ_CAPACITY=2"
             "MOONCAKE_MOONINDEX_FD_WRITE_CAPACITY=1")
  add_test(NAME moonindex_write_outcomes COMMAND moonindex_io_test writes)
  add_test(NAME moonindex_batch_io COMMAND moonindex_io_test batch)
  add_test(NAME moonindex_read_protection COMMAND moonindex_io_test protection)
  set_tests_properties(
    moonindex_batch_io PROPERTIES TIMEOUT 45 ENVIRONMENT
                                  "MOONCAKE_DFS_BATCH_READ_MERGE_ENABLED=1")
  add_test(NAME moonindex_unified_buffer COMMAND moonindex_io_test prefetch)
  add_test(NAME moonindex_routed_sessions COMMAND moonindex_io_test routed)
  add_test(NAME moonindex_read_shutdown COMMAND moonindex_io_test shutdown)
  add_test(NAME moonindex_window_reads COMMAND moonindex_io_test windows)
  set_tests_properties(
    moonindex_read_shutdown moonindex_window_reads
    PROPERTIES TIMEOUT 90 ENVIRONMENT "MOONCAKE_STORE_CHECKSUM=0")
  set_tests_properties(
    moonindex_bucket_paths moonindex_write_outcomes moonindex_read_protection
    moonindex_unified_buffer moonindex_routed_sessions
    PROPERTIES TIMEOUT 45 ENVIRONMENT "MOONCAKE_STORE_CHECKSUM=0")
  set_property(
    TEST moonindex_read_protection
    APPEND
    PROPERTY ENVIRONMENT "MOONCAKE_DFS_BATCH_READ_THREADS=1")
  set_tests_properties(moonindex_metadata_routing
                       PROPERTIES ENVIRONMENT "MOONCAKE_STORE_CHECKSUM=1")
  foreach(value IN ITEMS 0 1)
    add_test(NAME moonindex_payload_${value} COMMAND moonindex_io_test payload
                                                     ${value})
    set_tests_properties(
      moonindex_payload_${value} PROPERTIES TIMEOUT 60 ENVIRONMENT
                                            "MOONCAKE_STORE_CHECKSUM=${value}")
    add_test(NAME moonindex_io_checksum_${value} COMMAND moonindex_io_test
                                                         ${value})
    set_tests_properties(
      moonindex_io_checksum_${value}
      PROPERTIES ENVIRONMENT "MOONCAKE_STORE_CHECKSUM=${value}")
  endforeach()
endif()
