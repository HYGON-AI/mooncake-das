# Store always needs the default MasterClient forwarding implementation.
target_sources(mooncake_store_client_objects PRIVATE src/store_metadata.cpp)
target_include_directories(mooncake_store_client_objects PRIVATE include)

# The public hints and existing Store calls must work with either backend.
if(BUILD_UNIT_TESTS)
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
          src/rpc_channel.cpp
          src/adapter.cpp
          src/bucket_files.cpp)
target_link_libraries(mooncake_store_client_objects PRIVATE moonindex_types
                                                            Mooncake::xxhash)
target_include_directories(mooncake_store PUBLIC include)
target_compile_definitions(mooncake_store PUBLIC MOONCAKE_WITH_MOONINDEX)
target_link_libraries(mooncake_store PUBLIC moonindex_types)

if(BUILD_UNIT_TESTS)
  # Explicitly requested by the two-server Python integration test only.
  if(STORE_USE_ETCD)
    pybind11_add_module(_moonindex_test MODULE EXCLUDE_FROM_ALL NO_EXTRAS
                        tests/python_fixture.cpp)
    target_link_libraries(_moonindex_test PRIVATE mooncake_store moonindex_rpc
                                                  gtest)
  endif()

  add_executable(moonindex_route_plan_test tests/route_plan_test.cpp
                                           tests/discovery_test.cpp)
  target_include_directories(moonindex_route_plan_test PRIVATE src)
  target_link_libraries(moonindex_route_plan_test
                        PRIVATE mooncake_store Mooncake::xxhash gtest_main)
  add_test(NAME moonindex_route_plan_test COMMAND moonindex_route_plan_test)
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

  if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
    add_executable(moonindex_rpc_resource_test tests/rpc_resource_test.cpp)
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

  add_executable(moonindex_io_test tests/io_test.cpp)
  target_link_libraries(moonindex_io_test PRIVATE mooncake_store
                                                  moonindex_bucket_pool)
  add_test(NAME moonindex_io_test
           COMMAND ${CMAKE_COMMAND} -E env --unset=MOONCAKE_STORE_CHECKSUM
                   $<TARGET_FILE:moonindex_io_test> off)
  add_test(NAME moonindex_metadata_routing COMMAND moonindex_io_test routing)
  add_test(NAME moonindex_bucket_paths COMMAND moonindex_io_test paths)
  add_test(NAME moonindex_write_outcomes COMMAND moonindex_io_test writes)
  add_test(NAME moonindex_unified_buffer COMMAND moonindex_io_test prefetch)
  add_test(NAME moonindex_routed_sessions COMMAND moonindex_io_test routed)
  set_tests_properties(
    moonindex_bucket_paths moonindex_write_outcomes moonindex_unified_buffer
    moonindex_routed_sessions PROPERTIES TIMEOUT 45 ENVIRONMENT
                                         "MOONCAKE_STORE_CHECKSUM=0")
  set_tests_properties(moonindex_metadata_routing
                       PROPERTIES ENVIRONMENT "MOONCAKE_STORE_CHECKSUM=1")
  foreach(value IN ITEMS 0 1)
    add_test(NAME moonindex_io_checksum_${value} COMMAND moonindex_io_test
                                                         ${value})
    set_tests_properties(
      moonindex_io_checksum_${value}
      PROPERTIES ENVIRONMENT "MOONCAKE_STORE_CHECKSUM=${value}")
  endforeach()
endif()
