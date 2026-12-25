# Store always needs the default MasterClient forwarding implementation.
target_sources(mooncake_store_client_objects PRIVATE src/store_metadata.cpp)
target_include_directories(mooncake_store_client_objects PRIVATE include)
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
          src/router.cpp
          src/client.cpp
          src/rpc_channel.cpp
          src/adapter.cpp
          src/bucket_files.cpp)
target_link_libraries(mooncake_store_client_objects PRIVATE moonindex_types)
target_include_directories(mooncake_store PUBLIC include)
target_compile_definitions(mooncake_store PUBLIC MOONCAKE_WITH_MOONINDEX)
target_link_libraries(mooncake_store PUBLIC moonindex_types)

if(BUILD_UNIT_TESTS)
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
  add_test(NAME moonindex_legacy_layout COMMAND moonindex_io_test legacy)
  add_test(NAME moonindex_unified_buffer COMMAND moonindex_io_test prefetch)
  set_tests_properties(
    moonindex_legacy_layout moonindex_unified_buffer
    PROPERTIES ENVIRONMENT "MOONCAKE_STORE_CHECKSUM=0" TIMEOUT 45)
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
