add_library(moonindex_replay STATIC replay.cpp)
target_link_libraries(moonindex_replay PUBLIC mooncake_store JsonCpp::JsonCpp)

add_library(moonindex_benchmark_driver STATIC publication.cpp driver.cpp)
target_link_libraries(moonindex_benchmark_driver PUBLIC moonindex_replay)

add_executable(moonindex_benchmark_client benchmark_client.cpp)
target_link_libraries(moonindex_benchmark_client
                      PRIVATE moonindex_benchmark_driver)

add_executable(moonindex_route_replay route_replay.cpp)
target_link_libraries(moonindex_route_replay
                      PRIVATE mooncake_store Mooncake::xxhash JsonCpp::JsonCpp)

if(BUILD_UNIT_TESTS)
  add_executable(moonindex_publication_test publication_test.cpp)
  target_link_libraries(moonindex_publication_test
                        PRIVATE moonindex_benchmark_driver gtest_main)
  add_test(NAME moonindex_publication_test COMMAND moonindex_publication_test)

  add_executable(moonindex_replay_test replay_test.cpp)
  target_link_libraries(moonindex_replay_test PRIVATE moonindex_replay
                                                      gtest_main)
  add_test(NAME moonindex_replay_test COMMAND moonindex_replay_test)

  if(MOONINDEX_TEST_PYTHON)
    function(add_moonindex_python_test name script)
      add_test(NAME ${name} COMMAND "${MOONINDEX_TEST_PYTHON}" -B
                                    "${CMAKE_CURRENT_SOURCE_DIR}/${script}")
      set_tests_properties(${name} PROPERTIES TIMEOUT 60)
    endfunction()
    add_moonindex_python_test(moonindex_workload_test test_workload.py)
    add_moonindex_python_test(moonindex_runner_test test_runner.py)
    add_moonindex_python_test(moonindex_server_report_test
                              test_server_report.py)
    add_moonindex_python_test(moonindex_report_test test_report.py)
    add_moonindex_python_test(moonindex_comparison_test test_comparison.py)
    add_moonindex_python_test(moonindex_capacity_test test_capacity.py)
    add_moonindex_python_test(moonindex_scale_test test_scale.py)
    add_moonindex_python_test(moonindex_fault_report_test test_fault_report.py)
    add_moonindex_python_test(moonindex_measurements_test test_measurements.py)
    add_moonindex_python_test(moonindex_client_evidence_test
                              test_client_evidence.py)
    add_moonindex_python_test(moonindex_cluster_process_test
                              test_cluster_process.py)
    add_moonindex_python_test(moonindex_cluster_report_test
                              test_cluster_report.py)
    add_moonindex_python_test(moonindex_route_replay_test test_route_replay.py)
    add_test(
      NAME moonindex_route_vectors_test
      COMMAND
        "${MOONINDEX_TEST_PYTHON}" -B
        "${CMAKE_CURRENT_SOURCE_DIR}/test_route_vectors.py"
        $<TARGET_FILE:moonindex_route_replay>)
    set_tests_properties(moonindex_route_vectors_test PROPERTIES TIMEOUT 20)
    # Exercise the scheduler and raw sample format without a network or DFS.
    add_executable(moonindex_replay_fixture benchmark_client.cpp
                                            replay_fixture.cpp)
    target_link_libraries(moonindex_replay_fixture PRIVATE moonindex_replay)
    add_test(
      NAME moonindex_pipeline_test
      COMMAND
        "${MOONINDEX_TEST_PYTHON}" -B
        "${CMAKE_CURRENT_SOURCE_DIR}/test_pipeline.py"
        $<TARGET_FILE:moonindex_replay_fixture>)
    set_tests_properties(moonindex_pipeline_test PROPERTIES TIMEOUT 30)
    add_test(
      NAME moonindex_cluster_test
      COMMAND
        "${MOONINDEX_TEST_PYTHON}" -B
        "${CMAKE_CURRENT_SOURCE_DIR}/test_cluster.py"
        $<TARGET_FILE:moonindex_replay_fixture>)
    set_tests_properties(moonindex_cluster_test PROPERTIES TIMEOUT 30)
    if(ETCD_TEST_EXECUTABLE)
      add_executable(moonindex_driver_test driver_test.cpp)
      target_link_libraries(moonindex_driver_test
                            PRIVATE moonindex_benchmark_driver gtest_main)
      add_test(
        NAME moonindex_driver_test
        COMMAND
          "${MOONINDEX_TEST_PYTHON}" -B
          "${CMAKE_CURRENT_SOURCE_DIR}/test_driver.py"
          "${ETCD_TEST_EXECUTABLE}" $<TARGET_FILE:moonindex_server>
          $<TARGET_FILE:moonindex_driver_test>)
      set_tests_properties(
        moonindex_driver_test PROPERTIES TIMEOUT 90 SKIP_RETURN_CODE 77 LABELS
                                         "functional")
    endif()
  endif()
endif()
