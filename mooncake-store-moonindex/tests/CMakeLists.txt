add_executable(moonindex_types_test moonindex_types_test.cpp)
target_link_libraries(
  moonindex_types_test PRIVATE moonindex_types yalantinglibs::yalantinglibs
                               gtest_main)
add_test(NAME moonindex_types_test COMMAND moonindex_types_test)

add_test(NAME moonindex_check COMMAND moonindex_server --check)

add_test(NAME moonindex_start_unavailable COMMAND moonindex_server)
add_test(NAME moonindex_unknown_flag COMMAND moonindex_server --check --unknown)
add_test(NAME moonindex_extra_argument COMMAND moonindex_server --check extra)
set_tests_properties(moonindex_start_unavailable moonindex_unknown_flag
                     moonindex_extra_argument PROPERTIES WILL_FAIL TRUE)
