add_test(NAME moonindex_check COMMAND moonindex_server --check)

add_test(NAME moonindex_start_unavailable COMMAND moonindex_server)
add_test(NAME moonindex_unknown_flag COMMAND moonindex_server --check --unknown)
add_test(NAME moonindex_extra_argument COMMAND moonindex_server --check extra)
set_tests_properties(moonindex_start_unavailable moonindex_unknown_flag
                     moonindex_extra_argument PROPERTIES WILL_FAIL TRUE)
