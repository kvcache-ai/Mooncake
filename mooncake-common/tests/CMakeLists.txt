add_executable(default_config_test default_config_test.cpp)
target_link_libraries(default_config_test PUBLIC mooncake_common gtest pthread)
# Fixture files are read from the source tree, wherever the build tree is.
target_compile_definitions(
  default_config_test
  PRIVATE MOONCAKE_COMMON_TESTS_DIR="${CMAKE_CURRENT_SOURCE_DIR}")
add_test(NAME default_config_test COMMAND default_config_test)

add_executable(environ_test environ_test.cpp)
target_link_libraries(environ_test PUBLIC mooncake_common gtest pthread)
add_test(NAME environ_test COMMAND environ_test)

add_executable(crc_checksum_test crc_checksum_test.cpp)
target_link_libraries(crc_checksum_test PUBLIC mooncake_common gtest gtest_main
                                               pthread)
add_test(NAME crc_checksum_test COMMAND crc_checksum_test)

add_executable(rpc_client_io_context_test rpc_client_io_context_test.cpp)
target_link_libraries(rpc_client_io_context_test PUBLIC mooncake_common gtest
                                                        ibverbs pthread)
add_test(NAME rpc_client_io_context_test COMMAND rpc_client_io_context_test)

add_executable(rpc_drain_guard_test rpc_drain_guard_test.cpp)
target_link_libraries(rpc_drain_guard_test PUBLIC mooncake_common gtest
                                                  gtest_main pthread)
add_test(NAME rpc_drain_guard_test COMMAND rpc_drain_guard_test)

add_executable(
  common_parser_test ascii_string_test.cpp bool_parser_test.cpp
                     environment_value_parser_test.cpp integer_parser_test.cpp)
target_link_libraries(common_parser_test PUBLIC mooncake_common gtest
                                                gtest_main pthread)
add_test(NAME common_parser_test COMMAND common_parser_test)

add_executable(ib_link_speed_test ib_link_speed_test.cpp)
target_link_libraries(ib_link_speed_test PUBLIC mooncake_common gtest
                                                gtest_main pthread)
add_test(NAME ib_link_speed_test COMMAND ib_link_speed_test)

add_executable(timer_scheduler_test timer_scheduler_test.cpp)
target_link_libraries(timer_scheduler_test PUBLIC mooncake_common gtest
                                                  gtest_main pthread)
add_test(NAME timer_scheduler_test COMMAND timer_scheduler_test)

# Link directly to YLT so unrelated Mooncake libraries cannot supply libaio.
add_executable(ylt_executor_test ylt_executor_test.cpp)
target_link_libraries(ylt_executor_test PRIVATE yalantinglibs::yalantinglibs
                                                pthread)
add_test(NAME ylt_executor_test COMMAND ylt_executor_test)

if(USE_CUDA)
  add_subdirectory(cuda_driver)
endif()
