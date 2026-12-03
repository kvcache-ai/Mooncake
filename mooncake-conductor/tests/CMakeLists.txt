# Unit tests for mooncake-conductor (gtest, BUILD_UNIT_TESTS).

if(TARGET gtest_main)
  set(CONDUCTOR_GTEST_LIBS gtest gtest_main)
else()
  find_package(GTest REQUIRED)
  set(CONDUCTOR_GTEST_LIBS GTest::gtest GTest::gtest_main)
endif()

add_executable(
  conductor_test
  client_types_test.cpp
  common_utils_test.cpp
  json_uint64_test.cpp
  model_context_test.cpp
  compute_hash_test.cpp
  prefix_indexer_test.cpp
  special_kv_test.cpp
  msgpack_reader_test.cpp
  msg_decoder_test.cpp
  zmq_client_test.cpp
  zmq_transport_test.cpp
  event_manager_test.cpp
  conductor_service_test.cpp
  wire_types_test.cpp
  client_server_e2e_test.cpp
  conductor_c_test.cpp
  conductor_c_extensions_test.cpp)

target_link_libraries(conductor_test PRIVATE conductor_cpp_core
                                             ${CONDUCTOR_GTEST_LIBS})

# Tests load golden vectors relative to this directory.
target_compile_definitions(
  conductor_test
  PRIVATE CONDUCTOR_TEST_FIXTURE_DIR="${CMAKE_CURRENT_SOURCE_DIR}/fixtures")

add_test(NAME conductor_test COMMAND conductor_test)

if(TARGET mooncake_conductor_client)
  enable_language(C)
  add_executable(conductor_c_header_test conductor_c_header_test.c)
  target_include_directories(conductor_c_header_test PRIVATE ../include)
  target_link_libraries(conductor_c_header_test
                        PRIVATE mooncake_conductor_client)
  add_test(NAME conductor_c_header_test COMMAND conductor_c_header_test)
  add_test(
    NAME conductor_c_lifecycle_test
    COMMAND ${CMAKE_COMMAND} -DPROGRAM=$<TARGET_FILE:conductor_c_header_test>
            -P ${CMAKE_CURRENT_SOURCE_DIR}/repeat_client_lifecycle.cmake)
  set_tests_properties(conductor_c_lifecycle_test PROPERTIES TIMEOUT 30)
endif()

option(CONDUCTOR_BUILD_QUERY_BENCHMARK "Build the prefix-query microbenchmark"
       OFF)
if(CONDUCTOR_BUILD_QUERY_BENCHMARK)
  add_executable(conductor_query_benchmark query_benchmark.cpp)
  target_link_libraries(conductor_query_benchmark PRIVATE conductor_cpp_core)
endif()
