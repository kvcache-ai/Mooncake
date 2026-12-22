find_package(ZLIB QUIET)
find_package(Threads REQUIRED)

add_library(mooncake_cpu_int4 STATIC
            "${CMAKE_CURRENT_LIST_DIR}/cpu_int4_codec.cpp")
set_target_properties(mooncake_cpu_int4 PROPERTIES POSITION_INDEPENDENT_CODE ON)
target_include_directories(
  mooncake_cpu_int4 PUBLIC "${CMAKE_CURRENT_LIST_DIR}/../../include")
if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
  target_compile_options(mooncake_cpu_int4 PRIVATE -fno-fast-math
                                                   -ffp-contract=off)
endif()
if(ZLIB_FOUND)
  target_compile_definitions(mooncake_cpu_int4
                             PRIVATE MOONCAKE_CPU_INT4_HAS_ZLIB=1)
  target_link_libraries(mooncake_cpu_int4 PRIVATE ZLIB::ZLIB)
endif()
target_link_libraries(mooncake_cpu_int4 PRIVATE Threads::Threads)

if(BUILD_UNIT_TESTS AND NOT TARGET cpu_int4_codec_test)
  add_executable(
    cpu_int4_codec_test
    "${CMAKE_CURRENT_LIST_DIR}/../../tests/compression/cpu_int4_codec_test.cpp")
  target_link_libraries(cpu_int4_codec_test PRIVATE mooncake_cpu_int4 gtest
                                                    gtest_main Threads::Threads)
  add_test(NAME cpu_int4_codec_test COMMAND cpu_int4_codec_test)
endif()
