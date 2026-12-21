# Host-only tests of Mooncake EP code shared by every backend. They need no GPU
# and no EP build, so the top level adds them whenever unit tests are on.
add_executable(ep_dispatch_slots_test dispatch_slots_test.cpp)
target_include_directories(ep_dispatch_slots_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
target_link_libraries(ep_dispatch_slots_test PRIVATE gtest gtest_main pthread)
add_test(NAME ep_dispatch_slots_test COMMAND ep_dispatch_slots_test)

add_executable(ep_topk_shadow_test topk_shadow_test.cpp)
target_include_directories(ep_topk_shadow_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
target_link_libraries(ep_topk_shadow_test PRIVATE gtest gtest_main pthread)
add_test(NAME ep_topk_shadow_test COMMAND ep_topk_shadow_test)

# The JIT loads driver symbols at runtime. Keep its mock driver private to this
# host-only test so a machine with a real driver exercises the same fixture.
add_library(ep_jit_test_cuda SHARED jit_test_cuda_stubs.cpp)
target_include_directories(ep_jit_test_cuda PRIVATE cuda_stubs)
set_target_properties(
  ep_jit_test_cuda
  PROPERTIES OUTPUT_NAME "cuda.so.1"
             PREFIX "lib"
             SUFFIX ""
             LIBRARY_OUTPUT_DIRECTORY
             "${CMAKE_CURRENT_BINARY_DIR}/jit_test_cuda")

add_executable(
  ep_jit_compile_failure_test
  jit_compile_failure_test.cpp
  ../src/jit/jit_cache.cpp
  ../src/jit/jit_runtime.cpp
  ../src/jit/jit_utils.cpp
  ../src/jit/nvcc_compiler.cpp
  ../src/jit/elastic_dispatch_copy_epilogue_jit.cpp
  ../src/jit/elastic_combine_reduce_epilogue_jit.cpp)
target_include_directories(
  ep_jit_compile_failure_test
  PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/cuda_stubs
          ${CMAKE_CURRENT_SOURCE_DIR}/test_config
          ${CMAKE_CURRENT_SOURCE_DIR}/../include
          ${CMAKE_CURRENT_SOURCE_DIR}/../../mooncake-common/include)
target_link_libraries(ep_jit_compile_failure_test
                      PRIVATE gtest ep_jit_test_cuda pthread ${CMAKE_DL_LIBS})
add_test(
  NAME ep_jit_compile_failure_test
  COMMAND
    bash -c
    "export LD_LIBRARY_PATH=\"$1\${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}\"; exec \"$2\""
    -- $<TARGET_FILE_DIR:ep_jit_test_cuda>
    $<TARGET_FILE:ep_jit_compile_failure_test>)
