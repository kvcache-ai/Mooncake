if(USE_CUDA)
  find_package(CUDAToolkit REQUIRED)
  add_definitions(-DUSE_CUDA)
  include_directories(${CUDAToolkit_INCLUDE_DIRS})
  message(STATUS "CUDA: Enabled")
else()
  message(STATUS "CUDA: Disabled")
endif()

if(USE_HIP)
  list(APPEND CMAKE_PREFIX_PATH "/opt/rocm/lib/cmake")
  find_package(HIP REQUIRED)
  add_definitions(-DUSE_HIP -D__HIP_PLATFORM_AMD__)
  message(STATUS "ROCm/HIP: Enabled")
else()
  message(STATUS "ROCm/HIP: Disabled")
endif()

if(USE_SUNRISE)
  add_definitions(-DUSE_SUNRISE)
  include_directories(${MC_TANGRT_ROOT}/include)
  link_directories(${MC_TANGRT_ROOT}/lib)
  message(STATUS "Sunrise/Tang: Enabled")
else()
  message(STATUS "Sunrise/Tang: Disabled")
endif()

option(ENABLE_NIXL_BENCH "Build the optional NIXL backend into tebench" OFF)
set(NIXL_INSTALL_DIR
    ""
    CACHE PATH "NIXL installation prefix used when ENABLE_NIXL_BENCH=ON")

file(GLOB TEBENCH_SOURCES CONFIGURE_DEPENDS "*.cpp")
if(NOT ENABLE_NIXL_BENCH)
  list(REMOVE_ITEM TEBENCH_SOURCES
       "${CMAKE_CURRENT_SOURCE_DIR}/nixl_backend.cpp")
endif()
# The TENT backend is only available when USE_TENT is enabled; drop its
# translation unit (which pulls in tent/ headers) from non-TENT builds.
if(NOT USE_TENT)
  list(REMOVE_ITEM TEBENCH_SOURCES
       "${CMAKE_CURRENT_SOURCE_DIR}/tent_backend.cpp")
  list(APPEND TEBENCH_SOURCES
       "${CMAKE_CURRENT_SOURCE_DIR}/../tent/src/common/qos_metrics.cpp")
endif()
add_executable(tebench ${TEBENCH_SOURCES})
target_link_libraries(tebench PUBLIC transfer_engine)
if(ENABLE_NIXL_BENCH)
  find_path(NIXL_INCLUDE_DIR nixl.h HINTS "${NIXL_INSTALL_DIR}/include"
                                          REQUIRED)
  find_library(NIXL_LIBRARY nixl HINTS "${NIXL_INSTALL_DIR}/lib" REQUIRED)
  find_library(NIXL_BUILD_LIBRARY nixl_build HINTS "${NIXL_INSTALL_DIR}/lib"
                                                   REQUIRED)
  target_compile_definitions(tebench PRIVATE ENABLE_NIXL_BENCH)
  target_include_directories(tebench SYSTEM PRIVATE "${NIXL_INCLUDE_DIR}")
  target_link_libraries(tebench PRIVATE "${NIXL_LIBRARY}"
                                        "${NIXL_BUILD_LIBRARY}")
  message(STATUS "tebench NIXL backend: Enabled (${NIXL_LIBRARY})")
endif()
if(USE_TENT)
  target_compile_definitions(tebench PRIVATE USE_TENT)
  # tent_link_group's interface brings in the tent/ header search path.
  target_link_libraries(tebench PUBLIC tent_link_group)
else()
  # The classic backend still uses a couple of header-only helpers that live
  # under tent/include (SimpleRandom in utils.h, bindToSocket in
  # te_backend.cpp). Expose just the header path so tebench builds without the
  # TENT library.
  target_include_directories(
    tebench PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/../tent/include")
endif()
if(USE_CUDA)
  target_link_libraries(tebench PUBLIC CUDA::cudart)
endif()
if(USE_HIP)
  target_link_libraries(tebench PUBLIC hip::host)
endif()
if(USE_SUNRISE)
  target_link_libraries(tebench PUBLIC tangrt_shared)
endif()

# Set RPATH for finding libasio.so at runtime
if(USE_SUNRISE AND MC_TANGRT_ROOT)
  set(TANGRT_RPATH ":${MC_TANGRT_ROOT}/lib")
else()
  set(TANGRT_RPATH "")
endif()
set_target_properties(
  tebench
  PROPERTIES INSTALL_RPATH
             "$ORIGIN/../lib:$ORIGIN/../../mooncake-common${TANGRT_RPATH}")
if(ENABLE_NIXL_BENCH)
  get_filename_component(NIXL_LIBRARY_DIR "${NIXL_LIBRARY}" DIRECTORY)
  set_property(
    TARGET tebench
    APPEND
    PROPERTY INSTALL_RPATH "${NIXL_LIBRARY_DIR}")
endif()

if(BUILD_UNIT_TESTS)
  if(NOT ENABLE_NIXL_BENCH)
    add_test(NAME tebench_nixl_disabled COMMAND tebench --backend=nixl
                                                --target_seg_name=127.0.0.1:1)
    set_tests_properties(
      tebench_nixl_disabled
      PROPERTIES PASS_REGULAR_EXPRESSION "requires -DENABLE_NIXL_BENCH=ON"
                 TIMEOUT 10)
  endif()
  if(USE_TENT)
    add_executable(
      tebench_tent_config_test
      tests/tent_config_test.cpp tent_backend.cpp bench_runner.cpp
      split_output.cpp utils.cpp numa_first_touch.cpp)
    target_link_libraries(
      tebench_tent_config_test PRIVATE transfer_engine tent_link_group gtest
                                       gtest_main)
    target_include_directories(tebench_tent_config_test
                               PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}")
    add_test(NAME tebench_tent_config_test COMMAND tebench_tent_config_test)

    add_executable(
      tebench_tent_layout_test
      tests/tent_layout_test.cpp tent_backend.cpp bench_runner.cpp
      split_output.cpp utils.cpp numa_first_touch.cpp)
    target_link_libraries(
      tebench_tent_layout_test PRIVATE transfer_engine tent_link_group gtest
                                       gtest_main)
    target_include_directories(tebench_tent_layout_test
                               PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}")
    add_test(NAME tebench_tent_layout_test COMMAND tebench_tent_layout_test)

    add_executable(
      tebench_tent_teardown_test
      tests/tent_teardown_test.cpp tent_backend.cpp bench_runner.cpp
      split_output.cpp utils.cpp numa_first_touch.cpp)
    target_link_libraries(
      tebench_tent_teardown_test
      PRIVATE $<TARGET_PROPERTY:tebench,LINK_LIBRARIES> gtest gtest_main)
    target_include_directories(tebench_tent_teardown_test
                               PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}")
    add_test(NAME tebench_tent_teardown_test COMMAND tebench_tent_teardown_test)
    set_tests_properties(tebench_tent_teardown_test PROPERTIES TIMEOUT 30)
  endif()

  if(USE_MLU)
    add_executable(tebench_mlu_data_test tests/mlu_data_test.cpp utils.cpp)
    target_link_libraries(tebench_mlu_data_test PRIVATE transfer_engine gtest
                                                        gtest_main)
    target_include_directories(
      tebench_mlu_data_test
      PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}"
              "${CMAKE_CURRENT_SOURCE_DIR}/../tent/include")
    add_test(NAME tebench_mlu_data_test COMMAND tebench_mlu_data_test)
  endif()

  if(USE_XPU)
    add_executable(tebench_xpu_data_test tests/xpu_data_test.cpp utils.cpp)
    target_link_libraries(
      tebench_xpu_data_test PRIVATE transfer_engine tent_link_group gtest
                                    gtest_main)
    target_include_directories(tebench_xpu_data_test
                               PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}")
    add_test(NAME tebench_xpu_data_test COMMAND tebench_xpu_data_test)
  endif()

  # Checks that the build-tree tebench finds Mooncake's libraries through its
  # RPATH. A USE_XPU build also needs the oneAPI SYCL runtime, which is outside
  # the build tree: keep the library path of the environment the build was
  # configured in (setvars.sh), still dropping anything set at test time.
  if(USE_XPU)
    set(TEBENCH_HELP_ENV "LD_LIBRARY_PATH=$ENV{LD_LIBRARY_PATH}")
  else()
    set(TEBENCH_HELP_ENV --unset=LD_LIBRARY_PATH)
  endif()
  add_test(NAME tebench_build_tree_help
           COMMAND ${CMAKE_COMMAND} -E env ${TEBENCH_HELP_ENV}
                   $<TARGET_FILE:tebench> --help)
  set_tests_properties(
    tebench_build_tree_help
    PROPERTIES PASS_REGULAR_EXPRESSION
               "Mooncake Transfer Engine Benchmarking Tool" TIMEOUT 10)

  # Bad flags are rejected before anything connects. The message is only
  # printed by the validation path, which then exits with a failure.
  add_test(
    NAME tebench_reject_zero_sweep_start
    COMMAND
      ${CMAKE_COMMAND} -E env ${TEBENCH_HELP_ENV} $<TARGET_FILE:tebench>
      --backend=tent --xport_type=shm --target_seg_name=127.0.0.1:1
      --start_block_size=0)
  set_tests_properties(
    tebench_reject_zero_sweep_start
    PROPERTIES PASS_REGULAR_EXPRESSION "--start_block_size must be positive"
               TIMEOUT 10)
  add_test(
    NAME tebench_reject_sweep_overflow
    COMMAND
      ${CMAKE_COMMAND} -E env ${TEBENCH_HELP_ENV} $<TARGET_FILE:tebench>
      --backend=tent --xport_type=shm --target_seg_name=127.0.0.1:1
      --max_block_size=18446744073709551615)
  set_tests_properties(
    tebench_reject_sweep_overflow
    PROPERTIES PASS_REGULAR_EXPRESSION "--max_block_size .* must be at most"
               TIMEOUT 10)
  add_test(
    NAME tebench_reject_zero_duration
    COMMAND
      ${CMAKE_COMMAND} -E env ${TEBENCH_HELP_ENV} $<TARGET_FILE:tebench>
      --backend=tent --xport_type=shm --target_seg_name=127.0.0.1:1
      --duration=0)
  set_tests_properties(
    tebench_reject_zero_duration
    PROPERTIES PASS_REGULAR_EXPRESSION "--duration must be positive" TIMEOUT 10)
  add_test(
    NAME tebench_reject_negative_warmup
    COMMAND
      ${CMAKE_COMMAND} -E env ${TEBENCH_HELP_ENV} $<TARGET_FILE:tebench>
      --backend=classic --xport_type=tcp --target_seg_name=127.0.0.1:1
      --warmup_ms=-1)
  set_tests_properties(
    tebench_reject_negative_warmup
    PROPERTIES PASS_REGULAR_EXPRESSION "--warmup_ms must be non-negative"
               TIMEOUT 10)
  # Target mode on the classic backend, which used to start with no buffers.
  add_test(
    NAME tebench_reject_unknown_seg_type
    COMMAND ${CMAKE_COMMAND} -E env ${TEBENCH_HELP_ENV} $<TARGET_FILE:tebench>
            --backend=classic --xport_type=tcp --seg_type=Foo)
  set_tests_properties(
    tebench_reject_unknown_seg_type
    PROPERTIES PASS_REGULAR_EXPRESSION "--seg_type must be DRAM or VRAM"
               TIMEOUT 10)

  if(WITH_METRICS AND USE_TCP)
    add_executable(
      tebench_metrics_integration_test
      tests/metrics_integration_test.cpp te_backend.cpp bench_runner.cpp
      utils.cpp split_output.cpp numa_first_touch.cpp)
    # Use the same backend dependencies as tebench, including device runtimes.
    target_link_libraries(
      tebench_metrics_integration_test
      PRIVATE $<TARGET_PROPERTY:tebench,LINK_LIBRARIES> gtest gtest_main)
    target_include_directories(
      tebench_metrics_integration_test
      PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}"
              "${CMAKE_CURRENT_SOURCE_DIR}/../tent/include")
    add_test(NAME tebench_metrics_integration_test
             COMMAND tebench_metrics_integration_test)
    set_tests_properties(tebench_metrics_integration_test
                         PROPERTIES TIMEOUT 60 LABELS integration)
  endif()

  add_executable(
    tebench_qos_metrics_test tests/qos_metrics_test.cpp qos_metrics_adapter.cpp
                             workload_config.cpp utils.cpp)
  if(NOT USE_TENT)
    target_sources(tebench_qos_metrics_test
                   PRIVATE ../tent/src/common/qos_metrics.cpp)
  endif()
  target_link_libraries(tebench_qos_metrics_test PRIVATE transfer_engine gtest
                                                         gtest_main)
  if(USE_TENT)
    target_link_libraries(tebench_qos_metrics_test PRIVATE tent_common)
  endif()
  target_include_directories(
    tebench_qos_metrics_test
    PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}"
            "${CMAKE_CURRENT_SOURCE_DIR}/../tent/include")
  add_test(NAME tebench_qos_metrics_test COMMAND tebench_qos_metrics_test)

  add_executable(tebench_target_metrics_test tests/target_metrics_test.cpp
                                             target_metrics.cpp utils.cpp)
  target_link_libraries(tebench_target_metrics_test PRIVATE transfer_engine
                                                            gtest gtest_main)
  if(USE_TENT)
    target_link_libraries(tebench_target_metrics_test PRIVATE tent_common)
  endif()
  target_include_directories(
    tebench_target_metrics_test
    PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}"
            "${CMAKE_CURRENT_SOURCE_DIR}/../tent/include")
  add_test(NAME tebench_target_metrics_test COMMAND tebench_target_metrics_test)

  add_executable(tebench_bench_runner_test tests/bench_runner_test.cpp
                                           bench_runner.cpp utils.cpp)
  target_link_libraries(tebench_bench_runner_test PRIVATE transfer_engine gtest
                                                          gtest_main)
  if(USE_TENT)
    target_link_libraries(tebench_bench_runner_test PRIVATE tent_common)
  endif()
  target_include_directories(
    tebench_bench_runner_test
    PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}"
            "${CMAKE_CURRENT_SOURCE_DIR}/../tent/include")
  add_test(NAME tebench_bench_runner_test COMMAND tebench_bench_runner_test)

  add_executable(tebench_stats_test tests/stats_test.cpp utils.cpp)
  target_link_libraries(tebench_stats_test PRIVATE transfer_engine gtest
                                                   gtest_main)
  if(USE_TENT)
    target_link_libraries(tebench_stats_test PRIVATE tent_common)
  endif()
  target_include_directories(
    tebench_stats_test PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}"
                               "${CMAKE_CURRENT_SOURCE_DIR}/../tent/include")
  add_test(NAME tebench_stats_test COMMAND tebench_stats_test)

  add_executable(tebench_split_output_test tests/split_output_test.cpp
                                           split_output.cpp)
  target_link_libraries(tebench_split_output_test PRIVATE gtest gtest_main)
  target_include_directories(tebench_split_output_test
                             PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}")
  add_test(NAME tebench_split_output_test COMMAND tebench_split_output_test)

  add_executable(
    tebench_bench_config_test tests/bench_config_test.cpp bench_config.cpp
                              workload_config.cpp utils.cpp)
  if(NOT USE_TENT)
    target_sources(tebench_bench_config_test
                   PRIVATE ../tent/src/common/qos_metrics.cpp)
  endif()
  target_link_libraries(tebench_bench_config_test PRIVATE transfer_engine gtest
                                                          gtest_main)
  if(USE_TENT)
    target_link_libraries(tebench_bench_config_test PRIVATE tent_common)
  endif()
  target_include_directories(
    tebench_bench_config_test
    PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}"
            "${CMAKE_CURRENT_SOURCE_DIR}/../tent/include")
  add_test(NAME tebench_bench_config_test COMMAND tebench_bench_config_test)

  add_test(
    NAME tebench_multinode_script_test
    COMMAND
      bash "${CMAKE_CURRENT_SOURCE_DIR}/tests/run_tebench_multinode_test.sh"
      "${CMAKE_CURRENT_SOURCE_DIR}/scripts/run_tebench_multinode.sh")
endif()
