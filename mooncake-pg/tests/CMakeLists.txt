if(NOT TARGET gtest_main)
  include(${CMAKE_CURRENT_SOURCE_DIR}/../../mooncake-common/FindGTest.cmake)
endif()

# Header-only host_ip resolve policy tests (no CUDA / mooncake_pg link).
add_executable(pg_host_ip_resolve_test pg_host_ip_resolve_test.cpp)
target_include_directories(
  pg_host_ip_resolve_test
  PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include
          ${CMAKE_CURRENT_SOURCE_DIR}/../../mooncake-transfer-engine/include)
target_compile_features(pg_host_ip_resolve_test PRIVATE cxx_std_20)
target_link_libraries(pg_host_ip_resolve_test PUBLIC gtest gtest_main)
add_test(NAME pg_host_ip_resolve_test COMMAND pg_host_ip_resolve_test)

# Header-only pg_utils tests (no CUDA / mooncake_pg link).
add_executable(pg_utils_test pg_utils_test.cpp)
target_include_directories(pg_utils_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
target_compile_features(pg_utils_test PRIVATE cxx_std_20)
target_link_libraries(pg_utils_test PUBLIC gtest gtest_main)
add_test(NAME pg_utils_test COMMAND pg_utils_test)

# Tree planning tests do not link the PG runtime or require a GPU.
add_executable(
  pg_tree_host_test
  tree_topology_test.cpp tree_layout_test.cpp
  ../src/device_comm/device_collective/algorithms/tree/tree_topology.cpp)
target_compile_features(pg_tree_host_test PRIVATE cxx_std_20)
target_include_directories(pg_tree_host_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
target_link_libraries(pg_tree_host_test PRIVATE gtest_main pthread)

if(TARGET yalantinglibs::yalantinglibs)
  target_link_libraries(pg_tree_host_test PRIVATE yalantinglibs::yalantinglibs)
else()
  # Standalone host tests need only the existing PGResult header dependency.
  # Reuse headers from the pinned yalantinglibs dependency of a Mooncake build.
  find_path(MOONCAKE_PG_YLT_INCLUDE_DIR ylt/util/expected.hpp)
  if(NOT MOONCAKE_PG_YLT_INCLUDE_DIR)
    message(FATAL_ERROR "Set MOONCAKE_PG_YLT_INCLUDE_DIR to the pinned "
                        "yalantinglibs include directory")
  endif()
  target_include_directories(pg_tree_host_test SYSTEM
                             PRIVATE ${MOONCAKE_PG_YLT_INCLUDE_DIR})
endif()

include(GoogleTest)
gtest_discover_tests(pg_tree_host_test)

# The memfd helpers use glog. Keep standalone planning tests available
# even on hosts without the logging library.
if(MOONCAKE_PG_HOST_TESTS_ONLY)
  include(${CMAKE_CURRENT_SOURCE_DIR}/../../mooncake-common/FindGLOG.cmake)
endif()
if(TARGET glog::glog)
  add_executable(pg_local_sync_test pg_local_sync_test.cpp
                                    ../src/collective_local_sync.cpp)
  target_compile_features(pg_local_sync_test PRIVATE cxx_std_20)
  target_include_directories(
    pg_local_sync_test
    PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include
            ${CMAKE_CURRENT_SOURCE_DIR}/../../mooncake-transfer-engine/include)
  target_link_libraries(pg_local_sync_test PRIVATE gtest_main glog::glog)
  if(TARGET yalantinglibs::yalantinglibs)
    target_link_libraries(pg_local_sync_test
                          PRIVATE yalantinglibs::yalantinglibs)
  else()
    target_include_directories(pg_local_sync_test SYSTEM
                               PRIVATE ${MOONCAKE_PG_YLT_INCLUDE_DIR})
  endif()
  add_test(NAME pg_local_sync_test COMMAND pg_local_sync_test)
endif()

if(NOT MOONCAKE_PG_HOST_TESTS_ONLY AND USE_CUDA)
  add_executable(pg_tree_runtime_host_test tree_coordinator_test.cpp
                                           gpu_stream_capture_test.cpp)
  target_compile_features(pg_tree_runtime_host_test PRIVATE cxx_std_20)
  target_include_directories(
    pg_tree_runtime_host_test
    PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include
            ${CMAKE_CURRENT_SOURCE_DIR}/../../mooncake-transfer-engine/include)
  target_link_libraries(
    pg_tree_runtime_host_test
    PRIVATE mooncake_pg gtest_main asio_shared yalantinglibs::yalantinglibs
            CUDA::cudart ${CMAKE_DL_LIBS})
  gtest_discover_tests(pg_tree_runtime_host_test)

  add_executable(pg_worker_test mooncake_worker_test.cpp)
  target_compile_features(pg_worker_test PRIVATE cxx_std_20)
  target_include_directories(
    pg_worker_test
    PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include
            ${CMAKE_CURRENT_SOURCE_DIR}/../../mooncake-transfer-engine/include
            ${CMAKE_CURRENT_BINARY_DIR}/../../mooncake-transfer-engine/include)
  target_link_libraries(
    pg_worker_test
    PRIVATE mooncake_pg
            gtest_main
            glog::glog
            asio_shared
            yalantinglibs::yalantinglibs
            CUDA::cudart
            ${CMAKE_DL_LIBS})
  gtest_discover_tests(pg_worker_test)

  add_executable(pg_reduce_kernel_test reduce_kernel_test.cpp)
  target_compile_features(pg_reduce_kernel_test PRIVATE cxx_std_20)
  target_include_directories(
    pg_reduce_kernel_test
    PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include
            ${CMAKE_CURRENT_SOURCE_DIR}/../../mooncake-transfer-engine/include)
  target_link_libraries(pg_reduce_kernel_test PRIVATE mooncake_pg_device
                                                      gtest_main CUDA::cudart)
  gtest_discover_tests(pg_reduce_kernel_test)
endif()

if(NOT MOONCAKE_PG_HOST_TESTS_ONLY AND USE_XPU)
  # Runs on an Intel GPU and skips without one.
  add_executable(pg_xpu_runtime_test pg_xpu_runtime_test.cpp)
  target_compile_options(pg_xpu_runtime_test PRIVATE -fsycl)
  target_link_options(pg_xpu_runtime_test PRIVATE -fsycl)
  target_compile_features(pg_xpu_runtime_test PRIVATE cxx_std_20)
  target_include_directories(
    pg_xpu_runtime_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include
                                ${CMAKE_CURRENT_SOURCE_DIR}/../src)
  target_link_libraries(
    pg_xpu_runtime_test PRIVATE mooncake_pg_device ${MOONCAKE_PG_ZE_LOADER}
                                gtest_main)
  add_test(NAME pg_xpu_runtime_test COMMAND pg_xpu_runtime_test)
endif()
