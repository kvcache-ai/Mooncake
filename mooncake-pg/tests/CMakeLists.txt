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

if(NOT MOONCAKE_PG_HOST_TESTS_ONLY AND USE_CUDA)
  add_executable(pg_runtime_host_test group_resolution_test.cpp
                                      gpu_stream_capture_test.cpp)
  target_compile_features(pg_runtime_host_test PRIVATE cxx_std_20)
  target_include_directories(
    pg_runtime_host_test
    PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include
            ${CMAKE_CURRENT_SOURCE_DIR}/../../mooncake-transfer-engine/include)
  target_link_libraries(
    pg_runtime_host_test
    PRIVATE mooncake_pg gtest_main asio_shared yalantinglibs::yalantinglibs
            CUDA::cudart CUDA::cuda_driver)
  gtest_discover_tests(pg_runtime_host_test)
endif()

# The selector links glog. Keep the other standalone host tests available
# when the logging library is absent.
if(NOT TARGET glog::glog)
  include(${CMAKE_CURRENT_SOURCE_DIR}/../../mooncake-common/FindGLOG.cmake)
endif()
if(TARGET glog::glog)
  add_executable(
    pg_recursive_doubling_selection_test
    recursive_doubling_selection_test.cpp
    ../src/control_plane/collective_selection.cpp)
  target_compile_features(pg_recursive_doubling_selection_test
                          PRIVATE cxx_std_20)
  target_include_directories(pg_recursive_doubling_selection_test
                             PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
  target_link_libraries(pg_recursive_doubling_selection_test PRIVATE gtest_main
                                                                     glog::glog)
  if(TARGET yalantinglibs::yalantinglibs)
    target_link_libraries(pg_recursive_doubling_selection_test
                          PRIVATE yalantinglibs::yalantinglibs)
  else()
    target_include_directories(pg_recursive_doubling_selection_test SYSTEM
                               PRIVATE ${MOONCAKE_PG_YLT_INCLUDE_DIR})
  endif()
  gtest_discover_tests(pg_recursive_doubling_selection_test)
  if(MOONCAKE_PG_HOST_TESTS_ONLY)
    # Exercise the real coordinator and agent state machines without CUDA.
    add_executable(
      pg_view_update_host_test
      group_resolution_test.cpp ../src/control_plane/agent.cpp
      ../src/control_plane/coordinator.cpp
      ../src/control_plane/collective_selection.cpp)
    target_compile_features(pg_view_update_host_test PRIVATE cxx_std_20)
    target_include_directories(pg_view_update_host_test
                               PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
    target_link_libraries(pg_view_update_host_test PRIVATE gtest_main
                                                           glog::glog pthread)
    if(TARGET yalantinglibs::yalantinglibs)
      target_link_libraries(pg_view_update_host_test
                            PRIVATE yalantinglibs::yalantinglibs)
    else()
      target_include_directories(
        pg_view_update_host_test SYSTEM
        PRIVATE ${MOONCAKE_PG_YLT_INCLUDE_DIR}
                ${MOONCAKE_PG_YLT_INCLUDE_DIR}/ylt/thirdparty)
    endif()
    gtest_discover_tests(pg_view_update_host_test)
  endif()
else()
  message(
    STATUS "glog unavailable; skipping recursive-doubling selection tests")
endif()

add_executable(pg_recursive_doubling_schedule_test
               recursive_doubling_schedule_test.cpp)
target_include_directories(pg_recursive_doubling_schedule_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
target_compile_features(pg_recursive_doubling_schedule_test PRIVATE cxx_std_20)
target_link_libraries(pg_recursive_doubling_schedule_test PRIVATE gtest_main)
gtest_discover_tests(pg_recursive_doubling_schedule_test)
