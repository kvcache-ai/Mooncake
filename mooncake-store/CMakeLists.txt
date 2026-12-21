project(MooncakeStore VERSION 2.0.0)

set(MOONCAKE_STORE_INCLUDE_ROOT "${CMAKE_CURRENT_SOURCE_DIR}/include")

# Extract version components for C++ usage
set(MOONCAKE_STORE_VERSION ${PROJECT_VERSION})

# Read display version from mooncake-wheel/pyproject.toml
set(PYPROJECT_TOML_PATH "${CMAKE_CURRENT_SOURCE_DIR}/../mooncake-wheel/pyproject.toml")
if(EXISTS "${PYPROJECT_TOML_PATH}")
    file(READ "${PYPROJECT_TOML_PATH}" PYPROJECT_CONTENT)
    string(REGEX MATCH "version = \"([^\"]+)\"" _ "${PYPROJECT_CONTENT}")
    set(MOONCAKE_DISPLAY_VERSION_BASE "${CMAKE_MATCH_1}")
endif()
if(NOT MOONCAKE_DISPLAY_VERSION_BASE)
    message(WARNING "Could not read display version from ${PYPROJECT_TOML_PATH}; falling back to MOONCAKE_STORE_VERSION")
    set(MOONCAKE_DISPLAY_VERSION_BASE "${MOONCAKE_STORE_VERSION}")
endif()

# Get short git commit hash for display
find_package(Git QUIET)
if(GIT_FOUND)
    execute_process(
        COMMAND ${GIT_EXECUTABLE} rev-parse --short HEAD
        WORKING_DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR}
        OUTPUT_VARIABLE GIT_SHORT_HASH
        OUTPUT_STRIP_TRAILING_WHITESPACE
        ERROR_QUIET
    )
endif()
if(NOT GIT_SHORT_HASH)
    set(GIT_SHORT_HASH "unknown")
endif()
set(MOONCAKE_DISPLAY_VERSION "${MOONCAKE_DISPLAY_VERSION_BASE} (git: ${GIT_SHORT_HASH})")

configure_file(include/version.h.in include/version.h @ONLY)

if (STORE_USE_ETCD)
    set(ETCD_WRAPPER_INCLUDE ${CMAKE_CURRENT_BINARY_DIR}/../mooncake-common/etcd/)
    set(ETCD_WRAPPER_LIB ${CMAKE_CURRENT_BINARY_DIR}/../mooncake-common/etcd/libetcd_wrapper.so)
endif()

if (STORE_USE_K8S_LEASE)
    set(K8S_LEASE_WRAPPER_INCLUDE ${CMAKE_CURRENT_BINARY_DIR}/../mooncake-common/k8s-lease/)
    set(K8S_LEASE_WRAPPER_LIB ${CMAKE_CURRENT_BINARY_DIR}/../mooncake-common/k8s-lease/libk8s_lease_wrapper.so)
endif()

if(TARGET Mooncake::liburing)
  message(STATUS "io_uring: Enabled for mooncake_store")
else()
  message(STATUS "io_uring: Disabled (liburing not found)")
endif()

if(STORE_USE_REDIS)
  message(STATUS "Redis HA backend: Enabled")
endif()

if (NOT STORE_USE_ETCD AND NOT STORE_USE_REDIS AND NOT STORE_USE_K8S_LEASE)
    message(STATUS "Store HA backends are disabled")
endif()

# jemalloc replaces the process allocator, so it is linked into the executables
# rather than into libmooncake_store, which is also consumed by the Python
# extension and must not force an allocator on its host process.
#
# The results are copied into ALLOCATOR_* rather than used through the
# JEMALLOC_* names directly: pkg_check_modules writes those into the CMake
# cache, so a build directory reconfigured back to STORE_USE_JEMALLOC=OFF would
# keep linking the allocator while the compile definition is gone, leaving the
# binary running on jemalloc but reporting mooncake_jemalloc_enabled 0. These
# four are plain variables, so clearing them here takes effect every configure.
set(ALLOCATOR_DEFS)
set(ALLOCATOR_INCS)
set(ALLOCATOR_LIB_DIRS)
set(ALLOCATOR_LIBS)
if(STORE_USE_JEMALLOC)
  find_package(PkgConfig REQUIRED)
  pkg_check_modules(JEMALLOC REQUIRED jemalloc)
  set(ALLOCATOR_DEFS STORE_USE_JEMALLOC)
  set(ALLOCATOR_INCS ${JEMALLOC_INCLUDE_DIRS})
  set(ALLOCATOR_LIB_DIRS ${JEMALLOC_LIBRARY_DIRS})
  set(ALLOCATOR_LIBS ${JEMALLOC_STATIC_LIBRARIES})
endif()

# Add subdirectories
add_subdirectory(src)

if (STORE_USE_ETCD)
    add_subdirectory(tools)
endif()

# Test-only private access support, also used by the eviction benchmark. Never
# link this library into the production master service.
if(BUILD_UNIT_TESTS OR BUILD_BENCHMARK)
  add_library(master_service_test_peer STATIC
              tests/master_service/master_service_test_peer.cpp)
  target_include_directories(master_service_test_peer
                             PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/tests)
  target_link_libraries(master_service_test_peer PUBLIC mooncake_store)
endif()

if (BUILD_UNIT_TESTS)
    add_subdirectory(tests)
endif()

if (BUILD_BENCHMARK)
    add_subdirectory(benchmarks)
endif()
