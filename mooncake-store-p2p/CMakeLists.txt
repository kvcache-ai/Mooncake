if(NOT TARGET transfer_engine)
    message(FATAL_ERROR "WITH_STORE_P2P=ON requires WITH_TE=ON")
endif()

# TODO(v6 S2-08): Migrate the P0 pybind11 binding to nanobind's Stable ABI.
# U0 (8cd2bd5b4, #5664) supports abi3 wheels, while P still uses the
# version-specific CPython ABI. Remove this guard after ABI auditing and
# cross-version import and read/write validation of the same P2P wheel.
if(SKBUILD_SABI_COMPONENT)
    message(FATAL_ERROR "WITH_STORE_P2P=ON requires a CPython-specific wheel")
endif()

set(MOONCAKE_STORE_P2P_INCLUDE_DIR "${CMAKE_CURRENT_SOURCE_DIR}/include")
set(MOONCAKE_STORE_P2P_GENERATED_INCLUDE_DIR "${CMAKE_CURRENT_BINARY_DIR}/include")
# Match the RPC protocol version of the legacy P2P build.
set(MOONCAKE_STORE_VERSION 2.0.0)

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

configure_file(include/common/version.h.in include/version.h @ONLY)

if(STORE_USE_ETCD)
    set(ETCD_WRAPPER_INCLUDE "${CMAKE_BINARY_DIR}/mooncake-common/etcd")
    # The Go library has no ELF SONAME. Link by name for a relocatable install.
    add_library(mooncake_store_p2p_etcd_wrapper SHARED IMPORTED)
    set_target_properties(
        mooncake_store_p2p_etcd_wrapper
        PROPERTIES IMPORTED_LOCATION "${ETCD_WRAPPER_INCLUDE}/libetcd_wrapper.so"
                   IMPORTED_NO_SONAME TRUE)
    set(ETCD_WRAPPER_LIB mooncake_store_p2p_etcd_wrapper)
endif()

add_subdirectory(src)

pybind11_add_module(store_p2p python/p2p_store_py.cpp)
set_target_properties(
    store_p2p PROPERTIES OUTPUT_NAME "_store_p2p"
                         INSTALL_RPATH "$ORIGIN")
target_link_libraries(
    store_p2p PRIVATE mooncake_store_p2p JsonCpp::JsonCpp
                      $<$<PLATFORM_ID:Linux>:numa>)

install(TARGETS store_p2p LIBRARY DESTINATION mooncake COMPONENT python)

add_custom_target(build_store_p2p)
add_dependencies(build_store_p2p mooncake_store_p2p mooncake_p2p_master
                 mooncake_p2p_client store_p2p)

if(BUILD_UNIT_TESTS)
    add_subdirectory(tests)
endif()

if(BUILD_BENCHMARK)
    add_subdirectory(benchmarks)
endif()
