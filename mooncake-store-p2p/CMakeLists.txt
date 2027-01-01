if(NOT TARGET Mooncake::xxhash)
    mooncake_provide_xxhash()
endif()
if(STORE_USE_REDIS AND NOT TARGET Mooncake::hiredis)
    mooncake_provide_hiredis(REQUIRED)
endif()

if(NOT WITH_TE)
    include_directories("${PROJECT_SOURCE_DIR}/mooncake-transfer-engine/include")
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
    # With Go-based TE etcd, mooncake-integration installs this same wrapper.
    if(SKBUILD AND (NOT USE_ETCD OR USE_ETCD_LEGACY))
        install(FILES "${ETCD_WRAPPER_INCLUDE}/libetcd_wrapper.so"
                DESTINATION mooncake COMPONENT python)
    endif()
endif()

set(P2P_CONFIG_SAMPLES
    conf/data_manager.json
    conf/data_manager_full_example.json
    conf/p2p_master.json
    conf/p2p_master.yaml
    conf/p2p_runtime_config.json)
install(FILES ${P2P_CONFIG_SAMPLES} DESTINATION share/mooncake/p2p/conf)

add_subdirectory(src)

# Match mooncake-integration, which is configured in a later sibling directory.
set(Python_EXECUTABLE "${Python3_EXECUTABLE}")
find_package(
    Python
    COMPONENTS Interpreter Development.Module
    OPTIONAL_COMPONENTS Development.SABIModule
    REQUIRED)
execute_process(
    COMMAND "${Python_EXECUTABLE}" -m nanobind --cmake_dir
    OUTPUT_VARIABLE _nanobind_dir
    OUTPUT_STRIP_TRAILING_WHITESPACE ERROR_QUIET)
find_package(nanobind CONFIG QUIET HINTS "${_nanobind_dir}")
if(NOT nanobind_FOUND)
    include(FetchContent)
    FetchContent_Declare(
        nanobind
        GIT_REPOSITORY https://github.com/wjakob/nanobind.git
        GIT_TAG v3.0.1
        GIT_SHALLOW TRUE)
    FetchContent_MakeAvailable(nanobind)
endif()
if(SKBUILD_SABI_COMPONENT)
    if(SKBUILD_SABI_VERSION VERSION_LESS 3.12)
        message(
            FATAL_ERROR
                "Mooncake's nanobind extensions require CPython 3.12 or newer for abi3"
        )
    endif()
    if(NOT TARGET Python::SABIModule)
        message(
            FATAL_ERROR
                "Building an abi3 wheel requires Python Development.SABIModule")
    endif()
    set(MOONCAKE_NANOBIND_ABI STABLE_ABI)
endif()

nanobind_add_module(store_p2p ${MOONCAKE_NANOBIND_ABI} python/p2p_store_py.cpp)
set_target_properties(
    store_p2p PROPERTIES OUTPUT_NAME "_store_p2p"
                         INSTALL_RPATH "$ORIGIN")
if(COMMAND mooncake_set_heavy_compile_target)
    mooncake_set_heavy_compile_target(store_p2p)
endif()
target_include_directories(store_p2p PRIVATE
    "${CMAKE_CURRENT_SOURCE_DIR}/../mooncake-integration")
target_link_libraries(
    store_p2p PRIVATE mooncake_store_p2p JsonCpp::JsonCpp
                      $<$<PLATFORM_ID:Linux>:numa>)

install(TARGETS store_p2p LIBRARY DESTINATION mooncake COMPONENT python)
install(FILES ${P2P_CONFIG_SAMPLES} DESTINATION mooncake/store/p2p/conf
        COMPONENT python EXCLUDE_FROM_ALL)

add_custom_target(build_store_p2p)
add_dependencies(build_store_p2p mooncake_store_p2p mooncake_p2p_master
                 mooncake_p2p_client store_p2p)

if(BUILD_UNIT_TESTS)
    add_subdirectory(tests)
endif()

if(BUILD_BENCHMARK)
    add_subdirectory(benchmarks)
endif()
