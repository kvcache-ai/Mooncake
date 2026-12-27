# Build entry points own these targets and call each provider at most once.
# Consumer directories only link the resulting Mooncake::* targets.

function(mooncake_provide_zstd)
  find_path(MOONCAKE_ZSTD_INCLUDE_DIR zstd.h)
  find_library(MOONCAKE_ZSTD_LIBRARY zstd)
  if(NOT MOONCAKE_ZSTD_INCLUDE_DIR OR NOT MOONCAKE_ZSTD_LIBRARY)
    message(FATAL_ERROR "zstd development files not found")
  endif()
  add_library(Mooncake::zstd UNKNOWN IMPORTED)
  set_target_properties(
    Mooncake::zstd
    PROPERTIES IMPORTED_LOCATION "${MOONCAKE_ZSTD_LIBRARY}"
               INTERFACE_INCLUDE_DIRECTORIES "${MOONCAKE_ZSTD_INCLUDE_DIR}")
endfunction()

function(mooncake_provide_cli11)
  find_path(MOONCAKE_CLI11_INCLUDE_DIR CLI/CLI.hpp)
  if(NOT MOONCAKE_CLI11_INCLUDE_DIR)
    message(FATAL_ERROR "CLI11 development files not found (libcli11-dev)")
  endif()
  add_library(Mooncake::cli11 INTERFACE IMPORTED)
  set_target_properties(
    Mooncake::cli11 PROPERTIES INTERFACE_INCLUDE_DIRECTORIES
                               "${MOONCAKE_CLI11_INCLUDE_DIR}")
endfunction()

function(mooncake_provide_xxhash)
  find_path(MOONCAKE_XXHASH_INCLUDE_DIR xxhash.h)
  find_library(MOONCAKE_XXHASH_LIBRARY NAMES xxhash libxxhash)
  if(NOT MOONCAKE_XXHASH_INCLUDE_DIR OR NOT MOONCAKE_XXHASH_LIBRARY)
    message(FATAL_ERROR "xxHash development files not found")
  endif()
  add_library(Mooncake::xxhash UNKNOWN IMPORTED)
  set_target_properties(
    Mooncake::xxhash
    PROPERTIES IMPORTED_LOCATION "${MOONCAKE_XXHASH_LIBRARY}"
               INTERFACE_INCLUDE_DIRECTORIES "${MOONCAKE_XXHASH_INCLUDE_DIR}")
endfunction()

function(mooncake_provide_liburing)
  find_path(MOONCAKE_LIBURING_INCLUDE_DIR liburing.h)
  find_library(MOONCAKE_LIBURING_LIBRARY uring)
  if(MOONCAKE_LIBURING_INCLUDE_DIR AND MOONCAKE_LIBURING_LIBRARY)
    add_library(Mooncake::liburing UNKNOWN IMPORTED)
    set_target_properties(
      Mooncake::liburing
      PROPERTIES IMPORTED_LOCATION "${MOONCAKE_LIBURING_LIBRARY}"
                 INTERFACE_INCLUDE_DIRECTORIES
                 "${MOONCAKE_LIBURING_INCLUDE_DIR}")
  endif()
endfunction()

function(mooncake_provide_libzmq)
  find_path(MOONCAKE_LIBZMQ_INCLUDE_DIR zmq.h)
  find_library(MOONCAKE_LIBZMQ_LIBRARY NAMES zmq libzmq)
  if(NOT MOONCAKE_LIBZMQ_INCLUDE_DIR OR NOT MOONCAKE_LIBZMQ_LIBRARY)
    message(FATAL_ERROR "libzmq development files not found")
  endif()
  add_library(Mooncake::libzmq UNKNOWN IMPORTED)
  set_target_properties(
    Mooncake::libzmq
    PROPERTIES IMPORTED_LOCATION "${MOONCAKE_LIBZMQ_LIBRARY}"
               INTERFACE_INCLUDE_DIRECTORIES "${MOONCAKE_LIBZMQ_INCLUDE_DIR}")
endfunction()

function(mooncake_provide_hiredis)
  cmake_parse_arguments(ARG "REQUIRED" "" "" ${ARGN})
  find_path(MOONCAKE_HIREDIS_INCLUDE_DIR hiredis/hiredis.h)
  find_library(MOONCAKE_HIREDIS_LIBRARY hiredis)
  if(ARG_REQUIRED)
    if(NOT MOONCAKE_HIREDIS_INCLUDE_DIR OR NOT MOONCAKE_HIREDIS_LIBRARY)
      message(FATAL_ERROR "hiredis development files not found")
    endif()
  endif()

  if(MOONCAKE_HIREDIS_INCLUDE_DIR AND MOONCAKE_HIREDIS_LIBRARY)
    add_library(Mooncake::hiredis UNKNOWN IMPORTED)
    set_target_properties(
      Mooncake::hiredis
      PROPERTIES IMPORTED_LOCATION "${MOONCAKE_HIREDIS_LIBRARY}"
                 INTERFACE_INCLUDE_DIRECTORIES
                 "${MOONCAKE_HIREDIS_INCLUDE_DIR}")
  endif()
endfunction()

# A dependency may pass GH_MIRROR straight through to another FetchContent URL.
function(_mooncake_first_mirror)
  string(REGEX REPLACE ",.*" "" _mirror "${GH_MIRROR}")
  string(STRIP "${_mirror}" _mirror)
  if(_mirror AND NOT _mirror MATCHES "/$")
    string(APPEND _mirror "/")
  endif()
  set(GH_MIRROR
      "${_mirror}"
      PARENT_SCOPE)
endfunction()

# Docker prefetches each pinned archive in a separate layer.
function(_mooncake_download archive sha256 url)
  set(_urls "${url}")
  if(GH_MIRROR)
    list(PREPEND _urls "${GH_MIRROR}${url}")
  endif()
  foreach(_url IN LISTS _urls)
    file(
      DOWNLOAD "${_url}" "${archive}"
      STATUS _status
      TLS_VERIFY ON
      INACTIVITY_TIMEOUT 60
      TIMEOUT 600)
    list(GET _status 0 _code)
    if(_code EQUAL 0)
      file(SHA256 "${archive}" _actual)
      if(_actual STREQUAL sha256)
        return()
      endif()
      set(_status "SHA256 mismatch: expected ${sha256}, got ${_actual}")
    endif()
    file(REMOVE "${archive}")
  endforeach()
  message(
    FATAL_ERROR "Failed to download verified archive: ${url} (${_status})")
endfunction()

function(mooncake_provide_boost)
  if(TARGET Mooncake::boost)
    return()
  endif()

  include(FetchContent)
  cmake_policy(PUSH)
  if(POLICY CMP0135)
    cmake_policy(SET CMP0135 NEW)
  endif()

  set(_boost_version "1.92.0")
  set(_boost_sha256
      "ea7b982002cc9dfbe59b0b217b206f470dc75f3de0bb2973d844118934d82411")
  set(_boost_url
      "https://github.com/boostorg/boost/releases/download/boost-${_boost_version}/boost-${_boost_version}-b2-nodocs.tar.xz"
  )
  _mooncake_first_mirror()
  if(CMAKE_SCRIPT_MODE_FILE)
    _mooncake_download("${BOOST_ARCHIVE}" "${_boost_sha256}" "${_boost_url}")
    cmake_policy(POP)
    return()
  endif()

  set(_boost_urls "${_boost_url}")
  if(GH_MIRROR)
    list(PREPEND _boost_urls "${GH_MIRROR}${_boost_url}")
  endif()
  if(BOOST_ARCHIVE)
    set(_boost_urls "${BOOST_ARCHIVE}")
  endif()

  if(CMAKE_VERSION VERSION_GREATER_EQUAL "3.18")
    FetchContent_Declare(
      boost_headers
      URL ${_boost_urls}
      URL_HASH SHA256=${_boost_sha256}
      SOURCE_SUBDIR boost)
    FetchContent_MakeAvailable(boost_headers)
  else()
    FetchContent_Declare(
      boost_headers
      URL ${_boost_urls}
      URL_HASH SHA256=${_boost_sha256})
    FetchContent_GetProperties(boost_headers)
    if(NOT boost_headers_POPULATED)
      FetchContent_Populate(boost_headers)
    endif()
  endif()
  cmake_policy(POP)

  FetchContent_GetProperties(boost_headers)
  message(
    STATUS
      "Boost headers: using pinned Boost ${_boost_version} (${boost_headers_SOURCE_DIR})"
  )

  add_library(Mooncake::boost INTERFACE IMPORTED)
  set_target_properties(
    Mooncake::boost
    PROPERTIES INTERFACE_INCLUDE_DIRECTORIES "${boost_headers_SOURCE_DIR}"
               INTERFACE_SYSTEM_INCLUDE_DIRECTORIES
               "${boost_headers_SOURCE_DIR}")
endfunction()

function(mooncake_provide_brpc_fast)
  _mooncake_first_mirror()
  set(_fast_commit a735942eb89036144b3d4b983d8d31c514ac987a)
  set(_fast_url
      "https://github.com/Aionw/brpc-fast/archive/${_fast_commit}.tar.gz")
  set(_fast_sha256
      "6a658f29f0128ba646e6f95e87fd2bca8570ac30ed6a3da033d26c41ff0525eb")
  set(_brpc_url
      "https://github.com/apache/brpc/archive/refs/tags/1.18.0.tar.gz")
  set(_brpc_sha256
      "763795b13309e353642105fe8b55583ebf5a19a0e3b398a5fb4f9268c728cafc")
  if(CMAKE_SCRIPT_MODE_FILE)
    if(BRPC_FAST_ARCHIVE)
      _mooncake_download("${BRPC_FAST_ARCHIVE}" "${_fast_sha256}"
                         "${_fast_url}")
    endif()
    if(BRPC_ARCHIVE)
      _mooncake_download("${BRPC_ARCHIVE}" "${_brpc_sha256}" "${_brpc_url}")
    endif()
    return()
  endif()

  # CONFIG brings in transitive Abseil targets on Protobuf 22+. bRPC also
  # expects FindProtobuf's legacy variables, including the singular include dir.
  set(protobuf_MODULE_COMPATIBLE ON)
  find_package(Protobuf CONFIG QUIET)
  if(Protobuf_FOUND)
    set(Protobuf_INCLUDE_DIR "${Protobuf_INCLUDE_DIRS}")
    set(PROTOBUF_INCLUDE_DIR "${Protobuf_INCLUDE_DIR}")
  else()
    find_package(Protobuf REQUIRED)
  endif()
  if(NOT Protobuf_PROTOC_EXECUTABLE OR Protobuf_VERSION VERSION_LESS "3.12")
    message(FATAL_ERROR "brpc-fast requires Protobuf and protoc 3.12 or newer")
  endif()
  # brpc_fast_generate runs from sibling directories and checks the version
  # to decide whether protoc needs --experimental_allow_proto3_optional.
  set(Protobuf_VERSION
      "${Protobuf_VERSION}"
      PARENT_SCOPE)

  if(APPLE)
    # Resolve Homebrew's native prefix before bRPC defaults to /usr/local.
    find_package(OpenSSL REQUIRED)
  endif()
  set(BRPC_FAST_BUILD_TESTS OFF)
  set(BRPC_FAST_BUILD_BENCHMARK OFF)
  set(BRPC_FAST_ENABLE_ASAN "${ENABLE_ASAN}")
  set(BRPC_FAST_ENABLE_DEBUG_SYMBOLS "${ENABLE_DEBUG_SYMBOLS}")

  include(FetchContent)
  cmake_policy(PUSH)
  if(POLICY CMP0135)
    cmake_policy(SET CMP0135 NEW)
  endif()
  set(_exclude)
  if(CMAKE_VERSION VERSION_GREATER_EQUAL "3.28")
    set(_exclude EXCLUDE_FROM_ALL)
  endif()
  if(BRPC_FAST_ARCHIVE)
    set(_fast_url "${BRPC_FAST_ARCHIVE}")
  elseif(GH_MIRROR)
    list(PREPEND _fast_url "${GH_MIRROR}${_fast_url}")
  endif()
  FetchContent_Declare(
    brpc_fast
    URL ${_fast_url}
    URL_HASH SHA256=${_fast_sha256}
    ${_exclude})
  if(BRPC_ARCHIVE
     OR GH_MIRROR
     OR NOT _exclude)
    # The patch lives in brpc-fast. Populate it before FindBRPC declares
    # its network URL, since FetchContent honors the first declaration.
    cmake_policy(PUSH)
    if(POLICY CMP0169)
      cmake_policy(SET CMP0169 OLD)
    endif()
    FetchContent_Populate(brpc_fast)
    cmake_policy(POP)
    if(BRPC_ARCHIVE OR GH_MIRROR)
      if(BRPC_ARCHIVE)
        set(_brpc_url "${BRPC_ARCHIVE}")
      else()
        # FindBRPC would otherwise retry only the mirror for the nested fetch.
        list(PREPEND _brpc_url "${GH_MIRROR}${_brpc_url}")
      endif()
      find_program(BRPC_FAST_GIT_EXECUTABLE git REQUIRED)
      FetchContent_Declare(
        brpc
        URL ${_brpc_url}
        URL_HASH SHA256=${_brpc_sha256}
        PATCH_COMMAND
          ${CMAKE_COMMAND} -E env
          "GIT_CEILING_DIRECTORIES=${FETCHCONTENT_BASE_DIR}"
          ${BRPC_FAST_GIT_EXECUTABLE} apply --whitespace=nowarn
          "${brpc_fast_SOURCE_DIR}/patches/brpc-without-leveldb.patch"
          ${_exclude})
    endif()
    add_subdirectory("${brpc_fast_SOURCE_DIR}" "${brpc_fast_BINARY_DIR}"
                     EXCLUDE_FROM_ALL)
  else()
    FetchContent_MakeAvailable(brpc_fast)
  endif()
  cmake_policy(POP)
  get_target_property(_includes brpc_fast INTERFACE_INCLUDE_DIRECTORIES)
  set_property(TARGET brpc_fast PROPERTY INTERFACE_SYSTEM_INCLUDE_DIRECTORIES
                                         "${_includes}")
endfunction()

if(CMAKE_SCRIPT_MODE_FILE)
  if(BOOST_ARCHIVE)
    mooncake_provide_boost()
  endif()
  if(BRPC_FAST_ARCHIVE OR BRPC_ARCHIVE)
    mooncake_provide_brpc_fast()
  endif()
endif()
