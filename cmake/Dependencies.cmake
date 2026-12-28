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

function(_mooncake_build_gh_urls url out_var)
  set(_urls "${url}")
  if(GH_MIRROR)
    string(REPLACE "," ";" _gh_mirrors "${GH_MIRROR}")
    list(GET _gh_mirrors 0 _first_mirror)
    string(STRIP "${_first_mirror}" _first_mirror)
    if(_first_mirror)
      if(NOT _first_mirror MATCHES "/$")
        set(_first_mirror "${_first_mirror}/")
      endif()
      set(_urls "${_first_mirror}${url}" "${url}")
    endif()
  endif()
  set(${out_var}
      "${_urls}"
      PARENT_SCOPE)
endfunction()

function(_mooncake_prefetch_archive archive_path expected_sha256 label)
  set(_urls ${ARGN})
  set(_downloaded FALSE)
  foreach(_download_url IN LISTS _urls)
    file(
      DOWNLOAD "${_download_url}" "${archive_path}"
      STATUS _download_status
      TLS_VERIFY ON
      INACTIVITY_TIMEOUT 60
      TIMEOUT 600)
    list(GET _download_status 0 _download_code)
    if(_download_code EQUAL 0)
      file(SHA256 "${archive_path}" _actual_sha256)
      if(_actual_sha256 STREQUAL expected_sha256)
        set(_downloaded TRUE)
        break()
      endif()
    endif()
    file(REMOVE "${archive_path}")
  endforeach()
  if(NOT _downloaded)
    message(FATAL_ERROR "Failed to download the pinned ${label} archive")
  endif()
endfunction()

function(mooncake_provide_protobuf)
  if(NOT CMAKE_SCRIPT_MODE_FILE
     AND TARGET Mooncake::protobuf
     AND MOONCAKE_PROTOC_EXECUTABLE)
    return()
  endif()

  set(_protobuf_min_version "3.15")
  # Protobuf 3.21.12 (release v21.12) is the last pure-C++ release without an
  # Abseil dependency while natively supporting proto3 optional fields.
  set(_protobuf_tag "v21.12")
  set(_protobuf_version "3.21.12")
  set(_protobuf_sha256
      "4eab9b524aa5913c6fffb20b2a8abf5ef7f95a80bc0701f3a6dbb4c607f73460")
  set(_protobuf_url
      "https://github.com/protocolbuffers/protobuf/releases/download/${_protobuf_tag}/protobuf-cpp-${_protobuf_version}.tar.gz"
  )
  _mooncake_build_gh_urls("${_protobuf_url}" _protobuf_urls)

  # Docker uses script mode to prefetch the same pinned, verified archive.
  if(CMAKE_SCRIPT_MODE_FILE)
    _mooncake_prefetch_archive("${PROTOBUF_ARCHIVE}" "${_protobuf_sha256}"
                               "Protobuf" ${_protobuf_urls})
    return()
  endif()

  # Reuse system Protobuf when it meets the >= 3.15 floor (e.g., Ubuntu 24.04,
  # modern distros) unless PROTOBUF_ARCHIVE explicitly pins the bundled source.
  # Do not pass a version argument to find_package(protobuf CONFIG) because
  # Protobuf Config packages enforce SameMajorVersion and would reject 4.x/5.x/
  # 6.x/7.x when asked for 3.15.
  if(NOT PROTOBUF_ARCHIVE)
    find_package(protobuf CONFIG QUIET)
    if(TARGET protobuf::libprotobuf
       AND protobuf_VERSION
       AND NOT protobuf_VERSION VERSION_LESS "${_protobuf_min_version}")
      if(TARGET protobuf::protoc)
        set(_mooncake_protoc protobuf::protoc)
      else()
        find_program(_mooncake_protoc NAMES protoc)
      endif()
      if(_mooncake_protoc)
        add_library(Mooncake::protobuf INTERFACE IMPORTED)
        set_target_properties(
          Mooncake::protobuf PROPERTIES INTERFACE_LINK_LIBRARIES
                                        protobuf::libprotobuf)
        set(MOONCAKE_PROTOC_EXECUTABLE
            "${_mooncake_protoc}"
            CACHE INTERNAL "Protobuf compiler command or CMake target")
        message(
          STATUS "Protobuf: using system Config package (${protobuf_VERSION})")
        return()
      endif()
    endif()

    find_package(Protobuf QUIET)
    if(Protobuf_FOUND
       AND Protobuf_VERSION
       AND NOT Protobuf_VERSION VERSION_LESS "${_protobuf_min_version}")
      if(TARGET Protobuf::protoc)
        set(_mooncake_protoc Protobuf::protoc)
      elseif(Protobuf_PROTOC_EXECUTABLE)
        set(_mooncake_protoc "${Protobuf_PROTOC_EXECUTABLE}")
      else()
        find_program(_mooncake_protoc NAMES protoc)
      endif()
      if(_mooncake_protoc)
        add_library(Mooncake::protobuf INTERFACE IMPORTED)
        if(TARGET Protobuf::libprotobuf)
          set_target_properties(
            Mooncake::protobuf PROPERTIES INTERFACE_LINK_LIBRARIES
                                          Protobuf::libprotobuf)
        else()
          set_target_properties(
            Mooncake::protobuf
            PROPERTIES INTERFACE_LINK_LIBRARIES "${Protobuf_LIBRARIES}"
                       INTERFACE_INCLUDE_DIRECTORIES "${Protobuf_INCLUDE_DIRS}")
        endif()
        set(MOONCAKE_PROTOC_EXECUTABLE
            "${_mooncake_protoc}"
            CACHE INTERNAL "Protobuf compiler command or CMake target")
        message(
          STATUS "Protobuf: using system FindProtobuf (${Protobuf_VERSION})")
        return()
      endif()
    endif()
  endif()

  # System Protobuf is missing or older than 3.15 (e.g., RHEL/Alma 8's 3.5.0
  # in manylinux wheel builders or Ubuntu 22.04's 3.12.4): build pinned 3.21.12
  # statically with hidden visibility so bundled symbols stay private to Store.
  include(FetchContent)
  cmake_policy(PUSH)
  if(POLICY CMP0135)
    cmake_policy(SET CMP0135 NEW)
  endif()

  if(PROTOBUF_ARCHIVE)
    set(_protobuf_urls "${PROTOBUF_ARCHIVE}")
  endif()

  set(protobuf_BUILD_TESTS
      OFF
      CACHE BOOL "" FORCE)
  set(protobuf_BUILD_CONFORMANCE
      OFF
      CACHE BOOL "" FORCE)
  set(protobuf_BUILD_EXAMPLES
      OFF
      CACHE BOOL "" FORCE)
  set(protobuf_BUILD_SHARED_LIBS
      OFF
      CACHE BOOL "" FORCE)
  set(protobuf_INSTALL
      OFF
      CACHE BOOL "" FORCE)
  set(protobuf_WITH_ZLIB
      OFF
      CACHE BOOL "" FORCE)
  set(protobuf_BUILD_PROTOC_BINARIES
      ON
      CACHE BOOL "" FORCE)

  set(_saved_pic "${CMAKE_POSITION_INDEPENDENT_CODE}")
  set(CMAKE_POSITION_INDEPENDENT_CODE ON)
  FetchContent_Declare(
    protobuf
    URL ${_protobuf_urls}
    URL_HASH SHA256=${_protobuf_sha256})
  FetchContent_MakeAvailable(protobuf)
  set(CMAKE_POSITION_INDEPENDENT_CODE "${_saved_pic}")
  cmake_policy(POP)

  foreach(_pb_lib IN ITEMS libprotobuf libprotobuf-lite libprotoc)
    if(TARGET ${_pb_lib})
      set_target_properties(
        ${_pb_lib}
        PROPERTIES POSITION_INDEPENDENT_CODE ON
                   CXX_VISIBILITY_PRESET hidden
                   VISIBILITY_INLINES_HIDDEN ON)
    endif()
  endforeach()

  add_library(Mooncake::protobuf INTERFACE IMPORTED)
  set_target_properties(Mooncake::protobuf PROPERTIES INTERFACE_LINK_LIBRARIES
                                                      protobuf::libprotobuf)
  set(MOONCAKE_PROTOC_EXECUTABLE
      protobuf::protoc
      CACHE INTERNAL "Protobuf compiler command or CMake target")
  message(
    STATUS
      "Protobuf: building pinned static Protobuf ${_protobuf_version} (system < ${_protobuf_min_version} or PROTOBUF_ARCHIVE set)"
  )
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
  set(_boost_urls "${_boost_url}")
  if(GH_MIRROR)
    string(REPLACE "," ";" _gh_mirrors "${GH_MIRROR}")
    list(GET _gh_mirrors 0 _first_mirror)
    string(STRIP "${_first_mirror}" _first_mirror)
    if(_first_mirror)
      if(NOT _first_mirror MATCHES "/$")
        set(_first_mirror "${_first_mirror}/")
      endif()
      set(_boost_urls "${_first_mirror}${_boost_url}" "${_boost_url}")
    endif()
  endif()

  # Docker uses script mode to prefetch the same pinned, verified archive.
  if(CMAKE_SCRIPT_MODE_FILE)
    set(_boost_downloaded FALSE)
    foreach(_boost_download_url IN LISTS _boost_urls)
      file(
        DOWNLOAD "${_boost_download_url}" "${BOOST_ARCHIVE}"
        STATUS _boost_download_status
        TLS_VERIFY ON
        INACTIVITY_TIMEOUT 60
        TIMEOUT 600)
      list(GET _boost_download_status 0 _boost_download_code)
      if(_boost_download_code EQUAL 0)
        file(SHA256 "${BOOST_ARCHIVE}" _boost_actual_sha256)
        if(_boost_actual_sha256 STREQUAL _boost_sha256)
          set(_boost_downloaded TRUE)
          break()
        endif()
      endif()
      file(REMOVE "${BOOST_ARCHIVE}")
    endforeach()
    if(NOT _boost_downloaded)
      message(FATAL_ERROR "Failed to download the pinned Boost archive")
    endif()
    cmake_policy(POP)
    return()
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

if(CMAKE_SCRIPT_MODE_FILE)
  if(PROTOBUF_ARCHIVE)
    mooncake_provide_protobuf()
  endif()
  if(BOOST_ARCHIVE OR NOT PROTOBUF_ARCHIVE)
    mooncake_provide_boost()
  endif()
endif()
