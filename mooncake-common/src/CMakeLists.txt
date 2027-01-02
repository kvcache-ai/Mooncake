find_package(yaml-cpp REQUIRED)
find_path(ASIO_INCLUDE_DIR asio.hpp
  HINTS ${yalantinglibs_SOURCE_DIR}/include/ylt/thirdparty
)
if(NOT ASIO_INCLUDE_DIR)
  message(FATAL_ERROR "standalone Asio headers not found")
endif()

set(MOONCAKE_COMMON_SOURCES crc_checksum.cpp default_config.cpp environ.cpp
                            rpc_client_io_context.cpp timer_scheduler.cpp)

add_library(asio_shared SHARED asio_impl.cpp)

target_compile_definitions(asio_shared PUBLIC ASIO_SEPARATE_COMPILATION
                                              ASIO_DYN_LINK)
target_include_directories(asio_shared PUBLIC ${ASIO_INCLUDE_DIR})

set_target_properties(
  asio_shared
  PROPERTIES POSITION_INDEPENDENT_CODE ON
             INSTALL_RPATH "$ORIGIN"
             BUILD_WITH_INSTALL_RPATH TRUE
             OUTPUT_NAME "asio"
             LIBRARY_OUTPUT_DIRECTORY "${CMAKE_BINARY_DIR}/mooncake-common")

target_link_libraries(asio_shared PUBLIC pthread yalantinglibs::yalantinglibs)
install(TARGETS asio_shared DESTINATION lib)

# Static, PIC twin of asio_shared for consumers that absorb asio into their own
# shared object instead of taking a DT_NEEDED on libasio.so (see
# WITH_STORE_C_SHARED). Same TU and definitions as asio_shared so the symbols
# match what the rest of the tree was compiled against; only the linkage
# differs.
if(WITH_STORE_C_SHARED)
  add_library(asio_static STATIC asio_impl.cpp)
  target_compile_definitions(asio_static PUBLIC ASIO_SEPARATE_COMPILATION
                                                ASIO_DYN_LINK)
  target_include_directories(asio_static PUBLIC ${ASIO_INCLUDE_DIR})
  set_target_properties(asio_static PROPERTIES POSITION_INDEPENDENT_CODE ON)
  target_link_libraries(asio_static PUBLIC pthread)
endif()

add_library(mooncake_common ${MOONCAKE_COMMON_SOURCES})

# Internal headers under src/ (e.g. environ.h) are only visible to in-tree
# targets and are not part of the installed interface.
target_include_directories(
  mooncake_common
  PUBLIC $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/../include>
         $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}>
         $<INSTALL_INTERFACE:include>)

target_link_libraries(
  mooncake_common PUBLIC asio_shared yaml-cpp JsonCpp::JsonCpp
                         yalantinglibs::yalantinglibs)

if(BUILD_SHARED_LIBS)
  set_target_properties(mooncake_common PROPERTIES INSTALL_RPATH "$ORIGIN")
  install(TARGETS mooncake_common DESTINATION lib)
endif()

function(add_metrics_core)
  include(FetchContent)
  if(POLICY CMP0135)
    cmake_policy(SET CMP0135 NEW)
  endif()

  # Ensure prometheus-cpp option() calls honor these function-scoped variables
  # without mutating project-wide cache entries (e.g. ENABLE_TESTING).
  set(CMAKE_POLICY_DEFAULT_CMP0077 NEW)
  set(ENABLE_PULL OFF)
  set(ENABLE_PUSH OFF)
  set(ENABLE_COMPRESSION OFF)
  set(ENABLE_TESTING OFF)
  set(GENERATE_PKGCONFIG OFF)
  set(OVERRIDE_CXX_STANDARD_FLAGS OFF)
  set(BUILD_SHARED_LIBS OFF)
  set(CMAKE_POSITION_INDEPENDENT_CODE ON)

  FetchContent_Declare(
    prometheus_cpp
    URL https://codeload.github.com/jupp0r/prometheus-cpp/tar.gz/refs/tags/v1.3.0
    URL_HASH
      SHA256=ac6e958405a29fbbea9db70b00fa3c420e16ad32e1baf941ab233ba031dd72ee)
  FetchContent_MakeAvailable(prometheus_cpp)
endfunction()

if(WITH_PROMETHEUS_METRICS)
  add_metrics_core()

  add_library(mooncake_metrics SHARED metrics.cpp)
  add_library(mooncake::metrics ALIAS mooncake_metrics)
  target_include_directories(
    mooncake_metrics
    PUBLIC $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/../include>
           $<INSTALL_INTERFACE:include>)
  target_link_libraries(mooncake_metrics PRIVATE prometheus-cpp::core
                                                 glog::glog)
  set_target_properties(
    mooncake_metrics
    PROPERTIES POSITION_INDEPENDENT_CODE ON
               INSTALL_RPATH "$ORIGIN"
               BUILD_WITH_INSTALL_RPATH TRUE)
  install(TARGETS mooncake_metrics DESTINATION lib)
endif()
