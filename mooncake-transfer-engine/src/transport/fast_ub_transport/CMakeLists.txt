find_package(Protobuf 3.15 MODULE REQUIRED)
find_package(Threads REQUIRED)
find_package(TBB REQUIRED)

if(NOT TARGET Urma::urma)
  include(${CMAKE_CURRENT_SOURCE_DIR}/../../../../mooncake-common/FindUrma.cmake)
endif()
if(NOT URMA_LIBRARY)
  message(FATAL_ERROR "FastUbTransport requires a real URMA SDK and liburma")
endif()

get_filename_component(FAST_UB_SDK_LIB_DIR "${URMA_LIBRARY}" DIRECTORY)
find_library(FAST_UB_UBAGG NAMES urma_ubagg HINTS "${FAST_UB_SDK_LIB_DIR}"
             "${FAST_UB_SDK_LIB_DIR}/urma")
find_library(FAST_UB_TPSA NAMES tpsa HINTS "${FAST_UB_SDK_LIB_DIR}")
foreach(FAST_UB_HEADER urma_api.h urma_perf.h urma_opcode.h)
  if(NOT EXISTS "${URMA_INCLUDE_DIR}/${FAST_UB_HEADER}")
    message(FATAL_ERROR "FastUbTransport SDK is missing ${FAST_UB_HEADER} in ${URMA_INCLUDE_DIR}")
  endif()
endforeach()
find_path(FAST_UB_BOND_INCLUDE NAMES urma_ubagg.h HINTS "${URMA_INCLUDE_DIR}")
if(NOT FAST_UB_UBAGG OR NOT FAST_UB_BOND_INCLUDE)
  message(FATAL_ERROR "FastUbTransport requires liburma_ubagg and urma_ubagg.h")
endif()

set(PROTOBUF_GENERATE_CPP_APPEND_PATH TRUE)
protobuf_generate_cpp(FAST_UB_PB_SOURCES FAST_UB_PB_HEADERS
                      proto/fast_ub_transport.proto)
add_custom_target(fast_ub_transport_proto DEPENDS ${FAST_UB_PB_HEADERS}
                                                   ${FAST_UB_PB_SOURCES})

add_library(
  fast_ub_transport STATIC
  fast_ub_transport.cpp
  common/event.cpp
  common/support.cpp
  common/ub_port_health.cpp
  urma/urma_async_event_handler.cpp
  urma/urma_dlopen_util.cpp
  urma/urma_info.cpp
  urma/urma_manager.cpp
  urma/urma_port_status_provider.cpp
  urma/urma_resource.cpp
  urma/urma_util.cpp
  ${FAST_UB_PB_SOURCES}
  ${FAST_UB_PB_HEADERS})
add_dependencies(fast_ub_transport fast_ub_transport_proto)
set_target_properties(fast_ub_transport PROPERTIES POSITION_INDEPENDENT_CODE ON)
target_compile_features(fast_ub_transport PUBLIC cxx_std_20)
target_include_directories(
  fast_ub_transport
  PUBLIC "$<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/../../../include>"
         "$<BUILD_INTERFACE:${CMAKE_CURRENT_BINARY_DIR}>"
  PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}" "${FAST_UB_BOND_INCLUDE}")
target_link_libraries(
  fast_ub_transport
  PUBLIC protobuf::libprotobuf
  PRIVATE Urma::urma "${FAST_UB_UBAGG}" Threads::Threads TBB::tbb glog::glog)
target_link_options(fast_ub_transport INTERFACE
                    "LINKER:-rpath-link,${FAST_UB_SDK_LIB_DIR}")
if(FAST_UB_TPSA)
  target_link_libraries(fast_ub_transport PRIVATE "${FAST_UB_TPSA}")
endif()
