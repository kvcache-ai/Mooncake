file(GLOB TCP_SOURCES "*.cpp")
# TCP sources hipify gpu_staging_pool.h with their implementation headers.
file(GLOB TCP_IMPL_HEADERS "*_impl.h" "gpu_staging_pool.h")

if(USE_HIP)
  list(APPEND TCP_SOURCES ${TCP_IMPL_HEADERS})
  hipify_files(TCP_SOURCES)
endif()

add_library(tcp_transport OBJECT ${TCP_SOURCES})
target_link_libraries(
  tcp_transport
  PUBLIC asio_shared JsonCpp::JsonCpp yalantinglibs::yalantinglibs
  PRIVATE glog::glog)

if(BUILD_UNIT_TESTS)
  target_compile_definitions(tcp_transport
                             PRIVATE MOONCAKE_TCP_TRANSPORT_TEST_HOOKS)
endif()
