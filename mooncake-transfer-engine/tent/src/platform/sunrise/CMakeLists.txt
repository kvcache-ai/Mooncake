if(USE_SUNRISE)
  file(GLOB TENT_PLATFORM_SUNRISE_SOURCES "*.cpp")
  add_library(platform_sunrise STATIC ${TENT_PLATFORM_SUNRISE_SOURCES})
  target_include_directories(platform_sunrise PUBLIC ${MC_TANGRT_ROOT}/include)
  include(CheckCXXSourceCompiles)
  include(CMakePushCheckState)
  cmake_push_check_state(RESET)
  set(CMAKE_REQUIRED_INCLUDES ${MC_TANGRT_ROOT}/include)
  check_cxx_source_compiles(
    "#include <tang.h>
     int main() {
       (void)sizeof(&taMemGetHandleForAddressRange);
       return TA_MEM_RANGE_HANDLE_TYPE_DMA_BUF_FD;
     }"
    TENT_TANG_HAS_DMABUF_API)
  cmake_pop_check_state()
  if(TENT_TANG_HAS_DMABUF_API)
    target_compile_definitions(platform_sunrise
                               PRIVATE TENT_TANG_HAS_DMABUF_API)
  endif()
  target_link_directories(
    platform_sunrise PUBLIC ${MC_TANGRT_ROOT}/lib/linux-x86_64
    ${MC_TANGRT_ROOT}/lib)
  target_link_libraries(platform_sunrise PUBLIC tent_common tangrt_shared
                                                ptml_shared dl)
endif()
