set(CMAKE_POSITION_INDEPENDENT_CODE ON)

add_library(tent_plugin INTERFACE)
target_include_directories(
  tent_plugin
  INTERFACE
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/../include>
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/../../../mooncake-common/include>
    $<INSTALL_INTERFACE:include>)
target_compile_features(tent_plugin INTERFACE cxx_std_20)

if(USE_CUDA OR USE_HYGON)
  add_subdirectory(cuda)
endif()

if(USE_HIP)
  add_subdirectory(rocm)
endif()

if(USE_TPU)
  add_subdirectory(tpu)
endif()
