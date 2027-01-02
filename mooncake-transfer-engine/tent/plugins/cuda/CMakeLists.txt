set(CMAKE_POSITION_INDEPENDENT_CODE ON)

if(USE_CUDA)
  find_package(CUDAToolkit)
endif()

if(NOT CUDAToolkit_FOUND AND NOT USE_HYGON)
  message(STATUS "CUDA/DTK runtime not found, skipping TENT CUDA device plugin.")
  return()
endif()

set(TENT_CUDA_PLUGIN_SOURCES ${CMAKE_CURRENT_SOURCE_DIR}/cuda_plugin.cpp)

add_library(tent_cuda_plugin SHARED ${TENT_CUDA_PLUGIN_SOURCES})

if(CUDAToolkit_FOUND)
  set(_tent_cuda_plugin_rt CUDA::cudart)
else()
  set(_tent_cuda_plugin_rt ${DTK_CUDART_LIBRARY})
  target_compile_definitions(tent_cuda_plugin PRIVATE USE_HYGON
                             MOONCAKE_DTK_LIB_DIR="${DTK_LIB_DIR}")
  target_include_directories(tent_cuda_plugin PRIVATE ${DTK_INCLUDE_DIR})
  if(EXISTS "${DTK_LIB_DIR}")
    target_link_directories(tent_cuda_plugin PRIVATE ${DTK_LIB_DIR})
  endif()
endif()

target_link_libraries(tent_cuda_plugin PRIVATE ${_tent_cuda_plugin_rt}
                                               ${CMAKE_DL_LIBS} tent_plugin)

set_target_properties(tent_cuda_plugin PROPERTIES OUTPUT_NAME "tent_cuda")

install(
  TARGETS tent_cuda_plugin
  LIBRARY DESTINATION lib/tent_plugins
  RUNTIME DESTINATION lib/tent_plugins # Windows/部分平台
)
