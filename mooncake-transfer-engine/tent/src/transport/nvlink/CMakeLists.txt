if(CUDAToolkit_FOUND)
  file(GLOB XPORT_SOURCES "*.cpp")
  add_library(tent_xport_nvlink STATIC ${XPORT_SOURCES})
  target_link_libraries(tent_xport_nvlink PUBLIC CUDA::cudart platform_cuda
                                                 tent_common ${CMAKE_DL_LIBS})
endif()
