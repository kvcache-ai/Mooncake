# Device transport sources — conditional on GPU vendor. mlx5gda.cpp (IBGDA QP
# lifecycle) is compiled directly into the device_transport OBJECT library, like
# every other transport module, so its mlx5gda_* symbols flow into
# transfer_engine without a separate static lib. This keeps them visible to
# consumers that link transfer_engine via hand- written ldflags (Go p2p-store /
# mooncake-store), which bypass CMake's target_link_libraries propagation.
set(DEVICE_TRANSPORT_SOURCES p2p_device_transport.cpp)
if((USE_CUDA
    OR USE_MUSA
    OR USE_MACA)
   AND NOT USE_CXI)
  list(APPEND DEVICE_TRANSPORT_SOURCES ibgda_device_transport.cpp mlx5gda.cpp)
endif()
if(USE_NCCL_DEVICE)
  list(APPEND DEVICE_TRANSPORT_SOURCES nccl_device_transport.cpp)
endif()

add_library(device_transport OBJECT ${DEVICE_TRANSPORT_SOURCES})
target_include_directories(device_transport PRIVATE ${CMAKE_SOURCE_DIR}/include)
target_link_libraries(device_transport PRIVATE glog::glog)

if(USE_CUDA)
  target_include_directories(device_transport
                             PRIVATE ${CUDAToolkit_INCLUDE_DIRS})
endif()
if(USE_NCCL_DEVICE)
  # CUDA images can ship an older nccl.h in the toolkit include path.
  target_include_directories(device_transport BEFORE
                             PRIVATE ${NCCL_DEVICE_INCLUDE_DIR})
endif()
if(USE_MUSA)
  target_include_directories(device_transport PRIVATE /usr/local/musa/include)
  target_compile_definitions(device_transport PRIVATE USE_MUSA)
endif()
if(USE_MACA)
  target_compile_definitions(device_transport PRIVATE USE_MACA)
endif()
