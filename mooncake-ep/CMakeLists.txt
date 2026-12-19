cmake_minimum_required(VERSION 3.16)
project(mooncake-ep)

find_package(
  Python3
  COMPONENTS Interpreter Development.Module
  REQUIRED)

if(USE_CUDA)
  enable_language(CUDA)
  find_package(CUDAToolkit REQUIRED)
endif()

if(USE_NCCL_DEVICE)
  if(NOT DEFINED NCCLDevice_VERSION OR NCCLDevice_VERSION VERSION_LESS "2.31.2")
    message(
      FATAL_ERROR
        "Mooncake EP with USE_NCCL_DEVICE=ON requires NCCL 2.31.2 or newer "
        "(found ${NCCLDevice_VERSION})")
  endif()
endif()

include_directories(include)
add_subdirectory(src)
