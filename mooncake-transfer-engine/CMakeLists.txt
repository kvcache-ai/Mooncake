cmake_minimum_required(VERSION 3.16)
project(mooncake-transfer-engine)

include(CheckCXXSourceCompiles)

option(MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL
       "Build adaptive congestion control for RDMA transports" OFF)
if(MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL)
  add_compile_definitions(MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL=1)
endif()

if(NOT GLOBAL_CONFIG)
  if(USE_ETCD)
    message(
      FATAL_ERROR
        "Cannot enable USE_ETCD while building transfer engine independently")
  endif()
  include(../mooncake-common/FindJsonCpp.cmake)
  include(../mooncake-common/FindGLOG.cmake)
  include(../mooncake-common/common.cmake)
  include(../cmake/Dependencies.cmake)

  if(USE_REDIS)
    mooncake_provide_hiredis(REQUIRED)
  elseif(USE_TENT)
    mooncake_provide_hiredis()
  endif()
  if(USE_TENT)
    mooncake_provide_liburing()
  endif()

  add_subdirectory(../extern/pybind11
                   ${CMAKE_CURRENT_BINARY_DIR}/extern/pybind11)

  # Build asio_shared in mooncake-common for standalone builds.
  # Set compile definitions before adding targets that include ASIO headers.
  add_compile_definitions(ASIO_SEPARATE_COMPILATION ASIO_DYN_LINK)
  add_subdirectory(../mooncake-common/src
                   ${CMAKE_CURRENT_BINARY_DIR}/mooncake-common-src)
endif() # GLOBAL_CONFIG

if(USE_CUDA)
  set(CMAKE_REQUIRED_LIBRARIES mlx5)
  check_cxx_source_compiles(
    "#include <infiniband/mlx5dv.h>
     #include <infiniband/verbs.h>
     int main() {
       mlx5dv_devx_umem_in input{};
       input.comp_mask = MLX5DV_UMEM_MASK_DMABUF;
       input.dmabuf_fd = -1;
       auto reg_ex = &mlx5dv_devx_umem_reg_ex;
       (void)reg_ex;
       return 0;
     }"
    MOONCAKE_HAVE_MLX5_DMABUF_UMEM)
  unset(CMAKE_REQUIRED_LIBRARIES)

  if(MOONCAKE_HAVE_MLX5_DMABUF_UMEM)
    add_compile_definitions(MOONCAKE_HAVE_MLX5_DMABUF_UMEM)
    message(STATUS "CUDA IBGDA DMA-BUF DevX UMEM support enabled")
  else()
    message(
      WARNING
        "CUDA IBGDA DMA-BUF DevX UMEM support disabled: the installed mlx5 headers or libmlx5 do not provide MLX5DV_UMEM_MASK_DMABUF, mlx5dv_devx_umem_in::dmabuf_fd, and mlx5dv_devx_umem_reg_ex. Update rdma-core/libmlx5 to enable DMA-BUF control memory; Device API will use GPU-VA and host-mapped fallback."
    )
  endif()
endif()

if(USE_MLX5DV)
  include(CheckCXXSourceCompiles)
  set(_MOONCAKE_SAVED_REQUIRED_INCLUDES "${CMAKE_REQUIRED_INCLUDES}")
  set(_MOONCAKE_SAVED_REQUIRED_LIBRARIES "${CMAKE_REQUIRED_LIBRARIES}")
  find_path(_MOONCAKE_MLX5DV_INCLUDE_DIR infiniband/mlx5dv.h)
  find_library(_MOONCAKE_MLX5_LIB mlx5)
  find_library(_MOONCAKE_IBVERBS_LIB ibverbs)
  if(_MOONCAKE_MLX5DV_INCLUDE_DIR)
    list(APPEND CMAKE_REQUIRED_INCLUDES "${_MOONCAKE_MLX5DV_INCLUDE_DIR}")
  endif()
  if(_MOONCAKE_MLX5_LIB AND _MOONCAKE_IBVERBS_LIB)
    list(APPEND CMAKE_REQUIRED_LIBRARIES "${_MOONCAKE_MLX5_LIB}"
         "${_MOONCAKE_IBVERBS_LIB}")
  else()
    list(APPEND CMAKE_REQUIRED_LIBRARIES mlx5 ibverbs)
  endif()
  check_cxx_source_compiles(
    "
    #include <infiniband/verbs.h>
    #include <infiniband/mlx5dv.h>
    int main() {
      struct mlx5dv_qp_init_attr dv_attr = {};
      dv_attr.comp_mask =
          MLX5DV_QP_INIT_ATTR_MASK_DC |
          MLX5DV_QP_INIT_ATTR_MASK_QP_CREATE_FLAGS;
      dv_attr.dc_init_attr.dc_type = MLX5DV_DCTYPE_DCI;
      dv_attr.dc_init_attr.dct_access_key = 0x1ULL;
      dv_attr.create_flags = MLX5DV_QP_CREATE_DISABLE_SCATTER_TO_CQE;
      struct ibv_qp *(*create_fn)(struct ibv_context *,
                                  struct ibv_qp_init_attr_ex *,
                                  struct mlx5dv_qp_init_attr *) =
          &mlx5dv_create_qp;
      struct mlx5dv_qp_ex *(*qp_ex_fn)(struct ibv_qp_ex *) =
          &mlx5dv_qp_ex_from_ibv_qp_ex;
      (void)dv_attr;
      (void)create_fn;
      (void)qp_ex_fn;
      volatile int never = 0;
      if (never) {
        struct ibv_qp_ex *qpx = ibv_qp_to_qp_ex(nullptr);
        struct mlx5dv_qp_ex *mqpx = mlx5dv_qp_ex_from_ibv_qp_ex(qpx);
        mlx5dv_wr_set_dc_addr(mqpx, nullptr, 0, 0);
      }
      return (int)MLX5DV_DCTYPE_DCT;
    }
  "
    MOONCAKE_HAVE_MLX5_DC)
  set(CMAKE_REQUIRED_INCLUDES "${_MOONCAKE_SAVED_REQUIRED_INCLUDES}")
  set(CMAKE_REQUIRED_LIBRARIES "${_MOONCAKE_SAVED_REQUIRED_LIBRARIES}")
  if(NOT MOONCAKE_HAVE_MLX5_DC)
    message(
      FATAL_ERROR
        "USE_MLX5DV=ON requires rdma-core mlx5dv DC support (MLX5DV_DCTYPE_DCI, MLX5DV_DCTYPE_DCT, MLX5DV_QP_CREATE_DISABLE_SCATTER_TO_CQE, mlx5dv_create_qp, mlx5dv_qp_ex_from_ibv_qp_ex, mlx5dv_wr_set_dc_addr, libmlx5, and libibverbs)."
    )
  endif()
endif()

if(USE_ASCEND_HETEROGENEOUS)
  file(GLOB ASCEND_TOOLKIT_ROOT
       "/usr/local/Ascend/ascend-toolkit/latest/*-linux")
  set(ASCEND_INCLUDE_DIR "${ASCEND_TOOLKIT_ROOT}/include")
  include_directories(/usr/local/include /usr/include ${ASCEND_INCLUDE_DIR})
endif()

include_directories(../mooncake-common/include)
include_directories(include)
if(MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL)
  include_directories(src/common/adaptive_congestion_control)
endif()
add_subdirectory(include)

# The shared Ascend allocator/affinity library is used by the classic Ascend
# Direct transport, the Store and TENT, so build it before the engine.
if(USE_ASCEND_DIRECT OR USE_UBSHMEM)
  add_subdirectory(allocator)
endif()

add_subdirectory(src)

if(BUILD_UNIT_TESTS)
  add_subdirectory(tests)
endif()

if(BUILD_EXAMPLES)
  add_subdirectory(example)
endif()

if(WITH_RUST_EXAMPLE)
  add_subdirectory(rust)
endif()

# Non-peermem requires cuMem allocated memory pointers; since WITH_NVIDIA_PEERMEM
# is now a runtime environment variable, always build when GPU support is present.
if(USE_MNNVL
   OR USE_CUDA
   OR USE_HIP
   OR USE_MUSA
   OR USE_MACA
   OR USE_SUPA)
  add_subdirectory(nvlink-allocator)
endif()

# amdgpu GEM-backed device buffers for RDMA (mooncake.allocator.HipGemAllocator)
if (USE_HIP)
  add_subdirectory(hip-gem-allocator)
endif()

# Build ubshmem allocator for Huawei NPU fabric memory
if(USE_UBSHMEM)
  add_subdirectory(ubshmem-allocator)
endif()

if(USE_TENT)
  add_subdirectory(tent)
endif()

# tebench only needs the classic Transfer Engine for its default "classic"
# backend; the TENT backend is compiled in conditionally (see benchmark/
# CMakeLists.txt and main.cpp). Keep it gated solely on BUILD_BENCHMARK so it
# can be built without enabling USE_TENT.
if(BUILD_BENCHMARK)
  add_subdirectory(benchmark)
endif()
