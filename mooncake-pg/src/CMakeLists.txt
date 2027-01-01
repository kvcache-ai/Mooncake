set(_pg_device_source "${CMAKE_CURRENT_SOURCE_DIR}/mooncake_worker.cu")
if(USE_CUDA)
  # Unless the caller selects architectures through CMake's standard variable or
  # CUDAARCHS environment, build the same list as mooncake-ep: SASS plus PTX for
  # each entry. Without PTX, GPUs outside the list (sm_100, sm_120, ...) cannot
  # load any PG kernel ("no kernel image is available").
  if(NOT DEFINED CMAKE_CUDA_ARCHITECTURES AND "$ENV{CUDAARCHS}" STREQUAL "")
    if(CUDAToolkit_VERSION VERSION_GREATER_EQUAL "13.0")
      set(CMAKE_CUDA_ARCHITECTURES 80 90 103)
    else()
      set(CMAKE_CUDA_ARCHITECTURES 80 90)
    endif()
  endif()
  enable_language(CUDA)
  set(_pg_device_input
      "${_pg_device_source}"
      "${CMAKE_CURRENT_SOURCE_DIR}/device_comm/device_collective/algorithms/ring/ring_all_reduce.cu"
      "${CMAKE_CURRENT_SOURCE_DIR}/device_comm/device_collective/algorithms/oneshot/one_shot_all_reduce.cu"
      "${CMAKE_CURRENT_SOURCE_DIR}/device_comm/device_collective/algorithms/tree/tree_all_reduce.cu"
      "${CMAKE_CURRENT_SOURCE_DIR}/device_comm/device_collective/algorithms/twoshot/two_shot_all_reduce.cu"
      "${CMAKE_CURRENT_SOURCE_DIR}/device_comm/device_transfer/routes/nccl_device_route/nccl_device_route.cu"
  )
elseif(
  USE_MUSA
  OR USE_MACA
  OR USE_HIP)
  set(_pg_device_object "${CMAKE_CURRENT_BINARY_DIR}/mooncake_worker_device.o")
  set(_pg_device_depfile "${CMAKE_CURRENT_BINARY_DIR}/mooncake_worker_device.d")
  set(_pg_device_flags
      -std=c++20
      -O3
      -MMD
      -MT
      "${_pg_device_object}"
      -MF
      "${_pg_device_depfile}"
      "-I${CMAKE_CURRENT_SOURCE_DIR}/../include"
      "-I${CMAKE_CURRENT_SOURCE_DIR}/../../mooncake-transfer-engine/include")
  # mcc/mxcc run outside a CMake compile target, so linked target usage
  # requirements do not reach this custom command automatically.
  get_target_property(_pg_ylt_include_dirs yalantinglibs
                      INTERFACE_INCLUDE_DIRECTORIES)
  foreach(_pg_ylt_include_dir IN LISTS _pg_ylt_include_dirs)
    list(APPEND _pg_device_flags
         "$<$<BOOL:${_pg_ylt_include_dir}>:-I${_pg_ylt_include_dir}>")
  endforeach()
  set(_pg_device_dependencies
      "${_pg_device_source}"
      "${CMAKE_CURRENT_SOURCE_DIR}/../include/mooncake_worker_kernels.cuh"
      "${CMAKE_CURRENT_SOURCE_DIR}/../include/error_types.h"
      "${CMAKE_CURRENT_SOURCE_DIR}/../../mooncake-transfer-engine/include/common.h"
      "${CMAKE_CURRENT_SOURCE_DIR}/../../mooncake-transfer-engine/include/cuda_alike.h"
      "${CMAKE_CURRENT_SOURCE_DIR}/../../mooncake-transfer-engine/include/transfer_engine.h"
  )
  set(_pg_depfile_argument)
  if(CMAKE_GENERATOR MATCHES "^Ninja"
     OR (CMAKE_GENERATOR MATCHES "Makefiles" AND CMAKE_VERSION
                                                 VERSION_GREATER_EQUAL 3.20))
    set(_pg_depfile_argument DEPFILE "${_pg_device_depfile}")
  endif()

  if(USE_MUSA)
    set(_pg_platform_name MUSA)
    set(_pg_device_compiler_name mcc)
    if(DEFINED ENV{MUSA_HOME} AND NOT "$ENV{MUSA_HOME}" STREQUAL "")
      set(_pg_device_compiler_hint "$ENV{MUSA_HOME}/bin")
    else()
      set(_pg_device_compiler_hint /usr/local/musa/bin)
    endif()
    set(_pg_platform_device_flags -x musa -fPIC --cuda-gpu-arch=mp_21
                                  --cuda-gpu-arch=mp_31)
  elseif(USE_MACA)
    set(_pg_platform_name MACA)
    set(_pg_device_compiler_name nvcc)
    set(_pg_device_compiler_hint "${MACA_ROOT}/tools/cu-bridge/bin")
    set(_pg_platform_device_flags -Xcompiler=-fPIC -include cuda_bf16.h)
    list(APPEND _pg_device_flags "-I${MACA_ROOT}/tools/cu-bridge/include")
  elseif(USE_HIP)
    set(_pg_platform_name HIP)
    set(_pg_device_compiler_name hipcc)
    set(_pg_device_compiler_hint "${hip_BIN_INSTALL_DIR}")
    # hipcc defaults to the build host's GPUs, or to gfx906 if it has none.
    if(NOT CMAKE_HIP_ARCHITECTURES)
      set(CMAKE_HIP_ARCHITECTURES gfx942 gfx950)
    endif()
    set(_pg_platform_device_flags -x hip -fPIC)
    foreach(_pg_hip_arch IN LISTS CMAKE_HIP_ARCHITECTURES)
      list(APPEND _pg_platform_device_flags "--offload-arch=${_pg_hip_arch}")
    endforeach()
  endif()

  find_program(
    _pg_device_compiler
    NAMES "${_pg_device_compiler_name}"
    HINTS ${_pg_device_compiler_hint})
  if(NOT _pg_device_compiler)
    message(
      FATAL_ERROR "USE_${_pg_platform_name}=ON requires the "
                  "${_pg_platform_name} compiler (${_pg_device_compiler_name})")
  endif()
  list(APPEND _pg_device_flags "-DUSE_${_pg_platform_name}"
       "-DMOONCAKE_EP_USE_${_pg_platform_name}=1" ${_pg_platform_device_flags})

  add_custom_command(
    OUTPUT "${_pg_device_object}"
    COMMAND "${_pg_device_compiler}" ${_pg_device_flags} -c
            "${_pg_device_source}" -o "${_pg_device_object}"
    DEPENDS ${_pg_device_dependencies} ${_pg_depfile_argument}
    COMMENT "Compiling the Mooncake PG ${_pg_platform_name} worker"
    COMMAND_EXPAND_LISTS VERBATIM)
  set_source_files_properties("${_pg_device_object}"
                              PROPERTIES GENERATED TRUE EXTERNAL_OBJECT TRUE)
  set(_pg_device_input "${_pg_device_object}")
elseif(USE_XPU)
  # SYCL versions of the legacy worker kernels, plus the CUDA-style runtime the
  # host core calls on XPU. Both need the SYCL runtime; the host core does not.
  set(MOONCAKE_PG_XPU_AOT_DEVICES
      "bmg"
      CACHE
        STRING
        "Intel GPUs to compile the XPU PG kernels ahead of time for (ocloc -device list, e.g. bmg,pvc); others JIT-compile on first use. Empty: JIT only"
  )
  if(MOONCAKE_PG_XPU_AOT_DEVICES)
    # icpx generates ahead-of-time device code by calling ocloc, which ships
    # with the GPU driver (intel-ocloc) rather than with oneAPI.
    find_program(MOONCAKE_PG_OCLOC ocloc)
    if(NOT MOONCAKE_PG_OCLOC)
      message(
        WARNING
          "ocloc was not found: the XPU PG kernels will JIT-compile on first use instead of ahead of time for '${MOONCAKE_PG_XPU_AOT_DEVICES}'. Install intel-ocloc to compile them ahead of time."
      )
      set(MOONCAKE_PG_XPU_AOT_DEVICES "")
    endif()
  endif()
  set(_pg_device_input "${CMAKE_CURRENT_SOURCE_DIR}/xpu/mooncake_worker_xpu.cpp"
                       "${CMAKE_CURRENT_SOURCE_DIR}/xpu/pg_xpu_runtime.cpp")
else()
  message(
    FATAL_ERROR
      "Mooncake PG currently requires one of USE_CUDA, USE_MUSA, USE_MACA, USE_HIP, or USE_XPU"
  )
endif()

# Keep the GPU fatbin out of the host core so auditwheel can safely repair the
# core while the device library is added to the wheel afterwards.
add_library(mooncake_pg_device SHARED "${_pg_device_input}")
target_include_directories(
  mooncake_pg_device
  PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include
          ${CMAKE_CURRENT_SOURCE_DIR}/../../mooncake-transfer-engine/include)

if(USE_CUDA)
  # The standalone device worker only needs CUDA C++17. Host-side PG remains
  # C++20 and must not leak its headers into the device translation unit.
  set_target_properties(
    mooncake_pg_device
    PROPERTIES CUDA_STANDARD 17
               CUDA_STANDARD_REQUIRED ON
               CUDA_EXTENSIONS OFF
               CUDA_RUNTIME_LIBRARY Shared)
  target_compile_options(mooncake_pg_device
                         PRIVATE $<$<COMPILE_LANGUAGE:CUDA>:-O3>)
  target_link_libraries(mooncake_pg_device PRIVATE CUDA::cudart)
elseif(USE_MUSA)
  set_target_properties(mooncake_pg_device PROPERTIES LINKER_LANGUAGE CXX)
  target_link_libraries(mooncake_pg_device PRIVATE musa musart rt)
elseif(USE_MACA)
  if(NOT DEFINED MACA_RUNTIME_LIBS)
    set(MACA_RUNTIME_LIBS mcruntime mxc-runtime64 rt)
  endif()
  set_target_properties(mooncake_pg_device PROPERTIES LINKER_LANGUAGE CXX)
  target_link_libraries(mooncake_pg_device PRIVATE ${MACA_RUNTIME_LIBS})
elseif(USE_HIP)
  set_target_properties(mooncake_pg_device PROPERTIES LINKER_LANGUAGE CXX)
  target_link_libraries(mooncake_pg_device PRIVATE hip::host)
elseif(USE_XPU)
  set(_pg_xpu_sycl_flags -fsycl)
  if(MOONCAKE_PG_XPU_AOT_DEVICES)
    list(
      APPEND
      _pg_xpu_sycl_flags
      -fsycl-targets=spir64_gen,spir64
      "SHELL:-Xsycl-target-backend=spir64_gen \"-device ${MOONCAKE_PG_XPU_AOT_DEVICES}\""
    )
  endif()
  # Ahead-of-time device code is generated at link time, so the link needs the
  # same flags as the compile.
  target_compile_options(mooncake_pg_device PRIVATE ${_pg_xpu_sycl_flags})
  target_link_options(mooncake_pg_device PRIVATE ${_pg_xpu_sycl_flags})
  target_compile_features(mooncake_pg_device PRIVATE cxx_std_20)
  # xpuMalloc and xpuFree call Level Zero directly.
  find_library(MOONCAKE_PG_ZE_LOADER ze_loader)
  if(NOT MOONCAKE_PG_ZE_LOADER)
    message(FATAL_ERROR "Mooncake PG on XPU needs the Level Zero loader "
                        "(libze_loader)")
  endif()
  target_link_libraries(mooncake_pg_device PRIVATE ${MOONCAKE_PG_ZE_LOADER})
  # Link no library that auditwheel bundles, such as glog: the wheel adds this
  # library after the repair, so it would keep the library's original name.
  # The Level Zero loader is excluded from the repair, as for the XPU EP.
endif()

set_target_properties(
  mooncake_pg_device
  PROPERTIES POSITION_INDEPENDENT_CODE ON
             BUILD_RPATH "$ORIGIN"
             BUILD_RPATH_USE_ORIGIN YES)
target_link_libraries(mooncake_pg_device PRIVATE yalantinglibs::yalantinglibs)

add_library(
  mooncake_pg SHARED
  control_plane/link_manager.cpp
  control_plane/coordinator.cpp
  control_plane/coordinator_host.cpp
  control_plane/agent.cpp
  control_plane/agent_host.cpp
  control_plane/rpc_runtime.cpp
  collective_peer_mappings.cpp
  gpu_runtime.cpp
  mooncake_communicator.cpp
  mooncake_pg.cpp
  mooncake_worker_host.cpp
  mooncake_worker_thread.cpp
  pg_host_ip_resolve.cpp
  p2p_proxy.cpp)

# The initial collective v2 runtime implementation is CUDA-only.
if(USE_CUDA)
  target_sources(
    mooncake_pg
    PRIVATE
      device_comm/device_transfer/transfer_region.cpp
      device_comm/device_transfer/transfer_service.cpp
      device_comm/device_transfer/routes/p2p_route/p2p_route.cpp
      device_comm/device_transfer/routes/rdma_route/rdma_route.cpp
      device_comm/device_transfer/routes/nccl_device_route/nccl_device_route.cpp
      device_comm/device_transfer/routes/host_proxy_route/host_proxy_route.cpp
      device_comm/device_transfer/routes/host_proxy_route/host_transfer_proxy.cpp
      device_comm/device_collective/device_collective.cpp
      device_comm/device_collective/device_collective_workspace.cpp
      device_comm/device_collective/device_collective_recovery.cpp
      device_comm/device_collective/device_control_update.cpp
      device_comm/device_collective/protocols/simple/simple_resources.cpp
      device_comm/device_collective/protocols/ll/ll_resources.cpp
      device_comm/device_collective/algorithms/ring/ring_all_reduce.cpp
      device_comm/device_collective/algorithms/oneshot/one_shot_all_reduce.cpp
      device_comm/device_collective/algorithms/tree/tree_topology.cpp
      device_comm/device_collective/algorithms/tree/tree_all_reduce.cpp
      device_comm/device_collective/algorithms/twoshot/two_shot_all_reduce.cpp
      device_comm/device_collective/strong_stream.cpp)
endif()

target_compile_features(mooncake_pg PRIVATE cxx_std_20)
target_include_directories(
  mooncake_pg PUBLIC $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/../include>
                     $<INSTALL_INTERFACE:include>)
if(USE_MACA)
  target_include_directories(
    mooncake_pg PRIVATE "${MACA_ROOT}/tools/cu-bridge/include"
                        "${MACA_ROOT}/include/mcr")
endif()
target_link_libraries(mooncake_pg PRIVATE transfer_engine mooncake_pg_device)

# PG uses ncclGin::wait(..., timeoutCycles) to wait for local transfer
# completion with a timeout. For puts, completion allows source buffer reuse.
if(USE_NCCL_DEVICE)
  if(NCCLDevice_VERSION VERSION_LESS "2.31.2")
    message(
      FATAL_ERROR
        "PG NCCL device route requires NCCL >= 2.31.2 "
        "for ncclGin::wait() with a timeout; " "found ${NCCLDevice_VERSION}")
  endif()
  target_link_libraries(mooncake_pg PRIVATE NCCL::nccl)
  target_link_libraries(mooncake_pg_device PRIVATE NCCL::nccl)
endif()

set_target_properties(
  mooncake_pg
  PROPERTIES POSITION_INDEPENDENT_CODE ON
             BUILD_RPATH "$ORIGIN"
             BUILD_RPATH_USE_ORIGIN YES
             INSTALL_RPATH "$ORIGIN")
