set(WORKSPACE "${CMAKE_CURRENT_SOURCE_DIR}")

add_executable(batch_submit_test ${WORKSPACE}/batch_submit_test.cpp)
target_link_libraries(batch_submit_test PRIVATE transfer_engine gtest
                                                gtest_main pthread)
if(USE_TENT)
  target_compile_definitions(batch_submit_test PRIVATE USE_TENT)
endif()
add_test(NAME batch_submit_test COMMAND batch_submit_test)

# Barex request planning is header-only and free of the accl_barex SDK, so it
# is built even when USE_BAREX is off.
add_executable(barex_planning_test ${WORKSPACE}/barex_planning_test.cpp)
target_include_directories(barex_planning_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
target_link_libraries(barex_planning_test PRIVATE gtest gtest_main pthread)
add_test(NAME barex_planning_test COMMAND barex_planning_test)

# Submit-failure completion accounting is header-only too, but it drives the
# real Slice / TransferTask / BatchDesc state machine from transfer_engine.
add_executable(barex_completion_test ${WORKSPACE}/barex_completion_test.cpp)
target_link_libraries(barex_completion_test PRIVATE transfer_engine gtest
                                                    gtest_main pthread)
add_test(NAME barex_completion_test COMMAND barex_completion_test)

if(MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL)
  add_executable(task_congestion_observation_test
                 ${WORKSPACE}/task_congestion_observation_test.cpp)
  target_include_directories(
    task_congestion_observation_test
    PRIVATE
      ${CMAKE_CURRENT_SOURCE_DIR}/../src/common/adaptive_congestion_control
      ${CMAKE_CURRENT_SOURCE_DIR}/../include)
  target_link_libraries(
    task_congestion_observation_test PRIVATE adaptive_congestion_control_core
                                             gtest gtest_main)
  add_test(NAME task_congestion_observation_test
           COMMAND task_congestion_observation_test)

  add_executable(adaptive_congestion_control_test
                 ${WORKSPACE}/adaptive_congestion_control_test.cpp)
  target_link_libraries(
    adaptive_congestion_control_test PRIVATE adaptive_congestion_control_core
                                             gtest gtest_main)
  add_test(NAME adaptive_congestion_control_test
           COMMAND adaptive_congestion_control_test)

  add_executable(rdma_error_classifier_test
                 ${WORKSPACE}/rdma_error_classifier_test.cpp)
  target_link_libraries(
    rdma_error_classifier_test PRIVATE adaptive_congestion_control_core gtest
                                       gtest_main)
  add_test(NAME rdma_error_classifier_test COMMAND rdma_error_classifier_test)

  add_executable(adaptive_congestion_control_config_test
                 ${WORKSPACE}/adaptive_congestion_control_config_test.cpp)
  target_link_libraries(
    adaptive_congestion_control_config_test
    PRIVATE adaptive_congestion_control_core gtest gtest_main)
  add_test(NAME adaptive_congestion_control_config_test
           COMMAND adaptive_congestion_control_config_test)

  add_executable(adaptive_congestion_control_benchmark
                 ${WORKSPACE}/adaptive_congestion_control_benchmark.cpp)
  target_link_libraries(adaptive_congestion_control_benchmark
                        PRIVATE adaptive_congestion_control_core)

  add_executable(classic_rdma_congestion_control_test
                 ${WORKSPACE}/classic_rdma_congestion_control_test.cpp)
  target_link_libraries(classic_rdma_congestion_control_test
                        PRIVATE transfer_engine gtest gtest_main)
  add_test(NAME classic_rdma_congestion_control_test
           COMMAND classic_rdma_congestion_control_test)
endif()

configure_file(installed_congestion_control_header_test.cmake.in
               installed_congestion_control_header_test.cmake @ONLY)
add_test(
  NAME installed_congestion_control_header_test
  COMMAND
    ${CMAKE_COMMAND} -DTRANSFER_ENGINE_LIBRARY=$<TARGET_FILE:transfer_engine>
    -P
    ${CMAKE_CURRENT_BINARY_DIR}/installed_congestion_control_header_test.cmake)

if(USE_HIP)
  file(GLOB TEST_SOURCES "*.cpp")
  hipify_files(TEST_SOURCES)

  file(RELATIVE_PATH EXAMPLE_REL_PATH "${CMAKE_SOURCE_DIR}"
       "${CMAKE_CURRENT_SOURCE_DIR}")
  set(WORKSPACE "${CMAKE_BINARY_DIR}/${EXAMPLE_REL_PATH}")
endif()

add_executable(rdma_transport_test ${WORKSPACE}/rdma_transport_test.cpp)
target_link_libraries(rdma_transport_test PUBLIC transfer_engine gflags::gflags
                                                 glog::glog)
# add_test(NAME rdma_transport_test COMMAND rdma_transport_test)

add_executable(transport_uint_test ${WORKSPACE}/transport_uint_test.cpp)
target_link_libraries(transport_uint_test PUBLIC transfer_engine gtest
                                                 gtest_main)
if(USE_TENT)
  # Match the compatibility shim public class definition and enable the
  # MC_USE_TENT regression cases in transport_uint_test.cpp.
  target_compile_definitions(transport_uint_test PRIVATE USE_TENT)
  add_test(
    NAME tent_compat_notify_test
    COMMAND
      transport_uint_test
      --gtest_filter=TransferEngineTentCompatibilityTest.NotifyByNamePreservesOpenSegment
  )
endif()
add_test(NAME transport_uint_test COMMAND transport_uint_test)

# The timeout decision is stateful but independent of RDMA hardware; keep its
# timing behavior covered by a deterministic unit test.
add_executable(cq_timeout_diagnostic_test
               ${WORKSPACE}/cq_timeout_diagnostic_test.cpp)
target_include_directories(cq_timeout_diagnostic_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../src)
target_link_libraries(cq_timeout_diagnostic_test PRIVATE gtest gtest_main)
add_test(NAME cq_timeout_diagnostic_test COMMAND cq_timeout_diagnostic_test)

# Hardware-free checks that updateGlobalConfig() clamps the RD-atomic depths to
# the device's advertised limits; no RDMA device required.
add_executable(rdma_atomic_cap_test ${WORKSPACE}/rdma_atomic_cap_test.cpp)
target_link_libraries(rdma_atomic_cap_test PUBLIC transfer_engine gtest
                                                  gtest_main)
add_test(NAME rdma_atomic_cap_test COMMAND rdma_atomic_cap_test)

add_executable(task_congestion_c_abi_test
               ${CMAKE_CURRENT_SOURCE_DIR}/task_congestion_c_abi_test.c)
target_include_directories(
  task_congestion_c_abi_test
  PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include
          ${CMAKE_BINARY_DIR}/mooncake-transfer-engine/include)
target_link_libraries(task_congestion_c_abi_test PRIVATE transfer_engine)
set_target_properties(task_congestion_c_abi_test PROPERTIES LINKER_LANGUAGE CXX)
add_test(NAME task_congestion_c_abi_test COMMAND task_congestion_c_abi_test)

# Hardware-free tests for FlagCX transport range and descriptor validation.
add_executable(flagcx_transport_internal_test
               ${WORKSPACE}/flagcx_transport_internal_test.cpp)
target_include_directories(
  flagcx_transport_internal_test
  PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../src/transport/flagcx_transport)
target_link_libraries(flagcx_transport_internal_test PUBLIC gtest gtest_main)
add_test(NAME flagcx_transport_internal_test
         COMMAND flagcx_transport_internal_test)

if(WITH_METRICS)
  add_executable(transfer_engine_metrics_test
                 ${WORKSPACE}/transfer_engine_metrics_test.cpp)
  target_link_libraries(transfer_engine_metrics_test PUBLIC transfer_engine
                                                            gtest gtest_main)
  add_test(NAME transfer_engine_metrics_test
           COMMAND transfer_engine_metrics_test)

  add_executable(metrics_exporter_test ${WORKSPACE}/metrics_exporter_test.cpp)
  target_link_libraries(metrics_exporter_test PUBLIC transfer_engine gtest
                                                     gtest_main)
  add_test(NAME metrics_exporter_test COMMAND metrics_exporter_test)
endif()

add_executable(endpoint_store_test ${WORKSPACE}/endpoint_store_test.cpp)
target_link_libraries(endpoint_store_test PUBLIC transfer_engine gtest
                                                 gtest_main)
add_test(NAME endpoint_store_test COMMAND endpoint_store_test)

# Fingerprint, blob and option checks run without a VMM backend.
add_executable(shared_segment_test ${WORKSPACE}/shared_segment_test.cpp)
target_include_directories(
  shared_segment_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../src/shared_segment)
target_link_libraries(shared_segment_test PUBLIC transfer_engine gtest
                                                 gtest_main)
if(USE_ASCEND_DIRECT)
  target_link_libraries(shared_segment_test PUBLIC ascendcl)
endif()
add_test(NAME shared_segment_test COMMAND shared_segment_test)

add_executable(rdma_endpoint_state_test
               ${WORKSPACE}/rdma_endpoint_state_test.cpp)
target_link_libraries(rdma_endpoint_state_test PUBLIC transfer_engine gtest
                                                      gtest_main)
add_test(NAME rdma_endpoint_state_test COMMAND rdma_endpoint_state_test)

add_executable(rdma_posted_fifo_test ${WORKSPACE}/rdma_posted_fifo_test.cpp)
target_link_libraries(rdma_posted_fifo_test PUBLIC transfer_engine gtest
                                                   gtest_main)
add_test(NAME rdma_posted_fifo_test COMMAND rdma_posted_fifo_test)

add_executable(rdma_dc_test ${WORKSPACE}/rdma_dc_test.cpp)
target_link_libraries(rdma_dc_test PUBLIC transfer_engine gtest gtest_main)
if(USE_MLX5DV)
  target_compile_definitions(rdma_dc_test PRIVATE USE_MLX5DV)
endif()
add_test(NAME rdma_dc_test COMMAND rdma_dc_test)

# Hardware-free regression tests for peer-rail pausing and the local-WC context
# breaker. Both are plain per-worker-pool state, so this runs on every CI runner
# without an RDMA device.
add_executable(worker_pool_rail_state_test
               ${WORKSPACE}/worker_pool_rail_state_test.cpp)
target_link_libraries(worker_pool_rail_state_test PUBLIC transfer_engine gtest
                                                         gtest_main)
if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
  # Control GID I/O and port-state queries so event recovery can be exercised
  # without an RDMA device.
  if(BUILD_SHARED_LIBS)
    # --wrap only rewrites calls in objects linked into this executable.
    target_sources(worker_pool_rail_state_test
                   PRIVATE $<TARGET_OBJECTS:rdma_transport>)
  endif()
  target_link_options(
    worker_pool_rail_state_test
    PRIVATE
    "-Wl,--wrap=_ZN8mooncake11RdmaContext17refreshCurrentGidEPNSt7__cxx1112basic_stringIcSt11char_traitsIcESaIcEEES7_"
    "-Wl,--wrap=_ZNK8mooncake11RdmaContext14queryPortStateEP14ibv_port_state")
endif()
add_test(NAME worker_pool_rail_state_test COMMAND worker_pool_rail_state_test)

add_executable(batch_cancel_test ${WORKSPACE}/batch_cancel_test.cpp)
target_link_libraries(batch_cancel_test PUBLIC transfer_engine gtest gtest_main)
add_test(NAME batch_cancel_test COMMAND batch_cancel_test)

# Integration test for the monitorWorker reclaim tick (issue #1845). Self-skips
# when no RDMA device is present, so safe to register with ctest.
add_executable(endpoint_store_integration_test
               ${WORKSPACE}/endpoint_store_integration_test.cpp)
target_link_libraries(endpoint_store_integration_test PUBLIC transfer_engine
                                                             gtest gtest_main)
add_test(NAME endpoint_store_integration_test
         COMMAND endpoint_store_integration_test)
set_tests_properties(endpoint_store_integration_test PROPERTIES LABELS "rdma")

add_executable(rdma_transport_test2 ${WORKSPACE}/rdma_transport_test2.cpp)
target_link_libraries(rdma_transport_test2 PUBLIC transfer_engine gtest
                                                  gtest_main)
# add_test(NAME rdma_transport_test2 COMMAND rdma_transport_test2)

add_executable(rdma_loopback_test ${WORKSPACE}/rdma_loopback_test.cpp)
target_link_libraries(rdma_loopback_test PUBLIC transfer_engine gtest
                                                gtest_main)
# add_test(NAME rdma_loopback_test COMMAND rdma_loopback_test)

# Regression test for #2017 (registerLocalMemory must auto-chunk buffers larger
# than the device max_mr_size; loopback WRITE past the boundary must succeed).
add_executable(rdma_large_mr_test ${WORKSPACE}/rdma_large_mr_test.cpp)
target_link_libraries(rdma_large_mr_test PUBLIC transfer_engine gtest
                                                gtest_main)
# add_test(NAME rdma_large_mr_test COMMAND rdma_large_mr_test)  # needs an RDMA
# dev + metadata server

# Registering a sub-view of a HugeTLB mapping through RdmaTransport: the
# caller's range is tried first and widened to whole huge pages only when
# ibv_reg_mr rejects it with EINVAL. Self-skips without an RDMA device or
# reserved hugepages.
add_executable(rdma_hugetlb_subview_test
               ${WORKSPACE}/rdma_hugetlb_subview_test.cpp)
target_link_libraries(rdma_hugetlb_subview_test PUBLIC transfer_engine gtest)
add_test(NAME rdma_hugetlb_subview_test COMMAND rdma_hugetlb_subview_test)
set_tests_properties(rdma_hugetlb_subview_test PROPERTIES LABELS "rdma")

if(USE_HIP)
  # Needs an AMD GPU, an RDMA NIC and the amdgpu peer-memory client.
  add_executable(rdma_hip_kfd_pin_test ${WORKSPACE}/rdma_hip_kfd_pin_test.cpp)
  target_link_libraries(rdma_hip_kfd_pin_test PUBLIC transfer_engine gtest
                                                     gtest_main)
endif()

# Ctrl frame codec + sender credit ledger unit tests (no RDMA device required).
add_executable(ctrl_frame_test ${WORKSPACE}/ctrl_frame_test.cpp)
target_link_libraries(ctrl_frame_test PUBLIC transfer_engine gtest gtest_main)
add_test(NAME ctrl_frame_test COMMAND ctrl_frame_test)

add_executable(sender_credit_test ${WORKSPACE}/sender_credit_test.cpp)
target_link_libraries(sender_credit_test PUBLIC transfer_engine gtest
                                                gtest_main)
add_test(NAME sender_credit_test COMMAND sender_credit_test)

# Ordinary RDMA notifications; independent of the CtrlChannel tests below.
add_executable(rdma_native_notify_test ${WORKSPACE}/rdma_native_notify_test.cpp)
target_link_libraries(rdma_native_notify_test PUBLIC transfer_engine gtest
                                                     gtest_main)
if(UNIX AND NOT APPLE)
  target_link_options(rdma_native_notify_test PRIVATE
                      "-Wl,--wrap=ibv_create_comp_channel")
endif()
add_test(NAME rdma_native_notify_test COMMAND rdma_native_notify_test)
set_tests_properties(rdma_native_notify_test PROPERTIES LABELS "rdma" TIMEOUT
                                                        120)

# Real CQ completions through the eventfd. Self-skips without an RDMA device
# or when MC_SLICE_TIMEOUT disables the notification path.
add_executable(rdma_completion_fd_test ${WORKSPACE}/rdma_completion_fd_test.cpp)
target_link_libraries(rdma_completion_fd_test PUBLIC transfer_engine gtest
                                                     gtest_main)
add_test(NAME rdma_completion_fd_test COMMAND rdma_completion_fd_test)
set_tests_properties(rdma_completion_fd_test PROPERTIES LABELS "rdma" TIMEOUT
                                                        120)

# CtrlChannel RDMA notify correctness. Self-skips without RDMA.
add_executable(rdma_notify_test ${WORKSPACE}/rdma_notify_test.cpp)
target_link_libraries(rdma_notify_test PUBLIC transfer_engine gflags::gflags
                                              glog::glog gtest)
add_test(NAME rdma_notify_test COMMAND rdma_notify_test)
set_tests_properties(rdma_notify_test PROPERTIES LABELS "rdma")

# This test verifies endpoint re-establishment in RDMATransport.
add_executable(rdma_endpoint_reestablish_test
               ${WORKSPACE}/rdma_endpoint_reestablish_test.cpp)
target_link_libraries(rdma_endpoint_reestablish_test PUBLIC transfer_engine
                                                            gtest gtest_main)
if(UNIX AND NOT APPLE)
  target_link_options(
    rdma_endpoint_reestablish_test PRIVATE "-Wl,--wrap=ibv_modify_qp"
    "-Wl,--wrap=ibv_query_qp" "-Wl,--wrap=ibv_query_gid"
    "-Wl,--wrap=_ibv_query_gid_ex")
endif()
add_test(NAME rdma_endpoint_reestablish_test
         COMMAND rdma_endpoint_reestablish_test)
set_tests_properties(rdma_endpoint_reestablish_test PROPERTIES LABELS "rdma")

# Regression test for the edge-triggered async event fd: one epoll wakeup must
# drain the whole queue. Wraps ibv_get_async_event to script the event source,
# so it needs no RDMA device. -Wl,--wrap is a GNU ld / lld feature that Apple's
# linker lacks, and the test is meaningless without it, so skip the target there
# rather than build one that calls the real symbols.
if(UNIX AND NOT APPLE)
  add_executable(rdma_async_event_drain_test
                 ${WORKSPACE}/rdma_async_event_drain_test.cpp)
  target_link_libraries(rdma_async_event_drain_test PUBLIC transfer_engine
                                                           gtest gtest_main)
  target_link_options(
    rdma_async_event_drain_test PRIVATE "-Wl,--wrap=ibv_get_async_event"
    "-Wl,--wrap=ibv_ack_async_event")
  add_test(NAME rdma_async_event_drain_test COMMAND rdma_async_event_drain_test)
endif()

# The sleep of the idle notification workers of rdma and rdma_twosided, on fake
# CQs: completion-channel events and poll() are scripted through --wrap, which
# only rewrites calls linked into the executable, so no RDMA device is needed.
if(UNIX
   AND NOT APPLE
   AND NOT BUILD_SHARED_LIBS)
  add_executable(rdma_notify_wait_test ${WORKSPACE}/rdma_notify_wait_test.cpp)
  target_link_libraries(rdma_notify_wait_test PUBLIC transfer_engine gtest
                                                     gtest_main)
  target_link_options(
    rdma_notify_wait_test PRIVATE "-Wl,--wrap=ibv_get_cq_event"
    "-Wl,--wrap=ibv_ack_cq_events" "-Wl,--wrap=poll" "-Wl,--wrap=__poll_chk")
  add_test(NAME rdma_notify_wait_test COMMAND rdma_notify_wait_test)
endif()

if(USE_CXL)
  add_executable(cxl_transport_test ${WORKSPACE}/cxl_transport_test.cpp)
  target_link_libraries(cxl_transport_test PUBLIC transfer_engine gtest
                                                  gtest_main)
  add_test(NAME cxl_transport_test COMMAND cxl_transport_test)
endif()

add_executable(shm_transport_test ${WORKSPACE}/shm_transport_test.cpp)
target_link_libraries(shm_transport_test PUBLIC transfer_engine gtest
                                                gtest_main)
add_test(NAME shm_transport_test COMMAND shm_transport_test)

if(USE_TCP)
  add_executable(shm_transport_e2e_test ${WORKSPACE}/shm_transport_e2e_test.cpp)
  target_link_libraries(shm_transport_e2e_test PUBLIC transfer_engine gtest
                                                      gtest_main)
  add_test(NAME shm_transport_e2e_test COMMAND shm_transport_e2e_test)
endif()

if(USE_NVMEOF)
  # cuFile entry points are faked by the executable; no GPU or SSD is needed.
  add_executable(nvmeof_request_test ${WORKSPACE}/nvmeof_request_test.cpp)
  target_link_libraries(nvmeof_request_test PUBLIC transfer_engine gtest
                                                   gtest_main)
  add_test(NAME nvmeof_request_test COMMAND nvmeof_request_test)

  add_executable(nvmeof_status_test ${WORKSPACE}/nvmeof_status_test.cpp)
  target_link_libraries(nvmeof_status_test PUBLIC transfer_engine gtest
                                                  gtest_main)
  add_test(NAME nvmeof_status_test COMMAND nvmeof_status_test)

  add_executable(nvmeof_transport_test ${WORKSPACE}/nvmeof_transport_test.cpp)
  target_link_libraries(nvmeof_transport_test PUBLIC transfer_engine gtest
                                                     gtest_main)
  # add_test(NAME nvmeof_transport_test COMMAND nvmeof_transport_test)
endif()

if(USE_TCP)
  add_executable(tcp_transport_test ${WORKSPACE}/tcp_transport_test.cpp)
  target_link_libraries(tcp_transport_test PUBLIC transfer_engine gtest
                                                  gtest_main)
  add_test(NAME tcp_transport_test COMMAND tcp_transport_test)

  add_executable(tcp_write_visibility_test
                 ${WORKSPACE}/tcp_write_visibility_test.cpp)
  target_compile_definitions(tcp_write_visibility_test
                             PRIVATE MOONCAKE_TCP_TRANSPORT_TEST_HOOKS)
  target_link_libraries(tcp_write_visibility_test PUBLIC transfer_engine gtest
                                                         gtest_main)
  add_test(NAME tcp_write_visibility_test COMMAND tcp_write_visibility_test)

  add_executable(tcp_socket_options_test
                 ${WORKSPACE}/tcp_socket_options_test.cpp)
  target_compile_definitions(tcp_socket_options_test
                             PRIVATE MOONCAKE_TCP_TRANSPORT_TEST_HOOKS)
  target_link_libraries(tcp_socket_options_test PUBLIC transfer_engine gtest
                                                       gtest_main)
  add_test(NAME tcp_socket_options_test COMMAND tcp_socket_options_test)

  if(USE_CUDA)
    add_executable(tcp_cuda_staging_test ${WORKSPACE}/tcp_cuda_staging_test.cpp)
    target_compile_definitions(tcp_cuda_staging_test
                               PRIVATE MOONCAKE_TCP_TRANSPORT_TEST_HOOKS)
    target_include_directories(tcp_cuda_staging_test
                               PRIVATE ${CUDAToolkit_INCLUDE_DIRS})
    target_link_libraries(tcp_cuda_staging_test PUBLIC transfer_engine gtest
                                                       gtest_main CUDA::cudart)
    add_test(NAME tcp_cuda_staging_test COMMAND tcp_cuda_staging_test)
  endif()

  if(USE_ASCEND
     OR USE_ASCEND_DIRECT
     OR USE_ASCEND_HETEROGENEOUS
     OR USE_UBSHMEM)
    add_executable(tcp_ascend_staging_test
                   ${WORKSPACE}/tcp_ascend_staging_test.cpp)
    target_link_libraries(tcp_ascend_staging_test PUBLIC transfer_engine gtest
                                                         gtest_main)
    add_test(NAME tcp_ascend_staging_test COMMAND tcp_ascend_staging_test)
  endif()
endif()

# Hardware-free unit test for the active-connect circuit-breaker state
# (ConnectPauseTracker is header-only and clock-injectable), runs on every CI
# runner.
add_executable(connect_pause_tracker_test
               ${WORKSPACE}/connect_pause_tracker_test.cpp)
target_link_libraries(connect_pause_tracker_test PUBLIC gtest gtest_main
                                                        pthread)
add_test(NAME connect_pause_tracker_test COMMAND connect_pause_tracker_test)

# Hardware-free unit tests for DmabufExport struct and
# RdmaContext::{exportDmabuf, closeDmabufExport}. Runs on every CI runner — no
# RDMA device or GPU required (host-memory paths only).
add_executable(dmabuf_export_test ${WORKSPACE}/dmabuf_export_test.cpp)
target_link_libraries(dmabuf_export_test PUBLIC transfer_engine gtest
                                                gtest_main)
add_test(NAME dmabuf_export_test COMMAND dmabuf_export_test)
if(USE_CUDA AND NOT USE_HIP)
  # GPU sub-range export test (skipped at runtime without a CUDA device).
  # On a host with a peer-memory module loaded the default is ibv_reg_mr;
  # WITH_NVIDIA_PEERMEM=0 selects the DMA-BUF export under test either way.
  target_include_directories(dmabuf_export_test
                             PRIVATE ${CUDAToolkit_INCLUDE_DIRS})
  target_link_libraries(dmabuf_export_test PUBLIC CUDA::cudart)
  set_tests_properties(dmabuf_export_test PROPERTIES ENVIRONMENT
                                                     "WITH_NVIDIA_PEERMEM=0")
endif()

if(USE_CUDA
   AND USE_INTRA_NVLINK
   AND NOT USE_HIP)
  add_library(intranode_nvlink_fake_cuda SHARED
              ${WORKSPACE}/intranode_nvlink_fake_cuda.cpp)
  target_include_directories(intranode_nvlink_fake_cuda
                             PRIVATE ${CUDAToolkit_INCLUDE_DIRS})
  set_target_properties(
    intranode_nvlink_fake_cuda
    PROPERTIES OUTPUT_NAME cuda
               SOVERSION 1
               LIBRARY_OUTPUT_DIRECTORY
               "${CMAKE_CURRENT_BINARY_DIR}/intranode_nvlink_fake_cuda")
  add_executable(intranode_nvlink_local_registration_test
                 ${WORKSPACE}/intranode_nvlink_local_registration_test.cpp)
  target_compile_options(intranode_nvlink_local_registration_test
                         PRIVATE -UNDEBUG)
  target_link_libraries(
    intranode_nvlink_local_registration_test
    PRIVATE transfer_engine intranode_nvlink_fake_cuda CUDA::cudart)
  add_test(
    NAME intranode_nvlink_local_registration_test
    COMMAND
      bash -c
      "export LD_LIBRARY_PATH=\"$1\${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}\"; exec \"$2\""
      -- $<TARGET_FILE_DIR:intranode_nvlink_fake_cuda>
      $<TARGET_FILE:intranode_nvlink_local_registration_test>)
endif()

if(USE_MNNVL)
  add_executable(nvlink_transport_test ${WORKSPACE}/nvlink_transport_test.cpp)
  target_link_libraries(nvlink_transport_test PUBLIC transfer_engine gtest
                                                     gtest_main)
  add_test(NAME nvlink_transport_test
           COMMAND ${CMAKE_COMMAND} -E env GTEST_FILTER=NvlinkTransportTest.*
                   $<TARGET_FILE:nvlink_transport_test>)
  set_tests_properties(nvlink_transport_test PROPERTIES LABELS "nvlink_gpu")

  if(USE_CUDA AND NOT USE_HIP)
    add_test(
      NAME nvlink_host_numa_registration_test
      COMMAND
        ${CMAKE_COMMAND} -E env --unset=MC_USE_NVLINK_IPC
        GTEST_FILTER=NvlinkHostNumaRegistrationTest.*
        $<TARGET_FILE:nvlink_transport_test>)
    set_tests_properties(nvlink_host_numa_registration_test
                         PROPERTIES LABELS "nvlink_vmm_unit")

    add_executable(nvlink_host_numa_allocation_test
                   ${WORKSPACE}/nvlink_host_numa_allocation_test.cpp)
    target_link_libraries(nvlink_host_numa_allocation_test
                          PUBLIC transfer_engine gtest gtest_main)
    add_test(NAME nvlink_host_numa_allocation_test
             COMMAND nvlink_host_numa_allocation_test)
    set_tests_properties(nvlink_host_numa_allocation_test
                         PROPERTIES LABELS "nvlink_vmm_unit")

    # --wrap only rewrites references linked into the executable, so the test
    # needs a static transfer_engine.
    if(UNIX
       AND NOT APPLE
       AND NOT BUILD_SHARED_LIBS)
      # GPU-free: the CUDA calls on the submit path are wrapped at link time
      # and IPC opens and batch copies go through a fake policy.
      add_executable(nvlink_submit_atomicity_test
                     ${WORKSPACE}/nvlink_submit_atomicity_test.cpp)
      target_link_libraries(nvlink_submit_atomicity_test
                            PUBLIC transfer_engine gtest gtest_main)
      foreach(
        cuda_symbol
        cudaGetDevice
        cudaSetDevice
        cudaPointerGetAttributes
        cudaEventCreateWithFlags
        cudaEventRecord
        cudaEventSynchronize
        cudaEventDestroy
        cudaStreamCreateWithFlags
        cudaStreamDestroy
        cudaStreamQuery)
        target_link_options(nvlink_submit_atomicity_test PRIVATE
                            "-Wl,--wrap=${cuda_symbol}")
      endforeach()
      add_test(NAME nvlink_submit_atomicity_test
               COMMAND nvlink_submit_atomicity_test)
    endif()
  endif()
endif()

# IntraNode NVLink has its own build switch; do not tie this GPU-free regression
# to classic NvlinkTransport's USE_MNNVL setting.
if(USE_INTRA_NVLINK
   AND USE_CUDA
   AND NOT USE_HIP
   AND UNIX
   AND NOT APPLE
   AND NOT BUILD_SHARED_LIBS)
  add_executable(intranode_nvlink_remap_test
                 ${WORKSPACE}/intranode_nvlink_remap_test.cpp)
  target_link_libraries(intranode_nvlink_remap_test PUBLIC transfer_engine
                                                           gtest gtest_main)
  foreach(cuda_symbol cudaGetDevice cudaSetDevice cudaIpcOpenMemHandle
                      cudaIpcCloseMemHandle)
    target_link_options(intranode_nvlink_remap_test PRIVATE
                        "-Wl,--wrap=${cuda_symbol}")
  endforeach()
  add_test(NAME intranode_nvlink_remap_test COMMAND intranode_nvlink_remap_test)
endif()

# Hardware-free unit test for IntraNodeNvlinkTransport sub-allocation alias
# refcounting.
add_executable(intranode_nvlink_alias_tracker_test
               ${WORKSPACE}/intranode_nvlink_alias_tracker_test.cpp)
target_include_directories(intranode_nvlink_alias_tracker_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
target_link_libraries(intranode_nvlink_alias_tracker_test PRIVATE gtest
                                                                  gtest_main)
add_test(NAME intranode_nvlink_alias_tracker_test
         COMMAND intranode_nvlink_alias_tracker_test)

if(USE_INTRA_NVLINK)
  add_executable(intranode_nvlink_alias_test
                 ${WORKSPACE}/intranode_nvlink_alias_test.cpp)
  target_link_libraries(intranode_nvlink_alias_test PUBLIC transfer_engine
                                                           gtest CUDA::cudart)
  add_test(NAME intranode_nvlink_alias_test COMMAND intranode_nvlink_alias_test)
  set_tests_properties(intranode_nvlink_alias_test PROPERTIES LABELS
                                                              "nvlink_gpu")
  add_executable(intranode_nvlink_publish_failure_test
                 ${WORKSPACE}/intranode_nvlink_publish_failure_test.cpp)
  target_link_libraries(intranode_nvlink_publish_failure_test
                        PUBLIC transfer_engine gtest gtest_main CUDA::cudart)
  add_test(NAME intranode_nvlink_publish_failure_test
           COMMAND intranode_nvlink_publish_failure_test)
  set_tests_properties(intranode_nvlink_publish_failure_test
                       PROPERTIES LABELS "nvlink_gpu")
endif()

if(USE_HIP)
  add_executable(hip_transport_test ${WORKSPACE}/hip_transport_test.cpp)
  target_link_libraries(hip_transport_test PUBLIC transfer_engine gtest
                                                  gtest_main)
  add_test(NAME hip_transport_test COMMAND hip_transport_test)

  add_executable(hip_stream_pool_test ${WORKSPACE}/hip_stream_pool_test.cpp)
  target_link_libraries(hip_stream_pool_test PUBLIC transfer_engine gtest
                                                    gtest_main)
  foreach(priority default high invalid)
    add_test(NAME hip_stream_pool_${priority}_test
             COMMAND ${CMAKE_COMMAND} -E env MC_HIP_STREAM_PRIORITY=${priority}
                     $<TARGET_FILE:hip_stream_pool_test>)
  endforeach()
  add_test(NAME hip_stream_pool_unset_test
           COMMAND ${CMAKE_COMMAND} -E env --unset=MC_HIP_STREAM_PRIORITY
                   $<TARGET_FILE:hip_stream_pool_test>)
endif()

if(USE_UBSHMEM)
  add_executable(ubshmem_transport_test ${WORKSPACE}/ubshmem_transport_test.cpp)
  target_link_libraries(ubshmem_transport_test PUBLIC transfer_engine gtest
                                                      gtest_main ascendcl)
  add_test(NAME ubshmem_transport_test COMMAND ubshmem_transport_test)
endif()

if(USE_EFA)
  add_executable(efa_transport_test ${WORKSPACE}/efa_transport_test.cpp)
  target_link_libraries(efa_transport_test PUBLIC transfer_engine gtest
                                                  gtest_main)
  add_test(NAME efa_transport_test COMMAND efa_transport_test)

  add_executable(efa_select_device_test ${WORKSPACE}/efa_select_device_test.cpp)
  target_link_libraries(efa_select_device_test PUBLIC transfer_engine gtest
                                                      gtest_main)
  add_test(NAME efa_select_device_test COMMAND efa_select_device_test)

  add_executable(efa_mr_key_test ${WORKSPACE}/efa_mr_key_test.cpp)
  target_link_libraries(efa_mr_key_test PUBLIC transfer_engine gtest gtest_main)
  add_test(NAME efa_mr_key_test COMMAND efa_mr_key_test)

  add_executable(efa_discovery_test ${WORKSPACE}/efa_discovery_test.cpp)
  target_link_libraries(efa_discovery_test PUBLIC transfer_engine gtest
                                                  gtest_main)
  add_test(NAME efa_discovery_test COMMAND efa_discovery_test)

  add_executable(efa_stale_segment_desc_test
                 ${WORKSPACE}/efa_stale_segment_desc_test.cpp)
  target_link_libraries(efa_stale_segment_desc_test PUBLIC transfer_engine
                                                           gtest gtest_main)
  add_test(NAME efa_stale_segment_desc_test COMMAND efa_stale_segment_desc_test)

  # Compiles the real EfaEndPoint source against the test-only
  # RPC/address-vector fakes in efa_endpoint_handshake_fakes/ (shadowed
  # efa_context.h via -iquote), so the endpoint locking and generation logic
  # runs without an EFA device. Bounded: a locking regression must fail, not
  # hang the test runner.
  add_executable(
    efa_endpoint_handshake_test
    ${WORKSPACE}/efa_endpoint_handshake_test.cpp
    ${CMAKE_SOURCE_DIR}/mooncake-transfer-engine/src/transport/efa_transport/efa_endpoint.cpp
  )
  target_compile_options(
    efa_endpoint_handshake_test
    PRIVATE -iquote${WORKSPACE}/efa_endpoint_handshake_fakes)
  # The test builds efa_endpoint.cpp against fake EFA headers and does not link
  # transfer_engine, so it does not inherit the include path of the generated
  # mooncake_te_build_config.h, which transport.h includes.
  target_include_directories(
    efa_endpoint_handshake_test
    PRIVATE $<TARGET_PROPERTY:transfer_engine,INTERFACE_INCLUDE_DIRECTORIES>)
  target_link_libraries(
    efa_endpoint_handshake_test PUBLIC glog::glog gflags::gflags gtest
                                       gtest_main pthread)
  add_test(NAME efa_endpoint_handshake_test COMMAND efa_endpoint_handshake_test)
  set_tests_properties(efa_endpoint_handshake_test PROPERTIES TIMEOUT 120)

  add_executable(efa_c_api_test ${WORKSPACE}/efa_c_api_test.cpp)
  target_link_libraries(efa_c_api_test PUBLIC transfer_engine gtest gtest_main)
  add_test(NAME efa_c_api_test COMMAND efa_c_api_test)

  add_executable(efa_remote_accessible_test
                 ${WORKSPACE}/efa_remote_accessible_test.cpp)
  target_link_libraries(efa_remote_accessible_test PUBLIC transfer_engine gtest
                                                          gtest_main)
  add_test(NAME efa_remote_accessible_test COMMAND efa_remote_accessible_test)

  add_executable(efa_single_nic_large_mr_test
                 ${WORKSPACE}/efa_single_nic_large_mr_test.cpp)
  target_link_libraries(efa_single_nic_large_mr_test
                        PUBLIC transfer_engine gflags::gflags glog::glog)

  add_executable(efa_large_mr_test ${WORKSPACE}/efa_large_mr_test.cpp)
  target_link_libraries(efa_large_mr_test PUBLIC transfer_engine gtest
                                                 gtest_main)
  # No add_test(): needs EFA hardware plus MC_MAX_MR_SIZE=67108864 in the
  # environment, same as rdma_large_mr_test.

  add_executable(efa_transfer_test ${WORKSPACE}/efa_transfer_test.cpp)
  target_link_libraries(efa_transfer_test PUBLIC transfer_engine gflags::gflags
                                                 glog::glog)

  # GPU (CUDA device memory) loopback test — reproduces the EFA SHM intra-node
  # segfault on FI_HMEM_CUDA buffers (ofiwg/libfabric#12328) and validates
  # EfaContext::tryLoopbackCopy.  Needs CUDA headers/libs.
  if(USE_CUDA)
    add_executable(efa_gpu_loopback_test ${WORKSPACE}/efa_gpu_loopback_test.cpp)
    # Resolve CUDA include dirs / runtime via CUDAToolkit instead of a hardcoded
    # /usr/local/cuda/include, so the test builds wherever CUDA lives (e.g. the
    # DLAMI pip venv layout).  find_package is idempotent and may not have run
    # yet in this scope (top-level only calls it under WITH_EP), so request it
    # here; fall back to the legacy path if the module variant is unavailable.
    find_package(CUDAToolkit QUIET)
    if(CUDAToolkit_FOUND)
      target_include_directories(efa_gpu_loopback_test
                                 PRIVATE ${CUDAToolkit_INCLUDE_DIRS})
      target_link_libraries(
        efa_gpu_loopback_test PUBLIC transfer_engine gtest gtest_main
                                     CUDA::cudart)
    else()
      target_include_directories(efa_gpu_loopback_test
                                 PRIVATE /usr/local/cuda/include)
      target_link_libraries(efa_gpu_loopback_test PUBLIC transfer_engine gtest
                                                         gtest_main cudart)
    endif()
    add_test(NAME efa_gpu_loopback_test COMMAND efa_gpu_loopback_test)
  endif()
endif()

if(USE_CXI)
  add_executable(cxi_transport_test ${WORKSPACE}/cxi_transport_test.cpp)
  add_executable(cxi_transfer_test ${WORKSPACE}/cxi_transfer_test.cpp)
  add_executable(cxi_unit_tests ${WORKSPACE}/cxi_unit_tests.cpp)
  target_link_libraries(cxi_transport_test PUBLIC transfer_engine gtest
                                                  gtest_main)
  target_link_libraries(cxi_transfer_test PUBLIC transfer_engine gtest
                                                 gtest_main)
  target_link_libraries(cxi_unit_tests PUBLIC transfer_engine gtest gtest_main)
  add_test(NAME cxi_transport_test COMMAND cxi_transport_test)
  add_test(NAME cxi_unit_tests COMMAND cxi_unit_test)
endif()

# UB transport test with URMA endpoint and mock support
if(USE_UB)
  add_executable(ub_transport_test ${WORKSPACE}/ub_transport_test.cpp)
  target_link_libraries(ub_transport_test PUBLIC transfer_engine gtest
                                                 gtest_main glog::glog pthread)
  target_include_directories(ub_transport_test PRIVATE ${urma_INCLUDE_DIR})
  # Built but not registered with ctest: this test may still have race
  # conditions and other stability issues, so keep it out of CI for now. Run
  # manually with ./ub_transport_test. add_test(NAME ub_transport_test COMMAND
  # ub_transport_test)

  # Hardware-free unit tests for #3503 (auto-chunking registrations larger than
  # max_seg_size and splitting cross-BufferDesc transfers).
  add_executable(ub_large_seg_unit_test ${WORKSPACE}/ub_large_seg_unit_test.cpp)
  target_link_libraries(
    ub_large_seg_unit_test PUBLIC transfer_engine gtest gtest_main glog::glog
                                  pthread)
  target_include_directories(ub_large_seg_unit_test PRIVATE ${urma_INCLUDE_DIR})
  add_test(NAME ub_large_seg_unit_test COMMAND ub_large_seg_unit_test)

  # Device identity when a UB device fails to initialize (#6053). The end-to-end
  # case needs the mock URMA device, so skip it when linking real liburma.
  if(NOT URMA_LIBRARY)
    add_executable(ub_device_identity_test
                   ${WORKSPACE}/ub_device_identity_test.cpp)
    target_link_libraries(
      ub_device_identity_test PUBLIC transfer_engine gtest gtest_main
                                     glog::glog pthread)
    target_include_directories(ub_device_identity_test
                               PRIVATE ${urma_INCLUDE_DIR})
    add_test(NAME ub_device_identity_test COMMAND ub_device_identity_test)

    add_executable(ub_context_cleanup_test
                   ${WORKSPACE}/ub_context_cleanup_test.cpp)
    target_link_libraries(
      ub_context_cleanup_test PRIVATE transfer_engine gtest gtest_main
                                      glog::glog pthread)
    target_include_directories(
      ub_context_cleanup_test
      PRIVATE ${urma_INCLUDE_DIR}
              ${WORKSPACE}/../src/transport/kunpeng_transport/urma)
    add_test(NAME ub_context_cleanup_test COMMAND ub_context_cleanup_test)
  endif()
endif()

if(USE_SUNRISE)
  add_executable(sunrise_link_transport_test
                 ${WORKSPACE}/sunrise_link_transport_test.cpp)
  target_include_directories(sunrise_link_transport_test
                             PRIVATE ${MC_TANGRT_ROOT}/include)
  target_link_libraries(
    sunrise_link_transport_test
    PUBLIC transfer_engine gtest gtest_main
           ${MC_TANGRT_ROOT}/lib/libtangrt_shared.so
           ${MC_TANGRT_ROOT}/lib/libptml_shared.so dl)
  add_test(NAME sunrise_link_transport_test COMMAND sunrise_link_transport_test)

  add_executable(sunrise_link_transport_runtime_test
                 ${WORKSPACE}/sunrise_link_transport_runtime_test.cpp)
  target_include_directories(sunrise_link_transport_runtime_test
                             PRIVATE ${MC_TANGRT_ROOT}/include)
  target_link_libraries(
    sunrise_link_transport_runtime_test
    PUBLIC transfer_engine gtest gtest_main
           ${MC_TANGRT_ROOT}/lib/libtangrt_shared.so
           ${MC_TANGRT_ROOT}/lib/libptml_shared.so dl)
  add_test(NAME sunrise_link_transport_runtime_test
           COMMAND sunrise_link_transport_runtime_test)

  add_executable(sunrise_link_transport_unit_test
                 ${WORKSPACE}/sunrise_link_transport_unit_test.cpp)
  target_include_directories(sunrise_link_transport_unit_test
                             PRIVATE ${MC_TANGRT_ROOT}/include)
  target_link_libraries(
    sunrise_link_transport_unit_test
    PUBLIC transfer_engine gtest gtest_main
           ${MC_TANGRT_ROOT}/lib/libtangrt_shared.so
           ${MC_TANGRT_ROOT}/lib/libptml_shared.so dl)
  add_test(NAME sunrise_link_transport_unit_test
           COMMAND sunrise_link_transport_unit_test)

  add_executable(sunrise_allocator_test ${WORKSPACE}/sunrise_allocator_test.cpp)
  target_include_directories(sunrise_allocator_test
                             PRIVATE ${MC_TANGRT_ROOT}/include)
  target_link_libraries(
    sunrise_allocator_test
    PUBLIC transfer_engine gtest gtest_main
           ${MC_TANGRT_ROOT}/lib/libtangrt_shared.so
           ${MC_TANGRT_ROOT}/lib/libptml_shared.so dl)
  add_test(NAME sunrise_allocator_test COMMAND sunrise_allocator_test)

  add_executable(sunrise_link_copy_test ${WORKSPACE}/sunrise_link_copy_test.cpp)
  target_include_directories(sunrise_link_copy_test
                             PRIVATE ${MC_TANGRT_ROOT}/include)
  target_link_libraries(
    sunrise_link_copy_test
    PUBLIC transfer_engine gtest gtest_main
           ${MC_TANGRT_ROOT}/lib/libtangrt_shared.so
           ${MC_TANGRT_ROOT}/lib/libptml_shared.so dl)
  add_test(NAME sunrise_link_copy_test COMMAND sunrise_link_copy_test)
endif()

add_executable(transfer_metadata_test ${WORKSPACE}/transfer_metadata_test.cpp)
target_link_libraries(transfer_metadata_test PUBLIC transfer_engine gtest
                                                    gtest_main)
add_test(NAME transfer_metadata_test COMMAND transfer_metadata_test)

# Connection-lifecycle tests for the redis metadata storage plugin. Uses an
# in-process RESP fake, so no redis server is required.
if(USE_REDIS)
  add_executable(transfer_metadata_redis_plugin_test
                 ${WORKSPACE}/transfer_metadata_redis_plugin_test.cpp)
  target_link_libraries(transfer_metadata_redis_plugin_test
                        PUBLIC transfer_engine gtest glog::glog)
  add_test(NAME transfer_metadata_redis_plugin_test
           COMMAND transfer_metadata_redis_plugin_test)
endif()

add_executable(config_test ${WORKSPACE}/config_test.cpp)
target_link_libraries(config_test PUBLIC transfer_engine gtest gtest_main)
add_test(NAME config_test COMMAND config_test)

add_executable(glog_preinitialized_test
               ${WORKSPACE}/glog_preinitialized_test.cpp)
target_link_libraries(glog_preinitialized_test PUBLIC transfer_engine gtest
                                                      gtest_main glog::glog)
add_test(NAME glog_preinitialized_test COMMAND glog_preinitialized_test)

add_executable(rdma_gid_probe_test ${WORKSPACE}/rdma_gid_probe_test.cpp)
target_link_libraries(rdma_gid_probe_test PUBLIC transfer_engine gtest
                                                 gtest_main)
add_test(NAME rdma_gid_probe_test COMMAND rdma_gid_probe_test)

add_executable(multi_transport_locality_test
               ${WORKSPACE}/multi_transport_locality_test.cpp)
target_link_libraries(multi_transport_locality_test PUBLIC transfer_engine
                                                           gtest gtest_main)
add_test(NAME multi_transport_locality_test
         COMMAND multi_transport_locality_test)

add_executable(rdma_context_reprobe_test
               ${WORKSPACE}/rdma_context_reprobe_test.cpp)
target_link_libraries(rdma_context_reprobe_test PUBLIC transfer_engine gtest
                                                       gtest_main)
add_test(NAME rdma_context_reprobe_test COMMAND rdma_context_reprobe_test)

add_executable(rdma_unregister_retry_test
               ${WORKSPACE}/rdma_unregister_retry_test.cpp)
target_link_libraries(rdma_unregister_retry_test PUBLIC transfer_engine gtest
                                                        gtest_main)
add_test(NAME rdma_unregister_retry_test COMMAND rdma_unregister_retry_test)

add_executable(rdma_registration_lease_test
               ${WORKSPACE}/rdma_registration_lease_test.cpp)
target_link_libraries(rdma_registration_lease_test PUBLIC transfer_engine gtest
                                                          gtest_main)
add_test(NAME rdma_registration_lease_test COMMAND rdma_registration_lease_test)

# Pending-cleanup state machine after a failed unregister (pending_dereg_ vs
# pending_republish_). Interposes libibverbs, so no RDMA device or metadata
# server is needed.
add_executable(rdma_unregister_republish_test
               ${WORKSPACE}/rdma_unregister_republish_test.cpp)
target_link_libraries(rdma_unregister_republish_test PUBLIC transfer_engine
                                                            gtest gtest_main)
add_test(NAME rdma_unregister_republish_test
         COMMAND rdma_unregister_republish_test)

# HugeTLB narrow-first registration with interposed libibverbs (misaligned
# ranges fail with EINVAL). Needs no NIC, but self-skips without two reserved
# 2 MiB hugepages.
add_executable(rdma_hugetlb_subview_fake_mr_test
               ${WORKSPACE}/rdma_hugetlb_subview_fake_mr_test.cpp)
target_link_libraries(rdma_hugetlb_subview_fake_mr_test PUBLIC transfer_engine
                                                               gtest gtest_main)
add_test(NAME rdma_hugetlb_subview_fake_mr_test
         COMMAND rdma_hugetlb_subview_fake_mr_test)

add_executable(rdma_memory_location_test
               ${WORKSPACE}/rdma_memory_location_test.cpp)
target_link_libraries(rdma_memory_location_test PUBLIC transfer_engine gtest
                                                       gtest_main)
add_test(NAME rdma_memory_location_test COMMAND rdma_memory_location_test)

add_executable(rdma_transport_submit_task_test
               ${WORKSPACE}/rdma_transport_submit_task_test.cpp)
target_link_libraries(rdma_transport_submit_task_test PUBLIC transfer_engine
                                                             gtest gtest_main)
add_test(NAME rdma_transport_submit_task_test
         COMMAND rdma_transport_submit_task_test)

add_executable(rdma_buffer_range_index_test
               ${WORKSPACE}/rdma_buffer_range_index_test.cpp)
target_link_libraries(rdma_buffer_range_index_test PUBLIC transfer_engine gtest
                                                          gtest_main)
add_test(NAME rdma_buffer_range_index_test COMMAND rdma_buffer_range_index_test)

add_executable(rdma_batch_reuse_test ${WORKSPACE}/rdma_batch_reuse_test.cpp)
target_link_libraries(rdma_batch_reuse_test PUBLIC transfer_engine gtest
                                                   gtest_main)
add_test(NAME rdma_batch_reuse_test COMMAND rdma_batch_reuse_test)

add_executable(multi_transport_batch_test
               ${WORKSPACE}/multi_transport_batch_test.cpp)
target_link_libraries(multi_transport_batch_test PUBLIC transfer_engine gtest
                                                        gtest_main)
add_test(NAME multi_transport_batch_test COMMAND multi_transport_batch_test)

add_executable(topology_test ${WORKSPACE}/topology_test.cpp)
target_link_libraries(topology_test PUBLIC transfer_engine gtest gtest_main)
add_test(NAME topology_test COMMAND topology_test)

add_executable(memory_location_test ${WORKSPACE}/memory_location_test.cpp)
target_link_libraries(memory_location_test PUBLIC transfer_engine gtest
                                                  gtest_main)
add_test(NAME memory_location_test COMMAND memory_location_test)

add_executable(common_test ${WORKSPACE}/common_test.cpp)
target_link_libraries(common_test PUBLIC transfer_engine gtest gtest_main)
add_test(NAME common_test COMMAND common_test)

if(USE_ASCEND_DIRECT)
  # ascend_allocator.so API: config provider precedence, runtime flags, host
  # allocation/free, ASCEND_USE_SHMEM handle publication. ACL calls are mocked
  # in the test file.
  add_executable(ascend_allocator_test ${WORKSPACE}/ascend_allocator_test.cpp)
  target_link_libraries(ascend_allocator_test PUBLIC ascend_allocator gtest
                                                     gtest_main)
  add_test(NAME ascend_allocator_test COMMAND ascend_allocator_test)
endif()

if(USE_ASCEND_DIRECT)
  # AscendDirectTransport unit test with mock implementations Mock
  # implementations are included in the test file via anonymous namespace
  add_executable(ascend_direct_transport_test
                 ${WORKSPACE}/ascend_direct_transport_test.cpp)
  target_link_libraries(
    ascend_direct_transport_test PUBLIC transfer_engine gtest gtest_main
                                        metadef glog::glog)
  # Allow shared library undefined symbols (Ascend libraries have circular deps).
  set_target_properties(ascend_direct_transport_test
                        PROPERTIES LINK_FLAGS "-Wl,--allow-shlib-undefined")

  add_test(NAME ascend_direct_transport_test
           COMMAND ascend_direct_transport_test)
endif()

# This multi-protocol test directly uses CxlTransport and requires its backend.
if(ENABLE_MULTI_PROTOCOL AND USE_CXL)
  add_executable(mp_transport_test ${WORKSPACE}/mp_transport_test.cpp)
  target_link_libraries(mp_transport_test PUBLIC transfer_engine gtest
                                                 gtest_main)
  add_test(NAME mp_transport_test COMMAND mp_transport_test)
endif()

add_executable(graceful_shutdown_test ${WORKSPACE}/graceful_shutdown_test.cpp)
target_link_libraries(graceful_shutdown_test PUBLIC transfer_engine gtest)
add_test(NAME graceful_shutdown_test COMMAND graceful_shutdown_test)

add_executable(show_links_test ${WORKSPACE}/show_links_test.cpp)
target_link_libraries(show_links_test PUBLIC transfer_engine gtest gtest_main)
add_test(NAME show_links_test COMMAND show_links_test)

# The NCCL transport library target compiles only host-side setup, while the
# CUDA example that includes the device helpers is opt-in. This probe
# instantiates one consumer kernel against both header-only NCCL and IBGDA
# helpers so a call-shape regression fails the build. Keep nvcc optional for
# host-only DeviceTransport builds that consume JIT kernels.
if(USE_NCCL_DEVICE AND NOT USE_CXI)
  if(CMAKE_VERSION VERSION_LESS 3.18)
    message(STATUS "Skipping NCCL/IBGDA device API compatibility compile test: "
                   "CMake 3.18+ is required for CUDA C++17")
  else()
    include(CheckLanguage)
    check_language(CUDA)
    if(CMAKE_CUDA_COMPILER)
      enable_language(CUDA)
      add_library(device_backend_api_compatibility_test OBJECT
                  ${WORKSPACE}/device_backend_api_compatibility_test.cu)
      target_include_directories(device_backend_api_compatibility_test
                                 PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
      target_link_libraries(device_backend_api_compatibility_test
                            PRIVATE NCCL::nccl)
      target_compile_options(
        device_backend_api_compatibility_test
        PRIVATE $<$<COMPILE_LANGUAGE:CUDA>:--expt-relaxed-constexpr>)
      set_target_properties(
        device_backend_api_compatibility_test
        PROPERTIES CUDA_STANDARD 17
                   CUDA_STANDARD_REQUIRED ON
                   CUDA_EXTENSIONS OFF)
    else()
      message(
        STATUS "Skipping NCCL/IBGDA device API compatibility compile test: "
               "nvcc not found")
    endif()
  endif()
endif()

add_executable(batch_counter_wait_test ${WORKSPACE}/batch_counter_wait_test.cpp)
target_link_libraries(batch_counter_wait_test PUBLIC transfer_engine gtest
                                                     gtest_main)
add_test(NAME batch_counter_wait_test COMMAND batch_counter_wait_test)

add_executable(rdma_destination_local_test
               ${WORKSPACE}/rdma_destination_local_test.cpp)
target_link_libraries(rdma_destination_local_test PUBLIC transfer_engine gtest
                                                         gtest_main)
add_test(NAME rdma_destination_local_test COMMAND rdma_destination_local_test)

# MC_RDMA_NIC_SELECTION: hardware-free map, knob and sparse-MR routing tests.
add_executable(rdma_nic_selection_test ${WORKSPACE}/rdma_nic_selection_test.cpp)
target_link_libraries(rdma_nic_selection_test PUBLIC transfer_engine gtest
                                                     gtest_main)
add_test(NAME rdma_nic_selection_test COMMAND rdma_nic_selection_test)

# Needs GPUs and RDMA NICs; skips unless MC_RUN_RDMA_GPU_TESTS is set.
if(USE_CUDA OR USE_HIP)
  add_executable(rdma_local_nic_gpu_test
                 ${WORKSPACE}/rdma_local_nic_gpu_test.cpp)
  target_link_libraries(rdma_local_nic_gpu_test PUBLIC transfer_engine gtest
                                                       gtest_main)
  add_test(NAME rdma_local_nic_gpu_test COMMAND rdma_local_nic_gpu_test)
  set_tests_properties(rdma_local_nic_gpu_test PROPERTIES LABELS "rdma;gpu")
endif()

if(COMMAND mooncake_set_heavy_compile_target)
  mooncake_set_heavy_compile_target(tcp_write_visibility_test)
endif()
