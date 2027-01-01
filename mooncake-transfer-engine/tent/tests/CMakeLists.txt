# TENT Tests and Examples tent_metrics_example and deadline_promotion_bench are
# not add_test targets. tent/benchmark/hip_bandwidth_bench.cpp is a standalone
# hipcc program.

add_executable(tent_diagnostic_test diagnostic_test.cpp)
target_link_libraries(tent_diagnostic_test PRIVATE tent_diagnostics gtest
                                                   gtest_main)
target_include_directories(tent_diagnostic_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
add_test(NAME tent_diagnostic_test COMMAND tent_diagnostic_test)

find_package(Python3 REQUIRED COMPONENTS Interpreter)
add_test(NAME tent_cli_test
         COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/cli_test.py
                 $<TARGET_FILE:tent_cli>)

# TENT Metrics Example
add_executable(tent_metrics_example tent_metrics_example.cpp)
# asio_shared must be linked explicitly for executables:
# ASIO_SEPARATE_COMPILATION mode requires that any binary using ASIO symbols
# links against the shared asio implementation directly. Libraries
# (tent_metrics, tent_interface) get it transitively; executables need it
# explicit.
target_link_libraries(
  tent_metrics_example PRIVATE tent_metrics tent_common asio_shared glog::glog
                               ibverbs)
target_include_directories(tent_metrics_example
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)

# TENT Metrics Config Loader Unit Test
add_executable(metrics_config_loader_test metrics_config_loader_test.cpp)
target_link_libraries(
  metrics_config_loader_test PRIVATE tent_metrics tent_common gtest gtest_main
                                     glog::glog)
target_include_directories(metrics_config_loader_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
add_test(NAME metrics_config_loader_test COMMAND metrics_config_loader_test)

# TENT configuration lifecycle foundation test. This target deliberately links
# only tent_common so it remains independent of transport hardware and runtime
# services.
add_executable(config_lifecycle_test config_lifecycle_test.cpp)
target_link_libraries(config_lifecycle_test PRIVATE tent_common gtest
                                                    gtest_main)
target_include_directories(config_lifecycle_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
add_test(NAME config_lifecycle_test COMMAND config_lifecycle_test)

# TENT Metrics HTTP server test: validates that initialize() detects a busy
# metrics port and degrades to log-only metrics instead of falsely reporting a
# listening endpoint.
add_executable(tent_metrics_http_server_test metrics_http_server_test.cpp)
target_link_libraries(tent_metrics_http_server_test
                      PRIVATE tent_metrics tent_common gtest gtest_main)
if(TARGET asio_shared)
  target_link_libraries(tent_metrics_http_server_test PRIVATE asio_shared)
endif()
target_include_directories(tent_metrics_http_server_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
add_test(NAME tent_metrics_http_server_test
         COMMAND tent_metrics_http_server_test)

# TENT Metrics recording test: drives a real TransferEngineImpl with a
# FakeTransport and asserts that counters/histograms move correctly via the JSON
# output. Covers completed/failed/infeasible-deadline recording and histogram
# bucket invariants. Compiles to a stub test when metrics are disabled at
# compile time.
add_executable(tent_metrics_recording_test metrics_recording_test.cpp)
target_link_libraries(tent_metrics_recording_test
                      PRIVATE gtest gtest_main tent_link_group glog::glog)
if(TARGET asio_shared)
  target_link_libraries(tent_metrics_recording_test PRIVATE asio_shared)
endif()
target_include_directories(tent_metrics_recording_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
add_test(NAME tent_metrics_recording_test COMMAND tent_metrics_recording_test)

add_executable(admission_queue_test admission_queue_test.cpp
                                    ../src/runtime/admission_queue.cpp)
target_link_libraries(admission_queue_test PRIVATE tent_common gtest gtest_main)
target_include_directories(admission_queue_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
add_test(NAME admission_queue_test COMMAND admission_queue_test)

add_executable(receiver_credit_test receiver_credit_test.cpp
                                    ../src/runtime/receiver_credit.cpp)
target_link_libraries(receiver_credit_test PRIVATE tent_common gtest gtest_main)
target_include_directories(receiver_credit_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
add_test(NAME receiver_credit_test COMMAND receiver_credit_test)

add_executable(bw_arbitration_test bw_arbitration_test.cpp)
target_link_libraries(bw_arbitration_test PRIVATE tent_common gtest gtest_main)
target_include_directories(bw_arbitration_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
add_test(NAME bw_arbitration_test COMMAND bw_arbitration_test)

# Reproducible hot-path microbenchmark; intentionally not registered with ctest.
# Run manually when changing deadline promotion partitioning.
add_executable(deadline_promotion_bench deadline_promotion_bench.cpp
                                        ../src/runtime/admission_queue.cpp)
target_link_libraries(deadline_promotion_bench PRIVATE tent_common)
target_include_directories(deadline_promotion_bench
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)

add_executable(promotion_policy_test promotion_policy_test.cpp)
target_link_libraries(promotion_policy_test PRIVATE tent_common gtest
                                                    gtest_main)
target_include_directories(promotion_policy_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
add_test(NAME promotion_policy_test COMMAND promotion_policy_test)

add_executable(bounded_mpsc_queue_test bounded_mpsc_queue_test.cpp)
target_link_libraries(bounded_mpsc_queue_test PRIVATE tent_common gtest
                                                      gtest_main)
target_include_directories(bounded_mpsc_queue_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
add_test(NAME bounded_mpsc_queue_test COMMAND bounded_mpsc_queue_test)

add_executable(rdma_cancel_test rdma_cancel_test.cpp ../src/runtime/slab.cpp)
target_link_libraries(rdma_cancel_test PRIVATE tent_common gtest gtest_main)
target_include_directories(rdma_cancel_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
add_test(NAME rdma_cancel_test COMMAND rdma_cancel_test)

add_executable(thread_local_storage_test thread_local_storage_test.cpp)
target_link_libraries(thread_local_storage_test PRIVATE gtest gtest_main)
target_include_directories(thread_local_storage_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
add_test(NAME thread_local_storage_test COMMAND thread_local_storage_test)

add_executable(slab_test slab_test.cpp ../src/runtime/slab.cpp)
target_link_libraries(slab_test PRIVATE gtest gtest_main)
target_include_directories(slab_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
add_test(NAME slab_test COMMAND slab_test)

add_executable(tent_rw_spinlock_test rw_spinlock_test.cpp)
target_link_libraries(tent_rw_spinlock_test PRIVATE gtest gtest_main)
target_include_directories(tent_rw_spinlock_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
add_test(NAME tent_rw_spinlock_test COMMAND tent_rw_spinlock_test)

add_executable(tent_ip_utils_test ip_utils_test.cpp)
target_link_libraries(tent_ip_utils_test PRIVATE tent_common gtest gtest_main)
target_include_directories(tent_ip_utils_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
add_test(NAME tent_ip_utils_test COMMAND tent_ip_utils_test)

# RedisMetaStore thread-safety test: drives the real get()/set()/remove() code
# paths against a fake command runner (no live Redis), asserting that
# client_mutex_ serializes concurrent access and that get() preserves binary
# values with embedded NULs. Only built when hiredis is available.
if(TARGET metastore_redis)
  add_executable(tent_redis_metastore_test redis_metastore_test.cpp)
  target_link_libraries(
    tent_redis_metastore_test PRIVATE metastore_redis tent_common gtest
                                      gtest_main glog)
  target_include_directories(tent_redis_metastore_test
                             PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
  add_test(NAME tent_redis_metastore_test COMMAND tent_redis_metastore_test)
endif()

add_executable(tent_qp_pool_layout_test qp_pool_layout_test.cpp)
target_link_libraries(tent_qp_pool_layout_test PRIVATE tent_common gtest
                                                       gtest_main)
target_include_directories(tent_qp_pool_layout_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
add_test(NAME tent_qp_pool_layout_test COMMAND tent_qp_pool_layout_test)

add_executable(tent_ticket_lock_test ticket_lock_test.cpp)
target_link_libraries(tent_ticket_lock_test PRIVATE tent_common gtest
                                                    gtest_main)
target_include_directories(tent_ticket_lock_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
add_test(NAME tent_ticket_lock_test COMMAND tent_ticket_lock_test)

add_executable(tent_coalesce_regions_test coalesce_regions_test.cpp)
target_link_libraries(tent_coalesce_regions_test PRIVATE tent_common gtest
                                                         gtest_main)
target_include_directories(tent_coalesce_regions_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
add_test(NAME tent_coalesce_regions_test COMMAND tent_coalesce_regions_test)

add_executable(segment_manager_test segment_manager_test.cpp)
target_link_libraries(segment_manager_test PRIVATE gtest gtest_main
                                                   tent_link_group)
if(TARGET asio_shared)
  target_link_libraries(segment_manager_test PRIVATE asio_shared)
endif()
target_include_directories(segment_manager_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
add_test(NAME segment_manager_test COMMAND segment_manager_test)

add_executable(request_merge_test request_merge_test.cpp)
target_link_libraries(request_merge_test PRIVATE gtest gtest_main
                                                 tent_link_group)
target_include_directories(request_merge_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
add_test(NAME request_merge_test COMMAND request_merge_test)

# Manual public-submit benchmark using real TCP loopback transfers.
add_executable(request_submit_bench request_submit_bench.cpp)
target_link_libraries(request_submit_bench PRIVATE tent_link_group asio_shared)
target_include_directories(request_submit_bench
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)

add_executable(local_notification_test local_notification_test.cpp)
target_link_libraries(local_notification_test PRIVATE gtest gtest_main
                                                      tent_link_group)
target_include_directories(local_notification_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
add_test(NAME local_notification_test COMMAND local_notification_test)

# Notification fallback: an unavailable RDMA notification channel falls back to
# the next transport and then to the control-plane RPC, and receive drains every
# transport. Loopback only, no NIC required.
add_executable(tent_notification_fallback_test notification_fallback_test.cpp)
target_link_libraries(tent_notification_fallback_test PRIVATE gtest gtest_main
                                                              tent_link_group)
target_include_directories(tent_notification_fallback_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
add_test(NAME tent_notification_fallback_test
         COMMAND tent_notification_fallback_test)

add_executable(transfer_engine_config_override_test
               transfer_engine_config_override_test.cpp)
target_link_libraries(transfer_engine_config_override_test
                      PRIVATE gtest gtest_main tent_link_group)
if(TARGET asio_shared)
  target_link_libraries(transfer_engine_config_override_test
                        PRIVATE asio_shared)
endif()
target_include_directories(
  transfer_engine_config_override_test
  PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include
          ${TENT_REPOSITORY_ROOT}/mooncake-common/include)
add_test(NAME transfer_engine_config_override_test
         COMMAND transfer_engine_config_override_test)
if(TARGET metastore_http)
  target_compile_definitions(transfer_engine_config_override_test
                             PRIVATE TENT_TEST_HTTP_METASTORE)
endif()

# Platform::getLoader is a process-wide singleton. Keep this regression in a
# dedicated CPU-only process so its first call always exercises the null-config
# initialization path without probing accelerator hardware.
if(NOT USE_CUDA
   AND NOT USE_HIP
   AND NOT USE_SUNRISE
   AND NOT USE_ASCEND
   AND NOT USE_ASCEND_DIRECT
   AND NOT USE_MEMFABRIC
   AND NOT USE_TPU
   AND NOT USE_MLU
   AND NOT USE_XPU)
  add_executable(tent_platform_default_config_test
                 platform_default_config_test.cpp)
  target_link_libraries(tent_platform_default_config_test
                        PRIVATE gtest gtest_main tent_link_group)
  target_include_directories(tent_platform_default_config_test
                             PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
  add_test(NAME tent_platform_default_config_test
           COMMAND tent_platform_default_config_test)
endif()

add_executable(tent_tcp_transport_test tcp_transport_test.cpp)
target_link_libraries(tent_tcp_transport_test PRIVATE gtest gtest_main
                                                      tent_link_group)
target_include_directories(tent_tcp_transport_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
add_test(NAME tent_tcp_transport_test COMMAND tent_tcp_transport_test)

add_executable(tent_tcp_regression_test tcp_regression_test.cpp)
target_link_libraries(tent_tcp_regression_test PRIVATE gtest gtest_main
                                                       tent_link_group)
if(TARGET asio_shared)
  target_link_libraries(tent_tcp_regression_test PRIVATE asio_shared)
endif()
target_include_directories(tent_tcp_regression_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
add_test(NAME tent_tcp_regression_test COMMAND tent_tcp_regression_test)

add_executable(tent_hp_tcp_transport_config_test
               hp_tcp_transport_config_test.cpp)
target_link_libraries(tent_hp_tcp_transport_config_test
                      PRIVATE gtest gtest_main tent_link_group)
target_include_directories(tent_hp_tcp_transport_config_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
add_test(NAME tent_hp_tcp_transport_config_test
         COMMAND tent_hp_tcp_transport_config_test)

add_executable(tent_hp_tcp_workers_test hp_tcp_workers_test.cpp)
target_link_libraries(tent_hp_tcp_workers_test PRIVATE gtest gtest_main
                                                       tent_xport_hp_tcp_core)
target_include_directories(tent_hp_tcp_workers_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
add_test(NAME tent_hp_tcp_workers_test COMMAND tent_hp_tcp_workers_test)

add_executable(tent_hp_tcp_protocol_test hp_tcp_protocol_test.cpp)
target_link_libraries(tent_hp_tcp_protocol_test PRIVATE gtest gtest_main
                                                        tent_xport_hp_tcp_core)
target_include_directories(tent_hp_tcp_protocol_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
add_test(NAME tent_hp_tcp_protocol_test COMMAND tent_hp_tcp_protocol_test)

add_executable(tent_hp_tcp_buffer_registry_test hp_tcp_buffer_registry_test.cpp)
target_link_libraries(tent_hp_tcp_buffer_registry_test
                      PRIVATE gtest gtest_main tent_xport_hp_tcp_core)
target_include_directories(tent_hp_tcp_buffer_registry_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
add_test(NAME tent_hp_tcp_buffer_registry_test
         COMMAND tent_hp_tcp_buffer_registry_test)

add_executable(tent_hp_tcp_socket_test hp_tcp_socket_test.cpp)
target_link_libraries(tent_hp_tcp_socket_test PRIVATE gtest gtest_main
                                                      tent_xport_hp_tcp_core)
target_include_directories(tent_hp_tcp_socket_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
add_test(NAME tent_hp_tcp_socket_test COMMAND tent_hp_tcp_socket_test)

add_executable(tent_hp_tcp_transport_test hp_tcp_transport_test.cpp)
target_link_libraries(tent_hp_tcp_transport_test PRIVATE gtest gtest_main
                                                         tent_link_group)
target_include_directories(tent_hp_tcp_transport_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
add_test(NAME tent_hp_tcp_transport_test COMMAND tent_hp_tcp_transport_test)

add_executable(tent_hp_tcp_e2e_test hp_tcp_e2e_test.cpp)
target_link_libraries(tent_hp_tcp_e2e_test PRIVATE gtest gtest_main
                                                   tent_link_group)
target_include_directories(tent_hp_tcp_e2e_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
# Each fork-based case starts before earlier cases can create runtime threads.
foreach(case WriteThenReadConcurrency16 WriteThenReadAcrossTwoRails
             UnevenSlicedReadAcrossProcesses)
  add_test(NAME tent_hp_tcp_e2e_${case}
           COMMAND tent_hp_tcp_e2e_test
                   --gtest_filter=HighPerformanceTcpE2eTest.${case})
  set_tests_properties(tent_hp_tcp_e2e_${case} PROPERTIES TIMEOUT 120)
endforeach()

add_executable(tent_tcp_datapath_roundtrip_test tcp_datapath_roundtrip_test.cpp)
target_link_libraries(tent_tcp_datapath_roundtrip_test PRIVATE gtest gtest_main
                                                               tent_link_group)
target_include_directories(tent_tcp_datapath_roundtrip_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
# Each case runs in its own process: the test forks a server child, which must
# happen before the client process initializes any engine state. The CUDA case
# is built into the same binary but run manually on a GPU host.
add_test(
  NAME tent_tcp_datapath_roundtrip_test_single_threaded
  COMMAND tent_tcp_datapath_roundtrip_test
          --gtest_filter=TcpDataPathRoundtripTest.WriteThenReadAcrossProcesses)
add_test(
  NAME tent_tcp_datapath_roundtrip_test_multi_threaded_rpc
  COMMAND
    tent_tcp_datapath_roundtrip_test
    --gtest_filter=TcpDataPathRoundtripTest.WriteThenReadAcrossProcessesMultiThreadedRpc
)

add_executable(tent_shm_transport_test shm_transport_test.cpp)
target_link_libraries(tent_shm_transport_test PRIVATE gtest gtest_main
                                                      tent_link_group)
target_include_directories(tent_shm_transport_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
  target_link_options(tent_shm_transport_test PRIVATE "-Wl,--wrap=shm_unlink"
                      "-Wl,--wrap=unlink" "-Wl,--wrap=munmap" "-Wl,--wrap=mmap")
endif()
add_test(NAME tent_shm_transport_test COMMAND tent_shm_transport_test)

# io_uring transport tests. No special hardware needed; only built when liburing
# was found, and skipped at runtime where the kernel blocks io_uring (e.g.
# restrictive seccomp profiles). Run in one process to exercise file context
# isolation across live and retired transports.
if(TARGET tent_xport_uring)
  add_executable(tent_io_uring_transport_test io_uring_transport_test.cpp)
  target_link_libraries(tent_io_uring_transport_test PRIVATE gtest gtest_main
                                                             tent_link_group)
  target_include_directories(tent_io_uring_transport_test
                             PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
  add_test(NAME tent_io_uring_transport_test
           COMMAND tent_io_uring_transport_test)
  set_tests_properties(tent_io_uring_transport_test PROPERTIES TIMEOUT 120)
endif()

# NOT registered via add_test: the test needs a real GPU (it opens a CUDA IPC
# handle exported by a forked child). Run manually on a GPU box:
# ./tent_nvlink_transport_test --gtest_filter='NVLinkTransportTest.*' Only built
# when CUDA is enabled: the test includes CUDA headers directly.
if(USE_CUDA)
  add_executable(tent_nvlink_transport_test nvlink_transport_test.cpp)
  target_link_libraries(tent_nvlink_transport_test PRIVATE gtest gtest_main
                                                           tent_link_group)
  target_include_directories(tent_nvlink_transport_test
                             PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
endif()

# CUDA cases skip explicitly without hardware. Each exporter case starts in a
# fresh process so fork happens before CUDA or runtime threads initialize. Pin
# CUDA_VISIBLE_DEVICES to one card on hosts without full peer access.
if(USE_CUDA)
  add_executable(tent_mnnvl_transport_test mnnvl_transport_test.cpp)
  target_link_libraries(tent_mnnvl_transport_test PRIVATE gtest gtest_main
                                                          tent_link_group)
  if(TARGET asio_shared)
    target_link_libraries(tent_mnnvl_transport_test PRIVATE asio_shared)
  endif()
  target_include_directories(tent_mnnvl_transport_test
                             PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
  if(UNIX AND NOT APPLE)
    target_compile_definitions(tent_mnnvl_transport_test
                               PRIVATE MNNVL_TEST_CUDA_WRAPPERS)
    target_link_options(
      tent_mnnvl_transport_test
      PRIVATE
      "-Wl,--wrap=cudaEventRecord"
      "-Wl,--wrap=cudaEventQuery"
      "-Wl,--wrap=dlsym"
      "-Wl,--wrap=cudaMemcpyAsync"
      "-Wl,--wrap=cudaStreamSynchronize")
  endif()
  foreach(
    case
    RelocateImportsPosixFdHandle RelocateImportsLogicalSubrangeAndBoundsCache
    RelocateFailsCleanlyWhenPeerIsGone
    RelocateCacheIsScopedToTransportInstallation)
    add_test(NAME tent_mnnvl_transport_${case}
             COMMAND tent_mnnvl_transport_test
                     --gtest_filter=MnnvlTransportTest.${case})
    set_tests_properties(tent_mnnvl_transport_${case} PROPERTIES TIMEOUT 120)
  endforeach()
  add_test(NAME tent_mnnvl_completion_test
           COMMAND tent_mnnvl_transport_test
                   --gtest_filter=MnnvlCompletionTest.*)
  set_tests_properties(tent_mnnvl_completion_test PROPERTIES TIMEOUT 120)
endif()

add_executable(tent_endpoint_lifecycle_test endpoint_lifecycle_test.cpp)
target_link_libraries(tent_endpoint_lifecycle_test PRIVATE gtest gtest_main
                                                           tent_link_group)
target_include_directories(tent_endpoint_lifecycle_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
add_test(NAME tent_endpoint_lifecycle_test COMMAND tent_endpoint_lifecycle_test)

add_executable(tent_bootstrap_response_test bootstrap_response_test.cpp)
target_link_libraries(tent_bootstrap_response_test PRIVATE gtest gtest_main
                                                           tent_link_group)
target_include_directories(tent_bootstrap_response_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
add_test(NAME tent_bootstrap_response_test COMMAND tent_bootstrap_response_test)

add_executable(tent_endpoint_store_test endpoint_store_test.cpp)
target_link_libraries(tent_endpoint_store_test PRIVATE gtest gtest_main
                                                       tent_link_group)
target_include_directories(tent_endpoint_store_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
add_test(NAME tent_endpoint_store_test COMMAND tent_endpoint_store_test)

add_executable(tent_device_selector_test device_selector_test.cpp)
target_link_libraries(tent_device_selector_test PRIVATE gtest gtest_main
                                                        tent_link_group)
target_include_directories(tent_device_selector_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
add_test(NAME tent_device_selector_test COMMAND tent_device_selector_test)

add_executable(tent_rdma_transport_test rdma_transport_test.cpp)
target_link_libraries(tent_rdma_transport_test PRIVATE gtest gtest_main
                                                       tent_link_group ibverbs)
target_include_directories(tent_rdma_transport_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
add_test(NAME tent_rdma_transport_test COMMAND tent_rdma_transport_test)

# Regression test for the edge-triggered async event fd: one epoll wakeup must
# drain the whole queue. Wraps ibv_get_async_event to script the event source,
# so it needs no RDMA device. -Wl,--wrap is a GNU ld / lld feature that Apple's
# linker lacks, and the test is meaningless without it, so skip the target there
# rather than build one that calls the real symbols.
if(UNIX AND NOT APPLE)
  add_executable(tent_rdma_async_event_drain_test
                 rdma_async_event_drain_test.cpp)
  target_link_libraries(tent_rdma_async_event_drain_test
                        PRIVATE gtest gtest_main tent_link_group ibverbs)
  target_include_directories(tent_rdma_async_event_drain_test
                             PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
  target_link_options(
    tent_rdma_async_event_drain_test PRIVATE "-Wl,--wrap=ibv_get_async_event"
    "-Wl,--wrap=ibv_ack_async_event")
  add_test(NAME tent_rdma_async_event_drain_test
           COMMAND tent_rdma_async_event_drain_test)
endif()

if(USE_HIP)
  find_package(HIP REQUIRED)
  add_executable(tent_rocm_platform_test rocm_platform_test.cpp)
  target_link_libraries(tent_rocm_platform_test
                        PRIVATE gtest gtest_main tent_link_group hip::host)
  target_include_directories(tent_rocm_platform_test
                             PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
  add_test(NAME tent_rocm_platform_test COMMAND tent_rocm_platform_test)
endif()

if(TARGET tent_xport_gds)
  add_executable(tent_gds_transport_status_test gds_transport_status_test.cpp)
  target_link_libraries(tent_gds_transport_status_test PRIVATE gtest gtest_main
                                                               tent_link_group)
  target_link_options(
    tent_gds_transport_status_test
    PRIVATE
    "-Wl,--wrap=cuFileDriverOpen"
    "-Wl,--wrap=cuFileBatchIOGetStatus"
    "-Wl,--wrap=cuFileBatchIOCancel"
    "-Wl,--wrap=cuFileBatchIOSubmit"
    "-Wl,--wrap=cuFileHandleRegister"
    "-Wl,--wrap=cuFileHandleDeregister"
    "-Wl,--wrap=cuFileBufRegister"
    "-Wl,--wrap=cuFileBufDeregister")
  target_include_directories(tent_gds_transport_status_test
                             PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
  add_test(NAME tent_gds_transport_status_test
           COMMAND tent_gds_transport_status_test)
endif()

if(USE_SUNRISE)
  add_executable(tent_sunrise_link_transport_test
                 sunrise_link_transport_test.cpp)
  target_link_libraries(tent_sunrise_link_transport_test
                        PRIVATE gtest gtest_main tent_link_group)
  target_include_directories(
    tent_sunrise_link_transport_test
    PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include
            ${CMAKE_CURRENT_SOURCE_DIR}/../../include)
  add_test(NAME tent_sunrise_link_transport_test
           COMMAND tent_sunrise_link_transport_test)
endif()

if(USE_MPCOMM)
  add_executable(tent_mpcomm_transport_test mpcomm_transport_test.cpp)
  target_link_libraries(tent_mpcomm_transport_test PRIVATE gtest gtest_main
                                                           tent_link_group)
  target_include_directories(
    tent_mpcomm_transport_test
    PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include
            ${CMAKE_CURRENT_SOURCE_DIR}/../../include)
  add_test(NAME tent_mpcomm_transport_test COMMAND tent_mpcomm_transport_test)
endif()

# Boundary tests of the TENT side of the mpcomm transport, driven through an
# injected MpcommAdapter. Built unconditionally: nothing here includes mpcomm.h
# and nothing needs an RDMA device, so these run wherever the rest of the suite
# runs. The hardware data path stays in tent_mpcomm_transport_test above, which
# skips itself when no device is present.
add_executable(tent_mpcomm_boundary_test mpcomm_boundary_test.cpp)
target_link_libraries(tent_mpcomm_boundary_test PRIVATE gtest gtest_main
                                                        tent_link_group)
target_include_directories(
  tent_mpcomm_boundary_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include
                                    ${CMAKE_CURRENT_SOURCE_DIR}/../../include)
add_test(NAME tent_mpcomm_boundary_test COMMAND tent_mpcomm_boundary_test)

add_executable(tent_fault_proxy_test fault_proxy_test.cpp)
target_link_libraries(tent_fault_proxy_test PRIVATE gtest gtest_main
                                                    tent_link_group)
target_include_directories(tent_fault_proxy_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
add_test(NAME tent_fault_proxy_test COMMAND tent_fault_proxy_test)

add_executable(tent_rail_monitor_test rail_monitor_test.cpp)
target_link_libraries(tent_rail_monitor_test PRIVATE gtest gtest_main
                                                     tent_link_group)
target_include_directories(tent_rail_monitor_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
add_test(NAME tent_rail_monitor_test COMMAND tent_rail_monitor_test)

# DeviceSelector inflight quota accounting: per-slice charge/release balance,
# chargeDevice, baseline no-underflow, EWMA gating, charge-failure.
add_executable(tent_quota_accounting_test quota_accounting_test.cpp)
target_link_libraries(tent_quota_accounting_test PRIVATE gtest gtest_main
                                                         tent_link_group)
target_include_directories(tent_quota_accounting_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
add_test(NAME tent_quota_accounting_test COMMAND tent_quota_accounting_test)

if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
  add_executable(tent_shared_quota_test shared_quota_test.cpp)
  target_link_libraries(tent_shared_quota_test PRIVATE gtest gtest_main
                                                       tent_link_group)
  target_link_options(tent_shared_quota_test PRIVATE "-Wl,--wrap=clock_gettime")
  target_include_directories(tent_shared_quota_test
                             PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
  add_test(NAME tent_shared_quota_test COMMAND tent_shared_quota_test)
endif()

# QoS Contract Schema Unit Test
add_executable(tent_qos_contract_test qos_contract_test.cpp
                                      ../src/runtime/qos_contract.cpp)
target_link_libraries(tent_qos_contract_test PRIVATE gtest gtest_main
                                                     tent_common)
target_include_directories(tent_qos_contract_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
add_test(NAME tent_qos_contract_test COMMAND tent_qos_contract_test)

add_executable(tent_transport_selector_test transport_selector_test.cpp)
target_link_libraries(tent_transport_selector_test PRIVATE gtest gtest_main
                                                           tent_link_group)
target_include_directories(tent_transport_selector_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
add_test(NAME tent_transport_selector_test COMMAND tent_transport_selector_test)

add_executable(tent_topology_priority_matrix_test
               topology_priority_matrix_test.cpp)
target_link_libraries(tent_topology_priority_matrix_test
                      PRIVATE gtest gtest_main tent_link_group)
target_include_directories(tent_topology_priority_matrix_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
add_test(NAME tent_topology_priority_matrix_test
         COMMAND tent_topology_priority_matrix_test)

add_executable(tent_strict_local_numa_test strict_local_numa_test.cpp)
target_link_libraries(tent_strict_local_numa_test PRIVATE gtest gtest_main
                                                          tent_link_group)
target_include_directories(tent_strict_local_numa_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
add_test(NAME tent_strict_local_numa_test COMMAND tent_strict_local_numa_test)

if(USE_UB)
  add_executable(
    tent_ub_core_test ub_core_test.cpp ../src/transport/ub/quota.cpp
                      ../src/transport/ub/rail_monitor.cpp)
  target_link_libraries(tent_ub_core_test PRIVATE tent_common gtest gtest_main)
  target_include_directories(tent_ub_core_test
                             PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
  add_test(NAME tent_ub_core_test COMMAND tent_ub_core_test)

  add_executable(
    tent_ub_teardown_test
    ub_teardown_test.cpp ../src/transport/ub/buffers.cpp
    ../src/transport/ub/context.cpp ../src/transport/ub/endpoint.cpp
    ../src/transport/ub/endpoint_store.cpp ../src/transport/ub/jfc.cpp)
  target_link_libraries(tent_ub_teardown_test PRIVATE tent_common gtest
                                                      gtest_main)
  target_include_directories(tent_ub_teardown_test
                             PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
  add_test(NAME tent_ub_teardown_test COMMAND tent_ub_teardown_test)

  add_executable(tent_ub_native_data_path_test ub_native_data_path_test.cpp)
  target_link_libraries(tent_ub_native_data_path_test PRIVATE gtest gtest_main
                                                              tent_link_group)
  target_include_directories(tent_ub_native_data_path_test
                             PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
  add_test(NAME tent_ub_native_data_path_test
           COMMAND tent_ub_native_data_path_test)

  # Engine-level UB run on the test-only loopback adapter (no UB hardware).
  if(USE_UB_MOCK)
    add_executable(tent_ub_loopback_engine_test ub_loopback_engine_test.cpp)
    target_link_libraries(tent_ub_loopback_engine_test PRIVATE gtest gtest_main
                                                               tent_link_group)
    target_include_directories(
      tent_ub_loopback_engine_test
      PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include
              ${CMAKE_CURRENT_SOURCE_DIR}/ub_mock)
    add_test(NAME tent_ub_loopback_engine_test
             COMMAND tent_ub_loopback_engine_test)
    set_tests_properties(tent_ub_loopback_engine_test
                         PROPERTIES ENVIRONMENT "MC_TENT_UB_MOCK=1" TIMEOUT 120)
  endif()
endif()

# End-to-end failover test: drives real TransferEngineImpl with
# FaultProxyTransport-wrapped fakes to exercise resubmitTransferTask.
add_executable(tent_engine_failover_e2e_test engine_failover_e2e_test.cpp)
target_link_libraries(tent_engine_failover_e2e_test PRIVATE gtest gtest_main
                                                            tent_link_group)
if(TARGET asio_shared)
  target_link_libraries(tent_engine_failover_e2e_test PRIVATE asio_shared)
endif()
target_include_directories(tent_engine_failover_e2e_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
add_test(NAME tent_engine_failover_e2e_test
         COMMAND tent_engine_failover_e2e_test)

# Per-request transport_hint: validates submitTransfer parameter, routing,
# disabled-transport rejection, out-of-range rejection, mixed-hint batches.
add_executable(tent_transport_hint_test transport_hint_test.cpp)
target_link_libraries(tent_transport_hint_test PRIVATE gtest gtest_main
                                                       tent_link_group)
if(TARGET asio_shared)
  target_link_libraries(tent_transport_hint_test PRIVATE asio_shared)
endif()
target_include_directories(tent_transport_hint_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
add_test(NAME tent_transport_hint_test COMMAND tent_transport_hint_test)

# Staging policy short-circuit test: verifies findStagingPolicy() skips
# Platform::getLocation() when no staging rule can match while preserving
# TPU/MLU host-only delegation, RDMA+NVLink, and MNNVL+NVLink contracts.
add_executable(tent_staging_policy_test staging_policy_test.cpp)
target_link_libraries(tent_staging_policy_test PRIVATE gtest gtest_main
                                                       tent_link_group)
if(TARGET asio_shared)
  target_link_libraries(tent_staging_policy_test PRIVATE asio_shared)
endif()
target_include_directories(tent_staging_policy_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
if(CMAKE_SYSTEM_NAME STREQUAL "Linux"
   AND (CMAKE_CXX_COMPILER_ID STREQUAL "GNU" OR CMAKE_CXX_COMPILER_ID STREQUAL
                                                "Clang"))
  set(staging_policy_platform_loader
      "_ZN8mooncake4tent8Platform9getLoaderESt10shared_ptrINS0_6ConfigEE")
  target_compile_definitions(
    tent_staging_policy_test
    PRIVATE
      TENT_TEST_STAGING_PLATFORM_LOADER="${staging_policy_platform_loader}")
  target_link_options(tent_staging_policy_test PRIVATE
                      "-Wl,--wrap=${staging_policy_platform_loader}")
endif()
add_test(NAME tent_staging_policy_test COMMAND tent_staging_policy_test)

# ProgressWorker skeleton test: covers default-off behavior, event-driven
# progress without poll-failover, and freeBatch races (issue #2116).
add_executable(tent_progress_worker_test progress_worker_test.cpp)
target_link_libraries(tent_progress_worker_test PRIVATE gtest gtest_main
                                                        tent_link_group)
if(TARGET asio_shared)
  target_link_libraries(tent_progress_worker_test PRIVATE asio_shared)
endif()
target_include_directories(
  tent_progress_worker_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include
                                    ${CMAKE_CURRENT_SOURCE_DIR}/../src/runtime)
add_test(NAME tent_progress_worker_test COMMAND tent_progress_worker_test)

# stage_buffers_ is reached from the staging workers and the RPC thread. Drives
# a real ProxyManager concurrently; no RDMA device required.
add_executable(tent_stage_buffer_concurrency_test
               stage_buffer_concurrency_test.cpp)
target_link_libraries(tent_stage_buffer_concurrency_test
                      PRIVATE gtest gtest_main tent_link_group)
if(TARGET asio_shared)
  target_link_libraries(tent_stage_buffer_concurrency_test PRIVATE asio_shared)
endif()
target_include_directories(tent_stage_buffer_concurrency_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
add_test(NAME tent_stage_buffer_concurrency_test
         COMMAND tent_stage_buffer_concurrency_test)

# Regression test for PR #3526: a timed-out ProxyManager shutdown drain must
# hand undrained batches and their stage buffers to the engine for deferred
# teardown instead of freeing them. Pure CPU; no RDMA device required.
add_executable(tent_proxy_shutdown_timeout_test proxy_shutdown_timeout_test.cpp)
target_link_libraries(tent_proxy_shutdown_timeout_test PRIVATE gtest gtest_main
                                                               tent_link_group)
if(TARGET asio_shared)
  target_link_libraries(tent_proxy_shutdown_timeout_test PRIVATE asio_shared)
endif()
target_include_directories(tent_proxy_shutdown_timeout_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
add_test(NAME tent_proxy_shutdown_timeout_test
         COMMAND tent_proxy_shutdown_timeout_test)

# Backoff policy for the synchronous wait loops. Pure function, no engine
# required.
add_executable(tent_poll_backoff_test poll_backoff_test.cpp)
target_link_libraries(tent_poll_backoff_test PRIVATE gtest gtest_main
                                                     tent_link_group)
if(TARGET asio_shared)
  target_link_libraries(tent_poll_backoff_test PRIVATE asio_shared)
endif()
target_include_directories(tent_poll_backoff_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
add_test(NAME tent_poll_backoff_test COMMAND tent_poll_backoff_test)

# Delegate RPC end to end: ControlClient::delegate -> onDelegate ->
# submitAndWaitTransfer, against a real engine on loopback with a FakeTransport.
add_executable(tent_delegate_rpc_test delegate_rpc_test.cpp)
target_link_libraries(tent_delegate_rpc_test PRIVATE gtest gtest_main
                                                     tent_link_group)
if(TARGET asio_shared)
  target_link_libraries(tent_delegate_rpc_test PRIVATE asio_shared)
endif()
target_include_directories(tent_delegate_rpc_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
add_test(NAME tent_delegate_rpc_test COMMAND tent_delegate_rpc_test)

# A slow handler must not stall the single-io_context RPC server. Starts a real
# CoroRpcAgent on loopback; no RDMA device required.
add_executable(tent_rpc_handler_isolation_test rpc_handler_isolation_test.cpp)
target_link_libraries(tent_rpc_handler_isolation_test PRIVATE gtest gtest_main
                                                              tent_link_group)
if(TARGET asio_shared)
  target_link_libraries(tent_rpc_handler_isolation_test PRIVATE asio_shared)
endif()
target_include_directories(tent_rpc_handler_isolation_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
add_test(NAME tent_rpc_handler_isolation_test
         COMMAND tent_rpc_handler_isolation_test)

add_executable(tent_runtime_queue_dispatch_test runtime_queue_dispatch_test.cpp)
target_link_libraries(tent_runtime_queue_dispatch_test PRIVATE gtest gtest_main
                                                               tent_link_group)
if(TARGET asio_shared)
  target_link_libraries(tent_runtime_queue_dispatch_test PRIVATE asio_shared)
endif()
target_include_directories(tent_runtime_queue_dispatch_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
add_test(NAME tent_runtime_queue_dispatch_test
         COMMAND tent_runtime_queue_dispatch_test)

add_executable(tent_local_memory_lifecycle_test local_memory_lifecycle_test.cpp)
target_link_libraries(tent_local_memory_lifecycle_test PRIVATE gtest gtest_main
                                                               tent_link_group)
if(TARGET asio_shared)
  target_link_libraries(tent_local_memory_lifecycle_test PRIVATE asio_shared)
endif()
target_include_directories(tent_local_memory_lifecycle_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
add_test(NAME tent_local_memory_lifecycle_test
         COMMAND tent_local_memory_lifecycle_test)
if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
  target_link_options(
    tent_local_memory_lifecycle_test PRIVATE
    "-Wl,--wrap=_ZN8mooncake4tent14SegmentManager16synchronizeLocalEv")
endif()

# Causal chain stage decomposition: validates that dispatch_time and post_time
# timestamps are populated on both queue and direct-commit paths.
add_executable(causal_chain_test causal_chain_test.cpp)
target_link_libraries(causal_chain_test PRIVATE gtest gtest_main
                                                tent_link_group)
if(TARGET asio_shared)
  target_link_libraries(causal_chain_test PRIVATE asio_shared)
endif()
target_include_directories(causal_chain_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
add_test(NAME causal_chain_test COMMAND causal_chain_test)

# Segmented submit: a large direct-mode submit reaches the transport segment by
# segment, with the same rejection and task-id behavior as a single submit.
add_executable(submit_segment_test submit_segment_test.cpp)
target_link_libraries(submit_segment_test PRIVATE gtest gtest_main
                                                  tent_link_group)
if(TARGET asio_shared)
  target_link_libraries(submit_segment_test PRIVATE asio_shared)
endif()
target_include_directories(submit_segment_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
add_test(NAME submit_segment_test COMMAND submit_segment_test)

# TPU PJRT shim test: exercises the dlopen'd adapter ABI (device-pointer
# classification, D2H/H2D copy, device topology) against an in-process mock
# adapter, so it runs on any Linux host without TPU hardware or a PJRT runtime.
if(USE_TPU)
  # Mock adapter satisfying the tpu_pjrt_abi.h C ABI. Built as a shared object
  # that the shim (and the test) load via dlopen.
  add_library(mock_tpu_pjrt SHARED tpu/mock_tpu_pjrt_adapter.cpp)
  target_include_directories(mock_tpu_pjrt
                             PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)

  add_executable(tent_tpu_pjrt_shim_test tpu/tpu_pjrt_shim_test.cpp)
  add_dependencies(tent_tpu_pjrt_shim_test mock_tpu_pjrt)
  target_link_libraries(
    tent_tpu_pjrt_shim_test PRIVATE gtest gtest_main tent_link_group
                                    ${CMAKE_DL_LIBS})
  target_include_directories(tent_tpu_pjrt_shim_test
                             PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
  target_compile_definitions(
    tent_tpu_pjrt_shim_test
    PRIVATE MOCK_TPU_PJRT_LIB="$<TARGET_FILE:mock_tpu_pjrt>")
  add_test(NAME tent_tpu_pjrt_shim_test COMMAND tent_tpu_pjrt_shim_test)

  # Drives TpuTransport's staging hop (interior-offset chunks, and the
  # exactly-one-device-side guard) against the same mock adapter.
  add_executable(tent_tpu_transport_test tpu/tpu_transport_test.cpp)
  add_dependencies(tent_tpu_transport_test mock_tpu_pjrt)
  target_link_libraries(
    tent_tpu_transport_test PRIVATE gtest gtest_main tent_link_group
                                    ${CMAKE_DL_LIBS})
  target_include_directories(tent_tpu_transport_test
                             PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
  target_compile_definitions(
    tent_tpu_transport_test
    PRIVATE MOCK_TPU_PJRT_LIB="$<TARGET_FILE:mock_tpu_pjrt>")
  add_test(NAME tent_tpu_transport_test COMMAND tent_tpu_transport_test)

  # The adapter hides the registry's symbols, so compile its source directly.
  add_executable(
    tent_tpu_fake_address_registry_test
    tpu/tpu_fake_address_registry_test.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/../plugins/tpu/tpu_synthetic_address_registry.cpp
  )
  target_link_libraries(tent_tpu_fake_address_registry_test PRIVATE gtest
                                                                    gtest_main)
  target_include_directories(tent_tpu_fake_address_registry_test
                             PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../plugins/tpu)
  add_test(NAME tent_tpu_fake_address_registry_test
           COMMAND tent_tpu_fake_address_registry_test)

  add_library(mock_tpu_buffer_provider SHARED tpu/mock_tpu_buffer_provider.cpp)
  target_include_directories(mock_tpu_buffer_provider
                             PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)

  add_executable(tent_tpu_pjrt_adapter_test tpu/tpu_pjrt_adapter_test.cpp)
  add_dependencies(tent_tpu_pjrt_adapter_test tent_tpu_pjrt_adapter
                   mock_tpu_buffer_provider)
  target_link_libraries(
    tent_tpu_pjrt_adapter_test PRIVATE gtest gtest_main tent_link_group
                                       ${CMAKE_DL_LIBS})
  target_include_directories(tent_tpu_pjrt_adapter_test
                             PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
  target_compile_definitions(
    tent_tpu_pjrt_adapter_test
    PRIVATE
      TPU_PJRT_ADAPTER_LIB="$<TARGET_FILE:tent_tpu_pjrt_adapter>"
      MOCK_TPU_BUFFER_PROVIDER_LIB="$<TARGET_FILE:mock_tpu_buffer_provider>")
  add_test(NAME tent_tpu_pjrt_adapter_test COMMAND tent_tpu_pjrt_adapter_test)

  add_executable(tent_tpu_adapter_engine_test tpu/tpu_adapter_engine_test.cpp)
  add_dependencies(tent_tpu_adapter_engine_test tent_tpu_pjrt_adapter
                   mock_tpu_buffer_provider)
  target_link_libraries(
    tent_tpu_adapter_engine_test PRIVATE gtest gtest_main tent_link_group
                                         ${CMAKE_DL_LIBS})
  target_include_directories(tent_tpu_adapter_engine_test
                             PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
  target_compile_definitions(
    tent_tpu_adapter_engine_test
    PRIVATE
      TPU_PJRT_ADAPTER_LIB="$<TARGET_FILE:tent_tpu_pjrt_adapter>"
      MOCK_TPU_BUFFER_PROVIDER_LIB="$<TARGET_FILE:mock_tpu_buffer_provider>")
  add_test(NAME tent_tpu_adapter_engine_test
           COMMAND tent_tpu_adapter_engine_test)
  set_tests_properties(tent_tpu_adapter_engine_test PROPERTIES TIMEOUT 300)

  add_executable(tent_tpu_adapter_process_test tpu/tpu_adapter_process_test.cpp)
  add_dependencies(tent_tpu_adapter_process_test tent_tpu_pjrt_adapter
                   mock_tpu_buffer_provider)
  target_link_libraries(tent_tpu_adapter_process_test
                        PRIVATE gtest tent_link_group ${CMAKE_DL_LIBS})
  target_include_directories(tent_tpu_adapter_process_test
                             PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
  target_compile_definitions(
    tent_tpu_adapter_process_test
    PRIVATE
      TPU_PJRT_ADAPTER_LIB="$<TARGET_FILE:tent_tpu_pjrt_adapter>"
      MOCK_TPU_BUFFER_PROVIDER_LIB="$<TARGET_FILE:mock_tpu_buffer_provider>")
  add_test(NAME tent_tpu_adapter_process_test
           COMMAND tent_tpu_adapter_process_test)
  set_tests_properties(tent_tpu_adapter_process_test PROPERTIES TIMEOUT 300)

  add_executable(tent_tpu_engine_test tpu/tpu_engine_test.cpp)
  add_dependencies(tent_tpu_engine_test mock_tpu_pjrt)
  target_link_libraries(
    tent_tpu_engine_test PRIVATE gtest gtest_main tent_link_group
                                 ${CMAKE_DL_LIBS})
  target_include_directories(tent_tpu_engine_test
                             PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
  target_compile_definitions(
    tent_tpu_engine_test
    PRIVATE MOCK_TPU_PJRT_LIB="$<TARGET_FILE:mock_tpu_pjrt>")
  add_test(NAME tent_tpu_engine_test COMMAND tent_tpu_engine_test)
  set_tests_properties(tent_tpu_engine_test PROPERTIES TIMEOUT 300)

  add_executable(tent_tpu_staged_route_test tpu/tpu_staged_route_test.cpp)
  add_dependencies(tent_tpu_staged_route_test mock_tpu_pjrt)
  target_link_libraries(
    tent_tpu_staged_route_test PRIVATE gtest gtest_main tent_link_group
                                       ${CMAKE_DL_LIBS})
  target_include_directories(tent_tpu_staged_route_test
                             PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
  target_compile_definitions(
    tent_tpu_staged_route_test
    PRIVATE MOCK_TPU_PJRT_LIB="$<TARGET_FILE:mock_tpu_pjrt>")
  add_test(NAME tent_tpu_staged_route_test COMMAND tent_tpu_staged_route_test)
  set_tests_properties(tent_tpu_staged_route_test PROPERTIES TIMEOUT 300)
endif()

# The TPU peer needs USE_TPU. A USE_TPU build plays both roles; a host-only
# build runs this only when TENT_TPU_MOCK_PEER names a USE_TPU build of it.
if(USE_TPU OR TENT_TPU_MOCK_PEER)
  add_executable(tent_tpu_host_initiator_test tpu/tpu_host_initiator_test.cpp)
  target_link_libraries(tent_tpu_host_initiator_test
                        PRIVATE gtest tent_link_group ${CMAKE_DL_LIBS})
  target_include_directories(tent_tpu_host_initiator_test
                             PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
  add_test(NAME tent_tpu_host_initiator_test
           COMMAND tent_tpu_host_initiator_test)
  set_tests_properties(tent_tpu_host_initiator_test PROPERTIES TIMEOUT 300)
  if(USE_TPU)
    add_dependencies(tent_tpu_host_initiator_test mock_tpu_pjrt)
    target_compile_definitions(
      tent_tpu_host_initiator_test
      PRIVATE MOCK_TPU_PJRT_LIB="$<TARGET_FILE:mock_tpu_pjrt>")
  else()
    set_tests_properties(
      tent_tpu_host_initiator_test
      PROPERTIES ENVIRONMENT "TENT_TPU_MOCK_PEER=${TENT_TPU_MOCK_PEER}")
  endif()
endif()

# XPU SYCL platform test: exercises XpuPlatform (device allocation, pointer
# classification, VRAM<->host staging copy) against the real oneAPI SYCL
# backend. USE_XPU is a direct-link build, so the test links libsycl (via
# platform_xpu inside tent_link_group) and is compiled with -fsycl. It falls
# back to the OpenCL CPU device when no Intel GPU is present, and skips itself
# when no SYCL device is visible at all.
if(USE_XPU)
  add_executable(tent_xpu_platform_test xpu/xpu_platform_test.cpp)
  target_link_libraries(tent_xpu_platform_test PRIVATE gtest gtest_main
                                                       tent_link_group)
  target_include_directories(tent_xpu_platform_test
                             PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
  add_test(NAME tent_xpu_platform_test COMMAND tent_xpu_platform_test)

  # XPU staging transport test: drives XpuTransport's VRAM<->host staging hop
  # through the active XpuPlatform (Platform::getLoader()). Like the platform
  # test it links libsycl via tent_link_group and skips when no SYCL device is
  # visible.
  add_executable(tent_xpu_transport_test xpu/xpu_transport_test.cpp)
  target_link_libraries(tent_xpu_transport_test PRIVATE gtest gtest_main
                                                        tent_link_group)
  target_include_directories(tent_xpu_transport_test
                             PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
  add_test(NAME tent_xpu_transport_test COMMAND tent_xpu_transport_test)

  add_executable(tent_xpu_engine_test xpu/xpu_engine_test.cpp)
  target_link_libraries(tent_xpu_engine_test PRIVATE gtest gtest_main
                                                     tent_link_group)
  target_include_directories(tent_xpu_engine_test
                             PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
  add_test(NAME tent_xpu_engine_test COMMAND tent_xpu_engine_test)
  set_tests_properties(tent_xpu_engine_test PROPERTIES TIMEOUT 300)

  # Cross-process PCIe P2P over Level Zero IPC: the peer engine is this binary
  # re-executed in peer mode, so it has its own main() (no gtest_main). Needs a
  # real Intel GPU and Yama ptrace_scope <= 1 (or CAP_SYS_PTRACE); skips
  # otherwise.
  add_executable(tent_xpu_ipc_process_test xpu/xpu_ipc_process_test.cpp)
  target_link_libraries(tent_xpu_ipc_process_test PRIVATE gtest tent_link_group)
  target_include_directories(tent_xpu_ipc_process_test
                             PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
  add_test(NAME tent_xpu_ipc_process_test COMMAND tent_xpu_ipc_process_test)
  set_tests_properties(tent_xpu_ipc_process_test PROPERTIES TIMEOUT 300)

  # XPU <-> file through GDS on the cuFile-compatible library. Skips unless
  # MC_TENT_XPU_GDS_DIR names a directory on a file system the library supports.
  if(USE_XPU_GDS)
    add_executable(tent_xpu_gds_file_test xpu/xpu_gds_file_test.cpp)
    target_link_libraries(tent_xpu_gds_file_test PRIVATE gtest gtest_main
                                                         tent_link_group)
    target_include_directories(tent_xpu_gds_file_test
                               PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
    add_test(NAME tent_xpu_gds_file_test COMMAND tent_xpu_gds_file_test)
    set_tests_properties(tent_xpu_gds_file_test PROPERTIES TIMEOUT 300)
  endif()
endif()

# NOT registered via add_test: the test needs a real CUDA device (it exports a
# real CUDA IPC handle), so it must be run manually on a GPU host. Only built
# when CUDA is enabled: the test includes CUDA headers directly.
if(USE_CUDA)
  add_executable(tent_nvlink_ipc_handle_sharing_test
                 nvlink_ipc_handle_sharing_test.cpp)
  target_link_libraries(tent_nvlink_ipc_handle_sharing_test
                        PRIVATE gtest gtest_main tent_link_group)
  target_include_directories(tent_nvlink_ipc_handle_sharing_test
                             PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
endif()

if(USE_CUDA
   AND UNIX
   AND NOT APPLE)
  add_executable(tent_nvlink_ipc_attr_test nvlink_ipc_attr_test.cpp)
  target_link_libraries(tent_nvlink_ipc_attr_test PRIVATE gtest gtest_main
                                                          tent_link_group)
  if(TARGET asio_shared)
    target_link_libraries(tent_nvlink_ipc_attr_test PRIVATE asio_shared)
  endif()
  target_include_directories(tent_nvlink_ipc_attr_test
                             PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
  target_link_options(
    tent_nvlink_ipc_attr_test
    PRIVATE
    "-Wl,--wrap=cudaGetDevice"
    "-Wl,--wrap=cudaSetDevice"
    "-Wl,--wrap=cudaGetDeviceCount"
    "-Wl,--wrap=cudaDeviceCanAccessPeer"
    "-Wl,--wrap=cudaDeviceEnablePeerAccess"
    "-Wl,--wrap=dlopen"
    "-Wl,--wrap=dlsym"
    "-Wl,--wrap=cudaIpcGetMemHandle"
    "-Wl,--wrap=cudaIpcOpenMemHandle"
    "-Wl,--wrap=cudaIpcCloseMemHandle")
  add_test(NAME tent_nvlink_ipc_attr_test COMMAND tent_nvlink_ipc_attr_test)
endif()

# A peer restart invalidates every connection pooled for it; one failed call
# must flush the whole pool. Loopback only, no NIC required.
add_executable(tent_rpc_reconnect_test rpc_reconnect_test.cpp)
target_link_libraries(tent_rpc_reconnect_test PRIVATE gtest gtest_main
                                                      tent_link_group)
if(TARGET asio_shared)
  target_link_libraries(tent_rpc_reconnect_test PRIVATE asio_shared)
endif()
target_include_directories(tent_rpc_reconnect_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
add_test(NAME tent_rpc_reconnect_test COMMAND tent_rpc_reconnect_test)

if(USE_ASCEND OR USE_ASCEND_DIRECT)
  add_executable(tent_ascend_direct_transport_test
                 ascend_direct_transport_test.cpp)
  target_link_libraries(tent_ascend_direct_transport_test
                        PRIVATE gtest gtest_main tent_link_group glog::glog)
  if(TARGET asio_shared)
    target_link_libraries(tent_ascend_direct_transport_test PRIVATE asio_shared)
  endif()
  target_include_directories(tent_ascend_direct_transport_test
                             PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
  set_target_properties(tent_ascend_direct_transport_test
                        PROPERTIES LINK_FLAGS "-Wl,--allow-shlib-undefined")
  if(TARGET ascend_allocator)
    target_compile_definitions(tent_ascend_direct_transport_test
                               PRIVATE TENT_HAS_ASCEND_ALLOCATOR)
  endif()
  add_test(NAME tent_ascend_direct_transport_test
           COMMAND tent_ascend_direct_transport_test)
endif()

if(USE_ASCEND_DIRECT)
  add_executable(tent_shared_host_mapper_test shared_host_mapper_test.cpp)
  target_link_libraries(tent_shared_host_mapper_test PRIVATE gtest gtest_main
                                                             tent_link_group)
  target_include_directories(tent_shared_host_mapper_test
                             PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
  add_test(NAME tent_shared_host_mapper_test
           COMMAND tent_shared_host_mapper_test)
endif()

add_executable(tent_segment_desc_retry_test segment_desc_retry_test.cpp)
target_link_libraries(tent_segment_desc_retry_test PRIVATE gtest gtest_main
                                                           tent_link_group)
if(TARGET asio_shared)
  target_link_libraries(tent_segment_desc_retry_test PRIVATE asio_shared)
endif()
target_include_directories(tent_segment_desc_retry_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
add_test(NAME tent_segment_desc_retry_test COMMAND tent_segment_desc_retry_test)
# Dead-peer checks leave the RPC port unbound while waiting for FIN. Another
# parallel TENT test could claim it and answer the retry.
set_tests_properties(tent_segment_desc_retry_test PROPERTIES TIMEOUT 60
                                                             RUN_SERIAL TRUE)

if(USE_MEMFABRIC)
  # Supply the real trans API and mock GVA API before the production archive.
  add_executable(
    tent_memfabric_transport_test
    memfabric_transport_test.cpp
    ../src/transport/memfabric/memfabric_under_api.cpp)
  target_compile_definitions(tent_memfabric_transport_test
                             PRIVATE TENT_MEMFABRIC_TEST_GVA_API)
  target_link_libraries(tent_memfabric_transport_test
                        PRIVATE gtest gtest_main tent_link_group glog::glog)
  target_include_directories(
    tent_memfabric_transport_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include
                                          ${CMAKE_CURRENT_SOURCE_DIR}/mock_acl)
  add_test(NAME tent_memfabric_transport_test
           COMMAND tent_memfabric_transport_test)
endif()

# Fabric transport: attribute codec and slicing math, plus end-to-end cases on
# libfabric's tcp;ofi_rxm provider (no fabric hardware needed). Each e2e case
# forks a server before the client engine starts, so it runs in its own process.
if(TARGET tent_xport_fabric)
  add_executable(tent_fabric_attrs_test fabric_attrs_test.cpp)
  target_link_libraries(tent_fabric_attrs_test PRIVATE gtest gtest_main
                                                       tent_link_group)
  target_include_directories(tent_fabric_attrs_test
                             PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
  add_test(NAME tent_fabric_attrs_test COMMAND tent_fabric_attrs_test)

  add_executable(tent_fabric_transport_test fabric_transport_test.cpp)
  target_link_libraries(tent_fabric_transport_test PRIVATE gtest gtest_main
                                                           tent_link_group)
  target_include_directories(tent_fabric_transport_test
                             PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
  add_test(NAME tent_fabric_buffer_lifetime_test
           COMMAND tent_fabric_transport_test
                   --gtest_filter=FabricBufferLifetimeTest.*)
  set_tests_properties(tent_fabric_buffer_lifetime_test PROPERTIES TIMEOUT 60)
  foreach(
    case
    WriteThenRead
    SmallUnalignedTransfers
    TransfersStraddleChunks
    LoopbackToOwnSegment
    UnregisteredTargetIsRejected
    PeerLossFails
    QueuedOpFailsWhileCreditIsHeld
    OverdueOpHoldsTaskAndBuffer)
    add_test(NAME tent_fabric_transport_${case}
             COMMAND tent_fabric_transport_test
                     --gtest_filter=FabricTransportTest.${case})
    set_tests_properties(tent_fabric_transport_${case} PROPERTIES TIMEOUT 120)
  endforeach()
endif()

if(USE_MLU)
  foreach(suite platform transport engine process)
    add_executable(tent_mlu_${suite}_test mlu/mlu_${suite}_test.cpp)
    target_link_libraries(tent_mlu_${suite}_test PRIVATE gtest gtest_main
                                                         tent_link_group)
    target_include_directories(tent_mlu_${suite}_test
                               PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
    add_test(NAME tent_mlu_${suite}_test COMMAND tent_mlu_${suite}_test)
    set_tests_properties(tent_mlu_${suite}_test PROPERTIES TIMEOUT 300)
  endforeach()
  target_link_options(
    tent_mlu_platform_test PRIVATE "-Wl,--wrap=cnrtGetDeviceCount"
    "-Wl,--wrap=cnrtDeviceGetPCIBusId")
  foreach(suite transport engine)
    target_link_options(
      tent_mlu_${suite}_test PRIVATE "-Wl,--wrap=cnGetMemAttribute"
      "-Wl,--wrap=cnrtGetPeerAccessibility")
  endforeach()
  target_link_options(
    tent_mlu_transport_test
    PRIVATE
    "-Wl,--wrap=cnrtGetDeviceCount"
    "-Wl,--wrap=cnrtDeviceGetPCIBusId"
    "-Wl,--wrap=cnrtHostMalloc"
    "-Wl,--wrap=cnrtFreeHost"
    "-Wl,--wrap=cnrtMapMemHandle"
    "-Wl,--wrap=cnrtUnMapMemHandle"
    "-Wl,--wrap=numa_move_pages"
    "-Wl,--wrap=cnPlaceNotifier"
    "-Wl,--wrap=cnDestroyNotifier"
    "-Wl,--wrap=cnMemcpyAsync_V3"
    "-Wl,--wrap=cnMemcpyPeerAsync"
    "-Wl,--wrap=cnMemcpyHtoD"
    "-Wl,--wrap=cnMemcpyDtoH"
    "-Wl,--wrap=cnQueueSync"
    "-Wl,--wrap=cnQueryNotifier"
    "-Wl,--wrap=cnQueryQueue")
endif()

# Exercise the C translation unit against the production shared library.
enable_language(C)
add_executable(tent_c_status_test c_status_test.cpp status_c_api_smoke.c)
target_link_libraries(tent_c_status_test PRIVATE tent_shared tent_interface
                                                 gtest gtest_main)
add_test(NAME tent_c_status_test COMMAND tent_c_status_test)

if(COMMAND mooncake_set_heavy_compile_target)
  mooncake_set_heavy_compile_target(tent_rdma_transport_test)
endif()
