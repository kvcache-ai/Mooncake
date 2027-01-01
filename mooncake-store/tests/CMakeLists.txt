set(MOONCAKE_STORE_TESTS_SOURCE_DIR ${CMAKE_CURRENT_SOURCE_DIR})

brpc_fast_generate(OUT_HDRS smoke_headers OUT_SRCS smoke_sources PROTO_FILES
                   brpc_fast_smoke.proto)
add_executable(brpc_fast_smoke_test brpc_fast_smoke_test.cpp ${smoke_headers}
                                    ${smoke_sources})
target_include_directories(brpc_fast_smoke_test
                           PRIVATE "${CMAKE_CURRENT_BINARY_DIR}")
target_link_libraries(brpc_fast_smoke_test PRIVATE brpc_fast::brpc_fast
                                                   gtest_main)
add_test(NAME brpc_fast_smoke_test COMMAND brpc_fast_smoke_test)

if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
  # Exercise the Python export map even when Store has no bRPC callers.
  add_library(brpc_fast_isolation MODULE brpc_fast_isolation.cpp)
  target_link_libraries(brpc_fast_isolation PRIVATE brpc_fast::brpc_fast)
  set(_map "${PROJECT_SOURCE_DIR}/../mooncake-integration/store/_store.map")
  set_property(
    TARGET brpc_fast_isolation
    APPEND
    PROPERTY LINK_DEPENDS "${_map}")
  target_link_options(brpc_fast_isolation PRIVATE "-Wl,--exclude-libs,ALL"
                      "-Wl,--version-script=${_map}")
  add_test(NAME brpc_fast_isolation_test
           COMMAND "${CMAKE_NM}" -D --defined-only
                   $<TARGET_FILE:brpc_fast_isolation>)
  set_tests_properties(
    brpc_fast_isolation_test PROPERTIES PASS_REGULAR_EXPRESSION
                                        "^[0-9a-fA-F]+ T PyInit__store[\r\n]*$")
endif()

function(add_store_test name)
  add_executable(${name} ${ARGN})
  target_include_directories(${name} PRIVATE ${MOONCAKE_STORE_TESTS_SOURCE_DIR})
  target_link_libraries(
    ${name}
    PUBLIC mooncake_store
           master_service_test_peer
           transfer_engine
           cachelib_memory_allocator
           ${ETCD_WRAPPER_LIB}
           glog::glog
           ibverbs
           gtest
           gtest_main
           pthread)
  add_test(NAME ${name} COMMAND ${name})
endfunction()

function(add_ha_test name)
  add_executable(${name} ${ARGN})
  target_include_directories(${name} PRIVATE ${MOONCAKE_STORE_TESTS_SOURCE_DIR})
  target_link_libraries(
    ${name}
    PUBLIC mooncake_store
           master_service_test_peer
           transfer_engine
           cachelib_memory_allocator
           ${ETCD_WRAPPER_LIB}
           glog::glog
           gflags::gflags
           ibverbs
           gtest
           gtest_main
           pthread)
  add_test(NAME ${name} COMMAND ${name})
endfunction()

add_store_test(buffer_allocator_test buffer_allocator_test.cpp)
add_store_test(engram_coordinator_test engram_coordinator_test.cpp)
add_store_test(
  master_rpc_contract_and_siblings_test
  master_rpc_contract_and_siblings_test.cpp
  master_rpc_contract_isolation_test.cpp)
add_store_test(weight_management_contract_test
               weight_management_contract_test.cpp)
add_store_test(weight_metadata_store_test weight_metadata_store_test.cpp)
add_store_test(weight_residency_planner_test weight_residency_planner_test.cpp)
add_store_test(weight_revision_lease_test weight_revision_lease_test.cpp)
add_store_test(region_driver_test region_driver_test.cpp)
add_store_test(replica_allocator_test replica_allocator_test.cpp)
add_store_test(segment_pool_test segment_pool_test.cpp)
add_store_test(runtime_accelerator_test runtime_accelerator_test.cpp)
if(USE_CUDA)
  find_package(CUDAToolkit REQUIRED)
  add_executable(cuda_ipc_buffer_test cuda_ipc_buffer_test.cpp)
  target_link_libraries(cuda_ipc_buffer_test
                        PRIVATE mooncake_store ${CMAKE_DL_LIBS} CUDA::cudart)
  add_test(NAME cuda_ipc_buffer_test COMMAND cuda_ipc_buffer_test)
  set_tests_properties(cuda_ipc_buffer_test PROPERTIES SKIP_RETURN_CODE 77
                                                       TIMEOUT 60)
endif()
if(USE_MLU)
  foreach(mlu_test mlu_accelerator_test mlu_store_test)
    # These tests do not use master_service_test_peer, which would pull the
    # production mooncake_store library back into shared builds.
    add_executable(${mlu_test} ${mlu_test}.cpp mlu_test_hooks.cpp)
    target_link_libraries(${mlu_test} PRIVATE mooncake_store_mlu_test gtest
                                              gtest_main pthread)
    target_link_options(${mlu_test} PRIVATE "-Wl,--wrap=cnrtMemcpy"
                        "-Wl,--wrap=cnrtHostMalloc" "-Wl,--wrap=cnrtFreeHost")
    add_test(NAME ${mlu_test} COMMAND ${mlu_test})
  endforeach()
endif()
add_store_test(real_client_shutdown_test real_client_shutdown_test.cpp)
if(CMAKE_SYSTEM_NAME STREQUAL "Linux" AND NOT BUILD_SHARED_LIBS)
  target_compile_definitions(real_client_shutdown_test
                             PRIVATE MOONCAKE_TEST_WRAP_UNREGISTER)
  target_link_options(
    real_client_shutdown_test PRIVATE
    "-Wl,--wrap=_ZN8mooncake6Client21unregisterLocalMemoryEPvb")
endif()
add_store_test(batch_read_fanout_test batch_read_fanout_test.cpp)
add_store_test(offload_read_scheduler_test offload_read_scheduler_test.cpp)
add_store_test(offload_read_chunk_config_test
               offload_read_chunk_config_test.cpp)
add_store_test(read_singleflight_test read_singleflight_test.cpp)
add_store_test(real_client_heartbeat_test real_client_heartbeat_test.cpp)
add_store_test(real_client_heartbeat_progress_test
               real_client_heartbeat_progress_test.cpp)
add_store_test(real_client_direct_read_test real_client_direct_read_test.cpp)
if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
  find_package(
    Python3
    COMPONENTS Interpreter
    REQUIRED)
  add_executable(ssd_fallback_node ssd_fallback_node.cpp)
  target_link_libraries(
    ssd_fallback_node PRIVATE mooncake_store transfer_engine asio_shared
                              gflags::gflags)
  foreach(read_mode single batch)
    foreach(fault pause crash)
      set(test_name ssd_fallback_${read_mode}_${fault})
      add_test(
        NAME ${test_name}
        COMMAND
          ${Python3_EXECUTABLE}
          ${CMAKE_CURRENT_SOURCE_DIR}/ssd_fallback_test.py --master
          $<TARGET_FILE:mooncake_master> --node
          $<TARGET_FILE:ssd_fallback_node> --work-dir
          ${CMAKE_CURRENT_BINARY_DIR}/${test_name} --read-mode ${read_mode}
          --fault ${fault})
      set_tests_properties(${test_name} PROPERTIES TIMEOUT 150 ENVIRONMENT
                                                   "MOONCAKE_STORE_CHECKSUM=1")
    endforeach()
  endforeach()
endif()
add_store_test(local_shm_conflict_test local_shm_conflict_test.cpp)
add_store_test(ranged_disk_lease_test ranged_disk_lease_test.cpp)
add_store_test(registered_pinned_memory_test registered_pinned_memory_test.cpp)
add_store_test(egm_store_pool_test egm_store_pool_test.cpp)
set_tests_properties(
  egm_store_pool_test
  PROPERTIES ENVIRONMENT "MC_USE_TENT=0;MOONCAKE_STORE_CHECKSUM=0" TIMEOUT 60)
add_store_test(client_liveness_test client_liveness_test.cpp)
add_store_test(client_session_registry_test client_session_registry_test.cpp)
add_store_test(client_session_expiry_test client_session_expiry_test.cpp)
add_store_test(replica_selection_test replica_selection_test.cpp
               replica_selection_config_test.cpp)
add_store_test(shared_nvme_kv_master_test shared_nvme_kv_master_test.cpp)
add_store_test(shared_nvme_kv_id_allocator_test
               shared_nvme_kv_id_allocator_test.cpp)
add_store_test(shared_nvme_kv_config_test shared_nvme_kv_config_test.cpp)
add_store_test(shared_nvme_kv_client_test shared_nvme_kv_client_test.cpp)
add_store_test(shared_nvme_kv_object_store_test
               shared_nvme_kv_object_store_test.cpp)
set_tests_properties(replica_selection_test
                     PROPERTIES ENVIRONMENT "MC_STORE_REPLICA_SCORING=0")
add_test(
  NAME replica_selection_env_opt_in_test
  COMMAND
    replica_selection_test
    --gtest_filter=ReplicaSelectionTest.EnvironmentOptInUsesBuiltinScorer:ReplicaSelectionTest.EnvironmentIsCachedButInjectedScorerRemainsLive
)
set_tests_properties(replica_selection_env_opt_in_test
                     PROPERTIES ENVIRONMENT "MC_STORE_REPLICA_SCORING=1")
add_store_test(session_tag_test session_tag_test.cpp)
add_store_test(kv_event_publisher_test kv_event_publisher_test.cpp
               kv_event_publisher_batching_test.cpp)
if(ENABLE_KV_EVENTS)
  target_compile_definitions(kv_event_publisher_test
                             PRIVATE MOONCAKE_ENABLE_KV_EVENTS=1)
  target_link_libraries(kv_event_publisher_test PRIVATE Mooncake::libzmq)
endif()
add_subdirectory(master_service)

add_store_test(master_service_test master_service_test.cpp)
add_store_test(piece_put_validation_test piece_put_validation_test.cpp)
add_store_test(piece_put_master_test piece_put_master_test.cpp)
add_store_test(piece_put_integration_test piece_put_integration_test.cpp)
add_store_test(master_service_restore_lifecycle_test
               master_service_restore_lifecycle_test.cpp)
if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
  target_link_libraries(master_service_restore_lifecycle_test
                        PRIVATE ${CMAKE_DL_LIBS})
endif()
if(ENABLE_KV_EVENTS)
  target_compile_definitions(master_service_restore_lifecycle_test
                             PRIVATE MOONCAKE_ENABLE_KV_EVENTS=1)
endif()
add_store_test(master_service_probe_policy_test
               master_service_probe_policy_test.cpp)
add_store_test(master_service_weight_management_test
               master_service_weight_management_test.cpp)
add_store_test(weight_group_lifecycle_test weight_group_lifecycle_test.cpp)
add_store_test(weight_manual_residency_e2e_test
               weight_manual_residency_e2e_test.cpp)
set_tests_properties(weight_manual_residency_e2e_test PROPERTIES TIMEOUT 420)
add_store_test(weight_reconciliation_test weight_reconciliation_test.cpp)
add_store_test(weight_management_rpc_test weight_management_rpc_test.cpp)
add_store_test(master_service_group_test master_service_group_test.cpp)
add_store_test(master_service_object_ref_test
               master_service_object_ref_test.cpp)
add_store_test(master_service_tenant_iteration_test
               master_service_tenant_iteration_test.cpp)
add_store_test(master_service_batch_read_test
               master_service_batch_read_test.cpp)
add_store_test(eviction_coordinator_test eviction_coordinator_test.cpp)
add_ha_test(master_service_evict_scenario_test
            master_service_evict_scenario_test.cpp)
target_link_libraries(master_service_evict_scenario_test
                      PRIVATE master_service_test_dsl)
add_store_test(master_service_scenario_test master_service_scenario_test.cpp)
target_link_libraries(master_service_scenario_test
                      PRIVATE master_service_test_dsl)
add_store_test(master_service_group_scenario_test
               master_service_group_scenario_test.cpp)
target_link_libraries(master_service_group_scenario_test
                      PRIVATE master_service_test_dsl)
add_store_test(master_service_tenant_scenario_test
               master_service_tenant_scenario_test.cpp)
target_link_libraries(master_service_tenant_scenario_test
                      PRIVATE master_service_test_dsl)
add_store_test(master_service_placement_scenario_test
               master_service_placement_scenario_test.cpp)
target_link_libraries(master_service_placement_scenario_test
                      PRIVATE master_service_test_dsl)
add_store_test(master_service_replication_scenario_test
               master_service_replication_scenario_test.cpp)
target_link_libraries(master_service_replication_scenario_test
                      PRIVATE master_service_test_dsl)
add_store_test(master_service_task_scenario_test
               master_service_task_scenario_test.cpp)
target_link_libraries(master_service_task_scenario_test
                      PRIVATE master_service_test_dsl)
add_store_test(master_service_segment_scenario_test
               master_service_segment_scenario_test.cpp)
target_link_libraries(master_service_segment_scenario_test
                      PRIVATE master_service_test_dsl)
add_store_test(master_service_dfs_scenario_test
               master_service_dfs_scenario_test.cpp)
target_link_libraries(master_service_dfs_scenario_test
                      PRIVATE master_service_test_dsl)
add_store_test(master_service_ssd_scenario_test
               master_service_ssd_scenario_test.cpp)
target_link_libraries(master_service_ssd_scenario_test
                      PRIVATE master_service_test_dsl)
add_store_test(master_service_offload_scenario_test
               master_service_offload_scenario_test.cpp)
target_link_libraries(master_service_offload_scenario_test
                      PRIVATE master_service_test_dsl)
add_store_test(master_service_concurrent_scenario_test
               master_service_concurrent_scenario_test.cpp)
target_link_libraries(master_service_concurrent_scenario_test
                      PRIVATE master_service_test_dsl)
add_store_test(config_helper_test config_helper_test.cpp)
add_store_test(master_service_config_test master_service_config_test.cpp
               master_config_test.cpp)
add_store_test(
  store_config_test
  master_metadata_config_test.cpp
  dfs_enablement_config_test.cpp
  cxl_segment_config_test.cpp
  client_numa_config_test.cpp
  nof_debug_config_test.cpp
  nof_register_config_test.cpp
  nof_worker_pool_config_test.cpp
  transfer_submitter_config_test.cpp
  file_per_key_config_test.cpp)
add_store_test(master_service_processing_key_double_erase_test
               master_service_processing_key_double_erase_test.cpp)
add_store_test(master_service_tenant_quota_test
               master_service_tenant_quota_test.cpp)
add_store_test(batch_remove_test batch_remove_test.cpp)
add_store_test(master_service_ssd_test master_service_ssd_test.cpp)
add_store_test(offload_on_evict_test offload_on_evict_test.cpp)
add_store_test(offload_on_evict_async_test offload_on_evict_async_test.cpp)
add_store_test(promotion_on_hit_test promotion_on_hit_test.cpp)
add_store_test(dynamic_replication_test dynamic_replication_test.cpp)
add_store_test(file_storage_promotion_test file_storage_promotion_test.cpp)
if(USE_NOF)
  add_store_test(nof_heartbeat_test nof_heartbeat_test.cpp)
  add_store_test(nof_env_reacquire_test nof_env_reacquire_test.cpp)
endif()
add_store_test(client_integration_test client_integration_test.cpp)
add_store_test(variadic_serialization_test variadic_serialization_test.cpp)
add_test(NAME client_hca_affinity_test
         COMMAND client_integration_test
                 --gtest_filter=HcaAffinityTest.*:ReadAffinityTest.*)
set_tests_properties(client_hca_affinity_test
                     PROPERTIES ENVIRONMENT "MC_STORE_HCA_AFFINITY=1")
add_test(
  NAME master_service_hca_affinity_test
  COMMAND
    master_service_test
    --gtest_filter=MasterServiceTest.MixedGpuBatchUsesEachKeysHcaHint:MasterServiceTest.PutAndBatchUpsertHonorReceiverHcaLocality:MasterServiceTest.HcaHintFallsBackForLargeOffsetObject
)
set_tests_properties(master_service_hca_affinity_test
                     PROPERTIES ENVIRONMENT "MC_STORE_HCA_AFFINITY=1")
add_store_test(soft_pin_rpc_test soft_pin_rpc_test.cpp)
add_store_test(batch_replica_clear_tenant_rpc_test
               batch_replica_clear_tenant_rpc_test.cpp)
add_store_test(rpc_worker_pool_test rpc_worker_pool_test.cpp)
add_test(
  NAME object_checksum_client_test
  COMMAND
    client_integration_test
    "--gtest_filter=ObjectChecksumTest.*:ClientIntegrationTest.ObjectChecksumRejectsCorruptedObject:ClientIntegrationTest.BatchPutPreservesObjectChecksumPairing:ClientIntegrationTest.*BatchWritesSkipChecksumFailures"
)
set_tests_properties(object_checksum_client_test
                     PROPERTIES ENVIRONMENT "MOONCAKE_STORE_CHECKSUM=1")
add_store_test(rpc_timeout_test rpc_timeout_test.cpp
               rpc_timeout_config_test.cpp)
add_store_test(rpc_error_mapping_test rpc_error_mapping_test.cpp)
if(USE_CXL)
  add_store_test(cxl_client_integration_test cxl_client_integration_test.cpp)
endif()
add_store_test(master_metrics_test master_metrics_test.cpp)
add_store_test(master_admin_server_test master_admin_server_test.cpp)
add_store_test(posix_file_test posix_file_test.cpp)
add_store_test(thread_pool_test thread_pool_test.cpp)
add_store_test(transfer_task_test transfer_task_test.cpp)
add_store_test(nvmeof_initiator_test nvmeof_initiator_test.cpp)
add_store_test(nof_page_registry_test nof_page_registry_test.cpp)
add_store_test(nof_probe_context_pool_test nof_probe_context_pool_test.cpp)
if(USE_TENT)
  target_compile_definitions(transfer_task_test PRIVATE USE_TENT)
  target_link_libraries(transfer_task_test PRIVATE tent_interface)
  add_test(
    NAME transfer_task_tent_completion_test
    COMMAND transfer_task_test
            --gtest_filter=TransferTaskTest.RemoteTransferWaitCompletesCorrectly
  )
  set_tests_properties(transfer_task_tent_completion_test
                       PROPERTIES ENVIRONMENT "MC_USE_TENT=1" TIMEOUT 30)
  add_test(
    NAME transfer_task_tent_shared_segment_test
    COMMAND
      transfer_task_test
      --gtest_filter=TransferTaskTest.NativeScatterPreservesSharedRemoteSegment)
  set_tests_properties(transfer_task_tent_shared_segment_test
                       PROPERTIES ENVIRONMENT "MC_USE_TENT=1" TIMEOUT 30)
endif()
find_package(CUDAToolkit QUIET)
if(CUDAToolkit_FOUND)
  target_compile_definitions(transfer_task_test PRIVATE MOONCAKE_TEST_CUDA_H2D)
  target_link_libraries(transfer_task_test PRIVATE CUDA::cudart)
endif()
if(USE_CUDA)
  find_package(CUDAToolkit REQUIRED)
  target_compile_definitions(transfer_task_test PRIVATE USE_CUDA)
endif()
if(USE_TENT)
  add_test(
    NAME transfer_scatter_tent_test
    COMMAND
      transfer_task_test
      --gtest_filter=TransferTaskTest.TransferScatterHandlesFragmentedCpuBuffers
  )
  # Scatter transfers require a cancellable transport; without RDMA the default
  # TENT config only installs TCP, so swap it for HP_TCP.
  set_tests_properties(
    transfer_scatter_tent_test
    PROPERTIES
      ENVIRONMENT
      "MC_USE_TENT=1;MC_TENT_CONF={\"transports\":{\"tcp\":{\"enable\":false},\"hp_tcp\":{\"enable\":true}}}"
  )
  add_test(
    NAME transfer_submitter_scatter_tent_test
    COMMAND
      transfer_task_test
      --gtest_filter=TransferTaskTest.TransferSubmitterScatterUsesTentDataPath)
  set_tests_properties(transfer_submitter_scatter_tent_test
                       PROPERTIES ENVIRONMENT "MC_USE_TENT=1")
endif()
add_store_test(tenant_quota_test tenant_quota_test.cpp)
add_store_test(tenant_quota_manager_test tenant_quota_manager_test.cpp)
add_store_test(tenant_quota_policy_test tenant_quota_policy_test.cpp)
add_store_test(tenant_id_test tenant_id_test.cpp)
add_store_test(object_part_test object_part_test.cpp)
add_store_test(object_route_test object_route_test.cpp)
add_store_test(heap_optional_test heap_optional_test.cpp)
add_store_test(replica_pin_test replica_pin_test.cpp)
add_store_test(dynamic_replication_controller_test
               dynamic_replication_controller_test.cpp)
add_store_test(promotion_candidate_tracker_test
               promotion_candidate_tracker_test.cpp)
add_store_test(dynamic_replication_lease_table_test
               dynamic_replication_lease_table_test.cpp)
add_store_test(group_index_test group_index_test.cpp)
add_store_test(metadata_namespace_test metadata_namespace_test.cpp)
add_store_test(metadata_namespace_table_test metadata_namespace_table_test.cpp)
add_store_test(eviction_index_test eviction_index_test.cpp)
# These tests exercise metadata and the evictor without a transport runtime.
add_executable(parallel_eviction_test parallel_eviction_test.cpp)
target_link_libraries(
  parallel_eviction_test
  PRIVATE mooncake_store_master cachelib_memory_allocator glog::glog gtest_main
          yalantinglibs::yalantinglibs)
add_test(NAME parallel_eviction_test COMMAND parallel_eviction_test)
set_tests_properties(parallel_eviction_test PROPERTIES TIMEOUT 90)
add_store_test(evictor_test evictor_test.cpp)
add_store_test(client_readonly_query_test client_readonly_query_test.cpp)
add_store_test(prefetch_throttle_test prefetch_throttle_test.cpp)
add_store_test(prefetch_task_master_test prefetch_task_master_test.cpp)
add_store_test(prefetch_teardown_test prefetch_teardown_test.cpp)
add_executable(local_ssd_test local_ssd/local_ssd_test.cpp)
target_include_directories(local_ssd_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(local_ssd_test PRIVATE mooncake_local_ssd gtest
                                             gtest_main)
add_test(NAME local_ssd_test COMMAND local_ssd_test)
add_store_test(offset_allocator_test offset_allocator_test.cpp)
add_store_test(crc32c_test crc32c_test.cpp)
add_store_test(byte_size_test byte_size_test.cpp)
add_store_test(network_test network_test.cpp)
add_store_test(hugepage_config_test hugepage_config_test.cpp
               hugepage_size_env_test.cpp)
add_store_test(random_test random_test.cpp)
add_store_test(client_buffer_test client_buffer_test.cpp)
add_store_test(client_auto_port_config_test client_auto_port_config_test.cpp)
add_store_test(client_auto_discovery_config_test
               client_auto_discovery_config_test.cpp)
add_store_test(numa_allowed_nodes_test numa_allowed_nodes_test.cpp)
add_store_test(local_hot_cache_config_test local_hot_cache_config_test.cpp)
add_store_test(client_local_hot_cache_test client_local_hot_cache_test.cpp)
add_store_test(local_hot_cache_concurrency_test
               local_hot_cache_concurrency_test.cpp)
add_store_test(real_client_hugepage_register_test
               real_client_hugepage_register_test.cpp)
add_store_test(real_client_regular_page_register_test
               real_client_regular_page_register_test.cpp)
add_store_test(real_client_uninitialized_test
               real_client_uninitialized_test.cpp)
if(USE_HTTP)
  add_store_test(real_client_auto_port_retry_test
                 real_client_auto_port_retry_test.cpp)
endif()
add_store_test(client_tcp_local_memcpy_test client_tcp_local_memcpy_test.cpp)
add_store_test(pybind_client_test pybind_client_test.cpp)
add_store_test(standalone_client_test standalone_client_test.cpp)
add_store_test(client_rdma_notify_test client_rdma_notify_test.cpp)
add_store_test(embedded_master_test embedded_master_test.cpp)
if(USE_TENT)
  add_test(NAME standalone_client_tent_test
           COMMAND standalone_client_test --gtest_filter=MetadataModes/*)
  set_tests_properties(standalone_client_tent_test
                       PROPERTIES ENVIRONMENT "MC_USE_TENT=1;MC_FORCE_TCP=1")
endif()
# Store over TENT UB without hardware. Keep UB-only assertions separate from
# the general Store integration and hugepage regression suites.
if(USE_TENT AND USE_UB_MOCK)
  add_store_test(store_tent_ub_mock_test store_tent_ub_mock_test.cpp)
  target_link_libraries(store_tent_ub_mock_test PRIVATE tent_interface)
  target_include_directories(
    store_tent_ub_mock_test
    PRIVATE
      ${CMAKE_CURRENT_SOURCE_DIR}/../../mooncake-transfer-engine/tent/tests/ub_mock
  )
  set(STORE_UB_MOCK_ENV
      "MC_USE_TENT=1;MC_TENT_UB_MOCK=1;MC_TENT_CONF={\"transports\":{\"tcp\":{\"enable\":false},\"rdma\":{\"enable\":false},\"hp_tcp\":{\"enable\":false},\"shm\":{\"enable\":false},\"io_uring\":{\"enable\":false},\"ub\":{\"enable\":true}}}"
  )
  set_tests_properties(
    store_tent_ub_mock_test PROPERTIES ENVIRONMENT "${STORE_UB_MOCK_ENV}"
                                       TIMEOUT 300)
endif()
if(USE_CUDA)
  target_compile_definitions(pybind_client_test PRIVATE MOONCAKE_TEST_CUDA_H2D)
  target_link_libraries(pybind_client_test PRIVATE CUDA::cudart)
elseif(USE_XPU)
  # -fsycl already propagates from transfer_engine (TENT platform_xpu).
  target_compile_definitions(pybind_client_test PRIVATE MOONCAKE_TEST_XPU_H2D)
endif()
add_store_test(ipv6_client_test ipv6_client_test.cpp)
add_store_test(client_metrics_test client_metrics_test.cpp)
if(USE_NOF)
  add_store_test(nof_metrics_test nof_metrics_test.cpp)
endif()
add_store_test(client_host_identity_config_test
               client_host_identity_config_test.cpp)
add_store_test(client_metric_config_test client_metric_config_test.cpp)
add_test(
  NAME client_metric_cluster_id_test
  COMMAND
    client_metric_config_test
    --gtest_filter=ClientMetricClusterIdTest.MergeLabelsUsesConfiguredClusterId)
set_tests_properties(client_metric_cluster_id_test
                     PROPERTIES ENVIRONMENT "MC_STORE_CLUSTER_ID=test-cluster")
add_store_test(ssd_metrics_test ssd_metrics_test.cpp)
add_store_test(allocator_metric_test allocator_metric_test.cpp)
add_store_test(dfs_manager_test dfs_manager_test.cpp)
add_store_test(kvcs_manager_test kvcs_manager_test.cpp)
add_store_test(dfs_posix_test dfs_posix_test.cpp)
add_store_test(dfs_immutable_bucket_allocator_test
               dfs_immutable_bucket_allocator_test.cpp)
add_store_test(dfs_immutable_bucket_backend_test
               dfs_immutable_bucket_backend_test.cpp)
add_store_test(dfs_immutable_bucket_client_test
               dfs_immutable_bucket_client_test.cpp)
add_store_test(distributed_storage_config_test
               distributed_storage_config_test.cpp)
add_store_test(dfs_sync_client_test dfs_sync_client_test.cpp)
add_test(
  NAME dfs_read_checksum_test
  COMMAND
    dfs_sync_client_test
    "--gtest_filter=DfsSyncClientTest.BatchGetVerifiesDfsChecksum:DfsSyncClientTest.GetVerifiesDfsChecksumAndRecordsError"
)
set_tests_properties(dfs_read_checksum_test
                     PROPERTIES ENVIRONMENT "MOONCAKE_STORE_CHECKSUM=1")
if(USE_3FS)
  add_store_test(dfs_hf3fs_test dfs_hf3fs_test.cpp)
endif()
add_store_test(zstd_util_test zstd_util_test.cpp)
add_store_test(
  local_file_snapshot_object_store_test
  ha/snapshot/object/backends/local/local_file_snapshot_object_store_test.cpp)
add_store_test(file_util_test file_util_test.cpp)
add_ha_test(batch_oplog_snapshot_types_test
            ha/snapshot/batch_oplog/metadata_test.cpp)
add_ha_test(batch_oplog_snapshot_codec_test
            ha/snapshot/batch_oplog/codec_test.cpp)
add_ha_test(batch_oplog_snapshot_writer_test
            ha/snapshot/batch_oplog/writer_test.cpp)
add_ha_test(batch_oplog_snapshot_provider_test
            ha/snapshot/batch_oplog/provider_test.cpp)
find_package(AWSSDK QUIET COMPONENTS s3)
if(AWSSDK_FOUND)
  add_ha_test(s3_snapshot_object_store_test
              ha/snapshot/object/backends/s3/s3_snapshot_object_store_test.cpp)
  target_compile_definitions(s3_snapshot_object_store_test PRIVATE HAVE_AWS_SDK)
  target_link_libraries(s3_snapshot_object_store_test
                        PRIVATE ${AWSSDK_LINK_LIBRARIES})
endif()
add_ha_test(batch_oplog_snapshot_publisher_test
            ha/snapshot/batch_oplog/publisher_test.cpp)
add_ha_test(batch_oplog_pruning_coordinator_test
            ha/snapshot/batch_oplog/pruning_coordinator_test.cpp)
add_ha_test(batch_oplog_snapshot_gc_test ha/snapshot/batch_oplog/gc_test.cpp)
add_ha_test(batch_oplog_snapshot_coordinator_test
            ha/snapshot/batch_oplog/coordinator_test.cpp)
add_ha_test(batch_oplog_snapshot_promotion_test
            ha/snapshot/batch_oplog/promotion_test.cpp)
add_ha_test(batch_oplog_snapshot_rebootstrap_test
            ha/snapshot/batch_oplog/rebootstrap_test.cpp)
add_store_test(non_ha_reconnect_test non_ha_reconnect_test.cpp)
add_store_test(nvme_kv_connector_config_test nvme_kv/connector_config_test.cpp)
add_store_test(nvme_kv_executor_config_test nvme_kv/executor_config_test.cpp)
add_store_test(redis_connection_config_test redis_connection_config_test.cpp)
add_store_test(nvme_kv_io_concurrency_config_test
               nvme_kv/io_concurrency_config_test.cpp)
add_store_test(nvme_kv_storage_backend_test nvme_kv/storage_backend_test.cpp)
add_store_test(nvme_kv_object_store_test nvme_kv/object_store_test.cpp)
add_store_test(shared_nvme_kv_key_test shared_nvme_kv_key_test.cpp)
add_store_test(storage_backend_test storage_backend_test.cpp)
add_store_test(sharded_map_test sharded_map_test.cpp)
add_store_test(incremental_node_map_test incremental_node_map_test.cpp)
add_store_test(bucket_direct_write_test bucket_direct_write_test.cpp)
if(TARGET Mooncake::liburing)
  target_compile_definitions(bucket_direct_write_test PRIVATE USE_URING)
endif()
add_store_test(bucket_reclaim_test bucket_reclaim_test.cpp)
add_store_test(bucket_backend_config_test bucket_backend_config_test.cpp)
add_store_test(offset_allocator_backend_config_test
               offset_allocator_backend_config_test.cpp)
add_store_test(client_storage_backend_test client_storage_backend_test.cpp)
add_store_test(object_storage_adapter_test object_storage_adapter_test.cpp)
add_store_test(object_storage_backend_test object_storage_backend_test.cpp)
add_store_test(kvcs_object_storage_adapter_test
               kvcs_object_storage_adapter_test.cpp)
if(NOT MOONCAKE_KVCS_SDK_FOUND)
  target_compile_definitions(kvcs_object_storage_adapter_test
                             PRIVATE MOONCAKE_KVCS_TEST_NO_SDK=1)
else()
  target_compile_definitions(kvcs_object_storage_adapter_test
                             PRIVATE MOONCAKE_KVCS_TEST_SDK=1)
endif()
add_store_test(mutex_test mutex_test.cpp)
add_store_test(file_storage_test file_storage_test.cpp)
add_store_test(offload_read_executor_config_test
               offload_read_executor_config_test.cpp)
add_store_test(file_storage_config_test file_storage_config_test.cpp)
add_store_test(fileread_worker_pool_test fileread_worker_pool_test.cpp
               fileread_worker_pool_config_test.cpp)
add_store_test(nof_slice_coalescing_test nof_slice_coalescing_test.cpp)
if(MOONCAKE_OSS_ADAPTER_ENABLED)
  target_compile_definitions(file_storage_test PRIVATE HAVE_OSS_ADAPTER)
endif()
add_store_test(task_manager_test task_manager_test.cpp)
add_store_test(task_integration_test task_integration_test.cpp)
add_store_test(dummy_client_teardown_test dummy_client_teardown_test.cpp)
add_store_test(dummy_client_get_buffer_test dummy_client_get_buffer_test.cpp)
add_store_test(dummy_client_probe_key_test dummy_client_probe_key_test.cpp)
add_test(
  NAME dummy_client_object_checksum_test
  COMMAND
    dummy_client_get_buffer_test
    "--gtest_filter=DummyClientGetBufferTest.GetIntoRejectsCorruptedObjectWithChecksum:DummyClientGetBufferTest.BatchQueryPreservesObjectChecksum"
)
set_tests_properties(dummy_client_object_checksum_test
                     PROPERTIES ENVIRONMENT "MOONCAKE_STORE_CHECKSUM=1")
add_store_test(uds_transport_test uds_transport_test.cpp)
add_store_test(health_check_test health_check_test.cpp)
if(MOONCAKE_OSS_ADAPTER_ENABLED)
  add_store_test(oss_adapter_config_test oss_adapter_config_test.cpp)
  add_store_test(oss_adapter_test oss_adapter_test.cpp)
endif()
if(MOONCAKE_S3_ADAPTER_ENABLED)
  add_store_test(s3_adapter_config_test s3_adapter_config_test.cpp)
  add_store_test(s3_adapter_test s3_adapter_test.cpp)
  add_store_test(s3_adapter_engine_test s3_adapter_engine_test.cpp)
  add_store_test(s3_adapter_live_test s3_adapter_live_test.cpp)
  add_store_test(object_storage_xml_test object_storage_xml_test.cpp)
endif()
add_store_test(http_metadata_server_test http_metadata_server_test.cpp)
add_store_test(mmap_arena_test mmap_arena_test.cpp)
add_store_test(mmap_arena_config_test mmap_arena_config_test.cpp)
add_store_test(mmap_arena_fallback_test mmap_arena_fallback_test.cpp)
add_store_test(object_data_type_test object_data_type_test.cpp)
add_test(
  NAME kv_cache_kind_cli_test
  COMMAND
    ${PYTHON_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/kv_cache_kind_cli_test.py
    $<TARGET_FILE:mooncake_master>)
add_test(
  NAME prefix_eviction_cli_test
  COMMAND
    ${PYTHON_EXECUTABLE}
    ${CMAKE_CURRENT_SOURCE_DIR}/prefix_eviction_cli_test.py
    $<TARGET_FILE:mooncake_master>)
add_subdirectory(e2e)

add_executable(high_availability_test ha/leadership/high_availability_test.cpp)
target_include_directories(high_availability_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
if(STORE_USE_REDIS)
  target_sources(
    high_availability_test
    PRIVATE ha/leadership/backends/redis/high_availability_redis_test.cpp)
  target_link_libraries(high_availability_test PRIVATE Mooncake::hiredis)

endif()
if(STORE_USE_K8S_LEASE)
  target_sources(
    high_availability_test
    PRIVATE ha/leadership/backends/k8s/high_availability_k8s_test.cpp)
endif()
target_link_libraries(
  high_availability_test
  PUBLIC mooncake_store
         transfer_engine
         cachelib_memory_allocator
         ${ETCD_WRAPPER_LIB}
         glog::glog
         gtest
         gtest_main
         pthread)
if(STORE_USE_K8S_LEASE)
  target_link_libraries(high_availability_test PRIVATE ${K8S_LEASE_WRAPPER_LIB})
endif()
if(STORE_USE_ETCD
   OR STORE_USE_REDIS
   OR STORE_USE_K8S_LEASE)
  add_test(NAME high_availability_test COMMAND high_availability_test)
endif()
add_ha_test(
  ha_backend_availability_test ha/leadership/ha_backend_availability_test.cpp
  ha/leadership/client_ha_logging_test.cpp)
add_ha_test(leader_label_reconciler_test
            ha/leadership/leader_label_reconciler_test.cpp)
add_ha_test(oplog_batch_storage_test ha/oplog/oplog_batch_storage_test.cpp)
add_ha_test(ha_kv_backend_write_result_test
            ha/kv/ha_kv_backend_write_result_test.cpp)
# Exercise the actual etcd adapter with a controlled external helper. Keep this
# target independent of the real etcd helper/client so timeouts need no server.
add_executable(
  etcd_ha_kv_backend_write_result_test
  ha/kv/etcd_ha_kv_backend_write_result_test.cpp
  ../src/ha/kv/etcd_ha_kv_backend.cpp ../src/types.cpp)
target_include_directories(etcd_ha_kv_backend_write_result_test
                           PRIVATE ../include)
target_link_libraries(
  etcd_ha_kv_backend_write_result_test
  PRIVATE cachelib_memory_allocator
          yalantinglibs::yalantinglibs
          JsonCpp::JsonCpp
          glog::glog
          gtest
          gtest_main
          pthread)
add_test(NAME etcd_ha_kv_backend_write_result_test
         COMMAND etcd_ha_kv_backend_write_result_test)
add_ha_test(redis_ha_kv_backend_test ha/kv/redis_ha_kv_backend_test.cpp)
if(STORE_USE_REDIS)
  target_sources(
    redis_ha_kv_backend_test PRIVATE ha/kv/redis_oplog_ha_recovery_test.cpp
                                     ha/kv/redis_ha_kv_protocol_test.cpp)
  target_link_libraries(redis_ha_kv_backend_test PRIVATE Mooncake::hiredis)
  # gtest_main never calls gflags::ParseCommandLineFlags, so --redis_endpoint
  # would stay empty. This target provides main() instead.
  get_target_property(_redis_kv_test_libs redis_ha_kv_backend_test
                      LINK_LIBRARIES)
  list(REMOVE_ITEM _redis_kv_test_libs gtest_main)
  set_property(TARGET redis_ha_kv_backend_test PROPERTY LINK_LIBRARIES
                                                        ${_redis_kv_test_libs})
endif()
add_ha_test(oplog_batch_auditor_test ha/oplog/oplog_batch_auditor_test.cpp)
target_sources(oplog_batch_auditor_test
               PRIVATE ../tools/oplog_batch_auditor.cpp)
target_include_directories(oplog_batch_auditor_test
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/..)

add_executable(stress_workload_test stress_workload_test.cpp)
target_link_libraries(
  stress_workload_test
  PUBLIC mooncake_store
         transfer_engine
         cachelib_memory_allocator
         ${ETCD_WRAPPER_LIB}
         mooncake_common
         glog::glog
         gflags::gflags
         pthread)

# HA tests
add_ha_test(standby_state_machine_test
            ha/standby/standby_state_machine_test.cpp)
add_ha_test(ha_metric_manager_test ha/standby/ha_metric_manager_test.cpp)
add_ha_test(hot_standby_service_test ha/standby/hot_standby_service_test.cpp)
add_ha_test(standby_metadata_store_test
            ha/standby/standby_metadata_store_test.cpp)
add_ha_test(standby_controller_test ha/standby/standby_controller_test.cpp)
add_ha_test(oplog_applier_test ha/oplog/oplog_applier_test.cpp)
add_ha_test(oplog_types_test ha/oplog/oplog_types_test.cpp)
add_ha_test(oplog_batch_codec_test ha/oplog/oplog_batch_codec_test.cpp)
add_ha_test(oplog_batch_standby_reader_test
            ha/oplog/oplog_batch_standby_reader_test.cpp)
add_ha_test(batch_oplog_pruning_worker_test
            ha/oplog/batch_oplog_pruning_worker_test.cpp)
add_ha_test(ordered_oplog_writer_test ha/oplog/ordered_oplog_writer_test.cpp)
add_ha_test(ha_journal_test ha/oplog/ha_journal_test.cpp)
# SimpleExecutor owns a SimpleIOExecutor whose inline members call libaio when
# <libaio.h> is available at compile time. Link aio whenever the library can be
# located rather than relying on it being in the linker's default search path.
find_library(MOONCAKE_AIO_LIBRARY NAMES aio)
if(MOONCAKE_AIO_LIBRARY)
  target_link_libraries(ordered_oplog_writer_test
                        PRIVATE ${MOONCAKE_AIO_LIBRARY})
endif()
if(MOONCAKE_ENABLE_OPLOG_PERF_METRICS)
  target_compile_definitions(ha_metric_manager_test
                             PRIVATE MOONCAKE_ENABLE_OPLOG_PERF_METRICS)
  target_compile_definitions(oplog_batch_storage_test
                             PRIVATE MOONCAKE_ENABLE_OPLOG_PERF_METRICS)
  target_compile_definitions(ordered_oplog_writer_test
                             PRIVATE MOONCAKE_ENABLE_OPLOG_PERF_METRICS)
endif()
add_executable(
  oplog_test_failpoint_test ha/oplog/oplog_test_failpoint_test.cpp
                            ../src/ha/oplog/oplog_test_failpoint.cpp)
target_include_directories(oplog_test_failpoint_test
                           PRIVATE ${MOONCAKE_STORE_INCLUDE_ROOT})
target_compile_definitions(oplog_test_failpoint_test
                           PRIVATE MOONCAKE_ENABLE_TEST_FAILPOINTS)
target_link_libraries(oplog_test_failpoint_test PRIVATE glog::glog gtest
                                                        gtest_main pthread)
add_test(NAME oplog_test_failpoint_test COMMAND oplog_test_failpoint_test)
add_executable(shutdown_request_test shutdown_request_test.cpp
                                     ../src/shutdown_request.cpp)
target_include_directories(shutdown_request_test
                           PRIVATE ${MOONCAKE_STORE_INCLUDE_ROOT})
target_link_libraries(shutdown_request_test PRIVATE glog::glog gtest gtest_main
                                                    pthread)
add_test(NAME shutdown_request_test COMMAND shutdown_request_test)
add_ha_test(master_service_ha_test ha/master_service_ha_test.cpp)

foreach(
  target
  hot_standby_service_test
  oplog_applier_test
  oplog_batch_codec_test
  oplog_batch_standby_reader_test
  oplog_batch_storage_test
  ordered_oplog_writer_test
  ha_journal_test)
  target_link_libraries(${target} PRIVATE Mooncake::xxhash)
endforeach()

add_store_test(master_heartbeat_metric_test master_heartbeat_metric_test.cpp)

# Compile the production resource manager against a USRBIO test double, even
# when USE_3FS is disabled. Keep it separate from mooncake_store's real client.
add_executable(
  hf3fs_resource_manager_test hf3fs_resource_manager_test.cpp
                              ../src/hf3fs/hf3fs_resource_manager.cpp)
target_include_directories(hf3fs_resource_manager_test BEFORE
                           PRIVATE hf3fs_stub ${MOONCAKE_STORE_INCLUDE_ROOT})
target_link_libraries(hf3fs_resource_manager_test PRIVATE gtest gtest_main
                                                          pthread)
add_test(NAME hf3fs_resource_manager_test COMMAND hf3fs_resource_manager_test)

add_store_test(weight_cold_import_e2e_test weight_cold_import_e2e_test.cpp)
target_link_options(weight_cold_import_e2e_test PRIVATE
                    "-Wl,--wrap=posix_memalign" "-Wl,--wrap=pread")
add_store_test(weight_cold_process_e2e_test weight_cold_process_e2e_test.cpp)
set_tests_properties(weight_cold_process_e2e_test PROPERTIES TIMEOUT 300)
set_tests_properties(weight_cold_import_e2e_test PROPERTIES TIMEOUT 420)
add_store_test(cold_write_journal_test cold_write_journal_test.cpp)
add_store_test(weight_cold_write_test weight_cold_write_test.cpp)
target_link_options(weight_cold_write_test PRIVATE "-Wl,--wrap=pwrite")

# Throttle the largest single-TU Store tests via heavy_compile_pool so Ninja
# does not compile multiple multi-GB test units simultaneously on CI runners.
if(COMMAND mooncake_set_heavy_compile_target)
  mooncake_set_heavy_compile_target(
    storage_backend_test master_service_ha_test master_service_test
    pybind_client_test file_storage_test)
endif()
