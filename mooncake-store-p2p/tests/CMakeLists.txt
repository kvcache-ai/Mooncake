function(add_p2p_store_executable name)
    cmake_parse_arguments(TEST "CUSTOM_MAIN" "STORE_LIBRARY" "" ${ARGN})
    if(NOT TEST_STORE_LIBRARY)
        set(TEST_STORE_LIBRARY mooncake_store_p2p)
    endif()
    add_executable(${name} ${TEST_UNPARSED_ARGUMENTS})
    target_link_libraries(${name} PRIVATE
        ${TEST_STORE_LIBRARY} mooncake_common glog::glog ibverbs gtest pthread)
    if(NOT TEST_CUSTOM_MAIN)
        target_link_libraries(${name} PRIVATE gtest_main)
    endif()
endfunction()

function(add_p2p_store_test name)
    add_p2p_store_executable(${name} ${ARGN})
    add_test(NAME ${name} COMMAND ${name})
    set_tests_properties(${name} PROPERTIES LABELS "p2p;client;unit")
endfunction()

function(add_p2p_master_test name)
    add_p2p_store_test(${name} ${ARGN})
    set_tests_properties(${name} PROPERTIES LABELS "p2p;master;unit")
endfunction()

function(add_p2p_common_test name)
    add_p2p_store_executable(${name}_p2p ${ARGN})
    add_test(NAME ${name}_p2p COMMAND ${name}_p2p)
endfunction()

add_p2p_common_test(buffer_allocator_test CUSTOM_MAIN buffer_allocator_test.cpp)
add_p2p_common_test(posix_file_test CUSTOM_MAIN posix_file_test.cpp)
add_p2p_common_test(thread_pool_test CUSTOM_MAIN thread_pool_test.cpp)
add_p2p_common_test(offset_allocator_test CUSTOM_MAIN offset_allocator_test.cpp)
add_p2p_common_test(utils_test utils_test.cpp)
add_p2p_common_test(network_test network_test.cpp)
add_p2p_common_test(byte_size_test byte_size_test.cpp)
add_p2p_common_test(client_auto_port_config_test client_auto_port_config_test.cpp)
add_p2p_common_test(client_buffer_test CUSTOM_MAIN client_buffer_test.cpp)
add_p2p_common_test(hugepage_config_test hugepage_config_test.cpp
                    hugepage_size_env_test.cpp)
add_p2p_common_test(mmap_arena_fallback_test CUSTOM_MAIN mmap_arena_fallback_test.cpp)
add_p2p_common_test(ipv6_parsing_test CUSTOM_MAIN ipv6_parsing_test.cpp)
add_p2p_common_test(serializer_test CUSTOM_MAIN serializer_test.cpp)
add_p2p_common_test(shm_helper_test shm_helper_test.cpp)
add_p2p_common_test(mutex_test mutex_test.cpp)
add_p2p_common_test(real_client_deployment_test real_client_deployment_test.cpp)
set_tests_properties(real_client_deployment_test_p2p PROPERTIES
    LABELS "p2p;client;deployment;shm;ping" TIMEOUT 180)

# master side
add_p2p_master_test(p2p_route_table_test p2p_route_table_test.cpp)
add_p2p_master_test(p2p_rpc_types_test p2p_rpc_types_test.cpp)
add_p2p_master_test(p2p_master_rpc_test p2p_master_rpc_test.cpp)
set_tests_properties(p2p_master_rpc_test PROPERTIES TIMEOUT 60)
add_p2p_master_test(p2p_master_service_test p2p_master_service_test.cpp)
add_p2p_master_test(p2p_master_http_endpoints_test p2p_master_http_endpoints_test.cpp)
add_p2p_master_test(p2p_master_metrics_test p2p_master_metrics_test.cpp)
add_p2p_master_test(client_metrics_aggregator_test client_metrics_aggregator_test.cpp)
add_p2p_master_test(p2p_segment_manager_test p2p_segment_manager_test.cpp)
add_p2p_master_test(p2p_client_manager_test p2p_client_manager_test.cpp)
add_p2p_master_test(p2p_election_readiness_test ha/p2p_election_readiness_test.cpp)
add_p2p_master_test(p2p_client_meta_test p2p_client_meta_test.cpp)
set_tests_properties(p2p_master_rpc_test p2p_master_http_endpoints_test
    PROPERTIES LABELS "p2p;master;integration")

add_executable(stress_workload_test_p2p stress_workload_test.cpp)
target_link_libraries(stress_workload_test_p2p PRIVATE
    mooncake_store_p2p gflags::gflags pthread)

# client side
if(WITH_STORE_P2P_KVCS)
  find_package(PkgConfig REQUIRED)
  pkg_check_modules(P2P_TEST_KVCS REQUIRED kvcs=1.0.2)
  add_library(p2p_fake_kvcs_sdk SHARED fake_p2p_kvcs_sdk.cpp)
  target_include_directories(p2p_fake_kvcs_sdk
                             PRIVATE ${P2P_TEST_KVCS_INCLUDE_DIRS})
  target_link_libraries(p2p_fake_kvcs_sdk PRIVATE pthread)
  set_target_properties(
    p2p_fake_kvcs_sdk
    PROPERTIES OUTPUT_NAME kvcs
               SOVERSION 1
               LIBRARY_OUTPUT_DIRECTORY "${CMAKE_CURRENT_BINARY_DIR}/fake_kvcs")

  add_p2p_store_test(p2p_kvcs_tuning_test p2p_kvcs_tuning_test.cpp)
  add_dependencies(p2p_kvcs_tuning_test p2p_fake_kvcs_sdk)
  target_link_libraries(p2p_kvcs_tuning_test PRIVATE ${CMAKE_DL_LIBS})
  set(kvcs_test_library_path "$<TARGET_FILE_DIR:p2p_fake_kvcs_sdk>")
  if(NOT "$ENV{LD_LIBRARY_PATH}" STREQUAL "")
    string(APPEND kvcs_test_library_path ":$ENV{LD_LIBRARY_PATH}")
  endif()
  set_tests_properties(
    p2p_kvcs_tuning_test PROPERTIES TIMEOUT 60 ENVIRONMENT
                                    "LD_LIBRARY_PATH=${kvcs_test_library_path}")
endif()
add_p2p_store_test(inflight_tracker_test_p2p inflight_tracker_test.cpp)
set_tests_properties(inflight_tracker_test_p2p PROPERTIES TIMEOUT 60)
add_p2p_store_executable(p2p_real_client_test p2p_real_client_test.cpp)
add_test(NAME p2p_real_client_test COMMAND p2p_real_client_test
    --gtest_filter=-P2PRealClientTest.IPv6LoopbackPutGet)
add_test(NAME p2p_real_client_ipv6_test COMMAND p2p_real_client_test
    --gtest_filter=P2PRealClientTest.IPv6LoopbackPutGet)
set_tests_properties(p2p_real_client_test p2p_real_client_ipv6_test
    PROPERTIES LABELS "p2p;client;integration" TIMEOUT 120)
set_tests_properties(p2p_real_client_ipv6_test
    PROPERTIES ENVIRONMENT "MC_USE_IPV6=1")
add_p2p_store_test(p2p_client_integration_test
                   p2p_client_integration_in_process_test.cpp)
add_p2p_store_test(p2p_client_cross_process_test CUSTOM_MAIN
                   p2p_client_integration_cross_process_test.cpp)
add_p2p_store_test(p2p_client_http_endpoints_test p2p_client_http_endpoints_test.cpp)
add_p2p_store_test(p2p_register_concurrency_test CUSTOM_MAIN p2p_register_concurrency_test.cpp)
add_p2p_store_test(peer_client_test CUSTOM_MAIN peer_client_test.cpp)
set_tests_properties(p2p_client_integration_test p2p_client_cross_process_test
    peer_client_test
    PROPERTIES TIMEOUT 600)
# Explicit benchmark binary: never count it as a default functional CTest.
add_p2p_store_executable(peer_client_perf_test peer_client_perf_test.cpp)
add_p2p_store_test(client_rpc_service_test client_rpc_service_test.cpp)
add_p2p_store_test(data_manager_v1_test data_manager_v1_test.cpp)
add_p2p_store_test(data_manager_contract_test data_manager_contract_test.cpp)
add_p2p_store_test(data_manager_differential_test data_manager_differential_test.cpp)

# V2 component tests
add_p2p_store_test(v2_block_registry_test v2/block_registry_test.cpp)
add_p2p_store_test(v2_block_index_test v2/block_index_test.cpp)
add_p2p_store_test(v2_block_pool_test v2/block_pool_test.cpp)
add_p2p_store_test(v2_local_copy_engine_test v2/local_copy_engine_test.cpp)
add_p2p_store_test(v2_block_index_ordering_test
                   v2/block_index_ordering_test.cpp)
add_p2p_store_test(v2_block_index_failure_test v2/block_index_failure_test.cpp)
set_tests_properties(v2_block_index_test v2_block_index_ordering_test
                     v2_block_index_failure_test PROPERTIES TIMEOUT 60)
add_p2p_store_test(v2_eviction_policy_test v2/eviction_policy_test.cpp)
add_p2p_store_test(v2_movement_tracker_test v2/movement_tracker_test.cpp)
add_p2p_store_test(v2_tier_graph_test v2/tier_graph_test.cpp)
add_p2p_store_test(v2_frequency_tracker_test v2/frequency_tracker_test.cpp)
add_p2p_store_test(v2_lease_manager_test v2/lease_manager_test.cpp)
add_p2p_store_test(v2_transfer_coordinator_test v2/transfer_coordinator_test.cpp)
set_tests_properties(v2_transfer_coordinator_test PROPERTIES TIMEOUT 60)
add_p2p_store_test(v2_data_manager_transfer_test v2/data_manager_transfer_test.cpp)
set_tests_properties(v2_data_manager_transfer_test PROPERTIES TIMEOUT 60)
add_p2p_store_test(v2_tiler_manager_test v2/tiler_manager_test.cpp)
add_p2p_store_test(v2_config_test v2/config_test.cpp)
add_p2p_store_test(v2_metrics_test v2/metrics_test.cpp)
add_p2p_store_test(v2_event_center_test v2/event_center_test.cpp)
add_p2p_store_test(v2_movement_consumers_test v2/movement_consumers_test.cpp)
add_p2p_store_test(v2_migration_engine_test v2/migration_engine_test.cpp)
set_tests_properties(v2_migration_engine_test PROPERTIES TIMEOUT 60)
add_p2p_store_test(v2_evict_engine_test v2/evict_engine_test.cpp)
add_p2p_store_test(route_cache_test route_cache_test.cpp)
add_p2p_store_test(async_metadata_notifier_test async_metadata_notifier_test.cpp)
add_p2p_store_test(runtime_config_store_test runtime_config_store_test.cpp)
add_p2p_store_test(p2p_client_metrics_test p2p_client_metrics_test.cpp)
add_p2p_common_test(hybrid_metric_test hybrid_metric_test.cpp)
add_p2p_store_test(p2p_client_config_builder_test client_config_builder_test.cpp)
add_p2p_store_test(client_http_metrics_test client_http_metrics_test.cpp)

# tiered cache
add_p2p_store_test(tiered_backend_test tiered_backend_test.cpp)
add_p2p_store_test(storage_tier_test storage_tier_test.cpp)
add_p2p_store_test(v1_bucket_storage_backend_test bucket_storage_backend_test.cpp)
add_p2p_store_test(scheduler_integration_test scheduler_integration_test.cpp)
add_p2p_store_test(multi_lru_test multi_lru_test.cpp)
add_p2p_store_test(event_driven_policy_test event_driven_policy_test.cpp)
add_p2p_store_test(event_driven_scheduler_test event_driven_scheduler_test.cpp)
add_p2p_store_test(bounded_dedup_queue_test bounded_dedup_queue_test.cpp)
add_p2p_store_test(tinylfu_sketch_test tinylfu_sketch_test.cpp)
add_p2p_store_test(tier_role_resolver_test tier_role_resolver_test.cpp)
if(USE_ASCEND_CACHE_TIER)
    add_p2p_store_test(ascend_tier_test ascend_tier_test.cpp)
endif()

# Normal RPC connection/heartbeat coverage also applies without HA.
add_p2p_store_test(heartbeat_dedicated_port_test
                   heartbeat_dedicated_port_test.cpp)
set_tests_properties(p2p_client_integration_test p2p_client_cross_process_test
    p2p_client_http_endpoints_test
    p2p_register_concurrency_test client_rpc_service_test
    runtime_config_store_test client_http_metrics_test
    heartbeat_dedicated_port_test scheduler_integration_test
    PROPERTIES LABELS "p2p;client;integration")
set_tests_properties(p2p_register_concurrency_test heartbeat_dedicated_port_test
    p2p_master_service_test p2p_client_manager_test p2p_client_meta_test
    p2p_segment_manager_test
    PROPERTIES TIMEOUT 180)
if(USE_ASCEND_CACHE_TIER)
    set_tests_properties(ascend_tier_test PROPERTIES LABELS "p2p;client;hardware")
endif()

# HA
add_p2p_store_test(p2p_client_ha_test p2p_client_ha_test.cpp)
add_p2p_store_test(ha_integration_test ha_integration_test.cpp)
target_link_libraries(ha_integration_test PRIVATE ${CMAKE_DL_LIBS})
# The full lifecycle suite exceeds 180 seconds including client cleanup.
set_tests_properties(ha_integration_test PROPERTIES TIMEOUT 300)
add_p2p_store_test(metadata_recovery_worker_test metadata_recovery_worker_test.cpp)
add_p2p_store_test(oplog_manager_test CUSTOM_MAIN ha/oplog/oplog_manager_test.cpp)
add_p2p_store_test(oplog_serializer_test CUSTOM_MAIN ha/oplog/oplog_serializer_test.cpp)
add_p2p_store_test(localfs_oplog_store_test ha/oplog/localfs_oplog_store_test.cpp)
add_p2p_store_test(standby_state_machine_test_p2p CUSTOM_MAIN ha/oplog/standby_state_machine_test.cpp)
add_p2p_store_test(ha_metric_manager_test_p2p CUSTOM_MAIN ha/oplog/ha_metric_manager_test.cpp)
add_p2p_store_test(ha_status_test ha/ha_status_test.cpp)
add_p2p_store_test(oplog_applier_test_p2p CUSTOM_MAIN ha/oplog/oplog_applier_test.cpp)
add_p2p_store_test(oplog_replicator_test CUSTOM_MAIN ha/oplog/oplog_replicator_test.cpp)
add_p2p_store_test(p2p_oplog_test
    ha/oplog/p2p_oplog_test.cpp
    ha/oplog/p2p_oplog_applier_test.cpp
    ha/oplog/p2p_record_oplog_test.cpp
    ha/oplog/p2p_standby_metadata_store_test.cpp
    ha/oplog/p2p_hot_standby_service_test.cpp
)

# These callers compute checksums independently of the Store implementation.
foreach(target oplog_serializer_test oplog_applier_test_p2p
               oplog_replicator_test p2p_oplog_test)
    target_link_libraries(${target} PRIVATE Mooncake::xxhash)
endforeach()

set_tests_properties(p2p_client_ha_test ha_integration_test metadata_recovery_worker_test
    oplog_manager_test oplog_serializer_test localfs_oplog_store_test
    standby_state_machine_test_p2p ha_metric_manager_test_p2p ha_status_test
    oplog_applier_test_p2p oplog_replicator_test p2p_oplog_test
    PROPERTIES LABELS "p2p;ha")

# Redis-dependent entries require the backend in this architecture.
if(STORE_USE_REDIS)
    add_p2p_store_test(redis_election_helper_test CUSTOM_MAIN
                       redis_election_helper_test.cpp)
    # GNU ld wraps references from object files and archives. Keep the OpLog
    # calls in the reduced static Store even when the full Store is shared.
    add_p2p_store_test(redis_oplog_store_test
                       STORE_LIBRARY mooncake_store_p2p_master
                       ha/oplog/redis_oplog_store_test.cpp)
    add_p2p_store_test(redis_oplog_trim_worker_test
                       ha/oplog/redis_oplog_trim_worker_test.cpp)
    target_link_libraries(redis_oplog_store_test PRIVATE Mooncake::xxhash)
    target_link_options(redis_oplog_store_test PRIVATE
        "LINKER:--wrap=redisCommand"
        "LINKER:--wrap=redisAppendCommand"
        "LINKER:--wrap=redisGetReply")
    set_tests_properties(redis_election_helper_test redis_oplog_store_test
        redis_oplog_trim_worker_test PROPERTIES LABELS "p2p;ha;redis")
endif()

add_p2p_store_test(v2_review_regression_test v2/review_regression_test.cpp)
set_tests_properties(v2_review_regression_test PROPERTIES TIMEOUT 60)

add_subdirectory(e2e)
