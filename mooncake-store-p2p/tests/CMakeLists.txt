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
if(WITH_STORE_P2P_KVCS)
  target_compile_definitions(p2p_real_client_test PRIVATE MOONCAKE_P2P_WITH_KVCS)
endif()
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
add_p2p_store_test(p2p_client_rdma_notify_test p2p_client_rdma_notify_test.cpp)
set_tests_properties(p2p_client_rdma_notify_test PROPERTIES
    LABELS "p2p;client;hardware" TIMEOUT 180)
add_p2p_store_test(p2p_register_concurrency_test CUSTOM_MAIN p2p_register_concurrency_test.cpp)
add_p2p_store_test(peer_client_test CUSTOM_MAIN peer_client_test.cpp)
set_tests_properties(p2p_client_integration_test p2p_client_cross_process_test
    peer_client_test
    PROPERTIES TIMEOUT 600)
# Explicit benchmark binary: never count it as a default functional CTest.
add_p2p_store_executable(peer_client_perf_test peer_client_perf_test.cpp)
add_p2p_store_test(client_rpc_service_test client_rpc_service_test.cpp)
add_p2p_store_test(data_manager_contract_test data_manager_contract_test.cpp)
add_p2p_store_test(data_manager_replay_test data_manager/replay_test.cpp)

# DataManager component tests
add_p2p_store_test(tinylfu_sketch_test data_manager/tinylfu_sketch_test.cpp)
add_p2p_store_test(block_registry_test data_manager/block_registry_test.cpp)
add_p2p_store_test(block_index_test data_manager/block_index_test.cpp)
add_p2p_store_test(block_pool_test data_manager/block_pool_test.cpp)
add_p2p_store_test(local_copy_engine_test data_manager/p2p_local_copy_engine_test.cpp)
add_p2p_store_test(block_index_ordering_test
                   data_manager/block_index_ordering_test.cpp)
add_p2p_store_test(block_index_failure_test data_manager/block_index_failure_test.cpp)
set_tests_properties(block_index_test block_index_ordering_test
                     block_index_failure_test PROPERTIES TIMEOUT 60)
add_p2p_store_test(eviction_policy_test data_manager/eviction_policy_test.cpp)
add_p2p_store_test(movement_tracker_test data_manager/movement_tracker_test.cpp)
add_p2p_store_test(tier_graph_test data_manager/tier_graph_test.cpp)
add_p2p_store_test(frequency_tracker_test data_manager/frequency_tracker_test.cpp)
add_p2p_store_test(lease_manager_test data_manager/lease_manager_test.cpp)
add_p2p_store_test(transfer_coordinator_test data_manager/transfer_coordinator_test.cpp)
set_tests_properties(transfer_coordinator_test PROPERTIES TIMEOUT 60)
add_p2p_store_test(data_manager_transfer_test data_manager/data_manager_transfer_test.cpp)
set_tests_properties(data_manager_transfer_test PROPERTIES TIMEOUT 60)
add_p2p_store_test(data_manager_rdma_test data_manager/data_manager_rdma_test.cpp)
set_tests_properties(data_manager_rdma_test PROPERTIES
    LABELS "p2p;client;hardware" TIMEOUT 180)
add_p2p_store_test(tiler_manager_test data_manager/tiler_manager_test.cpp)
add_p2p_store_test(data_manager_config_test data_manager/config_test.cpp)
add_p2p_store_test(metrics_test data_manager/metrics_test.cpp)
add_p2p_store_test(event_center_test data_manager/event_center_test.cpp)
add_p2p_store_test(movement_consumers_test data_manager/movement_consumers_test.cpp)
add_p2p_store_test(migration_engine_test data_manager/migration_engine_test.cpp)
set_tests_properties(migration_engine_test PROPERTIES TIMEOUT 60)
add_p2p_store_test(evict_engine_test data_manager/evict_engine_test.cpp)
add_p2p_store_test(route_cache_test route_cache_test.cpp)
add_p2p_store_test(async_metadata_notifier_test async_metadata_notifier_test.cpp)
add_p2p_store_test(runtime_config_store_test runtime_config_store_test.cpp)
add_p2p_store_test(p2p_client_metrics_test p2p_client_metrics_test.cpp)
add_p2p_common_test(hybrid_metric_test hybrid_metric_test.cpp)
add_p2p_store_test(p2p_client_config_builder_test client_config_builder_test.cpp)
add_p2p_store_test(client_http_metrics_test client_http_metrics_test.cpp)

# Normal RPC connection/heartbeat coverage also applies without HA.
add_p2p_store_test(heartbeat_dedicated_port_test
                   heartbeat_dedicated_port_test.cpp)
set_tests_properties(p2p_client_integration_test p2p_client_cross_process_test
    p2p_client_http_endpoints_test
    p2p_register_concurrency_test client_rpc_service_test
    runtime_config_store_test client_http_metrics_test
    heartbeat_dedicated_port_test
    PROPERTIES LABELS "p2p;client;integration")
set_tests_properties(p2p_register_concurrency_test heartbeat_dedicated_port_test
    p2p_master_service_test p2p_client_manager_test p2p_client_meta_test
    p2p_segment_manager_test
    PROPERTIES TIMEOUT 180)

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

add_p2p_store_test(review_regression_test data_manager/review_regression_test.cpp)
set_tests_properties(review_regression_test PROPERTIES TIMEOUT 60)

if(COMMAND mooncake_set_heavy_compile_target)
    mooncake_set_heavy_compile_target(p2p_master_service_test ha_integration_test)
endif()

add_subdirectory(e2e)
