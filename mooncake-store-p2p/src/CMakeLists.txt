option(USE_ASCEND_CACHE_TIER "Enable Ascend NPU cache tier support" OFF)
option(USE_ASCEND_DRAM_TIER "Enable Ascend ACL host memory for the DRAM tier" OFF)
option(WITH_STORE_P2P_KVCS "Enable the native P2P Peer KVCS SDK backend" OFF)

# Foundations used by both native entry points.
set(MOONCAKE_STORE_P2P_SHARED_SOURCES
    common/types.cpp
    common/utils.cpp
    common/network.cpp
    ha/etcd_helper.cpp
    common/thread_pool.cpp
    allocator.cpp
    offset_allocator.cpp
    util/metric_util.cpp
    ha/p2p_master_view.cpp
    ha/ha_metric_manager.cpp
)

set(MOONCAKE_STORE_P2P_MASTER_SOURCES
    master/p2p_route_table.cpp
    master/p2p_master_service.cpp
    master/p2p_master_metric_manager.cpp
    master/p2p_segment_manager.cpp
    master/p2p_rpc_service.cpp
    master/p2p_master.cpp
    master/p2p_client_meta.cpp
    master/p2p_client_manager.cpp
    master/client_metrics_aggregator.cpp
    ha/oplog/oplog_manager.cpp
    ha/oplog/oplog_serializer.cpp
    ha/oplog/localfs_oplog_store.cpp
    ha/oplog/polling_oplog_change_notifier.cpp
    ha/oplog/oplog_store_factory.cpp
    ha/oplog/oplog_replicator.cpp
    ha/oplog/p2p_oplog_types.cpp
    ha/oplog/p2p_oplog_applier.cpp
    ha/oplog/p2p_standby_metadata_store.cpp
    ha/oplog/p2p_hot_standby_service.cpp
    ha/oplog/p2p_standby_snapshot_service.cpp
    ha/standby_state_machine.cpp
    ha/p2p_election_readiness.cpp
    ha/ha_status.cpp
    ha/p2p_status_http_server.cpp
)

set(MOONCAKE_STORE_P2P_CLIENT_SOURCES
    common/client_buffer_allocation.cpp
    config/hugepage_config.cpp
    common/mmap_buffer.cpp
    config/client_auto_port_config.cpp
    common/posix_file.cpp
    client_buffer.cpp
    client/shm_helper.cpp
    master/p2p_master_client.cpp
    client/p2p_client_config_builder.cpp
    client/p2p_client_service.cpp
    client/p2p_kvcs_driver.cpp
    client/p2p_kvcs_peer.cpp
    client/p2p_real_client.cpp
    client/p2p_real_client_runtime.cpp
    client/p2p_dummy_client.cpp
    client/p2p_uds_transport.cpp
    client/p2p_client_metric.cpp
    client/peer_client.cpp
    client/client_rpc_service.cpp
    client/data_manager_types.cpp
    client/data_manager_factory.cpp
    client/data_manager/v1/data_manager_v1.cpp
    client/data_manager/v2/v2_common.cpp
    client/data_manager/v2/movement.cpp
    client/data_manager/v2/copier.cpp
    client/data_manager/v2/eviction_policy.cpp
    client/data_manager/v2/movement_tracker.cpp
    client/data_manager/v2/tier_graph.cpp
    client/data_manager/v2/block.cpp
    client/data_manager/v2/block_registry.cpp
    client/data_manager/v2/block_pool.cpp
    client/data_manager/v2/block_index.cpp
    client/data_manager/v2/event_center.cpp
    client/data_manager/v2/tiler_manager.cpp
    client/data_manager/v2/frequency_tracker.cpp
    client/data_manager/v2/lease_manager.cpp
    client/data_manager/v2/movement_consumers.cpp
    client/data_manager/v2/migration_engine.cpp
    client/data_manager/v2/evict_engine.cpp
    client/data_manager/v2/local_copy_engine.cpp
    client/data_manager/v2/transfer_coordinator.cpp
    client/data_manager/v2/data_manager_v2.cpp
    client/route_cache.cpp
    client/async_memcpy_executor.cpp
    client/async_metadata_notifier.cpp
    client/runtime_config_store.cpp
    client/tiered_cache/copier_registry.cpp
    client/tiered_cache/data_copier.cpp
    client/tiered_cache/tiered_backend.cpp
    client/tiered_cache/tiers/dram_tier.cpp
    client/tiered_cache/tiers/storage_tier.cpp
    client/tiered_cache/tiers/bucket_storage_backend.cpp
    client/tiered_cache/scheduler/simple_policy.cpp
    client/tiered_cache/scheduler/lru_policy.cpp
    client/tiered_cache/scheduler/client_scheduler.cpp
    client/tiered_cache/scheduler/scheduler_factory.cpp
    client/tiered_cache/event_driven_scheduler/multi_lru_stats_collector.cpp
    client/tiered_cache/event_driven_scheduler/multi_lru_policy.cpp
    client/tiered_cache/event_driven_scheduler/event_driven_client_scheduler.cpp
    ha/metadata_recovery_worker.cpp
)

if(STORE_USE_REDIS)
  list(APPEND MOONCAKE_STORE_P2P_SHARED_SOURCES
       ha/redis_util.cpp ha/redis_election_helper.cpp)
  list(APPEND MOONCAKE_STORE_P2P_MASTER_SOURCES
       ha/oplog/redis_oplog_store.cpp ha/oplog/redis_oplog_trim_worker.cpp)
endif()

if(USE_ASCEND_CACHE_TIER)
  list(APPEND MOONCAKE_STORE_P2P_CLIENT_SOURCES
       client/tiered_cache/tiers/ascend_tier.cpp)
endif()

set(MOONCAKE_STORE_P2P_INCLUDE_DIRS
    "${MOONCAKE_STORE_P2P_INCLUDE_DIR}"
    "${MOONCAKE_STORE_P2P_GENERATED_INCLUDE_DIR}")

# Sources used by both the Master and Client sides of Store.
add_library(mooncake_store_p2p_shared_objects OBJECT
            ${MOONCAKE_STORE_P2P_SHARED_SOURCES})
set_target_properties(mooncake_store_p2p_shared_objects
                      PROPERTIES POSITION_INDEPENDENT_CODE ON)
target_include_directories(
  mooncake_store_p2p_shared_objects BEFORE PRIVATE ${MOONCAKE_STORE_P2P_INCLUDE_DIRS}
                                                   ${ETCD_WRAPPER_INCLUDE})
target_link_libraries(
  mooncake_store_p2p_shared_objects
  PRIVATE Mooncake::boost
          glog::glog
          gflags::gflags
          mooncake_common
          $<$<PLATFORM_ID:Linux>:numa>
          asio_shared
          yalantinglibs::yalantinglibs)
if(STORE_USE_ETCD)
  add_dependencies(mooncake_store_p2p_shared_objects build_etcd_wrapper)
endif()

# Sources shared by the Master executable and the full Store library.
add_library(mooncake_store_p2p_master_objects OBJECT
            ${MOONCAKE_STORE_P2P_MASTER_SOURCES})
set_target_properties(mooncake_store_p2p_master_objects
                      PROPERTIES POSITION_INDEPENDENT_CODE ON)
target_include_directories(mooncake_store_p2p_master_objects BEFORE
                           PRIVATE ${MOONCAKE_STORE_P2P_INCLUDE_DIRS})
target_link_libraries(
  mooncake_store_p2p_master_objects
  PRIVATE Mooncake::boost
          Mooncake::xxhash
          glog::glog
          gflags::gflags
          JsonCpp::JsonCpp
          yaml-cpp
          mooncake_common
          asio_shared
          yalantinglibs::yalantinglibs)

# Sources used by P2P clients and the full Store library.
add_library(mooncake_store_p2p_client_objects OBJECT
            ${MOONCAKE_STORE_P2P_CLIENT_SOURCES})
set_target_properties(mooncake_store_p2p_client_objects
                      PROPERTIES POSITION_INDEPENDENT_CODE ON)
target_include_directories(mooncake_store_p2p_client_objects BEFORE
                           PRIVATE ${MOONCAKE_STORE_P2P_INCLUDE_DIRS}
                                   ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(
  mooncake_store_p2p_client_objects
  PRIVATE Mooncake::boost
          transfer_engine
          glog::glog
          gflags::gflags
          JsonCpp::JsonCpp
          yaml-cpp
          mooncake_common
          $<$<PLATFORM_ID:Linux>:numa>
          asio_shared
          yalantinglibs::yalantinglibs)

if(WITH_STORE_P2P_KVCS)
  find_package(PkgConfig REQUIRED)
  pkg_check_modules(P2P_KVCS REQUIRED kvcs=1.0.2)
  target_compile_definitions(mooncake_store_p2p_client_objects
                             PRIVATE MOONCAKE_P2P_WITH_KVCS)
  target_include_directories(mooncake_store_p2p_client_objects
                             PRIVATE ${P2P_KVCS_INCLUDE_DIRS})
endif()

if(USE_TENT)
  target_compile_definitions(mooncake_store_p2p_client_objects PRIVATE USE_TENT)
  target_link_libraries(mooncake_store_p2p_client_objects PRIVATE tent)
endif()

# Reduced Store library linked by the Master executable.
add_library(
  mooncake_store_p2p_master STATIC
  $<TARGET_OBJECTS:mooncake_store_p2p_shared_objects>
  $<TARGET_OBJECTS:mooncake_store_p2p_master_objects>)
target_include_directories(mooncake_store_p2p_master BEFORE
                           PUBLIC ${MOONCAKE_STORE_P2P_INCLUDE_DIRS})
target_link_libraries(
  mooncake_store_p2p_master
  PUBLIC Mooncake::boost
  PRIVATE ${ETCD_WRAPPER_LIB} Mooncake::xxhash mooncake_common glog::glog
          gflags::gflags $<$<PLATFORM_ID:Linux>:numa>)

# Complete Store library linked by the client and native consumers.
add_library(
  mooncake_store_p2p
  $<TARGET_OBJECTS:mooncake_store_p2p_shared_objects>
  $<TARGET_OBJECTS:mooncake_store_p2p_master_objects>
  $<TARGET_OBJECTS:mooncake_store_p2p_client_objects>)
target_include_directories(mooncake_store_p2p BEFORE
                           PUBLIC ${MOONCAKE_STORE_P2P_INCLUDE_DIRS})
target_link_libraries(
  mooncake_store_p2p
  PUBLIC Mooncake::boost glog::glog mooncake_common asio_shared
         transfer_engine yalantinglibs::yalantinglibs
  PRIVATE ${ETCD_WRAPPER_LIB} Mooncake::xxhash gflags::gflags
          $<$<PLATFORM_ID:Linux>:numa>)
if(WITH_STORE_P2P_KVCS)
  target_link_libraries(mooncake_store_p2p PRIVATE ${CMAKE_DL_LIBS})
endif()

if(STORE_USE_REDIS)
  # Discovery headers consumed by the Store and its callers expose hiredis.
  foreach(target mooncake_store_p2p_shared_objects mooncake_store_p2p_master_objects
                 mooncake_store_p2p_client_objects)
    target_link_libraries(${target} PRIVATE Mooncake::hiredis)
  endforeach()
  target_link_libraries(mooncake_store_p2p_master PUBLIC Mooncake::hiredis)
  target_link_libraries(mooncake_store_p2p PUBLIC Mooncake::hiredis)
endif()

if(USE_ASCEND_DIRECT)
  target_include_directories(mooncake_store_p2p_client_objects PRIVATE
                             "${ASCEND_INCLUDE_DIR}")
  target_link_libraries(mooncake_store_p2p PRIVATE ascendcl)
endif()

if(USE_ASCEND_CACHE_TIER OR USE_ASCEND_DRAM_TIER)
  set(P2P_ASCEND_SDK_ROOTS
      /usr/local/Ascend/ascend-toolkit/latest /usr/local/Ascend/nnrt/latest)
  if(DEFINED ENV{ASCEND_HOME})
    list(PREPEND P2P_ASCEND_SDK_ROOTS "$ENV{ASCEND_HOME}")
  endif()
  find_library(MOONCAKE_STORE_P2P_ASCENDCL ascendcl HINTS ${ASCEND_LIB_DIR}
               PATHS ${P2P_ASCEND_SDK_ROOTS} PATH_SUFFIXES lib64 NO_DEFAULT_PATH)
  find_path(MOONCAKE_STORE_P2P_ACL_INCLUDE_DIR acl/acl.h
            HINTS ${ASCEND_INCLUDE_DIR} PATHS ${P2P_ASCEND_SDK_ROOTS}
            PATH_SUFFIXES include NO_DEFAULT_PATH)
  if(MOONCAKE_STORE_P2P_ASCENDCL AND MOONCAKE_STORE_P2P_ACL_INCLUDE_DIR)
    target_include_directories(mooncake_store_p2p_client_objects PRIVATE
                               "${MOONCAKE_STORE_P2P_ACL_INCLUDE_DIR}")
    target_include_directories(mooncake_store_p2p PUBLIC
                               "${MOONCAKE_STORE_P2P_ACL_INCLUDE_DIR}")
    target_link_libraries(mooncake_store_p2p PUBLIC
                          "${MOONCAKE_STORE_P2P_ASCENDCL}")
    foreach(option USE_ASCEND_CACHE_TIER USE_ASCEND_DRAM_TIER)
      if(${option})
        target_compile_definitions(mooncake_store_p2p_client_objects
                                   PRIVATE ${option})
        target_compile_definitions(mooncake_store_p2p PUBLIC ${option})
      endif()
    endforeach()
  elseif(USE_ASCEND_DRAM_TIER)
    message(FATAL_ERROR "USE_ASCEND_DRAM_TIER=ON requires acl/acl.h and ascendcl")
  else()
    message(WARNING "Ascend ACL SDK incomplete; the P2P cache tier will use its no-ACL fallback")
  endif()
endif()

add_executable(mooncake_p2p_master master/p2p_master_main.cpp)
target_link_libraries(
  mooncake_p2p_master
  PRIVATE mooncake_store_p2p_master pthread ibverbs mooncake_common glog::glog
          gflags::gflags yalantinglibs::yalantinglibs)
if(STORE_USE_JEMALLOC)
  find_package(PkgConfig REQUIRED)
  pkg_check_modules(JEMALLOC REQUIRED jemalloc)
  target_include_directories(mooncake_p2p_master PRIVATE ${JEMALLOC_INCLUDE_DIRS})
  target_link_libraries(mooncake_p2p_master PRIVATE ${JEMALLOC_STATIC_LIBRARIES})
endif()

add_executable(mooncake_p2p_client client/p2p_real_client_main.cpp)
target_link_libraries(mooncake_p2p_client PRIVATE mooncake_store_p2p gflags::gflags)

set(P2P_CLI_INSTALL_RPATH "$ORIGIN/../lib")
if(SKBUILD)
  set(P2P_CLI_INSTALL_RPATH "$ORIGIN")
endif()
foreach(target mooncake_p2p_master mooncake_p2p_client)
  target_compile_options(${target} PRIVATE -Os)
  target_link_options(${target} PRIVATE -Os -s)
  set_target_properties(${target} PROPERTIES
                        INSTALL_RPATH "${P2P_CLI_INSTALL_RPATH}")
endforeach()

if(BUILD_SHARED_LIBS)
  set_target_properties(mooncake_store_p2p PROPERTIES INSTALL_RPATH "$ORIGIN")
  install(TARGETS mooncake_store_p2p DESTINATION lib)
endif()
install(TARGETS mooncake_p2p_master mooncake_p2p_client DESTINATION bin)

install(TARGETS mooncake_p2p_master mooncake_p2p_client
        RUNTIME DESTINATION mooncake COMPONENT python EXCLUDE_FROM_ALL)
if(BUILD_SHARED_LIBS)
  install(TARGETS mooncake_store_p2p
          LIBRARY DESTINATION mooncake COMPONENT python EXCLUDE_FROM_ALL)
endif()
