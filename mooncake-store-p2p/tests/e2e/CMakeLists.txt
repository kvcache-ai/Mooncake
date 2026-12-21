add_executable(clientctl_p2p clientctl.cpp p2p_client_wrapper.cpp)
target_link_libraries(clientctl_p2p PRIVATE mooncake_store_p2p gflags::gflags
                                            pthread)

if(STORE_USE_REDIS)
  add_executable(redis_chaos_test redis_chaos_test.cpp process_handler.cpp)
  target_link_libraries(redis_chaos_test PRIVATE mooncake_store_p2p
                                                 gflags::gflags gtest pthread)
  add_dependencies(redis_chaos_test mooncake_p2p_master clientctl_p2p)
  add_test(
    NAME redis_chaos_test
    COMMAND
      redis_chaos_test --master_path=$<TARGET_FILE:mooncake_p2p_master>
      --clientctl_path=$<TARGET_FILE:clientctl_p2p>
      --out_dir=${CMAKE_CURRENT_BINARY_DIR}/redis_chaos_output)
  set_tests_properties(redis_chaos_test PROPERTIES LABELS "p2p;ha;redis_ha"
                                                   RUN_SERIAL TRUE TIMEOUT 360)
endif()
