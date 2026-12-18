set(memory_engine_sources
    src/memory_engine.cpp src/memfabric/mf_api.cpp
    src/memfabric/memory_engine_mf.cpp
    src/memfabric/memory_engine_server_mf.cpp)
add_library(memory_engine SHARED ${memory_engine_sources})
target_compile_features(memory_engine PUBLIC cxx_std_17)
target_include_directories(
  memory_engine
  PUBLIC $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
         $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/../include>
         $<INSTALL_INTERFACE:include>)
target_link_libraries(memory_engine PRIVATE base glog::glog ${CMAKE_DL_LIBS})
install(TARGETS memory_engine LIBRARY DESTINATION lib)
install(FILES include/memory_engine.h DESTINATION include)

if(BUILD_UNIT_TESTS
   AND UNIX
   AND NOT APPLE)
  # Link the loader into the test so --wrap intercepts its dlopen call.
  add_executable(memory_engine_test tests/memory_engine_test.cpp
                                    ${memory_engine_sources})
  target_include_directories(memory_engine_test PRIVATE include src/memfabric)
  target_link_libraries(memory_engine_test PRIVATE base glog::glog gtest_main
                                                   ${CMAKE_DL_LIBS})
  target_link_options(memory_engine_test PRIVATE "-Wl,--wrap=dlopen")
  # The CPU-only test also runs when the library is excluded by USE_MEMFABRIC.
  set_target_properties(memory_engine_test PROPERTIES ENABLE_EXPORTS ON
                                                      EXCLUDE_FROM_ALL FALSE)
  add_test(NAME memory_engine_test COMMAND memory_engine_test)
endif()
