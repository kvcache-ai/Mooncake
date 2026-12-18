add_library(
  memory_engine SHARED
  src/memory_engine.cpp src/memfabric/mf_api.cpp
  src/memfabric/memory_engine_mf.cpp
  src/memfabric/memory_engine_server_mf.cpp)
target_compile_features(memory_engine PUBLIC cxx_std_17)
target_include_directories(
  memory_engine
  PUBLIC $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
         $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/../include>
         $<INSTALL_INTERFACE:include>)
target_link_libraries(memory_engine PRIVATE base glog::glog ${CMAKE_DL_LIBS})
install(TARGETS memory_engine LIBRARY DESTINATION lib)
install(FILES include/memory_engine.h DESTINATION include)
