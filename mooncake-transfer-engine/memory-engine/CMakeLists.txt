add_library(memory_engine SHARED src/memfabric/mf_api.cpp)
target_link_libraries(memory_engine PRIVATE glog::glog ${CMAKE_DL_LIBS})
