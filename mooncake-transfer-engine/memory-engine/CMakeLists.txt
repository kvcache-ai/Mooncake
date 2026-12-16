add_library(memory_engine SHARED src/bm/bm_api.cpp)
target_link_libraries(memory_engine PRIVATE glog::glog ${CMAKE_DL_LIBS})
