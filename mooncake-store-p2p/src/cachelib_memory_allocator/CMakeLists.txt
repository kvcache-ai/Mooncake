project(cachelib_memory_allocator_p2p)

set(CMAKE_CXX_STANDARD 17)

add_library(
  cachelib_memory_allocator_p2p STATIC
  AllocationClass.cpp MemoryAllocator.cpp MemoryPool.cpp MemoryPoolManager.cpp
  Slab.cpp SlabAllocator.cpp)
set_target_properties(cachelib_memory_allocator_p2p
                      PROPERTIES POSITION_INDEPENDENT_CODE ON)
set(P2P_CACHELIB_INCLUDE_DIR
    "${MOONCAKE_STORE_P2P_INCLUDE_DIR}/cachelib_memory_allocator")
target_include_directories(
  cachelib_memory_allocator_p2p
  PUBLIC "${P2P_CACHELIB_INCLUDE_DIR}"
         "${P2P_CACHELIB_INCLUDE_DIR}/include"
         "${P2P_CACHELIB_INCLUDE_DIR}/fake_include")
