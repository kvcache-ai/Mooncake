add_executable(allocator_bench_p2p allocator_bench.cpp)
target_link_libraries(allocator_bench_p2p PRIVATE cachelib_memory_allocator_p2p
                                                  mooncake_store_p2p)
