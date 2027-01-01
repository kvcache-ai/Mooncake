# libtokenspeed_transfer_engine.so: TokenSpeed's C entry points
# (include/transfer_engine_tokenspeed.h) over TransferEngine, loaded at run
# time by TokenSpeed's engine host for PD KV transfer.
add_library(tokenspeed_transfer_engine SHARED transfer_engine_tokenspeed.cpp)
target_link_libraries(tokenspeed_transfer_engine PRIVATE transfer_engine)
# Export only the ts_mooncake_* entries: the engine's own symbols stay
# internal, so they cannot clash with another Mooncake library in the process
# (TokenSpeed also loads libmooncake_store.so).
target_link_options(tokenspeed_transfer_engine PRIVATE -Wl,--exclude-libs,ALL)
set_target_properties(
  tokenspeed_transfer_engine PROPERTIES CXX_VISIBILITY_PRESET hidden
                                        INSTALL_RPATH "$ORIGIN")
install(TARGETS tokenspeed_transfer_engine DESTINATION lib)
install(
  FILES ${CMAKE_CURRENT_SOURCE_DIR}/../../include/transfer_engine_tokenspeed.h
  DESTINATION include)
