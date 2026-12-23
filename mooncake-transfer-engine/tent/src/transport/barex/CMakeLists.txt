if(USE_BAREX)
  add_library(tent_xport_barex STATIC barex_context.cpp barex_transport.cpp)
  # Select the installed BareX SDK headers instead of its monorepo paths.
  target_compile_definitions(tent_xport_barex PRIVATE CMAKE_INCLUDE=1)
  target_link_libraries(
    tent_xport_barex
    PUBLIC tent_common
    PRIVATE accl_barex)
endif()
