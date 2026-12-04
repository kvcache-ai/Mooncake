if (IBVERBS_INCLUDE)
    file(GLOB XPORT_SOURCES "*.cpp")
    add_library(tent_xport_rdma STATIC ${XPORT_SOURCES})
    target_include_directories(tent_xport_rdma PUBLIC ${IBVERBS_INCLUDE}
        ${CMAKE_CURRENT_SOURCE_DIR}/../../../../include)
    target_link_libraries(tent_xport_rdma PUBLIC tent_common)
endif()
