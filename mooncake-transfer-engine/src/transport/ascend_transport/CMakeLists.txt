if (USE_ASCEND_HETEROGENEOUS)
	file(GLOB ASCEND_SOURCES "heterogeneous_rdma_transport/*.cpp")
elseif (USE_UBSHMEM)
    # utils.cpp holds the protocol_desc parser the host allocator calls.
    file(GLOB ASCEND_SOURCES "ubshmem_transport/*.cpp" "*.cpp"
         "ascend_direct_transport/utils.cpp")
else ()
    # Ascend Direct transport. USE_ASCEND selects the same transport (see
    # mooncake-common/common.cmake); the HCCL transport is no longer built.
    file(GLOB ASCEND_SOURCES "ascend_direct_transport/*.cpp" "*.cpp")
    # host_memory_pin.cpp lives in ascend_allocator.so so both Classic and TENT
    # share one process-global loader and test hook without duplicate symbols.
    list(REMOVE_ITEM ASCEND_SOURCES
         "${CMAKE_CURRENT_SOURCE_DIR}/ascend_direct_transport/host_memory_pin.cpp")
endif ()

if (USE_ASCEND_DIRECT OR USE_UBSHMEM)
    set(ACL_RUNTIME_HEADER_PATH "${ASCEND_INCLUDE_DIR}/acl/acl_rt.h")
    if(EXISTS "${ACL_RUNTIME_HEADER_PATH}")
        file(READ "${ACL_RUNTIME_HEADER_PATH}" ACL_RUNTIME_CONTENT)
        if("${ACL_RUNTIME_CONTENT}" MATCHES "aclrtMemRetainAllocationHandle")
            message(STATUS "Ascend support fabric mem.")
            add_compile_definitions(ASCEND_SUPPORT_FABRIC_MEM)
        else()
            message(STATUS "Ascend do not support fabric mem.")
        endif()
    else()
        message(WARNING "Acl runtime header file is not exist")
    endif()
endif()

if (USE_ASCEND_DIRECT OR USE_UBSHMEM)
    add_library(ascend_transport SHARED ${ASCEND_SOURCES})
    find_library(
            FOUND_METADEF
            NAMES libmetadef.so
            PATHS ${ASCEND_LIB_DIR}
            NO_DEFAULT_PATH
            NO_CMAKE_FIND_ROOT_PATH
    )
    if(FOUND_METADEF)
        message(STATUS "Found library: ${FOUND_METADEF}")
        target_link_libraries(ascend_transport PRIVATE ascendcl llm_datadist metadef)
    else()
        target_link_libraries(ascend_transport PRIVATE ascendcl llm_datadist graph_base graph)
    endif()
    if(USE_ASCEND_DIRECT)
        target_link_libraries(ascend_transport PRIVATE cann_hixl)
    endif()
    # utils.cpp parses ASCEND_GLOBAL_RESOURCE_CONFIG, and the host allocator
    # calls into it, so the shared transport carries the jsoncpp include dirs
    # and library (classic has no TENT vendored JSON).
    target_link_libraries(ascend_transport PRIVATE JsonCpp::JsonCpp
                                                  ascend_allocator)
    install(TARGETS ascend_transport DESTINATION lib)
else()
    add_library(ascend_transport OBJECT ${ASCEND_SOURCES})
endif()

target_link_libraries(ascend_transport PRIVATE glog::glog)

if (USE_UBSHMEM)
    target_link_libraries(ascend_transport PRIVATE ascendcl)
endif()

set_target_properties(ascend_transport
                      PROPERTIES
                      PREFIX ""
                    )

target_compile_options(ascend_transport PRIVATE
                       -O2
                       -Xlinker -export-dynamic
                    )

target_link_options(ascend_transport PRIVATE
                    -s
                    )
