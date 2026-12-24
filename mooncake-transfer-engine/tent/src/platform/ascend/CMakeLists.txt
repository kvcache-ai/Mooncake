if(USE_ASCEND
   OR USE_ASCEND_DIRECT
   OR USE_MEMFABRIC)
  file(GLOB TENT_PLATFORM_ASCEND_SOURCES "*.cpp")
  add_library(platform_ascend STATIC ${TENT_PLATFORM_ASCEND_SOURCES})
  # Standalone TENT builds do not inherit the top-level feature definitions.
  if(USE_ASCEND OR USE_ASCEND_DIRECT)
    target_compile_definitions(platform_ascend PUBLIC USE_ASCEND_DIRECT)
  endif()
  if(BUILD_UNIT_TESTS
     AND USE_MEMFABRIC
     AND NOT (USE_ASCEND OR USE_ASCEND_DIRECT))
    target_include_directories(
      platform_ascend
      PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../../../tests/mock_acl)
    target_link_libraries(platform_ascend PUBLIC tent_common)
  else()
    target_link_libraries(platform_ascend PUBLIC tent_common ascendcl)
  endif()
  if(USE_ASCEND_DIRECT OR USE_UBSHMEM)
    # adxl::AdxlEngine::MallocMem / FreeMem live in llm_datadist (weak in
    # adxl_compat.h); the Ascend Direct builds (USE_ASCEND_DIRECT or the
    # equivalent USE_ASCEND) need that dependency.
    target_link_libraries(platform_ascend PRIVATE llm_datadist)

    set(ACL_RUNTIME_HEADER_PATH "${ASCEND_INCLUDE_DIR}/acl/acl_rt.h")
    if(EXISTS "${ACL_RUNTIME_HEADER_PATH}")
      file(READ "${ACL_RUNTIME_HEADER_PATH}" ACL_RUNTIME_CONTENT)
      if("${ACL_RUNTIME_CONTENT}" MATCHES "aclrtMemRetainAllocationHandle")
        message(STATUS "TENT Ascend platform: fabric mem supported")
        target_compile_definitions(platform_ascend
                                   PRIVATE ASCEND_SUPPORT_FABRIC_MEM)
      else()
        message(STATUS "TENT Ascend platform: fabric mem not supported")
      endif()
    else()
      message(WARNING "Acl runtime header file is not exist")
    endif()
  endif()

  install(
    TARGETS platform_ascend
    ARCHIVE DESTINATION lib/platform
    LIBRARY DESTINATION lib/platform
    RUNTIME DESTINATION bin)
endif()
