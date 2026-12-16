option(STORE_USE_COMPRESSION "Enable host object compression" OFF)
option(STORE_USE_QAT "Enable Intel qatlib for host object compression" OFF)
if(NOT
   (STORE_USE_COMPRESSION
    OR STORE_USE_KV_CODEC
    OR STORE_USE_QAT))
  return()
endif()

find_package(ZLIB REQUIRED)
add_library(mooncake_compression STATIC block_codec.cpp)
set_target_properties(mooncake_compression PROPERTIES POSITION_INDEPENDENT_CODE
                                                      ON)
target_include_directories(mooncake_compression
                           PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/../../include)
target_link_libraries(
  mooncake_compression
  PUBLIC yalantinglibs::yalantinglibs cachelib_memory_allocator
  PRIVATE ZLIB::ZLIB)
if(BUILD_UNIT_TESTS)
  add_executable(store_kv_codec_test
                 ../../tests/compression/block_codec_test.cpp)
  target_link_libraries(store_kv_codec_test PRIVATE mooncake_compression
                                                    ZLIB::ZLIB)
  add_test(NAME store_kv_codec_test COMMAND store_kv_codec_test)
endif()
if(STORE_USE_QAT)
  find_path(QAT_INCLUDE_DIR cpa.h PATH_SUFFIXES qat REQUIRED)
  find_path(
    QAT_DC_INCLUDE_DIR cpa_dc.h
    HINTS ${QAT_INCLUDE_DIR}
    PATH_SUFFIXES dc REQUIRED)
  find_library(QAT_LIBRARY NAMES qat qat_s REQUIRED)
  find_library(QAT_USDM_LIBRARY NAMES usdm usdm_drv_s REQUIRED)
  target_sources(mooncake_compression PRIVATE qat.cpp)
  target_compile_definitions(mooncake_compression PRIVATE MOONCAKE_STORE_QAT)
  target_include_directories(mooncake_compression PRIVATE ${QAT_INCLUDE_DIR}
                                                          ${QAT_DC_INCLUDE_DIR})
  target_link_libraries(mooncake_compression PRIVATE ${QAT_LIBRARY}
                                                     ${QAT_USDM_LIBRARY})
endif()
