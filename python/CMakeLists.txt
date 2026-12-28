find_package(
  Python3
  COMPONENTS Interpreter Development.Module NumPy ${SKBUILD_SABI_COMPONENT}
  REQUIRED)
find_package(Threads REQUIRED)

# Compile the structured-object copy helper from the canonical Python package.
# CMake installs the native artifact into the backend-owned wheel tree.
if(SKBUILD_SABI_COMPONENT)
  set(_fast_copy_sabi USE_SABI "${SKBUILD_SABI_VERSION}")
endif()
python3_add_library(_fast_copy MODULE ${_fast_copy_sabi} WITH_SOABI
                    "${CMAKE_CURRENT_SOURCE_DIR}/mooncake/_fast_copy.c")
target_link_libraries(_fast_copy PRIVATE Python3::NumPy Threads::Threads)
target_compile_options(_fast_copy PRIVATE -O2)
install(TARGETS _fast_copy LIBRARY DESTINATION mooncake COMPONENT python)

# Phase 1 consumes unmigrated modules from their authoritative source locations.
# Nothing is copied into python/mooncake or another tracked source directory.
# These rules disappear subsystem by subsystem during Phase 2.
install(
  DIRECTORY "${CMAKE_CURRENT_SOURCE_DIR}/../mooncake-wheel/mooncake/"
  DESTINATION mooncake
  COMPONENT python
  FILES_MATCHING
  PATTERN "*.py"
  PATTERN "pg.py" EXCLUDE
  PATTERN "__init__.py" EXCLUDE)
if(WITH_PG)
  install(
    FILES
      "${CMAKE_CURRENT_SOURCE_DIR}/../mooncake-pg/torch/src/pg_py.cpp"
      "${CMAKE_CURRENT_SOURCE_DIR}/../mooncake-pg/torch/src/mooncake_backend.cpp"
      "${CMAKE_CURRENT_SOURCE_DIR}/../mooncake-pg/torch/src/work_handles.cpp"
      "${CMAKE_CURRENT_SOURCE_DIR}/../mooncake-pg/torch/include/mooncake_backend.h"
      "${CMAKE_CURRENT_SOURCE_DIR}/../mooncake-pg/torch/include/work_handles.h"
      "${CMAKE_CURRENT_SOURCE_DIR}/../mooncake-pg/torch/include/torch_gpu.h"
      "${CMAKE_CURRENT_SOURCE_DIR}/../mooncake-pg/torch/include/torch_utils.h"
      "${CMAKE_CURRENT_SOURCE_DIR}/../mooncake-pg/include/pg_utils.h"
      "${CMAKE_CURRENT_SOURCE_DIR}/../mooncake-pg/include/mooncake_pg.h"
    DESTINATION mooncake/_pg_jit
    COMPONENT python)
endif()
install(
  DIRECTORY
    "${CMAKE_CURRENT_SOURCE_DIR}/../mooncake-reshard/python/mooncake/reshard/"
  DESTINATION mooncake/reshard
  COMPONENT python
  FILES_MATCHING
  PATTERN "*.py")
