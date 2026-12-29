file(GLOB SOURCES "*.cpp")
include(${CMAKE_CURRENT_LIST_DIR}/../../../../mooncake-common/SetupPython.cmake)
execute_process(
  COMMAND ${PYTHON_EXECUTABLE} -c
          "import sys; print([s for s in sys.path if 'packages' in s][0])"
  OUTPUT_VARIABLE PYTHON_SYS_PATH)
string(STRIP ${PYTHON_SYS_PATH} PYTHON_SYS_PATH)

if("${PYTHON_SYS_PATH}" STREQUAL "")
  message(FATAL_ERROR "Python path is empty! Please check the python env.")
endif()

set(CMAKE_INSTALL_RPATH_USE_LINK_PATH TRUE)
set(CMAKE_BUILD_WITH_INSTALL_RPATH TRUE)

message("${PYTHON_SYS_PATH}")

set(PYTHON_PACKAGE_NAME "tent-core")

pybind11_add_module(tentpy ${SOURCES})
set_target_properties(tentpy PROPERTIES OUTPUT_NAME "tent" INSTALL_RPATH
                                                           "$ORIGIN")

find_package(
  Python3
  COMPONENTS Interpreter Development.Module
  REQUIRED)
target_include_directories(tentpy PRIVATE ${Python3_INCLUDE_DIRS})
target_link_libraries(tentpy PUBLIC tent_link_group)

if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
  # tentpy statically embeds the TENT Ascend HIXL transport, which carries CANN's
  # inline ge::StatusFactory symbols. Keep them local for the same reason as
  # libtransfer_engine.so (see mooncake-transfer-engine/src/CMakeLists.txt).
  target_link_options(tentpy PRIVATE
                      "LINKER:--exclude-libs,libtent_xport_ascend_direct.a")
endif()

if(BUILD_UNIT_TESTS)
  add_test(
    NAME tent_python_guards_test
    COMMAND
      ${CMAKE_COMMAND} -E env "PYTHONPATH=$<TARGET_FILE_DIR:tentpy>"
      "LD_LIBRARY_PATH=${CMAKE_BINARY_DIR}/mooncake-common:$<TARGET_FILE_DIR:tent_metrics>:$ENV{LD_LIBRARY_PATH}"
      ${Python3_EXECUTABLE}
      ${CMAKE_CURRENT_SOURCE_DIR}/../../tests/test_python_guards.py)

  add_test(
    NAME tent_python_wait_transfer_test
    COMMAND
      ${CMAKE_COMMAND} -E env "PYTHONPATH=$<TARGET_FILE_DIR:tentpy>"
      "LD_LIBRARY_PATH=${CMAKE_BINARY_DIR}/mooncake-common:$<TARGET_FILE_DIR:tent_metrics>:$ENV{LD_LIBRARY_PATH}"
      ${Python3_EXECUTABLE}
      ${CMAKE_CURRENT_SOURCE_DIR}/../../tests/test_python_wait_transfer.py)

  add_test(
    NAME tent_python_arrays_test
    COMMAND
      ${CMAKE_COMMAND} -E env "PYTHONPATH=$<TARGET_FILE_DIR:tentpy>"
      "LD_LIBRARY_PATH=${CMAKE_BINARY_DIR}/mooncake-common:$<TARGET_FILE_DIR:tent_metrics>:$ENV{LD_LIBRARY_PATH}"
      ${Python3_EXECUTABLE}
      ${CMAKE_CURRENT_SOURCE_DIR}/../../tests/test_python_arrays.py)

  add_test(
    NAME tent_python_wait_batch_on_stream_test
    COMMAND
      ${CMAKE_COMMAND} -E env "PYTHONPATH=$<TARGET_FILE_DIR:tentpy>"
      "LD_LIBRARY_PATH=${CMAKE_BINARY_DIR}/mooncake-common:$<TARGET_FILE_DIR:tent_shared>:$<TARGET_FILE_DIR:tent_metrics>:$ENV{LD_LIBRARY_PATH}"
      ${Python3_EXECUTABLE}
      ${CMAKE_CURRENT_SOURCE_DIR}/../../tests/test_python_wait_batch_on_stream.py
  )
  set_tests_properties(tent_python_wait_batch_on_stream_test
                       PROPERTIES TIMEOUT 60)
endif()
