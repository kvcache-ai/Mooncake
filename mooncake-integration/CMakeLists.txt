file(GLOB SOURCES "*.cpp")
set(PYTHON_PACKAGE_NAME "mooncake")
if(SKBUILD)
  # scikit-build-core sets CMAKE_INSTALL_PREFIX to its private wheel tree. Keep
  # every Python artifact relative to that prefix.
  set(MOONCAKE_PYTHON_INSTALL_DIR "${PYTHON_PACKAGE_NAME}")
else()
  include(${CMAKE_CURRENT_LIST_DIR}/../mooncake-common/SetupPython.cmake)
  execute_process(
    COMMAND ${PYTHON_EXECUTABLE} -c
            "import sys; print([s for s in sys.path if 'packages' in s][0])"
    OUTPUT_VARIABLE PYTHON_SYS_PATH)
  string(STRIP ${PYTHON_SYS_PATH} PYTHON_SYS_PATH)

  if("${PYTHON_SYS_PATH}" STREQUAL "")
    message(FATAL_ERROR "Python path is empty! Please check the python env.")
  endif()
  set(MOONCAKE_PYTHON_INSTALL_DIR "${PYTHON_SYS_PATH}/${PYTHON_PACKAGE_NAME}")
endif()

if(WITH_STORE)
  include_directories("../mooncake-store/include")
  include_directories("../mooncake-store/include/cachelib_memory_allocator")

  include_directories(
    "../mooncake-store/include/cachelib_memory_allocator/include")
  include_directories(
    "../mooncake-store/include/cachelib_memory_allocator/fake_include")
endif()

include_directories("./")
include_directories("../mooncake-transfer-engine/include")

if(WITH_TE OR WITH_STORE)
  set(Python_EXECUTABLE "${Python3_EXECUTABLE}")
  find_package(
    Python
    COMPONENTS Interpreter Development.Module
    OPTIONAL_COMPONENTS Development.SABIModule
    REQUIRED)
  execute_process(
    COMMAND "${Python_EXECUTABLE}" -m nanobind --cmake_dir
    OUTPUT_VARIABLE _nanobind_dir
    OUTPUT_STRIP_TRAILING_WHITESPACE ERROR_QUIET)
  find_package(nanobind CONFIG QUIET HINTS "${_nanobind_dir}")
  if(NOT nanobind_FOUND)
    include(FetchContent)
    FetchContent_Declare(
      nanobind
      GIT_REPOSITORY https://github.com/wjakob/nanobind.git
      GIT_TAG v3.0.1
      GIT_SHALLOW TRUE)
    FetchContent_MakeAvailable(nanobind)
  endif()
  if(SKBUILD_SABI_COMPONENT)
    if(SKBUILD_SABI_VERSION VERSION_LESS 3.12)
      message(
        FATAL_ERROR
          "Mooncake's nanobind extensions require CPython 3.12 or newer for abi3"
      )
    endif()
    if(NOT TARGET Python::SABIModule)
      message(
        FATAL_ERROR
          "Building an abi3 wheel requires Python Development.SABIModule")
    endif()
    set(MOONCAKE_NANOBIND_ABI STABLE_ABI)
  endif()
endif()

set(CMAKE_INSTALL_RPATH_USE_LINK_PATH TRUE)
set(CMAKE_BUILD_WITH_INSTALL_RPATH TRUE)

message(
  STATUS "Mooncake Python install directory: ${MOONCAKE_PYTHON_INSTALL_DIR}")

if(WITH_TE)
  set(_rpc_dir
      "${CMAKE_CURRENT_SOURCE_DIR}/../mooncake-transfer-engine/src/transport/rpc_communicator"
  )
  nanobind_add_module(
    engine
    ${MOONCAKE_NANOBIND_ABI}
    ${SOURCES}
    ${CACHE_ALLOCATOR_SOURCES}
    transfer_engine/transfer_engine_py.cpp
    transfer_engine/shared_segment_py.cpp
    "${_rpc_dir}/rpc_communicator.cpp"
    "${_rpc_dir}/rpc_interface.cpp")
  target_link_libraries(engine PRIVATE yalantinglibs::yalantinglibs)
  set_target_properties(engine PROPERTIES INSTALL_RPATH "$ORIGIN")

  # Propagate EFA compile definition to engine target
  if(USE_EFA)
    target_compile_definitions(engine PRIVATE USE_EFA)
  endif()
  if(USE_CXI)
    target_compile_definitions(engine PRIVATE USE_CXI)
  endif()

  # Propagate USE_TENT compile definition to engine target
  if(USE_TENT)
    target_compile_definitions(engine PRIVATE USE_TENT)
  endif()

  if(USE_ASCEND_DIRECT)
    target_link_libraries(engine PUBLIC ascendcl transfer_engine glog::glog
                                        gflags::gflags)
  else()
    target_link_libraries(engine PUBLIC transfer_engine glog::glog
                                        gflags::gflags)
  endif()

  if(USE_CUDA)
    find_package(CUDAToolkit REQUIRED)
    target_link_libraries(engine PRIVATE CUDA::cudart)

    if(BUILD_UNIT_TESTS)
      add_executable(on_cuda_transport_guard_test
                     tests/on_cuda_transport_guard_test.cpp)
      add_test(NAME on_cuda_transport_guard_test
               COMMAND on_cuda_transport_guard_test)
    endif()
  endif()

  if(BUILD_UNIT_TESTS)
    set(_mc_py_test_ld_dirs "$<TARGET_FILE_DIR:transfer_engine>")
    if(USE_TENT)
      list(APPEND _mc_py_test_ld_dirs "$<TARGET_FILE_DIR:tent_metrics>")
    endif()
    list(APPEND _mc_py_test_ld_dirs "$<TARGET_FILE_DIR:asio_shared>")
    if(USE_ETCD AND NOT USE_ETCD_LEGACY)
      list(APPEND _mc_py_test_ld_dirs
           "${CMAKE_BINARY_DIR}/mooncake-common/etcd")
    endif()
    list(JOIN _mc_py_test_ld_dirs ":" _mc_py_test_ld_path)
    set(_mc_py_test_ld_path "${_mc_py_test_ld_path}:$ENV{LD_LIBRARY_PATH}")
    add_test(
      NAME classic_python_batch_status_timeout_test
      COMMAND
        ${CMAKE_COMMAND} -E env MC_USE_TENT=0 MC_FORCE_TCP=1
        MOONCAKE_LOCAL_HOSTNAME=127.0.0.1 PYTHONPATH=$<TARGET_FILE_DIR:engine>
        LD_LIBRARY_PATH=${_mc_py_test_ld_path} ${Python3_EXECUTABLE}
        ${CMAKE_CURRENT_SOURCE_DIR}/tests/test_batch_status_timeout_boundary.py)
    set_tests_properties(classic_python_batch_status_timeout_test
                         PROPERTIES TIMEOUT 60)
  endif()

  if(BUILD_UNIT_TESTS AND USE_TENT)
    add_test(
      NAME tent_python_send_probe_test
      COMMAND
        ${CMAKE_COMMAND} -E env MC_USE_TENT=1 MOONCAKE_LOCAL_HOSTNAME=127.0.0.1
        "MC_TENT_CONF={\"transports\":{\"rdma\":{\"enable\":false},\"tcp\":{\"enable\":true},\"gds\":{\"enable\":false},\"shm\":{\"enable\":false}}}"
        PYTHONPATH=$<TARGET_FILE_DIR:engine>
        LD_LIBRARY_PATH=$<TARGET_FILE_DIR:transfer_engine>:$<TARGET_FILE_DIR:tent_shared>:$<TARGET_FILE_DIR:tent_metrics>:$<TARGET_FILE_DIR:asio_shared>:$<TARGET_FILE_DIR:mooncake_common>:$ENV{LD_LIBRARY_PATH}
        ${Python3_EXECUTABLE}
        ${CMAKE_CURRENT_SOURCE_DIR}/tests/test_tent_send_probe.py)
    add_test(
      NAME tent_python_first_buffer_test
      COMMAND
        ${CMAKE_COMMAND} -E env MC_USE_TENT=1 MOONCAKE_LOCAL_HOSTNAME=127.0.0.1
        "MC_TENT_CONF={\"transports\":{\"rdma\":{\"enable\":false},\"tcp\":{\"enable\":true},\"gds\":{\"enable\":false},\"shm\":{\"enable\":false}}}"
        PYTHONPATH=$<TARGET_FILE_DIR:engine>
        LD_LIBRARY_PATH=$<TARGET_FILE_DIR:transfer_engine>:$<TARGET_FILE_DIR:tent_shared>:$<TARGET_FILE_DIR:tent_metrics>:$<TARGET_FILE_DIR:asio_shared>:$<TARGET_FILE_DIR:mooncake_common>:$ENV{LD_LIBRARY_PATH}
        ${Python3_EXECUTABLE}
        ${CMAKE_CURRENT_SOURCE_DIR}/tests/test_tent_first_buffer.py)
    set_tests_properties(tent_python_first_buffer_test PROPERTIES TIMEOUT 60)
  endif()
endif()

set(ALLOCATOR_SO_PATH
    "${CMAKE_BINARY_DIR}/mooncake-transfer-engine/nvlink-allocator/nvlink_allocator.so"
)
set(UBSHMEM_ALLOCATOR_SO_PATH
    "${CMAKE_BINARY_DIR}/mooncake-transfer-engine/ubshmem-allocator/ubshmem_fabric_allocator.so"
)

set(MOONCAKE_HAS_NVLINK_ALLOCATOR OFF)
if(USE_CUDA
   OR USE_HIP
   OR USE_MUSA
   OR USE_MACA)
  set(MOONCAKE_HAS_NVLINK_ALLOCATOR ON)
endif()

if(MOONCAKE_HAS_NVLINK_ALLOCATOR)
  message(
    STATUS
      "GPU IPC support is enabled, nvlink_allocator.so will be installed in the Python package"
  )
  install(
    FILES "${ALLOCATOR_SO_PATH}"
    DESTINATION ${MOONCAKE_PYTHON_INSTALL_DIR}
    COMPONENT python)
endif()

if(USE_UBSHMEM)
  message(
    STATUS
      "USE_UBSHMEM is enabled, ubshmem_fabric_allocator.so will be installed in the Python package"
  )
  install(
    FILES "${UBSHMEM_ALLOCATOR_SO_PATH}"
    DESTINATION ${MOONCAKE_PYTHON_INSTALL_DIR}
    COMPONENT python)
endif()

if(WITH_STORE)
  add_subdirectory(../mooncake-store/src/engram
                   ${CMAKE_BINARY_DIR}/mooncake-store/src/engram)
  nanobind_add_module(
    store
    ${MOONCAKE_NANOBIND_ABI}
    ${SOURCES}
    ${CACHE_ALLOCATOR_SOURCES}
    store/store_py.cpp
    store/buffer_pool.cpp
    integration_utils.h)
  if(TARGET mooncake_compression)
    target_link_libraries(store PRIVATE mooncake_compression)
    target_compile_definitions(store PRIVATE MOONCAKE_STORE_COMPRESSION)
  endif()
  set_target_properties(store PROPERTIES OUTPUT_NAME "_store" INSTALL_RPATH
                                                              "$ORIGIN")
  set(_store_tent_shared_runtime FALSE)
  if(USE_TENT)
    target_compile_definitions(store PRIVATE USE_TENT)
    if(TARGET tent_backend)
      get_target_property(_tent_backend_target tent_backend ALIASED_TARGET)
      if(_tent_backend_target STREQUAL "tent_shared")
        set(_store_tent_shared_runtime TRUE)
        target_compile_definitions(store PRIVATE MOONCAKE_TENT_SHARED_RUNTIME)
      endif()
    endif()
  endif()
  if(COMMAND mooncake_set_heavy_compile_target)
    mooncake_set_heavy_compile_target(store)
  endif()
  # transfer_engine provides TENT (tent_shared or tent_link_group). Linking
  # static tent directly here would duplicate TENT singletons across DSOs.
  if(USE_ASCEND_DIRECT)
    target_link_libraries(
      store PUBLIC ascendcl transfer_engine glog::glog gflags::gflags
                   mooncake_store cachelib_memory_allocator)
  else()
    target_link_libraries(
      store PUBLIC transfer_engine glog::glog gflags::gflags mooncake_store
                   cachelib_memory_allocator)
  endif()

  if(BUILD_UNIT_TESTS)
    find_package(
      Python3
      COMPONENTS Development.Embed
      REQUIRED)
    add_executable(store_key_py_test tests/store_key_py_test.cpp)
    target_include_directories(store_key_py_test
                               PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
    # nanobind has no pybind11-style embed target; build a static helper and
    # initialize the interpreter with the CPython C API in the test.
    # Target name must end in "-static": nanobind_build_library keys off the
    # name (a STATIC keyword is ignored) to choose static vs shared. Static
    # avoids a runtime dependency on libstore_key_py_nanobind.so (CTest
    # otherwise fails to link/start when that .so is missing or dropped by lld).
    # The test also registers an empty NB_MODULE and imports it after
    # Py_Initialize so nanobind internals are set up (otherwise SEGFAULT).
    nanobind_build_library(store_key_py_nanobind-static)
    target_link_libraries(store_key_py_test PRIVATE store_key_py_nanobind-static
                                                    Python3::Python)
    add_test(NAME store_key_py_test COMMAND store_key_py_test)

    if(USE_TENT
       AND TARGET tentpy
       AND _store_tent_shared_runtime)
      # Keep the classic control case independent of the caller's environment.
      # Native TENT reuse is selected by the supplied engine itself.
      add_test(
        NAME store_tent_engine_reuse_test
        COMMAND
          ${CMAKE_COMMAND} -E env MC_USE_TENT=0 MC_USE_TEV1=0
          "PYTHONPATH=$<TARGET_FILE_DIR:store>:$<TARGET_FILE_DIR:engine>:$<TARGET_FILE_DIR:tentpy>"
          "LD_LIBRARY_PATH=$<TARGET_FILE_DIR:mooncake_store>:$<TARGET_FILE_DIR:transfer_engine>:$<TARGET_FILE_DIR:tent_shared>:$<TARGET_FILE_DIR:tent_metrics>:$<TARGET_FILE_DIR:asio_shared>:$<TARGET_FILE_DIR:mooncake_common>:$ENV{LD_LIBRARY_PATH}"
          ${Python3_EXECUTABLE}
          ${CMAKE_CURRENT_SOURCE_DIR}/tests/test_store_tent_engine_reuse.py)
      set_tests_properties(store_tent_engine_reuse_test PROPERTIES TIMEOUT 60)
    endif()
  endif()
endif()

if(WITH_CONDUCTOR)
  pybind11_add_module(_conductor conductor/conductor_py.cpp)
  set_target_properties(_conductor PROPERTIES INSTALL_RPATH "$ORIGIN")
  target_link_libraries(_conductor PRIVATE conductor_cpp_core glog::glog)
  install(TARGETS _conductor LIBRARY DESTINATION ${MOONCAKE_PYTHON_INSTALL_DIR}
                                     COMPONENT python)
endif()

# Some glog packages link nongnu libunwind. If libunwind appears ahead of
# libgcc_s in DT_NEEDED on Linux/GNU, __cxa_throw can resolve
# _Unwind_RaiseException into libunwind and segfault inside libgcc_s's
# personality routine (observed on Ubuntu 22.04 x86_64 Python 3.14 wheels).
if(CMAKE_SYSTEM_NAME STREQUAL "Linux" AND CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
  foreach(_py_ext IN ITEMS engine store _conductor)
    if(TARGET ${_py_ext})
      target_link_options(
        ${_py_ext} PRIVATE
        "LINKER:--push-state,--no-as-needed,-lgcc_s,--pop-state")
    endif()
  endforeach()
endif()

if(NOT SKBUILD)
  file(WRITE ${CMAKE_CURRENT_BINARY_DIR}/${PYTHON_PACKAGE_NAME}/__init__.py
       "# Auto-generated by CMake\n")
endif()

if(MOONCAKE_HAS_NVLINK_ALLOCATOR)
  message(STATUS "allocator.py will be installed in the Python package")
  install(
    FILES "${CMAKE_CURRENT_SOURCE_DIR}/allocator.py"
    DESTINATION ${MOONCAKE_PYTHON_INSTALL_DIR}
    COMPONENT python)
endif()

if(USE_UBSHMEM)
  message(
    STATUS "allocator_ascend_npu.py will be installed in the Python package")
  install(
    FILES "${CMAKE_CURRENT_SOURCE_DIR}/allocator_ascend_npu.py"
    DESTINATION ${MOONCAKE_PYTHON_INSTALL_DIR}
    COMPONENT python)
endif()

if(MOONCAKE_HAS_NVLINK_ALLOCATOR OR USE_UBSHMEM)
  message(
    STATUS "fabric_allocator_utils.py will be installed in the Python package")
  install(
    FILES "${CMAKE_CURRENT_SOURCE_DIR}/fabric_allocator_utils.py"
    DESTINATION ${MOONCAKE_PYTHON_INSTALL_DIR}
    COMPONENT python)
endif()

if(USE_INTRA_NVLINK)
  message(
    STATUS "USE_INTRA_NVLINK is enabled, IntraNode nvlink is now activated")
endif()

install(
  FILES "${CMAKE_CURRENT_SOURCE_DIR}/../python/mooncake/async_store.py"
  DESTINATION ${MOONCAKE_PYTHON_INSTALL_DIR}
  COMPONENT python)

install(
  FILES "${CMAKE_CURRENT_SOURCE_DIR}/../python/mooncake/conductor.py"
  DESTINATION ${MOONCAKE_PYTHON_INSTALL_DIR}
  COMPONENT python)

if(WITH_TE)
  install(
    FILES "${CMAKE_CURRENT_SOURCE_DIR}/shared_segment.py"
    DESTINATION ${MOONCAKE_PYTHON_INSTALL_DIR}
    COMPONENT python)
endif()

# Keep Engram available in both direct CMake installs and PEP 517 wheels.
install(
  FILES "${CMAKE_CURRENT_SOURCE_DIR}/../python/mooncake/engram.py"
  DESTINATION ${MOONCAKE_PYTHON_INSTALL_DIR}
  COMPONENT python)

# scikit-build-core consumes these legacy modules through python/CMakeLists.txt.
# Retain the direct CMake install surface only outside PEP 517 builds.
if(NOT SKBUILD)
  install(
    FILES
      "${CMAKE_CURRENT_SOURCE_DIR}/../python/mooncake/__init__.py"
      "${CMAKE_CURRENT_SOURCE_DIR}/../python/mooncake/py.typed"
      "${CMAKE_CURRENT_SOURCE_DIR}/../python/mooncake/buffer_pool.py"
      "${CMAKE_CURRENT_SOURCE_DIR}/../python/mooncake/http_metadata_server.py"
      "${CMAKE_CURRENT_SOURCE_DIR}/../python/mooncake/_launcher.py"
      "${CMAKE_CURRENT_SOURCE_DIR}/../python/mooncake/cli_bench.py"
      "${CMAKE_CURRENT_SOURCE_DIR}/../python/mooncake/transfer_engine_topology_dump.py"
      "${CMAKE_CURRENT_SOURCE_DIR}/../mooncake-wheel/mooncake/mooncake_connector_v1.py"
      "${CMAKE_CURRENT_SOURCE_DIR}/../mooncake-wheel/mooncake/vllm_v1_proxy_server.py"
    DESTINATION ${MOONCAKE_PYTHON_INSTALL_DIR})

  install(
    DIRECTORY "${CMAKE_CURRENT_SOURCE_DIR}/../python/mooncake/store/"
    DESTINATION "${MOONCAKE_PYTHON_INSTALL_DIR}/store"
    COMPONENT python
    FILES_MATCHING
    PATTERN "*.py")

  install(
    DIRECTORY "${CMAKE_CURRENT_SOURCE_DIR}/../python/mooncake/compression/"
    DESTINATION "${MOONCAKE_PYTHON_INSTALL_DIR}/compression"
    COMPONENT python
    FILES_MATCHING
    PATTERN "*.py")

  if(WITH_TE)
    install(FILES "${CMAKE_CURRENT_SOURCE_DIR}/../python/mooncake/engine.pyi"
            DESTINATION ${MOONCAKE_PYTHON_INSTALL_DIR})
  endif()

  if(WITH_STORE)
    install(
      FILES
        "${CMAKE_CURRENT_SOURCE_DIR}/../mooncake-wheel/mooncake/mooncake_store_service.py"
        "${CMAKE_CURRENT_SOURCE_DIR}/../python/mooncake/mooncake_config.py"
        "${CMAKE_CURRENT_SOURCE_DIR}/../python/mooncake/cli.py"
        "${CMAKE_CURRENT_SOURCE_DIR}/../python/mooncake/cli_client.py"
      DESTINATION ${MOONCAKE_PYTHON_INSTALL_DIR})

    if(USE_NOF)
      install(
        FILES
          "${CMAKE_CURRENT_SOURCE_DIR}/../python/mooncake/_administration.py"
          "${CMAKE_CURRENT_SOURCE_DIR}/../python/mooncake/mooncake_ssd_register.py"
          "${CMAKE_CURRENT_SOURCE_DIR}/../python/mooncake/mooncake_ssd_unregister.py"
          "${CMAKE_CURRENT_SOURCE_DIR}/../python/mooncake/spdk_tgt_create.py"
        DESTINATION ${MOONCAKE_PYTHON_INSTALL_DIR})
    endif()
  endif()

endif()

if(WITH_STORE)
  install(TARGETS store LIBRARY DESTINATION ${MOONCAKE_PYTHON_INSTALL_DIR}
                                COMPONENT python)
endif()

if(WITH_TE OR WITH_CONDUCTOR)
  install(TARGETS asio_shared LIBRARY DESTINATION ${MOONCAKE_PYTHON_INSTALL_DIR}
                                      COMPONENT python)
endif()

if(WITH_TE)
  install(TARGETS engine LIBRARY DESTINATION ${MOONCAKE_PYTHON_INSTALL_DIR}
                                 COMPONENT python)
endif()

if(WITH_TE OR WITH_STORE)
  # Co-locate libtent_metrics.so and libtent_shared.so with the Python C
  # extensions so engine.so and _store.so resolve them via $ORIGIN RPATH and
  # share one process-wide TENT runtime and metrics singleton.
  if(TARGET tent_metrics)
    install(TARGETS tent_metrics
            LIBRARY DESTINATION ${MOONCAKE_PYTHON_INSTALL_DIR} COMPONENT python)
  endif()
  if(TARGET tent_shared)
    install(TARGETS tent_shared
            LIBRARY DESTINATION ${MOONCAKE_PYTHON_INSTALL_DIR} COMPONENT python)
  endif()
endif()

if(WITH_EP)
  install(TARGETS _ep LIBRARY DESTINATION ${MOONCAKE_PYTHON_INSTALL_DIR}
                              COMPONENT python)
  if(USE_CUDA OR USE_MUSA)
    if(USE_CUDA)
      install(
        FILES "${EP_PG_STAGING_DIR}/libmooncake_ep_device.so"
        DESTINATION "${MOONCAKE_PYTHON_INSTALL_DIR}"
        COMPONENT python)
    endif()

    # Runtime EP JIT compilers need the kernel headers after installation.
    install(
      DIRECTORY "${CMAKE_BINARY_DIR}/mooncake_ep_jit/"
      DESTINATION "${MOONCAKE_PYTHON_INSTALL_DIR}/mooncake_ep_jit"
      COMPONENT python)
  endif()
  install(
    FILES
      "${CMAKE_CURRENT_SOURCE_DIR}/../python/mooncake/ep.py"
      "${CMAKE_CURRENT_SOURCE_DIR}/../python/mooncake/mooncake_ep_buffer.py"
      "${CMAKE_CURRENT_SOURCE_DIR}/../python/mooncake/mooncake_ep_tcpstore.py"
      "${CMAKE_CURRENT_SOURCE_DIR}/../python/mooncake/mooncake_elastic_buffer.py"
    DESTINATION ${MOONCAKE_PYTHON_INSTALL_DIR}
    COMPONENT python)
  # The EP host extension links against engine.so by that exact bare name.
  # Create a compatibility symlink next to the ABI-tagged engine extension.
  if(SKBUILD)
    set(_mooncake_engine_compat_path
        "${CMAKE_INSTALL_PREFIX}/${MOONCAKE_PYTHON_INSTALL_DIR}/engine.so")
  else()
    set(_mooncake_engine_compat_path "${MOONCAKE_PYTHON_INSTALL_DIR}/engine.so")
  endif()
  install(
    CODE "
        execute_process(COMMAND ${CMAKE_COMMAND} -E create_symlink
            \"$<TARGET_FILE_NAME:engine>\"
            \"${_mooncake_engine_compat_path}\"
        )
    "
    COMPONENT python)
endif()

if(WITH_PG)
  install(
    FILES "${CMAKE_CURRENT_SOURCE_DIR}/../mooncake-wheel/mooncake/pg.py"
    DESTINATION ${MOONCAKE_PYTHON_INSTALL_DIR}
    COMPONENT python)
  install(
    FILES "${EP_PG_STAGING_DIR}/libmooncake_pg_device.so"
    DESTINATION "${MOONCAKE_PYTHON_INSTALL_DIR}"
    COMPONENT python)
endif()

if(SKBUILD)
  if(WITH_STORE)
    set_target_properties(mooncake_master mooncake_client
                          PROPERTIES INSTALL_RPATH "$ORIGIN")
    install(TARGETS mooncake_master mooncake_client
            RUNTIME DESTINATION ${MOONCAKE_PYTHON_INSTALL_DIR} COMPONENT python)
  endif()

  if(WITH_TE AND BUILD_EXAMPLES)
    set_target_properties(transfer_engine_bench PROPERTIES INSTALL_RPATH
                                                           "$ORIGIN")
    install(TARGETS transfer_engine_bench
            RUNTIME DESTINATION ${MOONCAKE_PYTHON_INSTALL_DIR} COMPONENT python)
  endif()

  if(USE_ETCD AND NOT USE_ETCD_LEGACY)
    install(
      FILES "${CMAKE_BINARY_DIR}/mooncake-common/etcd/libetcd_wrapper.so"
      DESTINATION ${MOONCAKE_PYTHON_INSTALL_DIR}
      COMPONENT python)
  endif()

  if(STORE_USE_K8S_LEASE)
    install(
      FILES
        "${CMAKE_BINARY_DIR}/mooncake-common/k8s-lease/libk8s_lease_wrapper.so"
      DESTINATION ${MOONCAKE_PYTHON_INSTALL_DIR}
      COMPONENT python)
  endif()

  if(USE_ASCEND_DIRECT OR USE_UBSHMEM)
    install(TARGETS ascend_transport ascend_allocator
            LIBRARY DESTINATION ${MOONCAKE_PYTHON_INSTALL_DIR} COMPONENT python)
  endif()

  if(WITH_PG)
    install(TARGETS mooncake_pg
            LIBRARY DESTINATION ${MOONCAKE_PYTHON_INSTALL_DIR} COMPONENT python)
  endif()

  if(BUILD_SHARED_LIBS)
    set(_mooncake_python_shared_targets mooncake_common)
    if(WITH_TE)
      list(APPEND _mooncake_python_shared_targets transfer_engine)
    endif()
    if(WITH_STORE)
      list(APPEND _mooncake_python_shared_targets mooncake_store)
    endif()
    install(TARGETS ${_mooncake_python_shared_targets}
            LIBRARY DESTINATION ${MOONCAKE_PYTHON_INSTALL_DIR} COMPONENT python)
  endif()
endif()
