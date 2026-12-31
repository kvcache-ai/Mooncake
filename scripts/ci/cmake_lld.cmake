# Opt-in LLVM lld linker for C/C++ targets in CI builds.
# Passed via -DCMAKE_PROJECT_INCLUDE=... so shared CMake modules stay untouched
# while CUDA device link steps are left unaffected.
if(CMAKE_SOURCE_DIR STREQUAL CMAKE_CURRENT_SOURCE_DIR)
  # /ci uses the default branch's workflow with the PR's CMake files. Supply
  # the CUDA unit-test default when that workflow predates the explicit flag.
  if("$ENV{GITHUB_EVENT_NAME}" STREQUAL "issue_comment"
     AND BUILD_UNIT_TESTS
     AND USE_CUDA
     AND NOT USE_TENT
     AND NOT USE_HIP
     AND NOT BUILD_SHARED_LIBS
     AND NOT DEFINED USE_INTRA_NVLINK)
    set(USE_INTRA_NVLINK
        ON
        CACHE BOOL "Build the intra-node NVLink transport")
  endif()

  find_program(_MOONCAKE_CI_LLD NAMES ld.lld lld)
  if(NOT _MOONCAKE_CI_LLD)
    message(
      FATAL_ERROR "scripts/ci/cmake_lld.cmake requires ld.lld to be installed")
  endif()
  set(MOONCAKE_CI_LLD_THREADS
      "2"
      CACHE STRING "Thread cap passed to lld via -Wl,--threads=N (0 = default)")
  if(NOT MOONCAKE_CI_LLD_THREADS MATCHES "^[0-9]+$")
    message(
      FATAL_ERROR
        "Invalid MOONCAKE_CI_LLD_THREADS='${MOONCAKE_CI_LLD_THREADS}'; expected a non-negative integer"
    )
  endif()
  message(
    STATUS
      "[ci] Using lld linker: ${_MOONCAKE_CI_LLD} (threads=${MOONCAKE_CI_LLD_THREADS})"
  )
  if(CMAKE_VERSION VERSION_GREATER_EQUAL "3.18")
    add_link_options($<$<LINK_LANGUAGE:C,CXX>:-fuse-ld=lld>)
    if(MOONCAKE_CI_LLD_THREADS GREATER 0)
      add_link_options(
        $<$<LINK_LANGUAGE:C,CXX>:-Wl,--threads=${MOONCAKE_CI_LLD_THREADS}>)
    endif()
  else()
    set(_mooncake_ci_lld_flags "-fuse-ld=lld")
    if(MOONCAKE_CI_LLD_THREADS GREATER 0)
      set(_mooncake_ci_lld_flags
          "${_mooncake_ci_lld_flags} -Wl,--threads=${MOONCAKE_CI_LLD_THREADS}")
    endif()
    set(CMAKE_EXE_LINKER_FLAGS
        "${CMAKE_EXE_LINKER_FLAGS} ${_mooncake_ci_lld_flags}")
    set(CMAKE_SHARED_LINKER_FLAGS
        "${CMAKE_SHARED_LINKER_FLAGS} ${_mooncake_ci_lld_flags}")
    set(CMAKE_MODULE_LINKER_FLAGS
        "${CMAKE_MODULE_LINKER_FLAGS} ${_mooncake_ci_lld_flags}")
  endif()
endif()
