# limit_jobs.cmake — Memory-aware build parallelism
#
# Auto-detects available memory and CPU count, calculates safe parallel job
# limits for compilation, heavy translation units, and linking separately.
# With Ninja, creates job pools so ordinary compilation uses many cores while
# memory-heavy translation units and linking are restricted.
# On GitHub-hosted runners compile jobs are capped at 4, heavy compile jobs at
# 2, and link jobs at 1.
#
# User overrides (cmake -D...):
#   PARALLEL_COMPILE_JOBS          — override ordinary compile parallelism
#   PARALLEL_HEAVY_COMPILE_JOBS    — override heavy TU compile parallelism
#   PARALLEL_LINK_JOBS             — override link parallelism
#   MAX_COMPILER_MEMORY_MB         — per-compile-job memory estimate (default: 1500)
#   MAX_HEAVY_COMPILER_MEMORY_MB   — per-heavy-compile-job memory estimate (default: 4000)
#   MAX_LINKER_MEMORY_MB           — per-link-job memory estimate (default: 4000)

set(MAX_COMPILER_MEMORY_MB
    "1500"
    CACHE STRING "Estimated peak memory per compile job in MB")
set(MAX_HEAVY_COMPILER_MEMORY_MB
    "4000"
    CACHE STRING "Estimated peak memory per heavy compile job in MB")
set(MAX_LINKER_MEMORY_MB
    "4000"
    CACHE STRING "Estimated peak memory per link job in MB")

# Guard against invalid user input (division by zero)
if(MAX_COMPILER_MEMORY_MB LESS_EQUAL 0)
  message(
    WARNING
      "[limit_jobs] MAX_COMPILER_MEMORY_MB=${MAX_COMPILER_MEMORY_MB} invalid, falling back to 1500"
  )
  set(MAX_COMPILER_MEMORY_MB
      1500
      CACHE STRING "Estimated peak memory per compile job in MB" FORCE)
endif()
if(MAX_HEAVY_COMPILER_MEMORY_MB LESS_EQUAL 0)
  message(
    WARNING
      "[limit_jobs] MAX_HEAVY_COMPILER_MEMORY_MB=${MAX_HEAVY_COMPILER_MEMORY_MB} invalid, falling back to 4000"
  )
  set(MAX_HEAVY_COMPILER_MEMORY_MB
      4000
      CACHE STRING "Estimated peak memory per heavy compile job in MB" FORCE)
endif()
if(MAX_LINKER_MEMORY_MB LESS_EQUAL 0)
  message(
    WARNING
      "[limit_jobs] MAX_LINKER_MEMORY_MB=${MAX_LINKER_MEMORY_MB} invalid, falling back to 4000"
  )
  set(MAX_LINKER_MEMORY_MB
      4000
      CACHE STRING "Estimated peak memory per link job in MB" FORCE)
endif()

# Detect system resources
cmake_host_system_information(RESULT _available_mem_mb
                              QUERY AVAILABLE_PHYSICAL_MEMORY)
cmake_host_system_information(RESULT _nproc QUERY NUMBER_OF_LOGICAL_CORES)

message(
  STATUS
    "[limit_jobs] Available memory: ${_available_mem_mb} MB, CPU cores: ${_nproc}"
)

# Calculate safe parallel jobs from memory
math(EXPR _compile_jobs "${_available_mem_mb} / ${MAX_COMPILER_MEMORY_MB}")
math(EXPR _heavy_compile_jobs
     "${_available_mem_mb} / ${MAX_HEAVY_COMPILER_MEMORY_MB}")
math(EXPR _link_jobs "${_available_mem_mb} / ${MAX_LINKER_MEMORY_MB}")

# Clamp: [1, nproc]
if(_compile_jobs LESS 1)
  set(_compile_jobs 1)
endif()
if(_compile_jobs GREATER _nproc)
  set(_compile_jobs ${_nproc})
endif()
if(_heavy_compile_jobs LESS 1)
  set(_heavy_compile_jobs 1)
endif()
if(_heavy_compile_jobs GREATER _compile_jobs)
  set(_heavy_compile_jobs ${_compile_jobs})
endif()
if(_link_jobs LESS 1)
  set(_link_jobs 1)
endif()
if(_link_jobs GREATER _nproc)
  set(_link_jobs ${_nproc})
endif()

# GitHub-hosted runners (4 vCPUs, 16 GB) have been killed mid-build with exit
# code 137 when three or more heavy translation units (large Store/coro_rpc/
# Python bindings) compiled concurrently. Isolating those targets into a
# two-slot pool lets ordinary translation units use all 4 cores while capping
# heavy compiles at 2 and links at 1 without creating a single-core serial
# bottleneck. Self-hosted runners report RUNNER_ENVIRONMENT=self-hosted and
# keep the memory-derived limits above.
set(_github_hosted_max_compile_jobs 4)
set(_github_hosted_max_heavy_compile_jobs 2)
set(_github_hosted_max_link_jobs 1)
if("$ENV{RUNNER_ENVIRONMENT}" STREQUAL "github-hosted")
  if(_compile_jobs GREATER _github_hosted_max_compile_jobs)
    set(_compile_jobs ${_github_hosted_max_compile_jobs})
  endif()
  if(_heavy_compile_jobs GREATER _github_hosted_max_heavy_compile_jobs)
    set(_heavy_compile_jobs ${_github_hosted_max_heavy_compile_jobs})
  endif()
  if(_link_jobs GREATER _github_hosted_max_link_jobs)
    set(_link_jobs ${_github_hosted_max_link_jobs})
  endif()
  message(
    STATUS
      "[limit_jobs] GitHub-hosted runner: capping compile jobs at ${_github_hosted_max_compile_jobs}, heavy compile jobs at ${_github_hosted_max_heavy_compile_jobs}, link jobs at ${_github_hosted_max_link_jobs}"
  )
endif()

# Use auto-detected values unless user explicitly overrides with -D
if(NOT DEFINED PARALLEL_COMPILE_JOBS)
  set(PARALLEL_COMPILE_JOBS "${_compile_jobs}")
endif()
if(NOT DEFINED PARALLEL_HEAVY_COMPILE_JOBS)
  set(PARALLEL_HEAVY_COMPILE_JOBS "${_heavy_compile_jobs}")
endif()
if(NOT DEFINED PARALLEL_LINK_JOBS)
  set(PARALLEL_LINK_JOBS "${_link_jobs}")
endif()

message(
  STATUS
    "[limit_jobs] Compile jobs: ${PARALLEL_COMPILE_JOBS} (${MAX_COMPILER_MEMORY_MB} MB/job), Heavy compile jobs: ${PARALLEL_HEAVY_COMPILE_JOBS} (${MAX_HEAVY_COMPILER_MEMORY_MB} MB/job), Link jobs: ${PARALLEL_LINK_JOBS} (${MAX_LINKER_MEMORY_MB} MB/job)"
)

# Apply to build system
if(CMAKE_GENERATOR MATCHES "Ninja")
  set_property(
    GLOBAL APPEND
    PROPERTY JOB_POOLS compile_pool=${PARALLEL_COMPILE_JOBS}
             heavy_compile_pool=${PARALLEL_HEAVY_COMPILE_JOBS}
             link_pool=${PARALLEL_LINK_JOBS})
  set(CMAKE_JOB_POOL_COMPILE
      "compile_pool"
      CACHE STRING "" FORCE)
  set(CMAKE_JOB_POOL_LINK
      "link_pool"
      CACHE STRING "" FORCE)
  message(
    STATUS
      "[limit_jobs] Ninja job pools: compile=${PARALLEL_COMPILE_JOBS}, heavy_compile=${PARALLEL_HEAVY_COMPILE_JOBS}, link=${PARALLEL_LINK_JOBS}"
  )
else()
  message(
    STATUS
      "[limit_jobs] Hint: use -G Ninja for automatic compile/link parallelism separation"
  )
  message(
    STATUS
      "[limit_jobs] With Make, recommend: cmake --build . -j${PARALLEL_LINK_JOBS}"
  )
endif()

# Assign memory-heavy targets to heavy_compile_pool on Ninja. Uses the target
# property rather than the source-file property so it works on CMake 3.x
# (source-level JOB_POOL_COMPILE requires CMake 4.2+).
function(mooncake_set_heavy_compile_target)
  if(NOT CMAKE_GENERATOR MATCHES "Ninja")
    return()
  endif()
  foreach(_target IN LISTS ARGN)
    if(TARGET "${_target}")
      set_property(TARGET "${_target}" PROPERTY JOB_POOL_COMPILE
                                                heavy_compile_pool)
    endif()
  endforeach()
endfunction()
