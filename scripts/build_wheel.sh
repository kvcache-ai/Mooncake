#!/bin/bash
# Script to build the mooncake wheel package
# Usage: ./scripts/build_wheel.sh [python_version] [output_dir]
# Example: ./scripts/build_wheel.sh 3.10 dist-3.10
# Set INCLUDE_STORE_RS=1 and/or INCLUDE_STORE_P2P=1 to add optional backends
# to the ordinary host build. A configured backend is not implicitly shipped.

cleanup_build_directory() {
    DEVICE_STAGING_TEMP=""
    if [ "$FREE_BUILD_DIR" != "0" ] && { [ "$CI" = "true" ] || [ "$FREE_BUILD_DIR" = "1" ]; }; then
        for device_library in "${DEVICE_LIBRARY_BASENAMES[@]}"; do
            if [ -f "${DEVICE_STAGING_DIR}/${device_library}" ]; then
                if [ -z "$DEVICE_STAGING_TEMP" ]; then
                    DEVICE_STAGING_TEMP=$(mktemp -d)
                fi
                cp "${DEVICE_STAGING_DIR}/${device_library}" "$DEVICE_STAGING_TEMP/"
            fi
        done
        if [ -n "$DEVICE_STAGING_TEMP" ]; then
            echo "Preserved selected EP/PG device libraries to ${DEVICE_STAGING_TEMP} before build-dir cleanup"
            if [ "$WITH_EP_BUILD" = "1" ] && [ "$USE_XPU_BUILD" != "1" ] && [ -d "$CUDA_EP_JIT_DIR" ]; then
                cp -r "$CUDA_EP_JIT_DIR" "$DEVICE_STAGING_TEMP/"
                CUDA_EP_JIT_DIR="${DEVICE_STAGING_TEMP}/mooncake_ep_jit"
                echo "Preserved EP JIT headers to ${CUDA_EP_JIT_DIR} before build-dir cleanup"
            fi
        fi
        echo "Freeing disk space: removing build directory (artifacts already copied)"
        rm -rf "${BUILD_DIR}/"
    fi
}

# XPU wheels leave the SYCL and Intel compiler runtimes to the user's PyTorch
# XPU environment (see the auditwheel excludes below). Print the directories
# $1 resolves them from, so the wheel smoke client can load them without
# inheriting build-tree library paths.
intel_runtime_library_path() {
    ldd "$1" | awk '
        $2 == "=>" && $3 ~ "^/" && $1 ~ "^lib(sycl|svml|imf|irng|intlc)[.]so" {
            dir = $3; sub("/[^/]*$", "", dir)
            if (!seen[dir]++) dirs = dirs (dirs ? ":" : "") dir
        }
        END { if (dirs) print dirs }'
}

cmake_option_enabled() {
    local option_name="$1"
    local option_value
    local option_cache="${2:-${CMAKE_CACHE:-}}"
    option_value=$(sed -n "s/^${option_name}:[^=]*=//p" "$option_cache" | tail -n 1)
    # Match CMake's case-insensitive false constants; NOTFOUND suffix matching is case-sensitive.
    case "${option_value^^}" in
        ""|0|OFF|NO|FALSE|N|IGNORE) return 1 ;;
    esac
    [[ "$option_value" != NOTFOUND && "$option_value" != *-NOTFOUND ]]
}

# Stage the same Engram sources used by CMake, including runtime JIT inputs.
stage_engram_backend() {
    local source_root="$1"
    local build_root="$2"
    local package_root="$3"
    local engram_source="${source_root}/mooncake-store/src/engram"
    rm -rf "${package_root}/_engram"
    rm -f "${package_root}"/_engram_cuda.*.so
    mkdir -p "${package_root}/_engram"
    cp "${engram_source}/__init__.py" "${package_root}/_engram/"
    cp -R "${engram_source}/remote" "${package_root}/_engram/remote"
    if cmake_option_enabled WITH_STORE "${build_root}/CMakeCache.txt" &&
       cmake_option_enabled USE_CUDA "${build_root}/CMakeCache.txt"; then
        local cuda_extensions=("${build_root}/mooncake-store/src/engram/local"/_engram_cuda.*.so)
        if [ "${#cuda_extensions[@]}" -ne 1 ] || [ ! -f "${cuda_extensions[0]}" ]; then
            echo "Error: expected one Engram CUDA extension; build the _engram_cuda target first" >&2
            return 1
        fi
        cp "${cuda_extensions[0]}" "${package_root}/"
    fi
}

stage_store_extension() {
    local installed="$1" module="$2" package_dir="$3"
    local extensions=("$installed"/"$module".*.so)
    local suffix
    if [ "${#extensions[@]}" -ne 1 ] || [ ! -f "${extensions[0]}" ]; then
        echo "Error: expected one $module extension under $installed" >&2
        return 1
    fi
    suffix=$("python${PYTHON_VERSION}" -c 'import sysconfig; print(sysconfig.get_config_var("EXT_SUFFIX"))')
    if [ "${extensions[0]}" != "$installed/$module$suffix" ]; then
        echo "Error: $module was built for a different Python ABI: ${extensions[0]}" >&2
        return 1
    fi
    cp -a "${extensions[0]}" "$package_dir/"
}

require_cmake_options() {
    local option
    for option in "$@"; do
        if ! cmake_option_enabled "$option"; then
            echo "Error: combined wheels require -D$option=ON: $CMAKE_CACHE" >&2
            return 1
        fi
    done
}

# Only combined wheels request native targets. Leave dependencies and
# incremental rebuilds to CMake, including when both backends are enabled.
build_store_backends() {
    local build_dir="$1" scripts_dir
    local CMAKE_CACHE="$build_dir/CMakeCache.txt"
    if [[ "$INCLUDE_STORE_RS" != 1 && "$INCLUDE_STORE_P2P" != 1 ]]; then
        return 0
    fi
    if [[ ! -f "$CMAKE_CACHE" ]]; then
        echo "Error: CMake cache not found at $CMAKE_CACHE; configure the build before packaging" >&2
        return 1
    fi
    local targets=(engine store mooncake_master mooncake_client
                   _conductor mooncake_conductor transfer_engine_bench)
    scripts_dir=$(cd -- "$(dirname "${BASH_SOURCE[0]}")" && pwd)
    require_cmake_options WITH_STORE WITH_TE WITH_CONDUCTOR
    if cmake_option_enabled USE_CUDA; then
        targets+=(_engram_cuda)
    fi
    if [ "$INCLUDE_STORE_RS" = "1" ]; then
        source "$scripts_dir/build_store_rs_wheel.sh"
        check_store_rs_config
        targets+=(build_store_rs)
    fi
    if [ "$INCLUDE_STORE_P2P" = "1" ]; then
        source "$scripts_dir/build_store_p2p_wheel.sh"
        check_store_p2p_config
        targets+=(build_store_p2p)
    fi
    cmake --build "$build_dir" --target "${targets[@]}" \
        --parallel "${BUILD_JOBS:-$(getconf _NPROCESSORS_ONLN 2>/dev/null || echo 1)}"
}

prepare_store_backends() {
    local build_dir="$1" staging="$2" package_dir="$3"
    if [ "$INCLUDE_STORE_RS" = "1" ]; then
        prepare_store_rs "$build_dir" "${STORE_RS_PYTHON_PREFIX:-$staging/rs}" "$package_dir"
    fi
    if [ "$INCLUDE_STORE_P2P" = "1" ]; then
        prepare_store_p2p "$build_dir" "$staging/p2p" "$package_dir"
    fi
}

cleanup_native_staging() {
    local package_dir="$BUILD_ROOT/mooncake-wheel/mooncake"
    if [ -n "${STORE_WHEEL_TEMP:-}" ]; then
        rm -rf "$STORE_WHEEL_TEMP"
    fi
    if [ "${INCLUDE_STORE_RS:-0}" = "1" ]; then
        rm -f "$package_dir"/_store_rs.*.so \
            "$package_dir"/libmooncake_{classic,tent}_shim.so \
            "$package_dir"/mooncake-store-rs-{client,admin,bench}
    fi
    if [ "${INCLUDE_STORE_P2P:-0}" = "1" ]; then
        rm -f "$package_dir"/_store_p2p.*.so "$package_dir"/libmooncake_store_p2p.so \
            "$package_dir"/mooncake_p2p_{master,client}
    fi
    rm -rf "$CONDUCTOR_SMOKE_DIR"
}

# Sourcing exposes the helpers above without starting a wheel build.
if [ "${BASH_SOURCE[0]}" != "$0" ]; then
    return 0
fi

set -e  # Exit immediately if a command exits with a non-zero status
set -x

INCLUDE_STORE_RS="${INCLUDE_STORE_RS:-0}"
INCLUDE_STORE_P2P="${INCLUDE_STORE_P2P:-0}"
# Preserve the ordinary builder's python default and the wrappers' python3 default.
python_cmd=python
if [ "$INCLUDE_STORE_RS" = "1" ] || [ "$INCLUDE_STORE_P2P" = "1" ]; then
    python_cmd=python3
fi
PYTHON_VERSION=${PYTHON_VERSION:-${1:-$("$python_cmd" -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')}}
OUTPUT_DIR=${OUTPUT_DIR:-${2:-dist}}
# CMake build directory (default: build). EP and PG device extensions share
# the existing staging directory and are selected from the CMake cache below.
BUILD_DIR="${BUILD_DIR:-build}"
BUILD_DIR_ABS="$(cd "$BUILD_DIR" && pwd)"
BUILD_ROOT="$(pwd)"
CMAKE_CACHE="${BUILD_DIR_ABS}/CMakeCache.txt"

if [ "$INCLUDE_STORE_RS" = "1" ] || [ "$INCLUDE_STORE_P2P" = "1" ]; then
    # Keep the RS checkout restriction and never clean a combined build outside it.
    native_dir=$(cd -P -- "$BUILD_DIR" && pwd -P)
    if [[ "$native_dir" != "$(pwd -P)/"* ]] &&
       [[ "$INCLUDE_STORE_RS" == 1 || "$FREE_BUILD_DIR" == 1 || ( "$CI" == true && "$FREE_BUILD_DIR" != 0 ) ]]; then
        echo "Error: BUILD_DIR must be inside the Mooncake checkout: $native_dir" >&2
        exit 1
    fi
    if [[ "$INCLUDE_STORE_RS" == 1 && -n "${STORE_RS_PYTHON_PREFIX:-}" ]]; then
        prefix=$(realpath -m -- "$STORE_RS_PYTHON_PREFIX")
        if [[ "$prefix" == "$native_dir" || "$prefix" == "$native_dir/"* ]]; then
            echo "Preserving BUILD_DIR because it contains STORE_RS_PYTHON_PREFIX"
            FREE_BUILD_DIR=0
        fi
    fi
    build_store_backends "$native_dir"
fi

# Release wheels expose mooncake.conductor in every supported variant. Fail
# before touching staging files if the native API was not built.
if ! compgen -G "${BUILD_DIR}/mooncake-integration/_conductor.*.so" >/dev/null; then
    echo "Error: missing _conductor extension; configure with -DWITH_CONDUCTOR=ON and build it" >&2
    exit 1
fi
if [ ! -f "$CMAKE_CACHE" ]; then
    echo "Error: CMake cache not found at ${CMAKE_CACHE}; configure the build before packaging"
    exit 1
fi

if ! grep -q '^WITH_EP:' "$CMAKE_CACHE"; then
    echo "Error: WITH_EP is missing from ${CMAKE_CACHE}; configure with the current CMake files"
    exit 1
fi
WITH_EP_BUILD=0
if cmake_option_enabled WITH_EP; then WITH_EP_BUILD=1; fi
USE_XPU_BUILD=0
if cmake_option_enabled USE_XPU; then USE_XPU_BUILD=1; fi
if grep -q '^WITH_PG:' "$CMAKE_CACHE"; then
    WITH_PG_BUILD=0
    if cmake_option_enabled WITH_PG; then WITH_PG_BUILD=1; fi
else
    # Before WITH_PG existed, non-XPU WITH_EP builds always included PG.
    WITH_PG_BUILD="$WITH_EP_BUILD"
    if [ "$USE_XPU_BUILD" = "1" ]; then WITH_PG_BUILD=0; fi
fi

DEVICE_STAGING_DIR="${BUILD_DIR_ABS}/ep_pg_staging"
PG_JIT_STAGING_DIR="${DEVICE_STAGING_DIR}/_pg_jit"
DEVICE_LIBRARY_BASENAMES=()
if [ "$WITH_EP_BUILD" = "1" ] && [ "$USE_XPU_BUILD" != "1" ]; then
    DEVICE_LIBRARY_BASENAMES+=(libmooncake_ep_device.so)
fi
if [ "$WITH_PG_BUILD" = "1" ]; then
    DEVICE_LIBRARY_BASENAMES+=(libmooncake_pg_device.so)
fi

echo "Building wheel for Python ${PYTHON_VERSION} with output directory ${OUTPUT_DIR}"
echo "CMake components: WITH_EP=${WITH_EP_BUILD}, WITH_PG=${WITH_PG_BUILD}"

# Ensure LD_LIBRARY_PATH includes /usr/local/lib
export LD_LIBRARY_PATH=$LD_LIBRARY_PATH:${BUILD_DIR_ABS}/mooncake-common:${BUILD_DIR_ABS}/mooncake-common/etcd:${BUILD_DIR_ABS}/mooncake-common/k8s-lease:${DEVICE_STAGING_DIR}:/usr/local/lib

echo "Cleaning wheel-build directory"
rm -rf mooncake-wheel/mooncake_transfer_engine*
rm -rf mooncake-wheel/build/
rm -rf mooncake-wheel/tent
rm -f mooncake-wheel/mooncake/*.so
rm -rf mooncake-wheel/mooncake/_pg_jit

if [ "$WITH_PG_BUILD" = "1" ] && [ -d "$PG_JIT_STAGING_DIR" ]; then
    cp -R "$PG_JIT_STAGING_DIR" mooncake-wheel/mooncake/
fi

echo "Creating directory structure..."

# Copy shared allocator helper used by both CUDA and Ascend pluggable allocators.
cp mooncake-integration/fabric_allocator_utils.py mooncake-wheel/mooncake/fabric_allocator_utils.py

# Copy engine.so to mooncake directory (will be imported by transfer module)
cp ${BUILD_DIR}/mooncake-integration/engine.*.so mooncake-wheel/mooncake/engine.so

# Copy the host-only PG core to mooncake directory only for a PG build.
if [ "$WITH_PG_BUILD" = "1" ] && [ -f "${BUILD_DIR}/mooncake-pg/src/libmooncake_pg.so" ]; then
    echo "Copying libmooncake_pg.so..."
    cp "${BUILD_DIR}/mooncake-pg/src/libmooncake_pg.so" mooncake-wheel/mooncake/libmooncake_pg.so
fi

# Copy the native EP host binding to mooncake directory before auditwheel.
# CUDA EP device libraries remain in EP staging and are injected after auditwheel.
EP_HOST_SO=""
if [ "$WITH_EP_BUILD" = "1" ]; then
    EP_HOST_SO=$(compgen -G "${BUILD_DIR}/mooncake-ep/src/_ep.*.so" | head -1 || true)
fi
if [ -n "$EP_HOST_SO" ]; then
    echo "Copying native EP host extension..."
    cp "$EP_HOST_SO" mooncake-wheel/mooncake/
fi

# Copy the shared segment wrapper, which builds on engine.so
cp mooncake-integration/shared_segment.py mooncake-wheel/mooncake/shared_segment.py

# Copy libasio.so to mooncake directory (runtime dependency of engine.so)
cp ${BUILD_DIR}/mooncake-common/libasio.so mooncake-wheel/mooncake/libasio.so

# Copy the private centralized Store extension to the mooncake package.
if compgen -G "${BUILD_DIR}/mooncake-integration/_store.*.so" >/dev/null; then
    echo "Copying _store extension..."
    cp ${BUILD_DIR}/mooncake-integration/_store.*.so mooncake-wheel/mooncake/
    echo "Copying master binary..."
    # Copy master binary
    cp ${BUILD_DIR}/mooncake-store/src/mooncake_master mooncake-wheel/mooncake/
    # Copy client binary
    cp ${BUILD_DIR}/mooncake-store/src/mooncake_client mooncake-wheel/mooncake/
    # Stage the canonical async Store client for the legacy wheel builder.
    cp python/mooncake/async_store.py mooncake-wheel/mooncake/async_store.py
elif [ "$INCLUDE_STORE_RS" = "1" ] || [ "$INCLUDE_STORE_P2P" = "1" ]; then
    echo "Error: combined wheels require the centralized _store extension" >&2
    exit 1
else
    echo "Skipping _store extension (not built - likely WITH_STORE is set to OFF)"
fi

# Copy _conductor.so to mooncake directory (client API for mooncake.conductor)
if compgen -G "${BUILD_DIR}/mooncake-integration/_conductor.*.so" >/dev/null; then
    echo "Copying _conductor.so..."
    cp ${BUILD_DIR}/mooncake-integration/_conductor.*.so mooncake-wheel/mooncake/
    CONDUCTOR_CLIENT_LD_LIBRARY_PATH=$(intel_runtime_library_path ${BUILD_DIR}/mooncake-integration/_conductor.*.so)
else
    echo "Error: required _conductor extension disappeared during staging" >&2
    exit 1
fi

# Copy libmooncake_store.so to mooncake directory (only when BUILD_SHARED_LIBS is set)
if [ -f ${BUILD_DIR}/mooncake-store/src/libmooncake_store.so ]; then
    echo "Copying libmooncake_store.so..."
    cp ${BUILD_DIR}/mooncake-store/src/libmooncake_store.so mooncake-wheel/mooncake/libmooncake_store.so
fi

# Copy libmooncake_common.so to mooncake directory (only when BUILD_SHARED_LIBS is set)
if [ -f ${BUILD_DIR}/mooncake-common/src/libmooncake_common.so ]; then
    echo "Copying libmooncake_common.so..."
    cp ${BUILD_DIR}/mooncake-common/src/libmooncake_common.so mooncake-wheel/mooncake/libmooncake_common.so
fi

# Copy libtransfer_engine.so to mooncake directory (only when USE_ETCD is set)
if [ -f ${BUILD_DIR}/mooncake-common/etcd/libetcd_wrapper.so ]; then
    echo "Copying libetcd_wrapper.so..."
    cp ${BUILD_DIR}/mooncake-common/etcd/libetcd_wrapper.so mooncake-wheel/mooncake/libetcd_wrapper.so
fi

# Copy libk8s_lease_wrapper.so to mooncake directory (only when STORE_USE_K8S_LEASE is set)
if [ -f ${BUILD_DIR}/mooncake-common/k8s-lease/libk8s_lease_wrapper.so ]; then
    echo "Copying libk8s_lease_wrapper.so..."
    cp ${BUILD_DIR}/mooncake-common/k8s-lease/libk8s_lease_wrapper.so mooncake-wheel/mooncake/libk8s_lease_wrapper.so
fi

# Copy libtransfer_engine.so to mooncake directory (only when BUILD_SHARED_LIBS is set)
if [ -f ${BUILD_DIR}/mooncake-transfer-engine/src/libtransfer_engine.so ]; then
    echo "Copying libtransfer_engine.so..."
    cp ${BUILD_DIR}/mooncake-transfer-engine/src/libtransfer_engine.so mooncake-wheel/mooncake/libtransfer_engine.so
fi

# Copy TENT artifacts when the TENT transport was built (USE_TENT=ON, the
# Ascend NPU wheel, or memfabric). libtent_shared.so is the TENT C API, and
# libtent_metrics.so is the process-wide metrics singleton the TENT modules
# link against. With USE_TENT the Python extension must exist as well; the
# wheel installs it as mooncake.tent and re-exports it from the staged
# top-level tent package.
TENT_LIB_DIR="${BUILD_DIR}/mooncake-transfer-engine/tent/src"
if [ -f "${TENT_LIB_DIR}/libtent_shared.so" ]; then
    TENT_METRICS_SO="${TENT_LIB_DIR}/metrics/libtent_metrics.so"
    if [ ! -f "${TENT_METRICS_SO}" ]; then
        echo "Error: TENT was built without libtent_metrics.so"
        exit 1
    fi
    echo "Copying TENT libraries..."
    cp "${TENT_LIB_DIR}/libtent_shared.so" mooncake-wheel/mooncake/
    cp "${TENT_METRICS_SO}" mooncake-wheel/mooncake/
    TENT_BUILD=1
fi

TENT_PYTHON_SOS=$(compgen -G "${TENT_LIB_DIR}/python/tent.cpython-*.so" || true)
if [ -z "${TENT_PYTHON_SOS}" ] && [ "${USE_TENT:-false}" = "true" ]; then
    echo "Error: USE_TENT is enabled but the build produced no TENT Python extension; initialize the pybind11 submodule and rebuild"
    exit 1
fi
if [ -n "${TENT_PYTHON_SOS}" ]; then
    if [ "$(printf '%s\n' "${TENT_PYTHON_SOS}" | wc -l)" -ne 1 ]; then
        echo "Error: expected one TENT Python extension, found:"
        echo "${TENT_PYTHON_SOS}"
        exit 1
    fi
    echo "Copying TENT Python extension..."
    cp "${TENT_PYTHON_SOS}" mooncake-wheel/mooncake/
    mkdir -p mooncake-wheel/tent
    cp python/tent_wheel/__init__.py mooncake-wheel/tent/__init__.py
    TENT_BUILD=1
fi

# Copy ascend_transport.so to mooncake directory (only when USE_ASCEND_DIRECT or USE_ASCEND is set)
if [ -f ${BUILD_DIR}/mooncake-transfer-engine/src/transport/ascend_transport/ascend_transport.so ]; then
    echo "Copying ascend_transport.so..."
    cp ${BUILD_DIR}/mooncake-transfer-engine/src/transport/ascend_transport/ascend_transport.so mooncake-wheel/mooncake/ascend_transport.so
fi

# Copy ascend_allocator.so (classic store allocator, ContextManager and the
# shared bound-runner registry). TENT links the same library.
if [ -f ${BUILD_DIR}/mooncake-transfer-engine/allocator/ascend_allocator/ascend_allocator.so ]; then
    echo "Copying ascend_allocator.so..."
    cp ${BUILD_DIR}/mooncake-transfer-engine/allocator/ascend_allocator/ascend_allocator.so mooncake-wheel/mooncake/ascend_allocator.so
fi

# Copy nvlink-allocator.so to mooncake directory (only if it exists - CUDA builds only)
if [ -f ${BUILD_DIR}/mooncake-transfer-engine/nvlink-allocator/nvlink_allocator.so ] \
   || [ -f /usr/lib/libaccl_barex.so ] \
   || [ -f /usr/lib64/libaccl_barex.so ]; then
    if [ -f ${BUILD_DIR}/mooncake-transfer-engine/nvlink-allocator/nvlink_allocator.so ]; then
     echo "Copying CUDA nvlink_allocator.so..."
     cp ${BUILD_DIR}/mooncake-transfer-engine/nvlink-allocator/nvlink_allocator.so mooncake-wheel/mooncake/nvlink_allocator.so
    fi
    echo "Copying allocator libraries..."
    # Copy allocator.py
    cp mooncake-integration/allocator.py mooncake-wheel/mooncake/allocator.py
else
    echo "Skipping nvlink_allocator.so (not built - likely ARM64 or non-CUDA build)"
fi

# Copy ubshmem_fabric_allocator.so to mooncake directory (only if it exists - NPU builds only)
if [ -f ${BUILD_DIR}/mooncake-transfer-engine/ubshmem-allocator/ubshmem_fabric_allocator.so ]; then
    echo "Copying NPU ubshmem_fabric_allocator.so..."
    cp ${BUILD_DIR}/mooncake-transfer-engine/ubshmem-allocator/ubshmem_fabric_allocator.so mooncake-wheel/mooncake/ubshmem_fabric_allocator.so
    echo "Copying NPU allocator libraries..."
    # Copy allocator_ascend_npu.py
    cp mooncake-integration/allocator_ascend_npu.py mooncake-wheel/mooncake/allocator_ascend_npu.py
else
    echo "Skipping ubshmem_fabric_allocator.so (not built - likely CUDA or non-NPU build)"
fi

echo "Copying transfer_engine_bench..."
# Copy transfer_engine_bench
cp ${BUILD_DIR}/mooncake-transfer-engine/example/transfer_engine_bench mooncake-wheel/mooncake/

# EP/PG extensions are built during the CMake build according to the cached
# component options. Host extensions are repaired by auditwheel; device
# libraries remain in post-repair staging so patchelf never touches CUDA fatbins.
# Use an absolute path: the script later `cd`s into mooncake-wheel/ and a
# relative path would silently point to the wrong location.
# Preserve the Conductor server and its build-local runtime dependency before
# CI deletes build/. These files are only for the E2E server, not wheel contents.
STORE_WHEEL_TEMP=""
CONDUCTOR_SMOKE_DIR=$(mktemp -d)
trap cleanup_native_staging EXIT
cp "${BUILD_DIR_ABS}/mooncake-conductor/mooncake_conductor" "$CONDUCTOR_SMOKE_DIR/"
cp "${BUILD_DIR_ABS}/mooncake-common/libasio.so" "$CONDUCTOR_SMOKE_DIR/"
# Kernel header tree the CUDA EP JIT compiles against at runtime.
CUDA_EP_JIT_DIR="${BUILD_DIR_ABS}/mooncake_ep_jit"

echo "Building wheel package..."
# Stage migrated root Python modules and the legacy Reshard package for the
# combined-wheel builder. Each tracked source remains in its authoritative tree.
MIGRATED_PYTHON_SOURCE_DIR="python/mooncake"
MIGRATED_PYTHON_STAGING_DIR="$(pwd)/mooncake-wheel/mooncake"
STORE_FACADE_SOURCE_DIR="python/mooncake/store"
STORE_FACADE_STAGING_DIR="${MIGRATED_PYTHON_STAGING_DIR}/store"
COMPRESSION_SOURCE_DIR="python/mooncake/compression"
COMPRESSION_STAGING_DIR="${MIGRATED_PYTHON_STAGING_DIR}/compression"
MIGRATED_PYTHON_INIT_BACKUP=""
MIGRATED_PYTHON_MODULES=(
    __init__.py
    py.typed
    engine.pyi
    engram.py
    structured_object_store.py
    _structured_backend.py
    _structured_ranges.py
    _tensor_destination.py
    _fast_copy.c
    http_metadata_server.py
    _launcher.py
    cli.py
    cli_bench.py
    cli_client.py
    conductor.py
    transfer_engine_topology_dump.py
    buffer_pool.py
    mooncake_config.py
    ep.py
    mooncake_ep_buffer.py
    mooncake_ep_tcpstore.py
    mooncake_elastic_buffer.py
    _administration.py
    mooncake_ssd_register.py
    mooncake_ssd_unregister.py
    spdk_tgt_create.py
)
RESHARD_SOURCE_DIR="mooncake-reshard/python/mooncake/reshard"
RESHARD_STAGING_DIR="$(pwd)/mooncake-wheel/mooncake/reshard"
PG_MODULE_SOURCE="${BUILD_ROOT}/mooncake-wheel/mooncake/pg.py"
PG_MODULE_BACKUP=""
cleanup_migrated_python_staging() {
    for module in "${MIGRATED_PYTHON_MODULES[@]}"; do
        if [ "${module}" = "__init__.py" ]; then
            continue
        fi
        rm -f "${MIGRATED_PYTHON_STAGING_DIR}/${module}"
    done
    if [ -n "${MIGRATED_PYTHON_INIT_BACKUP}" ]; then
        cp "${MIGRATED_PYTHON_INIT_BACKUP}" "${MIGRATED_PYTHON_STAGING_DIR}/__init__.py"
        rm -f "${MIGRATED_PYTHON_INIT_BACKUP}"
        MIGRATED_PYTHON_INIT_BACKUP=""
    fi
    if [ -n "${PG_MODULE_BACKUP}" ] && [ -f "${PG_MODULE_BACKUP}" ]; then
        mv "${PG_MODULE_BACKUP}" "${PG_MODULE_SOURCE}"
        PG_MODULE_BACKUP=""
    fi
    rm -rf "${STORE_FACADE_STAGING_DIR}"
    rm -rf "${COMPRESSION_STAGING_DIR}"
    rm -rf "${RESHARD_STAGING_DIR}"
    rm -rf "${MIGRATED_PYTHON_STAGING_DIR}/_engram"
    rm -f "${MIGRATED_PYTHON_STAGING_DIR}"/_engram_cuda.*.so
}
trap 'cleanup_migrated_python_staging; cleanup_native_staging' EXIT
cleanup_migrated_python_staging
if [ "$WITH_PG_BUILD" != "1" ] && [ -f "$PG_MODULE_SOURCE" ]; then
    PG_MODULE_BACKUP=$(mktemp)
    mv "$PG_MODULE_SOURCE" "$PG_MODULE_BACKUP"
fi
MIGRATED_PYTHON_INIT_BACKUP=$(mktemp)
cp "${MIGRATED_PYTHON_STAGING_DIR}/__init__.py" "${MIGRATED_PYTHON_INIT_BACKUP}"
for module in "${MIGRATED_PYTHON_MODULES[@]}"; do
    cp "${MIGRATED_PYTHON_SOURCE_DIR}/${module}" \
       "${MIGRATED_PYTHON_STAGING_DIR}/${module}"
done
cp -R "${STORE_FACADE_SOURCE_DIR}" "${STORE_FACADE_STAGING_DIR}"
cp -R "${COMPRESSION_SOURCE_DIR}" "${COMPRESSION_STAGING_DIR}"
cp -R "${RESHARD_SOURCE_DIR}" "${RESHARD_STAGING_DIR}"
if [ "$INCLUDE_STORE_RS" = "1" ] || [ "$INCLUDE_STORE_P2P" = "1" ]; then
    STORE_WHEEL_TEMP=$(mktemp -d "${TMPDIR:-/tmp}/mooncake-store-wheel.XXXXXX")
    prepare_store_backends "$BUILD_DIR_ABS" "$STORE_WHEEL_TEMP" "$MIGRATED_PYTHON_STAGING_DIR"
    # Validate the actual runtime copies selected by the ordinary wheel builder.
    if [[ "$INCLUDE_STORE_RS" == 1 || -f "$MIGRATED_PYTHON_STAGING_DIR/libmooncake_store_p2p.so" ]] &&
       [[ ! -f "$MIGRATED_PYTHON_STAGING_DIR/libtransfer_engine.so" ]]; then
        echo "Error: missing libtransfer_engine.so; configure with -DBUILD_SHARED_LIBS=ON" >&2
        exit 1
    fi
    if [[ "$INCLUDE_STORE_RS" == 1 && ! -f "$MIGRATED_PYTHON_STAGING_DIR/libtent_shared.so" ]]; then
        echo "Error: Store-RS requires libtent_shared.so" >&2
        exit 1
    fi
    if [[ -f "$MIGRATED_PYTHON_STAGING_DIR/libmooncake_store_p2p.so" &&
          ! -f "$MIGRATED_PYTHON_STAGING_DIR/libmooncake_common.so" ]]; then
        echo "Error: the shared P2P Store requires libmooncake_common.so" >&2
        exit 1
    fi
    if [[ "$INCLUDE_STORE_P2P" == 1 ]] && cmake_option_enabled STORE_USE_ETCD &&
       [[ ! -f "$MIGRATED_PYTHON_STAGING_DIR/libetcd_wrapper.so" ]]; then
        echo "Error: missing libetcd_wrapper.so for STORE_USE_ETCD" >&2
        exit 1
    fi
fi
stage_engram_backend "$BUILD_ROOT" "$BUILD_DIR_ABS" "$MIGRATED_PYTHON_STAGING_DIR"

# CI only: remove build/ to free disk before python -m build.
# FREE_BUILD_DIR=1 enables local cleanup; 0 preserves build dependencies and tests.
# If EP/PG .so files were staged inside the build directory, preserve them in a
# temporary location so they survive the cleanup.
cleanup_build_directory

# Release builds still compile with -g (ENABLE_DEBUG_SYMBOLS defaults to ON),
# and DWARF made up most of each wheel, pushing the CUDA wheels past the
# 100 MiB per-file upload limit of PyPI/TestPyPI. The CI wheel profiles pass
# -DENABLE_DEBUG_SYMBOLS=OFF, so this strip is the safety net for callers that
# still build with -g. It runs before auditwheel: patchelf has to run after
# strip, never before. --strip-debug keeps .symtab, so stack traces still
# resolve function names. The CUDA device libraries injected after repair are
# not touched.
#
# Strip by default in CI only: local developer builds keep the line tables
# ENABLE_DEBUG_SYMBOLS=ON compiled in. KEEP_DEBUG_SYMBOLS=1 opts out
# everywhere (including the NPU --strip-unneeded pass); STRIP overrides the
# tool for cross/container toolchains.
WHEEL_PACKAGE_DIR="$(pwd)/mooncake-wheel/mooncake"
if [ "${KEEP_DEBUG_SYMBOLS:-0}" != "1" ] && [ "${CI:-false}" = "true" ]; then
    STRIP="${STRIP:-strip}"
    if ! command -v "$STRIP" >/dev/null 2>&1; then
        echo "Error: '$STRIP' not found; install binutils or set STRIP to the target strip tool"
        exit 1
    fi
    if [ "$NPU_BUILD" = "1" ]; then
        echo "Stripping staged shared libraries to reduce wheel size (set KEEP_DEBUG_SYMBOLS=1 to keep them)..."
        find "$WHEEL_PACKAGE_DIR" -type f -name "*.so" -exec "$STRIP" --strip-unneeded {} +
    else
        if ! command -v file >/dev/null 2>&1; then
            echo "Error: 'file' not found; it is needed to detect staged ELF files"
            exit 1
        fi
        echo "Stripping debug info from staged ELF files (set KEEP_DEBUG_SYMBOLS=1 to keep it)..."
        find "$WHEEL_PACKAGE_DIR" -type f \( -name '*.so*' -o -perm -111 \) \
            -exec sh -c 'file "$1" | grep -q ELF' _ {} \; \
            -exec "$STRIP" --strip-debug {} +
    fi
else
    echo "Keeping debug symbols in staged files (KEEP_DEBUG_SYMBOLS=${KEEP_DEBUG_SYMBOLS:-0}, CI=${CI:-false})"
fi

# Make the post-repair device library discoverable while auditwheel resolves
# the host extension.  It is explicitly excluded below and injected later.
export LD_LIBRARY_PATH="${DEVICE_STAGING_DIR}:${DEVICE_STAGING_TEMP}:${LD_LIBRARY_PATH}"

# Build the wheel package
cd mooncake-wheel

# Materialize a local copy of the root README.md so that
# `readme = "README.md"` resolves inside this directory. Modern
# setuptools rejects `../`-traversal in the readme path. The file is
# removed by the EXIT trap below.
cp ../README.md README.md

WHEEL_DIR="$(pwd)"
cleanup_wheel_metadata_state() {
    [[ -f "${WHEEL_DIR}/pyproject.toml.backup" ]] && mv "${WHEEL_DIR}/pyproject.toml.backup" "${WHEEL_DIR}/pyproject.toml"
    rm -f "${WHEEL_DIR}/README.md"
    rm -rf "${WHEEL_DIR}/tent"
    cleanup_migrated_python_staging
    cleanup_native_staging
}
trap cleanup_wheel_metadata_state EXIT

BUILD_VARIANTS="NON_CUDA_BUILD CU13_BUILD NPU_BUILD MEMFABRIC_BUILD MUSA_BUILD HIP_BUILD XPU_BUILD"
BUILD_VARIANT_COUNT=0
for build_variant in $BUILD_VARIANTS; do
    if [ "${!build_variant}" = "1" ]; then
        BUILD_VARIANT_COUNT=$((BUILD_VARIANT_COUNT + 1))
    fi
done
if [ "$BUILD_VARIANT_COUNT" -gt 1 ]; then
    echo "Error: only one of $BUILD_VARIANTS can be set"
    exit 1
fi

# If a previous run was interrupted before the trailing restore (line ~481),
# pyproject.toml is left in a renamed state and pyproject.toml.backup holds the
# pristine original. Restore it first so the variant rename below always starts
# from the clean file and the backup is never overwritten with modified content.
if [ -f pyproject.toml.backup ]; then
    echo "Restoring pyproject.toml from leftover backup of a previous run"
    mv pyproject.toml.backup pyproject.toml
fi

# Handle package name modification for release build variants
if [ "$NON_CUDA_BUILD" = "1" ]; then
    echo "Modifying package name for non-CUDA build"
    # Backup original pyproject.toml
    cp pyproject.toml pyproject.toml.backup
    # Replace package name and description
    sed -i 's/name = "mooncake-transfer-engine"/name = "mooncake-transfer-engine-non-cuda"/' pyproject.toml
    sed -i 's/^description = "\(.*\)"$/description = "\1 (Non-CUDA version)"/' pyproject.toml
    sed -i 's/^keywords = \[\(.*\)\]$/keywords = [\1, "non-cuda"]/' pyproject.toml
    sed -i 's|"Environment :: GPU :: NVIDIA CUDA", ||' pyproject.toml
    echo "Package name modified to: mooncake-transfer-engine-non-cuda"
elif [ "$CU13_BUILD" = "1" ]; then
    echo "Modifying package name for CU13 build"
    # Backup original pyproject.toml
    cp pyproject.toml pyproject.toml.backup
    # Replace package name and description
    sed -i 's/name = "mooncake-transfer-engine"/name = "mooncake-transfer-engine-cuda13"/' pyproject.toml
    sed -i 's/^description = "\(.*\)"$/description = "\1 (CUDA 13 version)"/' pyproject.toml
    sed -i 's/^keywords = \[\(.*\)\]$/keywords = [\1, "cuda13"]/' pyproject.toml
    echo "Package name modified to: mooncake-transfer-engine-cuda13"
elif [ "$NPU_BUILD" = "1" ]; then
    echo "Modifying package name for Ascend NPU build"
    # Backup original pyproject.toml
    cp pyproject.toml pyproject.toml.backup
    # Replace package name and description
    sed -i 's/name = "mooncake-transfer-engine"/name = "mooncake-transfer-engine-npu"/' pyproject.toml
    sed -i 's/^description = "\(.*\)"$/description = "\1 (Ascend NPU version)"/' pyproject.toml
    sed -i 's/^keywords = \[\(.*\)\]$/keywords = [\1, "ascend", "npu"]/' pyproject.toml
    sed -i 's/^requires-python = ">=3.10"$/requires-python = ">=3.9"/' pyproject.toml
    sed -i 's|"Environment :: GPU :: NVIDIA CUDA"|"Environment :: GPU"|' pyproject.toml
    sed -i 's|"Programming Language :: Python :: 3.10"|"Programming Language :: Python :: 3.9", "Programming Language :: Python :: 3.10"|' pyproject.toml
    echo "Package name modified to: mooncake-transfer-engine-npu"
elif [ "${MEMFABRIC_BUILD:-0}" = "1" ]; then
    echo "Modifying package name for memfabric build"
    # Backup original pyproject.toml
    cp pyproject.toml pyproject.toml.backup
    # Replace package name and description
    sed -i 's/name = "mooncake-transfer-engine"/name = "mooncake-transfer-engine-memfabric"/' pyproject.toml
    sed -i 's/^description = "\(.*\)"$/description = "\1 (memfabric version)"/' pyproject.toml
    sed -i 's/^keywords = \[\(.*\)\]$/keywords = [\1, "memfabric"]/' pyproject.toml
    sed -i 's/^requires-python = ">=3.10"$/requires-python = ">=3.9"/' pyproject.toml
    sed -i 's|"Environment :: GPU :: NVIDIA CUDA"|"Environment :: GPU"|' pyproject.toml
    sed -i 's|"Programming Language :: Python :: 3.10"|"Programming Language :: Python :: 3.9", "Programming Language :: Python :: 3.10"|' pyproject.toml
    echo "Package name modified to: mooncake-transfer-engine-memfabric"
elif [ "$MUSA_BUILD" = "1" ]; then
    echo "Modifying package name for MUSA build"
    # Backup original pyproject.toml
    cp pyproject.toml pyproject.toml.backup
    # Replace package name and description
    sed -i 's/name = "mooncake-transfer-engine"/name = "mooncake-transfer-engine-musa"/' pyproject.toml
    sed -i 's/^description = "\(.*\)"$/description = "\1 (MUSA version)"/' pyproject.toml
    sed -i 's/^keywords = \[\(.*\)\]$/keywords = [\1, "musa", "moore-threads"]/' pyproject.toml
    sed -i 's/^requires-python = ">=3.10"$/requires-python = ">=3.9"/' pyproject.toml
    sed -i 's|"Environment :: GPU :: NVIDIA CUDA"|"Environment :: GPU"|' pyproject.toml
    sed -i 's|"Programming Language :: Python :: 3.10"|"Programming Language :: Python :: 3.9", "Programming Language :: Python :: 3.10"|' pyproject.toml
    echo "Package name modified to: mooncake-transfer-engine-musa"
elif [ "$HIP_BUILD" = "1" ]; then
    echo "Modifying package name for AMD ROCm/HIP build"
    # Backup original pyproject.toml
    cp pyproject.toml pyproject.toml.backup
    # Replace package name and description
    sed -i 's/name = "mooncake-transfer-engine"/name = "mooncake-transfer-engine-rocm"/' pyproject.toml
    sed -i 's/^description = "\(.*\)"$/description = "\1 (AMD ROCm version)"/' pyproject.toml
    sed -i 's/^keywords = \[\(.*\)\]$/keywords = [\1, "rocm", "amd", "hip"]/' pyproject.toml
    sed -i 's|"Environment :: GPU :: NVIDIA CUDA"|"Environment :: GPU"|' pyproject.toml
    echo "Package name modified to: mooncake-transfer-engine-rocm"
elif [ "$XPU_BUILD" = "1" ]; then
    echo "Modifying package name for Intel XPU build"
    cp pyproject.toml pyproject.toml.backup
    sed -i 's/name = "mooncake-transfer-engine"/name = "mooncake-transfer-engine-xpu"/' pyproject.toml
    sed -i 's/^description = "\(.*\)"$/description = "\1 (Intel XPU version)"/' pyproject.toml
    sed -i 's/^keywords = \[\(.*\)\]$/keywords = [\1, "intel", "xpu", "sycl"]/' pyproject.toml
    sed -i 's|"Environment :: GPU :: NVIDIA CUDA"|"Environment :: GPU"|' pyproject.toml
    echo "Package name modified to: mooncake-transfer-engine-xpu"
else
    echo "Using standard package name: mooncake-transfer-engine"
fi

if [ "$INCLUDE_STORE_RS" = "1" ] || [ "$INCLUDE_STORE_P2P" = "1" ]; then
    if [ ! -f pyproject.toml.backup ]; then
        cp pyproject.toml pyproject.toml.backup
    fi
    if [ "$INCLUDE_STORE_RS" = "1" ]; then
        add_store_rs_metadata
    fi
    if [ "$INCLUDE_STORE_P2P" = "1" ]; then
        add_store_p2p_metadata
    fi
fi

echo "Cleaning up previous build artifacts..."
rm -rf ${OUTPUT_DIR}/
mkdir -p ${OUTPUT_DIR}

echo "Installing required build packages"
# patchelf is installed from PyPI alongside auditwheel: auditwheel >= 6.8
# requires patchelf >= 0.14.5, but the distro package on Ubuntu 22.04 (and the
# rocm/musa CI images built on it) is 0.14.3, which makes `auditwheel repair`
# abort. The PyPI wheel lands ahead of /usr/bin on PATH and works everywhere
# the Python toolchain does.
if [ "${SKIP_WHEEL_BUILD_DEPS:-0}" = "1" ]; then
    echo "Using preinstalled wheel build packages"
elif [ "$NPU_BUILD" = "1" ]; then
    PYTHON_CMD="python${PYTHON_VERSION}"
    if ! command -v "$PYTHON_CMD" &>/dev/null; then
        echo "Error: $PYTHON_CMD not found for NPU wheel build"
        exit 1
    fi
    max_attempts=3
    attempt=1
    while [ $attempt -le $max_attempts ]; do
        if "$PYTHON_CMD" -m pip install --upgrade pip build setuptools wheel auditwheel patchelf numpy; then
            break
        fi
        echo "pip install attempt $attempt/$max_attempts failed, retrying in 5s..."
        sleep 5
        attempt=$((attempt + 1))
    done
    if [ $attempt -gt $max_attempts ]; then
        echo "Error: pip install failed after $max_attempts attempts"
        exit 1
    fi
elif command -v pip &>/dev/null; then
    python${PYTHON_VERSION} -m pip install --upgrade pip build setuptools wheel auditwheel patchelf
elif command -v uv &>/dev/null; then
    uv pip install --upgrade pip
    uv pip install build setuptools wheel auditwheel patchelf
else
    echo "Error: Neither python${PYTHON_VERSION}, pip nor uv found"
    exit 1
fi

# Keep the existing NPU repair layout. Other builds must retain their build-time
# RPATH until auditwheel resolves external dependencies, including Conda's
# libyaml-cpp.so.0.7 in the manylinux CUDA images. Replacing it with only $ORIGIN
# makes those libraries undiscoverable. Strip debug info without changing RPATH.
# Run after installing patchelf above so the supported version is used.
if [ "$NPU_BUILD" = "1" ]; then
    echo "Pre-setting RPATH=\$ORIGIN on NPU ELF files..."
    find "$WHEEL_PACKAGE_DIR" -type f -exec sh -c 'file "$1" | grep -q ELF' _ {} \; -print0 | xargs -0 patchelf --force-rpath --set-rpath '$ORIGIN'
elif [ "${MEMFABRIC_BUILD:-0}" = "1" ] || [ "${TENT_BUILD:-0}" = "1" ]; then
    # Prioritize the package directory for sibling-library lookup while preserving
    # build-time dependency paths needed by auditwheel; TENT wheels rely on $ORIGIN
    # to find libtent_metrics.so instead of a bundled second copy.
    echo "Prioritizing package-local RPATH for staged ELF files..."
    package_origin_rpath='$ORIGIN'
    while IFS= read -r -d '' elf_file; do
        existing_rpath=$(patchelf --print-rpath "$elf_file")
        patchelf --set-rpath "${package_origin_rpath}${existing_rpath:+:$existing_rpath}" "$elf_file"
    done < <(find "$WHEEL_PACKAGE_DIR" -type f \
        -exec sh -c 'file "$1" | grep -q ELF' _ {} \; -print0)
fi
if [ "$INCLUDE_STORE_P2P" = "1" ] && [ "$NPU_BUILD" != "1" ] && [ "${MEMFABRIC_BUILD:-0}" != "1" ]; then
    # Drop the native bin/../lib search path from the two installed wheel copies.
    patchelf --set-rpath '$ORIGIN' "$WHEEL_PACKAGE_DIR"/mooncake_p2p_{master,client}
fi

# Create directory for repaired wheels
REPAIRED_DIR="repaired_wheels_${PYTHON_VERSION}"
mkdir -p ${REPAIRED_DIR}

# Detect architecture and glibc version for platform tag
ARCH=$(uname -m)

# Detect glibc version and convert to manylinux format (e.g., "2.39" -> "2_39")
# Requires getconf (checked in dependencies.sh) or ldd as fallback
detect_glibc_version() {
    local ver=""

    # Method 1: use getconf (POSIX standard, most reliable)
    # getconf is checked in dependencies.sh, so it should be available
    ver=$(getconf GNU_LIBC_VERSION 2>/dev/null | grep -oE '[0-9]+\.[0-9]+' || true)
    if [ -n "$ver" ]; then
        echo "$ver" | sed 's/\./_/'
        return
    fi

    # Method 2: use ldd --version (fallback, should also be available)
    ver=$(ldd --version 2>&1 | grep -oE '[0-9]+\.[0-9]+' | head -1)
    if [ -n "$ver" ]; then
        echo "$ver" | sed 's/\./_/'
        return
    fi

    # Final fallback: conservative baseline (should not reach here if dependencies are met)
    echo "2_17"
}

GLIBC_VERSION=$(detect_glibc_version)
if [ -z "$GLIBC_VERSION" ]; then
    GLIBC_VERSION="2_17"  # Conservative fallback
    echo "Warning: Could not detect glibc version, using fallback: $GLIBC_VERSION"
fi

# Determine architecture (simplified)
case "$ARCH" in
    aarch64|arm64)
        ARCH_SUFFIX="aarch64"
        ;;
    x86_64)
        ARCH_SUFFIX="x86_64"
        ;;
    *)
        echo "Error: Unknown or unsupported architecture $ARCH. Failing the build."
        exit 1
        ;;
esac

# Set platform tag if not already set
PLATFORM_TAG=${PLATFORM_TAG:-"manylinux_${GLIBC_VERSION}_${ARCH_SUFFIX}"}

echo "Detected architecture: $ARCH_SUFFIX"
echo "Detected glibc version: $GLIBC_VERSION"
echo "Using platform tag: $PLATFORM_TAG"

echo "Repairing wheel with auditwheel for platform: $PLATFORM_TAG"
if [ "$NPU_BUILD" = "1" ] || [ "${WHEEL_BUILD_NO_ISOLATION:-0}" = "1" ]; then
    python${PYTHON_VERSION} -m build --wheel --no-isolation --outdir ${OUTPUT_DIR}
    AUDITWHEEL_CMD="python${PYTHON_VERSION} -m auditwheel"
else
    python${PYTHON_VERSION} -m build --wheel --outdir ${OUTPUT_DIR}
    AUDITWHEEL_CMD="auditwheel"
fi

# Bundle OpenSSL when required: the OSS adapter links libcrypto directly, and
# target systems may not provide the OpenSSL ABI used by the wheel builder.
# Keep libssl eligible too, so auditwheel can repair its libcrypto dependency.
#
# `--exclude libmpcomm.so*` below is deliberate, not an oversight. MPComm ships
# its own wheel / CMake install and is upgraded independently of Mooncake, so
# engine.so keeps its DT_NEEDED on libmpcomm.so.<N> and the dynamic linker
# resolves it at run time (e.g. LD_LIBRARY_PATH=$MPCOMM_ROOT/lib). Vendoring it
# would: (a) freeze one MPComm build inside the wheel, where the RPATH injected
# by auditwheel outranks LD_LIBRARY_PATH and would silently shadow any newer
# libmpcomm.so; and (b) let patchelf rewrite a library carrying CUDA fatbins
# (MPComm builds TMA kernels with USE_CUDA_KERNELS=ON by default), the same
# corruption risk the EP/PG extensions are kept away from below.
#
# The Enflame GCU runtime (libtopsrt.so, libefrt.so) comes from the target
# TopsRider SDK, matching the other device runtimes excluded below; vendoring
# it would pin a build-host SDK copy and shadow the installed one.
#
# The SYCL, Level Zero and Intel compiler runtimes of an XPU build are
# excluded too: the XPU EP runs on PyTorch's own sycl::queue, so it must share
# the one SYCL runtime that PyTorch XPU installs (intel-sycl-rt,
# intel-cmplr-lib-rt) rather than carry a second copy.
# After early cleanup, auditwheel can resolve sibling libraries from staging.
AUDITWHEEL_LIBRARY_PATH="$LD_LIBRARY_PATH"
if [ ! -d "$BUILD_DIR_ABS" ]; then
    AUDITWHEEL_LIBRARY_PATH="$WHEEL_PACKAGE_DIR:$AUDITWHEEL_LIBRARY_PATH"
fi
LD_LIBRARY_PATH="$AUDITWHEEL_LIBRARY_PATH" ${AUDITWHEEL_CMD} repair ${OUTPUT_DIR}/*.whl \
    --exclude libsycl.so* \
    --exclude libze_loader.so* \
    --exclude libsvml.so* \
    --exclude libimf.so* \
    --exclude libirng.so* \
    --exclude libintlc.so* \
    --exclude libcurl.so* \
    --exclude libfabric.so* \
    --exclude libefa.so* \
    --exclude libhwloc.so* \
    --exclude libibverbs.so* \
    --exclude libmlx5.so* \
    --exclude libnuma.so* \
    --exclude libstdc++.so* \
    --exclude libgcc_s.so* \
    --exclude libc.so* \
    --exclude libnghttp2.so* \
    --exclude libidn2.so* \
    --exclude librtmp.so* \
    --exclude libssh.so* \
    --exclude libpsl.so* \
    --exclude libgssapi_krb5.so* \
    --exclude libldap.so* \
    --exclude liblber.so* \
    --exclude libbrotlidec.so* \
    --exclude libz.so* \
    --exclude libnl-route-3.so* \
    --exclude libnl-3.so* \
    --exclude libm.so* \
    --exclude liblzma.so* \
    --exclude libunistring.so* \
    --exclude libgnutls.so* \
    --exclude libhogweed.so* \
    --exclude libnettle.so* \
    --exclude libgmp.so* \
    --exclude libkrb5.so* \
    --exclude libk5crypto.so* \
    --exclude libcom_err.so* \
    --exclude libkrb5support.so* \
    --exclude libsasl2.so* \
    --exclude libbrotlicommon.so* \
    --exclude libp11-kit.so* \
    --exclude libtasn1.so* \
    --exclude libkeyutils.so* \
    --exclude libresolv.so* \
    --exclude libffi.so* \
    --exclude libcuda.so* \
    --exclude libcudart.so* \
    --exclude libmooncake_ep_device.so* \
    --exclude libmooncake_pg_device.so* \
    --exclude libnccl.so* \
    --exclude libmusa.so* \
    --exclude libmusart.so* \
    --exclude libamdhip64.so* \
    --exclude libgalaxyhip.so* \
    --exclude libhsa-runtime64.so* \
    --exclude librocprofiler-register.so* \
    --exclude libc10.so* \
    --exclude libc10_cuda.so* \
    --exclude libtorch.so* \
    --exclude libtorch_cpu.so* \
    --exclude libtorch_cuda.so* \
    --exclude libtorch_python.so* \
    --exclude libascendcl.so* \
    --exclude libhccl.so* \
    --exclude libmsprofiler.so* \
    --exclude libgert.so* \
    --exclude libascendcl_impl.so* \
    --exclude libge_executor.so* \
    --exclude libascend_dump.so* \
    --exclude libgraph.so* \
    --exclude libruntime.so* \
    --exclude libascend_watchdog.so* \
    --exclude libprofapi.so* \
    --exclude liberror_manager.so* \
    --exclude libascendalog.so* \
    --exclude libc_sec.so* \
    --exclude libhccl_alg.so* \
    --exclude libhccl_plf.so* \
    --exclude libcann_hixl.so* \
    --exclude libccl_dpu.so* \
    --exclude libascend_protobuf.so* \
    --exclude libhybrid_executor.so* \
    --exclude libdavinci_executor.so* \
    --exclude libge_common.so* \
    --exclude libge_common_base.so* \
    --exclude liblowering.so* \
    --exclude libregister.so* \
    --exclude libexe_graph.so* \
    --exclude libmmpa.so* \
    --exclude libplatform.so* \
    --exclude libgraph_base.so* \
    --exclude libruntime_common.so* \
    --exclude libqos_manager.so* \
    --exclude libascend_trace.so* \
    --exclude libmetadef*.so \
    --exclude libllm_datadist*.so \
    --exclude ascend_transport*.so \
    --exclude ascend_allocator*.so \
    --exclude libaccl_barex.so* \
    --exclude liburma.so* \
    --exclude libmpcomm.so* \
    --exclude libmcanalyzer.so* \
    --exclude libmccompiler.so* \
    --exclude libmcruntime.so* \
    --exclude libmxc-runtime64.so* \
    --exclude libmxkw.so* \
    --exclude libmccl.so* \
    --exclude libtopsrt.so* \
    --exclude libefrt.so* \
    -w ${REPAIRED_DIR}/ --plat ${PLATFORM_TAG}

# Inject only the selected EP and PG device libraries after auditwheel.
# patchelf can corrupt CUDA fatbins, so these .so files stay out of repair.
DEVICE_LIBRARY_SOURCE_DIR="$DEVICE_STAGING_DIR"
if [ -n "$DEVICE_STAGING_TEMP" ]; then
    DEVICE_LIBRARY_SOURCE_DIR="$DEVICE_STAGING_TEMP"
fi
HAS_SELECTED_DEVICE_LIBRARY=0
for device_library in "${DEVICE_LIBRARY_BASENAMES[@]}"; do
    if [ -f "${DEVICE_LIBRARY_SOURCE_DIR}/${device_library}" ]; then
        HAS_SELECTED_DEVICE_LIBRARY=1
    fi
done
if [ "$HAS_SELECTED_DEVICE_LIBRARY" = "1" ]; then
    REPAIRED_WHEEL=$(ls ${REPAIRED_DIR}/*.whl 2>/dev/null | head -1)
    if [ -n "$REPAIRED_WHEEL" ]; then
        echo "Injecting selected EP/PG device libraries into repaired wheel..."
        WHEEL_UNPACK_DIR=$(mktemp -d)
        python${PYTHON_VERSION} -m wheel unpack "$REPAIRED_WHEEL" -d "$WHEEL_UNPACK_DIR"
        UNPACKED_PKG_DIR=$(find "$WHEEL_UNPACK_DIR" -mindepth 1 -maxdepth 1 -type d | head -1)
        for device_library in "${DEVICE_LIBRARY_BASENAMES[@]}"; do
            if [ -f "${DEVICE_LIBRARY_SOURCE_DIR}/${device_library}" ]; then
                echo "  Adding ${device_library}"
                cp "${DEVICE_LIBRARY_SOURCE_DIR}/${device_library}" \
                   "$UNPACKED_PKG_DIR/mooncake/${device_library}"
            fi
        done
        # Kernel headers for the EP JIT (runtime nvcc).
        if [ "$WITH_EP_BUILD" = "1" ] && [ -d "$CUDA_EP_JIT_DIR" ]; then
            echo "  Adding EP JIT header tree"
            cp -r "$CUDA_EP_JIT_DIR" "$UNPACKED_PKG_DIR/mooncake/"
        fi
        # The host EP extension is repaired before the device library is
        # injected.  auditwheel therefore only adds its vendored .libs path;
        # add the package directory as well so the sibling device library is
        # found at runtime.
        for ep_host_so in "$UNPACKED_PKG_DIR"/mooncake/_ep*.so; do
            if [ -f "$ep_host_so" ]; then
                patchelf --add-rpath '$ORIGIN' "$ep_host_so"
            fi
        done
        rm "$REPAIRED_WHEEL"
        python${PYTHON_VERSION} -m wheel pack "$UNPACKED_PKG_DIR" -d "${REPAIRED_DIR}/"
        rm -rf "$WHEEL_UNPACK_DIR"
    fi
else
    echo "No selected EP/PG device libraries found; skipping device-library injection"
fi

# Clean up the temporary device staging copy (used when FREE_BUILD_DIR or CI wiped the build dir).
if [ -n "$DEVICE_STAGING_TEMP" ]; then
    rm -rf "$DEVICE_STAGING_TEMP"
fi
# NPU only: move auditwheel-vendored .libs into mooncake/ and set RPATH=$ORIGIN
# on all ELF files so everything resolves from a single directory.
if [ "$NPU_BUILD" = "1" ]; then
    REPAIRED_WHEEL=$(ls ${REPAIRED_DIR}/*.whl 2>/dev/null | head -1)
    if [ -n "$REPAIRED_WHEEL" ]; then
        WHEEL_UNPACK_DIR=$(mktemp -d)
        python${PYTHON_VERSION} -m wheel unpack "$REPAIRED_WHEEL" -d "$WHEEL_UNPACK_DIR"
        UNPACKED_PKG_DIR=$(find "$WHEEL_UNPACK_DIR" -mindepth 1 -maxdepth 1 -type d | head -1)
        VENDORED_LIBS_DIR=$(find "$UNPACKED_PKG_DIR" -mindepth 1 -maxdepth 1 -type d -name "*.libs" | head -1)
        if [ -n "$VENDORED_LIBS_DIR" ]; then
            echo "Moving vendored libraries into mooncake/..."
            cp "$VENDORED_LIBS_DIR"/*.so* "${UNPACKED_PKG_DIR}/mooncake/" 2>/dev/null || true
            rm -rf "$VENDORED_LIBS_DIR"
            rm -f "${UNPACKED_PKG_DIR}/$(basename "$VENDORED_LIBS_DIR").pth"
        fi
        echo "Setting RPATH=\$ORIGIN for all ELF files..."
        find "${UNPACKED_PKG_DIR}/mooncake/" -type f -exec sh -c 'file "$1" | grep -q ELF' _ {} \; -print0 | xargs -0 patchelf --force-rpath --set-rpath '$ORIGIN'
        echo "Verifying RPATH..."
        verify_failed=0
        while IFS= read -r -d '' f; do
            rpath=$(patchelf --print-rpath "$f")
            if [ "$rpath" != '$ORIGIN' ]; then
                echo "Error: RPATH verification failed for $(basename "$f"): got '${rpath}'"
                verify_failed=1
            fi
        done < <(find "${UNPACKED_PKG_DIR}/mooncake/" -type f -exec sh -c 'file "$1" | grep -q ELF' _ {} \; -print0)
        if [ "$verify_failed" -ne 0 ]; then
            exit 1
        fi
        rm "$REPAIRED_WHEEL"
        python${PYTHON_VERSION} -m wheel pack "$UNPACKED_PKG_DIR" -d "${REPAIRED_DIR}/"
        rm -rf "$WHEEL_UNPACK_DIR"
    fi
fi

# Replace original wheel with repaired wheel
rm -f ${OUTPUT_DIR}/*.whl
mv ${REPAIRED_DIR}/*.whl ${OUTPUT_DIR}/

# PyPI and TestPyPI reject files above 100 MiB by default. Gate here, next to
# OUTPUT_DIR, so every caller of this script is covered (CI, nightly,
# pre-release and release; CUDA, EFA, NPU, MUSA and ROCm alike) instead of
# only the _build-wheel.yaml workflow. Only CI builds fail: local and Docker
# builds may intentionally exceed the limit (e.g. KEEP_DEBUG_SYMBOLS=1) and
# never upload to an index.
wheels=("${OUTPUT_DIR}"/*.whl)
if [ ! -e "${wheels[0]}" ]; then
    echo "Error: no wheel found in ${OUTPUT_DIR}/ after auditwheel repair"
    exit 1
fi
size_limit=$((100 * 1024 * 1024))
for wheel in "${wheels[@]}"; do
    size=$(stat -c %s "$wheel")
    size_mib=$(awk -v size="$size" 'BEGIN { printf "%.1f", size / 1048576 }')
    echo "$(basename "$wheel"): ${size_mib} MiB"
    if [ "$size" -gt "$size_limit" ]; then
        message="$(basename "$wheel") is ${size_mib} MiB, above the 100 MiB per-file upload limit of PyPI/TestPyPI"
        if [ "${CI:-false}" = "true" ]; then
            echo "Error: $message"
            exit 1
        fi
        echo "Warning: $message (not enforced outside CI)"
    fi
done

WHEEL_OUTPUT_DIR="$(cd "${OUTPUT_DIR}" && pwd)"
cd ..

# Validate the final repaired artifact, not the build tree.
CONDUCTOR_CLIENT_LD_LIBRARY_PATH="${CONDUCTOR_CLIENT_LD_LIBRARY_PATH}" \
CONDUCTOR_SERVER_LD_LIBRARY_PATH="${CONDUCTOR_SMOKE_DIR}:${LD_LIBRARY_PATH}" \
    python${PYTHON_VERSION} scripts/smoke_conductor_wheel.py "${WHEEL_OUTPUT_DIR}"/*.whl \
    --server "${CONDUCTOR_SMOKE_DIR}/mooncake_conductor"

echo "Wheel package built and repaired successfully!"
