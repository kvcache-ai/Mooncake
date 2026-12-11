#!/usr/bin/env bash

# Stage P2P artifacts from a configured legacy build, then package them with
# the ordinary Mooncake wheel. Build the selected host wheel targets first.
set -euo pipefail

ROOT_DIR=$(cd -- "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$ROOT_DIR"
BUILD_DIR=${BUILD_DIR:-build}
PYTHON_VERSION=${PYTHON_VERSION:-${1:-$(python3 -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')}}
OUTPUT_DIR=${OUTPUT_DIR:-${2:-dist-store-p2p}}
CMAKE_CACHE="${BUILD_DIR}/CMakeCache.txt"

if [[ ! -f "$CMAKE_CACHE" ]]; then
    echo "P2P wheel build requires a configured CMake tree: ${BUILD_DIR}" >&2
    exit 1
fi
for option in WITH_STORE_P2P WITH_TE; do
    if ! grep -Eiq "^${option}:BOOL=(ON|TRUE|YES|Y|1)$" "$CMAKE_CACHE"; then
        echo "The legacy P2P wheel requires -D${option}=ON: ${CMAKE_CACHE}" >&2
        exit 1
    fi
done

if ! grep -Eiq '^WITH_CONDUCTOR:BOOL=(ON|TRUE|YES|Y|1)$' "$CMAKE_CACHE"; then
    echo "The legacy P2P wheel requires -DWITH_CONDUCTOR=ON: ${CMAKE_CACHE}" >&2
    exit 1
fi

wheel_builder=./scripts/build_wheel.sh
if grep -Eiq '^WITH_STORE_RS:BOOL=(ON|TRUE|YES|Y|1)$' "$CMAKE_CACHE"; then
    wheel_builder=./scripts/build_store_rs_wheel.sh
fi

STORE_P2P_PYTHON_PREFIX=$(mktemp -d "${TMPDIR:-/tmp}/mooncake-store-p2p-wheel.XXXXXX")
cleanup() {
    local status=$?
    if [[ -f "${STORE_P2P_PYTHON_PREFIX}/mooncake/libtent_metrics.so" ]]; then
        rm -f "${ROOT_DIR}/mooncake-wheel/mooncake/libtent_metrics.so"
    fi
    rm -rf "$STORE_P2P_PYTHON_PREFIX"
    rm -f "${ROOT_DIR}"/mooncake-wheel/mooncake/_store_p2p*.so \
        "${ROOT_DIR}"/mooncake-wheel/mooncake/{mooncake_p2p_master,mooncake_p2p_client,libmooncake_store_p2p.so}
    exit "$status"
}
trap cleanup EXIT

cmake --build "$BUILD_DIR" --target build_store_p2p \
    --parallel "${BUILD_JOBS:-$(getconf _NPROCESSORS_ONLN 2>/dev/null || echo 1)}"
cmake --install "${BUILD_DIR}/mooncake-store-p2p" \
    --component python --prefix "$STORE_P2P_PYTHON_PREFIX"

if [[ -f "${STORE_P2P_PYTHON_PREFIX}/mooncake/libmooncake_store_p2p.so" ]]; then
    for library in mooncake-transfer-engine/src/libtransfer_engine.so \
        mooncake-common/src/libmooncake_common.so; do
        if [[ ! -f "${BUILD_DIR}/${library}" ]]; then
            echo "The shared P2P Store requires ${BUILD_DIR}/${library}" >&2
            exit 1
        fi
    done
fi
if grep -Eiq '^STORE_USE_ETCD:BOOL=(ON|TRUE|YES|Y|1)$' "$CMAKE_CACHE" &&
   [[ ! -f "${BUILD_DIR}/mooncake-common/etcd/libetcd_wrapper.so" ]]; then
    echo "The P2P Store requires ${BUILD_DIR}/mooncake-common/etcd/libetcd_wrapper.so" >&2
    exit 1
fi

if [[ "${MEMFABRIC_BUILD:-0}" != "1" ]] &&
   grep -Eiq '^USE_TENT:BOOL=(ON|TRUE|YES|Y|1)$' "$CMAKE_CACHE"; then
    cp "${BUILD_DIR}/mooncake-transfer-engine/tent/src/metrics/libtent_metrics.so" \
        "${STORE_P2P_PYTHON_PREFIX}/mooncake/"
fi

# Rewrite the installed copies in place. The wrapper leaves the shared NPU
# and Memfabric repair passes in charge of those variants.
if [[ "${NPU_BUILD:-0}" != "1" && "${MEMFABRIC_BUILD:-0}" != "1" ]]; then
    cat > "${STORE_P2P_PYTHON_PREFIX}/wheel-rpath.cmake" <<'CMAKE'
foreach(program mooncake_p2p_master mooncake_p2p_client)
    file(RPATH_CHANGE FILE "${PACKAGE_DIR}/${program}"
         OLD_RPATH "$ORIGIN/../lib" NEW_RPATH "$ORIGIN")
endforeach()
CMAKE
    cmake "-DPACKAGE_DIR=${STORE_P2P_PYTHON_PREFIX}/mooncake" \
        -P "${STORE_P2P_PYTHON_PREFIX}/wheel-rpath.cmake"
fi

INCLUDE_STORE_P2P=1 \
STORE_P2P_PYTHON_PREFIX="$STORE_P2P_PYTHON_PREFIX" \
PYTHON_VERSION="$PYTHON_VERSION" \
OUTPUT_DIR="$OUTPUT_DIR" \
BUILD_DIR="$BUILD_DIR" \
    "$wheel_builder"
