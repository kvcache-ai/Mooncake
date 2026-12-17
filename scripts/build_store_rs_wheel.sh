#!/usr/bin/env bash

if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
    set -e
    cd -- "$(dirname "${BASH_SOURCE[0]}")/.."
    export INCLUDE_STORE_RS=1
    exec ./scripts/build_wheel.sh "${1:-}" "${2:-dist-store-rs}"
fi

check_store_rs_config() {
    require_cmake_options WITH_STORE_RS USE_REDIS
}

prepare_store_rs() {
    local build_dir="$1" prefix="$2" package_dir="$3"
    local installed="$prefix/mooncake"
    local artifact

    cmake --install "$build_dir/mooncake-store-rs" --component python --prefix "$prefix"

    stage_store_extension "$installed" _store_rs "$package_dir"
    for artifact in libmooncake_classic_shim.so libmooncake_tent_shim.so \
        mooncake-store-rs-client mooncake-store-rs-admin mooncake-store-rs-bench; do
        if [[ ! -f "$installed/$artifact" ]]; then
            echo "Error: Store-RS CMake install is missing $installed/$artifact" >&2
            return 1
        fi
        cp -a "$installed/$artifact" "$package_dir/"
    done

    # Let auditwheel find the yaml-cpp ABI selected by CMake in manylinux CUDA images.
    if [[ -d /opt/conda/lib ]]; then
        export LD_LIBRARY_PATH="/opt/conda/lib:${LD_LIBRARY_PATH:-}"
    fi
}

add_store_rs_metadata() {
    sed -i '/^transfer_engine_bench = /a\mooncake-store-rs-client = "mooncake._launcher:store_rs_client"\nmooncake-store-rs-admin = "mooncake._launcher:store_rs_admin"\nmooncake-store-rs-bench = "mooncake._launcher:store_rs_bench"' pyproject.toml
    sed -i 's/"transfer_engine_bench",/"transfer_engine_bench", "mooncake-store-rs-client", "mooncake-store-rs-admin", "mooncake-store-rs-bench",/' pyproject.toml
    if ! grep -q '^mooncake-store-rs-client = ' pyproject.toml || \
       ! grep -q '"mooncake-store-rs-client"' pyproject.toml; then
        echo "Error: failed to add Store-RS metadata to the legacy wheel" >&2
        return 1
    fi
}
