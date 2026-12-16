#!/usr/bin/env bash

if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
    set -e
    cd -- "$(dirname "${BASH_SOURCE[0]}")/.."
    export INCLUDE_STORE_P2P=1
    exec ./scripts/build_wheel.sh "${1:-}" "${2:-dist-store-p2p}"
fi

check_store_p2p_config() {
    require_cmake_options WITH_STORE_P2P
}

prepare_store_p2p() {
    local build_dir="$1" prefix="$2" package_dir="$3"
    local installed="$prefix/mooncake"
    local command

    cmake --install "$build_dir/mooncake-store-p2p" --component python --prefix "$prefix"

    stage_store_extension "$installed" _store_p2p "$package_dir"
    for command in mooncake_p2p_master mooncake_p2p_client; do
        if [[ ! -x "$installed/$command" ]]; then
            echo "Error: expected executable $installed/$command" >&2
            return 1
        fi
        cp -a "$installed/$command" "$package_dir/"
    done
    if cmake_option_enabled BUILD_SHARED_LIBS "$build_dir/CMakeCache.txt" || [[ -f "$installed/libmooncake_store_p2p.so" ]]; then
        cp -a "$installed/libmooncake_store_p2p.so" "$package_dir/"
    fi
    cp -R "$installed/store/p2p/conf" "$package_dir/store/p2p/"
}

add_store_p2p_metadata() {
    sed -i '/^transfer_engine_bench = /a\mooncake_p2p_master = "mooncake._launcher:store_p2p_master"\nmooncake_p2p_client = "mooncake._launcher:store_p2p_client"' pyproject.toml
    sed -i 's|"transfer_engine_bench",|"transfer_engine_bench", "mooncake_p2p_master", "mooncake_p2p_client", "store/p2p/conf/*.json", "store/p2p/conf/*.yaml",|' pyproject.toml
    if ! grep -q '^mooncake_p2p_master = ' pyproject.toml ||
       ! grep -q '^mooncake_p2p_client = ' pyproject.toml ||
       ! grep -Fq '"store/p2p/conf/*.yaml"' pyproject.toml; then
        echo "Error: failed to add P2P metadata to the legacy wheel" >&2
        return 1
    fi
}
