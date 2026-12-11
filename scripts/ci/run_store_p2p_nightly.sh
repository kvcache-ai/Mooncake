#!/usr/bin/env bash
set -euo pipefail

mode=${1:-all}
usage="Usage: $0 [all|smoke|python-compat]"
if (( $# > 1 )); then
    echo "$usage" >&2
    exit 2
fi
case "$mode" in
    all | smoke | python-compat) ;;
    -h | --help)
        echo "$usage"
        exit 0
        ;;
    *)
        echo "$usage" >&2
        exit 2
        ;;
esac

repo_root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)
prefix=${MOONCAKE_PYTHON_PREFIX:?MOONCAKE_PYTHON_PREFIX must name the CMake Python component install prefix}
if [[ "$mode" == all || "$mode" == smoke ]]; then
    bash "$repo_root/scripts/ci/run_store_p2p_smoke.sh" "$prefix"
fi
if [[ "$mode" == smoke ]]; then
    exit 0
fi

echo "==> Store-P2P Python compatibility suite (classic-te/TCP)"
p2p_scripts="$repo_root/mooncake-store-p2p/scripts"
source "$p2p_scripts/lib/integration_utils.sh"
p2p_prepare_installed_environment "$prefix"
p2p_select_transport classic-te
"$p2p_python" -I -m pip install --disable-pip-version-check msgpack
"$p2p_python" -I -m pip install --disable-pip-version-check \
    --index-url https://download.pytorch.org/whl/cpu torch
bash "$p2p_scripts/e2e/run-python-compat-e2e.sh"
