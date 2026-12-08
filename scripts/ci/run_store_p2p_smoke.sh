#!/usr/bin/env bash
# Run the TCP smoke against a CMake-installed P2P Python component.
set -euo pipefail

if [[ $# != 1 ]]; then
    echo "Usage: $0 <python-component-prefix>" >&2
    exit 2
fi
trap 'echo "Store-P2P component smoke failed at line $LINENO" >&2' ERR

repo_root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)
p2p_scripts="$repo_root/mooncake-store-p2p/scripts"
source "$p2p_scripts/lib/integration_utils.sh"
read -r -a transport_backends <<< "${MC_STORE_P2P_TRANSPORT_BACKENDS:-classic-te}"
if (( ${#transport_backends[@]} == 0 )); then
    echo "At least one Store-P2P transport backend is required" >&2
    exit 1
fi
p2p_prepare_installed_environment "$1"

"$p2p_python" -I - "$p2p_package" <<'PY'
from pathlib import Path
import sys

from mooncake import _store_p2p, engine, store
from mooncake.store.p2p import store as p2p

package = Path(sys.argv[1]).resolve()
assert store._BACKEND == "p2p"
assert store.MooncakeDistributedStore is p2p.MooncakeDistributedStore
assert issubclass(p2p.MooncakeDistributedStore, _store_p2p.MooncakeDistributedStore)
for module in (store, p2p, _store_p2p, engine):
    path = Path(module.__file__).resolve()
    assert path.is_relative_to(package), path
    print(f"{module.__name__}: {path}")
PY

for command in mooncake_p2p_master mooncake_p2p_client; do
    "$p2p_package/$command" --version
done

for backend in "${transport_backends[@]}"; do
    p2p_select_transport "$backend"
    echo "==> Store-P2P installed-package read/write smoke ($backend/TCP)"
    bash "$p2p_scripts/tests/client/test-client-rw-cli.sh" all
done
