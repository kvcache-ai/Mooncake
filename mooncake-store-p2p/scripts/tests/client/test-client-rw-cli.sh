#!/bin/bash
# Run P2P Real and Dummy read/write checks using the caller's Python environment.

set -e -o pipefail

if (( $# > 1 )) || [[ "${1-all}" != all ]]; then
    echo "Usage: $0 [all]" >&2
    exit 2
fi

source "$(dirname -- "${BASH_SOURCE[0]}")/../../lib/integration_utils.sh"

p2p_start_test_services

# Cross-process I/O must run before other Real clients join this master.
timeout --verbose --kill-after=5s 600s python "$P2P_TEST_DIR/test_p2p_cross_process_io.py" \
    2>&1 | tee "$LOG_DIR/p2p-cross-process-io.log"
timeout --verbose --kill-after=5s 300s python "$P2P_TEST_DIR/test_p2p_distributed_object_store.py" \
    2>&1 | tee "$LOG_DIR/p2p-distributed-object-store.log"

p2p_start_real_service
classic_marker="MC_FORCE_TCP is set, using TCP transport only"
tent_marker="MC_FORCE_TCP is set, forcing TENT memory transfers to use TCP"
expected_marker=""
case "${MC_STORE_P2P_TRANSPORT_BACKEND:-}" in
    classic-te)
        expected_marker=$classic_marker
        opposite_marker=$tent_marker
        ;;
    tent)
        expected_marker=$tent_marker
        opposite_marker=$classic_marker
        ;;
esac
if [[ -n "$expected_marker" ]]; then
    for log in "$LOG_DIR/p2p-cross-process-io.log" "$LOG_DIR/real.log"; do
        if ! grep -Fq -- "$expected_marker" "$log"; then
            echo "Missing $MC_STORE_P2P_TRANSPORT_BACKEND/TCP marker in $log: $expected_marker" >&2
            exit 1
        fi
        if grep -Fq -- "$opposite_marker" "$log"; then
            echo "Conflicting marker for $MC_STORE_P2P_TRANSPORT_BACKEND/TCP in $log: $opposite_marker" >&2
            exit 1
        fi
    done
fi

timeout --verbose --kill-after=5s 180s python "$P2P_TEST_DIR/dummy_client_integration.py" \
    2>&1 | tee "$LOG_DIR/dummy.log"

echo "Running multi-Dummy client tests..."
ci_start_service dummy-1 "$LOG_DIR/multi-dummy-1.log" \
    timeout --verbose --kill-after=5s 180s python "$P2P_TEST_DIR/test_p2p_multi_dummy_clients.py" --client-id client1
ci_start_service dummy-2 "$LOG_DIR/multi-dummy-2.log" \
    timeout --verbose --kill-after=5s 180s python "$P2P_TEST_DIR/test_p2p_multi_dummy_clients.py" --client-id client2
for client in dummy-1 dummy-2; do
    wait "${CI_SERVICE_PIDS[$client]}"
    unset "CI_SERVICE_PIDS[$client]"
done

echo "P2P read/write checks passed; logs: $LOG_DIR"
