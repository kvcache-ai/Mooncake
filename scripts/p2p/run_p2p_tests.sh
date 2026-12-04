#!/bin/bash
# Run P2P integration tests using the caller's Python environment.
# Usage: ./scripts/p2p/run_p2p_tests.sh

set -e -o pipefail

REPO_ROOT=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)
P2P_TEST_DIR="$REPO_ROOT/python/tests/store/p2p"
source "$REPO_ROOT/scripts/ci/services.sh"

export MOONCAKE_STORE_BACKEND=p2p
LOG_ROOT="${MOONCAKE_TEST_LOG_DIR:-/tmp/mooncake-tests}"
mkdir -p "$LOG_ROOT"
LOG_ROOT=$(cd "$LOG_ROOT" && pwd)
LOG_DIR=$(mktemp -d "$LOG_ROOT/p2p.XXXXXX")
echo "P2P test logs: $LOG_DIR"
export TMPDIR="$LOG_DIR" GLOG_logtostderr=1
unset MOONCAKE_CONFIG_PATH MC_RUNTIME_CONFIG
trap 'ci_cleanup_services "$?"' EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
RUN_TESTS_METADATA_SERVER_MODE="${RUN_TESTS_METADATA_SERVER_MODE:-managed}"

wait_ready() {
    local service="$1" port="$2" socket="${3:-}" attempt
    local pid="${CI_SERVICE_PIDS[$service]:-}"
    for attempt in {1..300}; do
        if [[ -n "$pid" ]] && ! kill -0 "$pid" 2>/dev/null; then
            ci_report_service_startup_failure "$service" "$service exited before becoming ready"
            return 1
        fi
        if ss -H -ltn "sport = :$port" | grep -q . &&
            { [[ -z "$socket" ]] || ss -H -lx | grep -F "$socket" >/dev/null; }; then
            return 0
        fi
        sleep 0.1
    done
    ci_report_service_startup_failure "$service" "Listener not ready on port $port within 30 seconds"
    return 1
}

case "$RUN_TESTS_METADATA_SERVER_MODE" in
    managed)
        echo "Starting standalone HTTP metadata server..."
        ci_start_service metadata "$LOG_DIR/metadata.log" \
            mooncake_http_metadata_server --host 127.0.0.1 --port 8080
        ;;
    external)
        echo "Using caller-managed HTTP metadata server on port 8080"
        ;;
    *)
        echo "ERROR: RUN_TESTS_METADATA_SERVER_MODE must be managed or external" >&2
        exit 1
        ;;
esac
wait_ready metadata 8080

export MC_METADATA_SERVER=http://127.0.0.1:8080/metadata
export LOCAL_HOSTNAME=127.0.0.1 PROTOCOL=tcp DEVICE_NAME=""
export MC_FORCE_TCP=true DEFAULT_KV_LEASE_TTL=500

echo "Running master tests..."
export MASTER_SERVER=127.0.0.1:50051
export MOONCAKE_TIERED_BACKEND_CONFIG="$LOG_DIR/tiered-backend.json"
cat >"$MOONCAKE_TIERED_BACKEND_CONFIG" <<'JSON'
{"tiers": [{"type": "DRAM", "capacity": 536870912, "priority": 100, "allocator_type": "OFFSET"}]}
JSON
ci_start_service master "$LOG_DIR/master.log" \
    mooncake_p2p_master --config_path="${MOONCAKE_TEST_P2P_MASTER_CONFIG:-}" \
    --rpc_address=127.0.0.1 --rpc_port=50051 \
    --metrics_port=0 --enable_metric_reporting=false --enable_ha=false
wait_ready master 50051

# Cross-process I/O must run before other Real clients join this master.
timeout --verbose --kill-after=5s 600s python "$P2P_TEST_DIR/test_p2p_cross_process_io.py" \
    2>&1 | tee "$LOG_DIR/p2p-cross-process-io.log"
timeout --verbose --kill-after=5s 300s python "$P2P_TEST_DIR/test_p2p_distributed_object_store.py" \
    2>&1 | tee "$LOG_DIR/p2p-distributed-object-store.log"
timeout --verbose --kill-after=5s 180s python "$P2P_TEST_DIR/test_put_get_tensor.py" -f \
    2>&1 | tee "$LOG_DIR/put-get-tensor.log"
timeout --verbose --kill-after=5s 90s python "$REPO_ROOT/mooncake-wheel/tests/test_put_get_tensor.py" -v TestCodecInference \
    2>&1 | tee "$LOG_DIR/structured-codecs.log"
timeout --verbose --kill-after=5s 300s python "$P2P_TEST_DIR/async_store_integration.py" \
    2>&1 | tee "$LOG_DIR/async-store.log"

echo "Running Dummy client tests..."
export MOONCAKE_REAL_CLIENT_ADDRESS=127.0.0.1:50052
export MOONCAKE_TEST_DUMMY_POOL_BYTES="${MOONCAKE_TEST_DUMMY_POOL_BYTES:-$((128 << 20))}"
export MOONCAKE_TEST_DUMMY_LOCAL_BYTES="${MOONCAKE_TEST_DUMMY_LOCAL_BYTES:-$((16 << 20))}"
ci_start_service real "$LOG_DIR/real.log" \
    mooncake_p2p_client --host=127.0.0.1 --metadata_server="$MC_METADATA_SERVER" \
    --protocol=tcp --client_rpc_port=0 --master_server_address="$MASTER_SERVER" \
    --port=50052 --tiered_backend_config="$MOONCAKE_TIERED_BACKEND_CONFIG" \
    --enable_http_server=false --enable_client_metric_collection=false \
    --async_sender_thread_count=0 --te_async_poll_worker_num=2 \
    --p2p_key_lease_duration_ms="$DEFAULT_KV_LEASE_TTL"
# Dummy needs the Unix socket to pass its shared-memory descriptor.
wait_ready real 50052 '@@mooncake_client_50052.sock'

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

echo "All P2P basic tests completed successfully; logs: $LOG_DIR"
