# shellcheck shell=bash
# Shared helpers for testing the installed Store-P2P component.

P2P_REPO_ROOT=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../../.." && pwd)
P2P_TEST_DIR="$P2P_REPO_ROOT/python/tests/store/p2p"
source "$P2P_REPO_ROOT/scripts/ci/services.sh"

# Installed Python environment and transport selection.

p2p_prepare_installed_environment() {
    local prefix site_packages command
    prefix=$(cd -- "$1" && pwd -P)
    p2p_venv=$(mktemp -d "${RUNNER_TEMP:-/tmp}/store-p2p.XXXXXX")
    trap 'rm -rf -- "$p2p_venv"' EXIT

    unset PYTHONPATH PYTHONHOME PYTHONOPTIMIZE LD_LIBRARY_PATH LD_PRELOAD LD_AUDIT
    export PYTHONNOUSERSITE=1 PYTHONSAFEPATH=1 MOONCAKE_STORE_BACKEND=p2p
    cd "$p2p_venv"
    "${MOONCAKE_PYTHON_BIN:-python3}" -m venv "$p2p_venv"
    p2p_python="$p2p_venv/bin/python"
    "$p2p_python" -I -m pip install --disable-pip-version-check aiohttp numpy
    site_packages=$("$p2p_python" -I -c 'import sysconfig; print(sysconfig.get_path("purelib"))')
    p2p_package="$site_packages/mooncake"
    mkdir -p "$p2p_package"
    cp -a "$prefix/mooncake/." "$p2p_package/"

    export MOONCAKE_TEST_P2P_MASTER_CONFIG="$p2p_package/store/p2p/conf/p2p_master.json"
    if [[ ! -f "$MOONCAKE_TEST_P2P_MASTER_CONFIG" ]]; then
        echo "Missing installed P2P master config: $MOONCAKE_TEST_P2P_MASTER_CONFIG" >&2
        return 1
    fi
    for command in mooncake_p2p_master mooncake_p2p_client; do
        if [[ ! -x "$p2p_package/$command" ]]; then
            echo "Missing or non-executable installed P2P command: $p2p_package/$command" >&2
            return 1
        fi
    done

    # The component contains the module, and wheel metadata usually supplies the entry point.
    cat >"$p2p_venv/bin/mooncake_http_metadata_server" <<'SH'
#!/usr/bin/env sh
exec python -I -m mooncake.http_metadata_server "$@"
SH
    chmod +x "$p2p_venv/bin/mooncake_http_metadata_server"
    export PATH="$p2p_venv/bin:$p2p_package:$PATH" RUN_TESTS_METADATA_SERVER_MODE=managed
}

p2p_select_transport() {
    unset MC_USE_TENT MC_USE_TEV1
    case "$1" in
        classic-te) ;;
        tent) export MC_USE_TENT=1 ;;
        *)
            echo "Unsupported Store-P2P transport backend: $1" >&2
            return 1
            ;;
    esac
    export MC_STORE_P2P_TRANSPORT_BACKEND="$1"
}

# Test service lifecycle.

p2p_wait_ready() {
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

p2p_require_unused_port() {
    local port=$1 listeners
    listeners=$(ss -H -ltn "sport = :$port")
    if [[ -n "$listeners" ]]; then
        echo "Port $port is already occupied before the P2P test" >&2
        return 1
    fi
}

p2p_start_test_services() {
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

    case "$RUN_TESTS_METADATA_SERVER_MODE" in
        managed)
            p2p_require_unused_port 8080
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
    p2p_wait_ready metadata 8080

    export MC_METADATA_SERVER=http://127.0.0.1:8080/metadata
    export LOCAL_HOSTNAME=127.0.0.1 PROTOCOL=tcp DEVICE_NAME=""
    export MC_FORCE_TCP=true DEFAULT_KV_LEASE_TTL=500

    p2p_require_unused_port 50051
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
    p2p_wait_ready master 50051
}

p2p_start_real_service() {
    p2p_require_unused_port 50052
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
    p2p_wait_ready real 50052 '@@mooncake_client_50052.sock'
}
