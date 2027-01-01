#!/usr/bin/env bash
set -e -o pipefail

if [ "$RESERVE_RPC_PORT" = true ]; then
  reserved_ports=$(sysctl -n net.ipv4.ip_local_reserved_ports)
  sudo sysctl -w "net.ipv4.ip_local_reserved_ports=${reserved_ports:+$reserved_ports,}50052"
fi
args=(--parallel "$(nproc)" --output-on-failure)
if [ -n "${CTEST_LABEL_EXCLUDE:-}" ]; then
  args+=(--label-exclude "$CTEST_LABEL_EXCLUDE")
fi
if [ -n "${CTEST_EXCLUDE_REGEX:-}" ]; then
  args+=(--exclude-regex "$CTEST_EXCLUDE_REGEX")
fi
if [ -n "${CTEST_TIMEOUT:-}" ]; then
  args+=(--timeout "$CTEST_TIMEOUT")
fi
if [ -n "$JUNIT_REPORT" ]; then
  report="$GITHUB_WORKSPACE/$JUNIT_REPORT"
  mkdir -p "$(dirname "$report")"
  args+=(--output-junit "$report")
fi
cd build
# Seed CTest's cost data on fresh CI builds so the longest-running tests start
# immediately instead of trailing at the end of a parallel run.
cost_data="Testing/Temporary/CTestCostData.txt"
if [ ! -f "$cost_data" ]; then
  mkdir -p "$(dirname "$cost_data")"
  cat > "$cost_data" <<'EOF'
pybind_client_test 1 390
master_service_ha_test 1 217
master_service_test 1 179
rpc_timeout_test 1 96
high_availability_test 1 96
dfs_sync_client_test 1 82
file_storage_test 1 80
dummy_client_get_buffer_test 1 78
etcd_wrapper_tls_integration_test 1 76
tcp_write_visibility_test 1 73
task_integration_test 1 69
health_check_test 1 50
storage_backend_e2e_test 1 48
master_service_ssd_test 1 46
promotion_on_hit_test 1 45
master_service_evict_scenario_test 1 39
store_gather_read_test 1 31
client_integration_test 1 26
---
EOF
fi
export LD_LIBRARY_PATH=${LD_LIBRARY_PATH:-}:/usr/local/lib
retry_limit="${CTEST_RETRY_FAILED:-0}"
case "$retry_limit" in
  ''|*[!0-9]*) retry_limit=0 ;;
esac

run_ctest_cmd() {
  MC_METADATA_SERVER=http://127.0.0.1:8080/metadata \
  DEFAULT_KV_LEASE_TTL=500 \
    ctest "$@"
}

set +e
run_ctest_cmd "${args[@]}"
status=$?
set -e

failed_log="Testing/Temporary/LastTestsFailed.log"
if [ "$status" -ne 0 ] && [ "$retry_limit" -gt 0 ] && [ -s "$failed_log" ]; then
  initial_failed=$(sed 's/^[0-9]*://' "$failed_log" | tr '\n' ',' | sed 's/,$//; s/,/, /g')
  attempt=1
  while [ "$attempt" -le "$retry_limit" ]; do
    echo "::notice::CTest initial run failed (${initial_failed}); retrying failed tests (${attempt}/${retry_limit})..."
    set +e
    run_ctest_cmd --rerun-failed "${args[@]}"
    status=$?
    set -e
    if [ "$status" -eq 0 ]; then
      echo "::warning title=FLAKY_PASS::CTest passed on retry (${attempt}/${retry_limit}) after initial failure: ${initial_failed}"
      if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
        {
          echo "### Flaky CTest passes (FLAKY_PASS)"
          echo
          echo "Passed on retry (${attempt}/${retry_limit}) after initial failure: \`${initial_failed}\`"
          echo
        } >> "$GITHUB_STEP_SUMMARY"
      fi
      break
    fi
    attempt=$((attempt + 1))
  done
fi

exit "$status"
