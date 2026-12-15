#!/usr/bin/env bash
# Run the P2P Python integration suites in the caller's installed environment.
set -e -o pipefail

source "$(dirname -- "${BASH_SOURCE[0]}")/../lib/integration_utils.sh"
p2p_start_test_services

timeout --verbose --kill-after=5s 180s python "$P2P_TEST_DIR/test_put_get_tensor.py" -f \
    2>&1 | tee "$LOG_DIR/put-get-tensor.log"
timeout --verbose --kill-after=5s 90s python "$P2P_REPO_ROOT/mooncake-wheel/tests/test_put_get_tensor.py" -v TestCodecInference \
    2>&1 | tee "$LOG_DIR/structured-codecs.log"
timeout --verbose --kill-after=5s 300s python "$P2P_TEST_DIR/async_store_integration.py" \
    2>&1 | tee "$LOG_DIR/async-store.log"
