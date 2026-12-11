#!/usr/bin/env bash

test_case_name="test_hicache_storage_mooncake_store_p2p"
TEST_TYPE="single"

BASE_DIR=${BASE_DIR:-$(cd "$(dirname "${BASH_SOURCE[0]}")" && cd .. && pwd)}
# shellcheck source=common.sh
. "${BASE_DIR}/scripts/common.sh"

run_test() {
    echo "===== Running SGLang HiCache with Store-P2P ====="
    local log_file="${BASE_DIR}/${TEST_CASE_RESULT_PATH}/${test_case_name}.log"

    ${docker_exec} "\
        export PYTHONPATH=/sgl-workspace/sglang/test/registered/hicache:\$PYTHONPATH && \
        export MOONCAKE_STORE_BACKEND=p2p PYTHONUNBUFFERED=1 && \
        cd /test_run/e2e/python && \
        python3 -m pytest test_hicache_storage_mooncake_backend.py -v -s --tb=long" \
        2>&1 | tee "$log_file"

    return "${PIPESTATUS[0]}"
}

parse() {
    local test_exit_code=$1
    if [[ "$test_exit_code" -eq 0 ]]; then
        save_test_result "$test_case_name" "Pass" "${BASE_DIR}/${TEST_CASE_RESULT_PATH}"
        return 0
    fi
    save_test_result "$test_case_name" "Fail" "${BASE_DIR}/${TEST_CASE_RESULT_PATH}"
    return 1
}

if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
    exit_code=0
    run_test || exit_code=$?
    parse "$exit_code"
fi
