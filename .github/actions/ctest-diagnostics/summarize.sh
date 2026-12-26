#!/usr/bin/env bash

set -euo pipefail

if [[ $# -ne 3 ]]; then
    echo "Usage: $0 <summary-title> <failed-tests-log> <last-test-log>" >&2
    exit 2
fi

: "${GITHUB_STEP_SUMMARY:?GITHUB_STEP_SUMMARY must be set}"

readonly SUMMARY_TITLE="$1"
readonly FAILED_TESTS_LOG="$2"
readonly LAST_TEST_LOG="$3"

{
    echo "## $SUMMARY_TITLE"
    echo

    if [[ -s "$FAILED_TESTS_LOG" ]]; then
        echo "### Failed CTest targets"
        echo '```text'
        cat "$FAILED_TESTS_LOG"
        echo '```'
    fi

    if [[ -s "$LAST_TEST_LOG" ]]; then
        failed_cases=$(grep -E '^\[  FAILED  \]' "$LAST_TEST_LOG" |
            sed -E \
                -e '/^\[  FAILED  \] [0-9]+ tests?, listed below:$/d' \
                -e 's/ \([0-9]+ ms\)$//' |
            sort -u || true)
        if [[ -n "$failed_cases" ]]; then
            echo "### Failed test cases"
            echo '```text'
            echo "$failed_cases"
            echo '```'
        fi

        failure_context=$(grep -n -B2 -A8 -E \
            -e ':[0-9]+: Failure$' \
            -e 'Assertion .* failed\.$' \
            -e '(ERROR|WARNING): (AddressSanitizer|LeakSanitizer|ThreadSanitizer|UndefinedBehaviorSanitizer)' \
            -e 'runtime error:|Segmentation fault|terminate called' \
            "$LAST_TEST_LOG" | sed -n '1,200p' || true)
        if [[ -n "$failure_context" ]]; then
            echo "### Failure context"
            echo '```text'
            echo "$failure_context"
            echo '```'
        fi
    else
        echo "CTest did not produce LastTest.log. Check the failed step for setup errors."
    fi

    echo
    echo "Download the CTest diagnostics artifact for the complete log and JUnit report."
} >> "$GITHUB_STEP_SUMMARY"

# Emit concise workflow error annotations (max 5) so PR comment reporters can
# surface failing test names via the Checks Annotations API without downloading
# untrusted build artifacts.
emitted=0
if [[ -s "$LAST_TEST_LOG" ]]; then
    while IFS= read -r line; do
        [[ -z "$line" ]] && continue
        echo "::error title=Failed CTest::${line}"
        emitted=$((emitted + 1))
        if [[ "$emitted" -ge 5 ]]; then
            break
        fi
    done < <(grep -E '^\[  FAILED  \]' "$LAST_TEST_LOG" |
        sed -E \
            -e '/^\[  FAILED  \] [0-9]+ tests?, listed below:$/d' \
            -e 's/^\[  FAILED  \] //' \
            -e 's/ \([0-9]+ ms\)$//' |
        sort -u || true)
fi

if [[ "$emitted" -eq 0 && -s "$FAILED_TESTS_LOG" ]]; then
    while IFS= read -r line; do
        [[ -z "$line" ]] && continue
        echo "::error title=Failed CTest::${line}"
        emitted=$((emitted + 1))
        if [[ "$emitted" -ge 5 ]]; then
            break
        fi
    done < <(sed 's/^[0-9]*://' "$FAILED_TESTS_LOG" | head -n 5)
fi
exit 0
