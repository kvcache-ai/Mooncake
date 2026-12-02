#!/usr/bin/env bash
set -euo pipefail

fail() { echo "::error::$*" >&2; exit 1; }

cleanup_container() {
    local status=0
    docker stop --time 10 "$container_id" || status=1
    docker inspect "$container_id" > "$run_directory/output/container-final.json" || status=1
    if [ "$(docker inspect --format '{{.State.Running}}' "$container_id")" != false ]; then
        echo "Container processes were not released" >&2
        status=1
    fi
    docker rm "$container_id" || status=1
    docker info >/dev/null || status=1
    if docker inspect "$container_id" >/dev/null 2>&1; then
        echo "Current run container was not removed" >&2
        status=1
    fi
    return "$status"
}

cleanup() {
    local status=$? cleanup_status=0
    trap - EXIT INT TERM
    if [ -n "$container_id" ]; then
        cleanup_container || cleanup_status=1
    fi
    printf '{"cleanup_status":%d,"suite_status":%d}\n' "$cleanup_status" "$status" \
        > "$run_directory/output/cleanup.json"
    if [ "$cleanup_status" -ne 0 ]; then exit 1; fi
    exit "$status"
}

run_model_tests() {
        [ "${RUN_MODEL_TESTS:-false}" = true ] || return 0
        : "${XPU_APP_IMAGE:?Missing pinned XPU application image}"
    : "${RUNNER_TOOL_CACHE:?Missing persistent runner tool cache}"
        [[ "$XPU_APP_IMAGE" =~ @sha256:[0-9a-f]{64}$ ]] || \
                fail "Application image must be digest-pinned"

    local model_cache_directory
    model_cache_directory="$RUNNER_TOOL_CACHE/mooncake-xpu-model-cache"
    mkdir -p "$model_cache_directory"
    model_cache_directory=$(realpath "$model_cache_directory")
        echo "Running optional XPU model smoke tests with $XPU_APP_IMAGE"
        docker pull "$XPU_APP_IMAGE"
        docker image inspect "$XPU_APP_IMAGE" > "$run_directory/output/xpu-app-image.json"
        timeout --signal=TERM --kill-after=30s 145m docker run --rm \
                --label "mooncake.xpu.run=$GITHUB_RUN_ID-$GITHUB_RUN_ATTEMPT" \
                --user "$(id -u):$(id -g)" --cap-drop ALL \
                --security-opt no-new-privileges \
                --security-opt "seccomp=$run_directory/output/seccomp.json" \
                --network bridge --ipc private --shm-size 8g \
                --pids-limit 4096 --ulimit core=0 \
                "${device_args[@]}" \
                --mount "type=bind,src=$run_directory/bundle,dst=/bundle,readonly" \
                --mount "type=bind,src=$control_directory,dst=/control,readonly" \
                --mount "type=bind,src=$model_cache_directory,dst=/cache" \
                --mount "type=bind,src=$run_directory/output,dst=/output" \
                --env "ZE_AFFINITY_MASK=$ZE_AFFINITY_MASK" \
                --env ONEAPI_DEVICE_SELECTOR=level_zero:gpu \
                --env ZE_FLAT_DEVICE_HIERARCHY=FLAT \
                --env MC_USE_TENT=1 --env MOONCAKE_STORE_BACKEND=cpp \
                --env PROTOCOL=tcp --env MC_METADATA_SERVER=P2PHANDSHAKE \
                --env LOCAL_HOSTNAME=127.0.0.1 --env MASTER_SERVER=127.0.0.1:50051 \
                --env MOONCAKE_LOCAL_HOSTNAME=127.0.0.1 \
                --env CCL_KVS_IFACE=lo --env GLOO_SOCKET_IFNAME=lo \
                --env MC_FORCE_TCP=1 \
                --env 'MC_TENT_CONF={"transports":{"xpu":{"disable_ipc":true}}}' \
                --env HF_HOME=/cache/huggingface --env VLLM_CACHE_ROOT=/cache/vllm \
                --env OMP_NUM_THREADS=2 --env MKL_NUM_THREADS=2 \
                --env OPENBLAS_NUM_THREADS=2 --env NUMEXPR_NUM_THREADS=2 --env RAYON_NUM_THREADS=2 \
                --env HOME=/tmp/home --workdir /tmp \
                --entrypoint /bin/bash "$XPU_APP_IMAGE" -c '
                    set -euo pipefail
                    mkdir -p "$HOME" /tmp/native
                    tar -xzf /bundle/native-tests.tar.gz -C /tmp/native
                    native=/tmp/native/native-tests
                      model=Qwen/Qwen2.5-0.5B-Instruct
                      revision=7ae557604adf67be50417f59c2c2f167def9a775
                    python_prefix=$(python3 -c "import sys; print(sys.prefix)")
                    export LD_LIBRARY_PATH="$native/lib:$python_prefix/lib:/usr/local/lib:${LD_LIBRARY_PATH:-}"
                    python3 -m pip install --no-index --ignore-installed \
                        --find-links "$native/python-deps" --target /tmp/xpu-installed \
                        /bundle/*.whl
                      export PYTHONPATH="/control/xpu:/tmp/xpu-installed"
                    master=$(find /tmp/xpu-installed/mooncake -maxdepth 1 -name mooncake_master -type f -print -quit)
                    test -x "$master"
                      python3 /control/xpu/vllm_store_smoke.py \
                        --model "$model" --revision "$revision" --master-bin "$master" --protocol tcp \
                        2>&1 | tee /output/xpu-model-store.log
                    grep -Fx "PASS: vLLM-XPU prefill -> Mooncake Store -> decode" /output/xpu-model-store.log
                      python3 /control/xpu/vllm_store_pd_smoke.py \
                        --model "$model" --revision "$revision" --master-bin "$master" --protocol tcp \
                        --prefill-xpu 0 --decode-xpu 1 \
                        2>&1 | tee /output/xpu-model-pd.log
                    grep -Fx "PASS: vLLM-XPU prefill (XPU A) -> Mooncake Store -> decode (XPU B)" /output/xpu-model-pd.log
                '
}

run() {
    [ "$(git -C xpu-tested-source rev-parse HEAD)" = "$CHECKOUT_SHA" ] || \
        fail "Checked out source differs from requested SHA"
    local source_directory control_directory
    source_directory=$(realpath "$GITHUB_WORKSPACE/xpu-tested-source")
    control_directory=$(realpath "$(dirname "${BASH_SOURCE[0]}")/..")
    exec > >(tee "$run_directory/output/runner.log") 2>&1

    [ "$(id -u)" -ne 0 ] || fail "XPU runner must not run as root"
    : "${ZE_AFFINITY_MASK:?Set a host-owned two-GPU ZE_AFFINITY_MASK}"
    : "${XPU_IMAGE:?Missing pinned runtime image}"
    : "${CHECKOUT_SHA:?Missing requested SHA}"
    [[ "$ZE_AFFINITY_MASK" =~ ^(0|[1-9][0-9]*),(0|[1-9][0-9]*)$ ]] || \
        fail "ZE_AFFINITY_MASK must select two whole devices, not subdevices"
    [ "${BASH_REMATCH[1]}" != "${BASH_REMATCH[2]}" ] || fail "Affinity must select distinct GPUs"
    [[ "$XPU_IMAGE" =~ @sha256:[0-9a-f]{64}$ ]] || fail "Runtime image must be digest-pinned"
    for command in docker python3 timeout; do
        command -v "$command" >/dev/null || fail "Missing runner command: $command"
    done

    local devices device_args=() device
    mapfile -t devices < <(compgen -G '/dev/dri/renderD*' || true)
    [ "${#devices[@]}" -ge 2 ] || fail "At least two GPU render nodes are required"
    for device in "${devices[@]}"; do
        [[ "$device" =~ ^/dev/dri/renderD[0-9]+$ ]] && [ -c "$device" ] \
            || fail "Not a GPU render character device: $device"
        device_args+=(--device "$device" --group-add "$(stat -c %g "$device")")
    done
    python3 "$control_directory/e2e/python/verify_xpu_ci.py" seccomp "$run_directory/output/seccomp.json"

    container_id=
    trap cleanup EXIT
    trap 'exit 130' INT
    trap 'exit 143' TERM

    docker pull "$XPU_IMAGE"
    docker image inspect "$XPU_IMAGE" > "$run_directory/output/image.json"
    container_id=$(docker create \
        --label "mooncake.xpu.run=$GITHUB_RUN_ID-$GITHUB_RUN_ATTEMPT" \
        --user "$(id -u):$(id -g)" --cap-drop ALL \
        --security-opt no-new-privileges \
        --security-opt "seccomp=$run_directory/output/seccomp.json" \
        --network none --ipc private --shm-size 2g \
        --pids-limit 2048 --ulimit core=0 \
        "${device_args[@]}" \
        --mount "type=bind,src=$run_directory/bundle,dst=/bundle,readonly" \
        --mount "type=bind,src=$source_directory,dst=/source,readonly" \
        --mount "type=bind,src=$control_directory,dst=/control,readonly" \
        --mount "type=bind,src=$run_directory/output,dst=/output" \
        --env "ZE_AFFINITY_MASK=$ZE_AFFINITY_MASK" \
        --env ONEAPI_DEVICE_SELECTOR=level_zero:gpu \
        --env ZE_FLAT_DEVICE_HIERARCHY=FLAT \
        --env MC_USE_TENT=1 --env MOONCAKE_STORE_BACKEND=cpp \
        --env PROTOCOL=tcp --env MC_METADATA_SERVER=P2PHANDSHAKE \
        --env LOCAL_HOSTNAME=127.0.0.1 --env MASTER_SERVER=127.0.0.1:50051 \
        --env MOONCAKE_LOCAL_HOSTNAME=127.0.0.1 \
        --env CCL_KVS_IFACE=lo --env GLOO_SOCKET_IFNAME=lo \
        --env PYTHONOPTIMIZE=0 --env PYTHONDONTWRITEBYTECODE=1 \
        --env TEST_TMPDIR=/output \
        --env "XPU_SOURCE_SHA=$CHECKOUT_SHA" --env "XPU_IMAGE=$XPU_IMAGE" \
        --env HOME=/tmp/home --workdir /tmp \
        --entrypoint /bin/bash "$XPU_IMAGE" -c '
          set -eo pipefail
                    collect_pid_diagnostics() {
                        local counter path line
                        {
                            printf "logical_cpus="
                            getconf _NPROCESSORS_ONLN || true
                            printf "process_limit="
                            ulimit -u
                            for counter in pids.current pids.peak pids.events pids.max; do
                                path="/sys/fs/cgroup/$counter"
                                if [[ ! -r "$path" ]]; then
                                    path="/sys/fs/cgroup/pids/$counter"
                                fi
                                printf "%s:\n" "$counter"
                                if [[ -r "$path" ]]; then
                                    while IFS= read -r line || [[ -n "$line" ]]; do
                                        printf "%s\n" "$line"
                                    done < "$path"
                                else
                                    printf "unavailable\n"
                                fi
                            done
                        } > /output/pids.log
                    }
                    finish() {
                        local status=$?
                        collect_pid_diagnostics || true
                        exit "$status"
                    }
                    trap finish EXIT
          mkdir -p "$HOME"
          python3 /control/e2e/python/verify_xpu_ci.py run /bundle /source /output
        ')
    timeout --signal=TERM --kill-after=30s 70m docker start --attach "$container_id"
    run_model_tests
}

recheck_cleanup() {
    local remaining
    remaining=$(docker ps -aq --no-trunc \
        --filter "label=mooncake.xpu.run=$GITHUB_RUN_ID-$GITHUB_RUN_ATTEMPT")
    docker info >/dev/null
    if [ -n "$remaining" ]; then
        while read -r container_id; do
            [[ "$container_id" =~ ^[0-9a-f]{64}$ ]] || fail "Invalid current-run container ID"
            cleanup_container
        done <<< "$remaining"
    fi
    echo '{"cleanup_recheck":"passed"}' > "$run_directory/output/cleanup-recheck.json"
}

case "${1:-}" in
    run|cleanup) ;;
    *) fail "Usage: $0 {run|cleanup}" ;;
esac
run_directory=$(realpath "$RUN_DIRECTORY")
mkdir -p "$run_directory/output"
case "$1" in
    run) run ;;
    cleanup) recheck_cleanup ;;
esac
