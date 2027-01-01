# EngramStore with SGLang

Use [Mooncake EngramStore](../../../design/store/engram.md) to serve the
N-gram embedding tables of Qwen4-Exp models such as Qwen3.8-Flash-Next.
Each SGLang engine runs inference and manages its own KV cache. You can
use EngramStore without a host KV pool or `--enable-hierarchical-cache`.

| Backend | Table placement | Requirements |
| --- | --- | --- |
| `local` (default when enabled) | Each engine keeps a full copy split across its tensor-parallel ranks. | Enough host RAM for the table and startup copies |
| `deepep_rdma` | Hosts share one copy. Each host stores a subset of hash heads and serves reads from its peers. | Mooncake Master, DeepEP and RDMA between hosts |

## Prepare each host

The examples use Linux and four CUDA GPUs per host. Use an SGLang build
that includes [PR #47673](https://github.com/sgl-project/sglang/pull/47673)
and a Mooncake checkout that includes [PR #5129](https://github.com/kvcache-ai/Mooncake/pull/5129).
Install the [build dependencies](../../../getting_started/build.md), then
run these commands from the Mooncake repository root in the SGLang environment.

```bash
python -m pip install '.[engram]' -Ccmake.define.USE_CUDA=ON
python -c 'from mooncake.engram import EngramStore, EngramStoreConfig'
python -c 'from mooncake import _engram_cuda'
sglang serve --help | grep -E -- '--enable-hi-engram|--hi-engram-config'
```

Check that the imports succeed and both flags appear. The `[engram]` extra
installs NumPy. The CUDA build supplies the local lookup extension.

## Run a local engine

Local mode runs without a Master. Replace the model path with your checkpoint
directory. `--enable-hi-engram` selects EngramStore. `--ple-offload-embedding`
enables Qwen's prefetch on a separate CUDA stream.

```bash
sglang serve --model-path /models/Qwen3.8-Flash-Next-FP8 \
  --tp-size 4 --ep-size 4 --port 30000 \
  --ple-offload-embedding --enable-hi-engram \
  --hi-engram-config \
    '{"backend":"local","local_dir":"/dev/shm/sglang-engram"}'
```

Omit `--hi-engram-config` to use these same defaults. Ensure the directory
has room for the table snapshots. CUDA pins the full snapshots in RAM, even
on a disk-backed filesystem. During startup, the loaded weights and snapshots
can coexist. SGLang releases the anonymous snapshots when workers exit.

## Share one copy across two hosts

Run one independent engine per host with the same model path, revision,
table layout and number of GPU workers. Use one pipeline stage and one model
replica per engine. `group_size` counts storage hosts, so four GPUs on each
of two hosts still means `group_size=2`.

1. Start one Master from the same Mooncake build on a host reachable from both
   engines. Keep it running. Engram uses the RPC port for placement and startup.

   ```bash
   mooncake_master --rpc_port=50051
   ```

2. On **both hosts**, prepare the [DeepEP build environment](https://github.com/deepseek-ai/DeepEP#requirements)
   with CUDA, PyTorch, Triton, a C++20 compiler, Ninja and NCCL with GIN/GDAKI
   support. Mooncake compiles the bridge at runtime from a DeepEP source
   checkout with its DeepJIT submodule initialized.

   Replace the example paths and Master hostname. Use the same NCCL library
   as PyTorch. If `MOONCAKE_CONFIG_PATH` or `SGLANG_HICACHE_MOONCAKE_CONFIG_PATH`
   is set, the file's `master_server_address` takes precedence over `MOONCAKE_MASTER`.

   ```bash
   export MOONCAKE_MASTER=master-host:50051
   export MOONCAKE_DEEPEP_ROOT=/opt/DeepEP
   export EP_NCCL_ROOT_DIR=/opt/nccl
   export NCCL_CUMEM_ENABLE=1

   ls "$MOONCAKE_DEEPEP_ROOT/csrc/kernels/engram/engram.hpp" \
      "$EP_NCCL_ROOT_DIR/include/nccl_device.h" \
      "$EP_NCCL_ROOT_DIR/lib/libnccl.so.2"
   python -c 'from mooncake._store import _EngramMasterClient'
   ```

3. Stop the local example if it is still running. Launch the following command
   on **both hosts**. The first engine waits for the second to join.

   ```bash
   sglang serve --model-path /models/Qwen3.8-Flash-Next-FP8 \
     --tp-size 4 --ep-size 4 --port 30000 \
     --ple-offload-embedding --enable-hi-engram \
     --hi-engram-config \
       '{"backend":"deepep_rdma","assignment":"auto","group_size":2}'
   ```

### Assign shards manually

For fixed placement, replace the JSON after `--hi-engram-config` on the first
host with the following object.

```json
{
  "backend": "deepep_rdma",
  "assignment": "manual",
  "group_size": 2,
  "group_id": "qwen",
  "shard_id": 0
}
```

On the second host, keep the same `group_id` and change only `shard_id` to
`1`. Omit both IDs in automatic mode. SGLang supplies worker identities and
lookup capacity in either mode.

## Verify the deployment

Check each engine's logs after warm-up. Local mode logs
`Mooncake Engram: published` with row counts. In remote mode, look for
the same group ID on both hosts and distinct `shard 0/2` and `shard 1/2`
entries. For a table with 24 heads the ranges are `[0,12)` and `[12,24)`.

Send a request on each host and check the response for generated `text`.

```bash
curl -fsS http://127.0.0.1:30000/generate \
  -H 'Content-Type: application/json' \
  -d '{
    "text": "The capital of France is",
    "sampling_params": {"temperature": 0, "max_new_tokens": 8}
  }'
```

If startup times out, check that both engines use the same Master endpoint
and checkpoint path. If hostnames collide, set a distinct, stable
`MOONCAKE_HOST_ID` on each host before launch. After a member fails, restart
all engines in the group to rebuild their communication state.
