# Mooncake x TokenSpeed Integration

[TokenSpeed](https://github.com/lightseekorg/tokenspeed) uses Mooncake Store
to share cached prefixes across requests and Transfer Engine to move KV
pages between engines serving the same request.

| Goal | Component | Single-host setup |
| --- | --- | --- |
| [Reuse prefixes after a restart](#shared-l3-kv-cache) | Mooncake Store | One GPU, DRAM, TCP |
| [Split prefill and decode (PD)](#pd-disaggregation) | Transfer Engine | Two GPUs, RDMA |

## Installation

On a Linux host with CUDA 13, activate a fresh Python 3.11–3.13 environment
and install the TokenSpeed nightly used by these examples.

```bash
python -m pip install "tokenspeed==0.1.1.post20261222" \
  --extra-index-url https://lightseek.org/whl/nightly
python -m pip check
```

Use the same environment in each terminal. The CUDA installation includes
the SMG gateway and `tokenspeed-mooncake`, which supplies
`libmooncake_store.so` for L3 and the TokenSpeed-specific
`libtokenspeed_transfer_engine.so` for PD.
See [TokenSpeed installation](https://lightseek.org/tokenspeed/guides/getting-started)
for other platforms.

Both examples serve `Qwen/Qwen3-0.6B` on port `8000`. Run one example at a
time and start each long-running process in a separate terminal.

## Shared L3 KV cache

TokenSpeed checks the GPU cache (L1) and pinned host memory (L2) before
fetching missing prefix blocks from Mooncake Store (L3). The Store master
tracks objects. A separate provider holds the bytes so that they survive
a TokenSpeed restart.

### Start the master and storage provider

Start the master in the first terminal.

```bash
mooncake_master --rpc_address=127.0.0.1 --port=50051
```

Once the master is listening, contribute 4 GB of DRAM from the second
terminal. `P2PHANDSHAKE` lets the peers exchange transfer metadata directly.

```bash
mooncake_client --host=127.0.0.1 \
  --master_server_address=127.0.0.1:50051 \
  --metadata_server=P2PHANDSHAKE --protocol=tcp \
  --global_segment_size=4GB
```

### Connect TokenSpeed to the Store

Start the server in a third terminal. L3 requires host L2 and a single
pipeline stage. `--kvstore-size` sets the L2 budget in GB per rank.
With `global_segment_size` set to `0`, the engine uses the provider's
storage without contributing another segment.

```bash
CUDA_VISIBLE_DEVICES=0 ts serve Qwen/Qwen3-0.6B \
  --host 127.0.0.1 --port 8000 \
  --enable-metrics --metrics-port 9100 \
  --kvstore-size 2 --kvstore-storage-backend mooncake \
  --kvstore-storage-backend-extra-config '{
    "master_server_address": "127.0.0.1:50051",
    "local_hostname": "127.0.0.1",
    "metadata_server": "P2PHANDSHAKE",
    "protocol": "tcp",
    "global_segment_size": 0
  }'
```

### Verify an L3 read

Wait for `/readiness` to return HTTP 200, then send a prompt long enough
to fill several KV pages.

```bash
curl -fsS http://127.0.0.1:8000/readiness
python - <<'PY'
import requests

prompt = "The train leaves at noon. " * 128 + "When does the train leave?"
response = requests.post(
    "http://127.0.0.1:8000/v1/chat/completions",
    json={
        "model": "Qwen/Qwen3-0.6B",
        "messages": [{"role": "user", "content": prompt}],
        "max_tokens": 32,
        "temperature": 0,
    },
    timeout=60,
)
response.raise_for_status()
print(response.json()["choices"][0]["message"])
PY
```

Check the engine's successful L3 operations.

```bash
curl -fsS http://127.0.0.1:9100/metrics | \
  grep '^tokenspeed:l3_io_keys_total{' | grep 'result="success"'
```

1. Wait for a positive count with `kind="put"`. Writes complete asynchronously.
2. Restart only `ts serve` with the same arguments. Leave the master and
   provider running. This starts the engine with empty L1 and L2 caches.
3. Repeat the request and metrics check. A positive `kind="get"` count
   confirms that the new engine read blocks from Mooncake Store.

If the GET count stays at zero, check that the prompt, checkpoint, tenant,
and cache layout match across runs. Avoid a full cache flush during this
test because it can also remove the shared objects.

For multi-host deployments, use reachable addresses for the master,
provider, and each engine's `local_hostname`.
See [Store deployment](../mooncake-store-deployment-guide.md) and
[TokenSpeed cache tiers](https://lightseek.org/tokenspeed/configuration/cache-tiers).

## PD disaggregation

The SMG gateway routes each request to two headless TokenSpeed engines.
The prefill engine sends KV pages directly to the decode engine through
Mooncake Transfer Engine. This path needs no Store master or storage provider.

On GPUs, TokenSpeed selects RDMA for the transfer. It detects network
adapters automatically. To select a specific adapter, pass
`--disaggregation-ib-device mlx5_0` with the local device name to each
engine. See [PD transport requirements](https://lightseek.org/tokenspeed/configuration/pd-transport).

### Start the gateway and engines

Start SMG first. It accepts HTTP requests on port `8000` and listens for
prefill and decode handshakes on TCP ports `31000` and `31001`, respectively.

```bash
smg launch --backend tokenspeed --pd-disaggregation \
  --model-path Qwen/Qwen3-0.6B --tokenizer-path Qwen/Qwen3-0.6B \
  --prefill tcp://127.0.0.1:31000 --decode tcp://127.0.0.1:31001 \
  --host 127.0.0.1 --port 8000
```

Start prefill on GPU 0. This example disables host caching on both engines
to isolate the transfer path.

```bash
CUDA_VISIBLE_DEVICES=0 ts serve --headless --model Qwen/Qwen3-0.6B \
  --disaggregation-mode prefill --disaggregation-transfer-backend mooncake \
  --disaggregation-bootstrap-port 8998 --disable-kvstore \
  --dist-init-addr 127.0.0.1:12579 --zmq-engine-index 0 \
  --data-parallel-address 127.0.0.1 --data-parallel-rpc-port 31000 \
  --enable-metrics --metrics-port 9100
```

Start decode on GPU 1. Give each engine its own `--dist-init-addr` on
a shared host.

```bash
CUDA_VISIBLE_DEVICES=1 ts serve --headless --model Qwen/Qwen3-0.6B \
  --disaggregation-mode decode --disaggregation-transfer-backend mooncake \
  --disable-kvstore \
  --dist-init-addr 127.0.0.1:13580 --zmq-engine-index 0 \
  --data-parallel-address 127.0.0.1 --data-parallel-rpc-port 31001
```

### Verify the transfer

Once the gateway reports ready, send a request to the gateway and check
the bytes sent by the prefill engine.

```bash
curl -fsS http://127.0.0.1:8000/readiness
curl -fsS http://127.0.0.1:8000/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -d '{
    "model": "Qwen/Qwen3-0.6B",
    "messages": [{"role": "user", "content": "Name three planets."}],
    "max_tokens": 64,
    "temperature": 0
  }'
curl -fsS http://127.0.0.1:9100/metrics | \
  grep '^tokenspeed:kv_transfer_size_bytes_total{'
```

Look for a completion in `choices` and an increase in the transfer counter
for an uncached prompt. If the gateway stays unready, match each engine's
`--data-parallel-rpc-port` to its gateway endpoint.

### Combine PD with L3 or a separate encoder

- **Shared prefixes.** Start the [L3 master and provider](#shared-l3-kv-cache).
  On the prefill engine, replace `--disable-kvstore` with the three
  `--kvstore-*` options from the L3 example. Keep the decode command
  unchanged. Prefill can now fetch prefixes from the Store before sending
  KV pages to decode.
- **Encode, prefill, and decode (EPD).** For a vision model, use
  `--epd-disaggregation` and an `--encode` endpoint on SMG. Add a headless
  engine with `--disaggregation-mode encode` to send embeddings to prefill.
  See [TokenSpeed disaggregated serving](https://lightseek.org/tokenspeed/serving/disaggregation)
  for the complete EPD and multi-host commands.
