# `master_trace_bench`

`master_trace_bench` benchmarks the Mooncake Master metadata and allocator path
using deterministic, SGLang-derived `ModelProfile` workloads. It requires no
inference engine or traffic recorder at runtime, scales linearly to 100M+ keys
via multi-stream cloning (`--amplify`), and ships with an A/B regression runner
(`master_trace_runner.py`) and gate (`master_trace_gate.py`).

Five profiles are converted from public traces and one is the original
single-node capture. `fast25-toolagent` (default) replays the FAST25 tool-agent
trace at gateway level — 50:50 read/write requests and 55:45 on keys — with
16 GiB segments, so the Master evicts throughout the run. `fast25-synthetic` and
`fast25-conversation` are the same conversion of the other two FAST25 traces;
`qwen-bailian-tob` and `freeinference-agent` replay a Qwen Bailian To-B trace and
the FreeInference agentic trace. `qwen3.5-9b-coldfill` is the original
single-node HiCache capture at about 95:5 `Put`:`Get`, used for the 100M-key
fill. `tools/trace_to_profile.py` regenerates every trace-derived profile from
its trace, and `--read_hit_ratio` overrides the share for a single run.

## Scope

- **What it measures**: Master RPC, metadata index, and virtual Memory Segment
  allocator throughput/latency under causal `BatchExistKey` →
  `BatchGetReplicaList` / `BatchPutStart` + `BatchPutEnd` workloads, including
  100M-key scale (`--amplify=100`, and `--amplify=94` on the cold-fill profile,
  which writes 1,073,077 keys per clone) and optional eviction churn.
- **What it does not measure**: KV payload data-plane transfer (segments are
  virtual address ranges). For end-to-end Store data-plane benchmarks, see
  [store_kv_bench.md](store_kv_bench.md).

## Quick Start

### 1. Build

Configure CMake with `-DBUILD_BENCHMARK=ON` (if not already enabled) and build
both `mooncake_master` and `master_trace_bench`:

```bash
cmake --build build --target mooncake_master master_trace_bench -j
```

### 2. List available model profiles

`master_trace_bench` auto-detects `mooncake-store/benchmarks/profiles/` from
any working directory:

```bash
./build/mooncake-store/benchmarks/master_trace_bench --list_models
```

### 3. Run an A/B regression check (base vs. current Master)

`master_trace_runner.py` starts a fresh loopback Master per run, interleaves
base and current runs, writes medians, and evaluates the regression gate:

```bash
python3 mooncake-store/benchmarks/master_trace_runner.py \
  --base-master ./build-base/mooncake-store/src/mooncake_master \
  --current-master ./build/mooncake-store/src/mooncake_master \
  --bench ./build/mooncake-store/benchmarks/master_trace_bench \
  --result-dir /tmp/trace-run \
  --amplify 2 --speed 0 --runs 3
```

## Common Scenarios

### 1. Single-clone or small multi-clone standalone run

Start a Master on loopback with eviction enabled:

```bash
./build/mooncake-store/src/mooncake_master \
  --rpc_port=50051 --rpc_address=127.0.0.1 \
  --metrics_port=51051 --metrics_host=127.0.0.1 \
  --rpc_thread_num=16 --memory_allocator=offset \
  --eviction_high_watermark_ratio=0.7 \
  --allow_evict_soft_pinned_objects=false
```

Run in unpaced saturation mode (`--speed=0`, recommended for throughput/A/B
comparisons) or paced mode (`--speed=1`, preserves synthesized arrival cadence):

```bash
./build/mooncake-store/benchmarks/master_trace_bench \
  --master=127.0.0.1:50051 --model=fast25-toolagent \
  --seed=42 --amplify=1 --speed=0
```

The bench defaults (`--segment_bytes=17179869184`, eviction on) make one clone
outgrow its 16 GiB segment past the 11.2 GiB watermark, so the Master evicts
continuously and the run exercises the eviction path. For a fully resident
single clone, use the cold-fill profile with 64 GiB segments and a watermark of
`1.0`:

```bash
./build/mooncake-store/benchmarks/master_trace_bench \
  --master=127.0.0.1:50051 --model=qwen3.5-9b-coldfill \
  --seed=42 --amplify=1 --speed=0 \
  --segment_bytes=68719476736 --noallow_eviction
```

For multi-stream concurrency (`--amplify=2` or `3`), add `--clone_spread_us=1000`
so clones do not issue identical batches in lockstep.

### 2. 100M-key Memory Segment run (`--amplify=94`)

The cold-fill profile writes 95:5 with no eviction, so it needs 64 GiB virtual
segments and a Master watermark of 1.0. With `qwen3.5-9b-coldfill` (`1,073,077`
keys/clone), `--amplify=94` creates **100,869,238 keys** across 94 disjoint
64 GiB virtual Memory Segments (5.88 TiB virtual capacity). Start Master with
64 RPC threads on a host with at least ~160 GiB free RAM (~140 GiB peak Master
RSS observed on Linux x86_64 at 100.87M keys):

```bash
./build/mooncake-store/src/mooncake_master \
  --rpc_port=50051 --rpc_address=127.0.0.1 \
  --metrics_port=51051 --metrics_host=127.0.0.1 \
  --rpc_thread_num=64 --memory_allocator=offset \
  --eviction_high_watermark_ratio=1.0 \
  --allow_evict_soft_pinned_objects=false \
  --put_start_release_timeout_sec=7200

./build/mooncake-store/benchmarks/master_trace_bench \
  --master=127.0.0.1:50051 --model=qwen3.5-9b-coldfill \
  --seed=42 --amplify=94 --speed=0 \
  --segment_bytes=68719476736 --noallow_eviction \
  --clone_spread_us=1000 --rpc_timeout_ms=60000 \
  --result_file=/tmp/qwen3.5-9b-coldfill-94clones.json
```

Progress is logged to stderr every 30 seconds (`--progress_interval_sec`).
An unpaced 94-clone run takes ~28 minutes (1,670 s, 548 batch RPC/s) on a
180-core Linux host; graceful `mooncake_master` shutdown after 100M keys can
take several minutes, so `master_trace_runner.py` escalates to `SIGKILL` after
`--stop-timeout` (default 60 s) to avoid hanging multi-run sweeps.

`--put_start_release_timeout_sec=7200` is what makes a fill this long finish:
with the Master default of 600 s, the stale-put release fires mid-run and a
later causal read of a key written in the first seconds returns
`REPLICA_IS_NOT_READY` (`-703`), which stops the benchmark (observed at 616.9 s /
32.4M keys and at 617.7 s / 33.4M keys). Keep the timeout above the run length.

### 3. Trace-replay A/B regression (default)

The defaults replay `fast25-toolagent`: 50% of read/write batches are reads,
16 GiB segments force eviction, and the Master runs with watermark `0.7`:

```bash
python3 mooncake-store/benchmarks/master_trace_runner.py \
  --base-master ./build-base/mooncake-store/src/mooncake_master \
  --current-master ./build/mooncake-store/src/mooncake_master \
  --bench ./build/mooncake-store/benchmarks/master_trace_bench \
  --result-dir /tmp/trace-toolagent \
  --amplify 2 --speed 0 --runs 3
```

Those are the runner defaults (`--model fast25-toolagent`, 16 GiB segments,
watermark `0.7`, eviction on, `--eviction-worker-threads 4` forwarded to the
Master). For the cold-fill path instead, select the
captured profile with 64 GiB segments, no eviction and a `1.0` watermark, so the
write and allocator paths are gated without eviction in play:

```bash
python3 mooncake-store/benchmarks/master_trace_runner.py \
  --base-master ./build-base/mooncake-store/src/mooncake_master \
  --current-master ./build/mooncake-store/src/mooncake_master \
  --bench ./build/mooncake-store/benchmarks/master_trace_bench \
  --result-dir /tmp/trace-fill \
  --model qwen3.5-9b-coldfill --segment-bytes 68719476736 \
  --eviction-high-watermark-ratio 1.0 --no-allow-eviction \
  --amplify 2 --speed 0 --runs 3
```

When `--allow_eviction` is on:
- `BatchExistKey` filters out evicted keys before issuing `BatchGetReplicaList`.
- A read batch whose keys were all evicted still counts in `read_attempts` and
  is counted in `read_evicted` with no `Get` issued; `read_evicted_ratio`
  reports that share of read batches.
- Keys that disappear between the causal `Exist` and the `Get` are counted in
  `read_evicted_keys` rather than fatal `missing`, while real RPC/transport
  errors still fail the run.
- `ops_per_second` counts `attempted_ops`, so the throughput of a run does not
  shrink when eviction removes read batches; `completed_ops_per_second` counts
  the RPC batches actually issued.

### 4. Read/write mix sweep

`--read_hit_ratio` overrides the profile share without editing JSON, which is
useful for a cache warmed by a preceding run or for a deployment with a
different hit rate. The value must stay below `0.95 - prefix_probe_ratio`: `0.95`
for the trace profiles (`prefix_probe_ratio` is `0`, and 0.95 keeps the remaining
5% of batches as writes) and `0.89` for the cold-fill profile
(`prefix_probe_ratio` `0.06`):

```bash
./build/mooncake-store/benchmarks/master_trace_bench \
  --master=127.0.0.1:50051 \
  --seed=42 --amplify=2 --speed=0 --read_hit_ratio=0.7
```

The effective value lands in the result JSON and in the plan-parity fields, so
the gate rejects an A/B pair whose two sides used different mixes.

### 5. Sweep every shipped profile

`tools/run_suite.py` runs the A/B gate once per profile and records each verdict
in one `suite.json`, so a change can be checked against every shipped scenario in
one command:

```bash
python3 mooncake-store/benchmarks/tools/run_suite.py \
  --suite-result-dir /tmp/trace-suite --runs 3 \
  --models fast25-toolagent,fast25-synthetic,fast25-conversation,qwen-bailian-tob,freeinference-agent \
  --base-master ./build-base/mooncake-store/src/mooncake_master \
  --current-master ./build/mooncake-store/src/mooncake_master \
  --bench ./build/mooncake-store/benchmarks/master_trace_bench \
  --amplify 4 --speed 0
```

Suite flags go before `--models`; everything the suite does not recognise is
forwarded to the runner unchanged (a leading `--` is also accepted, for
readability), and each profile gets its own port pair. The command exits with
the worst verdict of the suite (`0` pass, `1` regression, `3` inconclusive, `2`
invalid, which also covers a profile whose runner crashed or wrote no
`gate.json`). Every profile in a sweep shares one set of runner flags, so
`qwen3.5-9b-coldfill` stays out: that fill wants 64 GiB segments at watermark
`1.0` with eviction off (scenario 2), which no trace profile uses.

## Built-in Profiles

`--model` names a file in `mooncake-store/benchmarks/profiles/`, and the file
stem must equal the `model` field. Five profiles are converted from public
traces and one is the original single-node capture:

| Profile | Trace | Read share | Use |
|---|---|---|---|
| `fast25-toolagent` (default) | `FAST25-release/traces/toolagent_trace.jsonl` | 50% of batches, 55% of keys | agent traffic; eviction regression |
| `fast25-synthetic` | `FAST25-release/traces/synthetic_trace.jsonl` | 30% of batches, 59% of keys | synthetic prefix-reuse traffic |
| `fast25-conversation` | `FAST25-release/traces/conversation_trace.jsonl` | 50% of batches, 36% of keys | multi-turn conversation traffic |
| `qwen-bailian-tob` | `qwen_traceB_blksz_16.jsonl` from `alibaba-edu/qwen-bailian-usagetraces-anon` (Apache 2.0) | 51% of batches, 54% of keys | production task-automation traffic |
| `freeinference-agent` | `release/2026-08-30_2026-09-05/traces/2026-08-30.jsonl.zst` from `harvardMadsys/freeinference_agentic_trace` (CC BY 4.0) | 35% of batches, 82% of keys | read-dominant agent sessions |
| `qwen3.5-9b-coldfill` | private HiCache capture | 5% of batches | cold-fill write path; 100M-key fill |

Read share is the per-batch probability the plan uses (`read_hit_ratio`); the
key share is what that probability produces once the mean batch sizes are
applied. All trace profiles set `keys_per_clone` to `1000000`, so one clone
writes `22.89 GiB` of objects and `--amplify=100` reaches 100M keys.

The FAST25 traces ship in this repository under `FAST25-release/traces/`; the
Bailian and FreeInference traces stay in their own repositories, and
`--trace-url` in the profile provenance records where they live. The Bailian
file is a Git LFS pointer in Git, so fetch it from the media host:
`https://media.githubusercontent.com/media/alibaba-edu/qwen-bailian-usagetraces-anon/main/qwen_traceB_blksz_16.jsonl`

`tools/trace_to_profile.py` replays a trace and writes the profile. The
`provenance` object in every generated profile records the trace name, its
sha256, the row count, the replay mode and the seed, so a profile can be
regenerated byte for byte with the matching converter version. Use version 2
to reproduce the checked-in FAST'25 profiles. Version 3 corrects the hot
fraction for whole-page expansion and preserves large block IDs at integer
scales.

```bash
python3 mooncake-store/benchmarks/tools/trace_to_profile.py \
  --trace FAST25-release/traces/toolagent_trace.jsonl \
  --name fast25-toolagent \
  --out mooncake-store/benchmarks/profiles \
  --trace-block-tokens 512 --page-tokens 64 --global-share 0.5 \
  --keys-per-clone 1000000 --source FAST25 \
  --licence "see the Mooncake FAST25-release directory" \
  --trace-url FAST25-release/traces/toolagent_trace.jsonl --expect-req 50:50
```

`fast25-synthetic` and `fast25-conversation` are the same command with the
matching trace name and `--expect-req 68:32` and `--expect-req 50:50`.
`--expect-req` and `--expect-key` take the trace's `Put:Get` mix, so the read
share is the second number.

`--trace-block-tokens` is the trace's own block size (512 for the FAST'25
traces, 16 for Bailian and FreeInference) and `--page-tokens` the page the
profile targets; every batch is scaled by their ratio, because the plan issues
one operation per page. `--keys-per-clone` pins the clone so a profile's size
does not drift with the trace, and `--global-share` sizes the replay cache as a
share of the distinct keys (`1.0` keeps every key, and then no earlier write is
ever re-issued). `hot_key_fraction` comes from the replay as well: it is the
smallest share of the written pages that covers 80% of the read hits.
When a trace block spans a whole number of pages, each hit counts once
per page. Only some pages of the last block may be needed to reach 80%.
For non-integral ratios the converter retains its approximate grouping by
scaled block ID, which can depend on how IDs are numbered.

`--timestamp-unit
{s,ms,us}` matches the trace's clock
(Bailian's clock is in seconds; FAST'25 and FreeInference are in
milliseconds), `--limit-sessions` caps how much of a session trace is
replayed, and `--max-batch-keys` splits a request that would otherwise become
one enormous batch (the FreeInference agent trace has requests with 16,437
blocks):

```bash
python3 mooncake-store/benchmarks/tools/trace_to_profile.py \
  --trace freeinference-2026-08-30.jsonl.zst \
  --format freeinference \
  --name freeinference-agent --out mooncake-store/benchmarks/profiles \
  --trace-block-tokens 16 --page-tokens 64 --l3-filter --session-field session_id \
  --nodes 8 --local-share 0.03 --sticky 0.65 --global-share 0.5 --seed 42 \
  --keys-per-clone 1000000 --max-batch-keys 1024 \
  --source "FreeInference agentic trace" --licence CC-BY-4.0 \
  --trace-url https://huggingface.co/datasets/harvardMadsys/freeinference_agentic_trace/resolve/main/release/2026-08-30_2026-09-05/traces/2026-08-30.jsonl.zst \
  --expect-req 74:26
```

`--l3-filter` adds a two-level replay: `--nodes` node-local LRUs of
`--local-share` (3%) of the distinct keys, `--sticky` (0.65) session-sticky
routing keyed on `--session-field`, and a global L3 LRU of `--global-share`
(50%). A request's node-local prefix hits are absorbed by the node and never
reach L3; only the suffix the node cannot serve is looked up in the L3, and a
block counts as a write only when the L3 also evicted it. That is the traffic
the L3 Master actually sees. A session trace is merged across sessions by
`start_ms` before any gap is measured, so `arrival_us` is the cluster
inter-arrival rather than one conversation's turn think time. The FAST25 traces
carry no session id, so they support the gateway replay only.

The Bailian trace is a flat `hash_ids` file whose clock is in seconds:

```bash
python3 mooncake-store/benchmarks/tools/trace_to_profile.py \
  --trace qwen_traceB_blksz_16.jsonl \
  --name qwen-bailian-tob --out mooncake-store/benchmarks/profiles \
  --trace-block-tokens 16 --page-tokens 64 --global-share 0.5 \
  --keys-per-clone 1000000 --timestamp-unit s \
  --source "Alibaba Qwen Bailian usage traces" --licence Apache-2.0 \
  --trace-url https://media.githubusercontent.com/media/alibaba-edu/qwen-bailian-usagetraces-anon/main/qwen_traceB_blksz_16.jsonl \
  --expect-req 49:51
```

Every read and every write issues a `BatchExistKey` first, so `Get` is about 25%
of all operations on `fast25-toolagent` and under 3% on the cold-fill profile.

The cold-fill profile encodes empirical distributions extracted offline from real
Qwen3.5-9B SGLang HiCache runs (TP=1, 64-token pages, 96 unique 3.8K-token
prompts + 16 reused prefixes). The capture is a **cold start**: single-node
HiCache keeps hot prefix reads in L1/L2, so the traffic that reaches the L3
Master is write-heavy — about 95% `Put` against 5% `Get`. That is what
`qwen3.5-9b-coldfill` reproduces, and it is the right stress for the write and
allocator paths and for building toward 100M keys. The trace-derived profiles
carry the read/write mixes instead, so a cache optimization is gated on both.

- **Geometry & sizing**: on the cold-fill profile, 32 layers (8 full-attention),
  4 KV heads, 256 head dim, bfloat16, 2 MiB KV page, 64-byte hash-length keys,
  and 24 KiB (`24576` B) default allocated object size (the captured run
  averaged `25,777` B per key over `1,851,985` keys; override with
  `--object_bytes`). The trace-derived profiles carry their own batch sizes and
  object geometry.
- **Stream mix**: with `r` drawn uniformly in `[0, 1)` per batch,
  `r < prefix_probe_ratio` issues a prefix-tree probe,
  `r < prefix_probe_ratio + read_hit_ratio` issues an `Exist` → `Get` hit pair,
  and the remainder issues an `Exist` → `PutStart` + `PutEnd` miss-write pair.
  `--read_hit_ratio` overrides the profile value for a single run.
- **Batch-size PMFs** (cold-fill profile; the trace-derived profiles emit their
  measured batch sizes, merged into at most 32 weighted bins):
  - `put_batch_pmf`: 256-page chunks (91.4%) plus tail chunks (2, 114, 116, 192,
    244).
  - `get_batch_pmf`: 256-page chunks (93.5%) plus 2, 128, 88.
  - `prefix_probe_pmf`: prefix-tree `BatchExistKey` bursts (7,578–7,586 keys,
    85% prefix hit ratio).
- **Causal mixed read/write stream**:
  - **Miss + Write**: `BatchExistKey` on fresh keys (miss) → `BatchPutStart` +
    `BatchPutEnd`. On partial `BatchPutStart` failure, all allocated keys across
    the full response are revoked; on partial `BatchPutEnd` failure, only
    failed keys are revoked.
  - **Hit + Read**: `BatchExistKey` on live keys with hot-prefix skew (80% of
    reads target the hot 15% prefix) → `BatchGetReplicaList`.
  - **Prefix-tree Probe**: large `BatchExistKey` batches mixing hot live keys
    and uncached tail keys.
- **Burst arrival rhythm**: intra-burst p50 = 2 ms / p99 = 15 ms with 663 ms
  inter-prompt burst gaps (1.5% probability).

With a fixed `--seed` (default `42`), each clone `i` derives its own
deterministic stream seed (`SplitMix64(seed, i)`) so concurrent clones
naturally interleave `Put`, `Get`, and large `Exist` probes without lockstep
spikes, while every clone writes the exact `keys_per_clone` into its own
disjoint client UUID, segment UUID/address range, and key prefix
(`<key_prefix>/<clone>/...`).

## Key CLI Options

### `master_trace_bench`

| Flag | Default | Description |
|---|---|---|
| `--master` | `127.0.0.1:50051` | Master RPC `host:port` |
| `--model` | `fast25-toolagent` | Profile name under `profiles/<model>.json` |
| `--profile_dir` | *(auto-detected)* | Override profile directory |
| `--list_models` | `false` | Print available model names and exit |
| `--seed` | `42` | Deterministic PRNG seed |
| `--amplify` | `1` | Number of concurrent clone streams (`1..256`; `94` ≈ 100M keys) |
| `--speed` | `1` | `0` = unpaced max throughput; `1` = synthesized cadence; `>1` = compressed |
| `--clone_spread_us` | `0` | Deterministic start offset (`clone * spread`) between clones |
| `--object_bytes` | `0` | Allocated bytes per object (`0` uses profile default) |
| `--segment_bytes` | `16 GiB` | Virtual capacity per clone Memory Segment |
| `--rpc_timeout_ms` | `60000` | Per-request Master RPC timeout (`0` keeps env default) |
| `--allow_eviction` | `true` | Allow keys evicted before their causal `Exist` → `Get` |
| `--read_hit_ratio` | unset | Override the profile read share (`[0, 0.95 - prefix_probe_ratio)`) |
| `--progress_interval_sec` | `30` | Stderr progress log interval (`0` disables) |
| `--result_file` | `""` | Also write the JSON summary to this path |

Exit codes: `0` = complete run with 0 errors/missing reads, `1` = runtime/RPC
failure, `2` = invalid flags or profile.

### `master_trace_runner.py` & `master_trace_gate.py`

- **Runner defaults**: `--gate`, `--profile-dir`, and `--workdir` default
  automatically; pass `--bench` when both sides share one benchmark binary (or
  `--base-bench` / `--current-bench` separately). `--runs` defaults to `5` (use
  `--runs 3` for quick local checks; must be odd). `--rpc-threads` defaults to
  `32`, `--speed` to `0`, `--clone-spread-us` to `1000`, and `--master-arg` can
  be repeated to forward extra Master flags. `--model` defaults to
  `fast25-toolagent`, `--segment-bytes` to `16 GiB`,
  `--eviction-high-watermark-ratio` to `0.7`, `--allow-eviction` is on
  (`--no-allow-eviction` turns it off), and `--eviction-worker-threads`
  (default `4`) is forwarded to the Master, so a default sweep replays the
  tool-agent trace against a Master that is evicting.
- **Prestart checks**: before launching any Master the runner loads
  `profiles/<model>.json` and validates the capacity combination — an eviction
  run needs a watermark below `1.0` and a segment whose watermark-scaled size
  stays under one clone's payload, since a segment the clone cannot fill never
  evicts; a no-eviction run needs `keys_per_clone * object_bytes` to fit under
  the watermark-scaled segment.
- **Result directory contents**:
  - `baseline.json`, `current.json`: aggregated median reports (`min` for
    completion counts and `max` for failure counts so a bad run is never masked)
    plus the per-run series the gate reads for spread: `runs_ops_per_second`,
    `runs_read_attempts`, `runs_read_evicted`, `runs_read_evicted_pct`, and
    `runs_{put,get,exist}_{p50,p99}_us`.
  - `gate.json`: verdict plus the evidence behind it — absolute throughput
    (`baseline_ops_per_second`, `current_ops_per_second`), `rps_drop_pct`,
    `rps_spread_pct`, `rps_verdict`, per-op `baseline_p50_us` / `current_p50_us`
    / `p50`/`p95`/`p99` deltas with `p50_spread_pct` / `p99_spread_pct` /
    `p50_verdict` / `p99_verdict`, `gated_ops`, `advisory_ops`, and — when the
    two sides ran with eviction — `baseline_read_evicted_pct` /
    `current_read_evicted_pct` / `read_evicted_spread_pct` /
    `read_evicted_verdict`.
  - `{base,current}-{i}.json`, `{base,current}-master-{i}.log`,
    `{base,current}-bench-{i}.log`: per-run raw JSON and logs.
- **Gate rules** (`master_trace_gate.py`): every comparison resolves to one of
  three verdicts, and the exit code reports which one:
  - `0` pass: every gated metric is inside its tolerance.
  - `1` regression: at least one gated metric moved beyond its tolerance **and**
    beyond the run-to-run spread of that metric.
  - `2` invalid: malformed input or an A/B pair produced by different workloads.
  - `3` inconclusive: the measured delta is no wider than the run-to-run spread,
    or the eviction exposure of the two sides differs by more than
    `--max-read-evicted-pct`. The run cannot tell a change from noise, so it
    must not be reported as either a pass or a regression.
- **Workload identity**: the gate rejects any mismatch across `model`,
  `profile_hash`, `seed`, `amplify`, `object_bytes`, `key_bytes`,
  `keys_per_clone`, `read_hit_ratio`, `speed`, `clone_spread_us`,
  `segment_bytes`, or `allow_eviction`.
- **Hard failures**: any `errors`, `missing`, `failed_ops`, incomplete trace, or
  missing keys. The gate also rechecks the accounting invariants
  `read_attempts == get_ops + read_evicted` and
  `completed_ops + read_evicted == attempted_ops`, so a report whose read
  outcomes do not add up cannot be compared.
- **Throughput**: `ops_per_second` divides `attempted_ops` by the wall clock, so
  the fill and read side of the plan are counted whether or not eviction
  removed a batch. It fails if it drops by more than `--max-rps-drop-pct`
  (default `10.0%`). `completed_ops_per_second` reports the issued RPC batches
  alongside it.
- **Latency**: gates both `p50` (`--max-p50-increase-pct`, default `10.0%`) and
  `p99` (`--max-p99-increase-pct`, default `25.0%`) for every op kind with at
  least `--min-latency-samples` samples (default `30`). With the built-in
  profiles, `put`, `get`, and `exist` all exceed 30 samples even at
  `--amplify=1`; low-sample op kinds are reported as advisory instead of gated.
  A latency delta is only compared against the spread of that same metric, so a
  noisy tail cannot alone turn a run red.
- **Noise handling**: `spread_pct` is `(max - min) / median * 100` over the
  per-run series and requires at least three runs; with `--runs 1` there is no
  spread and the tolerances apply directly. A metric whose delta sits inside the
  spread is reported as inconclusive rather than attributed to the change, and
  `rps_ok`, `p50_ok` and `p99_ok` are true only for a `pass`, never for
  inconclusive.
- **Eviction comparability**: when both sides ran with `--allow_eviction`, the
  share of read batches that found their keys already evicted
  (`read_evicted / read_attempts`) must stay within `--max-read-evicted-pct`
  (default `1.0` point). The spread of that metric does not widen the limit:
  noisier runs make the comparison inconclusive, never a pass, because a wide
  spread does not make two different key populations comparable. This dimension
  uses `abs_spread` (`max - min` in percentage points) only to describe the
  noise in the reason text, because the share is already a percentage and a
  relative spread would inflate a few tenths of a point into a wide limit. A
  wider shift
  means the two runs served a different key population, so latency and
  throughput are not comparable. The share is reported on its own rather than
  folded into a skip count, so it also shows how much of the read path was
  actually exercised.

## Adding a New Model Profile

For a public trace, generate the file instead of writing it by hand:

```bash
python3 mooncake-store/benchmarks/tools/trace_to_profile.py \
  --trace <trace.jsonl> --name <model> \
  --out mooncake-store/benchmarks/profiles
```

The trace must be JSONL with a `hash_ids` list per row and a `timestamp` in
milliseconds (or FreeInference sessions, selected with
`--format freeinference`, which also accepts `.jsonl.zst`); add
`--l3-filter --session-field <column>` when the trace carries a session id and
the L3 view is what should be measured. Set `--page-tokens` to the page size
the plan issues (64 by default).

When the trace block size is known, pass `--trace-block-tokens` explicitly
(512 for FAST'25, 16 for Bailian and FreeInference). If omitted or set to
zero, the converter samples up to 2,000 flat rows with `input_length`.
It assumes that `hash_ids` includes a final partial block when present.
If exactly one integer block size fits all sampled rows, it uses that size.
Otherwise it falls back to the rounded median of `input_length / len(hash_ids)`,
which can underestimate the size for partial blocks. Traces without input
lengths require an explicit size.

The converter records the resolved size in `provenance`. Use `--expect-req`
or `--expect-key` with `--max-mix-delta` to fail the conversion when the
replay does not reproduce a known mix.

A hand-written profile is also accepted: drop a plain JSON file at
`mooncake-store/benchmarks/profiles/<model>.json`
with `format: "mooncake-master-profile-v1"`, `model: "<model>"` (the stem must
match), `desensitized: true`, `source: "<text>"`, `key_bytes >= 24`,
`object_bytes > 0`, `keys_per_clone > 0`,
`read_hit_ratio + prefix_probe_ratio < 0.95`, `prefix_probe_hit_ratio` and
`hot_access_prob` in `[0, 1]`, `hot_key_fraction > 0`, non-empty
`put_batch_pmf` / `get_batch_pmf` / `prefix_probe_pmf` (`{"size", "weight"}`
arrays), and `arrival_us` (`intra_burst_p50`,
`intra_burst_p99 >= intra_burst_p50`, `burst_gap_prob`, `burst_gap_us`). No C++
recompilation is needed; verify with `--list_models`.

## Tool Unit Tests

Run the self-contained Python unit tests (zero external dependencies):

```bash
python3 -m unittest -v mooncake-store/benchmarks/test_master_trace_tools.py
```
