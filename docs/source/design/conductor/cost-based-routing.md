# Cost-Based Multi-Tier KV Cache-Aware Routing

## Overview & Architectural Scope

Mooncake Conductor maintains a global, multi-tier prefix cache index across
accelerator memory (`device`), local host DRAM (`cpu_local`), shared remote
DRAM pools (`cpu_share`), and NVMe/SSD storage (`disk`). Existing cache-hit
queries (`POST /query` and RPC `Query`) expose cumulative prefix lengths so
external routers can apply simple affinity heuristics such as longest-prefix
matching.

However, prefix-affinity heuristics degrade under two common production
conditions (identified in RFC #5937 and the Mooncake FAST '25 paper):

1. **Hotspot queueing collapse:** A worker holding a hot system prompt in HBM
   receives every matching request, building deep prefill queues and HBM
   pressure while idle workers with warm DRAM/NVMe cache (or zero cache) sit
   unused.
2. **Slow-tier I/O inversion:** When a prefix resides on a degraded SSD or
   contended network tier, loading cached KV blocks can take longer than
   recomputing the prompt on the GPU.

This document describes Mooncake Conductor's opt-in **Cost-Based Multi-Tier KV
Routing Engine** (`POST /route`, `POST /cost/feedback`, `GET /cost/profile`,
and full `coro_rpc`/Python parity).

> [!NOTE]
> **Advisory scope:** `/route` is an opt-in advisory scoring and ranking API
> layered over `PrefixCacheTable`. All existing `/query`, `/register`,
> `/unregister`, `/global_view`, and `/services` endpoints are strictly
> unchanged. The returned `strategy` (`recompute`, `device`, `cpu_local`,
> `cpu_share`, `disk`) is advisory unless the downstream inference engine
> connector enforces the requested maximum KV load tier.

### Why Conductor?

Hosting the cost optimizer and online calibrator inside `mooncake-conductor`
rather than duplicating them in every router provides three architectural
benefits:

1. **Shared online calibration across stateless router replicas:** Multiple
   proxy/gateway replicas report component telemetry via `/cost/feedback` into
   one converged, time-decayed EWMA model instead of warming independent local
   estimators.
2. **Compact wire payloads at large cluster scale:** With
   `include_candidates=false`, routers receive only the winning plan rather than
   deserializing per-rank hit maps for all $N$ instances on every request.
3. **Cross-language consistency:** HTTP msgpack, C++ `coro_rpc`, and Python
   (`mooncake.conductor`) clients execute the exact same analytical model,
   tie-breaking order, and calibrated rates.

### Trust Boundary & Security Model

Like `/register` and `/unregister`, `POST /cost/feedback` is unauthenticated
and assumes deployment on an **internal cluster network** behind the gateway
trust boundary (routers and engine sidecars only; never expose Conductor ports
directly to untrusted public traffic). Defense-in-depth input hardening is
enforced on all endpoints:

- Strict `application/msgpack` wire framing on `POST /route` and
  `POST /cost/feedback` with `msgpack::unpack_limit` max nesting depth `8`
  (rejecting 100K-deep nesting bombs in $O(1)$ time/memory with HTTP 400).
- Duplicate map key rejection (`reason: "duplicate_key"`).
- 256-byte cap on `model` and `instance_id` identifiers, `[0.01, 1e9] ms`
  latency bounds, `(0, 1e12]` `kv_bytes_per_token` bounds, physical outlier
  clamping, overflow-safe arithmetic, and LRU-bounded calibrator memory.

## Architecture

```mermaid
flowchart LR
    Router["External Router / Proxy"] -->|POST /route (msgpack) or RPC Route| Service["ConductorService"]
    Router -->|POST /cost/feedback (msgpack)| Calibrator["OnlineCalibrator (EWMA + Decay)"]
    Service -->|prefix lookup| Index["PrefixCacheTable"]
    Service -->|single snapshot| Calibrator
    Service -->|query_hits + load_hints + snapshot| CostModel["CostModel"]
    CostModel -->|best plan + ranked candidates| Router
```

### Multi-Tier Prefix Breakdown

`PrefixCacheTable::Query` returns cumulative continuous prefix token counts per
instance and DP rank satisfying `0 <= device <= cpu_local <= cpu_share <= disk`.
For each candidate `(instance_id, dp_rank)` and monotonic cutoff strategy
$S \in \{\text{recompute}, \text{device}, \text{cpu\_local}, \text{cpu\_share}, \text{disk}\}$,
Conductor derives non-overlapping incremental token and block counts in $O(1)$
time using overflow-safe ceiling division (`tokens / block_size + (tokens % block_size != 0)`),
without adding overhead to the `/query` hot path:

- `device_tokens` / `device_blocks`: local accelerator memory (zero I/O cost).
- `cpu_local_tokens` / `cpu_local_blocks`: local host DRAM loaded over PCIe.
- `cpu_share_tokens` / `cpu_share_blocks`: shared/remote DRAM transferred over
  RDMA/network.
- `disk_tokens` / `disk_blocks`: local or shared SSD blocks read from storage.
- `recompute_tokens` / `recompute_blocks`: suffix tokens computed on the
  accelerator.

## Analytical Time-Based Cost Model

For a candidate plan $P$ reusing $M$ matched tokens and recomputing
$U = N - M$ uncached tokens (out of $N$ total prompt tokens), Conductor
estimates Time-to-First-Token (TTFT) in milliseconds:

- **Additive mode** (`overlap_io_and_prefill = false`, default):
  $$\text{Cost}(P) = T_{\text{queue}}(P) + T_{\text{prefill}}(P) + T_{\text{load}}(P) + T_{\text{transfer}}(P)$$
- **Overlapped pipeline mode** (`overlap_io_and_prefill = true`, layer-wise /
  chunked KV prefetch overlapped with prefill compute):
  $$\text{Cost}(P) = T_{\text{queue}}(P) + \max\!\left(T_{\text{prefill}}(P),\; T_{\text{load}}(P) + T_{\text{transfer}}(P)\right)$$

### Component Models

1. **Prefill compute ($T_{\text{prefill}}$):** Captures linear FFN/projection
   work, quadratic attention over long contexts ($M + U = N$), and a non-zero
   forward-pass floor (`prefill_base_ms`) on 100% prompt cache hits:
   $$T_{\text{prefill}}(M, U) = \begin{cases} 0 & N = 0 \\ b_{\text{prefill}} & N > 0,\; U = 0 \\ b_{\text{prefill}} + \alpha \cdot U + \beta \cdot U \cdot (M + U) & U > 0 \end{cases}$$
2. **Local load ($T_{\text{load}}$):** PCIe host-to-device staging from
   `cpu_local` and storage read from `disk`:
   $$T_{\text{load}}(P) = \mathbb{I}[n_{\text{cpu}} > 0]\!\left(b_{\text{cpu}} + \frac{n_{\text{cpu}} \cdot B_{\text{tok}}}{10^6 \cdot \text{BW}_{\text{cpu}}}\right) + \mathbb{I}[n_{\text{disk}} > 0]\!\left(b_{\text{disk}} + \frac{n_{\text{disk}} \cdot B_{\text{tok}}}{10^6 \cdot \text{BW}_{\text{disk}}}\right)$$
   where $B_{\text{tok}}$ is `kv_bytes_per_token` (default `131072` bytes/token)
   and bandwidths $\text{BW}$ are in GB/s ($10^9\text{ bytes/s}$).
3. **Remote/shared transfer ($T_{\text{transfer}}$):** Network/RDMA fetch from
   `cpu_share`:
   $$T_{\text{transfer}}(P) = \mathbb{I}[n_{\text{share}} > 0]\!\left(b_{\text{share}} + \frac{n_{\text{share}} \cdot B_{\text{tok}}}{10^6 \cdot \text{BW}_{\text{share}}}\right)$$
4. **Queueing & memory pressure ($T_{\text{queue}}$):** Computed from stateless
   per-`(instance_id, dp_rank)` or instance-wide (`dp_rank = -1`) `load_hints`
   (`queued_tokens`, `running_tokens`, `inflight_requests`, `kv_cache_usage`):
   $$T_{\text{queue}} = c_q \cdot q_{\text{tok}} + c_r \cdot r_{\text{tok}} + c_{\text{req}} \cdot n_{\text{inflight}} + P_{\max} \cdot \left(\text{clamp}_{[0,1]}\!\left(\frac{u_{\text{kv}} - \theta_{\text{kv}}}{1 - \theta_{\text{kv}}}\right)\right)^2$$

### Optimal Per-Rank Strategy Selection & Pruning

- For every evaluated `(instance_id, dp_rank)`, Conductor evaluates all distinct
  monotonic cutoffs (`recompute`, `device`, `cpu_local`, `cpu_share`, `disk`)
  using an exact strict weak ordering (no epsilon tolerance inside `std::sort`
  or `std::nth_element`) with finite cost clamping (`[0, 1e12] ms`).
- One `CalibratorView` snapshot is captured under a single shared lock per
  `/route` request so pruning and full scoring observe identical calibrated
  parameters.
- On clusters exceeding `top_k` (default `32`, `0` disables pruning), Conductor
  performs 3-signal `std::nth_element` pruning retaining:
  1. top $\lfloor k/3 \rfloor$ workers by HBM/local-DRAM locality,
  2. top $\lfloor k/3 \rfloor$ workers by longest multi-tier prefix hit, and
  3. top $k - 2\lfloor k/3 \rfloor$ workers by lowest calibrated queue load.

## Component-Level Online Calibrator (`OnlineCalibrator`)

`OnlineCalibrator` adapts the analytical parameters to live hardware and
congestion conditions:

- **Model + instance isolation with per-component merge:** Entries are keyed by
  `(model, instance_id)` inside an LRU-bounded map (`max_tracked_instances`,
  default `1024`). When resolving `(model, instance_id)`, `CaptureView` overlays
  model-specific rates **per component** onto model-agnostic `("", instance_id)`
  rates (decayed toward `global_prior`) so model-specific prefill feedback never
  wipes out model-agnostic hardware degradation (e.g., a degraded SSD).
- **Exponential time decay back toward prior:** Stale calibrated rates decay
  exponentially toward their prior with half-life `decay_half_life_sec`
  (default `300s`):
  $$r_{\text{eff}}(t) = r_{\text{prior}} + 2^{-(t - t_{\text{last}}) / H} \cdot (r - r_{\text{prior}})$$
  ensuring temporarily congested SSDs or workers recover automatically when
  feedback pauses.
- **Unregister cleanup:** Executed under `EventManager::mu_` (leaf lock order
  `EventManager::mu_ -> OnlineCalibrator::mu_`) to prevent races with concurrent
  re-registration. When the last DP rank of `(instance_id, model_name)`
  unregisters, `(model_name, instance_id)` is cleared; model-agnostic
  `("", instance_id)` is cleared only when no other model remains registered on
  `instance_id`.

## Startup Configuration Reference

Optional `cost_routing` settings in `CONDUCTOR_CONFIG_PATH` (JSON/JSONC/YAML)
are validated at startup via `ValidateCostModelConfig()` (invalid fields exit
with status `1`):

| Key | Type | Default | Valid Range / Constraint |
| --- | --- | ---: | --- |
| `kv_bytes_per_token` | float | `131072.0` | `(0.0, 1e12]` |
| `prefill_base_ms` | float | `2.0` | `>= 0.0`, finite |
| `prefill_alpha_ms_per_token` | float | `0.04` | `>= 0.0`, finite |
| `prefill_beta_ms_per_token_sq` | float | `2.0e-6` | `>= 0.0`, finite |
| `cpu_local_bw_gbps` | float | `25.0` | `> 0.0`, finite (GB/s = `1e9` B/s) |
| `cpu_local_base_ms` | float | `0.5` | `>= 0.0`, finite |
| `cpu_share_bw_gbps` | float | `12.5` | `> 0.0`, finite |
| `cpu_share_base_ms` | float | `1.0` | `>= 0.0`, finite |
| `disk_bw_gbps` | float | `3.0` | `> 0.0`, finite |
| `disk_base_ms` | float | `2.0` | `>= 0.0`, finite |
| `queue_ms_per_token` | float | `0.04` | `>= 0.0`, finite |
| `running_ms_per_token` | float | `0.02` | `>= 0.0`, finite |
| `inflight_request_ms` | float | `1.0` | `>= 0.0`, finite |
| `kv_pressure_threshold` | float | `0.85` | `[0.0, 1.0)` |
| `kv_pressure_penalty_ms` | float | `200.0` | `>= 0.0`, finite |
| `overlap_io_and_prefill` | bool | `false` | `true` or `false` |
| `top_k` | int32 | `32` | `>= 0` (`0` disables pruning) |
| `ewma_alpha` | float | `0.3` | `(0.0, 1.0]` |
| `decay_half_life_sec` | float | `300.0` | `>= 0.0` (`0.0` disables decay) |
| `max_tracked_instances` | int32 | `1024` | `> 0` |

## HTTP, RPC, and Python APIs

Matching Conductor's existing hot-path contract (`/query`, `/register`,
`/unregister`), `POST /route` and `POST /cost/feedback` are **msgpack-only**
(`Content-Type: application/msgpack`). `GET /cost/profile` returns JSON by
default and supports `Accept: application/msgpack` with identical 20-key
`base_config` parity.

### `POST /route` (RPC `Route` / Python `route_cost_based`)

| Field | Required | Type | Description |
| --- | --- | --- | --- |
| `model` | Yes | string | Model name (`1..256` bytes). |
| `block_size` | Yes | int64 | Positive block size in tokens. |
| `token_ids` | Yes | bin or int32 array | Little-endian `int32` BIN (zero-DOM fast path) or integer array. |
| `tenant_id` | No | string | Tenant ID (empty/omitted defaults to `"default"`). |
| `lora_name` | No | string | LoRA adapter name (default `""`). |
| `cache_salt` | No | string or nil | Optional hash namespace salt. |
| `instance_id` | No | string | Restrict routing to one instance (`<= 256` bytes). |
| `load_hints` | No | array or map | Per-rank list `[{instance_id, dp_rank?, queued_tokens?, running_tokens?, inflight_requests?, kv_cache_usage?, tier_bandwidth_gbps?}]` or map `{instance_id: {...}}` (`dp_rank = -1` for instance-wide fallback). |
| `overlap_io_and_prefill` | No | bool | Per-request override for pipeline overlap mode. |
| `top_k` | No | int32 | Per-request override for pruning cap (`>= 0`). |
| `kv_bytes_per_token` | No | float | Per-request KV footprint override in `(0, 1e12]`. |
| `include_candidates` | No | bool | Include ranked `candidates` array in response (default `true`). |

#### Worked Example

With default `CostModelConfig`, `block_size = 16`, 1040 prompt tokens,
`worker-0` (`dp_rank = 0`) holding 1024 `device` tokens with `queued_tokens = 2048`,
`running_tokens = 512`, `inflight_requests = 4`, `kv_cache_usage = 0.90`, and
idle `worker-1` (`dp_rank = 0`) holding 1024 `cpu_share` tokens:

- `worker-0`: $T_{\text{queue}} = 0.04 \times 2048 + 0.02 \times 512 + 4 + 200 \times (0.05/0.15)^2 = 118.38\text{ ms}$,
  $T_{\text{prefill}} = 2.0 + 0.04 \times 16 + 2\times 10^{-6} \times 16 \times 1040 = 2.67\text{ ms}$,
  total $= 121.06\text{ ms}$.
- `worker-1`: $T_{\text{queue}} = 0\text{ ms}$,
  $T_{\text{transfer}} = 1.0 + (1024 \times 131072)/(12.5 \times 10^6) = 11.74\text{ ms}$,
  $T_{\text{prefill}} = 2.67\text{ ms}$,
  total $= 14.41\text{ ms}$ (selected).

### `POST /cost/feedback` (RPC `ReportCostFeedback` / Python `report_cost_feedback`)

| Field | Type | Constraints / Description |
| --- | --- | --- |
| `model` | string | Optional (`<= 256` bytes). Scopes calibration with `instance_id`. |
| `instance_id` | string | Optional (`<= 256` bytes). Empty updates global/model baseline. |
| `tier` | string | Required when `load_ms` is set: `"cpu_local"` or `"disk"` (also accepts `"device"` / `"cpu_share"` when `load_ms` is omitted). |
| `kv_bytes_per_token` | float | Optional override in `(0, 1e12]` for `load_tokens` / `transfer_tokens`. |
| `prefill_ms`, `prefill_tokens`, `cached_tokens` | float, int64, int64 | `prefill_ms` in `[0.01, 1e9]`, `prefill_tokens > 0`, `cached_tokens >= 0`. |
| `load_ms`, `load_bytes` / `load_tokens` | float, int64 | `load_ms` in `[0.01, 1e9]`, bytes or tokens `> 0`. |
| `transfer_ms`, `transfer_bytes` / `transfer_tokens` | float, int64 | `transfer_ms` in `[0.01, 1e9]`, bytes or tokens `> 0`. |
| `queue_ms`, `queued_tokens` | float, int64 | `queue_ms` in `[0.01, 1e9]`, `queued_tokens > 0`. |

Returns `{"applied": true, "total_samples": N}`.

### `GET /cost/profile` (RPC `GetCostProfile` / Python `get_cost_profile`)

Returns `base_config` (all 20 fields), `ewma_alpha`, `decay_half_life_sec`,
`total_samples`, `global_rates`, and `scoped_rates` (sorted list of
`{model, instance_id, rates}`).

## Complexity

Let $N$ be the number of registered instances in the queried context, $R$ the
average DP ranks per instance, $M \le \text{max\_tracked\_instances}$ the
number of tracked calibrator entries, and $K = \min(N, \text{top\_k})$:

- **Time:**
  - `CalibratorView` snapshot capture: $O(M)$ under one shared lock.
  - Pre-pruning queue-score scan & 3-signal `std::nth_element` pruning:
    $O(N \cdot R)$ (dominated by iterating per-rank hints across $N$ instances).
  - Full monotonic tier-cutoff evaluation (at most 5 cutoffs per rank) &
    ranking: $O(K \cdot R + K \log K)$.
  - Total: $O(N \cdot R + M + K \log K)$.
- **Memory:**
  - Per-request temporary memory: $O(N + M)$ for pruning entries and the
    calibrator view, plus $O(K)$ output candidates when `include_candidates=true`
    (zero DOM inflation on BIN `token_ids`).
  - Persistent calibrator memory: $O(\text{max\_tracked\_instances})$ (default
    cap `1024`).

## Benchmark Results

Measured with `mooncake-conductor/benchmarks/cost_routing_benchmark.cpp`
(compiled in `RelWithDebInfo`, exact unmodified default `CostModelConfig`):

### Part 1: Multi-Seed Cluster Simulation (5 Seeds x 1,000 Requests)

8 heterogeneous workers at realistic unsaturated GPU utilization (`~33%–69%`
across all 6 policies): 4 fast H100-class GPUs with healthy 5.2–5.5 GB/s NVMe,
2 slower A100-class GPUs with degraded 0.60 GB/s SSD, and 2 mid-tier GPUs with
healthy 4.8 GB/s NVMe. Workload: 72 Zipfian prefixes (4K–6K tokens, working set
exceeding the 24-slot cluster HBM capacity), 16-slot shared DRAM pool with RDMA
concurrency contention, symmetric local disk partitioning (`p % 8`), async
storage/RDMA I/O feeding each worker's GPU prefill queue, dynamic per-worker LRU
HBM write-back, separate per-phase `std::lognormal_distribution` jitter, 15 ms
delayed noisy remaining uncached prefill queued-token telemetry, noisy component
feedback (including real `gpu_queue_ms` + queued tokens at GPU enqueue), and
simulated clock exercising exponential time decay.

Both `Load-Threshold` baselines use a genuinely non-degenerate queue cap of
`kPrefixAffinityQueueCap = 3072` uncached prefill tokens (~2.2 average cache-hit
requests, which is the empirical sweet spot for `Tier-Ordered Load-Threshold`):

| Policy | Mean TTFT (ms) | P95 TTFT (ms) | P99 TTFT (ms) | Hit Rate | GPU Util | Decision |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Round-Robin | 723.2 +/- 124.3 | 3021.2 +/- 776.1 | 3863.2 +/- 655.8 | 49.4% | 69.0% | 0.08 us |
| Least-Loaded (JSQ) | 351.6 +/- 11.8 | 862.7 +/- 73.5 | 1440.7 +/- 96.0 | 49.5% | 61.7% | 0.08 us |
| HBM-First Load-Threshold | 250.0 +/- 10.0 | 641.3 +/- 37.1 | 1112.1 +/- 82.3 | 55.0% | 54.7% | 0.21 us |
| Tier-Ordered Load-Threshold | 271.3 +/- 16.8 | 1116.2 +/- 77.9 | 2407.7 +/- 255.6 | 72.9% | 32.7% | 0.24 us |
| Cost-Based (Static) | 253.4 +/- 15.6 | 895.1 +/- 125.7 | 1728.3 +/- 100.6 | 68.7% | 37.8% | 2.19 us |
| **Cost-Based (Online-Calibrated)** | **212.4 +/- 5.6** | **494.2 +/- 23.0** | **750.5 +/- 71.0** | **58.5%** | **47.8%** | **3.25 us** |

Key takeaways:

- **Cap sensitivity (`--cap-sweep` across `1536..12288` tokens):** Even when
  `HBM-First Load-Threshold` is tuned to its own peak cap (`6144` tokens:
  `233.8 ms` mean, `580.5 ms` P95, `1029.0 ms` P99) and `Tier-Ordered` is at
  its best cap (`3072` tokens: `271.3 ms` mean, `1116.2 ms` P95, `2407.7 ms`
  P99), **Cost-Based (Online-Calibrated)** still wins across Mean, P95, and P99
  without requiring manual threshold tuning.
- **Static cost model vs tier-ordered heuristic:** With unmodified defaults
  (`disk_bw_gbps = 3.0`), static cost routing improves over `Tier-Ordered`
  across Mean (`253.4` vs `271.3 ms`), P95 (`895.1` vs `1116.2 ms`), and P99
  (`1728.3` vs `2407.7 ms`), but still loads from degraded 0.60 GB/s SSDs until
  online calibration observes the real bandwidth.
- **Online EWMA calibration wins across Mean, P95, and P99:** Discovering
  per-worker SSD degradation, GPU compute heterogeneity, and queue drain rate
  online cuts **P99 TTFT by 32.5%** vs `HBM-First Load-Threshold`
  (`1112.1 -> 750.5 ms`), **68.8%** vs `Tier-Ordered` (`2407.7 -> 750.5 ms`),
  and **56.6%** vs `Cost-Based (Static)` (`1728.3 -> 750.5 ms`) at **3.25 us/req**
  decision cost.

### Part 2: Live End-to-End HTTP Msgpack Latency at 128K Tokens

Real loopback `EventManager` HTTP server with 8 workers and 512 KiB BIN-encoded
`token_ids` (131,072 `int32` tokens, 50 warm iterations, asserting HTTP 200 on
every request):

| Endpoint | Mean Latency (ms) | P99 Latency (ms) | Overhead vs `/query` |
| --- | ---: | ---: | ---: |
| `POST /query` | 3.78 +/- 0.12 | 4.33 | baseline |
| `POST /route` (8 worker load hints) | 3.74 +/- 0.08 | 3.88 | **-0.04 ms (within noise)** |
