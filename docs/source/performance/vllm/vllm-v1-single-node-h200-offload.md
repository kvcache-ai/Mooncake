# Single-Node H200 KV Cache Offloading Benchmark

This benchmark evaluates `MooncakeStoreConnector` (`kv_role="kv_both"`, embedded single-node mode over TCP) against vLLM's native pinned-memory `OffloadingConnector` and a GPU-only baseline on a single non-RDMA cloud GPU node under multi-turn coding-agent KV cache pressure.

> Full dataset, raw CSVs, charts, and reproducible scripts are published in [Spheron Research Study 11](https://www.spheron.network/research/mooncake-store-vs-vllm-offload-h200/).

## Experimental Setup

| Component | Configuration |
|---|---|
| Hardware | 1× NVIDIA H200 SXM5 (141 GiB HBM3e, PCIe Gen5 ×16), Intel Xeon Platinum 8592+ (24 vCPU), 235 GiB host RAM, no InfiniBand NIC |
| Software | `vLLM 0.36.0`, `PyTorch 2.14.0+cu130`, `CUDA 13.0`, `mooncake-transfer-engine 0.3.14` |
| Model | `Qwen/Qwen3-Coder-30B-A3B-Instruct-FP8` (30.5B total / 3.3B active MoE) |
| GPU KV budget | `--gpu-memory-utilization 0.45` (30.51 GiB / 320,512 GPU KV tokens) to induce controlled HBM eviction at `C=32` (692K peak tokens) and host-DRAM oversubscription at `C=48` (939K peak tokens) |
| Workload | Multi-turn coding-agent sessions with inter-turn tool think-time pauses; 30 runs, 9,408 streaming requests, 0 errors |

## Results Across Concurrency Regimes

### C=16 (346K Peak Working Set — Fits in GPU HBM)

| Configuration | Output tok/s | TTFT p50 | ITL p50 | Cache Hit % | Peak PCIe RX | GPU Power | Energy (J/tok) |
|---|---:|---:|---:|---:|---:|---:|---:|
| vLLM GPU-only | 494.5 | 160.9 ms | 15.10 ms | 87.3% | 0.00 GB/s | 469 W | 0.95 |
| vLLM `OffloadingConnector` (64 GiB DMA) | 503.7 | 156.1 ms | 14.98 ms | 87.6% | 0.00 GB/s | 476 W | 0.94 |
| `MooncakeStoreConnector` (64 GiB TCP) | 380.5 | 503.8 ms | 10.67 ms | 87.6% | 3.26 GB/s | 417 W | 1.10 |

### C=32 (692K Peak Working Set — 2.2× HBM, Fits in 64 GiB Host RAM)

| Configuration | Output tok/s | TTFT p50 | ITL p50 | Cache Hit % | Peak PCIe RX | GPU Power | Energy (J/tok) |
|---|---:|---:|---:|---:|---:|---:|---:|
| vLLM GPU-only | 267.7 | 4,681 ms | 16.58 ms | 8.2% | 0.00 GB/s | 680 W | 2.54 |
| vLLM `OffloadingConnector` (64 GiB DMA) | 680.1 | 863 ms | 14.87 ms | 87.6% | 56.89 GB/s | 586 W | 0.86 |
| `MooncakeStoreConnector` default (64 GiB TCP, `recv=1`) | 299.1 | 9,605 ms | 8.75 ms | 87.2% | 4.12 GB/s | 384 W | 1.29 |
| `MooncakeStoreConnector` (`recv=8`, selective lease) | 300.7 | 9,370 ms | 8.80 ms | 87.0% | 4.26 GB/s | 387 W | 1.29 |

### C=48 (939K Peak Working Set — Oversubscribes Both HBM and 64 GiB Host RAM)

| Configuration | Output tok/s | TTFT p50 | ITL p50 | Cache Hit % | Evicted (Cycles) | GPU Power | Energy (J/tok) |
|---|---:|---:|---:|---:|---:|---:|---:|
| vLLM GPU-only | 288.3 | 9,668 ms | 15.97 ms | 6.4% | — | 679 W | 2.36 |
| vLLM `OffloadingConnector` (64 GiB DMA) | 390.5 | 3,931 ms | 15.84 ms | 43.2% | — | 662 W | 1.70 |
| `MooncakeStoreConnector` default (64 GiB, TTL=10s, WM=0.90) | 338.8 | 13,780 ms | 8.36 ms | 67.3% | 173.0 GB (53) | 530 W | 1.56 |
| `MooncakeStoreConnector` tuned (64 GiB, TTL=2s, WM=0.95) | 326.9 | 13,794 ms | 8.63 ms | 58.8% | 220.7 GB (62) | 540 W | 1.65 |
| `MooncakeStoreConnector` (`recv=8`, selective lease, 64 GiB) | 333.5 | 13,532 ms | 8.47 ms | **69.5%** | 173.0 GB (53) | 512 W | 1.54 |
| `MooncakeStoreConnector` 128 GiB (TTL=10s, WM=0.95) | 325.9 | 14,702 ms | **7.96 ms** | **85.2%** | 89.0 GB (13) | **407 W** | **1.25** |

## Key Engineering Takeaways

1. **Superior prefix retention and decode latency under oversubscription (`C=48`).** At matched 64 GiB host RAM, `MooncakeStoreConnector` retains **67.3%–69.5%** prefix cache hits (`+24.1` to `+26.3 pp` over native `OffloadingConnector`'s 43.2%) with zero allocation failures (`AllocFail=0`). Expanding `global_segment_size` to 128 GiB raises retention to **85.2%**, halves eviction volume (`89.0 GB` over 13 cycles), delivers **2.0× lower median decode ITL** (`7.96 ms` vs `15.84 ms`), and cuts energy per output token by **47%** vs GPU-only (`1.25` vs `2.36 J/tok`).
2. **Keep `default_kv_lease_ttl=10000` (10 s) for multi-turn agents.** Shortening `default_kv_lease_ttl` to `2000` ms (`2s`) with `eviction_high_watermark_ratio=0.95` regresses `C=48` cache hit rate by **-8.5 pp** (`67.3% → 58.8%`) and increases eviction churn by **+27.6%** (`173.0 → 220.7 GB`). Enabling `VLLM_MOONCAKE_STORE_SELECTIVE_LEASE=1` instead adds **+2.2 pp** retention (`69.5%`) at the same 64 GiB footprint.
3. **Single-node non-RDMA bottleneck is TCP loopback, not Python receive threads.** Increasing `VLLM_MOONCAKE_LOAD_RECV_THREADS` from `1` to `8` changes peak PCIe RX only marginally (`4.12 → 4.26 GB/s` at `C=32`), compared to `56.89 GB/s` for native pinned-memory DMA (`13.5×` gap). For **single-node non-RDMA** deployments prioritizing minimum TTFT, native `OffloadingConnector` is faster today; `MooncakeStoreConnector` shines on **RDMA clusters**, **multi-node shared KV pools** (see [vLLM x Mooncake Store Performance](vllm-v1-mooncake-store.md)), and **oversubscribed multi-turn pools** where retention, decode stability, and cross-instance reuse matter most.
