# Mooncake x SGLang Integration

SGLang uses Mooncake to transfer KV cache between prefill and decode workers,
share cached prefixes through HiCache, and serve embedding tables with
[EngramStore](engram).

---

## PD Disaggregation

SGLang uses Mooncake's Transfer Engine for direct zero-copy KV cache transfer between prefill and decode instances over RDMA, with support for EP and EPD backends. In benchmarks, PD disaggregation with Mooncake achieves **~30% lower ITL** while maintaining comparable throughput.

```
  +-----------+   Transfer Engine (RDMA)   +------------+
  | SGLang    | ◄━━━━━━━━━━━━━━━━━━━━━━►   | SGLang     |
  | Prefill   |     KV cache blocks        | Decode     |
  +-----------+                            +------------+
```

**Related:** [Full PD Disaggregation Guide](pd-disaggregation) — installation, cross-node/same-node setup, XpYd topology, EP backend for MoE models, and EPD backend for multimodal models.

**Benchmark:** [PD Disaggregation Performance](../../../performance/sglang/sglang-benchmark-results-v1) — compares 1P1D disaggregation with regular SGLang instances.

---

## HiCache with Mooncake Store

HiCache extends SGLang's RadixAttention with three memory tiers, using Mooncake Store as the distributed L3 backend. When local cache misses, HiCache automatically prefetches KV blocks from remote storage via RDMA.

```
  +----------------------------------------------+
  | SGLang + HiCache                             |
  |  ┌─────────┐  ┌─────────┐  ┌──────────────┐  |
  |  │ L1(GPU) │  │ L2(CPU) │  │ L3(Mooncake) │  |
  |  └─────────┘  └─────────┘  └──────┬───────┘  |
  +-----------------------------------+----------+
                                      |
                             +--------+---------+
                             | Mooncake Store   |
                             | Distributed Pool |
                             +------------------+
```

**Related:**
- [HiCache Quick Start](hicache-quick-start) — minimal setup steps with hugepage sizing
- [HiCache Complete Guide](hicache-integration-v1) — full deployment, prefetch strategies, memory tuning, and architecture deep dive
- [SGLang Performance Benchmarks](../../../performance/sglang/index) — benchmark overview for PD disaggregation and HiCache with Mooncake

---

## EngramStore

Qwen3.8-Flash-Next engines can keep N-gram embedding tables in local host
memory or share one copy across several hosts over RDMA. Follow the
[EngramStore guide](engram) to launch the engines and verify shard placement.

::::{toctree}
:maxdepth: 1
:hidden:

PD Disaggregation <pd-disaggregation>
HiCache Quick Start <hicache-quick-start>
HiCache Deployment <hicache-integration-v1>
EngramStore <engram>
::::
