# vLLM Integration Performance

Benchmarks evaluating Mooncake's integration with vLLM across different backends and scenarios.

| Document | Scenario | Highlights |
|----------|----------|---------------|
| [PD Disaggregation Performance](vllm-v1-pd-performance) | PD disaggregation with Mooncake Connector | 1P1D PD disaggregation on H800 with 8x RoCE: **142.25 GB/s** peak transfer bandwidth (71.1% of theoretical), KV transfer overhead just **4.2%** of total TTFT at 32K tokens |
| [vLLM x Mooncake Store Performance](vllm-v1-mooncake-store) | distributed KV cache pool with Mooncake Store | Distributed KV cache pool improves throughput by **3.8x**, reduces P50 TTFT and E2E latency by **46x** and **8.6x**, and scales to **60 GPUs** with >95% cache hit rate |
| [Single-Node H200 KV Cache Offloading](vllm-v1-single-node-h200-offload) | single-node non-RDMA H200 KV offloading (`kv_both`) | Multi-turn coding-agent benchmark (9,408 requests) comparing embedded TCP MooncakeStore vs native `OffloadingConnector`: **+26.3 pp** cache retention at C=48 (`85.2%` at 128 GiB), **2.0x** lower decode ITL, **-47%** energy/tok, and lease-TTL / TCP-vs-DMA bottleneck ablations |

:::{toctree}
:maxdepth: 1
:hidden:

PD Disaggregation <vllm-v1-pd-performance>
Shared KV Cache <vllm-v1-mooncake-store>
Single-Node H200 Offloading <vllm-v1-single-node-h200-offload>

:::
