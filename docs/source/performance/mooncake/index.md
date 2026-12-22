# Mooncake Performance

This section collects Mooncake performance evaluations and benchmark results for Mooncake core components.

| Document | Area | Key Findings |
|----------|------|---------------|
| [Storage Benchmark](storage-benchmark) | Mooncake Store storage | Measures end-to-end storage performance across Mooncake Store operations and deployment configurations. |
| [Allocator Benchmark](allocator-benchmark-result) | Segment allocation | The optimized OffsetAllocator significantly improves utilization for uniform-size LLM KV cache allocation patterns. |
| [Allocation Strategy Benchmark](allocation-strategy-benchmark-result) | Allocation routing | Compares random and free-ratio-first allocation across segments, replicas, skewed capacity, and DSA-style KV+indexer workloads. |
| [SSD Offload Benchmark](ssd-offload-benchmark-results) | Cache hierarchy | SSD offload extends the KV cache hierarchy with NVMe, reducing the performance cliff after DRAM cache capacity is exhausted in long multi-turn conversations. |
| [Store-RS Benchmark Guide](store-rs-benchmark) | Rust-native Mooncake Store | CLI reference for throughput, latency, correctness verification, and soak runs. |
| [Store-RS Cold-Tier Performance Design](store-rs-cold-tier-performance) | Cold-tier storage | Optimization priorities and profiling guidance for ExtentStore; this page records design direction rather than benchmark results. |
| [Guide for tebench](tebench) | Transfer Engine | End-to-end bandwidth and latency benchmarking for classic TE and TENT backends across block size, batch size, and concurrency. |
| [T-Head PPU: ICN throughput and RDMA fallback](thead-ppu-icn.md) | Native TENT device transfers | On a ZW-M890P pair, TENT preferred MNNVL and selected RDMA on the first attempt when the same peer buffer advertised only RDMA. |

:::{toctree}
:maxdepth: 1
:hidden:

KV Cache Storage <storage-benchmark>
Memory Allocator <allocator-benchmark-result>
Allocation Strategies <allocation-strategy-benchmark-result>
SSD Offload <ssd-offload-benchmark-results>
Store-RS Benchmark Tool <store-rs-benchmark>
Store-RS Cold Tier <store-rs-cold-tier-performance>
Transfer Engine (tebench) <tebench>
T-Head PPU Interconnects <thead-ppu-icn>
:::
