# Classic CUDA NVLink completion benchmark

This benchmark creates two independent Transfer Engine processes on visible CUDA
devices 0 and 1. The receiver registers its GPU buffer and publishes its dynamic
P2P metadata endpoint. The sender submits asynchronous writes and reuses each
buffer slot only after its batch completes. No artificial delays are injected.

Build with `USE_CUDA=ON`, `USE_MNNVL=ON`, `USE_INTRA_NVLINK=ON`,
`USE_TENT=OFF`, and `BUILD_BENCHMARK=ON`, then build the
`nvlink_completion_bench` target. Select two peer-accessible GPUs explicitly:

```bash
CUDA_VISIBLE_DEVICES=0,1 ./build/benchmark/nvlink_completion_bench 32 16384 mixed 40000
```

Arguments are maximum outstanding batches, requests per repetition, workload,
and optional offered requests per second. A zero or omitted rate runs a closed
loop. A positive rate measures latency from the scheduled arrival, including
backpressure. Each run warms up, performs five repetitions, prints JSON metrics,
and checks received bytes before shutting down both engines.

Workloads are `small` (64 KiB), `uniform` (1 MiB), `large` (64 MiB), and
`mixed` (nine 64 KiB requests followed by one 64 MiB request). Each process
allocates 64 MiB per outstanding slot. The benchmark measures KV-sized transport
readiness and throughput; it does not measure end-to-end LLM inference.

For comparisons, use separate baseline and patched builds in A-B-B-A order with
identical GPU selection, request counts, arrival rates, and outstanding windows.
Report latency tradeoffs and submission costs alongside throughput, especially
when the offered rate exceeds the sender's CPU capacity.
