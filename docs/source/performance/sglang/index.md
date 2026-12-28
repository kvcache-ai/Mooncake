# SGLang Integration Performance

Benchmarks evaluating Mooncake's integration with SGLang across PD disaggregation and HiCache hierarchical KV cache storage.

| Document | Scenario | Highlights |
|----------|----------|---------------|
| [PD Disaggregation Performance](sglang-benchmark-results-v1) | SGLang PD disaggregation with Mooncake Transfer Engine | 1P1D PD disaggregation achieves approximately **30% lower ITL** while maintaining comparable throughput against two regular instances. |
| [HiCache x Mooncake Store Performance](sglang-hicache-benchmark-results-v1) | SGLang HiCache using Mooncake Store as L3 storage | Mooncake-backed HiCache improves prefill performance in multi-turn workloads by maintaining higher KV cache hit rates as conversation rounds grow. |

:::{toctree}
:maxdepth: 1
:hidden:

PD Disaggregation <sglang-benchmark-results-v1>
HiCache <sglang-hicache-benchmark-results-v1>
:::
