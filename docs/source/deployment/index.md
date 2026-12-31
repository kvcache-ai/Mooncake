# Deployment

Deploy and operate Mooncake across standalone hosts, SSD-backed storage, and
Kubernetes environments.

| Guide | Description |
|-------|-------------|
| [Mooncake Store Deployment and Tuning](mooncake-store-deployment-guide) | Configure Store clients, metadata services, storage tiers, and production tuning. |
| [Store-RS](store-rs/index) | Build, deploy, configure, and validate the Rust-native Store implementation. |
| [Store-P2P](store-p2p/index) | Build, deploy, configure, and validate the Store-P2P distributed storage architecture. |
| [Store-RS Cold-Tier Validation](store-rs/cold-tier) | Review cold-tier validation status and current test entry points. |
| [KV Cache Sharing and Isolation](kv-cache-sharing-and-isolation) | Define cache-sharing boundaries across models, releases, request groups, and Mooncake tenants. |
| [Kubernetes Deployment](kubernetes-deployment-guide/index) | Deploy Mooncake Store and Transfer Engine integrations on Kubernetes. |
| [SSD Storage](ssd/index) | Configure local SSD offload or a shared NVMe-over-Fabrics storage pool. |
| [Mooncake EP JIT Kernels](mooncake-ep-jit) | Configure the CUDA compiler, headers, and cache for runtime kernel compilation. |

:::{toctree}
:maxdepth: 1
:hidden:

Mooncake Store <mooncake-store-deployment-guide>
Store-RS <store-rs/index>
Store-P2P <store-p2p/index>
Kubernetes <kubernetes-deployment-guide/index>
Mooncake EP JIT Kernels <mooncake-ep-jit>
:::

## Framework Integrations

| Integration | Description |
|-------------|-------------|
| [SGLang](integrations/sglang/index) | Deploy PD disaggregation, set up HiCache L3 storage, or shard embedding tables with [EngramStore](integrations/sglang/engram). |
| [vLLM](integrations/vllm/index) | Deploy disaggregated prefill/decode and shared KV cache storage. |
| [TokenSpeed](integrations/tokenspeed) | Set up a shared L3 KV cache with Mooncake Store or split prefill and decode with Transfer Engine. |
| [LMCache](integrations/lmcache/index) | Use Mooncake as a distributed storage backend for LMCache. |
| [LMDeploy](integrations/lmdeploy) | Configure Mooncake as the PD disaggregation backend for LMDeploy. |
