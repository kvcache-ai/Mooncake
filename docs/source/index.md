---
html_theme.sidebar_secondary.remove: true
tocdepth: 1
---

(welcome-to-mooncake)=
# Mooncake Documentation

Move tensors across nodes and share KV cache across instances for distributed
LLM inference and training.

::::{container} home-actions

:::{button-ref} getting_started/quick-start
:ref-type: doc
:color: primary

Quick Start →
:::

:::{button-ref} deployment/index
:ref-type: doc
:class: home-deployment

Deployment guides
:::

::::

## Popular guides

::::{grid} 1 2 2 2
:gutter: 3
:class-container: home-guides

:::{grid-item-card} {octicon}`workflow;22px` Deploy with SGLang
:link: deployment/integrations/sglang/index
:link-type: doc
:link-alt: Deploy with SGLang
:shadow: none

Set up disaggregated serving or use Mooncake Store as the L3 cache for HiCache.
:::

:::{grid-item-card} {octicon}`zap;22px` Deploy with vLLM
:link: deployment/integrations/vllm/index
:link-type: doc
:link-alt: Deploy with vLLM
:shadow: none

Transfer KV cache from prefill to decode workers or share it across instances.
:::

:::{grid-item-card} {octicon}`rocket;22px` Deploy with TokenSpeed
:columns: 12
:link: deployment/integrations/tokenspeed
:link-type: doc
:link-alt: Deploy with TokenSpeed
:shadow: none

Reuse cached prefixes across restarts or transfer KV cache between prefill and decode engines.
:::

:::{grid-item-card} {octicon}`terminal;22px` Build from source
:link: getting_started/build
:link-type: doc
:link-alt: Build from source
:shadow: none

Choose dependencies and build options for your hardware and network.
:::

:::{grid-item-card} {octicon}`tools;22px` Troubleshooting
:link: troubleshooting/index
:link-type: doc
:link-alt: Troubleshooting
:shadow: none

Look up error codes and diagnose connection, storage, or runtime issues.
:::

::::

## Core components

- [Transfer Engine](design/transfer-engine/index.md) moves tensors between devices and hosts over RDMA, TCP, and other transports.
  - [TENT](design/tent/overview.md) selects transfer paths dynamically across different interconnects.
- [Mooncake Store](design/store/mooncake-store.md) pools memory and SSD storage so serving instances can reuse KV cache.
  - [Store-RS](design/store/store-rs/index.md) is the Rust implementation of Mooncake Store.
  - [Store-P2P](design/store/store-p2p/index.md) is a distributed storage architecture for Mooncake Store. Each storage node independently manages its local storage space and replicas, while the Master handles cluster membership and global routing.
- [Mooncake PG](design/mooncake-backend-pg.md) provides collective and point-to-point communication for dynamic process groups.
- [Mooncake EP](design/mooncake-ep.md) dispatches tokens to experts and combines their outputs for mixture-of-experts inference.

**API reference** · [Python](api-reference/python/index.md) · [C++](api-reference/cpp/index.md) · [HTTP](api-reference/http/index.md) · [Rust](api-reference/rust/index.md)

## Blogs

[All Mooncake posts ↗](https://kvcache.ai/tag/mooncake/)

::::{grid} 1 2 2 3
:gutter: 3
:class-container: home-blogs

:::{grid-item-card} Mooncake on AWS EFA: Moving KV Cache over a Connectionless Fabric
:columns: 12
:img-top: https://kvcache.ai/blog/mooncake-on-aws-efa/featured.png
:img-alt: Per-peer connections compared with one shared EFA endpoint per network adapter
:link: https://kvcache.ai/blog/mooncake-on-aws-efa/
:link-alt: Mooncake on AWS EFA: Moving KV Cache over a Connectionless Fabric
:class-card: blog-featured
:shadow: none

**Transfer Engine** · Dec 16, 2026

Learn how Mooncake shares one endpoint per network adapter and how to enable EFA in SGLang and vLLM.
:::

:::{grid-item-card} ATOM Meets Mooncake: A Shared KV Pool for Agentic Serving on AMD Instinct GPUs
:img-top: https://kvcache.ai/blog/atom-meets-mooncake/featured.png
:img-alt: ATOM with Mooncake Store and Transfer Engine on AMD Instinct MI355X
:link: https://kvcache.ai/blog/atom-meets-mooncake/
:link-alt: ATOM Meets Mooncake: A Shared KV Pool for Agentic Serving on AMD Instinct GPUs
:class-card: blog-shared-cache
:shadow: none

**Agentic serving** · Nov 8, 2026
:::

:::{grid-item-card} Over One Trillion Tokens per Day: How Mooncake Powers Approaching.AI’s Token Factory
:img-top: https://kvcache.ai/blog/mooncake-in-approaching-ai/featured_hue86b549ecdd836b0c6b3aa760df33338_1244829_2a2b63e1a97ff4921bf0e665a65e1403.webp
:img-alt: The HiCache + Mooncake Store Architecture within a PD Group
:link: https://kvcache.ai/blog/mooncake-in-approaching-ai/
:link-alt: Over One Trillion Tokens per Day: How Mooncake Powers Approaching.AI’s Token Factory
:class-card: blog-token-factory
:shadow: none

**Case study** · Sep 15, 2026
:::

:::{grid-item-card} Mooncake for Miles: From Fragmented Rollout Data to Efficient Bulk I/O
:img-top: https://kvcache.ai/blog/mooncake-rl-rollout-data-transfer/featured_hue655d0112fa862027ab204efc8ff95c7_58042_8bb94c00d58ac807a3ff4bc8f8df21e2.webp
:img-alt: Miles rollout data transfer with Mooncake
:link: https://kvcache.ai/blog/mooncake-rl-rollout-data-transfer/
:link-alt: Mooncake for Miles: From Fragmented Rollout Data to Efficient Bulk I/O
:class-card: blog-bulk-transfer
:shadow: none

**RL training** · Aug 20, 2026
:::

:::{grid-item-card} Scaling KV Cache Beyond Memory with Mooncake SSD Offloading
:img-top: https://kvcache.ai/blog/scaling-kv-cache-beyond-memory/featured_huc52d82bb227581a966940933903d5e2c_479035_349926621d7fc55e030b6d364f46602b.webp
:img-alt: Mooncake SSD Offloading Architecture
:link: https://kvcache.ai/blog/scaling-kv-cache-beyond-memory/
:link-alt: Scaling KV Cache Beyond Memory with Mooncake SSD Offloading
:class-card: blog-ssd-offload
:shadow: none

**SSD offloading** · Jul 15, 2026
:::

:::{grid-item-card} How Much KV Cache Budget Do We Need for LLM Serving?
:img-top: https://kvcache.ai/blog/calculate-kvcache-cache-budge/featured_hu137d5fd64784a367d2cae0088c081616_54073_4242cb61033db09c45fd8739c71f32e2.webp
:img-alt: KV Cache Hit Rate Figure
:link: https://kvcache.ai/blog/calculate-kvcache-cache-budge/
:link-alt: How Much KV Cache Budget Do We Need for LLM Serving?
:class-card: blog-cache-budget
:shadow: none

**Capacity planning** · Jun 26, 2026
:::

:::{grid-item-card} Mooncake Joins the PyTorch Ecosystem
:img-top: https://kvcache.ai/blog/mooncake-joins-pytorch-ecosystem/featured.png
:img-alt: Mooncake joins the PyTorch Ecosystem
:link: https://kvcache.ai/blog/mooncake-joins-pytorch-ecosystem/
:link-alt: Mooncake Joins the PyTorch Ecosystem
:class-card: blog-ecosystem
:shadow: none

**Ecosystem** · Feb 12, 2026
:::

::::

:::{toctree}
:caption: Getting Started
:maxdepth: 1
:hidden:

getting_started/quick-start
Build from Source <getting_started/build>
:::

:::{toctree}
:caption: Deployment & Operations
:maxdepth: 1
:hidden:

Deployment Guides <deployment/index>
Store Observability <getting_started/observability>
troubleshooting/index
performance/index
:::

:::{toctree}
:caption: Integrations
:maxdepth: 1
:hidden:

SGLang <deployment/integrations/sglang/index>
vLLM <deployment/integrations/vllm/index>
TokenSpeed <deployment/integrations/tokenspeed>
LMCache <deployment/integrations/lmcache/index>
LMDeploy <deployment/integrations/lmdeploy>
:::

:::{toctree}
:caption: Architecture & Design
:maxdepth: 1
:hidden:

Overview <design/architecture>
design/transfer-engine/index
design/store/mooncake-store
Mooncake PG <design/mooncake-backend-pg>
Mooncake EP <design/mooncake-ep>
design/conductor/index
design/mooncake-reshard/index
design/p2p-store
SGLang HiCache <design/hicache-design>
:::

:::{toctree}
:caption: API Reference
:maxdepth: 1
:hidden:

api-reference/python/index
C++ <api-reference/cpp/index>
api-reference/http/index
api-reference/rust/index
:::

:::{toctree}
:caption: Community
:maxdepth: 1
:hidden:

community/governance
Ecosystem PRs <community/ecosystem-prs>
PyPI Downloads <community/pypi-downloads>
:::
