# Python

| Module | Description |
|--------|-------------|
| [Store-RS Python API](store-rs) | Store-RS-specific backend selection, compatibility behavior, and Python APIs |
| [Store-P2P Python API](store-p2p) | Backend selection, Real and Dummy Client initialization, and Python APIs for Store-P2P |
| [Mooncake Store](mooncake-store) | Distributed KV cache storage client — `put`/`get`/`remove`/`replicate` operations |
| [DataProto Structured Object Transfer](dataproto-structured-object-transfer) | Structured-object helpers for storing and retrieving DataProto-like payloads |
| [Transfer Engine](transfer-engine) | High-performance RDMA/TCP data transfer between nodes |
| [Conductor](conductor) | KV event publisher registration and prefix-cache queries for request routing |
| [EP Backend](ep-backend) | Expert-parallel backend for large MoE model deployment |

:::{toctree}
:maxdepth: 1
:hidden:

Store-RS <store-rs>
Store-P2P <store-p2p>
Mooncake Store <mooncake-store>
DataProto <dataproto-structured-object-transfer>
Transfer Engine <transfer-engine>
Conductor <conductor>
Mooncake EP and PG <ep-backend>
:::
