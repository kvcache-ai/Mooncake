# Conductor Architecture

## Overview

Mooncake Conductor is the KV-cache indexer used by cache-aware routers. It
subscribes to KV cache events from inference engines (vLLM, SGLang) and from
the Mooncake Store master, recomputes those events into its own prefix hashes,
maintains a global prefix cache table, and answers cache-hit queries over HTTP
and RPC.

The design goal is to let routers answer a simple scheduling question:
for this request prefix, which registered instance has the best reusable KV
cache locality, and on which cache tiers is that prefix available?

## Architecture

```mermaid
flowchart TD
    subgraph Router["Gateway or router"]
        HTTPClient["HTTP client (msgpack)"]
        RPCClient["ConductorClient (C++, Python, Rust)"]
    end

    subgraph Conductor["mooncake_conductor"]
        EventManager["EventManager"]
        Service["ConductorService"]
        ZMQClient["ZMQClient (one per service)"]
        KVEventHandler["KVEventHandler"]
        PrefixCacheTable["PrefixCacheTable"]
    end

    subgraph Publishers["Event publishers"]
        Engine["vLLM / SGLang engines"]
        Master["Mooncake Store master"]
    end

    Engine -->|ZMQ PUB, optional replay ROUTER| ZMQClient
    Master -->|ZMQ PUB| ZMQClient
    EventManager -->|creates and manages| ZMQClient
    ZMQClient -->|decoded batches| KVEventHandler
    KVEventHandler -->|store / remove / clear| PrefixCacheTable
    HTTPClient -->|HTTP :13333| EventManager
    RPCClient -->|coro_rpc :13334| EventManager
    EventManager --> Service
    Service -->|query, register, unregister| PrefixCacheTable
```

## Components

| Component | Responsibility |
|---|---|
| `EventManager` | Owns the process lifecycle, the HTTP server, the RPC server, and the active service map. Creates one `ZMQClient` and `KVEventHandler` per registered service. |
| `ConductorService` | Implements `Query`, `Register`, `Unregister`, `GetGlobalView`, and `ListServices`. The HTTP routes and the RPC methods share one instance, so both channels behave the same. |
| `ZMQClient` | Subscribes to one publisher endpoint, validates frames, tracks sequence numbers, and recovers gaps through the replay endpoint when one is configured. |
| `KVEventHandler` | Applies decoded vLLM, SGLang, or Mooncake events to the prefix table using the service's registration metadata and hash profile. |
| `PrefixCacheTable` | Holds per-context prefix entries with per-tier owners, binds each context to one hash profile, and computes query-time hits. |
| `ConductorClient` | RPC client in C++ (`conductor/client`), with a C ABI used by the Python (`mooncake.conductor`) and Rust bindings. |

## Data model

The prefix index is scoped by a context key:

```text
(tenant_id, model_name, lora_name, block_size)
```

Each context is bound to exactly one hash profile. Registering a service whose
hash profile conflicts with an existing binding for the same context is
rejected. Each context records which instances and DP ranks are registered in
it, and holds at most `max_blocks_per_context` prefix entries (default 200000).
When the cap is exceeded, the oldest entries are evicted in a batch down to 90%
of the cap; `0` disables the cap.

A prefix entry records owners per storage tier:

| Tier | Owner | Fed by |
|---|---|---|
| `device` | engine `(source, instance_id, dp_rank)` | vLLM `gpu` medium; SGLang `gpu`  medium |
| `cpu_local` | engine | SGLang `cpu` / `cpu_pinned` medium |
| `cpu_share` | shared store object | Mooncake `cpu` / `cpu_pinned` medium |
| `disk` | engine or shared store object | Mooncake `disk` |

Mooncake events with a medium other than `cpu`, `cpu_pinned`, or `disk` are ignored.

## Hash profiles

Conductor never trusts a block hash it cannot reproduce. Every service registers
a `hash_profile` that tells Conductor how the publisher hashes token blocks, and
`/query` recomputes the same hashes from the request tokens.

| `strategy` | `algorithm` | `index_projection` | Block coverage |
|---|---|---|---|
| `vllm_v1` | `sha256` (pickle) or `sha256_cbor` | `low64_be` | Complete blocks only |
| `sglang` | `sha256_raw` | `first64_be` | Includes the final partial block |
| `sglang_bigram` | `sha256_raw` | `first64_be` | Includes the final partial block; hashes adjacent token pairs |

`vllm_v1` also requires `python_hash_seed` (decimal `0..4294967295`,
`"random"`, or vLLM's default `"vllm-none-hash"`), from which Conductor derives
the chain root `root_digest`.
SGLang strategies have no seed; their root depends only on the optional
`cache_salt`.

vLLM 0.31.0rc3 and later hashes `cache_salt` as a tagged tuple
`("cache_salt", salt)`. Conductor uses that encoding for a `vllm_v1` context when
the engine version detected via `engine_http_base_url` is 0.31.0rc3 or later (see
[Configuration](#configuration)). A service without a detected version, such as
one registered without `engine_http_base_url`, uses its context's encoding, or
the older encoding in a new context. Services detected on both sides of
0.31.0rc3 cannot share a context. LoRA contexts keep the older encoding, because
vLLM 0.31.0rc3 and later also hashes the adapter path.

With an EAGLE, EAGLE-3 or MTP drafter, vLLM 0.33 and later hashes each block
together with the tokens that follow it (one, or more with several MTP modules).
Conductor learns that number for each instance from `lookahead_token_ids` in its
`BlockStored` events and queries the instance with the same rule, so instances
with and without such a drafter can share a context. A block matches only if the
prompt also contains the tokens after it. Until an instance's first such event,
Conductor queries it without lookahead, so it misses blocks that are already in
the Mooncake Store. Contexts with a cache layout do not support these hashes and
ignore the events.

Engine block hashes are projected to the 64-bit index key with the profile's
projection. For Mooncake Store events, the key is derived from the object key or
`connector_block_hash`, not from `seq_hashes`, which the master always leaves
empty.

## Event flow

1. A service is registered statically from `conductor_config.json` or
   dynamically through `POST /register` or the RPC `Register` method. The
   service key is `instance_id|tenant_id|dp_rank`. Re-registering an identical
   configuration is a no-op.
2. `EventManager` starts a `ZMQClient` that connects a `SUB` socket to the
   publisher endpoint. Each live message must have exactly three frames:
   `[topic, sequence (u64 big-endian), payload]`.
3. The payload is a msgpack array `[timestamp, [event_map, ...], dp_rank]`.
   Events must be maps; array-encoded events are rejected. Decoders exist for:
   - vLLM: `type` = `BlockStored`, `BlockRemoved`, `AllBlocksCleared`;
   - SGLang: the same type tags, with signed 64-bit hashes and optional bigram
     token pairs;
   - Mooncake Store: `event_type` = `stored`, `removed`, `cleared`
     (see [subscriber-guide](subscriber-guide.md)).
4. `KVEventHandler` maps the medium to a tier and applies the event:
   - vLLM and SGLang events are applied to the registered context and must
     carry the registered `dp_rank`;
   - Mooncake events take their context from the event envelope (`tenant_id`,
     `model_name`, `lora_name`, `block_size`), which must match the hash profile
     bound to that context. If a Mooncake event arrives before the first engine
     registers, Conductor tracks it in an unconfirmed context that engine
     registration confirms (or replaces on a profile conflict). The object key
     is parsed with the vLLM or SGLang key convention selected by the profile.
5. Multi-group and hybrid KV layouts (such as Mamba/SSM checkpoints or
   sliding-window attention) are discovered dynamically without a static model
   whitelist or custom connector layout events:
   - vLLM contexts promote from ordinary to grouped matching when GPU
     `BlockStored` events report multiple groups, non-full `kv_cache_spec_kind`,
     or `kv_cache_spec_sliding_window`. Mooncake Store objects for dynamic vLLM
     groups use AND across required groups and ANY-shard residency within each
     group, holding unconfirmed Store-only groups in provisional slots
     (fail-closed) until GPU events confirm the group policy.
   - SGLang contexts inspect `GET /server_info` (`hicache_object_layout`,
     `memory_usage`, and `disable_radix_cache`) for hybrid L3 layouts, and apply
     a runtime L3 object-key suffix guard that fails the context closed if
     non-ordinary component suffixes appear without a verified layout.
6. Clears are scoped to their owner: vLLM `AllBlocksCleared` clears that
   engine's `device` tier, SGLang `AllBlocksCleared` clears all of that engine's
   tiers, and Mooncake `cleared` drops every object bound to that
   `backend_id + tenant_id`.

## Sequence gaps and replay

`ZMQClient` treats a sequence number above `last + 1` as a gap.

- With a `replay_endpoint` (vLLM and SGLang only), the client buffers live
  messages, sends `["", from_seq]` on a `DEALER` socket, and applies the replayed
  range in order. The replay stream ends with sequence `UINT64_MAX` and an empty
  payload. Recovery is bounded to 30 seconds and to a 10000-message / 64 MiB
  buffer.
- Without a replay endpoint, and for every Mooncake publisher (the master has
  no replay service), a gap cannot be recovered.

When recovery is impossible, the source is marked stale: its entries are
removed from the index and further events from it are dropped until the
service is unregistered and registered again. On a dropped connection the
client reconnects after one second and, when replay is enabled, replays from
the last applied sequence.

## Query flow

1. A router obtains prompt token IDs, usually from an engine tokenizer endpoint.
2. The router calls `POST /query` (or RPC `Query`) with `model`, `block_size`,
   `token_ids`, and optional `tenant_id`, `lora_name`, `cache_salt`, and
   `instance_id`.
3. Conductor recomputes the prefix hash chain with the context's hash profile.
4. For each instance and DP rank, a cursor walks the chain through cumulative
   tier predicates. The first miss ends each predicate, so prefix continuity is
   preserved: `device <= cpu_local <= cpu_share <= disk`.
5. Instance-level tier counts are the maximum over that instance's ranks, and
   `longest_matched` equals `disk`. Counts are in tokens, clamped to the number
   of queried tokens (`n - 1` for `sglang_bigram`).
6. The router selects the best target instance and forwards the request.

## Configuration

Set `CONDUCTOR_CONFIG_PATH` to the configuration file. Files ending in
`.yaml` or `.yml` use YAML. Other paths use the JSON parser, which also
accepts JSONC comments. The default path is `$HOME/.mooncake/conductor_config.json`.

Static configuration lists services under `kvevent_instance`. The subscription
fields match `POST /register`, including the optional `engine_http_base_url`
field for vLLM and SGLang services. When `instance_id` is omitted, the entry key
is used. Entries with invalid subscription fields are logged and skipped.

```json
{
  "http_server_port": 13333,
  "rpc_server_port": 13334,
  "max_blocks_per_context": 200000,
  "kvevent_instance": {
    "vllm-prefill-node1": {
      "endpoint": "tcp://127.0.0.1:5557",
      "replay_endpoint": "tcp://127.0.0.1:5558",
      "type": "vLLM",
      "engine_http_base_url": "http://127.0.0.1:8000",
      "modelname": "qwen2.5",
      "lora_name": "",
      "tenant_id": "default",
      "block_size": 16,
      "dp_rank": 0,
      "hash_profile": {
        "strategy": "vllm_v1",
        "algorithm": "sha256_cbor",
        "python_hash_seed": "0",
        "index_projection": "low64_be"
      }
    }
  }
}
```

| Key | Default | Description |
|---|---|---|
| `http_server_port` | `13333` without a config file | HTTP port. Set it explicitly. |
| `rpc_server_port` | `13334` | RPC port. `0` disables the RPC server. |
| `max_blocks_per_context` | `200000` | Prefix entries kept per context (tenant, model, LoRA, block size); the oldest are evicted beyond it. `0` disables the cap. |
| `require_vllm_metrics_for_mamba` | `false` | When `true`, vLLM contexts that observe a `mamba` group fail closed unless `GET /metrics` confirmed `mamba_cache_mode="align"`. |
| `require_sglang_server_info` | `false` | When `true`, SGLang contexts fail closed immediately if `engine_http_base_url` is omitted or invalid, or if `GET /server_info` discovery still fails after retries are exhausted. |
| `kvevent_instance` | none | Static services keyed by name. |

`engine_http_base_url` is **required for new deployments** on every static
vLLM, vLLM-Ascend, and SGLang entry, and may also be passed as an optional
string field on HTTP `POST /register` (without altering the `GET /services` or
RPC `ServiceConfig` contract). Set it to the engine's reachable
`http://host:port` or `https://host:port` origin, without a path, query, or
credentials. This is distinct from the ZMQ `endpoint`. vLLM-Ascend uses the
same `type: "vLLM"` as vLLM. Do not set this field on Mooncake Store entries.
The `mooncake-conductor/conf/` directory contains equivalent examples in
`conductor_config.example.jsonc` and `conductor_config.example.yaml`.
In YAML, write integer fields such as `block_size` as unquoted decimal
numbers. Quote numeric `python_hash_seed` values to preserve the exact string.
For example, `"00"` and `"0"` produce different root digests.

At startup and on `POST /register` calls that provide `engine_http_base_url`,
Conductor probes the engine's native HTTP endpoints:
- **vLLM and vLLM-Ascend**: reads the JSON `version` field from `GET /version`
  (the vLLM server version, not the Ascend plugin package version) and
  stream-scans `GET /metrics` for `vllm:cache_config_info` (or
  `vllm_cache_config_info`) lines to check `mamba_cache_mode`. If any engine
  series reports a non-`"align"` `mamba_cache_mode`, contexts observing a `mamba`
  group fail closed.
- **SGLang**: reads `GET /server_info` for `version`, `page_size`,
  `disable_radix_cache`, `supernode_domain`, `hicache_object_layout`, and
  `internal_states[*].memory_usage` (including `token_capacity_swa`,
  `token_capacity_window`, and forward-compatible `is_hybrid_ssm` /
  `token_capacity_mamba`).

Ranks with the same engine HTTP origin and publisher type share one probe at
startup. No HTTP requests are made on the query or KV event processing path.

For upgrades with an old configuration file, omitting `engine_http_base_url`
logs a warning and keeps the compatibility version (`0.29.0` for vLLM and
vLLM-Ascend, `0.5.21` for SGLang); when `require_sglang_server_info` is `true`,
SGLang registrations with an omitted or invalid `engine_http_base_url` fail
closed immediately. If a valid configured address is not ready or times out
initially, Conductor logs a probe failure, continues subscribing with the
compatibility version, and runs bounded asynchronous background retries (up to
5 attempts with exponential backoff, cancelled immediately on unregister or
shutdown). While an SGLang cold-start probe is pending, queries on that context
return zero hits while KV events continue indexing; once `/server_info` succeeds
(or retries are exhausted, unless `require_sglang_server_info` is `true`), the
context activates its resolved layout or opens ordinary serving. A detected vLLM
version selects the `cache_salt` encoding described in
[Hash profiles](#hash-profiles).

## Environment variables

| Variable | Default | Description |
|---|---|---|
| `CONDUCTOR_CONFIG_PATH` | `$HOME/.mooncake/conductor_config.json` | Path to the static configuration file. |
| `CONDUCTOR_LOG_LEVEL` | `info` | `debug`, `info`, `warn`, or `error` (case-insensitive). Logs go to stderr. |

## Build and run

Conductor is built as part of the Mooncake CMake project. Version discovery
uses libcurl, whose development package is installed by `dependencies.sh`.
If libcurl lacks asynchronous DNS support, Conductor skips the configured
probes and uses compatibility versions so DNS resolution cannot stall startup.

```bash
cmake -S . -B build -DWITH_CONDUCTOR=ON
cmake --build build --target mooncake_conductor
```

`-DWITH_CONDUCTOR_RUST=ON` additionally builds the Rust client. The Python
client (`mooncake.conductor`) is built with the Mooncake Python package when
`WITH_CONDUCTOR=ON`.

```bash
export CONDUCTOR_CONFIG_PATH=conductor_config.json
export CONDUCTOR_LOG_LEVEL=info
./build/mooncake-conductor/mooncake_conductor
```

The process stops on `SIGINT` or `SIGTERM`.

## Project structure

```text
mooncake-conductor/
+-- include/conductor/   # public headers
+-- src/
|   +-- client/          # ConductorClient and C ABI
|   +-- common/          # shared types and helpers
|   +-- kvevent/         # EventManager, KVEventHandler, ConductorService, config
|   +-- prefixindex/     # PrefixCacheTable and hash strategies
|   +-- zmq/             # ZMQ client, transport, msgpack decoding
|   +-- main.cpp         # mooncake_conductor entry point
+-- rust/                # Rust client crate
+-- tests/
+-- CMakeLists.txt
```

See [Indexer API](../../api-reference/http/conductor-indexer.md) for the HTTP
API and [Python API](../../api-reference/python/conductor.md) for the client.
