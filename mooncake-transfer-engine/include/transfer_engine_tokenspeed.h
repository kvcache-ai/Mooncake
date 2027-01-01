// Copyright 2024 KVCache.AI
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// TokenSpeed's C entry points to the transfer engine (tokenspeed-mooncake).
//
// A native host that owns the transfer engine -- TokenSpeed's Rust engine
// host -- calls these instead of the Python binding. Each entry behaves as the
// Python TransferEngine method of the same purpose does, so a host moving off
// the binding keeps the same transfer semantics: initialization
// (`initialize`), the RPC port (`get_rpc_port`), memory registration
// (`register_memory`, `unregister_memory`), and the synchronous batch WRITEs
// and READs (`batch_transfer_sync_write`, `batch_transfer_sync_write_pages`,
// `batch_transfer_sync_read`, `batch_transfer_sync_read_pages`), with their
// segment-handle cache, retry and timeout.
//
// The READ entries were added after ABI version 1 without changing it: a
// host that needs them looks them up and refuses a library that lacks them.

#ifndef TRANSFER_ENGINE_TOKENSPEED_H
#define TRANSFER_ENGINE_TOKENSPEED_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define TS_MOONCAKE_ABI_VERSION 1

typedef struct ts_mooncake_engine ts_mooncake_engine_t;

// The ABI version this library implements; a host refuses a mismatch.
int ts_mooncake_abi_version(void);

// A started engine, as `TransferEngine.initialize(local_hostname,
// metadata_server, protocol, device_name)` starts one; NULL on failure.
// `device_name` is a comma-separated device filter, empty for every device.
ts_mooncake_engine_t *ts_mooncake_create(const char *local_hostname,
                                         const char *metadata_server,
                                         const char *protocol,
                                         const char *device_name);

void ts_mooncake_destroy(ts_mooncake_engine_t *engine);

// The engine's RPC port: with the local hostname, its session id.
int ts_mooncake_rpc_port(ts_mooncake_engine_t *engine);

// Register `length` bytes at `addr` for any location; 0 on success.
int ts_mooncake_register(ts_mooncake_engine_t *engine, void *addr,
                         size_t length);

// Undo `ts_mooncake_register`; 0 on success.
int ts_mooncake_unregister(ts_mooncake_engine_t *engine, void *addr);

// WRITE `count` spans to the segment named `target` (a session id) and wait:
// span i copies `lengths[i]` bytes from local `sources[i]` to peer
// `destinations[i]`. 0 on success, negative on failure or timeout.
int ts_mooncake_write(ts_mooncake_engine_t *engine, const char *target,
                      const uint64_t *sources, const uint64_t *destinations,
                      const uint64_t *lengths, size_t count);

// WRITE a pages x fields grid to `target` and wait. `fields` holds
// `num_fields` rows of (src_base, src_stride, dst_base, dst_stride, length);
// span (f, i) copies `length` bytes from src_base + src_pages[i] * src_stride
// to dst_base + dst_pages[i] * dst_stride. Spans are submitted field-major in
// batches of at most `max_batch_size` (0: one batch). 0 on success, the first
// failing batch's status otherwise.
int ts_mooncake_write_pages(ts_mooncake_engine_t *engine, const char *target,
                            const int64_t *src_pages, const int64_t *dst_pages,
                            size_t num_pages, const int64_t *fields,
                            size_t num_fields, size_t max_batch_size);

// READ `count` spans from the segment named `target` and wait: span i copies
// `lengths[i]` bytes from peer `sources[i]` to local `destinations[i]`.
// 0 on success, negative on failure or timeout.
int ts_mooncake_read(ts_mooncake_engine_t *engine, const char *target,
                     const uint64_t *sources, const uint64_t *destinations,
                     const uint64_t *lengths, size_t count);

// READ a pages x fields grid from `target` and wait, as
// `ts_mooncake_write_pages` writes one: span (f, i) copies `length` bytes from
// peer src_base + src_pages[i] * src_stride to local dst_base + dst_pages[i] *
// dst_stride. 0 on success, the first failing batch's status otherwise.
int ts_mooncake_read_pages(ts_mooncake_engine_t *engine, const char *target,
                           const int64_t *src_pages, const int64_t *dst_pages,
                           size_t num_pages, const int64_t *fields,
                           size_t num_fields, size_t max_batch_size);

#ifdef __cplusplus
}
#endif

#endif  // TRANSFER_ENGINE_TOKENSPEED_H
