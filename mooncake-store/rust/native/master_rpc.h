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

#ifndef MOONCAKE_STORE_RUST_MASTER_RPC_H
#define MOONCAKE_STORE_RUST_MASTER_RPC_H

#include "store_c.h"

#ifdef __cplusplus
extern "C" {
#endif

/*
 * Binding ABI for the typed MasterClient methods in mooncake_store::master.
 * Arguments and results use the v1 layout in rust/native/master_rpc.cpp,
 * never the network protocol. The callback supplies writable space for the
 * result and retains ownership. Neither pointer is retained after return.
 * A negative return is an ErrorCode. Never retry a mutation on a buffer error.
 */
typedef uint8_t *(*mooncake_rpc_buffer_t)(void *context, size_t size);
typedef struct {
    void *handle;
    uint64_t client_id[2];
    int (*call)(void *handle, const char *method, const uint8_t *args,
                size_t size, mooncake_rpc_buffer_t buffer, void *context);
    void (*destroy)(void *handle);
} mooncake_master_client_t;

// A null client_id requests a new UUID. Otherwise pass both 64-bit halves.
// On success the caller owns the handle and must destroy it exactly once.
typedef int mooncake_master_connect_fn(const char *address, const char *tenant,
                                       const uint64_t *client_id,
                                       mooncake_master_client_t *out);
mooncake_master_connect_fn mooncake_store_master_connect_v1;

// Owned RPC-only Client. A null tenant in a query selects the bound tenant.
// Only read-only queries are exposed, never the managed Client's MasterClient.
typedef struct {
    void *handle;
    int (*batch_query_read_only)(void *handle, const char *tenant,
                                 const uint8_t *keys, size_t size,
                                 mooncake_rpc_buffer_t buffer, void *context);
    void (*destroy)(void *handle);
} mooncake_rpc_only_store_t;

typedef int mooncake_rpc_only_connect_fn(const char *address,
                                         const char *tenant,
                                         mooncake_rpc_only_store_t *out);
mooncake_rpc_only_connect_fn mooncake_store_rpc_only_connect_v1;

#ifdef __cplusplus
}  // extern "C"
#endif

#endif  // MOONCAKE_STORE_RUST_MASTER_RPC_H
