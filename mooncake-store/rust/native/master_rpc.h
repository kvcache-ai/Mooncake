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
#include <memory>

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
typedef int mooncake_master_rpc_fn(mooncake_store_t store, const char *method,
                                   const uint8_t *args, size_t size,
                                   mooncake_rpc_buffer_t buffer, void *context);
mooncake_master_rpc_fn mooncake_store_master_rpc_v1;

#ifdef __cplusplus
}  // extern "C"

namespace mooncake {
class MasterClient;

struct StoreMasterRpc {
    static std::shared_ptr<MasterClient> acquire(mooncake_store_t store);
};
}  // namespace mooncake
#endif

#endif  // MOONCAKE_STORE_RUST_MASTER_RPC_H
