// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0
#include "memfabric/memory_engine_mf.h"
#include "memfabric/memory_engine_server_mf.h"
#include "memory_engine.h"

namespace mooncake {

Status MemoryEngine::Create(const MemoryEngineConfig &config,
                            std::unique_ptr<MemoryEngine> &engine) {
    return mf::MemoryEngineMf::Create(config, engine);
}

MemoryEngineServer &MemoryEngineServer::Instance() {
    static mf::MemoryEngineServerMf server;
    return server;
}

}  // namespace mooncake
