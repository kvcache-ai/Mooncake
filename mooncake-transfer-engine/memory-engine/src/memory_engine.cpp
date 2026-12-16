// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0
#include "bm/memory_engine_bm.h"
#include "bm/memory_engine_server_bm.h"
#include "memory_engine.h"

namespace mooncake {

Status MemoryEngine::Create(const MemoryEngineConfig &config,
                            std::unique_ptr<MemoryEngine> &engine) {
    return bm::MemoryEngineBm::Create(config, engine);
}

MemoryEngineServer &MemoryEngineServer::Instance() {
    static bm::MemoryEngineServerBm server;
    return server;
}

}  // namespace mooncake
