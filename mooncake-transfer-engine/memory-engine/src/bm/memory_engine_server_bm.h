// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0
#pragma once

#include <optional>
#include <string>

#include "bm_api.h"
#include "memory_engine.h"

namespace mooncake::bm {

class MemoryEngineServerBm final : public MemoryEngineServer {
   public:
    ~MemoryEngineServerBm() override;

    Status Start(const std::string &url) override;
    void Stop() override;

   private:
    std::optional<ConfigStoreApi> mApi;
    std::string mUrl;
    ConfigStoreHandle mHandle = nullptr;
};

}  // namespace mooncake::bm
