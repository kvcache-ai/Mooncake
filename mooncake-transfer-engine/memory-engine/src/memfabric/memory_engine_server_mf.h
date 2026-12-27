// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0
#pragma once

#include <optional>
#include <string>

#include "mf_api.h"
#include "memory_engine.h"

namespace mooncake::mf {

class MemoryEngineServerMf final : public MemoryEngineServer {
   public:
    ~MemoryEngineServerMf() override;

    Status Start(const std::string &url) override;
    void Stop() override;

   private:
    std::optional<ConfigStoreApi> mApi;
    std::string mUrl;
    ConfigStoreHandle mHandle = nullptr;
};

}  // namespace mooncake::mf
