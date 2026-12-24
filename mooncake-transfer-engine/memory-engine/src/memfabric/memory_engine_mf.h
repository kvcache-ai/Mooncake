// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0
#pragma once

#include "mf_api.h"
#include "memory_engine.h"

namespace mooncake::mf {

class MemoryEngineMf final : public MemoryEngine {
   public:
    static Status Create(const MemoryEngineConfig &config,
                         std::unique_ptr<MemoryEngine> &engine);
    ~MemoryEngineMf() override;

    Status Join() override;
    Status Leave() override;
    Status GetGvaByRank(uint32_t rank, MemoryEngineMemType type,
                        void **gva) const override;
    Status GetDeviceVa(void *gva, void **deviceVa) const override;
    uint32_t GetLocalRank() const override;
    Status BatchCopy(
        const std::vector<MemoryEngineCopyEntry> &entries) override;
    Status RegisterMemory(void *addr, uint64_t size) override;
    Status UnregisterMemory(void *addr) override;
    Status Allocate(uint64_t size, MemoryEngineMemType type,
                    void **gva) override;
    Status Free(void *gva) override;

   private:
    MemoryEngineMf(BmApi &&api, uint32_t worldSize);

    BmApi mApi;
    const uint32_t mWorldSize;
    BmHandle mHandle = nullptr;
    bool mSdma = false;
    bool mJoined = false;
};

}  // namespace mooncake::mf
