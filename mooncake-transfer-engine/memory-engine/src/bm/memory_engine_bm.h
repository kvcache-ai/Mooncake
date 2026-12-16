// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0
#pragma once

#include "bm_api.h"
#include "memory_engine.h"

namespace mooncake::bm {

class MemoryEngineBm final : public MemoryEngine {
   public:
    static Status Create(const MemoryEngineConfig &config,
                         std::unique_ptr<MemoryEngine> &engine);
    ~MemoryEngineBm() override;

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
    MemoryEngineBm(BmApi &&api, uint32_t worldSize);

    BmApi mApi;
    const uint32_t mWorldSize;
    BmHandle mHandle = nullptr;
    bool mSdma = false;
    bool mJoined = false;
};

}  // namespace mooncake::bm
