// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#ifndef TENT_MEMORY_ENGINE_CLIENT_H
#define TENT_MEMORY_ENGINE_CLIENT_H

#include <cstddef>
#include <cstdint>
#include <memory>
#include <vector>

#include "tent/common/status.h"

namespace mooncake {
namespace tent {

class Config;

enum class MemoryEngineMemType { Host, Device };

struct MemoryEngineCopyEntry {
    const void *src{};
    void *dst{};
    uint64_t size{};
};

enum class MemoryEngineCopyResult : int32_t {
    Ok = 0,
    InvalidArgument = -1,
    TimedOut = -5,
    Unsupported = -6,
    TransferFailed = -8,
};

class MemoryEngine {
   public:
    // The calling thread must already be bound to its Ascend device.
    static Status Create(const Config &config,
                         std::unique_ptr<MemoryEngine> *engine);
    static Status Create(std::unique_ptr<MemoryEngine> *engine);
    ~MemoryEngine();

    Status Join();
    // Quiesce any direct access to GVA before leaving.
    Status Leave();
    // Rounds the requested size up to a multiple of 1 GiB.
    Status Allocate(size_t size, MemoryEngineMemType type, void **address);
    // Stop direct access on all participants before freeing the region.
    Status Free(void *address);
    // Check a peer allocation before passing its GVA to a device kernel.
    // This is a snapshot. Keep the owner and allocation alive until completion.
    Status ValidateDeviceMapping(const void *base, size_t bytes) const;
    // TENT determines whether the submitted copy can be executed.
    // Entries must be independent and buffers must remain valid through
    // completion.
    Status BatchCopy(const std::vector<MemoryEngineCopyEntry> &entries,
                     std::vector<int32_t> *results);

   private:
    struct Impl;
    explicit MemoryEngine(std::unique_ptr<Impl> impl);

    std::unique_ptr<Impl> mImpl;
};

}  // namespace tent
}  // namespace mooncake

#endif
