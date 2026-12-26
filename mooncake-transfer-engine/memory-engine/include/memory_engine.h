// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0
#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "common/base/status.h"

namespace mooncake {

enum class MemoryEngineMemType { HOST, DEVICE };
enum class MemoryEngineTransport { DEVICE_SDMA, DEVICE_RDMA, DEVICE_URMA };

struct MemoryEngineConfig {
    // All ranks connect to the same ConfigStore. For MemoryEngineServer,
    // use tcp://<server-ip>:<port>, e.g. tcp://192.168.1.10:5124.
    std::string storeUrl;
    uint32_t worldSize = 0;
    uint16_t deviceId = 0;
    // GVA space reserved per rank in GiB for host DRAM and device HBM. All
    // ranks, including those contributing no memory, must use the same window
    // sizes. Each window must cover the largest physical contribution of its
    // type.
    uint32_t maxHostMemSizeGiB = 2048;
    uint32_t maxDeviceMemSizeGiB = 64;
    // Local physical memory in GiB. Set both to zero to only consume memory.
    uint32_t hostMemSizeGiB = 0;
    uint32_t deviceMemSizeGiB = 0;
    MemoryEngineTransport transport = MemoryEngineTransport::DEVICE_SDMA;
};

struct MemoryEngineCopyEntry {
    const void *src = nullptr;
    void *dst = nullptr;
    uint64_t size = 0;  // Bytes
};

class MemoryEngine {
   public:
    // Create allocates the local contribution and obtains a rank from the
    // external ConfigStore. For now, callers must limit each process to one
    // MemoryEngine instance. Support for multiple instances is planned.
    static Status Create(const MemoryEngineConfig &config,
                         std::unique_ptr<MemoryEngine> &engine);
    virtual ~MemoryEngine() = default;

    // Serialize membership changes and destruction with copies and GVA use.
    virtual Status Join() = 0;
    virtual Status Leave() = 0;

    // Available after Create. A window base says nothing about the rank's
    // membership or the amount of physical memory backing the window.
    virtual Status GetGvaByRank(uint32_t rank, MemoryEngineMemType type,
                                void **gva) const = 0;
    // Translate one mapped GVA on the joined SDMA device. The caller owns
    // allocation bounds and must quiesce all users before Leave.
    virtual Status GetDeviceVa(void *gva, void **deviceVa) const = 0;
    virtual uint32_t GetLocalRank() const = 0;

    // Synchronous. Entries must be independent and refer to live buffers.
    virtual Status BatchCopy(
        const std::vector<MemoryEngineCopyEntry> &entries) = 0;

    // Register a caller-owned local buffer for reuse across copies. Size is
    // in bytes. For direct cross-rank copies without a swap buffer, register
    // non-pooled memory first when using DEVICE_RDMA or DEVICE_URMA.
    // DEVICE_RDMA requires the DRAM buffer's base address to be 4 KiB aligned.
    // After all copies finish, unregister the original base address before
    // freeing the buffer.
    virtual Status RegisterMemory(void *addr, uint64_t size) = 0;
    virtual Status UnregisterMemory(void *addr) = 0;

    // Allocate local pool memory in bytes and free it by its base GVA.
    virtual Status Allocate(uint64_t size, MemoryEngineMemType type,
                            void **gva) = 0;
    virtual Status Free(void *gva) = 0;
};

class MemoryEngineServer {
   public:
    static MemoryEngineServer &Instance();

    MemoryEngineServer(const MemoryEngineServer &) = delete;
    MemoryEngineServer &operator=(const MemoryEngineServer &) = delete;

    // Run the ConfigStore in a dedicated process. Serialize Start and Stop.
    // Listen on tcp://<local-ip>:<port>, e.g. tcp://192.168.1.10:5124.
    // Choose a local IP reachable by all ranks. Set
    // MemoryEngineConfig::storeUrl to this URL on each rank.
    virtual Status Start(const std::string &url) = 0;
    virtual void Stop() = 0;

   protected:
    MemoryEngineServer() = default;
    virtual ~MemoryEngineServer() = default;
};

}  // namespace mooncake
