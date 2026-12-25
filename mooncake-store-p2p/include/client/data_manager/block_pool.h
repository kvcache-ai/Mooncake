#pragma once

// BlockPool: everything about physical storage, and nothing about keys.
//
// A pool hides its entire hardware topology. One DramBlockPool can span several
// NUMA arenas; one SSDBlockPool can span several devices, files and allocators.
// It picks the physical target, handles alignment, balances load and falls over
// between targets internally. Above it, TilerManager sees only
// Allocate/Free/Get/Capacity/Usage/Capabilities and never learns a NUMA node, a
// device path or a file offset.
//
// Exhaustion returns NO_AVAILABLE_HANDLE. EvictEngine chooses victims,
// and destroying the last BlockAllocation releases the storage.

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <variant>
#include <vector>

#include <ylt/util/tl/expected.hpp>

#include "client/data_manager/block.h"
#include "common/types.h"

namespace mooncake {
class TransferEngine;

/**
 * Validate the per-allocator metadata budget. Nodes describe both live extents
 * and free regions, so max_capacity is not a maximum key count. Reserve at
 * least two nodes for an allocation and its remainder; UINT32_MAX is reserved
 * as the allocator's unused-node sentinel.
 */
tl::expected<void, ErrorCode> ValidateAllocatorCapacity(uint32_t init_capacity,
                                                        uint32_t max_capacity);

/**
 * @struct DramArenaConfig
 * @brief One contiguous DRAM region inside a DramBlockPool.
 */
struct DramArenaConfig {
    std::optional<int> numa_node;
    size_t capacity_bytes = 0;
    size_t alignment = 64;
    // Counts of metadata nodes, not bytes. Keep OffsetAllocator's defaults.
    uint32_t allocator_init_capacity = 128 * 1024;
    uint32_t allocator_max_capacity = 1u << 20;
};

struct DramBlockPoolConfig {
    std::vector<DramArenaConfig> arenas;
};

/**
 * @struct SSDDeviceConfig
 * @brief One file/device inside an SSDBlockPool.
 */
struct SSDDeviceConfig {
    std::string file_path;
    size_t capacity_bytes = 0;
    size_t alignment = 4096;
    bool fsync_on_commit = false;
    // Large devices holding small blocks may need more than 1M nodes. This
    // budget is per device: increasing it does not enlarge any DRAM allocator.
    uint32_t allocator_init_capacity = 128 * 1024;
    uint32_t allocator_max_capacity = 1u << 20;
};

struct SSDBlockPoolConfig {
    std::vector<SSDDeviceConfig> devices;
};

using BlockPoolConfig = std::variant<DramBlockPoolConfig, SSDBlockPoolConfig>;

/**
 * @class BlockPoolState
 * @brief The shared, reference-counted core of a pool.
 *
 * It owns every BlockDataHandle. Both the pool facade and every outstanding
 * BlockAllocation keep it alive, which is what lets a reader that obtained a
 * snapshot before Stop() finish safely afterwards.
 */
class BlockPoolState {
   public:
    virtual ~BlockPoolState() = default;

    /** Called exactly once per allocation, by ~BlockAllocation. */
    virtual tl::expected<void, ErrorCode> free(PhysicalBlockId id) = 0;
    /** Borrowed; valid while an allocation for `id` is alive. */
    virtual BlockDataHandle* get(PhysicalBlockId id) const = 0;
    virtual size_t capacity() const = 0;
    virtual size_t usage() const = 0;
    virtual BlockPoolCapabilities capabilities() const = 0;
};

/**
 * @class BlockPool
 */
class BlockPool {
   public:
    virtual ~BlockPool() = default;

    /**
     * @param alignment 0 means "use the pool's minimum alignment".
     * @return NO_AVAILABLE_HANDLE when out of space. The pool must have tried
     *         all of its own targets first; it must not evict to make room.
     */
    virtual tl::expected<BlockAllocation, ErrorCode> allocate(
        size_t size, size_t alignment) = 0;

    /**
     * @brief Pool-internal / test adaptor only.
     *
     * The normal path frees through ~BlockAllocation. Implementations must
     * detect an unknown id and a double free rather than corrupting state.
     */
    virtual tl::expected<void, ErrorCode> free(PhysicalBlockId id) = 0;

    virtual BlockDataHandle* get(PhysicalBlockId id) = 0;  // borrowed
    virtual size_t capacity() const = 0;
    virtual size_t usage() const = 0;
    virtual BlockPoolCapabilities capabilities() const = 0;

    /** Identity used in PhysicalBlockId::pool_id. */
    virtual UUID id() const = 0;
};

/**
 * @class DramBlockPool
 * @brief DRAM across one or more NUMA arenas.
 *
 * Arena selection, alignment and cross-arena fallback are private. When a
 * TransferEngine is supplied each arena is registered with it, so the pool
 * reports te_addressable and hands out TransferAddresses.
 */
class DramBlockPool final : public BlockPool {
   public:
    DramBlockPool(const DramBlockPoolConfig& config,
                  std::shared_ptr<TransferEngine> transfer_engine);
    ~DramBlockPool() override;

    tl::expected<void, ErrorCode> init();

    tl::expected<BlockAllocation, ErrorCode> allocate(
        size_t size, size_t alignment) override;
    tl::expected<void, ErrorCode> free(PhysicalBlockId id) override;
    BlockDataHandle* get(PhysicalBlockId id) override;
    size_t capacity() const override;
    size_t usage() const override;
    BlockPoolCapabilities capabilities() const override;
    UUID id() const override;

   private:
    std::shared_ptr<BlockPoolState> state_;
    DramBlockPoolConfig config_;
};

/**
 * @class SSDBlockPool
 * @brief A pure extent allocator over one or more device files.
 *
 * SSD handles expose file I/O only. The pool reports exhaustion to the
 * eviction engine and never frees live extents on its own.
 *
 * Use a dedicated backing file for each SSD allocator.
 */
class SSDBlockPool final : public BlockPool {
   public:
    explicit SSDBlockPool(const SSDBlockPoolConfig& config);
    ~SSDBlockPool() override;

    tl::expected<void, ErrorCode> init();

    tl::expected<BlockAllocation, ErrorCode> allocate(
        size_t size, size_t alignment) override;
    tl::expected<void, ErrorCode> free(PhysicalBlockId id) override;
    BlockDataHandle* get(PhysicalBlockId id) override;
    size_t capacity() const override;
    size_t usage() const override;
    BlockPoolCapabilities capabilities() const override;
    UUID id() const override;

   private:
    std::shared_ptr<BlockPoolState> state_;
    SSDBlockPoolConfig config_;
};

/**
 * @brief Build a pool from its configuration.
 *
 * Construction is centralized here so TilerManager and DataManager only
 * ever see the BlockPool interface. Supporting a new medium means editing this
 * one function; no layer above changes.
 */
tl::expected<std::shared_ptr<BlockPool>, ErrorCode> CreateBlockPool(
    const BlockPoolConfig& config,
    std::shared_ptr<TransferEngine> transfer_engine);

}  // namespace mooncake
