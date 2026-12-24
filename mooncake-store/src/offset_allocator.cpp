// (C) Sebastian Aaltonen 2023
// MIT License (see file: LICENSE)

#include "offset_allocator/offset_allocator.h"

#include <cmath>
#include <iomanip>
#include <iostream>
#include <limits>
#include <stdexcept>

#include <fmt/format.h>

#include "common/byte_size.h"
#include "mutex.h"

#ifdef DEBUG
#include <assert.h>
#define ASSERT(x) assert(x)
// #define DEBUG_VERBOSE
#else
#define ASSERT(x)
#endif

#ifdef DEBUG_VERBOSE
#include <stdio.h>
#endif

#ifdef _MSC_VER
#include <intrin.h>
#endif

#include <cstring>

namespace mooncake::offset_allocator {
inline uint32 lzcnt_nonzero(uint32 v) {
#ifdef _MSC_VER
    unsigned long retVal;
    _BitScanReverse(&retVal, v);
    return 31 - retVal;
#else
    return __builtin_clz(v);
#endif
}

inline uint32 tzcnt_nonzero(uint32 v) {
#ifdef _MSC_VER
    unsigned long retVal;
    _BitScanForward(&retVal, v);
    return retVal;
#else
    return __builtin_ctz(v);
#endif
}

namespace SmallFloat {
static constexpr uint32 MANTISSA_BITS = 3;
static constexpr uint32 MANTISSA_VALUE = 1 << MANTISSA_BITS;
static constexpr uint32 MANTISSA_MASK = MANTISSA_VALUE - 1;
static constexpr uint64_t MAX_BIN_SIZE = 4026531840ull;  // 3.75GB

// Bin sizes follow floating point (exponent + mantissa) distribution (piecewise
// linear log approx) This ensures that for each size class, the average
// overhead percentage stays the same
uint32 uintToFloatRoundUp(uint32 size) {
    uint32 exp = 0;
    uint32 mantissa = 0;

    if (size < MANTISSA_VALUE) {
        // Denorm: 0..(MANTISSA_VALUE-1)
        mantissa = size;
    } else {
        // Normalized: Hidden high bit always 1. Not stored. Just like float.
        uint32 leadingZeros = lzcnt_nonzero(size);
        uint32 highestSetBit = 31 - leadingZeros;

        uint32 mantissaStartBit = highestSetBit - MANTISSA_BITS;
        exp = mantissaStartBit + 1;
        mantissa = (size >> mantissaStartBit) & MANTISSA_MASK;

        uint32 lowBitsMask = (1 << mantissaStartBit) - 1;

        // Round up!
        if ((size & lowBitsMask) != 0) mantissa++;
    }

    return (exp << MANTISSA_BITS) +
           mantissa;  // + allows mantissa->exp overflow for round up
}

uint32 uintToFloatRoundDown(uint32 size) {
    uint32 exp = 0;
    uint32 mantissa = 0;

    if (size < MANTISSA_VALUE) {
        // Denorm: 0..(MANTISSA_VALUE-1)
        mantissa = size;
    } else {
        // Normalized: Hidden high bit always 1. Not stored. Just like float.
        uint32 leadingZeros = lzcnt_nonzero(size);
        uint32 highestSetBit = 31 - leadingZeros;

        uint32 mantissaStartBit = highestSetBit - MANTISSA_BITS;
        exp = mantissaStartBit + 1;
        mantissa = (size >> mantissaStartBit) & MANTISSA_MASK;
    }

    return (exp << MANTISSA_BITS) | mantissa;
}

uint32 floatToUint(uint32 floatValue) {
    uint32 exponent = floatValue >> MANTISSA_BITS;
    uint32 mantissa = floatValue & MANTISSA_MASK;
    if (exponent == 0) {
        // Denorms
        return mantissa;
    } else {
        return (mantissa | MANTISSA_VALUE) << (exponent - 1);
    }
}
}  // namespace SmallFloat

// Utility functions
uint32 findLowestSetBitAfter(uint32 bitMask, uint32 startBitIndex) {
    uint32 maskBeforeStartIndex = (1 << startBitIndex) - 1;
    uint32 maskAfterStartIndex = ~maskBeforeStartIndex;
    uint32 bitsAfter = bitMask & maskAfterStartIndex;
    if (bitsAfter == 0) return OffsetAllocation::NO_SPACE;
    return tzcnt_nonzero(bitsAfter);
}

// __Allocator...
__Allocator::__Allocator(uint32 size, uint32 init_capacity, uint32 max_capacity)
    : m_size(size),
      m_current_capacity(std::max<uint32>(1, init_capacity)),
      m_max_capacity(std::max(m_current_capacity, max_capacity)) {
    if (sizeof(NodeIndex) == 2) {
        ASSERT(m_max_capacity <= 65536);
    }
    reset();
}

__Allocator::__Allocator(__Allocator&& other) noexcept
    : m_size(other.m_size),
      m_current_capacity(other.m_current_capacity),
      m_max_capacity(other.m_max_capacity),
      m_freeStorage(other.m_freeStorage),
      m_usedBinsTop(other.m_usedBinsTop),
      m_chunk_ptrs(std::move(other.m_chunk_ptrs)),
      m_chunks(std::move(other.m_chunks)),
      m_freeOffset(other.m_freeOffset) {
    memcpy(m_usedBins, other.m_usedBins, sizeof(uint8) * NUM_TOP_BINS);
    memcpy(m_binIndices, other.m_binIndices, sizeof(NodeIndex) * NUM_LEAF_BINS);

    other.m_chunk_ptrs.clear();
    other.m_chunks.clear();
    other.m_freeOffset = 0;
    other.m_freeStorage = 0;
    other.m_current_capacity = 0;
    other.m_max_capacity = 0;
    other.m_usedBinsTop = 0;
}

void __Allocator::resetBins() noexcept {
    m_usedBinsTop = 0;
    for (uint32 i = 0; i < NUM_TOP_BINS; i++) m_usedBins[i] = 0;
    for (uint32 i = 0; i < NUM_LEAF_BINS; i++) m_binIndices[i] = Node::unused;
}

void __Allocator::initSlot(uint32 index) noexcept {
    Node* slot = &nodeAt(index);
    std::memset(slot, 0, sizeof(Node));
    std::construct_at(slot);
    freeNodeAt(index) = index;
}

void __Allocator::ensureChunkForSlot(uint32 slot_index) {
    const uint32 chunk_index = slot_index >> kChunkShift;
    if (chunk_index < m_chunks.size()) {
        return;
    }
    m_chunks.reserve(chunk_index + 1);
    m_chunk_ptrs.reserve(chunk_index + 1);
    while (m_chunks.size() <= chunk_index) {
        const uint32 next_index = static_cast<uint32>(m_chunks.size());
        const uint32 slots = chunkSlotCount(next_index);
        ASSERT(slots > 0);
        auto chunk = allocateChunk(slots);
        m_chunk_ptrs.push_back({chunk->nodes(), chunk->freeNodes()});
        m_chunks.push_back(std::move(chunk));
    }
}

void __Allocator::growCapacityByOne() {
    ASSERT(m_current_capacity < m_max_capacity);
    ensureChunkForSlot(m_current_capacity);
    initSlot(m_current_capacity);
    m_current_capacity++;
}

bool __Allocator::shouldShrink() const noexcept {
    return m_freeStorage == m_size && m_freeOffset == 1 &&
           m_chunks.size() > 1 + kShrinkHysteresisChunks;
}

void __Allocator::shrinkToInitial(
    std::unique_ptr<ChunkControl>& retired_head) noexcept {
    if (m_chunks.size() <= 1) {
        return;
    }
    // Detach tail chunks [1..N-1] onto the intrusive retired list with zero
    // heap allocations so free() remains strictly noexcept.
    while (m_chunks.size() > 1) {
        auto chunk = std::move(m_chunks.back());
        m_chunks.pop_back();
        m_chunk_ptrs.pop_back();
        if (chunk) {
            chunk->next_retired = std::move(retired_head);
            retired_head = std::move(chunk);
        }
    }

    m_current_capacity = 1;
    m_freeOffset = 0;
    m_freeStorage = 0;
    resetBins();
    initSlot(0);
    insertNodeIntoBin(m_size, 0);
}

void __Allocator::releaseRetiredChunks(
    std::unique_ptr<ChunkControl>& retired_head) noexcept {
    while (retired_head) {
        auto next = std::move(retired_head->next_retired);
        retired_head = std::move(next);
    }
}

void __Allocator::reset() {
    const uint32 num_chunks =
        (m_current_capacity + kChunkSize - 1) >> kChunkShift;
    std::vector<std::unique_ptr<ChunkControl>> new_chunks;
    std::vector<ChunkPtrs> new_ptrs;
    new_chunks.reserve(num_chunks);
    new_ptrs.reserve(num_chunks);
    for (uint32 c = 0; c < num_chunks; ++c) {
        auto chunk = allocateChunk(chunkSlotCount(c));
        new_ptrs.push_back({chunk->nodes(), chunk->freeNodes()});
        new_chunks.push_back(std::move(chunk));
    }

    m_chunks = std::move(new_chunks);
    m_chunk_ptrs = std::move(new_ptrs);
    m_freeStorage = 0;
    m_freeOffset = 0;
    resetBins();

    // Lazily initialize only exposed slots [0, m_current_capacity), leaving
    // unexposed tail slots untouched so small segments do not fault extra RSS.
    for (uint32 i = 0; i < m_current_capacity; i++) {
        initSlot(i);
    }

    // Start state: Whole storage as one big node
    // Algorithm will split remainders and push them back as smaller nodes
    insertNodeIntoBin(m_size, 0);
}

OffsetAllocation __Allocator::allocate(uint32 size, bool round_up) {
    // Out of allocations?
    if (m_freeOffset == m_max_capacity) {
        return OffsetAllocation(OffsetAllocation::NO_SPACE,
                                OffsetAllocation::NO_SPACE);
    }

    // Round up to bin index to ensure that alloc >= bin
    // Gives us min bin index that fits the size
    uint32 minBinIndex = SmallFloat::uintToFloatRoundUp(size);

    uint32 minTopBinIndex = minBinIndex >> TOP_BINS_INDEX_SHIFT;
    uint32 minLeafBinIndex = minBinIndex & LEAF_BINS_INDEX_MASK;

    uint32 topBinIndex = minTopBinIndex;
    uint32 leafBinIndex = OffsetAllocation::NO_SPACE;

    // If top bin exists, scan its leaf bin. This can fail (NO_SPACE).
    if (m_usedBinsTop & (1 << topBinIndex)) {
        leafBinIndex =
            findLowestSetBitAfter(m_usedBins[topBinIndex], minLeafBinIndex);
    }

    // If we didn't find space in top bin, we search top bin from +1
    if (leafBinIndex == OffsetAllocation::NO_SPACE) {
        topBinIndex = findLowestSetBitAfter(m_usedBinsTop, minTopBinIndex + 1);

        // Every leaf in a higher top bin can satisfy the request.
        if (topBinIndex != OffsetAllocation::NO_SPACE) {
            leafBinIndex = tzcnt_nonzero(m_usedBins[topBinIndex]);
        }
    }

    uint32 binIndex;
    uint32 nodeIndex;
    if (topBinIndex != OffsetAllocation::NO_SPACE) {
        binIndex = (topBinIndex << TOP_BINS_INDEX_SHIFT) | leafBinIndex;
        nodeIndex = m_binIndices[binIndex];
    } else {
        if (round_up) {
            return OffsetAllocation(OffsetAllocation::NO_SPACE,
                                    OffsetAllocation::NO_SPACE);
        }

        // Free nodes are rounded down into bins. An exact request can
        // fit a node in the bin just below the rounded-up search start.
        binIndex = SmallFloat::uintToFloatRoundDown(size);
        nodeIndex = m_binIndices[binIndex];
        while (nodeIndex != Node::unused &&
               nodeAt(nodeIndex).dataSize < size) {
            nodeIndex = nodeAt(nodeIndex).binListNext;
        }
        if (nodeIndex == Node::unused) {
            return OffsetAllocation(OffsetAllocation::NO_SPACE,
                                    OffsetAllocation::NO_SPACE);
        }
        topBinIndex = binIndex >> TOP_BINS_INDEX_SHIFT;
        leafBinIndex = binIndex & LEAF_BINS_INDEX_MASK;
    }
    Node& node = nodeAt(nodeIndex);
    uint32 nodeTotalSize = node.dataSize;
    // Modified in Mooncake project: Round up to bin size. Otherwise when this
    // node is freed, if it cannot be merged with neighbors, it will be inserted
    // to a smaller bin.
    uint32 roundupSize = size;
#ifndef OFFSET_ALLOCATOR_NOT_ROUND_UP
    if (round_up) {
        roundupSize = SmallFloat::floatToUint(minBinIndex);
    }
#endif
    uint32 reminderSize = nodeTotalSize - roundupSize;

    // Confirm a split remainder actually needs a new slot before growing
    // m_current_capacity or allocating a new chunk. Doing this before any
    // state mutation preserves strong exception safety on std::bad_alloc.
    if (reminderSize > 0 && m_freeOffset == m_current_capacity) {
        growCapacityByOne();
    }

    node.dataSize = roundupSize;
    node.used = true;
    if (node.binListPrev != Node::unused) {
        nodeAt(node.binListPrev).binListNext = node.binListNext;
    } else {
        m_binIndices[binIndex] = node.binListNext;
    }
    if (node.binListNext != Node::unused) {
        nodeAt(node.binListNext).binListPrev = node.binListPrev;
    }
    m_freeStorage -= nodeTotalSize;
#ifdef DEBUG_VERBOSE
    printf("Free storage: %u (-%u) (allocate)\n", m_freeStorage, nodeTotalSize);
#endif

    // Bin empty?
    if (m_binIndices[binIndex] == Node::unused) {
        // Remove a leaf bin mask bit
        m_usedBins[topBinIndex] &= ~(1 << leafBinIndex);

        // All leaf bins empty?
        if (m_usedBins[topBinIndex] == 0) {
            // Remove a top bin mask bit
            m_usedBinsTop &= ~(1 << topBinIndex);
        }
    }

    // Push back reminder N elements to a lower bin
    if (reminderSize > 0) {
        uint32 newNodeIndex =
            insertNodeIntoBin(reminderSize, node.dataOffset + roundupSize);

        // Link nodes next to each other so that we can merge them later if both
        // are free And update the old next neighbor to point to the new node
        // (in middle)
        if (node.neighborNext != Node::unused)
            nodeAt(node.neighborNext).neighborPrev = newNodeIndex;
        nodeAt(newNodeIndex).neighborPrev = nodeIndex;
        nodeAt(newNodeIndex).neighborNext = node.neighborNext;
        node.neighborNext = newNodeIndex;
    }

    return OffsetAllocation(node.dataOffset, nodeIndex);
}

uint32 __Allocator::free(OffsetAllocation allocation) noexcept {
    std::unique_ptr<ChunkControl> retired_head;
    const uint32 merged_size = free(allocation, retired_head);
    releaseRetiredChunks(retired_head);
    return merged_size;
}

uint32 __Allocator::free(OffsetAllocation allocation,
                         std::unique_ptr<ChunkControl>& retired_head) noexcept {
    ASSERT(allocation.metadata != OffsetAllocation::NO_SPACE);
    if (m_chunks.empty() || m_current_capacity == 0) return 0;

    uint32 nodeIndex = allocation.metadata;
    Node& node = nodeAt(nodeIndex);

    // Double delete check
    ASSERT(node.used == true);

    // Merge with neighbors...
    uint32 offset = node.dataOffset;
    uint32 size = node.dataSize;

    if ((node.neighborPrev != Node::unused) &&
        (nodeAt(node.neighborPrev).used == false)) {
        // Previous (contiguous) free node: Change offset to previous node
        // offset. Sum sizes
        Node& prevNode = nodeAt(node.neighborPrev);
        offset = prevNode.dataOffset;
        size += prevNode.dataSize;

        // Remove node from the bin linked list and put it in the freelist
        removeNodeFromBin(node.neighborPrev);

        ASSERT(prevNode.neighborNext == nodeIndex);
        node.neighborPrev = prevNode.neighborPrev;
    }

    if ((node.neighborNext != Node::unused) &&
        (nodeAt(node.neighborNext).used == false)) {
        // Next (contiguous) free node: Offset remains the same. Sum sizes.
        Node& nextNode = nodeAt(node.neighborNext);
        size += nextNode.dataSize;

        // Remove node from the bin linked list and put it in the freelist
        removeNodeFromBin(node.neighborNext);

        ASSERT(nextNode.neighborPrev == nodeIndex);
        node.neighborNext = nextNode.neighborNext;
    }

    uint32 neighborNext = node.neighborNext;
    uint32 neighborPrev = node.neighborPrev;

    // Insert the removed node to freelist
#ifdef DEBUG_VERBOSE
    printf("Putting node %u into freelist[%u] (free)\n", nodeIndex,
           m_freeOffset - 1);
#endif
    freeNodeAt(--m_freeOffset) = nodeIndex;

    // Insert the (combined) free node to bin
    uint32 combinedNodeIndex = insertNodeIntoBin(size, offset);

    // Connect neighbors with the new combined node
    if (neighborNext != Node::unused) {
        nodeAt(combinedNodeIndex).neighborNext = neighborNext;
        nodeAt(neighborNext).neighborPrev = combinedNodeIndex;
    }
    if (neighborPrev != Node::unused) {
        nodeAt(combinedNodeIndex).neighborPrev = neighborPrev;
        nodeAt(neighborPrev).neighborNext = combinedNodeIndex;
    }

    if (shouldShrink()) {
        shrinkToInitial(retired_head);
    }

    return m_freeOffset < m_max_capacity ? size : 0;
}

uint32 __Allocator::insertNodeIntoBin(uint32 size, uint32 dataOffset) {
    // Round down to bin index to ensure that bin >= alloc
    uint32 binIndex = SmallFloat::uintToFloatRoundDown(size);

    uint32 topBinIndex = binIndex >> TOP_BINS_INDEX_SHIFT;
    uint32 leafBinIndex = binIndex & LEAF_BINS_INDEX_MASK;

    // Bin was empty before?
    if (m_binIndices[binIndex] == Node::unused) {
        // Set bin mask bits
        m_usedBins[topBinIndex] |= 1 << leafBinIndex;
        m_usedBinsTop |= 1 << topBinIndex;
    }

    // Take a freelist node and insert on top of the bin linked list (next = old
    // top)
    uint32 topNodeIndex = m_binIndices[binIndex];
    uint32 nodeIndex = freeNodeAt(m_freeOffset++);
#ifdef DEBUG_VERBOSE
    printf("Getting node %u from freelist[%u]\n", nodeIndex, m_freeOffset - 1);
#endif
    Node& node = nodeAt(nodeIndex);
    node.dataOffset = dataOffset;
    node.dataSize = size;
    node.binListPrev = Node::unused;
    node.binListNext = topNodeIndex;
    node.neighborPrev = Node::unused;
    node.neighborNext = Node::unused;
    node.used = false;
    if (topNodeIndex != Node::unused)
        nodeAt(topNodeIndex).binListPrev = nodeIndex;
    m_binIndices[binIndex] = nodeIndex;

    m_freeStorage += size;
#ifdef DEBUG_VERBOSE
    printf("Free storage: %u (+%u) (insertNodeIntoBin)\n", m_freeStorage, size);
#endif

    return nodeIndex;
}

void __Allocator::removeNodeFromBin(uint32 nodeIndex) {
    Node& node = nodeAt(nodeIndex);

    if (node.binListPrev != Node::unused) {
        // Easy case: We have previous node. Just remove this node from the
        // middle of the list.
        nodeAt(node.binListPrev).binListNext = node.binListNext;
        if (node.binListNext != Node::unused)
            nodeAt(node.binListNext).binListPrev = node.binListPrev;
    } else {
        // Hard case: We are the first node in a bin. Find the bin.

        // Round down to bin index to ensure that bin >= alloc
        uint32 binIndex = SmallFloat::uintToFloatRoundDown(node.dataSize);

        uint32 topBinIndex = binIndex >> TOP_BINS_INDEX_SHIFT;
        uint32 leafBinIndex = binIndex & LEAF_BINS_INDEX_MASK;

        m_binIndices[binIndex] = node.binListNext;
        if (node.binListNext != Node::unused)
            nodeAt(node.binListNext).binListPrev = Node::unused;

        // Bin empty?
        if (m_binIndices[binIndex] == Node::unused) {
            // Remove a leaf bin mask bit
            m_usedBins[topBinIndex] &= ~(1 << leafBinIndex);

            // All leaf bins empty?
            if (m_usedBins[topBinIndex] == 0) {
                // Remove a top bin mask bit
                m_usedBinsTop &= ~(1 << topBinIndex);
            }
        }
    }

    // Insert the node to freelist
#ifdef DEBUG_VERBOSE
    printf("Putting node %u into freelist[%u] (removeNodeFromBin)\n", nodeIndex,
           m_freeOffset - 1);
#endif
    freeNodeAt(--m_freeOffset) = nodeIndex;

    m_freeStorage -= node.dataSize;
#ifdef DEBUG_VERBOSE
    printf("Free storage: %u (-%u) (removeNodeFromBin)\n", m_freeStorage,
           node.dataSize);
#endif
}

uint32 __Allocator::allocationSize(OffsetAllocation allocation) const {
    if (allocation.metadata == OffsetAllocation::NO_SPACE) return 0;
    if (m_chunks.empty() || m_current_capacity == 0) return 0;

    return nodeAt(allocation.metadata).dataSize;
}

OffsetAllocStorageReport __Allocator::storageReport() const {
    uint32 largestFreeRegion = 0;
    uint32 freeStorage = 0;

    // Out of allocations? -> Zero free space
    if (m_freeOffset < m_max_capacity) {
        freeStorage = m_freeStorage;
        if (m_usedBinsTop) {
            uint32 topBinIndex = 31 - lzcnt_nonzero(m_usedBinsTop);
            uint32 leafBinIndex = 31 - lzcnt_nonzero(m_usedBins[topBinIndex]);
            largestFreeRegion = SmallFloat::floatToUint(
                (topBinIndex << TOP_BINS_INDEX_SHIFT) | leafBinIndex);
            ASSERT(freeStorage >= largestFreeRegion);
        }
    }

    return {.totalFreeSpace = freeStorage,
            .largestFreeRegion = largestFreeRegion};
}

OffsetAllocStorageReportFull __Allocator::storageReportFull() const {
    OffsetAllocStorageReportFull report;
    for (uint32 i = 0; i < NUM_LEAF_BINS; i++) {
        uint32 count = 0;
        uint32 nodeIndex = m_binIndices[i];
        while (nodeIndex != Node::unused) {
            nodeIndex = nodeAt(nodeIndex).binListNext;
            count++;
        }
        report.freeRegions[i] = {.size = SmallFloat::floatToUint(i),
                                 .count = count};
    }
    return report;
}

// OffsetAllocationHandle implementation
OffsetAllocationHandle::OffsetAllocationHandle(
    std::weak_ptr<OffsetAllocator> allocator, OffsetAllocation allocation,
    uint64_t base, uint64_t size)
    : m_allocator(std::move(allocator)),
      m_allocation(allocation),
      real_base(base),
      requested_size(size) {}

OffsetAllocationHandle::OffsetAllocationHandle(
    OffsetAllocationHandle&& other) noexcept
    : m_allocator(std::move(other.m_allocator)),
      m_allocation(other.m_allocation),
      real_base(other.real_base),
      requested_size(other.requested_size) {
    other.m_allocation = {OffsetAllocation::NO_SPACE,
                          OffsetAllocation::NO_SPACE};
    other.real_base = 0;
    other.requested_size = 0;
}

OffsetAllocationHandle& OffsetAllocationHandle::operator=(
    OffsetAllocationHandle&& other) noexcept {
    if (this != &other) {
        // Free current allocation if valid{
        auto allocator = m_allocator.lock();
        if (allocator) {
            allocator->freeAllocation(m_allocation, requested_size);
        }

        // Move from other
        m_allocator = std::move(other.m_allocator);
        m_allocation = other.m_allocation;
        real_base = other.real_base;
        requested_size = other.requested_size;

        // Reset other
        other.m_allocation = {OffsetAllocation::NO_SPACE,
                              OffsetAllocation::NO_SPACE};
        other.real_base = 0;
        other.requested_size = 0;
    }
    return *this;
}

OffsetAllocationHandle::~OffsetAllocationHandle() {
    auto allocator = m_allocator.lock();
    if (allocator) {
        allocator->freeAllocation(m_allocation, requested_size);
    }
}

// Helper function to calculate the multiplier
static uint64_t calculateMultiplier(size_t size) {
    uint64_t multiplier_bits = 0;
    for (; SmallFloat::MAX_BIN_SIZE < (size >> multiplier_bits);
         multiplier_bits++) {
    }
    return multiplier_bits;
}

// Thread-safe OffsetAllocator implementation
std::shared_ptr<OffsetAllocator> OffsetAllocator::create(uint64_t base,
                                                         size_t size,
                                                         uint32 init_capacity,
                                                         uint32 max_capacity) {
    // Use a custom deleter to allow private constructor
    return std::shared_ptr<OffsetAllocator>(
        new OffsetAllocator(base, size, init_capacity, max_capacity));
}

OffsetAllocator::OffsetAllocator(uint64_t base, size_t size,
                                 uint32 init_capacity, uint32 max_capacity)
    : m_base(base),
      m_multiplier_bits(calculateMultiplier(size)),
      m_capacity(size) {
    m_allocator = std::make_unique<__Allocator>(size >> m_multiplier_bits,
                                                init_capacity, max_capacity);
    m_largest_free_region.store(
        m_allocator->storageReport().largestFreeRegion << m_multiplier_bits,
        std::memory_order_relaxed);
}

std::optional<OffsetAllocationHandle> OffsetAllocator::allocate(size_t size) {
    return allocateImpl(size, true);
}

std::optional<OffsetAllocationHandle> OffsetAllocator::allocateExact(
    size_t size) {
    return allocateImpl(size, false);
}

std::optional<OffsetAllocationHandle> OffsetAllocator::allocateImpl(
    size_t size, bool round_up) {
    if (size == 0) {
        return std::nullopt;
    }

    const uint64_t largest_free_region = getLargestFreeRegion();
    if (size > (round_up ? largest_free_region : m_capacity)) {
        return std::nullopt;
    }

    const size_t fake_size =
        m_multiplier_bits > 0
            ? ((size + (static_cast<uint64_t>(1) << m_multiplier_bits) - 1u) >>
               m_multiplier_bits)
            : size;

    if (fake_size > SmallFloat::MAX_BIN_SIZE) {
        return std::nullopt;
    }
    if (!round_up && size > largest_free_region) {
        // The cached hint can report the start of the highest free bin.
        // Exact requests may still fit a larger node inside that bin.
        const uint32 boundary = SmallFloat::floatToUint(
            SmallFloat::uintToFloatRoundDown(static_cast<uint32>(fake_size)));
        if (boundary > (largest_free_region >> m_multiplier_bits)) {
            return std::nullopt;
        }
    }

    MutexLocker guard(&m_mutex);
    if (!m_allocator) {
        return std::nullopt;
    }

    OffsetAllocation allocation = m_allocator->allocate(fake_size, round_up);
    if (allocation.isNoSpace()) {
        // A request can pass the conservative hint but still fail because
        // the allocator state changed concurrently. Tighten the hint after
        // observing the authoritative state under the mutex.
        refreshLargestFreeRegion();
        if (VLOG_IS_ON(1)) {
            // We're already holding m_mutex, so use the internal method.
            const OffsetAllocatorMetrics metrics = get_metrics_internal();
            VLOG(1) << "OffsetAllocator allocation failed: size=" << size
                    << ", fake_size=" << fake_size << ", " << metrics;
        }
        return std::nullopt;
    }

    // Update lightweight metrics
    m_allocated_size += size;
    m_allocated_num++;

    const uint64_t real_base =
        m_base + (allocation.getOffset() << m_multiplier_bits);
    guard.unlock();

    // Handle construction and weak_ptr reference-counting do not access
    // allocator state and should not extend the serialized critical section.
    // The handle keeps only a weak reference; weak_from_this() avoids taking
    // and dropping a strong one.
    return OffsetAllocationHandle(weak_from_this(), allocation, real_base,
                                  size);
}

uint64_t OffsetAllocator::normalizedAllocationSize(size_t size) const {
    if (size == 0) {
        return 0;
    }
    const uint64_t quantum = uint64_t{1} << m_multiplier_bits;
    if (size > std::numeric_limits<uint64_t>::max() - (quantum - 1)) {
        return 0;
    }
    const uint64_t fake_size = (size + quantum - 1) >> m_multiplier_bits;
    if (fake_size > SmallFloat::MAX_BIN_SIZE) {
        return 0;
    }
    return static_cast<uint64_t>(SmallFloat::floatToUint(
               SmallFloat::uintToFloatRoundUp(static_cast<uint32>(fake_size))))
           << m_multiplier_bits;
}

OffsetAllocStorageReport OffsetAllocator::storageReport() const {
    MutexLocker guard(&m_mutex);
    if (!m_allocator) {
        return {0, 0};
    }
    OffsetAllocStorageReport report = m_allocator->storageReport();
    return {report.totalFreeSpace << m_multiplier_bits,
            report.largestFreeRegion << m_multiplier_bits};
}

OffsetAllocStorageReportFull OffsetAllocator::storageReportFull() const {
    MutexLocker lock(&m_mutex);
    if (!m_allocator) {
        OffsetAllocStorageReportFull report{};
        return report;
    }
    OffsetAllocStorageReportFull report = m_allocator->storageReportFull();
    for (uint32 i = 0; i < NUM_LEAF_BINS; i++) {
        report.freeRegions[i] = {
            .size = report.freeRegions[i].size << m_multiplier_bits,
            .count = report.freeRegions[i].count};
    }
    return report;
}

OffsetAllocatorMetrics OffsetAllocator::get_metrics_internal() const {
    if (!m_allocator) {
        return {0, 0, 0, 0, m_capacity};
    }

    // Get basic storage report
    OffsetAllocStorageReport basic_report = m_allocator->storageReport();
    return {
        m_allocated_size,  // allocated_size_
        m_allocated_num,   // allocated_num_
        basic_report.largestFreeRegion
            << m_multiplier_bits,  // largest_free_region_
        basic_report.totalFreeSpace << m_multiplier_bits,  // total_free_space_
        m_capacity,                                        // capacity
    };
}

OffsetAllocatorMetrics OffsetAllocator::get_metrics() const {
    MutexLocker guard(&m_mutex);
    return get_metrics_internal();
}

void OffsetAllocator::refreshLargestFreeRegion() {
    const uint64_t largest_free_region =
        m_allocator ? m_allocator->storageReport().largestFreeRegion
                          << m_multiplier_bits
                    : 0;
    m_largest_free_region.store(largest_free_region, std::memory_order_relaxed);
    const uint64_t allocator_capacity =
        m_allocator
            ? static_cast<uint64_t>(m_allocator->m_size) << m_multiplier_bits
            : 0;
    m_largest_free_region_tightened =
        m_allocator && largest_free_region < allocator_capacity;
}

void OffsetAllocator::freeAllocation(const OffsetAllocation& allocation,
                                     uint64_t size) {
    std::unique_ptr<__Allocator::ChunkControl> retired_chunks;
    {
        MutexLocker lock(&m_mutex);
        if (m_allocator) {
            const uint64_t freed_region =
                static_cast<uint64_t>(
                    m_allocator->free(allocation, retired_chunks))
                << m_multiplier_bits;
            if (m_largest_free_region_tightened) {
                // Before free, the hint is an upper bound for every existing
                // free region. Only the newly merged region can raise that
                // bound.
                const uint64_t current_hint =
                    m_largest_free_region.load(std::memory_order_relaxed);
                if (freed_region > current_hint) {
                    m_largest_free_region.store(freed_region,
                                                std::memory_order_relaxed);
                }
                const uint64_t allocator_capacity =
                    static_cast<uint64_t>(m_allocator->m_size)
                    << m_multiplier_bits;
                if (freed_region >= allocator_capacity) {
                    m_largest_free_region_tightened = false;
                }
            }
            // Update lightweight metrics.  Saturate instead of wrapping:
            // recovery may free nodes whose exact requested size is unknown
            // (corrupt record), and an unsigned underflow would poison the
            // metric permanently.
            if (size > m_allocated_size) {
                LOG(WARNING) << "freeAllocation: size " << size
                             << " exceeds allocated_size " << m_allocated_size
                             << " -- clamping to 0";
                m_allocated_size = 0;
            } else {
                m_allocated_size -= size;
            }
            if (m_allocated_num > 0) m_allocated_num--;
        }
    }
    // Release retired tail chunks outside m_mutex so deallocation syscalls do
    // not extend lock hold time.
    __Allocator::releaseRetiredChunks(retired_chunks);
}

// Stream output operator implementation
std::ostream& operator<<(std::ostream& os,
                         const OffsetAllocatorMetrics& metrics) {
    double utilization =
        metrics.capacity > 0
            ? (double)metrics.allocated_size_ / metrics.capacity * 100.0
            : 0.0;
    os << "OffsetAllocatorMetrics{"
       << "allocated=" << mooncake::byte_size_to_string(metrics.allocated_size_)
       << ", allocs=" << metrics.allocated_num_
       << ", capacity=" << mooncake::byte_size_to_string(metrics.capacity)
       << ", utilization=" << std::fixed << std::setprecision(1) << utilization
       << "%"
       << ", free_space="
       << mooncake::byte_size_to_string(metrics.total_free_space_)
       << ", largest_free="
       << mooncake::byte_size_to_string(metrics.largest_free_region_) << "}";
    return os;
}

// ============================================================================
// Recovery helpers
// ============================================================================

std::optional<OffsetAllocationHandle> OffsetAllocator::createHandleAtNode(
    uint32_t node_index, uint64_t real_offset, uint64_t requested_size) {
    MutexLocker guard(&m_mutex);
    if (!m_allocator || node_index >= m_allocator->m_current_capacity)
        return std::nullopt;
    const auto& node = m_allocator->nodeAt(node_index);
    if (!node.used) return std::nullopt;

    // Cross-validate: real_offset must match the node's stored offset.
    uint64_t expected_offset =
        m_base + (static_cast<uint64_t>(node.dataOffset) << m_multiplier_bits);
    if (expected_offset != real_offset) {
        LOG(ERROR) << "node/offset mismatch: node_index=" << node_index
                   << " expected_offset=" << expected_offset
                   << " real_offset=" << real_offset;
        return std::nullopt;
    }

    OffsetAllocation allocation(node.dataOffset, node_index);
    return OffsetAllocationHandle(weak_from_this(), allocation, real_offset,
                                  requested_size);
}

}  // namespace mooncake::offset_allocator
