// (C) Sebastian Aaltonen 2023
// MIT License (see file: LICENSE)

#include "offset_allocator/offset_allocator.h"

#include <cmath>
#include <iomanip>
#include <iostream>
#include <limits>
#include <numeric>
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
inline uint32 uintToFloatRoundUp(uint32 size) {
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

inline uint32 uintToFloatRoundDown(uint32 size) {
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

inline uint32 floatToUint(uint32 floatValue) {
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
inline uint32 findLowestSetBitAfter(uint32 bitMask, uint32 startBitIndex) {
    uint32 maskBeforeStartIndex = (1 << startBitIndex) - 1;
    uint32 maskAfterStartIndex = ~maskBeforeStartIndex;
    uint32 bitsAfter = bitMask & maskAfterStartIndex;
    if (bitsAfter == 0) return OffsetAllocation::NO_SPACE;
    return tzcnt_nonzero(bitsAfter);
}

// __Allocator...
__Allocator::__Allocator(uint32 size, uint32 init_capacity, uint32 max_capacity)
    : m_size(size),
      m_current_capacity(std::max(1u, init_capacity)),
      m_max_capacity(std::max(m_current_capacity, max_capacity)) {
    allocatePages();
    forEachPage([&](uint32 base, uint32 count) {
        const auto page = pageAt(base);
        std::uninitialized_value_construct_n(page.nodes, count);
        std::iota(page.freeNodes, page.freeNodes + count, base);
    });
    resetBins();
}

__Allocator::__Allocator(__Allocator&& other) noexcept
    : m_size(other.m_size),
      m_current_capacity(other.m_current_capacity),
      m_max_capacity(other.m_max_capacity),
      m_freeStorage(other.m_freeStorage),
      m_usedBinsTop(other.m_usedBinsTop),
      m_first(other.m_first),
      m_last(other.m_last),
      m_lastBase(other.m_lastBase),
      m_firstPage(std::move(other.m_firstPage)),
      m_extraPages(std::move(other.m_extraPages)),
      m_freeOffset(other.m_freeOffset) {
    memcpy(m_usedBins, other.m_usedBins, sizeof(m_usedBins));
    memcpy(m_binIndices, other.m_binIndices, sizeof(m_binIndices));
    other.m_first = {};
    other.m_last = {};
    other.m_lastBase = 0;
    other.m_freeOffset = 0;
    other.m_current_capacity = 0;
    other.m_max_capacity = 0;
    other.m_usedBinsTop = 0;
}

__Allocator::Page __Allocator::makePage(uint32 index) const {
    return std::make_unique_for_overwrite<std::byte[]>(
        pageSlots(index) * (sizeof(Node) + sizeof(NodeIndex)));
}

void __Allocator::appendPage(uint32 base) {
    // Publish the new view only once both allocations have succeeded.
    m_extraPages.push_back(makePage(base));
    m_last = view(m_extraPages.back(), pageSlots(base));
    m_lastBase = base;
}

void __Allocator::allocatePages() {
    m_firstPage = makePage(0);
    m_first = view(m_firstPage, pageSlots(0));
    m_last = m_first;
    const uint32 last = lastPageIndex();
    m_extraPages.reserve(last);
    for (uint32 i = 1; i <= last; ++i) {
        appendPage(i << kPageShift);
    }
}

void __Allocator::reset() noexcept {
    if (!m_firstPage) return;
    m_extraPages.clear();
    m_lastBase = 0;
    m_last = m_first;
    m_current_capacity = 1;
    resetBins();
}

void __Allocator::resetBins() noexcept {
    m_freeStorage = m_size;
    m_usedBinsTop = 0;
    m_freeOffset = 1;
    std::fill_n(m_usedBins, NUM_TOP_BINS, 0);
    std::fill_n(m_binIndices, NUM_LEAF_BINS, Node::unused);
    freeNodeAt(0) = 0;
    Node& root = nodeAt(0);
    root = {.dataSize = m_size};
    insertNodeIntoBin(0, root);
}

OffsetAllocation __Allocator::allocate(uint32 size, bool round_up) {
    // Out of allocations?
    if (m_freeOffset == m_max_capacity) {
        return OffsetAllocation(OffsetAllocation::NO_SPACE,
                                OffsetAllocation::NO_SPACE);
    }

    // The free-list lookup is independent of the bin search. A new
    // logical slot has its own index until it has been recycled.
    const NodeIndex newIndex = m_freeOffset < m_current_capacity
                                   ? freeNodeAt(m_freeOffset)
                                   : m_current_capacity;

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
        while (nodeIndex != Node::unused && nodeAt(nodeIndex).dataSize < size) {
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
    // Allocate before unlinking the chosen node. A failed page or directory
    // allocation leaves the bin links, free list and capacity untouched.
    const uint32 remainder = nodeTotalSize - roundupSize;
    if (remainder != 0 && m_freeOffset == m_current_capacity) {
        if ((m_current_capacity & kPageMask) == 0) [[unlikely]] {
            appendPage(m_current_capacity);
        }
        ++m_current_capacity;
        freeNodeAt(newIndex) = newIndex;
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
    m_freeStorage -= roundupSize;
#ifdef DEBUG_VERBOSE
    printf("Free storage: %u (-%u) (allocate)\n", m_freeStorage, roundupSize);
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

    if (remainder > 0) {
        ++m_freeOffset;
        Node& split = nodeAt(newIndex);
        split = {.dataOffset = node.dataOffset + roundupSize,
                 .dataSize = remainder,
                 .neighborPrev = nodeIndex,
                 .neighborNext = node.neighborNext};
        insertNodeIntoBin(newIndex, split);
        if (node.neighborNext != Node::unused) {
            nodeAt(node.neighborNext).neighborPrev = newIndex;
        }
        node.neighborNext = newIndex;
    }

    return OffsetAllocation(node.dataOffset, nodeIndex);
}

uint32 __Allocator::free(OffsetAllocation allocation) noexcept {
    Pages retired;
    return free(allocation, retired);
}

uint32 __Allocator::free(OffsetAllocation allocation, Pages& retired) noexcept {
    ASSERT(allocation.metadata != OffsetAllocation::NO_SPACE);
    if (!m_firstPage) return 0;

    uint32 nodeIndex = allocation.metadata;
    Node& node = nodeAt(nodeIndex);

    // Double delete check
    ASSERT(node.used == true);
    // Neighboring free regions already count toward m_freeStorage.
    m_freeStorage += node.dataSize;
#ifdef DEBUG_VERBOSE
    printf("Free storage: %u (+%u) (free)\n", m_freeStorage, node.dataSize);
#endif

    // Once empty, keep small working sets warm and detach
    // larger tails in constant time. Only slot zero needs reinitialization.
    if (m_freeStorage == m_size && m_extraPages.size() > kWarmTailPages)
        [[unlikely]] {
        retired.swap(m_extraPages);
        reset();
        return m_size;
    }

    // The combined region reuses this node. Only merged neighbors
    // change indices, so only their outside links need to be repaired.
    if (node.neighborPrev != Node::unused) {
        const Node& prev = nodeAt(node.neighborPrev);
        if (!prev.used) {
            ASSERT(prev.neighborNext == nodeIndex);
            removeNodeFromBin(node.neighborPrev, prev);
            node.dataOffset = prev.dataOffset;
            node.dataSize += prev.dataSize;
            node.neighborPrev = prev.neighborPrev;
            if (node.neighborPrev != Node::unused) {
                nodeAt(node.neighborPrev).neighborNext = nodeIndex;
            }
        }
    }
    if (node.neighborNext != Node::unused) {
        const Node& next = nodeAt(node.neighborNext);
        if (!next.used) {
            ASSERT(next.neighborPrev == nodeIndex);
            removeNodeFromBin(node.neighborNext, next);
            node.dataSize += next.dataSize;
            node.neighborNext = next.neighborNext;
            if (node.neighborNext != Node::unused) {
                nodeAt(node.neighborNext).neighborPrev = nodeIndex;
            }
        }
    }

    // Keep the serialized stack identical to a push followed by a pop,
    // but avoid looking up this same node a second time through the pages.
    freeNodeAt(m_freeOffset - 1) = nodeIndex;
    node.used = false;
    node.binListPrev = Node::unused;
    insertNodeIntoBin(nodeIndex, node);
    return m_freeOffset < m_max_capacity ? node.dataSize : 0;
}

void __Allocator::insertNodeIntoBin(NodeIndex nodeIndex, Node& node) noexcept {
    const uint32 binIndex = SmallFloat::uintToFloatRoundDown(node.dataSize);
    uint32 topBinIndex = binIndex >> TOP_BINS_INDEX_SHIFT;
    uint32 leafBinIndex = binIndex & LEAF_BINS_INDEX_MASK;

    // Bin was empty before?
    if (m_binIndices[binIndex] == Node::unused) {
        // Set bin mask bits
        m_usedBins[topBinIndex] |= 1 << leafBinIndex;
        m_usedBinsTop |= 1 << topBinIndex;
    }

    const NodeIndex topNodeIndex = m_binIndices[binIndex];
    node.binListNext = topNodeIndex;
    if (topNodeIndex != Node::unused) {
        nodeAt(topNodeIndex).binListPrev = nodeIndex;
    }
    m_binIndices[binIndex] = nodeIndex;
}

[[gnu::always_inline]] inline void __Allocator::removeNodeFromBin(
    NodeIndex nodeIndex, const Node& node) noexcept {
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
}

uint32 __Allocator::allocationSize(OffsetAllocation allocation) const {
    if (allocation.metadata == OffsetAllocation::NO_SPACE) return 0;
    if (!m_firstPage) return 0;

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

[[gnu::always_inline]] inline std::optional<OffsetAllocationHandle>
OffsetAllocator::allocateImpl(size_t size, bool round_up) {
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
    // Destroy detached pages after the lock guard releases the mutex.
    __Allocator::Pages retired;
    MutexLocker lock(&m_mutex);
    if (m_allocator) {
        const uint64_t freed_region =
            static_cast<uint64_t>(m_allocator->free(allocation, retired))
            << m_multiplier_bits;
        if (m_largest_free_region_tightened) {
            // Before free, the hint is an upper bound for every existing free
            // region. Only the newly merged region can raise that bound.
            const uint64_t current_hint =
                m_largest_free_region.load(std::memory_order_relaxed);
            if (freed_region > current_hint) {
                m_largest_free_region.store(freed_region,
                                            std::memory_order_relaxed);
            }
            const uint64_t allocator_capacity =
                static_cast<uint64_t>(m_allocator->m_size) << m_multiplier_bits;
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
