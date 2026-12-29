#pragma once
// (C) Sebastian Aaltonen 2023
// MIT License (see file: LICENSE)

#include <atomic>
#include <cstddef>
#include <new>
#include <memory>
#include <optional>
#include <string>
#include <type_traits>
#include <vector>
#include <algorithm>
#include <glog/logging.h>
#include <ylt/util/tl/expected.hpp>

#include "mutex.h"

namespace mooncake::offset_allocator {
typedef unsigned char uint8;
typedef unsigned short uint16;
typedef unsigned int uint32;
using NodeIndex = uint32;

// Forward declarations
class OffsetAllocator;
class __Allocator;

static constexpr uint32 NUM_TOP_BINS = 32;
static constexpr uint32 BINS_PER_LEAF = 8;
static constexpr uint32 TOP_BINS_INDEX_SHIFT = 3;
static constexpr uint32 LEAF_BINS_INDEX_MASK = 0x7;
static constexpr uint32 NUM_LEAF_BINS = NUM_TOP_BINS * BINS_PER_LEAF;

struct OffsetAllocation {
    static constexpr uint32 NO_SPACE = 0xffffffff;

   private:
    uint32 offset = NO_SPACE;
    NodeIndex metadata = NO_SPACE;  // internal: node index

   public:
    OffsetAllocation(uint32 offset_param, NodeIndex metadata_param)
        : offset(offset_param), metadata(metadata_param) {}
    // The real offset could be larger than uint32, so we need to cast it to
    // uint64_t
    uint64_t getOffset() const { return static_cast<uint64_t>(offset); }
    bool isNoSpace() const { return offset == NO_SPACE; }

    friend class __Allocator;
    friend class OffsetAllocator;  // for createHandleAtNode during recovery
};

struct OffsetAllocStorageReport {
    uint64_t totalFreeSpace;
    uint64_t largestFreeRegion;
};

struct OffsetAllocStorageReportFull {
    struct Region {
        uint64_t size;
        uint64_t count;
    };

    Region freeRegions[NUM_LEAF_BINS];
};

// RAII Handle class for automatic deallocation
class OffsetAllocationHandle {
   public:
    // Default constructor: creates an invalid (empty) handle
    OffsetAllocationHandle()
        : m_allocation(OffsetAllocation::NO_SPACE, OffsetAllocation::NO_SPACE),
          real_base(0),
          requested_size(0) {}

    // Constructor for valid allocation
    OffsetAllocationHandle(std::weak_ptr<OffsetAllocator> allocator,
                           OffsetAllocation allocation, uint64_t base,
                           uint64_t size);

    // Move constructor
    OffsetAllocationHandle(OffsetAllocationHandle&& other) noexcept;

    // Move assignment operator
    OffsetAllocationHandle& operator=(OffsetAllocationHandle&& other) noexcept;

    // Disable copy constructor and copy assignment
    OffsetAllocationHandle(const OffsetAllocationHandle&) = delete;
    OffsetAllocationHandle& operator=(const OffsetAllocationHandle&) = delete;

    // Destructor - automatically deallocates
    ~OffsetAllocationHandle();

    // Check if the allocation handle is valid
    bool isValid() const { return !m_allocator.expired(); }

    // Get offset
    uint64_t address() const { return real_base; }

    void* ptr() const { return reinterpret_cast<void*>(address()); }

    // Get size
    uint64_t size() const { return requested_size; }

   private:
    std::weak_ptr<OffsetAllocator> m_allocator;
    // The offset in m_allocation may not be equal to the real offset.
    OffsetAllocation m_allocation;
    // The real base and requested size of the allocated memory.
    uint64_t real_base;
    uint64_t requested_size;

    friend class OffsetAllocatorTest;  // for unit tests
};

struct OffsetAllocatorMetrics {
    uint64_t allocated_size_;       // Total bytes currently allocated
    uint64_t allocated_num_;        // Number of active allocations
    uint64_t largest_free_region_;  // Size of largest contiguous free region
    uint64_t total_free_space_;     // Total free space available
    const uint64_t capacity;        // Total capacity of the allocator
};

// Stream output operator for OffsetAllocatorMetrics
std::ostream& operator<<(std::ostream& os,
                         const OffsetAllocatorMetrics& metrics);

// Wrapper class for __Allocator, it 1) supports thread-safe allocation and
// deallocation, 2) supports creating a buffer or allocating a memory region
// that is larger than the largest bin size (3.75GB). The __allocator class is
// also optimized to:
// 1) round up the allocated size to a bin size. This will a) slightly decrease
// the memory utilization ratio in general cases, b) makes no difference when
// the allocated size is equal to a bin size, c) largely improve the memory
// utilization ratio when the allocated size is mostly uniform and not equal to
// any bin size.
// 2) dynamically adjust the capacity of the allocator to the allocated size.
// This will a) reduce the memory consumption in general cases, b) auto
// increase the capacity in case there are a lot of small regions to be
// allocated.
class OffsetAllocator : public std::enable_shared_from_this<OffsetAllocator> {
   public:
    // Factory method to create shared_ptr<OffsetAllocator>
    static std::shared_ptr<OffsetAllocator> create(
        uint64_t base, size_t size, uint32 init_capacity = 128 * 1024,
        uint32 max_capacity = (1 << 20));

    // Disable copy constructor and copy assignment
    OffsetAllocator(const OffsetAllocator&) = delete;
    OffsetAllocator& operator=(const OffsetAllocator&) = delete;

    // Disable move constructor and move assignment
    OffsetAllocator(OffsetAllocator&& other) noexcept = delete;
    OffsetAllocator& operator=(OffsetAllocator&& other) noexcept = delete;

    // Destructor
    ~OffsetAllocator() = default;

    // Allocate memory and return a Handle (thread-safe). Both allocation
    // methods may throw std::bad_alloc if a new metadata page cannot be
    // allocated. The allocator remains unchanged in that case.
    [[nodiscard]]
    std::optional<OffsetAllocationHandle> allocate(size_t size);

    // Consume only the requested allocation quanta. If the rounded-up
    // search fails, check actual node sizes in the boundary bin.
    [[nodiscard]] std::optional<OffsetAllocationHandle> allocateExact(
        size_t size);

    // ===== Recovery helpers =====

    template <typename Func>
    void visit_used_nodes(Func&& callback) const;

    [[nodiscard]] std::optional<OffsetAllocationHandle> createHandleAtNode(
        uint32_t node_index, uint64_t real_offset, uint64_t requested_size);

    // Returns the actual region size consumed by allocate(size), or zero when
    // the request cannot be represented by this allocator.
    [[nodiscard]] uint64_t normalizedAllocationSize(size_t size) const;

    // Returns a mutex-free atomic upper-bound hint for the largest allocatable
    // free region. The hint may be larger than the current value after a
    // successful allocation, is tightened on a locked allocation failure, and
    // is raised when free creates a larger region.
    [[nodiscard]] uint64_t getLargestFreeRegion() const noexcept {
        return m_largest_free_region.load(std::memory_order_relaxed);
    }

    // Get storage report (thread-safe)
    [[nodiscard]]
    OffsetAllocStorageReport storageReport() const;

    // Get full storage report (thread-safe)
    [[nodiscard]]
    OffsetAllocStorageReportFull storageReportFull() const;

    // Get comprehensive metrics including fragmentation analysis (thread-safe)
    [[nodiscard]]
    OffsetAllocatorMetrics get_metrics() const;

    // Serialize the allocator with serializer.
    template <typename T>
    void serialize_to(T& serializer) const;

    template <typename T>
    static std::shared_ptr<OffsetAllocator> deserialize_from(T& serializer);

   private:
    friend class OffsetAllocationHandle;
    inline std::optional<OffsetAllocationHandle> allocateImpl(size_t size,
                                                              bool round_up);

    // Internal method for Handle to free allocation (thread-safe)
    void freeAllocation(const OffsetAllocation& allocation, uint64_t size);

    // Internal method to get metrics without locking (caller must hold m_mutex)
    [[nodiscard]]
    OffsetAllocatorMetrics get_metrics_internal() const REQUIRES(m_mutex);

    void refreshLargestFreeRegion() REQUIRES(m_mutex);

    std::unique_ptr<__Allocator> m_allocator GUARDED_BY(m_mutex);
    uint64_t m_base;
    // The real offset and size of the allocated memory need to be multiplied by
    // m_multiplier
    uint64_t m_multiplier_bits;
    uint64_t m_capacity;
    mutable Mutex m_mutex;

    // Lightweight metrics maintained during allocation/deallocation
    uint64_t m_allocated_size GUARDED_BY(m_mutex) = 0;
    uint64_t m_allocated_num GUARDED_BY(m_mutex) = 0;
    std::atomic<uint64_t> m_largest_free_region{0};
    bool m_largest_free_region_tightened GUARDED_BY(m_mutex) = false;

    // Private constructor - use create() factory method instead
    OffsetAllocator(uint64_t base, size_t size, uint32 init_capacity,
                    uint32 max_capacity);

    // Private constructor - initialize from serialized data
    template <typename T>
    OffsetAllocator(T& serializer);

    friend class OffsetAllocatorTest;  // for unit tests
};

class __Allocator {
   public:
    __Allocator(uint32 size, uint32 init_capacity, uint32 max_capacity);
    // Excludes __Allocator itself, so copy construction never resolves to this
    // serializer overload instead of the copy constructor.
    template <typename T>
        requires(!std::is_same_v<std::remove_cvref_t<T>, __Allocator>)
    __Allocator(T& serializer) noexcept(false);
    __Allocator(const __Allocator&) = delete;
    __Allocator& operator=(const __Allocator&) = delete;
    __Allocator(__Allocator&& other) noexcept;
    ~__Allocator() = default;
    void reset() noexcept;

    OffsetAllocation allocate(uint32 size, bool round_up = true);
    // Returns the size of the newly merged free region, or zero if allocator
    // metadata capacity still prevents another allocation.
    uint32 free(OffsetAllocation allocation) noexcept;

    uint32 allocationSize(OffsetAllocation allocation) const;
    OffsetAllocStorageReport storageReport() const;
    OffsetAllocStorageReportFull storageReportFull() const;

    // Serialize the allocator with serializer.
    template <typename T>
    void serialize_to(T& serializer) const;

   private:
    struct Node {
        static constexpr NodeIndex unused = 0xffffffff;

        uint32 dataOffset = 0;
        uint32 dataSize = 0;
        NodeIndex binListPrev = unused;
        NodeIndex binListNext = unused;
        NodeIndex neighborPrev = unused;
        NodeIndex neighborNext = unused;
        bool used = false;  // TODO: Merge as bit flag
        uint8 padding[3]{};  // Serialized in the legacy Node representation.
    };
    static_assert(sizeof(Node) == 28 && alignof(Node) == 4);
    static_assert(std::is_trivially_copyable_v<Node> && sizeof(NodeIndex) == 4);
    static_assert(sizeof(Node) % alignof(NodeIndex) == 0);

    static constexpr uint32 kPageShift = 16;
    static constexpr uint32 kPageSize = 1u << kPageShift;
    static constexpr uint32 kPageMask = kPageSize - 1;
    static constexpr uint32 kWarmTailPages = 2;

    // A full page stores Node[65536] then NodeIndex[65536] in one 2 MiB
    // allocation. C++20 byte arrays provide storage for both implicit-lifetime
    // types without touching the unexposed slots of a new page.
    using Page = std::unique_ptr<std::byte[]>;
    using Pages = std::vector<Page>;
    struct PageView {
        Node* nodes;
        NodeIndex* freeNodes;
    };

    uint32 pageSlots(uint32 index) const noexcept {
        return std::min(kPageSize, m_max_capacity - (index & ~kPageMask));
    }

    static PageView view(const Page& page, uint32 slots) noexcept {
        auto* freeList = page.get() + slots * sizeof(Node);
        return {reinterpret_cast<Node*>(page.get()),
                reinterpret_cast<NodeIndex*>(freeList)};
    }

    uint32 lastPageIndex() const noexcept {
        return (m_current_capacity - 1) >> kPageShift;
    }

    PageView pageAt(uint32 index) const noexcept {
        if (index < kPageSize) [[likely]]
            return m_first;
        if ((index & ~kPageMask) == m_lastBase) [[likely]]
            return m_last;
        // Only the last page can have fewer than kPageSize physical slots.
        return view(m_extraPages[(index >> kPageShift) - 1], kPageSize);
    }

    Node& nodeAt(uint32 index) noexcept {
        return pageAt(index).nodes[index & kPageMask];
    }
    const Node& nodeAt(uint32 index) const noexcept {
        return pageAt(index).nodes[index & kPageMask];
    }
    NodeIndex& freeNodeAt(uint32 index) noexcept {
        return pageAt(index).freeNodes[index & kPageMask];
    }
    const NodeIndex& freeNodeAt(uint32 index) const noexcept {
        return pageAt(index).freeNodes[index & kPageMask];
    }

    template <typename Func>
    void forEachPage(Func&& fn) const {
        for (uint32 base = 0; base < m_current_capacity;) {
            const uint32 count = std::min(kPageSize, m_current_capacity - base);
            fn(base, count);
            base += count;
        }
    }

    inline void insertNodeIntoBin(NodeIndex index, Node& node) noexcept;
    inline void removeNodeFromBin(NodeIndex index, const Node& node) noexcept;
    Page makePage(uint32 index) const;
    void appendPage(uint32 base);
    void allocatePages();
    void resetBins() noexcept;
    inline uint32 free(OffsetAllocation allocation, Pages& retired) noexcept;

    uint32 m_size;
    uint32 m_current_capacity;
    uint32 m_max_capacity;
    uint32 m_freeStorage;

    uint32 m_usedBinsTop;
    uint8 m_usedBins[NUM_TOP_BINS];
    NodeIndex m_binIndices[NUM_LEAF_BINS];

    // Non-owning views avoid a directory lookup for small allocators and
    // the newest splits. Directory growth only moves the owning pointers.
    PageView m_first;
    PageView m_last;
    uint32 m_lastBase = 0;

    // Separate ownership lets a drain detach all extra pages in one swap.
    Page m_firstPage;
    Pages m_extraPages;
    uint32 m_freeOffset;

    friend class OffsetAllocatorTest;  // for unit tests
    friend class OffsetAllocator;  // for visit_used_nodes / createHandleAtNode
};

// Template method implementations
template <typename T>
void OffsetAllocator::serialize_to(T& serializer) const {
    MutexLocker guard(&m_mutex);

    if (!m_allocator) {
        serializer.set_error("Allocator is not initialized");
        return;
    }

    // Basic member variables
    serializer.write(&m_base, sizeof(m_base));
    serializer.write(&m_multiplier_bits, sizeof(m_multiplier_bits));
    serializer.write(&m_capacity, sizeof(m_capacity));
    serializer.write(&m_allocated_size, sizeof(m_allocated_size));
    serializer.write(&m_allocated_num, sizeof(m_allocated_num));
    // Serialize the allocator
    m_allocator->serialize_to(serializer);
}

template <typename T>
std::shared_ptr<OffsetAllocator> OffsetAllocator::deserialize_from(
    T& serializer) {
    return std::shared_ptr<OffsetAllocator>(new OffsetAllocator(serializer));
}

template <typename T>
OffsetAllocator::OffsetAllocator(T& serializer) {
    // serializer.read() will throw an exception if the buffer is corrupted.
    try {
        serializer.read(&m_base, sizeof(m_base));
        serializer.read(&m_multiplier_bits, sizeof(m_multiplier_bits));
        serializer.read(&m_capacity, sizeof(m_capacity));
        serializer.read(&m_allocated_size, sizeof(m_allocated_size));
        serializer.read(&m_allocated_num, sizeof(m_allocated_num));
        // Sanity-check the fields that drive later bit shifts and
        // allocations; corrupt values must fail loudly here (caught by
        // the caller as "corrupt meta") instead of causing UB or OOM.
        if (m_multiplier_bits >= 32 || m_capacity == 0) {
            LOG(ERROR) << "Deserializing OffsetAllocator failed: corrupt "
                          "header fields (multiplier_bits="
                       << m_multiplier_bits << ", capacity=" << m_capacity
                       << ")";
            throw std::runtime_error(
                "Deserializing OffsetAllocator failed: corrupt header");
        }
        m_allocator = std::make_unique<__Allocator>(serializer);
        const uint64_t largest_free_region =
            m_allocator->storageReport().largestFreeRegion << m_multiplier_bits;
        m_largest_free_region.store(largest_free_region,
                                    std::memory_order_relaxed);
        const uint64_t allocator_capacity =
            static_cast<uint64_t>(m_allocator->m_size) << m_multiplier_bits;
        m_largest_free_region_tightened =
            largest_free_region < allocator_capacity;
    } catch (const std::bad_alloc&) {
        throw;
    } catch (const std::exception& e) {
        LOG(ERROR) << "Deserializing OffsetAllocator failed, error="
                   << e.what();
        throw std::runtime_error("Deserializing OffsetAllocator failed");
    }
}

template <typename T>
void __Allocator::serialize_to(T& serializer) const {
    if (!m_firstPage || m_current_capacity == 0 ||
        m_extraPages.size() != lastPageIndex()) {
        serializer.set_error("Allocator is not initialized");
        return;
    }

    serializer.write(&m_size, sizeof(m_size));
    serializer.write(&m_current_capacity, sizeof(m_current_capacity));
    serializer.write(&m_max_capacity, sizeof(m_max_capacity));
    serializer.write(&m_freeStorage, sizeof(m_freeStorage));
    serializer.write(&m_usedBinsTop, sizeof(m_usedBinsTop));
    serializer.write(&m_usedBins, sizeof(m_usedBins));
    serializer.write(&m_binIndices, sizeof(m_binIndices));
    serializer.write(&m_freeOffset, sizeof(m_freeOffset));

    // Checkpoints contain all nodes followed by the complete free list,
    // independent of the in-memory page boundaries.
    forEachPage([&](uint32 base, uint32 count) {
        serializer.write(pageAt(base).nodes, count * sizeof(Node));
    });
    forEachPage([&](uint32 base, uint32 count) {
        serializer.write(pageAt(base).freeNodes, count * sizeof(NodeIndex));
    });
}

template <typename T>
    requires(!std::is_same_v<std::remove_cvref_t<T>, __Allocator>)
__Allocator::__Allocator(T& serializer) {
    // serializer.read() will throw an exception if the buffer is corrupted.
    try {
        // Deserialize basic member variables
        serializer.read(&m_size, sizeof(m_size));
        serializer.read(&m_current_capacity, sizeof(m_current_capacity));
        serializer.read(&m_max_capacity, sizeof(m_max_capacity));
        serializer.read(&m_freeStorage, sizeof(m_freeStorage));
        serializer.read(&m_usedBinsTop, sizeof(m_usedBinsTop));
        serializer.read(&m_usedBins, sizeof(m_usedBins));
        serializer.read(&m_binIndices, sizeof(m_binIndices));
        serializer.read(&m_freeOffset, sizeof(m_freeOffset));

        // Sanity-check the values that drive the allocations below.  A
        // corrupt-but-parseable meta could otherwise request billions of
        // nodes and trigger the OOM killer before bad_alloc is ever
        // thrown, defeating the "corrupt meta -> fresh start" fallback.
        // DRAM segments can have up to 64 Mi slots.
        static constexpr uint32 kMaxSerializedNodes = 1u << 26;
        if (m_max_capacity == 0 || m_max_capacity > kMaxSerializedNodes ||
            m_current_capacity == 0 || m_current_capacity > m_max_capacity ||
            m_freeOffset > m_current_capacity || m_size == 0) {
            LOG(ERROR) << "Deserializing __Allocator failed: corrupt "
                          "capacity fields (max_capacity="
                       << m_max_capacity
                       << ", current_capacity=" << m_current_capacity
                       << ", freeOffset=" << m_freeOffset << ", size=" << m_size
                       << ")";
            throw std::runtime_error(
                "Deserializing __Allocator failed: corrupt capacities");
        }

        if constexpr (requires { serializer.remaining(); }) {
            const auto bytes = static_cast<uint64_t>(m_current_capacity) *
                               (sizeof(Node) + sizeof(NodeIndex));
            if (bytes > serializer.remaining()) {
                throw std::runtime_error("Truncated allocator tables");
            }
        }

        allocatePages();
        forEachPage([&](uint32 base, uint32 count) {
            serializer.read(pageAt(base).nodes, count * sizeof(Node));
        });
        forEachPage([&](uint32 base, uint32 count) {
            serializer.read(pageAt(base).freeNodes, count * sizeof(NodeIndex));
        });
    } catch (const std::bad_alloc&) {
        throw;
    } catch (const std::exception& e) {
        LOG(ERROR) << "Deserializing __Allocator failed, error=" << e.what();
        throw std::runtime_error("Deserializing __Allocator failed");
    }
}

// Requires the complete __Allocator definition to access nodeAt().
template <typename Func>
void OffsetAllocator::visit_used_nodes(Func&& callback) const {
    struct NodeInfo {
        uint64_t real_offset;
        uint64_t alloc_size;
        uint32_t node_index;
    };
    std::vector<NodeInfo> infos;
    {
        MutexLocker guard(&m_mutex);
        if (!m_allocator) return;
        infos.reserve(std::min<uint64_t>(
            static_cast<uint64_t>(m_allocator->m_current_capacity) / 4,
            m_allocated_num * 2ULL + 16));
        for (uint32_t i = 0; i < m_allocator->m_current_capacity; ++i) {
            const auto& node = m_allocator->nodeAt(i);
            if (node.used) {
                infos.push_back(
                    {m_base + (static_cast<uint64_t>(node.dataOffset)
                               << m_multiplier_bits),
                     static_cast<uint64_t>(node.dataSize) << m_multiplier_bits,
                     i});
            }
        }
    }
    for (const auto& info : infos) {
        callback(info.real_offset, info.alloc_size, info.node_index);
    }
}

}  // namespace mooncake::offset_allocator
