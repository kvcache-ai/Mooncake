#pragma once
// (C) Sebastian Aaltonen 2023
// MIT License (see file: LICENSE)

#include <algorithm>
#include <atomic>
#include <concepts>
#include <cstring>
#include <memory>
#include <new>
#include <optional>
#include <stdexcept>
#include <string>
#include <type_traits>
#include <vector>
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

    // Allocate memory and return a Handle (thread-safe)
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
    std::optional<OffsetAllocationHandle> allocateImpl(size_t size,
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
    static constexpr uint32 kChunkShift = 16;
    static constexpr uint32 kChunkSize = 1u << kChunkShift;  // 65,536 slots
    static constexpr uint32 kChunkMask = kChunkSize - 1;     // 0xFFFF
    static constexpr uint32 kShrinkHysteresisChunks = 2;

    __Allocator(uint32 size, uint32 init_capacity, uint32 max_capacity);
    // Excludes __Allocator itself, so copy construction never resolves to this
    // serializer overload instead of the copy constructor.
    template <typename T>
        requires(!std::is_same_v<std::remove_cvref_t<T>, __Allocator>)
    __Allocator(T& serializer) noexcept(false);
    __Allocator(const __Allocator&) = delete;
    __Allocator& operator=(const __Allocator&) = delete;
    __Allocator(__Allocator&& other) noexcept;
    __Allocator& operator=(__Allocator&& other) = delete;
    ~__Allocator() = default;
    void reset();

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
    };
    static_assert(sizeof(Node) == 28);
    static_assert(alignof(Node) == 4);
    static_assert(std::is_trivially_copyable_v<Node>);
    static_assert(sizeof(NodeIndex) == 4);
    static_assert(sizeof(Node) % alignof(NodeIndex) == 0);

    // Owns a single raw paged block storing [Node[slots], NodeIndex[slots]].
    // Intrusive next_retired links retired tail chunks without heap allocation.
    struct ChunkControl {
        std::unique_ptr<ChunkControl> next_retired;
        void* mem = nullptr;
        size_t bytes = 0;
        uint32 slots = 0;

        ChunkControl() = default;
        ChunkControl(const ChunkControl&) = delete;
        ChunkControl& operator=(const ChunkControl&) = delete;
        ChunkControl(ChunkControl&&) = delete;
        ChunkControl& operator=(ChunkControl&&) = delete;

        ~ChunkControl() {
            if (mem != nullptr) {
                ::operator delete(mem, bytes);
            }
            // Iteratively unlink any remaining retired chain to avoid deep
            // recursion on large shrink chains.
            while (next_retired) {
                auto next = std::move(next_retired->next_retired);
                next_retired = std::move(next);
            }
        }

        Node* nodes() noexcept { return static_cast<Node*>(mem); }
        const Node* nodes() const noexcept {
            return static_cast<const Node*>(mem);
        }
        NodeIndex* freeNodes() noexcept {
            return reinterpret_cast<NodeIndex*>(static_cast<uint8*>(mem) +
                                                static_cast<size_t>(slots) *
                                                    sizeof(Node));
        }
        const NodeIndex* freeNodes() const noexcept {
            return reinterpret_cast<const NodeIndex*>(
                static_cast<const uint8*>(mem) +
                static_cast<size_t>(slots) * sizeof(Node));
        }
    };

    // Hot-path flat directory entry (16 B/chunk; max 16 KiB at 64 Mi nodes,
    // L1d-resident). Eliminates the ChunkControl* indirection and slots*28
    // arithmetic on every nodeAt() / freeNodeAt() call.
    struct ChunkPtrs {
        Node* nodes = nullptr;
        NodeIndex* free_nodes = nullptr;
    };

    uint32 free(OffsetAllocation allocation,
                std::unique_ptr<ChunkControl>& retired_head) noexcept;
    bool shouldShrink() const noexcept;
    void shrinkToInitial(std::unique_ptr<ChunkControl>& retired_head) noexcept;
    static void releaseRetiredChunks(
        std::unique_ptr<ChunkControl>& retired_head) noexcept;

    uint32 chunkSlotCount(uint32 chunk_index) const noexcept {
        const uint64_t chunk_base = static_cast<uint64_t>(chunk_index)
                                    << kChunkShift;
        if (chunk_base >= m_max_capacity) {
            return 0;
        }
        return static_cast<uint32>(
            std::min<uint64_t>(kChunkSize, m_max_capacity - chunk_base));
    }

    static std::unique_ptr<ChunkControl> allocateChunk(uint32 slots) {
        auto ctrl = std::make_unique<ChunkControl>();
        const size_t bytes =
            static_cast<size_t>(slots) * (sizeof(Node) + sizeof(NodeIndex));
        ctrl->mem = ::operator new(bytes);
        ctrl->bytes = bytes;
        ctrl->slots = slots;
        return ctrl;
    }

    Node& nodeAt(uint32 index) noexcept {
        return m_chunk_ptrs[index >> kChunkShift].nodes[index & kChunkMask];
    }
    const Node& nodeAt(uint32 index) const noexcept {
        return m_chunk_ptrs[index >> kChunkShift].nodes[index & kChunkMask];
    }
    NodeIndex& freeNodeAt(uint32 index) noexcept {
        return m_chunk_ptrs[index >> kChunkShift]
            .free_nodes[index & kChunkMask];
    }
    const NodeIndex& freeNodeAt(uint32 index) const noexcept {
        return m_chunk_ptrs[index >> kChunkShift]
            .free_nodes[index & kChunkMask];
    }

    void resetBins() noexcept;
    void initSlot(uint32 index) noexcept;
    void ensureChunkForSlot(uint32 slot_index);
    void growCapacityByOne();

    uint32 insertNodeIntoBin(uint32 size, uint32 dataOffset);
    void removeNodeFromBin(uint32 nodeIndex);

    uint32 m_size;
    uint32 m_current_capacity;
    uint32 m_max_capacity;
    uint32 m_freeStorage;

    uint32 m_usedBinsTop;
    uint8 m_usedBins[NUM_TOP_BINS];
    NodeIndex m_binIndices[NUM_LEAF_BINS];

    std::vector<ChunkPtrs> m_chunk_ptrs;
    std::vector<std::unique_ptr<ChunkControl>> m_chunks;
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
    if (m_current_capacity == 0 || m_chunks.empty()) {
        serializer.set_error("Allocator is not initialized");
        return;
    }
    const uint32 required_chunks =
        (m_current_capacity + kChunkSize - 1) >> kChunkShift;
    if (m_chunks.size() < required_chunks) {
        serializer.set_error("Allocator chunk table is incomplete");
        return;
    }
    for (uint32 c = 0; c < required_chunks; ++c) {
        const uint32 chunk_base = c << kChunkShift;
        const uint32 count =
            std::min<uint32>(kChunkSize, m_current_capacity - chunk_base);
        if (!m_chunks[c] || !m_chunks[c]->mem || m_chunks[c]->slots < count) {
            serializer.set_error("Allocator chunk is invalid");
            return;
        }
    }

    serializer.write(&m_size, sizeof(m_size));
    serializer.write(&m_current_capacity, sizeof(m_current_capacity));
    serializer.write(&m_max_capacity, sizeof(m_max_capacity));
    serializer.write(&m_freeStorage, sizeof(m_freeStorage));
    serializer.write(&m_usedBinsTop, sizeof(m_usedBinsTop));
    serializer.write(&m_usedBins, sizeof(m_usedBins));
    serializer.write(&m_binIndices, sizeof(m_binIndices));
    serializer.write(&m_freeOffset, sizeof(m_freeOffset));

    // Pass 1: stream Node elements in ascending chunk order (wire-compatible
    // with the legacy contiguous m_nodes layout).
    for (uint32 c = 0; c < required_chunks; ++c) {
        const uint32 chunk_base = c << kChunkShift;
        const uint32 count =
            std::min<uint32>(kChunkSize, m_current_capacity - chunk_base);
        serializer.write(m_chunks[c]->nodes(), count * sizeof(Node));
    }

    // Pass 2: stream NodeIndex elements in ascending chunk order
    // (wire-compatible with the legacy contiguous m_freeNodes layout).
    for (uint32 c = 0; c < required_chunks; ++c) {
        const uint32 chunk_base = c << kChunkShift;
        const uint32 count =
            std::min<uint32>(kChunkSize, m_current_capacity - chunk_base);
        serializer.write(m_chunks[c]->freeNodes(), count * sizeof(NodeIndex));
    }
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
        // 1<<26 (64 Mi) covers 64 GiB DRAM segments while still guarding
        // against corrupt headers.
        static constexpr uint32 kMaxSerializedNodes = 1u << 26;
        if (m_size == 0 || m_max_capacity == 0 ||
            m_max_capacity > kMaxSerializedNodes || m_current_capacity == 0 ||
            m_current_capacity > m_max_capacity ||
            m_freeOffset > m_current_capacity) {
            LOG(ERROR) << "Deserializing __Allocator failed: corrupt "
                          "capacity fields (max_capacity="
                       << m_max_capacity
                       << ", current_capacity=" << m_current_capacity
                       << ", freeOffset=" << m_freeOffset << ", size=" << m_size
                       << ")";
            throw std::runtime_error(
                "Deserializing __Allocator failed: corrupt capacities");
        }

        // Pre-allocation bounds check when the deserializer exposes remaining()
        const uint64_t required_payload_bytes =
            static_cast<uint64_t>(m_current_capacity) *
            (sizeof(Node) + sizeof(NodeIndex));
        if constexpr (requires(const T& s) {
                          { s.remaining() } -> std::convertible_to<size_t>;
                      }) {
            if (required_payload_bytes > serializer.remaining()) {
                LOG(ERROR) << "Deserializing __Allocator failed: truncated "
                              "payload (required="
                           << required_payload_bytes
                           << ", remaining=" << serializer.remaining() << ")";
                throw std::runtime_error(
                    "Deserializing __Allocator failed: truncated payload");
            }
        }

        // Allocate only the paged chunks required for m_current_capacity
        const uint32 required_chunks =
            (m_current_capacity + kChunkSize - 1) >> kChunkShift;
        m_chunks.reserve(required_chunks);
        m_chunk_ptrs.reserve(required_chunks);
        for (uint32 c = 0; c < required_chunks; ++c) {
            auto chunk = allocateChunk(chunkSlotCount(c));
            m_chunk_ptrs.push_back({chunk->nodes(), chunk->freeNodes()});
            m_chunks.push_back(std::move(chunk));
        }

        // Pass 1: deserialize Node arrays across chunks
        for (uint32 c = 0; c < required_chunks; ++c) {
            const uint32 chunk_base = c << kChunkShift;
            const uint32 count =
                std::min<uint32>(kChunkSize, m_current_capacity - chunk_base);
            serializer.read(m_chunks[c]->nodes(), count * sizeof(Node));
        }

        // Pass 2: deserialize NodeIndex arrays across chunks
        for (uint32 c = 0; c < required_chunks; ++c) {
            const uint32 chunk_base = c << kChunkShift;
            const uint32 count =
                std::min<uint32>(kChunkSize, m_current_capacity - chunk_base);
            serializer.read(m_chunks[c]->freeNodes(),
                            count * sizeof(NodeIndex));
        }
    } catch (const std::bad_alloc&) {
        throw;
    } catch (const std::exception& e) {
        LOG(ERROR) << "Deserializing __Allocator failed, error=" << e.what();
        throw std::runtime_error("Deserializing __Allocator failed");
    }
}

// Out-of-line template definition for visit_used_nodes (must be
// after __Allocator is fully defined to access nodeAt etc.)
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
