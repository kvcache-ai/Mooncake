#pragma once
// (C) Sebastian Aaltonen 2023
// MIT License (see file: LICENSE)

#include <atomic>
#include <memory>
#include <optional>
#include <vector>
#include <glog/logging.h>

#include "common/mutex.h"

namespace mooncake::offset_allocator {
typedef unsigned char uint8;
typedef unsigned short uint16;
typedef unsigned int uint32;
using NodeIndex = uint32;

// Forward declarations
class OffsetAllocator;
class BinAllocator;

static constexpr uint32 NUM_TOP_BINS = 32;
static constexpr uint32 BINS_PER_LEAF = 8;
static constexpr uint32 TOP_BINS_INDEX_SHIFT = 3;
static constexpr uint32 LEAF_BINS_INDEX_MASK = 0x7;
static constexpr uint32 NUM_LEAF_BINS = NUM_TOP_BINS * BINS_PER_LEAF;

struct OffsetAllocation {
    static constexpr uint32 NO_SPACE = 0xffffffff;

   private:
    uint32 offset_ = NO_SPACE;
    NodeIndex metadata_ = NO_SPACE;  // internal: node index

   public:
    OffsetAllocation(uint32 offset_param, NodeIndex metadata_param)
        : offset_(offset_param), metadata_(metadata_param) {}
    // The real offset could be larger than uint32, so we need to cast it to
    // uint64_t
    uint64_t GetOffset() const { return static_cast<uint64_t>(offset_); }
    bool IsNoSpace() const { return offset_ == NO_SPACE; }

    friend class BinAllocator;
};

struct OffsetAllocStorageReport {
    uint64_t total_free_space;
    uint64_t largest_free_region;
};

struct OffsetAllocStorageReportFull {
    struct Region {
        uint64_t size;
        uint64_t count;
    };

    Region free_regions[NUM_LEAF_BINS];
};

// RAII Handle class for automatic deallocation
class OffsetAllocationHandle {
   public:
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
    bool IsValid() const { return !allocator_.expired(); }

    // Get offset
    uint64_t Address() const { return real_base_; }

    void* Ptr() const { return reinterpret_cast<void*>(Address()); }

    // Get size
    uint64_t size() const { return requested_size_; }

   private:
    std::weak_ptr<OffsetAllocator> allocator_;
    // The offset in allocation_ may not be equal to the real offset.
    OffsetAllocation allocation_;
    // The real base and requested size of the allocated memory.
    uint64_t real_base_;
    uint64_t requested_size_;

    friend class OffsetAllocatorTest;  // for unit tests
};

struct OffsetAllocatorMetrics {
    uint64_t allocated_size;        // Total bytes currently allocated
    uint64_t allocated_num;         // Number of active allocations
    uint64_t largest_free_region;   // Size of largest contiguous free region
    uint64_t total_free_space;      // Total free space available
    const uint64_t capacity;        // Total capacity of the allocator
};

// Stream output operator for OffsetAllocatorMetrics
std::ostream& operator<<(std::ostream& os,
                         const OffsetAllocatorMetrics& metrics);

// Wrapper class for BinAllocator, it 1) supports thread-safe allocation and
// deallocation, 2) supports creating a buffer or allocating a memory region
// that is larger than the largest bin size (3.75GB). The BinAllocator class is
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
    static std::shared_ptr<OffsetAllocator> Create(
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
    std::optional<OffsetAllocationHandle> Allocate(size_t size);

    // Returns a mutex-free atomic upper-bound hint for the largest allocatable
    // free region. The hint may be larger than the current value after a
    // successful allocation, is tightened on a locked allocation failure, and
    // is raised when free creates a larger region.
    [[nodiscard]] uint64_t GetLargestFreeRegion() const noexcept {
        return largest_free_region_.load(std::memory_order_relaxed);
    }

    // Get storage report (thread-safe)
    [[nodiscard]]
    OffsetAllocStorageReport StorageReport() const;

    // Get full storage report (thread-safe)
    [[nodiscard]]
    OffsetAllocStorageReportFull StorageReportFull() const;

    // Get comprehensive metrics including fragmentation analysis (thread-safe)
    [[nodiscard]]
    OffsetAllocatorMetrics GetMetrics() const;

    // Serialize the allocator with serializer.
    template <typename T>
    void SerializeTo(T& serializer) const;

    template <typename T>
    static std::shared_ptr<OffsetAllocator> DeserializeFrom(T& serializer);

   private:
    friend class OffsetAllocationHandle;

    // Internal method for Handle to free allocation (thread-safe)
    void free_allocation_(const OffsetAllocation& allocation, uint64_t size);

    // Internal method to get metrics without locking (caller must hold mutex_)
    [[nodiscard]]
    OffsetAllocatorMetrics get_metrics_internal_() const REQUIRES(mutex_);

    void refresh_largest_free_region_() REQUIRES(mutex_);

    std::unique_ptr<BinAllocator> allocator_ GUARDED_BY(mutex_);
    uint64_t base_;
    // The real offset and size of the allocated memory need to be multiplied by
    // multiplier_bits_
    uint64_t multiplier_bits_;
    uint64_t capacity_;
    mutable Mutex mutex_;

    // Lightweight metrics maintained during allocation/deallocation
    uint64_t allocated_size_ GUARDED_BY(mutex_) = 0;
    uint64_t allocated_num_ GUARDED_BY(mutex_) = 0;
    std::atomic<uint64_t> largest_free_region_{0};
    bool largest_free_region_tightened_ GUARDED_BY(mutex_) = false;

    // Private constructor - use create() factory method instead
    OffsetAllocator(uint64_t base, size_t size, uint32 init_capacity,
                    uint32 max_capacity);

    // Private constructor - initialize from serialized data
    template <typename T>
    OffsetAllocator(T& serializer);

    friend class OffsetAllocatorTest;  // for unit tests
};

class BinAllocator {
   public:
    BinAllocator(uint32 size, uint32 init_capacity, uint32 max_capacity);
    template <typename T>
    BinAllocator(T& serializer) noexcept(false);
    BinAllocator(BinAllocator&& other);
    ~BinAllocator() = default;
    void Reset();

    OffsetAllocation Allocate(uint32 size);
    // Returns the size of the newly merged free region, or zero if allocator
    // metadata capacity still prevents another allocation.
    uint32 Free(OffsetAllocation allocation);

    uint32 AllocationSize(OffsetAllocation allocation) const;
    OffsetAllocStorageReport StorageReport() const;
    OffsetAllocStorageReportFull StorageReportFull() const;

    // Serialize the allocator with serializer.
    template <typename T>
    void SerializeTo(T& serializer) const;

   private:
    uint32 insert_node_into_bin_(uint32 size, uint32 data_offset);
    void remove_node_from_bin_(uint32 node_index);

    struct Node {
        static constexpr NodeIndex UNUSED = 0xffffffff;

        uint32 data_offset = 0;
        uint32 data_size = 0;
        NodeIndex bin_list_prev = UNUSED;
        NodeIndex bin_list_next = UNUSED;
        NodeIndex neighbor_prev = UNUSED;
        NodeIndex neighbor_next = UNUSED;
        bool used = false;  // TODO: Merge as bit flag
    };

    uint32 size_;
    uint32 current_capacity_;
    uint32 max_capacity_;
    uint32 free_storage_;

    uint32 used_bins_top_;
    uint8 used_bins_[NUM_TOP_BINS];
    NodeIndex bin_indices_[NUM_LEAF_BINS];

    std::vector<Node> nodes_;
    std::vector<NodeIndex> free_nodes_;
    uint32 free_offset_;

    friend class OffsetAllocatorTest;  // for unit tests
    friend class OffsetAllocator;
};

// Template method implementations
template <typename T>
void OffsetAllocator::SerializeTo(T& serializer) const {
    MutexLocker guard(&mutex_);

    if (!allocator_) {
        serializer.SetError("Allocator is not initialized");
        return;
    }

    // Basic member variables
    serializer.Write(&base_, sizeof(base_));
    serializer.Write(&multiplier_bits_, sizeof(multiplier_bits_));
    serializer.Write(&capacity_, sizeof(capacity_));
    serializer.Write(&allocated_size_, sizeof(allocated_size_));
    serializer.Write(&allocated_num_, sizeof(allocated_num_));
    // Serialize the allocator
    allocator_->SerializeTo(serializer);
}

template <typename T>
std::shared_ptr<OffsetAllocator> OffsetAllocator::DeserializeFrom(
    T& serializer) {
    return std::shared_ptr<OffsetAllocator>(new OffsetAllocator(serializer));
}

template <typename T>
OffsetAllocator::OffsetAllocator(T& serializer) {
    // serializer.Read() will throw an exception if the buffer is corrupted.
    try {
        serializer.Read(&base_, sizeof(base_));
        serializer.Read(&multiplier_bits_, sizeof(multiplier_bits_));
        serializer.Read(&capacity_, sizeof(capacity_));
        serializer.Read(&allocated_size_, sizeof(allocated_size_));
        serializer.Read(&allocated_num_, sizeof(allocated_num_));
        allocator_ = std::make_unique<BinAllocator>(serializer);
        const uint64_t largest_free_region =
            allocator_->StorageReport().largest_free_region << multiplier_bits_;
        largest_free_region_.store(largest_free_region,
                                   std::memory_order_relaxed);
        const uint64_t allocator_capacity =
            static_cast<uint64_t>(allocator_->size_) << multiplier_bits_;
        largest_free_region_tightened_ =
            largest_free_region < allocator_capacity;
    } catch (const std::exception& e) {
        LOG(ERROR) << "Deserializing OffsetAllocator failed, error="
                   << e.what();
        throw std::runtime_error("Deserializing OffsetAllocator failed");
    }
}

template <typename T>
void BinAllocator::SerializeTo(T& serializer) const {
    if (nodes_.empty() || free_nodes_.empty()) {
        serializer.SetError("Allocator is not initialized");
        return;
    }

    serializer.Write(&size_, sizeof(size_));
    serializer.Write(&current_capacity_, sizeof(current_capacity_));
    serializer.Write(&max_capacity_, sizeof(max_capacity_));
    serializer.Write(&free_storage_, sizeof(free_storage_));
    serializer.Write(&used_bins_top_, sizeof(used_bins_top_));
    serializer.Write(&used_bins_, sizeof(used_bins_));
    serializer.Write(&bin_indices_, sizeof(bin_indices_));
    serializer.Write(&free_offset_, sizeof(free_offset_));
    serializer.Write(nodes_.data(), current_capacity_ * sizeof(Node));
    serializer.Write(free_nodes_.data(), current_capacity_ * sizeof(NodeIndex));
}

template <typename T>
BinAllocator::BinAllocator(T& serializer) {
    // serializer.Read() will throw an exception if the buffer is corrupted.
    try {
        // Deserialize basic member variables
        serializer.Read(&size_, sizeof(size_));
        serializer.Read(&current_capacity_, sizeof(current_capacity_));
        serializer.Read(&max_capacity_, sizeof(max_capacity_));
        serializer.Read(&free_storage_, sizeof(free_storage_));
        serializer.Read(&used_bins_top_, sizeof(used_bins_top_));
        serializer.Read(&used_bins_, sizeof(used_bins_));
        serializer.Read(&bin_indices_, sizeof(bin_indices_));
        serializer.Read(&free_offset_, sizeof(free_offset_));

        // Allocate memory for nodes and freeNodes
        nodes_.reserve(max_capacity_);
        free_nodes_.reserve(max_capacity_);

        nodes_.resize(current_capacity_);
        free_nodes_.resize(current_capacity_);

        // Deserialize the arrays
        serializer.Read(nodes_.data(), current_capacity_ * sizeof(Node));
        serializer.Read(free_nodes_.data(),
                        current_capacity_ * sizeof(NodeIndex));
    } catch (const std::exception& e) {
        LOG(ERROR) << "Deserializing __Allocator failed, error=" << e.what();
        throw std::runtime_error("Deserializing __Allocator failed");
    }
}

}  // namespace mooncake::offset_allocator
