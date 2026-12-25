// (C) Sebastian Aaltonen 2023
// MIT License (see file: LICENSE)

#include "offset_allocator/offset_allocator.h"

#include <cmath>
#include <iomanip>
#include <iostream>

#include "common/mutex.h"
#include "common/utils.h"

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
inline uint32 LzcntNonzero(uint32 v) {
#ifdef _MSC_VER
    unsigned long ret_val;
    _BitScanReverse(&ret_val, v);
    return 31 - ret_val;
#else
    return __builtin_clz(v);
#endif
}

inline uint32 TzcntNonzero(uint32 v) {
#ifdef _MSC_VER
    unsigned long ret_val;
    _BitScanForward(&ret_val, v);
    return ret_val;
#else
    return __builtin_ctz(v);
#endif
}

namespace small_float {
static constexpr uint32 MANTISSA_BITS = 3;
static constexpr uint32 MANTISSA_VALUE = 1 << MANTISSA_BITS;
static constexpr uint32 MANTISSA_MASK = MANTISSA_VALUE - 1;
static constexpr uint64_t MAX_BIN_SIZE = 4026531840ull;  // 3.75GB

// Bin sizes follow floating point (exponent + mantissa) distribution (piecewise
// linear log approx) This ensures that for each size class, the average
// overhead percentage stays the same
uint32 UintToFloatRoundUp(uint32 size) {
    uint32 exp = 0;
    uint32 mantissa = 0;

    if (size < MANTISSA_VALUE) {
        // Denorm: 0..(MANTISSA_VALUE-1)
        mantissa = size;
    } else {
        // Normalized: Hidden high bit always 1. Not stored. Just like float.
        uint32 leading_zeros = LzcntNonzero(size);
        uint32 highest_set_bit = 31 - leading_zeros;

        uint32 mantissa_start_bit = highest_set_bit - MANTISSA_BITS;
        exp = mantissa_start_bit + 1;
        mantissa = (size >> mantissa_start_bit) & MANTISSA_MASK;

        uint32 low_bits_mask = (1 << mantissa_start_bit) - 1;

        // Round up!
        if ((size & low_bits_mask) != 0) mantissa++;
    }

    return (exp << MANTISSA_BITS) +
           mantissa;  // + allows mantissa->exp overflow for round up
}

uint32 UintToFloatRoundDown(uint32 size) {
    uint32 exp = 0;
    uint32 mantissa = 0;

    if (size < MANTISSA_VALUE) {
        // Denorm: 0..(MANTISSA_VALUE-1)
        mantissa = size;
    } else {
        // Normalized: Hidden high bit always 1. Not stored. Just like float.
        uint32 leading_zeros = LzcntNonzero(size);
        uint32 highest_set_bit = 31 - leading_zeros;

        uint32 mantissa_start_bit = highest_set_bit - MANTISSA_BITS;
        exp = mantissa_start_bit + 1;
        mantissa = (size >> mantissa_start_bit) & MANTISSA_MASK;
    }

    return (exp << MANTISSA_BITS) | mantissa;
}

uint32 FloatToUint(uint32 float_value) {
    uint32 exponent = float_value >> MANTISSA_BITS;
    uint32 mantissa = float_value & MANTISSA_MASK;
    if (exponent == 0) {
        // Denorms
        return mantissa;
    } else {
        return (mantissa | MANTISSA_VALUE) << (exponent - 1);
    }
}
}  // namespace small_float

// Utility functions
uint32 FindLowestSetBitAfter(uint32 bit_mask, uint32 start_bit_index) {
    uint32 mask_before_start_index = (1 << start_bit_index) - 1;
    uint32 mask_after_start_index = ~mask_before_start_index;
    uint32 bits_after = bit_mask & mask_after_start_index;
    if (bits_after == 0) return OffsetAllocation::NO_SPACE;
    return TzcntNonzero(bits_after);
}

// BinAllocator...
BinAllocator::BinAllocator(uint32 size, uint32 init_capacity,
                           uint32 max_capacity)
    : size_(size),
      current_capacity_(init_capacity),
      max_capacity_(std::max(init_capacity, max_capacity)) {
    if (sizeof(NodeIndex) == 2) {
        ASSERT(max_capacity_ <= 65536);
    }
    reset();
}

BinAllocator::BinAllocator(BinAllocator&& other)
    : size_(other.size_),
      current_capacity_(other.current_capacity_),
      max_capacity_(other.max_capacity_),
      free_storage_(other.free_storage_),
      used_bins_top_(other.used_bins_top_),
      nodes_(std::move(other.nodes_)),
      free_nodes_(std::move(other.free_nodes_)),
      free_offset_(other.free_offset_) {
    memcpy(used_bins_, other.used_bins_, sizeof(uint8) * NUM_TOP_BINS);
    memcpy(bin_indices_, other.bin_indices_, sizeof(NodeIndex) * NUM_LEAF_BINS);

    other.nodes_.clear();
    other.free_nodes_.clear();
    other.free_offset_ = 0;
    other.current_capacity_ = 0;
    other.max_capacity_ = 0;
    other.used_bins_top_ = 0;
}

void BinAllocator::reset() {
    free_storage_ = 0;
    used_bins_top_ = 0;
    free_offset_ = 0;

    for (uint32 i = 0; i < NUM_TOP_BINS; i++) used_bins_[i] = 0;

    for (uint32 i = 0; i < NUM_LEAF_BINS; i++) bin_indices_[i] = Node::UNUSED;

    nodes_.clear();
    free_nodes_.clear();

    nodes_.reserve(max_capacity_);
    free_nodes_.reserve(max_capacity_);

    nodes_.resize(current_capacity_);
    free_nodes_.resize(current_capacity_);

    // Freelist is a stack. Nodes in inverse order so that [0] pops first.
    for (uint32 i = 0; i < current_capacity_; i++) {
        free_nodes_[i] = i;
    }

    // Start state: Whole storage as one big node
    // Algorithm will split remainders and push them back as smaller nodes
    insert_node_into_bin_(size_, 0);
}

OffsetAllocation BinAllocator::allocate(uint32 size) {
    // Out of allocations?
    if (free_offset_ == max_capacity_) {
        return OffsetAllocation(OffsetAllocation::NO_SPACE,
                                OffsetAllocation::NO_SPACE);
    }
    if (free_offset_ == current_capacity_) {
        free_nodes_.push_back(current_capacity_);
        nodes_.emplace_back();
        current_capacity_++;
    }

    // Round up to bin index to ensure that alloc >= bin
    // Gives us min bin index that fits the size
    uint32 min_bin_index = small_float::UintToFloatRoundUp(size);

    uint32 min_top_bin_index = min_bin_index >> TOP_BINS_INDEX_SHIFT;
    uint32 min_leaf_bin_index = min_bin_index & LEAF_BINS_INDEX_MASK;

    uint32 top_bin_index = min_top_bin_index;
    uint32 leaf_bin_index = OffsetAllocation::NO_SPACE;

    // If top bin exists, scan its leaf bin. This can fail (NO_SPACE).
    if (used_bins_top_ & (1 << top_bin_index)) {
        leaf_bin_index = FindLowestSetBitAfter(used_bins_[top_bin_index],
                                               min_leaf_bin_index);
    }

    // If we didn't find space in top bin, we search top bin from +1
    if (leaf_bin_index == OffsetAllocation::NO_SPACE) {
        top_bin_index =
            FindLowestSetBitAfter(used_bins_top_, min_top_bin_index + 1);

        // Out of space?
        if (top_bin_index == OffsetAllocation::NO_SPACE) {
            return OffsetAllocation(OffsetAllocation::NO_SPACE,
                                    OffsetAllocation::NO_SPACE);
        }

        // All leaf bins here fit the alloc, since the top bin was rounded up.
        // Start leaf search from bit 0. NOTE: This search can't fail since at
        // least one leaf bit was set because the top bit was set.
        leaf_bin_index = TzcntNonzero(used_bins_[top_bin_index]);
    }

    uint32 bin_index = (top_bin_index << TOP_BINS_INDEX_SHIFT) | leaf_bin_index;

    // Pop the top node of the bin. Bin top = node.next.
    uint32 node_index = bin_indices_[bin_index];
    Node& node = nodes_[node_index];
    uint32 node_total_size = node.data_size;
    // Modified in Mooncake project: Round up to bin size. Otherwise when this
    // node is freed, if it cannot be merged with neighbors, it will be inserted
    // to a smaller bin.
#ifdef OFFSET_ALLOCATOR_NOT_ROUND_UP
    uint32 roundup_size = size;
#else
    // In default, round up to bin size.
    uint32 roundup_size = small_float::FloatToUint(min_bin_index);
#endif
    node.data_size = roundup_size;
    node.used = true;
    bin_indices_[bin_index] = node.bin_list_next;
    if (node.bin_list_next != Node::UNUSED)
        nodes_[node.bin_list_next].bin_list_prev = Node::UNUSED;
    free_storage_ -= node_total_size;
#ifdef DEBUG_VERBOSE
    printf("Free storage: %u (-%u) (allocate)\n", free_storage_,
           node_total_size);
#endif

    // Bin empty?
    if (bin_indices_[bin_index] == Node::UNUSED) {
        // Remove a leaf bin mask bit
        used_bins_[top_bin_index] &= ~(1 << leaf_bin_index);

        // All leaf bins empty?
        if (used_bins_[top_bin_index] == 0) {
            // Remove a top bin mask bit
            used_bins_top_ &= ~(1 << top_bin_index);
        }
    }

    // Push back reminder N elements to a lower bin
    uint32 reminder_size = node_total_size - roundup_size;
    if (reminder_size > 0) {
        uint32 new_node_index = insert_node_into_bin_(
            reminder_size, node.data_offset + roundup_size);

        // Link nodes next to each other so that we can merge them later if both
        // are free And update the old next neighbor to point to the new node
        // (in middle)
        if (node.neighbor_next != Node::UNUSED)
            nodes_[node.neighbor_next].neighbor_prev = new_node_index;
        nodes_[new_node_index].neighbor_prev = node_index;
        nodes_[new_node_index].neighbor_next = node.neighbor_next;
        node.neighbor_next = new_node_index;
    }

    return OffsetAllocation(node.data_offset, node_index);
}

uint32 BinAllocator::free(OffsetAllocation allocation) {
    ASSERT(allocation.metadata_ != OffsetAllocation::NO_SPACE);
    if (nodes_.empty()) return 0;

    uint32 node_index = allocation.metadata_;
    Node& node = nodes_[node_index];

    // Double delete check
    ASSERT(node.used == true);

    // Merge with neighbors...
    uint32 offset = node.data_offset;
    uint32 size = node.data_size;

    if ((node.neighbor_prev != Node::UNUSED) &&
        (nodes_[node.neighbor_prev].used == false)) {
        // Previous (contiguous) free node: Change offset to previous node
        // offset. Sum sizes
        Node& prev_node = nodes_[node.neighbor_prev];
        offset = prev_node.data_offset;
        size += prev_node.data_size;

        // Remove node from the bin linked list and put it in the freelist
        remove_node_from_bin_(node.neighbor_prev);

        ASSERT(prev_node.neighbor_next == node_index);
        node.neighbor_prev = prev_node.neighbor_prev;
    }

    if ((node.neighbor_next != Node::UNUSED) &&
        (nodes_[node.neighbor_next].used == false)) {
        // Next (contiguous) free node: Offset remains the same. Sum sizes.
        Node& next_node = nodes_[node.neighbor_next];
        size += next_node.data_size;

        // Remove node from the bin linked list and put it in the freelist
        remove_node_from_bin_(node.neighbor_next);

        ASSERT(next_node.neighbor_prev == node_index);
        node.neighbor_next = next_node.neighbor_next;
    }

    uint32 neighbor_next = node.neighbor_next;
    uint32 neighbor_prev = node.neighbor_prev;

    // Insert the removed node to freelist
#ifdef DEBUG_VERBOSE
    printf("Putting node %u into freelist[%u] (free)\n", node_index,
           free_offset_ - 1);
#endif
    free_nodes_[--free_offset_] = node_index;

    // Insert the (combined) free node to bin
    uint32 combined_node_index = insert_node_into_bin_(size, offset);

    // Connect neighbors with the new combined node
    if (neighbor_next != Node::UNUSED) {
        nodes_[combined_node_index].neighbor_next = neighbor_next;
        nodes_[neighbor_next].neighbor_prev = combined_node_index;
    }
    if (neighbor_prev != Node::UNUSED) {
        nodes_[combined_node_index].neighbor_prev = neighbor_prev;
        nodes_[neighbor_prev].neighbor_next = combined_node_index;
    }

    return free_offset_ < max_capacity_ ? size : 0;
}

uint32 BinAllocator::insert_node_into_bin_(uint32 size, uint32 data_offset) {
    // Round down to bin index to ensure that bin >= alloc
    uint32 bin_index = small_float::UintToFloatRoundDown(size);

    uint32 top_bin_index = bin_index >> TOP_BINS_INDEX_SHIFT;
    uint32 leaf_bin_index = bin_index & LEAF_BINS_INDEX_MASK;

    // Bin was empty before?
    if (bin_indices_[bin_index] == Node::UNUSED) {
        // Set bin mask bits
        used_bins_[top_bin_index] |= 1 << leaf_bin_index;
        used_bins_top_ |= 1 << top_bin_index;
    }

    // Take a freelist node and insert on top of the bin linked list (next = old
    // top)
    uint32 top_node_index = bin_indices_[bin_index];
    uint32 node_index = free_nodes_[free_offset_++];
#ifdef DEBUG_VERBOSE
    printf("Getting node %u from freelist[%u]\n", node_index, free_offset_ - 1);
#endif
    nodes_[node_index] = {.data_offset = data_offset,
                          .data_size = size,
                          .bin_list_next = top_node_index};
    if (top_node_index != Node::UNUSED)
        nodes_[top_node_index].bin_list_prev = node_index;
    bin_indices_[bin_index] = node_index;

    free_storage_ += size;
#ifdef DEBUG_VERBOSE
    printf("Free storage: %u (+%u) (insertNodeIntoBin)\n", free_storage_, size);
#endif

    return node_index;
}

void BinAllocator::remove_node_from_bin_(uint32 node_index) {
    Node& node = nodes_[node_index];

    if (node.bin_list_prev != Node::UNUSED) {
        // Easy case: We have previous node. Just remove this node from the
        // middle of the list.
        nodes_[node.bin_list_prev].bin_list_next = node.bin_list_next;
        if (node.bin_list_next != Node::UNUSED)
            nodes_[node.bin_list_next].bin_list_prev = node.bin_list_prev;
    } else {
        // Hard case: We are the first node in a bin. Find the bin.

        // Round down to bin index to ensure that bin >= alloc
        uint32 bin_index = small_float::UintToFloatRoundDown(node.data_size);

        uint32 top_bin_index = bin_index >> TOP_BINS_INDEX_SHIFT;
        uint32 leaf_bin_index = bin_index & LEAF_BINS_INDEX_MASK;

        bin_indices_[bin_index] = node.bin_list_next;
        if (node.bin_list_next != Node::UNUSED)
            nodes_[node.bin_list_next].bin_list_prev = Node::UNUSED;

        // Bin empty?
        if (bin_indices_[bin_index] == Node::UNUSED) {
            // Remove a leaf bin mask bit
            used_bins_[top_bin_index] &= ~(1 << leaf_bin_index);

            // All leaf bins empty?
            if (used_bins_[top_bin_index] == 0) {
                // Remove a top bin mask bit
                used_bins_top_ &= ~(1 << top_bin_index);
            }
        }
    }

    // Insert the node to freelist
#ifdef DEBUG_VERBOSE
    printf("Putting node %u into freelist[%u] (removeNodeFromBin)\n",
           node_index, free_offset_ - 1);
#endif
    free_nodes_[--free_offset_] = node_index;

    free_storage_ -= node.data_size;
#ifdef DEBUG_VERBOSE
    printf("Free storage: %u (-%u) (removeNodeFromBin)\n", free_storage_,
           node.data_size);
#endif
}

uint32 BinAllocator::allocation_size(OffsetAllocation allocation) const {
    if (allocation.metadata_ == OffsetAllocation::NO_SPACE) return 0;
    if (nodes_.empty()) return 0;

    return nodes_[allocation.metadata_].data_size;
}

OffsetAllocStorageReport BinAllocator::storage_report() const {
    uint32 largest_free_region = 0;
    uint32 free_storage = 0;

    // Out of allocations? -> Zero free space
    if (free_offset_ < max_capacity_) {
        free_storage = free_storage_;
        if (used_bins_top_) {
            uint32 top_bin_index = 31 - LzcntNonzero(used_bins_top_);
            uint32 leaf_bin_index =
                31 - LzcntNonzero(used_bins_[top_bin_index]);
            largest_free_region = small_float::FloatToUint(
                (top_bin_index << TOP_BINS_INDEX_SHIFT) | leaf_bin_index);
            ASSERT(free_storage >= largest_free_region);
        }
    }

    return {.total_free_space = free_storage,
            .largest_free_region = largest_free_region};
}

OffsetAllocStorageReportFull BinAllocator::storage_report_full() const {
    OffsetAllocStorageReportFull report;
    for (uint32 i = 0; i < NUM_LEAF_BINS; i++) {
        uint32 count = 0;
        uint32 node_index = bin_indices_[i];
        while (node_index != Node::UNUSED) {
            node_index = nodes_[node_index].bin_list_next;
            count++;
        }
        report.free_regions[i] = {.size = small_float::FloatToUint(i),
                                  .count = count};
    }
    return report;
}

// OffsetAllocationHandle implementation
OffsetAllocationHandle::OffsetAllocationHandle(
    std::weak_ptr<OffsetAllocator> allocator, OffsetAllocation allocation,
    uint64_t base, uint64_t size)
    : allocator_(std::move(allocator)),
      allocation_(allocation),
      real_base_(base),
      requested_size_(size) {}

OffsetAllocationHandle::OffsetAllocationHandle(
    OffsetAllocationHandle&& other) noexcept
    : allocator_(std::move(other.allocator_)),
      allocation_(other.allocation_),
      real_base_(other.real_base_),
      requested_size_(other.requested_size_) {
    other.allocation_ = {OffsetAllocation::NO_SPACE,
                         OffsetAllocation::NO_SPACE};
    other.real_base_ = 0;
    other.requested_size_ = 0;
}

OffsetAllocationHandle& OffsetAllocationHandle::operator=(
    OffsetAllocationHandle&& other) noexcept {
    if (this != &other) {
        // Free current allocation if valid{
        auto allocator = allocator_.lock();
        if (allocator) {
            allocator->free_allocation_(allocation_, requested_size_);
        }

        // Move from other
        allocator_ = std::move(other.allocator_);
        allocation_ = other.allocation_;
        real_base_ = other.real_base_;
        requested_size_ = other.requested_size_;

        // Reset other
        other.allocation_ = {OffsetAllocation::NO_SPACE,
                             OffsetAllocation::NO_SPACE};
        other.real_base_ = 0;
        other.requested_size_ = 0;
    }
    return *this;
}

OffsetAllocationHandle::~OffsetAllocationHandle() {
    auto allocator = allocator_.lock();
    if (allocator) {
        allocator->free_allocation_(allocation_, requested_size_);
    }
}

// Helper function to calculate the multiplier
static uint64_t CalculateMultiplier(size_t size) {
    uint64_t multiplier_bits = 0;
    for (; small_float::MAX_BIN_SIZE < (size >> multiplier_bits);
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
    : base_(base),
      multiplier_bits_(CalculateMultiplier(size)),
      capacity_(size) {
    allocator_ = std::make_unique<BinAllocator>(size >> multiplier_bits_,
                                                init_capacity, max_capacity);
    largest_free_region_.store(
        allocator_->storage_report().largest_free_region << multiplier_bits_,
        std::memory_order_relaxed);
}

std::optional<OffsetAllocationHandle> OffsetAllocator::allocate(size_t size) {
    if (size == 0) {
        return std::nullopt;
    }

    // Free regions are grouped into size bins. A request larger than the
    // highest free-bin boundary rounds up to a higher bin and cannot fit. The
    // cached value is only a fast-fail hint: a stale larger value merely falls
    // through to the mutex-protected allocator.
    if (size > get_largest_free_region()) {
        return std::nullopt;
    }

    const size_t fake_size =
        multiplier_bits_ > 0
            ? ((size + (static_cast<uint64_t>(1) << multiplier_bits_) - 1u) >>
               multiplier_bits_)
            : size;

    if (fake_size > small_float::MAX_BIN_SIZE) {
        return std::nullopt;
    }

    MutexLocker guard(&mutex_);
    if (!allocator_) {
        return std::nullopt;
    }

    OffsetAllocation allocation = allocator_->allocate(fake_size);
    if (allocation.is_no_space()) {
        // A request can pass the conservative hint but still fail because
        // the allocator state changed concurrently. Tighten the hint after
        // observing the authoritative state under the mutex.
        refresh_largest_free_region_();
        if (VLOG_IS_ON(1)) {
            // We're already holding mutex_, so use the internal method.
            const OffsetAllocatorMetrics metrics = get_metrics_internal_();
            VLOG(1) << "OffsetAllocator allocation failed: size=" << size
                    << ", fake_size=" << fake_size << ", " << metrics;
        }
        return std::nullopt;
    }

    // Update lightweight metrics
    allocated_size_ += size;
    allocated_num_++;

    const uint64_t real_base =
        base_ + (allocation.get_offset() << multiplier_bits_);
    guard.unlock();

    // Handle construction and weak_ptr reference-counting do not access
    // allocator state and should not extend the serialized critical section.
    // The handle keeps only a weak reference; weak_from_this() avoids taking
    // and dropping a strong one.
    return OffsetAllocationHandle(weak_from_this(), allocation, real_base,
                                  size);
}

OffsetAllocStorageReport OffsetAllocator::storage_report() const {
    MutexLocker guard(&mutex_);
    if (!allocator_) {
        return {0, 0};
    }
    OffsetAllocStorageReport report = allocator_->storage_report();
    return {report.total_free_space << multiplier_bits_,
            report.largest_free_region << multiplier_bits_};
}

OffsetAllocStorageReportFull OffsetAllocator::storage_report_full() const {
    MutexLocker lock(&mutex_);
    if (!allocator_) {
        OffsetAllocStorageReportFull report{};
        return report;
    }
    OffsetAllocStorageReportFull report = allocator_->storage_report_full();
    for (uint32 i = 0; i < NUM_LEAF_BINS; i++) {
        report.free_regions[i] = {
            .size = report.free_regions[i].size << multiplier_bits_,
            .count = report.free_regions[i].count};
    }
    return report;
}

OffsetAllocatorMetrics OffsetAllocator::get_metrics_internal_() const {
    if (!allocator_) {
        return {0, 0, 0, 0, capacity_};
    }

    // Get basic storage report
    OffsetAllocStorageReport basic_report = allocator_->storage_report();
    return {
        allocated_size_,  // allocated_size_
        allocated_num_,   // allocated_num_
        basic_report.largest_free_region
            << multiplier_bits_,  // largest_free_region_
        basic_report.total_free_space << multiplier_bits_,  // total_free_space_
        capacity_,                                          // capacity
    };
}

OffsetAllocatorMetrics OffsetAllocator::get_metrics() const {
    MutexLocker guard(&mutex_);
    return get_metrics_internal_();
}

void OffsetAllocator::refresh_largest_free_region_() {
    const uint64_t largest_free_region =
        allocator_ ? allocator_->storage_report().largest_free_region
                         << multiplier_bits_
                   : 0;
    largest_free_region_.store(largest_free_region, std::memory_order_relaxed);
    const uint64_t allocator_capacity =
        allocator_
            ? static_cast<uint64_t>(allocator_->size_) << multiplier_bits_
            : 0;
    largest_free_region_tightened_ =
        allocator_ && largest_free_region < allocator_capacity;
}

void OffsetAllocator::free_allocation_(const OffsetAllocation& allocation,
                                       uint64_t size) {
    MutexLocker lock(&mutex_);
    if (allocator_) {
        const bool was_out_of_nodes =
            allocator_->free_offset_ == allocator_->max_capacity_;
        const uint64_t freed_region =
            static_cast<uint64_t>(allocator_->free(allocation))
            << multiplier_bits_;
        if (largest_free_region_tightened_ && was_out_of_nodes &&
            freed_region != 0) {
            // A newly available metadata slot also exposes unrelated free bins.
            refresh_largest_free_region_();
        } else if (largest_free_region_tightened_) {
            // Before free, the hint is an upper bound for every existing free
            // region. Only the newly merged region can raise that bound.
            const uint64_t current_hint =
                largest_free_region_.load(std::memory_order_relaxed);
            if (freed_region > current_hint) {
                largest_free_region_.store(freed_region,
                                           std::memory_order_relaxed);
            }
            const uint64_t allocator_capacity =
                static_cast<uint64_t>(allocator_->size_) << multiplier_bits_;
            if (freed_region >= allocator_capacity) {
                largest_free_region_tightened_ = false;
            }
        }
        // Update lightweight metrics
        allocated_size_ -= size;
        allocated_num_--;
    }
}

// Stream output operator implementation
std::ostream& operator<<(std::ostream& os,
                         const OffsetAllocatorMetrics& metrics) {
    double utilization = metrics.capacity > 0 ? (double)metrics.allocated_size /
                                                    metrics.capacity * 100.0
                                              : 0.0;
    os << "OffsetAllocatorMetrics{"
       << "allocated=" << mooncake::ByteSizeToString(metrics.allocated_size)
       << ", allocs=" << metrics.allocated_num
       << ", capacity=" << mooncake::ByteSizeToString(metrics.capacity)
       << ", utilization=" << std::fixed << std::setprecision(1) << utilization
       << "%"
       << ", free_space="
       << mooncake::ByteSizeToString(metrics.total_free_space)
       << ", largest_free="
       << mooncake::ByteSizeToString(metrics.largest_free_region) << "}";
    return os;
}

}  // namespace mooncake::offset_allocator
