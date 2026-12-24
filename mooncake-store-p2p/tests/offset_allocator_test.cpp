#include "offset_allocator/offset_allocator.h"
#include "common/mutex.h"
#include "common/serializer.h"
#include "common/types.h"

#include <gtest/gtest.h>

#include <array>
#include <barrier>
#include <chrono>
#include <future>
#include <limits>
#include <map>
#include <memory>
#include <random>
#include <thread>

namespace mooncake::offset_allocator {

// 240 bins, according to https://github.com/sebbbi/OffsetAllocator
constexpr uint32 NUM_BINS = 240;
const uint32 bin_sizes[] = {
    0,          1,          2,          3,          4,          5,
    6,          7,          8,          9,          10,         11,
    12,         13,         14,         15,         16,         18,
    20,         22,         24,         26,         28,         30,
    32,         36,         40,         44,         48,         52,
    56,         60,         64,         72,         80,         88,
    96,         104,        112,        120,        128,        144,
    160,        176,        192,        208,        224,        240,
    256,        288,        320,        352,        384,        416,
    448,        480,        512,        576,        640,        704,
    768,        832,        896,        960,        1024,       1152,
    1280,       1408,       1536,       1664,       1792,       1920,
    2048,       2304,       2560,       2816,       3072,       3328,
    3584,       3840,       4096,       4608,       5120,       5632,
    6144,       6656,       7168,       7680,       8192,       9216,
    10240,      11264,      12288,      13312,      14336,      15360,
    16384,      18432,      20480,      22528,      24576,      26624,
    28672,      30720,      32768,      36864,      40960,      45056,
    49152,      53248,      57344,      61440,      65536,      73728,
    81920,      90112,      98304,      106496,     114688,     122880,
    131072,     147456,     163840,     180224,     196608,     212992,
    229376,     245760,     262144,     294912,     327680,     360448,
    393216,     425984,     458752,     491520,     524288,     589824,
    655360,     720896,     786432,     851968,     917504,     983040,
    1048576,    1179648,    1310720,    1441792,    1572864,    1703936,
    1835008,    1966080,    2097152,    2359296,    2621440,    2883584,
    3145728,    3407872,    3670016,    3932160,    4194304,    4718592,
    5242880,    5767168,    6291456,    6815744,    7340032,    7864320,
    8388608,    9437184,    10485760,   11534336,   12582912,   13631488,
    14680064,   15728640,   16777216,   18874368,   20971520,   23068672,
    25165824,   27262976,   29360128,   31457280,   33554432,   37748736,
    41943040,   46137344,   50331648,   54525952,   58720256,   62914560,
    67108864,   75497472,   83886080,   92274688,   100663296,  109051904,
    117440512,  125829120,  134217728,  150994944,  167772160,  184549376,
    201326592,  218103808,  234881024,  251658240,  268435456,  301989888,
    335544320,  369098752,  402653184,  436207616,  469762048,  503316480,
    536870912,  603979776,  671088640,  738197504,  805306368,  872415232,
    939524096,  1006632960, 1073741824, 1207959552, 1342177280, 1476395008,
    1610612736, 1744830464, 1879048192, 2013265920, 2147483648, 2415919104,
    2684354560, 2952790016, 3221225472, 3489660928, 3758096384, 4026531840,
};

// Forward declaration
class AllocatorWrapper;

// The wrapper will inform the AllocatorWrapper when the handle is destroyed.
class AllocationHandleWrapper {
   public:
    // Constructor for valid allocation
    AllocationHandleWrapper(std::shared_ptr<AllocatorWrapper> allocator_wrapper,
                            OffsetAllocationHandle handle)
        : allocator_wrapper_(std::move(allocator_wrapper)),
          handle_(std::move(handle)) {}

    // Move constructor
    AllocationHandleWrapper(AllocationHandleWrapper&& other) noexcept
        : allocator_wrapper_(std::move(other.allocator_wrapper_)),
          handle_(std::move(other.handle_)) {}

    // Move assignment operator
    AllocationHandleWrapper& operator=(
        AllocationHandleWrapper&& other) noexcept;

    // Disable copy constructor and copy assignment
    AllocationHandleWrapper(const AllocationHandleWrapper&) = delete;
    AllocationHandleWrapper& operator=(const AllocationHandleWrapper&) = delete;

    // Destructor - automatically notifies allocator wrapper
    ~AllocationHandleWrapper();

    // Check if the allocation handle is valid
    bool is_valid() const { return handle_.is_valid(); }

    // Get address
    uint64_t address() const { return handle_.address(); }

    // Get size
    uint64_t size() const { return handle_.size(); }

    // Get the underlying handle
    OffsetAllocationHandle& get_handle() { return handle_; }

   private:
    std::shared_ptr<AllocatorWrapper> allocator_wrapper_;
    OffsetAllocationHandle handle_;
};

// The wrapper will track the allocated memory spaces and check if the
// allocation is legal.
class AllocatorWrapper : public std::enable_shared_from_this<AllocatorWrapper> {
   public:
    static std::shared_ptr<AllocatorWrapper> create(uint64_t base, size_t size,
                                                    uint32 max_capacity) {
        std::random_device rd;
        std::mt19937 gen(rd());
        std::uniform_int_distribution<uint32> init_capacity_dist(1,
                                                                 max_capacity);
        uint32 init_capacity = init_capacity_dist(gen);
        return std::shared_ptr<AllocatorWrapper>(
            new AllocatorWrapper(base, size, init_capacity, max_capacity));
    }

    static std::shared_ptr<AllocatorWrapper> create(uint64_t base, size_t size,
                                                    uint32 init_capacity,
                                                    uint32 max_capacity) {
        return std::shared_ptr<AllocatorWrapper>(
            new AllocatorWrapper(base, size, init_capacity, max_capacity));
    }
    AllocatorWrapper(const AllocatorWrapper&) = delete;
    AllocatorWrapper& operator=(const AllocatorWrapper&) = delete;
    AllocatorWrapper(AllocatorWrapper&& other) = default;
    AllocatorWrapper& operator=(AllocatorWrapper&& other) = default;

    ~AllocatorWrapper() = default;

    // Allocate memory and return a wrapped handle
    std::optional<AllocationHandleWrapper> allocate(size_t size) {
        if (!allocator_) {
            return std::nullopt;
        }

        auto handle = allocator_->allocate(size);
        if (!handle.has_value()) {
            return std::nullopt;
        }

        // Validate the allocation
        EXPECT_EQ(handle->size(), size)
            << "Allocation size mismatch: " << handle->size() << " != " << size;
        verify_allocation_(handle->address(),
                           handle->address() + handle->size());

        // Record the allocation
        allocated_regions_[handle->address()] = {
            handle->address(), handle->address() + handle->size()};

        return AllocationHandleWrapper(shared_from_this(), std::move(*handle));
    }

    // Substitute the allocator with a new one.
    void substitute_allocator(std::shared_ptr<OffsetAllocator> allocator) {
        allocator_ = std::move(allocator);
    }

    std::shared_ptr<OffsetAllocator> get_allocator() const {
        return allocator_;
    }

    // Get storage report
    OffsetAllocStorageReport storage_report() const {
        return allocator_->storage_report();
    }

    // Get metrics
    OffsetAllocatorMetrics get_metrics() const {
        return allocator_->get_metrics();
    }

   private:
    // Constructor
    AllocatorWrapper(uint64_t base, size_t size, uint32 max_allocs = 128 * 1024)
        : allocator_(
              OffsetAllocator::create(base, size, max_allocs / 2, max_allocs)),
          base_(base),
          buffer_size_(size) {
        // The allocator is created with the specified base and size
        // We can now properly track the allocation bounds
    }

    // Constructor with specified init_capacity and max_capacity.
    AllocatorWrapper(uint64_t base, size_t size, uint32 init_capacity,
                     uint32 max_capacity)
        : allocator_(
              OffsetAllocator::create(base, size, init_capacity, max_capacity)),
          base_(base),
          buffer_size_(size) {
        // The allocator is created with the specified base and size
        // We can now properly track the allocation bounds
    }

    // Called by AllocationHandleWrapper when it's destroyed
    void on_handle_deallocated_(uint64_t address, uint64_t size) {
        ASSERT_TRUE(allocated_regions_.find(address) !=
                    allocated_regions_.end())
            << "Allocation not found in tracking: " << address;
        ASSERT_EQ(allocated_regions_[address].end, address + size)
            << "Allocation size mismatch: " << allocated_regions_[address].end
            << " != " << address + size;
        allocated_regions_.erase(address);
    }

    // Check if an allocation is legal (within bounds and doesn't overlap)
    void verify_allocation_(uint64_t begin, uint64_t end) const {
        // Check bounds
        ASSERT_TRUE(begin >= base_ && end <= base_ + buffer_size_)
            << "Allocation is out of bounds: "
            << "Begin: " << begin << ", End: " << end << ", Base: " << base_
            << ", Buffer Size: " << buffer_size_;

        // Check for overlap with existing allocations using O(log(N)) algorithm
        // Find the first region that starts >= begin
        auto it = allocated_regions_.lower_bound(begin);

        // Check if the previous region (if exists) overlaps with our allocation
        if (it != allocated_regions_.begin()) {
            auto prev_it = std::prev(it);
            if (prev_it->second.end > begin) {
                ASSERT_TRUE(false)
                    << "Allocation overlaps with previous region: "
                    << "New allocation [" << begin << ", " << end << ") "
                    << "overlaps with existing region ["
                    << prev_it->second.begin << ", " << prev_it->second.end
                    << ")";
            }
        }

        // Check if the current region (if exists) overlaps with our allocation
        if (it != allocated_regions_.end() && it->second.begin < end) {
            ASSERT_TRUE(false)
                << "Allocation overlaps with current region: "
                << "New allocation [" << begin << ", " << end << ") "
                << "overlaps with existing region [" << it->second.begin << ", "
                << it->second.end << ")";
        }
    }

    struct AllocatedRegion {
        uint64_t begin;
        uint64_t end;
    };

    std::shared_ptr<OffsetAllocator> allocator_;
    uint64_t base_;
    uint64_t buffer_size_;
    std::map<uint64_t, AllocatedRegion> allocated_regions_;

    friend class AllocationHandleWrapper;
};

// Implementation of AllocationHandleWrapper methods that need AllocatorWrapper
// to be fully defined
AllocationHandleWrapper::~AllocationHandleWrapper() {
    if (allocator_wrapper_ && handle_.is_valid()) {
        allocator_wrapper_->on_handle_deallocated_(handle_.address(),
                                                   handle_.size());
    }
}

AllocationHandleWrapper& AllocationHandleWrapper::operator=(
    AllocationHandleWrapper&& other) noexcept {
    if (this != &other) {
        // Notify allocator wrapper about deallocation
        if (allocator_wrapper_ && handle_.is_valid()) {
            allocator_wrapper_->on_handle_deallocated_(handle_.address(),
                                                       handle_.size());
        }

        // Move from other
        allocator_wrapper_ = std::move(other.allocator_wrapper_);
        handle_ = std::move(other.handle_);
    }
    return *this;
}

class OffsetAllocatorTest : public ::testing::Test {
   protected:
    void SetUp() override {}

    void TearDown() override {}

    void lock_allocator_(const std::shared_ptr<OffsetAllocator>& allocator) {
        allocator->mutex_.lock();
    }

    void unlock_allocator_(const std::shared_ptr<OffsetAllocator>& allocator) {
        allocator->mutex_.unlock();
    }

    bool is_largest_free_region_hint_tightened_(
        const std::shared_ptr<OffsetAllocator>& allocator) {
        MutexLocker lock(&allocator->mutex_);
        return allocator->largest_free_region_tightened_;
    }

    bool can_allocate_without_fast_fail_(
        const std::shared_ptr<OffsetAllocator>& allocator, size_t size) {
        MutexLocker lock(&allocator->mutex_);
        const uint64_t quantum = uint64_t{1} << allocator->multiplier_bits_;
        if (size == 0 ||
            size > std::numeric_limits<uint64_t>::max() - (quantum - 1)) {
            return false;
        }
        const uint64_t normalized_size = (size + quantum - 1) / quantum;
        if (!allocator->allocator_ ||
            normalized_size > allocator->allocator_->size_) {
            return false;
        }

        auto allocation = allocator->allocator_->allocate(
            static_cast<uint32>(normalized_size));
        if (allocation.is_no_space()) {
            return false;
        }
        allocator->allocator_->free(allocation);
        allocator->refresh_largest_free_region_();
        return true;
    }

    uint64_t get_multiplier_bits_(
        const std::shared_ptr<OffsetAllocator>& allocator) const {
        return allocator->multiplier_bits_;
    }

    OffsetAllocationHandle copy_handle_with_new_allocator_(
        const OffsetAllocationHandle& handle,
        const std::shared_ptr<OffsetAllocator>& new_allocator) {
        return OffsetAllocationHandle(new_allocator, handle.allocation_,
                                      handle.real_base_,
                                      handle.requested_size_);
    }

    void substitute_with_new_allocator_(
        AllocationHandleWrapper& handle,
        std::shared_ptr<OffsetAllocator> new_allocator) {
        handle.get_handle().allocator_ = new_allocator;
    }

    void assert_allocator_eq_(const std::shared_ptr<OffsetAllocator>& a,
                              const std::shared_ptr<OffsetAllocator>& b) {
        MutexLocker lock_a(&a->mutex_);
        MutexLocker lock_b(&b->mutex_);
        // Compare basic member variables
        ASSERT_EQ(a->base_, b->base_);
        ASSERT_EQ(a->multiplier_bits_, b->multiplier_bits_);
        ASSERT_EQ(a->capacity_, b->capacity_);
        ASSERT_EQ(a->allocated_size_, b->allocated_size_);
        ASSERT_EQ(a->allocated_num_, b->allocated_num_);
        const uint64_t actual_largest_a =
            a->allocator_->storage_report().largest_free_region
            << a->multiplier_bits_;
        const uint64_t actual_largest_b =
            b->allocator_->storage_report().largest_free_region
            << b->multiplier_bits_;
        ASSERT_EQ(actual_largest_a, actual_largest_b);
        ASSERT_GE(a->get_largest_free_region(), actual_largest_a);
        ASSERT_GE(b->get_largest_free_region(), actual_largest_b);

        // Compare BinAllocator member variables
        ASSERT_EQ(a->allocator_->size_, b->allocator_->size_);
        ASSERT_EQ(a->allocator_->current_capacity_,
                  b->allocator_->current_capacity_);
        ASSERT_EQ(a->allocator_->max_capacity_, b->allocator_->max_capacity_);
        ASSERT_EQ(a->allocator_->free_storage_, b->allocator_->free_storage_);
        ASSERT_EQ(a->allocator_->used_bins_top_, b->allocator_->used_bins_top_);
        ASSERT_EQ(a->allocator_->free_offset_, b->allocator_->free_offset_);

        // Compare arrays
        for (uint32 i = 0; i < NUM_TOP_BINS; ++i) {
            ASSERT_EQ(a->allocator_->used_bins_[i],
                      b->allocator_->used_bins_[i]);
        }

        for (uint32 i = 0; i < NUM_LEAF_BINS; ++i) {
            ASSERT_EQ(a->allocator_->bin_indices_[i],
                      b->allocator_->bin_indices_[i]);
        }

        // Compare Node arrays
        for (uint32 i = 0; i < a->allocator_->current_capacity_; ++i) {
            ASSERT_EQ(a->allocator_->nodes_[i].data_offset,
                      b->allocator_->nodes_[i].data_offset);
            ASSERT_EQ(a->allocator_->nodes_[i].data_size,
                      b->allocator_->nodes_[i].data_size);
            ASSERT_EQ(a->allocator_->nodes_[i].bin_list_prev,
                      b->allocator_->nodes_[i].bin_list_prev);
            ASSERT_EQ(a->allocator_->nodes_[i].bin_list_next,
                      b->allocator_->nodes_[i].bin_list_next);
            ASSERT_EQ(a->allocator_->nodes_[i].neighbor_prev,
                      b->allocator_->nodes_[i].neighbor_prev);
            ASSERT_EQ(a->allocator_->nodes_[i].neighbor_next,
                      b->allocator_->nodes_[i].neighbor_next);
            ASSERT_EQ(a->allocator_->nodes_[i].used,
                      b->allocator_->nodes_[i].used);
        }

        // Compare freeNodes array
        for (uint32 i = 0; i < a->allocator_->current_capacity_; ++i) {
            ASSERT_EQ(a->allocator_->free_nodes_[i],
                      b->allocator_->free_nodes_[i]);
        }
    }

    // Compare two allocators bytes by bytes to detect one bit difference.
    bool is_allocator_equal_(const std::shared_ptr<OffsetAllocator>& a,
                             const std::shared_ptr<OffsetAllocator>& b) {
        MutexLocker lock_a(&a->mutex_);
        MutexLocker lock_b(&b->mutex_);
        // Compare basic member variables
        if (memcmp(&a->base_, &b->base_, sizeof(a->base_)) != 0) return false;
        if (memcmp(&a->multiplier_bits_, &b->multiplier_bits_,
                   sizeof(a->multiplier_bits_)) != 0)
            return false;
        if (memcmp(&a->capacity_, &b->capacity_, sizeof(a->capacity_)) != 0)
            return false;
        if (memcmp(&a->allocated_size_, &b->allocated_size_,
                   sizeof(a->allocated_size_)) != 0)
            return false;
        if (memcmp(&a->allocated_num_, &b->allocated_num_,
                   sizeof(a->allocated_num_)) != 0)
            return false;

        // Compare BinAllocator member variables
        if (memcmp(&a->allocator_->size_, &b->allocator_->size_,
                   sizeof(a->allocator_->size_)) != 0)
            return false;
        if (memcmp(&a->allocator_->current_capacity_,
                   &b->allocator_->current_capacity_,
                   sizeof(a->allocator_->current_capacity_)) != 0)
            return false;
        if (memcmp(&a->allocator_->max_capacity_, &b->allocator_->max_capacity_,
                   sizeof(a->allocator_->max_capacity_)) != 0)
            return false;
        if (memcmp(&a->allocator_->free_storage_, &b->allocator_->free_storage_,
                   sizeof(a->allocator_->free_storage_)) != 0)
            return false;
        if (memcmp(&a->allocator_->used_bins_top_,
                   &b->allocator_->used_bins_top_,
                   sizeof(a->allocator_->used_bins_top_)) != 0)
            return false;
        if (memcmp(&a->allocator_->free_offset_, &b->allocator_->free_offset_,
                   sizeof(a->allocator_->free_offset_)) != 0)
            return false;

        // Compare arrays
        if (memcmp(a->allocator_->used_bins_, b->allocator_->used_bins_,
                   NUM_TOP_BINS * sizeof(a->allocator_->used_bins_[0])) != 0)
            return false;

        if (memcmp(a->allocator_->bin_indices_, b->allocator_->bin_indices_,
                   NUM_LEAF_BINS * sizeof(a->allocator_->bin_indices_[0])) != 0)
            return false;

        // Compare Node arrays
        if (memcmp(a->allocator_->nodes_.data(), b->allocator_->nodes_.data(),
                   a->allocator_->current_capacity_ *
                       sizeof(a->allocator_->nodes_[0])) != 0)
            return false;

        // Compare freeNodes array
        if (memcmp(a->allocator_->free_nodes_.data(),
                   b->allocator_->free_nodes_.data(),
                   a->allocator_->current_capacity_ *
                       sizeof(a->allocator_->free_nodes_[0])) != 0)
            return false;

        // All comparisons passed, allocators are equal
        return true;
    }

    void test_serialize_allocator_(
        const std::shared_ptr<OffsetAllocator>& alloc_a,
        const std::vector<OffsetAllocationHandle>& handles) {
        std::random_device rd;
        std::mt19937 gen(rd());
        std::uniform_int_distribution<uint32> size_dist(
            1,
            1024 * 64);  // 1B to 64KB
        // Serialize the allocator
        std::vector<SerializedByte> buffer;
        ASSERT_EQ(SerializeTo(alloc_a, buffer), ErrorCode::OK);

        // Deserialize the allocator and compare
        std::shared_ptr<OffsetAllocator> alloc_b =
            DeserializeFrom<OffsetAllocator>(buffer);
        ASSERT_NE(alloc_b, nullptr);
        assert_allocator_eq_(alloc_a, alloc_b);

        //============== Begin test deserialization with corrupted buffer
        //==============
        // Set the log level to fatal to avoid the log output.
        auto log_level = FLAGS_minloglevel;
        FLAGS_minloglevel = google::GLOG_FATAL;

        // Remove the last byte from the buffer and try to deserialize
        auto corrupted_buffer = buffer;
        corrupted_buffer.pop_back();
        alloc_b = DeserializeFrom<OffsetAllocator>(corrupted_buffer);
        ASSERT_TRUE(alloc_b == nullptr ||
                    !is_allocator_equal_(alloc_a, alloc_b));

        // Add a byte to the buffer and try to deserialize
        corrupted_buffer = buffer;
        corrupted_buffer.push_back(0);
        alloc_b = DeserializeFrom<OffsetAllocator>(corrupted_buffer);
        ASSERT_TRUE(alloc_b == nullptr ||
                    !is_allocator_equal_(alloc_a, alloc_b));

        //============== End test deserialization with corrupted buffer
        //==============
        // Restore the log level.
        FLAGS_minloglevel = log_level;

        // Test if the deserialized allocator can properly free allocated
        // objects.
        alloc_b = DeserializeFrom<OffsetAllocator>(buffer);
        ASSERT_TRUE(alloc_b != nullptr);
        for (const auto& handle : handles) {
            OffsetAllocationHandle handle_copy =
                copy_handle_with_new_allocator_(handle, alloc_b);
        }
    }
};

// Test basic allocation and deallocation
TEST_F(OffsetAllocatorTest, BasicAllocation) {
    constexpr uint32 ALLOCATOR_SIZE = 1024 * 1024 * 1024;  // 1GB
    constexpr uint32 MAX_ALLOCS = 1000;
    auto allocator = AllocatorWrapper::create(0, ALLOCATOR_SIZE, MAX_ALLOCS);

    // Allocate handle
    auto handle = allocator->allocate(ALLOCATOR_SIZE);
    ASSERT_TRUE(handle.has_value());
    EXPECT_TRUE(handle->is_valid());
    EXPECT_NE(handle->address(), OffsetAllocation::NO_SPACE);
    EXPECT_EQ(handle->size(), ALLOCATOR_SIZE);

    // Try allocate new handle
    auto handle2 = allocator->allocate(ALLOCATOR_SIZE);
    ASSERT_FALSE(handle2.has_value());

    // Release handle
    handle.reset();

    // Try allocate again
    handle2 = allocator->allocate(ALLOCATOR_SIZE);
    ASSERT_TRUE(handle2.has_value());
    EXPECT_TRUE(handle2->is_valid());
    EXPECT_NE(handle2->address(), OffsetAllocation::NO_SPACE);
}

// Test allocation failure when out of space
TEST_F(OffsetAllocatorTest, AllocationFailure) {
    constexpr uint32 ALLOCATOR_SIZE = 1024 * 1024 * 1024;  // 1GB
    constexpr uint32 MAX_ALLOCS = 1000;
    auto allocator = AllocatorWrapper::create(0, ALLOCATOR_SIZE, MAX_ALLOCS);

    // Try to allocate more than available space
    auto handle =
        allocator->allocate(2 * ALLOCATOR_SIZE);  // 2GB > 1GB available
    EXPECT_FALSE(handle.has_value());
}

TEST_F(OffsetAllocatorTest, FreeReturnsMergedRegionSize) {
    constexpr uint32 ALLOCATOR_SIZE = 1024;
    constexpr uint32 MAX_ALLOCS = 8;
    constexpr uint32 BLOCK_SIZE = 128;
    BinAllocator allocator(ALLOCATOR_SIZE, MAX_ALLOCS, MAX_ALLOCS);

    const auto first = allocator.allocate(BLOCK_SIZE);
    const auto second = allocator.allocate(BLOCK_SIZE);
    const auto third = allocator.allocate(BLOCK_SIZE);
    ASSERT_FALSE(first.is_no_space());
    ASSERT_FALSE(second.is_no_space());
    ASSERT_FALSE(third.is_no_space());

    EXPECT_EQ(allocator.free(first), BLOCK_SIZE);
    EXPECT_EQ(allocator.free(third), ALLOCATOR_SIZE - 2 * BLOCK_SIZE);
    EXPECT_EQ(allocator.free(second), ALLOCATOR_SIZE);
}

TEST_F(OffsetAllocatorTest, FreeReturnsZeroWhenMetadataCapacityIsExhausted) {
    constexpr uint32 ALLOCATOR_SIZE = 384;
    constexpr uint32 MAX_ALLOCS = 3;
    constexpr uint32 BLOCK_SIZE = 128;
    BinAllocator allocator(ALLOCATOR_SIZE, MAX_ALLOCS, MAX_ALLOCS);

    const auto first = allocator.allocate(BLOCK_SIZE);
    const auto second = allocator.allocate(BLOCK_SIZE);
    ASSERT_FALSE(first.is_no_space());
    ASSERT_FALSE(second.is_no_space());

    EXPECT_EQ(allocator.free(first), 0);
    EXPECT_EQ(allocator.storage_report().largest_free_region, 0);
}

TEST_F(OffsetAllocatorTest,
       LargestFreeRegionHintTightensOnFailureAndRaisesOnFree) {
    constexpr uint32 ALLOCATOR_SIZE = 1024 * 1024;
    constexpr uint32 MAX_ALLOCS = 1000;
    auto allocator =
        OffsetAllocator::create(0, ALLOCATOR_SIZE, MAX_ALLOCS, MAX_ALLOCS);

    const uint64_t initial_largest = allocator->get_largest_free_region();
    EXPECT_EQ(initial_largest, allocator->storage_report().largest_free_region);

    auto handle = allocator->allocate(ALLOCATOR_SIZE / 2);
    ASSERT_TRUE(handle.has_value());
    const uint64_t actual_largest =
        allocator->storage_report().largest_free_region;
    ASSERT_LT(actual_largest, initial_largest);

    // A successful allocation can leave the hint conservatively high so the
    // success path does not need to publish a new atomic value.
    EXPECT_EQ(allocator->get_largest_free_region(), initial_largest);

    // The first request that passes the hint but fails in the allocator
    // tightens it for subsequent requests.
    EXPECT_FALSE(allocator->allocate(actual_largest + 1).has_value());
    EXPECT_EQ(allocator->get_largest_free_region(), actual_largest);

    handle.reset();
    EXPECT_EQ(allocator->get_largest_free_region(),
              allocator->storage_report().largest_free_region);
    EXPECT_EQ(allocator->get_largest_free_region(), ALLOCATOR_SIZE);
}

TEST_F(OffsetAllocatorTest, HintMaintenanceActivatesOnlyAfterFailure) {
    constexpr uint32 ALLOCATOR_SIZE = 1024 * 1024;
    constexpr uint32 MAX_ALLOCS = 1000;
    auto allocator =
        OffsetAllocator::create(0, ALLOCATOR_SIZE, MAX_ALLOCS, MAX_ALLOCS);

    EXPECT_FALSE(is_largest_free_region_hint_tightened_(allocator));
    auto handle = allocator->allocate(ALLOCATOR_SIZE / 2);
    ASSERT_TRUE(handle.has_value());
    EXPECT_FALSE(is_largest_free_region_hint_tightened_(allocator));

    const uint64_t actual_largest =
        allocator->storage_report().largest_free_region;
    ASSERT_FALSE(allocator->allocate(actual_largest + 1).has_value());
    EXPECT_TRUE(is_largest_free_region_hint_tightened_(allocator));

    handle.reset();
    EXPECT_FALSE(is_largest_free_region_hint_tightened_(allocator));
    EXPECT_EQ(allocator->get_largest_free_region(), ALLOCATOR_SIZE);
}

TEST_F(OffsetAllocatorTest,
       HintMaintenanceUsesScaledAllocatorCapacityWhenFullyFreed) {
    const uint64_t internal_capacity = bin_sizes[NUM_BINS - 1];
    const uint64_t allocator_size = 2 * internal_capacity + 1;
    constexpr uint32 MAX_ALLOCS = 1000;
    auto allocator =
        OffsetAllocator::create(0, allocator_size, MAX_ALLOCS, MAX_ALLOCS);

    const uint64_t maximum_free_region = allocator->get_largest_free_region();
    ASSERT_LT(maximum_free_region, allocator_size);
    auto handle = allocator->allocate(maximum_free_region / 2);
    ASSERT_TRUE(handle.has_value());

    const uint64_t actual_largest =
        allocator->storage_report().largest_free_region;
    ASSERT_FALSE(allocator->allocate(actual_largest + 1).has_value());
    ASSERT_TRUE(is_largest_free_region_hint_tightened_(allocator));

    handle.reset();
    EXPECT_FALSE(is_largest_free_region_hint_tightened_(allocator));
    EXPECT_EQ(allocator->get_largest_free_region(), maximum_free_region);
}

TEST_F(OffsetAllocatorTest, ImpossibleAllocationDoesNotAcquireMutex) {
    constexpr uint32 ALLOCATOR_SIZE = 1024 * 1024;
    constexpr uint32 MAX_ALLOCS = 1000;
    auto allocator =
        OffsetAllocator::create(0, ALLOCATOR_SIZE, MAX_ALLOCS, MAX_ALLOCS);
    auto full_handle = allocator->allocate(ALLOCATOR_SIZE);
    ASSERT_TRUE(full_handle.has_value());

    // The first failed request observes the exact allocator state and tightens
    // the conservative hint.
    ASSERT_FALSE(allocator->allocate(1).has_value());
    ASSERT_EQ(allocator->get_largest_free_region(), 0);

    lock_allocator_(allocator);
    std::promise<void> started;
    auto started_future = started.get_future();
    auto result = std::async(std::launch::async, [&] {
        started.set_value();
        return allocator->allocate(1);
    });
    started_future.wait();
    const auto status = result.wait_for(std::chrono::seconds(1));
    unlock_allocator_(allocator);

    EXPECT_EQ(status, std::future_status::ready);
    EXPECT_FALSE(result.get().has_value());
}

TEST_F(OffsetAllocatorTest, FastFailMatchesAllocatorAcrossBinBoundaries) {
    constexpr uint32 MAX_ALLOCS = 8;
    for (uint32 i = 16; i + 1 < NUM_BINS; ++i) {
        const uint64_t capacity = static_cast<uint64_t>(bin_sizes[i + 1]) - 1;
        const uint64_t request_size = static_cast<uint64_t>(bin_sizes[i]) + 1;
        auto allocator =
            OffsetAllocator::create(0, capacity, MAX_ALLOCS, MAX_ALLOCS);

        ASSERT_EQ(allocator->get_largest_free_region(), bin_sizes[i])
            << "bin index=" << i;
        ASSERT_FALSE(can_allocate_without_fast_fail_(allocator, request_size))
            << "bin index=" << i;
        EXPECT_FALSE(allocator->allocate(request_size).has_value())
            << "bin index=" << i;
    }
}

TEST_F(OffsetAllocatorTest, FastFailMatchesAllocatorWithMultipliers) {
    constexpr uint32 MAX_ALLOCS = 8;
    constexpr uint32 PREVIOUS_BIN_INDEX = NUM_BINS - 2;
    const uint64_t INTERNAL_CAPACITY =
        static_cast<uint64_t>(bin_sizes[NUM_BINS - 1]) - 1;

    for (uint64_t multiplier_bits = 1; multiplier_bits <= 4;
         ++multiplier_bits) {
        const uint64_t capacity = INTERNAL_CAPACITY << multiplier_bits;
        auto allocator =
            OffsetAllocator::create(0, capacity, MAX_ALLOCS, MAX_ALLOCS);
        const uint64_t largest_free_region =
            static_cast<uint64_t>(bin_sizes[PREVIOUS_BIN_INDEX])
            << multiplier_bits;
        const uint64_t request_size = largest_free_region + 1;

        ASSERT_EQ(get_multiplier_bits_(allocator), multiplier_bits);
        ASSERT_EQ(allocator->get_largest_free_region(), largest_free_region);
        ASSERT_FALSE(can_allocate_without_fast_fail_(allocator, request_size));
        EXPECT_FALSE(allocator->allocate(request_size).has_value());
    }
}

TEST_F(OffsetAllocatorTest, HandleDoesNotKeepAllocatorAlive) {
    auto allocator = OffsetAllocator::create(0, 128, 4, 4);
    auto handle = allocator->allocate(64);
    ASSERT_TRUE(handle.has_value());
    ASSERT_TRUE(handle->is_valid());

    std::weak_ptr<OffsetAllocator> owner = allocator;
    allocator.reset();
    EXPECT_TRUE(owner.expired());
    EXPECT_FALSE(handle->is_valid());
    handle.reset();
}

TEST_F(OffsetAllocatorTest, MoveAssignmentReturnsEachAllocationOnce) {
    auto first = OffsetAllocator::create(0, 128, 4, 4);
    auto second = OffsetAllocator::create(4096, 128, 4, 4);
    auto dst = first->allocate(17);
    auto src = second->allocate(31);
    ASSERT_TRUE(dst.has_value());
    ASSERT_TRUE(src.has_value());
    ASSERT_FALSE(first->allocate(128).has_value());

    *dst = std::move(*src);
    EXPECT_FALSE(src->is_valid());
    src.reset();
    EXPECT_EQ(first->get_metrics().allocated_size, 0);
    EXPECT_EQ(first->get_metrics().allocated_num, 0);
    EXPECT_TRUE(first->allocate(128).has_value());
    EXPECT_EQ(dst->address(), 4096);
    EXPECT_EQ(dst->size(), 31);
    EXPECT_EQ(second->get_metrics().allocated_size, 31);
    EXPECT_EQ(second->get_metrics().allocated_num, 1);

    dst.reset();
    EXPECT_EQ(second->get_metrics().allocated_size, 0);
    EXPECT_EQ(second->get_metrics().allocated_num, 0);
    EXPECT_TRUE(second->allocate(128).has_value());
}

TEST_F(OffsetAllocatorTest, FragmentedFailurePreservesBalanceAndAllowsReuse) {
    auto allocator = OffsetAllocator::create(0, 192, 4, 4);
    auto left = allocator->allocate(64);
    auto middle = allocator->allocate(64);
    ASSERT_TRUE(left.has_value());
    ASSERT_TRUE(middle.has_value());
    left.reset();

    const auto before = allocator->get_metrics();
    ASSERT_EQ(before.total_free_space, 128);
    ASSERT_EQ(before.largest_free_region, 64);
    EXPECT_FALSE(allocator->allocate(128).has_value());
    EXPECT_EQ(allocator->get_largest_free_region(), 64);
    EXPECT_FALSE(allocator->allocate(65).has_value());
    const auto after = allocator->get_metrics();
    EXPECT_EQ(after.allocated_size, before.allocated_size);
    EXPECT_EQ(after.allocated_num, before.allocated_num);
    EXPECT_EQ(after.total_free_space, before.total_free_space);
    EXPECT_EQ(after.largest_free_region, before.largest_free_region);

    auto exact = allocator->allocate(64);
    ASSERT_TRUE(exact.has_value());
    exact.reset();
    middle.reset();
    EXPECT_EQ(allocator->storage_report().largest_free_region, 192);
    EXPECT_TRUE(allocator->allocate(192).has_value());
}

TEST_F(OffsetAllocatorTest, ReleasingMetadataExposesLargerFreeTail) {
    auto allocator = OffsetAllocator::create(0, 1024, 1, 4);
    auto first = allocator->allocate(64);
    auto second = allocator->allocate(64);
    auto third = allocator->allocate(64);
    ASSERT_TRUE(first.has_value());
    ASSERT_TRUE(second.has_value());
    ASSERT_TRUE(third.has_value());
    ASSERT_FALSE(allocator->allocate(1).has_value());

    // The isolated first block still occupies a metadata slot.
    first.reset();
    EXPECT_EQ(allocator->get_largest_free_region(), 0);
    EXPECT_EQ(allocator->get_metrics().allocated_size, 128);
    EXPECT_EQ(allocator->get_metrics().allocated_num, 2);

    // Merging the first two blocks unlocks the independent 832-byte tail.
    second.reset();
    ASSERT_EQ(allocator->storage_report().largest_free_region, 832);
    EXPECT_EQ(allocator->get_largest_free_region(), 832);
    auto tail = allocator->allocate(832);
    ASSERT_TRUE(tail.has_value());
    EXPECT_EQ(tail->address(), 192);
    tail.reset();
    third.reset();
    EXPECT_TRUE(allocator->allocate(1024).has_value());
}

TEST_F(OffsetAllocatorTest, ConcurrentFillFailureAndReuse) {
    constexpr size_t WORKER_COUNT = 4;
    constexpr size_t TEST_BLOCK_SIZE = 64;
    constexpr size_t BUFFER_CAPACITY = WORKER_COUNT * TEST_BLOCK_SIZE;
    auto allocator = OffsetAllocator::create(0, BUFFER_CAPACITY, 8, 8);
    std::barrier phase(WORKER_COUNT);
    std::array<uint64_t, WORKER_COUNT> addresses{};
    std::vector<std::jthread> threads;
    for (size_t i = 0; i < WORKER_COUNT; ++i) {
        threads.emplace_back([&, i] {
            for (int round = 0; round < 32; ++round) {
                auto handle = allocator->allocate(TEST_BLOCK_SIZE);
                EXPECT_TRUE(handle.has_value());
                addresses[i] = handle ? handle->address() : BUFFER_CAPACITY;
                phase.arrive_and_wait();
                for (size_t j = 0; j < i; ++j) {
                    EXPECT_NE(addresses[i], addresses[j]);
                }
                EXPECT_FALSE(allocator->allocate(1).has_value());
                phase.arrive_and_wait();
                handle.reset();
                phase.arrive_and_wait();
            }
        });
    }
    for (auto& thread : threads) {
        thread.join();
    }
    const auto metrics = allocator->get_metrics();
    EXPECT_EQ(metrics.allocated_size, 0);
    EXPECT_EQ(metrics.allocated_num, 0);
    EXPECT_EQ(metrics.total_free_space, BUFFER_CAPACITY);
    EXPECT_EQ(metrics.largest_free_region, BUFFER_CAPACITY);
    EXPECT_TRUE(allocator->allocate(BUFFER_CAPACITY).has_value());
}

// Test multiple allocations
TEST_F(OffsetAllocatorTest, MultipleAllocations) {
    constexpr uint32 ALLOCATOR_SIZE = 1024 * 1024 * 1024;  // 1GB
    constexpr uint32 MAX_ALLOCS = 1000;
    auto allocator = AllocatorWrapper::create(0, ALLOCATOR_SIZE, MAX_ALLOCS);

    std::vector<AllocationHandleWrapper> handles;

    for (int i = 0; i < 10; ++i) {
        auto handle = allocator->allocate(1000);
        ASSERT_TRUE(handle.has_value());
        handles.push_back(std::move(*handle));
    }

    // All handles should be valid and have different offsets
    for (size_t i = 0; i < handles.size(); ++i) {
        EXPECT_TRUE(handles[i].is_valid());
        EXPECT_EQ(handles[i].size(), 1000);
        for (size_t j = i + 1; j < handles.size(); ++j) {
            EXPECT_NE(handles[i].address(), handles[j].address());
        }
    }
}

// Test allocations with different sizes don't overlap
TEST_F(OffsetAllocatorTest, DifferentSizesNoOverlap) {
    constexpr uint32 ALLOCATOR_SIZE = 1024 * 1024 * 1024;  // 1GB
    constexpr uint32 MAX_ALLOCS = 1000;
    auto allocator = AllocatorWrapper::create(0, ALLOCATOR_SIZE, MAX_ALLOCS);

    std::vector<AllocationHandleWrapper> handles;
    std::vector<uint32> sizes = {100, 500, 1000, 2000, 50, 1500, 800, 300};

    for (uint32 size : sizes) {
        auto handle = allocator->allocate(size);
        ASSERT_TRUE(handle.has_value()) << "Failed to allocate size: " << size;
        EXPECT_EQ(handle->size(), size);
        handles.push_back(std::move(*handle));
    }

    // Verify all handles are valid
    for (const auto& handle : handles) {
        EXPECT_TRUE(handle.is_valid());
    }
}

// Test storage reports
TEST_F(OffsetAllocatorTest, StorageReports) {
    constexpr uint32 ALLOCATOR_SIZE = 1024 * 1024 * 1024;  // 1GB
    constexpr uint32 MAX_ALLOCS = 1000;
    auto allocator = AllocatorWrapper::create(0, ALLOCATOR_SIZE, MAX_ALLOCS);

    OffsetAllocStorageReport report = allocator->storage_report();
    EXPECT_GT(report.total_free_space, 0);
    EXPECT_GT(report.largest_free_region, 0);

    // Allocate some space
    auto handle = allocator->allocate(1000);
    ASSERT_TRUE(handle.has_value());

    OffsetAllocStorageReport new_report = allocator->storage_report();
    EXPECT_LT(new_report.total_free_space, report.total_free_space);
}

// Test continuous allocation and deallocation with random sizes
TEST_F(OffsetAllocatorTest, ContinuousRandomAllocationDeallocation) {
    constexpr uint32 ALLOCATOR_SIZE = 1024 * 1024 * 1024;  // 1GB
    constexpr uint32 MAX_ALLOCS = 1000;
    auto allocator = AllocatorWrapper::create(0, ALLOCATOR_SIZE, MAX_ALLOCS);

    std::random_device rd;
    std::mt19937 gen(rd());
    std::uniform_int_distribution<uint32> size_dist(1,
                                                    1024 * 64);  // 1B to 64KB

    const int max_iterations = 20000;

    // Allocate and deallocate random sizes
    for (int i = 0; i < max_iterations; ++i) {
        uint32_t size = size_dist(gen);
        auto handle = allocator->allocate(size);
        EXPECT_TRUE(handle.has_value()) << "Failed to allocate size: " << size;
        // It will free automatically when handle goes out of scope
    }

    auto full_space_handle = allocator->allocate(ALLOCATOR_SIZE);
    ASSERT_TRUE(full_space_handle.has_value());
    EXPECT_EQ(full_space_handle->size(), ALLOCATOR_SIZE);
}

// Full size allocation is only possible when the buffer size is exactly the
// same as one of the bin sizes.
TEST_F(OffsetAllocatorTest, FullSizeAllocation) {
    for (uint32 size : bin_sizes) {
        if (size == 0) continue;  // Skip 0 size
        constexpr uint32 MAX_ALLOCS = 1000;
        auto allocator = AllocatorWrapper::create(0, size, MAX_ALLOCS);

        auto handle = allocator->allocate(size);
        ASSERT_TRUE(handle.has_value());
    }
}

TEST_F(OffsetAllocatorTest, RepeatedLargeSizeAllocation) {
    for (size_t i = 0; i < NUM_BINS; ++i) {
        uint32_t bin_size = bin_sizes[i];
        if (bin_size < 1024) continue;  // Skip small sizes
        constexpr uint32_t MAX_ALLOCS = 1000;
        auto allocator = AllocatorWrapper::create(0, bin_size + 10, MAX_ALLOCS);
        EXPECT_EQ(allocator->storage_report().total_free_space, bin_size + 10);

        for (uint32_t j = 0; j < 10; j++) {
            auto handle = allocator->allocate(bin_size - (10 - j));
            ASSERT_TRUE(handle.has_value());
        }
    }
}

// Can only allocate MAX_ALLOCS - 1 times.
TEST_F(OffsetAllocatorTest, MaxNumAllocations) {
    constexpr uint32 ALLOCATOR_SIZE = 1024 * 1024 * 1024;
    constexpr uint32 MAX_ALLOCS = 1000;
    auto allocator = AllocatorWrapper::create(0, ALLOCATOR_SIZE, MAX_ALLOCS);

    std::vector<AllocationHandleWrapper> handles;
    for (uint32 i = 0; i < MAX_ALLOCS - 1; ++i) {
        auto handle = allocator->allocate(1024);
        ASSERT_TRUE(handle.has_value())
            << "Failed to allocate size: " << 1024 << " at iteration: " << i;
        handles.push_back(std::move(*handle));
    }

    auto handle = allocator->allocate(1024);
    ASSERT_FALSE(handle.has_value());
}

TEST_F(OffsetAllocatorTest, FullAllocationAfterRandomAllocationAndFree) {
    const uint32 ALLOCATOR_SIZE = bin_sizes[NUM_BINS - 1];
    constexpr uint32 MAX_ALLOCS = 1000;
    auto allocator = AllocatorWrapper::create(0, ALLOCATOR_SIZE, MAX_ALLOCS);

    std::random_device rd;
    std::mt19937 gen(rd());
    std::uniform_int_distribution<uint32> size_dist(1, ALLOCATOR_SIZE / 1000);

    std::vector<AllocationHandleWrapper> handles;
    for (uint32 i = 0; i < MAX_ALLOCS; ++i) {
        uint32 size = size_dist(gen);
        auto handle = allocator->allocate(size);
        if (handle.has_value()) {
            handles.push_back(std::move(*handle));
        }
    }

    handles.clear();
    auto handle = allocator->allocate(ALLOCATOR_SIZE);
    ASSERT_TRUE(handle.has_value());
}

// The original implementation will fail this test.
TEST_F(OffsetAllocatorTest, AllocationSameSizeAfterFree) {
    constexpr uint32 ALLOCATOR_SIZE = 2048;
    constexpr uint32 MAX_ALLOCS = 1000;
    auto allocator = AllocatorWrapper::create(0, ALLOCATOR_SIZE, MAX_ALLOCS);

    auto handle = allocator->allocate(1023);
    ASSERT_TRUE(handle.has_value());

    auto handle2 = allocator->allocate(16);
    ASSERT_TRUE(handle2.has_value());

    handle.reset();
    handle = allocator->allocate(1023);
    ASSERT_TRUE(handle.has_value());
}

// The original implementation will fail this test.
TEST_F(OffsetAllocatorTest, RandomRepeatAllocationSameSizeAfterFree) {
    const uint32 ALLOCATOR_SIZE = bin_sizes[NUM_BINS - 1];
    constexpr uint32 MAX_ALLOCS = 10000;
    auto allocator = AllocatorWrapper::create(0, ALLOCATOR_SIZE, MAX_ALLOCS);

    std::random_device rd;
    std::mt19937 gen(rd());
    std::uniform_int_distribution<uint32> size_dist(1, ALLOCATOR_SIZE / 100);

    std::vector<AllocationHandleWrapper> handles;
    std::vector<uint32> alloc_sizes;
    for (int i = 0; i < 2000; ++i) {
        uint32 size = size_dist(gen);
        auto handle = allocator->allocate(size);
        if (handle.has_value()) {
            handles.push_back(std::move(*handle));
            alloc_sizes.push_back(size);
        }

        std::uniform_int_distribution<uint32> index_dist(0, handles.size() - 1);
        uint32 index = index_dist(gen);
        std::swap(handles[index], handles.back());
        std::swap(alloc_sizes[index], alloc_sizes.back());
        uint32 test_size = alloc_sizes.back();
        handles.pop_back();
        alloc_sizes.pop_back();

        auto handle2 = allocator->allocate(test_size);
        ASSERT_TRUE(handle2.has_value());
        handles.push_back(std::move(*handle2));
        alloc_sizes.push_back(test_size);
    }
}

// Test when the size multiplier is more than one.
TEST_F(OffsetAllocatorTest, BasicLargeAllocatorSize) {
    // The size multiplier is larger than 1 when the allocator size is larger
    // than MAX_BIN_SIZE.
    constexpr size_t MIN_BUFFER_SIZE = (1ull << 30);
    constexpr size_t MAX_BUFFER_SIZE = (1ull << 40);
    constexpr uint32 MAX_ALLOCS = 10000;

    for (size_t buffer_size = MIN_BUFFER_SIZE; buffer_size <= MAX_BUFFER_SIZE;
         buffer_size *= 2) {
        auto allocator = AllocatorWrapper::create(0, buffer_size, MAX_ALLOCS);
        size_t max_alloc_size = allocator->storage_report().largest_free_region;
        // The largest free region equals buffer size only in this specific
        // buffer size.
        ASSERT_EQ(max_alloc_size, buffer_size);

        auto handle = allocator->allocate(1);
        ASSERT_TRUE(handle.has_value());
        handle.reset();

        handle = allocator->allocate(max_alloc_size - 1);
        ASSERT_TRUE(handle.has_value());
        handle.reset();

        handle = allocator->allocate(max_alloc_size);
        ASSERT_TRUE(handle.has_value());
        EXPECT_EQ(handle->size(), max_alloc_size);
    }
}

// Test when the size multiplier is more than one.
TEST_F(OffsetAllocatorTest, PowerOfTwoLargeAllocatorSize) {
    // The size multiplier is larger than 1 when the allocator size is larger
    // than MAX_BIN_SIZE.
    constexpr size_t MIN_BUFFER_SIZE = (1ull << 30);
    constexpr size_t MAX_BUFFER_SIZE = (1ull << 40);
    constexpr uint32 MAX_ALLOCS = 10000;
    std::random_device rd;
    std::mt19937 gen(rd());
    for (size_t buffer_size = MIN_BUFFER_SIZE; buffer_size <= MAX_BUFFER_SIZE;
         buffer_size *= 2) {
        auto allocator = AllocatorWrapper::create(0, buffer_size, MAX_ALLOCS);
        size_t max_alloc_size = buffer_size / 100;

        std::vector<AllocationHandleWrapper> handles;
        std::vector<size_t> alloc_sizes;
        std::uniform_int_distribution<size_t> size_dist(1, max_alloc_size);
        for (int i = 0; i < 200; ++i) {
            size_t size = size_dist(gen);
            auto handle = allocator->allocate(size);
            if (handle.has_value()) {
                handles.push_back(std::move(*handle));
                alloc_sizes.push_back(size);
            }

            std::uniform_int_distribution<uint32> index_dist(
                0, handles.size() - 1);
            uint32 index = index_dist(gen);
            std::swap(handles[index], handles.back());
            std::swap(alloc_sizes[index], alloc_sizes.back());
            uint32 test_size = alloc_sizes.back();
            handles.pop_back();
            alloc_sizes.pop_back();

            auto handle2 = allocator->allocate(test_size);
            ASSERT_TRUE(handle2.has_value());
            handles.push_back(std::move(*handle2));
            alloc_sizes.push_back(test_size);
        }
    }
}

// Test when the size multiplier is more than one.
TEST_F(OffsetAllocatorTest, MaxAllocSizeWithLargeAllocatorSize) {
    // The size multiplier is larger than 1 when the allocator size is larger
    // than MAX_BIN_SIZE.
    constexpr size_t MIN_BUFFER_SIZE = (1ull << 31) + 1;
    constexpr size_t MAX_BUFFER_SIZE = (1ull << 40);
    constexpr uint32 MAX_ALLOCS = 10000;
    std::random_device rd;
    std::mt19937 gen(rd());
    std::uniform_int_distribution<size_t> buffer_size_dist(MIN_BUFFER_SIZE,
                                                           MAX_BUFFER_SIZE);
    for (int i = 0; i < 100; i++) {
        size_t buffer_size = buffer_size_dist(gen);
        auto allocator = AllocatorWrapper::create(0, buffer_size, MAX_ALLOCS);
        size_t max_alloc_size = allocator->storage_report().largest_free_region;
        ASSERT_GT(max_alloc_size, buffer_size / 2);

        auto handle = allocator->allocate(max_alloc_size);
        ASSERT_TRUE(handle.has_value());
    }
}

// Test when the size multiplier is more than one.
TEST_F(OffsetAllocatorTest, RandomSmallAllocWithLargeAllocatorSize) {
    // The size multiplier is larger than 1 when the allocator size is larger
    // than MAX_BIN_SIZE.
    constexpr size_t MIN_BUFFER_SIZE = (1ull << 31) + 1;
    constexpr size_t MAX_BUFFER_SIZE = (1ull << 40);
    constexpr uint32 MAX_ALLOCS = 10000;
    std::random_device rd;
    std::mt19937 gen(rd());
    std::uniform_int_distribution<size_t> buffer_size_dist(MIN_BUFFER_SIZE,
                                                           MAX_BUFFER_SIZE);
    for (int i = 0; i < 100; i++) {
        size_t buffer_size = buffer_size_dist(gen);
        auto allocator = AllocatorWrapper::create(0, buffer_size, MAX_ALLOCS);
        size_t max_alloc_size = buffer_size / 100;

        std::vector<AllocationHandleWrapper> handles;
        std::vector<size_t> alloc_sizes;
        std::uniform_int_distribution<size_t> size_dist(1, max_alloc_size);
        for (int j = 0; j < 200; ++j) {
            size_t size = size_dist(gen);
            auto handle = allocator->allocate(size);
            if (handle.has_value()) {
                handles.push_back(std::move(*handle));
                alloc_sizes.push_back(size);
            }

            std::uniform_int_distribution<uint32> index_dist(
                0, handles.size() - 1);
            uint32 index = index_dist(gen);
            std::swap(handles[index], handles.back());
            std::swap(alloc_sizes[index], alloc_sizes.back());
            uint32 test_size = alloc_sizes.back();
            handles.pop_back();
            alloc_sizes.pop_back();

            auto handle2 = allocator->allocate(test_size);
            ASSERT_TRUE(handle2.has_value());
            handles.push_back(std::move(*handle2));
            alloc_sizes.push_back(test_size);
        }
    }
}

// ========== EDGE CASE TESTS, Generated by AI ==========

// Test zero size allocation - should fail
TEST_F(OffsetAllocatorTest, ZeroSizeAllocation) {
    constexpr uint32 ALLOCATOR_SIZE = 1024 * 1024;  // 1MB
    constexpr uint32 MAX_ALLOCS = 1000;
    auto allocator = AllocatorWrapper::create(0, ALLOCATOR_SIZE, MAX_ALLOCS);

    auto handle = allocator->allocate(0);
    EXPECT_FALSE(handle.has_value()) << "Zero size allocation should fail";
}

// Test allocation size of 1 byte (minimum valid size)
TEST_F(OffsetAllocatorTest, OneByteAllocation) {
    constexpr uint32 ALLOCATOR_SIZE = 1024 * 1024;  // 1MB
    constexpr uint32 MAX_ALLOCS = 1000;
    auto allocator = AllocatorWrapper::create(0, ALLOCATOR_SIZE, MAX_ALLOCS);

    auto handle = allocator->allocate(1);
    ASSERT_TRUE(handle.has_value());
    EXPECT_TRUE(handle->is_valid());
    EXPECT_EQ(handle->size(), 1);
    EXPECT_NE(handle->address(), OffsetAllocation::NO_SPACE);
}

// Test allocation at exact allocator capacity
TEST_F(OffsetAllocatorTest, ExactCapacityAllocation) {
    constexpr uint32 ALLOCATOR_SIZE = 1024 * 1024;  // 1MB
    constexpr uint32 MAX_ALLOCS = 1000;
    auto allocator = AllocatorWrapper::create(0, ALLOCATOR_SIZE, MAX_ALLOCS);

    auto handle = allocator->allocate(ALLOCATOR_SIZE);
    ASSERT_TRUE(handle.has_value());
    EXPECT_EQ(handle->size(), ALLOCATOR_SIZE);
    EXPECT_EQ(handle->address(), 0);  // Should start at base address

    // Verify no more space available
    auto handle2 = allocator->allocate(1);
    EXPECT_FALSE(handle2.has_value());
}

// Test allocation slightly larger than capacity
TEST_F(OffsetAllocatorTest, OversizeAllocation) {
    constexpr uint32 ALLOCATOR_SIZE = 1024 * 1024;  // 1MB
    constexpr uint32 MAX_ALLOCS = 1000;
    auto allocator = AllocatorWrapper::create(0, ALLOCATOR_SIZE, MAX_ALLOCS);

    auto handle = allocator->allocate(ALLOCATOR_SIZE + 1);
    EXPECT_FALSE(handle.has_value())
        << "Allocation larger than capacity should fail";
}

// Test allocation with size just below bin size
TEST_F(OffsetAllocatorTest, JustBelowBinSizeAllocation) {
    constexpr uint32 ALLOCATOR_SIZE = 2048;
    constexpr uint32 MAX_ALLOCS = 1000;
    auto allocator = AllocatorWrapper::create(0, ALLOCATOR_SIZE, MAX_ALLOCS);

    // Allocate size just below a bin size
    auto handle = allocator->allocate(1023);
    ASSERT_TRUE(handle.has_value());
    EXPECT_EQ(handle->size(), 1023);

    // Should still be able to allocate the remainder
    auto handle2 = allocator->allocate(1024);
    ASSERT_TRUE(handle2.has_value());
    EXPECT_EQ(handle2->size(), 1024);
}

// Test maximum allocation count edge case
TEST_F(OffsetAllocatorTest, MaxAllocationCountEdgeCase) {
    constexpr uint32 ALLOCATOR_SIZE = 1024 * 1024;  // 1MB
    constexpr uint32 MAX_ALLOCS = 10;
    auto allocator = AllocatorWrapper::create(0, ALLOCATOR_SIZE, MAX_ALLOCS);

    std::vector<AllocationHandleWrapper> handles;

    // Allocate up to the limit
    for (uint32 i = 0; i < MAX_ALLOCS - 1; ++i) {
        auto handle = allocator->allocate(1024);
        ASSERT_TRUE(handle.has_value()) << "Failed at iteration " << i;
        handles.push_back(std::move(*handle));
    }

    // Try one more allocation - should fail
    auto handle = allocator->allocate(1024);
    EXPECT_FALSE(handle.has_value()) << "Should fail at max allocation count";

    // Free one allocation
    handles.pop_back();

    // Should be able to allocate again
    handle = allocator->allocate(1024);
    EXPECT_TRUE(handle.has_value());
}

// Test very small allocator size
TEST_F(OffsetAllocatorTest, VerySmallAllocatorSize) {
    constexpr uint32 ALLOCATOR_SIZE = 16;  // Very small
    constexpr uint32 MAX_ALLOCS = 1000;
    auto allocator = AllocatorWrapper::create(0, ALLOCATOR_SIZE, MAX_ALLOCS);

    auto handle = allocator->allocate(16);
    ASSERT_TRUE(handle.has_value());
    EXPECT_EQ(handle->size(), 16);

    // Should not be able to allocate more
    auto handle2 = allocator->allocate(1);
    EXPECT_FALSE(handle2.has_value());
}

// Test allocation with size equal to allocator size minus 1
TEST_F(OffsetAllocatorTest, AllocatorSizeMinusOne) {
    constexpr uint32 ALLOCATOR_SIZE = 1024;
    constexpr uint32 MAX_ALLOCS = 1000;
    auto allocator = AllocatorWrapper::create(0, ALLOCATOR_SIZE, MAX_ALLOCS);

    auto handle = allocator->allocate(ALLOCATOR_SIZE - 1);
    ASSERT_TRUE(handle.has_value());
    EXPECT_EQ(handle->size(), ALLOCATOR_SIZE - 1);
}

// Test allocation with size that is a power of 2
TEST_F(OffsetAllocatorTest, PowerOfTwoAllocation) {
    constexpr uint32 ALLOCATOR_SIZE = 2048;
    constexpr uint32 MAX_ALLOCS = 1000;
    auto allocator = AllocatorWrapper::create(0, ALLOCATOR_SIZE, MAX_ALLOCS);

    // Test various power of 2 sizes
    std::vector<uint32> power_of_two_sizes = {1,  2,   4,   8,   16,  32,
                                              64, 128, 256, 512, 1024};

    for (uint32 size : power_of_two_sizes) {
        if (size <= ALLOCATOR_SIZE) {
            auto handle = allocator->allocate(size);
            ASSERT_TRUE(handle.has_value())
                << "Failed to allocate size: " << size;
            EXPECT_EQ(handle->size(), size);
            // Handle will be automatically freed when it goes out of scope
        }
    }
}

// ========== BIN SYSTEM TESTS, Generated by AI ==========

// Test bin size calculations and selection
TEST_F(OffsetAllocatorTest, BinSizeCalculation) {
    constexpr uint32 ALLOCATOR_SIZE = 1024 * 1024;  // 1MB
    constexpr uint32 MAX_ALLOCS = 1000;
    auto allocator = AllocatorWrapper::create(0, ALLOCATOR_SIZE, MAX_ALLOCS);

    // Test that allocations are placed in appropriate bins
    // small_float::UintToFloatRoundUp should determine the bin
    auto handle1 = allocator->allocate(100);
    ASSERT_TRUE(handle1.has_value());

    auto handle2 = allocator->allocate(200);
    ASSERT_TRUE(handle2.has_value());

    auto handle3 = allocator->allocate(500);
    ASSERT_TRUE(handle3.has_value());

    // All allocations should be valid and non-overlapping
    EXPECT_TRUE(handle1->is_valid());
    EXPECT_TRUE(handle2->is_valid());
    EXPECT_TRUE(handle3->is_valid());
}

// Test bin overflow scenarios
TEST_F(OffsetAllocatorTest, BinOverflowScenarios) {
    constexpr uint32 ALLOCATOR_SIZE = 1024 * 1024;  // 1MB
    constexpr uint32 MAX_ALLOCS = 1000;
    auto allocator = AllocatorWrapper::create(0, ALLOCATOR_SIZE, MAX_ALLOCS);

    // Fill up a specific bin size with many small allocations
    std::vector<AllocationHandleWrapper> handles;
    uint32 small_size = 64;  // Choose a small bin size

    // Allocate many small blocks to potentially overflow the bin
    for (int i = 0; i < 100; ++i) {
        auto handle = allocator->allocate(small_size);
        if (handle.has_value()) {
            handles.push_back(std::move(*handle));
        } else {
            break;  // Bin is full or out of memory
        }
    }

    // Verify all allocations are valid
    for (const auto& handle : handles) {
        EXPECT_TRUE(handle.is_valid());
        EXPECT_EQ(handle.size(), small_size);
    }
}

// Test bin merging behavior when adjacent blocks are freed
TEST_F(OffsetAllocatorTest, BinMergingBehavior) {
    constexpr uint32 ALLOCATOR_SIZE = 1024 * 1024;  // 1MB
    constexpr uint32 MAX_ALLOCS = 1000;
    auto allocator = AllocatorWrapper::create(0, ALLOCATOR_SIZE, MAX_ALLOCS);

    // Allocate three adjacent blocks
    auto handle1 = allocator->allocate(1024);
    auto handle2 = allocator->allocate(1024);
    auto handle3 = allocator->allocate(1024);

    ASSERT_TRUE(handle1.has_value());
    ASSERT_TRUE(handle2.has_value());
    ASSERT_TRUE(handle3.has_value());

    // Free the middle block first
    handle2 = std::nullopt;

    // Free the first block - should merge with the freed middle block
    handle1 = std::nullopt;

    // Free the third block - should merge with the large freed block
    handle3 = std::nullopt;

    // Now we should be able to allocate the entire space again
    auto large_handle = allocator->allocate(ALLOCATOR_SIZE);
    ASSERT_TRUE(large_handle.has_value());
    EXPECT_EQ(large_handle->size(), ALLOCATOR_SIZE);
}

// Test bin selection for edge case sizes
TEST_F(OffsetAllocatorTest, BinSelectionEdgeCases) {
    constexpr uint32 ALLOCATOR_SIZE = 1024 * 1024;  // 1MB
    constexpr uint32 MAX_ALLOCS = 1000;
    auto allocator = AllocatorWrapper::create(0, ALLOCATOR_SIZE, MAX_ALLOCS);

    // Test sizes that are just below and above bin boundaries
    std::vector<uint32> edge_sizes = {
        1,     // Minimum size
        2,     // Power of 2
        3,     // Just above power of 2
        7,     // Just below power of 2
        8,     // Power of 2
        15,    // Just below power of 2
        16,    // Power of 2
        31,    // Just below power of 2
        32,    // Power of 2
        63,    // Just below power of 2
        64,    // Power of 2
        127,   // Just below power of 2
        128,   // Power of 2
        255,   // Just below power of 2
        256,   // Power of 2
        511,   // Just below power of 2
        512,   // Power of 2
        1023,  // Just below power of 2
        1024,  // Power of 2
    };

    for (uint32 size : edge_sizes) {
        auto handle = allocator->allocate(size);
        ASSERT_TRUE(handle.has_value()) << "Failed to allocate size: " << size;
        EXPECT_EQ(handle->size(), size);
        // Handle will be automatically freed when it goes out of scope
    }
}

// Test bin system with very large allocations
TEST_F(OffsetAllocatorTest, BinSystemLargeAllocations) {
    constexpr uint32 ALLOCATOR_SIZE = 1024 * 1024 * 1024;  // 1GB
    constexpr uint32 MAX_ALLOCS = 1000;
    auto allocator = AllocatorWrapper::create(0, ALLOCATOR_SIZE, MAX_ALLOCS);

    // Test large allocations that should go into high-numbered bins
    std::vector<uint32> large_sizes = {
        1024 * 1024,        // 1MB
        2 * 1024 * 1024,    // 2MB
        4 * 1024 * 1024,    // 4MB
        8 * 1024 * 1024,    // 8MB
        16 * 1024 * 1024,   // 16MB
        32 * 1024 * 1024,   // 32MB
        64 * 1024 * 1024,   // 64MB
        128 * 1024 * 1024,  // 128MB
        256 * 1024 * 1024,  // 256MB
        512 * 1024 * 1024,  // 512MB
    };

    for (uint32 size : large_sizes) {
        if (size <= ALLOCATOR_SIZE) {
            auto handle = allocator->allocate(size);
            ASSERT_TRUE(handle.has_value())
                << "Failed to allocate size: " << size;
            EXPECT_EQ(handle->size(), size);
            // Handle will be automatically freed when it goes out of scope
        }
    }
}

// Test bin system with mixed allocation patterns
TEST_F(OffsetAllocatorTest, BinSystemMixedPatterns) {
    constexpr uint32 ALLOCATOR_SIZE = 1024 * 1024;  // 1MB
    constexpr uint32 MAX_ALLOCS = 1000;
    auto allocator = AllocatorWrapper::create(0, ALLOCATOR_SIZE, MAX_ALLOCS);

    std::vector<AllocationHandleWrapper> handles;

    // Mix of small, medium, and large allocations
    std::vector<uint32> mixed_sizes = {16, 64, 256, 1024, 4096, 16384, 65536};

    for (uint32 size : mixed_sizes) {
        auto handle = allocator->allocate(size);
        ASSERT_TRUE(handle.has_value()) << "Failed to allocate size: " << size;
        EXPECT_EQ(handle->size(), size);
        handles.push_back(std::move(*handle));
    }

    // Verify all allocations are valid
    for (const auto& handle : handles) {
        EXPECT_TRUE(handle.is_valid());
    }
}

// Test bin system with repeated allocation/deallocation cycles
TEST_F(OffsetAllocatorTest, BinSystemRepeatedCycles) {
    constexpr uint32 ALLOCATOR_SIZE = 1024 * 1024;  // 1MB
    constexpr uint32 MAX_ALLOCS = 1000;
    auto allocator = AllocatorWrapper::create(0, ALLOCATOR_SIZE, MAX_ALLOCS);

    std::vector<uint32> test_sizes = {64, 128, 256, 512, 1024, 2048, 4096};

    // Perform multiple allocation/deallocation cycles
    for (int cycle = 0; cycle < 10; ++cycle) {
        std::vector<AllocationHandleWrapper> cycle_handles;

        // Allocate blocks
        for (uint32 size : test_sizes) {
            auto handle = allocator->allocate(size);
            ASSERT_TRUE(handle.has_value())
                << "Failed to allocate size: " << size << " in cycle " << cycle;
            EXPECT_EQ(handle->size(), size);
            cycle_handles.push_back(std::move(*handle));
        }

        // Verify all allocations are valid
        for (const auto& handle : cycle_handles) {
            EXPECT_TRUE(handle.is_valid());
        }

        // All handles will be automatically freed when cycle_handles goes out
        // of scope
    }

    // After all cycles, should be able to allocate the full size again
    auto full_handle = allocator->allocate(ALLOCATOR_SIZE);
    ASSERT_TRUE(full_handle.has_value());
    EXPECT_EQ(full_handle->size(), ALLOCATOR_SIZE);
}

// Test bin system with allocation sizes that don't match bin boundaries
TEST_F(OffsetAllocatorTest, BinSystemNonAlignedSizes) {
    constexpr uint32 ALLOCATOR_SIZE = 1024 * 1024;  // 1MB
    constexpr uint32 MAX_ALLOCS = 1000;
    auto allocator = AllocatorWrapper::create(0, ALLOCATOR_SIZE, MAX_ALLOCS);

    // Test sizes that don't align with typical bin boundaries
    std::vector<uint32> non_aligned_sizes = {
        17,    // Not a power of 2
        33,    // Not a power of 2
        65,    // Not a power of 2
        129,   // Not a power of 2
        257,   // Not a power of 2
        513,   // Not a power of 2
        1025,  // Just above power of 2
        2049,  // Just above power of 2
        4097,  // Just above power of 2
    };

    for (uint32 size : non_aligned_sizes) {
        auto handle = allocator->allocate(size);
        ASSERT_TRUE(handle.has_value()) << "Failed to allocate size: " << size;
        EXPECT_EQ(handle->size(), size);
        // Handle will be automatically freed when it goes out of scope
    }
}

// Test bin system with allocation sizes that are prime numbers
TEST_F(OffsetAllocatorTest, BinSystemPrimeSizes) {
    constexpr uint32 ALLOCATOR_SIZE = 1024 * 1024;  // 1MB
    constexpr uint32 MAX_ALLOCS = 1000;
    auto allocator = AllocatorWrapper::create(0, ALLOCATOR_SIZE, MAX_ALLOCS);

    // Test sizes that are prime numbers (should be challenging for bin system)
    std::vector<uint32> prime_sizes = {
        2,    3,   5,   7,   11,  13,  17,  19,  23,  29,  31,  37,  41,  43,
        47,   53,  59,  61,  67,  71,  73,  79,  83,  89,  97,  101, 103, 107,
        109,  113, 127, 131, 137, 139, 149, 151, 157, 163, 167, 173, 179, 181,
        191,  193, 197, 199, 211, 223, 227, 229, 233, 239, 241, 251, 257, 263,
        269,  271, 277, 281, 283, 293, 307, 311, 313, 317, 331, 337, 347, 349,
        353,  359, 367, 373, 379, 383, 389, 397, 401, 409, 419, 421, 431, 433,
        439,  443, 449, 457, 461, 463, 467, 479, 487, 491, 499, 503, 509, 521,
        523,  541, 547, 557, 563, 569, 571, 577, 587, 593, 599, 601, 607, 613,
        617,  619, 631, 641, 643, 647, 653, 659, 661, 673, 677, 683, 691, 701,
        709,  719, 727, 733, 739, 743, 751, 757, 761, 769, 773, 787, 797, 809,
        811,  821, 823, 827, 829, 839, 853, 857, 859, 863, 877, 881, 883, 887,
        907,  911, 919, 929, 937, 941, 947, 953, 967, 971, 977, 983, 991, 997,
        1009, 1013};

    for (uint32 size : prime_sizes) {
        auto handle = allocator->allocate(size);
        ASSERT_TRUE(handle.has_value())
            << "Failed to allocate prime size: " << size;
        EXPECT_EQ(handle->size(), size);
        // Handle will be automatically freed when it goes out of scope
    }
}

// Test bin system with Fibonacci sequence sizes
TEST_F(OffsetAllocatorTest, BinSystemFibonacciSizes) {
    constexpr uint32 ALLOCATOR_SIZE = 1024 * 1024;  // 1MB
    constexpr uint32 MAX_ALLOCS = 1000;
    auto allocator = AllocatorWrapper::create(0, ALLOCATOR_SIZE, MAX_ALLOCS);

    // Test sizes that follow the Fibonacci sequence
    std::vector<uint32> fibonacci_sizes = {
        1,     1,     2,     3,     5,     8,      13,     21,    34,   55,
        89,    144,   233,   377,   610,   987,    1597,   2584,  4181, 6765,
        10946, 17711, 28657, 46368, 75025, 121393, 196418, 317811};

    for (uint32 size : fibonacci_sizes) {
        auto handle = allocator->allocate(size);
        ASSERT_TRUE(handle.has_value())
            << "Failed to allocate Fibonacci size: " << size;
        EXPECT_EQ(handle->size(), size);
        // Handle will be automatically freed when it goes out of scope
    }
}

// Test bin system with allocation sizes that are multiples of common page sizes
TEST_F(OffsetAllocatorTest, BinSystemPageSizeMultiples) {
    constexpr uint32 ALLOCATOR_SIZE = 1024 * 1024;  // 1MB
    constexpr uint32 MAX_ALLOCS = 1000;
    auto allocator = AllocatorWrapper::create(0, ALLOCATOR_SIZE, MAX_ALLOCS);

    // Test sizes that are multiples of common page sizes (4KB, 8KB, 16KB, 64KB)
    std::vector<uint32> page_size_multiples = {
        4096,    // 4KB
        8192,    // 8KB
        16384,   // 16KB
        32768,   // 32KB
        65536,   // 64KB
        131072,  // 128KB
        262144,  // 256KB
        524288,  // 512KB
        1048576  // 1MB
    };

    for (uint32 size : page_size_multiples) {
        auto handle = allocator->allocate(size);
        ASSERT_TRUE(handle.has_value())
            << "Failed to allocate page size multiple: " << size;
        EXPECT_EQ(handle->size(), size);
        // Handle will be automatically freed when it goes out of scope
    }
}

// Test metrics interface functionality
TEST_F(OffsetAllocatorTest, MetricsInterface) {
    constexpr uint32 ALLOCATOR_SIZE = 1024 * 1024;  // 1MB
    constexpr uint32 MAX_ALLOCS = 1000;
    auto allocator = AllocatorWrapper::create(0, ALLOCATOR_SIZE, MAX_ALLOCS);

    // Test initial metrics - should show empty allocator
    OffsetAllocatorMetrics initial_metrics = allocator->get_metrics();
    EXPECT_EQ(initial_metrics.allocated_size, 0);
    EXPECT_EQ(initial_metrics.allocated_num, 0);
    EXPECT_EQ(initial_metrics.capacity, ALLOCATOR_SIZE);
    EXPECT_GT(initial_metrics.total_free_space, 0);
    EXPECT_GT(initial_metrics.largest_free_region, 0);
    EXPECT_EQ(initial_metrics.total_free_space, ALLOCATOR_SIZE);

    // Allocate some memory and verify metrics update
    constexpr size_t ALLOC_SIZE_1 = 1024;
    auto handle1 = allocator->allocate(ALLOC_SIZE_1);
    ASSERT_TRUE(handle1.has_value());

    OffsetAllocatorMetrics after_first_alloc = allocator->get_metrics();
    EXPECT_EQ(after_first_alloc.allocated_size, ALLOC_SIZE_1);
    EXPECT_EQ(after_first_alloc.allocated_num, 1);
    EXPECT_EQ(after_first_alloc.capacity, ALLOCATOR_SIZE);
    EXPECT_LT(after_first_alloc.total_free_space,
              initial_metrics.total_free_space);
    EXPECT_EQ(after_first_alloc.total_free_space,
              ALLOCATOR_SIZE - ALLOC_SIZE_1);

    // Allocate more memory and verify metrics continue to update
    constexpr size_t ALLOC_SIZE_2 = 2048;
    auto handle2 = allocator->allocate(ALLOC_SIZE_2);
    ASSERT_TRUE(handle2.has_value());

    OffsetAllocatorMetrics after_second_alloc = allocator->get_metrics();
    EXPECT_EQ(after_second_alloc.allocated_size, ALLOC_SIZE_1 + ALLOC_SIZE_2);
    EXPECT_EQ(after_second_alloc.allocated_num, 2);
    EXPECT_EQ(after_second_alloc.capacity, ALLOCATOR_SIZE);
    EXPECT_LT(after_second_alloc.total_free_space,
              after_first_alloc.total_free_space);
    EXPECT_EQ(after_second_alloc.total_free_space,
              ALLOCATOR_SIZE - ALLOC_SIZE_1 - ALLOC_SIZE_2);

    // Free first allocation and verify metrics reflect the change
    handle1.reset();

    OffsetAllocatorMetrics after_first_free = allocator->get_metrics();
    EXPECT_EQ(after_first_free.allocated_size, ALLOC_SIZE_2);
    EXPECT_EQ(after_first_free.allocated_num, 1);
    EXPECT_EQ(after_first_free.capacity, ALLOCATOR_SIZE);
    EXPECT_GT(after_first_free.total_free_space,
              after_second_alloc.total_free_space);
    EXPECT_EQ(after_first_free.total_free_space, ALLOCATOR_SIZE - ALLOC_SIZE_2);

    // Free remaining allocation and verify metrics return to initial state
    handle2.reset();

    OffsetAllocatorMetrics after_all_free = allocator->get_metrics();
    EXPECT_EQ(after_all_free.allocated_size, 0);
    EXPECT_EQ(after_all_free.allocated_num, 0);
    EXPECT_EQ(after_all_free.capacity, ALLOCATOR_SIZE);
    EXPECT_EQ(after_all_free.total_free_space, ALLOCATOR_SIZE);
    EXPECT_EQ(after_all_free.largest_free_region, ALLOCATOR_SIZE);
}

// ========== Serialization TESTS ==========

TEST_F(OffsetAllocatorTest, SerializationEmptyAllocator) {
    // Create an empty allocator
    const uint64_t base = 1024 * 16;
    const size_t size = 1024 * 1024;
    const uint32_t init_capacity = 1000;
    const uint32_t max_capacity = 10000;
    std::shared_ptr<OffsetAllocator> alloc_a =
        OffsetAllocator::create(base, size, init_capacity, max_capacity);
    // test
    test_serialize_allocator_(alloc_a, {});
}

TEST_F(OffsetAllocatorTest, SerializationOneElementAllocator) {
    // Create an empty allocator
    const uint64_t base = 1024 * 16;
    const size_t size = 1024 * 1024;
    const uint32_t init_capacity = 1;
    const uint32_t max_capacity = 10000;
    std::shared_ptr<OffsetAllocator> alloc_a =
        OffsetAllocator::create(base, size, init_capacity, max_capacity);
    // Allocate one element
    auto handle = alloc_a->allocate(1024);
    ASSERT_TRUE(handle.has_value());
    // test
    std::vector<OffsetAllocationHandle> handles;
    handles.push_back(std::move(*handle));
    test_serialize_allocator_(alloc_a, handles);
}

TEST_F(OffsetAllocatorTest, DeserializedHintRaisesWhenAllocationsAreFreed) {
    constexpr size_t ALLOCATOR_SIZE = 1024;
    constexpr size_t BLOCK_SIZE = ALLOCATOR_SIZE / 2;
    constexpr uint32 MAX_ALLOCS = 1000;
    auto original =
        OffsetAllocator::create(0, ALLOCATOR_SIZE, MAX_ALLOCS, MAX_ALLOCS);

    auto handle = original->allocate(BLOCK_SIZE);
    ASSERT_TRUE(handle.has_value());

    std::vector<SerializedByte> buffer;
    ASSERT_EQ(SerializeTo(original, buffer), ErrorCode::OK);
    auto restored = DeserializeFrom<OffsetAllocator>(buffer);
    ASSERT_NE(restored, nullptr);

    std::optional<OffsetAllocationHandle> restored_handle(
        copy_handle_with_new_allocator_(*handle, restored));
    restored_handle.reset();

    EXPECT_EQ(restored->get_largest_free_region(), ALLOCATOR_SIZE);
    EXPECT_TRUE(restored->allocate(ALLOCATOR_SIZE).has_value());
}

TEST_F(OffsetAllocatorTest, SerializationRandomAllocatedAllocator) {
    // The size multiplier is larger than 1 when the allocator size is larger
    // than MAX_BIN_SIZE.
    constexpr size_t MIN_BUFFER_SIZE = (1ull << 31) + 1;
    constexpr size_t MAX_BUFFER_SIZE = (1ull << 40);
    constexpr uint32 MAX_ALLOCS = 10000;
    std::random_device rd;
    std::mt19937 gen(rd());
    std::uniform_int_distribution<size_t> buffer_size_dist(MIN_BUFFER_SIZE,
                                                           MAX_BUFFER_SIZE);
    for (int i = 0; i < 100; i++) {
        size_t buffer_size = buffer_size_dist(gen);
        auto alloc_a = OffsetAllocator::create(0, buffer_size, 1, MAX_ALLOCS);
        size_t max_alloc_size = buffer_size / 100;

        std::vector<OffsetAllocationHandle> handles;
        std::vector<size_t> alloc_sizes;
        std::uniform_int_distribution<size_t> size_dist(1, max_alloc_size);
        for (int j = 0; j < 200; ++j) {
            size_t size = size_dist(gen);
            auto handle = alloc_a->allocate(size);
            if (handle.has_value()) {
                handles.push_back(std::move(*handle));
                alloc_sizes.push_back(size);
            }

            std::uniform_int_distribution<uint32> index_dist(
                0, handles.size() - 1);
            uint32 index = index_dist(gen);
            std::swap(handles[index], handles.back());
            std::swap(alloc_sizes[index], alloc_sizes.back());
            uint32 test_size = alloc_sizes.back();
            handles.pop_back();
            alloc_sizes.pop_back();

            auto handle2 = alloc_a->allocate(test_size);
            ASSERT_TRUE(handle2.has_value());
            handles.push_back(std::move(*handle2));
            alloc_sizes.push_back(test_size);
        }
        // test
        test_serialize_allocator_(alloc_a, handles);
    }
}

TEST_F(OffsetAllocatorTest, AllocateAfterDeserialization) {
    // Create an empty allocator
    const uint64_t base = 1024 * 16;
    const size_t size = 1024 * 1024;
    const uint32_t init_capacity = 10;
    const uint32_t max_capacity = 10000;
    std::shared_ptr<AllocatorWrapper> allocator =
        AllocatorWrapper::create(base, size, init_capacity, max_capacity);

    std::random_device rd;
    std::mt19937 gen(rd());

    // Do a serias of allocations and deallocations.
    std::vector<AllocationHandleWrapper> handles;
    for (int i = 0; i < 100; i++) {
        std::uniform_int_distribution<size_t> size_dist(1, 1024);
        size_t size = size_dist(gen);
        auto handle = allocator->allocate(size);
        ASSERT_TRUE(handle.has_value());
        handles.push_back(std::move(*handle));

        // Free a random handle for 50% probability
        std::uniform_int_distribution<size_t> free_dist(0, 1);
        if (free_dist(gen) == 1 && !handles.empty()) {
            std::uniform_int_distribution<size_t> index_dist(
                0, handles.size() - 1);
            size_t random_index = index_dist(gen);
            std::swap(handles[random_index], handles.back());
            handles.pop_back();
        }
    }

    // Serialize the allocator
    std::vector<SerializedByte> buffer;
    ASSERT_EQ(SerializeTo(allocator->get_allocator(), buffer), ErrorCode::OK);

    // Deserialize the allocator
    std::shared_ptr<OffsetAllocator> alloc_b =
        DeserializeFrom<OffsetAllocator>(buffer);
    ASSERT_NE(alloc_b, nullptr);

    // Substitute the allocator with the deserialized one.
    allocator->substitute_allocator(alloc_b);
    for (auto& handle : handles) {
        substitute_with_new_allocator_(handle, alloc_b);
    }

    // Continue to do a serias of allocations and deallocations.
    for (int i = 0; i < 100; i++) {
        std::uniform_int_distribution<size_t> size_dist(1, 1024);
        size_t size = size_dist(gen);
        auto handle = allocator->allocate(size);
        ASSERT_TRUE(handle.has_value());
        handles.push_back(std::move(*handle));

        // Free a random handle for 50% probability
        std::uniform_int_distribution<size_t> free_dist(0, 1);
        if (free_dist(gen) == 1 && !handles.empty()) {
            std::uniform_int_distribution<size_t> index_dist(
                0, handles.size() - 1);
            size_t random_index = index_dist(gen);
            std::swap(handles[random_index], handles.back());
            handles.pop_back();
        }
    }
}

TEST_F(OffsetAllocatorTest, ChainedAllocationAndDeserialization) {
    // The size multiplier is larger than 1 when the allocator size is larger
    // than MAX_BIN_SIZE.
    constexpr size_t MIN_BUFFER_SIZE = (1ull << 31) + 1;
    constexpr size_t MAX_BUFFER_SIZE = (1ull << 40);
    constexpr uint32 INIT_CAPACITY = 1;
    constexpr uint32 MAX_ALLOCS = 10000;
    std::random_device rd;
    std::mt19937 gen(rd());
    std::uniform_int_distribution<size_t> buffer_size_dist(MIN_BUFFER_SIZE,
                                                           MAX_BUFFER_SIZE);
    // Test 10 times.
    for (int i = 0; i < 10; i++) {
        size_t buffer_size = buffer_size_dist(gen);
        auto allocator =
            AllocatorWrapper::create(0, buffer_size, INIT_CAPACITY, MAX_ALLOCS);
        size_t max_alloc_size = buffer_size / 100;

        std::vector<AllocationHandleWrapper> handles;
        std::vector<size_t> alloc_sizes;
        std::uniform_int_distribution<size_t> size_dist(1, max_alloc_size);
        // 10 times serilization and deserialization.
        for (int j = 0; j < 10; j++) {
            // 100 times allocation
            for (int k = 0; k < 100; k++) {
                size_t size = size_dist(gen);
                auto handle = allocator->allocate(size);
                if (handle.has_value()) {
                    handles.push_back(std::move(*handle));
                    alloc_sizes.push_back(size);
                }

                std::uniform_int_distribution<uint32> index_dist(
                    0, handles.size() - 1);
                uint32 index = index_dist(gen);
                std::swap(handles[index], handles.back());
                std::swap(alloc_sizes[index], alloc_sizes.back());
                uint32 test_size = alloc_sizes.back();
                handles.pop_back();
                alloc_sizes.pop_back();

                auto handle2 = allocator->allocate(test_size);
                ASSERT_TRUE(handle2.has_value());
                handles.push_back(std::move(*handle2));
                alloc_sizes.push_back(test_size);
            }
        }
        // Serialize the allocator
        std::vector<SerializedByte> buffer;
        ASSERT_EQ(SerializeTo(allocator->get_allocator(), buffer),
                  ErrorCode::OK);

        // Deserialize the allocator
        std::shared_ptr<OffsetAllocator> new_alloc =
            DeserializeFrom<OffsetAllocator>(buffer);
        ASSERT_NE(new_alloc, nullptr);

        // Verify the allocator is equal to the original one.
        assert_allocator_eq_(allocator->get_allocator(), new_alloc);

        // Substitute the allocator with the deserialized one.
        allocator->substitute_allocator(new_alloc);
        // Substitute the handles with the deserialized allocator.
        for (auto& handle : handles) {
            substitute_with_new_allocator_(handle, new_alloc);
        }
    }
}

}  // namespace mooncake::offset_allocator

int main(int argc, char** argv) {
    // Initialize Google Test
    ::testing::InitGoogleTest(&argc, argv);

    return RUN_ALL_TESTS();
}
