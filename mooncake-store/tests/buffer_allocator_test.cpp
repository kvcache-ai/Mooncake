// buffer_allocator_test.cpp
#include <glog/logging.h>
#include <gtest/gtest.h>

#include <atomic>
#include <cstddef>
#include <cstring>
#include <chrono>
#include <functional>
#include <limits>
#include <memory>
#include <thread>
#include <vector>

#include "allocator.h"
#include "master_metric_manager.h"
#include "replica.h"
#include "test_buffer_allocator.h"
#include "types.h"

namespace mooncake {
namespace test {
struct AllocatedBufferTestPeer {
    static bool HasProtocolOverride(const AllocatedBuffer& buffer) noexcept {
        return buffer.protocol_ != nullptr;
    }
};
}  // namespace test

namespace {

LiveAllocation ToLiveAllocation(uintptr_t base,
                                const AllocatedBuffer::Descriptor& descriptor) {
    return {descriptor.buffer_address_ - base, descriptor.size_};
}

}  // namespace

// Test fixture for BufferAllocator tests
class BufferAllocatorTest : public ::testing::Test {
   protected:
    void SetUp() override {
        // Initialize glog for logging
        google::InitGoogleLogging("BufferAllocatorTest");
        FLAGS_logtostderr = 1;  // Output logs to stderr
    }

    void TearDown() override {
        // Cleanup glog
        google::ShutdownGoogleLogging();
    }

    // Helper function to create a BufferAllocator for testing
    std::shared_ptr<BufferAllocatorBase> CreateTestAllocator(
        const std::string& segment_name, size_t base_offset, size_t size,
        BufferAllocatorType allocator_type) {
        const size_t base = 0x100000000ULL + base_offset;  // 4GB + offset
        auto allocator = CreateBufferAllocator(allocator_type, segment_name,
                                               base, size, segment_name, "tcp");
        if (!allocator) {
            throw std::invalid_argument("Invalid allocator test parameters");
        }
        return std::move(*allocator);
    }

    void VerifyAllocatedBuffer(const AllocatedBuffer& bufHandle,
                               size_t alloc_size,
                               const std::string& segment_name,
                               const std::string& transport_endpoint) {
        auto descriptor = bufHandle.get_descriptor();
        EXPECT_EQ(bufHandle.getSegmentName(), segment_name);
        EXPECT_EQ(descriptor.transport_endpoint_, transport_endpoint);
        EXPECT_EQ(descriptor.size_, alloc_size);
        EXPECT_NE(bufHandle.data(), nullptr);
    }

    std::vector<BufferAllocatorType> allocator_types_ = {
        BufferAllocatorType::CACHELIB, BufferAllocatorType::OFFSET};
};

TEST_F(BufferAllocatorTest, DescriptorFollowsPublishedAndClearedLocality) {
    auto allocator = CreateTestAllocator("receiver", 0, 16 * 1024 * 1024,
                                         BufferAllocatorType::OFFSET);
    Replica replica(allocator->allocate(1024), ReplicaStatus::COMPLETE);
    EXPECT_FALSE(replica.get_descriptor().get_memory_descriptor().locality);
    const SegmentLocality locality{7, {"mlx5_0"}};
    allocator->SetLocality(locality);
    auto descriptor = replica.get_descriptor();
    auto retained_locality = allocator->GetLocalityHandle();
    EXPECT_EQ(descriptor.get_memory_descriptor().locality, locality);
    EXPECT_EQ(descriptor.get_memory_descriptor()
                  .buffer_descriptor.transport_endpoint_,
              "receiver");
    allocator->SetLocality(std::nullopt);
    ASSERT_TRUE(retained_locality);
    EXPECT_EQ(*retained_locality, locality);
    EXPECT_FALSE(replica.get_descriptor().get_memory_descriptor().locality);
    allocator->SetLocality(locality);
    EXPECT_EQ(replica.get_descriptor().get_memory_descriptor().locality,
              locality);
}

// Test basic allocation and deallocation functionality
TEST_F(BufferAllocatorTest, AllocateAndDeallocate) {
    for (const auto& allocator_type : allocator_types_) {
        std::string segment_name = "1";
        size_t size = 1024 * 1024 * 16;  // 16MB (multiple of 4MB)
        auto allocator =
            CreateTestAllocator(segment_name, 0, size, allocator_type);

        // Allocate memory block
        size_t alloc_size = 1024;
        auto bufHandle = allocator->allocate(alloc_size);
        auto descriptor = bufHandle->get_descriptor();
        // Verify allocation success and properties
        ASSERT_NE(bufHandle, nullptr);
        VerifyAllocatedBuffer(*bufHandle, alloc_size, segment_name,
                              segment_name);

        // Release memory
        bufHandle.reset();
    }
}

// Test multiple allocations within the buffer
TEST_F(BufferAllocatorTest, AllocateMultiple) {
    for (const auto& allocator_type : allocator_types_) {
        std::string segment_name = "1";
        size_t size = 1024 * 1024 * 16;  // 16MB (must be multiple of 4MB)
        auto allocator =
            CreateTestAllocator(segment_name, 0, size, allocator_type);

        // Allocate multiple memory blocks
        size_t alloc_size = 1024 * 1024;  // 1MB per block
        std::vector<std::unique_ptr<AllocatedBuffer>> handles;

        // Attempt to allocate 8 blocks (should succeed as total size is less
        // than buffer size)
        for (int i = 0; i < 8; ++i) {
            auto bufHandle = allocator->allocate(alloc_size);
            ASSERT_NE(bufHandle, nullptr);
            VerifyAllocatedBuffer(*bufHandle, alloc_size, segment_name,
                                  segment_name);
            handles.push_back(std::move(bufHandle));
        }

        // Clean up allocated memory
        handles.clear();
        LOG(INFO) << "Cleaned up handles in AllocateMultiple test";
    }
}

TEST_F(BufferAllocatorTest, OffsetLargestFreeRegionRemainsExact) {
    constexpr size_t CAPACITY = 16 * 1024 * 1024;
    auto allocator = std::make_shared<OffsetBufferAllocator>(
        "exact-largest-free-region", 0x140000000ULL, CAPACITY,
        "exact-largest-free-region", "tcp");

    EXPECT_EQ(allocator->getLargestFreeRegion(), CAPACITY);

    auto buffer = allocator->allocate(CAPACITY / 2);
    ASSERT_NE(buffer, nullptr);
    const auto internal_allocator = allocator->getOffsetAllocator();

    // Successful allocations intentionally leave the fast-fail hint high, but
    // the segment-selection query must still return the authoritative value.
    EXPECT_GT(internal_allocator->getLargestFreeRegion(),
              allocator->getLargestFreeRegion());
    EXPECT_EQ(allocator->getLargestFreeRegion(),
              internal_allocator->storageReport().largestFreeRegion);

    buffer.reset();
    EXPECT_EQ(allocator->getLargestFreeRegion(), CAPACITY);
}

TEST_F(BufferAllocatorTest, ImportOffsetAllocationsAtOriginalAddresses) {
    constexpr uintptr_t kBase = 0x180000000ULL;
    constexpr size_t kCapacity = 16 * 1024 * 1024;
    const std::string segment = "restore-segment";
    const std::string endpoint = "restore-endpoint";

    auto original = std::make_shared<OffsetBufferAllocator>(
        segment, kBase, kCapacity, endpoint, "tcp");
    auto first = original->allocate(123);
    auto removed = original->allocate(5003);
    auto last = original->allocate(777);
    ASSERT_NE(first, nullptr);
    ASSERT_NE(removed, nullptr);
    ASSERT_NE(last, nullptr);

    const std::vector<AllocatedBuffer::Descriptor> descriptors = {
        first->get_descriptor(), last->get_descriptor()};
    std::vector<LiveAllocation> allocations = {
        ToLiveAllocation(kBase, descriptors[0]),
        ToLiveAllocation(kBase, descriptors[1])};
    const auto removed_descriptor = removed->get_descriptor();
    removed.reset();

    auto restored = ImportOffsetBufferAllocator(segment, kBase, kCapacity,
                                                endpoint, "tcp", allocations);
    ASSERT_TRUE(restored.has_value());
    ASSERT_EQ(restored->buffers.size(), descriptors.size());
    EXPECT_EQ(restored->allocator->size(),
              descriptors[0].size_ + descriptors[1].size_);
    EXPECT_EQ(restored->buffers[0]->get_descriptor().buffer_address_,
              descriptors[0].buffer_address_);
    EXPECT_EQ(restored->buffers[1]->get_descriptor().buffer_address_,
              descriptors[1].buffer_address_);

    auto new_buffer = restored->allocator->allocate(removed_descriptor.size_);
    ASSERT_NE(new_buffer, nullptr);
    EXPECT_EQ(reinterpret_cast<uintptr_t>(new_buffer->data()),
              removed_descriptor.buffer_address_);
}

TEST_F(BufferAllocatorTest, ImportOffsetAllocationsValidatesRangesAndOrder) {
    constexpr uintptr_t kBase = 0x190000000ULL;
    constexpr size_t kCapacity = 4096;
    const std::string segment = "restore-validation";
    const std::string endpoint = "restore-validation-endpoint";
    auto allocation = [&](uintptr_t address, uint64_t size) {
        return LiveAllocation{address - kBase, size};
    };

    std::vector<LiveAllocation> unsorted = {allocation(kBase + 512, 64),
                                            allocation(kBase + 128, 64)};
    auto restored = ImportOffsetBufferAllocator(segment, kBase, kCapacity,
                                                endpoint, "tcp", unsorted);
    ASSERT_TRUE(restored.has_value());
    ASSERT_EQ(restored->buffers.size(), unsorted.size());
    EXPECT_EQ(reinterpret_cast<uintptr_t>(restored->buffers[0]->data()),
              kBase + unsorted[0].offset_from_base);
    EXPECT_EQ(reinterpret_cast<uintptr_t>(restored->buffers[1]->data()),
              kBase + unsorted[1].offset_from_base);

    std::vector<LiveAllocation> overlapping = {allocation(kBase + 128, 100),
                                               allocation(kBase + 200, 32)};
    EXPECT_FALSE(ImportOffsetBufferAllocator(segment, kBase, kCapacity,
                                             endpoint, "tcp", overlapping)
                     .has_value());

    std::vector<LiveAllocation> normalized_past_end = {
        allocation(kBase + kCapacity - 100, 100)};
    EXPECT_FALSE(ImportOffsetBufferAllocator(segment, kBase, kCapacity,
                                             endpoint, "tcp",
                                             normalized_past_end)
                     .has_value());

    EXPECT_FALSE(ImportOffsetBufferAllocator(
                     segment, std::numeric_limits<size_t>::max() - 100, 200,
                     endpoint, "tcp", {})
                     .has_value());
    std::vector<LiveAllocation> allocation_overflow = {
        {std::numeric_limits<uintptr_t>::max() - kBase - 10, 20}};
    EXPECT_FALSE(ImportOffsetBufferAllocator(segment, kBase, kCapacity,
                                             endpoint, "tcp",
                                             allocation_overflow)
                     .has_value());
}

TEST_F(BufferAllocatorTest, ImportedOffsetHandleReleasesItsExactAddress) {
    constexpr uintptr_t kBase = 0x1A0000000ULL;
    constexpr size_t kCapacity = 4096;
    const std::string endpoint = "restore-release";
    std::vector<LiveAllocation> allocations = {{0, 64}, {512, 64}};
    auto restored = ImportOffsetBufferAllocator(
        "restore-release", kBase, kCapacity, endpoint, "tcp", allocations);
    ASSERT_TRUE(restored.has_value());

    restored->buffers[0].reset();
    auto replacement = restored->allocator->allocate(64);
    ASSERT_NE(replacement, nullptr);
    EXPECT_EQ(reinterpret_cast<uintptr_t>(replacement->data()),
              kBase + allocations[0].offset_from_base);
}

TEST_F(BufferAllocatorTest, ImportOffsetAllocationsHasNoArbitraryGapLimit) {
    constexpr uintptr_t kBase = 0x1B0000000ULL;
    constexpr size_t kGapCount = 65537;
    const std::string endpoint = "restore-many-gaps";
    std::vector<LiveAllocation> allocations;
    allocations.reserve(kGapCount);
    for (size_t i = 0; i < kGapCount; ++i) {
        allocations.push_back({1 + i * 2, 1});
    }

    auto restored = ImportOffsetBufferAllocator("restore-many-gaps", kBase,
                                                kGapCount * 2 + 1, endpoint,
                                                "tcp", allocations);
    ASSERT_TRUE(restored.has_value());
    EXPECT_EQ(restored->buffers.size(), allocations.size());
    EXPECT_EQ(reinterpret_cast<uintptr_t>(restored->buffers.back()->data()),
              kBase + allocations.back().offset_from_base);
}

TEST_F(BufferAllocatorTest, CachelibCreateRejectsInvalidMemoryLayout) {
    constexpr size_t kSlabSize = facebook::cachelib::Slab::kSize;
    constexpr uintptr_t kBase = 0x1C0000000ULL;

    auto expect_invalid = [](size_t base, size_t size) {
        auto result = CachelibBufferAllocator::Create("cachelib-invalid", base,
                                                      size, "endpoint", "tcp");
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
    };

    expect_invalid(kBase + 1, kSlabSize);
    expect_invalid(kBase, kSlabSize + 1);
    expect_invalid(std::numeric_limits<size_t>::max() - kSlabSize,
                   2 * kSlabSize);
    if constexpr (std::numeric_limits<size_t>::max() / kSlabSize >
                  std::numeric_limits<unsigned int>::max()) {
        const size_t too_many_slabs =
            (static_cast<size_t>(std::numeric_limits<unsigned int>::max()) +
             1) *
            kSlabSize;
        expect_invalid(kBase, too_many_slabs);
    }
}

TEST_F(BufferAllocatorTest, ImportCachelibAllocationsAtOriginalAddresses) {
    constexpr uintptr_t kBase = 0x1C0000000ULL;
    constexpr size_t kCapacity = 4 * facebook::cachelib::Slab::kSize;
    const std::string segment = "cachelib-restore";
    const std::string endpoint = "cachelib-restore-endpoint";
    auto created = CachelibBufferAllocator::Create(segment, kBase, kCapacity,
                                                   endpoint, "tcp");
    ASSERT_TRUE(created.has_value());
    auto original = std::move(*created);

    auto small_first = original->allocate(64);
    auto small_hole = original->allocate(64);
    auto small_last = original->allocate(64);
    auto large_first = original->allocate(4096);
    auto large_hole = original->allocate(4096);
    auto large_last = original->allocate(4096);
    ASSERT_NE(small_first, nullptr);
    ASSERT_NE(small_hole, nullptr);
    ASSERT_NE(small_last, nullptr);
    ASSERT_NE(large_first, nullptr);
    ASSERT_NE(large_hole, nullptr);
    ASSERT_NE(large_last, nullptr);

    std::vector<AllocatedBuffer::Descriptor> descriptors = {
        large_last->get_descriptor(), small_first->get_descriptor(),
        large_first->get_descriptor(), small_last->get_descriptor()};
    std::vector<LiveAllocation> allocations;
    allocations.reserve(descriptors.size());
    for (const auto& descriptor : descriptors) {
        allocations.push_back(ToLiveAllocation(kBase, descriptor));
    }
    small_hole.reset();
    large_hole.reset();

    auto restored = ImportCachelibBufferAllocator(segment, kBase, kCapacity,
                                                  endpoint, "tcp", allocations);
    ASSERT_TRUE(restored.has_value());
    ASSERT_EQ(restored->buffers.size(), descriptors.size());
    for (size_t i = 0; i < descriptors.size(); ++i) {
        EXPECT_EQ(reinterpret_cast<uintptr_t>(restored->buffers[i]->data()),
                  descriptors[i].buffer_address_);
    }

    auto new_buffer = restored->allocator->allocate(64);
    ASSERT_NE(new_buffer, nullptr);
    const auto new_address = reinterpret_cast<uintptr_t>(new_buffer->data());
    for (const auto& descriptor : descriptors) {
        EXPECT_NE(new_address, descriptor.buffer_address_);
    }

    const uintptr_t released = descriptors[1].buffer_address_;
    restored->buffers[1].reset();
    auto replacement = restored->allocator->allocate(descriptors[1].size_);
    ASSERT_NE(replacement, nullptr);
    EXPECT_EQ(reinterpret_cast<uintptr_t>(replacement->data()), released);
}

TEST_F(BufferAllocatorTest, ImportCachelibAllocationsRejectsInvalidLayouts) {
    constexpr uintptr_t kBase = 0x1D0000000ULL;
    constexpr size_t kCapacity = 4 * facebook::cachelib::Slab::kSize;
    const std::string endpoint = "cachelib-invalid-endpoint";
    auto allocation = [&](uintptr_t address, uint64_t size) {
        return LiveAllocation{address - kBase, size};
    };
    auto import = [&](const std::vector<LiveAllocation>& allocations) {
        return ImportCachelibBufferAllocator(
            "cachelib-invalid", kBase, kCapacity, endpoint, "tcp", allocations);
    };

    EXPECT_FALSE(
        import({allocation(kBase, 64), allocation(kBase, 4096)}).has_value());
    EXPECT_FALSE(import({allocation(kBase + 1, 64)}).has_value());
    EXPECT_FALSE(
        import({allocation(kBase, 64), allocation(kBase, 64)}).has_value());
    EXPECT_FALSE(import({allocation(kBase + kCapacity, 64)}).has_value());
}

TEST_F(BufferAllocatorTest, CachelibImportRejectsChunkInSlabTail) {
    constexpr uintptr_t kBase = 0x1E0000000ULL;
    constexpr size_t kCapacity = 2 * facebook::cachelib::Slab::kSize;
    constexpr uint32_t kAllocSize = facebook::cachelib::Slab::kSize - 16;
    const size_t header_size = sizeof(facebook::cachelib::SlabHeader) * 2 + 1;
    auto headers = std::make_unique<char[]>(header_size);
    facebook::cachelib::MemoryAllocator allocator(
        facebook::cachelib::MemoryAllocator::Config({kAllocSize}),
        headers.get(), header_size, reinterpret_cast<void*>(kBase), kCapacity);
    const auto pool = allocator.addPool("main", kCapacity);

    EXPECT_FALSE(allocator.importAllocations(
        pool, {{reinterpret_cast<void*>(kBase + kAllocSize), kAllocSize}}));
}

TEST_F(BufferAllocatorTest, CachelibImportRejectsNonMemoryReplicaType) {
    constexpr uintptr_t kBase = 0x1F0000000ULL;
    constexpr size_t kCapacity = 2 * facebook::cachelib::Slab::kSize;
    const std::string endpoint = "cachelib-memory-only";
    std::vector<LiveAllocation> allocations = {{0, 64}};

    EXPECT_FALSE(ImportCachelibBufferAllocator(
                     "cachelib-memory-only", kBase, kCapacity, endpoint, "tcp",
                     allocations, ReplicaType::NOF_SSD)
                     .has_value());
}

// Test allocation request larger than available space
TEST_F(BufferAllocatorTest, AllocateTooLarge) {
    for (const auto& allocator_type : allocator_types_) {
        std::string segment_name = "3";
        size_t size = 1024 * 1024 * 16;  // 16MB (must be multiple of 4MB)

        auto allocator = CreateTestAllocator(segment_name, 0x20000000ULL, size,
                                             allocator_type);

        // Attempt to allocate more than total buffer size
        size_t alloc_size = size + 1;
        auto bufHandle = allocator->allocate(alloc_size);
        EXPECT_EQ(bufHandle, nullptr);
    }
}

// Test repeated allocation and deallocation until the total allocated size
// larger than the buffer size
TEST_F(BufferAllocatorTest, RepeatAllocateAndDeallocate) {
    for (const auto& allocator_type : allocator_types_) {
        std::string segment_name = "test";
        size_t size = 1024 * 1024 * 16;  // 16MB (must be multiple of 4MB)
        auto allocator = CreateTestAllocator(segment_name, 0x20000000ULL, size,
                                             allocator_type);

        // Allocate and deallocate multiple times
        size_t alloc_size = 1024;
        for (size_t i = 0; i < size / alloc_size * 2; ++i) {
            auto bufHandle = allocator->allocate(alloc_size);
            ASSERT_NE(bufHandle, nullptr);
            VerifyAllocatedBuffer(*bufHandle, alloc_size, segment_name,
                                  segment_name);
        }
    }
}

// Test parallel allocation and deallocation
TEST_F(BufferAllocatorTest, ParallelAllocation) {
    for (const auto& allocator_type : allocator_types_) {
        std::string segment_name = "test";
        size_t size = 1024 * 1024 * 32;  // 32MB (must be multiple of 4MB)
        auto allocator = CreateTestAllocator(segment_name, 0x20000000ULL, size,
                                             allocator_type);

        const int num_threads = 4;
        const auto test_duration = std::chrono::seconds(1);
        std::vector<std::thread> threads;
        std::atomic<int> success_count{0};
        std::atomic<bool> saw_invalid_buffer{false};

        // Create 4 threads, each performing repeated allocation and
        // deallocation for 1 second
        for (int thread_id = 0; thread_id < num_threads; ++thread_id) {
            threads.emplace_back([&allocator, test_duration, segment_name,
                                  &success_count, &saw_invalid_buffer]() {
                auto start_time = std::chrono::steady_clock::now();

                while (std::chrono::steady_clock::now() - start_time <
                       test_duration) {
                    size_t alloc_size = 477;
                    auto bufHandle = allocator->allocate(alloc_size);
                    if (!bufHandle) {
                        std::this_thread::yield();
                        continue;
                    }

                    auto descriptor = bufHandle->get_descriptor();
                    if (bufHandle->getSegmentName() != segment_name ||
                        descriptor.transport_endpoint_ != segment_name ||
                        descriptor.size_ != alloc_size ||
                        bufHandle->data() == nullptr) {
                        saw_invalid_buffer.store(true,
                                                 std::memory_order_relaxed);
                        bufHandle.reset();
                        break;
                    }
                    success_count.fetch_add(1, std::memory_order_relaxed);
                }
            });
        }

        // Wait for all threads to complete
        for (auto& thread : threads) {
            thread.join();
        }

        LOG(INFO) << "Completed parallel allocation/deallocation test for "
                  << (allocator_type == BufferAllocatorType::CACHELIB
                          ? "CACHELIB"
                          : "OFFSET");
        EXPECT_FALSE(saw_invalid_buffer.load(std::memory_order_relaxed));
        EXPECT_GT(success_count.load(std::memory_order_relaxed), 0);
    }
}

// Test fixture for SimpleAllocator tests
class SimpleAllocatorTest : public ::testing::Test {
   protected:
    void SetUp() override {
        google::InitGoogleLogging("SimpleAllocatorTest");
        FLAGS_logtostderr = 1;
    }

    void TearDown() override { google::ShutdownGoogleLogging(); }
};

// Test basic memory allocation and deallocation
TEST_F(SimpleAllocatorTest, BasicAllocationAndDeallocation) {
    const size_t total_size = 1024 * 1024 * 16;  // 16MB (multiple of 4MB)
    SimpleAllocator allocator(total_size);

    // Test basic allocation
    size_t alloc_size = 1024;  // 1KB
    void* ptr = allocator.allocate(alloc_size);
    ASSERT_NE(ptr, nullptr);

    // Verify memory alignment
    EXPECT_EQ(reinterpret_cast<uintptr_t>(ptr) % 8, 0)
        << "Memory not 8-byte aligned";

    // Verify memory is usable
    std::memset(ptr, 0xFF, alloc_size);

    // Clean up
    allocator.deallocate(ptr, alloc_size);
}

// Test multiple allocations and deallocations
TEST_F(SimpleAllocatorTest, MultipleAllocations) {
    const size_t total_size = 1024 * 1024 * 16;  // 16MB
    SimpleAllocator allocator(total_size);

    std::vector<std::pair<void*, size_t>> allocations;
    const size_t alloc_size = 1024 * 1024;  // 1MB per block

    // Allocate multiple blocks
    for (int i = 0; i < 8; ++i) {
        void* ptr = allocator.allocate(alloc_size);
        ASSERT_NE(ptr, nullptr) << "Failed to allocate block " << i;
        allocations.emplace_back(ptr, alloc_size);
    }

    // Verify and deallocate all blocks
    for (const auto& [ptr, size] : allocations) {
        EXPECT_EQ(reinterpret_cast<uintptr_t>(ptr) % 8, 0)
            << "Memory not 8-byte aligned";
        allocator.deallocate(ptr, size);
    }
}

// Test allocation request larger than available space
TEST_F(SimpleAllocatorTest, AllocationTooLarge) {
    const size_t total_size = 1024 * 1024 * 16;  // 16MB
    SimpleAllocator allocator(total_size);

    void* ptr = allocator.allocate(total_size + 1);
    EXPECT_EQ(ptr, nullptr);
}

// Stress test with many small allocations
TEST_F(SimpleAllocatorTest, StressTest) {
    const size_t total_size = 1024 * 1024 * 256;  // 256MB for stress testing
    SimpleAllocator allocator(total_size);

    std::vector<std::pair<void*, size_t>> allocations;
    const size_t num_allocations = 100;

    // Perform multiple allocations of varying sizes
    for (size_t i = 0; i < num_allocations; ++i) {
        size_t size = 1024 * (1 + (i % 10));  // Vary between 1KB and 10KB
        void* ptr = allocator.allocate(size);
        if (ptr) {
            EXPECT_EQ(reinterpret_cast<uintptr_t>(ptr) % 8, 0)
                << "Memory not 8-byte aligned";
            allocations.emplace_back(ptr, size);
        }
    }

    // Clean up all allocations in reverse order
    while (!allocations.empty()) {
        auto [ptr, size] = allocations.back();
        allocator.deallocate(ptr, size);
        allocations.pop_back();
    }
}

// A buffer allocated from a TCP segment describes itself as plain TCP.
TEST(BufferProtocolTest, DefaultsToTcp) {
    auto allocator =
        std::make_shared<test::TestBufferAllocator>("seg", "endpoint", 4096);
    auto buffer = allocator->allocate(1024);
    ASSERT_NE(buffer, nullptr);

    const auto descriptor = buffer->get_descriptor();
    EXPECT_EQ(descriptor.protocol_, "tcp");
    EXPECT_EQ(descriptor.transport_endpoint_, "endpoint");
}

// A CXL buffer transfers from its client segment name, not from the endpoint
// of the allocator that owns the memory.
TEST(BufferProtocolTest, CxlCarriesTheClientSegmentName) {
    for (const auto* protocol : {"tcp", "cxl"}) {
        SCOPED_TRACE(protocol);
        auto allocator =
            CreateBufferAllocator(BufferAllocatorType::OFFSET, "seg",
                                  DEFAULT_CXL_BASE, 4096, "endpoint", protocol);
        ASSERT_TRUE(allocator.has_value());
        auto buffer = (*allocator)->allocate(1024);
        ASSERT_NE(buffer, nullptr);
        EXPECT_EQ(buffer->get_descriptor().protocol_, protocol);
        void* host_address = buffer->data();

        buffer->change_to_cxl("client-binding");

        EXPECT_EQ(buffer->get_vaddr_from_cxl(), host_address);
        const auto descriptor = buffer->get_descriptor();
        EXPECT_EQ(descriptor.protocol_, "cxl");
        EXPECT_EQ(descriptor.transport_endpoint_, "client-binding");
        EXPECT_EQ(descriptor.buffer_address_,
                  reinterpret_cast<uintptr_t>(host_address) - DEFAULT_CXL_BASE);
    }
}

// Restoring a descriptor must preserve its protocol, including values this
// build does not know, so a standby snapshot from another version round-trips.
TEST(BufferProtocolTest, DescriptorProtocolsRoundTrip) {
    auto allocator = std::make_shared<DummyBufferAllocator>("seg", "endpoint");
    auto describe = [&allocator](std::string protocol, std::string endpoint) {
        AllocatedBuffer::Descriptor descriptor{};
        descriptor.size_ = 1024;
        descriptor.buffer_address_ = 0x1000;
        descriptor.protocol_ = std::move(protocol);
        descriptor.transport_endpoint_ = std::move(endpoint);
        AllocatedBuffer buffer(allocator, descriptor);
        return buffer.get_descriptor();
    };

    const auto tcp = describe("tcp", "endpoint");
    EXPECT_EQ(tcp.protocol_, "tcp");
    EXPECT_EQ(tcp.transport_endpoint_, "endpoint");

    const auto cxl = describe("cxl", "client-binding");
    EXPECT_EQ(cxl.protocol_, "cxl");
    EXPECT_EQ(cxl.transport_endpoint_, "client-binding");

    const auto unknown = describe("nvmeof", "endpoint");
    EXPECT_EQ(unknown.protocol_, "nvmeof");
    EXPECT_EQ(unknown.transport_endpoint_, "endpoint");
}

// Replacing a buffer's storage uses the protocol of the newly mounted segment,
// not the protocol stored in the old descriptor.
TEST(BufferProtocolTest, ReplacementUsesNewBuffersProtocol) {
    auto allocator =
        std::make_shared<test::TestBufferAllocator>("seg", "endpoint", 1 << 20);
    auto protocol_of = [](const Replica& replica) {
        return replica.get_descriptor()
            .get_memory_descriptor()
            .buffer_descriptor.protocol_;
    };

    // An ordinary memory replica keeps plain TCP across a replacement.
    Replica tcp_replica(allocator->allocate(1024), ReplicaStatus::COMPLETE);
    ASSERT_TRUE(tcp_replica.replace_memory_buffer(allocator->allocate(1024)));
    EXPECT_EQ(protocol_of(tcp_replica), "tcp");

    // A restored descriptor does not override the newly mounted protocol.
    auto unknown_allocator =
        std::make_shared<DummyBufferAllocator>("seg", "endpoint");
    AllocatedBuffer::Descriptor unknown{};
    unknown.size_ = 1024;
    unknown.buffer_address_ = 0x1000;
    unknown.protocol_ = "nvmeof";
    unknown.transport_endpoint_ = "endpoint";
    Replica unknown_replica(
        std::make_unique<AllocatedBuffer>(unknown_allocator, unknown),
        ReplicaStatus::COMPLETE);
    ASSERT_TRUE(
        unknown_replica.replace_memory_buffer(allocator->allocate(1024)));
    EXPECT_EQ(protocol_of(unknown_replica), "tcp");

    // The replacement can also move from TCP to another mounted protocol.
    auto mounted_allocator = CreateBufferAllocator(
        BufferAllocatorType::OFFSET, "nvlink-segment", 0x1C0000000ULL, 1 << 20,
        "nvlink-endpoint", "nvlink");
    ASSERT_TRUE(mounted_allocator.has_value());
    ASSERT_TRUE(tcp_replica.replace_memory_buffer(
        (*mounted_allocator)->allocate(1024)));
    EXPECT_EQ(protocol_of(tcp_replica), "nvlink");
}

TEST_F(BufferAllocatorTest, BuffersAdvertiseTheirSegmentsProtocol) {
    constexpr uintptr_t kBase = 0x1C0000000ULL;
    constexpr size_t kCapacity = 16 * 1024 * 1024;
    for (auto type :
         {BufferAllocatorType::CACHELIB, BufferAllocatorType::OFFSET}) {
        auto allocator =
            CreateBufferAllocator(type, "nvlink-segment", kBase, kCapacity,
                                  "nvlink-endpoint", "nvlink");
        ASSERT_TRUE(allocator.has_value());
        EXPECT_EQ((*allocator)->getTransportProtocol(), "nvlink");
        auto buffer = (*allocator)->allocate(4096);
        ASSERT_NE(buffer, nullptr);
        EXPECT_EQ(buffer->get_descriptor().protocol_, "nvlink");
    }

    std::vector<LiveAllocation> allocations = {{0, 64}};
    auto restored = ImportOffsetBufferAllocator(
        "rdma-segment", kBase, kCapacity, "rdma-endpoint", "rdma", allocations);
    ASSERT_TRUE(restored.has_value());
    ASSERT_EQ(restored->buffers.size(), 1u);
    EXPECT_EQ(restored->buffers[0]->get_descriptor().protocol_, "rdma");
    EXPECT_FALSE(test::AllocatedBufferTestPeer::HasProtocolOverride(
        *restored->buffers[0]));
}

TEST(BufferProtocolTest, MountedProtocolsAvoidPerBufferProtocolAllocation) {
    constexpr uintptr_t kBase = 0x1C0000000ULL;
    constexpr size_t kCapacity = 16 * 1024 * 1024;

    for (const auto* protocol : {"tcp", "rdma", "nvlink", "cxl"}) {
        SCOPED_TRACE(protocol);
        for (auto type :
             {BufferAllocatorType::CACHELIB, BufferAllocatorType::OFFSET}) {
            auto allocator = CreateBufferAllocator(
                type, "seg", kBase, kCapacity, "endpoint", protocol);
            ASSERT_TRUE(allocator.has_value());
            auto buffer = (*allocator)->allocate(4096);
            ASSERT_NE(buffer, nullptr);
            EXPECT_FALSE(
                test::AllocatedBufferTestPeer::HasProtocolOverride(*buffer));
            const auto descriptor = buffer->get_descriptor();
            EXPECT_EQ(descriptor.protocol_, protocol);
            EXPECT_EQ(descriptor.transport_endpoint_, "endpoint");
        }
    }

    // Restoring a descriptor whose protocol matches the allocator avoids an
    // override allocation; CXL and mismatched descriptors retain one.
    auto rdma_allocator =
        CreateBufferAllocator(BufferAllocatorType::OFFSET, "rdma-seg", kBase,
                              kCapacity, "rdma-endpoint", "rdma");
    ASSERT_TRUE(rdma_allocator.has_value());
    AllocatedBuffer::Descriptor matching{};
    matching.size_ = 1024;
    matching.buffer_address_ = kBase;
    matching.protocol_ = "rdma";
    matching.transport_endpoint_ = "rdma-endpoint";
    AllocatedBuffer matching_buf(*rdma_allocator, matching);
    EXPECT_FALSE(
        test::AllocatedBufferTestPeer::HasProtocolOverride(matching_buf));
    EXPECT_EQ(matching_buf.get_descriptor().protocol_, "rdma");

    AllocatedBuffer::Descriptor mismatched = matching;
    mismatched.protocol_ = "nvmeof";
    AllocatedBuffer mismatched_buf(*rdma_allocator, mismatched);
    EXPECT_TRUE(
        test::AllocatedBufferTestPeer::HasProtocolOverride(mismatched_buf));
    EXPECT_EQ(mismatched_buf.get_descriptor().protocol_, "nvmeof");

    auto cxl_cachelib = CreateBufferAllocator(BufferAllocatorType::CACHELIB,
                                              "cxl-seg", DEFAULT_CXL_BASE,
                                              kCapacity, "cxl-endpoint", "cxl");
    ASSERT_TRUE(cxl_cachelib.has_value());
    auto unconverted = (*cxl_cachelib)->allocate(4096);
    ASSERT_NE(unconverted, nullptr);
    EXPECT_FALSE(
        test::AllocatedBufferTestPeer::HasProtocolOverride(*unconverted));
    // Releasing an unconverted buffer on a CXL CacheLib segment frees the
    // original host address rather than adding DEFAULT_CXL_BASE.
    unconverted.reset();

    auto converted = (*cxl_cachelib)->allocate(4096);
    ASSERT_NE(converted, nullptr);
    converted->change_to_cxl("client-binding");
    EXPECT_TRUE(test::AllocatedBufferTestPeer::HasProtocolOverride(*converted));
    EXPECT_EQ(converted->get_descriptor().protocol_, "cxl");
    EXPECT_EQ(converted->get_descriptor().transport_endpoint_,
              "client-binding");
    converted.reset();
}

TEST(BufferProtocolTest, AllocatedBufferLayoutDropsDeadFields) {
    static_assert(!std::is_copy_constructible_v<AllocatedBuffer> &&
                  !std::is_move_constructible_v<AllocatedBuffer> &&
                  !std::is_copy_assignable_v<AllocatedBuffer> &&
                  !std::is_move_assignable_v<AllocatedBuffer>);
    // Expect weak_ptr (16) + SegmentLifetime (16) + ptr (8) + size (8) +
    // unique_ptr (8) + OffsetAllocation (8) = 64 B on LP64.
    if constexpr (sizeof(void*) == 8) {
        EXPECT_LE(sizeof(AllocatedBuffer), 64u);
    }
}

TEST_F(BufferAllocatorTest, OffsetBufferDestroyedAfterAllocatorTeardownIsSafe) {
    constexpr size_t kCapacity = 16 * 1024 * 1024;
    std::vector<std::unique_ptr<AllocatedBuffer>> surviving_buffers;
    {
        auto allocator = std::make_shared<OffsetBufferAllocator>(
            "teardown-order-seg", 0x160000000ULL, kCapacity, "127.0.0.1:50051",
            "tcp");
        for (int i = 0; i < 16; ++i) {
            auto buf = allocator->allocate(4096);
            ASSERT_NE(buf, nullptr);
            EXPECT_TRUE(buf->isAllocatorValid());
            surviving_buffers.push_back(std::move(buf));
        }
        EXPECT_EQ(allocator->size(), 16u * 4096u);
    }
    // Allocator is now destroyed; surviving buffers observe an expired
    // allocator and tear down cleanly without dereferencing freed state.
    for (const auto& buf : surviving_buffers) {
        EXPECT_FALSE(buf->isAllocatorValid());
        EXPECT_EQ(buf->getAllocator(), nullptr);
    }
    surviving_buffers.clear();
}

TEST_F(BufferAllocatorTest, OffsetBufferReclaimsOnFreeAndCxlConversion) {
    constexpr size_t kCapacity = 16 * 1024 * 1024;
    auto allocator = std::make_shared<OffsetBufferAllocator>(
        "reclaim-cxl-seg", DEFAULT_CXL_BASE, kCapacity, "cxl-endpoint", "cxl");
    const auto internal = allocator->getOffsetAllocator();

    auto b1 = allocator->allocate(4096);
    auto b2 = allocator->allocate(8192);
    ASSERT_NE(b1, nullptr);
    ASSERT_NE(b2, nullptr);
    EXPECT_EQ(internal->get_metrics().allocated_num_, 2u);
    EXPECT_EQ(internal->get_metrics().allocated_size_, 4096u + 8192u);

    // CXL conversion rewrites buffer_ptr_, which must not affect freeing via
    // the bare OffsetAllocation slot.
    b1->change_to_cxl("client-cxl-seg");
    b1.reset();
    EXPECT_EQ(internal->get_metrics().allocated_num_, 1u);
    EXPECT_EQ(internal->get_metrics().allocated_size_, 8192u);

    b2.reset();
    EXPECT_EQ(internal->get_metrics().allocated_num_, 0u);
    EXPECT_EQ(internal->get_metrics().allocated_size_, 0u);
    EXPECT_EQ(allocator->size(), 0u);
    EXPECT_EQ(allocator->getLargestFreeRegion(), kCapacity);
}

TEST_F(BufferAllocatorTest,
       OffsetDeallocateIgnoresDescriptorBufferAndForeignOwner) {
    constexpr size_t kCapacity = 16 * 1024 * 1024;
    auto alloc_a = std::make_shared<OffsetBufferAllocator>(
        "owner-a", 0x170000000ULL, kCapacity, "127.0.0.1:50051", "tcp");
    auto alloc_b = std::make_shared<OffsetBufferAllocator>(
        "owner-b", 0x180000000ULL, kCapacity, "127.0.0.1:50052", "tcp");

    auto live_a = alloc_a->allocate(4096);
    auto live_b = alloc_b->allocate(8192);
    ASSERT_NE(live_a, nullptr);
    ASSERT_NE(live_b, nullptr);

    // Descriptor-restored buffer holds sentinel NO_SPACE and must not subtract
    // from live usage when destroyed or passed to deallocate().
    {
        AllocatedBuffer::Descriptor desc = live_a->get_descriptor();
        AllocatedBuffer restored(alloc_a, desc);
        alloc_a->deallocate(&restored);
    }
    EXPECT_EQ(alloc_a->size(), 4096u);
    EXPECT_EQ(alloc_a->getOffsetAllocator()->get_metrics().allocated_num_, 1u);

    // Passing alloc_a's buffer to alloc_b->deallocate() must be ignored.
    alloc_b->deallocate(live_a.get());
    EXPECT_EQ(alloc_a->size(), 4096u);
    EXPECT_EQ(alloc_b->size(), 8192u);
    EXPECT_EQ(alloc_a->getOffsetAllocator()->get_metrics().allocated_num_, 1u);
    EXPECT_EQ(alloc_b->getOffsetAllocator()->get_metrics().allocated_num_, 1u);

    // Explicit repeated deallocate() on the owning allocator followed by
    // destruction must free once and leave sibling live allocations intact.
    auto sibling_a = alloc_a->allocate(2048);
    ASSERT_NE(sibling_a, nullptr);
    alloc_a->deallocate(live_a.get());
    alloc_a->deallocate(live_a.get());
    live_a.reset();
    EXPECT_EQ(alloc_a->size(), 2048u);
    EXPECT_EQ(alloc_a->getOffsetAllocator()->get_metrics().allocated_num_, 1u);
    EXPECT_EQ(alloc_a->getOffsetAllocator()->get_metrics().allocated_size_,
              2048u);

    // Normal release on remaining owners reclaims everything cleanly.
    sibling_a.reset();
    live_b.reset();
    EXPECT_EQ(alloc_a->size(), 0u);
    EXPECT_EQ(alloc_b->size(), 0u);
    EXPECT_EQ(alloc_a->getOffsetAllocator()->get_metrics().allocated_num_, 0u);
    EXPECT_EQ(alloc_b->getOffsetAllocator()->get_metrics().allocated_num_, 0u);
}

TEST_F(BufferAllocatorTest, OffsetAllocateRollsBackRawSlotOnConstructionThrow) {
    constexpr size_t kCapacity = 16 * 1024 * 1024;
    // Stack-allocated (not managed by shared_ptr) causes shared_from_this()
    // inside OffsetBufferAllocator::allocate() to throw std::bad_weak_ptr
    // after allocateRaw() succeeds, exercising the rollback path.
    OffsetBufferAllocator unmanaged("unmanaged-seg", 0x190000000ULL, kCapacity,
                                    "127.0.0.1:50051", "tcp");
    EXPECT_EQ(unmanaged.allocate(4096), nullptr);
    EXPECT_EQ(unmanaged.size(), 0u);
    EXPECT_EQ(unmanaged.getOffsetAllocator()->get_metrics().allocated_num_, 0u);
    EXPECT_EQ(unmanaged.getOffsetAllocator()->get_metrics().allocated_size_,
              0u);
    EXPECT_EQ(unmanaged.getLargestFreeRegion(), kCapacity);
}

TEST_F(BufferAllocatorTest, StorageUsageTrackerCrossThreadAccounting) {
    auto tracker = std::make_shared<StorageUsageTracker>();
    constexpr uintptr_t kBase = 0x200000000ULL;
    constexpr size_t kCapacity = 16 * 1024 * 1024;
    constexpr size_t kAllocSize = 4096;

    // Allocate on one thread and release on another so per-thread stripes
    // receive asymmetric increments and decrements that must sum to zero.
    {
        auto allocator = std::make_shared<OffsetBufferAllocator>(
            "cross-thread-seg", kBase, kCapacity, "127.0.0.1:50051", "tcp");
        allocator->AttachUsageTracker(tracker);
        EXPECT_EQ(tracker->GetUsage().capacity_bytes, kCapacity);

        std::vector<std::unique_ptr<AllocatedBuffer>> buffers(64);
        std::thread producer([&]() {
            for (auto& buf : buffers) {
                buf = allocator->allocate(kAllocSize);
                ASSERT_NE(buf, nullptr);
            }
        });
        producer.join();
        EXPECT_EQ(tracker->GetUsage().used_bytes, buffers.size() * kAllocSize);

        std::thread consumer([&]() { buffers.clear(); });
        consumer.join();
        EXPECT_EQ(tracker->GetUsage().used_bytes, 0u);
    }
    EXPECT_EQ(tracker->GetUsage().used_bytes, 0u);
    EXPECT_EQ(tracker->GetUsage().capacity_bytes, 0u);

    // Concurrent multi-segment allocations across many threads must sum
    // accurately across stripes while live and settle to zero when released
    // from different threads.
    constexpr size_t kThreads = 16;
    constexpr size_t kBlocksPerThread = 128;
    {
        std::vector<std::shared_ptr<OffsetBufferAllocator>> allocators;
        allocators.reserve(kThreads);
        for (size_t i = 0; i < kThreads; ++i) {
            auto a = std::make_shared<OffsetBufferAllocator>(
                "sharded-seg-" + std::to_string(i),
                kBase + (i + 1) * (64ULL * 1024 * 1024), kCapacity,
                "127.0.0.1:50051", "tcp");
            a->AttachUsageTracker(tracker);
            allocators.push_back(std::move(a));
        }
        EXPECT_EQ(tracker->GetUsage().capacity_bytes, kThreads * kCapacity);

        std::vector<std::vector<std::unique_ptr<AllocatedBuffer>>> held(
            kThreads);
        std::vector<std::thread> producers;
        producers.reserve(kThreads);
        for (size_t i = 0; i < kThreads; ++i) {
            producers.emplace_back([&, i]() {
                held[i].reserve(kBlocksPerThread);
                for (size_t k = 0; k < kBlocksPerThread; ++k) {
                    auto buf = allocators[i]->allocate(kAllocSize);
                    ASSERT_NE(buf, nullptr);
                    held[i].push_back(std::move(buf));
                }
            });
        }
        for (auto& w : producers) {
            w.join();
        }
        EXPECT_EQ(tracker->GetUsage().used_bytes,
                  kThreads * kBlocksPerThread * kAllocSize);

        // Release each batch from a fresh set of threads so decrements land on
        // different per-thread stripes than the producers.
        std::vector<std::thread> consumers;
        consumers.reserve(kThreads);
        for (size_t i = 0; i < kThreads; ++i) {
            consumers.emplace_back(
                [&, idx = (i + 1) % kThreads]() { held[idx].clear(); });
        }
        for (auto& w : consumers) {
            w.join();
        }
        EXPECT_EQ(tracker->GetUsage().used_bytes, 0u);
    }
    EXPECT_EQ(tracker->GetUsage().used_bytes, 0u);
    EXPECT_EQ(tracker->GetUsage().capacity_bytes, 0u);
}

TEST_F(BufferAllocatorTest,
       StorageUsageTrackerDetachUnderConcurrentDeallocations) {
    auto tracker = std::make_shared<StorageUsageTracker>();
    constexpr uintptr_t kBase = 0x300000000ULL;
    constexpr size_t kCapacity = 16 * 1024 * 1024;
    constexpr size_t kAllocSize = 4096;
    constexpr size_t kNumBuffers = 512;

    {
        auto allocator = std::make_shared<OffsetBufferAllocator>(
            "detach-seg", kBase, kCapacity, "127.0.0.1:50051", "tcp");
        allocator->AttachUsageTracker(tracker);
        ASSERT_EQ(tracker->GetUsage().capacity_bytes, kCapacity);

        std::vector<std::unique_ptr<AllocatedBuffer>> buffers;
        buffers.reserve(kNumBuffers);
        for (size_t i = 0; i < kNumBuffers; ++i) {
            auto buf = allocator->allocate(kAllocSize);
            ASSERT_NE(buf, nullptr);
            buffers.push_back(std::move(buf));
        }
        EXPECT_EQ(tracker->GetUsage().used_bytes, kNumBuffers * kAllocSize);

        // Detach concurrently while buffers in the first half are released on
        // another thread; neither side may lose or double-count deltas.
        std::thread releaser([&]() {
            for (size_t i = 0; i < kNumBuffers / 2; ++i) {
                buffers[i].reset();
            }
        });
        allocator->DetachUsageTracker();
        releaser.join();

        EXPECT_EQ(tracker->GetUsage().capacity_bytes, 0u);
        EXPECT_EQ(tracker->GetUsage().used_bytes, 0u);
        EXPECT_EQ(allocator->size(), (kNumBuffers / 2) * kAllocSize);

        buffers.clear();
        EXPECT_EQ(tracker->GetUsage().used_bytes, 0u);
        EXPECT_EQ(tracker->GetUsage().capacity_bytes, 0u);
    }
    EXPECT_EQ(tracker->GetUsage().capacity_bytes, 0u);
    EXPECT_EQ(tracker->GetUsage().used_bytes, 0u);
}

TEST_F(BufferAllocatorTest,
       StorageUsageTrackerFirstAttachUnderConcurrentAllocations) {
    auto tracker = std::make_shared<StorageUsageTracker>();
    constexpr uintptr_t kBase = 0x400000000ULL;
    constexpr size_t kCapacity = 16 * 1024 * 1024;
    constexpr size_t kAllocSize = 4096;
    constexpr size_t kIterations = 1024;

    {
        auto allocator = std::make_shared<OffsetBufferAllocator>(
            "first-attach-seg", kBase, kCapacity, "127.0.0.1:50051", "tcp");

        std::atomic<bool> worker_started{false};
        std::atomic<bool> attach_done{false};
        std::vector<std::unique_ptr<AllocatedBuffer>> retained;
        retained.reserve(kIterations / 2);

        std::thread worker([&]() {
            worker_started.store(true, std::memory_order_release);
            for (size_t i = 0; i < kIterations; ++i) {
                auto buf = allocator->allocate(kAllocSize);
                ASSERT_NE(buf, nullptr);
                if (i % 2 == 0) {
                    retained.push_back(std::move(buf));
                }
            }
            while (!attach_done.load(std::memory_order_acquire)) {
                auto buf = allocator->allocate(kAllocSize);
                ASSERT_NE(buf, nullptr);
            }
        });

        while (!worker_started.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        allocator->AttachUsageTracker(tracker);
        attach_done.store(true, std::memory_order_release);
        worker.join();

        const auto usage = tracker->GetUsage();
        EXPECT_EQ(usage.capacity_bytes, kCapacity);
        EXPECT_EQ(usage.used_bytes, allocator->size());
        EXPECT_EQ(usage.used_bytes, (kIterations / 2) * kAllocSize);

        retained.clear();
        EXPECT_EQ(tracker->GetUsage().used_bytes, 0u);
    }
    EXPECT_EQ(tracker->GetUsage().capacity_bytes, 0u);
    EXPECT_EQ(tracker->GetUsage().used_bytes, 0u);
}

}  // namespace mooncake

int main(int argc, char** argv) {
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
