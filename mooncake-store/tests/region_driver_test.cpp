#include "segment/region_driver.h"

#include <gtest/gtest.h>

#include <cstdint>
#include <vector>

#include "master_metric_manager.h"

namespace mooncake {
namespace {

constexpr size_t kRegionSize = 16U * 1024 * 1024;

RegionResourceSpec MakeSpec(uintptr_t base = 0x100000000ULL) {
    return {generate_uuid(), "memory",          base,
            kRegionSize,     "memory-endpoint", "rdma"};
}

std::unique_ptr<RegionDriver> CreateTestDriver(RegionKind kind) {
    RegionDriverConfig config;
    config.memory_allocator = BufferAllocatorType::OFFSET;
    if (kind == RegionKind::CXL) {
        config.cxl = CxlRegionDriverConfig{"cxl-test", kRegionSize};
    }
    if (kind == RegionKind::NOF) {
        config.enable_nof = true;
    }
    auto drivers = CreateRegionDrivers(config);
    if (!drivers) {
        return nullptr;
    }
    auto driver = drivers->extract(kind);
    return driver.empty() ? nullptr : std::move(driver.mapped());
}

TEST(RegionDriverTest, OpenInsertsResourceAndRejectsDuplicateId) {
    auto driver = CreateTestDriver(RegionKind::HOST_MEMORY);
    ASSERT_NE(driver, nullptr);
    const auto spec = MakeSpec();

    auto opened = driver->Open(spec);
    ASSERT_TRUE(opened.has_value());
    auto* resource = driver->GetResource(spec.id);
    ASSERT_NE(resource, nullptr);
    EXPECT_EQ(*opened, resource);

    auto duplicate = driver->Open(spec);
    ASSERT_FALSE(duplicate.has_value());
    EXPECT_EQ(duplicate.error(), ErrorCode::SEGMENT_ALREADY_EXISTS);
    EXPECT_EQ(driver->GetResource(spec.id), resource);
}

TEST(RegionDriverTest, RestoreInputValidatesEndpointBoundsAndPreservesOrder) {
    const auto spec = MakeSpec(0x200000000ULL);
    std::vector<AllocatedBuffer::Descriptor> descriptors{
        {4096, spec.base + 8192, "tcp", spec.transport_endpoint},
        {4096, spec.base, "tcp", spec.transport_endpoint}};
    auto allocations = BuildRegionLiveAllocations(spec, descriptors);
    ASSERT_TRUE(allocations.has_value());
    ASSERT_EQ(allocations->size(), 2U);
    EXPECT_EQ((*allocations)[0].offset_from_base, 8192U);
    EXPECT_EQ((*allocations)[1].offset_from_base, 0U);

    auto bad_endpoint = descriptors;
    bad_endpoint[0].transport_endpoint_ = "other";
    EXPECT_EQ(BuildRegionLiveAllocations(spec, bad_endpoint).error(),
              ErrorCode::INVALID_PARAMS);
    auto segment_name_alias = descriptors;
    segment_name_alias[0].transport_endpoint_ = spec.name;
    EXPECT_EQ(BuildRegionLiveAllocations(spec, segment_name_alias).error(),
              ErrorCode::INVALID_PARAMS);
    auto out_of_bounds = descriptors;
    out_of_bounds[0].buffer_address_ = spec.base + spec.size - 1024;
    EXPECT_EQ(BuildRegionLiveAllocations(spec, out_of_bounds).error(),
              ErrorCode::INVALID_PARAMS);
}

TEST(RegionDriverTest, OpenedRegionAllocatesBuffersWithItsProtocol) {
    auto driver = CreateTestDriver(RegionKind::HOST_MEMORY);
    ASSERT_NE(driver, nullptr);
    auto spec = MakeSpec();
    spec.transport_protocol = "nvlink";
    auto opened = driver->Open(spec);
    ASSERT_TRUE(opened.has_value());

    auto buffer = (*opened)->candidate->Allocate(4096);
    ASSERT_NE(buffer, nullptr);
    EXPECT_EQ(buffer->get_descriptor().protocol_, "nvlink");
}

TEST(RegionDriverTest, MemoryOpenSetsLocalityWhileCxlLeavesSharedUntouched) {
    SegmentLocality locality{3, {"mlx5_0"}};
    {
        auto driver = CreateTestDriver(RegionKind::HOST_MEMORY);
        ASSERT_NE(driver, nullptr);
        auto spec = MakeSpec();
        spec.locality = locality;
        auto opened = driver->Open(spec);
        ASSERT_TRUE(opened.has_value());
        EXPECT_EQ((*opened)->allocator()->GetLocality(), locality);
    }
    {
        auto driver = CreateTestDriver(RegionKind::CXL);
        ASSERT_NE(driver, nullptr);
        RegionResourceSpec spec{generate_uuid(), "binding",   0,
                                kRegionSize,     "transport", "cxl",
                                nullptr,         locality};
        auto opened = driver->Open(spec);
        ASSERT_TRUE(opened.has_value());
        EXPECT_EQ(driver->GetSharedAllocator()->GetLocality(), std::nullopt);
    }
}

TEST(RegionDriverTest, CxlCandidateProducesCxlDescriptors) {
    auto driver = CreateTestDriver(RegionKind::CXL);
    ASSERT_NE(driver, nullptr);
    RegionResourceSpec spec{generate_uuid(), "binding",   0,
                            kRegionSize,     "transport", "cxl"};
    auto opened = driver->Open(spec);
    ASSERT_TRUE(opened.has_value());

    auto buffer = (*opened)->candidate->Allocate(4096);
    ASSERT_NE(buffer, nullptr);
    const auto descriptor = buffer->get_descriptor();
    EXPECT_EQ(descriptor.protocol_, "cxl");
    EXPECT_EQ(descriptor.transport_endpoint_, spec.transport_endpoint);
}

TEST(RegionDriverTest, CxlDriverOwnsCapacityMetricLifetime) {
    constexpr char kCxlPath[] = "region-driver-cxl-metric";
    auto& metrics = MasterMetricManager::instance();
    const int64_t total_before = metrics.get_total_mem_capacity();
    const int64_t segment_before =
        metrics.get_segment_total_mem_capacity(kCxlPath);

    {
        RegionDriverConfig config;
        config.cxl = CxlRegionDriverConfig{kCxlPath, kRegionSize};
        auto drivers = CreateRegionDrivers(config);
        ASSERT_TRUE(drivers.has_value());
        EXPECT_EQ(metrics.get_total_mem_capacity(),
                  total_before + static_cast<int64_t>(kRegionSize));
        EXPECT_EQ(metrics.get_segment_total_mem_capacity(kCxlPath),
                  segment_before + static_cast<int64_t>(kRegionSize));
    }

    EXPECT_EQ(metrics.get_total_mem_capacity(), total_before);
    EXPECT_EQ(metrics.get_segment_total_mem_capacity(kCxlPath), segment_before);
}

TEST(RegionDriverTest, InvalidCxlConfigIsReturnedExplicitly) {
    RegionDriverConfig config;
    config.cxl =
        CxlRegionDriverConfig{"cxl-test", facebook::cachelib::Slab::kSize + 1};

    auto drivers = CreateRegionDrivers(config);
    ASSERT_FALSE(drivers.has_value());
    EXPECT_EQ(drivers.error(), ErrorCode::INVALID_PARAMS);
}

TEST(RegionDriverTest, NoFDriverSupportsZeroBaseAndProducesNoFDescriptors) {
    auto driver = CreateTestDriver(RegionKind::NOF);
    ASSERT_NE(driver, nullptr);
    EXPECT_EQ(driver->GetSharedAllocator(), nullptr);

    RegionResourceSpec spec{generate_uuid(), "nof-region",   0,
                            kRegionSize,     "nvmeof://ns0", "nvmeof"};
    auto opened = driver->Open(spec);
    ASSERT_TRUE(opened.has_value());
    EXPECT_EQ((*opened)->candidate->Kind(), AllocationCandidateKind::NOF);

    auto* resource = driver->GetResource(spec.id);
    ASSERT_NE(resource, nullptr);
    EXPECT_EQ(*opened, resource);
    auto buffer = resource->candidate->Allocate(4096);
    ASSERT_NE(buffer, nullptr);
    EXPECT_TRUE(buffer->isAllocatorValid());
    EXPECT_TRUE(buffer->isAvailable());
    const auto descriptor = buffer->get_descriptor();
    EXPECT_EQ(descriptor.protocol_, "nvmeof");
    EXPECT_EQ(descriptor.transport_endpoint_, spec.transport_endpoint);

    RegionResourceSpec invalid_spec{generate_uuid(), "",      0, kRegionSize,
                                    "nvmeof://ns1",  "nvmeof"};
    auto invalid = driver->Open(invalid_spec);
    EXPECT_FALSE(invalid.has_value());
    EXPECT_EQ(invalid.error(), ErrorCode::INVALID_PARAMS);

    ASSERT_TRUE(driver->Erase(spec.id));
    EXPECT_FALSE(buffer->isAllocatorValid());
    EXPECT_FALSE(buffer->isAvailable());
}

TEST(RegionDriverTest, CxlDriverProvidesSharedAllocator) {
    auto host_driver = CreateTestDriver(RegionKind::HOST_MEMORY);
    auto cxl_driver = CreateTestDriver(RegionKind::CXL);
    ASSERT_NE(host_driver, nullptr);
    ASSERT_NE(cxl_driver, nullptr);
    EXPECT_EQ(host_driver->GetSharedAllocator(), nullptr);
    EXPECT_NE(cxl_driver->GetSharedAllocator(), nullptr);
}

}  // namespace
}  // namespace mooncake
