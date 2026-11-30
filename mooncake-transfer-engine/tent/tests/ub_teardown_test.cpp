// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include <gtest/gtest.h>
#include <sys/mman.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <memory>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "tent/thirdparty/nlohmann/json.h"
#include "tent/transport/ub/buffers.h"
#include "tent/transport/ub/context.h"
#include "tent/transport/ub/endpoint.h"
#include "tent/transport/ub/endpoint_store.h"
#include "tent/transport/ub/topology_attrs.h"

namespace mooncake::tent::ub {
namespace {

SegmentDescriptor makeDescriptor(uint64_t address, uint64_t length) {
    return SegmentDescriptor{
        SegmentDescriptor::kSchemaVersion, 1, 16,
        std::to_string(address) + ":" + std::to_string(length)};
}

DeviceInfo makeDevice(int index) {
    DeviceInfo device;
    device.topology_name = "ub:test:" + std::to_string(index);
    device.native_device_name = "test" + std::to_string(index);
    device.eid_index = static_cast<uint32_t>(index);
    device.eid = "0001:0002:0003:0004:0005:0006:0007:0008";
    device.active = true;
    device.capabilities.max_jfc = 16;
    return device;
}

TEST(UbTopologyAttributes, EncoderPreservesHardwareNeutralMap) {
    auto device = makeDevice(2);
    device.active = false;
    std::unordered_map<std::string, std::string> attributes{
        {"vendor.future_attribute", "preserved"}};
    encodeTopologyDeviceAttributes(device, 7, attributes);

    EXPECT_EQ(attributes.at(std::string(kTopologyNativeNameAttr)),
              device.native_device_name);
    EXPECT_EQ(attributes.at(std::string(kTopologyDeviceIndexAttr)), "7");
    EXPECT_EQ(attributes.at(std::string(kTopologyEidIndexAttr)), "2");
    EXPECT_EQ(attributes.at(std::string(kTopologyEidAttr)), device.eid);
    EXPECT_EQ(attributes.at(std::string(kTopologyDiscoveryActiveAttr)),
              "false");
    EXPECT_EQ(attributes.at("vendor.future_attribute"), "preserved");
}

class FakeContext final : public Context {
   public:
    explicit FakeContext(DeviceInfo device) : device_(std::move(device)) {}

    bool valid() const noexcept override { return valid_; }
    const DeviceInfo& deviceInfo() const noexcept override { return device_; }
    int asyncFd() const noexcept override { return -1; }
    void close() noexcept { valid_ = false; }

   private:
    DeviceInfo device_;
    bool valid_{true};
};

class FakeJfc final : public Jfc {
   public:
    bool valid() const noexcept override { return valid_; }
    int eventFd() const noexcept override { return -1; }
    void close() noexcept { valid_ = false; }

   private:
    bool valid_{true};
};

class FakeLocalSegment final : public LocalSegment {
   public:
    FakeLocalSegment(uint64_t address, uint64_t length)
        : address_(address),
          length_(length),
          descriptor_(makeDescriptor(address, length)) {}

    bool valid() const noexcept override { return valid_; }
    uint64_t address() const noexcept override { return address_; }
    uint64_t length() const noexcept override { return length_; }
    const SegmentDescriptor& descriptor() const noexcept override {
        return descriptor_;
    }
    void close() noexcept { valid_ = false; }

   private:
    uint64_t address_;
    uint64_t length_;
    SegmentDescriptor descriptor_;
    bool valid_{true};
};

class FakeRemoteSegment final : public RemoteSegment {
   public:
    explicit FakeRemoteSegment(SegmentDescriptor descriptor)
        : descriptor_(std::move(descriptor)) {}

    bool valid() const noexcept override { return valid_; }
    uint64_t address() const noexcept override { return 0x1000; }
    uint64_t length() const noexcept override { return 0x1000; }
    const SegmentDescriptor& descriptor() const noexcept override {
        return descriptor_;
    }
    void close() noexcept { valid_ = false; }

   private:
    SegmentDescriptor descriptor_;
    bool valid_{true};
};

class FakeJetty final : public Jetty {
   public:
    bool valid() const noexcept override { return valid_; }
    uint32_t id() const noexcept override { return 1; }
    uint32_t uasid() const noexcept override { return 0; }
    void close() noexcept { valid_ = false; }

   private:
    bool valid_{true};
};

class FailOnceAdapter final : public UrmaAdapter {
   public:
    bool available() const noexcept override { return true; }
    uint32_t nativeApiVersion() const noexcept override { return 1; }
    size_t nativeSegmentDescriptorSize() const noexcept override { return 16; }

    Status initialize() override { return Status::OK(); }
    Status shutdown() override { return Status::OK(); }
    Status discoverDevices(std::vector<DeviceInfo>& devices) override {
        devices = {makeDevice(0), makeDevice(1)};
        return Status::OK();
    }

    Status openContext(const DeviceInfo& device, ContextPtr& context) override {
        context = std::make_shared<FakeContext>(device);
        ++live_contexts;
        return Status::OK();
    }
    Status closeContext(ContextPtr& context) override {
        ++close_context_calls;
        if (close_context_failures > 0) {
            --close_context_failures;
            return Status::InternalError("injected close Context failure");
        }
        if (auto fake = std::dynamic_pointer_cast<FakeContext>(context)) {
            fake->close();
        }
        context.reset();
        --live_contexts;
        return Status::OK();
    }

    Status createJfc(const ContextPtr&, const JfcOptions&,
                     JfcPtr& jfc) override {
        jfc = std::make_shared<FakeJfc>();
        ++live_jfcs;
        return Status::OK();
    }
    Status deleteJfc(JfcPtr& jfc) override {
        ++delete_jfc_calls;
        if (delete_jfc_failures > 0) {
            --delete_jfc_failures;
            return Status::InternalError("injected delete JFC failure");
        }
        if (auto fake = std::dynamic_pointer_cast<FakeJfc>(jfc)) fake->close();
        jfc.reset();
        --live_jfcs;
        return Status::OK();
    }

    Status registerLocalSegment(const ContextPtr&, uint64_t address,
                                size_t length, const SegmentOptions&,
                                LocalSegmentPtr& segment) override {
        ++register_calls;
        if (fail_register_call != 0 && register_calls == fail_register_call) {
            if (partial_register_on_failure) {
                segment = std::make_shared<FakeLocalSegment>(address, length);
                ++live_local_segments;
            }
            return Status::InternalError("injected register failure");
        }
        segment = std::make_shared<FakeLocalSegment>(address, length);
        ++live_local_segments;
        return Status::OK();
    }
    Status unregisterLocalSegment(LocalSegmentPtr& segment) override {
        ++unregister_calls;
        if (unregister_failures > 0) {
            --unregister_failures;
            return Status::InternalError("injected unregister failure");
        }
        if (auto fake = std::dynamic_pointer_cast<FakeLocalSegment>(segment)) {
            fake->close();
        }
        segment.reset();
        --live_local_segments;
        return Status::OK();
    }

    Status importRemoteSegment(const ContextPtr&,
                               const SegmentDescriptor& descriptor,
                               const SegmentOptions&,
                               RemoteSegmentPtr& segment) override {
        if (import_failures > 0) {
            --import_failures;
            if (partial_import_on_failure) {
                segment = std::make_shared<FakeRemoteSegment>(descriptor);
                ++live_remote_segments;
            }
            return Status::InternalError("injected import failure");
        }
        segment = std::make_shared<FakeRemoteSegment>(descriptor);
        ++live_remote_segments;
        return Status::OK();
    }
    Status unimportRemoteSegment(RemoteSegmentPtr& segment) override {
        ++unimport_calls;
        if (unimport_failures > 0) {
            --unimport_failures;
            return Status::InternalError("injected unimport failure");
        }
        if (auto fake = std::dynamic_pointer_cast<FakeRemoteSegment>(segment)) {
            fake->close();
        }
        segment.reset();
        --live_remote_segments;
        return Status::OK();
    }

    Status createJetty(const ContextPtr&, const JfcPtr&, const JettyOptions&,
                       JettyPtr& jetty) override {
        jetty = std::make_shared<FakeJetty>();
        return Status::OK();
    }
    Status deleteJetty(JettyPtr& jetty) override {
        ++delete_jetty_calls;
        if (delete_jetty_failures > 0) {
            --delete_jetty_failures;
            return Status::InternalError("injected delete Jetty failure");
        }
        if (auto fake = std::dynamic_pointer_cast<FakeJetty>(jetty)) {
            fake->close();
        }
        jetty.reset();
        return Status::OK();
    }
    Status bindJetty(const JettyPtr&, const RemoteJettyInfo&) override {
        return Status::OK();
    }
    Status unbindJetty(const JettyPtr&) override { return Status::OK(); }
    Status resetJetty(const JettyPtr&) override { return Status::OK(); }
    Status quiesceJetty(const JettyPtr&, uint32_t,
                        std::vector<Completion>& completions) override {
        completions.clear();
        return Status::OK();
    }
    Status post(const JettyPtr&, const std::vector<WorkRequest>& requests,
                size_t& posted_count) override {
        posted_count = requests.size();
        return Status::OK();
    }
    Status poll(const JfcPtr&, size_t,
                std::vector<Completion>& completions) override {
        completions.clear();
        return Status::OK();
    }

    int close_context_failures{0};
    int delete_jfc_failures{0};
    int unregister_failures{0};
    int unimport_failures{0};
    int import_failures{0};
    int delete_jetty_failures{0};
    int fail_register_call{0};
    bool partial_register_on_failure{false};
    bool partial_import_on_failure{false};
    int close_context_calls{0};
    int delete_jfc_calls{0};
    int register_calls{0};
    int unregister_calls{0};
    int unimport_calls{0};
    int delete_jetty_calls{0};
    int live_contexts{0};
    int live_jfcs{0};
    int live_local_segments{0};
    int live_remote_segments{0};
};

UbContextPtr makeActiveContext(const std::shared_ptr<FailOnceAdapter>& adapter,
                               int topology_id, uint32_t jfc_count = 1) {
    auto context = std::make_shared<UbContext>(
        topology_id, makeDevice(topology_id), adapter);
    EXPECT_TRUE(context->initialize(jfc_count, JfcOptions{}).ok());
    return context;
}

BufferDesc makeLocalBuffer(uint64_t address) {
    BufferDesc desc;
    desc.addr = address;
    desc.length = 4096;
    desc.location = "cpu:0";
    return desc;
}

TEST(UbBufferMetadata, SingleChunkStaysV1AndV2RequiresExactCoverage) {
    UbBufferMetadata metadata;
    metadata.generation = 1;
    metadata.base = 0x1000;
    metadata.length = 4096;
    const UbBufferSegmentMetadata segment{
        0, "ub0", makeDevice(0).eid, 0,
        makeDescriptor(metadata.base, metadata.length)};
    metadata.chunks = {{0, metadata.length, {segment}}};
    std::string encoded;
    ASSERT_TRUE(encodeBufferMetadata(metadata, encoded).ok());
    const auto v1 = nlohmann::json::parse(encoded);
    EXPECT_EQ(v1.at("schema_version"), 1);
    EXPECT_TRUE(v1.contains("segments"));
    EXPECT_FALSE(v1.contains("chunks"));
    UbBufferMetadata decoded;
    ASSERT_TRUE(decodeBufferMetadata(encoded, decoded).ok());
    ASSERT_EQ(decoded.chunks.size(), 1u);
    EXPECT_EQ(decoded.chunks.front().length, metadata.length);

    metadata.chunks = {{0, 2048, {segment}}, {2048, 2048, {segment}}};
    ASSERT_TRUE(encodeBufferMetadata(metadata, encoded).ok());
    const auto v2 = nlohmann::json::parse(encoded);
    EXPECT_EQ(v2.at("schema_version"), 2);
    EXPECT_FALSE(v2.contains("segments"));
    ASSERT_TRUE(decodeBufferMetadata(encoded, decoded).ok());
    EXPECT_EQ(decoded.findChunk(metadata.base + 2047, 2), nullptr);
    for (int offset : {2047, 2049, -1}) {
        auto invalid = v2;
        invalid["chunks"][1]["offset"] = offset;
        EXPECT_FALSE(decodeBufferMetadata(invalid.dump(), decoded).ok());
    }
    auto short_tail = v2;
    short_tail["chunks"][1]["length"] = 2047;
    EXPECT_FALSE(decodeBufferMetadata(short_tail.dump(), decoded).ok());
}

TEST(UbBufferChunkPlanning, AlignsHugeTlbSeamsAndHandlesMixedMappings) {
    constexpr uint64_t k2MiB = 2ULL << 20;
    constexpr uint64_t k4KiB = 4096;
    std::vector<PlannedChunk> chunks;

    // Single chunk below cap.
    ASSERT_TRUE(planBufferChunks(0x10000, 4096, 4096, {}, chunks).ok());
    ASSERT_EQ(chunks.size(), 1u);
    EXPECT_EQ(chunks[0].base, 0x10000u);
    EXPECT_EQ(chunks[0].length, 4096u);

    // Aligned 2 MiB HugeTLB mapping rounds seams down without widening.
    const std::vector<HugePageMapping> aligned_huge{{k2MiB, 3 * k2MiB, k2MiB}};
    ASSERT_TRUE(
        planBufferChunks(k2MiB, 2 * k2MiB, k2MiB + k4KiB, aligned_huge, chunks)
            .ok());
    ASSERT_EQ(chunks.size(), 2u);
    EXPECT_EQ(chunks[0].base, k2MiB);
    EXPECT_EQ(chunks[0].length, k2MiB);
    EXPECT_EQ(chunks[1].base, 2 * k2MiB);
    EXPECT_EQ(chunks[1].length, k2MiB);

    // Cap smaller than the HugeTLB page size cannot form a valid seam.
    EXPECT_TRUE(
        planBufferChunks(k2MiB, 2 * k2MiB, k2MiB / 2, aligned_huge, chunks)
            .IsInvalidArgument());

    // Mixed normal pages followed by a 2 MiB HugeTLB mapping: a seam landing
    // inside the huge VMA snaps back to the huge VMA boundary.
    const uint64_t normal_base = k2MiB - 64 * k4KiB;
    ASSERT_TRUE(planBufferChunks(normal_base, 64 * k4KiB + 2 * k2MiB,
                                 k2MiB + k4KiB, aligned_huge, chunks)
                    .ok());
    ASSERT_EQ(chunks.size(), 3u);
    EXPECT_EQ(chunks[0].base, normal_base);
    EXPECT_EQ(chunks[0].length, 64 * k4KiB);
    EXPECT_EQ(chunks[1].base, k2MiB);
    EXPECT_EQ(chunks[1].length, k2MiB);
    EXPECT_EQ(chunks[2].base, 2 * k2MiB);
    EXPECT_EQ(chunks[2].length, k2MiB);

    // Unaligned start inside a HugeTLB mapping still aligns internal seams.
    ASSERT_TRUE(planBufferChunks(k2MiB + k4KiB, 2 * k2MiB - k4KiB, k2MiB,
                                 aligned_huge, chunks)
                    .ok());
    ASSERT_EQ(chunks.size(), 2u);
    EXPECT_EQ(chunks[0].base, k2MiB + k4KiB);
    EXPECT_EQ(chunks[0].length, k2MiB - k4KiB);
    EXPECT_EQ(chunks[1].base, 2 * k2MiB);
    EXPECT_EQ(chunks[1].length, k2MiB);
}

TEST(UbTeardown, HugeTlbSeamsRoundDownWithoutWideningRegistration) {
    constexpr size_t kPageSize = 2u << 20;
    constexpr size_t kLength = 2 * kPageSize;
    constexpr int kHuge2MiB = 21 << MAP_HUGE_SHIFT;
    void* addr =
        mmap(nullptr, kLength, PROT_READ | PROT_WRITE,
             MAP_PRIVATE | MAP_ANONYMOUS | MAP_HUGETLB | kHuge2MiB, -1, 0);
    if (addr == MAP_FAILED) GTEST_SKIP() << "No 2 MiB HugeTLB pages available";
    const std::unique_ptr<void, void (*)(void*)> mapping(
        addr, [](void* p) { munmap(p, kLength); });

    auto adapter = std::make_shared<FailOnceAdapter>();
    auto context = makeActiveContext(adapter, 0);
    auto desc = makeLocalBuffer(reinterpret_cast<uint64_t>(addr));
    desc.length = kLength;
    UbBufferManager manager(adapter, {context}, kPageSize + 4096);
    ASSERT_TRUE(manager.addBuffer(desc, MemoryOptions{}).ok());
    UbBufferMetadata metadata;
    ASSERT_TRUE(decodeBufferMetadata(desc, metadata).ok());
    ASSERT_EQ(metadata.chunks.size(), 2u);
    EXPECT_EQ(metadata.chunks.front().length, kPageSize);
    EXPECT_EQ(metadata.chunks.back().offset, kPageSize);
    EXPECT_EQ(metadata.chunks.back().length, kPageSize);
    EXPECT_TRUE(manager.removeBuffer(desc).ok());

    UbBufferManager too_small(adapter, {context}, kPageSize / 2);
    EXPECT_TRUE(too_small.addBuffer(desc, MemoryOptions{}).IsInvalidArgument());
    EXPECT_EQ(adapter->register_calls, 2);
    EXPECT_EQ(adapter->live_local_segments, 0);
    EXPECT_TRUE(context->shutdown().ok());
}

TEST(UbTeardown, RemoveBufferRetainsOwnershipAndMetadataForRetry) {
    auto adapter = std::make_shared<FailOnceAdapter>();
    auto context = makeActiveContext(adapter, 0);
    UbBufferManager manager(adapter, {context}, 1536);
    auto desc = makeLocalBuffer(0x10000);
    ASSERT_TRUE(manager.addBuffer(desc, MemoryOptions{}).ok());
    ASSERT_EQ(manager.localBufferCount(), 1u);
    ASSERT_EQ(adapter->live_local_segments, 3);
    EXPECT_EQ(desc.addr, 0x10000u);
    EXPECT_EQ(desc.length, 4096u);

    std::vector<uint64_t> chunk_ends{0xdeadbeefULL};
    ASSERT_TRUE(
        manager.localChunkEnds(desc.addr, desc.length, chunk_ends).ok());
    ASSERT_EQ(chunk_ends.size(), 3u);
    EXPECT_EQ(chunk_ends[0], 0x10000u + 1536u);
    EXPECT_EQ(chunk_ends[1], 0x10000u + 3072u);
    EXPECT_EQ(chunk_ends[2], 0x10000u + 4096u);

    adapter->unregister_failures = 1;
    EXPECT_FALSE(manager.removeBuffer(desc).ok());
    EXPECT_EQ(manager.localBufferCount(), 1u);
    EXPECT_EQ(adapter->live_local_segments, 1);
    EXPECT_TRUE(desc.transport_attrs.contains(TransportType::UB));
    EXPECT_NE(std::find(desc.transports.begin(), desc.transports.end(),
                        TransportType::UB),
              desc.transports.end());

    LocalSegmentRef local;
    EXPECT_TRUE(
        manager.findLocal(desc.addr, 1, 0, local).IsAddressNotRegistered());
    EXPECT_TRUE(manager.removeBuffer(desc).ok());
    EXPECT_TRUE(manager.removeBuffer(desc).ok());
    EXPECT_EQ(adapter->unregister_calls, 4);
    EXPECT_EQ(manager.localBufferCount(), 0u);
    EXPECT_EQ(adapter->live_local_segments, 0);
    EXPECT_FALSE(desc.transport_attrs.contains(TransportType::UB));
    EXPECT_TRUE(context->shutdown().ok());
}

TEST(UbTeardown, ClearRetainsLocalAndImportedSegmentsForRetry) {
    auto adapter = std::make_shared<FailOnceAdapter>();
    auto context = makeActiveContext(adapter, 0);
    UbBufferManager manager(adapter, {context});
    auto local = makeLocalBuffer(0x20000);
    ASSERT_TRUE(manager.addBuffer(local, MemoryOptions{}).ok());

    UbBufferMetadata metadata;
    metadata.generation = 7;
    metadata.base = 0x1000;
    metadata.length = 0x1000;
    metadata.permission = kGlobalReadWrite;
    metadata.chunks.push_back({0, metadata.length, {}});
    metadata.chunks.front().segments.push_back(UbBufferSegmentMetadata{
        9, "remote", makeDevice(9).eid, 9,
        makeDescriptor(metadata.base, metadata.length)});
    BufferDesc remote;
    remote.addr = metadata.base;
    remote.length = metadata.length;
    ASSERT_TRUE(encodeBufferMetadata(metadata,
                                     remote.transport_attrs[TransportType::UB])
                    .ok());
    ImportedSegmentRef imported;
    ASSERT_TRUE(manager
                    .importRemote(123, 0, 9, remote, Request::READ,
                                  metadata.base, 64, imported)
                    .ok());
    imported.segment.reset();
    ASSERT_EQ(manager.importedSegmentCount(), 1u);

    adapter->unregister_failures = 1;
    adapter->unimport_failures = 1;
    EXPECT_FALSE(manager.clear().ok());
    EXPECT_EQ(manager.localBufferCount(), 1u);
    EXPECT_EQ(manager.importedSegmentCount(), 1u);
    EXPECT_EQ(adapter->live_local_segments, 1);
    EXPECT_EQ(adapter->live_remote_segments, 1);

    EXPECT_TRUE(manager.clear().ok());
    EXPECT_EQ(manager.localBufferCount(), 0u);
    EXPECT_EQ(manager.importedSegmentCount(), 0u);
    EXPECT_EQ(adapter->live_local_segments, 0);
    EXPECT_EQ(adapter->live_remote_segments, 0);
    EXPECT_TRUE(context->shutdown().ok());
}

TEST(UbTeardown, NewGenerationProceedsWhileStaleImportCleanupRetries) {
    auto adapter = std::make_shared<FailOnceAdapter>();
    auto context = makeActiveContext(adapter, 0);
    UbBufferManager manager(adapter, {context});

    UbBufferMetadata metadata;
    metadata.generation = 7;
    metadata.base = 0x1000;
    metadata.length = 0x1000;
    metadata.permission = kGlobalReadWrite;
    for (uint64_t offset : {0u, 2048u}) {
        metadata.chunks.push_back(
            {offset,
             2048,
             {{9, "remote", makeDevice(9).eid, 9,
               makeDescriptor(metadata.base + offset, 2048)}}});
    }
    BufferDesc remote;
    remote.addr = metadata.base;
    remote.length = metadata.length;
    ASSERT_TRUE(encodeBufferMetadata(metadata,
                                     remote.transport_attrs[TransportType::UB])
                    .ok());

    ImportedSegmentRef old_generation;
    ASSERT_TRUE(manager
                    .importRemote(123, 0, 9, remote, Request::READ,
                                  metadata.base, 64, old_generation)
                    .ok());
    ImportedSegmentRef old_tail;
    ASSERT_TRUE(manager
                    .importRemote(123, 0, 9, remote, Request::READ,
                                  metadata.base + metadata.length / 2, 64,
                                  old_tail)
                    .ok());
    EXPECT_NE(old_generation.segment, old_tail.segment);
    EXPECT_EQ(old_generation.buffer_base, metadata.base);
    EXPECT_EQ(old_generation.buffer_length, 2048u);
    EXPECT_EQ(old_tail.buffer_base, metadata.base + 2048u);
    EXPECT_EQ(old_tail.buffer_length, 2048u);
    EXPECT_EQ(manager.importedSegmentCount(), 2u);
    old_tail.segment.reset();

    metadata.generation = 8;
    ASSERT_TRUE(encodeBufferMetadata(metadata,
                                     remote.transport_attrs[TransportType::UB])
                    .ok());
    adapter->unimport_failures = 1;
    ImportedSegmentRef new_generation;
    EXPECT_TRUE(manager
                    .importRemote(123, 0, 9, remote, Request::READ,
                                  metadata.base, 64, new_generation)
                    .ok());
    EXPECT_EQ(new_generation.generation, 8u);
    EXPECT_EQ(manager.importedSegmentCount(), 2u);
    EXPECT_EQ(adapter->live_remote_segments, 2);

    old_generation.segment.reset();
    ImportedSegmentRef reused;
    EXPECT_TRUE(manager
                    .importRemote(123, 0, 9, remote, Request::READ,
                                  metadata.base, 64, reused)
                    .ok());
    EXPECT_EQ(reused.segment, new_generation.segment);
    EXPECT_EQ(manager.importedSegmentCount(), 1u);
    EXPECT_EQ(adapter->live_remote_segments, 1);

    reused.segment.reset();
    new_generation.segment.reset();
    EXPECT_TRUE(manager.clear().ok());
    EXPECT_EQ(adapter->live_remote_segments, 0);
    EXPECT_TRUE(context->shutdown().ok());
}

TEST(UbTeardown, FailedRegistrationRollbackIsRetainedUntilClear) {
    auto adapter = std::make_shared<FailOnceAdapter>();
    auto first = makeActiveContext(adapter, 0);
    auto second = makeActiveContext(adapter, 1);
    UbBufferManager manager(adapter, {first, second}, 1536);
    auto desc = makeLocalBuffer(0x30000);
    // Fail on the second rail of chunk two, after three successful calls.
    adapter->fail_register_call = 4;
    adapter->partial_register_on_failure = true;
    adapter->unregister_failures = 1;

    EXPECT_FALSE(manager.addBuffer(desc, MemoryOptions{}).ok());
    EXPECT_FALSE(desc.transport_attrs.contains(TransportType::UB));
    EXPECT_TRUE(desc.transports.empty());
    EXPECT_EQ(manager.localBufferCount(), 0u);
    EXPECT_EQ(adapter->register_calls, 4);
    EXPECT_EQ(adapter->unregister_calls, 4);
    EXPECT_EQ(adapter->live_local_segments, 1);
    EXPECT_TRUE(manager.clear().ok());
    EXPECT_TRUE(manager.clear().ok());
    EXPECT_EQ(adapter->unregister_calls, 5);
    EXPECT_EQ(adapter->live_local_segments, 0);
    EXPECT_TRUE(first->shutdown().ok());
    EXPECT_TRUE(second->shutdown().ok());
}

TEST(UbTeardown, FailedPartialImportIsRetainedUntilClear) {
    auto adapter = std::make_shared<FailOnceAdapter>();
    auto context = makeActiveContext(adapter, 0);
    UbBufferManager manager(adapter, {context});

    UbBufferMetadata metadata;
    metadata.generation = 11;
    metadata.base = 0x1000;
    metadata.length = 0x1000;
    metadata.permission = kGlobalReadWrite;
    metadata.chunks.push_back({0, metadata.length, {}});
    metadata.chunks.front().segments.push_back(UbBufferSegmentMetadata{
        9, "remote", makeDevice(9).eid, 9,
        makeDescriptor(metadata.base, metadata.length)});
    BufferDesc remote;
    remote.addr = metadata.base;
    remote.length = metadata.length;
    ASSERT_TRUE(encodeBufferMetadata(metadata,
                                     remote.transport_attrs[TransportType::UB])
                    .ok());

    adapter->import_failures = 1;
    adapter->partial_import_on_failure = true;
    adapter->unimport_failures = 1;
    ImportedSegmentRef imported;
    EXPECT_FALSE(manager
                     .importRemote(456, 0, 9, remote, Request::READ,
                                   metadata.base, 64, imported)
                     .ok());
    EXPECT_EQ(manager.importedSegmentCount(), 0u);
    EXPECT_EQ(adapter->live_remote_segments, 1);

    EXPECT_TRUE(manager.clear().ok());
    EXPECT_EQ(adapter->live_remote_segments, 0);
    EXPECT_TRUE(context->shutdown().ok());
}

TEST(UbTeardown, ContextShutdownRetainsFailedJfcBeforeClosingContext) {
    auto adapter = std::make_shared<FailOnceAdapter>();
    auto context = makeActiveContext(adapter, 0);
    adapter->delete_jfc_failures = 1;

    EXPECT_FALSE(context->shutdown().ok());
    EXPECT_EQ(context->state(), UbContext::State::kDraining);
    EXPECT_EQ(context->jfcs().size(), 1u);
    EXPECT_TRUE(context->handle());
    EXPECT_EQ(adapter->close_context_calls, 0);
    EXPECT_EQ(adapter->live_jfcs, 1);

    EXPECT_TRUE(context->shutdown().ok());
    EXPECT_EQ(context->state(), UbContext::State::kClosed);
    EXPECT_TRUE(context->jfcs().empty());
    EXPECT_FALSE(context->handle());
    EXPECT_EQ(adapter->close_context_calls, 1);
    EXPECT_EQ(adapter->live_jfcs, 0);
    EXPECT_EQ(adapter->live_contexts, 0);
}

TEST(UbTeardown, ContextShutdownRetainsContextAfterCloseFailure) {
    auto adapter = std::make_shared<FailOnceAdapter>();
    auto context = makeActiveContext(adapter, 0);
    adapter->close_context_failures = 1;

    EXPECT_FALSE(context->shutdown().ok());
    EXPECT_EQ(context->state(), UbContext::State::kDraining);
    EXPECT_TRUE(context->jfcs().empty());
    EXPECT_TRUE(context->handle());
    EXPECT_EQ(adapter->live_contexts, 1);

    EXPECT_TRUE(context->shutdown().ok());
    EXPECT_EQ(context->state(), UbContext::State::kClosed);
    EXPECT_FALSE(context->handle());
    EXPECT_EQ(adapter->live_contexts, 0);
}

TEST(UbTeardown, ContextRequiresCleanupDrainAndEveryJfcBeforeRecovery) {
    auto adapter = std::make_shared<FailOnceAdapter>();
    auto context = makeActiveContext(adapter, 0, 2);

    context->addInflight(64);
    EXPECT_TRUE(context->markUnavailable());
    EXPECT_FALSE(context->markUnavailable());
    EXPECT_EQ(context->state(), UbContext::State::kFailed);
    EXPECT_FALSE(context->recordPollSuccess(0, 0));
    context->completeFailureCleanup();
    EXPECT_FALSE(context->recordPollSuccess(0, 0));
    context->removeInflight(64);
    EXPECT_FALSE(context->recordPollSuccess(0, 0));
    EXPECT_TRUE(context->recordPollSuccess(1, 0));
    EXPECT_TRUE(context->active());
    EXPECT_EQ(context->recoveryCount(), 1u);
    EXPECT_TRUE(context->shutdown().ok());
}

TEST(UbTeardown, NewPollErrorInvalidatesEarlierJfcHealth) {
    auto adapter = std::make_shared<FailOnceAdapter>();
    auto context = makeActiveContext(adapter, 0, 2);

    ASSERT_TRUE(context->markUnavailable());
    const uint64_t failure_started_ns = context->failureStartedNs();
    ASSERT_NE(failure_started_ns, 0U);
    context->completeFailureCleanup();
    EXPECT_FALSE(context->recordPollSuccess(0, 0));
    EXPECT_FALSE(context->markUnavailable());
    EXPECT_EQ(context->failureStartedNs(), failure_started_ns);
    EXPECT_FALSE(context->recordPollSuccess(1, 0));
    EXPECT_TRUE(context->recordPollSuccess(0, 0));
    EXPECT_TRUE(context->active());
    EXPECT_TRUE(context->shutdown().ok());
}

TEST(UbTeardown, EndpointStoreUnpublishesEveryEndpointForFailedDevice) {
    auto adapter = std::make_shared<FailOnceAdapter>();
    auto context = makeActiveContext(adapter, 0);
    EndpointStore store(adapter, 8, 1);
    std::shared_ptr<UbEndpoint> first;
    std::shared_ptr<UbEndpoint> second;
    ASSERT_TRUE(store
                    .getOrCreate(UbEndpointKey{0, 123, 8, "peer/ub:test:8"},
                                 context, first)
                    .ok());
    ASSERT_TRUE(store
                    .getOrCreate(UbEndpointKey{0, 123, 9, "peer/ub:test:9"},
                                 context, second)
                    .ok());
    ASSERT_EQ(store.size(), 2u);

    UbBootstrapDesc peer;
    peer.protocol_version = 1;
    peer.local_eid = makeDevice(8).eid;
    peer.endpoint_generation = 7;
    peer.jetty_ids = {11};
    ASSERT_TRUE(first->bind(peer).ok());
    ASSERT_TRUE(first->tryAcquireOutstanding(64));

    EXPECT_TRUE(context->markUnavailable());
    EXPECT_TRUE(store.retireLocalDevice(0).IsTooManyRequests());
    EXPECT_EQ(store.size(), 0u);
    EXPECT_EQ(first->state(), UbEndpoint::State::kDestroying);
    EXPECT_EQ(second->state(), UbEndpoint::State::kDestroyed);
    EXPECT_FALSE(context->recordPollSuccess(0, 0));

    adapter->delete_jetty_failures = 2;
    first->releaseOutstanding(64);
    EXPECT_EQ(first->state(), UbEndpoint::State::kDestroying);
    EXPECT_FALSE(store.retireLocalDevice(0).ok());
    EXPECT_TRUE(store.retireLocalDevice(0).ok());
    context->completeFailureCleanup();
    EXPECT_TRUE(context->recordPollSuccess(0, 0));
    EXPECT_EQ(first->state(), UbEndpoint::State::kDestroyed);
    EXPECT_TRUE(store.clear().ok());
    EXPECT_TRUE(context->shutdown().ok());
}

TEST(UbTeardown, EndpointRetireRetainsJettyAfterDeleteFailure) {
    auto adapter = std::make_shared<FailOnceAdapter>();
    auto context = makeActiveContext(adapter, 0);
    auto endpoint = std::make_shared<UbEndpoint>(
        UbEndpointKey{0, 123, 9, "peer/ub:test:9"}, context, adapter, 1);
    ASSERT_TRUE(endpoint->prepare().ok());
    ASSERT_EQ(endpoint->state(), UbEndpoint::State::kPrepared);
    ASSERT_EQ(endpoint->jettyCount(), 1u);

    adapter->delete_jetty_failures = 1;
    EXPECT_FALSE(endpoint->retire().ok());
    EXPECT_EQ(endpoint->state(), UbEndpoint::State::kDestroying);
    EXPECT_EQ(endpoint->jettyCount(), 1u);
    EXPECT_TRUE(endpoint->jetty(0));

    EXPECT_TRUE(endpoint->retire().ok());
    EXPECT_EQ(endpoint->state(), UbEndpoint::State::kDestroyed);
    EXPECT_EQ(endpoint->jettyCount(), 0u);
    EXPECT_EQ(adapter->delete_jetty_calls, 2);
    endpoint.reset();
    EXPECT_TRUE(context->shutdown().ok());
}

TEST(UbTeardown, EndpointStoreReapsQuarantineBeforeReplacementAtCapacity) {
    auto adapter = std::make_shared<FailOnceAdapter>();
    auto context = makeActiveContext(adapter, 0);
    EndpointStore store(adapter, 1, 1);
    const UbEndpointKey old_key{0, 123, 8, "peer/ub:test:8"};
    std::shared_ptr<UbEndpoint> old_endpoint;
    ASSERT_TRUE(store.getOrCreate(old_key, context, old_endpoint).ok());

    adapter->delete_jetty_failures = 1;
    EXPECT_TRUE(store.retire(old_endpoint));
    EXPECT_EQ(old_endpoint->state(), UbEndpoint::State::kDestroying);
    EXPECT_EQ(store.size(), 0u);

    std::shared_ptr<UbEndpoint> replacement;
    ASSERT_TRUE(store
                    .getOrCreate(UbEndpointKey{0, 123, 9, "peer/ub:test:9"},
                                 context, replacement)
                    .ok());
    EXPECT_EQ(old_endpoint->state(), UbEndpoint::State::kDestroyed);
    EXPECT_NE(replacement, old_endpoint);
    EXPECT_EQ(store.size(), 1u);

    EXPECT_TRUE(store.clear().ok());
    EXPECT_TRUE(context->shutdown().ok());
}

TEST(UbTeardown, EndpointStoreThrottlesQuarantineSweepsAtCapacity) {
    auto adapter = std::make_shared<FailOnceAdapter>();
    auto context = makeActiveContext(adapter, 0);
    // Drive the sweep throttle from a controllable clock so the assertion does
    // not depend on two adjacent calls landing inside a wall-clock window.
    auto now = std::chrono::steady_clock::now();
    EndpointStore store(adapter, 1, 1, {}, [&now] { return now; });
    const UbEndpointKey old_key{0, 123, 8, "peer/ub:test:8"};
    std::shared_ptr<UbEndpoint> old_endpoint;
    ASSERT_TRUE(store.getOrCreate(old_key, context, old_endpoint).ok());

    // Native cleanup keeps failing, so the retired endpoint stays quarantined
    // and the cache stays at capacity.
    adapter->delete_jetty_failures = 100;
    EXPECT_TRUE(store.retire(old_endpoint));
    EXPECT_EQ(store.size(), 0u);

    std::shared_ptr<UbEndpoint> replacement;
    EXPECT_FALSE(store
                     .getOrCreate(UbEndpointKey{0, 123, 9, "peer/ub:test:9"},
                                  context, replacement)
                     .ok());
    const int sweeps_after_first = adapter->delete_jetty_calls;
    EXPECT_GT(sweeps_after_first, 0);

    // A second attempt inside the sweep interval must not issue native retire
    // calls again: that is what stops a still-failing device from serializing
    // provider calls across every posting thread.
    now += std::chrono::milliseconds(10);
    EXPECT_FALSE(store
                     .getOrCreate(UbEndpointKey{0, 123, 10, "peer/ub:test:10"},
                                  context, replacement)
                     .ok());
    EXPECT_EQ(adapter->delete_jetty_calls, sweeps_after_first);

    // Once the interval has elapsed a new attempt is allowed to sweep again.
    now += std::chrono::milliseconds(300);
    EXPECT_FALSE(store
                     .getOrCreate(UbEndpointKey{0, 123, 11, "peer/ub:test:11"},
                                  context, replacement)
                     .ok());
    EXPECT_GT(adapter->delete_jetty_calls, sweeps_after_first);

    // clear() retries regardless of the throttle, so shutdown can still make
    // progress once the provider recovers.
    adapter->delete_jetty_failures = 0;
    EXPECT_TRUE(store.clear().ok());
    EXPECT_TRUE(context->shutdown().ok());
}

}  // namespace
}  // namespace mooncake::tent::ub
