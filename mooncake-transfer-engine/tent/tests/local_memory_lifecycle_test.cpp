// Copyright 2026 KVCache.AI
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include <gtest/gtest.h>
#include <atomic>

#include <cstdlib>
#include <cstring>
#include <memory>
#include <mutex>
#include <string>
#include <vector>
#include <algorithm>
#include <utility>
#include <unordered_set>

#include "tent/common/config.h"
#include "tent/runtime/transfer_engine_impl.h"
#include "tent/runtime/transport.h"
#include "tent/runtime/proxy_manager.h"

#if defined(__linux__)
namespace {
std::atomic<bool> fail_next_segment_sync{false};
}
extern "C" mooncake::tent::Status
__real__ZN8mooncake4tent14SegmentManager16synchronizeLocalEv(
    mooncake::tent::SegmentManager* manager);
extern "C" mooncake::tent::Status
__wrap__ZN8mooncake4tent14SegmentManager16synchronizeLocalEv(
    mooncake::tent::SegmentManager* manager) {
    if (fail_next_segment_sync.exchange(false))
        return mooncake::tent::Status::MetadataError(
            "injected registry write failure");
    return __real__ZN8mooncake4tent14SegmentManager16synchronizeLocalEv(
        manager);
}

#endif

namespace mooncake {
class TransferEngineImplTestPeer {
   public:
    static std::vector<tent::BufferDesc> localBuffers(
        tent::TransferEngineImpl& engine) {
        const auto local = engine.metadata_->segmentManager().getLocal();
        return std::get<tent::MemorySegmentDesc>(local->detail).buffers;
    }
    static tent::Status freeStageBuffers(tent::ProxyManager& proxy,
                                         const std::string& location) {
        return proxy.freeStageBuffers(location);
    }
    static size_t allocatedMemoryCount(tent::TransferEngineImpl& engine) {
        std::lock_guard<std::mutex> lock(engine.mutex_);
        return engine.allocated_memory_.size();
    }
    static size_t deferredStageBufferCount(tent::TransferEngineImpl& engine) {
        std::lock_guard<std::recursive_mutex> lock(engine.progress_mutex_);
        return engine.deferred_stage_teardown_.stage_buffers.size();
    }
};

namespace tent {
namespace {

class FailOnceFreeTransport : public Transport {
   public:
    Status allocateLocalMemory(void** addr, size_t size,
                               MemoryOptions&) override {
        *addr = std::malloc(size);
        return *addr ? Status::OK()
                     : Status::InternalError("malloc failed" LOC_MARK);
    }

    Status freeLocalMemory(void* addr, size_t) override {
        ++free_calls;
        if (free_calls == 1) {
            return Status::InternalError("injected free failure" LOC_MARK);
        }
        std::free(addr);
        return Status::OK();
    }

    const char* getName() const override { return "fail-once-free"; }

    int free_calls{0};
};

class FailOnceRemoveTransport : public Transport {
   public:
    explicit FailOnceRemoveTransport(TransportType type, bool fail = false,
                                     bool fail_free = false)
        : type(type), fail(fail), fail_free(fail_free) {}
    Status addMemoryBuffer(BufferDesc& desc, const MemoryOptions&) override {
        if (fail_registration)
            return Status::RdmaError("injected registration failure");
        desc.transports.push_back(type);
        return Status::OK();
    }
    Status removeMemoryBuffer(BufferDesc& desc) override {
        ++remove_calls;
        if (remove_calls <= initial_remove_failures ||
            std::exchange(fail, false)) {
            if (type == RDMA)
                return Status::RdmaError("injected drain failure");
            return Status::InternalError("injected drain failure");
        }
        desc.transports.erase(
            std::remove(desc.transports.begin(), desc.transports.end(), type),
            desc.transports.end());
        return Status::OK();
    }
    bool tracksLocalBuffer(const BufferDesc&) const override {
        return fail_registration;
    }
    bool warmupMemory(void*, size_t) override {
        ++warmup_calls;
        return false;
    }
    Status allocateLocalMemory(void** addr, size_t size,
                               MemoryOptions&) override {
        ++allocate_calls;
        *addr = std::malloc(size);
        return Status::OK();
    }
    Status freeLocalMemory(void* addr, size_t) override {
        ++free_calls;
        if (std::exchange(fail_free, false))
            return Status::InternalError("injected free failure");
        std::free(addr);
        return Status::OK();
    }
    const char* getName() const override { return "fail-once-remove"; }
    TransportType type;
    bool fail;
    bool fail_free;
    bool fail_registration = false;
    int initial_remove_failures = 0;
    int remove_calls = 0, allocate_calls = 0, free_calls = 0;
    int warmup_calls = 0;
};

class AllocatorProbeTransport : public FailOnceRemoveTransport {
   public:
    AllocatorProbeTransport(TransportType type, bool global_addressing = false,
                            bool dram_to_dram = false)
        : FailOnceRemoveTransport(type), global_addressing(global_addressing) {
        caps.dram_to_dram = dram_to_dram;
    }

    bool supportsGlobalAddressing() const override { return global_addressing; }

    bool tracksLocalBuffer(const BufferDesc& desc) const override {
        return std::find(desc.transports.begin(), desc.transports.end(),
                         type) != desc.transports.end();
    }

    Status allocateLocalMemory(void** addr, size_t size,
                               MemoryOptions& options) override {
        last_seen_type = options.type;
        last_seen_location = options.location;
        if (fail_allocate) {
            options.shm_path = "/mutated-on-failure";
            return Status::InternalError("injected allocation failure");
        }
        if (type == SHM) options.shm_path = "/probe-shm";
        return FailOnceRemoveTransport::allocateLocalMemory(addr, size,
                                                            options);
    }

    bool global_addressing;
    bool fail_allocate = false;
    TransportType last_seen_type = UNSPEC;
    Location last_seen_location;
};

class TokenRemoveTransport : public FailOnceRemoveTransport {
   public:
    explicit TokenRemoveTransport(TransportType type)
        : FailOnceRemoveTransport(type) {}

    Status addMemoryBuffer(BufferDesc& desc, const MemoryOptions&) override {
        pinned.insert(desc.addr);
        desc.transport_attrs[type] = "ownership-token";
        return Status::OK();
    }

    bool tracksLocalBuffer(const BufferDesc& desc) const override {
        return desc.transport_attrs.contains(type) &&
               pinned.contains(desc.addr);
    }

    Status removeMemoryBuffer(BufferDesc& desc) override {
        if (!tracksLocalBuffer(desc)) return Status::OK();
        fail = fail_addr == desc.addr;
        if (fail) fail_addr = 0;
        auto status = FailOnceRemoveTransport::removeMemoryBuffer(desc);
        if (status.ok()) {
            desc.transport_attrs.erase(type);
            pinned.erase(desc.addr);
        }
        return status;
    }
    uint64_t fail_addr = 0;
    std::unordered_set<uint64_t> pinned;
};

class FabricRegistrationTransport : public FailOnceRemoveTransport {
   public:
    enum class Mode { kFail, kRegister };

    explicit FabricRegistrationTransport(Mode mode)
        : FailOnceRemoveTransport(FABRIC), mode(mode) {}

    Status addMemoryBuffer(BufferDesc& desc,
                           const MemoryOptions& options) override {
        if (mode == Mode::kFail) {
            return Status::InternalError("injected Fabric failure" LOC_MARK);
        }
        if (desc.addr == skip_addr) return Status::OK();
        tracked.insert(desc.addr);
        if (options.perm == kLocalReadWrite) return Status::OK();
        return FailOnceRemoveTransport::addMemoryBuffer(desc, options);
    }

    Status removeMemoryBuffer(BufferDesc& desc) override {
        auto status = FailOnceRemoveTransport::removeMemoryBuffer(desc);
        if (status.ok()) tracked.erase(desc.addr);
        return status;
    }

    bool tracksLocalBuffer(const BufferDesc& desc) const override {
        return tracked.count(desc.addr) > 0;
    }

    Mode mode;
    uint64_t skip_addr = 0;
    std::unordered_set<uint64_t> tracked;
};

std::shared_ptr<Config> makeConfig() {
    auto config = std::make_shared<Config>();
    config->set("metadata_type", "p2p");
    config->set("metadata_servers", "");
    config->set("rpc_server_hostname", "127.0.0.1");
    config->set("rpc_server_port", "0");
    config->set("log_level", "warning");

    for (const char* transport : {"tcp", "shm", "rdma", "io_uring", "nvlink",
                                  "mnnvl", "gds", "ascend_direct", "mlu"}) {
        config->set(std::string("transports/") + transport + "/enable", false);
    }
    return config;
}

TEST(LocalMemoryLifecycle, RetainsOwnershipWhenTransportFreeFails) {
    TransferEngineImpl engine(makeConfig());
    ASSERT_TRUE(engine.available());

    auto transport = std::make_shared<FailOnceFreeTransport>();
    engine.swapTransportForTest(RDMA, transport);

    MemoryOptions options;
    options.type = RDMA;
    options.location = "cpu:0";
    void* addr = nullptr;
    ASSERT_TRUE(engine.allocateLocalMemory(&addr, 4096, options).ok());

    auto first = engine.freeLocalMemory(addr);
    EXPECT_FALSE(first.ok());
    EXPECT_EQ(transport->free_calls, 1);

    auto second = engine.freeLocalMemory(addr);
    EXPECT_TRUE(second.ok()) << second.ToString();
    EXPECT_EQ(transport->free_calls, 2);

    auto third = engine.freeLocalMemory(addr);
    EXPECT_TRUE(third.IsInvalidArgument());
    EXPECT_EQ(transport->free_calls, 2);
}

TEST(LocalMemoryLifecycle, FailedRdmaUnregisterUnpublishesRangeUntilRetry) {
    std::vector<char> buffer(8192);
    TransferEngineImpl engine(makeConfig());
    ASSERT_TRUE(engine.available());
    auto transport = std::make_shared<FailOnceRemoveTransport>(RDMA, true);
    engine.swapTransportForTest(RDMA, transport);

    ASSERT_TRUE(engine.registerLocalMemory(buffer.data(), 4096).ok());
    ASSERT_EQ(TransferEngineImplTestPeer::localBuffers(engine).size(), 1u);
    EXPECT_FALSE(engine.unregisterLocalMemory(buffer.data()).ok());
    EXPECT_TRUE(TransferEngineImplTestPeer::localBuffers(engine).empty());
    EXPECT_FALSE(engine.registerLocalMemory(buffer.data(), 4096).ok());
    ASSERT_TRUE(engine.registerLocalMemory(buffer.data(), buffer.size()).ok());

    ASSERT_TRUE(engine.unregisterLocalMemory(buffer.data()).ok());
    EXPECT_EQ(transport->remove_calls, 2);
    const auto buffers = TransferEngineImplTestPeer::localBuffers(engine);
    ASSERT_EQ(buffers.size(), 1u);
    EXPECT_EQ(buffers.front().length, buffer.size());
    ASSERT_TRUE(engine.registerLocalMemory(buffer.data(), 4096).ok());
    EXPECT_TRUE(engine.unregisterLocalMemory(buffer.data(), 4096).ok());
    EXPECT_TRUE(
        engine.unregisterLocalMemory(buffer.data(), buffer.size()).ok());
}

TEST(LocalMemoryLifecycle, PendingRangeRejectsWholeBatchBeforeWarmup) {
    std::vector<char> first(4096), pending(4096);
    TransferEngineImpl engine(makeConfig());
    ASSERT_TRUE(engine.available());
    auto rdma = std::make_shared<FailOnceRemoveTransport>(RDMA, true);
    engine.swapTransportForTest(RDMA, rdma);
    MemoryOptions options;
    options.type = RDMA;
    ASSERT_TRUE(
        engine.registerLocalMemory({pending.data()}, {pending.size()}, options)
            .ok());
    ASSERT_EQ(rdma->warmup_calls, 1);
    ASSERT_TRUE(engine.unregisterLocalMemory(pending.data()).IsRdmaError());

    EXPECT_TRUE(engine
                    .registerLocalMemory({first.data(), pending.data()},
                                         {first.size(), pending.size()},
                                         options)
                    .IsRdmaError());
    EXPECT_EQ(rdma->warmup_calls, 1);
    EXPECT_TRUE(TransferEngineImplTestPeer::localBuffers(engine).empty());
    EXPECT_TRUE(engine.unregisterLocalMemory(pending.data()).ok());
}

TEST(LocalMemoryLifecycle, LiveAndPendingRdmaSubrangePreventOrdinaryFree) {
    TransferEngineImpl engine(makeConfig());
    ASSERT_TRUE(engine.available());
    auto rdma = std::make_shared<FailOnceRemoveTransport>(RDMA, true);
    engine.swapTransportForTest(RDMA, rdma);
    MemoryOptions options;
    options.type = RDMA;
    options.location = "cpu:0";
    void* addr = nullptr;
    ASSERT_TRUE(engine.allocateLocalMemory(&addr, 8192, options).ok());
    auto* subrange = static_cast<char*>(addr) + 4096;
    ASSERT_TRUE(engine.registerLocalMemory({subrange}, {4096}, options).ok());

    ASSERT_TRUE(engine.freeLocalMemory(addr).IsInvalidArgument());
    EXPECT_EQ(rdma->free_calls, 0);
    EXPECT_TRUE(engine.unregisterLocalMemory(subrange, 4096).IsRdmaError());
    EXPECT_TRUE(engine.freeLocalMemory(addr).IsInvalidArgument());
    EXPECT_TRUE(engine.unregisterLocalMemory(subrange, 4096).ok());
    EXPECT_TRUE(engine.freeLocalMemory(addr).ok());
    EXPECT_EQ(rdma->free_calls, 1);
}

TEST(LocalMemoryLifecycle, PendingRdmaUnregisterPreventsGvaFree) {
    TransferEngineImpl engine(makeConfig());
    ASSERT_TRUE(engine.available());
    auto allocator = std::make_shared<AllocatorProbeTransport>(NVLINK, true);
    engine.swapTransportForTest(NVLINK, allocator);
    auto rdma = std::make_shared<FailOnceRemoveTransport>(RDMA, true);
    engine.swapTransportForTest(RDMA, rdma);

    MemoryOptions options;
    options.type = NVLINK;
    options.location = "cpu:0";
    options.global_address = 0x100000;
    void* addr = nullptr;
    ASSERT_TRUE(engine.allocateLocalMemory(&addr, 8192, options).ok());
    auto* subrange = static_cast<char*>(addr) + 4096;
    MemoryOptions registration;
    registration.type = RDMA;
    ASSERT_TRUE(
        engine.registerLocalMemory({subrange}, {4096}, registration).ok());

    EXPECT_FALSE(engine.unregisterLocalMemory(subrange, 4096).ok());
    EXPECT_TRUE(engine.freeLocalMemory(addr).IsInvalidArgument());
    ASSERT_EQ(allocator->free_calls, 0);
    ASSERT_TRUE(engine.unregisterLocalMemory(subrange, 4096).ok());
    EXPECT_TRUE(engine.freeLocalMemory(addr).ok());
}

TEST(LocalMemoryLifecycle, FailedRdmaRegistrationPreventsFreeUntilCleanup) {
    TransferEngineImpl engine(makeConfig());
    ASSERT_TRUE(engine.available());
    auto rdma = std::make_shared<FailOnceRemoveTransport>(RDMA);
    engine.swapTransportForTest(RDMA, rdma);

    MemoryOptions options;
    options.type = RDMA;
    options.location = "cpu:0";
    void* addr = nullptr;
    ASSERT_TRUE(engine.allocateLocalMemory(&addr, 8192, options).ok());
    ASSERT_TRUE(engine.registerLocalMemory({addr}, {8192}, options).ok());
    rdma->fail_registration = true;
    rdma->fail = true;
    EXPECT_TRUE(
        engine.registerLocalMemory({addr}, {4096}, options).IsRdmaError());
    ASSERT_TRUE(engine.unregisterLocalMemory(addr).ok());
    EXPECT_TRUE(TransferEngineImplTestPeer::localBuffers(engine).empty());
    ASSERT_FALSE(engine.freeLocalMemory(addr).ok());
    ASSERT_TRUE(engine.unregisterLocalMemory(addr).ok());
    EXPECT_TRUE(engine.freeLocalMemory(addr).ok());
}

TEST(LocalMemoryLifecycle, FailedRdmaRollbackKeepsOtherCleanupTokens) {
    std::vector<char> first(4096), second(4096);
    TransferEngineImpl engine(makeConfig());
    ASSERT_TRUE(engine.available());
    auto mnnvl = std::make_shared<TokenRemoveTransport>(MNNVL);
    auto nvlink = std::make_shared<TokenRemoveTransport>(NVLINK);
    auto rdma = std::make_shared<FailOnceRemoveTransport>(RDMA, true);
    rdma->fail_registration = true;
    engine.swapTransportForTest(MNNVL, mnnvl);
    engine.swapTransportForTest(NVLINK, nvlink);
    engine.swapTransportForTest(RDMA, rdma);
    // The second range loses only its MNNVL cleanup, since its RDMA rollback
    // succeeds. The first range leaves both RDMA and NVLink cleanup pending.
    mnnvl->fail_addr = reinterpret_cast<uint64_t>(second.data());
    nvlink->fail_addr = reinterpret_cast<uint64_t>(first.data());
    MemoryOptions options;
    EXPECT_TRUE(engine
                    .registerLocalMemory({first.data(), second.data()},
                                         {first.size(), second.size()}, options)
                    .IsRdmaError());
    EXPECT_TRUE(TransferEngineImplTestPeer::localBuffers(engine).empty());
    ASSERT_EQ(mnnvl->pinned.size(), 1u);
    ASSERT_EQ(nvlink->pinned.size(), 1u);
    ASSERT_TRUE(engine.unregisterLocalMemory(first.data(), first.size()).ok());
    EXPECT_TRUE(nvlink->pinned.empty());
    ASSERT_TRUE(
        engine.unregisterLocalMemory(second.data(), second.size()).ok());
    EXPECT_TRUE(mnnvl->pinned.empty());
    EXPECT_EQ(rdma->remove_calls, 3);
    EXPECT_EQ(nvlink->remove_calls, 3);
}

TEST(LocalMemoryLifecycle, TeardownRetriesUnpublishedMixedRemoval) {
    std::vector<char> buffer(4096);
    auto rdma = std::make_shared<FailOnceRemoveTransport>(RDMA, true);
    auto nvlink = std::make_shared<TokenRemoveTransport>(NVLINK);
    nvlink->fail_addr = reinterpret_cast<uint64_t>(buffer.data());
    auto tcp = std::make_shared<FailOnceRemoveTransport>(TCP);
    {
        TransferEngineImpl engine(makeConfig());
        ASSERT_TRUE(engine.available());
        engine.swapTransportForTest(RDMA, rdma);
        engine.swapTransportForTest(NVLINK, nvlink);
        engine.swapTransportForTest(TCP, tcp);
        ASSERT_TRUE(
            engine.registerLocalMemory(buffer.data(), buffer.size()).ok());
        EXPECT_FALSE(
            engine.unregisterLocalMemory(buffer.data(), buffer.size()).ok());
        EXPECT_TRUE(TransferEngineImplTestPeer::localBuffers(engine).empty());
        EXPECT_EQ(nvlink->remove_calls, 1);
    }
    EXPECT_TRUE(nvlink->pinned.empty());
    EXPECT_EQ(nvlink->remove_calls, 2);
    EXPECT_EQ(rdma->remove_calls, 2);
    EXPECT_EQ(tcp->remove_calls, 1);
}

TEST(LocalMemoryLifecycle, SegmentInfoReplacesPreviouslyReportedBuffers) {
    auto config = makeConfig();
    config->set("transports/tcp/enable", true);
    std::vector<char> buffer(4096);
    TransferEngineImpl engine(config);
    ASSERT_TRUE(engine.available());
    ASSERT_TRUE(engine.registerLocalMemory(buffer.data(), buffer.size()).ok());

    SegmentInfo info;
    ASSERT_TRUE(engine.getSegmentInfo(LOCAL_SEGMENT_ID, info).ok());
    ASSERT_EQ(info.buffers.size(), 1u);
    EXPECT_EQ(info.buffers.front().base,
              reinterpret_cast<uint64_t>(buffer.data()));
    EXPECT_EQ(info.buffers.front().length, buffer.size());

    // Reusing the output must not duplicate buffers from the previous call.
    ASSERT_TRUE(engine.getSegmentInfo(LOCAL_SEGMENT_ID, info).ok());
    EXPECT_EQ(info.buffers.size(), 1u);

    ASSERT_TRUE(
        engine.unregisterLocalMemory(buffer.data(), buffer.size()).ok());
    ASSERT_TRUE(engine.getSegmentInfo(LOCAL_SEGMENT_ID, info).ok());
    EXPECT_TRUE(info.buffers.empty())
        << "An unregistered buffer must not survive a segment-info refresh";
}

TEST(LocalMemoryLifecycle, ShmAcceptsDefaultAllocationLocation) {
    auto config = makeConfig();
    config->set("transports/shm/enable", true);
    TransferEngineImpl engine(config);
    ASSERT_TRUE(engine.available());

    void* address = nullptr;
    auto status = engine.allocateLocalMemory(&address, 4096, kWildcardLocation);
    ASSERT_TRUE(status.ok()) << status.ToString();
    std::memset(address, 0x5a, 4096);
    EXPECT_TRUE(engine.freeLocalMemory(address).ok());
}

TEST(LocalMemoryLifecycle, DefaultHostOptionsAllocateUsableSharedMemory) {
    auto config = makeConfig();
    config->set("transports/shm/enable", true);
    TransferEngineImpl target(config);
    TransferEngineImpl initiator(config);
    ASSERT_TRUE(target.available());
    ASSERT_TRUE(initiator.available());

    MemoryOptions target_options;
    MemoryOptions source_options;
    source_options.location = "cpu:0";
    void* source = nullptr;
    void* destination = nullptr;
    constexpr size_t kSize = 4096;
    auto status = target.allocateLocalMemory(&source, kSize, target_options);
    ASSERT_TRUE(status.ok()) << status.ToString();
    status = initiator.allocateLocalMemory(&destination, kSize, source_options);
    ASSERT_TRUE(status.ok()) << status.ToString();
    EXPECT_EQ(target_options.type, SHM);
    EXPECT_EQ(source_options.type, SHM);
    EXPECT_EQ(target_options.location, kWildcardLocation);
    EXPECT_EQ(source_options.location, "cpu:0");
    ASSERT_FALSE(target_options.shm_path.empty());
    ASSERT_TRUE(
        target.registerLocalMemory({source}, {kSize}, target_options).ok());
    ASSERT_TRUE(
        initiator.registerLocalMemory({destination}, {kSize}, source_options)
            .ok());
    std::memset(source, 0x6b, kSize);
    std::memset(destination, 0, kSize);

    SegmentID peer;
    ASSERT_TRUE(initiator.openSegment(peer, target.getSegmentName()).ok());
    Request request;
    request.opcode = Request::READ;
    request.source = destination;
    request.target_id = peer;
    request.target_offset = reinterpret_cast<uint64_t>(source);
    request.length = kSize;
    ASSERT_TRUE(initiator.submitAndWaitTransfer({request}).ok());
    EXPECT_EQ(std::memcmp(source, destination, kSize), 0);

    EXPECT_TRUE(initiator.closeSegment(peer).ok());
    EXPECT_TRUE(initiator.unregisterLocalMemory(destination).ok());
    EXPECT_TRUE(target.unregisterLocalMemory(source).ok());
    EXPECT_TRUE(initiator.freeLocalMemory(destination).ok());
    EXPECT_TRUE(target.freeLocalMemory(source).ok());
}

TEST(LocalMemoryLifecycle, BasicShmAllocationsRegisterForReadAndWrite) {
    auto config = makeConfig();
    config->set("transports/shm/enable", true);
    TransferEngineImpl target(config);
    TransferEngineImpl initiator(config);
    ASSERT_TRUE(target.available());
    ASSERT_TRUE(initiator.available());

    constexpr size_t kSize = 4096;
    void* source = nullptr;
    void* destination = nullptr;
    ASSERT_TRUE(target.allocateLocalMemory(&source, kSize).ok());
    ASSERT_TRUE(initiator.allocateLocalMemory(&destination, kSize).ok());
    ASSERT_TRUE(target.registerLocalMemory(source, kSize).ok());
    ASSERT_TRUE(initiator
                    .registerLocalMemory(std::vector<void*>{destination},
                                         std::vector<size_t>{kSize})
                    .ok());

    SegmentID peer;
    ASSERT_TRUE(initiator.openSegment(peer, target.getSegmentName()).ok());
    Request request;
    request.source = destination;
    request.target_id = peer;
    request.target_offset = reinterpret_cast<uint64_t>(source);
    request.length = kSize;
    for (auto opcode : {Request::READ, Request::WRITE}) {
        request.opcode = opcode;
        std::memset(source, 0x6b, kSize);
        std::memset(destination, 0x5a, kSize);
        auto status = initiator.submitAndWaitTransfer({request});
        EXPECT_TRUE(status.ok()) << status.ToString();
        EXPECT_EQ(std::memcmp(source, destination, kSize), 0);
    }

    EXPECT_TRUE(initiator.closeSegment(peer).ok());
    EXPECT_TRUE(initiator.unregisterLocalMemory(destination).ok());
    EXPECT_TRUE(target.unregisterLocalMemory(source).ok());
    EXPECT_TRUE(initiator.freeLocalMemory(destination).ok());
    EXPECT_TRUE(target.freeLocalMemory(source).ok());
}

TEST(LocalMemoryLifecycle, FailedUnregisterRetainsRegistrationForRetry) {
    for (bool vector_api : {false, true}) {
        TransferEngineImpl engine(makeConfig());
        ASSERT_TRUE(engine.available());
        auto rdma = std::make_shared<FailOnceRemoveTransport>(RDMA);
        auto mlu = std::make_shared<FailOnceRemoveTransport>(MLU, true);
        engine.swapTransportForTest(RDMA, rdma);
        engine.swapTransportForTest(MLU, mlu);
        std::vector<char> buffer(4096);
        ASSERT_TRUE(
            engine.registerLocalMemory(buffer.data(), buffer.size()).ok());
        auto unregister = [&] {
            return vector_api
                       ? engine.unregisterLocalMemory(
                             std::vector<void*>{buffer.data()}, {buffer.size()})
                       : engine.unregisterLocalMemory(buffer.data(),
                                                      buffer.size());
        };
        EXPECT_FALSE(unregister().ok());
        SegmentInfo info;
        ASSERT_TRUE(engine.getSegmentInfo(LOCAL_SEGMENT_ID, info).ok());
        ASSERT_EQ(info.buffers.size(), 1u);
        EXPECT_EQ(rdma->remove_calls, 1);
        EXPECT_EQ(mlu->remove_calls, 1);
        EXPECT_TRUE(unregister().ok());
        EXPECT_EQ(rdma->remove_calls, 1)
            << "Do not deregister a successful backend twice";
        EXPECT_EQ(mlu->remove_calls, 2);
        ASSERT_TRUE(engine.getSegmentInfo(LOCAL_SEGMENT_ID, info).ok());
        EXPECT_TRUE(info.buffers.empty());
    }
}

TEST(LocalMemoryLifecycle, RequiredFabricRegistrationIsNotBestEffort) {
    {
        auto config = makeConfig();
        config->set("transports/fabric/enable", false);
        TransferEngineImpl engine(config);
        ASSERT_TRUE(engine.available());
        config->set("transports/force_fabric", true);
        auto fabric = std::make_shared<FabricRegistrationTransport>(
            FabricRegistrationTransport::Mode::kFail);
        auto tcp = std::make_shared<FailOnceRemoveTransport>(TCP);
        auto mlu = std::make_shared<FailOnceRemoveTransport>(MLU);
        engine.swapTransportForTest(FABRIC, fabric);
        engine.swapTransportForTest(TCP, tcp);
        engine.swapTransportForTest(MLU, mlu);

        std::vector<char> buffer(4096);
        EXPECT_FALSE(
            engine.registerLocalMemory(buffer.data(), buffer.size()).ok());
        EXPECT_TRUE(TransferEngineImplTestPeer::localBuffers(engine).empty());
        EXPECT_EQ(fabric->remove_calls, 1);
        EXPECT_EQ(mlu->remove_calls, 1);
        EXPECT_EQ(tcp->remove_calls, 0);
    }

    for (auto permission : {kGlobalReadWrite, kLocalReadWrite}) {
        SCOPED_TRACE(static_cast<int>(permission));
        auto config = makeConfig();
        config->set("transports/fabric/enable", false);
        TransferEngineImpl engine(config);
        ASSERT_TRUE(engine.available());
        config->set("transports/force_fabric", true);
        auto fabric = std::make_shared<FabricRegistrationTransport>(
            FabricRegistrationTransport::Mode::kRegister);
        auto tcp = std::make_shared<FailOnceRemoveTransport>(TCP);
        auto mlu = std::make_shared<FailOnceRemoveTransport>(MLU);
        engine.swapTransportForTest(FABRIC, fabric);
        engine.swapTransportForTest(TCP, tcp);
        engine.swapTransportForTest(MLU, mlu);

        std::vector<char> buffer(4096);
        MemoryOptions options;
        options.perm = permission;
        auto status = engine.registerLocalMemory({buffer.data()},
                                                 {buffer.size()}, options);
        ASSERT_TRUE(status.ok()) << status.ToString();
        const auto buffers = TransferEngineImplTestPeer::localBuffers(engine);
        ASSERT_EQ(buffers.size(), 1u);
        const auto& registered = buffers.front().transports;
        EXPECT_EQ(std::find(registered.begin(), registered.end(), FABRIC) !=
                      registered.end(),
                  permission != kLocalReadWrite);
        ASSERT_TRUE(
            engine.unregisterLocalMemory(buffer.data(), buffer.size()).ok());
        EXPECT_TRUE(TransferEngineImplTestPeer::localBuffers(engine).empty());

        std::vector<char> skipped(4096);
        fabric->skip_addr = reinterpret_cast<uint64_t>(skipped.data());
        status = engine.registerLocalMemory({buffer.data(), skipped.data()},
                                            {buffer.size(), skipped.size()},
                                            options);
        EXPECT_FALSE(status.ok()) << status.ToString();
        EXPECT_TRUE(TransferEngineImplTestPeer::localBuffers(engine).empty());
        EXPECT_TRUE(fabric->tracked.empty());
        EXPECT_EQ(fabric->remove_calls, 3);
        EXPECT_EQ(mlu->remove_calls, 3);
        EXPECT_EQ(tcp->remove_calls, 3);
    }
}

TEST(LocalMemoryLifecycle, OptionalFabricSkipKeepsOtherTransports) {
    auto config = makeConfig();
    config->set("transports/fabric/enable", false);
    TransferEngineImpl engine(config);
    ASSERT_TRUE(engine.available());
    auto fabric = std::make_shared<FabricRegistrationTransport>(
        FabricRegistrationTransport::Mode::kRegister);
    auto mlu = std::make_shared<FailOnceRemoveTransport>(MLU);
    engine.swapTransportForTest(FABRIC, fabric);
    engine.swapTransportForTest(MLU, mlu);

    std::vector<char> buffer(4096);
    fabric->skip_addr = reinterpret_cast<uint64_t>(buffer.data());
    ASSERT_TRUE(engine.registerLocalMemory(buffer.data(), buffer.size()).ok());
    const auto buffers = TransferEngineImplTestPeer::localBuffers(engine);
    ASSERT_EQ(buffers.size(), 1u);
    const auto& registered = buffers.front().transports;
    EXPECT_TRUE(std::find(registered.begin(), registered.end(), MLU) !=
                registered.end());
    EXPECT_TRUE(std::find(registered.begin(), registered.end(), FABRIC) ==
                registered.end());
    EXPECT_TRUE(fabric->tracked.empty());
    ASSERT_TRUE(
        engine.unregisterLocalMemory(buffer.data(), buffer.size()).ok());
}

TEST(LocalMemoryLifecycle, InternalHostAllocationDoesNotImplicitlySelectMlu) {
    TransferEngineImpl engine(makeConfig());
    ASSERT_TRUE(engine.available());
    auto tcp = std::make_shared<FailOnceRemoveTransport>(TCP);
    auto mlu = std::make_shared<FailOnceRemoveTransport>(MLU);
    engine.swapTransportForTest(TCP, tcp);
    engine.swapTransportForTest(MLU, mlu);
    void* address = nullptr;
    ASSERT_TRUE(engine.allocateLocalMemory(&address, 4096, "cpu:0", true).ok());
    EXPECT_EQ(tcp->allocate_calls, 1);
    EXPECT_EQ(mlu->allocate_calls, 0);
    EXPECT_TRUE(engine.freeLocalMemory(address).ok());
    // An explicit MLU type selects the MLU allocation backend.
    MemoryOptions options;
    options.location = "cpu:0";
    options.type = MLU;
    options.internal = true;
    ASSERT_TRUE(engine.allocateLocalMemory(&address, 4096, options).ok());
    EXPECT_EQ(mlu->allocate_calls, 1);
    EXPECT_TRUE(engine.freeLocalMemory(address).ok());
}

#if defined(__linux__)
TEST(LocalMemoryLifecycle,
     StageMetadataFailureDoesNotLeaveFreedRegisteredBuffer) {
    for (bool with_mlu : {false, true}) {
        SCOPED_TRACE(with_mlu);
        TransferEngineImpl engine(makeConfig());
        ASSERT_TRUE(engine.available());
        auto tcp = std::make_shared<FailOnceRemoveTransport>(TCP);
        auto mlu = std::make_shared<FailOnceRemoveTransport>(MLU);
        engine.swapTransportForTest(TCP, tcp);
        if (with_mlu) engine.swapTransportForTest(MLU, mlu);
        ProxyManager proxy(&engine, 4096, 2);
        fail_next_segment_sync = true;
        uint64_t address = 0;
        const auto status = proxy.pinStageBuffer("cpu:0", address);
        EXPECT_TRUE(status.IsMetadataError()) << status;
        EXPECT_FALSE(fail_next_segment_sync.load());
        EXPECT_EQ((with_mlu ? mlu : tcp)->free_calls, 1);
        SegmentInfo info;
        ASSERT_TRUE(engine.getSegmentInfo(LOCAL_SEGMENT_ID, info).ok());
        EXPECT_TRUE(info.buffers.empty());
        // Internal staging registrations are hidden from getSegmentInfo().
        const auto buffers = TransferEngineImplTestPeer::localBuffers(engine);
        EXPECT_TRUE(buffers.empty())
            << "Registration survives after its stage allocation was freed";
        // Clean up the stale test registration without touching freed memory.
        for (const auto& buffer : buffers)
            EXPECT_TRUE(
                engine
                    .unregisterLocalMemory(reinterpret_cast<void*>(buffer.addr),
                                           buffer.length)
                    .ok());
    }
}

TEST(LocalMemoryLifecycle, StageMetadataFailureRetainsMemoryIfRollbackFails) {
    TransferEngineImpl engine(makeConfig());
    ASSERT_TRUE(engine.available());
    auto tcp = std::make_shared<FailOnceRemoveTransport>(TCP, true);
    auto mlu = std::make_shared<FailOnceRemoveTransport>(MLU);
    engine.swapTransportForTest(TCP, tcp);
    engine.swapTransportForTest(MLU, mlu);
    ProxyManager proxy(&engine, 4096, 2);
    fail_next_segment_sync = true;
    uint64_t address = 0;
    EXPECT_TRUE(proxy.pinStageBuffer("cpu:0", address).IsMetadataError());
    EXPECT_EQ(mlu->free_calls, 0);
    EXPECT_EQ(tcp->remove_calls, 1);
    EXPECT_EQ(mlu->remove_calls, 1);
    SegmentInfo info;
    ASSERT_TRUE(engine.getSegmentInfo(LOCAL_SEGMENT_ID, info).ok());
    EXPECT_TRUE(info.buffers.empty());
    const auto buffers = TransferEngineImplTestPeer::localBuffers(engine);
    ASSERT_EQ(buffers.size(), 1u);
    EXPECT_TRUE(buffers.front().internal);
    // A failed rollback remains retained by ProxyManager and can be retried
    // safely via deconstruct().
    EXPECT_TRUE(proxy.deconstruct().ok());
    EXPECT_EQ(tcp->remove_calls, 2);
    EXPECT_EQ(mlu->remove_calls, 1);
    EXPECT_EQ(mlu->free_calls, 1);
    EXPECT_EQ(TransferEngineImplTestPeer::allocatedMemoryCount(engine), 0u);
    EXPECT_EQ(TransferEngineImplTestPeer::deferredStageBufferCount(engine), 0u);
    EXPECT_TRUE(engine.getSegmentInfo(LOCAL_SEGMENT_ID, info).ok());
    EXPECT_TRUE(info.buffers.empty());
    EXPECT_TRUE(TransferEngineImplTestPeer::localBuffers(engine).empty());
}

TEST(LocalMemoryLifecycle,
     StageMetadataFailureRetainsInProxyForRetryAndDeferredTeardown) {
    // Rollback free failure: ProxyManager retains the unregistered arena so
    // deconstruct() retries only freeLocalMemory().
    {
        TransferEngineImpl engine(makeConfig());
        ASSERT_TRUE(engine.available());
        auto tcp = std::make_shared<FailOnceRemoveTransport>(TCP);
        auto mlu = std::make_shared<FailOnceRemoveTransport>(
            MLU, /*fail=*/false, /*fail_free=*/true);
        engine.swapTransportForTest(TCP, tcp);
        engine.swapTransportForTest(MLU, mlu);

        ProxyManager proxy(&engine, 4096, 2);
        fail_next_segment_sync = true;
        uint64_t address = 0;
        EXPECT_TRUE(proxy.pinStageBuffer("cpu:0", address).IsMetadataError());
        EXPECT_EQ(tcp->remove_calls, 1);
        EXPECT_EQ(mlu->remove_calls, 1);
        EXPECT_EQ(mlu->free_calls, 1);
        EXPECT_TRUE(TransferEngineImplTestPeer::localBuffers(engine).empty());
        EXPECT_EQ(TransferEngineImplTestPeer::allocatedMemoryCount(engine), 1u);

        ASSERT_TRUE(proxy.deconstruct().ok());
        EXPECT_EQ(tcp->remove_calls, 1);
        EXPECT_EQ(mlu->remove_calls, 1);
        EXPECT_EQ(mlu->free_calls, 2);
        EXPECT_EQ(TransferEngineImplTestPeer::allocatedMemoryCount(engine), 0u);
    }

    // Persistent rollback failure on destruction: ~ProxyManager hands the
    // retained arena to deferred teardown instead of leaking it untracked.
    {
        auto engine = std::make_unique<TransferEngineImpl>(makeConfig());
        ASSERT_TRUE(engine->available());
        auto tcp = std::make_shared<FailOnceRemoveTransport>(TCP, true);
        auto mlu = std::make_shared<FailOnceRemoveTransport>(MLU);
        engine->swapTransportForTest(TCP, tcp);
        engine->swapTransportForTest(MLU, mlu);

        {
            ProxyManager proxy(engine.get(), 4096, 2);
            fail_next_segment_sync = true;
            uint64_t address = 0;
            EXPECT_TRUE(
                proxy.pinStageBuffer("cpu:0", address).IsMetadataError());
            tcp->fail = true;  // Fail ~ProxyManager's retry as well.
        }

        EXPECT_EQ(tcp->remove_calls, 2);
        EXPECT_EQ(mlu->free_calls, 0);
        EXPECT_EQ(TransferEngineImplTestPeer::deferredStageBufferCount(*engine),
                  1u);
        engine.reset();
        EXPECT_EQ(tcp->remove_calls, 3);
        EXPECT_EQ(mlu->free_calls, 0);
    }
}

#endif

TEST(LocalMemoryLifecycle, StagePoolSelectsAllocatorFromLocalTransports) {
    for (bool with_mlu : {false, true}) {
        SCOPED_TRACE(with_mlu);
        TransferEngineImpl engine(makeConfig());
        ASSERT_TRUE(engine.available());
        auto tcp = std::make_shared<FailOnceRemoveTransport>(TCP);
        auto mlu = std::make_shared<FailOnceRemoveTransport>(MLU);
        engine.swapTransportForTest(TCP, tcp);
        if (with_mlu) engine.swapTransportForTest(MLU, mlu);
        {
            ProxyManager proxy(&engine, 4096, 2);
            uint64_t first = 0, second = 0;
            ASSERT_TRUE(proxy.pinStageBuffer("cpu:0", first).ok());
            ASSERT_TRUE(proxy.pinStageBuffer("cpu:0", second).ok());
            EXPECT_NE(first, second);
            EXPECT_EQ(tcp->allocate_calls, with_mlu ? 0 : 1);
            EXPECT_EQ(mlu->allocate_calls, with_mlu ? 1 : 0);
            EXPECT_TRUE(proxy.unpinStageBuffer(first).ok());
            EXPECT_TRUE(proxy.unpinStageBuffer(second).ok());
        }
        SegmentInfo info;
        ASSERT_TRUE(engine.getSegmentInfo(LOCAL_SEGMENT_ID, info).ok());
        EXPECT_TRUE(info.buffers.empty());
        EXPECT_EQ(tcp->remove_calls, 1);
        EXPECT_EQ(mlu->remove_calls, with_mlu ? 1 : 0);
    }
}

TEST(LocalMemoryLifecycle, GenericPlatformAllocationsKeepUnspecifiedType) {
    for (TransportType allocator_type : {RDMA, UB, FABRIC, TCP, HP_TCP}) {
        SCOPED_TRACE(transportTypeName(allocator_type));
        auto config = makeConfig();
        for (const char* name : {"ub", "fabric", "hp_tcp", "xpu", "mpcomm"}) {
            config->set(std::string("transports/") + name + "/enable", false);
        }
        TransferEngineImpl engine(config);
        ASSERT_TRUE(engine.available());
        auto generic =
            std::make_shared<AllocatorProbeTransport>(allocator_type);
        auto mlu = std::make_shared<FailOnceRemoveTransport>(MLU);
        engine.swapTransportForTest(allocator_type, generic);
        engine.swapTransportForTest(MLU, mlu);

        generic->fail_allocate = true;
        MemoryOptions failed_opts;
        failed_opts.location = "cpu:0";
        void* failed_addr = nullptr;
        EXPECT_FALSE(
            engine.allocateLocalMemory(&failed_addr, 4096, failed_opts).ok());
        EXPECT_EQ(generic->last_seen_type, allocator_type);
        EXPECT_EQ(failed_opts.type, UNSPEC);
        EXPECT_TRUE(failed_opts.shm_path.empty());
        generic->fail_allocate = false;

        for (const auto& location : std::initializer_list<std::string>{
                 kWildcardLocation, "cpu:0", "mlu:0"}) {
            SCOPED_TRACE(location);
            MemoryOptions opts;
            opts.location = location;
            void* addr = nullptr;
            ASSERT_TRUE(engine.allocateLocalMemory(&addr, 4096, opts).ok());
            ASSERT_NE(addr, nullptr);
            EXPECT_EQ(generic->last_seen_type, allocator_type);
            EXPECT_EQ(opts.type, UNSPEC);
            if (location != "mlu:0") {
                ASSERT_TRUE(
                    engine.registerLocalMemory({addr}, {4096}, opts).ok());
                const auto buffers =
                    TransferEngineImplTestPeer::localBuffers(engine);
                ASSERT_EQ(buffers.size(), 1u);
                const auto& registered = buffers.front().transports;
                EXPECT_NE(std::find(registered.begin(), registered.end(),
                                    allocator_type),
                          registered.end());
                EXPECT_NE(std::find(registered.begin(), registered.end(), MLU),
                          registered.end());
                ASSERT_TRUE(engine.unregisterLocalMemory(addr, 4096).ok());
            }
            EXPECT_TRUE(engine.freeLocalMemory(addr).ok());
        }
        EXPECT_EQ(generic->allocate_calls, 3);
        EXPECT_EQ(generic->free_calls, 3);
        EXPECT_EQ(mlu->allocate_calls, 0);

        MemoryOptions explicit_opts;
        explicit_opts.location = "cpu:0";
        explicit_opts.type = allocator_type;
        void* explicit_addr = nullptr;
        ASSERT_TRUE(
            engine.allocateLocalMemory(&explicit_addr, 4096, explicit_opts)
                .ok());
        EXPECT_EQ(explicit_opts.type, allocator_type);
        ASSERT_TRUE(
            engine.registerLocalMemory({explicit_addr}, {4096}, explicit_opts)
                .ok());
        const auto buffers = TransferEngineImplTestPeer::localBuffers(engine);
        ASSERT_EQ(buffers.size(), 1u);
        const auto& registered = buffers.front().transports;
        EXPECT_NE(
            std::find(registered.begin(), registered.end(), allocator_type),
            registered.end());
        EXPECT_EQ(std::find(registered.begin(), registered.end(), MLU),
                  registered.end());
        ASSERT_TRUE(engine.unregisterLocalMemory(explicit_addr, 4096).ok());
        EXPECT_TRUE(engine.freeLocalMemory(explicit_addr).ok());
    }
}

TEST(LocalMemoryLifecycle, TransportOwnedAllocatorsWriteBackSelectedType) {
    {
        auto config = makeConfig();
        for (const char* name : {"ub", "fabric", "hp_tcp", "xpu", "mpcomm"}) {
            config->set(std::string("transports/") + name + "/enable", false);
        }
        TransferEngineImpl engine(config);
        ASSERT_TRUE(engine.available());
        auto shm = std::make_shared<AllocatorProbeTransport>(SHM);
        engine.swapTransportForTest(SHM, shm);

        shm->fail_allocate = true;
        MemoryOptions failed_opts;
        void* addr = nullptr;
        EXPECT_FALSE(engine.allocateLocalMemory(&addr, 4096, failed_opts).ok());
        EXPECT_EQ(shm->last_seen_type, SHM);
        EXPECT_EQ(shm->last_seen_location, "cpu:0");
        EXPECT_EQ(failed_opts.type, UNSPEC);
        EXPECT_EQ(failed_opts.location, kWildcardLocation);
        EXPECT_TRUE(failed_opts.shm_path.empty());

        shm->fail_allocate = false;
        MemoryOptions opts;
        ASSERT_TRUE(engine.allocateLocalMemory(&addr, 4096, opts).ok());
        EXPECT_EQ(shm->last_seen_type, SHM);
        EXPECT_EQ(shm->last_seen_location, "cpu:0");
        EXPECT_EQ(opts.type, SHM);
        EXPECT_EQ(opts.location, kWildcardLocation);
        EXPECT_EQ(opts.shm_path, "/probe-shm");
        EXPECT_TRUE(engine.freeLocalMemory(addr).ok());
    }

    {
        auto config = makeConfig();
        for (const char* name : {"ub", "fabric", "hp_tcp", "xpu", "mpcomm"}) {
            config->set(std::string("transports/") + name + "/enable", false);
        }
        TransferEngineImpl engine(config);
        ASSERT_TRUE(engine.available());
        auto mnnvl =
            std::make_shared<AllocatorProbeTransport>(MNNVL, false, true);
        auto rdma = std::make_shared<FailOnceRemoveTransport>(RDMA);
        engine.swapTransportForTest(MNNVL, mnnvl);
        engine.swapTransportForTest(RDMA, rdma);

        mnnvl->fail_allocate = true;
        MemoryOptions failed_opts;
        failed_opts.location = "cpu:0";
        void* addr = nullptr;
        EXPECT_FALSE(engine.allocateLocalMemory(&addr, 4096, failed_opts).ok());
        EXPECT_EQ(mnnvl->last_seen_type, MNNVL);
        EXPECT_EQ(failed_opts.type, UNSPEC);
        EXPECT_TRUE(failed_opts.shm_path.empty());

        mnnvl->fail_allocate = false;
        MemoryOptions opts;
        opts.location = "cpu:0";
        ASSERT_TRUE(engine.allocateLocalMemory(&addr, 4096, opts).ok());
        EXPECT_EQ(mnnvl->last_seen_type, MNNVL);
        EXPECT_EQ(opts.type, MNNVL);
        EXPECT_EQ(mnnvl->allocate_calls, 1);
        EXPECT_EQ(rdma->allocate_calls, 0);
        EXPECT_TRUE(engine.freeLocalMemory(addr).ok());
    }

    for (TransportType gva_type : {MNNVL, NVLINK, MEMFABRIC}) {
        SCOPED_TRACE(transportTypeName(gva_type));
        auto config = makeConfig();
        for (const char* name :
             {"ub", "fabric", "hp_tcp", "xpu", "mpcomm", "memfabric"}) {
            config->set(std::string("transports/") + name + "/enable", false);
        }
        TransferEngineImpl engine(config);
        ASSERT_TRUE(engine.available());
        auto gva = std::make_shared<AllocatorProbeTransport>(gva_type, true);
        engine.swapTransportForTest(gva_type, gva);

        gva->fail_allocate = true;
        MemoryOptions failed_opts;
        failed_opts.location = "cpu:0";
        failed_opts.global_address = 0x100000;
        void* addr = nullptr;
        EXPECT_FALSE(engine.allocateLocalMemory(&addr, 4096, failed_opts).ok());
        EXPECT_EQ(gva->last_seen_type, gva_type);
        EXPECT_EQ(failed_opts.type, UNSPEC);
        EXPECT_TRUE(failed_opts.shm_path.empty());

        gva->fail_allocate = false;
        MemoryOptions opts;
        opts.location = "cpu:0";
        opts.global_address = 0x100000;
        ASSERT_TRUE(engine.allocateLocalMemory(&addr, 4096, opts).ok());
        EXPECT_EQ(gva->last_seen_type, gva_type);
        EXPECT_EQ(opts.type, gva_type);
        EXPECT_TRUE(engine.freeLocalMemory(addr).ok());
    }
}

TEST(LocalMemoryLifecycle, ProxyDeconstructRetainsAndRetriesFailedUnregister) {
    TransferEngineImpl engine(makeConfig());
    ASSERT_TRUE(engine.available());
    auto tcp = std::make_shared<FailOnceRemoveTransport>(TCP);
    auto mlu = std::make_shared<FailOnceRemoveTransport>(MLU, /*fail=*/true);
    engine.swapTransportForTest(TCP, tcp);
    engine.swapTransportForTest(MLU, mlu);

    ProxyManager proxy(&engine, 4096, 2);
    uint64_t addr = 0;
    ASSERT_TRUE(proxy.pinStageBuffer("cpu:0", addr).ok());
    ASSERT_TRUE(proxy.unpinStageBuffer(addr).ok());

    EXPECT_FALSE(proxy.deconstruct().ok());
    EXPECT_EQ(tcp->remove_calls, 1);
    EXPECT_EQ(mlu->remove_calls, 1);
    EXPECT_EQ(mlu->free_calls, 0);
    EXPECT_EQ(TransferEngineImplTestPeer::allocatedMemoryCount(engine), 1u);
    const auto retained = TransferEngineImplTestPeer::localBuffers(engine);
    ASSERT_EQ(retained.size(), 1u);
    EXPECT_EQ(retained.front().transports, std::vector<TransportType>{MLU});

    // Post-shutdown pins must fail instead of creating a new pool.
    uint64_t post_shutdown_addr = 0;
    EXPECT_FALSE(proxy.pinStageBuffer("cpu:0", post_shutdown_addr).ok());

    ASSERT_TRUE(proxy.deconstruct().ok());
    EXPECT_EQ(tcp->remove_calls, 1);
    EXPECT_EQ(mlu->remove_calls, 2);
    EXPECT_EQ(mlu->free_calls, 1);
    EXPECT_TRUE(TransferEngineImplTestPeer::localBuffers(engine).empty());
    EXPECT_EQ(TransferEngineImplTestPeer::allocatedMemoryCount(engine), 0u);
    EXPECT_TRUE(proxy.deconstruct().ok());
}

TEST(LocalMemoryLifecycle, ProxyDeconstructRetainsAndRetriesFailedFree) {
    TransferEngineImpl engine(makeConfig());
    ASSERT_TRUE(engine.available());
    auto tcp = std::make_shared<FailOnceRemoveTransport>(TCP, /*fail=*/false,
                                                         /*fail_free=*/true);
    engine.swapTransportForTest(TCP, tcp);

    ProxyManager proxy(&engine, 4096, 2);
    uint64_t addr = 0;
    ASSERT_TRUE(proxy.pinStageBuffer("cpu:0", addr).ok());
    ASSERT_TRUE(proxy.unpinStageBuffer(addr).ok());

    EXPECT_FALSE(proxy.deconstruct().ok());
    EXPECT_EQ(tcp->remove_calls, 1);
    EXPECT_EQ(tcp->free_calls, 1);
    EXPECT_TRUE(TransferEngineImplTestPeer::localBuffers(engine).empty());
    EXPECT_EQ(TransferEngineImplTestPeer::allocatedMemoryCount(engine), 1u);

    ASSERT_TRUE(proxy.deconstruct().ok());
    EXPECT_EQ(tcp->remove_calls, 1);
    EXPECT_EQ(tcp->free_calls, 2);
    EXPECT_EQ(TransferEngineImplTestPeer::allocatedMemoryCount(engine), 0u);
}

TEST(LocalMemoryLifecycle,
     ProxyFreeStageBuffersDetachesAndRetriesFailedUnregister) {
    TransferEngineImpl engine(makeConfig());
    ASSERT_TRUE(engine.available());
    auto tcp = std::make_shared<FailOnceRemoveTransport>(TCP);
    auto mlu = std::make_shared<FailOnceRemoveTransport>(MLU, /*fail=*/true);
    engine.swapTransportForTest(TCP, tcp);
    engine.swapTransportForTest(MLU, mlu);

    ProxyManager proxy(&engine, 4096, 2);
    uint64_t first = 0;
    ASSERT_TRUE(proxy.pinStageBuffer("cpu:0", first).ok());
    ASSERT_TRUE(proxy.unpinStageBuffer(first).ok());

    EXPECT_FALSE(
        TransferEngineImplTestPeer::freeStageBuffers(proxy, "cpu:0").ok());
    EXPECT_EQ(tcp->remove_calls, 1);
    EXPECT_EQ(mlu->remove_calls, 1);
    EXPECT_EQ(mlu->free_calls, 0);

    // The half-unregistered arena was detached, so a new pin allocates a fresh
    // arena rather than reusing it.
    uint64_t second = 0;
    ASSERT_TRUE(proxy.pinStageBuffer("cpu:0", second).ok());
    EXPECT_EQ(mlu->allocate_calls, 2);
    EXPECT_TRUE(second < first || second >= first + 8192);
    ASSERT_TRUE(proxy.unpinStageBuffer(second).ok());

    ASSERT_TRUE(
        TransferEngineImplTestPeer::freeStageBuffers(proxy, "cpu:0").ok());
    EXPECT_EQ(tcp->remove_calls, 2);
    EXPECT_EQ(mlu->remove_calls, 3);
    EXPECT_EQ(mlu->free_calls, 2);
    EXPECT_TRUE(TransferEngineImplTestPeer::localBuffers(engine).empty());
    EXPECT_EQ(TransferEngineImplTestPeer::allocatedMemoryCount(engine), 0u);
    EXPECT_TRUE(TransferEngineImplTestPeer::freeStageBuffers(proxy, "cpu:0")
                    .IsInvalidArgument());
}

TEST(LocalMemoryLifecycle,
     ProxyDestructorFreesStageBufferAfterRdmaUnregisterRetry) {
    TransferEngineImpl engine(makeConfig());
    ASSERT_TRUE(engine.available());
    auto rdma = std::make_shared<FailOnceRemoveTransport>(RDMA, true);
    engine.swapTransportForTest(RDMA, rdma);

    {
        ProxyManager proxy(&engine, 4096, 2);
        uint64_t addr = 0;
        ASSERT_TRUE(proxy.pinStageBuffer("cpu:0", addr).ok());
        ASSERT_TRUE(proxy.unpinStageBuffer(addr).ok());
    }

    EXPECT_EQ(rdma->remove_calls, 2);
    EXPECT_EQ(rdma->free_calls, 1);
    EXPECT_EQ(TransferEngineImplTestPeer::allocatedMemoryCount(engine), 0u);
    EXPECT_EQ(TransferEngineImplTestPeer::deferredStageBufferCount(engine), 0u);
}

TEST(LocalMemoryLifecycle,
     EngineTeardownFreesDrainedStageBufferOnlyAfterRdmaCleanup) {
    for (int failures : {2, 3}) {
        SCOPED_TRACE(failures);
        auto engine = std::make_unique<TransferEngineImpl>(makeConfig());
        ASSERT_TRUE(engine->available());
        auto rdma = std::make_shared<FailOnceRemoveTransport>(RDMA);
        rdma->initial_remove_failures = failures;
        engine->swapTransportForTest(RDMA, rdma);
        {
            ProxyManager proxy(engine.get(), 4096, 2);
            uint64_t addr = 0;
            ASSERT_TRUE(proxy.pinStageBuffer("cpu:0", addr).ok());
            ASSERT_TRUE(proxy.unpinStageBuffer(addr).ok());
        }
        EXPECT_EQ(TransferEngineImplTestPeer::deferredStageBufferCount(*engine),
                  1u);
        EXPECT_EQ(rdma->free_calls, 0);
        engine.reset();
        EXPECT_EQ(rdma->remove_calls, 3);
        EXPECT_EQ(rdma->free_calls, failures == 2 ? 1 : 0);
    }
}

TEST(LocalMemoryLifecycle,
     ProxyDestructorAdoptsDeferredTeardownWhenUnregisterFails) {
    auto engine = std::make_unique<TransferEngineImpl>(makeConfig());
    ASSERT_TRUE(engine->available());
    auto tcp = std::make_shared<FailOnceRemoveTransport>(TCP);
    auto mlu = std::make_shared<FailOnceRemoveTransport>(MLU, /*fail=*/true);
    engine->swapTransportForTest(TCP, tcp);
    engine->swapTransportForTest(MLU, mlu);

    {
        ProxyManager proxy(engine.get(), 4096, 2);
        uint64_t addr = 0;
        ASSERT_TRUE(proxy.pinStageBuffer("cpu:0", addr).ok());
        ASSERT_TRUE(proxy.unpinStageBuffer(addr).ok());
    }

    EXPECT_EQ(tcp->remove_calls, 1);
    EXPECT_EQ(mlu->remove_calls, 1);
    EXPECT_EQ(mlu->free_calls, 0);
    EXPECT_EQ(TransferEngineImplTestPeer::deferredStageBufferCount(*engine),
              1u);
    EXPECT_EQ(TransferEngineImplTestPeer::allocatedMemoryCount(*engine), 1u);
    ASSERT_EQ(TransferEngineImplTestPeer::localBuffers(*engine).size(), 1u);

    // Engine teardown retries deregistration without freeing the deferred
    // arena through a transport whose cleanup failed.
    engine.reset();
    EXPECT_EQ(mlu->remove_calls, 2);
    EXPECT_EQ(mlu->free_calls, 0);
}

}  // namespace
}  // namespace tent
}  // namespace mooncake
