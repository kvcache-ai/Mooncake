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
#include "tent/transport/fault_proxy/fault_proxy_transport.h"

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
    int warmups = 0;
    bool warmupMemory(void*, size_t) override {
        ++warmups;
        return false;
    }
    Status addMemoryBuffer(BufferDesc& desc, const MemoryOptions&) override {
        desc.transports.push_back(type);
        return Status::OK();
    }
    Status removeMemoryBuffer(BufferDesc& desc) override {
        ++remove_calls;
        if (std::exchange(fail, false))
            return Status::InternalError("injected drain failure");
        desc.transports.erase(
            std::remove(desc.transports.begin(), desc.transports.end(), type),
            desc.transports.end());
        return Status::OK();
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
    int remove_calls = 0, allocate_calls = 0, free_calls = 0;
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

class ManagedRegistrationTransport : public FailOnceRemoveTransport {
   public:
    using FailOnceRemoveTransport::FailOnceRemoveTransport;
    Status addMemoryBuffer(BufferDesc& desc,
                           const MemoryOptions& options) override {
        base = desc.addr;
        length = desc.length;
        if (fail_rollback) {
            quarantined = true;
            return Status::RdmaError("injected rollback failure");
        }
        desc.transport_attrs[type] = "live-key";
        return FailOnceRemoveTransport::addMemoryBuffer(desc, options);
    }
    Status removeMemoryBuffer(BufferDesc& desc) override {
        ++remove_calls;
        if (std::exchange(busy, false))
            return Status::TooManyRequests("injected DMA in progress");
        desc.transport_attrs.erase(type);
        std::erase(desc.transports, type);
        if (std::exchange(fail, false)) {
            quarantined = true;
            return Status::RdmaError("injected partial deregistration");
        }
        quarantined = false;
        length = 0;
        return Status::OK();
    }
    bool tracksLocalBuffer(const BufferDesc& desc) const override {
        return !quarantined && length && desc.addr == base &&
               desc.length == length;
    }
    bool managesRegistrations() const override { return true; }
    RegistrationState registrationState(const BufferDesc& desc) const override {
        if (!length || !BufferDesc{base, length}.overlaps(desc))
            return RegistrationState::Absent;
        return quarantined ? RegistrationState::CleanupPending
                           : RegistrationState::Active;
    }
    Status retryRegistrationCleanup(const BufferDesc& desc) override {
        if (quarantined && desc.addr == base) {
            if (desc.length && desc.length != length)
                return Status::InvalidArgument("size mismatch");
            ++remove_calls;
            if (std::exchange(fail, false))
                return Status::RdmaError("injected retry failure");
            quarantined = false;
            length = 0;
        }
        return Status::OK();
    }
    uint64_t base = 0, length = 0;
    bool fail_rollback = false, quarantined = false, busy = false;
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

TEST(LocalMemoryLifecycle,
     BarexCleanupDoesNotRepublishKeysOrAcquireReferences) {
    for (bool partial : {false, true}) {
        SCOPED_TRACE(partial);
        TransferEngineImpl engine(makeConfig());
        ASSERT_TRUE(engine.available());
        auto barex = std::make_shared<ManagedRegistrationTransport>(BAREX);
        auto rdma = std::make_shared<FailOnceRemoveTransport>(RDMA);
        auto mlu = std::make_shared<FailOnceRemoveTransport>(MLU, true);
        engine.swapTransportForTest(BAREX, barex);
        engine.swapTransportForTest(RDMA, rdma);
        engine.swapTransportForTest(MLU, mlu);
        char buffer[4096]{};
        ASSERT_TRUE(engine.registerLocalMemory(buffer, sizeof(buffer)).ok());
        barex->fail = partial;
        EXPECT_FALSE(engine.unregisterLocalMemory(buffer).ok());

        const auto remaining = TransferEngineImplTestPeer::localBuffers(engine);
        ASSERT_EQ(remaining.size(), 1u);
        EXPECT_EQ(remaining[0].transports, std::vector<TransportType>{MLU});
        EXPECT_FALSE(remaining[0].transport_attrs.count(BAREX));
        ASSERT_TRUE(remaining[0].cleanup_pending);
        EXPECT_EQ(barex->quarantined, partial);
        EXPECT_FALSE(engine.registerLocalMemory(buffer, sizeof(buffer)).ok());

        // MLU still needs cleanup even when BareX released its entire MR.
        auto* subrange = buffer + 64;
        EXPECT_TRUE(engine.registerLocalMemory(subrange, 32).IsRdmaError());
        const auto after = TransferEngineImplTestPeer::localBuffers(engine);
        ASSERT_EQ(after.size(), 1u);
        EXPECT_EQ(after[0].addr, remaining[0].addr);
        EXPECT_EQ(after[0].length, remaining[0].length);
        EXPECT_EQ(after[0].ref_count, 1);
        EXPECT_TRUE(after[0].cleanup_pending);

        ASSERT_TRUE(engine
                        .unregisterLocalMemory(std::vector<void*>{buffer},
                                               {sizeof(buffer)})
                        .ok());
        EXPECT_TRUE(TransferEngineImplTestPeer::localBuffers(engine).empty());
        EXPECT_EQ(barex->remove_calls, partial ? 2 : 1);
        EXPECT_EQ(rdma->remove_calls, 1);
        EXPECT_EQ(mlu->remove_calls, 2);
        EXPECT_FALSE(barex->quarantined);
        ASSERT_TRUE(engine.registerLocalMemory(subrange, 32).ok());
        EXPECT_TRUE(engine.unregisterLocalMemory(subrange).ok());
    }
}

TEST(LocalMemoryLifecycle, BarexBusyPreservesOnlyIntactRegistrations) {
    for (bool mixed : {false, true}) {
        TransferEngineImpl engine(makeConfig());
        ASSERT_TRUE(engine.available());
        auto barex = std::make_shared<ManagedRegistrationTransport>(BAREX);
        engine.swapTransportForTest(BAREX, barex);
        if (mixed)
            engine.swapTransportForTest(
                RDMA, std::make_shared<FailOnceRemoveTransport>(RDMA));
        char buffer[4096];
        ASSERT_TRUE(engine.registerLocalMemory(buffer, sizeof(buffer)).ok());
        barex->busy = true;
        EXPECT_TRUE(engine.unregisterLocalMemory(buffer).IsTooManyRequests());
        const auto remaining = TransferEngineImplTestPeer::localBuffers(engine);
        ASSERT_EQ(remaining.size(), 1u);
        EXPECT_EQ(remaining[0].transports, std::vector<TransportType>{BAREX});
        EXPECT_EQ(remaining[0].transport_attrs.at(BAREX), "live-key");
        EXPECT_EQ(remaining[0].cleanup_pending, mixed);
        if (mixed) {
            MemoryOptions opts;
            opts.type = RDMA;
            EXPECT_FALSE(
                engine.registerLocalMemory({buffer}, {sizeof(buffer)}, opts)
                    .ok());
        }
        EXPECT_TRUE(engine.unregisterLocalMemory(buffer).ok());
        EXPECT_TRUE(TransferEngineImplTestPeer::localBuffers(engine).empty());
    }
}

void checkRollback(TransportType type, TransportType fallback, size_t offset,
                   size_t size) {
    TransferEngineImpl engine(makeConfig());
    ASSERT_TRUE(engine.available());
    auto owner = std::make_shared<ManagedRegistrationTransport>(type);
    auto other = std::make_shared<FailOnceRemoveTransport>(fallback);
    auto proxy = std::make_shared<FaultProxyTransport>(owner, FaultPolicy{});
    engine.swapTransportForTest(type, proxy);
    engine.swapTransportForTest(fallback, other);
    MemoryOptions opts;
    opts.type = type;
    void* addr = nullptr;
    ASSERT_TRUE(engine.allocateLocalMemory(&addr, 4096, opts).ok());
    auto* sub = static_cast<char*>(addr) + offset;
    owner->fail_rollback = true;
    EXPECT_FALSE(engine.registerLocalMemory(sub, size).ok());
    EXPECT_TRUE(TransferEngineImplTestPeer::localBuffers(engine).empty());
    owner->fail_rollback = false;
    EXPECT_FALSE(engine.registerLocalMemory(sub + 1, 1).ok());
    EXPECT_TRUE(engine.unregisterLocalMemory(sub, 1).IsInvalidArgument());
    EXPECT_TRUE(owner->quarantined);
    EXPECT_FALSE(engine.freeLocalMemory(addr).ok());
    EXPECT_EQ(owner->free_calls, 0);
    opts.type = fallback;
    other->warmups = 0;
    EXPECT_TRUE(engine.registerLocalMemory({addr}, {4096}, opts).IsRdmaError());
    EXPECT_EQ(other->warmups, 0);
    ASSERT_TRUE(engine.unregisterLocalMemory(sub).ok());
    EXPECT_FALSE(owner->quarantined);

    opts.type = type;
    ASSERT_TRUE(engine.registerLocalMemory({sub}, {size}, opts).ok());
    EXPECT_FALSE(engine.freeLocalMemory(addr).ok());
    opts.perm = kLocalReadWrite;
    EXPECT_TRUE(
        engine.registerLocalMemory({sub}, {size}, opts).IsInvalidArgument());
    owner->fail = true;
    EXPECT_TRUE(engine.unregisterLocalMemory(sub).IsRdmaError());
    const auto buffers = TransferEngineImplTestPeer::localBuffers(engine);
    ASSERT_EQ(buffers.size(), 1u);
    EXPECT_TRUE(buffers.front().cleanup_pending);
    EXPECT_TRUE(buffers.front().transports.empty());
    EXPECT_FALSE(buffers.front().transport_attrs.count(type));
    owner->fail = true;
    EXPECT_TRUE(engine.unregisterLocalMemory(sub).IsRdmaError());
    EXPECT_TRUE(owner->quarantined);
    EXPECT_FALSE(engine.freeLocalMemory(addr).ok());
    ASSERT_TRUE(engine.unregisterLocalMemory(sub).ok());
    EXPECT_TRUE(engine.freeLocalMemory(addr).ok());
}

TEST(LocalMemoryLifecycle, BarexRollbackBlocksFallbackAndFreeUntilCleanup) {
    checkRollback(BAREX, RDMA, 0, 4096);
}

TEST(LocalMemoryLifecycle, CleanupDoesNotDependOnTransportId) {
    checkRollback(RDMA, TCP, 64, 32);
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
    for (TransportType allocator_type :
         {RDMA, BAREX, UB, FABRIC, TCP, HP_TCP}) {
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
