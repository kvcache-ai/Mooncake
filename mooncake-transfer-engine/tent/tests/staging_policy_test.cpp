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
//
// Tests for TransferEngineImpl::findStagingPolicy() short-circuiting:
//   * Unmerged TCP / HP_TCP submissions without any applicable staging
//     transport do not invoke Platform::getLocation() (which triggers host
//     prefaulting and numa_move_pages() syscalls).
//   * When RDMA + NVLink are installed without MNNVL/TPU/XPU/MLU, CPU<->CPU
//     transfers still skip Platform::getLocation().
//   * Positive staging contracts remain intact: host-only peer delegation for
//     remote TPU / MLU buffers, RDMA + NVLink for remote CUDA buffers, and
//     MNNVL + NVLink for plain host buffers still probe and produce policies.

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "tent/common/config.h"
#include "tent/common/types.h"
#include "tent/runtime/control_plane.h"
#include "tent/runtime/platform.h"
#include "tent/runtime/segment.h"
#include "tent/runtime/transfer_engine_impl.h"
#include "tent/runtime/transport.h"

#ifdef TENT_TEST_STAGING_PLATFORM_LOADER
namespace mooncake {
namespace tent {
namespace {

std::atomic<bool> g_use_counting_platform{false};
std::atomic<uint64_t> g_get_location_calls{0};
std::atomic<uint64_t> g_get_memory_type_calls{0};

class CountingPlatform final : public Platform {
   public:
    explicit CountingPlatform(Platform& inner) : inner_(inner) {}

    Status probe(std::vector<Topology::NicEntry>& nic_list,
                 std::vector<Topology::MemEntry>& mem_list) override {
        return inner_.probe(nic_list, mem_list);
    }
    Status allocate(void** pptr, size_t size, MemoryOptions& options) override {
        return inner_.allocate(pptr, size, options);
    }
    Status free(void* ptr, size_t size) override {
        return inner_.free(ptr, size);
    }
    Status copy(void* dst, void* src, size_t length) override {
        return inner_.copy(dst, src, length);
    }
    MemoryType getMemoryType(void* addr) override {
        g_get_memory_type_calls.fetch_add(1, std::memory_order_relaxed);
        return inner_.getMemoryType(addr);
    }
    const std::vector<RangeLocation> getLocation(void* start, size_t len,
                                                 bool skip_prefault) override {
        g_get_location_calls.fetch_add(1, std::memory_order_relaxed);
        return inner_.getLocation(start, len, skip_prefault);
    }
    const std::string type() const override { return inner_.type(); }
    Status synchronizeDevices(const Topology* topology) override {
        return inner_.synchronizeDevices(topology);
    }
    Status exportDmabuf(void* addr, size_t length, DmabufExport& out) override {
        return inner_.exportDmabuf(addr, length, out);
    }
    Status allocatePinnedHost(void** pptr, size_t size) override {
        return inner_.allocatePinnedHost(pptr, size);
    }
    Status freePinnedHost(void* ptr, size_t size) override {
        return inner_.freePinnedHost(ptr, size);
    }

   private:
    Platform& inner_;
};

struct CountingPlatformGuard {
    CountingPlatformGuard() {
        g_get_location_calls.store(0, std::memory_order_relaxed);
        g_get_memory_type_calls.store(0, std::memory_order_relaxed);
        g_use_counting_platform.store(true, std::memory_order_release);
    }
    ~CountingPlatformGuard() {
        g_use_counting_platform.store(false, std::memory_order_release);
    }
};

}  // namespace

Platform& realStagingPlatformLoader(std::shared_ptr<Config>) asm(
    "__real_" TENT_TEST_STAGING_PLATFORM_LOADER);
Platform& wrappedStagingPlatformLoader(std::shared_ptr<Config>) asm(
    "__wrap_" TENT_TEST_STAGING_PLATFORM_LOADER);

Platform& wrappedStagingPlatformLoader(std::shared_ptr<Config> conf) {
    Platform& real = realStagingPlatformLoader(std::move(conf));
    if (g_use_counting_platform.load(std::memory_order_acquire)) {
        static CountingPlatform wrapper(real);
        return wrapper;
    }
    return real;
}

}  // namespace tent
}  // namespace mooncake
#endif

namespace mooncake {

class TransferEngineImplTestPeer {
   public:
    static void findStagingPolicy(tent::TransferEngineImpl& engine,
                                  const tent::Request& req,
                                  std::vector<std::string>& policy,
                                  bool allow_device_direct = true) {
        engine.findStagingPolicy(req, policy, allow_device_direct);
    }

    static tent::Status publishSyntheticRemoteBuffer(
        tent::TransferEngineImpl& server, uint64_t addr, size_t length,
        const std::string& location, tent::Topology::MemType mem_type,
        const std::vector<tent::TransportType>& transports) {
        auto status = server.metadata_->segmentManager().updateLocal(
            [&](tent::SegmentDesc& desc) -> tent::Status {
                auto& mem = std::get<tent::MemorySegmentDesc>(desc.detail);
                tent::BufferDesc buf;
                buf.addr = addr;
                buf.length = length;
                buf.location = location;
                buf.transports = transports;
                mem.buffers.push_back(std::move(buf));

                auto has_mem = [&](const std::string& name) {
                    return mem.topology.getMemEntry(name) != nullptr;
                };
                if (!has_mem("cpu:0")) {
                    tent::Topology::MemEntry host_entry;
                    host_entry.name = "cpu:0";
                    host_entry.type = tent::Topology::MEM_HOST;
                    host_entry.numa_node = 0;
                    mem.topology.mem_list_.push_back(std::move(host_entry));
                }
                if (!has_mem(location)) {
                    tent::Topology::MemEntry dev_entry;
                    dev_entry.name = location;
                    dev_entry.type = mem_type;
                    dev_entry.numa_node = 0;
                    mem.topology.mem_list_.push_back(std::move(dev_entry));
                }
                return tent::Status::OK();
            });
        if (!status.ok()) return status;
        return server.metadata_->segmentManager().synchronizeLocal();
    }
};

namespace tent {
namespace {

class FakeSubBatch : public Transport::SubBatch {
   public:
    size_t size() const override { return statuses.size(); }
    std::vector<TransferStatus> statuses;
};

class FakeTransport : public Transport {
   public:
    explicit FakeTransport(TransportType self_type, bool dram_to_dram = true)
        : self_type_(self_type) {
        caps.dram_to_dram = dram_to_dram;
    }

    std::atomic<int> submit_calls{0};

    Status install(std::string&, std::shared_ptr<ControlService>,
                   std::shared_ptr<Topology>,
                   std::shared_ptr<Config> = nullptr) override {
        return Status::OK();
    }
    Status allocateSubBatch(SubBatchRef& batch, size_t) override {
        batch = new FakeSubBatch();
        return Status::OK();
    }
    Status freeSubBatch(SubBatchRef& batch) override {
        delete static_cast<FakeSubBatch*>(batch);
        batch = nullptr;
        return Status::OK();
    }
    Status submitTransferTasks(SubBatchRef batch,
                               const std::vector<Request>& reqs) override {
        submit_calls.fetch_add(1, std::memory_order_relaxed);
        auto* fb = static_cast<FakeSubBatch*>(batch);
        for (const auto& req : reqs) {
            fb->statuses.push_back({TransferStatusEnum::COMPLETED, req.length});
        }
        return Status::OK();
    }
    Status getTransferStatus(SubBatchRef batch, int task_id,
                             TransferStatus& status) override {
        auto* fb = static_cast<FakeSubBatch*>(batch);
        if (task_id < 0 || task_id >= static_cast<int>(fb->statuses.size())) {
            return Status::InvalidArgument("bad task_id" LOC_MARK);
        }
        status = fb->statuses[task_id];
        return Status::OK();
    }
    Status addMemoryBuffer(BufferDesc& desc, const MemoryOptions&) override {
        desc.transports.push_back(self_type_);
        return Status::OK();
    }
    Status addMemoryBuffer(std::vector<BufferDesc>& list,
                           const MemoryOptions& options) override {
        for (auto& d : list) {
            auto s = addMemoryBuffer(d, options);
            if (!s.ok()) return s;
        }
        return Status::OK();
    }
    Status removeMemoryBuffer(BufferDesc&) override { return Status::OK(); }
    Status allocateLocalMemory(void** addr, size_t size,
                               MemoryOptions&) override {
        *addr = std::malloc(size);
        return *addr ? Status::OK()
                     : Status::InternalError("malloc failed" LOC_MARK);
    }
    Status freeLocalMemory(void* addr, size_t) override {
        std::free(addr);
        return Status::OK();
    }
    const char* getName() const override { return "<fake-transport>"; }

   private:
    TransportType self_type_;
};

std::shared_ptr<Config> makeMinimalP2PConfig(bool merge_requests = false) {
    auto cfg = std::make_shared<Config>();
    cfg->set("metadata_type", "p2p");
    cfg->set("metadata_servers", "");
    cfg->set("rpc_server_hostname", "127.0.0.1");
    cfg->set("rpc_server_port", "0");
    cfg->set("log_level", "warning");
    cfg->set("merge_requests", merge_requests);
    cfg->set("transports/tcp/enable", false);
    cfg->set("transports/hp_tcp/enable", false);
    cfg->set("transports/shm/enable", false);
    cfg->set("transports/rdma/enable", false);
    cfg->set("transports/io_uring/enable", false);
    cfg->set("transports/nvlink/enable", false);
    cfg->set("transports/mnnvl/enable", false);
    cfg->set("transports/gds/enable", false);
    cfg->set("transports/ascend_direct/enable", false);
    return cfg;
}

std::shared_ptr<FakeTransport> installFake(TransferEngineImpl& engine,
                                           TransportType type,
                                           bool dram_to_dram = true) {
    auto fake = std::make_shared<FakeTransport>(type, dram_to_dram);
    std::string seg_name = engine.getSegmentName();
    EXPECT_TRUE(fake->install(seg_name, nullptr, nullptr).ok());
    engine.swapTransportForTest(type, fake);
    return fake;
}

void submitUnmergedBatchAndWait(TransferEngineImpl& client, SegmentID seg,
                                std::vector<uint8_t>& src,
                                std::vector<uint8_t>& dst, size_t count,
                                size_t bytes, TransportType hint) {
    std::vector<Request> reqs;
    reqs.reserve(count);
    for (size_t i = 0; i < count; ++i) {
        Request req{};
        req.opcode = Request::WRITE;
        req.source = src.data() + i * bytes;
        req.target_id = seg;
        req.target_offset = reinterpret_cast<uint64_t>(dst.data() + i * bytes);
        req.length = bytes;
        req.transport_hint = hint;
        reqs.push_back(req);
    }

    BatchID batch = client.allocateBatch(count);
    ASSERT_NE(batch, 0u);
    ASSERT_TRUE(client.submitTransfer(batch, reqs).ok());
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    TransferStatus ts{};
    while (true) {
        ASSERT_TRUE(client.getTransferStatus(batch, ts).ok());
        if (ts.s != PENDING && ts.s != INITIAL) break;
        ASSERT_LT(std::chrono::steady_clock::now(), deadline);
        std::this_thread::yield();
    }
    EXPECT_EQ(ts.s, COMPLETED);
    ASSERT_TRUE(client.freeBatch(batch).ok());
}

TEST(StagingPolicyTest,
     UnmergedTcpSubmitSkipsGetLocationWhenNoStagingTransport) {
#ifndef TENT_TEST_STAGING_PLATFORM_LOADER
    GTEST_SKIP() << "Platform::getLoader linker wrap unavailable";
#else
    CountingPlatformGuard guard;
    TransferEngineImpl server(makeMinimalP2PConfig(false));
    TransferEngineImpl client(makeMinimalP2PConfig(false));
    ASSERT_TRUE(server.available());
    ASSERT_TRUE(client.available());

    auto srv_tcp = installFake(server, TCP);
    auto cli_tcp = installFake(client, TCP);

    constexpr size_t kCount = 16;
    constexpr size_t kBytes = 64;
    std::vector<uint8_t> src(kCount * kBytes, 1);
    std::vector<uint8_t> dst(kCount * kBytes, 0);
    ASSERT_TRUE(server.registerLocalMemory(dst.data(), dst.size()).ok());
    ASSERT_TRUE(client.registerLocalMemory(src.data(), src.size()).ok());

    SegmentID seg = 0;
    ASSERT_TRUE(client.openSegment(seg, server.getSegmentName()).ok());

    g_get_location_calls.store(0, std::memory_order_relaxed);
    submitUnmergedBatchAndWait(client, seg, src, dst, kCount, kBytes, TCP);

    EXPECT_EQ(g_get_location_calls.load(std::memory_order_relaxed), 0u);
    EXPECT_EQ(cli_tcp->submit_calls.load(std::memory_order_relaxed), 1);

    ASSERT_TRUE(client.closeSegment(seg).ok());
    ASSERT_TRUE(client.unregisterLocalMemory(src.data(), src.size()).ok());
    ASSERT_TRUE(server.unregisterLocalMemory(dst.data(), dst.size()).ok());
#endif
}

TEST(StagingPolicyTest,
     UnmergedHpTcpSubmitSkipsGetLocationWhenNoStagingTransport) {
#ifndef TENT_TEST_STAGING_PLATFORM_LOADER
    GTEST_SKIP() << "Platform::getLoader linker wrap unavailable";
#else
    CountingPlatformGuard guard;
    TransferEngineImpl server(makeMinimalP2PConfig(false));
    TransferEngineImpl client(makeMinimalP2PConfig(false));
    ASSERT_TRUE(server.available());
    ASSERT_TRUE(client.available());

    auto srv_hp = installFake(server, HP_TCP);
    auto cli_hp = installFake(client, HP_TCP);

    constexpr size_t kCount = 8;
    constexpr size_t kBytes = 64;
    std::vector<uint8_t> src(kCount * kBytes, 2);
    std::vector<uint8_t> dst(kCount * kBytes, 0);
    ASSERT_TRUE(server.registerLocalMemory(dst.data(), dst.size()).ok());
    ASSERT_TRUE(client.registerLocalMemory(src.data(), src.size()).ok());

    SegmentID seg = 0;
    ASSERT_TRUE(client.openSegment(seg, server.getSegmentName()).ok());

    g_get_location_calls.store(0, std::memory_order_relaxed);
    submitUnmergedBatchAndWait(client, seg, src, dst, kCount, kBytes, HP_TCP);

    EXPECT_EQ(g_get_location_calls.load(std::memory_order_relaxed), 0u);
    EXPECT_EQ(cli_hp->submit_calls.load(std::memory_order_relaxed), 1);

    ASSERT_TRUE(client.closeSegment(seg).ok());
    ASSERT_TRUE(client.unregisterLocalMemory(src.data(), src.size()).ok());
    ASSERT_TRUE(server.unregisterLocalMemory(dst.data(), dst.size()).ok());
#endif
}

TEST(StagingPolicyTest, RdmaAndNvlinkPresentSkipsGetLocationForHostToHostTcp) {
#ifndef TENT_TEST_STAGING_PLATFORM_LOADER
    GTEST_SKIP() << "Platform::getLoader linker wrap unavailable";
#else
    CountingPlatformGuard guard;
    TransferEngineImpl server(makeMinimalP2PConfig(false));
    TransferEngineImpl client(makeMinimalP2PConfig(false));
    ASSERT_TRUE(server.available());
    ASSERT_TRUE(client.available());

    auto srv_tcp = installFake(server, TCP);
    auto cli_tcp = installFake(client, TCP);
    auto cli_rdma = installFake(client, RDMA);
    auto cli_nvlink = installFake(client, NVLINK);

    constexpr size_t kCount = 8;
    constexpr size_t kBytes = 64;
    std::vector<uint8_t> src(kCount * kBytes, 3);
    std::vector<uint8_t> dst(kCount * kBytes, 0);
    ASSERT_TRUE(server.registerLocalMemory(dst.data(), dst.size()).ok());
    ASSERT_TRUE(client.registerLocalMemory(src.data(), src.size()).ok());

    SegmentID seg = 0;
    ASSERT_TRUE(client.openSegment(seg, server.getSegmentName()).ok());

    g_get_location_calls.store(0, std::memory_order_relaxed);
    submitUnmergedBatchAndWait(client, seg, src, dst, kCount, kBytes, TCP);

    EXPECT_EQ(g_get_location_calls.load(std::memory_order_relaxed), 0u);
    EXPECT_EQ(cli_tcp->submit_calls.load(std::memory_order_relaxed), 1);

    ASSERT_TRUE(client.closeSegment(seg).ok());
    ASSERT_TRUE(client.unregisterLocalMemory(src.data(), src.size()).ok());
    ASSERT_TRUE(server.unregisterLocalMemory(dst.data(), dst.size()).ok());
#endif
}

TEST(StagingPolicyTest,
     HostOnlyCallerStillProbesRemoteTpuMluAndRdmaNvlinkCuda) {
#ifndef TENT_TEST_STAGING_PLATFORM_LOADER
    GTEST_SKIP() << "Platform::getLoader linker wrap unavailable";
#else
    CountingPlatformGuard guard;
    TransferEngineImpl server(makeMinimalP2PConfig(false));
    TransferEngineImpl client(makeMinimalP2PConfig(false));
    ASSERT_TRUE(server.available());
    ASSERT_TRUE(client.available());

    auto srv_tcp = installFake(server, TCP);
    auto cli_tcp = installFake(client, TCP);

    std::vector<uint8_t> local_src(4096, 4);
    ASSERT_TRUE(
        client.registerLocalMemory(local_src.data(), local_src.size()).ok());

    constexpr uint64_t kTpuAddr = 0x10000000ULL;
    constexpr uint64_t kMluAddr = 0x20000000ULL;
    constexpr uint64_t kCudaAddr = 0x30000000ULL;
    constexpr size_t kLen = 4096;
    ASSERT_TRUE(
        TransferEngineImplTestPeer::publishSyntheticRemoteBuffer(
            server, kTpuAddr, kLen, "tpu:0", Topology::MEM_UNKNOWN, {TCP})
            .ok());
    ASSERT_TRUE(TransferEngineImplTestPeer::publishSyntheticRemoteBuffer(
                    server, kMluAddr, kLen, "mlu:0", Topology::MEM_MLU, {TCP})
                    .ok());
    ASSERT_TRUE(
        TransferEngineImplTestPeer::publishSyntheticRemoteBuffer(
            server, kCudaAddr, kLen, "cuda:0", Topology::MEM_CUDA, {TCP})
            .ok());

    SegmentID seg = 0;
    ASSERT_TRUE(client.openSegment(seg, server.getSegmentName()).ok());

    auto make_req = [&](uint64_t remote_addr) {
        Request req{};
        req.opcode = Request::WRITE;
        req.source = local_src.data();
        req.target_id = seg;
        req.target_offset = remote_addr;
        req.length = 64;
        req.transport_hint = TCP;
        return req;
    };

    // Host-only caller -> remote TPU buffer: must probe and resolve remote
    // staging.
    {
        g_get_location_calls.store(0, std::memory_order_relaxed);
        std::vector<std::string> policy;
        TransferEngineImplTestPeer::findStagingPolicy(
            client, make_req(kTpuAddr), policy);
        EXPECT_EQ(g_get_location_calls.load(std::memory_order_relaxed), 1u);
        ASSERT_EQ(policy.size(), 3u);
        EXPECT_EQ(policy[1], "");
        EXPECT_EQ(policy[2], "cpu:0");
    }

    // Host-only caller -> remote MLU buffer: must probe and resolve remote
    // staging.
    {
        g_get_location_calls.store(0, std::memory_order_relaxed);
        std::vector<std::string> policy;
        TransferEngineImplTestPeer::findStagingPolicy(
            client, make_req(kMluAddr), policy);
        EXPECT_EQ(g_get_location_calls.load(std::memory_order_relaxed), 1u);
        ASSERT_EQ(policy.size(), 3u);
        EXPECT_EQ(policy[1], "");
        EXPECT_EQ(policy[2], "cpu:0");
    }

    // Host-only caller without RDMA+NVLink -> remote CUDA buffer: no staging
    // possible, skips getLocation().
    {
        g_get_location_calls.store(0, std::memory_order_relaxed);
        std::vector<std::string> policy;
        TransferEngineImplTestPeer::findStagingPolicy(
            client, make_req(kCudaAddr), policy);
        EXPECT_EQ(g_get_location_calls.load(std::memory_order_relaxed), 0u);
        EXPECT_TRUE(policy.empty());
    }

    // With RDMA + NVLink installed -> remote CUDA buffer: must probe and
    // resolve remote staging.
    auto cli_rdma = installFake(client, RDMA);
    auto cli_nvlink = installFake(client, NVLINK);
    {
        g_get_location_calls.store(0, std::memory_order_relaxed);
        std::vector<std::string> policy;
        TransferEngineImplTestPeer::findStagingPolicy(
            client, make_req(kCudaAddr), policy);
        EXPECT_EQ(g_get_location_calls.load(std::memory_order_relaxed), 1u);
        ASSERT_EQ(policy.size(), 3u);
        EXPECT_EQ(policy[1], "");
        EXPECT_EQ(policy[2], "cpu:0");
    }

    ASSERT_TRUE(client.closeSegment(seg).ok());
    ASSERT_TRUE(
        client.unregisterLocalMemory(local_src.data(), local_src.size()).ok());
#endif
}

TEST(StagingPolicyTest, MnnvlAndNvlinkPresentStillProbesPlainHostBuffer) {
#ifndef TENT_TEST_STAGING_PLATFORM_LOADER
    GTEST_SKIP() << "Platform::getLoader linker wrap unavailable";
#else
    CountingPlatformGuard guard;
    TransferEngineImpl server(makeMinimalP2PConfig(false));
    TransferEngineImpl client(makeMinimalP2PConfig(false));
    ASSERT_TRUE(server.available());
    ASSERT_TRUE(client.available());

    auto srv_tcp = installFake(server, TCP);
    auto cli_tcp = installFake(client, TCP);
    auto cli_mnnvl = installFake(client, MNNVL, /*dram_to_dram=*/false);
    auto cli_nvlink = installFake(client, NVLINK);

    std::vector<uint8_t> src(4096, 5);
    std::vector<uint8_t> dst(4096, 0);
    ASSERT_TRUE(server.registerLocalMemory(dst.data(), dst.size()).ok());
    ASSERT_TRUE(client.registerLocalMemory(src.data(), src.size()).ok());

    SegmentID seg = 0;
    ASSERT_TRUE(client.openSegment(seg, server.getSegmentName()).ok());

    Request req{};
    req.opcode = Request::WRITE;
    req.source = src.data();
    req.target_id = seg;
    req.target_offset = reinterpret_cast<uint64_t>(dst.data());
    req.length = 64;
    req.transport_hint = TCP;

    g_get_location_calls.store(0, std::memory_order_relaxed);
    std::vector<std::string> policy;
    TransferEngineImplTestPeer::findStagingPolicy(client, req, policy);
    EXPECT_EQ(g_get_location_calls.load(std::memory_order_relaxed), 1u);
    ASSERT_EQ(policy.size(), 3u);

    ASSERT_TRUE(client.closeSegment(seg).ok());
    ASSERT_TRUE(client.unregisterLocalMemory(src.data(), src.size()).ok());
    ASSERT_TRUE(server.unregisterLocalMemory(dst.data(), dst.size()).ok());
#endif
}

}  // namespace
}  // namespace tent
}  // namespace mooncake
