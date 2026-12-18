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
// End-to-end tests for Request::transport_hint added to
// TransferEngineImpl::submitTransfer:
//   * hint == UNSPEC keeps existing policy-driven behavior;
//   * hint pinned to RDMA / TCP routes the request onto that transport;
//   * hint to a disabled / capability-mismatched transport returns
//     InvalidArgument and does not mutate batch state;
//   * out-of-range hint is rejected up front.

#include <gtest/gtest.h>

#include <atomic>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <memory>
#include <string>
#include <variant>
#include <vector>

#ifdef USE_CUDA
#include "cuda_driver.h"
#include <cuda_runtime.h>
#endif

#include "tent/common/config.h"
#include "tent/common/types.h"
#include "tent/runtime/control_plane.h"
#include "tent/runtime/segment.h"
#include "tent/runtime/transfer_engine_impl.h"
#include "tent/runtime/transport.h"

#ifdef TENT_TEST_CUDA_POINTER_QUERY
namespace {
thread_local CUdeviceptr watched_pointer = 0;
thread_local int pointer_queries = 0;
thread_local int queries_before_failure = 0;
using PointerGetAttributesFn = decltype(&::cuPointerGetAttributes);
std::atomic<PointerGetAttributesFn> real_pointer_get_attributes{nullptr};
}  // namespace

extern "C" void* __real_dlsym(void* handle, const char* name);

extern "C" CUresult __wrap_cuPointerGetAttributes(
    unsigned int count, CUpointer_attribute* attributes, void** values,
    CUdeviceptr ptr) {
    if (watched_pointer && ptr == watched_pointer &&
        ++pointer_queries > queries_before_failure)
        return CUDA_ERROR_INVALID_CONTEXT;
    const auto real = real_pointer_get_attributes.load();
    return real ? real(count, attributes, values, ptr)
                : CUDA_ERROR_SHARED_OBJECT_SYMBOL_NOT_FOUND;
}

extern "C" void* __wrap_dlsym(void* handle, const char* name) {
    void* symbol = __real_dlsym(handle, name);
    if (symbol && std::strcmp(name, "cuPointerGetAttributes") == 0) {
        real_pointer_get_attributes.store(
            reinterpret_cast<PointerGetAttributesFn>(symbol));
        return reinterpret_cast<void*>(&__wrap_cuPointerGetAttributes);
    }
    return symbol;
}
#endif

#ifdef TENT_TEST_PLATFORM_LOADER
#include "tent/platform/cpu.h"

namespace mooncake {
namespace tent {
namespace {
std::atomic<bool> use_unknown_host_platform{false};

class UnknownHostPlatform : public CpuPlatform {
   public:
    explicit UnknownHostPlatform(std::shared_ptr<Config> conf)
        : CpuPlatform(std::move(conf)) {}
    MemoryType getMemoryType(void*) override { return MTYPE_UNKNOWN; }
    const std::vector<RangeLocation> getLocation(void* addr, size_t size,
                                                 bool) override {
        return {{(uint64_t)addr, size, kWildcardLocation}};
    }
};

// Host memory, except that addresses in [foreign_begin, foreign_end) report
// another memory type.
std::atomic<bool> use_mixed_type_platform{false};
std::atomic<uintptr_t> foreign_begin{0};
std::atomic<uintptr_t> foreign_end{0};

class MixedTypePlatform : public CpuPlatform {
   public:
    explicit MixedTypePlatform(std::shared_ptr<Config> conf)
        : CpuPlatform(std::move(conf)) {}
    MemoryType getMemoryType(void* addr) override {
        const auto address = reinterpret_cast<uintptr_t>(addr);
        if (address >= foreign_begin && address < foreign_end)
            return MTYPE_UNKNOWN;
        return CpuPlatform::getMemoryType(addr);
    }
};
}  // namespace

Platform& realPlatformLoader(std::shared_ptr<Config>) asm(
    "__real_" TENT_TEST_PLATFORM_LOADER);
Platform& wrappedPlatformLoader(std::shared_ptr<Config>) asm(
    "__wrap_" TENT_TEST_PLATFORM_LOADER);

Platform& wrappedPlatformLoader(std::shared_ptr<Config> conf) {
    if (use_unknown_host_platform) {
        static UnknownHostPlatform platform(conf);
        return platform;
    }
    if (use_mixed_type_platform) {
        static MixedTypePlatform platform(conf);
        return platform;
    }
    return realPlatformLoader(std::move(conf));
}
}  // namespace tent
}  // namespace mooncake
#endif

namespace mooncake {
// Reaches the engine's segment manager and its count of fresh selections.
class TransferEngineImplTestPeer {
   public:
    static uint64_t ownerRouteSelections(tent::TransferEngineImpl& engine) {
        return engine.owner_route_selections_.load(std::memory_order_relaxed);
    }

    // Gives the upper half of the registered local buffer at `addr` a second
    // location, as registering memory that spans two NUMA nodes does.
    static tent::Status splitLocalBuffer(tent::TransferEngineImpl& engine,
                                         void* addr) {
        return engine.metadata_->segmentManager().updateLocal(
            [addr](tent::SegmentDesc& desc) {
                auto& buffers =
                    std::get<tent::MemorySegmentDesc>(desc.detail).buffers;
                for (auto& buffer : buffers) {
                    if (buffer.addr != reinterpret_cast<uint64_t>(addr))
                        continue;
                    const uint64_t half = buffer.length / 2;
                    buffer.regions = {{half, "cpu:0"},
                                      {buffer.length - half, "cpu:1"}};
                    return tent::Status::OK();
                }
                return tent::Status::InvalidArgument("no such buffer");
            });
    }

    // Publishes the local descriptor again, unchanged.
    static tent::Status publishLocal(tent::TransferEngineImpl& engine) {
        return engine.metadata_->segmentManager().updateLocal(
            [](tent::SegmentDesc&) { return tent::Status::OK(); });
    }

    static tent::Status invalidateRemotes(tent::TransferEngineImpl& engine) {
        return engine.metadata_->segmentManager().invalidateAllCacheForRemote(
            "");
    }
};
}  // namespace mooncake

namespace mooncake {
namespace tent {
namespace {

// ---------------------------------------------------------------------------
// FakeTransport: minimal Transport that records itself on BufferDesc, claims
// dram_to_dram capability, and completes transfers synchronously. The
// per-instance submit_calls counter is what each test inspects to learn
// which transport the engine routed onto for a given request.
// ---------------------------------------------------------------------------
class FakeSubBatch : public Transport::SubBatch {
   public:
    size_t size() const override { return task_count; }
    size_t task_count = 0;
    std::vector<TransferStatus> statuses;
};

class FakeTransport : public Transport {
   public:
    explicit FakeTransport(TransportType self_type) : self_type_(self_type) {
        caps.dram_to_dram = true;
    }

    void enableGpuCapsForTest() {
        caps.gpu_to_gpu = true;
        caps.gpu_to_dram = true;
        caps.dram_to_gpu = true;
    }

    std::atomic<int> submit_calls{0};
    int warmup_calls = 0;
    int registration_calls = 0;
    std::vector<uint64_t> submitted_device_masks;
    std::vector<std::string> submitted_qp_pools;
    std::vector<size_t> submitted_request_counts;
    std::string fail_qp_pool_once;
    // Runs at the start of every submit, before anything is recorded.
    std::function<void()> on_submit;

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
        if (on_submit) on_submit();
        ++submit_calls;
        auto* fb = static_cast<FakeSubBatch*>(batch);
        submitted_device_masks.push_back(fb->device_mask);
        submitted_qp_pools.push_back(fb->qp_pool);
        submitted_request_counts.push_back(reqs.size());
        if (!fail_qp_pool_once.empty() && fb->qp_pool == fail_qp_pool_once) {
            fail_qp_pool_once.clear();
            return Status::InternalError("injected submit failure" LOC_MARK);
        }
        for (const auto& req : reqs) {
            fb->statuses.push_back({TransferStatusEnum::COMPLETED, req.length});
            fb->task_count++;
        }
        return Status::OK();
    }

    Status getTransferStatus(SubBatchRef batch, int task_id,
                             TransferStatus& status) override {
        auto* fb = static_cast<FakeSubBatch*>(batch);
        if (task_id < 0 || task_id >= (int)fb->statuses.size())
            return Status::InvalidArgument("bad task_id" LOC_MARK);
        status = fb->statuses[task_id];
        return Status::OK();
    }

    Status addMemoryBuffer(BufferDesc& desc, const MemoryOptions&) override {
        ++registration_calls;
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
    bool warmupMemory(void*, size_t) override {
        ++warmup_calls;
        return false;
    }
    const char* getName() const override {
        return self_type_ == RDMA ? "<fake-rdma>" : "<fake-tcp>";
    }

   private:
    TransportType self_type_;
};

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

std::shared_ptr<Config> makeMinimalP2PConfig() {
    auto cfg = std::make_shared<Config>();
    cfg->set("metadata_type", "p2p");
    cfg->set("metadata_servers", "");
    cfg->set("rpc_server_hostname", "127.0.0.1");
    cfg->set("rpc_server_port", "0");
    cfg->set("log_level", "warning");
    cfg->set("merge_requests", false);
    cfg->set("transports/tcp/enable", false);
    cfg->set("transports/shm/enable", false);
    cfg->set("transports/rdma/enable", false);
    cfg->set("transports/io_uring/enable", false);
    cfg->set("transports/nvlink/enable", false);
    cfg->set("transports/mnnvl/enable", false);
    cfg->set("transports/gds/enable", false);
    cfg->set("transports/ascend_direct/enable", false);
    return cfg;
}

void installFakeRdmaAndTcp(TransferEngineImpl& engine,
                           std::shared_ptr<FakeTransport>& rdma,
                           std::shared_ptr<FakeTransport>& tcp) {
    rdma = std::make_shared<FakeTransport>(RDMA);
    tcp = std::make_shared<FakeTransport>(TCP);
    std::string seg_name = engine.getSegmentName();
    ASSERT_TRUE(rdma->install(seg_name, nullptr, nullptr).ok());
    ASSERT_TRUE(tcp->install(seg_name, nullptr, nullptr).ok());
    engine.swapTransportForTest(RDMA, rdma);
    engine.swapTransportForTest(TCP, tcp);
}

Request makeLocalWriteRequest(uint8_t* buf, size_t len) {
    Request r;
    r.opcode = Request::WRITE;
    r.source = buf;
    r.target_id = LOCAL_SEGMENT_ID;
    r.target_offset = reinterpret_cast<uint64_t>(buf);
    r.length = len;
    return r;
}

#ifdef TENT_TEST_PLATFORM_LOADER
TEST(TransportRegistration, NonCudaUnknownHostMemoryKeepsLocationFallback) {
    use_unknown_host_platform = true;
    struct ResetPlatform {
        ~ResetPlatform() { use_unknown_host_platform = false; }
    } reset;
    TransferEngineImpl engine(makeMinimalP2PConfig());
    ASSERT_TRUE(engine.available());
    std::shared_ptr<FakeTransport> rdma, tcp;
    installFakeRdmaAndTcp(engine, rdma, tcp);
    std::vector<char> host(4096);
    auto& platform = Platform::getLoader();
    ASSERT_EQ(MTYPE_UNKNOWN, platform.getMemoryType(host.data()));
    const auto locations = platform.getLocation(host.data(), host.size());
    ASSERT_EQ(1, locations.size());
    EXPECT_EQ(kWildcardLocation, locations[0].location);
    ASSERT_TRUE(engine.registerLocalMemory(host.data(), host.size()).ok());
    EXPECT_EQ(1, rdma->warmup_calls);
    EXPECT_EQ(1, tcp->warmup_calls);
    EXPECT_EQ(1, rdma->registration_calls);
    EXPECT_EQ(1, tcp->registration_calls);
    EXPECT_TRUE(engine.unregisterLocalMemory(host.data(), host.size()).ok());
}
#endif

#ifdef USE_CUDA
TEST(TransportRegistration, ManagedMemoryNeverReachesWarmupOrRegistration) {
    int count = 0;
    if (cudaGetDeviceCount(&count) != cudaSuccess || count == 0) GTEST_SKIP();
    TransferEngineImpl engine(makeMinimalP2PConfig());
    ASSERT_TRUE(engine.available());
    std::shared_ptr<FakeTransport> rdma, tcp;
    installFakeRdmaAndTcp(engine, rdma, tcp);
    void* ptr = nullptr;
    ASSERT_EQ(cudaSuccess, cudaMallocManaged(&ptr, 4096));
    std::shared_ptr<void> allocation(ptr, [](void* p) { cudaFree(p); });
    for (const char* location : {"*", "cpu:0", "cuda:0"}) {
        MemoryOptions options;
        options.location = location;
        auto status = engine.registerLocalMemory({ptr}, {4096}, options);
        EXPECT_TRUE(status.IsInvalidArgument());
        EXPECT_NE(status.message().find("CUDA Managed memory"),
                  std::string_view::npos);
    }
    auto status = engine.registerLocalMemory(nullptr, 4096);
    EXPECT_TRUE(status.IsInvalidArgument());
    EXPECT_NE(status.message().find("CUresult " +
                                    std::to_string(CUDA_ERROR_INVALID_VALUE)),
              std::string_view::npos);
    std::vector<char> host(4096);
#ifdef TENT_TEST_CUDA_POINTER_QUERY
    watched_pointer = reinterpret_cast<CUdeviceptr>(host.data());
    pointer_queries = queries_before_failure = 0;
    status = engine.registerLocalMemory(host.data(), host.size());
    watched_pointer = 0;
    EXPECT_EQ(1, pointer_queries);
    EXPECT_TRUE(status.IsInvalidArgument());
    EXPECT_NE(status.message().find("CUresult " +
                                    std::to_string(CUDA_ERROR_INVALID_CONTEXT)),
              std::string_view::npos);
#endif
    EXPECT_EQ(0, rdma->warmup_calls);
    EXPECT_EQ(0, tcp->warmup_calls);
    EXPECT_EQ(0, rdma->registration_calls);
    EXPECT_EQ(0, tcp->registration_calls);
#ifdef TENT_TEST_CUDA_POINTER_QUERY
    watched_pointer = reinterpret_cast<CUdeviceptr>(host.data());
    pointer_queries = 0;
    queries_before_failure = 1;
#endif
    status = engine.registerLocalMemory(host.data(), host.size());
#ifdef TENT_TEST_CUDA_POINTER_QUERY
    watched_pointer = 0;
    EXPECT_EQ(1, pointer_queries);
#endif
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_EQ(1, rdma->registration_calls);
    EXPECT_EQ(1, tcp->registration_calls);
    EXPECT_TRUE(engine.unregisterLocalMemory(host.data(), host.size()).ok());
    void* device = nullptr;
    ASSERT_EQ(cudaSuccess, cudaMalloc(&device, 4096));
    std::shared_ptr<void> device_allocation(device,
                                            [](void* p) { cudaFree(p); });
    ASSERT_TRUE(engine.registerLocalMemory(device, 4096).ok());
    EXPECT_EQ(2, rdma->registration_calls);
    EXPECT_EQ(2, tcp->registration_calls);
    EXPECT_TRUE(engine.unregisterLocalMemory(device, 4096).ok());
}
#endif

// ---------------------------------------------------------------------------
// 1. hint=RDMA / hint=TCP routing
// ---------------------------------------------------------------------------

TEST(TransportHint, RoutesPinnedRequestsToHintedTransport) {
    auto cfg = makeMinimalP2PConfig();
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());

    std::shared_ptr<FakeTransport> fake_rdma, fake_tcp;
    installFakeRdmaAndTcp(engine, fake_rdma, fake_tcp);

    constexpr size_t kBufLen = 4096;
    std::vector<uint8_t> buf(kBufLen, 0x01);
    ASSERT_TRUE(engine.registerLocalMemory(buf.data(), kBufLen).ok());

    // Two batches, each with one hinted request. Use separate batches so
    // submit_calls is unambiguous about which transport handled which.
    BatchID b_rdma = engine.allocateBatch(2);
    BatchID b_tcp = engine.allocateBatch(2);
    ASSERT_NE(b_rdma, (BatchID)0);
    ASSERT_NE(b_tcp, (BatchID)0);

    Request r_rdma = makeLocalWriteRequest(buf.data(), kBufLen);
    r_rdma.transport_hint = RDMA;
    Request r_tcp = makeLocalWriteRequest(buf.data(), kBufLen);
    r_tcp.transport_hint = TCP;

    ASSERT_TRUE(engine.submitTransfer(b_rdma, {r_rdma}).ok());
    ASSERT_TRUE(engine.submitTransfer(b_tcp, {r_tcp}).ok());

    EXPECT_EQ(fake_rdma->submit_calls.load(), 1)
        << "RDMA hint should route onto the RDMA fake exactly once";
    EXPECT_EQ(fake_tcp->submit_calls.load(), 1)
        << "TCP hint should route onto the TCP fake exactly once";

    EXPECT_TRUE(engine.freeBatch(b_rdma).ok());
    EXPECT_TRUE(engine.freeBatch(b_tcp).ok());
    EXPECT_TRUE(engine.unregisterLocalMemory(buf.data(), kBufLen).ok());
}

TEST(TransportHint, ForceTcpOverridesLegacySelection) {
    auto cfg = makeMinimalP2PConfig();
    cfg->set("use_legacy_transport_selection", true);
    cfg->set("transports/force_tcp", true);
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());

    auto fake_shm = std::make_shared<FakeTransport>(SHM);
    auto fake_tcp = std::make_shared<FakeTransport>(TCP);
    std::string seg_name = engine.getSegmentName();
    ASSERT_TRUE(fake_shm->install(seg_name, nullptr, nullptr).ok());
    ASSERT_TRUE(fake_tcp->install(seg_name, nullptr, nullptr).ok());
    engine.swapTransportForTest(SHM, fake_shm);
    engine.swapTransportForTest(TCP, fake_tcp);

    constexpr size_t kBufLen = 4096;
    std::vector<uint8_t> buf(kBufLen, 0x01);
    ASSERT_TRUE(engine.registerLocalMemory(buf.data(), kBufLen).ok());

    BatchID batch_id = engine.allocateBatch(1);
    ASSERT_NE(batch_id, (BatchID)0);
    ASSERT_TRUE(engine
                    .submitTransfer(
                        batch_id, {makeLocalWriteRequest(buf.data(), kBufLen)})
                    .ok());

    EXPECT_EQ(fake_shm->submit_calls.load(), 0);
    EXPECT_EQ(fake_tcp->submit_calls.load(), 1);

    EXPECT_TRUE(engine.freeBatch(batch_id).ok());
    EXPECT_TRUE(engine.unregisterLocalMemory(buf.data(), kBufLen).ok());
}

// ---------------------------------------------------------------------------
// 2. Disabled transport rejected before batch state mutates
// ---------------------------------------------------------------------------

TEST(TransportHint, RejectsHintForTransportNotInstalled) {
    auto cfg = makeMinimalP2PConfig();
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());

    std::shared_ptr<FakeTransport> fake_rdma, fake_tcp;
    installFakeRdmaAndTcp(engine, fake_rdma, fake_tcp);
    // Intentionally leave GDS uninstalled.

    constexpr size_t kBufLen = 1024;
    std::vector<uint8_t> buf(kBufLen, 0x77);
    ASSERT_TRUE(engine.registerLocalMemory(buf.data(), kBufLen).ok());

    BatchID batch_id = engine.allocateBatch(2);
    Request bad = makeLocalWriteRequest(buf.data(), kBufLen);
    bad.transport_hint = GDS;

    auto status = engine.submitTransfer(batch_id, {bad});
    EXPECT_FALSE(status.ok());
    EXPECT_TRUE(status.IsInvalidArgument());
    EXPECT_EQ(fake_rdma->submit_calls.load(), 0);
    EXPECT_EQ(fake_tcp->submit_calls.load(), 0);

    EXPECT_TRUE(engine.freeBatch(batch_id).ok());
    EXPECT_TRUE(engine.unregisterLocalMemory(buf.data(), kBufLen).ok());
}

// ---------------------------------------------------------------------------
// 3. Out-of-range hint value rejected (defends against uninitialized C
//    struct fields and stray casts)
// ---------------------------------------------------------------------------

TEST(TransportHint, RejectsHintWithOutOfRangeValue) {
    auto cfg = makeMinimalP2PConfig();
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());

    std::shared_ptr<FakeTransport> fake_rdma, fake_tcp;
    installFakeRdmaAndTcp(engine, fake_rdma, fake_tcp);

    constexpr size_t kBufLen = 1024;
    std::vector<uint8_t> buf(kBufLen);
    ASSERT_TRUE(engine.registerLocalMemory(buf.data(), kBufLen).ok());

    BatchID batch_id = engine.allocateBatch(2);

    Request too_big = makeLocalWriteRequest(buf.data(), kBufLen);
    too_big.transport_hint = static_cast<TransportType>(123);
    EXPECT_TRUE(engine.submitTransfer(batch_id, {too_big}).IsInvalidArgument());

    Request negative = makeLocalWriteRequest(buf.data(), kBufLen);
    negative.transport_hint = static_cast<TransportType>(-1);
    EXPECT_TRUE(
        engine.submitTransfer(batch_id, {negative}).IsInvalidArgument());

    // Neither submission should have reached any transport.
    EXPECT_EQ(fake_rdma->submit_calls.load(), 0);
    EXPECT_EQ(fake_tcp->submit_calls.load(), 0);

    EXPECT_TRUE(engine.freeBatch(batch_id).ok());
    EXPECT_TRUE(engine.unregisterLocalMemory(buf.data(), kBufLen).ok());
}

// ---------------------------------------------------------------------------
// 4. UNSPEC keeps original policy-driven behavior intact
// ---------------------------------------------------------------------------

TEST(TransportHint, UnspecHintPreservesPolicyDrivenSelection) {
    auto cfg = makeMinimalP2PConfig();
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());

    std::shared_ptr<FakeTransport> fake_rdma, fake_tcp;
    installFakeRdmaAndTcp(engine, fake_rdma, fake_tcp);

    constexpr size_t kBufLen = 4096;
    std::vector<uint8_t> buf(kBufLen, 0xAA);
    ASSERT_TRUE(engine.registerLocalMemory(buf.data(), kBufLen).ok());

    BatchID batch_id = engine.allocateBatch(2);
    Request r = makeLocalWriteRequest(buf.data(), kBufLen);
    // r.transport_hint defaults to UNSPEC.

    ASSERT_TRUE(engine.submitTransfer(batch_id, {r}).ok());

    // The default policy prefers RDMA over TCP for memory segments, so
    // an UNSPEC request should land on RDMA. This guards the early-out
    // path that the change explicitly preserves.
    EXPECT_EQ(fake_rdma->submit_calls.load(), 1);
    EXPECT_EQ(fake_tcp->submit_calls.load(), 0);

    EXPECT_TRUE(engine.freeBatch(batch_id).ok());
    EXPECT_TRUE(engine.unregisterLocalMemory(buf.data(), kBufLen).ok());
}

// ---------------------------------------------------------------------------
// 5. Mixed hints in one batch: each request lands on its hinted transport
// ---------------------------------------------------------------------------

TEST(TransportHint, MixedHintsInBatchSplitAcrossTransports) {
    auto cfg = makeMinimalP2PConfig();
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());

    std::shared_ptr<FakeTransport> fake_rdma, fake_tcp;
    installFakeRdmaAndTcp(engine, fake_rdma, fake_tcp);

    constexpr size_t kBufLen = 8192;
    std::vector<uint8_t> buf(kBufLen, 0xBB);
    ASSERT_TRUE(engine.registerLocalMemory(buf.data(), kBufLen).ok());

    BatchID batch_id = engine.allocateBatch(4);

    Request r_rdma = makeLocalWriteRequest(buf.data(), 4096);
    r_rdma.transport_hint = RDMA;
    Request r_tcp = makeLocalWriteRequest(buf.data() + 4096, 4096);
    r_tcp.transport_hint = TCP;

    ASSERT_TRUE(engine.submitTransfer(batch_id, {r_rdma, r_tcp}).ok());

    EXPECT_EQ(fake_rdma->submit_calls.load(), 1);
    EXPECT_EQ(fake_tcp->submit_calls.load(), 1);

    EXPECT_TRUE(engine.freeBatch(batch_id).ok());
    EXPECT_TRUE(engine.unregisterLocalMemory(buf.data(), kBufLen).ok());
}

// ---------------------------------------------------------------------------
// 6. Requests using different RDMA policies must not share one scalar
//    SubBatch policy. The A/B/A order also verifies physical task IDs after
//    policy grouping remain aligned with the transport's append order.
// ---------------------------------------------------------------------------

TEST(TransportPolicy, SplitsRdmaSubBatchesByResolvedPolicy) {
    auto cfg = makeMinimalP2PConfig();
    cfg->set("merge_requests", true);
    json topology;
    topology["cpu:0"] = {{"mlx5_0"}, {"mlx5_1"}};
    cfg->set("topology/priority_matrix", topology);
    json policy_a;
    policy_a["name"] = "rdma-a";
    policy_a["segment_type"] = "memory";
    policy_a["transports"] = {"rdma"};
    policy_a["devices"] = {"mlx5_0"};
    policy_a["qp_pool"] = "pool-a";
    json policy_b;
    policy_b["name"] = "rdma-b";
    policy_b["segment_type"] = "memory";
    policy_b["transports"] = {"rdma"};
    policy_b["devices"] = {"mlx5_1"};
    policy_b["qp_pool"] = "pool-b";
    cfg->set("policy", json::array({policy_a, policy_b}));

    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());

    std::shared_ptr<FakeTransport> fake_rdma, fake_tcp;
    installFakeRdmaAndTcp(engine, fake_rdma, fake_tcp);

    constexpr size_t kRequestLengths[] = {1024, 2048, 3072};
    constexpr size_t kBufLen =
        kRequestLengths[0] + kRequestLengths[1] + kRequestLengths[2];
    std::vector<uint8_t> buf(kBufLen, 0xCC);
    ASSERT_TRUE(engine.registerLocalMemory(buf.data(), kBufLen).ok());

    Request request_a0 = makeLocalWriteRequest(buf.data(), kRequestLengths[0]);
    request_a0.policy_name = "rdma-a";
    Request request_b = makeLocalWriteRequest(buf.data() + kRequestLengths[0],
                                              kRequestLengths[1]);
    request_b.policy_name = "rdma-b";
    Request request_a1 = makeLocalWriteRequest(
        buf.data() + kRequestLengths[0] + kRequestLengths[1],
        kRequestLengths[2]);
    request_a1.policy_name = "rdma-a";

    BatchID batch_id = engine.allocateBatch(4);
    ASSERT_TRUE(
        engine.submitTransfer(batch_id, {request_a0, request_b, request_a1})
            .ok());

    ASSERT_EQ(fake_rdma->submit_calls.load(), 2);
    ASSERT_EQ(fake_rdma->submitted_request_counts.size(), 2u);
    EXPECT_EQ(fake_rdma->submitted_request_counts[0], 2u);
    EXPECT_EQ(fake_rdma->submitted_request_counts[1], 1u);
    ASSERT_EQ(fake_rdma->submitted_device_masks.size(), 2u);
    EXPECT_EQ(fake_rdma->submitted_device_masks[0], 1ULL);
    EXPECT_EQ(fake_rdma->submitted_device_masks[1], 1ULL << 1);
    ASSERT_EQ(fake_rdma->submitted_qp_pools.size(), 2u);
    EXPECT_EQ(fake_rdma->submitted_qp_pools[0], "pool-a");
    EXPECT_EQ(fake_rdma->submitted_qp_pools[1], "pool-b");

    for (size_t task_id = 0; task_id < 3; ++task_id) {
        TransferStatus status;
        ASSERT_TRUE(engine.getTransferStatus(batch_id, task_id, status).ok());
        EXPECT_EQ(status.s, TransferStatusEnum::COMPLETED);
        EXPECT_EQ(status.transferred_bytes, kRequestLengths[task_id]);
    }

    EXPECT_TRUE(engine.freeBatch(batch_id).ok());
    EXPECT_TRUE(engine.unregisterLocalMemory(buf.data(), kBufLen).ok());
}

// The Ascend platform classifies the source as device memory even for
// a host vector. Exercise the same policy and task mappings on both builds.
class DirectSubmitFake : public FakeTransport {
   public:
    explicit DirectSubmitFake(TransportType type) : FakeTransport(type) {
        caps.gpu_to_dram = true;
        caps.gpu_to_gpu = true;
    }
};

TEST(TransportPolicy, UnregisteredSourcesRespectSizeAndNamedPolicies) {
    auto cfg = makeMinimalP2PConfig();
    cfg->set("merge_requests", true);
    json small = {{"name", "small"},
                  {"segment_type", "memory"},
                  {"max_size", 128},
                  {"transports", {"ascend"}}};
    json large = {
        {"name", "large"}, {"segment_type", "memory"}, {"transports", {"tcp"}}};
    cfg->set("policy", json::array({small, large}));
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());
    auto direct = std::make_shared<DirectSubmitFake>(AscendDirect);
    auto tcp = std::make_shared<DirectSubmitFake>(TCP);
    engine.swapTransportForTest(AscendDirect, direct);
    engine.swapTransportForTest(TCP, tcp);

    std::vector<uint8_t> target(2048), source(2048);
    ASSERT_TRUE(engine.registerLocalMemory(target.data(), target.size()).ok());
    auto make_request = [&](size_t offset, size_t length) {
        auto req = makeLocalWriteRequest(target.data() + offset, length);
        req.source = source.data() + offset;
        return req;
    };
    auto named = make_request(1024, 64);
    named.policy_name = "large";
    const auto batch = engine.allocateBatch(4);
    ASSERT_TRUE(
        engine
            .submitTransfer(batch, {make_request(0, 64), make_request(64, 256),
                                    make_request(512, 64), named})
            .ok());
    EXPECT_EQ(direct->submitted_request_counts, std::vector<size_t>({2}));
    EXPECT_EQ(tcp->submitted_request_counts, std::vector<size_t>({2}));
    EXPECT_TRUE(engine.freeBatch(batch).ok());
    EXPECT_TRUE(
        engine.unregisterLocalMemory(target.data(), target.size()).ok());
}

TEST(TransportPolicy, AppendedMergedOwnersPreservePublicLengths) {
    auto cfg = makeMinimalP2PConfig();
    cfg->set("merge_requests", true);
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());
    auto rdma = std::make_shared<DirectSubmitFake>(RDMA);
    engine.swapTransportForTest(RDMA, rdma);
    std::vector<uint8_t> buf(4096);
    ASSERT_TRUE(engine.registerLocalMemory(buf.data(), buf.size()).ok());
    const auto batch = engine.allocateBatch(4);
    auto write = [&](size_t offset, size_t length) {
        return makeLocalWriteRequest(buf.data() + offset, length);
    };
    ASSERT_TRUE(engine.submitTransfer(batch, {write(0, 16)}).ok());
    ASSERT_TRUE(engine
                    .submitTransfer(
                        batch, {write(128, 64), write(512, 32), write(32, 96)})
                    .ok());
    EXPECT_EQ(rdma->submitted_request_counts, std::vector<size_t>({1, 2}));
    const size_t lengths[] = {16, 64, 32, 96};
    for (size_t i = 0; i < 4; ++i) {
        TransferStatus status;
        ASSERT_TRUE(engine.getTransferStatus(batch, i, status).ok());
        EXPECT_EQ(status.s, TransferStatusEnum::COMPLETED);
        EXPECT_EQ(status.transferred_bytes, lengths[i]);
    }
    EXPECT_TRUE(engine.freeBatch(batch).ok());
    EXPECT_TRUE(engine.unregisterLocalMemory(buf.data(), buf.size()).ok());
}

// A policy bounded by size selects by length. Requests in the same buffers
// with the same fields but another length must be selected on their own,
// not take the selection made for the request before them.
TEST(TransportPolicy, SizeBoundedPoliciesSelectEachLength) {
    auto cfg = makeMinimalP2PConfig();
    json topology;
    topology["cpu:0"] = {{"mlx5_0"}, {"mlx5_1"}};
    cfg->set("topology/priority_matrix", topology);
    json small;
    small["name"] = "rdma-small";
    small["segment_type"] = "memory";
    small["transports"] = {"rdma"};
    small["devices"] = {"mlx5_0"};
    small["qp_pool"] = "pool-small";
    small["max_size"] = 2048;
    json large;
    large["name"] = "rdma-large";
    large["segment_type"] = "memory";
    large["transports"] = {"rdma"};
    large["devices"] = {"mlx5_1"};
    large["qp_pool"] = "pool-large";
    large["min_size"] = 2049;
    cfg->set("policy", json::array({small, large}));

    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());

    std::shared_ptr<FakeTransport> fake_rdma, fake_tcp;
    installFakeRdmaAndTcp(engine, fake_rdma, fake_tcp);

    constexpr size_t kSmall = 1024;
    constexpr size_t kLarge = 4096;
    const std::vector<size_t> lengths = {kSmall, kSmall, kLarge, kLarge,
                                         kSmall};
    size_t buf_len = 0;
    for (size_t length : lengths) buf_len += length;
    std::vector<uint8_t> buf(buf_len, 0xCC);
    ASSERT_TRUE(engine.registerLocalMemory(buf.data(), buf_len).ok());

    std::vector<Request> requests;
    size_t offset = 0;
    for (size_t length : lengths) {
        requests.push_back(makeLocalWriteRequest(buf.data() + offset, length));
        offset += length;
    }
    BatchID batch_id = engine.allocateBatch(lengths.size());
    ASSERT_TRUE(engine.submitTransfer(batch_id, requests).ok());

    ASSERT_EQ(fake_rdma->submitted_qp_pools.size(), 2u);
    EXPECT_EQ(fake_rdma->submitted_qp_pools[0], "pool-small");
    EXPECT_EQ(fake_rdma->submitted_qp_pools[1], "pool-large");
    ASSERT_EQ(fake_rdma->submitted_request_counts.size(), 2u);
    EXPECT_EQ(fake_rdma->submitted_request_counts[0], 3u);
    EXPECT_EQ(fake_rdma->submitted_request_counts[1], 2u);
    ASSERT_EQ(fake_rdma->submitted_device_masks.size(), 2u);
    EXPECT_EQ(fake_rdma->submitted_device_masks[0], 1ULL);
    EXPECT_EQ(fake_rdma->submitted_device_masks[1], 1ULL << 1);

    for (size_t task_id = 0; task_id < lengths.size(); ++task_id) {
        TransferStatus status;
        ASSERT_TRUE(engine.getTransferStatus(batch_id, task_id, status).ok());
        EXPECT_EQ(status.s, TransferStatusEnum::COMPLETED);
        EXPECT_EQ(status.transferred_bytes, lengths[task_id]);
    }

    EXPECT_TRUE(engine.freeBatch(batch_id).ok());
    EXPECT_TRUE(engine.unregisterLocalMemory(buf.data(), buf_len).ok());
}

// Registrations may overlap. The buffer list is sorted by address, and a
// range is found in the first registration that holds it. A request whose
// target lies inside the registration an earlier request was selected in
// must still be selected on its own when another registration holds it
// first.
TEST(TransportPolicy, OverlappingRegistrationsSelectEachRequest) {
    auto cfg = makeMinimalP2PConfig();
    // Without merging, requests are planned in the order given.
    cfg->set("merge_requests", false);
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());

    std::shared_ptr<FakeTransport> fake_rdma, fake_tcp;
    installFakeRdmaAndTcp(engine, fake_rdma, fake_tcp);

    constexpr size_t kLen = 4096;
    std::vector<uint8_t> src(2 * kLen, 0xCC);
    std::vector<uint8_t> dst(3 * kLen, 0);
    ASSERT_TRUE(engine.registerLocalMemory(src.data(), 2 * kLen).ok());
    // In units of kLen, [0, 2) for TCP only and [1, 3) for any transport:
    // [1, 2) is found in the TCP-only one, [2, 3) only in the other.
    MemoryOptions tcp_only;
    tcp_only.type = TCP;
    ASSERT_TRUE(
        engine.registerLocalMemory({dst.data()}, {2 * kLen}, tcp_only).ok());
    ASSERT_TRUE(engine.registerLocalMemory(dst.data() + kLen, 2 * kLen).ok());

    auto write = [&](size_t src_unit, size_t dst_unit) {
        Request r = makeLocalWriteRequest(src.data() + src_unit * kLen, kLen);
        r.target_offset =
            reinterpret_cast<uint64_t>(dst.data() + dst_unit * kLen);
        return r;
    };
    // The first goes over RDMA; the second lies inside the registration the
    // first was found in, but is found in the TCP-only one.
    const std::vector<Request> requests = {write(0, 2), write(1, 1)};
    BatchID batch_id = engine.allocateBatch(requests.size());
    ASSERT_TRUE(engine.submitTransfer(batch_id, requests).ok());

    EXPECT_EQ(fake_rdma->submit_calls.load(), 1);
    EXPECT_EQ(fake_tcp->submit_calls.load(), 1);
    for (size_t task_id = 0; task_id < requests.size(); ++task_id) {
        TransferStatus status;
        ASSERT_TRUE(engine.getTransferStatus(batch_id, task_id, status).ok());
        EXPECT_EQ(status.s, TransferStatusEnum::COMPLETED);
    }

    EXPECT_TRUE(engine.freeBatch(batch_id).ok());
    (void)engine.unregisterLocalMemory(dst.data() + kLen, 2 * kLen);
    (void)engine.unregisterLocalMemory(dst.data(), 2 * kLen);
    (void)engine.unregisterLocalMemory(src.data(), 2 * kLen);
}

// A buffer with regions has more than one location. Requests in it are
// selected one by one; requests in a buffer with one location share one
// selection per submit.
TEST(TransportPolicy, BuffersWithRegionsSelectEachRequest) {
    auto cfg = makeMinimalP2PConfig();
    // Without merging, every request is an owner of its own.
    cfg->set("merge_requests", false);
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());

    std::shared_ptr<FakeTransport> fake_rdma, fake_tcp;
    installFakeRdmaAndTcp(engine, fake_rdma, fake_tcp);

    constexpr size_t kLen = 4096;
    constexpr size_t kRequests = 4;
    std::vector<uint8_t> buf(kRequests * kLen, 0xCC);
    ASSERT_TRUE(engine.registerLocalMemory(buf.data(), buf.size()).ok());

    // The number of selections the submit ran.
    auto submit = [&]() -> uint64_t {
        std::vector<Request> requests;
        for (size_t i = 0; i < kRequests; ++i)
            requests.push_back(
                makeLocalWriteRequest(buf.data() + i * kLen, kLen));
        const uint64_t before =
            TransferEngineImplTestPeer::ownerRouteSelections(engine);
        BatchID batch_id = engine.allocateBatch(kRequests);
        EXPECT_TRUE(engine.submitTransfer(batch_id, requests).ok());
        for (size_t task_id = 0; task_id < kRequests; ++task_id) {
            TransferStatus status;
            EXPECT_TRUE(
                engine.getTransferStatus(batch_id, task_id, status).ok());
            EXPECT_EQ(status.s, TransferStatusEnum::COMPLETED);
        }
        EXPECT_TRUE(engine.freeBatch(batch_id).ok());
        return TransferEngineImplTestPeer::ownerRouteSelections(engine) -
               before;
    };

    EXPECT_EQ(submit(), 1u);
    ASSERT_TRUE(
        TransferEngineImplTestPeer::splitLocalBuffer(engine, buf.data()).ok());
    EXPECT_EQ(submit(), kRequests);
    EXPECT_EQ(fake_rdma->submit_calls.load(), 2);

    EXPECT_TRUE(engine.unregisterLocalMemory(buf.data(), buf.size()).ok());
}

// The segments of one submit share a selection while the descriptors it
// read are current. A new local snapshot, or an invalidation of the remote
// descriptor caches, between two segments makes the next segment select
// again.
TEST(TransportPolicy, NewDescriptorSnapshotsEndSelectionReuse) {
    auto cfg = makeMinimalP2PConfig();
    cfg->set("merge_requests", false);
    cfg->set("submit_segment_size", 2);
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());

    std::shared_ptr<FakeTransport> fake_rdma, fake_tcp;
    installFakeRdmaAndTcp(engine, fake_rdma, fake_tcp);

    constexpr size_t kLen = 4096;
    constexpr size_t kRequests = 6;  // three segments of two
    std::vector<uint8_t> buf(kRequests * kLen, 0xCC);
    ASSERT_TRUE(engine.registerLocalMemory(buf.data(), buf.size()).ok());

    auto submit = [&]() -> uint64_t {
        std::vector<Request> requests;
        for (size_t i = 0; i < kRequests; ++i)
            requests.push_back(
                makeLocalWriteRequest(buf.data() + i * kLen, kLen));
        const uint64_t before =
            TransferEngineImplTestPeer::ownerRouteSelections(engine);
        BatchID batch_id = engine.allocateBatch(kRequests);
        EXPECT_TRUE(engine.submitTransfer(batch_id, requests).ok());
        for (size_t task_id = 0; task_id < kRequests; ++task_id) {
            TransferStatus status;
            EXPECT_TRUE(
                engine.getTransferStatus(batch_id, task_id, status).ok());
            EXPECT_EQ(status.s, TransferStatusEnum::COMPLETED);
        }
        EXPECT_TRUE(engine.freeBatch(batch_id).ok());
        return TransferEngineImplTestPeer::ownerRouteSelections(engine) -
               before;
    };

    // Three segments, one selection.
    EXPECT_EQ(submit(), 1u);
    EXPECT_EQ(fake_rdma->submit_calls.load(), 3);

    // After the first segment a new local snapshot, after the second an
    // invalidation of the remote caches: each later segment selects again.
    int segments = 0;
    fake_rdma->on_submit = [&]() {
        ++segments;
        if (segments == 1) {
            EXPECT_TRUE(TransferEngineImplTestPeer::publishLocal(engine).ok());
        } else if (segments == 2) {
            EXPECT_TRUE(
                TransferEngineImplTestPeer::invalidateRemotes(engine).ok());
        }
    };
    EXPECT_EQ(submit(), 3u);
    EXPECT_EQ(segments, 3);
    fake_rdma->on_submit = nullptr;

    EXPECT_TRUE(engine.unregisterLocalMemory(buf.data(), buf.size()).ok());
}

#ifdef TENT_TEST_PLATFORM_LOADER
// A kept selection is for a host-memory source. A later request found in the
// same registered buffers, whose source reports another memory type, is
// selected on its own.
TEST(TransportPolicy, KeptSelectionRechecksTheSourceMemoryType) {
    use_mixed_type_platform = true;
    struct ResetPlatform {
        ~ResetPlatform() {
            use_mixed_type_platform = false;
            foreign_begin = 0;
            foreign_end = 0;
        }
    } reset;
    auto cfg = makeMinimalP2PConfig();
    cfg->set("merge_requests", false);
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());

    std::shared_ptr<FakeTransport> fake_rdma, fake_tcp;
    installFakeRdmaAndTcp(engine, fake_rdma, fake_tcp);

    constexpr size_t kLen = 4096;
    std::vector<uint8_t> buf(3 * kLen, 0xCC);
    ASSERT_TRUE(engine.registerLocalMemory(buf.data(), buf.size()).ok());
    foreign_begin = reinterpret_cast<uintptr_t>(buf.data() + 2 * kLen);
    foreign_end = foreign_begin + kLen;

    // The second request takes the first's selection; the third, from the
    // foreign range, does not.
    const std::vector<Request> requests = {
        makeLocalWriteRequest(buf.data(), kLen),
        makeLocalWriteRequest(buf.data() + kLen, kLen),
        makeLocalWriteRequest(buf.data() + 2 * kLen, kLen)};
    const uint64_t before =
        TransferEngineImplTestPeer::ownerRouteSelections(engine);
    BatchID batch_id = engine.allocateBatch(requests.size());
    (void)engine.submitTransfer(batch_id, requests);
    EXPECT_EQ(TransferEngineImplTestPeer::ownerRouteSelections(engine) - before,
              2u);
    (void)engine.freeBatch(batch_id);
    (void)engine.unregisterLocalMemory(buf.data(), buf.size());
}
#endif

// A failed homogeneous group may return without appending any transport task.
// The next group must derive its task ID from the SubBatch's actual size, not
// from the number of requests the engine intended to submit.
TEST(TransportPolicy, SyncFailureDoesNotShiftLaterGroupTaskIds) {
    auto cfg = makeMinimalP2PConfig();
    json topology;
    topology["cpu:0"] = {{"mlx5_0"}, {"mlx5_1"}};
    cfg->set("topology/priority_matrix", topology);
    json failing_policy;
    failing_policy["name"] = "rdma-fail";
    failing_policy["segment_type"] = "memory";
    failing_policy["transports"] = {"rdma"};
    failing_policy["devices"] = {"mlx5_0"};
    failing_policy["qp_pool"] = "pool-fail";
    json succeeding_policy;
    succeeding_policy["name"] = "rdma-ok";
    succeeding_policy["segment_type"] = "memory";
    succeeding_policy["transports"] = {"rdma"};
    succeeding_policy["devices"] = {"mlx5_1"};
    succeeding_policy["qp_pool"] = "pool-ok";
    cfg->set("policy", json::array({failing_policy, succeeding_policy}));

    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());

    std::shared_ptr<FakeTransport> fake_rdma, fake_tcp;
    installFakeRdmaAndTcp(engine, fake_rdma, fake_tcp);
    fake_rdma->fail_qp_pool_once = "pool-fail";

    constexpr size_t kRequestLength = 4096;
    constexpr size_t kBufLen = 2 * kRequestLength;
    std::vector<uint8_t> buf(kBufLen, 0xDD);
    ASSERT_TRUE(engine.registerLocalMemory(buf.data(), kBufLen).ok());

    Request failing = makeLocalWriteRequest(buf.data(), kRequestLength);
    failing.policy_name = "rdma-fail";
    Request succeeding =
        makeLocalWriteRequest(buf.data() + kRequestLength, kRequestLength);
    succeeding.policy_name = "rdma-ok";

    BatchID batch_id = engine.allocateBatch(2);
    ASSERT_TRUE(engine.submitTransfer(batch_id, {failing, succeeding}).ok());
    ASSERT_EQ(fake_rdma->submit_calls.load(), 2);

    TransferStatus failed_status;
    ASSERT_TRUE(engine.getTransferStatus(batch_id, 0, failed_status).ok());
    EXPECT_EQ(failed_status.s, TransferStatusEnum::FAILED);

    TransferStatus completed_status;
    ASSERT_TRUE(engine.getTransferStatus(batch_id, 1, completed_status).ok());
    EXPECT_EQ(completed_status.s, TransferStatusEnum::COMPLETED);

    EXPECT_TRUE(engine.freeBatch(batch_id).ok());
    EXPECT_TRUE(engine.unregisterLocalMemory(buf.data(), kBufLen).ok());
}

// Verify DirectRouteCache keeps routes separate by request length whenever
// TransportSelector reports size-constrained selector policies.
TEST(TransportPolicy, DirectRouteCacheRespectsSizeConstrainedPolicies) {
    auto cfg = makeMinimalP2PConfig();
    cfg->set("merge_requests", true);
    json small_tcp;
    small_tcp["name"] = "small-tcp";
    small_tcp["segment_type"] = "memory";
    small_tcp["max_size"] = 256;
    small_tcp["transports"] = {"tcp"};
    json large_rdma;
    large_rdma["name"] = "large-rdma";
    large_rdma["segment_type"] = "memory";
    large_rdma["min_size"] = 257;
    large_rdma["transports"] = {"rdma"};
    cfg->set("policy", json::array({small_tcp, large_rdma}));

    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());
    std::shared_ptr<FakeTransport> fake_rdma, fake_tcp;
    installFakeRdmaAndTcp(engine, fake_rdma, fake_tcp);
    fake_rdma->enableGpuCapsForTest();
    fake_tcp->enableGpuCapsForTest();

    std::vector<uint8_t> buf(4096, 0xAB);
    ASSERT_TRUE(engine.registerLocalMemory(buf.data(), buf.size()).ok());

    // Cycle 3 distinct slice sizes (64B -> TCP, 192B -> TCP, 512B -> RDMA)
    // inside the same registered buffer, separated by gaps so they do not
    // merge, exercising 4-way associativity for 3-slice-per-layer layouts
    // (e.g. K/V/Indexer) alongside size-constrained policies.
    std::vector<Request> reqs = {
        makeLocalWriteRequest(buf.data() + 0, 64),
        makeLocalWriteRequest(buf.data() + 128, 192),
        makeLocalWriteRequest(buf.data() + 512, 512),
        makeLocalWriteRequest(buf.data() + 1280, 64),
        makeLocalWriteRequest(buf.data() + 1536, 192),
        makeLocalWriteRequest(buf.data() + 2048, 512),
    };
    BatchID batch_id = engine.allocateBatch(reqs.size());
    ASSERT_TRUE(engine.submitTransfer(batch_id, reqs).ok());
    ASSERT_EQ(fake_tcp->submitted_request_counts.size(), 1u);
    ASSERT_EQ(fake_rdma->submitted_request_counts.size(), 1u);
    EXPECT_EQ(fake_tcp->submitted_request_counts[0], 4u);
    EXPECT_EQ(fake_rdma->submitted_request_counts[0], 2u);

    EXPECT_TRUE(engine.freeBatch(batch_id).ok());
    EXPECT_TRUE(engine.unregisterLocalMemory(buf.data(), buf.size()).ok());
}

// Verify DirectRouteCache is cleared and disabled for the rest of the batch if
// any request triggers invalidateRemote() inside resolveTransport().
TEST(TransportPolicy, DirectRouteCacheInvalidatesAfterMetadataRefresh) {
    auto peer_cfg = makeMinimalP2PConfig();
    peer_cfg->set("merge_requests", true);
    TransferEngineImpl peer(peer_cfg);
    ASSERT_TRUE(peer.available());
    auto peer_fabric = std::make_shared<FakeTransport>(FABRIC);
    auto peer_tcp = std::make_shared<FakeTransport>(TCP);
    std::string peer_seg = peer.getSegmentName();
    ASSERT_TRUE(peer_fabric->install(peer_seg, nullptr, nullptr).ok());
    ASSERT_TRUE(peer_tcp->install(peer_seg, nullptr, nullptr).ok());
    peer_fabric->enableGpuCapsForTest();
    peer_tcp->enableGpuCapsForTest();
    peer.swapTransportForTest(FABRIC, peer_fabric);
    peer.swapTransportForTest(TCP, peer_tcp);

    std::vector<uint8_t> remote_buf_a(4096, 0x11);
    std::vector<uint8_t> remote_buf_b(4096, 0x22);
    // Initial remote state: buf_a supports FABRIC+TCP, buf_b supports TCP only.
    ASSERT_TRUE(
        peer.registerLocalMemory(remote_buf_a.data(), remote_buf_a.size())
            .ok());
    peer.swapTransportForTest(FABRIC, nullptr);
    ASSERT_TRUE(
        peer.registerLocalMemory(remote_buf_b.data(), remote_buf_b.size())
            .ok());
    peer.swapTransportForTest(FABRIC, peer_fabric);

    auto client_cfg = makeMinimalP2PConfig();
    client_cfg->set("merge_requests", true);

    TransferEngineImpl client(client_cfg);
    ASSERT_TRUE(client.available());
    auto client_fabric = std::make_shared<FakeTransport>(FABRIC);
    auto client_tcp = std::make_shared<FakeTransport>(TCP);
    std::string client_seg = client.getSegmentName();
    ASSERT_TRUE(client_fabric->install(client_seg, nullptr, nullptr).ok());
    ASSERT_TRUE(client_tcp->install(client_seg, nullptr, nullptr).ok());
    client_fabric->enableGpuCapsForTest();
    client_tcp->enableGpuCapsForTest();
    client.swapTransportForTest(FABRIC, client_fabric);
    client.swapTransportForTest(TCP, client_tcp);

    SegmentID remote_id = 0;
    ASSERT_TRUE(client.openSegment(remote_id, peer.getSegmentName()).ok());
    // Prime client's thread-local remote cache with the initial peer metadata.
    SegmentInfo initial_info;
    ASSERT_TRUE(client.getSegmentInfo(remote_id, initial_info).ok());

    // Now swap remote capabilities on peer: buf_a becomes TCP-only, buf_b
    // gains FABRIC+TCP.
    ASSERT_TRUE(
        peer.unregisterLocalMemory(remote_buf_a.data(), remote_buf_a.size())
            .ok());
    ASSERT_TRUE(
        peer.unregisterLocalMemory(remote_buf_b.data(), remote_buf_b.size())
            .ok());
    ASSERT_TRUE(
        peer.registerLocalMemory(remote_buf_b.data(), remote_buf_b.size())
            .ok());
    peer.swapTransportForTest(FABRIC, nullptr);
    ASSERT_TRUE(
        peer.registerLocalMemory(remote_buf_a.data(), remote_buf_a.size())
            .ok());
    peer.swapTransportForTest(FABRIC, peer_fabric);

    // Keep local_buf unregistered so pass_through preserves the A -> B -> C
    // request order (matching UBMem / unregistered-source batches).
    std::vector<uint8_t> local_buf(4096, 0x33);
    auto make_remote_write = [&](size_t local_off, uint8_t* remote_base,
                                 size_t remote_off, TransportType hint) {
        Request r;
        r.opcode = Request::WRITE;
        r.source = local_buf.data() + local_off;
        r.target_id = remote_id;
        r.target_offset = reinterpret_cast<uint64_t>(remote_base) + remote_off;
        r.length = 64;
        r.transport_hint = hint;
        return r;
    };

    // Request A hits stale cache -> FABRIC (or fresh -> TCP if proactive push
    // already arrived). Request B hints FABRIC on buf_b, forcing
    // invalidateRemote() if stale, refreshing buf_a to TCP-only. Request C
    // targets buf_a with identical key to A and must NEVER reuse stale FABRIC.
    std::vector<Request> reqs = {
        make_remote_write(0, remote_buf_a.data(), 0, UNSPEC),
        make_remote_write(128, remote_buf_b.data(), 0, FABRIC),
        make_remote_write(256, remote_buf_a.data(), 128, UNSPEC),
    };
    BatchID batch_id = client.allocateBatch(reqs.size());
    ASSERT_TRUE(client.submitTransfer(batch_id, reqs).ok());
    ASSERT_EQ(client_tcp->submitted_request_counts.size(), 1u);
    ASSERT_EQ(client_fabric->submitted_request_counts.size(), 1u);
    // Request C (at minimum; also A if proactive invalidation beat submit)
    // must route via TCP rather than reusing a stale FABRIC cache entry.
    EXPECT_GE(client_tcp->submitted_request_counts[0], 1u);
    EXPECT_LE(client_fabric->submitted_request_counts[0], 2u);
    EXPECT_EQ(client_fabric->submitted_request_counts[0] +
                  client_tcp->submitted_request_counts[0],
              3u);

    EXPECT_TRUE(client.freeBatch(batch_id).ok());
    EXPECT_TRUE(client.closeSegment(remote_id).ok());
    EXPECT_TRUE(
        peer.unregisterLocalMemory(remote_buf_a.data(), remote_buf_a.size())
            .ok());
    EXPECT_TRUE(
        peer.unregisterLocalMemory(remote_buf_b.data(), remote_buf_b.size())
            .ok());
}

}  // namespace
}  // namespace tent
}  // namespace mooncake
