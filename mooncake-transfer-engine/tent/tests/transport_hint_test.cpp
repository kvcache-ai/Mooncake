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
#include <numeric>
#include <string>
#include <utility>
#include <vector>

#ifdef USE_CUDA
#include "cuda_driver.h"
#include <cuda_runtime.h>
#endif

#include "tent/common/config.h"
#include "tent/common/types.h"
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
    return realPlatformLoader(std::move(conf));
}
}  // namespace tent
}  // namespace mooncake
#endif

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
    // Requests of this length report FAILED when polled. Zero disables it.
    size_t fail_length = 0;
    // Runs once, at the next capability check of a route selection.
    mutable std::function<void()> on_next_selection;

    const Capabilities capabilities() const override {
        if (auto hook = std::exchange(on_next_selection, nullptr)) hook();
        return caps;
    }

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
            if (fail_length && req.length == fail_length)
                fb->statuses.push_back({TransferStatusEnum::FAILED, 0});
            else
                fb->statuses.push_back(
                    {TransferStatusEnum::COMPLETED, req.length});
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

    std::string export_attr;

    Status addMemoryBuffer(BufferDesc& desc, const MemoryOptions&) override {
        ++registration_calls;
        desc.transports.push_back(self_type_);
        if (!export_attr.empty())
            desc.transport_attrs[self_type_] = export_attr;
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

// The peer's update arrives while the first request is being routed, and the
// second request's lookup picks it up without a failed selection. The third
// request, with the same key as the first, must not reuse the first's route.
TEST(TransportPolicy, DirectRouteCacheDropsRoutesWhenPeerUpdatesMidSubmit) {
    for (size_t segment_size : {0, 2}) {
        SCOPED_TRACE(segment_size);
        TransferEngineImpl peer(makeMinimalP2PConfig());
        ASSERT_TRUE(peer.available());
        auto peer_fabric = std::make_shared<FakeTransport>(FABRIC);
        peer.swapTransportForTest(FABRIC, peer_fabric);
        peer.swapTransportForTest(TCP, std::make_shared<FakeTransport>(TCP));

        auto cfg = makeMinimalP2PConfig();
        cfg->set("merge_requests", true);
        cfg->set("submit_segment_size", segment_size);
        TransferEngineImpl client(cfg);
        ASSERT_TRUE(client.available());
        auto fabric = std::make_shared<FakeTransport>(FABRIC);
        auto tcp = std::make_shared<FakeTransport>(TCP);
        client.swapTransportForTest(FABRIC, fabric);
        client.swapTransportForTest(TCP, tcp);

        std::vector<uint8_t> remote_a(4096), remote_b(4096), local(4096);
        auto publish = [&](std::vector<uint8_t>& buffer, bool with_fabric) {
            peer.swapTransportForTest(FABRIC,
                                      with_fabric ? peer_fabric : nullptr);
            EXPECT_TRUE(
                peer.registerLocalMemory(buffer.data(), buffer.size()).ok());
        };
        auto withdraw = [&](std::vector<uint8_t>& buffer) {
            EXPECT_TRUE(
                peer.unregisterLocalMemory(buffer.data(), buffer.size()).ok());
        };
        publish(remote_a, true);
        publish(remote_b, true);

        SegmentID remote_id = 0, other_id = 0;
        ASSERT_TRUE(client.openSegment(remote_id, peer.getSegmentName()).ok());
        fabric->on_next_selection = [&] {
            withdraw(remote_a);
            publish(remote_a, false);
            // Opening a segment invalidates the cached descriptors, as the
            // peer's notification does, but at a known point.
            EXPECT_TRUE(client.openSegment(other_id, "other").ok());
        };

        auto write = [&](size_t offset, std::vector<uint8_t>& remote) {
            Request request;
            request.opcode = Request::WRITE;
            request.source = local.data() + offset;
            request.target_id = remote_id;
            request.target_offset =
                reinterpret_cast<uint64_t>(remote.data()) + offset;
            request.length = 64;
            return request;
        };
        BatchID batch = client.allocateBatch(3);
        ASSERT_TRUE(client
                        .submitTransfer(
                            batch, {write(0, remote_a), write(128, remote_b),
                                    write(256, remote_a)})
                        .ok());
        auto total = [](const FakeTransport& transport) {
            return std::accumulate(transport.submitted_request_counts.begin(),
                                   transport.submitted_request_counts.end(),
                                   size_t{0});
        };
        EXPECT_EQ(total(*fabric), 2u);
        EXPECT_EQ(total(*tcp), 1u);

        EXPECT_TRUE(client.freeBatch(batch).ok());
        EXPECT_TRUE(client.closeSegment(remote_id).ok());
        EXPECT_TRUE(client.closeSegment(other_id).ok());
        withdraw(remote_a);
        withdraw(remote_b);
    }
}

// ---------------------------------------------------------------------------
// 7. Merged public aliases share one physical task with their owner. Whether
//    the owners form one policy group or several, every owner must read back
//    its own SubBatch slot, and every alias must report its own owner's
//    outcome.
// ---------------------------------------------------------------------------

std::shared_ptr<Config> makeMergedPolicyConfig() {
    auto cfg = makeMinimalP2PConfig();
    cfg->set("merge_requests", true);
    cfg->set("max_failover_attempts", 0);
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
    return cfg;
}

Request makePolicyWriteRequest(uint8_t* buf, size_t len, const char* policy) {
    Request request = makeLocalWriteRequest(buf, len);
    request.policy_name = policy;
    return request;
}

std::vector<TransferStatusEnum> pollEachTask(
    TransferEngineImpl& engine, BatchID batch_id,
    const std::vector<Request>& requests) {
    std::vector<TransferStatusEnum> result;
    for (size_t task_id = 0; task_id < requests.size(); ++task_id) {
        TransferStatus status;
        EXPECT_TRUE(engine.getTransferStatus(batch_id, task_id, status).ok());
        if (status.s == TransferStatusEnum::COMPLETED) {
            EXPECT_EQ(status.transferred_bytes, requests[task_id].length)
                << "task " << task_id;
        }
        result.push_back(status.s);
    }
    return result;
}

TEST(TransportPolicy, MergedAliasesFollowTheirOwnerInOnePolicyGroup) {
    // a0 and a1 are adjacent and merge into one owner; c is a second owner.
    constexpr size_t kA0 = 1024, kA1 = 2048, kC = 512;
    constexpr size_t kCOffset = 4096, kBufLen = 8192;
    constexpr auto kOk = TransferStatusEnum::COMPLETED;
    constexpr auto kFail = TransferStatusEnum::FAILED;
    // The alias either directly follows its owner or comes after c.
    for (bool alias_last : {false, true}) {
        for (size_t fail_length : {kA0 + kA1, kC}) {
            SCOPED_TRACE(::testing::Message()
                         << "alias_last=" << alias_last
                         << " fail_length=" << fail_length);
            TransferEngineImpl engine(makeMergedPolicyConfig());
            ASSERT_TRUE(engine.available());
            std::shared_ptr<FakeTransport> fake_rdma, fake_tcp;
            installFakeRdmaAndTcp(engine, fake_rdma, fake_tcp);
            fake_rdma->fail_length = fail_length;

            std::vector<uint8_t> buf(kBufLen, 0xEE);
            ASSERT_TRUE(engine.registerLocalMemory(buf.data(), kBufLen).ok());
            Request a0 = makePolicyWriteRequest(buf.data(), kA0, "rdma-a");
            Request a1 =
                makePolicyWriteRequest(buf.data() + kA0, kA1, "rdma-a");
            Request c =
                makePolicyWriteRequest(buf.data() + kCOffset, kC, "rdma-a");
            std::vector<Request> requests =
                alias_last ? std::vector<Request>{a0, c, a1}
                           : std::vector<Request>{a0, a1, c};

            BatchID batch_id = engine.allocateBatch(requests.size());
            ASSERT_TRUE(engine.submitTransfer(batch_id, requests).ok());

            // Both owners share one policy, so they go out in one call.
            ASSERT_EQ(fake_rdma->submit_calls.load(), 1);
            EXPECT_EQ(fake_rdma->submitted_request_counts,
                      std::vector<size_t>{2});
            const auto merged = fail_length == kA0 + kA1 ? kFail : kOk;
            const auto single = fail_length == kC ? kFail : kOk;
            std::vector<TransferStatusEnum> expected{merged, merged, single};
            if (alias_last) expected = {merged, single, merged};
            EXPECT_EQ(pollEachTask(engine, batch_id, requests), expected);

            EXPECT_TRUE(engine.freeBatch(batch_id).ok());
            EXPECT_TRUE(engine.unregisterLocalMemory(buf.data(), kBufLen).ok());
        }
    }
}

// Public order a0, b, a1, c: a0 and a1 merge under policy a, b uses policy b
// and c is a second policy-a owner. The engine submits group A = {a0+a1, c}
// first and group B = {b} second, so b lands in the last SubBatch slot even
// though it is the second public task.
struct MixedPolicyAliasLayout {
    static constexpr size_t kA0 = 1024, kA1 = 2048, kB = 512, kC = 256;
    static constexpr size_t kBOffset = 4096, kCOffset = 8192;
    static constexpr size_t kBufLen = 12288;

    std::vector<uint8_t> buf = std::vector<uint8_t>(kBufLen, 0xAB);

    std::vector<Request> requests() {
        return {makePolicyWriteRequest(buf.data(), kA0, "rdma-a"),
                makePolicyWriteRequest(buf.data() + kBOffset, kB, "rdma-b"),
                makePolicyWriteRequest(buf.data() + kA0, kA1, "rdma-a"),
                makePolicyWriteRequest(buf.data() + kCOffset, kC, "rdma-a")};
    }
};

TEST(TransportPolicy, MergedAliasesFollowTheirOwnerAcrossPolicyGroups) {
    using Layout = MixedPolicyAliasLayout;
    constexpr auto kOk = TransferStatusEnum::COMPLETED;
    constexpr auto kFail = TransferStatusEnum::FAILED;
    for (size_t fail_length :
         {Layout::kA0 + Layout::kA1, Layout::kB, Layout::kC}) {
        SCOPED_TRACE(::testing::Message() << "fail_length=" << fail_length);
        TransferEngineImpl engine(makeMergedPolicyConfig());
        ASSERT_TRUE(engine.available());
        std::shared_ptr<FakeTransport> fake_rdma, fake_tcp;
        installFakeRdmaAndTcp(engine, fake_rdma, fake_tcp);
        fake_rdma->fail_length = fail_length;

        Layout layout;
        ASSERT_TRUE(
            engine.registerLocalMemory(layout.buf.data(), Layout::kBufLen)
                .ok());
        const auto requests = layout.requests();
        BatchID batch_id = engine.allocateBatch(requests.size());
        ASSERT_TRUE(engine.submitTransfer(batch_id, requests).ok());

        ASSERT_EQ(fake_rdma->submit_calls.load(), 2);
        EXPECT_EQ(fake_rdma->submitted_request_counts,
                  (std::vector<size_t>{2, 1}));
        EXPECT_EQ(fake_rdma->submitted_qp_pools,
                  (std::vector<std::string>{"pool-a", "pool-b"}));
        const auto merged =
            fail_length == Layout::kA0 + Layout::kA1 ? kFail : kOk;
        const auto b = fail_length == Layout::kB ? kFail : kOk;
        const auto c = fail_length == Layout::kC ? kFail : kOk;
        EXPECT_EQ(pollEachTask(engine, batch_id, requests),
                  (std::vector<TransferStatusEnum>{merged, b, merged, c}));

        EXPECT_TRUE(engine.freeBatch(batch_id).ok());
        EXPECT_TRUE(
            engine.unregisterLocalMemory(layout.buf.data(), Layout::kBufLen)
                .ok());
    }
}

// A synchronous failure of group A must fail its merged alias with the owner,
// and must not shift group B into a slot that was never appended.
TEST(TransportPolicy, SyncGroupFailureFailsMergedAliasWithItsOwner) {
    using Layout = MixedPolicyAliasLayout;
    constexpr auto kOk = TransferStatusEnum::COMPLETED;
    constexpr auto kFail = TransferStatusEnum::FAILED;
    TransferEngineImpl engine(makeMergedPolicyConfig());
    ASSERT_TRUE(engine.available());
    std::shared_ptr<FakeTransport> fake_rdma, fake_tcp;
    installFakeRdmaAndTcp(engine, fake_rdma, fake_tcp);
    fake_rdma->fail_qp_pool_once = "pool-a";

    Layout layout;
    ASSERT_TRUE(
        engine.registerLocalMemory(layout.buf.data(), Layout::kBufLen).ok());
    const auto requests = layout.requests();
    BatchID batch_id = engine.allocateBatch(requests.size());
    ASSERT_TRUE(engine.submitTransfer(batch_id, requests).ok());

    ASSERT_EQ(fake_rdma->submit_calls.load(), 2);
    EXPECT_EQ(fake_rdma->submitted_request_counts, (std::vector<size_t>{2, 1}));
    EXPECT_EQ(fake_tcp->submit_calls.load(), 0);
    EXPECT_EQ(pollEachTask(engine, batch_id, requests),
              (std::vector<TransferStatusEnum>{kFail, kOk, kFail, kFail}));

    EXPECT_TRUE(engine.freeBatch(batch_id).ok());
    EXPECT_TRUE(
        engine.unregisterLocalMemory(layout.buf.data(), Layout::kBufLen).ok());
}

TEST(TransportHintTest, CrossProcessNvLinkRequiresPeerExportAttr) {
    for (int mode : {0, 1, 2}) {
        SCOPED_TRACE("mode=" + std::to_string(mode));
        auto peer_cfg = makeMinimalP2PConfig();
        auto client_cfg = makeMinimalP2PConfig();
        if (mode == 1) {
            json policy;
            policy["name"] = "nvlink_first";
            policy["segment_type"] = "memory";
            policy["transports"] = {"nvlink", "tcp"};
            client_cfg->set("policy", json::array({policy}));
        } else if (mode == 2) {
            client_cfg->set("use_legacy_transport_selection", true);
        }
        std::vector<uint8_t> peer_no_export(4096, 0x11);
        std::vector<uint8_t> peer_with_export(4096, 0x22);
        std::vector<uint8_t> local_buf(4096, 0x33);

        TransferEngineImpl peer(peer_cfg);
        TransferEngineImpl client(client_cfg);
        ASSERT_TRUE(peer.available());
        ASSERT_TRUE(client.available());

        auto peer_nvlink = std::make_shared<FakeTransport>(NVLINK);
        auto peer_tcp = std::make_shared<FakeTransport>(TCP);
        auto client_nvlink = std::make_shared<FakeTransport>(NVLINK);
        auto client_tcp = std::make_shared<FakeTransport>(TCP);
        std::string peer_seg = peer.getSegmentName();
        std::string client_seg = client.getSegmentName();
        ASSERT_TRUE(peer_nvlink->install(peer_seg, nullptr, nullptr).ok());
        ASSERT_TRUE(peer_tcp->install(peer_seg, nullptr, nullptr).ok());
        ASSERT_TRUE(client_nvlink->install(client_seg, nullptr, nullptr).ok());
        ASSERT_TRUE(client_tcp->install(client_seg, nullptr, nullptr).ok());
        peer.swapTransportForTest(NVLINK, peer_nvlink);
        peer.swapTransportForTest(TCP, peer_tcp);
        client.swapTransportForTest(NVLINK, client_nvlink);
        client.swapTransportForTest(TCP, client_tcp);

        ASSERT_TRUE(peer.registerLocalMemory(peer_no_export.data(),
                                             peer_no_export.size())
                        .ok());
        peer_nvlink->export_attr = "fake-nvlink-handle";
        ASSERT_TRUE(peer.registerLocalMemory(peer_with_export.data(),
                                             peer_with_export.size())
                        .ok());
        ASSERT_TRUE(
            client.registerLocalMemory(local_buf.data(), local_buf.size())
                .ok());

        SegmentID peer_id = 0;
        ASSERT_TRUE(client.openSegment(peer_id, peer.getSegmentName()).ok());

        auto run_one = [&](SegmentID target_id, void* target_ptr) {
            BatchID batch = client.allocateBatch(1);
            Request req;
            req.opcode = Request::READ;
            req.source = local_buf.data();
            req.target_id = target_id;
            req.target_offset = reinterpret_cast<uint64_t>(target_ptr);
            req.length = 64;
            ASSERT_TRUE(client.submitTransfer(batch, {req}).ok());
            ASSERT_TRUE(client.freeBatch(batch).ok());
        };

        // Peer CPU buffer tagged NVLINK+TCP without export attr skips NVLINK.
        run_one(peer_id, peer_no_export.data());
        EXPECT_EQ(client_nvlink->submit_calls.load(), 0);
        EXPECT_EQ(client_tcp->submit_calls.load(), 1);

        // Peer buffer with NVLink export attr still selects NVLINK.
        run_one(peer_id, peer_with_export.data());
        EXPECT_EQ(client_nvlink->submit_calls.load(), 1);

        // Local-segment transfer without export attr still selects NVLINK.
        run_one(LOCAL_SEGMENT_ID, local_buf.data());
        EXPECT_EQ(client_nvlink->submit_calls.load(), 2);

        EXPECT_TRUE(client.closeSegment(peer_id).ok());
        EXPECT_TRUE(
            client.unregisterLocalMemory(local_buf.data(), local_buf.size())
                .ok());
        EXPECT_TRUE(peer.unregisterLocalMemory(peer_with_export.data(),
                                               peer_with_export.size())
                        .ok());
        EXPECT_TRUE(peer.unregisterLocalMemory(peer_no_export.data(),
                                               peer_no_export.size())
                        .ok());
    }
}

}  // namespace
}  // namespace tent
}  // namespace mooncake
