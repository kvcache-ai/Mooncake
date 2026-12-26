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

// Exercise registration -> routing -> ProxyManager -> real XPU copies, not
// just the standalone transport. Two P2P engines need no external metadata
// server. The same-host peer has a non-local segment ID, just like another
// process; the test never shares the peer's device address with a local copy.
#include <fcntl.h>
#include <gtest/gtest.h>
#include <unistd.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <memory>
#include <string>
#include <string_view>
#include <thread>
#include <tuple>
#include <vector>

#include "tent/common/config.h"
#include "tent/platform/xpu.h"
#include "tent/runtime/transfer_engine_impl.h"
#include "tent/transfer_engine.h"
#include "tent/transport/xpu/xpu_transport.h"

namespace mooncake {
class CountingXpuTransport : public tent::Transport {
   public:
    explicit CountingXpuTransport(std::shared_ptr<tent::Transport> delegate)
        : delegate_(std::move(delegate)) {
        caps = delegate_->capabilities();
    }
    tent::Status quiesce() override { return delegate_->quiesce(); }
    tent::Status uninstall() override { return delegate_->uninstall(); }
    tent::Status allocateSubBatch(SubBatchRef& batch, size_t size) override {
        return delegate_->allocateSubBatch(batch, size);
    }
    tent::Status freeSubBatch(SubBatchRef& batch) override {
        return delegate_->freeSubBatch(batch);
    }
    tent::Status submitTransferTasks(
        SubBatchRef batch,
        const std::vector<tent::Request>& requests) override {
        submitted_requests.fetch_add(requests.size(),
                                     std::memory_order_relaxed);
        return delegate_->submitTransferTasks(batch, requests);
    }
    tent::Status getTransferStatus(SubBatchRef batch, int id,
                                   tent::TransferStatus& status) override {
        return delegate_->getTransferStatus(batch, id, status);
    }
    tent::Status addMemoryBuffer(tent::BufferDesc& desc,
                                 const tent::MemoryOptions& options) override {
        return delegate_->addMemoryBuffer(desc, options);
    }
    tent::Status removeMemoryBuffer(tent::BufferDesc& desc) override {
        return delegate_->removeMemoryBuffer(desc);
    }
    bool tracksLocalBuffer(const tent::BufferDesc& desc) const override {
        return delegate_->tracksLocalBuffer(desc);
    }
    bool supportsParallelBatchSubmit() const override {
        return delegate_->supportsParallelBatchSubmit();
    }
    const char* getName() const override { return delegate_->getName(); }
    std::atomic<size_t> submitted_requests{0};

   private:
    std::shared_ptr<tent::Transport> delegate_;
};

// Report one completed device copy as failed, so ProxyManager has to retry
// orchestration. The underlying copy is synchronous and no I/O is abandoned.
class FailOnceXpuTransport : public tent::Transport {
   public:
    explicit FailOnceXpuTransport(std::shared_ptr<tent::Transport> delegate)
        : delegate_(std::move(delegate)) {
        caps = delegate_->capabilities();
    }
    tent::Status allocateSubBatch(SubBatchRef& batch, size_t size) override {
        return delegate_->allocateSubBatch(batch, size);
    }
    tent::Status freeSubBatch(SubBatchRef& batch) override {
        return delegate_->freeSubBatch(batch);
    }
    tent::Status submitTransferTasks(
        SubBatchRef batch,
        const std::vector<tent::Request>& requests) override {
        return delegate_->submitTransferTasks(batch, requests);
    }
    tent::Status getTransferStatus(SubBatchRef batch, int id,
                                   tent::TransferStatus& status) override {
        auto result = delegate_->getTransferStatus(batch, id, status);
        if (result.ok() && status.s == tent::COMPLETED &&
            !failed.exchange(true)) {
            status.s = tent::FAILED;
            status.transferred_bytes = 0;
        }
        return result;
    }
    tent::Status addMemoryBuffer(tent::BufferDesc& desc,
                                 const tent::MemoryOptions& options) override {
        return delegate_->addMemoryBuffer(desc, options);
    }
    tent::Status removeMemoryBuffer(tent::BufferDesc& desc) override {
        return delegate_->removeMemoryBuffer(desc);
    }
    bool tracksLocalBuffer(const tent::BufferDesc& desc) const override {
        return delegate_->tracksLocalBuffer(desc);
    }
    std::atomic<bool> failed{false};

   private:
    std::shared_ptr<tent::Transport> delegate_;
};

class TransferEngineImplTestPeer {
   public:
    // Same entry point submitTransfer uses: a stale remote-segment cache or a
    // pooled RPC connection to a peer that has since exited is refreshed and
    // retried once, instead of surfacing as a spurious UNSPEC.
    static tent::SelectionResult route(tent::TransferEngineImpl& engine,
                                       const tent::Request& request) {
        return engine.resolveTransport(request, 0);
    }
    // The route failover attempt `index` would take.
    static tent::SelectionResult routeAt(tent::TransferEngineImpl& engine,
                                         const tent::Request& request,
                                         int index) {
        return engine.resolveTransport(request, index);
    }
    static std::shared_ptr<CountingXpuTransport> countXpuCopies(
        tent::TransferEngineImpl& engine) {
        auto wrapped = std::make_shared<CountingXpuTransport>(
            engine.transport_list_[tent::XPU]);
        engine.swapTransportForTest(tent::XPU, wrapped);
        return wrapped;
    }
    // A private copy of the engine's cached descriptor of segment `id`.
    static std::shared_ptr<tent::SegmentDesc> snapshot(
        tent::TransferEngineImpl& engine, tent::SegmentID id) {
        tent::SegmentDescRef desc;
        if (!engine.metadata_->segmentManager().getRemoteCached(desc, id).ok())
            return nullptr;
        return std::make_shared<tent::SegmentDesc>(*desc);
    }
    // XpuTransport::prepareRemoteBuffer for the buffer at `peer` as
    // `desc` describes segment `id`.
    static bool prepareAgainst(tent::TransferEngineImpl& engine,
                               tent::SegmentID id, tent::SegmentDesc& desc,
                               void* peer, void* source) {
        auto* xpu = dynamic_cast<tent::XpuTransport*>(
            engine.transport_list_[tent::XPU].get());
        auto* entry = desc.findBuffer(reinterpret_cast<uint64_t>(peer), 1);
        return xpu && entry &&
               xpu->prepareRemoteBuffer(id, desc, *entry, source);
    }
    static bool hasXpuTag(tent::TransferEngineImpl& engine, void* address) {
        return hasTag(engine, address, tent::XPU);
    }
    static bool hasTag(tent::TransferEngineImpl& engine, void* address,
                       tent::TransportType type) {
        auto desc = engine.metadata_->segmentManager().getLocal();
        auto* buffer = desc->findBuffer(reinterpret_cast<uint64_t>(address), 1);
        return buffer &&
               std::find(buffer->transports.begin(), buffer->transports.end(),
                         type) != buffer->transports.end();
    }
    static bool rdmaGpuDirect(tent::TransferEngineImpl& engine) {
        auto& rdma = engine.transport_list_[tent::RDMA];
        return rdma && rdma->capabilities().gpu_to_gpu;
    }
    // Local devices of the XPU IPC mappings `engine` holds for segment `id`.
    static std::vector<int> xpuImports(tent::TransferEngineImpl& engine,
                                       tent::SegmentID id) {
        std::vector<int> devices;
        auto* xpu = dynamic_cast<tent::XpuTransport*>(
            engine.transport_list_[tent::XPU].get());
        if (!xpu) return devices;
        std::lock_guard<std::mutex> lock(xpu->imports_lock_);
        auto it = xpu->imports_.find(id);
        if (it == xpu->imports_.end()) return devices;
        for (auto& entry : it->second.entries) devices.push_back(entry.device);
        return devices;
    }
    static std::shared_ptr<FailOnceXpuTransport> failNextCopy(
        tent::TransferEngineImpl& engine) {
        auto wrapped = std::make_shared<FailOnceXpuTransport>(
            engine.transport_list_[tent::XPU]);
        engine.swapTransportForTest(tent::XPU, wrapped);
        return wrapped;
    }
    static size_t preparedHostCount(tent::TransferEngineImpl& engine) {
        auto* xpu = dynamic_cast<tent::XpuTransport*>(
            engine.transport_list_[tent::XPU].get());
        if (!xpu) return 0;
        std::lock_guard<std::mutex> lock(xpu->host_lock_);
        return xpu->prepared_host_buffers_.size();
    }
    static bool hasPreparedHost(tent::TransferEngineImpl& engine, void* addr,
                                size_t length) {
        auto* xpu = dynamic_cast<tent::XpuTransport*>(
            engine.transport_list_[tent::XPU].get());
        if (!xpu) return false;
        std::lock_guard<std::mutex> lock(xpu->host_lock_);
        const auto target = reinterpret_cast<uint64_t>(addr);
        return std::any_of(
            xpu->prepared_host_buffers_.begin(),
            xpu->prepared_host_buffers_.end(), [&](const auto& entry) {
                return entry.addr == target && entry.length == length;
            });
    }
};
namespace tent {
namespace {
using Params = std::tuple<bool, bool, bool>;    // HP TCP, legacy, runtime queue
constexpr size_t kLength = (4UL << 20) + 4096;  // crosses a staging chunk

class XpuEngineTest : public ::testing::TestWithParam<Params> {
   protected:
    std::shared_ptr<Config> config() {
        auto c = std::make_shared<Config>();
        c->set("metadata_type", "p2p");
        c->set("metadata_servers", "");
        c->set("rpc_server_hostname", "127.0.0.1");
        c->set("rpc_server_port", "0");
        c->set("log_level", "warning");
        c->set("transports/tcp/enable", !std::get<0>(GetParam()));
        c->set("transports/hp_tcp/enable", std::get<0>(GetParam()));
        c->set("transports/rdma/enable", false);
        c->set("transports/shm/enable", false);
        c->set("transports/io_uring/enable", false);
        c->set("transports/mpcomm/enable", false);
        c->set("transports/xpu/enable", true);
        // Both engines live in this process, so the peer's VRAM would be
        // reachable over the XPU IPC route; these tests cover the staged
        // path, which is what a remote-host or IPC-less peer gets.
        c->set("transports/xpu/disable_ipc", true);
        c->set("use_legacy_transport_selection", std::get<1>(GetParam()));
        c->set("enable_runtime_queue", std::get<2>(GetParam()));
        c->set("max_failover_attempts", 1);
        return c;
    }
    void SetUp() override {
        auto& platform = Platform::getLoader(config());
        MemoryOptions opts;
        opts.location = "xpu:0";
        void* probe = nullptr;
        if (!platform.allocate(&probe, 4096, opts).ok())
            GTEST_SKIP() << "No SYCL device available";
        ASSERT_TRUE(platform.free(probe, 4096).ok());
        a_ = std::make_unique<TransferEngineImpl>(config());
        b_ = std::make_unique<TransferEngineImpl>(config());
        ASSERT_TRUE(a_->available());
        ASSERT_TRUE(b_->available());
    }
    void TearDown() override {
        for (auto [engine, batch] : batches_)
            EXPECT_TRUE(engine->freeBatch(batch).ok());
        // Engine teardown drains staging before releasing tracked allocations.
        a_.reset();
        b_.reset();
    }
    void allocate(TransferEngineImpl& engine, const char* location, void** out,
                  TransportType registration = UNSPEC) {
        MemoryOptions opts;
        opts.location = location;
        ASSERT_TRUE(engine.allocateLocalMemory(out, kLength, opts).ok());
        ASSERT_NE(*out, nullptr);
        EXPECT_EQ(opts.type, UNSPEC);
        if (registration != UNSPEC) opts.type = registration;
        ASSERT_TRUE(engine.registerLocalMemory({*out}, {kLength}, opts).ok());
        EXPECT_EQ(TransferEngineImplTestPeer::hasXpuTag(engine, *out),
                  &engine != a_.get() || local_xpu_);
    }
    TransferStatus wait(BatchID batch) {
        TransferStatus status{};
        auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(15);
        do {
            auto s = a_->progressBatch(batch, status);
            EXPECT_TRUE(s.ok()) << s.ToString();
            if (!s.ok() || status.s != PENDING) break;
            std::this_thread::yield();
        } while (std::chrono::steady_clock::now() < deadline);
        return status;
    }
    void transfer(const char* local_location, const char* peer_location,
                  Request::OpCode opcode, bool explicit_peer = false) {
        void *local = nullptr, *peer = nullptr;
        ASSERT_NO_FATAL_FAILURE(allocate(*a_, local_location, &local));
        ASSERT_NO_FATAL_FAILURE(
            allocate(*b_, peer_location, &peer, explicit_peer ? XPU : UNSPEC));
        std::vector<uint8_t> seed(kLength), zero(kLength, 0), readback(kLength);
        for (size_t i = 0; i < seed.size(); ++i) seed[i] = i % 251;
        auto& platform = Platform::getLoader();
        void* source = opcode == Request::WRITE ? local : peer;
        void* dest = opcode == Request::WRITE ? peer : local;
        ASSERT_TRUE(platform.copy(source, seed.data(), kLength).ok());
        ASSERT_TRUE(platform.copy(dest, zero.data(), kLength).ok());
        Request request{};
        request.opcode = opcode;
        request.source = local;
        request.target_offset = reinterpret_cast<uint64_t>(peer);
        request.length = kLength;
        ASSERT_TRUE(
            a_->openSegment(request.target_id, b_->getSegmentName()).ok());
        ASSERT_NE(request.target_id, LOCAL_SEGMENT_ID);
        const auto network = std::get<0>(GetParam()) ? HP_TCP : TCP;
        auto route = TransferEngineImplTestPeer::route(*a_, request);
        ASSERT_EQ(route.transport, network);
        if (local_xpu_) {
            ASSERT_EQ(route.staging_params.size(), 3u);
            // Only device sides are staged; the stage location must resolve.
            EXPECT_EQ(route.staging_params[1].empty(),
                      std::string_view(local_location) == "cpu:0");
            EXPECT_EQ(route.staging_params[2].empty(),
                      std::string_view(peer_location) == "cpu:0");
        } else {
            EXPECT_TRUE(route.staging_params.empty());
        }
        // Submit without a hint: the engine must reach staging on its own.
        auto batch = a_->allocateBatch(1);
        ASSERT_NE(batch, 0u);
        batches_.push_back({a_.get(), batch});
        ASSERT_TRUE(a_->submitTransfer(batch, {request}).ok());
        auto status = wait(batch);
        ASSERT_EQ(status.s, COMPLETED);
        EXPECT_EQ(status.transferred_bytes, kLength);
        ASSERT_TRUE(platform.copy(readback.data(), dest, kLength).ok());
        EXPECT_EQ(readback, seed);
    }
    std::unique_ptr<TransferEngineImpl> a_, b_;
    std::vector<std::pair<TransferEngineImpl*, BatchID>> batches_;
    bool local_xpu_ = true;  // a_ has XpuTransport enabled
};

TEST_P(XpuEngineTest, DefaultRegistrationSelectsLocalXpuCopy) {
    void *device = nullptr, *host = nullptr;
    ASSERT_NO_FATAL_FAILURE(allocate(*a_, "xpu:0", &device));
    ASSERT_NO_FATAL_FAILURE(allocate(*a_, "cpu:0", &host));
    Request request{};
    request.opcode = Request::WRITE;
    request.source = device;
    request.target_id = LOCAL_SEGMENT_ID;
    request.target_offset = reinterpret_cast<uint64_t>(host);
    request.length = kLength;
    auto route = TransferEngineImplTestPeer::route(*a_, request);
    EXPECT_EQ(route.transport, XPU);
    EXPECT_TRUE(route.staging_params.empty());
}

// The generic allocator chosen for an unspecified host or XPU allocation does
// not limit its registration (or mutate opts.type on failure): both buffers
// still carry XpuTransport for copies and staging.
TEST_P(XpuEngineTest, DefaultAllocationRegistersEveryTransport) {
    MemoryOptions bad_opts;
    bad_opts.location = "xpu:invalid";
    void* bad_device = nullptr;
    EXPECT_FALSE(a_->allocateLocalMemory(&bad_device, kLength, bad_opts).ok());
    EXPECT_EQ(bad_opts.type, UNSPEC);

    for (const char* location : {"cpu:0", "xpu:0"}) {
        SCOPED_TRACE(location);
        MemoryOptions opts;
        opts.location = location;
        void* buffer = nullptr;
        ASSERT_TRUE(a_->allocateLocalMemory(&buffer, kLength, opts).ok());
        EXPECT_EQ(opts.type, UNSPEC);
        ASSERT_TRUE(a_->registerLocalMemory({buffer}, {kLength}, opts).ok());
        EXPECT_EQ(TransferEngineImplTestPeer::hasXpuTag(*a_, buffer),
                  local_xpu_);
        EXPECT_TRUE(a_->unregisterLocalMemory(buffer, kLength).ok());
        EXPECT_TRUE(a_->freeLocalMemory(buffer).ok());
    }
}

// A process-local VRAM->VRAM request routes to XpuTransport (gpu_to_gpu) with
// no staging and lands the bytes: same device, and PCIe P2P across two XPUs
// when the host has them.
class XpuLocalDeviceCopyTest : public XpuEngineTest {
   protected:
    bool hasDevice(const char* location) {
        MemoryOptions opts;
        opts.location = location;
        void* probe = nullptr;
        auto& platform = Platform::getLoader();
        if (!platform.allocate(&probe, 4096, opts).ok()) return false;
        EXPECT_TRUE(platform.free(probe, 4096).ok());
        return true;
    }
    void localTransfer(const char* dst_location) {
        void *src = nullptr, *dst = nullptr;
        ASSERT_NO_FATAL_FAILURE(allocate(*a_, "xpu:0", &src));
        ASSERT_NO_FATAL_FAILURE(allocate(*a_, dst_location, &dst));
        std::vector<uint8_t> seed(kLength), zero(kLength, 0), readback(kLength);
        for (size_t i = 0; i < seed.size(); ++i) seed[i] = i % 253;
        auto& platform = Platform::getLoader();
        ASSERT_TRUE(platform.copy(src, seed.data(), kLength).ok());
        ASSERT_TRUE(platform.copy(dst, zero.data(), kLength).ok());
        Request request{};
        request.opcode = Request::WRITE;
        request.source = src;
        request.target_id = LOCAL_SEGMENT_ID;
        request.target_offset = reinterpret_cast<uint64_t>(dst);
        request.length = kLength;
        auto route = TransferEngineImplTestPeer::route(*a_, request);
        ASSERT_EQ(route.transport, XPU);
        EXPECT_TRUE(route.staging_params.empty());
        auto batch = a_->allocateBatch(1);
        ASSERT_NE(batch, 0u);
        batches_.push_back({a_.get(), batch});
        ASSERT_TRUE(a_->submitTransfer(batch, {request}).ok());
        auto status = wait(batch);
        ASSERT_EQ(status.s, COMPLETED);
        EXPECT_EQ(status.transferred_bytes, kLength);
        ASSERT_TRUE(platform.copy(readback.data(), dst, kLength).ok());
        EXPECT_EQ(readback, seed);
    }
};

TEST_P(XpuLocalDeviceCopyTest, SameDevice) {
    ASSERT_NO_FATAL_FAILURE(localTransfer("xpu:0"));
}

TEST_P(XpuLocalDeviceCopyTest, AcrossDevices) {
    if (!hasDevice("xpu:1")) GTEST_SKIP() << "needs two XPU devices";
    ASSERT_NO_FATAL_FAILURE(localTransfer("xpu:1"));
}

INSTANTIATE_TEST_SUITE_P(NetworkAndDispatchModes, XpuLocalDeviceCopyTest,
                         ::testing::Combine(::testing::Bool(),
                                            ::testing::Bool(),
                                            ::testing::Bool()));

TEST_P(XpuEngineTest, StagesDeviceToDeviceReadAndWrite) {
    ASSERT_NO_FATAL_FAILURE(transfer("xpu:0", "xpu:0", Request::WRITE, true));
    ASSERT_NO_FATAL_FAILURE(transfer("xpu:0", "xpu:0", Request::READ, true));
}

TEST_P(XpuEngineTest, StagesOneDeviceSideReadAndWrite) {
    ASSERT_NO_FATAL_FAILURE(transfer("cpu:0", "xpu:0", Request::WRITE, true));
    ASSERT_NO_FATAL_FAILURE(transfer("cpu:0", "xpu:0", Request::READ, true));
    ASSERT_NO_FATAL_FAILURE(transfer("xpu:0", "cpu:0", Request::WRITE));
    ASSERT_NO_FATAL_FAILURE(transfer("xpu:0", "cpu:0", Request::READ));
}

TEST_P(XpuEngineTest, RetryKeepsHostTransportBehindStaging) {
    if (!std::get<0>(GetParam()))
        GTEST_SKIP() << "TCP can recover inside the device stage";
    auto injected = TransferEngineImplTestPeer::failNextCopy(*a_);
    ASSERT_NO_FATAL_FAILURE(transfer("xpu:0", "xpu:0", Request::WRITE, true));
    EXPECT_TRUE(injected->failed.load());
}

TEST_P(XpuEngineTest, RejectsXpuHintForPeerSegment) {
    void *host = nullptr, *device = nullptr;
    ASSERT_NO_FATAL_FAILURE(allocate(*a_, "cpu:0", &host));
    ASSERT_NO_FATAL_FAILURE(allocate(*b_, "xpu:0", &device));
    Request request{};
    request.source = host;
    request.target_offset = reinterpret_cast<uint64_t>(device);
    request.length = kLength;
    request.transport_hint = XPU;
    ASSERT_TRUE(a_->openSegment(request.target_id, b_->getSegmentName()).ok());
    auto route = TransferEngineImplTestPeer::route(*a_, request);
    EXPECT_EQ(route.transport, UNSPEC);
    EXPECT_TRUE(route.staging_params.empty());
}

// An unstaged host source is used as-is by the cross stage, so it must carry
// the host transport itself; XPU-only registration cannot be routed.
TEST_P(XpuEngineTest, UnstagedHostSourceMustCarryHostTransport) {
    void *host = nullptr, *device = nullptr;
    ASSERT_NO_FATAL_FAILURE(allocate(*a_, "cpu:0", &host, XPU));
    ASSERT_NO_FATAL_FAILURE(allocate(*b_, "xpu:0", &device));
    Request request{};
    request.source = host;
    request.target_offset = reinterpret_cast<uint64_t>(device);
    request.length = kLength;
    ASSERT_TRUE(a_->openSegment(request.target_id, b_->getSegmentName()).ok());
    auto route = TransferEngineImplTestPeer::route(*a_, request);
    EXPECT_EQ(route.transport, UNSPEC);
}

// Without a local XpuTransport the initiator cannot stage, so routing is left
// to transport capabilities: TCP copies device memory itself.
TEST_P(XpuEngineTest, DisabledXpuTransportRoutesByCapability) {
    if (std::get<0>(GetParam()))
        GTEST_SKIP() << "HP TCP alone cannot register device memory";
    auto c = config();
    c->set("transports/xpu/enable", false);
    a_ = std::make_unique<TransferEngineImpl>(c);
    ASSERT_TRUE(a_->available());
    local_xpu_ = false;
    ASSERT_NO_FATAL_FAILURE(transfer("xpu:0", "xpu:0", Request::WRITE));
    ASSERT_NO_FATAL_FAILURE(transfer("xpu:0", "xpu:0", Request::READ));
    ASSERT_NO_FATAL_FAILURE(transfer("cpu:0", "xpu:0", Request::WRITE));
    ASSERT_NO_FATAL_FAILURE(transfer("cpu:0", "xpu:0", Request::READ));
    ASSERT_NO_FATAL_FAILURE(transfer("xpu:0", "cpu:0", Request::WRITE));
    ASSERT_NO_FATAL_FAILURE(transfer("xpu:0", "cpu:0", Request::READ));
}

// DirectRouteCache caches non-staged routes keyed by (source_key, target_key).
// An unregistered XPU source (source_key == nullopt) sharing a batch and peer
// target buffer with a direct host->host request must still stage rather than
// hit a cached unstaged route (which HP TCP would reject).
TEST_P(XpuEngineTest, MixedBatchStagesUnregisteredXpuSource) {
    constexpr size_t kHalf = 4096;
    void *reg_host = nullptr, *peer_host = nullptr, *unreg_xpu = nullptr;
    ASSERT_NO_FATAL_FAILURE(allocate(*a_, "cpu:0", &reg_host));
    ASSERT_NO_FATAL_FAILURE(allocate(*b_, "cpu:0", &peer_host));
    MemoryOptions xpu_opts;
    xpu_opts.location = "xpu:0";
    ASSERT_TRUE(a_->allocateLocalMemory(&unreg_xpu, kHalf, xpu_opts).ok());
    ASSERT_NE(unreg_xpu, nullptr);

    std::vector<uint8_t> host_seed(kHalf, 0x33), xpu_seed(kHalf, 0x77),
        zero(2 * kHalf, 0), readback(2 * kHalf, 0);
    auto& platform = Platform::getLoader();
    ASSERT_TRUE(platform.copy(reg_host, host_seed.data(), kHalf).ok());
    ASSERT_TRUE(platform.copy(unreg_xpu, xpu_seed.data(), kHalf).ok());
    ASSERT_TRUE(platform.copy(peer_host, zero.data(), 2 * kHalf).ok());

    SegmentID target_id = 0;
    ASSERT_TRUE(a_->openSegment(target_id, b_->getSegmentName()).ok());
    Request r0{}, r1{};
    r0.opcode = r1.opcode = Request::WRITE;
    r0.target_id = r1.target_id = target_id;
    r0.source = reg_host;
    r0.target_offset = reinterpret_cast<uint64_t>(peer_host);
    r0.length = kHalf;
    r1.source = unreg_xpu;
    r1.target_offset = reinterpret_cast<uint64_t>(peer_host) + kHalf;
    r1.length = kHalf;

    auto batch = a_->allocateBatch(2);
    ASSERT_NE(batch, 0u);
    batches_.push_back({a_.get(), batch});
    ASSERT_TRUE(a_->submitTransfer(batch, {r0, r1}).ok());
    auto status = wait(batch);
    ASSERT_EQ(status.s, COMPLETED);
    EXPECT_EQ(status.transferred_bytes, 2 * kHalf);
    ASSERT_TRUE(platform.copy(readback.data(), peer_host, 2 * kHalf).ok());
    EXPECT_TRUE(std::equal(readback.begin(), readback.begin() + kHalf,
                           host_seed.begin()));
    EXPECT_TRUE(
        std::equal(readback.begin() + kHalf, readback.end(), xpu_seed.begin()));
}

TEST_P(XpuEngineTest, NetworkPolicyAndForceTcpKeepLocalCopiesOnXpuTransport) {
    const bool hp_tcp = std::get<0>(GetParam());
    const bool legacy = std::get<1>(GetParam());
    const bool runtime_queue = std::get<2>(GetParam());

    auto c = config();
    if (legacy) {
        // Legacy mode exercises `force_tcp` (protocol="tcp" / MC_FORCE_TCP=1),
        // which delegates through TransportSelector even when legacy selection
        // is enabled.
        ConfigHelper::forceTcp(*c);
        c->set("use_legacy_transport_selection", true);
        c->set("enable_runtime_queue", runtime_queue);
    } else {
        // Selector mode exercises both `force_tcp` (on the TCP instances) and
        // a network-only policy that omits `"xpu"` (on both TCP and HP_TCP).
        if (!hp_tcp) ConfigHelper::forceTcp(*c);
        const std::string net = hp_tcp ? "hp_tcp" : "tcp";
        c->set("policy", json::parse(R"([{"name":"net_only",
            "segment_type":"memory","transports":[")" +
                                     net + R"("]}])"));
    }

    a_ = std::make_unique<TransferEngineImpl>(c);
    b_ = std::make_unique<TransferEngineImpl>(c);
    ASSERT_TRUE(a_->available());
    ASSERT_TRUE(b_->available());
    auto count_a = TransferEngineImplTestPeer::countXpuCopies(*a_);
    auto count_b = TransferEngineImplTestPeer::countXpuCopies(*b_);

    // 1. Local segment XPU<->DRAM copy stays on XpuTransport, never TCP RPC.
    void *local_dev = nullptr, *local_host = nullptr;
    ASSERT_NO_FATAL_FAILURE(allocate(*a_, "xpu:0", &local_dev));
    ASSERT_NO_FATAL_FAILURE(allocate(*a_, "cpu:0", &local_host));
    Request local_req{};
    local_req.opcode = Request::WRITE;
    local_req.source = local_dev;
    local_req.target_id = LOCAL_SEGMENT_ID;
    local_req.target_offset = reinterpret_cast<uint64_t>(local_host);
    local_req.length = 4096;
    EXPECT_EQ(TransferEngineImplTestPeer::route(*a_, local_req).transport, XPU);

    std::vector<uint8_t> small_seed(4096, 0x4D), small_out(4096, 0);
    auto& platform = Platform::getLoader();
    ASSERT_TRUE(platform.copy(local_dev, small_seed.data(), 4096).ok());
    ASSERT_TRUE(platform.copy(local_host, small_out.data(), 4096).ok());
    auto local_batch = a_->allocateBatch(1);
    ASSERT_NE(local_batch, 0u);
    batches_.push_back({a_.get(), local_batch});
    ASSERT_TRUE(a_->submitTransfer(local_batch, {local_req}).ok());
    ASSERT_EQ(wait(local_batch).s, COMPLETED);
    ASSERT_TRUE(platform.copy(small_out.data(), local_host, 4096).ok());
    EXPECT_EQ(small_out, small_seed);
    EXPECT_EQ(count_a->submitted_requests.load(), 1u);

    // 2. Staged peer XPU<->XPU transfers carry the network hop on TCP/HP_TCP
    // while keeping every local stage copy on XpuTransport.
    const TransportType expected_net = (legacy || !hp_tcp) ? TCP : HP_TCP;
    void* peer_dev = nullptr;
    ASSERT_NO_FATAL_FAILURE(allocate(*b_, "xpu:0", &peer_dev));
    SegmentID peer_id = 0;
    ASSERT_TRUE(a_->openSegment(peer_id, b_->getSegmentName()).ok());

    for (auto opcode : {Request::WRITE, Request::READ}) {
        const size_t before_a = count_a->submitted_requests.load();
        const size_t before_b = count_b->submitted_requests.load();
        std::vector<uint8_t> seed(kLength), zero(kLength, 0), readback(kLength);
        for (size_t i = 0; i < kLength; ++i)
            seed[i] = static_cast<uint8_t>((i * 17 + opcode) % 251);
        void* writer = opcode == Request::WRITE ? local_dev : peer_dev;
        void* reader = opcode == Request::WRITE ? peer_dev : local_dev;
        ASSERT_TRUE(platform.copy(writer, seed.data(), kLength).ok());
        ASSERT_TRUE(platform.copy(reader, zero.data(), kLength).ok());

        Request req{};
        req.opcode = opcode;
        req.source = local_dev;
        req.target_id = peer_id;
        req.target_offset = reinterpret_cast<uint64_t>(peer_dev);
        req.length = kLength;
        auto route = TransferEngineImplTestPeer::route(*a_, req);
        ASSERT_EQ(route.transport, expected_net);
        ASSERT_EQ(route.staging_params.size(), 3u);

        auto batch = a_->allocateBatch(1);
        ASSERT_NE(batch, 0u);
        batches_.push_back({a_.get(), batch});
        ASSERT_TRUE(a_->submitTransfer(batch, {req}).ok());
        auto status = wait(batch);
        ASSERT_EQ(status.s, COMPLETED);
        ASSERT_TRUE(platform.copy(readback.data(), reader, kLength).ok());
        EXPECT_EQ(readback, seed);
        // kLength spans 2 chunks (4 MiB + 4 KiB) on both ends.
        EXPECT_GE(count_a->submitted_requests.load() - before_a, 2u);
        EXPECT_GE(count_b->submitted_requests.load() - before_b, 2u);
    }
}

INSTANTIATE_TEST_SUITE_P(NetworkAndDispatchModes, XpuEngineTest,
                         ::testing::Combine(::testing::Bool(),
                                            ::testing::Bool(),
                                            ::testing::Bool()));

// Same-node cross-segment PCIe P2P: the peer's XPU buffer advertises its
// Level Zero IPC handle in the segment descriptor, the initiator maps it and
// XpuTransport copies straight into the mapping, no host stage and no
// network. Both engines live in this process, so the handle resolves against
// our own descriptors; the cross-process hand-over (pidfd_getfd) is covered
// by tent_xpu_ipc_process_test. Skips when the SYCL backend cannot export or
// import IPC handles (e.g. the OpenCL CPU fallback).
class XpuIpcEngineTest
    : public ::testing::TestWithParam<std::tuple<bool, bool>> {
   protected:
    std::shared_ptr<Config> config(bool ipc = true) {
        auto c = std::make_shared<Config>();
        c->set("metadata_type", "p2p");
        c->set("metadata_servers", "");
        c->set("rpc_server_hostname", "127.0.0.1");
        c->set("rpc_server_port", "0");
        c->set("log_level", "warning");
        c->set("transports/tcp/enable", true);
        c->set("transports/hp_tcp/enable", false);
        c->set("transports/rdma/enable", false);
        c->set("transports/shm/enable", false);
        c->set("transports/io_uring/enable", false);
        c->set("transports/mpcomm/enable", false);
        c->set("transports/xpu/enable", true);
        c->set("transports/xpu/disable_ipc", !ipc);
        c->set("use_legacy_transport_selection", std::get<0>(GetParam()));
        c->set("enable_runtime_queue", std::get<1>(GetParam()));
        c->set("max_failover_attempts", 1);
        return c;
    }
    void SetUp() override {
        auto& platform = Platform::getLoader(config());
        MemoryOptions opts;
        opts.location = "xpu:0";
        void* probe = nullptr;
        if (!platform.allocate(&probe, 4096, opts).ok())
            GTEST_SKIP() << "No SYCL device available";
        auto* xpu = dynamic_cast<XpuPlatform*>(&platform);
        ASSERT_NE(xpu, nullptr);
        XpuPlatform::IpcExport exported;
        auto s = xpu->exportIpc(probe, 4096, exported);
        void* mapped = nullptr;
        if (s.ok()) {
            s = xpu->importIpc(exported.handle, getpid(), exported.size, 0,
                               &mapped);
            if (mapped) EXPECT_TRUE(xpu->closeImport(mapped).ok());
        }
        ASSERT_TRUE(platform.free(probe, 4096).ok());
        if (!s.ok()) GTEST_SKIP() << "No Level Zero IPC: " << s;
        a_ = std::make_unique<TransferEngineImpl>(config());
        b_ = std::make_unique<TransferEngineImpl>(config());
        ASSERT_TRUE(a_->available());
        ASSERT_TRUE(b_->available());
    }
    void TearDown() override {
        for (auto [engine, batch] : batches_)
            EXPECT_TRUE(engine->freeBatch(batch).ok());
        // The initiator holds mappings into the peer's VRAM; drop it first so
        // the imports are closed before the exporting allocations go away.
        a_.reset();
        b_.reset();
    }
    void allocate(TransferEngineImpl& engine, const char* location,
                  void** out) {
        MemoryOptions opts;
        opts.location = location;
        ASSERT_TRUE(engine.allocateLocalMemory(out, kLength, opts).ok());
        ASSERT_NE(*out, nullptr);
        EXPECT_EQ(opts.type, UNSPEC);
        ASSERT_TRUE(engine.registerLocalMemory({*out}, {kLength}, opts).ok());
        EXPECT_TRUE(TransferEngineImplTestPeer::hasXpuTag(engine, *out));
    }
    TransferStatus wait(BatchID batch) {
        TransferStatus status{};
        auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(15);
        do {
            auto s = a_->progressBatch(batch, status);
            EXPECT_TRUE(s.ok()) << s.ToString();
            if (!s.ok() || status.s != PENDING) break;
            std::this_thread::yield();
        } while (std::chrono::steady_clock::now() < deadline);
        return status;
    }
    // local (on a_) <-> peer (on b_); the route must be the unstaged XPU
    // copy and the payload must land in the peer's real allocation. A non-null
    // `*peer_io` is reused as the peer buffer; otherwise a new one is
    // allocated and stored there.
    void transfer(const char* local_location, const char* peer_location,
                  Request::OpCode opcode, TransportType hint = UNSPEC,
                  void** peer_io = nullptr) {
        void *local = nullptr, *peer = peer_io ? *peer_io : nullptr;
        ASSERT_NO_FATAL_FAILURE(allocate(*a_, local_location, &local));
        if (!peer) {
            ASSERT_NO_FATAL_FAILURE(allocate(*b_, peer_location, &peer));
            if (peer_io) *peer_io = peer;
        }
        std::vector<uint8_t> seed(kLength), zero(kLength, 0), readback(kLength);
        for (size_t i = 0; i < seed.size(); ++i) seed[i] = (i * 3) % 251;
        auto& platform = Platform::getLoader();
        void* source = opcode == Request::WRITE ? local : peer;
        void* dest = opcode == Request::WRITE ? peer : local;
        ASSERT_TRUE(platform.copy(source, seed.data(), kLength).ok());
        ASSERT_TRUE(platform.copy(dest, zero.data(), kLength).ok());
        Request request{};
        request.opcode = opcode;
        request.source = local;
        request.target_offset = reinterpret_cast<uint64_t>(peer);
        request.length = kLength;
        request.transport_hint = hint;
        ASSERT_TRUE(
            a_->openSegment(request.target_id, b_->getSegmentName()).ok());
        ASSERT_NE(request.target_id, LOCAL_SEGMENT_ID);
        auto route = TransferEngineImplTestPeer::route(*a_, request);
        ASSERT_EQ(route.transport, XPU);
        EXPECT_TRUE(route.staging_params.empty());
        auto batch = a_->allocateBatch(1);
        ASSERT_NE(batch, 0u);
        batches_.push_back({a_.get(), batch});
        ASSERT_TRUE(a_->submitTransfer(batch, {request}).ok());
        auto status = wait(batch);
        ASSERT_EQ(status.s, COMPLETED);
        EXPECT_EQ(status.transferred_bytes, kLength);
        ASSERT_TRUE(platform.copy(readback.data(), dest, kLength).ok());
        EXPECT_EQ(readback, seed);
    }
    std::unique_ptr<TransferEngineImpl> a_, b_;
    std::vector<std::pair<TransferEngineImpl*, BatchID>> batches_;
};

TEST_P(XpuIpcEngineTest, DeviceToPeerDeviceReadAndWrite) {
    ASSERT_NO_FATAL_FAILURE(transfer("xpu:0", "xpu:0", Request::WRITE));
    ASSERT_NO_FATAL_FAILURE(transfer("xpu:0", "xpu:0", Request::READ));
}

TEST_P(XpuIpcEngineTest, HostToPeerDeviceReadAndWrite) {
    ASSERT_NO_FATAL_FAILURE(transfer("cpu:0", "xpu:0", Request::WRITE));
    ASSERT_NO_FATAL_FAILURE(transfer("cpu:0", "xpu:0", Request::READ));
}

// An explicit XPU hint for a peer segment is honoured once the peer buffer is
// reachable over IPC (contrast XpuEngineTest.RejectsXpuHintForPeerSegment).
TEST_P(XpuIpcEngineTest, XpuHintForPeerSegmentIsHonoured) {
    ASSERT_NO_FATAL_FAILURE(transfer("xpu:0", "xpu:0", Request::WRITE, XPU));
}

// The peer buffer is mapped on the device that drives the copy, so a second
// local device opens its own mapping instead of reusing device 0's. Without
// peer access between the two devices that copy is staged instead.
TEST_P(XpuIpcEngineTest, ImportsArePerLocalDevice) {
    auto& platform = Platform::getLoader();
    {
        MemoryOptions opts;
        opts.location = "xpu:1";
        void* probe = nullptr;
        if (!platform.allocate(&probe, 4096, opts).ok())
            GTEST_SKIP() << "needs two XPU devices";
        ASSERT_TRUE(platform.free(probe, 4096).ok());
    }
    void* peer = nullptr;
    ASSERT_NO_FATAL_FAILURE(
        transfer("xpu:0", "xpu:0", Request::WRITE, UNSPEC, &peer));
    SegmentID id = 0;
    ASSERT_TRUE(a_->openSegment(id, b_->getSegmentName()).ok());
    auto* xpu = dynamic_cast<XpuPlatform*>(&platform);
    ASSERT_NE(xpu, nullptr);
    if (xpu->canAccessPeer(1, 0)) {
        ASSERT_NO_FATAL_FAILURE(
            transfer("xpu:1", "xpu:0", Request::WRITE, UNSPEC, &peer));
        auto devices = TransferEngineImplTestPeer::xpuImports(*a_, id);
        std::sort(devices.begin(), devices.end());
        EXPECT_EQ(devices, (std::vector<int>{0, 1}));
        return;
    }
    void* local = nullptr;
    ASSERT_NO_FATAL_FAILURE(allocate(*a_, "xpu:1", &local));
    Request request{};
    request.opcode = Request::WRITE;
    request.source = local;
    request.target_id = id;
    request.target_offset = reinterpret_cast<uint64_t>(peer);
    request.length = kLength;
    auto route = TransferEngineImplTestPeer::route(*a_, request);
    EXPECT_EQ(route.transport, TCP);
    ASSERT_EQ(route.staging_params.size(), 3u);
    EXPECT_FALSE(route.staging_params[1].empty());
    EXPECT_FALSE(route.staging_params[2].empty());
    EXPECT_EQ(TransferEngineImplTestPeer::xpuImports(*a_, id),
              (std::vector<int>{0}));
}

// Failover behind the IPC route still stages the device memory for the
// network transport.
TEST_P(XpuIpcEngineTest, FailoverRouteIsStaged) {
    void *local = nullptr, *peer = nullptr;
    ASSERT_NO_FATAL_FAILURE(allocate(*a_, "xpu:0", &local));
    ASSERT_NO_FATAL_FAILURE(allocate(*b_, "xpu:0", &peer));
    Request request{};
    request.opcode = Request::WRITE;
    request.source = local;
    request.target_offset = reinterpret_cast<uint64_t>(peer);
    request.length = kLength;
    ASSERT_TRUE(a_->openSegment(request.target_id, b_->getSegmentName()).ok());
    auto route = TransferEngineImplTestPeer::routeAt(*a_, request, 0);
    ASSERT_EQ(route.transport, XPU);
    EXPECT_TRUE(route.staging_params.empty());
    route = TransferEngineImplTestPeer::routeAt(*a_, request, 1);
    EXPECT_EQ(route.transport, TCP);
    ASSERT_EQ(route.staging_params.size(), 3u);
    EXPECT_FALSE(route.staging_params[1].empty());
    EXPECT_FALSE(route.staging_params[2].empty());
}

// A selector policy that does not list "xpu" keeps a same-host peer's
// device memory on the staged network route and never maps it.
TEST_P(XpuIpcEngineTest, PolicyWithoutXpuStaysStaged) {
    if (std::get<0>(GetParam()))
        GTEST_SKIP() << "Policies apply to selector mode only";
    auto c = config();
    c->set("policy", json::parse(R"([{"name":"tcp_only",
        "segment_type":"memory","transports":["tcp"]}])"));
    a_ = std::make_unique<TransferEngineImpl>(c);
    ASSERT_TRUE(a_->available());
    void *local = nullptr, *peer = nullptr;
    ASSERT_NO_FATAL_FAILURE(allocate(*a_, "xpu:0", &local));
    ASSERT_NO_FATAL_FAILURE(allocate(*b_, "xpu:0", &peer));
    Request request{};
    request.opcode = Request::WRITE;
    request.source = local;
    request.target_offset = reinterpret_cast<uint64_t>(peer);
    request.length = kLength;
    ASSERT_TRUE(a_->openSegment(request.target_id, b_->getSegmentName()).ok());
    auto route = TransferEngineImplTestPeer::route(*a_, request);
    EXPECT_EQ(route.transport, TCP);
    ASSERT_EQ(route.staging_params.size(), 3u);
    EXPECT_FALSE(route.staging_params[1].empty());
    EXPECT_FALSE(route.staging_params[2].empty());
    EXPECT_TRUE(
        TransferEngineImplTestPeer::xpuImports(*a_, request.target_id).empty());
}

// Descriptor snapshots reach threads in any order. One taken before a buffer
// was registered must not unmap it; one that has seen a newer buffer but no
// longer lists an older one retires the older mapping.
TEST_P(XpuIpcEngineTest, StaleSnapshotKeepsNewerImports) {
    void *older = nullptr, *newer = nullptr;
    ASSERT_NO_FATAL_FAILURE(
        transfer("xpu:0", "xpu:0", Request::WRITE, UNSPEC, &older));
    ASSERT_NO_FATAL_FAILURE(
        transfer("xpu:0", "xpu:0", Request::WRITE, UNSPEC, &newer));
    SegmentID id = 0;
    ASSERT_TRUE(a_->openSegment(id, b_->getSegmentName()).ok());
    ASSERT_EQ(TransferEngineImplTestPeer::xpuImports(*a_, id).size(), 2u);
    auto current = TransferEngineImplTestPeer::snapshot(*a_, id);
    ASSERT_NE(current, nullptr);
    auto without = [&](void* buffer) {
        auto desc = std::make_shared<SegmentDesc>(*current);
        auto& buffers = std::get<MemorySegmentDesc>(desc->detail).buffers;
        buffers.erase(
            std::remove_if(buffers.begin(), buffers.end(),
                           [&](const BufferDesc& b) {
                               return b.addr ==
                                      reinterpret_cast<uint64_t>(buffer);
                           }),
            buffers.end());
        return desc;
    };
    void* local = nullptr;
    ASSERT_NO_FATAL_FAILURE(allocate(*a_, "xpu:0", &local));
    auto stale = without(newer);
    EXPECT_TRUE(TransferEngineImplTestPeer::prepareAgainst(*a_, id, *stale,
                                                           older, local));
    EXPECT_EQ(TransferEngineImplTestPeer::xpuImports(*a_, id).size(), 2u);
    auto pruned = without(older);
    EXPECT_TRUE(TransferEngineImplTestPeer::prepareAgainst(*a_, id, *pruned,
                                                           newer, local));
    EXPECT_EQ(TransferEngineImplTestPeer::xpuImports(*a_, id).size(), 1u);
}

// Closing the segment unmaps its peer buffers; reopening maps them again.
TEST_P(XpuIpcEngineTest, ClosingSegmentReleasesImports) {
    void* peer = nullptr;
    ASSERT_NO_FATAL_FAILURE(
        transfer("xpu:0", "xpu:0", Request::WRITE, UNSPEC, &peer));
    SegmentID id = 0;
    ASSERT_TRUE(a_->openSegment(id, b_->getSegmentName()).ok());
    EXPECT_EQ(TransferEngineImplTestPeer::xpuImports(*a_, id).size(), 1u);
    ASSERT_TRUE(a_->closeSegment(id).ok());
    EXPECT_TRUE(TransferEngineImplTestPeer::xpuImports(*a_, id).empty());
    ASSERT_NO_FATAL_FAILURE(
        transfer("xpu:0", "xpu:0", Request::READ, UNSPEC, &peer));
}

// A buffer the peer no longer publishes is unmapped once the initiator sees
// the new descriptor, so the exporter can reclaim its memory.
TEST_P(XpuIpcEngineTest, UnpublishedPeerBufferIsReleased) {
    void* first = nullptr;
    ASSERT_NO_FATAL_FAILURE(
        transfer("xpu:0", "xpu:0", Request::WRITE, UNSPEC, &first));
    ASSERT_TRUE(b_->unregisterLocalMemory(first).ok());
    ASSERT_NO_FATAL_FAILURE(transfer("xpu:0", "xpu:0", Request::WRITE));
    SegmentID id = 0;
    ASSERT_TRUE(a_->openSegment(id, b_->getSegmentName()).ok());
    EXPECT_EQ(TransferEngineImplTestPeer::xpuImports(*a_, id).size(), 1u);
}

// Interior offsets: the request covers a slice of both registrations, so the
// relocation must add the offset inside the imported mapping, not copy from
// its base.
TEST_P(XpuIpcEngineTest, InteriorOffsetsRelocateInsideMapping) {
    void *local = nullptr, *peer = nullptr;
    ASSERT_NO_FATAL_FAILURE(allocate(*a_, "xpu:0", &local));
    ASSERT_NO_FATAL_FAILURE(allocate(*b_, "xpu:0", &peer));
    const size_t kOffset = 1 << 20, kLen = kLength - 2 * kOffset;
    std::vector<uint8_t> seed(kLength), zero(kLength, 0), readback(kLength);
    for (size_t i = 0; i < seed.size(); ++i) seed[i] = (i * 5) % 251;
    auto& platform = Platform::getLoader();
    ASSERT_TRUE(platform.copy(local, seed.data(), kLength).ok());
    ASSERT_TRUE(platform.copy(peer, zero.data(), kLength).ok());
    Request request{};
    request.opcode = Request::WRITE;
    request.source = static_cast<uint8_t*>(local) + kOffset;
    request.target_offset = reinterpret_cast<uint64_t>(peer) + kOffset;
    request.length = kLen;
    ASSERT_TRUE(a_->openSegment(request.target_id, b_->getSegmentName()).ok());
    auto route = TransferEngineImplTestPeer::route(*a_, request);
    ASSERT_EQ(route.transport, XPU);
    auto batch = a_->allocateBatch(1);
    ASSERT_NE(batch, 0u);
    batches_.push_back({a_.get(), batch});
    ASSERT_TRUE(a_->submitTransfer(batch, {request}).ok());
    auto status = wait(batch);
    ASSERT_EQ(status.s, COMPLETED);
    EXPECT_EQ(status.transferred_bytes, kLen);
    ASSERT_TRUE(platform.copy(readback.data(), peer, kLength).ok());
    EXPECT_TRUE(std::equal(readback.begin() + kOffset,
                           readback.begin() + kOffset + kLen,
                           seed.begin() + kOffset));
    // Outside the slice the peer buffer is untouched.
    EXPECT_TRUE(std::all_of(readback.begin(), readback.begin() + kOffset,
                            [](uint8_t b) { return b == 0; }));
    EXPECT_TRUE(std::all_of(readback.begin() + kOffset + kLen, readback.end(),
                            [](uint8_t b) { return b == 0; }));
}

// A peer host buffer has nothing to import: the request stays on the staged
// network route exactly as without IPC.
TEST_P(XpuIpcEngineTest, PeerHostBufferStaysStaged) {
    void *local = nullptr, *peer = nullptr;
    ASSERT_NO_FATAL_FAILURE(allocate(*a_, "xpu:0", &local));
    ASSERT_NO_FATAL_FAILURE(allocate(*b_, "cpu:0", &peer));
    Request request{};
    request.opcode = Request::WRITE;
    request.source = local;
    request.target_offset = reinterpret_cast<uint64_t>(peer);
    request.length = kLength;
    ASSERT_TRUE(a_->openSegment(request.target_id, b_->getSegmentName()).ok());
    auto route = TransferEngineImplTestPeer::route(*a_, request);
    EXPECT_EQ(route.transport, TCP);
    ASSERT_EQ(route.staging_params.size(), 3u);
    EXPECT_FALSE(route.staging_params[1].empty());
    EXPECT_TRUE(route.staging_params[2].empty());
}

// A peer that opted out of IPC publishes no dma-buf; its XPU buffers are
// staged like a remote host's, and the initiator does not try to import.
TEST_P(XpuIpcEngineTest, PeerWithoutIpcStaysStaged) {
    auto peer_engine = std::make_unique<TransferEngineImpl>(config(false));
    ASSERT_TRUE(peer_engine->available());
    void *local = nullptr, *peer = nullptr;
    ASSERT_NO_FATAL_FAILURE(allocate(*a_, "xpu:0", &local));
    ASSERT_NO_FATAL_FAILURE(allocate(*peer_engine, "xpu:0", &peer));
    Request request{};
    request.opcode = Request::WRITE;
    request.source = local;
    request.target_offset = reinterpret_cast<uint64_t>(peer);
    request.length = kLength;
    ASSERT_TRUE(
        a_->openSegment(request.target_id, peer_engine->getSegmentName()).ok());
    auto route = TransferEngineImplTestPeer::route(*a_, request);
    EXPECT_EQ(route.transport, TCP);
    ASSERT_EQ(route.staging_params.size(), 3u);
    EXPECT_FALSE(route.staging_params[1].empty());
    EXPECT_FALSE(route.staging_params[2].empty());
    // The initiator's mappings are released before the peer's allocations.
    a_.reset();
}

INSTANTIATE_TEST_SUITE_P(DispatchModes, XpuIpcEngineTest,
                         ::testing::Combine(::testing::Bool(),
                                            ::testing::Bool()));

// On hardware expected to support dma-buf RDMA, set
// MC_TENT_XPU_REQUIRE_DMABUF_RDMA=1 so missing support fails instead of
// skipping.
bool requireDmabufRdma() {
    const char* value = std::getenv("MC_TENT_XPU_REQUIRE_DMABUF_RDMA");
    return value && std::string_view(value) == "1";
}
#define SKIP_UNLESS_REQUIRED(message)               \
    do {                                            \
        if (requireDmabufRdma()) FAIL() << message; \
        GTEST_SKIP() << message;                    \
    } while (0)

// GPUDirect-style path: with an RNIC whose verbs provide ibv_reg_dmabuf_mr,
// XPU buffers are registered through dma-buf export, carry RDMA, and route
// directly without staging. Requires real hardware; skips otherwise.
class XpuDirectRdmaTest : public ::testing::TestWithParam<bool> {
   protected:
    std::shared_ptr<Config> config() {
        auto c = std::make_shared<Config>();
        c->set("metadata_type", "p2p");
        c->set("metadata_servers", "");
        c->set("rpc_server_hostname", "127.0.0.1");
        c->set("rpc_server_port", "0");
        c->set("log_level", "warning");
        c->set("transports/tcp/enable", true);
        c->set("transports/hp_tcp/enable", false);
        c->set("transports/rdma/enable", true);
        c->set("transports/shm/enable", false);
        c->set("transports/io_uring/enable", false);
        c->set("transports/mpcomm/enable", false);
        c->set("transports/xpu/enable", true);
        // XPU precedes RDMA in the candidate order; keep the same-process
        // peer off the IPC route so the dma-buf RDMA route is what is tested.
        c->set("transports/xpu/disable_ipc", true);
        c->set("use_legacy_transport_selection", GetParam());
        return c;
    }
    void SetUp() override {
        auto& platform = Platform::getLoader(config());
        MemoryOptions opts;
        opts.location = "xpu:0";
        void* probe = nullptr;
        if (!platform.allocate(&probe, 4096, opts).ok())
            SKIP_UNLESS_REQUIRED("No SYCL device available");
        DmabufExport exported;
        auto s = platform.exportDmabuf(probe, 4096, exported);
        ASSERT_TRUE(platform.free(probe, 4096).ok());
        if (!s.ok()) SKIP_UNLESS_REQUIRED("No dma-buf export: " << s);
        a_ = std::make_unique<TransferEngineImpl>(config());
        b_ = std::make_unique<TransferEngineImpl>(config());
        ASSERT_TRUE(a_->available());
        ASSERT_TRUE(b_->available());
        if (!TransferEngineImplTestPeer::rdmaGpuDirect(*a_))
            SKIP_UNLESS_REQUIRED("No RDMA device with ibv_reg_dmabuf_mr");
    }
    void TearDown() override {
        for (auto [engine, batch] : batches_)
            EXPECT_TRUE(engine->freeBatch(batch).ok());
        a_.reset();
        b_.reset();
    }
    void allocate(TransferEngineImpl& engine, const char* location,
                  void** out) {
        MemoryOptions opts;
        opts.location = location;
        ASSERT_TRUE(engine.allocateLocalMemory(out, kLength, opts).ok());
        ASSERT_NE(*out, nullptr);
        ASSERT_TRUE(engine.registerLocalMemory({*out}, {kLength}, opts).ok());
        EXPECT_TRUE(TransferEngineImplTestPeer::hasTag(engine, *out, RDMA))
            << location << " buffer was not registered on RDMA";
    }
    TransferStatus wait(TransferEngineImpl& engine, BatchID batch) {
        TransferStatus status{};
        auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(15);
        do {
            auto s = engine.progressBatch(batch, status);
            EXPECT_TRUE(s.ok()) << s.ToString();
            if (!s.ok() || status.s != PENDING) break;
            std::this_thread::yield();
        } while (std::chrono::steady_clock::now() < deadline);
        return status;
    }
    void transfer(const char* local_location, const char* peer_location,
                  Request::OpCode opcode) {
        void *local = nullptr, *peer = nullptr;
        ASSERT_NO_FATAL_FAILURE(allocate(*a_, local_location, &local));
        ASSERT_NO_FATAL_FAILURE(allocate(*b_, peer_location, &peer));
        Request request{};
        request.opcode = opcode;
        request.source = local;
        request.target_offset = reinterpret_cast<uint64_t>(peer);
        request.length = kLength;
        ASSERT_TRUE(
            a_->openSegment(request.target_id, b_->getSegmentName()).ok());
        auto route = TransferEngineImplTestPeer::route(*a_, request);
        // Direct: RDMA on the device address, no host stage on either side.
        ASSERT_EQ(route.transport, RDMA);
        EXPECT_TRUE(route.staging_params.empty());
        ASSERT_NO_FATAL_FAILURE(run(*a_, request, local, peer));
    }
    // Submit `request` (local -> peer for WRITE, peer -> local for READ) on
    // `engine` and verify the payload landed intact.
    void run(TransferEngineImpl& engine, const Request& request, void* local,
             void* peer) {
        std::vector<uint8_t> seed(kLength), zero(kLength, 0), readback(kLength);
        for (size_t i = 0; i < seed.size(); ++i) seed[i] = (i * 13) % 251;
        auto& platform = Platform::getLoader();
        void* source = request.opcode == Request::WRITE ? local : peer;
        void* dest = request.opcode == Request::WRITE ? peer : local;
        ASSERT_TRUE(platform.copy(source, seed.data(), kLength).ok());
        ASSERT_TRUE(platform.copy(dest, zero.data(), kLength).ok());
        auto batch = engine.allocateBatch(1);
        ASSERT_NE(batch, 0u);
        batches_.push_back({&engine, batch});
        ASSERT_TRUE(engine.submitTransfer(batch, {request}).ok());
        auto status = wait(engine, batch);
        ASSERT_EQ(status.s, COMPLETED);
        EXPECT_EQ(status.transferred_bytes, kLength);
        ASSERT_TRUE(platform.copy(readback.data(), dest, kLength).ok());
        EXPECT_EQ(readback, seed);
    }
    std::unique_ptr<TransferEngineImpl> a_, b_;
    std::vector<std::pair<TransferEngineImpl*, BatchID>> batches_;
};

TEST_P(XpuDirectRdmaTest, DeviceToDeviceReadAndWrite) {
    ASSERT_NO_FATAL_FAILURE(transfer("xpu:0", "xpu:0", Request::WRITE));
    ASSERT_NO_FATAL_FAILURE(transfer("xpu:0", "xpu:0", Request::READ));
}

// Both engines use the XPU platform. cpu:0 selects host memory in that
// process; this is not coverage of a CPU-platform initiator (unsupported).
TEST_P(XpuDirectRdmaTest, OneDeviceSideReadAndWrite) {
    // Host to device.
    ASSERT_NO_FATAL_FAILURE(transfer("cpu:0", "xpu:0", Request::WRITE));
    ASSERT_NO_FATAL_FAILURE(transfer("xpu:0", "cpu:0", Request::READ));
    // Device to host.
    ASSERT_NO_FATAL_FAILURE(transfer("xpu:0", "cpu:0", Request::WRITE));
    ASSERT_NO_FATAL_FAILURE(transfer("cpu:0", "xpu:0", Request::READ));
}

// The dma-buf direct route exists on RDMA alone. A request hinted to another
// transport must not lose staging just because both buffers could have gone
// over RDMA directly.
TEST_P(XpuDirectRdmaTest, HostTransportHintKeepsStaging) {
    void *local = nullptr, *peer = nullptr;
    ASSERT_NO_FATAL_FAILURE(allocate(*a_, "xpu:0", &local));
    ASSERT_NO_FATAL_FAILURE(allocate(*b_, "xpu:0", &peer));
    Request request{};
    request.opcode = Request::WRITE;
    request.source = local;
    request.target_offset = reinterpret_cast<uint64_t>(peer);
    request.length = kLength;
    request.transport_hint = TCP;
    ASSERT_TRUE(a_->openSegment(request.target_id, b_->getSegmentName()).ok());
    auto route = TransferEngineImplTestPeer::route(*a_, request);
    ASSERT_EQ(route.transport, TCP);
    ASSERT_EQ(route.staging_params.size(), 3u);
    EXPECT_FALSE(route.staging_params[1].empty());
    EXPECT_FALSE(route.staging_params[2].empty());
    ASSERT_NO_FATAL_FAILURE(run(*a_, request, local, peer));
}

// Same with a selector policy that only authorizes a DRAM-only host transport
// (HP TCP advertises no device capability, unlike TCP which copies device
// memory itself): the direct plan yields no route, so selection falls back to
// the staged plan. Both ends run HP TCP so the staged hop can execute.
TEST_P(XpuDirectRdmaTest, HostOnlyPolicyKeepsStaging) {
    if (GetParam()) GTEST_SKIP() << "Policies apply to selector mode only";
    auto peer_config = config();
    peer_config->set("transports/tcp/enable", false);
    peer_config->set("transports/hp_tcp/enable", true);
    auto target = std::make_unique<TransferEngineImpl>(peer_config);
    ASSERT_TRUE(target->available());
    auto c = config();
    c->set("transports/tcp/enable", false);
    c->set("transports/hp_tcp/enable", true);
    // The policy names only the DRAM network transport; TransportSelector
    // still keeps XpuTransport for the local VRAM<->host stage hop.
    c->set("policy", json::parse(R"([{"name":"host_only",
        "segment_type":"memory","transports":["hp_tcp"]}])"));
    auto initiator = std::make_unique<TransferEngineImpl>(c);
    ASSERT_TRUE(initiator->available());
    void *local = nullptr, *peer = nullptr;
    ASSERT_NO_FATAL_FAILURE(allocate(*initiator, "xpu:0", &local));
    ASSERT_NO_FATAL_FAILURE(allocate(*target, "xpu:0", &peer));
    Request request{};
    request.opcode = Request::READ;
    request.source = local;
    request.target_offset = reinterpret_cast<uint64_t>(peer);
    request.length = kLength;
    ASSERT_TRUE(
        initiator->openSegment(request.target_id, target->getSegmentName())
            .ok());
    auto route = TransferEngineImplTestPeer::route(*initiator, request);
    ASSERT_EQ(route.transport, HP_TCP);
    ASSERT_EQ(route.staging_params.size(), 3u);
    EXPECT_FALSE(route.staging_params[1].empty());
    EXPECT_FALSE(route.staging_params[2].empty());
    ASSERT_NO_FATAL_FAILURE(run(*initiator, request, local, peer));
    // Drain before the engines go away with their batches still tracked.
    for (auto it = batches_.begin(); it != batches_.end();) {
        if (it->first == initiator.get() || it->first == target.get()) {
            EXPECT_TRUE(it->first->freeBatch(it->second).ok());
            it = batches_.erase(it);
        } else {
            ++it;
        }
    }
}

INSTANTIATE_TEST_SUITE_P(SelectionModes, XpuDirectRdmaTest, ::testing::Bool());

// XPU device memory <-> file over io_uring alone. The kernel cannot DMA to or
// from a USM device address, so io_uring has to stage through host memory.
// Skips when the temp directory does not support O_DIRECT.
class XpuIoUringFileTest : public ::testing::TestWithParam<bool> {  // legacy
   protected:
    static constexpr uint64_t kFileOffset = 4096;

    std::shared_ptr<Config> config() {
        auto c = std::make_shared<Config>();
        c->set("metadata_type", "p2p");
        c->set("metadata_servers", "");
        c->set("rpc_server_hostname", "127.0.0.1");
        c->set("rpc_server_port", "0");
        c->set("log_level", "warning");
        c->set("transports/tcp/enable", true);
        c->set("transports/rdma/enable", false);
        c->set("transports/shm/enable", false);
        c->set("transports/mpcomm/enable", false);
        c->set("transports/gds/enable", false);
        c->set("transports/io_uring/enable", true);
        c->set("transports/xpu/enable", true);
        c->set("use_legacy_transport_selection", GetParam());
        return c;
    }
    void SetUp() override {
        auto& platform = Platform::getLoader(config());
        MemoryOptions opts;
        opts.location = "xpu:0";
        void* probe = nullptr;
        if (!platform.allocate(&probe, 4096, opts).ok())
            GTEST_SKIP() << "No SYCL device available";
        ASSERT_TRUE(platform.free(probe, 4096).ok());

        std::string name =
            ::testing::TempDir() + "mooncake_tent_xpu_iouring_XXXXXX";
        int fd = mkstemp(name.data());
        ASSERT_GE(fd, 0);
        path_ = name;
        EXPECT_EQ(ftruncate(fd, kFileOffset + kLength), 0);
        close(fd);
        fd = open(path_.c_str(), O_RDWR | O_DIRECT);
        if (fd < 0)
            GTEST_SKIP() << ::testing::TempDir()
                         << " does not support O_DIRECT";
        close(fd);

        engine_ = std::make_unique<TransferEngineImpl>(config());
        ASSERT_TRUE(engine_->available());
        ASSERT_TRUE(
            engine_->openSegment(file_, kLocalFileSegmentPrefix + path_).ok());
        ASSERT_TRUE(engine_->allocateLocalMemory(&device_, kLength, opts).ok());
    }
    void TearDown() override {
        if (engine_ && batch_) EXPECT_TRUE(engine_->freeBatch(batch_).ok());
        engine_.reset();
        if (!path_.empty()) unlink(path_.c_str());
    }
    Request request(Request::OpCode opcode) const {
        Request r{};
        r.opcode = opcode;
        r.source = device_;
        r.target_id = file_;
        r.target_offset = kFileOffset;
        r.length = kLength;
        return r;
    }
    // False when the kernel or a seccomp profile does not allow io_uring.
    bool routedToIoUring(const Request& r) {
        return TransferEngineImplTestPeer::route(*engine_, r).transport ==
               IOURING;
    }
    void run(const Request& r) {
        batch_ = engine_->allocateBatch(1);
        ASSERT_NE(batch_, 0u);
        ASSERT_TRUE(engine_->submitTransfer(batch_, {r}).ok());
        TransferStatus status{};
        auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(30);
        do {
            auto s = engine_->progressBatch(batch_, status);
            ASSERT_TRUE(s.ok()) << s.ToString();
            if (status.s != PENDING) break;
            std::this_thread::yield();
        } while (std::chrono::steady_clock::now() < deadline);
        ASSERT_EQ(status.s, COMPLETED);
        EXPECT_EQ(status.transferred_bytes, kLength);
    }
    static std::vector<uint8_t> pattern(uint8_t seed) {
        std::vector<uint8_t> data(kLength);
        for (size_t i = 0; i < data.size(); ++i)
            data[i] = static_cast<uint8_t>(i * 131 + seed);
        return data;
    }

    std::unique_ptr<TransferEngineImpl> engine_;
    std::string path_;
    SegmentID file_ = 0;
    void* device_ = nullptr;
    BatchID batch_ = 0;
};

TEST_P(XpuIoUringFileTest, DeviceWriteReachesFile) {
    auto r = request(Request::WRITE);
    if (!routedToIoUring(r)) GTEST_SKIP() << "io_uring is not available";
    auto data = pattern(1);
    ASSERT_TRUE(Platform::getLoader().copy(device_, data.data(), kLength).ok());
    ASSERT_NO_FATAL_FAILURE(run(r));
    std::vector<uint8_t> file(kLength);
    int fd = open(path_.c_str(), O_RDONLY);
    ASSERT_GE(fd, 0);
    EXPECT_EQ(pread(fd, file.data(), kLength, kFileOffset),
              static_cast<ssize_t>(kLength));
    close(fd);
    EXPECT_TRUE(file == data);
}

TEST_P(XpuIoUringFileTest, DeviceReadReturnsFileContents) {
    auto r = request(Request::READ);
    if (!routedToIoUring(r)) GTEST_SKIP() << "io_uring is not available";
    auto data = pattern(7);
    int fd = open(path_.c_str(), O_WRONLY);
    ASSERT_GE(fd, 0);
    EXPECT_EQ(pwrite(fd, data.data(), kLength, kFileOffset),
              static_cast<ssize_t>(kLength));
    close(fd);
    ASSERT_NO_FATAL_FAILURE(run(r));
    std::vector<uint8_t> device(kLength);
    ASSERT_TRUE(
        Platform::getLoader().copy(device.data(), device_, kLength).ok());
    EXPECT_TRUE(device == data);
}

INSTANTIATE_TEST_SUITE_P(SelectionModes, XpuIoUringFileTest, ::testing::Bool());

// Parallel batch submission (MC_BATCH_SUBMIT_THREADS > 0) shards independent
// descriptors across worker threads that have no caller-thread state. Exercise
// both process-local XpuTransport copies and same-host peer copies (XPU IPC on
// Level Zero GPUs, staged TCP on CPU fallback runtimes).
class XpuParallelBatchSubmitTest : public ::testing::Test {
   protected:
    struct ScopedEnv {
        const char* name;
        std::optional<std::string> previous;
        ScopedEnv(const char* key, const char* value) : name(key) {
            if (const char* cur = std::getenv(key)) previous = cur;
            setenv(key, value, 1);
        }
        ~ScopedEnv() {
            if (previous)
                setenv(name, previous->c_str(), 1);
            else
                unsetenv(name);
        }
    };

    static std::shared_ptr<Config> makeConfig() {
        auto c = std::make_shared<Config>();
        c->set("metadata_type", "p2p");
        c->set("metadata_servers", "");
        c->set("rpc_server_hostname", "127.0.0.1");
        c->set("rpc_server_port", "0");
        c->set("log_level", "warning");
        c->set("transports/tcp/enable", true);
        c->set("transports/hp_tcp/enable", false);
        c->set("transports/rdma/enable", false);
        c->set("transports/shm/enable", false);
        c->set("transports/io_uring/enable", false);
        c->set("transports/mpcomm/enable", false);
        c->set("transports/xpu/enable", true);
        return c;
    }

    void SetUp() override {
        auto& platform = Platform::getLoader(makeConfig());
        MemoryOptions opts;
        opts.location = "xpu:0";
        void* probe = nullptr;
        if (!platform.allocate(&probe, 4096, opts).ok())
            GTEST_SKIP() << "No SYCL device available";
        ASSERT_TRUE(platform.free(probe, 4096).ok());

        ScopedEnv threads("MC_BATCH_SUBMIT_THREADS", "4");
        ScopedEnv min_size("MC_BATCH_SUBMIT_MIN_SIZE", "1");
        initiator_ = std::make_unique<TransferEngine>(makeConfig());
        peer_ = std::make_unique<TransferEngine>(makeConfig());
        ASSERT_TRUE(initiator_->available());
        ASSERT_TRUE(peer_->available());
    }

    void TearDown() override {
        // Release initiator first so any IPC imports drop before peer frees.
        initiator_.reset();
        peer_.reset();
    }

    void allocateRegistered(TransferEngine& engine, void** out, size_t bytes) {
        MemoryOptions opts;
        opts.location = "xpu:0";
        ASSERT_TRUE(engine.allocateLocalMemory(out, bytes, opts).ok());
        ASSERT_NE(*out, nullptr);
        EXPECT_EQ(opts.type, UNSPEC);
        ASSERT_TRUE(engine.registerLocalMemory({*out}, {bytes}, opts).ok());
    }

    void verifyStridedRoundTrip(TransferEngine& target_engine,
                                SegmentID target_id) {
        constexpr size_t kCount = 17;  // non-divisible across 4 workers
        constexpr size_t kChunk = 8192;
        constexpr size_t kStride = 2 * kChunk;  // non-contiguous descriptors
        constexpr size_t kTotal = kCount * kStride;

        void *local = nullptr, *remote = nullptr;
        ASSERT_NO_FATAL_FAILURE(
            allocateRegistered(*initiator_, &local, kTotal));
        ASSERT_NO_FATAL_FAILURE(
            allocateRegistered(target_engine, &remote, kTotal));

        ASSERT_TRUE(initiator_->isBatchSubmitEligible(kCount));
        ASSERT_TRUE(initiator_->supportsParallelBatchSubmit(target_id));

        auto& platform = Platform::getLoader();
        for (auto opcode : {Request::WRITE, Request::READ}) {
            std::vector<uint8_t> seed(kTotal), sentinel(kTotal, 0x5A),
                readback(kTotal, 0);
            for (size_t i = 0; i < kTotal; ++i)
                seed[i] = static_cast<uint8_t>((i * 29 + opcode) % 251);

            void* writer = opcode == Request::WRITE ? local : remote;
            void* reader = opcode == Request::WRITE ? remote : local;
            ASSERT_TRUE(platform.copy(writer, seed.data(), kTotal).ok());
            ASSERT_TRUE(platform.copy(reader, sentinel.data(), kTotal).ok());

            std::vector<uint64_t> sources(kCount), destinations(kCount),
                lengths(kCount, kChunk);
            for (size_t i = 0; i < kCount; ++i) {
                sources[i] = reinterpret_cast<uintptr_t>(
                    static_cast<uint8_t*>(local) + i * kStride);
                destinations[i] = reinterpret_cast<uintptr_t>(
                    static_cast<uint8_t*>(remote) + i * kStride);
            }
            std::vector<uint8_t> states(kCount, 255);
            auto status = initiator_->transferSyncArrays(sources, destinations,
                                                         lengths, target_id,
                                                         opcode, states, 15000);
            ASSERT_TRUE(status.ok()) << status.ToString();
            EXPECT_EQ(states, std::vector<uint8_t>(
                                  kCount, static_cast<uint8_t>(COMPLETED)));

            ASSERT_TRUE(platform.copy(readback.data(), reader, kTotal).ok());
            for (size_t i = 0; i < kCount; ++i) {
                const size_t base = i * kStride;
                EXPECT_TRUE(std::equal(readback.begin() + base,
                                       readback.begin() + base + kChunk,
                                       seed.begin() + base))
                    << "mismatch in chunk " << i << " opcode=" << opcode;
                EXPECT_TRUE(std::all_of(readback.begin() + base + kChunk,
                                        readback.begin() + base + kStride,
                                        [](uint8_t b) { return b == 0x5A; }))
                    << "gap overwritten in chunk " << i << " opcode=" << opcode;
            }
        }

        EXPECT_TRUE(initiator_->unregisterLocalMemory(local, kTotal).ok());
        EXPECT_TRUE(initiator_->freeLocalMemory(local).ok());
        EXPECT_TRUE(target_engine.unregisterLocalMemory(remote, kTotal).ok());
        EXPECT_TRUE(target_engine.freeLocalMemory(remote).ok());
    }

    std::unique_ptr<TransferEngine> initiator_;
    std::unique_ptr<TransferEngine> peer_;
};

TEST_F(XpuParallelBatchSubmitTest, LocalSegmentNonContiguousReadAndWrite) {
    ASSERT_NO_FATAL_FAILURE(
        verifyStridedRoundTrip(*initiator_, LOCAL_SEGMENT_ID));
}

TEST_F(XpuParallelBatchSubmitTest, SameHostPeerNonContiguousReadAndWrite) {
    SegmentID peer_id = 0;
    ASSERT_TRUE(initiator_->openSegment(peer_id, peer_->getSegmentName()).ok());
    ASSERT_NO_FATAL_FAILURE(verifyStridedRoundTrip(*peer_, peer_id));
    EXPECT_TRUE(initiator_->closeSegment(peer_id).ok());
}

TEST_F(XpuParallelBatchSubmitTest, StagingPoolsAndOptInHostBuffersPrepareDma) {
    auto* xpu_platform = dynamic_cast<XpuPlatform*>(&Platform::getLoader());
    ASSERT_NE(xpu_platform, nullptr);

    // Probe whether this runtime supports Level Zero host DMA preparation
    // (true on Intel GPUs, kSkipped on OpenCL CPU fallback).
    MemoryOptions probe_opts;
    probe_opts.location = "cpu:0";
    void* probe_host = nullptr;
    ASSERT_TRUE(xpu_platform->allocate(&probe_host, 4096, probe_opts).ok());
    const bool supports_prepare = xpu_platform->prepareHost(probe_host, 4096) ==
                                  XpuPlatform::HostPrepareStatus::kPrepared;
    if (supports_prepare) {
        EXPECT_TRUE(xpu_platform->releaseHost(probe_host, 4096).ok());
    }
    EXPECT_TRUE(xpu_platform->free(probe_host, 4096).ok());

    auto make_staged_cfg = [](bool host_register) {
        auto c = std::make_shared<Config>();
        c->set("metadata_type", "p2p");
        c->set("metadata_servers", "");
        c->set("rpc_server_hostname", "127.0.0.1");
        c->set("rpc_server_port", "0");
        c->set("log_level", "warning");
        c->set("transports/tcp/enable", true);
        c->set("transports/rdma/enable", false);
        c->set("transports/shm/enable", false);
        c->set("transports/io_uring/enable", false);
        c->set("transports/mpcomm/enable", false);
        c->set("transports/xpu/enable", true);
        c->set("transports/xpu/disable_ipc", true);
        c->set("transports/xpu/host_register", host_register);
        return c;
    };

    // 1. Default (`host_register=false`): user DRAM buffers stay unpinned,
    // while ProxyManager's internal staging pool (`options.internal=true`) is
    // automatically prepared for DMA on Level Zero.
    auto eng_a = std::make_unique<TransferEngineImpl>(make_staged_cfg(false));
    auto eng_b = std::make_unique<TransferEngineImpl>(make_staged_cfg(false));
    ASSERT_TRUE(eng_a->available());
    ASSERT_TRUE(eng_b->available());

    void *dev_a = nullptr, *host_b = nullptr;
    MemoryOptions dev_opts, host_opts;
    dev_opts.location = "xpu:0";
    host_opts.location = "cpu:0";
    ASSERT_TRUE(eng_a->allocateLocalMemory(&dev_a, kLength, dev_opts).ok());
    ASSERT_TRUE(eng_a->registerLocalMemory({dev_a}, {kLength}, dev_opts).ok());
    ASSERT_TRUE(eng_b->allocateLocalMemory(&host_b, kLength, host_opts).ok());
    ASSERT_TRUE(
        eng_b->registerLocalMemory({host_b}, {kLength}, host_opts).ok());
    EXPECT_FALSE(
        TransferEngineImplTestPeer::hasPreparedHost(*eng_b, host_b, kLength));

    SegmentID peer_id = 0;
    ASSERT_TRUE(eng_a->openSegment(peer_id, eng_b->getSegmentName()).ok());
    Request staged{};
    staged.opcode = Request::WRITE;
    staged.source = dev_a;
    staged.target_id = peer_id;
    staged.target_offset = reinterpret_cast<uint64_t>(host_b);
    staged.length = kLength;
    auto batch = eng_a->allocateBatch(1);
    ASSERT_NE(batch, 0u);
    ASSERT_TRUE(eng_a->submitTransfer(batch, {staged}).ok());
    TransferStatus status{};
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(15);
    do {
        ASSERT_TRUE(eng_a->progressBatch(batch, status).ok());
        if (status.s != PENDING) break;
        std::this_thread::yield();
    } while (std::chrono::steady_clock::now() < deadline);
    ASSERT_EQ(status.s, COMPLETED);
    EXPECT_TRUE(eng_a->freeBatch(batch).ok());
    if (supports_prepare) {
        EXPECT_GE(TransferEngineImplTestPeer::preparedHostCount(*eng_a), 1u);
    } else {
        EXPECT_EQ(TransferEngineImplTestPeer::preparedHostCount(*eng_a), 0u);
    }
    EXPECT_TRUE(eng_a->unregisterLocalMemory(dev_a, kLength).ok());
    EXPECT_TRUE(eng_a->freeLocalMemory(dev_a).ok());
    EXPECT_TRUE(eng_b->unregisterLocalMemory(host_b, kLength).ok());
    EXPECT_TRUE(eng_b->freeLocalMemory(host_b).ok());
    eng_a.reset();
    eng_b.reset();

    // 2. Opt-in (`transports/xpu/host_register=true`): caller DRAM buffers are
    // prepared on registration for direct local XPU<->DRAM KV offload,
    // non-identical overlapping sub-ranges fall back cleanly without breaking
    // the outer import, and balanced unregistration releases DMA tracking.
    auto opt_in = std::make_unique<TransferEngineImpl>(make_staged_cfg(true));
    ASSERT_TRUE(opt_in->available());
    void* pinned_dram = nullptr;
    ASSERT_TRUE(
        opt_in->allocateLocalMemory(&pinned_dram, kLength, host_opts).ok());
    ASSERT_TRUE(
        opt_in->registerLocalMemory({pinned_dram}, {kLength}, host_opts).ok());
    EXPECT_EQ(TransferEngineImplTestPeer::hasPreparedHost(*opt_in, pinned_dram,
                                                          kLength),
              supports_prepare);

    ASSERT_TRUE(
        opt_in->registerLocalMemory({pinned_dram}, {kLength / 2}, host_opts)
            .ok());
    EXPECT_FALSE(TransferEngineImplTestPeer::hasPreparedHost(
        *opt_in, pinned_dram, kLength / 2));
    EXPECT_EQ(TransferEngineImplTestPeer::hasPreparedHost(*opt_in, pinned_dram,
                                                          kLength),
              supports_prepare);
    EXPECT_TRUE(opt_in->unregisterLocalMemory(pinned_dram, kLength / 2).ok());
    EXPECT_EQ(TransferEngineImplTestPeer::hasPreparedHost(*opt_in, pinned_dram,
                                                          kLength),
              supports_prepare);

    if (supports_prepare) {
        EXPECT_TRUE(opt_in->freeLocalMemory(pinned_dram).IsInvalidArgument());
    }
    EXPECT_TRUE(opt_in->unregisterLocalMemory(pinned_dram, kLength).ok());
    EXPECT_FALSE(TransferEngineImplTestPeer::hasPreparedHost(
        *opt_in, pinned_dram, kLength));
    EXPECT_TRUE(opt_in->freeLocalMemory(pinned_dram).ok());
}

}  // namespace
}  // namespace tent
}  // namespace mooncake
