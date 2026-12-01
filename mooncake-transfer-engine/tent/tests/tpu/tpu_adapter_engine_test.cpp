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

// Two engines over loopback TCP on the real TPU adapter and the mock provider.
// Buffers are registered as mooncake.tpu does: provider handle -> adapter fake
// address -> registerLocalMemory(fake address).

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstring>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <tuple>
#include <utility>
#include <vector>

#include "mock_tpu_env.h"
#include "tent/common/config.h"
#include "tent/runtime/platform.h"
#include "tent/runtime/proxy_manager.h"
#include "tent/runtime/transfer_engine_impl.h"

#ifndef TPU_PJRT_ADAPTER_LIB
#error "TPU_PJRT_ADAPTER_LIB must be defined by the build"
#endif
#ifndef MOCK_TPU_BUFFER_PROVIDER_LIB
#error "MOCK_TPU_BUFFER_PROVIDER_LIB must be defined by the build"
#endif

namespace mooncake {
class TransferEngineImplTestPeer {
   public:
    static tent::SelectionResult route(tent::TransferEngineImpl& engine,
                                       const tent::Request& request) {
        return engine.resolveTransport(request, 0);
    }
    static void smallStagePool(tent::TransferEngineImpl& engine) {
        engine.staging_proxy_ =
            std::make_unique<tent::ProxyManager>(&engine, 1UL << 20, 4);
    }
    static tent::Status stopStaging(tent::TransferEngineImpl& engine) {
        if (!engine.staging_proxy_) return tent::Status::OK();
        return engine.staging_proxy_->deconstruct();
    }
    static tent::Status freeStageBuffers(tent::TransferEngineImpl& engine,
                                         const std::string& location) {
        if (!engine.staging_proxy_) {
            return tent::Status::InvalidArgument("No staging proxy" LOC_MARK);
        }
        return engine.staging_proxy_->freeStageBuffers(location);
    }
    static void resetStagingProxy(tent::TransferEngineImpl& engine) {
        engine.staging_proxy_.reset();
    }
    static size_t allocatedMemoryCount(tent::TransferEngineImpl& engine) {
        std::lock_guard<std::mutex> lock(engine.mutex_);
        return engine.allocated_memory_.size();
    }
    static size_t deferredStageBufferCount(tent::TransferEngineImpl& engine) {
        std::lock_guard<std::recursive_mutex> lock(engine.progress_mutex_);
        return engine.deferred_stage_teardown_.stage_buffers.size();
    }
    static std::vector<tent::BufferDesc> localBuffers(
        tent::TransferEngineImpl& engine) {
        auto desc = engine.metadata_->segmentManager().getLocal();
        return std::get<tent::MemorySegmentDesc>(desc->detail).buffers;
    }
    static tent::Status uninstallTpuTransport(
        tent::TransferEngineImpl& engine) {
        if (!engine.transport_list_[tent::TPU]) {
            return tent::Status::InvalidArgument("No TPU transport" LOC_MARK);
        }
        return engine.transport_list_[tent::TPU]->uninstall();
    }
    static std::pair<size_t, size_t> stagingWorkersAndChunks(
        tent::TransferEngineImpl& engine) {
        return {engine.staging_proxy_->worker_count_,
                engine.staging_proxy_->chunk_count_};
    }
    static void setReserveWaitTimeout(tent::TransferEngineImpl& engine,
                                      std::chrono::milliseconds timeout) {
        engine.staging_proxy_->reserve_wait_timeout_ms_.store(
            timeout.count(), std::memory_order_release);
    }
    static bool hasActiveStagingWorker(tent::TransferEngineImpl& engine) {
        auto& proxy = *engine.staging_proxy_;
        size_t total_pending = 0;
        for (size_t i = 0; i < proxy.worker_count_; ++i) {
            std::lock_guard<std::mutex> lk(proxy.shards_[i].mu);
            if (!proxy.shards_[i].queue.empty()) return false;
            total_pending +=
                proxy.shards_[i].pending.load(std::memory_order_acquire);
        }
        return total_pending > 0;
    }
    static uint64_t stagingSubmitCount(tent::TransferEngineImpl& engine) {
        return engine.staging_proxy_->submitted_count_.load(
            std::memory_order_acquire);
    }
    static bool batchSuppressesFailover(tent::TransferEngineImpl& engine,
                                        tent::BatchID batch_id) {
        return engine.batchSuppressesFailover(batch_id);
    }
    static tent::Status sweep(tent::TransferEngineImpl& engine) {
        return engine.lazyFreeBatch();
    }
    static std::string bufferLocation(tent::TransferEngineImpl& engine,
                                      void* address) {
        auto desc = engine.metadata_->segmentManager().getLocal();
        auto* buffer = desc->findBuffer(reinterpret_cast<uint64_t>(address), 1);
        return buffer ? buffer->location : "";
    }
};

namespace tent {
namespace {

using Params = std::tuple<bool, bool>;  // legacy selection, runtime queue
constexpr size_t kChunk = 1UL << 20;    // smallStagePool() slot size
// Longer than the whole four-slot staging pool, and not chunk aligned.
constexpr size_t kLength = 4 * kChunk + 4096 + 3;
constexpr uint8_t kGuard = 0xEE;
// tpu-sync only accepts device offsets that are multiples of 32 bytes.
constexpr size_t kTpuSyncAlignment = 32;

std::vector<uint8_t> pattern(size_t size, int seed) {
    std::vector<uint8_t> result(size);
    for (size_t i = 0; i < size; ++i) result[i] = (i * 13 + seed) % 251;
    return result;
}

// The address the engine sees, and where its bytes live (mock storage for TPU).
struct Side {
    void* addr = nullptr;
    uint8_t* bytes = nullptr;
    size_t size = 0;
};

class TpuAdapterEngineTest : public ::testing::TestWithParam<Params> {
   protected:
    static void SetUpTestSuite() {
        auto& env = MockTpuEnv::instance();
        if (!env.load(TPU_PJRT_ADAPTER_LIB, MOCK_TPU_BUFFER_PROVIDER_LIB,
                      &load_error_)) {
            return;
        }
        // Devices 0..3 must be known before the first engine is created.
        anchors_[0] = env.create(4096, /*device=*/0);
        anchors_[1] = env.create(4096, /*device=*/3);
        if (!anchors_[0] || !anchors_[1]) load_error_ = "anchor registration";
    }

    static void TearDownTestSuite() {
        for (auto& anchor : anchors_)
            if (anchor) MockTpuEnv::instance().unregister(anchor);
    }

    std::shared_ptr<Config> config() {
        auto c = std::make_shared<Config>();
        c->set("metadata_type", "p2p");
        c->set("metadata_servers", "");
        c->set("rpc_server_hostname", "127.0.0.1");
        c->set("rpc_server_port", "0");
        c->set("log_level", "warning");
        c->set("transports/tcp/enable", true);
        c->set("transports/tcp/max_retry_count", 0);
        c->set("transports/hp_tcp/enable", false);
        c->set("transports/rdma/enable", false);
        c->set("transports/shm/enable", false);
        c->set("transports/io_uring/enable", false);
        c->set("transports/mpcomm/enable", false);
        c->set("transports/tpu/enable", true);
        c->set("use_legacy_transport_selection", std::get<0>(GetParam()));
        c->set("enable_runtime_queue", std::get<1>(GetParam()));
        c->set("max_failover_attempts", 1);
        return c;
    }

    void SetUp() override {
        ASSERT_TRUE(load_error_.empty()) << load_error_;
        ASSERT_EQ(Platform::getLoader(config()).type(), "tpu");
        live_before_ = env().liveCount();
        a_ = std::make_unique<TransferEngineImpl>(config());
        b_ = std::make_unique<TransferEngineImpl>(config());
        ASSERT_TRUE(a_->available());
        ASSERT_TRUE(b_->available());
        TransferEngineImplTestPeer::smallStagePool(*a_);
        TransferEngineImplTestPeer::smallStagePool(*b_);
        ASSERT_TRUE(a_->openSegment(peer_, b_->getSegmentName()).ok());
        ASSERT_NE(peer_, LOCAL_SEGMENT_ID);
    }

    void TearDown() override {
        env().setFailCopies(false);
        env().setDeviceAlignment(0);
        env().setFailDmaMap(false);
        env().setFailDmaUnmapCount(0);
        // Stop staging while transports and registrations are still alive.
        for (auto* engine : {a_.get(), b_.get()}) {
            if (!engine) continue;
            EXPECT_TRUE(TransferEngineImplTestPeer::stopStaging(*engine).ok());
            EXPECT_EQ(engine->aliveBatchCountForTest(), 0u);
        }
        for (auto [engine, address] : registrations_)
            EXPECT_TRUE(engine->unregisterLocalMemory(address).ok());
        for (auto [engine, address] : allocations_)
            EXPECT_TRUE(engine->freeLocalMemory(address).ok());
        for (auto& buffer : tpu_buffers_) EXPECT_TRUE(env().unregister(buffer));
        a_.reset();
        b_.reset();
        if (live_before_ >= 0) {
            EXPECT_EQ(env().liveCount(), live_before_);
        }
    }

    static MockTpuEnv& env() { return MockTpuEnv::instance(); }

    // A mock TPU buffer, registered with the adapter and then with `engine`.
    Side tpu(TransferEngineImpl& engine, size_t size, int device = 0) {
        MockTpuBuffer buffer = env().create(size, device);
        EXPECT_TRUE(buffer) << "adapter registration failed";
        if (!buffer) return {};
        tpu_buffers_.push_back(buffer);
        EXPECT_EQ(buffer.size, size);
        EXPECT_EQ(buffer.device, device);
        MemoryOptions opts;  // Location left to TENT, as mooncake.tpu does.
        EXPECT_TRUE(
            engine.registerLocalMemory({buffer.addr()}, {size}, opts).ok());
        registrations_.push_back({&engine, buffer.addr()});
        return {buffer.addr(), buffer.data, size};
    }

    Side host(TransferEngineImpl& engine, size_t size) {
        void* address = nullptr;
        MemoryOptions opts;
        opts.location = "cpu:0";
        EXPECT_TRUE(engine.allocateLocalMemory(&address, size, opts).ok());
        if (!address) return {};
        allocations_.push_back({&engine, address});
        EXPECT_TRUE(engine.registerLocalMemory({address}, {size}, opts).ok());
        registrations_.push_back({&engine, address});
        return {address, static_cast<uint8_t*>(address), size};
    }

    Request requestTo(SegmentID target_id, Request::OpCode opcode,
                      const Side& local, size_t local_off, const Side& peer,
                      size_t peer_off, size_t length) {
        Request r{};
        r.opcode = opcode;
        r.source = static_cast<uint8_t*>(local.addr) + local_off;
        r.target_id = target_id;
        r.target_offset = reinterpret_cast<uint64_t>(peer.addr) + peer_off;
        r.length = length;
        return r;
    }

    Request request(Request::OpCode opcode, const Side& local, size_t local_off,
                    const Side& peer, size_t peer_off, size_t length) {
        return requestTo(peer_, opcode, local, local_off, peer, peer_off,
                         length);
    }

    TransferStatus runOn(TransferEngineImpl& engine,
                         const std::vector<Request>& requests) {
        TransferStatus status{};
        auto batch = engine.allocateBatch(requests.size());
        EXPECT_NE(batch, 0u);
        if (!batch) return status;
        auto submitted = engine.submitTransfer(batch, requests);
        EXPECT_TRUE(submitted.ok()) << submitted.ToString();
        auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(15);
        while (submitted.ok()) {
            auto s = engine.progressBatch(batch, status);
            EXPECT_TRUE(s.ok()) << s.ToString();
            if (!s.ok() || status.s != PENDING ||
                std::chrono::steady_clock::now() > deadline)
                break;
            std::this_thread::yield();
        }
        EXPECT_TRUE(engine.freeBatch(batch).ok());
        return status;
    }

    TransferStatus run(const std::vector<Request>& requests) {
        return runOn(*a_, requests);
    }

    // Copies one range and checks that no other destination byte changed.
    void transfer(Request::OpCode opcode, const Side& local, size_t local_off,
                  const Side& peer, size_t peer_off, size_t length,
                  TransferStatusEnum expected = COMPLETED) {
        ASSERT_NE(local.addr, nullptr);
        ASSERT_NE(peer.addr, nullptr);
        const bool write = opcode == Request::WRITE;
        const Side& src = write ? local : peer;
        const Side& dst = write ? peer : local;
        const size_t src_off = write ? local_off : peer_off;
        const size_t dst_off = write ? peer_off : local_off;
        auto data = pattern(length, ++seed_);
        std::memcpy(src.bytes + src_off, data.data(), length);
        std::memset(dst.bytes, kGuard, dst.size);

        auto status =
            run({request(opcode, local, local_off, peer, peer_off, length)});
        ASSERT_EQ(status.s, expected);
        if (expected != COMPLETED) {
            EXPECT_EQ(status.transferred_bytes, 0u);
            for (size_t i = 0; i < dst.size; ++i)
                ASSERT_EQ(dst.bytes[i], kGuard) << "byte " << i;
            return;
        }
        EXPECT_EQ(status.transferred_bytes, length);
        EXPECT_EQ(0, std::memcmp(dst.bytes + dst_off, data.data(), length));
        for (size_t i = 0; i < dst_off; ++i)
            ASSERT_EQ(dst.bytes[i], kGuard) << "byte " << i;
        for (size_t i = dst_off + length; i < dst.size; ++i)
            ASSERT_EQ(dst.bytes[i], kGuard) << "byte " << i;
    }

    void roundTrip(const Side& local, const Side& peer, size_t length,
                   size_t local_off = 0, size_t peer_off = 0) {
        for (auto op : {Request::WRITE, Request::READ}) {
            SCOPED_TRACE(op == Request::WRITE ? "WRITE" : "READ");
            ASSERT_NO_FATAL_FAILURE(
                transfer(op, local, local_off, peer, peer_off, length));
        }
    }

    // Every batch is freed and every staging slot can be pinned again.
    void expectIdle() {
        auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(5);
        bool idle = false;
        do {
            idle = true;
            for (auto* engine : {a_.get(), b_.get()}) {
                auto location =
                    engine->getLocalTopology()->findNearMem("tpu:0");
                std::vector<uint64_t> pins;
                for (int i = 0; i < 4; ++i) {
                    auto pin = engine->lockStageBuffer(location);
                    if (pin) pins.push_back(pin);
                }
                idle &= pins.size() == 4;
                for (auto pin : pins)
                    EXPECT_TRUE(engine->unlockStageBuffer(pin).ok());
                EXPECT_TRUE(TransferEngineImplTestPeer::sweep(*engine).ok());
                idle &= engine->aliveBatchCountForTest() == 0;
            }
            if (!idle)
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
        } while (!idle && std::chrono::steady_clock::now() < deadline);
        EXPECT_TRUE(idle) << "batches and staging slots did not drain";
    }

    // A refused device offset fails without touching the destination: rounding
    // it would copy bytes outside the range. The buffers then copy normally.
    void expectRejected(Request::OpCode opcode, const Side& local,
                        size_t local_off, const Side& peer, size_t peer_off) {
        SCOPED_TRACE(opcode == Request::WRITE ? "WRITE" : "READ");
        constexpr size_t length = 2 * kChunk + 5;  // Several staging chunks.
        const int rejected = env().rejectedCount();
        ASSERT_NO_FATAL_FAILURE(
            transfer(opcode, local, local_off, peer, peer_off, length, FAILED));
        EXPECT_GT(env().rejectedCount(), rejected);
        ASSERT_NO_FATAL_FAILURE(transfer(opcode, local, 0, peer, 0, length));
        expectIdle();
    }

    static inline std::string load_error_;
    static inline MockTpuBuffer anchors_[2];

    std::unique_ptr<TransferEngineImpl> a_, b_;
    SegmentID peer_ = LOCAL_SEGMENT_ID;
    int live_before_ = -1;
    int seed_ = 0;
    std::vector<MockTpuBuffer> tpu_buffers_;
    std::vector<std::pair<TransferEngineImpl*, void*>> registrations_;
    std::vector<std::pair<TransferEngineImpl*, void*>> allocations_;
};

TEST_P(TpuAdapterEngineTest, RegisteredFakeAddressesResolveToTpuLocations) {
    Side device3 = tpu(*a_, kLength, /*device=*/3);
    Side cpu = host(*a_, kLength);
    ASSERT_NE(device3.addr, nullptr);
    ASSERT_NE(cpu.addr, nullptr);
    auto& platform = Platform::getLoader();

    auto* interior = static_cast<uint8_t*>(device3.addr) + kChunk + 5;
    auto ranges = platform.getLocation(interior, 64, /*skip_prefault=*/true);
    ASSERT_EQ(ranges.size(), 1u);
    EXPECT_EQ(ranges[0].location, "tpu:3");
    EXPECT_EQ(platform.getMemoryType(interior), MTYPE_TPU);
    EXPECT_EQ(platform.getMemoryType(static_cast<uint8_t*>(device3.addr) +
                                     kLength - 1),
              MTYPE_TPU);
    EXPECT_NE(platform.getMemoryType(cpu.addr), MTYPE_TPU);

    EXPECT_EQ(TransferEngineImplTestPeer::bufferLocation(*a_, device3.addr),
              "tpu:3");
    EXPECT_EQ(TransferEngineImplTestPeer::bufferLocation(*a_, cpu.addr)
                  .rfind("cpu", 0),
              0u);

    // HBM is not NIC-addressable: TCP carries the transfer via host staging.
    Side peer = tpu(*b_, kLength);
    auto route = TransferEngineImplTestPeer::route(
        *a_, request(Request::WRITE, device3, 0, peer, 0, kLength));
    EXPECT_EQ(route.transport, TCP);
}

TEST_P(TpuAdapterEngineTest, StagesOneTpuSideWriteAndRead) {
    {
        SCOPED_TRACE("local TPU, peer host");
        roundTrip(tpu(*a_, kLength), host(*b_, kLength), kLength);
    }
    {
        SCOPED_TRACE("local host, peer TPU");
        roundTrip(host(*a_, kLength), tpu(*b_, kLength), kLength);
    }
}

// The adapter accepts any offset; the TpuSync* tests cover tpu-sync's rule.
TEST_P(TpuAdapterEngineTest, PermissiveProviderCopiesUnalignedInteriorRanges) {
    constexpr size_t kSize = kLength + 8192;
    Side local = tpu(*a_, kSize);
    Side peer = tpu(*b_, kSize);
    for (size_t length : {size_t(1), size_t(65539), 2 * kChunk + 5}) {
        SCOPED_TRACE(::testing::Message() << "length=" << length);
        roundTrip(local, peer, length, /*local_off=*/17, /*peer_off=*/4093);
    }
}

// Multi-chunk ranges stay aligned, since chunks start a chunk size apart.
TEST_P(TpuAdapterEngineTest, TpuSyncAlignedRangesCopyExactly) {
    env().setDeviceAlignment(kTpuSyncAlignment);
    const int rejected = env().rejectedCount();
    constexpr size_t kSize = kLength + 8192;
    Side local = tpu(*a_, kSize);
    Side peer = tpu(*b_, kSize);
    Side cpu = host(*a_, kSize);
    for (size_t length :
         {size_t(1), size_t(33), size_t(65539), 2 * kChunk + 5, kLength}) {
        SCOPED_TRACE(::testing::Message() << "length=" << length);
        roundTrip(local, peer, length, /*local_off=*/4096 + 32,
                  /*peer_off=*/96);
        // Only device offsets are constrained; a host side may start anywhere.
        roundTrip(cpu, peer, length, /*local_off=*/17, /*peer_off=*/96);
    }
    EXPECT_EQ(env().rejectedCount(), rejected);
}

// The source is local for WRITE and remote (delegated stage) for READ.
TEST_P(TpuAdapterEngineTest, TpuSyncMisalignedSourceOffsetFails) {
    env().setDeviceAlignment(kTpuSyncAlignment);
    Side local = tpu(*a_, kLength);
    Side peer = tpu(*b_, kLength);
    expectRejected(Request::WRITE, local, /*local_off=*/17, peer, 0);
    expectRejected(Request::READ, local, 0, peer, /*peer_off=*/17);
}

TEST_P(TpuAdapterEngineTest, TpuSyncMisalignedDestinationOffsetFails) {
    env().setDeviceAlignment(kTpuSyncAlignment);
    Side local = tpu(*a_, kLength);
    Side peer = tpu(*b_, kLength);
    expectRejected(Request::WRITE, local, 0, peer, /*peer_off=*/17);
    expectRejected(Request::READ, local, /*local_off=*/17, peer, 0);
}

TEST_P(TpuAdapterEngineTest, BatchOfRequestsAcrossManyBuffers) {
    constexpr int kBuffers = 4;
    constexpr int kPerBuffer = 4;
    // Odd slice offsets: this relies on the permissive provider.
    constexpr size_t kSlice = 200 * 1024 + 7;
    constexpr size_t kSize = kPerBuffer * (kSlice + 64);
    std::vector<Side> local, peer;
    for (int i = 0; i < kBuffers; ++i) {
        local.push_back(tpu(*a_, kSize, i % 2 ? 3 : 0));
        peer.push_back(tpu(*b_, kSize, i % 2 ? 0 : 3));
    }
    for (auto op : {Request::WRITE, Request::READ}) {
        SCOPED_TRACE(op == Request::WRITE ? "WRITE" : "READ");
        auto& src = op == Request::WRITE ? local : peer;
        auto& dst = op == Request::WRITE ? peer : local;
        std::vector<Request> requests;
        std::vector<std::vector<uint8_t>> expected;
        for (int i = 0; i < kBuffers; ++i) {
            std::memset(dst[i].bytes, kGuard, kSize);
            for (int j = 0; j < kPerBuffer; ++j) {
                const size_t off = j * (kSlice + 64);
                expected.push_back(pattern(kSlice, ++seed_));
                std::memcpy(src[i].bytes + off, expected.back().data(), kSlice);
                requests.push_back(
                    request(op, local[i], off, peer[i], off, kSlice));
            }
        }
        auto status = run(requests);
        ASSERT_EQ(status.s, COMPLETED);
        EXPECT_EQ(status.transferred_bytes, requests.size() * kSlice);
        for (int i = 0; i < kBuffers; ++i) {
            for (int j = 0; j < kPerBuffer; ++j) {
                const size_t off = j * (kSlice + 64);
                EXPECT_EQ(
                    0, std::memcmp(dst[i].bytes + off,
                                   expected[i * kPerBuffer + j].data(), kSlice))
                    << "buffer " << i << " slice " << j;
                EXPECT_EQ(dst[i].bytes[off + kSlice], kGuard);
            }
        }
    }
}

// Each request needs every pool slot; concurrent ones wait instead of failing.
TEST_P(TpuAdapterEngineTest, BatchLargerThanTheStagePoolWaitsForBuffers) {
    constexpr int kRequests = 3;
    std::vector<Side> local, peer;
    for (int i = 0; i < kRequests; ++i) {
        local.push_back(tpu(*a_, kLength));
        peer.push_back(tpu(*b_, kLength));
    }
    for (auto op : {Request::WRITE, Request::READ}) {
        SCOPED_TRACE(op == Request::WRITE ? "WRITE" : "READ");
        auto& src = op == Request::WRITE ? local : peer;
        auto& dst = op == Request::WRITE ? peer : local;
        std::vector<Request> requests;
        std::vector<std::vector<uint8_t>> expected;
        for (int i = 0; i < kRequests; ++i) {
            expected.push_back(pattern(kLength, ++seed_));
            std::memcpy(src[i].bytes, expected.back().data(), kLength);
            std::memset(dst[i].bytes, kGuard, kLength);
            requests.push_back(request(op, local[i], 0, peer[i], 0, kLength));
        }
        auto status = run(requests);
        ASSERT_EQ(status.s, COMPLETED);
        EXPECT_EQ(status.transferred_bytes, kRequests * kLength);
        for (int i = 0; i < kRequests; ++i) {
            EXPECT_EQ(0, std::memcmp(dst[i].bytes, expected[i].data(), kLength))
                << "request " << i;
        }
    }
    expectIdle();
}

// Symmetric engines concurrently reserving the whole 4-slot pool on both sides
// must back off with jitter and finish without deadlock or livelock.
TEST_P(TpuAdapterEngineTest, BidirectionalConcurrentStagingAvoidsDeadlock) {
    SegmentID a_id = LOCAL_SEGMENT_ID;
    ASSERT_TRUE(b_->openSegment(a_id, a_->getSegmentName()).ok());
    ASSERT_NE(a_id, LOCAL_SEGMENT_ID);
    constexpr int kRequests = 3;
    std::vector<Side> a_to_b_local, a_to_b_peer, b_to_a_local, b_to_a_peer;
    for (int i = 0; i < kRequests; ++i) {
        a_to_b_local.push_back(tpu(*a_, kLength));
        a_to_b_peer.push_back(tpu(*b_, kLength));
        b_to_a_local.push_back(tpu(*b_, kLength));
        b_to_a_peer.push_back(tpu(*a_, kLength));
    }
    for (auto op : {Request::WRITE, Request::READ}) {
        SCOPED_TRACE(op == Request::WRITE ? "WRITE" : "READ");
        auto& a_src = op == Request::WRITE ? a_to_b_local : a_to_b_peer;
        auto& a_dst = op == Request::WRITE ? a_to_b_peer : a_to_b_local;
        auto& b_src = op == Request::WRITE ? b_to_a_local : b_to_a_peer;
        auto& b_dst = op == Request::WRITE ? b_to_a_peer : b_to_a_local;
        std::vector<Request> reqs_a_to_b, reqs_b_to_a;
        std::vector<std::vector<uint8_t>> exp_a_to_b, exp_b_to_a;
        for (int i = 0; i < kRequests; ++i) {
            exp_a_to_b.push_back(pattern(kLength, ++seed_));
            std::memcpy(a_src[i].bytes, exp_a_to_b.back().data(), kLength);
            std::memset(a_dst[i].bytes, kGuard, kLength);
            reqs_a_to_b.push_back(requestTo(peer_, op, a_to_b_local[i], 0,
                                            a_to_b_peer[i], 0, kLength));

            exp_b_to_a.push_back(pattern(kLength, ++seed_));
            std::memcpy(b_src[i].bytes, exp_b_to_a.back().data(), kLength);
            std::memset(b_dst[i].bytes, kGuard, kLength);
            reqs_b_to_a.push_back(requestTo(a_id, op, b_to_a_local[i], 0,
                                            b_to_a_peer[i], 0, kLength));
        }
        std::atomic<bool> go{false};
        TransferStatus status_a_to_b{}, status_b_to_a{};
        std::thread t_a_to_b([&] {
            while (!go.load(std::memory_order_acquire))
                std::this_thread::yield();
            status_a_to_b = runOn(*a_, reqs_a_to_b);
        });
        std::thread t_b_to_a([&] {
            while (!go.load(std::memory_order_acquire))
                std::this_thread::yield();
            status_b_to_a = runOn(*b_, reqs_b_to_a);
        });
        go.store(true, std::memory_order_release);
        t_a_to_b.join();
        t_b_to_a.join();
        ASSERT_EQ(status_a_to_b.s, COMPLETED);
        ASSERT_EQ(status_b_to_a.s, COMPLETED);
        EXPECT_EQ(status_a_to_b.transferred_bytes, kRequests * kLength);
        EXPECT_EQ(status_b_to_a.transferred_bytes, kRequests * kLength);
        for (int i = 0; i < kRequests; ++i) {
            EXPECT_EQ(
                0, std::memcmp(a_dst[i].bytes, exp_a_to_b[i].data(), kLength))
                << "A->B request " << i;
            EXPECT_EQ(
                0, std::memcmp(b_dst[i].bytes, exp_b_to_a[i].data(), kLength))
                << "B->A request " << i;
        }
    }
    expectIdle();
}

// Stopping staging while a worker waits for peer stage buffers must abort
// promptly without waiting for the 30 s reservation deadline.
TEST_P(TpuAdapterEngineTest, ShutdownInterruptsWaitingStageReservation) {
    auto location = b_->getLocalTopology()->findNearMem("tpu:0");
    std::vector<uint64_t> pins;
    for (int i = 0; i < 4; ++i) {
        uint64_t pin = b_->lockStageBuffer(location);
        ASSERT_NE(pin, 0u);
        pins.push_back(pin);
    }
    Side local = tpu(*a_, kLength);
    Side peer = tpu(*b_, kLength);
    std::memset(peer.bytes, kGuard, kLength);

    auto batch = a_->allocateBatch(1);
    ASSERT_NE(batch, 0u);
    auto req = request(Request::WRITE, local, 0, peer, 0, kLength);
    ASSERT_TRUE(a_->submitTransfer(batch, {req}).ok());
    const auto wait_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    bool worker_active = false;
    while (std::chrono::steady_clock::now() < wait_deadline) {
        if (TransferEngineImplTestPeer::hasActiveStagingWorker(*a_)) {
            worker_active = true;
            break;
        }
        std::this_thread::yield();
    }
    ASSERT_TRUE(worker_active);

    const auto start = std::chrono::steady_clock::now();
    EXPECT_TRUE(TransferEngineImplTestPeer::stopStaging(*a_).ok());
    const auto elapsed = std::chrono::steady_clock::now() - start;
    EXPECT_LT(elapsed, std::chrono::seconds(2));

    TransferStatus status{};
    ASSERT_TRUE(a_->progressBatch(batch, status).ok());
    EXPECT_EQ(status.s, FAILED);
    EXPECT_TRUE(a_->freeBatch(batch).ok());
    EXPECT_TRUE(TransferEngineImplTestPeer::sweep(*a_).ok());
    for (size_t i = 0; i < kLength; ++i)
        ASSERT_EQ(peer.bytes[i], kGuard) << "byte " << i;
    for (auto pin : pins) EXPECT_TRUE(b_->unlockStageBuffer(pin).ok());
}

// Expiring the stage-buffer reservation wait must fail once rather than
// triggering a failover restage that stalls for a second full wait window.
TEST_P(TpuAdapterEngineTest, StageBufferReservationTimeoutSuppressesRestage) {
    TransferEngineImplTestPeer::setReserveWaitTimeout(
        *a_, std::chrono::milliseconds(50));
    auto location = b_->getLocalTopology()->findNearMem("tpu:0");
    std::vector<uint64_t> pins;
    for (int i = 0; i < 4; ++i) {
        uint64_t pin = b_->lockStageBuffer(location);
        ASSERT_NE(pin, 0u);
        pins.push_back(pin);
    }
    Side local = tpu(*a_, kLength);
    Side peer = tpu(*b_, kLength);
    std::memset(peer.bytes, kGuard, kLength);

    auto batch = a_->allocateBatch(1);
    ASSERT_NE(batch, 0u);
    const uint64_t submits_before =
        TransferEngineImplTestPeer::stagingSubmitCount(*a_);
    auto req = request(Request::WRITE, local, 0, peer, 0, kLength);
    ASSERT_TRUE(a_->submitTransfer(batch, {req}).ok());

    TransferStatus status{};
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(10);
    do {
        ASSERT_TRUE(a_->progressBatch(batch, status).ok());
        if (status.s != PENDING) break;
        std::this_thread::yield();
    } while (std::chrono::steady_clock::now() < deadline);

    EXPECT_EQ(status.s, FAILED);
    EXPECT_EQ(
        TransferEngineImplTestPeer::stagingSubmitCount(*a_) - submits_before,
        1u);
    EXPECT_TRUE(
        TransferEngineImplTestPeer::batchSuppressesFailover(*a_, batch));

    EXPECT_TRUE(a_->freeBatch(batch).ok());
    EXPECT_TRUE(TransferEngineImplTestPeer::sweep(*a_).ok());
    for (size_t i = 0; i < kLength; ++i)
        ASSERT_EQ(peer.bytes[i], kGuard) << "byte " << i;
    for (auto pin : pins) EXPECT_TRUE(b_->unlockStageBuffer(pin).ok());
    expectIdle();
}

TEST_P(TpuAdapterEngineTest, OnlyEnginesWithTpuTransportGetMoreStaging) {
    auto host_config = config();
    host_config->set("transports/tpu/enable", false);
    TransferEngineImpl tpu_engine(config()), host_engine(host_config);
    ASSERT_TRUE(tpu_engine.available());
    ASSERT_TRUE(host_engine.available());
    EXPECT_EQ(TransferEngineImplTestPeer::stagingWorkersAndChunks(tpu_engine),
              std::make_pair(size_t{32}, size_t{256}));
    EXPECT_EQ(TransferEngineImplTestPeer::stagingWorkersAndChunks(host_engine),
              std::make_pair(size_t{8}, size_t{64}));
}

TEST_P(TpuAdapterEngineTest, ProviderCopyFailureFailsThenRecovers) {
    Side local = tpu(*a_, kLength);
    Side peer = tpu(*b_, kLength);
    for (int cycle = 0; cycle < 3; ++cycle) {
        SCOPED_TRACE(::testing::Message() << "cycle " << cycle);
        for (auto op : {Request::WRITE, Request::READ}) {
            SCOPED_TRACE(op == Request::WRITE ? "WRITE" : "READ");
            env().setFailCopies(true);
            ASSERT_NO_FATAL_FAILURE(
                transfer(op, local, 0, peer, 0, kLength, FAILED));
            env().setFailCopies(false);
            ASSERT_NO_FATAL_FAILURE(transfer(op, local, 0, peer, 0, kLength));
        }
    }
    expectIdle();
}

TEST_P(TpuAdapterEngineTest, UnregisterReleasesProviderHandles) {
    MockTpuBuffer buffer = env().create(kLength, /*device=*/0);
    ASSERT_TRUE(buffer);
    EXPECT_EQ(env().liveCount(), live_before_ + 1);
    MemoryOptions opts;
    ASSERT_TRUE(a_->registerLocalMemory({buffer.addr()}, {kLength}, opts).ok());
    Side local{buffer.addr(), buffer.data, kLength};
    Side peer = tpu(*b_, kLength);
    ASSERT_NO_FATAL_FAILURE(roundTrip(local, peer, kLength));

    ASSERT_TRUE(a_->unregisterLocalMemory(buffer.addr()).ok());
    ASSERT_TRUE(env().unregister(buffer));
    EXPECT_EQ(env().liveCount(), live_before_ + 1);  // Only `peer` is left.
    EXPECT_NE(Platform::getLoader().getMemoryType(buffer.addr()), MTYPE_TPU);
    EXPECT_FALSE(env().unregister(buffer));

    roundTrip(tpu(*a_, kLength), peer, kLength);
}

TEST_P(TpuAdapterEngineTest, StagingPoolsAreDmaMappedWhileStaging) {
    const int mappings = env().dmaMappingCount();
    const int unmapped_copies = env().unmappedCopyCount();
    // User host memory (even when page aligned) must never be DMA-mapped.
    Side user_host = host(*a_, 4 * kChunk);
    ASSERT_NE(user_host.addr, nullptr);
    EXPECT_EQ(env().dmaMappingCount(), mappings);

    roundTrip(tpu(*a_, kLength), tpu(*b_, kLength), kLength);
    EXPECT_GT(env().dmaMappingCount(), mappings);
    EXPECT_EQ(env().unmappedCopyCount(), unmapped_copies);

    for (auto* engine : {a_.get(), b_.get()})
        ASSERT_TRUE(TransferEngineImplTestPeer::stopStaging(*engine).ok());
    EXPECT_EQ(env().dmaMappingCount(), mappings);
}

TEST_P(TpuAdapterEngineTest, StagesWhenDmaMappingFails) {
    env().setFailDmaMap(true);
    const int mappings = env().dmaMappingCount();
    const int unmapped_copies = env().unmappedCopyCount();
    roundTrip(tpu(*a_, kLength), tpu(*b_, kLength), kLength);
    EXPECT_EQ(env().dmaMappingCount(), mappings);
    EXPECT_GT(env().unmappedCopyCount(), unmapped_copies);
}

TEST_P(TpuAdapterEngineTest, DmaUnmapMatchesInternalBufferRange) {
    void* addr = nullptr;
    MemoryOptions alloc_opts;
    alloc_opts.location = "cpu:0";
    ASSERT_TRUE(a_->allocateLocalMemory(&addr, 2 * kChunk, alloc_opts).ok());
    allocations_.push_back({a_.get(), addr});

    const int before = env().dmaMappingCount();

    // Unaligned internal registration is skipped rather than failing.
    // allocateLocalMemory() fills alloc_opts.type with the allocator transport,
    // so build fresh options with UNSPEC to register across all transports.
    MemoryOptions internal_opts;
    internal_opts.location = "cpu:0";
    internal_opts.internal = true;
    ASSERT_TRUE(
        a_->registerLocalMemory({addr}, {kChunk + 3}, internal_opts).ok());
    EXPECT_EQ(env().dmaMappingCount(), before);
    ASSERT_TRUE(a_->unregisterLocalMemory(addr, kChunk + 3).ok());

    // Register a mapped internal range and a non-internal range at the same
    // base address; removing the latter must not unmap the live internal range.
    MemoryOptions user_opts;
    user_opts.location = "cpu:0";
    ASSERT_TRUE(
        a_->registerLocalMemory({addr}, {2 * kChunk}, internal_opts).ok());
    EXPECT_EQ(env().dmaMappingCount(), before + 1);
    ASSERT_TRUE(a_->registerLocalMemory({addr}, {kChunk}, user_opts).ok());
    EXPECT_EQ(env().dmaMappingCount(), before + 1);

    ASSERT_TRUE(a_->unregisterLocalMemory(addr, kChunk).ok());
    EXPECT_EQ(env().dmaMappingCount(), before + 1);

    ASSERT_TRUE(a_->unregisterLocalMemory(addr, 2 * kChunk).ok());
    EXPECT_EQ(env().dmaMappingCount(), before);
}

TEST_P(TpuAdapterEngineTest, FailedDmaUnmapRetainsInternalRegistrationRetry) {
    void* addr = nullptr;
    MemoryOptions alloc_opts;
    alloc_opts.location = "cpu:0";
    ASSERT_TRUE(a_->allocateLocalMemory(&addr, 2 * kChunk, alloc_opts).ok());
    allocations_.push_back({a_.get(), addr});

    const int before = env().dmaMappingCount();
    MemoryOptions internal_opts;
    internal_opts.location = "cpu:0";
    internal_opts.internal = true;
    ASSERT_TRUE(
        a_->registerLocalMemory({addr}, {2 * kChunk}, internal_opts).ok());
    ASSERT_EQ(env().dmaMappingCount(), before + 1);

    env().setFailDmaUnmapCount(1);
    EXPECT_FALSE(a_->unregisterLocalMemory(addr, 2 * kChunk).ok());
    EXPECT_EQ(env().dmaMappingCount(), before + 1);

    const auto buffers = TransferEngineImplTestPeer::localBuffers(*a_);
    auto it = std::find_if(
        buffers.begin(), buffers.end(), [addr](const BufferDesc& desc) {
            return desc.addr == reinterpret_cast<uint64_t>(addr) &&
                   desc.length == 2 * kChunk;
        });
    ASSERT_NE(it, buffers.end());
    EXPECT_TRUE(it->internal);
    EXPECT_NE(std::find(it->transports.begin(), it->transports.end(), TPU),
              it->transports.end());
    EXPECT_EQ(std::find(it->transports.begin(), it->transports.end(), TCP),
              it->transports.end());

    ASSERT_TRUE(a_->unregisterLocalMemory(addr, 2 * kChunk).ok());
    EXPECT_EQ(env().dmaMappingCount(), before);
    const auto after = TransferEngineImplTestPeer::localBuffers(*a_);
    EXPECT_EQ(std::find_if(after.begin(), after.end(),
                           [addr](const BufferDesc& desc) {
                               return desc.addr ==
                                          reinterpret_cast<uint64_t>(addr) &&
                                      desc.length == 2 * kChunk;
                           }),
              after.end());
}

TEST_P(TpuAdapterEngineTest, StopStagingRetriesFailedDmaUnmapAndRetainsMemory) {
    const int before = env().dmaMappingCount();
    const int unmapped_before = env().unmappedCopyCount();
    roundTrip(tpu(*a_, kLength), host(*b_, kLength), kLength);
    ASSERT_EQ(env().dmaMappingCount(), before + 1);
    EXPECT_EQ(env().unmappedCopyCount(), unmapped_before);

    const size_t allocs_with_stage =
        TransferEngineImplTestPeer::allocatedMemoryCount(*a_);
    const auto location = a_->getLocalTopology()->findNearMem("tpu:0");

    env().setFailDmaUnmapCount(1);
    EXPECT_FALSE(TransferEngineImplTestPeer::stopStaging(*a_).ok());
    EXPECT_EQ(env().dmaMappingCount(), before + 1);
    EXPECT_EQ(TransferEngineImplTestPeer::allocatedMemoryCount(*a_),
              allocs_with_stage);
    // Post-shutdown pins must be rejected rather than allocating a new pool.
    EXPECT_EQ(a_->lockStageBuffer(location), 0u);

    ASSERT_TRUE(TransferEngineImplTestPeer::stopStaging(*a_).ok());
    EXPECT_EQ(env().dmaMappingCount(), before);
    EXPECT_EQ(TransferEngineImplTestPeer::allocatedMemoryCount(*a_),
              allocs_with_stage - 1);
    EXPECT_TRUE(TransferEngineImplTestPeer::stopStaging(*a_).ok());
}

TEST_P(TpuAdapterEngineTest, FreeStageBuffersDetachesAndRetriesFailedDmaUnmap) {
    const int before = env().dmaMappingCount();
    const auto location = a_->getLocalTopology()->findNearMem("tpu:0");
    const uint64_t first_pin = a_->lockStageBuffer(location);
    ASSERT_NE(first_pin, 0u);
    ASSERT_TRUE(a_->unlockStageBuffer(first_pin).ok());
    ASSERT_EQ(env().dmaMappingCount(), before + 1);
    const size_t allocs_one =
        TransferEngineImplTestPeer::allocatedMemoryCount(*a_);

    env().setFailDmaUnmapCount(1);
    EXPECT_FALSE(
        TransferEngineImplTestPeer::freeStageBuffers(*a_, location).ok());
    EXPECT_EQ(env().dmaMappingCount(), before + 1);
    EXPECT_EQ(TransferEngineImplTestPeer::allocatedMemoryCount(*a_),
              allocs_one);

    // The half-unregistered arena was detached, so a new pin allocates a fresh
    // arena rather than handing out the retained one.
    const uint64_t second_pin = a_->lockStageBuffer(location);
    ASSERT_NE(second_pin, 0u);
    EXPECT_TRUE(second_pin < first_pin || second_pin >= first_pin + 4 * kChunk);
    EXPECT_EQ(env().dmaMappingCount(), before + 2);
    EXPECT_EQ(TransferEngineImplTestPeer::allocatedMemoryCount(*a_),
              allocs_one + 1);
    ASSERT_TRUE(a_->unlockStageBuffer(second_pin).ok());

    ASSERT_TRUE(
        TransferEngineImplTestPeer::freeStageBuffers(*a_, location).ok());
    EXPECT_EQ(env().dmaMappingCount(), before);
    EXPECT_EQ(TransferEngineImplTestPeer::allocatedMemoryCount(*a_),
              allocs_one - 1);
    EXPECT_TRUE(TransferEngineImplTestPeer::freeStageBuffers(*a_, location)
                    .IsInvalidArgument());
}

TEST_P(TpuAdapterEngineTest,
       ProxyDestructorDefersRetainedStageBufferUntilEngineTeardown) {
    const int before = env().dmaMappingCount();
    const auto location = a_->getLocalTopology()->findNearMem("tpu:0");
    const uint64_t pin = a_->lockStageBuffer(location);
    ASSERT_NE(pin, 0u);
    ASSERT_TRUE(a_->unlockStageBuffer(pin).ok());
    ASSERT_EQ(env().dmaMappingCount(), before + 1);
    const size_t allocs_one =
        TransferEngineImplTestPeer::allocatedMemoryCount(*a_);

    env().setFailDmaUnmapCount(1);
    TransferEngineImplTestPeer::resetStagingProxy(*a_);
    EXPECT_EQ(env().dmaMappingCount(), before + 1);
    EXPECT_EQ(TransferEngineImplTestPeer::allocatedMemoryCount(*a_),
              allocs_one);
    EXPECT_EQ(TransferEngineImplTestPeer::deferredStageBufferCount(*a_), 1u);

    // TransferEngineImpl teardown retries deregistration via
    // local_segment_tracker_ / TpuTransport::uninstall().
    a_.reset();
    EXPECT_EQ(env().dmaMappingCount(), before);
}

TEST_P(TpuAdapterEngineTest, TpuTransportUninstallRetriesFailedDmaUnmap) {
    void* addr = nullptr;
    MemoryOptions alloc_opts;
    alloc_opts.location = "cpu:0";
    ASSERT_TRUE(a_->allocateLocalMemory(&addr, 2 * kChunk, alloc_opts).ok());
    allocations_.push_back({a_.get(), addr});

    const int before = env().dmaMappingCount();
    MemoryOptions internal_opts;
    internal_opts.location = "cpu:0";
    internal_opts.internal = true;
    ASSERT_TRUE(
        a_->registerLocalMemory({addr}, {2 * kChunk}, internal_opts).ok());
    ASSERT_EQ(env().dmaMappingCount(), before + 1);

    env().setFailDmaUnmapCount(1);
    EXPECT_FALSE(TransferEngineImplTestPeer::uninstallTpuTransport(*a_).ok());
    EXPECT_EQ(env().dmaMappingCount(), before + 1);

    ASSERT_TRUE(TransferEngineImplTestPeer::uninstallTpuTransport(*a_).ok());
    EXPECT_EQ(env().dmaMappingCount(), before);

    ASSERT_TRUE(a_->unregisterLocalMemory(addr, 2 * kChunk).ok());
}

INSTANTIATE_TEST_SUITE_P(
    SelectionAndDispatchModes, TpuAdapterEngineTest,
    ::testing::Combine(::testing::Bool(), ::testing::Bool()),
    [](const ::testing::TestParamInfo<Params>& info) {
        return std::string(std::get<0>(info.param) ? "Legacy" : "Selector") +
               (std::get<1>(info.param) ? "RuntimeQueue" : "Direct");
    });

}  // namespace
}  // namespace tent
}  // namespace mooncake
