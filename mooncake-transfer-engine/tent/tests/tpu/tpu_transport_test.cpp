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

// Drives TpuTransport's staging hop against the mock PJRT adapter. No TPU
// hardware or PJRT runtime required.
//
// The cases here mirror the requests ProxyManager actually issues: a local
// stage whose `source` is `device_token + chunk_offset` and whose
// `target_offset` is the host staging buffer, and the delegated remote stage
// where the device side is `target_offset` instead.
//
// The mock's device tokens are poisoned (see mock_tpu_pjrt_adapter.cpp), so a
// staging copy that bypasses the adapter and memcpy()s straight from a token
// yields 0xDD rather than the buffer's data. That makes the data assertions
// below real detectors of the "device pointer misclassified as host memory"
// failure mode, instead of accidentally passing.

#include "tent/transport/tpu/tpu_transport.h"

#include <dlfcn.h>
#include <gtest/gtest.h>

#include <chrono>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "tent/common/config.h"
#ifdef USE_RDMA
#include "tent/transport/rdma/rdma_transport.h"
#endif

#ifndef MOCK_TPU_PJRT_LIB
#error "MOCK_TPU_PJRT_LIB must be defined by the build (path to mock adapter)"
#endif

namespace mooncake {
namespace tent {
#ifdef USE_RDMA
class RdmaContextTestPeer {
   public:
    static void enable(RdmaContext &ctx) {
        ctx.status_ = RdmaContext::DEVICE_ENABLED;
        ctx.verbs_.ibv_reg_dmabuf_mr = nullptr;
        ctx.verbs_.ibv_reg_mr_default = [](ibv_pd *, void *, size_t,
                                           int) -> ibv_mr * {
            ADD_FAILURE() << "TPU token reached ibv_reg_mr";
            return nullptr;
        };
    }
};

class RdmaTransportTestPeer {
   public:
    static RdmaContext &addContext(RdmaTransport &rdma) {
        auto ctx = std::make_shared<RdmaContext>(rdma);
        RdmaContextTestPeer::enable(*ctx);
        rdma.context_set_.push_back(ctx);
        return *ctx;
    }
};
#endif

namespace {

using RegisterFn = void *(*)(size_t, int);
using DeviceDataFn = void *(*)(const void *);
using PoisonFn = unsigned char (*)();
using ResetFn = void (*)();

constexpr size_t kChunk = 4ul << 20;  // ProxyManager's default chunk_size
constexpr size_t kBufSize = 3 * kChunk;

class TpuTransportTest : public ::testing::Test {
   protected:
    static void SetUpTestSuite() {
        ::setenv("MC_TPU_PJRT_LIB", MOCK_TPU_PJRT_LIB, /*overwrite=*/1);
    }

    void SetUp() override {
        mock_ = dlopen(MOCK_TPU_PJRT_LIB, RTLD_NOW | RTLD_GLOBAL);
        ASSERT_NE(mock_, nullptr) << dlerror();
        register_ = reinterpret_cast<RegisterFn>(
            dlsym(mock_, "mock_tpu_pjrt_register_device"));
        device_data_ = reinterpret_cast<DeviceDataFn>(
            dlsym(mock_, "mock_tpu_pjrt_device_data"));
        poison_ = reinterpret_cast<PoisonFn>(
            dlsym(mock_, "mock_tpu_pjrt_poison_byte"));
        reset_ = reinterpret_cast<ResetFn>(dlsym(mock_, "mock_tpu_pjrt_reset"));
        ASSERT_NE(register_, nullptr);
        ASSERT_NE(device_data_, nullptr);
        ASSERT_NE(poison_, nullptr);
        ASSERT_NE(reset_, nullptr);
        reset_();

        std::string segment = "local";
        ASSERT_TRUE(
            transport_.install(segment, nullptr, nullptr, nullptr).ok());
    }

    void TearDown() override {
        transport_.uninstall();
        if (reset_) reset_();
        if (mock_) dlclose(mock_);
    }

    TransferStatus waitFor(Transport::SubBatchRef batch, int id) {
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(10);
        TransferStatus status{};
        do {
            EXPECT_TRUE(transport_.getTransferStatus(batch, id, status).ok());
            if (status.s != TransferStatusEnum::PENDING) break;
            std::this_thread::yield();
        } while (std::chrono::steady_clock::now() < deadline);
        return status;
    }

    // Runs one request through the transport and returns its final status.
    TransferStatus run(const Request &request) {
        Transport::SubBatchRef batch = nullptr;
        EXPECT_TRUE(transport_.allocateSubBatch(batch, 1).ok());
        EXPECT_TRUE(transport_.submitTransferTasks(batch, {request}).ok());
        auto status = waitFor(batch, 0);
        // A copy still running would write into a freed batch: keep it.
        if (status.s != TransferStatusEnum::PENDING) {
            EXPECT_TRUE(transport_.freeSubBatch(batch).ok());
        }
        return status;
    }

    static Request makeRequest(Request::OpCode op, void *source,
                               uint64_t target, size_t length) {
        Request r;
        r.opcode = op;
        r.source = source;
        r.length = length;
        r.target_id = LOCAL_SEGMENT_ID;
        r.target_offset = target;
        return r;
    }

    void *mock_ = nullptr;
    RegisterFn register_ = nullptr;
    DeviceDataFn device_data_ = nullptr;
    PoisonFn poison_ = nullptr;
    ResetFn reset_ = nullptr;
    TpuTransport transport_;
};

#ifdef USE_RDMA
TEST_F(TpuTransportTest, RdmaSkipsTpuRegistrationAndWarmup) {
    auto *token = register_(4096, /*index=*/0);
    ASSERT_NE(token, nullptr);
    RdmaTransport rdma;
    auto &ctx = RdmaTransportTestPeer::addContext(rdma);
    EXPECT_EQ(ctx.registerMemReg(token, 4096, IBV_ACCESS_LOCAL_WRITE), nullptr);
    // Only the length gate needs the full warm-up size. No verb should run.
    EXPECT_FALSE(rdma.warmupMemory(token, kMrWarmupMinBytes));
}
#endif

// The local WRITE stage of chunk #1: source is an interior device address.
// Before interior pointers were part of the adapter contract this silently
// memcpy()d from a non-data token and still reported COMPLETED.
TEST_F(TpuTransportTest, LocalStageCopiesFromInteriorDeviceOffset) {
    auto *token = static_cast<uint8_t *>(register_(kBufSize, /*index=*/0));
    ASSERT_NE(token, nullptr);
    auto *data = static_cast<uint8_t *>(device_data_(token));
    for (size_t i = 0; i < kBufSize; ++i) data[i] = (uint8_t)(i % 251);
    std::vector<uint8_t> staging(kChunk, 0);

    // Chunk #1: device_token + 4 MiB -> host staging buffer.
    auto status = run(makeRequest(Request::WRITE, token + kChunk,
                                  (uint64_t)staging.data(), kChunk));
    ASSERT_EQ(status.s, TransferStatusEnum::COMPLETED);
    EXPECT_EQ(status.transferred_bytes, kChunk);
    EXPECT_EQ(0, std::memcmp(staging.data(), data + kChunk, kChunk));
    // Not the token's poison: the adapter really did the copy.
    EXPECT_NE(staging[0], poison_());
}

// The mirrored remote stage: the device side is `target_offset`, at an offset.
TEST_F(TpuTransportTest, RemoteStageCopiesToInteriorDeviceOffset) {
    auto *token = static_cast<uint8_t *>(register_(kBufSize, /*index=*/0));
    ASSERT_NE(token, nullptr);
    std::vector<uint8_t> staging(kChunk);
    for (size_t i = 0; i < kChunk; ++i) staging[i] = (uint8_t)(i % 197);

    // WRITE with a device target: host staging -> device_token + 4 MiB.
    auto status = run(makeRequest(Request::WRITE, staging.data(),
                                  (uint64_t)(token + kChunk), kChunk));
    ASSERT_EQ(status.s, TransferStatusEnum::COMPLETED);
    auto *data = static_cast<uint8_t *>(device_data_(token));
    EXPECT_EQ(0, std::memcmp(data + kChunk, staging.data(), kChunk));
}

// A READ stage moves host staging -> device.
TEST_F(TpuTransportTest, ReadStageCopiesHostToDevice) {
    auto *token = static_cast<uint8_t *>(register_(kBufSize, /*index=*/0));
    ASSERT_NE(token, nullptr);
    std::vector<uint8_t> staging(kChunk, 0xAB);

    auto status = run(makeRequest(Request::READ, token + 2 * kChunk,
                                  (uint64_t)staging.data(), kChunk));
    ASSERT_EQ(status.s, TransferStatusEnum::COMPLETED);
    auto *data = static_cast<uint8_t *>(device_data_(token));
    EXPECT_EQ(0, std::memcmp(data + 2 * kChunk, staging.data(), kChunk));
}

// Neither side is device memory: the adapter is missing, or it failed to
// classify an interior pointer. Either way the transport must fail rather than
// let Platform::copy memcpy from a token that is not the buffer's data.
TEST_F(TpuTransportTest, FailsWhenNeitherSideIsDeviceMemory) {
    std::vector<uint8_t> host_a(4096, 1), host_b(4096, 2);
    auto status = run(makeRequest(Request::WRITE, host_a.data(),
                                  (uint64_t)host_b.data(), host_a.size()));
    EXPECT_EQ(status.s, TransferStatusEnum::FAILED);
    EXPECT_EQ(status.transferred_bytes, 0u);
    // The destination is untouched -- no silent partial copy.
    EXPECT_EQ(host_b[0], 2);
}

// Both sides device: HBM<->HBM is not a staging hop and must be rejected.
TEST_F(TpuTransportTest, FailsWhenBothSidesAreDeviceMemory) {
    auto *a = static_cast<uint8_t *>(register_(kBufSize, /*index=*/0));
    auto *b = static_cast<uint8_t *>(register_(kBufSize, /*index=*/1));
    ASSERT_NE(a, nullptr);
    ASSERT_NE(b, nullptr);

    auto status = run(makeRequest(Request::WRITE, a, (uint64_t)b, kChunk));
    EXPECT_EQ(status.s, TransferStatusEnum::FAILED);
}

// TPU HBM can never be a remote peer; a non-local target is a routing bug.
TEST_F(TpuTransportTest, FailsOnNonLocalTarget) {
    auto *token = static_cast<uint8_t *>(register_(kBufSize, /*index=*/0));
    ASSERT_NE(token, nullptr);
    std::vector<uint8_t> staging(kChunk, 0);

    auto request =
        makeRequest(Request::WRITE, token, (uint64_t)staging.data(), kChunk);
    request.target_id = LOCAL_SEGMENT_ID + 1;
    auto status = run(request);
    EXPECT_EQ(status.s, TransferStatusEnum::FAILED);
}

// Engine teardown calls quiesce() before it frees batches.
TEST_F(TpuTransportTest, QuiesceFinishesQueuedCopiesThenRejectsNew) {
    constexpr size_t kCopies = 16;
    auto *token =
        static_cast<uint8_t *>(register_(kCopies * kChunk, /*index=*/0));
    ASSERT_NE(token, nullptr);
    auto *data = static_cast<uint8_t *>(device_data_(token));
    for (size_t i = 0; i < kCopies * kChunk; ++i) data[i] = (uint8_t)(i % 233);
    std::vector<uint8_t> staging(kCopies * kChunk, 0);

    std::vector<Request> requests;
    for (size_t i = 0; i < kCopies; ++i) {
        requests.push_back(makeRequest(Request::WRITE, token + i * kChunk,
                                       (uint64_t)(staging.data() + i * kChunk),
                                       kChunk));
    }
    Transport::SubBatchRef batch = nullptr;
    ASSERT_TRUE(transport_.allocateSubBatch(batch, kCopies + 1).ok());
    ASSERT_TRUE(transport_.submitTransferTasks(batch, requests).ok());
    ASSERT_TRUE(transport_.quiesce().ok());

    for (size_t i = 0; i < kCopies; ++i) {
        TransferStatus status{};
        ASSERT_TRUE(
            transport_.getTransferStatus(batch, static_cast<int>(i), status)
                .ok());
        EXPECT_EQ(status.s, TransferStatusEnum::COMPLETED) << "copy " << i;
    }
    EXPECT_EQ(0, std::memcmp(staging.data(), data, kCopies * kChunk));
    EXPECT_FALSE(transport_.submitTransferTasks(batch, {requests[0]}).ok());
    EXPECT_TRUE(transport_.freeSubBatch(batch).ok());
}

TEST_F(TpuTransportTest,
       RejectsNonPositiveMaxConcurrentTasksAndSubmitBeforeInstall) {
    TpuTransport fresh;
    Transport::SubBatchRef batch = nullptr;
    ASSERT_TRUE(fresh.allocateSubBatch(batch, 1).ok());

    std::vector<uint8_t> staging(4096, 0);
    auto req = makeRequest(Request::WRITE, staging.data(),
                           (uint64_t)staging.data(), staging.size());
    EXPECT_FALSE(fresh.submitTransferTasks(batch, {req}).ok());
    EXPECT_EQ(batch->size(), 0u);

    std::string segment = "local";
    for (int invalid : {0, -1}) {
        auto conf = std::make_shared<Config>();
        conf->set("transports/tpu/max_concurrent_tasks", invalid);
        auto st = fresh.install(segment, nullptr, nullptr, conf);
        EXPECT_TRUE(st.IsInvalidArgument()) << "value=" << invalid;
        EXPECT_FALSE(fresh.submitTransferTasks(batch, {req}).ok());
        EXPECT_EQ(batch->size(), 0u);
    }

    auto valid_conf = std::make_shared<Config>();
    valid_conf->set("transports/tpu/max_concurrent_tasks", 2);
    ASSERT_TRUE(fresh.install(segment, nullptr, nullptr, valid_conf).ok());
    EXPECT_TRUE(fresh.freeSubBatch(batch).ok());
    EXPECT_TRUE(fresh.uninstall().ok());
}

}  // namespace
}  // namespace tent
}  // namespace mooncake
