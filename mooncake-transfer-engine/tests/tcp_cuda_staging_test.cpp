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

#include <chrono>
#include <cstdlib>
#include <cstring>
#include <future>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "config.h"
#include "cuda_alike.h"
#include "transfer_engine.h"

#ifdef MOONCAKE_TCP_TRANSPORT_TEST_HOOKS
namespace mooncake {
void tcpTransportResetStagingStatsForTest() noexcept;
size_t tcpTransportStagingBufferAllocationCountForTest() noexcept;
size_t tcpTransportStagingDeviceQueryCountForTest() noexcept;
}  // namespace mooncake
#endif

namespace {

using namespace mooncake;

class ScopedEnvVar {
   public:
    ScopedEnvVar(const char* name, const char* value) : name_(name) {
        const char* current = std::getenv(name);
        if (current) old_value_ = current;
        setenv(name, value, 1);
    }

    ~ScopedEnvVar() {
        if (old_value_)
            setenv(name_.c_str(), old_value_->c_str(), 1);
        else
            unsetenv(name_.c_str());
    }

   private:
    std::string name_;
    std::optional<std::string> old_value_;
};

class DeviceBuffer {
   public:
    ~DeviceBuffer() {
        if (data_) cudaFree(data_);
    }

    void** out() { return &data_; }
    void* get() const { return data_; }

   private:
    void* data_ = nullptr;
};

// Set the mode before starting workers and restore it after engine teardown.
class ScopedStagingMode {
   public:
    explicit ScopedStagingMode(bool caller_ordered)
        : previous_(globalConfig().tcp_cuda_caller_ordered) {
        globalConfig().tcp_cuda_caller_ordered = caller_ordered;
    }
    ~ScopedStagingMode() { globalConfig().tcp_cuda_caller_ordered = previous_; }

   private:
    bool previous_;
};

// Hold a stream without a CUDA kernel. Bound the wait so a regression in
// synchronous submission cannot hang the test process.
class StreamGate {
   public:
    explicit StreamGate(cudaStream_t stream = cudaStreamLegacy)
        : stream_(stream) {}

    ~StreamGate() {
        release();
        EXPECT_EQ(cudaStreamSynchronize(stream_), cudaSuccess);
        EXPECT_FALSE(expired_);
    }

    cudaError_t close() { return cudaLaunchHostFunc(stream_, &wait, this); }

    void release() {
        if (!released_) open_.set_value();
        released_ = true;
    }

   private:
    static void wait(void* gate) {
        auto* self = static_cast<StreamGate*>(gate);
        self->expired_ = self->opened_.wait_for(std::chrono::seconds(30)) ==
                         std::future_status::timeout;
    }

    cudaStream_t stream_;
    std::promise<void> open_;
    std::future<void> opened_ = open_.get_future();
    bool released_ = false;
    bool expired_ = false;
};

TransferStatusEnum runOne(TransferEngine* engine,
                          const TransferRequest& request) {
    auto batch_id = engine->allocateBatchID(1);
    if (!engine->submitTransfer(batch_id, {request}).ok()) {
        (void)engine->freeBatchID(batch_id);
        return TransferStatusEnum::FAILED;
    }
    TransferStatus status;
    status.s = TransferStatusEnum::WAITING;
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(15);
    while (status.s != TransferStatusEnum::COMPLETED &&
           status.s != TransferStatusEnum::FAILED &&
           std::chrono::steady_clock::now() < deadline) {
        if (!engine->getTransferStatus(batch_id, 0, status).ok()) {
            status.s = TransferStatusEnum::FAILED;
            break;
        }
        if (status.s == TransferStatusEnum::WAITING)
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    if (status.s == TransferStatusEnum::WAITING)
        status.s = TransferStatusEnum::TIMEOUT;
    (void)engine->freeBatchID(batch_id);
    return status.s;
}

TEST(TcpCudaStagingTest, ReusesStagingAcrossChunksAndRequests) {
    int device_count = 0;
    cudaError_t cuda_status = cudaGetDeviceCount(&device_count);
    if (cuda_status != cudaSuccess || device_count == 0) {
        GTEST_SKIP() << "CUDA device unavailable";
    }
    ASSERT_EQ(cudaSetDevice(0), cudaSuccess);

    ScopedStagingMode mode(false);
    ScopedEnvVar connection_pool("MC_TCP_ENABLE_CONNECTION_POOL", "1");
    ScopedEnvVar lanes("MC_TCP_LANES_PER_PEER", "1");
    ScopedEnvVar slice_size("MC_TCP_SLICE_SIZE", "65536");

    constexpr size_t kChunkSize = 64 * 1024;
    constexpr size_t kTransferSize = 8 * kChunkSize;
    constexpr size_t kBufferSize = 3 * kTransferSize;

    DeviceBuffer device_buffer;
    ASSERT_EQ(cudaMalloc(device_buffer.out(), kBufferSize), cudaSuccess);
    ASSERT_EQ(cudaMemset(device_buffer.get(), 0, kBufferSize), cudaSuccess);

    std::vector<unsigned char> pattern(kTransferSize);
    for (size_t i = 0; i < pattern.size(); ++i)
        pattern[i] = static_cast<unsigned char>((i * 37 + 11) & 0xFF);
    ASSERT_EQ(cudaMemcpy(device_buffer.get(), pattern.data(), pattern.size(),
                         cudaMemcpyHostToDevice),
              cudaSuccess);

    auto engine = std::make_unique<TransferEngine>(false);
    const std::string server_name = "127.0.0.2:17931";
    const auto hostname_port = parseHostNameWithPort(server_name);
    ASSERT_EQ(engine->init(P2PHANDSHAKE, server_name,
                           hostname_port.first.c_str(), hostname_port.second),
              0);
    ASSERT_NE(engine->installTransport("tcp", nullptr), nullptr);
    ASSERT_EQ(
        engine->registerLocalMemory(device_buffer.get(), kBufferSize, "cuda:0"),
        0);

    const auto segment_id = engine->openSegment(engine->getLocalIpAndPort());
    const auto segment_desc =
        engine->getMetadata()->getSegmentDescByID(segment_id);
    ASSERT_NE(segment_desc, nullptr);
    ASSERT_FALSE(segment_desc->buffers.empty());
    const uint64_t remote_base = segment_desc->buffers[0].addr;
    auto* device_bytes = static_cast<unsigned char*>(device_buffer.get());

    tcpTransportResetStagingStatsForTest();
    TransferRequest write;
    write.opcode = TransferRequest::WRITE;
    write.length = kTransferSize;
    write.source = device_bytes;
    write.target_id = segment_id;
    write.target_offset = remote_base + kTransferSize;
    ASSERT_EQ(runOne(engine.get(), write), TransferStatusEnum::COMPLETED);
    EXPECT_EQ(tcpTransportStagingDeviceQueryCountForTest(), 3u);
    EXPECT_EQ(tcpTransportStagingBufferAllocationCountForTest(), 2u);

    std::vector<unsigned char> actual(kTransferSize);
    ASSERT_EQ(cudaMemcpy(actual.data(), device_bytes + kTransferSize,
                         actual.size(), cudaMemcpyDeviceToHost),
              cudaSuccess);
    EXPECT_EQ(actual, pattern);

    tcpTransportResetStagingStatsForTest();
    TransferRequest read;
    read.opcode = TransferRequest::READ;
    read.length = kTransferSize;
    read.source = device_bytes + 2 * kTransferSize;
    read.target_id = segment_id;
    read.target_offset = remote_base + kTransferSize;
    ASSERT_EQ(runOne(engine.get(), read), TransferStatusEnum::COMPLETED);
    EXPECT_EQ(tcpTransportStagingDeviceQueryCountForTest(), 3u);
    // The client session is new; the persistent server session retains the
    // staging allocation used by the preceding WRITE.
    EXPECT_EQ(tcpTransportStagingBufferAllocationCountForTest(), 1u);

    ASSERT_EQ(cudaMemcpy(actual.data(), device_bytes + 2 * kTransferSize,
                         actual.size(), cudaMemcpyDeviceToHost),
              cudaSuccess);
    EXPECT_EQ(actual, pattern);

    EXPECT_EQ(engine->unregisterLocalMemory(device_buffer.get()), 0);
    engine.reset();
}

TEST(TcpCudaStagingTest, StagingDoesNotWaitForTheLegacyStream) {
    int device_count = 0;
    cudaError_t cuda_status = cudaGetDeviceCount(&device_count);
    if (cuda_status != cudaSuccess || device_count == 0) {
        GTEST_SKIP() << "CUDA device unavailable";
    }
    ASSERT_EQ(cudaSetDevice(0), cudaSuccess);

    constexpr size_t kTransferSize = 64 * 1024;
    constexpr size_t kBufferSize = 3 * kTransferSize;
    ScopedStagingMode mode(true);
    DeviceBuffer device_buffer;
    ASSERT_EQ(cudaMalloc(device_buffer.out(), kBufferSize), cudaSuccess);
    auto* bytes = static_cast<unsigned char*>(device_buffer.get());
    ASSERT_EQ(cudaMemset(bytes, 0, kBufferSize), cudaSuccess);
    ASSERT_EQ(cudaMemset(bytes, 0x5a, kTransferSize), cudaSuccess);
    ASSERT_EQ(cudaDeviceSynchronize(), cudaSuccess);

    auto engine = std::make_unique<TransferEngine>(false);
    const std::string server_name = "127.0.0.2:17932";
    const auto hostname_port = parseHostNameWithPort(server_name);
    ASSERT_EQ(engine->init(P2PHANDSHAKE, server_name,
                           hostname_port.first.c_str(), hostname_port.second),
              0);
    ASSERT_NE(engine->installTransport("tcp", nullptr), nullptr);
    ASSERT_EQ(
        engine->registerLocalMemory(device_buffer.get(), kBufferSize, "cuda:0"),
        0);

    const auto segment_id = engine->openSegment(engine->getLocalIpAndPort());
    const auto segment_desc =
        engine->getMetadata()->getSegmentDescByID(segment_id);
    ASSERT_NE(segment_desc, nullptr);
    ASSERT_FALSE(segment_desc->buffers.empty());
    const uint64_t remote_base = segment_desc->buffers[0].addr;

    StreamGate gate;
    ASSERT_EQ(gate.close(), cudaSuccess);

    TransferRequest write;
    write.opcode = TransferRequest::WRITE;
    write.length = kTransferSize;
    write.source = device_buffer.get();
    write.target_id = segment_id;
    write.target_offset = remote_base + kTransferSize;
    EXPECT_EQ(runOne(engine.get(), write), TransferStatusEnum::COMPLETED)
        << "a WRITE of device memory waited for the legacy default stream";

    TransferRequest read = write;
    read.opcode = TransferRequest::READ;
    read.source = bytes + 2 * kTransferSize;
    EXPECT_EQ(runOne(engine.get(), read), TransferStatusEnum::COMPLETED)
        << "a READ of device memory waited for the legacy default stream";

    gate.release();
    std::vector<unsigned char> actual(kTransferSize);
    ASSERT_EQ(cudaMemcpy(actual.data(), read.source, actual.size(),
                         cudaMemcpyDeviceToHost),
              cudaSuccess);
    EXPECT_EQ(actual, std::vector<unsigned char>(kTransferSize, 0x5a));
    EXPECT_EQ(engine->unregisterLocalMemory(device_buffer.get()), 0);
    engine.reset();
}

// A WRITE has a device producer on the submitting thread. For a READ into
// host memory, only the server sees the device pointer and its legacy stream.
void checkProducerOrdering(bool remote_read) {
    int device_count = 0;
    if (cudaGetDeviceCount(&device_count) != cudaSuccess || device_count == 0)
        GTEST_SKIP() << "CUDA device unavailable";
    ASSERT_EQ(cudaSetDevice(0), cudaSuccess);

    ScopedStagingMode mode(false);
    constexpr size_t size = 64 * 1024;
    DeviceBuffer src;
    std::vector<unsigned char> dst(size);
    ASSERT_EQ(cudaMalloc(src.out(), size), cudaSuccess);
    ASSERT_EQ(cudaMemset(src.get(), 0, size), cudaSuccess);
    ASSERT_EQ(cudaDeviceSynchronize(), cudaSuccess);

    auto engine = std::make_unique<TransferEngine>(false);
    ASSERT_EQ(engine->init(P2PHANDSHAKE, "127.0.0.1", "", 0), 0);
    ASSERT_NE(engine->installTransport("tcp", nullptr), nullptr);
    ASSERT_EQ(engine->registerLocalMemory(src.get(), size, "cuda:0"), 0);
    ASSERT_EQ(engine->registerLocalMemory(dst.data(), size, "cpu:0"), 0);

    TransferRequest request{};
    request.opcode =
        remote_read ? TransferRequest::READ : TransferRequest::WRITE;
    request.source = remote_read ? dst.data() : src.get();
    request.target_id = engine->openSegment(engine->getLocalIpAndPort());
    request.target_offset =
        reinterpret_cast<uintptr_t>(remote_read ? src.get() : dst.data());
    request.length = size;

    auto stream = remote_read ? cudaStreamLegacy : cudaStreamPerThread;
    StreamGate gate(stream);
    ASSERT_EQ(gate.close(), cudaSuccess);
    ASSERT_EQ(cudaMemsetAsync(src.get(), 0x5a, size, stream), cudaSuccess);

    // Submit on the same thread as the per-thread producer.
    std::promise<void> finished;
    auto completion = finished.get_future();
    auto releaser = std::async(std::launch::async, [&] {
        auto state = completion.wait_for(std::chrono::seconds(1));
        gate.release();
        return state;
    });
    auto result = runOne(engine.get(), request);
    finished.set_value();
    EXPECT_EQ(releaser.get(), std::future_status::timeout);
    EXPECT_EQ(result, TransferStatusEnum::COMPLETED);
    EXPECT_EQ(dst, std::vector<unsigned char>(size, 0x5a));
    EXPECT_EQ(engine->unregisterLocalMemory(dst.data()), 0);
    EXPECT_EQ(engine->unregisterLocalMemory(src.get()), 0);
}

TEST(TcpCudaStagingTest, SubmissionWaitsForCallerProducerBeforeStaging) {
    checkProducerOrdering(false);
}

TEST(TcpCudaStagingTest, ReadWaitsForRemoteLegacyProducer) {
    checkProducerOrdering(true);
}

}  // namespace
