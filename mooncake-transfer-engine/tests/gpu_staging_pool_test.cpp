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
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "../src/transport/tcp_transport/gpu_staging_pool.h"
#include "transfer_engine.h"

namespace {

std::vector<uint8_t> makePattern(size_t size) {
    std::vector<uint8_t> pattern(size);
    for (size_t i = 0; i < size; ++i) {
        pattern[i] = static_cast<uint8_t>((i * 37 + 11) & 0xff);
    }
    return pattern;
}

void expectCurrentDevice(int expected) {
    int actual = -1;
    ASSERT_EQ(cudaGetDevice(&actual), cudaSuccess);
    EXPECT_EQ(actual, expected);
}

mooncake::TransferStatusEnum runOne(mooncake::TransferEngine* engine,
                                    const mooncake::TransferRequest& request) {
    auto batch_id = engine->allocateBatchID(1);
    if (!engine->submitTransfer(batch_id, {request}).ok()) {
        (void)engine->freeBatchID(batch_id);
        return mooncake::TransferStatusEnum::FAILED;
    }
    mooncake::TransferStatus status;
    status.s = mooncake::TransferStatusEnum::WAITING;
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(15);
    while (status.s != mooncake::TransferStatusEnum::COMPLETED &&
           status.s != mooncake::TransferStatusEnum::FAILED &&
           std::chrono::steady_clock::now() < deadline) {
        if (!engine->getTransferStatus(batch_id, 0, status).ok()) {
            status.s = mooncake::TransferStatusEnum::FAILED;
            break;
        }
        if (status.s == mooncake::TransferStatusEnum::WAITING) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
    }
    if (status.s == mooncake::TransferStatusEnum::WAITING) {
        status.s = mooncake::TransferStatusEnum::TIMEOUT;
    }
    (void)engine->freeBatchID(batch_id);
    return status.s;
}

TEST(GpuStagingPoolTest, SecondDeviceRoundTripRestoresCallerDevice) {
    int device_count = 0;
    if (cudaGetDeviceCount(&device_count) != cudaSuccess || device_count < 2) {
        GTEST_SKIP() << "Two CUDA devices required";
    }

    constexpr size_t kBytes = 64 * 1024;
    const auto pattern = makePattern(kBytes);
    ASSERT_EQ(cudaSetDevice(1), cudaSuccess);
    void* src = nullptr;
    void* dst = nullptr;
    ASSERT_EQ(cudaMalloc(&src, kBytes), cudaSuccess);
    ASSERT_EQ(cudaMalloc(&dst, kBytes), cudaSuccess);
    ASSERT_EQ(cudaMemcpy(src, pattern.data(), kBytes, cudaMemcpyHostToDevice),
              cudaSuccess);
    ASSERT_EQ(cudaMemset(dst, 0, kBytes), cudaSuccess);

    auto* pool = GpuStagingPool::instance();
    ASSERT_EQ(cudaSetDevice(0), cudaSuccess);
    auto* slot = pool->acquire(kBytes, 1);
    ASSERT_NE(slot, nullptr);
    EXPECT_EQ(slot->device, 1);
    expectCurrentDevice(0);

    ASSERT_TRUE(pool->stageDeviceToHost(slot, src, kBytes));
    expectCurrentDevice(0);
    EXPECT_EQ(std::memcmp(slot->buffer, pattern.data(), kBytes), 0);

    ASSERT_TRUE(pool->stageHostToDevice(slot, dst, kBytes));
    expectCurrentDevice(0);
    pool->release(slot);
    expectCurrentDevice(0);

    std::vector<uint8_t> actual(kBytes);
    ASSERT_EQ(cudaSetDevice(1), cudaSuccess);
    ASSERT_EQ(cudaMemcpy(actual.data(), dst, kBytes, cudaMemcpyDeviceToHost),
              cudaSuccess);
    EXPECT_EQ(actual, pattern);
    ASSERT_EQ(cudaFree(src), cudaSuccess);
    ASSERT_EQ(cudaFree(dst), cudaSuccess);
}

TEST(GpuStagingPoolTest, TcpReadWriteOnSecondDevice) {
    int device_count = 0;
    if (cudaGetDeviceCount(&device_count) != cudaSuccess || device_count < 2) {
        GTEST_SKIP() << "Two CUDA devices required";
    }

    constexpr size_t kTransferSize = 512 * 1024;
    constexpr size_t kBufferSize = 3 * kTransferSize;
    const auto pattern = makePattern(kTransferSize);
    ASSERT_EQ(cudaSetDevice(1), cudaSuccess);
    void* buffer = nullptr;
    ASSERT_EQ(cudaMalloc(&buffer, kBufferSize), cudaSuccess);
    ASSERT_EQ(cudaMemset(buffer, 0, kBufferSize), cudaSuccess);
    auto* bytes = static_cast<uint8_t*>(buffer);
    ASSERT_EQ(cudaMemcpy(bytes, pattern.data(), kTransferSize,
                         cudaMemcpyHostToDevice),
              cudaSuccess);

    ASSERT_EQ(cudaSetDevice(0), cudaSuccess);
    auto engine = std::make_unique<mooncake::TransferEngine>(false);
    const std::string server_name = "127.0.0.2:17932";
    const auto hostname_port = mooncake::parseHostNameWithPort(server_name);
    ASSERT_EQ(engine->init(P2PHANDSHAKE, server_name, hostname_port.first,
                           hostname_port.second),
              0);
    ASSERT_NE(engine->installTransport("tcp", nullptr), nullptr);
    ASSERT_EQ(engine->registerLocalMemory(buffer, kBufferSize, "cuda:1"), 0);

    const auto segment_id = engine->openSegment(engine->getLocalIpAndPort());
    const auto segment_desc =
        engine->getMetadata()->getSegmentDescByID(segment_id);
    ASSERT_NE(segment_desc, nullptr);
    ASSERT_FALSE(segment_desc->buffers.empty());
    const uint64_t remote_base = segment_desc->buffers[0].addr;

    mooncake::TransferRequest write;
    write.opcode = mooncake::TransferRequest::WRITE;
    write.length = kTransferSize;
    write.source = bytes;
    write.target_id = segment_id;
    write.target_offset = remote_base + kTransferSize;
    ASSERT_EQ(runOne(engine.get(), write),
              mooncake::TransferStatusEnum::COMPLETED);
    expectCurrentDevice(0);

    mooncake::TransferRequest read;
    read.opcode = mooncake::TransferRequest::READ;
    read.length = kTransferSize;
    read.source = bytes + 2 * kTransferSize;
    read.target_id = segment_id;
    read.target_offset = remote_base + kTransferSize;
    ASSERT_EQ(runOne(engine.get(), read),
              mooncake::TransferStatusEnum::COMPLETED);
    expectCurrentDevice(0);

    std::vector<uint8_t> actual(kTransferSize);
    ASSERT_EQ(cudaSetDevice(1), cudaSuccess);
    ASSERT_EQ(cudaMemcpy(actual.data(), bytes + 2 * kTransferSize,
                         kTransferSize, cudaMemcpyDeviceToHost),
              cudaSuccess);
    EXPECT_EQ(actual, pattern);
    EXPECT_EQ(engine->unregisterLocalMemory(buffer), 0);
    engine.reset();
    ASSERT_EQ(cudaFree(buffer), cudaSuccess);
}

TEST(GpuStagingPoolTest, OversizedRequestGrowsFreeSlot) {
    int device_count = 0;
    if (cudaGetDeviceCount(&device_count) != cudaSuccess || device_count < 2) {
        GTEST_SKIP() << "Two CUDA devices required";
    }

    constexpr size_t kBytes = 128ULL * 1024 * 1024;
    ASSERT_EQ(cudaSetDevice(1), cudaSuccess);
    void* src = nullptr;
    ASSERT_EQ(cudaMalloc(&src, kBytes), cudaSuccess);
    ASSERT_EQ(cudaMemset(src, 0xab, kBytes), cudaSuccess);

    auto* pool = GpuStagingPool::instance();
    ASSERT_EQ(cudaSetDevice(0), cudaSuccess);
    auto* slot = pool->acquire(kBytes, 1);
    ASSERT_NE(slot, nullptr);
    EXPECT_GE(slot->capacity, kBytes);
    ASSERT_TRUE(pool->stageDeviceToHost(slot, src, kBytes));
    EXPECT_EQ(slot->buffer[0], static_cast<char>(0xab));
    EXPECT_EQ(slot->buffer[kBytes - 1], static_cast<char>(0xab));
    expectCurrentDevice(0);
    pool->release(slot);

    ASSERT_EQ(cudaSetDevice(1), cudaSuccess);
    ASSERT_EQ(cudaFree(src), cudaSuccess);
}

}  // namespace
