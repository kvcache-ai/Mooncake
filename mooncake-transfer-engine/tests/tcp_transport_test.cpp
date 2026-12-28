// Copyright 2024 KVCache.AI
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

#include <gflags/gflags.h>
#include <glog/logging.h>
#include <gtest/gtest.h>
#include <sys/time.h>

#include <cstdlib>
#include <fstream>
#include <iomanip>
#include <memory>

#include "cuda_alike.h"
#if defined(USE_CUDA) && defined(USE_NVMEOF)
#include <cufile.h>
#endif

#if defined(USE_CUDA) || defined(USE_MUSA) || defined(USE_HIP) ||    \
    defined(USE_MACA) || defined(USE_HYGON) || defined(USE_COREX) || \
    defined(USE_SUPA)
#include <cassert>
#include "common/base/status.h"

static void checkCudaError(cudaError_t result, const char *message) {
    if (result != cudaSuccess) {
        LOG(ERROR) << message << " (Error code: " << result << " - "
                   << cudaGetErrorString(result) << ")" << std::endl;
        exit(EXIT_FAILURE);
    }
}
#endif

#include "transfer_engine.h"
#include "transfer_engine_c.h"
#include "transport/transport.h"

#if defined(USE_CUDA) || defined(USE_MUSA) || defined(USE_HIP) ||    \
    defined(USE_MACA) || defined(USE_HYGON) || defined(USE_COREX) || \
    defined(USE_SUPA)
DEFINE_int32(gpu_id, 0, "GPU ID to use");
#endif

using namespace mooncake;

namespace mooncake {

class TCPTransportTest : public ::testing::Test {
   public:
   protected:
    void SetUp() override {
        google::InitGoogleLogging("TCPTransportTest");
        FLAGS_logtostderr = 1;

        const char *env = std::getenv("MC_METADATA_SERVER");
        if (env)
            metadata_server = env;
        else
            metadata_server = metadata_server;
        LOG(INFO) << "metadata_server: " << metadata_server;

        env = std::getenv("MC_LOCAL_SERVER_NAME");
        if (env)
            local_server_name = env;
        else
            local_server_name = "127.0.0.2:12345";
        LOG(INFO) << "local_server_name: " << local_server_name;
    }

    void TearDown() override {
        // 清理 glog
        google::ShutdownGoogleLogging();
    }

    std::string metadata_server;
    std::string local_server_name;
};

static void *allocateMemoryPool(size_t size, int socket_id,
                                bool from_vram = false) {
    return numa_alloc_onnode(size, socket_id);
}

TEST_F(TCPTransportTest, WriteAndReadtest) {
    const size_t kDataLength = 4096000;
    void *addr = nullptr;
    const size_t ram_buffer_size = 1ull << 30;
    // disable topology auto discovery for testing.
    auto engine = std::make_unique<TransferEngine>(false);
    auto hostname_port = parseHostNameWithPort(local_server_name);
    engine->init(metadata_server, local_server_name,
                 hostname_port.first.c_str(), hostname_port.second);
    Transport *xport = nullptr;
    xport = engine->installTransport("tcp", nullptr);
    LOG_ASSERT(xport != nullptr);

    addr = allocateMemoryPool(ram_buffer_size, 0, false);
    int rc = engine->registerLocalMemory(addr, ram_buffer_size, "cpu:0");
    LOG_ASSERT(!rc);
    for (size_t offset = 0; offset < kDataLength; ++offset)
        *((char *)(addr) + offset) = 'a' + lrand48() % 26;

    auto segment_id = engine->openSegment(local_server_name);
    auto segment_desc = engine->getMetadata()->getSegmentDescByID(segment_id);
    uint64_t remote_base = (uint64_t)segment_desc->buffers[0].addr;
    {
        auto batch_id = engine->allocateBatchID(1);
        Status s;
        TransferRequest entry;
        entry.opcode = TransferRequest::WRITE;
        entry.length = kDataLength;
        entry.source = (uint8_t *)(addr);
        entry.target_id = segment_id;
        entry.target_offset = remote_base;
        s = engine->submitTransfer(batch_id, {entry});
        LOG_ASSERT(s.ok());
        bool completed = false;
        TransferStatus status;
        while (!completed) {
            Status s = engine->getTransferStatus(batch_id, 0, status);
            ASSERT_EQ(s, Status::OK());
            LOG_ASSERT(status.s != TransferStatusEnum::FAILED);
            if (status.s == TransferStatusEnum::COMPLETED) completed = true;
        }
        s = engine->freeBatchID(batch_id);
        ASSERT_TRUE(s.ok() || s.IsBatchCleanupDeferred());
    }

    {
        auto batch_id = engine->allocateBatchID(1);
        Status s;

        TransferRequest entry;
        entry.opcode = TransferRequest::READ;
        entry.length = kDataLength;
        entry.source = (uint8_t *)(addr) + kDataLength;
        entry.target_id = segment_id;
        entry.target_offset = remote_base;
        s = engine->submitTransfer(batch_id, {entry});
        LOG_ASSERT(s.ok());
        bool completed = false;
        TransferStatus status;
        while (!completed) {
            Status s = engine->getTransferStatus(batch_id, 0, status);
            LOG_ASSERT(s.ok());
            if (status.s == TransferStatusEnum::COMPLETED) completed = true;
            LOG_ASSERT(status.s != TransferStatusEnum::FAILED);
        }
        s = engine->freeBatchID(batch_id);
        LOG_ASSERT(s.ok() || s.IsBatchCleanupDeferred());
    }
    LOG_ASSERT(0 == memcmp((uint8_t *)(addr), (uint8_t *)(addr) + kDataLength,
                           kDataLength));
}

TEST_F(TCPTransportTest, WriteAndRead2test) {
    const size_t kDataLength = 4096000;
    void *addr = nullptr;
    const size_t ram_buffer_size = 1ull << 30;
    // disable topology auto discovery for testing.
    auto engine = std::make_unique<TransferEngine>(false);
    auto hostname_port = parseHostNameWithPort(local_server_name);
    engine->init(metadata_server, local_server_name,
                 hostname_port.first.c_str(), hostname_port.second);
    Transport *xport = nullptr;
    xport = engine->installTransport("tcp", nullptr);
    LOG_ASSERT(xport != nullptr);

    addr = allocateMemoryPool(ram_buffer_size, 0, false);
    int rc = engine->registerLocalMemory(addr, ram_buffer_size, "cpu:0");
    LOG_ASSERT(!rc);
    for (size_t offset = 0; offset < kDataLength; ++offset)
        *((char *)(addr) + offset) = 'a' + lrand48() % 26;

    auto segment_id = engine->openSegment(local_server_name);
    auto segment_desc = engine->getMetadata()->getSegmentDescByID(segment_id);
    uint64_t remote_base = (uint64_t)segment_desc->buffers[0].addr;

    {
        auto batch_id = engine->allocateBatchID(1);
        Status s;
        TransferRequest entry;
        entry.opcode = TransferRequest::WRITE;
        entry.length = kDataLength;
        entry.source = (uint8_t *)(addr);
        entry.target_id = segment_id;
        entry.target_offset = remote_base;
        s = engine->submitTransfer(batch_id, {entry});
        LOG_ASSERT(s.ok());
        bool completed = false;
        TransferStatus status;
        while (!completed) {
            Status s = engine->getTransferStatus(batch_id, 0, status);
            ASSERT_EQ(s, Status::OK());
            LOG_ASSERT(status.s != TransferStatusEnum::FAILED);
            if (status.s == TransferStatusEnum::COMPLETED) completed = true;
        }
        s = engine->freeBatchID(batch_id);
        ASSERT_TRUE(s.ok() || s.IsBatchCleanupDeferred());
    }

    {
        auto batch_id = engine->allocateBatchID(1);
        Status s;
        TransferRequest entry;
        entry.opcode = TransferRequest::READ;
        entry.length = kDataLength;
        entry.source = (uint8_t *)(addr) + kDataLength;
        entry.target_id = segment_id;
        entry.target_offset = remote_base;
        s = engine->submitTransfer(batch_id, {entry});
        LOG_ASSERT(s.ok());
        bool completed = false;
        TransferStatus status;
        while (!completed) {
            Status s = engine->getTransferStatus(batch_id, 0, status);
            LOG_ASSERT(s.ok());
            if (status.s == TransferStatusEnum::COMPLETED) completed = true;
            LOG_ASSERT(status.s != TransferStatusEnum::FAILED);
        }
        s = engine->freeBatchID(batch_id);
        LOG_ASSERT(s.ok() || s.IsBatchCleanupDeferred());
    }
    LOG_ASSERT(0 == memcmp((uint8_t *)(addr), (uint8_t *)(addr) + kDataLength,
                           kDataLength));

    for (size_t offset = 0; offset < kDataLength; ++offset)
        *((char *)(addr) + offset) = 'a' + lrand48() % 26;
    {
        auto batch_id = engine->allocateBatchID(1);
        Status s;
        TransferRequest entry;
        entry.opcode = TransferRequest::WRITE;
        entry.length = kDataLength;
        entry.source = (uint8_t *)(addr);
        entry.target_id = segment_id;
        entry.target_offset = remote_base;
        s = engine->submitTransfer(batch_id, {entry});
        LOG_ASSERT(s.ok());
        bool completed = false;
        TransferStatus status;
        while (!completed) {
            Status s = engine->getTransferStatus(batch_id, 0, status);
            ASSERT_EQ(s, Status::OK());
            LOG_ASSERT(status.s != TransferStatusEnum::FAILED);
            if (status.s == TransferStatusEnum::COMPLETED) completed = true;
        }
        s = engine->freeBatchID(batch_id);
        ASSERT_TRUE(s.ok() || s.IsBatchCleanupDeferred());
    }

    {
        auto batch_id = engine->allocateBatchID(1);
        Status s;
        TransferRequest entry;
        entry.opcode = TransferRequest::READ;
        entry.length = kDataLength;
        entry.source = (uint8_t *)(addr) + kDataLength;
        entry.target_id = segment_id;
        entry.target_offset = remote_base;
        s = engine->submitTransfer(batch_id, {entry});
        LOG_ASSERT(s.ok());
        bool completed = false;
        TransferStatus status;
        while (!completed) {
            Status s = engine->getTransferStatus(batch_id, 0, status);
            LOG_ASSERT(s.ok());
            if (status.s == TransferStatusEnum::COMPLETED) completed = true;
            LOG_ASSERT(status.s != TransferStatusEnum::FAILED);
        }
        s = engine->freeBatchID(batch_id);
        LOG_ASSERT(s.ok() || s.IsBatchCleanupDeferred());
    }
    LOG_ASSERT(0 == memcmp((uint8_t *)(addr), (uint8_t *)(addr) + kDataLength,
                           kDataLength));
}

TEST_F(TCPTransportTest, CApiBatchTransferStatus) {
    const size_t kDataLength = 1 << 20;
    const size_t kTaskCount = 2;
    const size_t kPayload = kTaskCount * kDataLength;
    const size_t ram_buffer_size = 2 * kPayload;
    // disable topology auto discovery for testing.
    auto engine = std::make_unique<TransferEngine>(false);
    auto hostname_port = parseHostNameWithPort(local_server_name);
    auto rc = engine->init(metadata_server, local_server_name,
                           hostname_port.first.c_str(), hostname_port.second);
    ASSERT_EQ(rc, 0);
    ASSERT_NE(engine->installTransport("tcp", nullptr), nullptr);

    auto *addr = (uint8_t *)allocateMemoryPool(ram_buffer_size, 0, false);
    ASSERT_EQ(engine->registerLocalMemory(addr, ram_buffer_size, "cpu:0"), 0);
    for (size_t offset = 0; offset < kPayload; ++offset)
        addr[offset] = 'a' + lrand48() % 26;

    auto segment_id = engine->openSegment(local_server_name);
    auto segment_desc = engine->getMetadata()->getSegmentDescByID(segment_id);
    uint64_t remote_base = (uint64_t)segment_desc->buffers[0].addr;
    std::vector<TransferRequest> entries(kTaskCount);
    for (size_t i = 0; i < kTaskCount; ++i) {
        entries[i].opcode = TransferRequest::WRITE;
        entries[i].length = kDataLength;
        entries[i].source = addr + i * kDataLength;
        entries[i].target_id = segment_id;
        entries[i].target_offset = remote_base + kPayload + i * kDataLength;
    }
    auto batch_id = engine->allocateBatchID(kTaskCount);
    ASSERT_TRUE(engine->submitTransfer(batch_id, entries).ok());

    transfer_engine_t c_engine = engine.get();
    transfer_status_t status{};
    do {
        ASSERT_EQ(getBatchTransferStatus(c_engine, batch_id, &status), 0);
        ASSERT_NE(status.status, STATUS_FAILED);
    } while (status.status != STATUS_COMPLETED);
    EXPECT_EQ(status.transferred_bytes, kPayload);
    EXPECT_EQ(0, memcmp(addr, addr + kPayload, kPayload));

    const int kInvalidArgument =
        static_cast<int>(Status::Code::kInvalidArgument);
    EXPECT_EQ(getBatchTransferStatus(nullptr, batch_id, &status),
              kInvalidArgument);
    EXPECT_EQ(getBatchTransferStatus(c_engine, INVALID_BATCH, &status),
              kInvalidArgument);
    EXPECT_EQ(getBatchTransferStatus(c_engine, 0, &status), kInvalidArgument);
    EXPECT_EQ(getBatchTransferStatus(c_engine, batch_id, nullptr),
              kInvalidArgument);

    {
        auto freed = engine->freeBatchID(batch_id);
        ASSERT_TRUE(freed.ok() || freed.IsBatchCleanupDeferred());
    }
    ASSERT_EQ(engine->unregisterLocalMemory(addr), 0);
    numa_free(addr, ram_buffer_size);
}

// Many small requests over several I/O threads: a lane that finishes starts
// the next queued request on its own thread, so this runs that path across
// threads and checks every byte.
TEST_F(TCPTransportTest, ManySmallTransfersOnSeveralIoThreads) {
    const size_t kBlock = 64 * 1024;
    const size_t kCount = 512;
    const size_t kTotal = kBlock * kCount;
    const size_t ram_buffer_size = 3 * kTotal;
    ASSERT_EQ(setenv("MC_NUM_TCP_IO_THREADS", "4", 1), 0);
    // disable topology auto discovery for testing.
    auto engine = std::make_unique<TransferEngine>(false);
    auto hostname_port = parseHostNameWithPort(local_server_name);
    auto rc = engine->init(metadata_server, local_server_name,
                           hostname_port.first.c_str(), hostname_port.second);
    auto *xport = engine->installTransport("tcp", nullptr);
    unsetenv("MC_NUM_TCP_IO_THREADS");
    ASSERT_EQ(rc, 0);
    ASSERT_NE(xport, nullptr);

    auto *addr = (uint8_t *)allocateMemoryPool(ram_buffer_size, 0, false);
    ASSERT_EQ(engine->registerLocalMemory(addr, ram_buffer_size, "cpu:0"), 0);
    for (size_t offset = 0; offset < kTotal; ++offset)
        addr[offset] = 'a' + lrand48() % 26;

    auto segment_id = engine->openSegment(local_server_name);
    auto segment_desc = engine->getMetadata()->getSegmentDescByID(segment_id);
    uint64_t remote_base = (uint64_t)segment_desc->buffers[0].addr;

    auto run = [&](TransferRequest::OpCode opcode, uint8_t *local,
                   uint64_t remote) {
        std::vector<TransferRequest> entries(kCount);
        for (size_t i = 0; i < kCount; ++i) {
            entries[i].opcode = opcode;
            entries[i].length = kBlock;
            entries[i].source = local + i * kBlock;
            entries[i].target_id = segment_id;
            entries[i].target_offset = remote + i * kBlock;
        }
        auto batch_id = engine->allocateBatchID(kCount);
        ASSERT_TRUE(engine->submitTransfer(batch_id, entries).ok());
        for (size_t i = 0; i < kCount; ++i) {
            TransferStatus status;
            do {
                ASSERT_TRUE(
                    engine->getTransferStatus(batch_id, i, status).ok());
                ASSERT_NE(status.s, TransferStatusEnum::FAILED);
            } while (status.s != TransferStatusEnum::COMPLETED);
        }
        auto freed = engine->freeBatchID(batch_id);
        ASSERT_TRUE(freed.ok() || freed.IsBatchCleanupDeferred());
    };
    run(TransferRequest::WRITE, addr, remote_base + kTotal);
    run(TransferRequest::READ, addr + 2 * kTotal, remote_base + kTotal);
    EXPECT_EQ(0, memcmp(addr, addr + 2 * kTotal, kTotal));

    ASSERT_EQ(engine->unregisterLocalMemory(addr), 0);
    numa_free(addr, ram_buffer_size);
}

}  // namespace mooncake

int main(int argc, char **argv) {
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
