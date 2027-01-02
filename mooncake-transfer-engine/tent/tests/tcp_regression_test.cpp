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

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <future>
#include <limits>
#include <mutex>
#include <new>
#include <endian.h>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "tent/common/config.h"
#include "tent/runtime/control_plane.h"
#include "tent/runtime/transfer_engine_impl.h"
#include "tent/transport/tcp/tcp_transport.h"

namespace mooncake {
class TransferEngineImplTestPeer {
   public:
    static std::shared_ptr<tent::ControlService> metadata(
        tent::TransferEngineImpl& engine) {
        return engine.metadata_;
    }
};
}  // namespace mooncake

namespace {
thread_local size_t fail_allocation_size = 0;
std::atomic<int> injected_failures{0};
}  // namespace

// Inject the worker's SendData allocation. Also prevent a regressed size guard
// from allocating a multi-GiB payload or reading beyond the small test buffer.
[[gnu::noinline]] void* operator new(size_t size) {
    if ((size && size == fail_allocation_size) ||
        size > mooncake::tent::kTcpMaxReadBytes) {
        fail_allocation_size = 0;
        ++injected_failures;
        throw std::bad_alloc();
    }
    if (void* ptr = std::malloc(size ? size : 1)) return ptr;
    throw std::bad_alloc();
}
[[gnu::noinline]] void operator delete(void* ptr) noexcept { std::free(ptr); }
[[gnu::noinline]] void operator delete(void* ptr, size_t) noexcept {
    std::free(ptr);
}
// Pair the nothrow form too: GoogleTest uses it for temporary buffers under
// ASan.
[[gnu::noinline]] void* operator new(size_t size,
                                     const std::nothrow_t&) noexcept {
    try {
        return ::operator new(size);
    } catch (const std::bad_alloc&) {
        return nullptr;
    }
}
[[gnu::noinline]] void operator delete(void* ptr,
                                       const std::nothrow_t&) noexcept {
    ::operator delete(ptr);
}

namespace mooncake::tent {
class TcpTransportTestPeer {
   public:
    static void arm(TcpTransport& tcp, size_t size) {
        tcp.thread_pool_->enqueue([size] { fail_allocation_size = size; })
            .get();
    }
    static void drain(TcpTransport& tcp) {
        tcp.thread_pool_->enqueue([] {}).get();
    }
    static void enableRetry(TcpTransport& tcp) {
        tcp.params_.max_retry_count = 1;
        tcp.params_.retry_base_delay_ms = 10000;
    }
    static bool waitForBackoff(TcpTransport& tcp) {
        std::unique_lock<std::mutex> lock(tcp.backoff_mutex_);
        return tcp.backoff_cv_.wait_for(lock, std::chrono::seconds(5), [&] {
            return tcp.backoff_wait_count_ != 0;
        });
    }
    static void failSecondEnqueue(TcpTransport& tcp) {
        tcp.enqueue_hook_for_test_ = [](size_t index) {
            if (index == 1) throw std::bad_alloc();
        };
    }
};

namespace {
using namespace std::chrono_literals;

class ControlledTcp : public TcpTransport {
   public:
    bool pause = false;
    TcpSubBatch* last_batch = nullptr;
    std::promise<void> entered, resume;
    std::shared_future<void> resumed = resume.get_future().share();
    std::weak_ptr<int> callback_lifetime;

    Status submitTransferTasks(SubBatchRef batch,
                               const std::vector<Request>& requests) override {
        last_batch = static_cast<TcpSubBatch*>(batch);
        auto notify = batch->notify_progress;
        if (pause) {
            auto marker = std::make_shared<int>(0);
            callback_lifetime = marker;
            batch->notify_progress = [this, marker, notify](BatchID id) {
                // Stack copies keep the test itself safe on the old version.
                auto wait = resumed;
                auto callback = notify;
                entered.set_value();
                wait.wait();
                if (callback) callback(id);
            };
        }
        auto status = TcpTransport::submitTransferTasks(batch, requests);
        batch->notify_progress = std::move(notify);
        return status;
    }
};

class TcpRegression : public testing::Test {
   protected:
    std::array<char, 8192> data{};
    std::unique_ptr<TransferEngineImpl> engine;
    std::shared_ptr<ControlledTcp> tcp;
    std::shared_ptr<ControlService> metadata;

    void SetUp() override {
        auto config = std::make_shared<Config>();
        config->set("metadata_type", "p2p");
        config->set("metadata_servers", "");
        config->set("rpc_server_hostname", "127.0.0.1");
        config->set("rpc_server_port", "0");
        config->set("rpc_server_threads", 2);
        config->set("enable_progress_worker", true);
        config->set("enable_auto_failover_on_poll", false);
        config->set("transports/tcp/enable", true);
        config->set("transports/rdma/enable", false);
        config->set("transports/shm/enable", false);
        config->set("transports/tcp/max_concurrent_tasks", 1);
        config->set("transports/tcp/max_retry_count", 0);
        config->set("transports/tcp/allow_unsafe_legacy_data_rpc", true);
        engine = std::make_unique<TransferEngineImpl>(config);
        ASSERT_TRUE(engine->available());
        tcp = std::make_shared<ControlledTcp>();
        metadata = ::mooncake::TransferEngineImplTestPeer::metadata(*engine);
        auto name = engine->getSegmentName();
        // Drop the engine-owned TCP transport first; its destructor closes the
        // shared registry. Install the controlled replacement on the same
        // RPC-facing ControlService so both v1 and v2 exercise real leases.
        engine->swapTransportForTest(TCP, tcp);
        ASSERT_TRUE(tcp->install(name, metadata, nullptr, config).ok());
        ASSERT_TRUE(engine->registerLocalMemory(data.data(), data.size()).ok());
    }

    void TearDown() override {
        if (tcp) {
            tcp->resume.set_value();
            EXPECT_TRUE(tcp->quiesce().ok());
        }
        if (engine && engine->available()) {
            EXPECT_TRUE(
                engine->unregisterLocalMemory(data.data(), data.size()).ok());
        }
        if (tcp) {
            EXPECT_TRUE(tcp->uninstall().ok());
        }
    }

    Request writeRequest(size_t length = 16) {
        Request request{};
        request.opcode = Request::WRITE;
        request.source = data.data();
        request.target_id = LOCAL_SEGMENT_ID;
        request.target_offset = reinterpret_cast<uint64_t>(data.data() + 4096);
        request.length = length;
        request.transport_hint = TCP;
        return request;
    }

    void checkImmediateFree(TransferStatusEnum expected) {
        tcp->pause = true;
        auto batch = engine->allocateBatch(1);
        ASSERT_TRUE(engine->submitTransfer(batch, {writeRequest()}).ok());
        auto entered = tcp->entered.get_future();
        ASSERT_EQ(entered.wait_for(5s), std::future_status::ready);
        TransferStatus status{};
        EXPECT_TRUE(engine->getTransferStatus(batch, status).ok());
        EXPECT_EQ(status.s, expected);
        EXPECT_TRUE(engine->freeBatch(batch).ok());
        EXPECT_EQ(engine->aliveBatchCountForTest(), 0u);
        EXPECT_FALSE(tcp->callback_lifetime.expired());
        // TearDown releases and joins the worker before destroying the engine.
    }
};

TEST_F(TcpRegression, SuccessfulTerminalAllowsImmediateFreeBatch) {
    checkImmediateFree(COMPLETED);
}

TEST_F(TcpRegression, FailedTerminalAllowsImmediateFreeBatch) {
    ASSERT_TRUE(metadata->segmentManager()
                    .updateLocal([](SegmentDesc& desc) {
                        desc.rpc_server_addr.clear();
                        return Status::OK();
                    })
                    .ok());
    checkImmediateFree(FAILED);
}

TEST_F(TcpRegression, WorkerThrowFailsBatchAndNextRequestCompletes) {
    std::fill_n(data.data(), 4096, 'W');
    injected_failures = 0;
    // libstdc++ reserve(n) allocates n + one terminating byte.
    TcpTransportTestPeer::arm(*tcp, kTcpDataV2HeaderBytes + 4096 + 1);
    for (auto expected : {FAILED, COMPLETED}) {
        auto batch = engine->allocateBatch(1);
        ASSERT_TRUE(engine->submitTransfer(batch, {writeRequest(4096)}).ok());
        // A FIFO fence on the same single worker also bounds the old PENDING
        // bug.
        TcpTransportTestPeer::drain(*tcp);
        TransferStatus status{};
        ASSERT_TRUE(engine->getTransferStatus(batch, status).ok());
        EXPECT_EQ(status.s, expected);
        EXPECT_EQ(status.transferred_bytes, expected == FAILED ? 0u : 4096u);
        EXPECT_EQ(injected_failures.load(), 1);
        EXPECT_EQ(data[4096], expected == FAILED ? '\0' : 'W');
        if (status.s == PENDING) {
            // Failed-test cleanup only, after the worker has returned.
            tcp->last_batch->task_list[0].status_word.store(FAILED);
        }
        EXPECT_TRUE(engine->freeBatch(batch).ok());
        EXPECT_EQ(engine->aliveBatchCountForTest(), 0u);
    }
}

TEST_F(TcpRegression, CancelQueuedWriteWhileUnregisterDrainsInFlightWrite) {
    // Block the only worker inside an RPC with an uncertain WRITE outcome.
    std::promise<void> entered, resume;
    auto resumed = resume.get_future().share();
    std::atomic<int> calls{0};
    CoroRpcAgent receiver;
    ASSERT_TRUE(
        receiver
            .registerFunction(SendDataV2,
                              [&](const auto&, auto& response) {
                                  if (++calls == 1) entered.set_value();
                                  resumed.wait_for(10s);
                                  response.clear();  // Missing acknowledgement.
                              })
            .ok());
    uint16_t port = 0;
    ASSERT_TRUE(receiver.start(port).ok());
    ASSERT_TRUE(metadata->segmentManager()
                    .updateLocal([&](SegmentDesc& desc) {
                        desc.rpc_server_addr =
                            "127.0.0.1:" + std::to_string(port);
                        return Status::OK();
                    })
                    .ok());

    // Only the first request uses this registration. The queued request
    // must not mask a missing lease on the in-flight request.
    std::array<char, 16> source{};
    auto first = writeRequest(source.size());
    first.source = source.data();
    ASSERT_TRUE(engine->registerLocalMemory(source.data(), source.size()).ok());
    Transport::SubBatchRef batch = nullptr;
    ASSERT_TRUE(tcp->allocateSubBatch(batch, 2).ok());
    ASSERT_TRUE(tcp->submitTransferTasks(batch, {first, writeRequest()}).ok());
    EXPECT_EQ(entered.get_future().wait_for(5s), std::future_status::ready);
    EXPECT_TRUE(tcp->freeSubBatch(batch).IsInvalidArgument());
    EXPECT_TRUE(tcp->cancelTransferTask(batch, 0).ok());
    EXPECT_TRUE(tcp->cancelTransferTask(batch, 1).ok());

    auto removing = std::async(std::launch::async, [&] {
        return engine->unregisterLocalMemory(source.data(), source.size());
    });
    auto& registry = metadata->tcpBufferRegistry();
    TcpBufferRegistry::Lease probe;
    const auto deadline = std::chrono::steady_clock::now() + 5s;
    const auto addr = reinterpret_cast<uint64_t>(source.data());
    while (std::chrono::steady_clock::now() < deadline &&
           registry.acquireLocal(addr, source.size(), &probe).ok()) {
        probe.reset();
        std::this_thread::yield();
    }
    EXPECT_TRUE(registry.acquireLocal(addr, source.size(), &probe)
                    .IsAddressNotRegistered());
    probe.reset();
    EXPECT_EQ(removing.wait_for(30ms), std::future_status::timeout);
    resume.set_value();
    TcpTransportTestPeer::drain(*tcp);
    EXPECT_TRUE(removing.get().ok());
    TransferStatus status{};
    EXPECT_TRUE(tcp->getTransferStatus(batch, 0, status).IsRpcServiceError());
    EXPECT_EQ(status.s, FAILED);
    EXPECT_TRUE(tcp->getTransferStatus(batch, 1, status).ok());
    EXPECT_EQ(status.s, CANCELED);
    EXPECT_EQ(status.transferred_bytes, 0u);
    EXPECT_EQ(calls.load(), 1);
    EXPECT_TRUE(tcp->freeSubBatch(batch).ok());
    EXPECT_TRUE(receiver.stop().ok());
}

TEST_F(TcpRegression, CancelWakesRetryBackoff) {
    TcpTransportTestPeer::enableRetry(*tcp);
    // Stale metadata forces a retry without a second server or a port race.
    ASSERT_TRUE(
        metadata->segmentManager()
            .updateLocal([](SegmentDesc& desc) {
                std::get<MemorySegmentDesc>(desc.detail).transport_attrs[TCP] =
                    encodeTcpProcessAttr(makeTcpProcessIdentity());
                return Status::OK();
            })
            .ok());
    auto batch = engine->allocateBatch(1);
    auto request = writeRequest();
    request.opcode = Request::READ;
    ASSERT_TRUE(engine->submitTransfer(batch, {request}).ok());
    EXPECT_TRUE(TcpTransportTestPeer::waitForBackoff(*tcp));
    auto start = std::chrono::steady_clock::now();
    EXPECT_TRUE(engine->cancelTransfer(batch, 0).ok());
    TcpTransportTestPeer::drain(*tcp);
    EXPECT_LT(std::chrono::steady_clock::now() - start, 2s);
    TransferStatus status{};
    EXPECT_TRUE(engine->getTransferStatus(batch, 0, status).ok());
    EXPECT_EQ(status.s, CANCELED);
    EXPECT_TRUE(engine->freeBatch(batch).ok());
}

TEST_F(TcpRegression, PartialEnqueueFailureRollsBackWithoutSending) {
    Transport::SubBatchRef batch = nullptr;
    ASSERT_TRUE(tcp->allocateSubBatch(batch, 3).ok());
    auto request = writeRequest();
    ASSERT_TRUE(tcp->submitTransferTasks(batch, {request}).ok());
    TcpTransportTestPeer::drain(*tcp);
    data[0] = 'X';
    auto invalid = request;
    invalid.length = 0;
    EXPECT_TRUE(tcp->submitTransferTasks(batch, {request, invalid})
                    .IsInvalidArgument());
    invalid = request;
    invalid.source = data.data() + data.size() - 1;
    EXPECT_TRUE(tcp->submitTransferTasks(batch, {request, invalid})
                    .IsAddressNotRegistered());
    TcpTransportTestPeer::failSecondEnqueue(*tcp);
    EXPECT_TRUE(
        tcp->submitTransferTasks(batch, {request, request}).IsInternalError());
    TcpTransportTestPeer::drain(*tcp);
    EXPECT_EQ(batch->size(), 1u);
    EXPECT_EQ(data[4096], '\0');
    EXPECT_TRUE(tcp->freeSubBatch(batch).ok());
}

TEST_F(TcpRegression, ServerChecksEveryRegistrationPermission) {
    ASSERT_TRUE(engine->unregisterLocalMemory(data.data(), data.size()).ok());
    for (auto permission :
         {kLocalReadWrite, kGlobalReadOnly, kGlobalReadWrite}) {
        ASSERT_TRUE(
            engine->registerLocalMemory(data.data(), data.size(), permission)
                .ok());
        for (auto opcode : {Request::READ, Request::WRITE}) {
            SCOPED_TRACE(testing::Message() << permission << "/" << opcode);
            data.fill('R');
            std::array<char, 8192> local;
            local.fill('L');
            const bool allowed =
                permission == kGlobalReadWrite ||
                (permission == kGlobalReadOnly && opcode == Request::READ);
            auto call = opcode == Request::READ ? ControlClient::recvData
                                                : ControlClient::sendData;
            // Direct RPC bypasses client-side registration/routing policy.
            auto status = call(engine->getSegmentName(),
                               reinterpret_cast<uint64_t>(data.data()),
                               local.data(), local.size());
            EXPECT_EQ(status.ok(), allowed) << status.ToString();
            if (!allowed) {
                EXPECT_NE(status.ToString().find("permission denied"),
                          std::string::npos);
            }
            const char remote_value =
                allowed && opcode == Request::WRITE ? 'L' : 'R';
            const char local_value =
                allowed && opcode == Request::READ ? 'R' : 'L';
            EXPECT_TRUE(std::all_of(data.begin(), data.end(),
                                    [=](char c) { return c == remote_value; }));
            EXPECT_TRUE(std::all_of(local.begin(), local.end(),
                                    [=](char c) { return c == local_value; }));
        }
        ASSERT_TRUE(
            engine->unregisterLocalMemory(data.data(), data.size()).ok());
    }
    ASSERT_TRUE(engine->registerLocalMemory(data.data(), data.size()).ok());
}

TEST_F(TcpRegression, PayloadCapsRejectBeforeAllocationOrDataRpc) {
    CoroRpcAgent receiver;
    std::atomic<int> calls{0};
    for (auto id : {SendData, RecvData}) {
        ASSERT_TRUE(
            receiver.registerFunction(id, [&](const auto&, auto&) { ++calls; })
                .ok());
    }
    uint16_t port = 0;
    ASSERT_TRUE(receiver.start(port).ok());
    auto address = "127.0.0.1:" + std::to_string(port);
    ASSERT_TRUE(ControlClient::sendData(address, 0, data.data(), 1).ok());
    ASSERT_EQ(calls.load(), 1);
    calls = 0;
    injected_failures = 0;
    for (auto opcode : {Request::READ, Request::WRITE}) {
        const size_t v1_cap =
            opcode == Request::READ ? kTcpMaxReadBytes : kTcpMaxWriteBytes;
        for (size_t length : {v1_cap + 1, std::numeric_limits<size_t>::max()}) {
            auto call = opcode == Request::READ ? ControlClient::recvData
                                                : ControlClient::sendData;
            EXPECT_NO_THROW({
                EXPECT_TRUE(call(address,
                                 reinterpret_cast<uint64_t>(data.data()),
                                 data.data(), length)
                                .IsInvalidArgument());
            });
        }
    }
    const TcpDataPlaneIdentity identity{{1, 1}, 1};
    for (size_t length :
         {kTcpMaxWriteV2Bytes + 1, std::numeric_limits<size_t>::max()}) {
        EXPECT_TRUE(ControlClient::sendDataV2(
                        address, reinterpret_cast<uint64_t>(data.data()),
                        data.data(), length, identity)
                        .IsInvalidArgument());
    }
    for (size_t length :
         {kTcpMaxReadBytes + 1, std::numeric_limits<size_t>::max()}) {
        EXPECT_TRUE(ControlClient::recvDataV2(
                        address, reinterpret_cast<uint64_t>(data.data()),
                        data.data(), length, identity)
                        .IsInvalidArgument());
    }
    EXPECT_EQ(injected_failures.load(), 0);
    EXPECT_EQ(calls.load(), 0);
    EXPECT_EQ(kTcpMaxWriteBytes + sizeof(XferDataDesc),
              std::numeric_limits<uint32_t>::max());
    EXPECT_EQ(kTcpMaxWriteV2Bytes + kTcpDataV2HeaderBytes,
              std::numeric_limits<uint32_t>::max());
    EXPECT_EQ(tcpMaxTransferBytes(Request::WRITE), kTcpMaxWriteV2Bytes);
    EXPECT_EQ(tcpMaxTransferBytes(Request::READ), kTcpMaxReadBytes);
    EXPECT_TRUE(receiver.stop().ok());
}

TEST_F(TcpRegression, MalformedWriteLengthCannotOverflowOrModifyTarget) {
    data.fill('T');
    const auto original = data;
    CoroRpcAgent rpc;
    for (size_t length : {size_t{1}, kTcpMaxWriteBytes + 1,
                          std::numeric_limits<size_t>::max()}) {
        XferDataDesc header{htole64(reinterpret_cast<uint64_t>(data.data())),
                            htole64(length)};
        std::string request(reinterpret_cast<char*>(&header), sizeof(header));
        std::string response;
        ASSERT_TRUE(
            rpc.call(engine->getSegmentName(), SendData, request, response)
                .ok());
        EXPECT_EQ(response, "SendData failed: invalid request size");
        EXPECT_EQ(data, original);
    }
}

}  // namespace
}  // namespace mooncake::tent
