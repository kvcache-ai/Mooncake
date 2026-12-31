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
// ---------------------------------------------------------------------------
// End-to-end failover test: drives the real TransferEngineImpl through
// submitTransfer() / getTransferStatus() / resubmitTransferTask() by swapping
// two FakeTransports into the engine's transport_list_ and wrapping the
// primary one in a FaultProxyTransport.
//
// ---------------------------------------------------------------------------
// Scenarios:
//   P0: Primary succeeds at submit but getTransferStatus reports FAILED
//       (simulates WC error / QP error / peer drop mid-transfer).
//       -> engine must failover to the secondary and succeed.
//
//   S*: Primary fails synchronously inside submitTransferTasks() (simulates
//       e.g. NVLink IPC relocation failure). The engine must fail the task
//       over to the secondary transport instead of terminal-failing it with
//       type=UNSPEC. Derived (merged) alias tasks follow their owner.
// ---------------------------------------------------------------------------

#include <gtest/gtest.h>
#include <sys/mman.h>

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <memory>
#include <set>
#include <string>
#include <thread>
#include <tuple>
#include <utility>
#include <vector>

#include "tent/common/config.h"
#include "tent/common/config_lifecycle.h"
#include "tent/common/types.h"
#include "tent/runtime/control_plane.h"
#include "tent/runtime/proxy_manager.h"
#include "tent/runtime/segment.h"
#include "tent/runtime/transfer_engine_impl.h"
#include "tent/runtime/transport.h"
#include "tent/transport/fault_proxy/fault_proxy_transport.h"

namespace mooncake {

class TransferEngineImplTestPeer {
   public:
    static tent::SelectionResult route(tent::TransferEngineImpl& engine,
                                       const tent::Request& request) {
        return engine.getTransportType(request);
    }

    static tent::Status setCachedPeerBufferToMlu(
        tent::TransferEngineImpl& engine, tent::SegmentID peer,
        uint64_t address, size_t length) {
        tent::SegmentDescRef pin;
        return engine.metadata_->segmentManager().withCachedSegment(
            peer, pin, [&](tent::SegmentDesc* desc) {
                auto* buffer = desc->findBuffer(address, length);
                if (!buffer)
                    return tent::Status::InvalidArgument("missing buffer");
                buffer->location = "mlu:0";
                auto& topology =
                    std::get<tent::MemorySegmentDesc>(desc->detail).topology;
                topology.mem_list_.push_back(
                    {"mlu:0", "", tent::Topology::MEM_MLU, 0, {}});
                return tent::Status::OK();
            });
    }

    static tent::Status submitRequiringPostSubmitCancellation(
        tent::TransferEngineImpl& engine, tent::BatchID batch_id,
        const std::vector<tent::Request>& requests) {
        return engine.submitTransferRequiringPostSubmitCancellation(batch_id,
                                                                    requests);
    }
    // Exercise strict runtime logic with fakes, independently of CUDA startup.
    static void setMnnvlOptions(tent::TransferEngineImpl& engine, bool strict,
                                bool egm = true) {
        engine.mnnvl_config_.require_fabric = strict;
        engine.mnnvl_config_.egm_enabled = egm;
    }
    static std::shared_ptr<tent::ControlService> metadata(
        tent::TransferEngineImpl& engine) {
        return engine.metadata_;
    }
    static tent::Status clearFabricTag(tent::TransferEngineImpl& engine) {
        return engine.metadata_->segmentManager().updateLocal(
            [](tent::SegmentDesc& segment) {
                for (auto& buffer :
                     std::get<tent::MemorySegmentDesc>(segment.detail).buffers)
                    buffer.mnnvl_handle.clear();
                return tent::Status::OK();
            });
    }
};

namespace tent {
namespace {

// ---------------------------------------------------------------------------
// FakeTransport: declares itself capable of dram_to_dram, records itself in
// BufferDesc::transports under a configurable slot, and always completes
// transfers. Enough to satisfy checkAvailability() + resolveTransport() in
// TransferEngineImpl.
// ---------------------------------------------------------------------------

class FakeSubBatch : public Transport::SubBatch {
   public:
    size_t size() const override { return task_count; }
    size_t task_count = 0;
    std::vector<Request> requests;
    std::vector<TransferStatus> statuses;
    std::vector<int> poll_counts;
};

class FakeTransport : public Transport {
   public:
    using StatusFactory = std::function<TransferStatus(const Request&)>;
    using PollStatusFactory =
        std::function<TransferStatus(const Request&, int)>;

    explicit FakeTransport(TransportType self_type,
                           StatusFactory status_factory = {},
                           PollStatusFactory poll_status_factory = {},
                           bool force_submit_fail = false,
                           bool cancellation_supported = true)
        : self_type_(self_type),
          status_factory_(std::move(status_factory)),
          poll_status_factory_(std::move(poll_status_factory)),
          force_submit_fail_(force_submit_fail),
          cancellation_supported_(cancellation_supported) {
        caps.dram_to_dram = true;  // so checkAvailability returns true
        caps.suppress_staged_write_replay = self_type == BAREX;
    }

    std::atomic<int> install_calls{0};
    std::atomic<int> submit_calls{0};
    // Number of individual requests handed to submitTransferTasks().
    std::atomic<int> submitted_request_count{0};
    std::atomic<int> status_calls{0};
    std::atomic<int> cancel_calls{0};
    std::atomic<int> add_mem_calls{0};
    mutable std::atomic<int> stream_wait_validate_calls{0};
    std::atomic<int> stream_wait_calls{0};
    std::atomic<void*> last_wait_stream{nullptr};
    bool stream_wait_supported{false};
    Status stream_wait_validate_status;
    Status stream_wait_status;

    Status install(std::string& /*local_segment_name*/,
                   std::shared_ptr<ControlService> /*metadata*/,
                   std::shared_ptr<Topology> /*local_topology*/,
                   std::shared_ptr<Config> /*conf*/ = nullptr) override {
        ++install_calls;
        return Status::OK();
    }

    Status allocateSubBatch(SubBatchRef& batch, size_t /*max_size*/) override {
        batch = new FakeSubBatch();
        return Status::OK();
    }

    Status freeSubBatch(SubBatchRef& batch) override {
        delete batch;
        batch = nullptr;
        return Status::OK();
    }

    Status submitTransferTasks(
        SubBatchRef batch, const std::vector<Request>& request_list) override {
        ++submit_calls;
        submitted_request_count += (int)request_list.size();
        if (force_submit_fail_) {
            return Status::InternalError(
                "FakeTransport forced synchronous submit failure" LOC_MARK);
        }
        auto* fb = static_cast<FakeSubBatch*>(batch);
        for (const auto& req : request_list) {
            if (status_factory_) {
                fb->statuses.push_back(status_factory_(req));
            } else {
                fb->statuses.push_back(
                    {TransferStatusEnum::COMPLETED, req.length});
            }
            fb->requests.push_back(req);
            fb->poll_counts.push_back(0);
            fb->task_count++;
        }
        return Status::OK();
    }

    Status getTransferStatus(SubBatchRef batch, int task_id,
                             TransferStatus& status) override {
        ++status_calls;
        auto* fb = static_cast<FakeSubBatch*>(batch);
        if (task_id < 0 || task_id >= (int)fb->statuses.size()) {
            return Status::InvalidArgument("bad task_id" LOC_MARK);
        }
        ++fb->poll_counts[task_id];
        if (fb->statuses[task_id].s == TransferStatusEnum::CANCELED) {
            status = fb->statuses[task_id];
        } else if (poll_status_factory_) {
            status = poll_status_factory_(fb->requests[task_id],
                                          fb->poll_counts[task_id]);
        } else {
            status = fb->statuses[task_id];
        }
        return Status::OK();
    }

    Status validateSubBatchStreamWait(SubBatchRef /*batch*/,
                                      void* /*stream*/) const override {
        ++stream_wait_validate_calls;
        if (!stream_wait_supported) {
            return Status::NotImplemented(
                "waitSubBatchOnStream not implemented" LOC_MARK);
        }
        return stream_wait_validate_status;
    }

    Status waitSubBatchOnStream(SubBatchRef /*batch*/, void* stream) override {
        ++stream_wait_calls;
        last_wait_stream.store(stream, std::memory_order_release);
        return stream_wait_status;
    }

    bool supportsCancellation() const override {
        return cancellation_supported_;
    }

    Status cancelTransferTask(SubBatchRef batch, int task_id) override {
        auto* fb = static_cast<FakeSubBatch*>(batch);
        if (task_id < 0 || task_id >= (int)fb->statuses.size()) {
            return Status::InvalidArgument("bad task_id" LOC_MARK);
        }
        ++cancel_calls;
        fb->statuses[task_id] = {TransferStatusEnum::CANCELED, 0};
        return Status::OK();
    }

    // Tag ourselves into the BufferDesc so resolveTransport() considers us.
    Status addMemoryBuffer(BufferDesc& desc,
                           const MemoryOptions& /*options*/) override {
        ++add_mem_calls;
        desc.transports.push_back(self_type_);
        return Status::OK();
    }

    Status addMemoryBuffer(std::vector<BufferDesc>& desc_list,
                           const MemoryOptions& options) override {
        for (auto& d : desc_list) {
            auto s = addMemoryBuffer(d, options);
            if (!s.ok()) return s;
        }
        return Status::OK();
    }

    Status removeMemoryBuffer(BufferDesc& /*desc*/) override {
        return Status::OK();
    }

    Status allocateLocalMemory(void** addr, size_t size,
                               MemoryOptions& /*options*/) override {
        *addr = std::malloc(size);
        if (!*addr) return Status::InternalError("malloc failed" LOC_MARK);
        return Status::OK();
    }

    Status freeLocalMemory(void* addr, size_t /*size*/) override {
        std::free(addr);
        return Status::OK();
    }

    bool warmupMemory(void* /*addr*/, size_t /*length*/) override {
        return false;  // no pinning; engine will fall back to its own path
    }

    const char* getName() const override {
        return self_type_ == RDMA ? "<fake-rdma>" : "<fake-tcp>";
    }

   private:
    TransportType self_type_;
    StatusFactory status_factory_;
    PollStatusFactory poll_status_factory_;
    bool force_submit_fail_;
    bool cancellation_supported_;
};

class FakeMnnvlTransport : public FakeTransport {
   public:
    explicit FakeMnnvlTransport(bool submit_failure = false,
                                bool poll_failure = false)
        : FakeTransport(MNNVL,
                        poll_failure ? StatusFactory([](const Request&) {
                            return TransferStatus{FAILED, 0};
                        })
                                     : StatusFactory{},
                        PollStatusFactory{}, submit_failure) {}
    bool omit_export{false};
    bool fail_registration{false};
    int removed{0};
    int allocations{0};
    Status addMemoryBuffer(BufferDesc& desc,
                           const MemoryOptions& options) override {
        if (options.perm == kLocalReadWrite) return Status::OK();
        auto status = FakeTransport::addMemoryBuffer(desc, options);
        if (!omit_export) desc.mnnvl_handle = "fake-fabric-export";
        return fail_registration
                   ? Status::InternalError("injected export failure")
                   : status;
    }
    Status removeMemoryBuffer(BufferDesc&) override {
        ++removed;
        return Status::OK();
    }
    Status allocateLocalMemory(void** addr, size_t size,
                               MemoryOptions& options) override {
        ++allocations;
        return FakeTransport::allocateLocalMemory(addr, size, options);
    }
};

class HpTcpRecoveryTransport : public FakeTransport {
   public:
    explicit HpTcpRecoveryTransport(bool permanent_failure = false)
        : FakeTransport(HP_TCP), permanent_failure_(permanent_failure) {}

    std::atomic<int> retry_calls{0};

    Status addMemoryBuffer(BufferDesc& desc,
                           const MemoryOptions& /*options*/) override {
        if (std::find(desc.transports.begin(), desc.transports.end(), HP_TCP) ==
            desc.transports.end()) {
            // HP TCP is first so an unhinted request exercises the HP TCP
            // failure classification before the fallback transport.
            desc.transports.insert(desc.transports.begin(), HP_TCP);
        }
        return Status::OK();
    }

    Status addMemoryBuffer(std::vector<BufferDesc>& desc_list,
                           const MemoryOptions& options) override {
        for (auto& desc : desc_list) {
            CHECK_STATUS(addMemoryBuffer(desc, options));
        }
        return Status::OK();
    }

    Status getTransferStatus(SubBatchRef batch, int task_id,
                             TransferStatus& status) override {
        ++status_calls;
        auto* hp_batch = static_cast<FakeSubBatch*>(batch);
        if (task_id < 0 ||
            task_id >= static_cast<int>(hp_batch->statuses.size())) {
            return Status::InvalidArgument("bad HP TCP task_id" LOC_MARK);
        }

        if (permanent_failure_) {
            status = {FAILED, 0};
            return Status::InvalidArgument(
                "HP TCP WRITE outcome is unknown" LOC_MARK);
        }
        if (retry_calls.load(std::memory_order_acquire) != 0) {
            status = {COMPLETED, hp_batch->requests[task_id].length};
            return Status::OK();
        }

        status = {FAILED, 0};
        return Status::NeedsRefreshCache(
            "remote HP TCP metadata is stale" LOC_MARK);
    }

    Status retryTransferTask(SubBatchRef batch, int task_id,
                             const Request& request) override {
        auto* hp_batch = static_cast<FakeSubBatch*>(batch);
        if (task_id < 0 ||
            task_id >= static_cast<int>(hp_batch->statuses.size())) {
            return Status::InvalidArgument("bad HP TCP retry task_id" LOC_MARK);
        }
        if (request.source != hp_batch->requests[task_id].source ||
            request.target_id != hp_batch->requests[task_id].target_id ||
            request.target_offset !=
                hp_batch->requests[task_id].target_offset ||
            request.length != hp_batch->requests[task_id].length) {
            return Status::InvalidArgument(
                "HP TCP retry changed the logical request" LOC_MARK);
        }
        ++retry_calls;
        return Status::OK();
    }

    const char* getName() const override { return "<fake-hp-tcp>"; }

   private:
    bool permanent_failure_;
};

class HpTcpStatusErrorOnceTransport : public FakeTransport {
   public:
    HpTcpStatusErrorOnceTransport() : FakeTransport(HP_TCP) {}

    Status getTransferStatus(SubBatchRef batch, int task_id,
                             TransferStatus& status) override {
        if (poll_count_.fetch_add(1, std::memory_order_relaxed) == 0) {
            // Deliberately leave status untouched: Transport does not promise
            // a valid output when it returns an error.
            return Status::InternalError(
                "injected HP TCP status poll failure" LOC_MARK);
        }
        return FakeTransport::getTransferStatus(batch, task_id, status);
    }

   private:
    std::atomic<int> poll_count_{0};
};

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

std::shared_ptr<Config> makeMinimalP2PConfig() {
    auto cfg = std::make_shared<Config>();
    // p2p metadata avoids needing an external redis/etcd/http server.
    cfg->set("metadata_type", "p2p");
    cfg->set("metadata_servers", "");
    cfg->set("rpc_server_hostname", "127.0.0.1");
    cfg->set("rpc_server_port", "0");
    cfg->set("log_level", "warning");
    cfg->set("merge_requests", false);

    // Disable every real transport. We'll inject fakes into the slots we care
    // about via swapTransportForTest.
    cfg->set("transports/tcp/enable", false);
    cfg->set("transports/shm/enable", false);
    cfg->set("transports/rdma/enable", false);
    cfg->set("transports/io_uring/enable", false);
    cfg->set("transports/nvlink/enable", false);
    cfg->set("transports/mnnvl/enable", false);
    cfg->set("transports/gds/enable", false);
    cfg->set("transports/ascend_direct/enable", false);

    // Keep failover limit at default (3) but make it explicit.
    cfg->set("max_failover_attempts", 3);
    return cfg;
}

// Wait for a task to leave PENDING. Bounded so tests fail fast.
TransferStatus pollUntilDone(
    TransferEngineImpl& engine, BatchID batch_id, size_t task_id,
    std::chrono::milliseconds timeout = std::chrono::milliseconds(2000)) {
    TransferStatus ts{};
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        ts = {};
        auto s = engine.getTransferStatus(batch_id, task_id, ts);
        if (!s.ok()) {
            ADD_FAILURE() << "getTransferStatus returned error: "
                          << s.ToString();
            return ts;
        }
        if (ts.s == TransferStatusEnum::COMPLETED ||
            ts.s == TransferStatusEnum::FAILED) {
            return ts;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }
    return ts;
}

struct HpTcpRecoveryBatch {
    std::shared_ptr<HpTcpRecoveryTransport> hp_tcp;
    std::shared_ptr<FakeTransport> fallback_tcp;
    std::vector<uint8_t> buffer;
    BatchID batch_id{0};
};

void submitHpTcpRecoveryBatch(TransferEngineImpl& engine,
                              HpTcpRecoveryBatch& batch,
                              bool permanent_failure = false) {
    batch.hp_tcp = std::make_shared<HpTcpRecoveryTransport>(permanent_failure);
    batch.fallback_tcp = std::make_shared<FakeTransport>(TCP);

    std::string segment_name = engine.getSegmentName();
    ASSERT_TRUE(batch.hp_tcp->install(segment_name, nullptr, nullptr).ok());
    ASSERT_TRUE(
        batch.fallback_tcp->install(segment_name, nullptr, nullptr).ok());
    engine.swapTransportForTest(HP_TCP, batch.hp_tcp);
    engine.swapTransportForTest(TCP, batch.fallback_tcp);

    batch.buffer.assign(4096, 0xA5);
    ASSERT_TRUE(
        engine.registerLocalMemory(batch.buffer.data(), batch.buffer.size())
            .ok());
    batch.batch_id = engine.allocateBatch(1);
    ASSERT_NE(batch.batch_id, static_cast<BatchID>(0));

    Request request;
    request.opcode = Request::WRITE;
    request.source = batch.buffer.data();
    request.target_id = LOCAL_SEGMENT_ID;
    request.target_offset = reinterpret_cast<uint64_t>(batch.buffer.data());
    request.length = batch.buffer.size();
    ASSERT_TRUE(engine.submitTransfer(batch.batch_id, {request}).ok());
}

void releaseHpTcpRecoveryBatch(TransferEngineImpl& engine,
                               HpTcpRecoveryBatch& batch) {
    EXPECT_TRUE(engine.freeBatch(batch.batch_id).ok());
    EXPECT_TRUE(
        engine.unregisterLocalMemory(batch.buffer.data(), batch.buffer.size())
            .ok());
}

struct CorruptedRdmaBatch {
    std::shared_ptr<FakeTransport> fake_rdma;
    std::shared_ptr<FakeTransport> fake_tcp;
    std::vector<uint8_t> buf;
    BatchID batch_id{0};
};

void submitCorruptedRdmaBatch(TransferEngineImpl& engine,
                              CorruptedRdmaBatch& batch, uint8_t fill) {
    batch.fake_rdma = std::make_shared<FakeTransport>(RDMA);
    batch.fake_tcp = std::make_shared<FakeTransport>(TCP);

    FaultPolicy rdma_policy;
    rdma_policy.status_corrupt_rate = 1.0;
    auto proxied_rdma =
        std::make_shared<FaultProxyTransport>(batch.fake_rdma, rdma_policy);

    std::string seg_name = engine.getSegmentName();
    ASSERT_TRUE(proxied_rdma->install(seg_name, nullptr, nullptr).ok());
    ASSERT_TRUE(batch.fake_tcp->install(seg_name, nullptr, nullptr).ok());

    engine.swapTransportForTest(RDMA, proxied_rdma);
    engine.swapTransportForTest(TCP, batch.fake_tcp);

    constexpr size_t kBufLen = 4096;
    batch.buf.assign(kBufLen, fill);
    ASSERT_TRUE(engine.registerLocalMemory(batch.buf.data(), kBufLen).ok());

    batch.batch_id = engine.allocateBatch(8);
    ASSERT_NE(batch.batch_id, (BatchID)0);

    Request req;
    req.opcode = Request::WRITE;
    req.source = batch.buf.data();
    req.target_id = LOCAL_SEGMENT_ID;
    req.target_offset = reinterpret_cast<uint64_t>(batch.buf.data());
    req.length = kBufLen;

    ASSERT_TRUE(engine.submitTransfer(batch.batch_id, {req}).ok());
}

// ---------------------------------------------------------------------------
// P0: Completion reports FAILED (simulates WC error / QP error / peer drop
// mid-transfer). Engine must failover.
// ---------------------------------------------------------------------------

TEST(EngineFailoverE2E, HpTcpStaleMetadataRetriesSameTransportOnce) {
    auto config = makeMinimalP2PConfig();
    TransferEngineImpl engine(config);
    ASSERT_TRUE(engine.available());

    HpTcpRecoveryBatch batch;
    submitHpTcpRecoveryBatch(engine, batch);

    const TransferStatus final_status =
        pollUntilDone(engine, batch.batch_id, 0);
    EXPECT_EQ(final_status.s, COMPLETED);
    EXPECT_EQ(batch.hp_tcp->submit_calls.load(), 1);
    EXPECT_EQ(batch.hp_tcp->retry_calls.load(), 1);
    EXPECT_EQ(batch.fallback_tcp->submit_calls.load(), 0);

    releaseHpTcpRecoveryBatch(engine, batch);
}

// freeBatch() frees without polling only a batch whose last poll found every
// one of its current tasks terminal. After a pending poll, or after more
// tasks joined the batch, it polls again first.
TEST(EngineFailoverE2E, FreeBatchPollsAgainUnlessLastPollFoundAllTerminal) {
    auto config = makeMinimalP2PConfig();
    TransferEngineImpl engine(config);
    ASSERT_TRUE(engine.available());
    // Each task reads pending on its first poll and completed after that.
    auto transport = std::make_shared<FakeTransport>(
        TCP, FakeTransport::StatusFactory{},
        [](const Request& request, int polls) -> TransferStatus {
            if (polls <= 1) return {TransferStatusEnum::PENDING, 0};
            return {TransferStatusEnum::COMPLETED, request.length};
        });
    std::string segment_name = engine.getSegmentName();
    ASSERT_TRUE(transport->install(segment_name, nullptr, nullptr).ok());
    engine.swapTransportForTest(TCP, transport);

    std::vector<uint8_t> buffer(8 * 1024, 0);
    ASSERT_TRUE(engine.registerLocalMemory(buffer.data(), buffer.size()).ok());
    // No two of these can merge.
    auto request_at = [&](size_t i) {
        Request request;
        request.opcode = Request::WRITE;
        request.source = buffer.data() + 2 * i * 1024;
        request.target_id = LOCAL_SEGMENT_ID;
        request.target_offset =
            reinterpret_cast<uint64_t>(buffer.data() + (2 * i + 1) * 1024);
        request.length = 1024;
        return request;
    };
    const std::vector<Request> first = {request_at(0), request_at(1)};
    const std::vector<Request> second = {request_at(2), request_at(3)};
    TransferStatus overall{};

    // Last poll terminal: freed inline.
    const auto terminal = engine.allocateBatch(4);
    ASSERT_TRUE(engine.submitTransfer(terminal, first).ok());
    ASSERT_TRUE(engine.getTransferStatus(terminal, overall).ok());
    EXPECT_EQ(overall.s, PENDING);
    ASSERT_TRUE(engine.getTransferStatus(terminal, overall).ok());
    ASSERT_EQ(overall.s, COMPLETED);
    EXPECT_TRUE(engine.freeBatch(terminal).ok());
    EXPECT_FALSE(engine.getTransferStatus(terminal, overall).ok());

    // Last poll pending: polled again, which finds it done, then freed.
    const auto pending = engine.allocateBatch(4);
    ASSERT_TRUE(engine.submitTransfer(pending, first).ok());
    ASSERT_TRUE(engine.getTransferStatus(pending, overall).ok());
    EXPECT_EQ(overall.s, PENDING);
    int calls = transport->status_calls.load();
    EXPECT_TRUE(engine.freeBatch(pending).ok());
    EXPECT_GT(transport->status_calls.load(), calls);
    EXPECT_FALSE(engine.getTransferStatus(pending, overall).ok());

    // Terminal, then more tasks: polled again, as the new tasks were never
    // polled.
    const auto grown = engine.allocateBatch(4);
    ASSERT_TRUE(engine.submitTransfer(grown, first).ok());
    ASSERT_TRUE(engine.getTransferStatus(grown, overall).ok());
    ASSERT_TRUE(engine.getTransferStatus(grown, overall).ok());
    ASSERT_EQ(overall.s, COMPLETED);
    ASSERT_TRUE(engine.submitTransfer(grown, second).ok());
    calls = transport->status_calls.load();
    EXPECT_TRUE(engine.freeBatch(grown).ok());
    EXPECT_GT(transport->status_calls.load(), calls);

    EXPECT_TRUE(
        engine.unregisterLocalMemory(buffer.data(), buffer.size()).ok());
}

TEST(EngineFailoverE2E,
     PostSubmitCancellationRequirementRejectsUnsupportedTransport) {
    auto config = makeMinimalP2PConfig();
    config->set("enable_runtime_queue", true);
    config->set("runtime_queue/max_outstanding_owners", 16UL);
    config->set("runtime_queue/max_outstanding_bytes", 1UL << 20);
    config->set("runtime_queue/max_dispatch_owners", 16UL);
    config->set("runtime_queue/max_dispatch_bytes", 1UL << 20);
    config->set("runtime_queue/staging_owner_reserve", 0UL);
    config->set("runtime_queue/staging_byte_reserve", 0UL);
    TransferEngineImpl engine(config);
    ASSERT_TRUE(engine.available());

    auto transport = std::make_shared<FakeTransport>(
        TCP, FakeTransport::StatusFactory{}, FakeTransport::PollStatusFactory{},
        false, false);
    std::string segment_name = engine.getSegmentName();
    ASSERT_TRUE(transport->install(segment_name, nullptr, nullptr).ok());
    engine.swapTransportForTest(TCP, transport);

    std::vector<uint8_t> buffer(4096, 0xA5);
    ASSERT_TRUE(engine.registerLocalMemory(buffer.data(), buffer.size()).ok());
    const auto batch_id = engine.allocateBatch(1);
    ASSERT_NE(batch_id, static_cast<BatchID>(0));

    Request request;
    request.opcode = Request::WRITE;
    request.source = buffer.data();
    request.target_id = LOCAL_SEGMENT_ID;
    request.target_offset = reinterpret_cast<uint64_t>(buffer.data());
    request.length = buffer.size();

    const auto status =
        TransferEngineImplTestPeer::submitRequiringPostSubmitCancellation(
            engine, batch_id, {request});
    EXPECT_TRUE(status.IsNotImplemented()) << status.ToString();
    EXPECT_EQ(transport->submit_calls.load(), 0);
    EXPECT_TRUE(engine.freeBatch(batch_id).ok());
    EXPECT_TRUE(
        engine.unregisterLocalMemory(buffer.data(), buffer.size()).ok());
}

TEST(EngineFailoverE2E, PostSubmitCancellationRequirementPinsValidatedRoute) {
    auto config = makeMinimalP2PConfig();
    config->set("enable_runtime_queue", true);
    config->set("runtime_queue/max_outstanding_owners", 16UL);
    config->set("runtime_queue/max_outstanding_bytes", 1UL << 20);
    config->set("runtime_queue/max_dispatch_owners", 1UL);
    config->set("runtime_queue/max_dispatch_bytes", 1UL << 20);
    config->set("runtime_queue/staging_owner_reserve", 0UL);
    config->set("runtime_queue/staging_byte_reserve", 0UL);
    TransferEngineImpl engine(config);
    ASSERT_TRUE(engine.available());

    auto transport = std::make_shared<FakeTransport>(TCP);
    std::string segment_name = engine.getSegmentName();
    ASSERT_TRUE(transport->install(segment_name, nullptr, nullptr).ok());
    engine.swapTransportForTest(TCP, transport);

    std::vector<uint8_t> buffer(4096, 0xA5);
    ASSERT_TRUE(engine.registerLocalMemory(buffer.data(), buffer.size()).ok());
    const auto batch_id = engine.allocateBatch(1);
    ASSERT_NE(batch_id, static_cast<BatchID>(0));

    Request request;
    request.opcode = Request::WRITE;
    request.source = buffer.data();
    request.target_id = LOCAL_SEGMENT_ID;
    request.target_offset = reinterpret_cast<uint64_t>(buffer.data());
    request.length = buffer.size();

    ASSERT_TRUE(
        TransferEngineImplTestPeer::submitRequiringPostSubmitCancellation(
            engine, batch_id, {request})
            .ok());
    EXPECT_EQ(transport->submit_calls.load(), 1);
    TransferStatus status;
    ASSERT_TRUE(engine.getTransferStatus(batch_id, 0, status).ok());
    EXPECT_EQ(status.s, COMPLETED);
    EXPECT_TRUE(engine.freeBatch(batch_id).ok());
    EXPECT_TRUE(
        engine.unregisterLocalMemory(buffer.data(), buffer.size()).ok());
}

class BarexUncertainWriteTransport : public FakeTransport {
   public:
    BarexUncertainWriteTransport() : FakeTransport(BAREX) {}

    Status getTransferStatus(SubBatchRef batch, int task_id,
                             TransferStatus& result) override {
        CHECK_STATUS(FakeTransport::getTransferStatus(batch, task_id, result));
        result = {FAILED, 0};
        const auto& req = static_cast<FakeSubBatch*>(batch)->requests[task_id];
        if (req.opcode == Request::WRITE)
            return Status::RpcServiceError("BareX WRITE outcome is unknown");
        return Status::OK();
    }
};

TEST(EngineFailoverE2E, BarexRequiresRegisteredSource) {
    for (bool legacy : {false, true}) {
        auto conf = makeMinimalP2PConfig();
        conf->set("use_legacy_transport_selection", legacy);
        char data[128]{};
        TransferEngineImpl engine(conf);
        for (auto type : {BAREX, RDMA})
            engine.swapTransportForTest(type,
                                        std::make_shared<FakeTransport>(type));
        MemoryOptions opts;
        opts.type = RDMA;
        ASSERT_TRUE(engine.registerLocalMemory({data}, {64}, opts).ok());
        ASSERT_TRUE(engine.registerLocalMemory(data + 64, 64).ok());
        Request req{Request::WRITE, data, LOCAL_SEGMENT_ID,
                    reinterpret_cast<uint64_t>(data + 64), 64};
        auto route = [&] {
            return TransferEngineImplTestPeer::route(engine, req).transport;
        };
        EXPECT_EQ(route(), RDMA);
        req.transport_hint = BAREX;
        EXPECT_EQ(route(), UNSPEC);
    }
}

TEST(EngineFailoverE2E, BarexUncertainWriteIsNotReplayed) {
    TransferEngineImpl engine(makeMinimalP2PConfig());
    ASSERT_TRUE(engine.available());
    auto primary = std::make_shared<BarexUncertainWriteTransport>();
    auto fallback = std::make_shared<FakeTransport>(TCP);
    engine.swapTransportForTest(BAREX, primary);
    engine.swapTransportForTest(TCP, fallback);

    char buffer[4096]{};
    ASSERT_TRUE(engine.registerLocalMemory(buffer, sizeof(buffer)).ok());
    const auto batch = engine.allocateBatch(2);
    ASSERT_NE(batch, static_cast<BatchID>(0));
    Request write{Request::WRITE, buffer, LOCAL_SEGMENT_ID,
                  reinterpret_cast<uint64_t>(buffer), sizeof(buffer)};
    write.transport_hint = BAREX;
    Request read = write;
    read.opcode = Request::READ;
    ASSERT_TRUE(engine.submitTransfer(batch, {write, read}).ok());
    ASSERT_EQ(primary->submitted_request_count.load(), 2);

    EXPECT_EQ(pollUntilDone(engine, batch, 0).s, FAILED);
    EXPECT_EQ(fallback->submitted_request_count.load(), 0);
    // The failed READ on the same route proves failover is available.
    EXPECT_EQ(pollUntilDone(engine, batch, 1).s, COMPLETED);
    EXPECT_EQ(fallback->submitted_request_count.load(), 1);

    EXPECT_TRUE(engine.freeBatch(batch).ok());
    EXPECT_TRUE(engine.unregisterLocalMemory(buffer, sizeof(buffer)).ok());
}

TEST(EngineFailoverE2E, StagingWriteProtectsPublishedChunksOnly) {
    // Only the second CROSS fails after a successful PRE. Preserve the
    // existing retry policy on transports that permit replay.
    constexpr size_t kChunk = 64;
    for (auto [type, fail_pre] : {std::pair{BAREX, true},
                                  {BAREX, false},
                                  {RDMA, false},
                                  {TCP, false}}) {
        SCOPED_TRACE(transportTypeName(type));
        uint8_t source[2 * kChunk]{}, target[2 * kChunk]{};
        const auto dest = reinterpret_cast<uint64_t>(target);
        TransferEngineImpl engine(makeMinimalP2PConfig());
        ASSERT_TRUE(engine.available());
        auto transport =
            std::make_shared<FakeTransport>(type, [&](const Request& req) {
                if (fail_pre || req.target_offset == dest + kChunk)
                    return TransferStatus{FAILED, 0};
                if (req.target_offset == dest) target[0] = 1;
                return TransferStatus{COMPLETED, req.length};
            });
        engine.swapTransportForTest(type, transport);
        ASSERT_TRUE(engine.registerLocalMemory(source, sizeof(source)).ok());
        ASSERT_TRUE(engine.registerLocalMemory(target, sizeof(target)).ok());
        TaskInfo task;
        task.staging = true;
        task.type = type;
        task.request = {Request::WRITE, source, LOCAL_SEGMENT_ID, dest,
                        sizeof(source)};
        {
            ProxyManager manager(&engine, kChunk, 2);
            ASSERT_TRUE(
                manager.submit(&task, 0, {"", kWildcardLocation, ""}).ok());
            const auto deadline =
                std::chrono::steady_clock::now() + std::chrono::seconds(2);
            while (task.staging_status.load() == PENDING &&
                   std::chrono::steady_clock::now() < deadline)
                std::this_thread::yield();
            ASSERT_EQ(task.staging_status.load(), FAILED);
            EXPECT_EQ(task.suppress_failover, type == BAREX && !fail_pre);
            EXPECT_EQ(target[0], fail_pre ? 0 : 1);
        }
        EXPECT_TRUE(engine.unregisterLocalMemory(source).ok());
        EXPECT_TRUE(engine.unregisterLocalMemory(target).ok());
    }
}

TEST(EngineFailoverE2E, BarexStagedWriteIsNotReplayedAfterDelegateFailure) {
    auto cfg = makeMinimalP2PConfig();
    cfg->set("enable_auto_failover_on_poll", true);
    cfg->set("use_legacy_transport_selection", false);
    char local[4096]{}, remote[4096]{};
    TransferEngineImpl target(cfg), initiator(cfg);
    ASSERT_TRUE(target.available());
    ASSERT_TRUE(initiator.available());
    auto network = std::make_shared<FakeTransport>(BAREX);
    auto delegate = std::make_shared<BarexUncertainWriteTransport>();
    initiator.swapTransportForTest(BAREX, network);
    target.swapTransportForTest(BAREX, delegate);
    ASSERT_TRUE(initiator.registerLocalMemory(local, sizeof(local)).ok());
    ASSERT_TRUE(target.registerLocalMemory(remote, sizeof(remote)).ok());
    SegmentID peer;
    ASSERT_TRUE(initiator.openSegment(peer, target.getSegmentName()).ok());
    const auto dest = reinterpret_cast<uint64_t>(remote);
    // Stage the final copy on the peer. The cross-hop writes scratch only.
    ASSERT_TRUE(TransferEngineImplTestPeer::setCachedPeerBufferToMlu(
                    initiator, peer, dest, sizeof(remote))
                    .ok());
    Request request{Request::WRITE, local, peer, dest, sizeof(local)};
    // The remote device has no BareX key. Only the future host stage will.
    auto& segments =
        TransferEngineImplTestPeer::metadata(initiator)->segmentManager();
    SegmentDescRef snapshot;
    ASSERT_TRUE(segments.getRemoteCached(snapshot, peer).ok());
    auto* device = snapshot->findBuffer(dest, sizeof(remote));
    ASSERT_NE(device, nullptr);
    device->transports = {MLU};
    device->transport_attrs.erase(BAREX);
    EXPECT_EQ(TransferEngineImplTestPeer::route(initiator, request).transport,
              UNSPEC);
    auto& memory = std::get<MemorySegmentDesc>(snapshot->detail);
    memory.transport_attrs[BAREX] = "1";
    const auto route = TransferEngineImplTestPeer::route(initiator, request);
    ASSERT_EQ(route.transport, BAREX);
    ASSERT_FALSE(route.staging_params.empty());
    const auto batch = initiator.allocateBatch(1);
    ASSERT_NE(batch, static_cast<BatchID>(0));
    ASSERT_TRUE(initiator.submitTransfer(batch, {request}).ok());
    EXPECT_EQ(pollUntilDone(initiator, batch, 0).s, FAILED);
    EXPECT_EQ(network->submitted_request_count.load(), 1);
    EXPECT_EQ(delegate->submitted_request_count.load(), 1);
    EXPECT_TRUE(initiator.freeBatch(batch).ok());
    EXPECT_TRUE(initiator.closeSegment(peer).ok());
    EXPECT_TRUE(initiator.unregisterLocalMemory(local).ok());
    EXPECT_TRUE(target.unregisterLocalMemory(remote).ok());
}

TEST(EngineFailoverE2E, HpTcpPermanentFailureDoesNotFailOver) {
    auto config = makeMinimalP2PConfig();
    TransferEngineImpl engine(config);
    ASSERT_TRUE(engine.available());

    HpTcpRecoveryBatch batch;
    submitHpTcpRecoveryBatch(engine, batch, /*permanent_failure=*/true);

    const TransferStatus final_status =
        pollUntilDone(engine, batch.batch_id, 0);
    EXPECT_EQ(final_status.s, FAILED);
    EXPECT_EQ(batch.hp_tcp->submit_calls.load(), 1);
    EXPECT_EQ(batch.hp_tcp->retry_calls.load(), 0);
    EXPECT_EQ(batch.fallback_tcp->submit_calls.load(), 0);

    releaseHpTcpRecoveryBatch(engine, batch);
}

TEST(EngineFailoverE2E, HpTcpPollErrorDoesNotInspectStaleStatusOutput) {
    auto config = makeMinimalP2PConfig();
    TransferEngineImpl engine(config);
    ASSERT_TRUE(engine.available());

    auto hp_tcp = std::make_shared<HpTcpStatusErrorOnceTransport>();
    std::string segment_name = engine.getSegmentName();
    ASSERT_TRUE(hp_tcp->install(segment_name, nullptr, nullptr).ok());
    engine.swapTransportForTest(HP_TCP, hp_tcp);

    std::vector<uint8_t> buffer(4096, 0x5A);
    ASSERT_TRUE(engine.registerLocalMemory(buffer.data(), buffer.size()).ok());
    const BatchID batch_id = engine.allocateBatch(1);
    ASSERT_NE(batch_id, static_cast<BatchID>(0));

    Request request{};
    request.opcode = Request::WRITE;
    request.source = buffer.data();
    request.target_id = LOCAL_SEGMENT_ID;
    request.target_offset = reinterpret_cast<uint64_t>(buffer.data());
    request.length = buffer.size();
    request.transport_hint = HP_TCP;
    ASSERT_TRUE(engine.submitTransfer(batch_id, {request}).ok());

    TransferStatus status{FAILED, 123};
    const Status first = engine.getTransferStatus(batch_id, 0, status);
    EXPECT_TRUE(first.IsInternalError()) << first.ToString();
    EXPECT_EQ(status.s, PENDING);
    EXPECT_EQ(status.transferred_bytes, 0U);

    ASSERT_TRUE(engine.getTransferStatus(batch_id, 0, status).ok());
    EXPECT_EQ(status.s, COMPLETED);
    EXPECT_EQ(status.transferred_bytes, request.length);

    EXPECT_TRUE(engine.freeBatch(batch_id).ok());
    EXPECT_TRUE(
        engine.unregisterLocalMemory(buffer.data(), buffer.size()).ok());
}

TEST(EngineFailoverE2E, StatusCorruptionTriggersFailoverToSecondary) {
    auto cfg = makeMinimalP2PConfig();
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());

    auto fake_rdma = std::make_shared<FakeTransport>(RDMA);
    auto fake_tcp = std::make_shared<FakeTransport>(TCP);

    FaultPolicy rdma_policy;
    rdma_policy.status_corrupt_rate = 1.0;  // every COMPLETED flipped to FAILED
    auto proxied_rdma =
        std::make_shared<FaultProxyTransport>(fake_rdma, rdma_policy);

    std::string seg_name = engine.getSegmentName();
    ASSERT_TRUE(proxied_rdma->install(seg_name, nullptr, nullptr).ok());
    ASSERT_TRUE(fake_tcp->install(seg_name, nullptr, nullptr).ok());

    engine.swapTransportForTest(RDMA, proxied_rdma);
    engine.swapTransportForTest(TCP, fake_tcp);

    constexpr size_t kBufLen = 4096;
    std::vector<uint8_t> buf(kBufLen, 0xCD);
    ASSERT_TRUE(engine.registerLocalMemory(buf.data(), kBufLen).ok());

    BatchID batch_id = engine.allocateBatch(8);
    ASSERT_NE(batch_id, (BatchID)0);

    Request req;
    req.opcode = Request::WRITE;
    req.source = buf.data();
    req.target_id = LOCAL_SEGMENT_ID;
    req.target_offset = reinterpret_cast<uint64_t>(buf.data());
    req.length = kBufLen;

    ASSERT_TRUE(engine.submitTransfer(batch_id, {req}).ok());

    auto final_status = pollUntilDone(engine, batch_id, 0);
    EXPECT_EQ(final_status.s, TransferStatusEnum::COMPLETED);

    // RDMA saw exactly one submit (succeeded on the wire), then its status
    // was corrupted; engine failed over.
    EXPECT_EQ(fake_rdma->submit_calls.load(), 1);
    EXPECT_GE(fake_tcp->submit_calls.load(), 1);

    EXPECT_TRUE(engine.freeBatch(batch_id).ok());
    EXPECT_TRUE(engine.unregisterLocalMemory(buf.data(), kBufLen).ok());
}

TEST(EngineFailoverE2E, AutoFailoverOnPollDisabledLeavesTaskFailed) {
    auto cfg = makeMinimalP2PConfig();
    cfg->set("enable_auto_failover_on_poll", false);
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());

    CorruptedRdmaBatch batch;
    submitCorruptedRdmaBatch(engine, batch, 0xA1);

    TransferStatus status{};
    ASSERT_TRUE(engine.getTransferStatus(batch.batch_id, 0, status).ok());
    EXPECT_EQ(status.s, TransferStatusEnum::FAILED);
    EXPECT_EQ(batch.fake_rdma->submit_calls.load(), 1);
    EXPECT_EQ(batch.fake_tcp->submit_calls.load(), 0);

    EXPECT_TRUE(engine.freeBatch(batch.batch_id).ok());
    EXPECT_TRUE(
        engine.unregisterLocalMemory(batch.buf.data(), batch.buf.size()).ok());
}

class PinnedFailoverPolicyTest : public ::testing::TestWithParam<bool> {};

TEST_P(PinnedFailoverPolicyTest, PolicyIsPinnedAtSubmit) {
    auto cfg = makeMinimalP2PConfig();
    cfg->set("max_failover_attempts", 1);
    cfg->set("enable_auto_failover_on_poll", true);
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());

    CorruptedRdmaBatch old_generation;
    submitCorruptedRdmaBatch(engine, old_generation, 0xB1);

    auto next_cfg = makeMinimalP2PConfig();
    // Change each field independently so one cannot mask the other.
    next_cfg->set("max_failover_attempts", GetParam() ? 1 : 0);
    next_cfg->set("enable_auto_failover_on_poll", !GetParam());
    ASSERT_TRUE(engine
                    .publishRuntimeConfigForTest(
                        buildTentConfigBundle(*next_cfg, 1).runtime)
                    .ok());
    // Reject a null publication without replacing the active policy.
    EXPECT_TRUE(
        engine.publishRuntimeConfigForTest(nullptr).IsInvalidArgument());

    auto old_status = pollUntilDone(engine, old_generation.batch_id, 0);
    EXPECT_EQ(old_status.s, TransferStatusEnum::COMPLETED);
    EXPECT_EQ(old_generation.fake_tcp->submit_calls.load(), 1);

    CorruptedRdmaBatch new_generation;
    submitCorruptedRdmaBatch(engine, new_generation, 0xB2);
    TransferStatus new_status{};
    ASSERT_TRUE(
        engine.getTransferStatus(new_generation.batch_id, 0, new_status).ok());
    EXPECT_EQ(new_status.s, TransferStatusEnum::FAILED);
    EXPECT_EQ(new_generation.fake_tcp->submit_calls.load(), 0);

    EXPECT_TRUE(engine.freeBatch(old_generation.batch_id).ok());
    EXPECT_TRUE(engine
                    .unregisterLocalMemory(old_generation.buf.data(),
                                           old_generation.buf.size())
                    .ok());
    EXPECT_TRUE(engine.freeBatch(new_generation.batch_id).ok());
    EXPECT_TRUE(engine
                    .unregisterLocalMemory(new_generation.buf.data(),
                                           new_generation.buf.size())
                    .ok());
}

INSTANTIATE_TEST_SUITE_P(EngineFailoverE2E, PinnedFailoverPolicyTest,
                         ::testing::Bool());

TEST(EngineFailoverE2E, AutoFailoverOnPollDisabledAppliesToVectorStatus) {
    auto cfg = makeMinimalP2PConfig();
    cfg->set("enable_auto_failover_on_poll", false);
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());

    CorruptedRdmaBatch batch;
    submitCorruptedRdmaBatch(engine, batch, 0xA2);

    std::vector<TransferStatus> status_list;
    ASSERT_TRUE(engine.getTransferStatus(batch.batch_id, status_list).ok());
    ASSERT_EQ(status_list.size(), 1);
    EXPECT_EQ(status_list[0].s, TransferStatusEnum::FAILED);
    EXPECT_EQ(batch.fake_rdma->submit_calls.load(), 1);
    EXPECT_EQ(batch.fake_tcp->submit_calls.load(), 0);

    EXPECT_TRUE(engine.freeBatch(batch.batch_id).ok());
    EXPECT_TRUE(
        engine.unregisterLocalMemory(batch.buf.data(), batch.buf.size()).ok());
}

TEST(EngineFailoverE2E, AutoFailoverOnPollDisabledAppliesToOverallStatus) {
    auto cfg = makeMinimalP2PConfig();
    cfg->set("enable_auto_failover_on_poll", false);
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());

    CorruptedRdmaBatch batch;
    submitCorruptedRdmaBatch(engine, batch, 0xA3);

    TransferStatus overall_status{};
    ASSERT_TRUE(engine.getTransferStatus(batch.batch_id, overall_status).ok());
    EXPECT_EQ(overall_status.s, TransferStatusEnum::FAILED);
    EXPECT_EQ(batch.fake_rdma->submit_calls.load(), 1);
    EXPECT_EQ(batch.fake_tcp->submit_calls.load(), 0);

    EXPECT_TRUE(engine.freeBatch(batch.batch_id).ok());
    EXPECT_TRUE(
        engine.unregisterLocalMemory(batch.buf.data(), batch.buf.size()).ok());
}

// ---------------------------------------------------------------------------
// P0c: Explicit progressBatch() drives one progress step and always allows
// failover/resubmit, regardless of enable_auto_failover_on_poll. Internal
// sync paths (waitTransferCompletion, submitAndWaitTransfer) and the proxy
// event loop are wired through it so observation-only callers stay decoupled
// from progress-driving callers.
// ---------------------------------------------------------------------------

TEST(EngineFailoverE2E, ProgressBatchRetriesWhenPollAutoFailoverDisabled) {
    auto cfg = makeMinimalP2PConfig();
    cfg->set("enable_auto_failover_on_poll", false);
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());

    CorruptedRdmaBatch batch;
    submitCorruptedRdmaBatch(engine, batch, 0xA4);

    TransferStatus overall_status{};
    ASSERT_TRUE(engine.progressBatch(batch.batch_id, overall_status).ok());
    EXPECT_EQ(overall_status.s, TransferStatusEnum::PENDING);
    EXPECT_EQ(batch.fake_rdma->submit_calls.load(), 1);
    EXPECT_EQ(batch.fake_tcp->submit_calls.load(), 1);
    EXPECT_EQ(batch.fake_tcp->status_calls.load(), 0)
        << "progressBatch should perform one progress step, not poll the "
           "fallback submission immediately";

    ASSERT_TRUE(engine.progressBatch(batch.batch_id, overall_status).ok());
    EXPECT_EQ(overall_status.s, TransferStatusEnum::COMPLETED);
    EXPECT_EQ(batch.fake_tcp->status_calls.load(), 1);

    EXPECT_TRUE(engine.freeBatch(batch.batch_id).ok());
    EXPECT_TRUE(
        engine.unregisterLocalMemory(batch.buf.data(), batch.buf.size()).ok());
}

TEST(EngineFailoverE2E, ProgressBatchDoesNotReviveObservedFailedTask) {
    auto cfg = makeMinimalP2PConfig();
    cfg->set("enable_auto_failover_on_poll", false);
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());

    CorruptedRdmaBatch batch;
    submitCorruptedRdmaBatch(engine, batch, 0xA5);

    TransferStatus overall_status{};
    ASSERT_TRUE(engine.getTransferStatus(batch.batch_id, overall_status).ok());
    EXPECT_EQ(overall_status.s, TransferStatusEnum::FAILED);
    EXPECT_EQ(batch.fake_tcp->submit_calls.load(), 0);

    ASSERT_TRUE(engine.progressBatch(batch.batch_id, overall_status).ok());
    EXPECT_EQ(overall_status.s, TransferStatusEnum::FAILED);
    EXPECT_EQ(batch.fake_tcp->submit_calls.load(), 0);

    EXPECT_TRUE(engine.freeBatch(batch.batch_id).ok());
    EXPECT_TRUE(
        engine.unregisterLocalMemory(batch.buf.data(), batch.buf.size()).ok());
}

TEST(EngineFailoverE2E, ProgressBatchHonorsMaxFailoverAttemptsZero) {
    auto cfg = makeMinimalP2PConfig();
    cfg->set("enable_auto_failover_on_poll", false);
    cfg->set("max_failover_attempts", 0);
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());

    CorruptedRdmaBatch batch;
    submitCorruptedRdmaBatch(engine, batch, 0xA6);

    TransferStatus overall_status{};
    ASSERT_TRUE(engine.progressBatch(batch.batch_id, overall_status).ok());
    EXPECT_EQ(overall_status.s, TransferStatusEnum::FAILED);
    EXPECT_EQ(batch.fake_rdma->submit_calls.load(), 1);
    EXPECT_EQ(batch.fake_tcp->submit_calls.load(), 0);

    EXPECT_TRUE(engine.freeBatch(batch.batch_id).ok());
    EXPECT_TRUE(
        engine.unregisterLocalMemory(batch.buf.data(), batch.buf.size()).ok());
}

TEST(EngineFailoverE2E, ProgressBatchKeepsOverallPendingWithMixedOutcomes) {
    auto cfg = makeMinimalP2PConfig();
    cfg->set("enable_auto_failover_on_poll", false);
    cfg->set("max_failover_attempts", 0);
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());

    constexpr size_t kBufLen = 4096;
    std::vector<uint8_t> failing_buf(kBufLen, 0xA7);
    std::vector<uint8_t> pending_buf(kBufLen, 0xA8);
    const uint64_t failing_addr =
        reinterpret_cast<uint64_t>(failing_buf.data());

    auto fake_rdma = std::make_shared<FakeTransport>(
        RDMA, FakeTransport::StatusFactory{},
        [failing_addr](const Request& req, int poll_count) {
            if (req.target_offset == failing_addr) {
                return TransferStatus{TransferStatusEnum::FAILED, 0};
            }
            if (poll_count == 1) {
                return TransferStatus{TransferStatusEnum::PENDING, 0};
            }
            return TransferStatus{TransferStatusEnum::COMPLETED, req.length};
        });
    auto fake_tcp = std::make_shared<FakeTransport>(TCP);

    std::string seg_name = engine.getSegmentName();
    ASSERT_TRUE(fake_rdma->install(seg_name, nullptr, nullptr).ok());
    ASSERT_TRUE(fake_tcp->install(seg_name, nullptr, nullptr).ok());
    engine.swapTransportForTest(RDMA, fake_rdma);
    engine.swapTransportForTest(TCP, fake_tcp);

    ASSERT_TRUE(engine.registerLocalMemory(failing_buf.data(), kBufLen).ok());
    ASSERT_TRUE(engine.registerLocalMemory(pending_buf.data(), kBufLen).ok());

    BatchID batch_id = engine.allocateBatch(2);
    ASSERT_NE(batch_id, (BatchID)0);

    Request failing_req;
    failing_req.opcode = Request::WRITE;
    failing_req.source = failing_buf.data();
    failing_req.target_id = LOCAL_SEGMENT_ID;
    failing_req.target_offset = failing_addr;
    failing_req.length = kBufLen;

    Request pending_req;
    pending_req.opcode = Request::WRITE;
    pending_req.source = pending_buf.data();
    pending_req.target_id = LOCAL_SEGMENT_ID;
    pending_req.target_offset = reinterpret_cast<uint64_t>(pending_buf.data());
    pending_req.length = kBufLen;

    ASSERT_TRUE(
        engine.submitTransfer(batch_id, {failing_req, pending_req}).ok());

    TransferStatus overall_status{};
    ASSERT_TRUE(engine.progressBatch(batch_id, overall_status).ok());
    EXPECT_EQ(overall_status.s, TransferStatusEnum::PENDING);
    EXPECT_EQ(fake_tcp->submit_calls.load(), 0);

    ASSERT_TRUE(engine.progressBatch(batch_id, overall_status).ok());
    EXPECT_EQ(overall_status.s, TransferStatusEnum::FAILED);

    EXPECT_TRUE(engine.freeBatch(batch_id).ok());
    EXPECT_TRUE(engine.unregisterLocalMemory(failing_buf.data(), kBufLen).ok());
    EXPECT_TRUE(engine.unregisterLocalMemory(pending_buf.data(), kBufLen).ok());
}

// A terminal TIMEOUT plus a COMPLETED sibling must report TIMEOUT overall,
// not a generic FAILED. The old aggregation collapsed every non-success
// terminal status into FAILED.
TEST(EngineFailoverE2E, OverallStatusUsesWorstFailureNotGenericFailed) {
    auto cfg = makeMinimalP2PConfig();
    cfg->set("enable_auto_failover_on_poll", false);
    cfg->set("max_failover_attempts", 0);
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());

    constexpr size_t kBufLen = 4096;
    std::vector<uint8_t> timeout_buf(kBufLen, 0xB1);
    std::vector<uint8_t> completed_buf(kBufLen, 0xB2);
    const uint64_t timeout_addr =
        reinterpret_cast<uint64_t>(timeout_buf.data());

    auto fake_rdma = std::make_shared<FakeTransport>(
        RDMA, [timeout_addr](const Request& req) {
            if (reinterpret_cast<uint64_t>(req.source) == timeout_addr) {
                return TransferStatus{TransferStatusEnum::TIMEOUT, 0};
            }
            return TransferStatus{TransferStatusEnum::COMPLETED, req.length};
        });
    auto fake_tcp = std::make_shared<FakeTransport>(TCP);

    std::string seg_name = engine.getSegmentName();
    ASSERT_TRUE(fake_rdma->install(seg_name, nullptr, nullptr).ok());
    ASSERT_TRUE(fake_tcp->install(seg_name, nullptr, nullptr).ok());
    engine.swapTransportForTest(RDMA, fake_rdma);
    engine.swapTransportForTest(TCP, fake_tcp);

    ASSERT_TRUE(engine.registerLocalMemory(timeout_buf.data(), kBufLen).ok());
    ASSERT_TRUE(engine.registerLocalMemory(completed_buf.data(), kBufLen).ok());

    BatchID batch_id = engine.allocateBatch(2);
    ASSERT_NE(batch_id, (BatchID)0);

    Request timeout_req;
    timeout_req.opcode = Request::WRITE;
    timeout_req.source = timeout_buf.data();
    timeout_req.target_id = LOCAL_SEGMENT_ID;
    timeout_req.target_offset = timeout_addr;
    timeout_req.length = kBufLen;

    Request completed_req;
    completed_req.opcode = Request::WRITE;
    completed_req.source = completed_buf.data();
    completed_req.target_id = LOCAL_SEGMENT_ID;
    completed_req.target_offset =
        reinterpret_cast<uint64_t>(completed_buf.data());
    completed_req.length = kBufLen;

    ASSERT_TRUE(
        engine.submitTransfer(batch_id, {timeout_req, completed_req}).ok());

    TransferStatus overall_status{};
    ASSERT_TRUE(engine.getTransferStatus(batch_id, overall_status).ok());
    EXPECT_EQ(overall_status.s, TransferStatusEnum::TIMEOUT);

    EXPECT_TRUE(engine.freeBatch(batch_id).ok());
    EXPECT_TRUE(engine.unregisterLocalMemory(timeout_buf.data(), kBufLen).ok());
    EXPECT_TRUE(
        engine.unregisterLocalMemory(completed_buf.data(), kBufLen).ok());
}

TEST(TransferStatusSeverityTest, KnownRanksMatchFormerMap) {
    EXPECT_EQ(transferStatusSeverity(INITIAL), 0);
    EXPECT_EQ(transferStatusSeverity(PENDING), 0);
    EXPECT_EQ(transferStatusSeverity(COMPLETED), 0);
    EXPECT_EQ(transferStatusSeverity(INVALID), 1);
    EXPECT_EQ(transferStatusSeverity(CANCELED), 2);
    EXPECT_EQ(transferStatusSeverity(TIMEOUT), 3);
    EXPECT_EQ(transferStatusSeverity(FAILED), 4);
}

TEST(TransferStatusSeverityTest, UnknownValueRanksWithFailedAndDoesNotThrow) {
    auto unknown = static_cast<TransferStatusEnum>(99);
    EXPECT_EQ(transferStatusSeverity(unknown), transferStatusSeverity(FAILED));
    EXPECT_GT(transferStatusSeverity(unknown), transferStatusSeverity(TIMEOUT));
}

TEST(EngineFailoverE2E,
     WaitTransferCompletionUsesProgressBatchWhenPollDisabled) {
    auto cfg = makeMinimalP2PConfig();
    cfg->set("enable_auto_failover_on_poll", false);
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());

    CorruptedRdmaBatch batch;
    submitCorruptedRdmaBatch(engine, batch, 0xA9);

    EXPECT_TRUE(engine.waitTransferCompletion(batch.batch_id).ok());
    EXPECT_EQ(batch.fake_tcp->submit_calls.load(), 1);

    EXPECT_TRUE(
        engine.unregisterLocalMemory(batch.buf.data(), batch.buf.size()).ok());
}

TEST(EngineFailoverE2E,
     SubmitAndWaitTransferUsesProgressBatchWhenPollDisabled) {
    auto cfg = makeMinimalP2PConfig();
    cfg->set("enable_auto_failover_on_poll", false);
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());

    auto fake_rdma = std::make_shared<FakeTransport>(RDMA);
    auto fake_tcp = std::make_shared<FakeTransport>(TCP);

    FaultPolicy rdma_policy;
    rdma_policy.status_corrupt_rate = 1.0;
    auto proxied_rdma =
        std::make_shared<FaultProxyTransport>(fake_rdma, rdma_policy);

    std::string seg_name = engine.getSegmentName();
    ASSERT_TRUE(proxied_rdma->install(seg_name, nullptr, nullptr).ok());
    ASSERT_TRUE(fake_tcp->install(seg_name, nullptr, nullptr).ok());
    engine.swapTransportForTest(RDMA, proxied_rdma);
    engine.swapTransportForTest(TCP, fake_tcp);

    constexpr size_t kBufLen = 4096;
    std::vector<uint8_t> buf(kBufLen, 0xB0);
    ASSERT_TRUE(engine.registerLocalMemory(buf.data(), kBufLen).ok());

    Request req;
    req.opcode = Request::WRITE;
    req.source = buf.data();
    req.target_id = LOCAL_SEGMENT_ID;
    req.target_offset = reinterpret_cast<uint64_t>(buf.data());
    req.length = kBufLen;

    EXPECT_TRUE(engine.submitAndWaitTransfer({req}).ok());
    EXPECT_EQ(fake_rdma->submit_calls.load(), 1);
    EXPECT_EQ(fake_tcp->submit_calls.load(), 1);

    EXPECT_TRUE(engine.unregisterLocalMemory(buf.data(), kBufLen).ok());
}

// submitAndWaitTransfer() allocates a batch before submitting, so every error
// path out of it has to release that batch. submitTransfer() rejecting an
// unregistered buffer is the reachable one; the poll-failure path leaves
// through the same guard.
TEST(EngineFailoverE2E, SubmitAndWaitTransferFreesBatchWhenSubmitFails) {
    auto cfg = makeMinimalP2PConfig();
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());

    auto fake_rdma = std::make_shared<FakeTransport>(RDMA);
    std::string seg_name = engine.getSegmentName();
    ASSERT_TRUE(fake_rdma->install(seg_name, nullptr, nullptr).ok());
    engine.swapTransportForTest(RDMA, fake_rdma);

    const size_t alive_before = engine.aliveBatchCountForTest();

    // Never registered, so submitTransfer() fails before anything is posted.
    std::vector<uint8_t> unregistered(4096, 0xD3);
    Request req;
    req.opcode = Request::WRITE;
    req.source = unregistered.data();
    req.target_id = LOCAL_SEGMENT_ID;
    req.target_offset = reinterpret_cast<uint64_t>(unregistered.data());
    req.length = unregistered.size();

    EXPECT_FALSE(engine.submitAndWaitTransfer({req}).ok());
    EXPECT_EQ(fake_rdma->submit_calls.load(), 0);
    EXPECT_EQ(engine.aliveBatchCountForTest(), alive_before)
        << "the batch allocated by submitAndWaitTransfer outlived the failed "
           "submit";
}

TEST(EngineFailoverE2E, ProgressBatchAdvancesExactlyOneStepPerCall) {
    auto cfg = makeMinimalP2PConfig();
    cfg->set("enable_auto_failover_on_poll", false);
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());

    // Reach COMPLETED only on the third poll; earlier polls stay PENDING.
    auto fake_rdma = std::make_shared<FakeTransport>(
        RDMA, FakeTransport::StatusFactory{},
        [](const Request& req, int poll_count) {
            if (poll_count < 3) {
                return TransferStatus{TransferStatusEnum::PENDING, 0};
            }
            return TransferStatus{TransferStatusEnum::COMPLETED, req.length};
        });
    auto fake_tcp = std::make_shared<FakeTransport>(TCP);

    std::string seg_name = engine.getSegmentName();
    ASSERT_TRUE(fake_rdma->install(seg_name, nullptr, nullptr).ok());
    ASSERT_TRUE(fake_tcp->install(seg_name, nullptr, nullptr).ok());
    engine.swapTransportForTest(RDMA, fake_rdma);
    engine.swapTransportForTest(TCP, fake_tcp);

    constexpr size_t kBufLen = 4096;
    std::vector<uint8_t> buf(kBufLen, 0xC0);
    ASSERT_TRUE(engine.registerLocalMemory(buf.data(), kBufLen).ok());

    BatchID batch_id = engine.allocateBatch(1);
    ASSERT_NE(batch_id, (BatchID)0);

    Request req;
    req.opcode = Request::WRITE;
    req.source = buf.data();
    req.target_id = LOCAL_SEGMENT_ID;
    req.target_offset = reinterpret_cast<uint64_t>(buf.data());
    req.length = kBufLen;
    ASSERT_TRUE(engine.submitTransfer(batch_id, {req}).ok());

    // Each progressBatch call must perform exactly one poll on the underlying
    // transport — no internal loop until completion.
    TransferStatus overall_status{};
    ASSERT_TRUE(engine.progressBatch(batch_id, overall_status).ok());
    EXPECT_EQ(overall_status.s, TransferStatusEnum::PENDING);
    EXPECT_EQ(fake_rdma->status_calls.load(), 1);

    ASSERT_TRUE(engine.progressBatch(batch_id, overall_status).ok());
    EXPECT_EQ(overall_status.s, TransferStatusEnum::PENDING);
    EXPECT_EQ(fake_rdma->status_calls.load(), 2);

    ASSERT_TRUE(engine.progressBatch(batch_id, overall_status).ok());
    EXPECT_EQ(overall_status.s, TransferStatusEnum::COMPLETED);
    EXPECT_EQ(fake_rdma->status_calls.load(), 3);
    EXPECT_EQ(fake_tcp->submit_calls.load(), 0);

    EXPECT_TRUE(engine.freeBatch(batch_id).ok());
    EXPECT_TRUE(engine.unregisterLocalMemory(buf.data(), kBufLen).ok());
}

// ---------------------------------------------------------------------------
// P1b: Both transports keep failing at status stage -> failover limit reached.
// ---------------------------------------------------------------------------

TEST(EngineFailoverE2E, BothTransportsFailExhaustsFailoverBudget) {
    auto cfg = makeMinimalP2PConfig();
    cfg->set("max_failover_attempts", 2);  // tighten budget
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());

    auto fake_rdma = std::make_shared<FakeTransport>(RDMA);
    auto fake_tcp = std::make_shared<FakeTransport>(TCP);

    FaultPolicy always_corrupt;
    always_corrupt.status_corrupt_rate = 1.0;

    auto proxied_rdma =
        std::make_shared<FaultProxyTransport>(fake_rdma, always_corrupt);
    auto proxied_tcp =
        std::make_shared<FaultProxyTransport>(fake_tcp, always_corrupt);

    std::string seg_name = engine.getSegmentName();
    ASSERT_TRUE(proxied_rdma->install(seg_name, nullptr, nullptr).ok());
    ASSERT_TRUE(proxied_tcp->install(seg_name, nullptr, nullptr).ok());

    engine.swapTransportForTest(RDMA, proxied_rdma);
    engine.swapTransportForTest(TCP, proxied_tcp);

    constexpr size_t kBufLen = 4096;
    std::vector<uint8_t> buf(kBufLen, 0xEF);
    ASSERT_TRUE(engine.registerLocalMemory(buf.data(), kBufLen).ok());

    BatchID batch_id = engine.allocateBatch(8);
    Request req;
    req.opcode = Request::WRITE;
    req.source = buf.data();
    req.target_id = LOCAL_SEGMENT_ID;
    req.target_offset = reinterpret_cast<uint64_t>(buf.data());
    req.length = kBufLen;

    ASSERT_TRUE(engine.submitTransfer(batch_id, {req}).ok());

    auto final_status = pollUntilDone(engine, batch_id, 0);
    EXPECT_EQ(final_status.s, TransferStatusEnum::FAILED)
        << "after exhausting failover budget, task must be permanently FAILED";

    EXPECT_TRUE(engine.freeBatch(batch_id).ok());
    EXPECT_TRUE(engine.unregisterLocalMemory(buf.data(), kBufLen).ok());
}

// ---------------------------------------------------------------------------
// PerRequestFaultProxy
//
// FaultProxyTransport corrupts completions uniformly based on a rate. For
// tests that need per-request control (e.g. "fail task0 but not task1"),
// this subclass inspects each Request at submit time, records the sub_task
// indices of "poisoned" requests, and flips only those from COMPLETED to
// FAILED in getTransferStatus(). Completions for non-poisoned requests
// pass through unchanged. Submit is never rejected.
//
// Tests submit each request in its own one-request batch, so the engine's
// failover logic routes each task individually.
// ---------------------------------------------------------------------------

class PerRequestFaultProxy : public FaultProxyTransport {
   public:
    using Predicate = std::function<bool(const Request&)>;

    PerRequestFaultProxy(std::shared_ptr<Transport> real, Predicate pred)
        : FaultProxyTransport(std::move(real), FaultPolicy{}),
          should_fail_(std::move(pred)) {}

    Status submitTransferTasks(
        SubBatchRef batch, const std::vector<Request>& request_list) override {
        // Remember (sub_batch, sub_task_id) pairs for "poisoned" requests
        // so getTransferStatus() can flip only those to FAILED later. The
        // sub_batch pointer must be part of the key: different engine
        // batches (BatchID) have different SubBatchRefs per transport, so
        // sub_task_id=0 in batch A is a different task than sub_task_id=0
        // in batch B. Keying only on sub_task_id would cross-contaminate.
        const int base = static_cast<int>(batch->size());
        for (size_t i = 0; i < request_list.size(); ++i) {
            if (should_fail_(request_list[i])) {
                poisoned_.insert({batch, base + static_cast<int>(i)});
            }
        }
        return FaultProxyTransport::submitTransferTasks(batch, request_list);
    }

    Status getTransferStatus(SubBatchRef batch, int task_id,
                             TransferStatus& status) override {
        auto s = FaultProxyTransport::getTransferStatus(batch, task_id, status);
        if (!s.ok()) return s;
        if (poisoned_.count({batch, task_id}) &&
            status.s == TransferStatusEnum::COMPLETED) {
            status.s = TransferStatusEnum::FAILED;
        }
        return s;
    }

   private:
    Predicate should_fail_;
    std::set<std::pair<SubBatchRef, int>> poisoned_;
};

// ---------------------------------------------------------------------------
// A: Mixed faults across many independent single-request submissions.
//
// Submit 10 one-request batches. For each submission, RDMA's completion
// reports FAILED with 30% probability. Assert every task ultimately
// COMPLETES and that RDMA/TCP submit counts add up consistently: every
// failed RDMA completion must be followed by a TCP success.
// ---------------------------------------------------------------------------

TEST(EngineFailoverE2E, MixedFaultsAcrossManySubmissions) {
    auto cfg = makeMinimalP2PConfig();
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());

    auto fake_rdma = std::make_shared<FakeTransport>(RDMA);
    auto fake_tcp = std::make_shared<FakeTransport>(TCP);

    FaultPolicy rdma_policy;
    rdma_policy.status_corrupt_rate = 0.3;  // 30% of completions flip to FAILED
    auto proxied_rdma =
        std::make_shared<FaultProxyTransport>(fake_rdma, rdma_policy);

    std::string seg_name = engine.getSegmentName();
    ASSERT_TRUE(proxied_rdma->install(seg_name, nullptr, nullptr).ok());
    ASSERT_TRUE(fake_tcp->install(seg_name, nullptr, nullptr).ok());
    engine.swapTransportForTest(RDMA, proxied_rdma);
    engine.swapTransportForTest(TCP, fake_tcp);

    constexpr size_t kBufLen = 4096;
    constexpr int kNumTasks = 10;
    std::vector<uint8_t> buf(kBufLen * kNumTasks, 0x77);
    ASSERT_TRUE(engine.registerLocalMemory(buf.data(), buf.size()).ok());

    std::vector<BatchID> batches;
    batches.reserve(kNumTasks);
    for (int i = 0; i < kNumTasks; ++i) {
        BatchID b = engine.allocateBatch(1);
        ASSERT_NE(b, (BatchID)0);

        Request req;
        req.opcode = Request::WRITE;
        req.source = buf.data() + (size_t)i * kBufLen;
        req.target_id = LOCAL_SEGMENT_ID;
        req.target_offset = reinterpret_cast<uint64_t>(req.source);
        req.length = kBufLen;

        ASSERT_TRUE(engine.submitTransfer(b, {req}).ok());
        batches.push_back(b);
    }

    int completed = 0;
    for (int i = 0; i < kNumTasks; ++i) {
        auto ts = pollUntilDone(engine, batches[i], 0);
        EXPECT_EQ(ts.s, TransferStatusEnum::COMPLETED)
            << "task " << i << " did not complete";
        if (ts.s == TransferStatusEnum::COMPLETED) ++completed;
    }
    EXPECT_EQ(completed, kNumTasks);

    // Sanity on submit counts under status-corruption injection:
    //   - Every task hits RDMA at submit time (submit itself succeeds,
    //     the proxy only corrupts getTransferStatus), so rdma_ok == kNumTasks.
    //   - A corrupted completion triggers a TCP failover (+1 tcp).
    //     A clean completion stays on RDMA (+0 tcp).
    //   - Therefore tcp_ok equals the number of corrupted completions,
    //     which is in [0, kNumTasks].
    const int rdma_ok = fake_rdma->submit_calls.load();
    const int tcp_ok = fake_tcp->submit_calls.load();
    EXPECT_EQ(rdma_ok, kNumTasks)
        << "every task must attempt RDMA first (submit is always accepted)";
    EXPECT_GE(tcp_ok, 0);
    EXPECT_LE(tcp_ok, kNumTasks);

    // With 30% corruption rate over 10 tasks, both branches are exercised
    // with overwhelming probability (0.7^10 ~= 2.8% no failover; 0.3^10 ~=
    // 6e-6 all failover). We don't assert strict counts because this is
    // rate-based.

    for (auto b : batches) EXPECT_TRUE(engine.freeBatch(b).ok());
    EXPECT_TRUE(engine.unregisterLocalMemory(buf.data(), buf.size()).ok());
}

// ---------------------------------------------------------------------------
// C1: max_failover_attempts = 0 disables failover entirely.
//
// resubmitTransferTask bumps failover_count and compares it against the
// budget before anything else. With budget=0, the very first attempted
// failover is rejected (++count == 1 > 0), so a single RDMA fault must
// result in a permanently FAILED task without touching TCP.
// ---------------------------------------------------------------------------

TEST(EngineFailoverE2E, MaxFailoverAttemptsZeroDisablesFailover) {
    auto cfg = makeMinimalP2PConfig();
    cfg->set("max_failover_attempts", 0);
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());

    auto fake_rdma = std::make_shared<FakeTransport>(RDMA);
    auto fake_tcp = std::make_shared<FakeTransport>(TCP);

    FaultPolicy always_fail;
    always_fail.status_corrupt_rate = 1.0;  // every completion flips to FAILED
    auto proxied_rdma =
        std::make_shared<FaultProxyTransport>(fake_rdma, always_fail);

    std::string seg_name = engine.getSegmentName();
    ASSERT_TRUE(proxied_rdma->install(seg_name, nullptr, nullptr).ok());
    ASSERT_TRUE(fake_tcp->install(seg_name, nullptr, nullptr).ok());
    engine.swapTransportForTest(RDMA, proxied_rdma);
    engine.swapTransportForTest(TCP, fake_tcp);

    constexpr size_t kBufLen = 4096;
    std::vector<uint8_t> buf(kBufLen, 0x11);
    ASSERT_TRUE(engine.registerLocalMemory(buf.data(), kBufLen).ok());

    BatchID batch_id = engine.allocateBatch(1);
    Request req;
    req.opcode = Request::WRITE;
    req.source = buf.data();
    req.target_id = LOCAL_SEGMENT_ID;
    req.target_offset = reinterpret_cast<uint64_t>(buf.data());
    req.length = kBufLen;
    ASSERT_TRUE(engine.submitTransfer(batch_id, {req}).ok());

    auto ts = pollUntilDone(engine, batch_id, 0);
    EXPECT_EQ(ts.s, TransferStatusEnum::FAILED)
        << "with budget=0 the first fault must be permanent";

    // TCP must never have been touched: budget=0 means no failover attempt.
    EXPECT_EQ(fake_tcp->submit_calls.load(), 0);

    EXPECT_TRUE(engine.freeBatch(batch_id).ok());
    EXPECT_TRUE(engine.unregisterLocalMemory(buf.data(), kBufLen).ok());
}

// C2: max_failover_attempts = 1 allows exactly one failover.
//
// RDMA submit fails -> engine spends its single budget to switch to TCP
// -> TCP succeeds -> task COMPLETES. A symmetric run where *both* fake
// transports always fail is covered by BothTransportsFailExhaustsFailoverBudget
// at budget=2; here we just confirm the happy-path boundary.

TEST(EngineFailoverE2E, MaxFailoverAttemptsOneAllowsSingleFailover) {
    auto cfg = makeMinimalP2PConfig();
    cfg->set("max_failover_attempts", 1);
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());

    auto fake_rdma = std::make_shared<FakeTransport>(RDMA);
    auto fake_tcp = std::make_shared<FakeTransport>(TCP);

    FaultPolicy rdma_fail;
    rdma_fail.status_corrupt_rate = 1.0;  // every completion flips to FAILED
    auto proxied_rdma =
        std::make_shared<FaultProxyTransport>(fake_rdma, rdma_fail);

    std::string seg_name = engine.getSegmentName();
    ASSERT_TRUE(proxied_rdma->install(seg_name, nullptr, nullptr).ok());
    ASSERT_TRUE(fake_tcp->install(seg_name, nullptr, nullptr).ok());
    engine.swapTransportForTest(RDMA, proxied_rdma);
    engine.swapTransportForTest(TCP, fake_tcp);

    constexpr size_t kBufLen = 4096;
    std::vector<uint8_t> buf(kBufLen, 0x22);
    ASSERT_TRUE(engine.registerLocalMemory(buf.data(), kBufLen).ok());

    BatchID batch_id = engine.allocateBatch(1);
    Request req;
    req.opcode = Request::WRITE;
    req.source = buf.data();
    req.target_id = LOCAL_SEGMENT_ID;
    req.target_offset = reinterpret_cast<uint64_t>(buf.data());
    req.length = kBufLen;
    ASSERT_TRUE(engine.submitTransfer(batch_id, {req}).ok());

    auto ts = pollUntilDone(engine, batch_id, 0);
    EXPECT_EQ(ts.s, TransferStatusEnum::COMPLETED)
        << "budget=1 must permit exactly one failover to TCP";
    EXPECT_EQ(fake_tcp->submit_calls.load(), 1);

    EXPECT_TRUE(engine.freeBatch(batch_id).ok());
    EXPECT_TRUE(engine.unregisterLocalMemory(buf.data(), kBufLen).ok());
}

// ---------------------------------------------------------------------------
// D: Tasks in the same logical workload maintain independent failover
//    state.
//
// Workload is two submissions:
//   - task0: RDMA *and* TCP always fail -> must end FAILED
//   - task1: RDMA succeeds              -> must end COMPLETED, no TCP hit
//
// This pins down that one task's exhausted failover budget does not
// "infect" another task: the engine must track failover_count per-task,
// not per-batch, per-transport, or per-engine. A regression that made
// the counter global or batch-scoped would flip task1 to FAILED or
// trigger a spurious TCP submit.
//
// Uses PerRequestFaultProxy so we can make RDMA fail *only* for the
// specific buffer address of task0.
// ---------------------------------------------------------------------------

TEST(EngineFailoverE2E, PerTaskFailoverCountsAreIndependent) {
    auto cfg = makeMinimalP2PConfig();
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());

    auto fake_rdma = std::make_shared<FakeTransport>(RDMA);
    auto fake_tcp = std::make_shared<FakeTransport>(TCP);

    constexpr size_t kBufLen = 4096;
    std::vector<uint8_t> buf0(kBufLen, 0xAA);
    std::vector<uint8_t> buf1(kBufLen, 0xBB);

    const uint64_t failing_addr = reinterpret_cast<uint64_t>(buf0.data());

    auto proxied_rdma = std::make_shared<PerRequestFaultProxy>(
        fake_rdma, [failing_addr](const Request& r) {
            return r.target_offset == failing_addr;
        });
    auto proxied_tcp = std::make_shared<PerRequestFaultProxy>(
        fake_tcp, [failing_addr](const Request& r) {
            return r.target_offset == failing_addr;
        });

    std::string seg_name = engine.getSegmentName();
    ASSERT_TRUE(proxied_rdma->install(seg_name, nullptr, nullptr).ok());
    ASSERT_TRUE(proxied_tcp->install(seg_name, nullptr, nullptr).ok());
    engine.swapTransportForTest(RDMA, proxied_rdma);
    engine.swapTransportForTest(TCP, proxied_tcp);

    ASSERT_TRUE(engine.registerLocalMemory(buf0.data(), kBufLen).ok());
    ASSERT_TRUE(engine.registerLocalMemory(buf1.data(), kBufLen).ok());

    auto submit = [&](uint8_t* source) -> BatchID {
        BatchID b = engine.allocateBatch(1);
        EXPECT_NE(b, (BatchID)0);
        Request req;
        req.opcode = Request::WRITE;
        req.source = source;
        req.target_id = LOCAL_SEGMENT_ID;
        req.target_offset = reinterpret_cast<uint64_t>(source);
        req.length = kBufLen;
        EXPECT_TRUE(engine.submitTransfer(b, {req}).ok());
        return b;
    };

    BatchID b0 = submit(buf0.data());  // must FAIL on both
    BatchID b1 = submit(buf1.data());  // must SUCCEED on RDMA

    auto ts0 = pollUntilDone(engine, b0, 0);
    auto ts1 = pollUntilDone(engine, b1, 0);

    EXPECT_EQ(ts0.s, TransferStatusEnum::FAILED)
        << "task0 should exhaust all transports and end FAILED";
    EXPECT_EQ(ts1.s, TransferStatusEnum::COMPLETED)
        << "task1 must be unaffected by task0's failover exhaustion";

    // Under status-corruption injection submits always succeed; the proxy
    // corrupts only getTransferStatus. So both tasks hit RDMA at submit
    // (rdma +2). task0's RDMA completion is corrupted -> failover to TCP
    // -> TCP submit (+1), also corrupted -> no more transports -> FAILED.
    // task1 completes cleanly on RDMA with no TCP touch.
    EXPECT_EQ(fake_rdma->submit_calls.load(), 2);
    EXPECT_EQ(fake_tcp->submit_calls.load(), 1);

    EXPECT_TRUE(engine.freeBatch(b0).ok());
    EXPECT_TRUE(engine.freeBatch(b1).ok());
    EXPECT_TRUE(engine.unregisterLocalMemory(buf0.data(), kBufLen).ok());
    EXPECT_TRUE(engine.unregisterLocalMemory(buf1.data(), kBufLen).ok());
}

// ---------------------------------------------------------------------------
// S*: Submit-stage failover. The primary transport fails synchronously inside
// submitTransferTasks() (e.g. NVLink IPC relocation error). The engine must
// walk the remaining candidates instead of terminal-failing with type=UNSPEC.
// ---------------------------------------------------------------------------

namespace {

void installFailingPrimaryWithSecondary(
    TransferEngineImpl& engine, std::shared_ptr<FakeTransport>& primary,
    std::shared_ptr<FakeTransport>& secondary) {
    primary =
        std::make_shared<FakeTransport>(RDMA, FakeTransport::StatusFactory{},
                                        FakeTransport::PollStatusFactory{},
                                        /*force_submit_fail=*/true);
    secondary = std::make_shared<FakeTransport>(TCP);
    std::string seg_name = engine.getSegmentName();
    ASSERT_TRUE(primary->install(seg_name, nullptr, nullptr).ok());
    ASSERT_TRUE(secondary->install(seg_name, nullptr, nullptr).ok());
    engine.swapTransportForTest(RDMA, primary);
    engine.swapTransportForTest(TCP, secondary);
}

}  // namespace

TEST(EngineFailoverE2E, SubmitStageFailureFailsOverToSecondary) {
    auto cfg = makeMinimalP2PConfig();
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());

    std::shared_ptr<FakeTransport> fake_rdma;
    std::shared_ptr<FakeTransport> fake_tcp;
    installFailingPrimaryWithSecondary(engine, fake_rdma, fake_tcp);

    constexpr size_t kBufLen = 4096;
    std::vector<uint8_t> buf(kBufLen, 0x7e);
    ASSERT_TRUE(engine.registerLocalMemory(buf.data(), kBufLen).ok());

    BatchID batch_id = engine.allocateBatch(8);
    ASSERT_NE(batch_id, (BatchID)0);

    Request req;
    req.opcode = Request::WRITE;
    req.source = buf.data();
    req.target_id = LOCAL_SEGMENT_ID;
    req.target_offset = reinterpret_cast<uint64_t>(buf.data());
    req.length = kBufLen;

    ASSERT_TRUE(engine.submitTransfer(batch_id, {req}).ok());

    auto final_status = pollUntilDone(engine, batch_id, 0);
    EXPECT_EQ(final_status.s, TransferStatusEnum::COMPLETED);

    // One failed synchronous submit on RDMA, one successful submit on TCP.
    EXPECT_EQ(fake_rdma->submit_calls.load(), 1);
    EXPECT_EQ(fake_tcp->submit_calls.load(), 1);

    EXPECT_TRUE(engine.freeBatch(batch_id).ok());
    EXPECT_TRUE(engine.unregisterLocalMemory(buf.data(), kBufLen).ok());
}

TEST(EngineFailoverE2E, SubmitStageFailureExhaustsBudget) {
    auto cfg = makeMinimalP2PConfig();
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());

    std::shared_ptr<FakeTransport> fake_rdma;
    std::shared_ptr<FakeTransport> fake_tcp;
    installFailingPrimaryWithSecondary(engine, fake_rdma, fake_tcp);
    // The secondary fails synchronously too: every transport rejects the
    // submit, so the task must end terminally FAILED.
    auto failing_tcp = std::make_shared<FakeTransport>(
        TCP, FakeTransport::StatusFactory{}, FakeTransport::PollStatusFactory{},
        /*force_submit_fail=*/true);
    std::string seg_name = engine.getSegmentName();
    ASSERT_TRUE(failing_tcp->install(seg_name, nullptr, nullptr).ok());
    engine.swapTransportForTest(TCP, failing_tcp);

    constexpr size_t kBufLen = 4096;
    std::vector<uint8_t> buf(kBufLen, 0x5c);
    ASSERT_TRUE(engine.registerLocalMemory(buf.data(), kBufLen).ok());

    BatchID batch_id = engine.allocateBatch(8);
    ASSERT_NE(batch_id, (BatchID)0);

    Request req;
    req.opcode = Request::WRITE;
    req.source = buf.data();
    req.target_id = LOCAL_SEGMENT_ID;
    req.target_offset = reinterpret_cast<uint64_t>(buf.data());
    req.length = kBufLen;

    ASSERT_TRUE(engine.submitTransfer(batch_id, {req}).ok());

    auto final_status = pollUntilDone(engine, batch_id, 0);
    EXPECT_EQ(final_status.s, TransferStatusEnum::FAILED);

    // Initial submit on RDMA plus exactly one failover attempt on TCP.
    EXPECT_EQ(fake_rdma->submit_calls.load(), 1);
    EXPECT_EQ(failing_tcp->submit_calls.load(), 1);

    EXPECT_TRUE(engine.freeBatch(batch_id).ok());
    EXPECT_TRUE(engine.unregisterLocalMemory(buf.data(), kBufLen).ok());
}

TEST(EngineFailoverE2E, SubmitStageFailoverWithDerivedTasks) {
    auto cfg = makeMinimalP2PConfig();
    cfg->set("merge_requests", true);
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());

    std::shared_ptr<FakeTransport> fake_rdma;
    std::shared_ptr<FakeTransport> fake_tcp;
    installFailingPrimaryWithSecondary(engine, fake_rdma, fake_tcp);

    constexpr size_t kHalf = 2048;
    constexpr size_t kBufLen = kHalf * 2;
    std::vector<uint8_t> buf(kBufLen, 0x3a);
    ASSERT_TRUE(engine.registerLocalMemory(buf.data(), kBufLen).ok());

    BatchID batch_id = engine.allocateBatch(8);
    ASSERT_NE(batch_id, (BatchID)0);

    // Two adjacent requests with adjacent targets merge into one owner task
    // plus one derived alias.
    Request first;
    first.opcode = Request::WRITE;
    first.source = buf.data();
    first.target_id = LOCAL_SEGMENT_ID;
    first.target_offset = reinterpret_cast<uint64_t>(buf.data());
    first.length = kHalf;

    Request second = first;
    second.source = buf.data() + kHalf;
    second.target_offset = reinterpret_cast<uint64_t>(buf.data()) + kHalf;

    ASSERT_TRUE(engine.submitTransfer(batch_id, {first, second}).ok());

    auto status0 = pollUntilDone(engine, batch_id, 0);
    auto status1 = pollUntilDone(engine, batch_id, 1);
    EXPECT_EQ(status0.s, TransferStatusEnum::COMPLETED);
    EXPECT_EQ(status1.s, TransferStatusEnum::COMPLETED);

    // The merged transfer is re-posted exactly ONCE on the fallback: the
    // derived alias must not cause a duplicate physical submission. Both the
    // failed RDMA submit and the recovered TCP submit see the single merged
    // (4096-byte) request.
    EXPECT_EQ(fake_rdma->submit_calls.load(), 1);
    EXPECT_EQ(fake_rdma->submitted_request_count.load(), 1);
    EXPECT_EQ(fake_tcp->submit_calls.load(), 1);
    EXPECT_EQ(fake_tcp->submitted_request_count.load(), 1);

    EXPECT_TRUE(engine.freeBatch(batch_id).ok());
    EXPECT_TRUE(engine.unregisterLocalMemory(buf.data(), kBufLen).ok());
}

TEST(EngineFailoverE2E, MergedStagingRequestsShareOneSubmission) {
    for (bool queued : {false, true}) {
        for (bool fail : {false, true}) {
            for (auto opcode : {Request::READ, Request::WRITE}) {
                SCOPED_TRACE(::testing::Message()
                             << "queued=" << queued << " fail=" << fail
                             << " opcode=" << opcode);
                auto cfg = makeMinimalP2PConfig();
                cfg->set("merge_requests", true);
                cfg->set("enable_runtime_queue", queued);
                cfg->set("max_failover_attempts", 0);
                cfg->set("use_legacy_transport_selection", false);

                constexpr size_t kLengths[] = {512, 1024, 1536, 1024};
                constexpr size_t kLength = 4096;
                std::vector<uint8_t> local(kLength), remote(kLength);
                std::atomic<bool> complete{false};
                std::atomic<size_t> submitted_bytes{0};
                TransferEngineImpl target(cfg), initiator(cfg);
                ASSERT_TRUE(target.available());
                ASSERT_TRUE(initiator.available());
                auto network = std::make_shared<FakeTransport>(
                    TCP,
                    [&](const Request& request) {
                        submitted_bytes += request.length;
                        return TransferStatus{PENDING, 0};
                    },
                    [&](const Request& request, int) {
                        if (!complete.load()) return TransferStatus{PENDING, 0};
                        return fail ? TransferStatus{FAILED, 0}
                                    : TransferStatus{COMPLETED, request.length};
                    });
                initiator.swapTransportForTest(TCP, network);
                target.swapTransportForTest(
                    TCP, std::make_shared<FakeTransport>(TCP));
                ASSERT_TRUE(
                    initiator.registerLocalMemory(local.data(), kLength).ok());
                ASSERT_TRUE(
                    target.registerLocalMemory(remote.data(), kLength).ok());
                SegmentID peer;
                ASSERT_TRUE(
                    initiator.openSegment(peer, target.getSegmentName()).ok());
                // Advertise a device buffer only in the initiator's cache.
                // The peer uses host memory and the existing fake transport,
                // exercising staging without a device SDK or hardware.
                ASSERT_TRUE(
                    TransferEngineImplTestPeer::setCachedPeerBufferToMlu(
                        initiator, peer,
                        reinterpret_cast<uint64_t>(remote.data()), kLength)
                        .ok());

                std::vector<Request> requests;
                size_t offset = 0;
                for (size_t length : kLengths) {
                    Request request;
                    request.opcode = opcode;
                    request.source = local.data() + offset;
                    request.target_id = peer;
                    request.target_offset =
                        reinterpret_cast<uint64_t>(remote.data()) + offset;
                    request.length = length;
                    requests.push_back(request);
                    offset += length;
                }
                const auto batch = initiator.allocateBatch(requests.size());
                ASSERT_NE(batch, static_cast<BatchID>(0));
                ASSERT_TRUE(initiator.submitTransfer(batch, requests).ok());
                TransferStatus status{};
                EXPECT_TRUE(initiator.getTransferStatus(batch, 3, status).ok());
                EXPECT_EQ(status.s, PENDING);
                EXPECT_EQ(status.transferred_bytes, 0u);
                complete.store(true);

                // Poll aliases before their owner and preserve each request's
                // original length, even though the physical request is merged.
                for (size_t task_id : {3U, 2U, 1U, 0U}) {
                    status = pollUntilDone(initiator, batch, task_id);
                    EXPECT_EQ(status.s, fail ? FAILED : COMPLETED);
                    EXPECT_EQ(status.transferred_bytes,
                              fail ? 0u : kLengths[task_id]);
                }
                EXPECT_TRUE(initiator.getTransferStatus(batch, status).ok());
                EXPECT_EQ(status.s, fail ? FAILED : COMPLETED);
                EXPECT_EQ(status.transferred_bytes, fail ? 0u : kLength);
                EXPECT_EQ(network->submitted_request_count.load(), 1);
                EXPECT_EQ(submitted_bytes.load(), kLength);

                EXPECT_TRUE(initiator.freeBatch(batch).ok());
                EXPECT_TRUE(initiator.closeSegment(peer).ok());
                EXPECT_TRUE(initiator.unregisterLocalMemory(local.data()).ok());
                EXPECT_TRUE(target.unregisterLocalMemory(remote.data()).ok());
            }
        }
    }
}

TEST(EngineFailoverE2E, PollStageFailoverWithDerivedTasksRunsOnce) {
    auto cfg = makeMinimalP2PConfig();
    cfg->set("merge_requests", true);
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());

    auto fake_rdma = std::make_shared<FakeTransport>(
        RDMA, FakeTransport::StatusFactory{}, [](const Request&, int) {
            return TransferStatus{TransferStatusEnum::FAILED, 0};
        });
    auto fake_tcp = std::make_shared<FakeTransport>(TCP);
    std::string segment_name = engine.getSegmentName();
    ASSERT_TRUE(fake_rdma->install(segment_name, nullptr, nullptr).ok());
    ASSERT_TRUE(fake_tcp->install(segment_name, nullptr, nullptr).ok());
    engine.swapTransportForTest(RDMA, fake_rdma);
    engine.swapTransportForTest(TCP, fake_tcp);

    constexpr size_t kHalf = 2048;
    std::vector<uint8_t> buffer(kHalf * 2, 0x4b);
    ASSERT_TRUE(engine.registerLocalMemory(buffer.data(), buffer.size()).ok());

    BatchID batch_id = engine.allocateBatch(2);
    ASSERT_NE(batch_id, static_cast<BatchID>(0));
    Request first;
    first.opcode = Request::WRITE;
    first.source = buffer.data();
    first.target_id = LOCAL_SEGMENT_ID;
    first.target_offset = reinterpret_cast<uint64_t>(buffer.data());
    first.length = kHalf;
    Request second = first;
    second.source = buffer.data() + kHalf;
    second.target_offset += kHalf;
    ASSERT_TRUE(engine.submitTransfer(batch_id, {first, second}).ok());

    auto derived_status = pollUntilDone(engine, batch_id, 1);
    auto owner_status = pollUntilDone(engine, batch_id, 0);
    EXPECT_EQ(derived_status.s, TransferStatusEnum::COMPLETED);
    EXPECT_EQ(owner_status.s, TransferStatusEnum::COMPLETED);
    EXPECT_EQ(fake_rdma->submit_calls.load(), 1);
    EXPECT_EQ(fake_tcp->submit_calls.load(), 1);
    EXPECT_EQ(fake_tcp->submitted_request_count.load(), 1);

    EXPECT_TRUE(engine.freeBatch(batch_id).ok());
    EXPECT_TRUE(
        engine.unregisterLocalMemory(buffer.data(), buffer.size()).ok());
}

class PollStageRejectedFallbackTest
    : public ::testing::TestWithParam<std::tuple<bool, int, int>> {};

TEST_P(PollStageRejectedFallbackTest, ContinuesWithinRemainingBudget) {
    const auto [queued, poll_mode, max_attempts] = GetParam();
    auto cfg = makeMinimalP2PConfig();
    cfg->set("merge_requests", true);
    cfg->set("max_failover_attempts", max_attempts);
    cfg->set("enable_runtime_queue", queued);
    cfg->set("runtime_queue/max_outstanding_owners", 16UL);
    cfg->set("runtime_queue/max_outstanding_bytes", 1UL << 20);
    cfg->set("runtime_queue/max_dispatch_owners", 16UL);
    cfg->set("runtime_queue/max_dispatch_bytes", 1UL << 20);
    cfg->set("runtime_queue/staging_owner_reserve", 0UL);
    cfg->set("runtime_queue/staging_byte_reserve", 0UL);
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());

    // Buffer registration advertises these in RDMA -> SHM -> TCP order.
    auto primary = std::make_shared<FakeTransport>(
        RDMA, FakeTransport::StatusFactory{},
        [](const Request&, int) { return TransferStatus{FAILED, 0}; });
    auto rejected = std::make_shared<FakeTransport>(
        SHM, FakeTransport::StatusFactory{}, FakeTransport::PollStatusFactory{},
        /*force_submit_fail=*/true);
    auto healthy = std::make_shared<FakeTransport>(TCP);
    engine.swapTransportForTest(RDMA, primary);
    engine.swapTransportForTest(SHM, rejected);
    engine.swapTransportForTest(TCP, healthy);

    constexpr size_t kHalf = 2048;
    std::vector<uint8_t> buffer(kHalf * 2, 0x6c);
    ASSERT_TRUE(engine.registerLocalMemory(buffer.data(), buffer.size()).ok());
    const auto batch_id = engine.allocateBatch(2);
    ASSERT_NE(batch_id, static_cast<BatchID>(0));
    Request first{Request::WRITE, buffer.data(), LOCAL_SEGMENT_ID,
                  reinterpret_cast<uint64_t>(buffer.data()), kHalf};
    Request second = first;
    second.source = buffer.data() + kHalf;
    second.target_offset += kHalf;
    ASSERT_TRUE(engine.submitTransfer(batch_id, {first, second}).ok());

    TransferStatus status{PENDING, 0};
    for (int step = 0; step < 3 && status.s == PENDING; ++step) {
        Status result;
        if (poll_mode == 0) {
            // Poll the derived task first to exercise physical-owner routing.
            result = engine.getTransferStatus(batch_id, 1, status);
        } else if (poll_mode == 1) {
            result = engine.getTransferStatus(batch_id, status);
        } else {
            result = engine.progressBatch(batch_id, status);
        }
        EXPECT_TRUE(result.ok()) << result.ToString();
        if (!result.ok()) break;
    }
    const auto expected = max_attempts == 2 ? COMPLETED : FAILED;
    EXPECT_EQ(status.s, expected);

    // A rejected submit creates no sub-batch slot. Repeated public polls
    // must return the final outcome without touching that nonexistent slot.
    for (size_t task_id : {0U, 1U}) {
        const auto result = engine.getTransferStatus(batch_id, task_id, status);
        EXPECT_TRUE(result.ok()) << result.ToString();
        EXPECT_EQ(status.s, expected);
        if (expected == COMPLETED) EXPECT_EQ(status.transferred_bytes, kHalf);
    }
    EXPECT_EQ(primary->submitted_request_count.load(), 1);
    EXPECT_EQ(rejected->submit_calls.load(), 1);
    EXPECT_EQ(rejected->submitted_request_count.load(), 1);
    EXPECT_EQ(rejected->status_calls.load(), 0);
    EXPECT_EQ(healthy->submit_calls.load(), max_attempts == 2 ? 1 : 0);
    EXPECT_EQ(healthy->submitted_request_count.load(),
              max_attempts == 2 ? 1 : 0);

    EXPECT_TRUE(engine.freeBatch(batch_id).ok());
    EXPECT_TRUE(
        engine.unregisterLocalMemory(buffer.data(), buffer.size()).ok());
}

INSTANTIATE_TEST_SUITE_P(EngineFailoverE2E, PollStageRejectedFallbackTest,
                         ::testing::Combine(::testing::Bool(),
                                            ::testing::Values(0, 1, 2),
                                            ::testing::Values(1, 2)));

TEST(EngineFailoverE2E, PollFailureSkipsUnlinkedShmAndTransfersOverHpTcp) {
    auto cfg = makeMinimalP2PConfig();
    cfg->set("max_failover_attempts", 2);
    cfg->set("transports/shm/enable", true);
    cfg->set("transports/hp_tcp/enable", true);
    cfg->set("transports/hp_tcp/bind_address", "127.0.0.1");
    cfg->set("transports/hp_tcp/advertise_address", "127.0.0.1");
    cfg->set("transports/hp_tcp/port", 0);
    cfg->set("transports/hp_tcp/worker_count", 1);
    cfg->set("transports/hp_tcp/connect_timeout_ms", 1000);
    cfg->set("transports/hp_tcp/progress_timeout_ms", 1000);

    constexpr size_t kLength = 4096;
    std::vector<uint8_t> local(kLength);
    TransferEngineImpl target(cfg);
    TransferEngineImpl initiator(cfg);
    ASSERT_TRUE(target.available());
    ASSERT_TRUE(initiator.available());
    auto primary = std::make_shared<FakeTransport>(
        RDMA, FakeTransport::StatusFactory{},
        [](const Request&, int) { return TransferStatus{FAILED, 0}; });
    initiator.swapTransportForTest(RDMA, primary);
    target.swapTransportForTest(RDMA, std::make_shared<FakeTransport>(RDMA));

    MemoryOptions options;
    options.type = SHM;
    void* remote = nullptr;
    ASSERT_TRUE(target.allocateLocalMemory(&remote, kLength, options).ok());
    ASSERT_FALSE(options.shm_path.empty());
    // Register all three routes, keeping the real SHM allocation metadata.
    options.type = UNSPEC;
    ASSERT_TRUE(target.registerLocalMemory({remote}, {kLength}, options).ok());
    ASSERT_TRUE(initiator.registerLocalMemory(local.data(), local.size()).ok());
    SegmentID peer;
    ASSERT_TRUE(initiator.openSegment(peer, target.getSegmentName()).ok());

    // Unlinking preserves the target mapping but prevents a new SHM consumer
    // from opening it. The real SHM transport must reject before copying;
    // recovery then needs the real HP TCP loopback data path.
    ASSERT_EQ(shm_unlink(options.shm_path.c_str()), 0);
    for (const auto opcode : {Request::READ, Request::WRITE}) {
        for (size_t i = 0; i < kLength; ++i) {
            local[i] = static_cast<uint8_t>(i * 7);
            static_cast<uint8_t*>(remote)[i] = static_cast<uint8_t>(i * 13 + 3);
        }
        const auto batch_id = initiator.allocateBatch(1);
        ASSERT_NE(batch_id, static_cast<BatchID>(0));
        Request request{opcode, local.data(), peer,
                        reinterpret_cast<uint64_t>(remote), kLength};
        ASSERT_TRUE(initiator.submitTransfer(batch_id, {request}).ok());
        const auto status = pollUntilDone(initiator, batch_id, 0);
        EXPECT_EQ(status.s, COMPLETED);
        EXPECT_EQ(status.transferred_bytes, kLength);
        EXPECT_EQ(std::memcmp(local.data(), remote, kLength), 0);
        EXPECT_TRUE(initiator.freeBatch(batch_id).ok());
    }
    EXPECT_EQ(primary->submit_calls.load(), 2);
    EXPECT_TRUE(initiator.closeSegment(peer).ok());
    EXPECT_TRUE(initiator.unregisterLocalMemory(local.data()).ok());
    EXPECT_TRUE(target.unregisterLocalMemory(remote).ok());
    EXPECT_TRUE(target.freeLocalMemory(remote).ok());
}

TEST(EngineFailoverE2E, DerivedCancellationFollowsPollStageFailoverOwner) {
    auto cfg = makeMinimalP2PConfig();
    cfg->set("merge_requests", true);
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());

    auto fake_rdma = std::make_shared<FakeTransport>(
        RDMA, FakeTransport::StatusFactory{}, [](const Request&, int) {
            return TransferStatus{TransferStatusEnum::FAILED, 0};
        });
    auto fake_tcp = std::make_shared<FakeTransport>(
        TCP, FakeTransport::StatusFactory{}, [](const Request&, int) {
            return TransferStatus{TransferStatusEnum::PENDING, 0};
        });
    std::string segment_name = engine.getSegmentName();
    ASSERT_TRUE(fake_rdma->install(segment_name, nullptr, nullptr).ok());
    ASSERT_TRUE(fake_tcp->install(segment_name, nullptr, nullptr).ok());
    engine.swapTransportForTest(RDMA, fake_rdma);
    engine.swapTransportForTest(TCP, fake_tcp);

    constexpr size_t kHalf = 2048;
    std::vector<uint8_t> buffer(kHalf * 4, 0x5c);
    ASSERT_TRUE(engine.registerLocalMemory(buffer.data(), buffer.size()).ok());

    BatchID batch_id = engine.allocateBatch(3);
    ASSERT_NE(batch_id, static_cast<BatchID>(0));
    Request first;
    first.opcode = Request::WRITE;
    first.source = buffer.data();
    first.target_id = LOCAL_SEGMENT_ID;
    first.target_offset = reinterpret_cast<uint64_t>(buffer.data());
    first.length = kHalf;
    Request second = first;
    second.source = buffer.data() + kHalf;
    second.target_offset += kHalf;
    Request unrelated = first;
    unrelated.source = buffer.data() + 3 * kHalf;
    unrelated.target_offset += 3 * kHalf;
    ASSERT_TRUE(
        engine.submitTransfer(batch_id, {first, second, unrelated}).ok());

    TransferStatus derived{};
    ASSERT_TRUE(engine.getTransferStatus(batch_id, 1, derived).ok());
    EXPECT_EQ(derived.s, TransferStatusEnum::PENDING);
    EXPECT_EQ(fake_rdma->submit_calls.load(), 1);
    EXPECT_EQ(fake_tcp->submit_calls.load(), 1);

    TransferStatus unrelated_status{};
    ASSERT_TRUE(engine.getTransferStatus(batch_id, 2, unrelated_status).ok());
    EXPECT_EQ(unrelated_status.s, TransferStatusEnum::PENDING);
    EXPECT_EQ(fake_tcp->submit_calls.load(), 2);

    ASSERT_TRUE(engine.cancelTransfer(batch_id, 1).ok());
    EXPECT_EQ(fake_rdma->cancel_calls.load(), 0);
    EXPECT_EQ(fake_tcp->cancel_calls.load(), 1);

    TransferStatus owner{};
    ASSERT_TRUE(engine.getTransferStatus(batch_id, 0, owner).ok());
    EXPECT_EQ(owner.s, TransferStatusEnum::CANCELED);
    ASSERT_TRUE(engine.getTransferStatus(batch_id, 1, derived).ok());
    EXPECT_EQ(derived.s, TransferStatusEnum::CANCELED);
    ASSERT_TRUE(engine.getTransferStatus(batch_id, 2, unrelated_status).ok());
    EXPECT_EQ(unrelated_status.s, TransferStatusEnum::PENDING);

    ASSERT_TRUE(engine.cancelTransfer(batch_id, 2).ok());
    EXPECT_EQ(fake_tcp->cancel_calls.load(), 2);

    EXPECT_TRUE(engine.freeBatch(batch_id).ok());
    EXPECT_TRUE(
        engine.unregisterLocalMemory(buffer.data(), buffer.size()).ok());
}

TEST(EngineFailoverE2E, QueuedPathSubmitStageFailover) {
    auto cfg = makeMinimalP2PConfig();
    cfg->set("enable_runtime_queue", true);
    cfg->set("runtime_queue/max_outstanding_owners", 16UL);
    cfg->set("runtime_queue/max_outstanding_bytes", 1UL << 20);
    cfg->set("runtime_queue/max_dispatch_owners", 16UL);
    cfg->set("runtime_queue/max_dispatch_bytes", 1UL << 20);
    cfg->set("runtime_queue/staging_owner_reserve", 0UL);
    cfg->set("runtime_queue/staging_byte_reserve", 0UL);
    cfg->set("runtime_queue/progress_fallback_interval_us", 50000UL);
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());

    std::shared_ptr<FakeTransport> fake_rdma;
    std::shared_ptr<FakeTransport> fake_tcp;
    installFailingPrimaryWithSecondary(engine, fake_rdma, fake_tcp);

    constexpr size_t kBufLen = 4096;
    std::vector<uint8_t> buf(kBufLen, 0x99);
    ASSERT_TRUE(engine.registerLocalMemory(buf.data(), kBufLen).ok());

    BatchID batch_id = engine.allocateBatch(8);
    ASSERT_NE(batch_id, (BatchID)0);

    Request req;
    req.opcode = Request::WRITE;
    req.source = buf.data();
    req.target_id = LOCAL_SEGMENT_ID;
    req.target_offset = reinterpret_cast<uint64_t>(buf.data());
    req.length = kBufLen;

    ASSERT_TRUE(engine.submitTransfer(batch_id, {req}).ok());

    auto final_status = pollUntilDone(engine, batch_id, 0);
    EXPECT_EQ(final_status.s, TransferStatusEnum::COMPLETED);

    // The queued dispatch path submitted once on RDMA (failed synchronously)
    // and recovered on TCP.
    EXPECT_EQ(fake_rdma->submit_calls.load(), 1);
    EXPECT_EQ(fake_tcp->submit_calls.load(), 1);

    EXPECT_TRUE(engine.freeBatch(batch_id).ok());
    EXPECT_TRUE(engine.unregisterLocalMemory(buf.data(), kBufLen).ok());
}

namespace {

// Regression transport for the all-or-nothing submission contract (see
// Transport::submitTransferTasks): on its first submit call it accepts the
// first accept_count requests into its sub-batch, then hits an internal
// error and rolls the appends back before returning the error — what a
// contract-compliant transport must do when a partial submission fails
// mid-batch. The engine must recover via submit-stage failover, every
// request must execute exactly once, and the original attempt must settle
// cleanly.
class PartialAcceptThenFailTransport : public FakeTransport {
   public:
    PartialAcceptThenFailTransport(TransportType self_type, size_t accept_count)
        : FakeTransport(self_type), accept_count_(accept_count) {}

    std::atomic<int> rollback_count{0};
    FakeSubBatch* last_sub_batch = nullptr;

    Status submitTransferTasks(
        SubBatchRef batch, const std::vector<Request>& request_list) override {
        ++submit_calls;
        if (failed_once_) {
            return FakeTransport::submitTransferTasks(batch, request_list);
        }
        failed_once_ = true;
        auto* fb = static_cast<FakeSubBatch*>(batch);
        last_sub_batch = fb;
        const size_t accepted = accept_count_ < request_list.size()
                                    ? accept_count_
                                    : request_list.size();
        // Partially accept a prefix of the batch...
        for (size_t i = 0; i < accepted; ++i) {
            fb->requests.push_back(request_list[i]);
            fb->statuses.push_back(
                {TransferStatusEnum::COMPLETED, request_list[i].length});
            fb->poll_counts.push_back(0);
            fb->task_count++;
        }
        // ... then hit an error and roll the prefix back so the failed
        // submission leaves the sub-batch unchanged.
        for (size_t i = 0; i < accepted; ++i) {
            fb->requests.pop_back();
            fb->statuses.pop_back();
            fb->poll_counts.pop_back();
        }
        fb->task_count -= (int)accepted;
        rollback_count += (int)accepted;
        return Status::InternalError("partial submission rolled back" LOC_MARK);
    }

   private:
    size_t accept_count_;
    bool failed_once_ = false;
};

}  // namespace

TEST(EngineFailoverE2E, SubmitStagePartialAcceptanceExecutesExactlyOnce) {
    auto cfg = makeMinimalP2PConfig();
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());

    constexpr size_t kNumRequests = 4;
    constexpr size_t kAcceptPrefix = 2;
    auto primary =
        std::make_shared<PartialAcceptThenFailTransport>(RDMA, kAcceptPrefix);
    auto secondary = std::make_shared<FakeTransport>(TCP);
    std::string seg_name = engine.getSegmentName();
    ASSERT_TRUE(primary->install(seg_name, nullptr, nullptr).ok());
    ASSERT_TRUE(secondary->install(seg_name, nullptr, nullptr).ok());
    engine.swapTransportForTest(RDMA, primary);
    engine.swapTransportForTest(TCP, secondary);

    constexpr size_t kBufLen = 4096;
    std::vector<uint8_t> buf(kBufLen * kNumRequests, 0x6b);
    ASSERT_TRUE(engine.registerLocalMemory(buf.data(), buf.size()).ok());

    BatchID batch_id = engine.allocateBatch(8);
    ASSERT_NE(batch_id, (BatchID)0);

    std::vector<Request> requests;
    requests.reserve(kNumRequests);
    for (size_t i = 0; i < kNumRequests; ++i) {
        Request req;
        req.opcode = Request::WRITE;
        req.source = buf.data() + i * kBufLen;
        req.target_id = LOCAL_SEGMENT_ID;
        req.target_offset =
            reinterpret_cast<uint64_t>(buf.data() + i * kBufLen);
        req.length = kBufLen;
        requests.push_back(req);
    }

    ASSERT_TRUE(engine.submitTransfer(batch_id, requests).ok());

    for (size_t i = 0; i < kNumRequests; ++i) {
        auto status = pollUntilDone(engine, batch_id, i);
        EXPECT_EQ(status.s, TransferStatusEnum::COMPLETED);
    }

    // The failed RDMA submission rolled its accepted prefix back: the
    // original attempt settled cleanly with no lingering tasks in the
    // sub-batch.
    EXPECT_EQ(primary->submit_calls.load(), 1);
    EXPECT_EQ(primary->rollback_count.load(), (int)kAcceptPrefix);
    ASSERT_NE(primary->last_sub_batch, nullptr);
    EXPECT_EQ(primary->last_sub_batch->task_count, 0);
    EXPECT_TRUE(primary->last_sub_batch->requests.empty());

    // Every request executed exactly once, on the fallback transport.
    EXPECT_EQ(secondary->submitted_request_count.load(), (int)kNumRequests);

    EXPECT_TRUE(engine.freeBatch(batch_id).ok());
    EXPECT_TRUE(engine.unregisterLocalMemory(buf.data(), buf.size()).ok());
}

TEST(MnnvlRuntimeTest, StrictPreventsSubmitAndPollDowngrade) {
    for (bool legacy : {false, true}) {
        for (bool strict : {false, true}) {
            for (bool submit_failure : {false, true}) {
                auto config = makeMinimalP2PConfig();
                config->set("use_legacy_transport_selection", legacy);
                TransferEngineImpl engine(config);
                ASSERT_TRUE(engine.available());
                TransferEngineImplTestPeer::setMnnvlOptions(engine, strict);
                auto fabric = std::make_shared<FakeMnnvlTransport>(
                    submit_failure, !submit_failure);
                auto tcp = std::make_shared<FakeTransport>(TCP);
                engine.swapTransportForTest(MNNVL, fabric);
                engine.swapTransportForTest(TCP, tcp);
                std::vector<uint8_t> buffer(4096);
                ASSERT_TRUE(
                    engine.registerLocalMemory(buffer.data(), buffer.size())
                        .ok());
                Request request;
                request.source = buffer.data();
                request.target_id = LOCAL_SEGMENT_ID;
                request.target_offset =
                    reinterpret_cast<uint64_t>(buffer.data());
                request.length = buffer.size();
                request.transport_hint = MNNVL;
                auto batch = engine.allocateBatch(1);
                const auto submit = engine.submitTransfer(batch, {request});
                if (!submit_failure || !strict) EXPECT_TRUE(submit.ok());
                EXPECT_EQ(pollUntilDone(engine, batch, 0).s,
                          strict ? FAILED : COMPLETED);
                EXPECT_EQ(fabric->submit_calls.load(), 1);
                EXPECT_EQ(tcp->submit_calls.load(), strict ? 0 : 1);
                EXPECT_TRUE(engine.freeBatch(batch).ok());
                EXPECT_TRUE(
                    engine.unregisterLocalMemory(buffer.data(), buffer.size())
                        .ok());
            }
        }
    }
}

TEST(MnnvlRuntimeTest, RequiredRegistrationRejectsFailureAndFalseSuccess) {
    for (bool false_success : {false, true}) {
        TransferEngineImpl engine(makeMinimalP2PConfig());
        ASSERT_TRUE(engine.available());
        TransferEngineImplTestPeer::setMnnvlOptions(engine, true);
        auto fabric = std::make_shared<FakeMnnvlTransport>();
        fabric->omit_export = false_success;
        fabric->fail_registration = !false_success;
        auto tcp = std::make_shared<FakeTransport>(TCP);
        engine.swapTransportForTest(MNNVL, fabric);
        engine.swapTransportForTest(TCP, tcp);
        std::vector<uint8_t> first(4096), second(4096);
        MemoryOptions options;
        EXPECT_FALSE(engine
                         .registerLocalMemory({first.data(), second.data()},
                                              {first.size(), second.size()},
                                              options)
                         .ok());
        EXPECT_EQ(fabric->removed, 2);
        EXPECT_EQ(tcp->add_mem_calls.load(), 0);
        SegmentInfo info;
        ASSERT_TRUE(engine.getSegmentInfo(LOCAL_SEGMENT_ID, info).ok());
        EXPECT_TRUE(info.buffers.empty());
    }
}

TEST(MnnvlRuntimeTest, LocalOnlyDuplicateCannotMasqueradeAsExported) {
    TransferEngineImpl engine(makeMinimalP2PConfig());
    ASSERT_TRUE(engine.available());
    TransferEngineImplTestPeer::setMnnvlOptions(engine, true);
    engine.swapTransportForTest(MNNVL, std::make_shared<FakeMnnvlTransport>());
    engine.swapTransportForTest(TCP, std::make_shared<FakeTransport>(TCP));
    std::vector<uint8_t> buffer(4096);
    ASSERT_TRUE(
        engine
            .registerLocalMemory(buffer.data(), buffer.size(), kLocalReadWrite)
            .ok());
    EXPECT_FALSE(
        engine
            .registerLocalMemory(buffer.data(), buffer.size(), kGlobalReadWrite)
            .ok());
    EXPECT_TRUE(
        engine.unregisterLocalMemory(buffer.data(), buffer.size()).ok());
    SegmentInfo info;
    ASSERT_TRUE(engine.getSegmentInfo(LOCAL_SEGMENT_ID, info).ok());
    EXPECT_TRUE(
        info.buffers.empty());  // Failed duplicate rolled its refcount back.
}

TEST(MnnvlRuntimeTest, StrictAllocationSelectsMnnvlAndRejectsExplicitRdma) {
    TransferEngineImpl engine(makeMinimalP2PConfig());
    ASSERT_TRUE(engine.available());
    TransferEngineImplTestPeer::setMnnvlOptions(engine, true, false);
    auto fabric = std::make_shared<FakeMnnvlTransport>();
    engine.swapTransportForTest(MNNVL, fabric);
    engine.swapTransportForTest(RDMA, std::make_shared<FakeTransport>(RDMA));
    MemoryOptions options;
    options.location = "cuda:0";
    void* address = nullptr;
    ASSERT_TRUE(engine.allocateLocalMemory(&address, 4096, options).ok());
    EXPECT_EQ(options.type, MNNVL);
    EXPECT_EQ(fabric->allocations, 1);
    EXPECT_TRUE(engine.freeLocalMemory(address).ok());
    options.type = RDMA;
    EXPECT_TRUE(engine.allocateLocalMemory(&address, 4096, options)
                    .IsInvalidArgument());
}

// Strict MNNVL routing fails closed inside transport selection, not at submit
// time: commitPreparedSubmit() still accepts the submission, appends a task
// with type UNSPEC and logs the unroutable request. getTransferStatus() then
// reports that task FAILED with no bytes, and handleTaskStatus() suppresses
// failover for UNSPEC tasks, so no transport ever sees the request. Callers
// pass the task id that this submission appends to the batch.
void expectStrictRejection(TransferEngineImpl& engine, BatchID batch,
                           const Request& request, size_t task_id) {
    ASSERT_TRUE(engine.submitTransfer(batch, {request}).ok());
    const auto status = pollUntilDone(engine, batch, task_id);
    EXPECT_EQ(status.s, FAILED);
    EXPECT_EQ(status.transferred_bytes, 0U);
}

TEST(MnnvlRuntimeTest, StrictRouteRejectsConflictAndMissingExport) {
    TransferEngineImpl engine(makeMinimalP2PConfig());
    TransferEngineImpl peer(makeMinimalP2PConfig());
    ASSERT_TRUE(engine.available());
    ASSERT_TRUE(peer.available());
    TransferEngineImplTestPeer::setMnnvlOptions(engine, true);
    auto fabric = std::make_shared<FakeMnnvlTransport>();
    auto tcp = std::make_shared<FakeTransport>(TCP);
    engine.swapTransportForTest(MNNVL, fabric);
    engine.swapTransportForTest(TCP, tcp);
    std::vector<uint8_t> buffer(4096);
    ASSERT_TRUE(engine.registerLocalMemory(buffer.data(), buffer.size()).ok());
    Request request{};
    request.source = buffer.data();
    request.target_id = LOCAL_SEGMENT_ID;
    request.target_offset = reinterpret_cast<uint64_t>(buffer.data());
    request.length = buffer.size();
    auto batch = engine.allocateBatch(3);
    ASSERT_NE(batch, (BatchID)0);
    ASSERT_TRUE(engine.submitTransfer(batch, {request}).ok());
    request.transport_hint = TCP;
    expectStrictRejection(engine, batch, request, 1);
    request.transport_hint = UNSPEC;
    peer.swapTransportForTest(MNNVL, std::make_shared<FakeMnnvlTransport>());
    ASSERT_TRUE(peer.registerLocalMemory(buffer.data(), buffer.size()).ok());
    ASSERT_TRUE(TransferEngineImplTestPeer::clearFabricTag(peer).ok());
    ASSERT_TRUE(
        engine.openSegment(request.target_id, peer.getSegmentName()).ok());
    ASSERT_NE(request.target_id, LOCAL_SEGMENT_ID);
    expectStrictRejection(engine, batch, request, 2);
    EXPECT_TRUE(engine.closeSegment(request.target_id).ok());
    EXPECT_TRUE(peer.unregisterLocalMemory(buffer.data(), buffer.size()).ok());
    EXPECT_EQ(pollUntilDone(engine, batch, 0).s, COMPLETED);
    EXPECT_EQ(fabric->submit_calls.load(), 1);
    EXPECT_EQ(tcp->submit_calls.load(), 0);
    EXPECT_TRUE(engine.freeBatch(batch).ok());
    EXPECT_TRUE(
        engine.unregisterLocalMemory(buffer.data(), buffer.size()).ok());
}

TEST(MnnvlRuntimeTest, StrictLocalOnlyTargetsUseDefaultPolicyWithoutExport) {
    for (bool legacy : {false, true}) {
        for (bool register_tcp : {false, true}) {
            SCOPED_TRACE(::testing::Message()
                         << "legacy=" << legacy
                         << " register_tcp=" << register_tcp);
            auto config = makeMinimalP2PConfig();
            config->set("use_legacy_transport_selection", legacy);
            TransferEngineImpl engine(config);
            ASSERT_TRUE(engine.available());
            // Fake host buffers exercise strict routing through EGM; actual
            // CUDA byte-copy coverage lives in mnnvl_transport_test.cpp.
            TransferEngineImplTestPeer::setMnnvlOptions(engine, true);
            auto fabric = std::make_shared<FakeMnnvlTransport>();
            auto tcp = std::make_shared<FakeTransport>(TCP);
            engine.swapTransportForTest(MNNVL, fabric);
            engine.swapTransportForTest(TCP, tcp);
            std::vector<uint8_t> source(4096), target(4096);
            MemoryOptions options;
            options.type = register_tcp ? UNSPEC : MNNVL;
            options.perm = kLocalReadWrite;
            ASSERT_TRUE(engine
                            .registerLocalMemory({source.data(), target.data()},
                                                 {source.size(), target.size()},
                                                 options)
                            .ok());
            auto expect_unexported = [&] {
                auto local = TransferEngineImplTestPeer::metadata(engine)
                                 ->segmentManager()
                                 .getLocal();
                for (auto* address : {source.data(), target.data()}) {
                    auto* buffer = local->findBuffer(
                        reinterpret_cast<uint64_t>(address), source.size());
                    ASSERT_NE(buffer, nullptr);
                    EXPECT_EQ(buffer->permission, kLocalReadWrite);
                    EXPECT_TRUE(buffer->mnnvl_handle.empty());
                    const std::vector<TransportType> expected =
                        register_tcp ? std::vector<TransportType>{TCP}
                                     : std::vector<TransportType>{};
                    EXPECT_EQ(buffer->transports, expected);
                }
            };
            expect_unexported();
            Request request{};
            request.source = source.data();
            request.target_id = LOCAL_SEGMENT_ID;
            request.target_offset = reinterpret_cast<uint64_t>(target.data());
            request.length = target.size();
            auto batch = engine.allocateBatch(8);
            ASSERT_NE(batch, (BatchID)0);
            request.transport_hint = TCP;
            expectStrictRejection(engine, batch, request, 0);
            request.transport_hint = UNSPEC;
            request.policy_name = "unknown_policy";
            expectStrictRejection(engine, batch, request, 1);
            request.policy_name.reset();
            for (auto hint : {UNSPEC, MNNVL}) {
                for (auto opcode : {Request::READ, Request::WRITE}) {
                    request.transport_hint = hint;
                    request.opcode = opcode;
                    ASSERT_TRUE(engine.submitTransfer(batch, {request}).ok());
                }
            }
            for (size_t i = 2; i < 6; ++i) {
                const auto status = pollUntilDone(engine, batch, i);
                EXPECT_EQ(status.s, COMPLETED);
                EXPECT_EQ(status.transferred_bytes, request.length);
            }
            request.target_offset = 1;
            expectStrictRejection(engine, batch, request, 6);
            EXPECT_EQ(fabric->submit_calls.load(), 4);
            EXPECT_EQ(tcp->submit_calls.load(), 0);
            expect_unexported();
            EXPECT_TRUE(engine.freeBatch(batch).ok());
            EXPECT_TRUE(
                engine
                    .unregisterLocalMemory({source.data(), target.data()},
                                           {source.size(), target.size()})
                    .ok());
        }
    }
}

TEST(MnnvlRuntimeTest, StrictLocalOnlyPeerTargetsStillRequireExport) {
    for (bool legacy : {false, true}) {
        SCOPED_TRACE(::testing::Message() << "legacy=" << legacy);
        auto config = makeMinimalP2PConfig();
        config->set("use_legacy_transport_selection", legacy);
        TransferEngineImpl engine(config);
        TransferEngineImpl peer(makeMinimalP2PConfig());
        ASSERT_TRUE(engine.available());
        ASSERT_TRUE(peer.available());
        TransferEngineImplTestPeer::setMnnvlOptions(engine, true);
        auto fabric = std::make_shared<FakeMnnvlTransport>();
        auto tcp = std::make_shared<FakeTransport>(TCP);
        engine.swapTransportForTest(MNNVL, fabric);
        engine.swapTransportForTest(TCP, tcp);
        peer.swapTransportForTest(MNNVL,
                                  std::make_shared<FakeMnnvlTransport>());
        std::vector<uint8_t> source(4096), target(4096);
        MemoryOptions options;
        options.type = MNNVL;
        options.perm = kLocalReadWrite;
        ASSERT_TRUE(
            engine
                .registerLocalMemory({source.data()}, {source.size()}, options)
                .ok());
        ASSERT_TRUE(
            peer.registerLocalMemory({target.data()}, {target.size()}, options)
                .ok());
        Request request{};
        request.source = source.data();
        request.target_offset = reinterpret_cast<uint64_t>(target.data());
        request.length = target.size();
        ASSERT_TRUE(
            engine.openSegment(request.target_id, peer.getSegmentName()).ok());
        ASSERT_NE(request.target_id, LOCAL_SEGMENT_ID);
        auto batch = engine.allocateBatch(4);
        ASSERT_NE(batch, (BatchID)0);
        size_t task_id = 0;
        for (auto hint : {UNSPEC, MNNVL}) {
            for (auto opcode : {Request::READ, Request::WRITE}) {
                request.transport_hint = hint;
                request.opcode = opcode;
                expectStrictRejection(engine, batch, request, task_id++);
            }
        }
        EXPECT_EQ(fabric->submit_calls.load(), 0);
        EXPECT_EQ(tcp->submit_calls.load(), 0);
        EXPECT_TRUE(engine.freeBatch(batch).ok());
        EXPECT_TRUE(engine.closeSegment(request.target_id).ok());
        EXPECT_TRUE(
            engine.unregisterLocalMemory(source.data(), source.size()).ok());
        EXPECT_TRUE(
            peer.unregisterLocalMemory(target.data(), target.size()).ok());
    }
}

TEST(MnnvlRuntimeTest, StrictLocalOnlyTargetsHonorPolicyWithoutExport) {
    for (bool legacy : {false, true}) {
        auto config = makeMinimalP2PConfig();
        config->set("use_legacy_transport_selection", legacy);
        config->set("policy", json::array({{{"name", "tcp_only"},
                                            {"segment_type", "memory"},
                                            {"transports", {"tcp"}}},
                                           {{"name", "fabric_only"},
                                            {"segment_type", "memory"},
                                            {"transports", {"mnnvl"}}}}));
        TransferEngineImpl engine(config);
        ASSERT_TRUE(engine.available());
        TransferEngineImplTestPeer::setMnnvlOptions(engine, true);
        auto fabric = std::make_shared<FakeMnnvlTransport>();
        auto tcp = std::make_shared<FakeTransport>(TCP);
        engine.swapTransportForTest(MNNVL, fabric);
        engine.swapTransportForTest(TCP, tcp);
        std::vector<uint8_t> source(4096), target(4096);
        MemoryOptions options;
        options.type = MNNVL;
        options.perm = kLocalReadWrite;
        ASSERT_TRUE(engine
                        .registerLocalMemory({source.data(), target.data()},
                                             {source.size(), target.size()},
                                             options)
                        .ok());
        Request request{};
        request.source = source.data();
        request.target_id = LOCAL_SEGMENT_ID;
        request.target_offset = reinterpret_cast<uint64_t>(target.data());
        request.length = target.size();
        auto batch = engine.allocateBatch(7);
        ASSERT_NE(batch, (BatchID)0);
        request.opcode = Request::WRITE;
        expectStrictRejection(engine, batch, request, 0);
        request.policy_name = "tcp_only";
        expectStrictRejection(engine, batch, request, 1);
        request.policy_name = "fabric_only";
        for (auto hint : {UNSPEC, MNNVL}) {
            for (auto opcode : {Request::READ, Request::WRITE}) {
                request.transport_hint = hint;
                request.opcode = opcode;
                ASSERT_TRUE(engine.submitTransfer(batch, {request}).ok());
            }
        }
        for (size_t i = 2; i < 6; ++i)
            EXPECT_EQ(pollUntilDone(engine, batch, i).s, COMPLETED);
        // An address that can never be registered keeps the out-of-range
        // rejection independent of how the heap places the two buffers.
        request.target_offset = 1;
        expectStrictRejection(engine, batch, request, 6);
        EXPECT_EQ(fabric->submit_calls.load(), 4);
        EXPECT_EQ(tcp->submit_calls.load(), 0);
        EXPECT_TRUE(engine.freeBatch(batch).ok());
        EXPECT_TRUE(engine
                        .unregisterLocalMemory({source.data(), target.data()},
                                               {source.size(), target.size()})
                        .ok());
    }
}

TEST(MnnvlRuntimeTest, StrictHonorsPolicyExclusionInBothSelectors) {
    for (bool legacy : {false, true}) {
        auto config = makeMinimalP2PConfig();
        config->set("use_legacy_transport_selection", legacy);
        config->set("policy", json::array({{{"name", "tcp_only"},
                                            {"segment_type", "memory"},
                                            {"transports", {"tcp"}}},
                                           {{"name", "fabric_only"},
                                            {"segment_type", "memory"},
                                            {"transports", {"mnnvl"}}}}));
        TransferEngineImpl engine(config);
        ASSERT_TRUE(engine.available());
        TransferEngineImplTestPeer::setMnnvlOptions(engine, true);
        auto fabric = std::make_shared<FakeMnnvlTransport>();
        auto tcp = std::make_shared<FakeTransport>(TCP);
        engine.swapTransportForTest(MNNVL, fabric);
        engine.swapTransportForTest(TCP, tcp);
        std::vector<uint8_t> buffer(4096);
        ASSERT_TRUE(
            engine.registerLocalMemory(buffer.data(), buffer.size()).ok());
        Request request{};
        request.source = buffer.data();
        request.target_id = LOCAL_SEGMENT_ID;
        request.target_offset = reinterpret_cast<uint64_t>(buffer.data());
        request.length = buffer.size();
        request.transport_hint = MNNVL;
        auto batch = engine.allocateBatch(3);
        ASSERT_NE(batch, (BatchID)0);
        expectStrictRejection(engine, batch, request, 0);
        request.policy_name = "tcp_only";
        expectStrictRejection(engine, batch, request, 1);
        request.policy_name = "fabric_only";
        ASSERT_TRUE(engine.submitTransfer(batch, {request}).ok());
        EXPECT_EQ(pollUntilDone(engine, batch, 2).s, COMPLETED);
        EXPECT_EQ(fabric->submit_calls.load(), 1);
        EXPECT_EQ(tcp->submit_calls.load(), 0);
        EXPECT_TRUE(engine.freeBatch(batch).ok());
        EXPECT_TRUE(
            engine.unregisterLocalMemory(buffer.data(), buffer.size()).ok());
    }
}

TEST(MnnvlRuntimeTest, StrictRejectsWriteToReadOnlyExport) {
    TransferEngineImpl engine(makeMinimalP2PConfig());
    ASSERT_TRUE(engine.available());
    TransferEngineImplTestPeer::setMnnvlOptions(engine, true);
    auto fabric = std::make_shared<FakeMnnvlTransport>();
    engine.swapTransportForTest(MNNVL, fabric);
    std::vector<uint8_t> buffer(4096);
    ASSERT_TRUE(
        engine
            .registerLocalMemory(buffer.data(), buffer.size(), kGlobalReadOnly)
            .ok());
    Request request{};
    request.source = buffer.data();
    request.target_id = LOCAL_SEGMENT_ID;
    request.target_offset = reinterpret_cast<uint64_t>(buffer.data());
    request.length = buffer.size();
    request.opcode = Request::WRITE;
    auto batch = engine.allocateBatch(2);
    ASSERT_NE(batch, (BatchID)0);
    expectStrictRejection(engine, batch, request, 0);
    request.opcode = Request::READ;
    ASSERT_TRUE(engine.submitTransfer(batch, {request}).ok());
    EXPECT_EQ(pollUntilDone(engine, batch, 1).s, COMPLETED);
    EXPECT_EQ(fabric->submit_calls.load(), 1);
    EXPECT_TRUE(engine.freeBatch(batch).ok());
    EXPECT_TRUE(
        engine.unregisterLocalMemory(buffer.data(), buffer.size()).ok());
}

TEST(MnnvlRuntimeTest, StrictWithoutEgmPreservesOrdinaryHostRoutes) {
    TransferEngineImpl engine(makeMinimalP2PConfig());
    ASSERT_TRUE(engine.available());
    TransferEngineImplTestPeer::setMnnvlOptions(engine, true, false);
    auto tcp = std::make_shared<FakeTransport>(TCP);
    engine.swapTransportForTest(TCP, tcp);
    std::vector<uint8_t> buffer(4096);
    ASSERT_TRUE(engine.registerLocalMemory(buffer.data(), buffer.size()).ok());
    Request request{};
    request.source = buffer.data();
    request.target_id = LOCAL_SEGMENT_ID;
    request.target_offset = reinterpret_cast<uint64_t>(buffer.data());
    request.length = buffer.size();
    request.transport_hint = TCP;
    auto batch = engine.allocateBatch(1);
    ASSERT_TRUE(engine.submitTransfer(batch, {request}).ok());
    EXPECT_EQ(pollUntilDone(engine, batch, 0).s, COMPLETED);
    EXPECT_EQ(tcp->submit_calls.load(), 1);
    EXPECT_TRUE(engine.freeBatch(batch).ok());
    EXPECT_TRUE(
        engine.unregisterLocalMemory(buffer.data(), buffer.size()).ok());
}

TEST(MnnvlRuntimeTest, GpuWaitRejectsStartupAndRuntimeQueueEnablement) {
    auto config = makeMinimalP2PConfig();
    config->set("transports/mnnvl/sync_mode", "gpu_wait");
    {
        TransferEngineImpl engine(config);
        ASSERT_TRUE(engine.available());
        Config update;
        update.set("enable_runtime_queue", true);
        auto snapshot = buildTentConfigBundle(update, 1).runtime;
        ASSERT_NE(snapshot->config, nullptr);
        // enable_runtime_queue is bootstrap-only, so a runtime generation
        // cannot carry it: deferred dispatch stays disabled for the whole life
        // of a gpu_wait engine, and publishing the update is a no-op for it.
        EXPECT_FALSE(snapshot->config->contains("enable_runtime_queue"));
        EXPECT_TRUE(engine.publishRuntimeConfigForTest(snapshot).ok());
    }
    config->set("enable_runtime_queue", true);
    TransferEngineImpl invalid(config);
    EXPECT_FALSE(invalid.available());
}

Request makeLocalStreamWaitRequest(std::vector<uint8_t>& buf,
                                   TransportType hint = UNSPEC) {
    Request req{};
    req.source = buf.data();
    req.target_id = LOCAL_SEGMENT_ID;
    req.target_offset = reinterpret_cast<uint64_t>(buf.data());
    req.length = buf.size();
    req.transport_hint = hint;
    return req;
}

TEST(StreamWaitRuntimeTest, RejectsIneligibleBatches) {
    int token = 0;
    std::vector<uint8_t> buf(4096);
    {
        TransferEngineImpl engine(makeMinimalP2PConfig());
        ASSERT_TRUE(engine.available());
        auto tcp = std::make_shared<FakeTransport>(TCP);
        engine.swapTransportForTest(TCP, tcp);
        ASSERT_TRUE(engine.registerLocalMemory(buf.data(), buf.size()).ok());
        auto req = makeLocalStreamWaitRequest(buf, TCP);

        auto batch = engine.allocateBatch(2);
        EXPECT_TRUE(
            engine.waitBatchOnStream(batch, nullptr).IsInvalidArgument());
        EXPECT_TRUE(
            engine.waitBatchOnStream(batch, &token).IsInvalidArgument());

        ASSERT_TRUE(engine.submitTransfer(batch, {req}).ok());
        // Unsupported transport rejects without sealing the batch.
        EXPECT_TRUE(engine.waitBatchOnStream(batch, &token).IsNotImplemented());
        EXPECT_TRUE(engine.submitTransfer(batch, {req}).ok());
        EXPECT_EQ(pollUntilDone(engine, batch, 0).s, COMPLETED);
        EXPECT_EQ(pollUntilDone(engine, batch, 1).s, COMPLETED);
        EXPECT_TRUE(engine.freeBatch(batch).ok());
        EXPECT_TRUE(engine.unregisterLocalMemory(buf.data(), buf.size()).ok());
    }
    {
        auto cfg = makeMinimalP2PConfig();
        cfg->set("enable_runtime_queue", true);
        TransferEngineImpl engine(cfg);
        ASSERT_TRUE(engine.available());
        auto tcp = std::make_shared<FakeTransport>(TCP);
        tcp->stream_wait_supported = true;
        engine.swapTransportForTest(TCP, tcp);
        ASSERT_TRUE(engine.registerLocalMemory(buf.data(), buf.size()).ok());

        auto batch = engine.allocateBatch(1);
        ASSERT_TRUE(
            engine.submitTransfer(batch, {makeLocalStreamWaitRequest(buf, TCP)})
                .ok());
        EXPECT_TRUE(
            engine.waitBatchOnStream(batch, &token).IsInvalidArgument());
        EXPECT_EQ(tcp->stream_wait_calls.load(), 0);
        EXPECT_EQ(pollUntilDone(engine, batch, 0).s, COMPLETED);
        EXPECT_TRUE(engine.freeBatch(batch).ok());
        EXPECT_TRUE(engine.unregisterLocalMemory(buf.data(), buf.size()).ok());
    }
}

TEST(StreamWaitRuntimeTest, SealsBatchAndSuppressesPollFailover) {
    TransferEngineImpl engine(makeMinimalP2PConfig());
    ASSERT_TRUE(engine.available());
    auto primary = std::make_shared<FakeTransport>(
        RDMA, FakeTransport::StatusFactory{},
        [](const Request&, int poll_count) -> TransferStatus {
            return poll_count == 1 ? TransferStatus{PENDING, 0}
                                   : TransferStatus{FAILED, 0};
        });
    primary->stream_wait_supported = true;
    auto secondary = std::make_shared<FakeTransport>(TCP);
    engine.swapTransportForTest(RDMA, primary);
    engine.swapTransportForTest(TCP, secondary);

    std::vector<uint8_t> buf(4096);
    ASSERT_TRUE(engine.registerLocalMemory(buf.data(), buf.size()).ok());
    auto req = makeLocalStreamWaitRequest(buf);

    int token = 0;
    auto batch = engine.allocateBatch(2);
    ASSERT_TRUE(engine.submitTransfer(batch, {req}).ok());
    ASSERT_TRUE(engine.waitBatchOnStream(batch, &token).ok());
    EXPECT_EQ(primary->stream_wait_calls.load(), 1);
    EXPECT_EQ(primary->last_wait_stream.load(), &token);

    EXPECT_TRUE(engine.waitBatchOnStream(batch, &token).IsInvalidArgument());
    EXPECT_TRUE(engine.submitTransfer(batch, {req}).IsInvalidArgument());

    TransferStatus st{};
    ASSERT_TRUE(engine.getTransferStatus(batch, 0, st).ok());
    EXPECT_EQ(st.s, PENDING);
    ASSERT_TRUE(engine.getTransferStatus(batch, 0, st).ok());
    EXPECT_EQ(st.s, FAILED);
    EXPECT_EQ(secondary->submit_calls.load(), 0);

    EXPECT_TRUE(engine.freeBatch(batch).ok());
    EXPECT_TRUE(engine.unregisterLocalMemory(buf.data(), buf.size()).ok());
}

TEST(StreamWaitRuntimeTest, PreflightAndEnqueueFailureSemantics) {
    for (auto failing : {RDMA, TCP}) {
        SCOPED_TRACE(transportTypeName(failing));
        TransferEngineImpl engine(makeMinimalP2PConfig());
        ASSERT_TRUE(engine.available());
        CorruptedRdmaBatch batch;
        ASSERT_NO_FATAL_FAILURE(submitCorruptedRdmaBatch(engine, batch, 0xA1));

        auto req = makeLocalStreamWaitRequest(batch.buf, TCP);
        const auto id = batch.batch_id;
        ASSERT_TRUE(engine.submitTransfer(id, {req}).ok());

        // Preflight rejection on the second transport must not enqueue any wait
        // or seal the batch.
        int stream = 0;
        batch.fake_rdma->stream_wait_supported = true;
        batch.fake_tcp->stream_wait_supported = true;
        batch.fake_tcp->stream_wait_validate_status =
            Status::NotImplemented("mixed sub-batch ineligible");
        ASSERT_TRUE(engine.waitBatchOnStream(id, &stream).IsNotImplemented());
        EXPECT_EQ(batch.fake_rdma->stream_wait_calls.load(), 0);
        EXPECT_EQ(batch.fake_tcp->stream_wait_calls.load(), 0);

        // Once preflight passes, an enqueue error keeps the batch sealed and
        // failover disabled.
        batch.fake_tcp->stream_wait_validate_status = Status::OK();
        auto& transport = failing == RDMA ? batch.fake_rdma : batch.fake_tcp;
        transport->stream_wait_status = Status::InternalError("wait failed");
        ASSERT_TRUE(engine.waitBatchOnStream(id, &stream).IsInternalError());
        EXPECT_TRUE(engine.waitBatchOnStream(id, &stream).IsInvalidArgument());
        EXPECT_EQ(batch.fake_rdma->stream_wait_calls.load(), 1);
        EXPECT_EQ(batch.fake_tcp->stream_wait_calls.load(),
                  failing == TCP ? 1 : 0);
        EXPECT_TRUE(engine.submitTransfer(id, {req}).IsInvalidArgument());
        EXPECT_EQ(pollUntilDone(engine, id, 0).s, FAILED);
        EXPECT_EQ(pollUntilDone(engine, id, 1).s, COMPLETED);
        EXPECT_EQ(batch.fake_tcp->submitted_request_count.load(), 1);

        EXPECT_TRUE(engine.freeBatch(id).ok());
        EXPECT_TRUE(
            engine.unregisterLocalMemory(batch.buf.data(), batch.buf.size())
                .ok());
    }
}

TEST(StreamWaitRuntimeTest, RejectsFailedOverBatchWithoutSealing) {
    TransferEngineImpl engine(makeMinimalP2PConfig());
    ASSERT_TRUE(engine.available());
    auto primary = std::make_shared<FakeTransport>(
        RDMA, FakeTransport::StatusFactory{},
        [](const Request&, int) -> TransferStatus { return {FAILED, 0}; });
    primary->stream_wait_supported = true;
    primary->stream_wait_validate_status =
        Status::InternalError("stale failed entry in old sub-batch");

    auto secondary = std::make_shared<FakeTransport>(
        TCP, FakeTransport::StatusFactory{},
        [](const Request& r, int poll_count) -> TransferStatus {
            return poll_count == 1 ? TransferStatus{PENDING, 0}
                                   : TransferStatus{COMPLETED, r.length};
        });
    secondary->stream_wait_supported = true;
    engine.swapTransportForTest(RDMA, primary);
    engine.swapTransportForTest(TCP, secondary);

    std::vector<uint8_t> buf(4096);
    ASSERT_TRUE(engine.registerLocalMemory(buf.data(), buf.size()).ok());
    auto req = makeLocalStreamWaitRequest(buf);

    auto batch = engine.allocateBatch(2);
    ASSERT_TRUE(engine.submitTransfer(batch, {req}).ok());

    TransferStatus st{};
    ASSERT_TRUE(engine.getTransferStatus(batch, 0, st).ok());
    EXPECT_EQ(st.s, PENDING);
    EXPECT_EQ(secondary->submit_calls.load(), 1);

    int stream = 0;
    EXPECT_TRUE(engine.waitBatchOnStream(batch, &stream).IsNotImplemented());
    EXPECT_EQ(primary->stream_wait_validate_calls.load(), 0);
    EXPECT_EQ(secondary->stream_wait_calls.load(), 0);

    // Batch stays unsealed and healthy.
    ASSERT_TRUE(engine.submitTransfer(batch, {req}).ok());
    EXPECT_EQ(pollUntilDone(engine, batch, 0).s, COMPLETED);
    EXPECT_EQ(pollUntilDone(engine, batch, 1).s, COMPLETED);
    EXPECT_TRUE(engine.freeBatch(batch).ok());
    EXPECT_TRUE(engine.unregisterLocalMemory(buf.data(), buf.size()).ok());
}

#ifndef USE_CUDA
TEST(MnnvlRuntimeTest, StrictInitializationRequiresCuda) {
    auto config = makeMinimalP2PConfig();
    config->set("transports/mnnvl/enable", true);
    config->set("transports/mnnvl/require_fabric", true);
    TransferEngineImpl engine(config);
    EXPECT_FALSE(engine.available());
}
#endif

}  // namespace
}  // namespace tent
}  // namespace mooncake
