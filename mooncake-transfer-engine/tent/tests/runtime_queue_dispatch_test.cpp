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

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <functional>
#include <limits>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <utility>
#include <unordered_set>
#include <vector>

#include "tent/common/config.h"
#include "tent/common/types.h"
#include "tent/runtime/segment.h"
#include "tent/runtime/control_plane.h"
#include "tent/runtime/progress_worker.h"
#include "tent/runtime/transfer_engine_impl.h"
#include "tent/runtime/transport.h"

namespace mooncake {

// Reaches the impl's queue bookkeeping so a test can say what a batch that
// left the normal lifecycle still holds.
class TransferEngineImplTestPeer {
   public:
    // Keep single-step poll assertions independent of background wakes.
    static void stopProgress(tent::TransferEngineImpl& engine) {
        engine.progress_worker_->stop();
    }
    static auto progressQueue(tent::TransferEngineImpl& engine) {
        return engine.progressRuntimeQueue();
    }
    static auto submitDirect(tent::TransferEngineImpl& engine, tent::BatchID id,
                             const tent::Request& request) {
        return engine.submitTransferRequiringPostSubmitCancellation(id,
                                                                    {request});
    }
    static size_t queuedOwners(tent::TransferEngineImpl& engine) {
        return engine.queued_owners_.size();
    }
    static size_t windowOwners(tent::TransferEngineImpl& engine) {
        return engine.dispatch_window_ ? engine.dispatch_window_->size() : 0;
    }
    static size_t windowBytes(tent::TransferEngineImpl& engine) {
        return engine.dispatch_inflight_bytes_;
    }
    static size_t dispatchingBytes(tent::TransferEngineImpl& engine) {
        return engine.runtime_queue_->dispatchingBytes();
    }
    static size_t queueOutstandingOwners(tent::TransferEngineImpl& engine) {
        return engine.runtime_queue_->outstandingOwners();
    }
    static bool hasActiveRuntimeQueue(tent::TransferEngineImpl& engine) {
        return engine.hasActiveRuntimeQueue();
    }
    static std::vector<tent::BufferDesc> localBuffers(
        tent::TransferEngineImpl& engine) {
        auto snapshot = engine.metadata_->segmentManager().getLocal();
        return std::get<tent::MemorySegmentDesc>(snapshot->detail).buffers;
    }
    static size_t pendingUnregisters(tent::TransferEngineImpl& engine) {
        return engine.pending_mnnvl_unregister_.size();
    }
    static bool eventHonored(tent::TransferEngineImpl& engine,
                             const tent::Request& request,
                             tent::TransportType type, bool staging) {
        return engine.producerEventHonored(request, type, staging);
    }
    // What the RDMA transport would install at construction; the tests swap
    // in a fake RDMA transport afterwards, so they install the provider here.
    static void setBandwidthProvider(tent::TransferEngineImpl& engine,
                                     double bytes_per_second) {
        engine.runtime_queue_->setDegradationPolicy(
            [bytes_per_second]() { return bytes_per_second; },
            tent::DegradationHooks{}, nullptr);
    }
    static void adoptDeferredBatches(tent::TransferEngineImpl& engine,
                                     std::vector<tent::BatchID> batches) {
        tent::TransferEngineImpl::DeferredStageTeardown deferred;
        deferred.batches = std::move(batches);
        engine.adoptDeferredStageTeardown(std::move(deferred));
    }
};

namespace tent {
namespace {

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
    using PollStatusFactory =
        std::function<TransferStatus(const Request&, int)>;

    explicit FakeTransport(TransportType self_type,
                           PollStatusFactory poll_status_factory = {},
                           bool notify_on_submit = false)
        : self_type_(self_type),
          poll_status_factory_(std::move(poll_status_factory)),
          notify_on_submit_(notify_on_submit) {
        caps.dram_to_dram = true;
    }

    std::atomic<int> submit_calls{0};
    std::atomic<int> status_calls{0};
    std::atomic<int> cancel_calls{0};
    bool cancellation_supported{true};
    bool producer_event_supported{false};
    bool fail_register{false};
    bool fail_unregister{false};
    bool fail_drain{false};
    int unregister_calls{0};
    int free_calls{0};
    int quiesce_calls{0};
    TransportType allocation_type{UNSPEC};
    std::string allocation_location;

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
                               const std::vector<Request>& requests) override {
        ++submit_calls;
        auto* fake = static_cast<FakeSubBatch*>(batch);
        for (const auto& request : requests) {
            fake->requests.push_back(request);
            fake->statuses.push_back(
                {TransferStatusEnum::COMPLETED, request.length});
            fake->poll_counts.push_back(0);
            ++fake->task_count;
        }
        last_batch_ = batch;
        if (notify_on_submit_) batch->notifyProgress();
        return Status::OK();
    }

    void notifyLastBatch() {
        if (last_batch_) last_batch_->notifyProgress();
    }

    Status getTransferStatus(SubBatchRef batch, int task_id,
                             TransferStatus& status) override {
        ++status_calls;
        auto* fake = static_cast<FakeSubBatch*>(batch);
        if (task_id < 0 || task_id >= (int)fake->statuses.size()) {
            return Status::InvalidArgument("bad task_id" LOC_MARK);
        }
        ++fake->poll_counts[task_id];
        if (fake->statuses[task_id].s == TransferStatusEnum::CANCELED) {
            status = fake->statuses[task_id];
        } else if (poll_status_factory_) {
            status = poll_status_factory_(fake->requests[task_id],
                                          fake->poll_counts[task_id]);
        } else {
            status = fake->statuses[task_id];
        }
        return Status::OK();
    }

    bool supportsCancellation() const override {
        return cancellation_supported;
    }

    bool supportsProducerEvent() const override {
        return producer_event_supported;
    }

    void* lastProducerEvent() const {
        auto* batch = static_cast<FakeSubBatch*>(last_batch_);
        return batch && !batch->requests.empty()
                   ? batch->requests.back().producer_event
                   : nullptr;
    }

    Status cancelTransferTask(SubBatchRef batch, int task_id) override {
        auto* fake = static_cast<FakeSubBatch*>(batch);
        if (task_id < 0 || task_id >= (int)fake->statuses.size()) {
            return Status::InvalidArgument("bad task_id" LOC_MARK);
        }
        if (!cancellation_supported) {
            return Status::NotImplemented("cancel unsupported" LOC_MARK);
        }
        ++cancel_calls;
        fake->statuses[task_id] = {TransferStatusEnum::CANCELED, 0};
        return Status::OK();
    }

    Status addMemoryBuffer(BufferDesc& desc,
                           const MemoryOptions& options) override {
        registered_buffers_.insert(desc.addr);
        // Simulate failed registration whose defensive rollback also needs
        // retry, without advertising an unsuccessful transport registration.
        if (fail_register)
            return Status::InternalError("injected registration failure");
        desc.transports.push_back(self_type_);
        if (self_type_ == MNNVL && options.require_remote_export)
            desc.mnnvl_handle = "fake-export";
        return Status::OK();
    }

    Status addMemoryBuffer(std::vector<BufferDesc>& desc_list,
                           const MemoryOptions& options) override {
        for (auto& desc : desc_list) {
            auto status = addMemoryBuffer(desc, options);
            if (!status.ok()) return status;
        }
        return Status::OK();
    }

    Status removeMemoryBuffer(BufferDesc& desc) override {
        ++unregister_calls;
        if (fail_unregister)
            return Status::InternalError("injected unregister failure");
        registered_buffers_.erase(desc.addr);
        return Status::OK();
    }
    bool tracksLocalBuffer(const BufferDesc& desc) const override {
        return registered_buffers_.count(desc.addr) != 0;
    }
    Status quiesce() override {
        ++quiesce_calls;
        return fail_drain ? Status::InternalError("injected drain failure")
                          : Status::OK();
    }

    Status allocateLocalMemory(void** addr, size_t size,
                               MemoryOptions& options) override {
        allocation_type = options.type;
        allocation_location = options.location;
        *addr = std::malloc(size);
        return *addr ? Status::OK()
                     : Status::InternalError("malloc failed" LOC_MARK);
    }

    Status freeLocalMemory(void* addr, size_t) override {
        ++free_calls;
        std::free(addr);
        return Status::OK();
    }

    bool warmupMemory(void*, size_t) override { return false; }

    const char* getName() const override { return "<fake-rdma>"; }

   private:
    TransportType self_type_;
    PollStatusFactory poll_status_factory_;
    bool notify_on_submit_;
    std::unordered_set<uint64_t> registered_buffers_;
    SubBatchRef last_batch_{nullptr};
};

std::shared_ptr<Config> makeRuntimeQueueConfig(size_t max_dispatch_owners,
                                               size_t max_dispatch_bytes,
                                               bool merge_requests = false) {
    auto cfg = std::make_shared<Config>();
    cfg->set("metadata_type", "p2p");
    cfg->set("metadata_servers", "");
    cfg->set("rpc_server_hostname", "127.0.0.1");
    cfg->set("rpc_server_port", "0");
    cfg->set("log_level", "warning");
    cfg->set("merge_requests", merge_requests);
    cfg->set("enable_runtime_queue", true);
    cfg->set("runtime_queue/max_outstanding_owners", 16UL);
    cfg->set("runtime_queue/max_outstanding_bytes", 1UL << 20);
    cfg->set("runtime_queue/max_dispatch_owners", max_dispatch_owners);
    cfg->set("runtime_queue/max_dispatch_bytes", max_dispatch_bytes);
    cfg->set("runtime_queue/staging_owner_reserve", 0UL);
    cfg->set("runtime_queue/staging_byte_reserve", 0UL);
    cfg->set("runtime_queue/progress_fallback_interval_us", 50000UL);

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

void installFakeRdma(TransferEngineImpl& engine,
                     const std::shared_ptr<FakeTransport>& fake_rdma) {
    std::string seg_name = engine.getSegmentName();
    ASSERT_TRUE(fake_rdma->install(seg_name, nullptr, nullptr).ok());
    engine.swapTransportForTest(RDMA, fake_rdma);
}

Request makeLocalWrite(uint8_t* ptr, size_t length) {
    Request request;
    request.opcode = Request::WRITE;
    request.source = ptr;
    request.target_id = LOCAL_SEGMENT_ID;
    request.target_offset = reinterpret_cast<uint64_t>(ptr);
    request.length = length;
    request.transport_hint = RDMA;
    return request;
}

TEST(StrictMnnvlLifecycle,
     ExplicitAllocationAndUnregisterFailureRetainOwnership) {
    auto cfg = makeRuntimeQueueConfig(1, 1UL << 20);
    cfg->set("enable_runtime_queue", false);
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());
    auto fake = std::make_shared<FakeTransport>(MNNVL);
    engine.swapTransportForTest(MNNVL, fake);
    // The allocation itself carries the staged cleanup contract; this fake
    // does not claim to satisfy real CUDA/Fabric installation requirements.
    MemoryOptions options;
    options.type = MNNVL;
    options.location = "cpu:3";
    options.require_remote_export = true;
    void* base = nullptr;
    ASSERT_TRUE(engine.allocateLocalMemory(&base, 4096, options).ok());
    EXPECT_EQ(fake->allocation_type, MNNVL);
    EXPECT_EQ(fake->allocation_location, "cpu:3");
    ASSERT_TRUE(engine.registerLocalMemory({base}, {4096}, options).ok());
    EXPECT_FALSE(engine.freeLocalMemory(base).ok());
    fake->fail_unregister = true;
    for (int attempt = 0; attempt < 2; ++attempt) {
        EXPECT_FALSE(engine.unregisterLocalMemory(base).ok());
        auto buffers = TransferEngineImplTestPeer::localBuffers(engine);
        ASSERT_EQ(buffers.size(), 1);
        EXPECT_EQ(buffers.front().ref_count, 1);
        EXPECT_EQ(buffers.front().transports,
                  (std::vector<TransportType>{MNNVL}));
        EXPECT_EQ(TransferEngineImplTestPeer::pendingUnregisters(engine), 0);
        EXPECT_FALSE(engine.freeLocalMemory(base).ok());
        EXPECT_EQ(fake->free_calls, 0);
    }
    fake->fail_unregister = false;
    ASSERT_TRUE(engine.unregisterLocalMemory(base).ok());
    EXPECT_EQ(fake->unregister_calls, 3);
    EXPECT_TRUE(TransferEngineImplTestPeer::localBuffers(engine).empty());
    EXPECT_EQ(TransferEngineImplTestPeer::pendingUnregisters(engine), 0);
    ASSERT_TRUE(engine.freeLocalMemory(base).ok());
    EXPECT_EQ(fake->free_calls, 1);
}

TEST(StrictMnnvlLifecycle, UnregisterRetryPreservesCompletedTransportCleanup) {
    auto cfg = makeRuntimeQueueConfig(1, 1UL << 20);
    cfg->set("enable_runtime_queue", false);
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());
    auto mnnvl = std::make_shared<FakeTransport>(MNNVL);
    auto rdma = std::make_shared<FakeTransport>(RDMA);
    engine.swapTransportForTest(MNNVL, mnnvl);
    engine.swapTransportForTest(RDMA, rdma);
    MemoryOptions options;
    options.type = MNNVL;
    options.location = "cpu:0";
    // The range must stay remotely addressable: staged cleanup applies.
    options.require_remote_export = true;
    void* base = nullptr;
    ASSERT_TRUE(engine.allocateLocalMemory(&base, 4096, options).ok());
    // Allocation resolves the transport in-place; request both fake transports
    // explicitly for registration after allocating through MNNVL.
    options.type = UNSPEC;
    ASSERT_TRUE(engine.registerLocalMemory({base}, {4096}, options).ok());
    ASSERT_TRUE(engine.registerLocalMemory({base}, {4096}, options).ok());
    ASSERT_TRUE(engine.unregisterLocalMemory(base).ok());
    EXPECT_EQ(mnnvl->unregister_calls, 0);
    EXPECT_EQ(rdma->unregister_calls, 0);
    EXPECT_FALSE(engine.freeLocalMemory(base).ok());

    rdma->fail_unregister = true;
    for (int attempt = 0; attempt < 2; ++attempt) {
        EXPECT_FALSE(engine.unregisterLocalMemory(base).ok());
        auto buffers = TransferEngineImplTestPeer::localBuffers(engine);
        ASSERT_EQ(buffers.size(), 1);
        EXPECT_EQ(buffers.front().ref_count, 1);
        EXPECT_EQ(buffers.front().transports,
                  (std::vector<TransportType>{RDMA}));
        EXPECT_EQ(mnnvl->unregister_calls, 1);
        EXPECT_EQ(rdma->unregister_calls, attempt + 1);
        EXPECT_EQ(TransferEngineImplTestPeer::pendingUnregisters(engine), 0);
        EXPECT_FALSE(engine.freeLocalMemory(base).ok());
    }
    rdma->fail_unregister = false;
    ASSERT_TRUE(engine.unregisterLocalMemory(base).ok());
    EXPECT_EQ(mnnvl->unregister_calls, 1);
    EXPECT_EQ(rdma->unregister_calls, 3);
    EXPECT_TRUE(TransferEngineImplTestPeer::localBuffers(engine).empty());
    ASSERT_TRUE(engine.freeLocalMemory(base).ok());
    EXPECT_EQ(mnnvl->free_calls, 1);
}

TEST(StrictMnnvlLifecycle, UnpublishedRegistrationCleanupRemainsRetryable) {
    auto cfg = makeRuntimeQueueConfig(1, 1UL << 20);
    cfg->set("enable_runtime_queue", false);
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());
    auto fake = std::make_shared<FakeTransport>(MNNVL);
    engine.swapTransportForTest(MNNVL, fake);
    MemoryOptions options;
    options.type = MNNVL;
    options.location = "cpu:0";
    // The range must stay remotely addressable: staged cleanup applies.
    options.require_remote_export = true;
    void* base = nullptr;
    ASSERT_TRUE(engine.allocateLocalMemory(&base, 4096, options).ok());
    fake->fail_register = true;
    fake->fail_unregister = true;
    EXPECT_FALSE(engine.registerLocalMemory({base}, {4096}, options).ok());
    EXPECT_TRUE(TransferEngineImplTestPeer::localBuffers(engine).empty());
    EXPECT_EQ(TransferEngineImplTestPeer::pendingUnregisters(engine), 1);
    EXPECT_FALSE(engine.freeLocalMemory(base).ok());
    EXPECT_FALSE(engine.unregisterLocalMemory(base).ok());
    EXPECT_EQ(fake->unregister_calls, 2);
    EXPECT_EQ(TransferEngineImplTestPeer::pendingUnregisters(engine), 1);
    EXPECT_EQ(fake->free_calls, 0);

    fake->fail_unregister = false;
    ASSERT_TRUE(engine.unregisterLocalMemory(base).ok());
    EXPECT_EQ(fake->unregister_calls, 3);
    EXPECT_TRUE(TransferEngineImplTestPeer::localBuffers(engine).empty());
    EXPECT_EQ(TransferEngineImplTestPeer::pendingUnregisters(engine), 0);
    ASSERT_TRUE(engine.freeLocalMemory(base).ok());
    EXPECT_EQ(fake->free_calls, 1);
}

TEST(StrictMnnvlLifecycle, DrainFailureAndDuplicateRegistrationsPreventFree) {
    auto cfg = makeRuntimeQueueConfig(1, 1UL << 20);
    cfg->set("enable_runtime_queue", false);
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());
    auto fake = std::make_shared<FakeTransport>(MNNVL);
    engine.swapTransportForTest(MNNVL, fake);
    MemoryOptions options;
    options.type = MNNVL;
    options.location = "cpu:0";
    // The range must stay remotely addressable: staged cleanup applies.
    options.require_remote_export = true;
    void* base = nullptr;
    ASSERT_TRUE(engine.allocateLocalMemory(&base, 4096, options).ok());
    ASSERT_TRUE(engine.registerLocalMemory({base}, {4096}, options).ok());
    ASSERT_TRUE(engine.registerLocalMemory({base}, {4096}, options).ok());
    fake->fail_drain = true;
    EXPECT_FALSE(engine.unregisterLocalMemory(base).ok());
    EXPECT_EQ(fake->unregister_calls, 0);
    fake->fail_drain = false;
    ASSERT_TRUE(engine.unregisterLocalMemory(base).ok());
    EXPECT_FALSE(engine.freeLocalMemory(base).ok());
    ASSERT_TRUE(engine.unregisterLocalMemory(base).ok());
    EXPECT_EQ(fake->unregister_calls, 1);
    EXPECT_TRUE(engine.freeLocalMemory(base).ok());
}

TEST(StrictMnnvlLifecycle, SubrangeExportBlocksFreeOfWholeAllocation) {
    auto cfg = makeRuntimeQueueConfig(1, 1UL << 20);
    cfg->set("enable_runtime_queue", false);
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());
    auto fake = std::make_shared<FakeTransport>(MNNVL);
    engine.swapTransportForTest(MNNVL, fake);
    MemoryOptions options;
    options.type = MNNVL;
    options.location = "cpu:0";
    options.require_remote_export = true;

    // A strict export of a sub-range still pins the whole allocation, so the
    // free must be refused while any part of it stays remotely addressable.
    void* base = nullptr;
    ASSERT_TRUE(engine.allocateLocalMemory(&base, 64, options).ok());
    ASSERT_TRUE(engine.registerLocalMemory({base}, {16}, options).ok());
    EXPECT_FALSE(engine.freeLocalMemory(base).ok());

    // Releasing the export makes the allocation freeable again.
    ASSERT_TRUE(engine.unregisterLocalMemory(base).ok());
    EXPECT_TRUE(engine.freeLocalMemory(base).ok());
}

TEST(StrictMnnvlLifecycle, RemoteExportRejectsLocalOnlyPermission) {
    auto cfg = makeRuntimeQueueConfig(1, 1UL << 20);
    cfg->set("enable_runtime_queue", false);
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());
    auto fake = std::make_shared<FakeTransport>(MNNVL);
    engine.swapTransportForTest(MNNVL, fake);
    std::vector<uint8_t> buffer(4096);
    MemoryOptions options;
    options.type = MNNVL;
    options.perm = kLocalReadWrite;
    options.require_remote_export = true;
    // A local-only permission and a remote export contradict each other, so
    // the request must fail before any transport publishes the range.
    auto status =
        engine.registerLocalMemory({buffer.data()}, {buffer.size()}, options);
    EXPECT_TRUE(status.IsInvalidArgument()) << status.ToString();
    EXPECT_TRUE(TransferEngineImplTestPeer::localBuffers(engine).empty());
}

TEST(StrictMnnvlLifecycle, RemoteExportRequiresMnnvlTransport) {
    auto cfg = makeRuntimeQueueConfig(1, 1UL << 20);
    cfg->set("enable_runtime_queue", false);
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());
    auto fake = std::make_shared<FakeTransport>(RDMA);
    installFakeRdma(engine, fake);
    std::vector<uint8_t> buffer(4096);
    MemoryOptions options;
    options.require_remote_export = true;
    // Only MNNVL can export; without it the request must fail instead of
    // falling back to the RDMA registration below.
    auto status =
        engine.registerLocalMemory({buffer.data()}, {buffer.size()}, options);
    EXPECT_TRUE(status.IsInvalidArgument()) << status.ToString();
    EXPECT_TRUE(TransferEngineImplTestPeer::localBuffers(engine).empty());

    // The same range stays registerable without the requirement.
    ASSERT_TRUE(engine.registerLocalMemory(buffer.data(), buffer.size()).ok());
    EXPECT_EQ(TransferEngineImplTestPeer::localBuffers(engine).size(), 1);
    EXPECT_TRUE(
        engine.unregisterLocalMemory(buffer.data(), buffer.size()).ok());
}

TEST(StrictMnnvlLifecycle, PlainRangeSkipsTheStagedDrain) {
    auto cfg = makeRuntimeQueueConfig(1, 1UL << 20);
    cfg->set("enable_runtime_queue", false);
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());
    auto fake = std::make_shared<FakeTransport>(MNNVL);
    engine.swapTransportForTest(MNNVL, fake);
    // One engine now serves exported and ordinary MNNVL ranges together, so
    // the drain must stay scoped to the range that asked for the export.
    MemoryOptions options;
    options.type = MNNVL;
    options.location = "cpu:0";
    void* base = nullptr;
    ASSERT_TRUE(engine.allocateLocalMemory(&base, 4096, options).ok());
    ASSERT_TRUE(engine.registerLocalMemory({base}, {4096}, options).ok());
    ASSERT_TRUE(engine.unregisterLocalMemory(base).ok());
    EXPECT_EQ(fake->unregister_calls, 1);
    ASSERT_TRUE(engine.freeLocalMemory(base).ok());
    EXPECT_EQ(fake->free_calls, 1);
    EXPECT_EQ(fake->quiesce_calls, 0);
}

TEST(StrictMnnvlLifecycle, AllocateRequiresMnnvlForRemoteExport) {
    auto cfg = makeRuntimeQueueConfig(1, 1UL << 20);
    cfg->set("enable_runtime_queue", false);
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());
    auto fake = std::make_shared<FakeTransport>(RDMA);
    installFakeRdma(engine, fake);
    MemoryOptions options;
    options.require_remote_export = true;
    void* base = nullptr;
    // Auto-selection would otherwise pick RDMA, whose allocation can never be
    // exported; the requirement must fail before any memory is handed out.
    auto status = engine.allocateLocalMemory(&base, 4096, options);
    EXPECT_TRUE(status.IsInvalidArgument()) << status.ToString();
    EXPECT_EQ(base, nullptr);
}

TEST(RuntimeQueueDispatch, RejectsUnsupportedProducerEventBeforeSubmission) {
    for (bool queued : {false, true}) {
        SCOPED_TRACE(queued);
        auto cfg = makeRuntimeQueueConfig(1, 1UL << 20);
        cfg->set("enable_runtime_queue", queued);
        TransferEngineImpl engine(cfg);
        ASSERT_TRUE(engine.available());
        auto fake = std::make_shared<FakeTransport>(RDMA);
        installFakeRdma(engine, fake);
        std::vector<uint8_t> buffer(4096);
        ASSERT_TRUE(
            engine.registerLocalMemory(buffer.data(), buffer.size()).ok());
        auto batch = engine.allocateBatch(1);
        ASSERT_NE(batch, (BatchID)0);
        auto request = makeLocalWrite(buffer.data(), buffer.size());
        request.producer_event = reinterpret_cast<void*>(uintptr_t{1});
        auto status = engine.submitTransfer(batch, {request});
        EXPECT_TRUE(status.IsInvalidArgument()) << status.ToString();
        EXPECT_EQ(fake->submit_calls.load(), 0);
        TransferStatus task_status{};
        EXPECT_TRUE(engine.getTransferStatus(batch, 0, task_status)
                        .IsInvalidArgument());
        EXPECT_TRUE(engine.freeBatch(batch).ok());
        EXPECT_TRUE(
            engine.unregisterLocalMemory(buffer.data(), buffer.size()).ok());
    }
}

TEST(RuntimeQueueDispatch, PreservesSupportedProducerEventOnSubmission) {
    for (bool queued : {false, true}) {
        SCOPED_TRACE(queued);
        auto cfg = makeRuntimeQueueConfig(1, 1UL << 20);
        cfg->set("enable_runtime_queue", queued);
        TransferEngineImpl engine(cfg);
        ASSERT_TRUE(engine.available());
        auto fake = std::make_shared<FakeTransport>(RDMA);
        fake->producer_event_supported = true;
        installFakeRdma(engine, fake);
        std::vector<uint8_t> buffer(4096);
        ASSERT_TRUE(
            engine.registerLocalMemory(buffer.data(), buffer.size()).ok());
        auto batch = engine.allocateBatch(1);
        ASSERT_NE(batch, (BatchID)0);
        auto request = makeLocalWrite(buffer.data(), buffer.size());
        request.producer_event = reinterpret_cast<void*>(uintptr_t{1});
        ASSERT_TRUE(engine.submitTransfer(batch, {request}).ok());
        EXPECT_EQ(fake->submit_calls.load(), 1);
        EXPECT_EQ(fake->lastProducerEvent(), request.producer_event);
        TransferStatus task_status{};
        ASSERT_TRUE(engine.getTransferStatus(batch, 0, task_status).ok());
        EXPECT_EQ(task_status.s, COMPLETED);
        EXPECT_TRUE(engine.freeBatch(batch).ok());
        EXPECT_TRUE(
            engine.unregisterLocalMemory(buffer.data(), buffer.size()).ok());
    }
}

TEST(RuntimeQueueDispatch, ProducerEventGuardRejectsStagedRoutes) {
    auto cfg = makeRuntimeQueueConfig(1, 1UL << 20);
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());
    auto fake = std::make_shared<FakeTransport>(RDMA);
    fake->producer_event_supported = true;
    installFakeRdma(engine, fake);
    Request request{};
    request.producer_event = reinterpret_cast<void*>(uintptr_t{1});
    EXPECT_TRUE(
        TransferEngineImplTestPeer::eventHonored(engine, request, RDMA, false));
    EXPECT_FALSE(
        TransferEngineImplTestPeer::eventHonored(engine, request, RDMA, true));
    EXPECT_FALSE(TransferEngineImplTestPeer::eventHonored(engine, request,
                                                          UNSPEC, false));
    EXPECT_FALSE(
        TransferEngineImplTestPeer::eventHonored(engine, request, TCP, false));
}

TEST(RuntimeQueueDispatch, RejectsOverfullBatchBeforePublishingTasks) {
    auto cfg = makeRuntimeQueueConfig(1, 1UL << 20);
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());

    auto fake_rdma = std::make_shared<FakeTransport>(RDMA);
    installFakeRdma(engine, fake_rdma);

    constexpr size_t kReqLen = 4096;
    std::vector<uint8_t> buffer(kReqLen * 2, 0x11);
    ASSERT_TRUE(engine.registerLocalMemory(buffer.data(), buffer.size()).ok());

    BatchID batch = engine.allocateBatch(1);
    ASSERT_NE(batch, (BatchID)0);

    auto status = engine.submitTransfer(
        batch, {makeLocalWrite(buffer.data(), kReqLen),
                makeLocalWrite(buffer.data() + kReqLen, kReqLen)});
    EXPECT_TRUE(status.IsTooManyRequests()) << status.ToString();
    EXPECT_EQ(fake_rdma->submit_calls.load(), 0);

    TransferStatus task_status{};
    EXPECT_TRUE(
        engine.getTransferStatus(batch, 0, task_status).IsInvalidArgument());

    EXPECT_TRUE(engine.freeBatch(batch).ok());
    EXPECT_TRUE(
        engine.unregisterLocalMemory(buffer.data(), buffer.size()).ok());
}

TEST(RuntimeQueueDispatch, RejectsOwnerLargerThanDispatchByteWindow) {
    constexpr size_t kReqLen = 4096;
    auto cfg = makeRuntimeQueueConfig(1, kReqLen - 1);
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());

    auto fake_rdma = std::make_shared<FakeTransport>(RDMA);
    installFakeRdma(engine, fake_rdma);

    std::vector<uint8_t> buffer(kReqLen, 0x77);
    ASSERT_TRUE(engine.registerLocalMemory(buffer.data(), buffer.size()).ok());

    BatchID batch = engine.allocateBatch(1);
    ASSERT_NE(batch, (BatchID)0);

    auto status =
        engine.submitTransfer(batch, {makeLocalWrite(buffer.data(), kReqLen)});
    EXPECT_TRUE(status.IsTooManyRequests()) << status.ToString();
    EXPECT_EQ(fake_rdma->submit_calls.load(), 0);

    TransferStatus task_status{};
    EXPECT_TRUE(
        engine.getTransferStatus(batch, 0, task_status).IsInvalidArgument());

    EXPECT_TRUE(engine.freeBatch(batch).ok());
    EXPECT_TRUE(
        engine.unregisterLocalMemory(buffer.data(), buffer.size()).ok());
}

TEST(RuntimeQueueDispatch, RejectsEmptyDispatchWindowConfig) {
    auto cfg = makeRuntimeQueueConfig(0, 1UL << 20);
    TransferEngineImpl engine(cfg);

    EXPECT_FALSE(engine.available());

    cfg = makeRuntimeQueueConfig(1, 0);
    TransferEngineImpl byte_window_engine(cfg);

    EXPECT_FALSE(byte_window_engine.available());
}

TEST(RuntimeQueueDispatch, DispatchesOnlyOneWindowOnSubmit) {
    auto cfg = makeRuntimeQueueConfig(1, 1UL << 20);
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());

    std::atomic<bool> complete_first{false};
    auto fake_rdma = std::make_shared<FakeTransport>(
        RDMA, [&complete_first](const Request& request, int) {
            if (!complete_first.load()) {
                return TransferStatus{TransferStatusEnum::PENDING, 0};
            }
            return TransferStatus{TransferStatusEnum::COMPLETED,
                                  request.length};
        });
    installFakeRdma(engine, fake_rdma);

    constexpr size_t kReqLen = 4096;
    std::vector<uint8_t> buffer(kReqLen * 2, 0x22);
    ASSERT_TRUE(engine.registerLocalMemory(buffer.data(), buffer.size()).ok());

    BatchID batch = engine.allocateBatch(2);
    ASSERT_NE(batch, (BatchID)0);

    ASSERT_TRUE(
        engine
            .submitTransfer(batch,
                            {makeLocalWrite(buffer.data(), kReqLen),
                             makeLocalWrite(buffer.data() + kReqLen, kReqLen)})
            .ok());
    EXPECT_EQ(fake_rdma->submit_calls.load(), 1);

    complete_first.store(true);

    TransferStatus first{};
    ASSERT_TRUE(engine.getTransferStatus(batch, 0, first).ok());
    EXPECT_EQ(first.s, TransferStatusEnum::COMPLETED);
    EXPECT_EQ(fake_rdma->submit_calls.load(), 2);

    TransferStatus second{};
    ASSERT_TRUE(engine.getTransferStatus(batch, 1, second).ok());
    EXPECT_EQ(second.s, TransferStatusEnum::COMPLETED);

    EXPECT_TRUE(engine.freeBatch(batch).ok());
    EXPECT_TRUE(
        engine.unregisterLocalMemory(buffer.data(), buffer.size()).ok());
}

TEST(RuntimeQueueDispatch, BatchPollVisitsOnlyForwardRefills) {
    auto cfg = makeRuntimeQueueConfig(1, 1024);
    cfg->set("runtime_queue/deadline_aware", true);
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());
    TransferEngineImplTestPeer::stopProgress(engine);
    auto fake = std::make_shared<FakeTransport>(RDMA);
    installFakeRdma(engine, fake);
    std::vector<uint8_t> buffer(128);
    ASSERT_TRUE(engine.registerLocalMemory(buffer.data(), buffer.size()).ok());
    auto batch = engine.allocateBatch(4);
    ASSERT_NE(batch, BatchID{0});
    auto first = makeLocalWrite(buffer.data(), 8);
    auto second = makeLocalWrite(buffer.data() + 16, 16);
    auto third = makeLocalWrite(buffer.data() + 32, 32);
    // Order by deadline: 1, 2, 0. Refilling after task 2 posts task 0,
    // whose turn in the public task order has already passed.
    second.deadline_ns = 1;
    third.deadline_ns = 2;
    ASSERT_TRUE(engine.submitTransfer(batch, {first, second, third}).ok());
    TransferStatus status{};
    ASSERT_TRUE(engine.getTransferStatus(batch, status).ok());
    EXPECT_EQ(status.s, PENDING);
    EXPECT_EQ(status.transferred_bytes, 48u);
    EXPECT_EQ(fake->submit_calls.load(), 3);
    EXPECT_EQ(fake->status_calls.load(), 2);
    ASSERT_TRUE(engine.progressBatch(batch, status).ok());
    EXPECT_EQ(status.s, COMPLETED);
    EXPECT_EQ(status.transferred_bytes, 56u);

    // A completed batch may still grow. A scalar poll can also settle the
    // appended owner before the next whole-batch poll.
    ASSERT_TRUE(engine.submitTransfer(batch, {first}).ok());
    ASSERT_TRUE(engine.getTransferStatus(batch, 3, status).ok());
    EXPECT_EQ(status.s, COMPLETED);
    ASSERT_TRUE(engine.getTransferStatus(batch, status).ok());
    EXPECT_EQ(status.s, COMPLETED);
    EXPECT_EQ(status.transferred_bytes, 64u);
    EXPECT_EQ(fake->status_calls.load(), 4);
    EXPECT_TRUE(engine.freeBatch(batch).ok());
    EXPECT_TRUE(
        engine.unregisterLocalMemory(buffer.data(), buffer.size()).ok());
}

class FailOnePoll final : public FakeTransport {
   public:
    explicit FailOnePoll(int id, PollStatusFactory factory = {})
        : FakeTransport(RDMA, std::move(factory)), fail_id_(id) {}
    Status getTransferStatus(SubBatchRef batch, int id,
                             TransferStatus& status) override {
        if (id == fail_id_) {
            fail_id_ = -1;
            return Status::InternalError("injected poll error");
        }
        return FakeTransport::getTransferStatus(batch, id, status);
    }

   private:
    int fail_id_;
};

TEST(RuntimeQueueDispatch, PollErrorKeepsWindowAndSettledBytes) {
    auto cfg = makeRuntimeQueueConfig(4, 1024);
    cfg->set("enable_auto_failover_on_poll", false);
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());
    TransferEngineImplTestPeer::stopProgress(engine);
    auto fake = std::make_shared<FailOnePoll>(1, [](const Request& req, int) {
        if (req.length == 8) return TransferStatus{COMPLETED, 5};
        if (req.length == 16) return TransferStatus{TIMEOUT, 0};
        if (req.length == 32) return TransferStatus{FAILED, 0};
        return TransferStatus{COMPLETED, req.length};
    });
    installFakeRdma(engine, fake);
    std::vector<uint8_t> buffer(144);
    ASSERT_TRUE(engine.registerLocalMemory(buffer.data(), buffer.size()).ok());
    auto batch = engine.allocateBatch(5);
    ASSERT_NE(batch, BatchID{0});
    ASSERT_TRUE(
        engine
            .submitTransfer(batch, {makeLocalWrite(buffer.data(), 8),
                                    makeLocalWrite(buffer.data() + 16, 16),
                                    makeLocalWrite(buffer.data() + 32, 32),
                                    makeLocalWrite(buffer.data() + 64, 64),
                                    makeLocalWrite(buffer.data() + 128, 16)})
            .ok());
    ASSERT_TRUE(engine.cancelTransfer(batch, 4).ok());
    TransferStatus status{};
    ASSERT_TRUE(engine.getTransferStatus(batch, 3, status).ok());
    ASSERT_EQ(status.s, COMPLETED);
    // Poll 0 completes short, 1 errors. The forward walk hasn't reached
    // the previously completed task 3 yet.
    ASSERT_TRUE(engine.getTransferStatus(batch, status).IsInternalError());
    EXPECT_EQ(status.s, PENDING);
    EXPECT_EQ(status.transferred_bytes, 5u);
    EXPECT_EQ(TransferEngineImplTestPeer::windowOwners(engine), 2u);
    EXPECT_EQ(TransferEngineImplTestPeer::windowBytes(engine), 48u);
    for (int i = 0; i < 2; ++i) {
        ASSERT_TRUE(engine.getTransferStatus(batch, status).ok());
        EXPECT_EQ(status.s, FAILED);
        EXPECT_EQ(status.transferred_bytes, 72u);
    }
    EXPECT_EQ(fake->submit_calls.load(), 4);
    EXPECT_EQ(TransferEngineImplTestPeer::windowOwners(engine), 0u);
    EXPECT_EQ(TransferEngineImplTestPeer::windowBytes(engine), 0u);
    EXPECT_TRUE(engine.freeBatch(batch).ok());
    EXPECT_TRUE(
        engine.unregisterLocalMemory(buffer.data(), buffer.size()).ok());
}

TEST(RuntimeQueueDispatch, WorkerPollErrorDoesNotBlockOtherBatches) {
    TransferEngineImpl engine(makeRuntimeQueueConfig(2, 32));
    ASSERT_TRUE(engine.available());
    TransferEngineImplTestPeer::stopProgress(engine);
    auto fake = std::make_shared<FailOnePoll>(0);
    installFakeRdma(engine, fake);
    std::vector<uint8_t> buffer(48);
    ASSERT_TRUE(engine.registerLocalMemory(buffer.data(), buffer.size()).ok());
    BatchID batches[3];
    for (size_t i = 0; i < 3; ++i) {
        batches[i] = engine.allocateBatch(1);
        ASSERT_NE(batches[i], BatchID{0});
        ASSERT_TRUE(
            engine
                .submitTransfer(batches[i],
                                {makeLocalWrite(buffer.data() + 16 * i, 16)})
                .ok());
    }
    // Whichever poll fails first, the other slot must refill in this pass.
    ASSERT_EQ(fake->submit_calls.load(), 2);
    EXPECT_TRUE(
        TransferEngineImplTestPeer::progressQueue(engine).IsInternalError());
    EXPECT_EQ(fake->status_calls.load(), 1);
    EXPECT_EQ(fake->submit_calls.load(), 3);
    EXPECT_EQ(TransferEngineImplTestPeer::windowBytes(engine), 32u);
    EXPECT_TRUE(TransferEngineImplTestPeer::progressQueue(engine).ok());
    EXPECT_EQ(TransferEngineImplTestPeer::windowOwners(engine), 0u);
    for (auto id : batches) {
        TransferStatus status{};
        ASSERT_TRUE(engine.getTransferStatus(id, status).ok());
        EXPECT_EQ(status.s, COMPLETED);
        EXPECT_EQ(status.transferred_bytes, 16u);
        EXPECT_TRUE(engine.freeBatch(id).ok());
    }
    EXPECT_TRUE(
        engine.unregisterLocalMemory(buffer.data(), buffer.size()).ok());
}

TEST(RuntimeQueueDispatch, RejectedDispatchReleasesSlotForMergedAppend) {
    class RejectSmall final : public FakeTransport {
       public:
        RejectSmall() : FakeTransport(RDMA) {}
        Status submitTransferTasks(
            SubBatchRef batch, const std::vector<Request>& requests) override {
            if (requests.front().length == 8)
                return Status::InternalError("injected submit error");
            return FakeTransport::submitTransferTasks(batch, requests);
        }
    };
    auto cfg = makeRuntimeQueueConfig(1, 32, true);
    cfg->set("max_failover_attempts", 0);
    cfg->set("runtime_queue/deadline_aware", true);
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());
    TransferEngineImplTestPeer::stopProgress(engine);
    auto fake = std::make_shared<RejectSmall>();
    installFakeRdma(engine, fake);
    std::vector<uint8_t> buffer(64);
    ASSERT_TRUE(engine.registerLocalMemory(buffer.data(), buffer.size()).ok());
    auto batch = engine.allocateBatch(3);
    ASSERT_NE(batch, BatchID{0});
    ASSERT_TRUE(engine
                    .submitTransfer(batch, {makeLocalWrite(buffer.data(), 8)},
                                    {"rejected", "ignored"})
                    .ok());
    EXPECT_EQ(TransferEngineImplTestPeer::windowOwners(engine), 0u);
    EXPECT_EQ(TransferEngineImplTestPeer::windowBytes(engine), 0u);
    ASSERT_TRUE(engine
                    .submitTransfer(batch,
                                    {makeLocalWrite(buffer.data() + 16, 16),
                                     makeLocalWrite(buffer.data() + 32, 16)},
                                    {"merged", "ready"})
                    .ok());
    EXPECT_EQ(TransferEngineImplTestPeer::windowBytes(engine), 32u);
    for (int i = 0; i < 2; ++i) {
        TransferStatus status{};
        ASSERT_TRUE(engine.getTransferStatus(batch, status).ok());
        EXPECT_EQ(status.s, FAILED);
        EXPECT_EQ(status.transferred_bytes, 32u);
    }
    EXPECT_EQ(fake->status_calls.load(), 1);
    std::vector<Notification> messages;
    ASSERT_TRUE(engine.receiveNotification(messages).ok());
    ASSERT_EQ(messages.size(), 1u);
    EXPECT_EQ(messages.front().name, "merged");
    EXPECT_TRUE(engine.freeBatch(batch).ok());

    // Now reject on refill, after the poll has passed the waiting task.
    // The rejection frees its slot immediately but is visible next pass.
    batch = engine.allocateBatch(2);
    ASSERT_NE(batch, BatchID{0});
    auto urgent = makeLocalWrite(buffer.data() + 16, 16);
    urgent.deadline_ns = 1;
    ASSERT_TRUE(
        engine.submitTransfer(batch, {makeLocalWrite(buffer.data(), 8), urgent})
            .ok());
    TransferStatus status{};
    ASSERT_TRUE(engine.getTransferStatus(batch, status).ok());
    EXPECT_EQ(status.s, PENDING);
    EXPECT_EQ(status.transferred_bytes, 16u);
    EXPECT_EQ(TransferEngineImplTestPeer::windowOwners(engine), 0u);
    ASSERT_TRUE(engine.getTransferStatus(batch, status).ok());
    EXPECT_EQ(status.s, FAILED);
    EXPECT_EQ(status.transferred_bytes, 16u);
    EXPECT_TRUE(engine.freeBatch(batch).ok());
    EXPECT_TRUE(
        engine.unregisterLocalMemory(buffer.data(), buffer.size()).ok());
}

TEST(RuntimeQueueDispatch, PendingOwnerDoesNotHideCompletedSibling) {
    for (bool queued : {false, true}) {
        SCOPED_TRACE(queued);
        auto cfg = makeRuntimeQueueConfig(2, 1024);
        cfg->set("enable_runtime_queue", queued);
        cfg->set("enable_progress_worker", false);
        TransferEngineImpl engine(cfg);
        ASSERT_TRUE(engine.available());
        if (queued) TransferEngineImplTestPeer::stopProgress(engine);
        auto fake = std::make_shared<FakeTransport>(
            RDMA, [](const Request& req, int poll) {
                if (req.length == 32 && poll < 3)
                    return TransferStatus{PENDING, 7};
                return TransferStatus{COMPLETED, req.length};
            });
        installFakeRdma(engine, fake);
        std::vector<uint8_t> buffer(64);
        ASSERT_TRUE(
            engine.registerLocalMemory(buffer.data(), buffer.size()).ok());
        auto batch = engine.allocateBatch(2);
        ASSERT_NE(batch, BatchID{0});
        ASSERT_TRUE(
            engine
                .submitTransfer(batch, {makeLocalWrite(buffer.data(), 32),
                                        makeLocalWrite(buffer.data() + 48, 16)})
                .ok());
        TransferStatus status{};
        // Only terminal owners contribute bytes, even when a pending
        // transport reports partial progress. Poll the ready sibling once.
        for (int i = 0; i < 2; ++i) {
            ASSERT_TRUE(engine.getTransferStatus(batch, status).ok());
            EXPECT_EQ(status.s, PENDING);
            EXPECT_EQ(status.transferred_bytes, 16u);
            EXPECT_EQ(fake->status_calls.load(), 2 + i);
        }
        ASSERT_TRUE(engine.progressBatch(batch, status).ok());
        EXPECT_EQ(status.s, COMPLETED);
        EXPECT_EQ(status.transferred_bytes, 48u);
        EXPECT_EQ(fake->status_calls.load(), 4);
        EXPECT_TRUE(engine.freeBatch(batch).ok());
        EXPECT_TRUE(
            engine.unregisterLocalMemory(buffer.data(), buffer.size()).ok());
    }
}

TEST(RuntimeQueueDispatch, BatchWithDirectAppendStillPollsBothSubmits) {
    auto cfg = makeRuntimeQueueConfig(1, 1024);
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());
    TransferEngineImplTestPeer::stopProgress(engine);
    auto fake =
        std::make_shared<FakeTransport>(RDMA, [](const Request& r, int poll) {
            if (r.length == 32 && poll == 1) return TransferStatus{PENDING, 0};
            return TransferStatus{COMPLETED, r.length};
        });
    installFakeRdma(engine, fake);
    std::vector<uint8_t> buffer(64);
    ASSERT_TRUE(engine.registerLocalMemory(buffer.data(), buffer.size()).ok());
    auto batch = engine.allocateBatch(2);
    ASSERT_NE(batch, BatchID{0});
    ASSERT_TRUE(
        engine.submitTransfer(batch, {makeLocalWrite(buffer.data(), 16)}).ok());
    ASSERT_TRUE(TransferEngineImplTestPeer::submitDirect(
                    engine, batch, makeLocalWrite(buffer.data() + 32, 32))
                    .ok());
    TransferStatus status{};
    ASSERT_TRUE(engine.progressBatch(batch, status).ok());
    EXPECT_EQ(status.s, PENDING);
    EXPECT_EQ(status.transferred_bytes, 16u);
    ASSERT_TRUE(engine.progressBatch(batch, status).ok());
    EXPECT_EQ(status.s, COMPLETED);
    EXPECT_EQ(status.transferred_bytes, 48u);
    EXPECT_TRUE(engine.freeBatch(batch).ok());
    EXPECT_TRUE(
        engine.unregisterLocalMemory(buffer.data(), buffer.size()).ok());
}

TEST(RuntimeQueueDispatch, KeepsDispatchWindowUntilOwnerIsTerminal) {
    auto cfg = makeRuntimeQueueConfig(1, 1UL << 20);
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());

    std::atomic<bool> complete_first{false};
    auto fake_rdma = std::make_shared<FakeTransport>(
        RDMA, [&complete_first](const Request& request, int) {
            if (!complete_first.load()) {
                return TransferStatus{TransferStatusEnum::PENDING, 0};
            }
            return TransferStatus{TransferStatusEnum::COMPLETED,
                                  request.length};
        });
    installFakeRdma(engine, fake_rdma);

    constexpr size_t kReqLen = 4096;
    std::vector<uint8_t> buffer(kReqLen * 2, 0x55);
    ASSERT_TRUE(engine.registerLocalMemory(buffer.data(), buffer.size()).ok());

    BatchID batch = engine.allocateBatch(2);
    ASSERT_NE(batch, (BatchID)0);

    ASSERT_TRUE(
        engine
            .submitTransfer(batch,
                            {makeLocalWrite(buffer.data(), kReqLen),
                             makeLocalWrite(buffer.data() + kReqLen, kReqLen)})
            .ok());
    EXPECT_EQ(fake_rdma->submit_calls.load(), 1);

    TransferStatus first{};
    ASSERT_TRUE(engine.getTransferStatus(batch, 0, first).ok());
    EXPECT_EQ(first.s, TransferStatusEnum::PENDING);
    EXPECT_EQ(fake_rdma->submit_calls.load(), 1);

    TransferStatus second{};
    ASSERT_TRUE(engine.getTransferStatus(batch, 1, second).ok());
    EXPECT_EQ(second.s, TransferStatusEnum::PENDING);
    EXPECT_EQ(fake_rdma->submit_calls.load(), 1);

    complete_first.store(true);
    ASSERT_TRUE(engine.getTransferStatus(batch, 0, first).ok());
    EXPECT_EQ(first.s, TransferStatusEnum::COMPLETED);
    EXPECT_EQ(fake_rdma->submit_calls.load(), 2);

    ASSERT_TRUE(engine.getTransferStatus(batch, 1, second).ok());
    EXPECT_EQ(second.s, TransferStatusEnum::COMPLETED);

    EXPECT_TRUE(engine.freeBatch(batch).ok());
    EXPECT_TRUE(
        engine.unregisterLocalMemory(buffer.data(), buffer.size()).ok());
}

// A drop is terminal on the queue side the moment pickForDispatch makes it,
// but the impl learns of it only through the dropped-owner list. Without that
// the impl's record for the owner outlives the batch, keeps the runtime queue
// "active" for the progress worker, and the batch's task stays PENDING.
TEST(RuntimeQueueDispatch, DroppedOwnerLeavesNoImplRecord) {
    auto cfg = makeRuntimeQueueConfig(4, 1UL << 20);
    cfg->set("runtime_queue/deadline_aware", true);
    cfg->set("runtime_queue/mlu_local_threshold", 1.0);
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());

    auto fake_rdma = std::make_shared<FakeTransport>(RDMA);
    installFakeRdma(engine, fake_rdma);
    // One byte per second: any request with a deadline is infeasible.
    TransferEngineImplTestPeer::setBandwidthProvider(engine, 1.0);

    constexpr size_t kReqLen = 4096;
    std::vector<uint8_t> buffer(kReqLen, 0x55);
    ASSERT_TRUE(engine.registerLocalMemory(buffer.data(), buffer.size()).ok());

    BatchID batch = engine.allocateBatch(1);
    ASSERT_NE(batch, (BatchID)0);
    auto request = makeLocalWrite(buffer.data(), kReqLen);
    request.deadline_ns =
        static_cast<uint64_t>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(
                std::chrono::steady_clock::now().time_since_epoch())
                .count()) +
        1'000'000'000ULL;
    ASSERT_TRUE(engine.submitTransfer(batch, {request}).ok());

    // Dropped, not dispatched.
    EXPECT_EQ(fake_rdma->submit_calls.load(), 0);
    TransferStatus status{};
    ASSERT_TRUE(engine.getTransferStatus(batch, 0, status).ok());
    EXPECT_EQ(status.s, TransferStatusEnum::CANCELED);
    ASSERT_TRUE(engine.getTransferStatus(batch, status).ok());
    EXPECT_EQ(status.s, CANCELED);
    EXPECT_EQ(status.transferred_bytes, 0u);

    // And nothing of it is left on either side.
    EXPECT_EQ(TransferEngineImplTestPeer::queuedOwners(engine), 0u);
    EXPECT_EQ(TransferEngineImplTestPeer::windowOwners(engine), 0u);
    EXPECT_EQ(TransferEngineImplTestPeer::queueOutstandingOwners(engine), 0u);
    EXPECT_FALSE(TransferEngineImplTestPeer::hasActiveRuntimeQueue(engine));

    EXPECT_TRUE(engine.freeBatch(batch).ok());
    EXPECT_TRUE(
        engine.unregisterLocalMemory(buffer.data(), buffer.size()).ok());
}

// A batch handed to the deferred staging teardown is never polled again, so
// a dispatched owner of it would hold its dispatch-window slot and its queue
// bytes for the rest of the process; with a one-owner window that is every
// later request stuck in the queue. An owner of the same batch still waiting
// in the queue has to go too, or it keeps its admission capacity instead.
TEST(RuntimeQueueDispatch, DeferredStagingBatchReleasesItsDispatchWindow) {
    auto cfg = makeRuntimeQueueConfig(1, 1UL << 20);
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());

    // Never completes: the owner stays dispatched until something detaches it.
    auto fake_rdma =
        std::make_shared<FakeTransport>(RDMA, [](const Request&, int) {
            return TransferStatus{TransferStatusEnum::PENDING, 0};
        });
    installFakeRdma(engine, fake_rdma);

    constexpr size_t kReqLen = 4096;
    std::vector<uint8_t> buffer(kReqLen * 3, 0x55);
    ASSERT_TRUE(engine.registerLocalMemory(buffer.data(), buffer.size()).ok());

    // Two owners in the stranded batch: the window takes the first, the
    // second waits in the queue behind it.
    BatchID stranded = engine.allocateBatch(2);
    ASSERT_NE(stranded, (BatchID)0);
    ASSERT_TRUE(
        engine
            .submitTransfer(stranded,
                            {makeLocalWrite(buffer.data(), kReqLen),
                             makeLocalWrite(buffer.data() + kReqLen, kReqLen)})
            .ok());
    EXPECT_EQ(fake_rdma->submit_calls.load(), 1);
    EXPECT_EQ(TransferEngineImplTestPeer::windowOwners(engine), 1u);
    EXPECT_EQ(TransferEngineImplTestPeer::dispatchingBytes(engine), kReqLen);
    EXPECT_EQ(TransferEngineImplTestPeer::queuedOwners(engine), 2u);
    EXPECT_EQ(TransferEngineImplTestPeer::queueOutstandingOwners(engine), 2u);

    // The staging proxy gives up on it.
    TransferEngineImplTestPeer::adoptDeferredBatches(engine, {stranded});
    EXPECT_EQ(TransferEngineImplTestPeer::windowOwners(engine), 0u);
    EXPECT_EQ(TransferEngineImplTestPeer::windowBytes(engine), 0u);
    EXPECT_EQ(TransferEngineImplTestPeer::dispatchingBytes(engine), 0u);
    EXPECT_EQ(TransferEngineImplTestPeer::queuedOwners(engine), 0u);
    EXPECT_EQ(TransferEngineImplTestPeer::queueOutstandingOwners(engine), 0u);

    // The window is free again: the next request is dispatched, not queued.
    BatchID next = engine.allocateBatch(1);
    ASSERT_NE(next, (BatchID)0);
    ASSERT_TRUE(
        engine
            .submitTransfer(
                next, {makeLocalWrite(buffer.data() + 2 * kReqLen, kReqLen)})
            .ok());
    EXPECT_EQ(fake_rdma->submit_calls.load(), 2);

    // `stranded` is parked for teardown and cannot be freed through the API.
    EXPECT_FALSE(engine.freeBatch(stranded).ok());
    // The replacement still owns its slot and must settle independently.
    ASSERT_TRUE(engine.cancelTransfer(next, 0).ok());
    TransferStatus status{};
    ASSERT_TRUE(engine.getTransferStatus(next, status).ok());
    EXPECT_EQ(status.s, CANCELED);
    EXPECT_EQ(status.transferred_bytes, 0u);
    EXPECT_EQ(TransferEngineImplTestPeer::windowOwners(engine), 0u);
    EXPECT_EQ(TransferEngineImplTestPeer::windowBytes(engine), 0u);
    EXPECT_TRUE(engine.freeBatch(next).ok());
    EXPECT_TRUE(
        engine.unregisterLocalMemory(buffer.data(), buffer.size()).ok());
}

TEST(RuntimeQueueDispatch, CancelsQueuedOwnerWithoutDispatchingIt) {
    auto cfg = makeRuntimeQueueConfig(1, 1UL << 20);
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());

    std::atomic<bool> complete_first{false};
    auto fake_rdma = std::make_shared<FakeTransport>(
        RDMA, [&complete_first](const Request& request, int) {
            if (!complete_first.load()) {
                return TransferStatus{TransferStatusEnum::PENDING, 0};
            }
            return TransferStatus{TransferStatusEnum::COMPLETED,
                                  request.length};
        });
    installFakeRdma(engine, fake_rdma);

    constexpr size_t kReqLen = 4096;
    std::vector<uint8_t> buffer(kReqLen * 2, 0x5a);
    ASSERT_TRUE(engine.registerLocalMemory(buffer.data(), buffer.size()).ok());
    BatchID batch = engine.allocateBatch(2);
    ASSERT_NE(batch, (BatchID)0);
    ASSERT_TRUE(
        engine
            .submitTransfer(batch,
                            {makeLocalWrite(buffer.data(), kReqLen),
                             makeLocalWrite(buffer.data() + kReqLen, kReqLen)})
            .ok());
    ASSERT_EQ(fake_rdma->submit_calls.load(), 1);

    ASSERT_TRUE(engine.cancelTransfer(batch, 1).ok());
    EXPECT_EQ(fake_rdma->cancel_calls.load(), 0);
    EXPECT_EQ(fake_rdma->submit_calls.load(), 1);

    TransferStatus second{};
    ASSERT_TRUE(engine.getTransferStatus(batch, 1, second).ok());
    EXPECT_EQ(second.s, TransferStatusEnum::CANCELED);

    complete_first.store(true);
    TransferStatus first{};
    ASSERT_TRUE(engine.getTransferStatus(batch, 0, first).ok());
    EXPECT_EQ(first.s, TransferStatusEnum::COMPLETED);
    EXPECT_EQ(fake_rdma->submit_calls.load(), 1);

    EXPECT_TRUE(engine.freeBatch(batch).ok());
    EXPECT_TRUE(
        engine.unregisterLocalMemory(buffer.data(), buffer.size()).ok());
}

TEST(RuntimeQueueDispatch, TimeoutDoesNotDispatchQueuedRequestsOfBatch) {
    auto cfg = makeRuntimeQueueConfig(1, 1UL << 20);
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());

    // The first poll itself runs past the 1ms deadline and reports the
    // in-window request completed. progressBatch would then refill and
    // submit the queued request unless that wait already closed admission.
    // Only the waiting thread may advance the scripted poll sequence.
    const auto waiter_id = std::this_thread::get_id();
    std::atomic<int> polls{0};
    auto fake_rdma = std::make_shared<FakeTransport>(
        RDMA, [waiter_id, &polls](const Request& request, int) {
            if (std::this_thread::get_id() != waiter_id) {
                return TransferStatus{TransferStatusEnum::PENDING, 0};
            }
            if (++polls == 1) {
                std::this_thread::sleep_for(std::chrono::milliseconds(5));
            }
            return TransferStatus{TransferStatusEnum::COMPLETED,
                                  request.length};
        });
    installFakeRdma(engine, fake_rdma);

    constexpr size_t kReqLen = 4096;
    std::vector<uint8_t> buffer(kReqLen * 2, 0x6b);
    ASSERT_TRUE(engine.registerLocalMemory(buffer.data(), buffer.size()).ok());
    BatchID batch = engine.allocateBatch(2);
    ASSERT_NE(batch, (BatchID)0);
    ASSERT_TRUE(
        engine
            .submitTransfer(batch,
                            {makeLocalWrite(buffer.data(), kReqLen),
                             makeLocalWrite(buffer.data() + kReqLen, kReqLen)})
            .ok());
    ASSERT_EQ(fake_rdma->submit_calls.load(), 1);
    ASSERT_EQ(TransferEngineImplTestPeer::windowOwners(engine), 1U);
    ASSERT_EQ(TransferEngineImplTestPeer::queuedOwners(engine), 2U);

    std::vector<TransferStatus> statuses;
    ASSERT_TRUE(engine.waitTransfer(batch, &statuses, 1).ok());

    EXPECT_EQ(fake_rdma->submit_calls.load(), 1);
    EXPECT_EQ(TransferEngineImplTestPeer::windowOwners(engine), 0U);
    EXPECT_EQ(TransferEngineImplTestPeer::queuedOwners(engine), 0U);
    ASSERT_EQ(statuses.size(), 2U);
    EXPECT_EQ(statuses[0].s, TransferStatusEnum::COMPLETED);
    EXPECT_EQ(statuses[1].s, TransferStatusEnum::CANCELED);

    EXPECT_TRUE(engine.freeBatch(batch).ok());
    EXPECT_TRUE(
        engine.unregisterLocalMemory(buffer.data(), buffer.size()).ok());
}

// Same race as TimeoutDoesNotDispatchQueuedRequestsOfBatch, but without a
// status_list: refill cancels the last queued owner inside progressBatch, so
// overall_status leaves PENDING before waitTransfer's own timed_out() branch.
// Callers that omit status_list must still see TimedOut, not InternalError.
TEST(RuntimeQueueDispatch, TimeoutWithoutStatusListPreservesTimedOut) {
    auto cfg = makeRuntimeQueueConfig(1, 1UL << 20);
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());

    const auto waiter_id = std::this_thread::get_id();
    std::atomic<int> polls{0};
    auto fake_rdma = std::make_shared<FakeTransport>(
        RDMA, [waiter_id, &polls](const Request& request, int) {
            if (std::this_thread::get_id() != waiter_id) {
                return TransferStatus{TransferStatusEnum::PENDING, 0};
            }
            if (++polls == 1) {
                std::this_thread::sleep_for(std::chrono::milliseconds(5));
            }
            return TransferStatus{TransferStatusEnum::COMPLETED,
                                  request.length};
        });
    installFakeRdma(engine, fake_rdma);

    constexpr size_t kReqLen = 4096;
    std::vector<uint8_t> buffer(kReqLen * 2, 0x6d);
    ASSERT_TRUE(engine.registerLocalMemory(buffer.data(), buffer.size()).ok());
    BatchID batch = engine.allocateBatch(2);
    ASSERT_NE(batch, (BatchID)0);
    ASSERT_TRUE(
        engine
            .submitTransfer(batch,
                            {makeLocalWrite(buffer.data(), kReqLen),
                             makeLocalWrite(buffer.data() + kReqLen, kReqLen)})
            .ok());
    ASSERT_EQ(fake_rdma->submit_calls.load(), 1);
    ASSERT_EQ(TransferEngineImplTestPeer::windowOwners(engine), 1U);
    ASSERT_EQ(TransferEngineImplTestPeer::queuedOwners(engine), 2U);

    Status st = engine.waitTransfer(batch, nullptr, 1);
    EXPECT_TRUE(st.IsTimedOut()) << st.ToString();
    EXPECT_EQ(fake_rdma->submit_calls.load(), 1);
    EXPECT_EQ(TransferEngineImplTestPeer::windowOwners(engine), 0U);
    EXPECT_EQ(TransferEngineImplTestPeer::queuedOwners(engine), 0U);

    std::vector<TransferStatus> statuses;
    ASSERT_TRUE(engine.getTransferStatus(batch, statuses).ok());
    ASSERT_EQ(statuses.size(), 2U);
    EXPECT_EQ(statuses[0].s, TransferStatusEnum::COMPLETED);
    EXPECT_EQ(statuses[1].s, TransferStatusEnum::CANCELED);

    EXPECT_TRUE(engine.freeBatch(batch).ok());
    EXPECT_TRUE(
        engine.unregisterLocalMemory(buffer.data(), buffer.size()).ok());
}

TEST(RuntimeQueueDispatch, EarlierDeadlineStillCancelsWhenAnotherWaitIsArmed) {
    auto cfg = makeRuntimeQueueConfig(1, 1UL << 20);
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());

    // The poll runs under the queue lock, so the first poll must return
    // quickly. Otherwise the second waitTransfer cannot link its own
    // deadline. Track the two explicit waiter threads (ignoring background
    // progress_worker_ polls); once both waiters have polled after linking
    // their deadlines, sleep past the shorter deadline and complete the
    // in-window request.
    struct SeenWaiters {
        std::mutex mu;
        std::thread::id short_id{};
        std::thread::id long_id{};
        bool short_polled{false};
        bool long_polled{false};
        std::atomic<bool> both{false};
        std::atomic<bool> slow_started{false};

        void registerShort(std::thread::id id) {
            std::lock_guard<std::mutex> lk(mu);
            short_id = id;
        }

        void registerLong(std::thread::id id) {
            std::lock_guard<std::mutex> lk(mu);
            long_id = id;
        }

        bool noteWaiterAndCheckBothReady() {
            std::lock_guard<std::mutex> lk(mu);
            const auto id = std::this_thread::get_id();
            if (id != std::thread::id{} && id == short_id) {
                short_polled = true;
            } else if (id != std::thread::id{} && id == long_id) {
                long_polled = true;
            } else {
                return false;
            }
            if (short_polled && long_polled) {
                both.store(true);
                return true;
            }
            return false;
        }
    } seen;
    auto fake_rdma = std::make_shared<FakeTransport>(
        RDMA, [&seen](const Request& request, int) {
            if (!seen.noteWaiterAndCheckBothReady())
                return TransferStatus{TransferStatusEnum::PENDING, 0};
            if (!seen.slow_started.exchange(true))
                std::this_thread::sleep_for(std::chrono::milliseconds(600));
            return TransferStatus{TransferStatusEnum::COMPLETED,
                                  request.length};
        });
    installFakeRdma(engine, fake_rdma);

    constexpr size_t kReqLen = 4096;
    std::vector<uint8_t> buffer(kReqLen * 2, 0x6c);
    ASSERT_TRUE(engine.registerLocalMemory(buffer.data(), buffer.size()).ok());
    BatchID batch = engine.allocateBatch(2);
    ASSERT_NE(batch, (BatchID)0);
    ASSERT_TRUE(
        engine
            .submitTransfer(batch,
                            {makeLocalWrite(buffer.data(), kReqLen),
                             makeLocalWrite(buffer.data() + kReqLen, kReqLen)})
            .ok());
    ASSERT_EQ(fake_rdma->submit_calls.load(), 1);

    std::vector<TransferStatus> short_statuses;
    std::vector<TransferStatus> long_statuses;
    Status short_status;
    Status long_status;
    std::thread short_wait([&] {
        seen.registerShort(std::this_thread::get_id());
        short_status = engine.waitTransfer(batch, &short_statuses, 500);
    });
    std::thread long_wait([&] {
        seen.registerLong(std::this_thread::get_id());
        long_status = engine.waitTransfer(batch, &long_statuses, 5000);
    });
    short_wait.join();
    long_wait.join();

    ASSERT_TRUE(seen.both.load());
    ASSERT_TRUE(short_status.ok()) << short_status.ToString();
    ASSERT_TRUE(long_status.ok()) << long_status.ToString();
    EXPECT_EQ(fake_rdma->submit_calls.load(), 1);
    EXPECT_EQ(TransferEngineImplTestPeer::windowOwners(engine), 0U);
    EXPECT_EQ(TransferEngineImplTestPeer::queuedOwners(engine), 0U);
    ASSERT_EQ(short_statuses.size(), 2U);
    EXPECT_EQ(short_statuses[0].s, TransferStatusEnum::COMPLETED);
    EXPECT_EQ(short_statuses[1].s, TransferStatusEnum::CANCELED);
    ASSERT_EQ(long_statuses.size(), 2U);
    EXPECT_EQ(long_statuses[1].s, TransferStatusEnum::CANCELED);

    EXPECT_TRUE(engine.freeBatch(batch).ok());
    EXPECT_TRUE(
        engine.unregisterLocalMemory(buffer.data(), buffer.size()).ok());
}

TEST(RuntimeQueueDispatch, ReportsFailedTaskOnlyWhenStatusListIsRequested) {
    auto cfg = makeRuntimeQueueConfig(1, 1UL << 20);
    cfg->set("enable_auto_failover_on_poll", false);
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());

    auto fake_rdma =
        std::make_shared<FakeTransport>(RDMA, [](const Request&, int) {
            return TransferStatus{TransferStatusEnum::FAILED, 0};
        });
    installFakeRdma(engine, fake_rdma);

    constexpr size_t kReqLen = 4096;
    std::vector<uint8_t> buffer(kReqLen, 0x4d);
    ASSERT_TRUE(engine.registerLocalMemory(buffer.data(), buffer.size()).ok());
    BatchID batch = engine.allocateBatch(1);
    ASSERT_NE(batch, (BatchID)0);
    ASSERT_TRUE(
        engine.submitTransfer(batch, {makeLocalWrite(buffer.data(), kReqLen)})
            .ok());

    // A failed request is data for a caller that asked for per-request
    // statuses; the call itself still succeeds.
    std::vector<TransferStatus> statuses;
    ASSERT_TRUE(engine.waitTransfer(batch, &statuses, 0).ok());
    ASSERT_EQ(statuses.size(), 1U);
    EXPECT_EQ(statuses[0].s, TransferStatusEnum::FAILED);

    // Without status_list the same outcome is a call-level failure.
    EXPECT_FALSE(engine.waitTransfer(batch).ok());

    EXPECT_TRUE(engine.freeBatch(batch).ok());
    EXPECT_TRUE(
        engine.unregisterLocalMemory(buffer.data(), buffer.size()).ok());
}

TEST(RuntimeQueueDispatch, TimesOutWithoutStatusList) {
    auto cfg = makeRuntimeQueueConfig(1, 1UL << 20);
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());

    // The task stays pending, so the wait hits its deadline and cancels it.
    // Without status_list the caller has to query the batch afterwards, so the
    // call reports the timeout itself.
    auto fake_rdma =
        std::make_shared<FakeTransport>(RDMA, [](const Request&, int) {
            return TransferStatus{TransferStatusEnum::PENDING, 0};
        });
    installFakeRdma(engine, fake_rdma);

    constexpr size_t kReqLen = 4096;
    std::vector<uint8_t> buffer(kReqLen, 0x7c);
    ASSERT_TRUE(engine.registerLocalMemory(buffer.data(), buffer.size()).ok());
    BatchID batch = engine.allocateBatch(1);
    ASSERT_NE(batch, (BatchID)0);
    ASSERT_TRUE(
        engine.submitTransfer(batch, {makeLocalWrite(buffer.data(), kReqLen)})
            .ok());

    EXPECT_TRUE(engine.waitTransfer(batch, nullptr, 1).IsTimedOut());

    EXPECT_TRUE(engine.freeBatch(batch).ok());
    EXPECT_TRUE(
        engine.unregisterLocalMemory(buffer.data(), buffer.size()).ok());
}

TEST(RuntimeQueueDispatch, SaturatesHugeTimeoutInsteadOfOverflowing) {
    auto cfg = makeRuntimeQueueConfig(1, 1UL << 20);
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());

    // A timeout near the uint64 limit must not wrap the deadline into the
    // past; the task is left pending for the first polls and then completes.
    std::atomic<int> polls{0};
    auto fake_rdma = std::make_shared<FakeTransport>(
        RDMA, [&polls](const Request& request, int) {
            if (++polls < 20)
                return TransferStatus{TransferStatusEnum::PENDING, 0};
            return TransferStatus{TransferStatusEnum::COMPLETED,
                                  request.length};
        });
    installFakeRdma(engine, fake_rdma);

    constexpr size_t kReqLen = 4096;
    std::vector<uint8_t> buffer(kReqLen, 0x8d);
    ASSERT_TRUE(engine.registerLocalMemory(buffer.data(), buffer.size()).ok());
    BatchID batch = engine.allocateBatch(1);
    ASSERT_NE(batch, (BatchID)0);
    ASSERT_TRUE(
        engine.submitTransfer(batch, {makeLocalWrite(buffer.data(), kReqLen)})
            .ok());

    std::vector<TransferStatus> statuses;
    ASSERT_TRUE(engine
                    .waitTransfer(batch, &statuses,
                                  std::numeric_limits<uint64_t>::max())
                    .ok());
    ASSERT_EQ(statuses.size(), 1U);
    EXPECT_EQ(statuses[0].s, TransferStatusEnum::COMPLETED);

    EXPECT_TRUE(engine.freeBatch(batch).ok());
    EXPECT_TRUE(
        engine.unregisterLocalMemory(buffer.data(), buffer.size()).ok());
}

TEST(RuntimeQueueDispatch, CancelsDispatchedRdmaTaskIdempotently) {
    auto cfg = makeRuntimeQueueConfig(1, 1UL << 20);
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());

    auto fake_rdma =
        std::make_shared<FakeTransport>(RDMA, [](const Request&, int) {
            return TransferStatus{TransferStatusEnum::PENDING, 0};
        });
    installFakeRdma(engine, fake_rdma);

    constexpr size_t kReqLen = 4096;
    std::vector<uint8_t> buffer(kReqLen, 0x6b);
    ASSERT_TRUE(engine.registerLocalMemory(buffer.data(), buffer.size()).ok());
    BatchID batch = engine.allocateBatch(1);
    ASSERT_NE(batch, (BatchID)0);
    ASSERT_TRUE(
        engine.submitTransfer(batch, {makeLocalWrite(buffer.data(), kReqLen)})
            .ok());

    ASSERT_TRUE(engine.cancelTransfer(batch, 0).ok());
    EXPECT_EQ(fake_rdma->cancel_calls.load(), 1);
    TransferStatus status{};
    ASSERT_TRUE(engine.getTransferStatus(batch, 0, status).ok());
    EXPECT_EQ(status.s, TransferStatusEnum::CANCELED);
    ASSERT_TRUE(engine.cancelTransfer(batch, 0).ok());
    EXPECT_EQ(fake_rdma->cancel_calls.load(), 1);

    EXPECT_TRUE(engine.freeBatch(batch).ok());
    EXPECT_TRUE(
        engine.unregisterLocalMemory(buffer.data(), buffer.size()).ok());
}

TEST(RuntimeQueueDispatch, RejectsCancellationForUnsupportedTransport) {
    auto cfg = makeRuntimeQueueConfig(1, 1UL << 20);
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());

    // Keep the task in flight until the cancellation has been judged. The
    // runtime queue enables the ProgressWorker, which may poll the transport
    // before this test calls cancelTransfer(); a fake that completes on
    // submit would then let cancelTransfer() return OK for an already
    // terminal task instead of reaching the transport capability check.
    std::atomic<bool> complete{false};
    auto fake_rdma = std::make_shared<FakeTransport>(
        RDMA, [&complete](const Request& request, int) {
            if (!complete.load()) {
                return TransferStatus{TransferStatusEnum::PENDING, 0};
            }
            return TransferStatus{TransferStatusEnum::COMPLETED,
                                  request.length};
        });
    fake_rdma->cancellation_supported = false;
    installFakeRdma(engine, fake_rdma);

    constexpr size_t kReqLen = 4096;
    std::vector<uint8_t> buffer(kReqLen, 0x7c);
    ASSERT_TRUE(engine.registerLocalMemory(buffer.data(), buffer.size()).ok());
    BatchID batch = engine.allocateBatch(1);
    ASSERT_NE(batch, (BatchID)0);
    ASSERT_TRUE(
        engine.submitTransfer(batch, {makeLocalWrite(buffer.data(), kReqLen)})
            .ok());

    EXPECT_TRUE(engine.cancelTransfer(batch, 0).IsNotImplemented());
    EXPECT_EQ(fake_rdma->cancel_calls.load(), 0);

    complete.store(true);
    TransferStatus status{};
    ASSERT_TRUE(engine.getTransferStatus(batch, 0, status).ok());
    EXPECT_EQ(status.s, TransferStatusEnum::COMPLETED);
    EXPECT_TRUE(engine.freeBatch(batch).ok());
    EXPECT_TRUE(
        engine.unregisterLocalMemory(buffer.data(), buffer.size()).ok());
}

TEST(RuntimeQueueDispatch, ProgressWorkerRefillsWindowFromTransportNotify) {
    auto cfg = makeRuntimeQueueConfig(1, 1UL << 20);
    cfg->set("enable_progress_worker", true);
    cfg->set("runtime_queue/progress_fallback_interval_us", 0UL);
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());

    // Keep the first owner PENDING until after the submit-window assertion.
    // Otherwise ProgressWorker can observe COMPLETED, refill, and bump
    // submit_calls to 2 before EXPECT_EQ(..., 1). Same race as #3459.
    std::atomic<bool> complete_first{false};
    auto fake_rdma = std::make_shared<FakeTransport>(
        RDMA,
        [&complete_first](const Request& request, int) {
            if (!complete_first.load()) {
                return TransferStatus{TransferStatusEnum::PENDING, 0};
            }
            return TransferStatus{TransferStatusEnum::COMPLETED,
                                  request.length};
        },
        true);
    installFakeRdma(engine, fake_rdma);

    constexpr size_t kReqLen = 4096;
    std::vector<uint8_t> buffer(kReqLen * 2, 0x66);
    ASSERT_TRUE(engine.registerLocalMemory(buffer.data(), buffer.size()).ok());

    BatchID batch = engine.allocateBatch(2);
    ASSERT_NE(batch, (BatchID)0);

    ASSERT_TRUE(
        engine
            .submitTransfer(batch,
                            {makeLocalWrite(buffer.data(), kReqLen),
                             makeLocalWrite(buffer.data() + kReqLen, kReqLen)})
            .ok());
    EXPECT_EQ(fake_rdma->submit_calls.load(), 1);

    complete_first.store(true);
    fake_rdma->notifyLastBatch();

    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::milliseconds(1000);
    while (std::chrono::steady_clock::now() < deadline &&
           fake_rdma->submit_calls.load() < 2) {
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }
    EXPECT_EQ(fake_rdma->submit_calls.load(), 2);

    TransferStatus status{};
    ASSERT_TRUE(engine.getTransferStatus(batch, status).ok());
    EXPECT_EQ(status.s, TransferStatusEnum::COMPLETED);

    EXPECT_TRUE(engine.freeBatch(batch).ok());
    EXPECT_TRUE(
        engine.unregisterLocalMemory(buffer.data(), buffer.size()).ok());
}

TEST(RuntimeQueueDispatch, RuntimeQueueDrainsWithoutUserPolling) {
    auto cfg = makeRuntimeQueueConfig(1, 1UL << 20);
    cfg->set("runtime_queue/progress_fallback_interval_us", 1000UL);
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());

    auto fake_rdma = std::make_shared<FakeTransport>(
        RDMA, [](const Request& request, int poll_count) {
            if (poll_count == 1) {
                return TransferStatus{TransferStatusEnum::PENDING, 0};
            }
            return TransferStatus{TransferStatusEnum::COMPLETED,
                                  request.length};
        });
    installFakeRdma(engine, fake_rdma);

    constexpr size_t kReqLen = 4096;
    std::vector<uint8_t> buffer(kReqLen * 2, 0x88);
    ASSERT_TRUE(engine.registerLocalMemory(buffer.data(), buffer.size()).ok());

    BatchID batch = engine.allocateBatch(2);
    ASSERT_NE(batch, (BatchID)0);

    ASSERT_TRUE(
        engine
            .submitTransfer(batch,
                            {makeLocalWrite(buffer.data(), kReqLen),
                             makeLocalWrite(buffer.data() + kReqLen, kReqLen)})
            .ok());
    EXPECT_EQ(fake_rdma->submit_calls.load(), 1);

    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::milliseconds(1000);
    while (std::chrono::steady_clock::now() < deadline &&
           (fake_rdma->submit_calls.load() < 2 ||
            fake_rdma->status_calls.load() < 4)) {
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }
    EXPECT_EQ(fake_rdma->submit_calls.load(), 2);
    EXPECT_GE(fake_rdma->status_calls.load(), 4);

    TransferStatus status{};
    ASSERT_TRUE(engine.getTransferStatus(batch, status).ok());
    EXPECT_EQ(status.s, TransferStatusEnum::COMPLETED);

    EXPECT_TRUE(engine.freeBatch(batch).ok());
    EXPECT_TRUE(
        engine.unregisterLocalMemory(buffer.data(), buffer.size()).ok());
}

TEST(RuntimeQueueDispatch, EarlyFreeReclaimsAfterQueuedCompletion) {
    auto cfg = makeRuntimeQueueConfig(1, 1UL << 20);
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());

    auto fake_rdma = std::make_shared<FakeTransport>(
        RDMA, [](const Request& request, int poll_count) {
            if (poll_count == 1) {
                return TransferStatus{TransferStatusEnum::PENDING, 0};
            }
            return TransferStatus{TransferStatusEnum::COMPLETED,
                                  request.length};
        });
    installFakeRdma(engine, fake_rdma);

    constexpr size_t kReqLen = 4096;
    std::vector<uint8_t> buffer(kReqLen, 0x33);
    ASSERT_TRUE(engine.registerLocalMemory(buffer.data(), buffer.size()).ok());

    BatchID batch = engine.allocateBatch(1);
    ASSERT_NE(batch, (BatchID)0);
    ASSERT_TRUE(
        engine.submitTransfer(batch, {makeLocalWrite(buffer.data(), kReqLen)})
            .ok());

    ASSERT_TRUE(engine.freeBatch(batch).ok());

    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::milliseconds(1000);
    while (std::chrono::steady_clock::now() < deadline &&
           fake_rdma->status_calls.load() < 2) {
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }
    EXPECT_GE(fake_rdma->status_calls.load(), 2);

    TransferStatus status{};
    EXPECT_TRUE(engine.getTransferStatus(batch, 0, status).IsInvalidArgument());
    EXPECT_TRUE(
        engine.unregisterLocalMemory(buffer.data(), buffer.size()).ok());
}

TEST(RuntimeQueueDispatch, PollingDerivedTaskCompletesMergedOwner) {
    for (bool queue : {false, true}) {
        auto cfg = makeRuntimeQueueConfig(1, 1UL << 20, true);
        cfg->set("enable_runtime_queue", queue);
        cfg->set("enable_progress_worker", false);
        TransferEngineImpl engine(cfg);
        ASSERT_TRUE(engine.available());

        auto fake_rdma = std::make_shared<FakeTransport>(
            RDMA, [](const Request& request, int) {
                EXPECT_EQ(request.length, 32u);
                return TransferStatus{COMPLETED, request.length};
            });
        installFakeRdma(engine, fake_rdma);

        constexpr size_t kReqLen = 16;
        std::vector<uint8_t> buffer(kReqLen * 2, 0x44);
        ASSERT_TRUE(
            engine.registerLocalMemory(buffer.data(), buffer.size()).ok());

        BatchID batch = engine.allocateBatch(2);
        ASSERT_NE(batch, (BatchID)0);

        ASSERT_TRUE(
            engine
                .submitTransfer(
                    batch, {makeLocalWrite(buffer.data(), kReqLen),
                            makeLocalWrite(buffer.data() + kReqLen, kReqLen)})
                .ok());
        EXPECT_EQ(fake_rdma->submit_calls.load(), 1);

        TransferStatus derived{};
        ASSERT_TRUE(engine.getTransferStatus(batch, 1, derived).ok());
        EXPECT_EQ(derived.s, TransferStatusEnum::COMPLETED);
        EXPECT_EQ(derived.transferred_bytes, 16u);

        TransferStatus owner{};
        ASSERT_TRUE(engine.getTransferStatus(batch, 0, owner).ok());
        EXPECT_EQ(owner.s, TransferStatusEnum::COMPLETED);
        EXPECT_EQ(owner.transferred_bytes, 16u);
        for (int poll = 0; poll < 2; ++poll) {
            std::vector<TransferStatus> tasks;
            ASSERT_TRUE(engine.getTransferStatus(batch, tasks).ok());
            ASSERT_EQ(tasks.size(), 2u);
            for (const auto& status : tasks) {
                EXPECT_EQ(status.s, COMPLETED);
                EXPECT_EQ(status.transferred_bytes, 16u);
            }
            TransferStatus total{};
            ASSERT_TRUE(engine.getTransferStatus(batch, total).ok());
            EXPECT_EQ(total.s, COMPLETED);
            EXPECT_EQ(total.transferred_bytes, 32u);
        }

        EXPECT_TRUE(engine.freeBatch(batch).ok());
        EXPECT_TRUE(
            engine.unregisterLocalMemory(buffer.data(), buffer.size()).ok());
    }
}

TEST(RuntimeQueueDispatch, AppendedShuffledRequestsKeepPublicTaskIds) {
    for (bool merge : {false, true}) {
        SCOPED_TRACE(merge);
        auto cfg = makeRuntimeQueueConfig(8, 1UL << 20, merge);
        cfg->set("enable_runtime_queue", false);
        cfg->set("enable_progress_worker", false);
        cfg->set("enable_auto_failover_on_poll", false);
        TransferEngineImpl engine(cfg);
        ASSERT_TRUE(engine.available());
        std::vector<uint8_t> buffer(1024);
        auto fake = std::make_shared<FakeTransport>(
            RDMA, [&](const Request& request, int) -> TransferStatus {
                const auto offset =
                    static_cast<uint8_t*>(request.source) - buffer.data();
                if (offset >= 128 && offset < 256) return {FAILED, 0};
                return {COMPLETED, request.length};
            });
        installFakeRdma(engine, fake);
        ASSERT_TRUE(
            engine.registerLocalMemory(buffer.data(), buffer.size()).ok());

        auto batch = engine.allocateBatch(5);
        ASSERT_NE(batch, (BatchID)0);
        ASSERT_TRUE(
            engine
                .submitTransfer(batch, {makeLocalWrite(buffer.data() + 512, 8)})
                .ok());
        // Sorting produces two owners in address order, whereas the public
        // task ids retain submission order and start after the first submit.
        ASSERT_TRUE(
            engine
                .submitTransfer(batch, {makeLocalWrite(buffer.data() + 160, 16),
                                        makeLocalWrite(buffer.data(), 16),
                                        makeLocalWrite(buffer.data() + 128, 32),
                                        makeLocalWrite(buffer.data() + 16, 48)})
                .ok());
        const std::vector<TransferStatus> expected{{COMPLETED, 8},
                                                   {FAILED, 0},
                                                   {COMPLETED, 16},
                                                   {FAILED, 0},
                                                   {COMPLETED, 48}};
        for (size_t i = 0; i < expected.size(); ++i) {
            TransferStatus status{};
            ASSERT_TRUE(engine.getTransferStatus(batch, i, status).ok());
            EXPECT_EQ(status.s, expected[i].s) << "task " << i;
            EXPECT_EQ(status.transferred_bytes, expected[i].transferred_bytes)
                << "task " << i;
        }
        EXPECT_TRUE(engine.freeBatch(batch).ok());
        EXPECT_TRUE(
            engine.unregisterLocalMemory(buffer.data(), buffer.size()).ok());
    }
}

TEST(RuntimeQueueDispatch, BatchNotificationsFollowSubmitIntervals) {
    for (auto initial : {FAILED, PENDING}) {
        for (bool same_submit : {false, true}) {
            SCOPED_TRACE(testing::Message() << initial << "/" << same_submit);
            auto cfg = makeRuntimeQueueConfig(4, 1024, true);
            cfg->set("enable_runtime_queue", false);
            cfg->set("enable_progress_worker", false);
            cfg->set("enable_auto_failover_on_poll", false);
            TransferEngineImpl engine(cfg);
            std::vector<uint8_t> buffer(128);
            auto second_status = initial;
            auto fake = std::make_shared<FakeTransport>(
                RDMA, [&](const Request& request, int) -> TransferStatus {
                    if (request.source == buffer.data()) {
                        EXPECT_EQ(request.length, 32u);
                    }
                    auto status = request.source == buffer.data() + 64
                                      ? second_status
                                      : COMPLETED;
                    return {status, status == COMPLETED ? request.length : 0};
                });
            installFakeRdma(engine, fake);
            ASSERT_TRUE(
                engine.registerLocalMemory(buffer.data(), buffer.size()).ok());
            std::vector<Request> first{makeLocalWrite(buffer.data(), 16),
                                       makeLocalWrite(buffer.data() + 16, 16)};
            auto second = makeLocalWrite(buffer.data() + 64, 16);
            if (same_submit) first.push_back(second);
            auto batch = engine.allocateBatch(3);
            ASSERT_TRUE(
                engine.submitTransfer(batch, first, {"first", "ready"}).ok());
            if (!same_submit) {
                ASSERT_TRUE(
                    engine.submitTransfer(batch, {second}, {"second", "ready"})
                        .ok());
            }
            for (int phase = 0; phase < 2; ++phase) {
                size_t first_count = 0, second_count = 0;
                for (int poll = 0; poll < 3; ++poll) {
                    TransferStatus status{};
                    ASSERT_TRUE(engine.getTransferStatus(batch, status).ok());
                    EXPECT_EQ(status.s, second_status);
                    std::vector<Notification> received;
                    // No notification transport is installed; an empty poll
                    // reports unsupported, but self notifications are
                    // delivered.
                    (void)engine.receiveNotification(received);
                    for (const auto& item : received) {
                        if (item.name == "first")
                            ++first_count;
                        else if (item.name == "second")
                            ++second_count;
                        else
                            ADD_FAILURE() << item.name;
                    }
                }
                EXPECT_EQ(first_count, phase == 0
                                           ? !same_submit
                                           : same_submit && initial == PENDING);
                EXPECT_EQ(second_count,
                          phase == 1 && !same_submit && initial == PENDING);
                if (initial == PENDING) second_status = COMPLETED;
            }
            EXPECT_TRUE(engine.freeBatch(batch).ok());
            EXPECT_TRUE(
                engine.unregisterLocalMemory(buffer.data(), buffer.size())
                    .ok());
        }
    }
}

class RangeOnlyRecordingTransport : public FakeTransport {
   public:
    explicit RangeOnlyRecordingTransport(TransportType type,
                                         PollStatusFactory poll)
        : FakeTransport(type, std::move(poll)) {}
    static constexpr uint64_t kRange = uint64_t{1} << 34;
    std::vector<Request> posted;

    Status addMemoryBuffer(BufferDesc& desc,
                           const MemoryOptions& options) override {
        // Only the descriptor is large. The fake never accesses its payload.
        desc.length = kRange;
        return FakeTransport::addMemoryBuffer(desc, options);
    }
    Status submitTransferTasks(SubBatchRef batch,
                               const std::vector<Request>& requests) override {
        posted.insert(posted.end(), requests.begin(), requests.end());
        return FakeTransport::submitTransferTasks(batch, requests);
    }
};

TEST(RuntimeQueueDispatch, TcpCapsPreservePublicMappingAndOwnerBytes) {
    for (auto type : {TCP, RDMA, HP_TCP}) {
        for (auto hint : {UNSPEC, type}) {
            for (auto opcode : {Request::READ, Request::WRITE}) {
                SCOPED_TRACE(testing::Message()
                             << type << "/" << hint << "/" << opcode);
                const auto cap = tcpMaxTransferBytes(opcode);
                EXPECT_EQ(cap, opcode == Request::READ ? kTcpMaxReadBytes
                                                       : kTcpMaxWriteV2Bytes);
                auto cfg = makeRuntimeQueueConfig(3, 1024, true);
                cfg->set("enable_runtime_queue", false);
                cfg->set("enable_progress_worker", false);
                TransferEngineImpl engine(cfg);
                std::vector<uint8_t> buffer(64);
                const auto addr = reinterpret_cast<uintptr_t>(buffer.data());
                auto tail_status = PENDING;
                auto fake = std::make_shared<RangeOnlyRecordingTransport>(
                    type, [&](const Request& request, int) -> TransferStatus {
                        auto status = reinterpret_cast<uintptr_t>(
                                          request.source) == addr + cap
                                          ? tail_status
                                          : COMPLETED;
                        return {status,
                                status == COMPLETED ? request.length : 0};
                    });
                engine.swapTransportForTest(type, fake);
                ASSERT_TRUE(
                    engine.registerLocalMemory(buffer.data(), buffer.size())
                        .ok());
                std::vector<Request> requests;
                uint64_t offset = 0;
                for (size_t length : {cap - 1, size_t{1}, size_t{1}}) {
                    auto request = makeLocalWrite(buffer.data(), length);
                    request.source = reinterpret_cast<void*>(addr + offset);
                    request.target_offset = addr + offset;
                    request.opcode = opcode;
                    request.transport_hint = hint;
                    requests.push_back(request);
                    offset += length;
                }
                auto batch = engine.allocateBatch(3);
                ASSERT_TRUE(engine.submitTransfer(batch, requests).ok());
                ASSERT_EQ(fake->posted.size(), type == TCP ? 2u : 1u);
                EXPECT_EQ(fake->posted[0].length, type == TCP ? cap : cap + 1);
                EXPECT_EQ(fake->posted[0].source, buffer.data());
                EXPECT_EQ(fake->posted[0].target_offset, addr);
                if (type == TCP) {
                    EXPECT_EQ(fake->posted[1].length, 1u);
                    EXPECT_EQ(
                        reinterpret_cast<uintptr_t>(fake->posted[1].source),
                        addr + cap);
                    EXPECT_EQ(fake->posted[1].target_offset, addr + cap);
                }
                for (int poll = 0; poll < 3; ++poll) {
                    for (size_t task = 0; task < requests.size(); ++task) {
                        TransferStatus status{};
                        ASSERT_TRUE(
                            engine.getTransferStatus(batch, task, status).ok());
                        const bool pending =
                            type == TCP && poll == 0 && task == 2;
                        EXPECT_EQ(status.s, pending ? PENDING : COMPLETED);
                        EXPECT_EQ(status.transferred_bytes,
                                  pending ? 0 : requests[task].length);
                    }
                    TransferStatus status{};
                    ASSERT_TRUE(engine.getTransferStatus(batch, status).ok());
                    EXPECT_EQ(status.s,
                              type == TCP && poll == 0 ? PENDING : COMPLETED);
                    EXPECT_EQ(status.transferred_bytes,
                              type == TCP && poll == 0 ? cap : cap + 1);
                    tail_status = COMPLETED;
                }
                EXPECT_TRUE(engine.freeBatch(batch).ok());
                EXPECT_TRUE(
                    engine
                        .unregisterLocalMemory(
                            buffer.data(), RangeOnlyRecordingTransport::kRange)
                        .ok());
            }
        }
    }
}

}  // namespace
}  // namespace tent
}  // namespace mooncake
