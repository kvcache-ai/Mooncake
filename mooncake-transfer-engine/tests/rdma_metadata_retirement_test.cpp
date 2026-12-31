// Copyright 2026 KVCache.AI
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
#include <gtest/gtest.h>
#include <cstdlib>
#include <map>
#include <optional>
#include "transport/rdma_transport/worker_pool.h"
#include "config.h"
#include "rdma_test_peers.h"
#include "transfer_metadata_plugin.h"
#include "transport/rdma_transport/endpoint_store.h"
#include "transport/rdma_transport/rdma_endpoint.h"

namespace mooncake {
class RdmaEndPointTestPeer {
   public:
    static void outstanding(RdmaEndPoint& ep, ibv_qp* qp, int depth) {
        ep.qp_list_.push_back(qp);
        ep.wr_depth_list_ = new std::atomic<int>[1];
        ep.wr_depth_list_[0].store(depth);
        ep.has_connected_ = true;
    }
    static void waitReady(RdmaEndPoint& ep) {
        ep.status_.store(RdmaEndPoint::CONNECTED_WAIT_READY_ACK);
    }
    static void drain(RdmaEndPoint& ep) { ep.wr_depth_list_[0].store(0); }
};
class WorkerPoolTestPeer {
   public:
    static void stopAndPrepare(WorkerPool& pool) {
        pool.workers_running_.store(false);
        pool.cond_var_.notify_all();
        for (auto& thread : pool.worker_thread_)
            if (thread.joinable()) thread.join();
        pool.worker_slice_queue_.resize(1);
        std::vector<std::mutex>(1).swap(pool.worker_slice_queue_lock_);
        pool.collective_slice_queue_.resize(1);
        pool.pending_setups_.resize(1);
        pool.pending_redispatch_.resize(1);
    }
    static void post(WorkerPool& pool, Transport::Slice& slice) {
        pool.worker_slice_queue_[0][slice.peerNicPath()].push_back(&slice);
        pool.performPostSend(0);
    }
    static void post(WorkerPool& pool,
                     const std::vector<Transport::Slice*>& slices) {
        for (auto* slice : slices)
            pool.worker_slice_queue_[0][slice->peerNicPath()].push_back(slice);
        pool.performPostSend(0);
    }
#ifdef MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL
    static ClassicRdmaCongestionControl& congestion(WorkerPool& pool) {
        return pool.adaptive_congestion_control_;
    }
#endif
};
namespace {
int destroyed_qps = 0;
int flushed_qps = 0;
#ifdef MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL
class ScopedEnvironment {
   public:
    ScopedEnvironment(const char* name, const char* value) : name_(name) {
        if (const char* old = std::getenv(name)) old_ = old;
        setenv(name, value, 1);
    }
    ~ScopedEnvironment() {
        if (old_)
            setenv(name_, old_->c_str(), 1);
        else
            unsetenv(name_);
    }

   private:
    const char* name_;
    std::optional<std::string> old_;
};
#endif
class MemoryMetadata : public MetadataStoragePlugin {
   public:
    std::map<std::string, Json::Value> entries;
    bool unavailable = false;
    std::function<void()> on_missing;
    bool get(const std::string& key, Json::Value& value) override {
        return getWithStatus(key, value) == GetResult::kFound;
    }
    GetResult getWithStatus(const std::string& key,
                            Json::Value& value) override {
        if (unavailable) return GetResult::kUnavailable;
        auto it = entries.find(key);
        if (it == entries.end()) {
            if (on_missing) {
                auto callback = on_missing;
                callback();
            }
            return GetResult::kNotFound;
        }
        value = it->second;
        return GetResult::kFound;
    }
    bool set(const std::string& key, const Json::Value& value) override {
        entries[key] = value;
        return true;
    }
    bool remove(const std::string& key) override {
        entries.erase(key);
        return true;
    }
};
class TestMetadata : public TransferMetadata {
   public:
    explicit TestMetadata(std::shared_ptr<MetadataStoragePlugin> plugin)
        : TransferMetadata(std::move(plugin)) {}
};
TransferMetadata::SegmentDesc descriptor(const std::string& name,
                                         const std::string& server) {
    TransferMetadata::SegmentDesc desc{};
    desc.name = name;
    desc.protocol = "rdma";
    desc.rdma_server_name = server;
    TransferMetadata::DeviceDesc dev{};
    dev.name = "nic";
    dev.gid = "00000000000000000000ffff7f000001";
    desc.devices.push_back(dev);

    return desc;
}
class MetadataRetirementTest : public ::testing::Test {
   protected:
    std::shared_ptr<MemoryMetadata> backend =
        std::make_shared<MemoryMetadata>();
    std::shared_ptr<TestMetadata> metadata;
    std::unique_ptr<RdmaTransport> transport;
    std::unique_ptr<RdmaContext> context;
    std::shared_ptr<SIEVEEndpointStore> store;
    uint64_t old_interval;
    bool old_metacache;
    void SetUp() override {
        old_interval = globalConfig().te_metadata_refresh_interval_seconds;
        old_metacache = globalConfig().metacache;
        globalConfig().te_metadata_refresh_interval_seconds = 0;
        globalConfig().metacache = true;
        metadata = std::make_shared<TestMetadata>(backend);
        transport = std::make_unique<RdmaTransport>();
        RdmaTransportTestPeer::bindMetadata(*transport, metadata, "local");
        context = std::make_unique<RdmaContext>(*transport, "unused");
        store = std::make_shared<SIEVEEndpointStore>(32);
        RdmaContextTestPeer::bindEndpointStore(*context, store);
        RdmaContextTestPeer::setTransferWorkerCount(*context, 1);
        RdmaContextTestPeer::seedLifecycleLocks(*context);
    }
    void TearDown() override {
        context.reset();
        transport.reset();
        metadata.reset();
        globalConfig().te_metadata_refresh_interval_seconds = old_interval;
        globalConfig().metacache = old_metacache;
    }
    std::shared_ptr<RdmaEndPoint> seed(const std::string& name = "peer") {
        EXPECT_EQ(metadata->updateSegmentDesc(name, descriptor(name, "old")),
                  0);
        EXPECT_TRUE(metadata->getSegmentDescByName(name));
        auto ep = std::make_shared<RdmaEndPoint>(*context);
        ep->setPeerNicPath("old@nic");
        store->testOnlyInsertEndpoint("old@nic", ep);
        context->reclaimEndpoints();
        return ep;
    }
};
TEST_F(MetadataRetirementTest, ChangedNicRetiresIdleEndpointBelowCap) {
    auto ep = seed();
    ASSERT_EQ(metadata->updateSegmentDesc("peer", descriptor("peer", "new")),
              0);
    ASSERT_EQ(metadata->refreshCachedSegment("peer"), 0);
    context->reclaimEndpoints();
    EXPECT_EQ(store->getEndpoint("old@nic"), nullptr);
    EXPECT_TRUE(ep->retired());
    EXPECT_EQ(store->waitingListSize(), 0u);
}
TEST_F(MetadataRetirementTest, AuthoritativeAbsenceRetiresIdleEndpoint) {
    auto ep = seed();
    backend->entries.clear();
    metadata->syncSegmentCache("");
    metadata->syncSegmentCache("");
    context->reclaimEndpoints();
    EXPECT_EQ(store->getEndpoint("old@nic"), nullptr);
    EXPECT_TRUE(ep->retired());
}
TEST_F(MetadataRetirementTest, TransientUnavailableDoesNotRetire) {
    auto ep = seed();
    backend->unavailable = true;
    metadata->syncSegmentCache("");
    metadata->syncSegmentCache("");
    context->reclaimEndpoints();
    EXPECT_EQ(store->getEndpoint("old@nic"), ep);
    EXPECT_FALSE(ep->retired());
}
TEST_F(MetadataRetirementTest, SharedNicIdentityDoesNotRetire) {
    auto ep = seed();
    ASSERT_EQ(
        metadata->updateSegmentDesc("shared", descriptor("shared", "old")), 0);
    ASSERT_TRUE(metadata->getSegmentDescByName("shared"));
    ASSERT_EQ(metadata->updateSegmentDesc("peer", descriptor("peer", "new")),
              0);
    ASSERT_EQ(metadata->refreshCachedSegment("peer"), 0);
    context->reclaimEndpoints();
    EXPECT_EQ(store->getEndpoint("old@nic"), ep);
    EXPECT_FALSE(ep->retired());
}
TEST_F(MetadataRetirementTest, DelayedAbsenceDoesNotRemoveAcceptedReplacement) {
    auto ep = seed();
    backend->entries.clear();
    metadata->syncSegmentCache("");
    backend->on_missing = [&] {
        backend->on_missing = nullptr;
        EXPECT_EQ(
            metadata->updateSegmentDesc("peer", descriptor("peer", "new")), 0);
        EXPECT_TRUE(metadata->getSegmentDescByName("peer", true));
    };
    metadata->syncSegmentCache("");
    EXPECT_NE(metadata->getCachedSegmentID("peer"),
              static_cast<TransferMetadata::SegmentID>(-1));
}
class CountingStore : public SIEVEEndpointStore {
   public:
    CountingStore() : SIEVEEndpointStore(32) {}
    int insertions = 0;
    std::function<void()> before_insert;
    std::shared_ptr<RdmaEndPoint> insertEndpoint(const std::string& path,
                                                 RdmaContext* ctx,
                                                 ibv_cq*) override {
        ++insertions;
        if (!before_insert) return nullptr;
        auto callback = before_insert;
        before_insert = nullptr;
        callback();
        auto ep = std::make_shared<RdmaEndPoint>(*ctx);
        ep->setPeerNicPath(path);
        RdmaEndPointTestPeer::waitReady(*ep);
        testOnlyInsertEndpoint(path, ep);
        return ep;
    }
};
TEST_F(MetadataRetirementTest,
       QueuedOldDescriptorCannotRecreateAfterFullReclaim) {
    auto ep = seed();
    auto target = metadata->getCachedSegmentID("peer");
    ASSERT_EQ(metadata->updateSegmentDesc("peer", descriptor("peer", "new")),
              0);
    ASSERT_EQ(metadata->refreshCachedSegment("peer"), 0);
    context->reclaimEndpoints();
    auto counting = std::make_shared<CountingStore>();
    RdmaContextTestPeer::bindEndpointStore(*context, counting);
    RdmaContextTestPeer::setTransferWorkerCount(*context, 0);
    WorkerPool pool(*context);
    WorkerPoolTestPeer::stopAndPrepare(pool);
    RdmaContextTestPeer::setTransferWorkerCount(*context, 1);
    ibv_cq cq{};
    RdmaContextTestPeer::seedCompletionQueue(*context, &cq);
    Transport::TransferTask task{};
    Transport::Slice slice{};
    slice.task = &task;
    slice.target_id = target;
    slice.peer_nic_path = "old@nic";
    slice.status = Transport::Slice::PENDING;
    slice.rdma.max_retry_cnt = 0;
    WorkerPoolTestPeer::post(pool, slice);
    EXPECT_EQ(counting->insertions, 0);
    EXPECT_EQ(slice.status, Transport::Slice::FAILED);
}
TEST_F(MetadataRetirementTest,
       OutboundAdmissionStaysKnownIfMetadataDisappearsDuringInsert) {
    auto ep = seed();
    auto target = metadata->getCachedSegmentID("peer");
    auto counting = std::make_shared<CountingStore>();
    counting->before_insert = [&] {
        backend->entries.clear();
        metadata->syncSegmentCache("");
        metadata->syncSegmentCache("");
    };
    RdmaContextTestPeer::bindEndpointStore(*context, counting);
    RdmaContextTestPeer::setTransferWorkerCount(*context, 0);
    WorkerPool pool(*context);
    WorkerPoolTestPeer::stopAndPrepare(pool);
    RdmaContextTestPeer::setTransferWorkerCount(*context, 1);
    ibv_cq cq{};
    RdmaContextTestPeer::seedCompletionQueue(*context, &cq);
    Transport::TransferTask task{};
    Transport::Slice slice{};
    slice.task = &task;
    slice.target_id = target;
    slice.peer_nic_path = "old@nic";
    slice.status = Transport::Slice::PENDING;
    WorkerPoolTestPeer::post(pool, slice);
    auto admitted = counting->getEndpoint("old@nic");
    ASSERT_TRUE(admitted);
    context->reclaimEndpoints();
    EXPECT_TRUE(admitted->retired());
    EXPECT_EQ(counting->getEndpoint("old@nic"), nullptr);
}
TEST_F(MetadataRetirementTest, MixedTargetsInPathQueueRejectOnlyStaleTarget) {
    auto ep = seed();
    const auto current = metadata->getCachedSegmentID("peer");
    ASSERT_EQ(metadata->updateSegmentDesc("moved", descriptor("moved", "new")),
              0);
    ASSERT_TRUE(metadata->getSegmentDescByName("moved"));
    const auto stale = metadata->getCachedSegmentID("moved");
    RdmaContextTestPeer::setTransferWorkerCount(*context, 0);
    WorkerPool pool(*context);
    WorkerPoolTestPeer::stopAndPrepare(pool);
    RdmaContextTestPeer::setTransferWorkerCount(*context, 1);
    ibv_cq cq{};
    RdmaContextTestPeer::seedCompletionQueue(*context, &cq);
    Transport::TransferTask task{};
    Transport::Slice first{}, rejected{}, second{};
    for (auto* slice : {&first, &rejected, &second}) {
        slice->task = &task;
        slice->peer_nic_path = "old@nic";
        slice->status = Transport::Slice::PENDING;
        slice->rdma.max_retry_cnt = 0;
    }
    first.target_id = second.target_id = current;
    rejected.target_id = stale;
    RdmaEndPointTestPeer::waitReady(*ep);
    WorkerPoolTestPeer::post(pool, {&first, &rejected, &second});
    EXPECT_EQ(first.status, Transport::Slice::PENDING);
    EXPECT_EQ(rejected.status, Transport::Slice::FAILED);
    EXPECT_EQ(second.status, Transport::Slice::PENDING);
}
TEST_F(MetadataRetirementTest,
       MetadataRemovalBetweenPathQueuesRejectsLaterAdmission) {
    auto desc = descriptor("peer", "queue-owner");
    auto other_device = desc.devices.front();
    other_device.name = "other";
    desc.devices.push_back(other_device);
    ASSERT_EQ(metadata->updateSegmentDesc("peer", desc), 0);
    ASSERT_TRUE(metadata->getSegmentDescByName("peer"));
    const auto target = metadata->getCachedSegmentID("peer");

    class RemovingStore : public SIEVEEndpointStore {
       public:
        RemovingStore() : SIEVEEndpointStore(32) {}
        std::function<void()> remove_metadata;
        int insertions = 0;
        std::shared_ptr<RdmaEndPoint> insertEndpoint(const std::string&,
                                                     RdmaContext*,
                                                     ibv_cq*) override {
            ++insertions;
            if (insertions == 1) remove_metadata();
            // Deliberately fail creation so this test never needs a handshake
            // or QP. The first path was admitted before metadata removal.
            return nullptr;
        }
    };
    auto removing = std::make_shared<RemovingStore>();
    removing->remove_metadata = [&] {
        backend->entries.clear();
        ASSERT_EQ(metadata->syncSegmentCache(""), 0);
        ASSERT_EQ(metadata->syncSegmentCache(""), 0);
        ASSERT_FALSE(metadata->getCachedSegmentDescByID(target));
    };
    RdmaContextTestPeer::bindEndpointStore(*context, removing);
    RdmaContextTestPeer::setTransferWorkerCount(*context, 0);
    WorkerPool pool(*context);
    WorkerPoolTestPeer::stopAndPrepare(pool);
    RdmaContextTestPeer::setTransferWorkerCount(*context, 1);
    ibv_cq cq{};
    RdmaContextTestPeer::seedCompletionQueue(*context, &cq);
    Transport::TransferTask task{};
    Transport::Slice first{}, second{};
    first.peer_nic_path = "queue-owner@nic";
    second.peer_nic_path = "queue-owner@other";
    for (auto* slice : {&first, &second}) {
        slice->task = &task;
        slice->target_id = target;
        slice->status = Transport::Slice::PENDING;
        slice->rdma.max_retry_cnt = 0;
    }

    // Whichever unordered queue runs first removes metadata. The other must
    // fetch the current descriptor, not reuse the first queue's snapshot.
    WorkerPoolTestPeer::post(pool, {&first, &second});
    EXPECT_EQ(removing->insertions, 1);
    EXPECT_EQ(first.status, Transport::Slice::FAILED);
    EXPECT_EQ(second.status, Transport::Slice::FAILED);
}
#ifdef MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL
TEST_F(MetadataRetirementTest, PeriodicRetirementFencesDrainedRouteFeedback) {
    ScopedEnvironment mode("MC_ADAPTIVE_CONGESTION_CONTROL_MODE", "enforce");
    auto ep = seed();
    RdmaContextTestPeer::setTransferWorkerCount(*context, 0);
    WorkerPool pool(*context);
    WorkerPoolTestPeer::stopAndPrepare(pool);
    RdmaContextTestPeer::setTransferWorkerCount(*context, 1);
    auto& congestion = WorkerPoolTestPeer::congestion(pool);
    ASSERT_TRUE(congestion.enabled());
    Transport::TransferTask task{};
    task.slice_count = 1;
    Transport::Slice slice{};
    slice.task = &task;
    slice.length = 64;
    std::vector<Transport::Slice*> queued{&slice};
    congestion.prepare(queued, "old@nic");
    congestion.bindEndpoint(&slice, ep.get());
    ASSERT_EQ(congestion.gate(queued), 1u);
    ASSERT_EQ(metadata->updateSegmentDesc("peer", descriptor("peer", "new")),
              0);
    ASSERT_EQ(metadata->refreshCachedSegment("peer"), 0);

    context->reclaimEndpoints(&pool);
    congestion.complete(&slice, IBV_WC_RETRY_EXC_ERR);

    EXPECT_TRUE(ep->retired());
    EXPECT_FALSE(slice.rdma_congestion_control_permit.active());
    EXPECT_FALSE(slice.rdma_congestion_control_observed_blocked.load());
}
TEST_F(MetadataRetirementTest, LiveEndpointStillReportsRouteFeedback) {
    ScopedEnvironment mode("MC_ADAPTIVE_CONGESTION_CONTROL_MODE", "enforce");
    auto ep = seed();
    RdmaContextTestPeer::setTransferWorkerCount(*context, 0);
    WorkerPool pool(*context);
    WorkerPoolTestPeer::stopAndPrepare(pool);
    auto& congestion = WorkerPoolTestPeer::congestion(pool);
    ASSERT_TRUE(congestion.enabled());
    Transport::TransferTask task{};
    task.slice_count = 1;
    Transport::Slice slice{};
    slice.task = &task;
    slice.length = 64;
    std::vector<Transport::Slice*> queued{&slice};
    congestion.prepare(queued, "old@nic");
    congestion.bindEndpoint(&slice, ep.get());
    ASSERT_EQ(congestion.gate(queued), 1u);

    context->reclaimEndpoints(&pool);
    congestion.complete(&slice, IBV_WC_RETRY_EXC_ERR);

    EXPECT_FALSE(ep->retired());
    EXPECT_FALSE(slice.rdma_congestion_control_permit.active());
    EXPECT_TRUE(slice.rdma_congestion_control_observed_blocked.load());
}
#endif
TEST_F(MetadataRetirementTest, UnchangedDescriptorDoesNotRetire) {
    auto ep = seed();
    ASSERT_EQ(metadata->refreshCachedSegment("peer"), 0);
    context->reclaimEndpoints();
    EXPECT_EQ(store->getEndpoint("old@nic"), ep);
    EXPECT_FALSE(ep->retired());
}
TEST_F(MetadataRetirementTest, BufferOnlyUpdateKeepsEndpoint) {
    auto ep = seed();
    auto updated = descriptor("peer", "old");
    TransferMetadata::BufferDesc buffer{};
    buffer.name = "cpu:0";
    buffer.addr = 4096;
    buffer.length = 1024;
    buffer.lkey.push_back(1);
    buffer.rkey.push_back(2);
    updated.buffers.push_back(buffer);
    ASSERT_EQ(metadata->updateSegmentDesc("peer", updated), 0);
    ASSERT_EQ(metadata->refreshCachedSegment("peer"), 0);
    context->reclaimEndpoints();
    EXPECT_EQ(store->getEndpoint("old@nic"), ep);
    EXPECT_FALSE(ep->retired());
}
TEST_F(MetadataRetirementTest, FifoAlsoRetiresIdleEndpointBelowCap) {
    auto ep = seed();
    auto fifo = std::make_shared<FIFOEndpointStore>(32);
    fifo->testOnlyInsertEndpoint("old@nic", ep);
    RdmaContextTestPeer::bindEndpointStore(*context, fifo);
    ASSERT_EQ(metadata->updateSegmentDesc("peer", descriptor("peer", "new")),
              0);
    ASSERT_EQ(metadata->refreshCachedSegment("peer"), 0);
    context->reclaimEndpoints();
    EXPECT_EQ(fifo->getEndpoint("old@nic"), nullptr);
    EXPECT_TRUE(ep->retired());
}
TEST_F(MetadataRetirementTest, UnknownInboundPeerIsNotRetired) {
    auto ep = std::make_shared<RdmaEndPoint>(*context);
    ep->setPeerNicPath("unknown@nic");
    store->testOnlyInsertEndpoint("unknown@nic", ep);
    context->reclaimEndpoints();
    EXPECT_EQ(store->getEndpoint("unknown@nic"), ep);
}
TEST_F(MetadataRetirementTest, BulkRetirementPreservesLiveAndUnknownPeers) {
    auto check_store = [&](auto selected, const std::string& server) {
        RdmaContextTestPeer::bindEndpointStore(*context, selected);
        auto desc = descriptor(server, server);
        desc.devices.clear();
        for (size_t i = 0; i < 64; ++i) {
            auto device = descriptor(server, server).devices.front();
            device.name = "nic" + std::to_string(i);
            desc.devices.push_back(device);
        }
        ASSERT_EQ(metadata->updateSegmentDesc(server, desc), 0);
        ASSERT_TRUE(metadata->getSegmentDescByName(server));
        std::vector<std::shared_ptr<RdmaEndPoint>> endpoints;
        for (size_t i = 0; i < desc.devices.size(); ++i) {
            auto ep = std::make_shared<RdmaEndPoint>(*context);
            const auto path = server + "@" + desc.devices[i].name;
            ep->setPeerNicPath(path);
            selected->testOnlyInsertEndpoint(path, ep);
            endpoints.push_back(std::move(ep));
        }
        auto unknown = std::make_shared<RdmaEndPoint>(*context);
        unknown->setPeerNicPath(server + "-unknown@nic");
        selected->testOnlyInsertEndpoint(unknown->peerNicPath(), unknown);
        context->reclaimEndpoints();
        auto shared = desc;
        shared.name = server + "-shared";
        shared.devices.resize(1);
        ASSERT_EQ(metadata->updateSegmentDesc(shared.name, shared), 0);
        ASSERT_TRUE(metadata->getSegmentDescByName(shared.name));
        ASSERT_EQ(metadata->updateSegmentDesc(
                      server, descriptor(server, server + "-new")),
                  0);
        ASSERT_EQ(metadata->refreshCachedSegment(server), 0);

        context->reclaimEndpoints();

        EXPECT_EQ(selected->getSize(), 2u);
        EXPECT_EQ(selected->getEndpoint(server + "@nic0"), endpoints.front());
        EXPECT_FALSE(endpoints.front()->retired());
        EXPECT_EQ(selected->getEndpoint(unknown->peerNicPath()), unknown);
        EXPECT_FALSE(unknown->retired());
        for (size_t i = 1; i < endpoints.size(); ++i) {
            EXPECT_EQ(selected->getEndpoint(endpoints[i]->peerNicPath()),
                      nullptr);
            EXPECT_TRUE(endpoints[i]->retired());
        }
        EXPECT_EQ(selected->waitingListSize(), 0u);
    };
    check_store(std::make_shared<FIFOEndpointStore>(128), "fifo");
    check_store(std::make_shared<SIEVEEndpointStore>(128), "sieve");
}
TEST_F(MetadataRetirementTest, PostedWorkMustDrainBeforeDestroy) {
    auto ep = seed();
    ibv_qp qp{};
    destroyed_qps = flushed_qps = 0;
    RdmaEndPointTestPeer::outstanding(*ep, &qp, 1);
    backend->entries.clear();
    metadata->syncSegmentCache("");
    metadata->syncSegmentCache("");
    context->reclaimEndpoints();
    EXPECT_EQ(store->getEndpoint("old@nic"), nullptr);
    EXPECT_EQ(store->waitingListSize(), 1u);
    EXPECT_EQ(flushed_qps, 1);
    EXPECT_EQ(destroyed_qps, 0);
    context->reclaimEndpoints();
    EXPECT_EQ(destroyed_qps, 0);
    RdmaEndPointTestPeer::drain(*ep);
    context->reclaimEndpoints();
    EXPECT_EQ(store->waitingListSize(), 0u);
    EXPECT_EQ(destroyed_qps, 1);
}
TEST_F(MetadataRetirementTest, StaleSnapshotCannotDeleteReplacementEndpoint) {
    auto old = seed();
    class InterleavedStore : public SIEVEEndpointStore {
       public:
        InterleavedStore() : SIEVEEndpointStore(32) {}
        std::function<void()> after_snapshot;
        std::vector<std::pair<std::string, std::shared_ptr<RdmaEndPoint>>>
        activeEndpoints() override {
            auto result = SIEVEEndpointStore::activeEndpoints();
            if (after_snapshot) {
                auto cb = after_snapshot;
                cb();
            }
            return result;
        }
    };
    auto interleaved = std::make_shared<InterleavedStore>();
    interleaved->testOnlyInsertEndpoint("old@nic", old);
    RdmaContextTestPeer::bindEndpointStore(*context, interleaved);
    auto replacement = std::make_shared<RdmaEndPoint>(*context);
    replacement->setPeerNicPath("old@nic");
    backend->entries.clear();
    metadata->syncSegmentCache("");
    metadata->syncSegmentCache("");
    interleaved->after_snapshot = [&] {
        interleaved->after_snapshot = nullptr;
        EXPECT_EQ(interleaved->deleteEndpointByPtr(old.get()), 0);
        interleaved->testOnlyInsertEndpoint("old@nic", replacement);
    };
    context->reclaimEndpoints();
    EXPECT_EQ(interleaved->getEndpoint("old@nic"), replacement);
    EXPECT_FALSE(replacement->retired());
}
}  // namespace
}  // namespace mooncake

extern "C" int ibv_destroy_qp(ibv_qp*) {
    ++mooncake::destroyed_qps;
    return 0;
}
extern "C" int ibv_modify_qp(ibv_qp*, ibv_qp_attr*, int) {
    ++mooncake::flushed_qps;
    return 0;
}

extern "C" int ibv_destroy_cq(ibv_cq*) { return 0; }
