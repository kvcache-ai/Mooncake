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

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <cerrno>
#include <dlfcn.h>
#include <gtest/gtest.h>
#include <infiniband/verbs.h>
#include <sys/eventfd.h>
#include <sys/wait.h>
#include <unistd.h>

#ifdef USE_CUDA
#include "cuda_driver.h"
#include <cuda_runtime.h>
#endif

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstring>
#include <functional>
#include <future>
#include <limits>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <tuple>
#include <unordered_set>
#include <vector>

#include "tent/common/config.h"
#include "tent/common/config_lifecycle.h"
#include "tent/common/types.h"
#include "tent/common/utils/string_builder.h"
#include "tent/transfer_engine.h"
#include "tent/runtime/platform.h"
#include "tent/runtime/topology.h"
#include "tent/transport/rdma/buffers.h"
#include "tent/transport/rdma/context.h"
#include "tent/transport/rdma/endpoint.h"
#include "tent/transport/rdma/endpoint_store.h"
#include "tent/transport/rdma/ibv_loader.h"
#include "tent/transport/rdma/gdr_reachability.h"
#include "tent/transport/rdma/idle_yield.h"
#include "tent/transport/rdma/params.h"
#include "tent/transport/rdma/quota.h"
#include "tent/transport/rdma/rdma_transport.h"
#include "tent/transport/rdma/rail_monitor.h"
#include "tent/transport/rdma/slice.h"
#include "tent/transport/rdma/workers.h"
#include "../src/platform/xpu/xpu_dmabuf_utils.h"

namespace mooncake {
namespace tent {

extern thread_local int tl_wid;
constexpr size_t kMetadataLifetimeBlockSize = 4096;
constexpr int kGdrFailureThreshold = 2;

// Friend accessor for driving initializeContexts() without a full install().
class RdmaTransportTestPeer {
   public:
    static Status parseSettings(RdmaTransport& transport,
                                ConfigResolver& resolver) {
        const auto bundle = buildTentConfigBundle(*transport.conf_);
        return transport.convertConfToRdmaParams(bundle, resolver);
    }

    static void recordSettings(RdmaTransport& transport,
                               ConfigResolver& resolver) {
        transport.workers_ = makeWorkers(transport);
        transport.recordSettings(resolver);
        transport.workers_.reset();
    }

    static void observeDeviceSettings(RdmaTransport& transport,
                                      ConfigResolver& resolver) {
        transport.observeDeviceSettings(resolver);
    }

    static void setDestDeviceAffinity(Workers& workers, bool enabled) {
        workers.dest_device_affinity_ = enabled;
    }

    // The transport config is private; rail settings reach a RailMonitor only
    // through load(conf), so tests must edit it before the first path.
    static void setTransportConf(RdmaTransport& transport, const char* key,
                                 int value) {
        transport.conf_->set(key, value);
    }

    static Status generatePostPath(Workers& workers, RdmaSlice* slice) {
        const int previous = tl_wid;
        tl_wid = 0;
        auto status = workers.generatePostPath(slice);
        tl_wid = previous;
        return status;
    }

    // Lane 0's route memo, opened and closed the way asyncPostSend does
    // around a posting round of more than one slice.
    static void beginRouteRound(Workers& workers) {
        workers.worker_context_[0].route_memo.active = true;
    }
    static void endRouteRound(Workers& workers) {
        auto& memo = workers.worker_context_[0].route_memo;
        memo.active = false;
        if (memo.valid) memo.clear();
    }
    static bool routeMemoValid(Workers& workers) {
        return workers.worker_context_[0].route_memo.valid;
    }

    // The worker's form: reports `pending` instead of waiting on the peer.
    static Status generatePostPathNoWait(Workers& workers, RdmaSlice* slice,
                                         bool& pending) {
        const int previous = tl_wid;
        tl_wid = 0;
        auto status = workers.generatePostPath(slice, &pending);
        tl_wid = previous;
        return status;
    }

    static std::shared_ptr<RdmaEndPoint> getEndpointNoWait(Workers& workers,
                                                           SegmentID target_id,
                                                           bool& pending,
                                                           uint64_t& retry_at) {
        Workers::PostPath path{.local_device_id = 0,
                               .remote_segment_id = target_id,
                               .remote_device_id = 0};
        return workers.getEndpoint(path, pending, 0, retry_at);
    }

    // scheduleConnect() for a key whose last setup is still running or
    // failed at `failed_at`. Only those cases: they never queue a setup.
    static bool scheduleConnectAfter(Workers& workers, const std::string& key,
                                     bool inflight, uint64_t failed_at,
                                     uint64_t& retry_at) {
        {
            std::lock_guard<std::mutex> lock(workers.connect_mu_);
            workers.connect_states_[key] = {inflight, failed_at};
        }
        const bool pending =
            workers.scheduleConnect(key, nullptr, "", "", "", retry_at);
        std::lock_guard<std::mutex> lock(workers.connect_mu_);
        workers.connect_states_.erase(key);
        return pending;
    }

    static uint64_t connectFailureHoldNs() {
        return Workers::kConnectFailureHoldNs;
    }

    static void bindTopology(RdmaTransport& transport,
                             std::shared_ptr<Topology> topology) {
        transport.local_topology_ = topology;
        transport.local_buffer_manager_.setTopology(topology);
        transport.params_ = std::make_shared<RdmaParams>();
        transport.conf_ = std::make_shared<Config>();
        // Exercise smart-mode accounting and EWMA updates explicitly.
        transport.params_->workers.enable_smart_scheduling = true;
    }

    static void bindMetadata(RdmaTransport& transport,
                             std::shared_ptr<ControlService> metadata) {
        transport.metadata_ = std::move(metadata);
    }

    static void bindContexts(RdmaTransport& transport,
                             RdmaContextSet contexts) {
        transport.context_set_ = std::move(contexts);
    }

    static void setNotifyWakeupFd(RdmaTransport& transport, int fd) {
        transport.notify_wakeup_fd_ = fd;
    }

    static bool waitKeepsSleepingOnEvents(RdmaTransport& transport) {
        transport.notify_sleep_on_events_ = true;
        transport.waitForNotifyCompletions();
        return transport.notify_sleep_on_events_;
    }

    static bool waitForNotifyCompletions(RdmaTransport& transport) {
        return transport.waitForNotifyCompletions();
    }

    static bool canSleepOnNotifyEvents(RdmaTransport& transport) {
        return transport.canSleepOnNotifyEvents();
    }

    // Defaults to a monitor tick: that is what the orphan tests stand in for.
    static void reapOrphanSlices(RdmaTransport& transport,
                                 bool on_tick = true) {
        transport.reapOrphanSlices(on_tick);
    }

    static size_t orphanSliceCount(RdmaTransport& transport) {
        std::lock_guard<std::mutex> guard(transport.orphan_slice_mutex_);
        return transport.orphan_slices_.size();
    }
    static size_t orphanWarnings(RdmaTransport& transport) {
        std::lock_guard<std::mutex> guard(transport.orphan_slice_mutex_);
        return transport.orphan_warnings_;
    }
    static void setOrphanWarnAfterPasses(RdmaTransport& transport,
                                         uint32_t passes) {
        transport.orphan_warn_after_passes_ = passes;
    }

    // Runs the monitorThread() 1 Hz reclaim tick without starting any worker
    // threads.
    static void reclaimEndpoints(RdmaTransport& transport) {
        Workers workers(&transport);
        workers.reclaimEndpoints();
    }

    static size_t initializeContexts(RdmaTransport& transport) {
        return transport.initializeContexts();
    }

    // Constructs Workers (which seeds the DeviceSelector from context_set_)
    // without starting any threads.
    static std::unique_ptr<Workers> makeWorkers(RdmaTransport& transport) {
        return std::make_unique<Workers>(&transport);
    }

    // Drives the decision half of handleContextEvents with a synthesized
    // event, bypassing ibv_get_async_event/ibv_ack_async_event.
    static void applyContextEvent(Workers& workers, int dev_id,
                                  RdmaContext& context,
                                  const ibv_async_event& event) {
        workers.applyContextEvent(dev_id, context, event);
    }

    // Runs the monitorThread() 1 Hz safety net for contexts whose
    // IBV_EVENT_PORT_ACTIVE never arrived, without starting any threads.
    static void resumePausedContexts(Workers& workers) {
        workers.resumePausedContexts();
    }

    static const RdmaContextSet& contextSet(const RdmaTransport& transport) {
        return transport.context_set_;
    }

    static void setNumWorkers(RdmaTransport& transport, int num_workers) {
        transport.params_->workers.num_workers = num_workers;
    }

    static std::shared_ptr<RdmaParams>& params(RdmaTransport& transport) {
        return transport.params_;
    }

    static Workers& prepareAllocation(RdmaTransport& transport,
                                      const std::string& rails) {
        transport.params_->workers.num_workers = 1;
        transport.params_->workers.block_size = 4096;
        transport.workers_ = std::make_unique<Workers>(&transport);
        auto& workers = *transport.workers_;
        workers.rail_topo_json_ = rails;
        makeWorkerContexts(workers, 1, /*accept_submits=*/true);
        workers.getDeviceSelector()->setSmartSelection(false);
        return workers;
    }

    static void setRailTopology(Workers& workers, const std::string& rails) {
        workers.rail_topo_json_ = rails;
    }

    static Workers& prepareMetadataLifetime(RdmaTransport& transport) {
        transport.params_->workers.num_workers = 1;
        transport.params_->workers.block_size = kMetadataLifetimeBlockSize;
        transport.conf_->set("transports/rdma/gdr_error_threshold",
                             kGdrFailureThreshold);
        transport.workers_ = std::make_unique<Workers>(&transport);
        auto& workers = *transport.workers_;
        makeWorkerContexts(workers, 1, /*accept_submits=*/true);
        workers.getDeviceSelector()->setSmartSelection(false);
        return workers;
    }

    static Status selectInitial(Workers& workers, RdmaSlice& slice) {
        Workers::RouteHint source, target;
        CHECK_STATUS(workers.getRouteHint(source, LOCAL_SEGMENT_ID,
                                          (uint64_t)slice.source_addr,
                                          slice.length));
        CHECK_STATUS(workers.getRouteHint(target, slice.task->request.target_id,
                                          slice.target_addr, slice.length));
        const int previous = tl_wid;
        tl_wid = 0;
        auto status = workers.selectOptimalDevice(source, target, &slice);
        tl_wid = previous;
        return status;
    }

    static void addInflight(Workers& workers, size_t worker_id, int64_t delta) {
        workers.worker_context_[worker_id].inflight_slices.fetch_add(delta);
    }

    using NotifyAction = RdmaTransport::NotifyCompletionAction;

    static NotifyAction classifyNotifyCompletion(ibv_wc_status status,
                                                 bool endpoint_alive,
                                                 bool endpoint_ready) {
        return RdmaTransport::classifyNotifyCompletion(status, endpoint_alive,
                                                       endpoint_ready);
    }

    static void orderByDeadline(Workers& workers,
                                std::vector<RdmaSlice*>& slices, int dev_id,
                                uint64_t now_ns) {
        workers.orderByDeadline(slices, dev_id, now_ns);
    }

    static void rechargeSlice(Workers& workers, RdmaSlice* slice, int dev_id) {
        workers.rechargeSlice(slice, dev_id);
    }

    static void releaseSliceQuota(Workers& workers, RdmaSlice* slice,
                                  uint64_t now_ns, double latency) {
        workers.releaseSliceQuota(slice, now_ns, latency);
    }

    static void notePostedSlice(Workers& workers, RdmaSlice* slice) {
        workers.notePostedSlice(slice);
    }

    static bool pollCompletions(Workers& workers, int worker_id) {
        const int previous_worker_id = tl_wid;
        tl_wid = worker_id;
        const bool found_work = workers.asyncPollCq();
        tl_wid = previous_worker_id;
        return found_work;
    }

    static void handleCompletion(Workers& workers,
                                 Workers::WorkerContext& worker,
                                 RdmaContext& context, const ibv_wc& wc,
                                 uint64_t poll_ts, bool last_in_pass = true,
                                 bool queue_already_drained = false,
                                 bool completion_owed = true) {
        workers.handleCompletion(worker, context, wc, poll_ts, last_in_pass,
                                 queue_already_drained, completion_owed);
    }

    static void queuePostPath(Workers& workers, int worker_id,
                              int local_device_id, SegmentID remote_segment_id,
                              int remote_device_id, RdmaSlice* slice) {
        workers.worker_context_[worker_id]
            .requests[Workers::PostPath{local_device_id, remote_segment_id,
                                        remote_device_id}]
            .push_back(slice);
    }

    static bool postSend(Workers& workers, int worker_id) {
        const int previous_worker_id = tl_wid;
        tl_wid = worker_id;
        const bool found_work = workers.asyncPostSend();
        tl_wid = previous_worker_id;
        return found_work;
    }

    static void markPosted(Workers& workers, Workers::WorkerContext& worker,
                           RdmaSlice* slice, uint64_t post_ts) {
        workers.markPosted(worker, slice, post_ts);
    }

    static void discountFromOwner(Workers& workers,
                                  Workers::WorkerContext& worker,
                                  RdmaSlice* slice) {
        workers.discountFromOwner(worker, slice);
    }

    using WorkerContext = Workers::WorkerContext;

    // Stands in for start(): the lane array without any threads.
    static void makeWorkerContexts(Workers& workers, size_t n,
                                   bool accept_submits = false) {
        workers.worker_context_ = new WorkerContext[n];
        workers.num_workers_ = n;
        workers.running_ = accept_submits;
    }
    static void destroyWorkerContexts(Workers& workers) {
        workers.running_ = false;  // These contexts have no worker threads.
        delete[] workers.worker_context_;
        workers.worker_context_ = nullptr;
        workers.num_workers_ = 0;
    }
    static WorkerContext& workerContext(Workers& workers, size_t i) {
        return workers.worker_context_[i];
    }

    // Rail monitor a worker lane created for a peer. Null until the first
    // path is generated, because rails are created on demand.
    static std::shared_ptr<RailMonitor> findRail(
        Workers& workers, size_t worker_id, const std::string& machine_id) {
        auto& rails = workers.worker_context_[worker_id].rails;
        auto it = rails.find(machine_id);
        return it == rails.end() ? nullptr : it->second.monitor;
    }

    static bool affinityMissWarned(Workers& workers) {
        return workers.affinity_miss_warned_.load();
    }

    static void stopAcceptingSubmits(Workers& workers) {
        workers.accepting_submits_.store(false, std::memory_order_release);
    }

    static const Topology* railLocalTopology(Workers& workers,
                                             const std::string& machine_id) {
        auto it = workers.worker_context_[0].rails.find(machine_id);
        return it == workers.worker_context_[0].rails.end()
                   ? nullptr
                   : it->second.monitor->local();
    }
    static void retireSweptSlice(Workers& workers, WorkerContext& self,
                                 RdmaSlice* slice, uint64_t now_ns,
                                 bool bytes_moved = false) {
        workers.retireSweptSlice(self, slice, now_ns, nullptr, bytes_moved);
    }
    static void drainReclaimed(Workers& workers, WorkerContext& worker) {
        workers.drainReclaimed(worker);
    }
    // Drop the handover list without touching the set, to model a lane that
    // drained it just before another lane handed an entry over.
    static void clearReclaimed(WorkerContext& worker) {
        std::lock_guard<std::mutex> lock(worker.reclaim_mutex);
        worker.reclaimed.clear();
    }
    static bool dropUnpostableSlice(Workers& workers, WorkerContext& worker,
                                    RdmaSlice* slice) {
        return workers.dropUnpostableSlice(worker, slice);
    }

    static void setSliceTimeout(Workers& workers, uint64_t ns) {
        workers.slice_timeout_ns_ = ns;
    }
    static void expireTimedOutSlices(Workers& workers, WorkerContext& ctx,
                                     uint64_t now_ns) {
        workers.expireTimedOutSlices(ctx, now_ns);
    }
    static uint64_t unpostableEpoch(const Workers& workers) {
        return workers.unpostableEpoch();
    }
    static uint64_t cleanUnpostableEpoch(const WorkerContext& worker) {
        return worker.clean_unpostable_epoch;
    }

    static Status notifyStatusForEndpointFailure(const Status& failure) {
        return RdmaTransport::notifyStatusForEndpointFailure(failure);
    }
};

// Friend accessor for RdmaContext: TENT reaches libibverbs through a table of
// function pointers the context copies from IbvLoader, so a test can replace
// individual entries and hand the context a placeholder device instead of
// needing an RNIC.
class RdmaContextTestPeer {
   public:
    static IbvSymbols& verbs(RdmaContext& context) { return context.verbs_; }

    static void initForkCompatibility(const IbvSymbols& verbs) {
        RdmaContext::initForkCompatibility(verbs);
    }

    // Memory regions the context currently holds, as registerMemReg() and
    // unregisterMemReg() account for them.
    static size_t mrCount(RdmaContext& context) {
        std::lock_guard<std::mutex> guard(context.mr_set_mutex_);
        return context.mr_set_.size();
    }

    // Make the context look opened on `native` (never dereferenced by the
    // port-attribute paths, only passed back to the verbs) with `params`.
    static void bindDevice(RdmaContext& context, ibv_context* native,
                           std::shared_ptr<RdmaParams> params) {
        context.native_context_ = native;
        context.params_ = std::move(params);
    }

    // The rest of what enable() would build, for a test that only needs a
    // context complete enough to construct endpoints on.
    static void bindResources(RdmaContext& context, ibv_pd* pd,
                              std::vector<RdmaCQ*> cqs, RdmaCQ* notify_cq) {
        context.native_pd_ = pd;
        context.cq_list_ = std::move(cqs);
        context.notify_cq_ = notify_cq;
        context.endpoint_store_ =
            std::make_shared<SIEVEEndpointStore>(context, 16);
    }

    static int unbindResources(RdmaContext& context) {
        if (context.endpoint_store_ && context.endpoint_store_->clear()) {
            return -1;
        }
        context.native_pd_ = nullptr;
        context.cq_list_.clear();
        context.notify_cq_ = nullptr;
        context.endpoint_store_.reset();
        return 0;
    }

    static void seedAddress(RdmaContext& context,
                            const std::string& device_name, uint32_t lid,
                            int gid_index, const ibv_gid& gid,
                            RdmaContext::DeviceStatus status) {
        std::lock_guard<std::mutex> guard(context.address_mutex_);
        context.device_name_ = device_name;
        context.lid_ = lid;
        context.gid_index_ = gid_index;
        context.gid_ = gid;
        context.status_ = status;
    }

    static void unbindDevice(RdmaContext& context) {
        context.native_context_ = nullptr;
    }

    // Everything construct() does before it calls enable(), so a test can
    // install stand-in verbs in between and then drive enable() itself.
    static void prepareForEnable(RdmaContext& context,
                                 const std::string& device_name,
                                 std::shared_ptr<RdmaParams> params) {
        context.device_name_ = device_name;
        context.params_ = params;
        context.endpoint_store_ = std::make_shared<SIEVEEndpointStore>(
            context, params->endpoint.endpoint_store_cap);
        context.status_ = RdmaContext::DEVICE_DISABLED;
    }

    // What enable() built and disable() has to give back.
    static size_t compChannelCount(const RdmaContext& context) {
        return context.comp_channel_.size();
    }
    static size_t cqCount(const RdmaContext& context) {
        return context.cq_list_.size();
    }
};

// Friend accessor for RdmaEndPoint. Posting is the one step in the data
// path that does not go through the injectable verbs table (ibv_post_send is
// an inline that dispatches through the queue pair), so a test stands in for
// it and puts the slice on the queue pair the way submitSlices would.
// Tickets are the lock's only observable state; a test that needs to know a
// thread is queued on it watches them being handed out.
class TicketLockTestPeer {
   public:
    static int ticketsIssued(const TicketLock& lock) {
        return lock.next_ticket_.load(std::memory_order_acquire);
    }
};

class RdmaEndPointTestPeer {
   public:
    using BoundedSliceQueue = RdmaEndPoint::BoundedSliceQueue;
    static RdmaAddressSnapshot localAddress(const RdmaEndPoint& endpoint) {
        return endpoint.local_address_;
    }

    static void pretendPosted(const std::shared_ptr<RdmaEndPoint>& endpoint,
                              int qp_index, RdmaSlice* slice,
                              bool signaled = true) {
        slice->completion_signaled = signaled;
        ASSERT_TRUE(endpoint->reserveQuota(qp_index, 1, 1));
        slice->qp_index = qp_index;
        slice->ep_weak_ptr = endpoint;
        std::lock_guard<TicketLock> guard(endpoint->queue_lock_list_[qp_index]);
        endpoint->slice_queue_[qp_index].push(slice);
        slice->completions_owed.fetch_add(1, std::memory_order_acq_rel);
    }
    static void markReady(const std::shared_ptr<RdmaEndPoint>& endpoint) {
        endpoint->status_.store(RdmaEndPoint::EP_READY,
                                std::memory_order_relaxed);
    }
    static bool queueEmpty(const std::shared_ptr<RdmaEndPoint>& endpoint,
                           int qp_index) {
        return endpoint->slice_queue_[qp_index].empty();
    }
    static size_t queueSize(const std::shared_ptr<RdmaEndPoint>& endpoint,
                            int qp_index) {
        return endpoint->slice_queue_[qp_index].count;
    }
    static int wrDepth(const std::shared_ptr<RdmaEndPoint>& endpoint,
                       int qp_index) {
        return endpoint->wr_depth_list_[qp_index].value.load();
    }
    static int inflightSlices(const std::shared_ptr<RdmaEndPoint>& endpoint) {
        return endpoint->inflight_slices_.load();
    }
    // Held by a test to stall a completion handler inside acknowledge().
    static TicketLock& qpLock(const std::shared_ptr<RdmaEndPoint>& endpoint,
                              int qp_index) {
        return endpoint->queue_lock_list_[qp_index];
    }
    static void markNotifyConnected(
        const std::shared_ptr<RdmaEndPoint>& endpoint) {
        endpoint->notify_connected_.store(true);
    }
    static uint64_t notifySendWrId(
        const std::shared_ptr<RdmaEndPoint>& endpoint) {
        return endpoint->notify_send_wr_id_;
    }
};

namespace {

bool hasRdmaDevice() {
    int count = 0;
    ibv_device** devices = ibv_get_device_list(&count);
    const bool available = devices != nullptr && count > 0;
    if (devices) ibv_free_device_list(devices);
    return available;
}

class ChildProcessGuard {
   public:
    ChildProcessGuard(pid_t pid, int stop_fd) : pid_(pid), stop_fd_(stop_fd) {}

    ~ChildProcessGuard() {
        if (pid_ <= 0) return;
        close(stop_fd_);
        (void)waitpid(pid_, nullptr, 0);
    }

    int finish() {
        close(stop_fd_);
        int status = 0;
        (void)waitpid(pid_, &status, 0);
        pid_ = -1;
        stop_fd_ = -1;
        return status;
    }

    int reap() {
        int status = 0;
        (void)waitpid(pid_, &status, 0);
        close(stop_fd_);
        pid_ = -1;
        stop_fd_ = -1;
        return status;
    }

   private:
    pid_t pid_;
    int stop_fd_;
};

std::shared_ptr<Config> makeRdmaConfig() {
    auto config = std::make_shared<Config>();
    config->set("metadata_type", "p2p");
    config->set("metadata_servers", "P2PHANDSHAKE");
    config->set("transports/rdma/enable", true);
    config->set("transports/rdma/num_lanes", 1);
    config->set("transports/rdma/endpoint/max_qp_wr", 1);
    config->set("transports/tcp/enable", false);
    config->set("transports/shm/enable", false);
    return config;
}

std::shared_ptr<Topology> topologyWithRdmaNics(size_t count) {
    auto topology = std::make_shared<Topology>();
    for (size_t i = 0; i < count; ++i) {
        Topology::NicEntry nic;
        nic.name = "mlx5_" + std::to_string(i);
        nic.type = Topology::NIC_RDMA;
        nic.numa_node = 0;
        topology->nic_list_.push_back(std::move(nic));
    }

    Topology::MemEntry memory;
    memory.name = "cpu:0";
    memory.type = Topology::MEM_HOST;
    memory.numa_node = 0;
    for (size_t i = 0; i < count; ++i) {
        memory.device_list[0].push_back(static_cast<int>(i));
    }
    topology->mem_list_.push_back(std::move(memory));
    return topology;
}

class RdmaSliceMetadataLifetimeTest : public ::testing::Test {
   protected:
    virtual const char* gpuLocation() const { return "cuda:0"; }

    void SetUp() override {
        topology_ = topologyWithRdmaNics(2);
        Topology::MemEntry gpu_memory;
        gpu_memory.name = gpuLocation();
        gpu_memory.type = gpu_memory.name == "mlu:0"
                              ? Topology::MEM_MLU
                              : memTypeFromLocation(gpu_memory.name);
        gpu_memory.numa_node = 0;
        gpu_memory.device_list[0] = {0, 1};
        topology_->mem_list_.push_back(std::move(gpu_memory));
        RdmaTransportTestPeer::bindTopology(transport_, topology_);
        metadata_ = std::make_shared<ControlService>("p2p", "", nullptr);
        RdmaTransportTestPeer::bindMetadata(transport_, metadata_);
        uint16_t local_port = 0;
        ASSERT_TRUE(metadata_->start(local_port).ok());
        ASSERT_TRUE(metadata_->segmentManager()
                        .updateLocal([&](SegmentDesc& segment) {
                            segment.type = SegmentType::Memory;
                            segment.machine_id = "metadata-lifetime-test";
                            segment.rpc_server_addr =
                                "127.0.0.1:" + std::to_string(local_port);
                            auto& memory =
                                std::get<MemorySegmentDesc>(segment.detail);
                            memory.topology = *topology_;
                            BufferDesc buffer;
                            buffer.addr =
                                reinterpret_cast<uint64_t>(buffer_.data());
                            buffer.length = buffer_.size();
                            buffer.location = gpuLocation();
                            buffer.lkey = {101, 102};
                            buffer.rkey = {201, 202};
                            memory.buffers = {buffer};
                            return Status::OK();
                        })
                        .ok());
        workers_ = &RdmaTransportTestPeer::prepareMetadataLifetime(transport_);
        ASSERT_TRUE(transport_.allocateSubBatch(batch_, 1).ok());
        request_.opcode = Request::WRITE;
        request_.source = buffer_.data();
        request_.target_offset = reinterpret_cast<uint64_t>(buffer_.data());
        request_.length = buffer_.size();
        peer_ = std::make_shared<ControlService>("p2p", "", nullptr);
        uint16_t port = 0;
        ASSERT_TRUE(peer_->start(port).ok());
        peer_name_ = "127.0.0.1:" + std::to_string(port);
        publishPeer();
        ASSERT_TRUE(metadata_->segmentManager()
                        .openRemote(request_.target_id, peer_name_)
                        .ok());
    }

    void TearDown() override {
        if (batch_) {
            for (auto* first :
                 static_cast<RdmaSubBatch*>(batch_)->slice_chain) {
                for (auto* slice = first; slice; slice = slice->next) {
                    RdmaTransportTestPeer::releaseSliceQuota(*workers_, slice,
                                                             0, 0);
                    slice->task->deref();
                }
            }
            EXPECT_TRUE(transport_.freeSubBatch(batch_).ok());
        }
        if (workers_) {
            std::vector<NicLoadStats> stats;
            EXPECT_TRUE(
                workers_->getDeviceSelector()->getNicLoadStats(stats).ok());
            for (const auto& nic : stats) EXPECT_EQ(nic.inflight_bytes, 0u);
            RdmaTransportTestPeer::destroyWorkerContexts(*workers_);
        }
    }

    void publishPeer() {
        ASSERT_TRUE(peer_->segmentManager()
                        .updateLocal([&](SegmentDesc& segment) {
                            segment = *metadata_->segmentManager().getLocal();
                            segment.name = peer_name_;
                            segment.rpc_server_addr = peer_name_;
                            segment.machine_id = "different-machine";
                            return Status::OK();
                        })
                        .ok());
        metadata_->segmentManager().invalidateRemote(request_.target_id);
    }

    RdmaTransport transport_;
    std::shared_ptr<Topology> topology_;
    std::shared_ptr<ControlService> metadata_;
    std::shared_ptr<ControlService> peer_;
    std::string peer_name_;
    Workers* workers_ = nullptr;
    Transport::SubBatchRef batch_ = nullptr;
    Request request_{};
    std::vector<char> buffer_ = std::vector<char>(kMetadataLifetimeBlockSize);
};

class RdmaMluSliceMetadataLifetimeTest : public RdmaSliceMetadataLifetimeTest {
   protected:
    const char* gpuLocation() const override { return "mlu:0"; }

    void TearDown() override {
        auto& gdr = GdrReachability::instance();
        gdr.reportLocalSuccess("mlx5_0", 0);
        gdr.reportRemoteSuccess("different-machine", "mlx5_0", 0);
        RdmaSliceMetadataLifetimeTest::TearDown();
    }
};

// Only GPU sides are reported to GdrReachability, so a slice copies the
// identifiers it would report only for those, and every slice to one peer
// shares a single copy of that peer's machine id.
TEST_F(RdmaSliceMetadataLifetimeTest, GpuSlicesShareOneMachineIdCopy) {
    ASSERT_TRUE(transport_.submitTransferTasks(batch_, {request_}).ok());
    auto* first = static_cast<RdmaSubBatch*>(batch_)->slice_chain[0];
    ASSERT_NE(first, nullptr);
    ASSERT_TRUE(RdmaTransportTestPeer::generatePostPath(*workers_, first).ok());
    ASSERT_NE(first->target_machine_id, nullptr);
    EXPECT_EQ(*first->target_machine_id, "different-machine");
    EXPECT_FALSE(first->source_nic_name.empty());
    EXPECT_FALSE(first->target_nic_name.empty());

    RdmaTask task;
    task.request = request_;
    RdmaSlice second;
    second.task = &task;
    second.source_addr = request_.source;
    second.target_addr = request_.target_offset;
    second.length = request_.length;
    ASSERT_TRUE(
        RdmaTransportTestPeer::generatePostPath(*workers_, &second).ok());
    RdmaTransportTestPeer::releaseSliceQuota(*workers_, &second, 0, 0);
    EXPECT_EQ(second.target_machine_id, first->target_machine_id);
}

class RdmaHostSliceMetadataTest : public RdmaSliceMetadataLifetimeTest {
   protected:
    const char* gpuLocation() const override { return "cpu:0"; }
};

TEST_F(RdmaHostSliceMetadataTest, HostSlicesCopyNoGdrIdentifiers) {
    ASSERT_TRUE(transport_.submitTransferTasks(batch_, {request_}).ok());
    auto* first = static_cast<RdmaSubBatch*>(batch_)->slice_chain[0];
    ASSERT_NE(first, nullptr);
    ASSERT_TRUE(RdmaTransportTestPeer::generatePostPath(*workers_, first).ok());
    EXPECT_EQ(first->source_gpu_ordinal, -1);
    EXPECT_EQ(first->target_gpu_ordinal, -1);
    EXPECT_TRUE(first->source_nic_name.empty());
    EXPECT_TRUE(first->target_nic_name.empty());
    EXPECT_EQ(first->target_machine_id, nullptr);
}

TEST_F(RdmaMluSliceMetadataLifetimeTest,
       FailedRailIsExcludedFromAllocationAndRetry) {
    batch_->device_mask = 1ULL << 0;
    ASSERT_TRUE(transport_.submitTransferTasks(batch_, {request_}).ok());
    auto* first = static_cast<RdmaSubBatch*>(batch_)->slice_chain[0];
    ASSERT_NE(first, nullptr);
    ASSERT_TRUE(RdmaTransportTestPeer::generatePostPath(*workers_, first).ok());
    EXPECT_EQ(first->source_gpu_ordinal, 0);
    EXPECT_EQ(first->target_gpu_ordinal, 0);
    EXPECT_EQ(first->source_nic_name, "mlx5_0");
    ASSERT_EQ(first->target_nic_name, "mlx5_0");

    // The completion path reports failures using the ordinals cached above.
    auto& gdr = GdrReachability::instance();
    for (int i = 0; i < kGdrFailureThreshold; ++i) {
        gdr.reportLocalFailure(first->source_nic_name,
                               first->source_gpu_ordinal);
        ASSERT_NE(first->target_machine_id, nullptr);
        gdr.reportRemoteFailure(*first->target_machine_id,
                                first->target_nic_name,
                                first->target_gpu_ordinal);
    }
    EXPECT_FALSE(gdr.localReachable("mlx5_0", 0));
    EXPECT_FALSE(gdr.remoteReachable("different-machine", "mlx5_0", 0));

    int selected = -1;
    ASSERT_TRUE(workers_->getDeviceSelector()
                    ->allocate(request_.length, "mlu:0", selected)
                    .ok());
    EXPECT_EQ(selected, 1);
    ASSERT_TRUE(workers_->getDeviceSelector()
                    ->release(selected, request_.length, 0.0)
                    .ok());

    // With only the remote side excluded, optimal selection must reject its
    // initial pair and find a different target NIC.
    gdr.reportLocalSuccess("mlx5_0", 0);
    RdmaTask task;
    task.request = request_;
    task.device_mask = ~0ULL;
    RdmaSlice next;
    next.task = &task;
    next.source_addr = request_.source;
    next.target_addr = request_.target_offset;
    next.length = request_.length;
    next.source_dev_id = 0;
    next.target_dev_id = 0;
    ASSERT_TRUE(RdmaTransportTestPeer::generatePostPath(*workers_, &next).ok());
    EXPECT_EQ(next.source_dev_id, 0);
    EXPECT_EQ(next.target_dev_id, 1);
    RdmaTransportTestPeer::releaseSliceQuota(*workers_, &next, 0, 0);

    // A retry must also skip the excluded pair when scanning fallback NICs.
    next.source_dev_id = -1;
    next.target_dev_id = -1;
    next.retry_count = 1;
    ASSERT_TRUE(RdmaTransportTestPeer::generatePostPath(*workers_, &next).ok());
    EXPECT_EQ(next.target_dev_id, 1);
    RdmaTransportTestPeer::releaseSliceQuota(*workers_, &next, 0, 0);
}

// Points `slice` at `length` bytes of `request`, `offset` in on both sides.
static void setRouteTestSlice(RdmaSlice& slice, RdmaTask& task,
                              const Request& request, uint64_t offset,
                              uint64_t length) {
    slice.task = &task;
    slice.source_addr = static_cast<char*>(request.source) + offset;
    slice.target_addr = request.target_offset + offset;
    slice.length = length;
}

TEST_F(RdmaSliceMetadataLifetimeTest, RouteMemoServesSlicesOfTheSameBuffers) {
    RdmaTask task;
    task.request = request_;
    const uint64_t half = request_.length / 2;
    RdmaSlice first;
    setRouteTestSlice(first, task, request_, 0, half);
    RdmaSlice second;
    setRouteTestSlice(second, task, request_, half, half);

    RdmaTransportTestPeer::beginRouteRound(*workers_);
    ASSERT_TRUE(
        RdmaTransportTestPeer::generatePostPath(*workers_, &first).ok());
    EXPECT_TRUE(RdmaTransportTestPeer::routeMemoValid(*workers_));
    ASSERT_TRUE(
        RdmaTransportTestPeer::generatePostPath(*workers_, &second).ok());
    RdmaTransportTestPeer::endRouteRound(*workers_);
    EXPECT_FALSE(RdmaTransportTestPeer::routeMemoValid(*workers_));

    // The second slice was served from the memo; it must carry what a fresh
    // resolution of the same buffers gives.
    for (auto* slice : {&first, &second}) {
        ASSERT_GE(slice->source_dev_id, 0);
        ASSERT_GE(slice->target_dev_id, 0);
        EXPECT_EQ(slice->source_lkey, 101u + slice->source_dev_id);
        EXPECT_EQ(slice->target_rkey, 201u + slice->target_dev_id);
        EXPECT_EQ(slice->source_gpu_ordinal, 0);
        EXPECT_EQ(slice->target_gpu_ordinal, 0);
        ASSERT_NE(slice->target_machine_id, nullptr);
        EXPECT_EQ(*slice->target_machine_id, "different-machine");
        EXPECT_NE(slice->rail_monitor, nullptr);
    }
    RdmaTransportTestPeer::releaseSliceQuota(*workers_, &first, 0, 0);
    RdmaTransportTestPeer::releaseSliceQuota(*workers_, &second, 0, 0);
}

TEST_F(RdmaSliceMetadataLifetimeTest, RouteMemoIsIdleOutsideARound) {
    RdmaTask task;
    task.request = request_;
    RdmaSlice slice;
    setRouteTestSlice(slice, task, request_, 0, request_.length);
    ASSERT_TRUE(
        RdmaTransportTestPeer::generatePostPath(*workers_, &slice).ok());
    EXPECT_FALSE(RdmaTransportTestPeer::routeMemoValid(*workers_));
    RdmaTransportTestPeer::releaseSliceQuota(*workers_, &slice, 0, 0);
}

// With an overlapping local buffer listed first, a range inside it resolves
// to that buffer; the memo must not hand it the outer buffer's keys.
TEST_F(RdmaSliceMetadataLifetimeTest, RouteMemoSkipsOverlappingBuffers) {
    const uint64_t half = request_.length / 2;
    ASSERT_TRUE(metadata_->segmentManager()
                    .updateLocal([&](SegmentDesc& segment) {
                        auto& memory =
                            std::get<MemorySegmentDesc>(segment.detail);
                        BufferDesc inner = memory.buffers[0];
                        inner.length = half;
                        inner.lkey = {111, 112};
                        memory.buffers.insert(memory.buffers.begin(), inner);
                        return Status::OK();
                    })
                    .ok());
    RdmaTask task;
    task.request = request_;
    RdmaSlice outer;
    setRouteTestSlice(outer, task, request_, half, half);
    RdmaSlice inner;
    setRouteTestSlice(inner, task, request_, 0, half);

    RdmaTransportTestPeer::beginRouteRound(*workers_);
    ASSERT_TRUE(
        RdmaTransportTestPeer::generatePostPath(*workers_, &outer).ok());
    EXPECT_FALSE(RdmaTransportTestPeer::routeMemoValid(*workers_));
    ASSERT_TRUE(
        RdmaTransportTestPeer::generatePostPath(*workers_, &inner).ok());
    RdmaTransportTestPeer::endRouteRound(*workers_);

    EXPECT_EQ(outer.source_lkey, 101u + outer.source_dev_id);
    EXPECT_EQ(inner.source_lkey, 111u + inner.source_dev_id);
    RdmaTransportTestPeer::releaseSliceQuota(*workers_, &outer, 0, 0);
    RdmaTransportTestPeer::releaseSliceQuota(*workers_, &inner, 0, 0);
}

// A buffer split into regions resolves its location per slice; the memo
// must stay out of the way.
TEST_F(RdmaSliceMetadataLifetimeTest, RouteMemoSkipsBuffersWithRegions) {
    const uint64_t half = request_.length / 2;
    ASSERT_TRUE(
        metadata_->segmentManager()
            .updateLocal([&](SegmentDesc& segment) {
                auto& buffer =
                    std::get<MemorySegmentDesc>(segment.detail).buffers[0];
                buffer.regions = {{half, gpuLocation()},
                                  {request_.length - half, gpuLocation()}};
                return Status::OK();
            })
            .ok());
    RdmaTask task;
    task.request = request_;
    RdmaSlice first;
    setRouteTestSlice(first, task, request_, 0, half);
    RdmaSlice second;
    setRouteTestSlice(second, task, request_, half, half);

    RdmaTransportTestPeer::beginRouteRound(*workers_);
    ASSERT_TRUE(
        RdmaTransportTestPeer::generatePostPath(*workers_, &first).ok());
    EXPECT_FALSE(RdmaTransportTestPeer::routeMemoValid(*workers_));
    ASSERT_TRUE(
        RdmaTransportTestPeer::generatePostPath(*workers_, &second).ok());
    EXPECT_FALSE(RdmaTransportTestPeer::routeMemoValid(*workers_));
    RdmaTransportTestPeer::endRouteRound(*workers_);
    RdmaTransportTestPeer::releaseSliceQuota(*workers_, &first, 0, 0);
    RdmaTransportTestPeer::releaseSliceQuota(*workers_, &second, 0, 0);
}

// A slice whose buffers the memo cannot serve drops the memo, so a later
// slice of the earlier buffers is resolved again instead of reusing hints
// from before that lookup.
TEST_F(RdmaSliceMetadataLifetimeTest, RouteMemoIsDroppedByAnUncachedLookup) {
    std::vector<char> other(4096);
    const uint64_t other_half = other.size() / 2;
    ASSERT_TRUE(
        metadata_->segmentManager()
            .updateLocal([&](SegmentDesc& segment) {
                auto& memory = std::get<MemorySegmentDesc>(segment.detail);
                BufferDesc buffer = memory.buffers[0];
                buffer.addr = reinterpret_cast<uint64_t>(other.data());
                buffer.length = other.size();
                buffer.lkey = {121, 122};
                buffer.regions = {{other_half, gpuLocation()},
                                  {other.size() - other_half, gpuLocation()}};
                memory.buffers.push_back(buffer);
                return Status::OK();
            })
            .ok());
    RdmaTask task;
    task.request = request_;
    const uint64_t half = request_.length / 2;
    RdmaSlice first;
    setRouteTestSlice(first, task, request_, 0, half);
    RdmaSlice uncached;
    uncached.task = &task;
    uncached.source_addr = other.data();
    uncached.target_addr = request_.target_offset;
    uncached.length = other_half;
    RdmaSlice again;
    setRouteTestSlice(again, task, request_, half, half);

    RdmaTransportTestPeer::beginRouteRound(*workers_);
    ASSERT_TRUE(
        RdmaTransportTestPeer::generatePostPath(*workers_, &first).ok());
    EXPECT_TRUE(RdmaTransportTestPeer::routeMemoValid(*workers_));
    ASSERT_TRUE(
        RdmaTransportTestPeer::generatePostPath(*workers_, &uncached).ok());
    EXPECT_FALSE(RdmaTransportTestPeer::routeMemoValid(*workers_));
    ASSERT_TRUE(
        RdmaTransportTestPeer::generatePostPath(*workers_, &again).ok());
    EXPECT_TRUE(RdmaTransportTestPeer::routeMemoValid(*workers_));
    RdmaTransportTestPeer::endRouteRound(*workers_);

    EXPECT_EQ(first.source_lkey, 101u + first.source_dev_id);
    EXPECT_EQ(uncached.source_lkey, 121u + uncached.source_dev_id);
    EXPECT_EQ(again.source_lkey, 101u + again.source_dev_id);
    for (auto* slice : {&first, &uncached, &again})
        RdmaTransportTestPeer::releaseSliceQuota(*workers_, slice, 0, 0);
}

// submitTransferTasks() writes only the fields of a new slice that differ
// from a newly constructed one, so the slab must construct the slice it hands
// out even when that memory last held a used slice.
TEST(RdmaSliceSetupTest, ReusedSliceMemoryComesBackConstructed) {
    auto& storage = RdmaSliceStorage::Get();
    auto endpoint_owner = std::make_shared<int>(0);
    RdmaSlice* used = storage.allocate();
    ASSERT_NE(used, nullptr);
    used->next = used;
    used->retry_count = 3;
    used->last_fallback_idx = 2;
    used->failed = true;
    used->charged_dev = 1;
    used->posted_dev = 1;
    used->counted_lane = 0;
    used->owner_worker = 0;
    // Shares the owner's control block; never dereferenced.
    used->ep_weak_ptr = std::shared_ptr<RdmaEndPoint>(endpoint_owner, nullptr);
    storage.deallocate(used);

    // Take what the slab hands out ahead of the returned block until it
    // comes back.
    std::vector<RdmaSlice*> held;
    RdmaSlice* again = nullptr;
    for (size_t i = 0; i < (size_t{1} << 16); ++i) {
        RdmaSlice* slice = storage.allocate();
        if (slice == used) {
            again = slice;
            break;
        }
        held.push_back(slice);
    }
    ASSERT_EQ(again, used);
    EXPECT_EQ(again->next, nullptr);
    EXPECT_EQ(again->retry_count, 0);
    EXPECT_EQ(again->last_fallback_idx, -1);
    EXPECT_FALSE(again->failed);
    EXPECT_EQ(again->charged_dev.load(), -1);
    EXPECT_EQ(again->posted_dev.load(), -1);
    EXPECT_EQ(again->counted_lane.load(), -1);
    EXPECT_EQ(again->owner_worker.load(), -1);
    EXPECT_EQ(again->completions_owed.load(), 0);
    EXPECT_TRUE(again->ep_weak_ptr.expired());
    EXPECT_EQ(again->word, TransferStatusEnum::INITIAL);
    for (auto* slice : held) storage.deallocate(slice);
    storage.deallocate(again);
}

class RdmaMultiSliceSubmitTest : public RdmaSliceMetadataLifetimeTest {
   protected:
    static constexpr int kSlices = 4;
    void SetUp() override {
        buffer_.resize(kSlices * kMetadataLifetimeBlockSize);
        RdmaSliceMetadataLifetimeTest::SetUp();
    }
};

// The batch and each slice hold one reference to the task, all set before
// the slices reach a worker, and each slice leaves submit as constructed
// apart from what the request gives it.
TEST_F(RdmaMultiSliceSubmitTest, TaskHoldsOneReferencePerSliceAndOneForBatch) {
    ASSERT_TRUE(transport_.submitTransferTasks(batch_, {request_}).ok());
    auto* sub_batch = static_cast<RdmaSubBatch*>(batch_);
    ASSERT_EQ(sub_batch->task_list.size(), 1u);
    RdmaTask* task = sub_batch->task_list[0];
    ASSERT_EQ(task->num_slices, kSlices);
    EXPECT_EQ(task->ref_count.load(), 1 + kSlices);
    EXPECT_EQ(task->status_word, PENDING);
    // The task keeps the request fields the RDMA path reads later.
    EXPECT_EQ(task->request.opcode, request_.opcode);
    EXPECT_EQ(task->request.source, request_.source);
    EXPECT_EQ(task->request.target_id, request_.target_id);
    EXPECT_EQ(task->request.target_offset, request_.target_offset);
    EXPECT_EQ(task->request.length, request_.length);
    EXPECT_EQ(task->request.priority, request_.priority);
    EXPECT_EQ(task->request.deadline_ns, request_.deadline_ns);
    int seen = 0;
    uint64_t offset = 0;
    for (auto* first : sub_batch->slice_chain) {
        for (auto* slice = first; slice; slice = slice->next) {
            EXPECT_EQ(slice->task, task);
            EXPECT_EQ(slice->source_addr,
                      static_cast<char*>(request_.source) + offset);
            EXPECT_EQ(slice->target_addr, request_.target_offset + offset);
            EXPECT_EQ(slice->length, kMetadataLifetimeBlockSize);
            EXPECT_EQ(slice->word, PENDING);
            EXPECT_EQ(slice->retry_count, 0);
            EXPECT_EQ(slice->last_fallback_idx, -1);
            EXPECT_EQ(slice->charged_dev.load(), -1);
            EXPECT_EQ(slice->posted_dev.load(), -1);
            EXPECT_TRUE(slice->ep_weak_ptr.expired());
            offset += slice->length;
            ++seen;
        }
    }
    EXPECT_EQ(seen, kSlices);
    ASSERT_EQ(sub_batch->slices.size(), static_cast<size_t>(kSlices));
    for (int i = 0; i < kSlices; ++i)
        EXPECT_EQ(sub_batch->slices[i]->source_addr,
                  static_cast<char*>(request_.source) +
                      i * kMetadataLifetimeBlockSize);
}

class RdmaWorkerChoiceTest : public RdmaSliceMetadataLifetimeTest {
   protected:
    static constexpr size_t kSmall = 4096;
    static constexpr size_t kLarge = 256 * 1024;

    void SetUp() override {
        RdmaSliceMetadataLifetimeTest::SetUp();
        ASSERT_TRUE(transport_.freeSubBatch(batch_).ok());
        RdmaTransportTestPeer::params(transport_)->workers.block_size = 1 << 20;
        useWorkers(2);
        ASSERT_TRUE(transport_.allocateSubBatch(batch_, 8).ok());
    }

    void useWorkers(int count) {
        RdmaTransportTestPeer::destroyWorkerContexts(*workers_);
        RdmaTransportTestPeer::params(transport_)->workers.num_workers = count;
        RdmaTransportTestPeer::makeWorkerContexts(*workers_, count, true);
    }

    int submitAndGetFirstWorker(const std::vector<size_t>& lengths) {
        std::vector<Request> requests;
        for (size_t length : lengths) {
            requests.push_back(request_);
            requests.back().length = length;
        }
        auto* batch = static_cast<RdmaSubBatch*>(batch_);
        const size_t first_task = batch->task_list.size();
        EXPECT_TRUE(transport_.submitTransferTasks(batch_, requests).ok());
        return firstWorkerOf(batch->task_list[first_task]);
    }

    int firstWorkerOf(const RdmaTask* task) {
        for (auto* first : static_cast<RdmaSubBatch*>(batch_)->slice_chain)
            for (auto* slice = first; slice; slice = slice->next)
                if (slice->task == task &&
                    slice->source_addr == task->request.source)
                    return slice->owner_worker.load();
        return -1;
    }

    void finishOneSliceOn(int worker) {
        RdmaTransportTestPeer::addInflight(*workers_, worker, -1);
    }
};

TEST_F(RdmaWorkerChoiceTest, LargeSliceReusesAnIdleWorkerAndLeavesABusyOne) {
    const int first = submitAndGetFirstWorker({kLarge});
    finishOneSliceOn(first);
    EXPECT_EQ(submitAndGetFirstWorker({kLarge}), first);
    EXPECT_NE(submitAndGetFirstWorker({kLarge}), first);
}

TEST_F(RdmaWorkerChoiceTest, LargeSlicesUseOneWorkerPerSliceInFlight) {
    useWorkers(6);
    const int first = submitAndGetFirstWorker({kLarge});
    const int second = submitAndGetFirstWorker({kLarge});
    EXPECT_NE(second, first);
    finishOneSliceOn(first);
    EXPECT_EQ(submitAndGetFirstWorker({kLarge}), first);
    finishOneSliceOn(second);
    EXPECT_EQ(submitAndGetFirstWorker({kLarge}), second);
}

TEST_F(RdmaWorkerChoiceTest, SmallSlicesStayOnTheCallersWorker) {
    const int home = submitAndGetFirstWorker({kSmall});
    EXPECT_EQ(submitAndGetFirstWorker({kSmall}), home);
    EXPECT_NE(submitAndGetFirstWorker({kLarge}), home);
    EXPECT_EQ(submitAndGetFirstWorker({kSmall}), home);
}

TEST_F(RdmaWorkerChoiceTest, SeveralSlicesStartAtTheCallersWorker) {
    const int home = submitAndGetFirstWorker({kSmall});
    RdmaTransportTestPeer::params(transport_)->workers.block_size = 128 * 1024;
    EXPECT_EQ(submitAndGetFirstWorker({kLarge}), home);
}

TEST_F(RdmaWorkerChoiceTest, SmallSliceFollowsALargeOneToTheNextWorker) {
    const int home = submitAndGetFirstWorker({kSmall});
    finishOneSliceOn(home);
    RdmaTransportTestPeer::addInflight(*workers_, 1 - home, 1);
    EXPECT_EQ(submitAndGetFirstWorker({kLarge, kSmall}), home);
    EXPECT_EQ(
        firstWorkerOf(static_cast<RdmaSubBatch*>(batch_)->task_list.back()),
        1 - home);
}

TEST_F(RdmaSliceMetadataLifetimeTest, AffinityRetryRechargesPinnedNic) {
    RdmaTransportTestPeer::setDestDeviceAffinity(*workers_, true);
    workers_->getDeviceSelector()->setSmartSelection(true);

    RdmaTask task;
    task.request = request_;
    RdmaSlice slice;
    slice.task = &task;
    slice.source_addr = request_.source;
    slice.target_addr = request_.target_offset;
    slice.length = request_.length;
    ASSERT_TRUE(
        RdmaTransportTestPeer::generatePostPath(*workers_, &slice).ok());
    const int pinned = slice.source_dev_id;
    ASSERT_GE(pinned, 0);
    EXPECT_EQ(slice.target_dev_id, pinned);
    EXPECT_EQ(slice.charged_dev.load(), pinned);
    EXPECT_EQ(workers_->getDeviceSelector()->getInflightBytes(pinned),
              slice.length);

    RdmaTransportTestPeer::releaseSliceQuota(*workers_, &slice, 0, 0);
    EXPECT_EQ(slice.charged_dev.load(), -1);
    EXPECT_EQ(workers_->getDeviceSelector()->getInflightBytes(pinned), 0u);

    slice.retry_count = 1;
    ASSERT_TRUE(
        RdmaTransportTestPeer::generatePostPath(*workers_, &slice).ok());
    EXPECT_EQ(slice.source_dev_id, pinned);
    EXPECT_EQ(slice.target_dev_id, pinned);
    EXPECT_EQ(slice.charged_dev.load(), pinned);
    EXPECT_EQ(workers_->getDeviceSelector()->getInflightBytes(pinned),
              slice.length);
    RdmaTransportTestPeer::releaseSliceQuota(*workers_, &slice, 0, 0);
}

// An RDMA worker must not wait on a peer that stopped answering: one frozen
// target used to hold every slice on the worker for the RPC timeout. Path
// generation for that peer reports pending at once, a healthy peer still
// resolves on the same thread, and the frozen one fails once it goes away.
TEST_F(RdmaSliceMetadataLifetimeTest,
       UnresponsivePeerDoesNotBlockPathGeneration) {
    // Completes TCP handshakes in the kernel but never answers, like a
    // stopped process. Closing it resets the queued connection.
    int listener = ::socket(AF_INET, SOCK_STREAM, 0);
    ASSERT_GE(listener, 0);
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    ASSERT_EQ(
        ::bind(listener, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)), 0);
    ASSERT_EQ(::listen(listener, 16), 0);
    socklen_t len = sizeof(addr);
    ASSERT_EQ(::getsockname(listener, reinterpret_cast<sockaddr*>(&addr), &len),
              0);
    const std::string silent_name =
        "127.0.0.1:" + std::to_string(ntohs(addr.sin_port));
    SegmentID silent_id = 0;
    ASSERT_TRUE(
        metadata_->segmentManager().openRemote(silent_id, silent_name).ok());

    RdmaTask stuck_task;
    stuck_task.request = request_;
    stuck_task.request.target_id = silent_id;
    RdmaSlice stuck;
    stuck.task = &stuck_task;
    stuck.source_addr = request_.source;
    stuck.target_addr = request_.target_offset;
    stuck.length = request_.length;
    bool pending = false;
    auto start = std::chrono::steady_clock::now();
    auto status = RdmaTransportTestPeer::generatePostPathNoWait(
        *workers_, &stuck, pending);
    EXPECT_LT(std::chrono::steady_clock::now() - start,
              std::chrono::milliseconds(500));
    EXPECT_TRUE(pending) << status.ToString();
    EXPECT_EQ(stuck.charged_dev.load(), -1);

    // Polls a slice until its descriptor fetch has finished.
    auto resolve = [&](RdmaSlice* slice, std::chrono::seconds limit) {
        auto deadline = std::chrono::steady_clock::now() + limit;
        Status result;
        do {
            result = RdmaTransportTestPeer::generatePostPathNoWait(
                *workers_, slice, pending);
            if (!pending) break;
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        } while (std::chrono::steady_clock::now() < deadline);
        return result;
    };

    RdmaTask task;
    task.request = request_;
    RdmaSlice healthy;
    healthy.task = &task;
    healthy.source_addr = request_.source;
    healthy.target_addr = request_.target_offset;
    healthy.length = request_.length;
    status = resolve(&healthy, std::chrono::seconds(5));
    ASSERT_FALSE(pending);
    ASSERT_TRUE(status.ok()) << status.ToString();
    RdmaTransportTestPeer::releaseSliceQuota(*workers_, &healthy, 0, 0);

    RdmaTransportTestPeer::generatePostPathNoWait(*workers_, &stuck, pending);
    EXPECT_TRUE(pending);

    ::close(listener);
    status = resolve(&stuck, std::chrono::seconds(10));
    EXPECT_FALSE(pending);
    EXPECT_FALSE(status.ok());
    EXPECT_EQ(stuck.charged_dev.load(), -1);
}

// The same inside a posting round, whose slices share one route lookup: a
// slice whose peer is not cached yet reports pending instead of waiting and
// drops the shared route, and the next slice of the first peer resolves again.
TEST_F(RdmaSliceMetadataLifetimeTest, PendingLookupInARoundDropsTheRouteMemo) {
    // Nothing listens there; only the first, always pending, lookup matters.
    SegmentID uncached_id = 0;
    ASSERT_TRUE(metadata_->segmentManager()
                    .openRemote(uncached_id, "127.0.0.1:1")
                    .ok());
    RdmaTask task;
    task.request = request_;
    Request uncached_request = request_;
    uncached_request.target_id = uncached_id;
    RdmaTask other_task;
    other_task.request = uncached_request;
    const uint64_t half = request_.length / 2;
    RdmaSlice first;
    setRouteTestSlice(first, task, request_, 0, half);
    RdmaSlice uncached;
    setRouteTestSlice(uncached, other_task, uncached_request, 0, half);
    RdmaSlice again;
    setRouteTestSlice(again, task, request_, half, half);

    RdmaTransportTestPeer::beginRouteRound(*workers_);
    ASSERT_TRUE(
        RdmaTransportTestPeer::generatePostPath(*workers_, &first).ok());
    EXPECT_TRUE(RdmaTransportTestPeer::routeMemoValid(*workers_));

    bool pending = false;
    RdmaTransportTestPeer::generatePostPathNoWait(*workers_, &uncached,
                                                  pending);
    EXPECT_TRUE(pending);
    EXPECT_EQ(uncached.charged_dev.load(), -1);
    EXPECT_FALSE(RdmaTransportTestPeer::routeMemoValid(*workers_));

    auto status = RdmaTransportTestPeer::generatePostPathNoWait(
        *workers_, &again, pending);
    EXPECT_FALSE(pending);
    ASSERT_TRUE(status.ok()) << status.ToString();
    EXPECT_TRUE(RdmaTransportTestPeer::routeMemoValid(*workers_));
    RdmaTransportTestPeer::endRouteRound(*workers_);

    EXPECT_EQ(again.target_rkey, 201u + again.target_dev_id);
    RdmaTransportTestPeer::releaseSliceQuota(*workers_, &first, 0, 0);
    RdmaTransportTestPeer::releaseSliceQuota(*workers_, &again, 0, 0);
}

// A failed endpoint setup is held, and no new setup starts until the hold
// ends. The worker must learn when that is, so that it keeps the slices out
// until then instead of spending their retries on passes that cannot start
// another attempt (a slice would otherwise fail one setup after it began).
TEST_F(RdmaSliceMetadataLifetimeTest, HeldEndpointSetupReportsWhenItEnds) {
    uint64_t retry_at = 0;
    EXPECT_TRUE(RdmaTransportTestPeer::scheduleConnectAfter(
        *workers_, "0/peer:mlx5_0", true, 0, retry_at));
    EXPECT_EQ(retry_at, 0u);

    const uint64_t failed_at = getCurrentTimeInNano();
    EXPECT_FALSE(RdmaTransportTestPeer::scheduleConnectAfter(
        *workers_, "0/peer:mlx5_0", false, failed_at, retry_at));
    EXPECT_EQ(retry_at,
              failed_at + RdmaTransportTestPeer::connectFailureHoldNs());
}

// The same for a failed descriptor fetch: while it is held, every lookup gets
// its error with the time the next fetch can start, and none starts one.
TEST_F(RdmaSliceMetadataLifetimeTest, HeldDescriptorFetchReportsWhenItEnds) {
    // Nothing listens on this port once the socket is closed, so the fetch
    // fails at once.
    int listener = ::socket(AF_INET, SOCK_STREAM, 0);
    ASSERT_GE(listener, 0);
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    ASSERT_EQ(
        ::bind(listener, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)), 0);
    socklen_t len = sizeof(addr);
    ASSERT_EQ(::getsockname(listener, reinterpret_cast<sockaddr*>(&addr), &len),
              0);
    ::close(listener);
    const std::string dead_name =
        "127.0.0.1:" + std::to_string(ntohs(addr.sin_port));
    SegmentID dead_id = 0;
    ASSERT_TRUE(
        metadata_->segmentManager().openRemote(dead_id, dead_name).ok());

    bool pending = false;
    uint64_t retry_at = 0;
    auto endpoint = RdmaTransportTestPeer::getEndpointNoWait(*workers_, dead_id,
                                                             pending, retry_at);
    EXPECT_EQ(endpoint, nullptr);
    EXPECT_TRUE(pending);
    EXPECT_EQ(retry_at, 0u);

    // Wait for the background fetch to fail.
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    uint64_t called_at = 0;
    do {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        called_at = getCurrentTimeInNano();
        endpoint = RdmaTransportTestPeer::getEndpointNoWait(*workers_, dead_id,
                                                            pending, retry_at);
    } while (pending && std::chrono::steady_clock::now() < deadline);
    ASSERT_FALSE(pending);
    EXPECT_EQ(endpoint, nullptr);
    EXPECT_GE(retry_at, called_at + SegmentManager::kFailedFetchHoldNs);

    // Held: the next lookup fails again without starting a fetch.
    endpoint = RdmaTransportTestPeer::getEndpointNoWait(*workers_, dead_id,
                                                        pending, retry_at);
    EXPECT_EQ(endpoint, nullptr);
    EXPECT_FALSE(pending);
    EXPECT_NE(retry_at, 0u);

    // Once the reported time has passed, a lookup starts the next fetch.
    while (getCurrentTimeInNano() < retry_at)
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    endpoint = RdmaTransportTestPeer::getEndpointNoWait(*workers_, dead_id,
                                                        pending, retry_at);
    EXPECT_EQ(endpoint, nullptr);
    EXPECT_TRUE(pending);
    EXPECT_EQ(retry_at, 0u);
    metadata_->segmentManager().closeRemote(dead_id);
}

// The switch cannot pin a rail when the peer has no NIC of the same name. That
// must stay a warning plus the normal selection path, not a failure, and the
// warning must not repeat for every slice.
TEST_F(RdmaSliceMetadataLifetimeTest, AffinityWithoutSameNameWarnsOnce) {
    RdmaTransportTestPeer::setDestDeviceAffinity(*workers_, true);
    ASSERT_TRUE(
        peer_->segmentManager()
            .updateLocal([&](SegmentDesc& segment) {
                segment = *metadata_->segmentManager().getLocal();
                segment.name = peer_name_;
                segment.rpc_server_addr = peer_name_;
                segment.machine_id = "different-machine";
                auto& topo =
                    std::get<MemorySegmentDesc>(segment.detail).topology;
                topo.nic_list_[0].name = "rn_0";
                topo.nic_list_[1].name = "rn_1";
                return Status::OK();
            })
            .ok());
    metadata_->segmentManager().invalidateRemote(request_.target_id);
    EXPECT_FALSE(RdmaTransportTestPeer::affinityMissWarned(*workers_));

    for (int attempt = 0; attempt < 2; ++attempt) {
        RdmaTask task;
        task.request = request_;
        RdmaSlice slice;
        slice.task = &task;
        slice.source_addr = request_.source;
        slice.target_addr = request_.target_offset;
        slice.length = request_.length;
        ASSERT_TRUE(
            RdmaTransportTestPeer::generatePostPath(*workers_, &slice).ok());
        // No same-name peer, so the memory-tier path still picks a device.
        EXPECT_GE(slice.source_dev_id, 0);
        EXPECT_GE(slice.target_dev_id, 0);
        RdmaTransportTestPeer::releaseSliceQuota(*workers_, &slice, 0, 0);
    }
    // The flag latches on the first miss, so later slices stay quiet.
    EXPECT_TRUE(RdmaTransportTestPeer::affinityMissWarned(*workers_));
}

TEST_F(RdmaSliceMetadataLifetimeTest, AffinityWithoutSameNameStillRotates) {
    RdmaTransportTestPeer::setDestDeviceAffinity(*workers_, true);
    ASSERT_TRUE(
        peer_->segmentManager()
            .updateLocal([&](SegmentDesc& segment) {
                segment = *metadata_->segmentManager().getLocal();
                segment.name = peer_name_;
                segment.rpc_server_addr = peer_name_;
                segment.machine_id = "different-machine";
                auto& topo =
                    std::get<MemorySegmentDesc>(segment.detail).topology;
                topo.nic_list_[0].name = "rn_0";
                topo.nic_list_[1].name = "rn_1";
                return Status::OK();
            })
            .ok());
    metadata_->segmentManager().invalidateRemote(request_.target_id);

    RdmaTask task;
    task.request = request_;
    RdmaSlice slice;
    slice.task = &task;
    slice.source_addr = request_.source;
    slice.target_addr = request_.target_offset;
    slice.length = request_.length;
    slice.source_dev_id = 0;
    slice.target_dev_id = 0;
    slice.retry_count = 1;
    slice.charged_dev = -1;
    ASSERT_TRUE(
        RdmaTransportTestPeer::generatePostPath(*workers_, &slice).ok());
    // Fallback records the pair it picked. The optimal path does not.
    EXPECT_GE(slice.last_fallback_idx, 0);
    EXPECT_EQ(slice.charged_dev.load(), slice.source_dev_id);
    RdmaTransportTestPeer::releaseSliceQuota(*workers_, &slice, 0, 0);
}

// Pinned rail rejected by admit(): the slice must fail on that rail instead of
// rotating to another remote NIC, and the chosen pair must not change.
TEST_F(RdmaSliceMetadataLifetimeTest, AffinityPinnedRailRejectedFailsSlice) {
    // Keep the paused rail from arming an exploratory probe mid-test: with the
    // default one-second interval a slow machine could admit the retry instead
    // of rejecting it.
    RdmaTransportTestPeer::setTransportConf(
        transport_, RailMonitor::kCfgProbeIntervalSecs, 3600);
    RdmaTransportTestPeer::setDestDeviceAffinity(*workers_, true);

    RdmaTask task;
    task.request = request_;
    RdmaSlice slice;
    slice.task = &task;
    slice.source_addr = request_.source;
    slice.target_addr = request_.target_offset;
    slice.length = request_.length;
    ASSERT_TRUE(
        RdmaTransportTestPeer::generatePostPath(*workers_, &slice).ok());
    const int pinned = slice.source_dev_id;
    ASSERT_GE(pinned, 0);
    ASSERT_EQ(slice.target_dev_id, pinned);
    RdmaTransportTestPeer::releaseSliceQuota(*workers_, &slice, 0, 0);

    // Pause the same-name rail so admit() rejects the retry. The default
    // threshold is 3 and the test topology is unchanged, so three failures
    // within the error window arm the cooldown.
    auto rail =
        RdmaTransportTestPeer::findRail(*workers_, 0, "different-machine");
    ASSERT_NE(rail, nullptr);
    for (int i = 0; i < 3; ++i) rail->markFailed(pinned, pinned, 0);
    ASSERT_FALSE(rail->isAvailable(pinned, pinned));

    slice.retry_count = 1;
    auto status = RdmaTransportTestPeer::generatePostPath(*workers_, &slice);
    EXPECT_FALSE(status.ok());
    const std::string message(status.message());
    EXPECT_NE(message.find("Same-name remote NIC is not available"),
              std::string::npos)
        << message;
    // Fail closed: neither side moves to another NIC.
    EXPECT_EQ(slice.source_dev_id, pinned);
    EXPECT_EQ(slice.target_dev_id, pinned);
    // A rejected attempt charges nothing, so the retry cannot leak quota.
    EXPECT_EQ(slice.charged_dev.load(), -1);
    EXPECT_EQ(workers_->getDeviceSelector()->getInflightBytes(pinned), 0u);
    RdmaTransportTestPeer::releaseSliceQuota(*workers_, &slice, 0, 0);
}

TEST_F(RdmaSliceMetadataLifetimeTest,
       CallerPublishesPerLaneStartupSteadyAndTailChunks) {
    ASSERT_TRUE(transport_.freeSubBatch(batch_).ok());
    auto& params = RdmaTransportTestPeer::params(transport_);
    params->endpoint.max_qp_wr = 8;
    for (const int lanes : {2, 4, 8}) {
        SCOPED_TRACE(lanes);
        RdmaTransportTestPeer::destroyWorkerContexts(*workers_);
        params->workers.num_workers = lanes;
        RdmaTransportTestPeer::makeWorkerContexts(*workers_, lanes, true);
        ASSERT_TRUE(transport_.allocateSubBatch(batch_, 64).ok());
        ASSERT_TRUE(
            transport_
                .submitTransferTasks(batch_, std::vector<Request>(64, request_))
                .ok());
        auto* batch = static_cast<RdmaSubBatch*>(batch_);
        std::unordered_set<RdmaSlice*> seen;
        size_t heads = 0;
        for (int lane = 0; lane < lanes; ++lane) {
            auto& worker =
                RdmaTransportTestPeer::workerContext(*workers_, lane);
            std::vector<RdmaSliceList> chunks;
            worker.queues[PRIO_HIGH].pop(chunks);
            const size_t expected_chunks = lanes == 2 ? 5 : lanes == 4 ? 3 : 2;
            ASSERT_EQ(chunks.size(), expected_chunks);
            EXPECT_EQ(chunks.front().num_slices, 8 / lanes);
            EXPECT_EQ(chunks.back().num_slices, 8 - 8 / lanes);
            int count = 0;
            for (size_t i = 0; i < chunks.size(); ++i) {
                if (i > 0 && i + 1 < chunks.size()) {
                    EXPECT_EQ(chunks[i].num_slices, 8);
                }
                auto* slice = chunks[i].first;
                for (int j = 0; j < chunks[i].num_slices; ++j) {
                    ASSERT_NE(slice, nullptr);
                    ASSERT_TRUE(seen.insert(slice).second);
                    EXPECT_EQ(slice->owner_worker.load(), lane);
                    EXPECT_EQ(slice->task->num_slices, 1);
                    EXPECT_EQ(slice->task->ref_count.load(), 2);
                    auto* next = slice->next;
                    RdmaTransportTestPeer::discountFromOwner(*workers_, worker,
                                                             slice);
                    RdmaTransportTestPeer::releaseSliceQuota(*workers_, slice,
                                                             0, 0);
                    updateSliceStatus(slice, COMPLETED);
                    slice = next;
                    ++count;
                }
                EXPECT_EQ(slice, nullptr)
                    << "Published chains must stay separate";
                ++heads;
            }
            EXPECT_EQ(count, 64 / lanes);
            EXPECT_EQ(worker.inflight_slices.load(), 0);
        }
        EXPECT_EQ(seen.size(), 64u);
        EXPECT_EQ(batch->slice_chain.size(), heads);
        for (auto* task : batch->task_list) {
            EXPECT_EQ(task->status_word, COMPLETED);
            EXPECT_EQ(task->transferred_bytes, request_.length);
            EXPECT_EQ(task->ref_count.load(), 1);
        }
        ASSERT_TRUE(transport_.freeSubBatch(batch_).ok());
    }
}

// Neighbouring small requests go to the same worker, so that workers do not
// take turns on the cache lines of neighbouring tasks and slices, while a list
// of a few requests still uses every worker.
TEST_F(RdmaSliceMetadataLifetimeTest, SmallRequestsGoToTheWorkersInRuns) {
    ASSERT_TRUE(transport_.freeSubBatch(batch_).ok());
    constexpr int kLanes = 4;
    auto& params = RdmaTransportTestPeer::params(transport_);
    params->endpoint.max_qp_wr = 64;  // the first chunk is 64 / kLanes slices
    params->workers.num_workers = kLanes;
    RdmaTransportTestPeer::destroyWorkerContexts(*workers_);
    RdmaTransportTestPeer::makeWorkerContexts(*workers_, kLanes, true);
    struct {
        size_t requests, run;
    } const cases[] = {{8, 1}, {64, 8}, {256, 16}};
    for (const auto& c : cases) {
        SCOPED_TRACE(c.requests);
        ASSERT_TRUE(transport_.allocateSubBatch(batch_, c.requests).ok());
        ASSERT_TRUE(transport_
                        .submitTransferTasks(
                            batch_, std::vector<Request>(c.requests, request_))
                        .ok());
        auto* batch = static_cast<RdmaSubBatch*>(batch_);
        ASSERT_EQ(batch->slices.size(), c.requests);
        std::vector<size_t> per_lane(kLanes, 0);
        for (size_t i = 0; i < c.requests; ++i) {
            const int lane = batch->slices[i]->owner_worker;
            ++per_lane[lane];
            if (i == 0) continue;
            const bool same_run = i % c.run != 0;
            EXPECT_EQ(lane == batch->slices[i - 1]->owner_worker, same_run)
                << "request " << i;
        }
        EXPECT_EQ(per_lane, std::vector<size_t>(kLanes, c.requests / kLanes));

        for (int lane = 0; lane < kLanes; ++lane) {
            auto& worker =
                RdmaTransportTestPeer::workerContext(*workers_, lane);
            std::vector<RdmaSliceList> chunks;
            worker.queues[PRIO_HIGH].pop(chunks);
        }
        for (auto* slice : batch->slices) {
            auto& worker = RdmaTransportTestPeer::workerContext(
                *workers_, slice->owner_worker);
            RdmaTransportTestPeer::discountFromOwner(*workers_, worker, slice);
            RdmaTransportTestPeer::releaseSliceQuota(*workers_, slice, 0, 0);
            updateSliceStatus(slice, COMPLETED);
        }
        ASSERT_TRUE(transport_.freeSubBatch(batch_).ok());
    }
}

TEST_F(RdmaSliceMetadataLifetimeTest,
       CompleteTaskPrecedesPublicationAndRejectedChunksResolve) {
    ASSERT_TRUE(transport_.freeSubBatch(batch_).ok());
    RdmaTransportTestPeer::destroyWorkerContexts(*workers_);
    auto& params = RdmaTransportTestPeer::params(transport_);
    params->workers.num_workers = 2;
    params->workers.block_size = 256;
    params->endpoint.max_qp_wr = 4;
    RdmaTransportTestPeer::makeWorkerContexts(*workers_, 2, true);
    ASSERT_TRUE(transport_.allocateSubBatch(batch_, 1).ok());
    ASSERT_TRUE(transport_.submitTransferTasks(batch_, {request_}).ok());
    auto* task = static_cast<RdmaSubBatch*>(batch_)->task_list.front();
    ASSERT_EQ(task->num_slices, 16);
    EXPECT_EQ(task->ref_count.load(), 17);
    int resolved = 0;
    for (int lane = 0; lane < 2; ++lane) {
        auto& worker = RdmaTransportTestPeer::workerContext(*workers_, lane);
        auto chunk = worker.queues[PRIO_HIGH].pop();
        // A whole task may overshoot the watermark; its count must be final.
        ASSERT_EQ(chunk.num_slices, 8);
        EXPECT_EQ(worker.queues[PRIO_HIGH].pop().num_slices, 0);
        for (auto* slice = chunk.first; slice; slice = slice->next) {
            EXPECT_EQ(slice->task, task);
            RdmaTransportTestPeer::discountFromOwner(*workers_, worker, slice);
            RdmaTransportTestPeer::releaseSliceQuota(*workers_, slice, 0, 0);
            updateSliceStatus(slice, COMPLETED);
            EXPECT_EQ(task->status_word,
                      ++resolved == 16 ? COMPLETED : PENDING);
        }
    }
    EXPECT_EQ(task->transferred_bytes, request_.length);
    EXPECT_EQ(task->ref_count.load(), 1);
    ASSERT_TRUE(transport_.freeSubBatch(batch_).ok());

    // Quiesce can reject a later publication. No rejected slice may remain
    // pending or keep the aggregated device allocation charged.
    ASSERT_TRUE(workers_->quiesce().ok());
    ASSERT_TRUE(transport_.allocateSubBatch(batch_, 1).ok());
    ASSERT_TRUE(transport_.submitTransferTasks(batch_, {request_}).ok());
    task = static_cast<RdmaSubBatch*>(batch_)->task_list.front();
    EXPECT_EQ(task->status_word, FAILED);
    EXPECT_EQ(task->resolved_slices.load(), 16);
    EXPECT_EQ(task->transferred_bytes, 0u);
    EXPECT_EQ(task->ref_count.load(), 1);
    ASSERT_TRUE(transport_.freeSubBatch(batch_).ok());
}

TEST_F(RdmaSliceMetadataLifetimeTest,
       AcceptedPrefixIsNotReplayedWhenLaterChunkIsRejected) {
    ASSERT_TRUE(transport_.freeSubBatch(batch_).ok());
    auto& params = RdmaTransportTestPeer::params(transport_);
    params->workers.block_size = 256;
    params->endpoint.max_qp_wr = 4;
    ASSERT_TRUE(transport_.allocateSubBatch(batch_, 2).ok());
    batch_->device_mask = 1ULL << 0;
    auto* batch = static_cast<RdmaSubBatch*>(batch_);
    auto& worker = RdmaTransportTestPeer::workerContext(*workers_, 0);
    auto* selector = workers_->getDeviceSelector();
    // The fixture defaults to round-robin mode, which skips byte accounting.
    selector->setSmartSelection(true);

    // The first submit publishes its chunk before taking the wakeup mutex.
    // Hold it there so the second request cannot be submitted yet.
    std::unique_lock<std::mutex> gate(worker.mutex);
    Status submit_status;
    std::thread caller([&] {
        submit_status =
            transport_.submitTransferTasks(batch_, {request_, request_});
    });
    RdmaSliceList accepted;
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (!accepted.first && std::chrono::steady_clock::now() < deadline) {
        accepted = worker.queues[PRIO_HIGH].pop();
        if (!accepted.first) std::this_thread::yield();
    }
    // This is the accepting-state transition in quiesce(); calling quiesce
    // while holding the wakeup mutex would deadlock.
    RdmaTransportTestPeer::stopAcceptingSubmits(*workers_);
    gate.unlock();
    caller.join();

    // Keep cleanup outside the assertions so a failed check cannot leave
    // resolved slices for the fixture's pending-slice teardown.
    [&] {
        ASSERT_NE(accepted.first, nullptr) << "first chunk was never published";
        EXPECT_TRUE(submit_status.ok())
            << "A group failure would make runtime replay the accepted prefix";
        ASSERT_EQ(batch->task_list.size(), 2u);
        ASSERT_EQ(batch->slice_chain.size(), 2u);
        EXPECT_EQ(batch->slice_chain[0], accepted.first);
        EXPECT_EQ(accepted.num_slices, 16);
        EXPECT_EQ(worker.queues[PRIO_HIGH].pop().num_slices, 0)
            << "Only the accepted prefix may be published, exactly once";
        EXPECT_EQ(worker.inflight_slices.load(), 16);
        EXPECT_EQ(selector->getInflightBytes(0), request_.length);

        auto* prefix = batch->task_list[0];
        auto* rejected = batch->task_list[1];
        EXPECT_EQ(prefix->num_slices, 16);
        EXPECT_EQ(prefix->status_word, PENDING);
        EXPECT_EQ(prefix->resolved_slices.load(), 0);
        EXPECT_EQ(prefix->ref_count.load(), 17);
        EXPECT_EQ(rejected->num_slices, 16);
        EXPECT_EQ(rejected->status_word, FAILED);
        EXPECT_EQ(rejected->resolved_slices.load(), 16);
        EXPECT_EQ(rejected->transferred_bytes, 0u);
        EXPECT_EQ(rejected->ref_count.load(), 1);

        std::unordered_set<RdmaSlice*> seen;
        auto* slice = batch->slice_chain[1];
        for (int i = 0; i < 16; ++i) {
            ASSERT_NE(slice, nullptr);
            ASSERT_TRUE(seen.insert(slice).second);
            EXPECT_EQ(slice->task, rejected);
            EXPECT_EQ(slice->word, FAILED);
            // source_dev_id proves allocation happened before rejection;
            // charged_dev proves that the rejected charge was returned.
            EXPECT_EQ(slice->source_dev_id, 0);
            EXPECT_EQ(slice->charged_dev.load(), -1);
            EXPECT_EQ(slice->counted_lane.load(), -1);
            slice = slice->next;
        }
        EXPECT_EQ(slice, nullptr);

        slice = accepted.first;
        for (int i = 0; i < 16; ++i) {
            ASSERT_NE(slice, nullptr);
            ASSERT_TRUE(seen.insert(slice).second)
                << "An accepted slice must be consumed only once";
            EXPECT_EQ(slice->task, prefix);
            EXPECT_EQ(slice->word, PENDING);
            EXPECT_EQ(slice->charged_dev.load(), 0);
            EXPECT_EQ(slice->counted_lane.load(), 0);
            RdmaTransportTestPeer::discountFromOwner(*workers_, worker, slice);
            RdmaTransportTestPeer::releaseSliceQuota(*workers_, slice, 0, 0);
            updateSliceStatus(slice, COMPLETED);
            slice = slice->next;
        }
        EXPECT_EQ(slice, nullptr);
        EXPECT_EQ(seen.size(), 32u);
        EXPECT_EQ(prefix->status_word, COMPLETED);
        EXPECT_EQ(prefix->transferred_bytes, request_.length);
        EXPECT_EQ(prefix->resolved_slices.load(), 16);
        EXPECT_EQ(prefix->ref_count.load(), 1);
        EXPECT_EQ(worker.inflight_slices.load(), 0);
        EXPECT_EQ(selector->getInflightBytes(0), 0u);
        EXPECT_EQ(worker.queues[PRIO_HIGH].pop().num_slices, 0);
    }();

    // Resolve any pending slices after a failed assertion before freeing.
    for (auto* first : batch->slice_chain) {
        for (auto* slice = first; slice; slice = slice->next) {
            RdmaTransportTestPeer::discountFromOwner(*workers_, worker, slice);
            RdmaTransportTestPeer::releaseSliceQuota(*workers_, slice, 0, 0);
            updateSliceStatus(slice, CANCELED);
        }
    }
    for (auto* task : batch->task_list) EXPECT_EQ(task->ref_count.load(), 1);
    EXPECT_EQ(worker.inflight_slices.load(), 0);
    std::vector<NicLoadStats> stats;
    EXPECT_TRUE(selector->getNicLoadStats(stats).ok());
    for (const auto& nic : stats) EXPECT_EQ(nic.inflight_bytes, 0u);
    ASSERT_TRUE(transport_.freeSubBatch(batch_).ok());
    EXPECT_EQ(batch_, nullptr);
}

TEST_F(RdmaSliceMetadataLifetimeTest,
       GdrCompletionUsesSliceMetadataAfterTopologyRefresh) {
    constexpr int kSelectedNicId = 1;
    batch_->device_mask = 1ULL << kSelectedNicId;
    ASSERT_TRUE(transport_.submitTransferTasks(batch_, {request_}).ok());
    auto* first = static_cast<RdmaSubBatch*>(batch_)->slice_chain[0];
    ASSERT_NE(first, nullptr);
    const auto first_path =
        RdmaTransportTestPeer::generatePostPath(*workers_, first);
    ASSERT_TRUE(first_path.ok()) << first_path.ToString();
    ASSERT_EQ(first->source_gpu_ordinal, 0);
    ASSERT_EQ(first->target_gpu_ordinal, 0);
    ASSERT_EQ(first->source_dev_id, kSelectedNicId);
    ASSERT_EQ(first->target_dev_id, kSelectedNicId);
    const auto* selected_nic = topology_->getNicEntry(kSelectedNicId);
    ASSERT_NE(selected_nic, nullptr);
    const std::string expected_nic_name = selected_nic->name;

    auto endpoint = std::make_shared<RdmaEndPoint>();
    first->ep_weak_ptr = endpoint;
    auto& worker = RdmaTransportTestPeer::workerContext(*workers_, 0);
    RdmaTransportTestPeer::markPosted(*workers_, worker, first, 1000);
    std::weak_ptr<const SegmentDesc> old_local =
        metadata_->segmentManager().getLocal();
    SegmentDescRef remote_pin;
    ASSERT_TRUE(metadata_->segmentManager()
                    .getRemoteCached(remote_pin, request_.target_id)
                    .ok());
    const std::string expected_machine_id = remote_pin->machine_id;
    std::weak_ptr<const SegmentDesc> old_remote = remote_pin;
    remote_pin.reset();
    // updateLocal publishes a new immutable snapshot even without mutations.
    ASSERT_TRUE(metadata_->segmentManager()
                    .updateLocal([](SegmentDesc&) { return Status::OK(); })
                    .ok());
    publishPeer();
    {
        RdmaTask task;
        task.request = request_;
        RdmaSlice second;
        second.task = &task;
        second.source_addr = request_.source;
        second.target_addr = request_.target_offset;
        second.length = request_.length;
        ASSERT_TRUE(
            RdmaTransportTestPeer::generatePostPath(*workers_, &second).ok());
        RdmaTransportTestPeer::releaseSliceQuota(*workers_, &second, 0, 0);
    }
    EXPECT_TRUE(old_local.expired());
    EXPECT_TRUE(old_remote.expired());
    EXPECT_EQ(first->source_nic_name, expected_nic_name);
    EXPECT_EQ(first->target_nic_name, expected_nic_name);
    ASSERT_NE(first->target_machine_id, nullptr);
    EXPECT_EQ(*first->target_machine_id, expected_machine_id);

    auto& gdr = GdrReachability::instance();
    const int source_gpu = first->source_gpu_ordinal;
    const int target_gpu = first->target_gpu_ordinal;
    for (int i = 0; i < kGdrFailureThreshold; ++i) {
        gdr.reportLocalFailure(expected_nic_name, source_gpu);
        gdr.reportRemoteFailure(expected_machine_id, expected_nic_name,
                                target_gpu);
    }
    EXPECT_FALSE(gdr.localReachable(expected_nic_name, source_gpu));
    EXPECT_FALSE(gdr.remoteReachable(expected_machine_id, expected_nic_name,
                                     target_gpu));
    ibv_wc completion{};
    completion.wr_id = reinterpret_cast<uint64_t>(first);
    completion.status = IBV_WC_SUCCESS;
    RdmaContext context(transport_);
    // A synthetic successful WR owes one completion but is not enqueued on
    // the endpoint; this exercises only the GDR recovery path.
    first->completions_owed.fetch_add(1, std::memory_order_acq_rel);
    RdmaTransportTestPeer::handleCompletion(*workers_, worker, context,
                                            completion, 2000);
    EXPECT_EQ(first->completions_owed.load(std::memory_order_acquire), 0);
    EXPECT_TRUE(gdr.localReachable(expected_nic_name, source_gpu));
    EXPECT_TRUE(gdr.remoteReachable(expected_machine_id, expected_nic_name,
                                    target_gpu));
}

TEST_F(RdmaSliceMetadataLifetimeTest,
       RefreshesRailMappingAfterLocalTopologySnapshotUpdate) {
    batch_->device_mask = 1ULL << 1;
    ASSERT_TRUE(transport_.submitTransferTasks(batch_, {request_}).ok());
    auto* first = static_cast<RdmaSubBatch*>(batch_)->slice_chain[0];
    ASSERT_NE(first, nullptr);
    ASSERT_TRUE(RdmaTransportTestPeer::generatePostPath(*workers_, first).ok());

    SegmentDescRef remote;
    ASSERT_TRUE(metadata_->segmentManager()
                    .getRemoteCached(remote, request_.target_id)
                    .ok());
    const auto machine_id = remote->machine_id;
    const auto* old_local =
        RdmaTransportTestPeer::railLocalTopology(*workers_, machine_id);
    ASSERT_NE(old_local, nullptr);

    ASSERT_TRUE(
        metadata_->segmentManager()
            .updateLocal([](SegmentDesc& segment) {
                auto& topology =
                    std::get<MemorySegmentDesc>(segment.detail).topology;
                topology.nic_list_[0].numa_node = 1;
                return Status::OK();
            })
            .ok());

    RdmaTask task;
    task.request = request_;
    RdmaSlice second;
    second.task = &task;
    second.source_addr = request_.source;
    second.target_addr = request_.target_offset;
    second.length = request_.length;
    ASSERT_TRUE(
        RdmaTransportTestPeer::generatePostPath(*workers_, &second).ok());

    const auto current_local =
        &std::get<MemorySegmentDesc>(
             metadata_->segmentManager().getLocal()->detail)
             .topology;
    EXPECT_NE(RdmaTransportTestPeer::railLocalTopology(*workers_, machine_id),
              old_local);
    EXPECT_EQ(RdmaTransportTestPeer::railLocalTopology(*workers_, machine_id),
              current_local);
    RdmaTransportTestPeer::releaseSliceQuota(*workers_, &second, 0, 0);

    ASSERT_TRUE(
        metadata_->segmentManager()
            .updateLocal([](SegmentDesc& segment) {
                auto& topology =
                    std::get<MemorySegmentDesc>(segment.detail).topology;
                topology.nic_list_[0].numa_node = 0;
                return Status::OK();
            })
            .ok());
    const auto fallback_local =
        &std::get<MemorySegmentDesc>(
             metadata_->segmentManager().getLocal()->detail)
             .topology;
    ASSERT_NE(fallback_local, current_local);

    RdmaSlice fallback;
    fallback.task = &task;
    fallback.source_addr = request_.source;
    fallback.target_addr = request_.target_offset;
    fallback.length = request_.length;
    fallback.retry_count = 1;
    ASSERT_TRUE(
        RdmaTransportTestPeer::generatePostPath(*workers_, &fallback).ok());
    EXPECT_EQ(RdmaTransportTestPeer::railLocalTopology(*workers_, machine_id),
              fallback_local);
    RdmaTransportTestPeer::releaseSliceQuota(*workers_, &fallback, 0, 0);
}

bool waitBatchDone(TransferEngine& engine, BatchID batch) {
    TransferStatus status;
    for (int i = 0; i < 10000; ++i) {
        auto result = engine.getTransferStatus(batch, status);
        if (!result.ok() || status.s == TransferStatusEnum::FAILED)
            return false;
        if (status.s == TransferStatusEnum::COMPLETED) return true;
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return false;
}

TEST(RdmaParamsTest, CompatibilityInputsAreReportedOnlyWhenObserved) {
    using Peer = RdmaTransportTestPeer;
    const auto& keys = TentConfigKeys::all();
    for (bool observed : {false, true}) {
        RdmaTransport transport;
        Peer::bindTopology(transport, std::make_shared<Topology>());
        auto config = transport.config();
        config->set(keys.rdma_qp_mul_factor.path, 8);
        config->set(keys.rdma_num_cq_list.path, -1);
        config->set(keys.rdma_num_workers.path, "bad");
        config->set(keys.rdma_smart_scheduling.path, true);
        config->set(keys.rdma_signal_interval.path, 256);
        config->set(keys.rdma_data_qp_count.path, 9999);
        ConfigResolver resolver;
        if (observed) {
            ASSERT_TRUE(resolver.prepare(*config).ok());
        }
        ASSERT_TRUE(Peer::parseSettings(transport, resolver).ok());
        EXPECT_EQ(Peer::params(transport)->num_lanes, 8);
        Peer::recordSettings(transport, resolver);
        const auto settings =
            json::parse(resolver.freezeReport()).at("settings");
        const std::string path = "mooncake.tent.transports.rdma.";
        EXPECT_EQ(settings.at(path + "endpoint.data_qp_count").at("effective"),
                  8);
        EXPECT_EQ(
            settings.at(path + "endpoint.signal_interval").at("effective"),
            128);
        EXPECT_EQ(settings.at(path + "enable_smart_scheduling").at("effective"),
                  true);
        if (!observed) {
            EXPECT_FALSE(settings.contains(path + "endpoint.qp_mul_factor"));
            EXPECT_FALSE(settings.contains(path + "device.num_cq_list"));
            EXPECT_FALSE(settings.contains(path + "workers.num_workers"));
            continue;
        }
        EXPECT_EQ(resolver.resolved(keys.rdma_qp_mul_factor), 8);
        EXPECT_EQ(resolver.resolved(keys.rdma_num_cq_list), -1);
        EXPECT_FALSE(resolver.resolved(keys.rdma_num_workers));
        const auto& qp = settings.at(path + "endpoint.qp_mul_factor");
        EXPECT_EQ(qp.at("effective"), 8);
        EXPECT_FALSE(qp.contains("history"));
        EXPECT_EQ(settings.at(path + "device.num_cq_list").at("resolved"), -1);
        const auto& workers = settings.at(path + "workers.num_workers");
        EXPECT_TRUE(workers.at("resolved").is_null());
        EXPECT_EQ(workers.at("reason"), "inactive");
        EXPECT_EQ(workers.at("history").at(0).at("value"), "bad");
    }
}

TEST(RdmaParamsTest, DefaultsKeepLaneCountsAligned) {
    RdmaParams params;

    EXPECT_EQ(params.num_lanes, 6);
    EXPECT_EQ(params.device.num_cq_list, params.num_lanes);
    EXPECT_EQ(params.endpoint.qp_mul_factor, params.num_lanes);
    EXPECT_EQ(params.workers.num_workers, params.num_lanes);
    EXPECT_EQ(params.endpoint.path_mtu, IBV_MTU_4096);
}

// Slice timeouts subtract two of these timestamps. A wall-clock step between
// them must not change the result, so they come from the monotonic clock.
TEST(RdmaSliceClockTest, TimestampsComeFromTheMonotonicClock) {
    auto monotonic_ns = [] {
        struct timespec ts;
        clock_gettime(CLOCK_MONOTONIC, &ts);
        return int64_t{ts.tv_sec} * 1000000000 + ts.tv_nsec;
    };
    const int64_t before = monotonic_ns();
    const int64_t now = getCurrentTimeInNano();
    const int64_t after = monotonic_ns();
    EXPECT_GE(now, before);
    EXPECT_LE(now, after);
}

TEST(RdmaSubBatchTest, ReportsTaskCount) {
    RdmaSubBatch batch;
    batch.max_size = 8;

    EXPECT_EQ(batch.size(), 0);
    batch.task_list.push_back(nullptr);
    batch.task_list.push_back(nullptr);
    EXPECT_EQ(batch.size(), 2);
}

TEST(DeviceSelectorTest, PerSliceAllocationHonorsPolicy) {
    auto topology = topologyWithRdmaNics(3);

    {
        DeviceSelector selector;
        ASSERT_TRUE(selector.loadTopology(topology).ok());
        int chosen_device = -1;
        ASSERT_TRUE(
            selector
                .allocate(4096, "cpu:0", chosen_device, PRIO_HIGH, 1ULL << 1)
                .ok());
        EXPECT_EQ(chosen_device, 1);
    }

    {
        DeviceSelector selector;
        ASSERT_TRUE(selector.loadTopology(topology).ok());
        auto params = selector.getSchedulingParams();
        params.device_base_priorities = {0, 1, 2};
        params.local_rotation_interval_us = 0;
        params.numa_tier_weights[0] = 1.0;
        params.numa_tier_weights[1] = 1.0;
        params.numa_tier_weights[2] = 1.0;
        params.score_jitter_range = 0.0;
        selector.setSchedulingParams(params);

        int chosen_device = -1;
        ASSERT_TRUE(selector
                        .allocate(4096, "cpu:0", chosen_device, PRIO_LOW,
                                  (1ULL << 1) | (1ULL << 2))
                        .ok());
        EXPECT_EQ(chosen_device, 2);
    }
}

class RdmaPeerRailAllocationTest : public ::testing::TestWithParam<bool> {
   protected:
    void SetUp() override {
        topology_ = topologyWithRdmaNics(2);
        auto second_memory = *topology_->getMemEntry(0);
        second_memory.name = "cpu:1";
        second_memory.device_list[0] = {0};
        topology_->mem_list_.push_back(second_memory);
        auto wildcard = *topology_->getMemEntry(0);
        wildcard.name = kWildcardLocation;
        topology_->mem_list_.push_back(wildcard);
        RdmaTransportTestPeer::bindTopology(transport_, topology_);
        metadata_ = std::make_shared<ControlService>("p2p", "", nullptr);
        RdmaTransportTestPeer::bindMetadata(transport_, metadata_);
        uint16_t local_port = 0;
        ASSERT_TRUE(metadata_->start(local_port).ok());
        ASSERT_TRUE(metadata_->segmentManager()
                        .updateLocal([&](SegmentDesc& segment) {
                            segment.type = SegmentType::Memory;
                            segment.machine_id = "allocation-test";
                            segment.rpc_server_addr =
                                "127.0.0.1:" + std::to_string(local_port);
                            auto& memory =
                                std::get<MemorySegmentDesc>(segment.detail);
                            memory.topology = *topology_;
                            BufferDesc buffer;
                            buffer.addr =
                                reinterpret_cast<uint64_t>(buffer_.data());
                            buffer.length = buffer_.size();
                            buffer.location = "cpu:0";
                            memory.buffers = {buffer};
                            return Status::OK();
                        })
                        .ok());
        workers_ = &RdmaTransportTestPeer::prepareAllocation(
            transport_,
            R"({"all":[{"local":"mlx5_1","remote":"mlx5_1"}],
                "direct":[{"local":"mlx5_1","remote":"mlx5_1"}]})");
        workers_->getDeviceSelector()->setSmartSelection(GetParam());
        ASSERT_TRUE(transport_.allocateSubBatch(batch_, 1).ok());
        request_.opcode = Request::WRITE;
        request_.source = buffer_.data();
        request_.target_offset = reinterpret_cast<uint64_t>(buffer_.data());
        request_.length = buffer_.size();
        peer_ = std::make_shared<ControlService>("p2p", "", nullptr);
        uint16_t port = 0;
        ASSERT_TRUE(peer_->start(port).ok());
        peer_name_ = "127.0.0.1:" + std::to_string(port);
        publishPeer();
        ASSERT_TRUE(metadata_->segmentManager()
                        .openRemote(request_.target_id, peer_name_)
                        .ok());
    }

    void TearDown() override {
        if (batch_) {
            for (auto* first :
                 static_cast<RdmaSubBatch*>(batch_)->slice_chain) {
                for (auto* slice = first; slice; slice = slice->next) {
                    RdmaTransportTestPeer::releaseSliceQuota(*workers_, slice,
                                                             0, 0);
                    slice->task->deref();
                }
            }
            EXPECT_TRUE(transport_.freeSubBatch(batch_).ok());
        }
        if (workers_) {
            std::vector<NicLoadStats> stats;
            EXPECT_TRUE(
                workers_->getDeviceSelector()->getNicLoadStats(stats).ok());
            for (const auto& nic : stats) EXPECT_EQ(nic.inflight_bytes, 0u);
            RdmaTransportTestPeer::destroyWorkerContexts(*workers_);
        }
    }

    void publishPeer() {
        ASSERT_TRUE(peer_->segmentManager()
                        .updateLocal([&](SegmentDesc& segment) {
                            segment = *metadata_->segmentManager().getLocal();
                            segment.name = peer_name_;
                            segment.rpc_server_addr = peer_name_;
                            segment.machine_id = "different-machine";
                            return Status::OK();
                        })
                        .ok());
        metadata_->segmentManager().invalidateRemote(request_.target_id);
    }

    RdmaTransport transport_;
    std::shared_ptr<Topology> topology_;
    std::shared_ptr<ControlService> metadata_;
    std::shared_ptr<ControlService> peer_;
    std::string peer_name_;
    Workers* workers_ = nullptr;
    Transport::SubBatchRef batch_ = nullptr;
    Request request_{};
    std::vector<char> buffer_ = std::vector<char>(16 * 4096);
};

TEST_P(RdmaPeerRailAllocationTest, AggregateExcludesUnpairedLocalNic) {
    ASSERT_TRUE(transport_.submitTransferTasks(batch_, {request_}).ok());
    size_t count = 0;
    for (auto* first : static_cast<RdmaSubBatch*>(batch_)->slice_chain) {
        for (auto* slice = first; slice; slice = slice->next) {
            EXPECT_EQ(slice->source_dev_id, 1);
            ++count;
        }
    }
    EXPECT_EQ(count, 16u);
}

TEST_P(RdmaPeerRailAllocationTest, LazyAllocationDoesNotNeedRailFallback) {
    request_.length = 4096;
    // Baseline round-robin must attempt each NIC without peer filtering.
    for (int i = 0; i < 2; ++i) {
        RdmaTask task;
        task.request = request_;
        RdmaSlice slice;
        slice.task = &task;
        slice.source_addr = request_.source;
        slice.target_addr = request_.target_offset;
        slice.length = request_.length;
        EXPECT_TRUE(
            RdmaTransportTestPeer::selectInitial(*workers_, slice).ok());
        EXPECT_EQ(slice.source_dev_id, 1);
        EXPECT_EQ(slice.last_fallback_idx, -1);
        RdmaTransportTestPeer::releaseSliceQuota(*workers_, &slice, 0, 0);
    }
}

TEST_P(RdmaPeerRailAllocationTest, EmptyPolicyIntersectionNeverAllocates) {
    batch_->device_mask = 1ULL;
    ASSERT_TRUE(transport_.submitTransferTasks(batch_, {request_}).ok());
    for (auto* first : static_cast<RdmaSubBatch*>(batch_)->slice_chain) {
        for (auto* slice = first; slice; slice = slice->next) {
            EXPECT_EQ(slice->source_dev_id, -1);
            EXPECT_FALSE(
                RdmaTransportTestPeer::selectInitial(*workers_, *slice).ok());
            EXPECT_EQ(slice->charged_dev, -1);
        }
    }
}

TEST_P(RdmaPeerRailAllocationTest, CoalescedRegionsUseSliceSpecificCandidates) {
    ASSERT_TRUE(
        metadata_->segmentManager()
            .updateLocal([&](SegmentDesc& segment) {
                auto& buffer =
                    std::get<MemorySegmentDesc>(segment.detail).buffers[0];
                buffer.regions = {{buffer_.size() / 2, "cpu:0"},
                                  {buffer_.size() / 2, "cpu:1"}};
                return Status::OK();
            })
            .ok());
    publishPeer();
    ASSERT_TRUE(transport_.submitTransferTasks(batch_, {request_}).ok());
    size_t index = 0;
    for (auto* first : static_cast<RdmaSubBatch*>(batch_)->slice_chain) {
        for (auto* slice = first; slice; slice = slice->next, ++index) {
            EXPECT_EQ(slice->source_dev_id, -1);
            auto status =
                RdmaTransportTestPeer::selectInitial(*workers_, *slice);
            if (index < 8) {
                EXPECT_TRUE(status.ok());
                EXPECT_EQ(slice->source_dev_id, 1);
                EXPECT_EQ(slice->last_fallback_idx, -1);
            } else {
                EXPECT_FALSE(status.ok());
                EXPECT_EQ(slice->charged_dev, -1);
            }
        }
    }
    EXPECT_EQ(index, 16u);
}

TEST_P(RdmaPeerRailAllocationTest, AggregateCacheRefreshesChangedTopology) {
    // Populate the static cache, then publish a new snapshot that removes the
    // only configured remote NIC. The selector itself remains unchanged.
    std::vector<int> devices;
    ASSERT_TRUE(workers_->allocateDevices(request_, 16, 4096, 0, devices)
                    .IsDeviceNotFound());
    ASSERT_TRUE(
        metadata_->segmentManager()
            .updateLocal([](SegmentDesc& segment) {
                auto& topology =
                    std::get<MemorySegmentDesc>(segment.detail).topology;
                topology.nic_list_[1].name = "replacement-nic";
                return Status::OK();
            })
            .ok());
    publishPeer();
    EXPECT_FALSE(
        workers_->allocateDevices(request_, 16, 4096, ~0ULL, devices).ok());
    EXPECT_TRUE(devices.empty());
}

TEST_P(RdmaPeerRailAllocationTest, SameHostLoopbackRemainsEligible) {
    request_.target_id = LOCAL_SEGMENT_ID;
    batch_->device_mask = 1ULL;
    ASSERT_TRUE(transport_.submitTransferTasks(batch_, {request_}).ok());
    for (auto* first : static_cast<RdmaSubBatch*>(batch_)->slice_chain) {
        for (auto* slice = first; slice; slice = slice->next) {
            EXPECT_EQ(slice->source_dev_id, 0);
            EXPECT_TRUE(
                RdmaTransportTestPeer::selectInitial(*workers_, *slice).ok());
            EXPECT_EQ(slice->source_dev_id, 0);
            EXPECT_EQ(slice->target_dev_id, 0);
        }
    }
}

TEST_P(RdmaPeerRailAllocationTest, UnknownRegionKeepsWildcardTopologyFallback) {
    ASSERT_TRUE(
        metadata_->segmentManager()
            .updateLocal([&](SegmentDesc& segment) {
                auto& buffer =
                    std::get<MemorySegmentDesc>(segment.detail).buffers[0];
                buffer.regions = {{buffer_.size(), "cpu:99"}};
                return Status::OK();
            })
            .ok());
    publishPeer();
    ASSERT_TRUE(transport_.submitTransferTasks(batch_, {request_}).ok());
    for (auto* first : static_cast<RdmaSubBatch*>(batch_)->slice_chain) {
        for (auto* slice = first; slice; slice = slice->next) {
            EXPECT_EQ(slice->source_dev_id, 1);
            // Also check lazy allocation uses the same resolved wildcard.
            RdmaTransportTestPeer::releaseSliceQuota(*workers_, slice, 0, 0);
            slice->source_dev_id = -1;
            EXPECT_TRUE(
                RdmaTransportTestPeer::selectInitial(*workers_, *slice).ok());
            EXPECT_EQ(slice->source_dev_id, 1);
        }
    }
}

TEST_P(RdmaPeerRailAllocationTest,
       UnknownTargetLocationHonorsTierTwoRailMapping) {
    // An unknown target location resolves to the wildcard memory entry. The
    // selected local NIC is mlx5_1 and its configured peer is mlx5_1, which is
    // listed only in Tier 2. Initial selection must preserve that rail pair
    // rather than randomly choosing mlx5_0 from Tier 1.
    ASSERT_TRUE(
        peer_->segmentManager()
            .updateLocal([](SegmentDesc& segment) {
                auto& memory = std::get<MemorySegmentDesc>(segment.detail);
                auto wildcard_id = memory.topology.getMemId(kWildcardLocation);
                if (wildcard_id < 0)
                    return Status::DeviceNotFound(
                        "wildcard topology entry missing" LOC_MARK);
                auto& wildcard = memory.topology.mem_list_[wildcard_id];
                wildcard.device_list[0] = {0};
                wildcard.device_list[1].clear();
                wildcard.device_list[Topology::DevicePriorityRanks - 1] = {1};
                for (auto& buffer : memory.buffers)
                    buffer.location = kWildcardLocation;
                return Status::OK();
            })
            .ok());
    metadata_->segmentManager().invalidateRemote(request_.target_id);

    RdmaTransportTestPeer::setRailTopology(
        *workers_,
        R"({"all":[{"local":"mlx5_1","remote":"mlx5_0"},
                    {"local":"mlx5_1","remote":"mlx5_1"}],
            "direct":[{"local":"mlx5_1","remote":"mlx5_1"}]})");

    request_.length = 4096;
    ASSERT_TRUE(transport_.submitTransferTasks(batch_, {request_}).ok());
    for (auto* first : static_cast<RdmaSubBatch*>(batch_)->slice_chain) {
        for (auto* slice = first; slice; slice = slice->next) {
            ASSERT_TRUE(
                RdmaTransportTestPeer::selectInitial(*workers_, *slice).ok());
            EXPECT_EQ(slice->source_dev_id, 1);
            EXPECT_EQ(slice->target_dev_id, 1);
        }
    }
}

INSTANTIATE_TEST_SUITE_P(SchedulingModes, RdmaPeerRailAllocationTest,
                         ::testing::Bool());

// Retiring an endpoint moves its data QPs to ERR and flushes in-flight
// transfers, so a notify completion error may only do that when it can mean the
// peer or the path is gone. The notify QP owns its buffers, MRs and CQ, so a
// local WQE/MR fault says nothing about the data path.
TEST(RdmaNotifyFaultTriageTest, LocalNotifyFaultsKeepTheDataPath) {
    using Action = RdmaTransportTestPeer::NotifyAction;
    const auto classify = &RdmaTransportTestPeer::classifyNotifyCompletion;

    EXPECT_EQ(classify(IBV_WC_LOC_LEN_ERR, true, true),
              Action::DisableNotification);
    EXPECT_EQ(classify(IBV_WC_LOC_QP_OP_ERR, true, true),
              Action::DisableNotification);
    EXPECT_EQ(classify(IBV_WC_LOC_PROT_ERR, true, true),
              Action::DisableNotification);
    EXPECT_EQ(classify(IBV_WC_LOC_ACCESS_ERR, true, true),
              Action::DisableNotification);
    EXPECT_EQ(classify(IBV_WC_MW_BIND_ERR, true, true),
              Action::DisableNotification);
}

TEST(RdmaNotifyFaultTriageTest, PathAndPeerFaultsRetireTheEndpoint) {
    using Action = RdmaTransportTestPeer::NotifyAction;
    const auto classify = &RdmaTransportTestPeer::classifyNotifyCompletion;

    // A restarted peer surfaces here, and the endpoint has to be retired for
    // the next getEndpoint() to rebuild it with a live notify QP.
    EXPECT_EQ(classify(IBV_WC_RETRY_EXC_ERR, true, true),
              Action::RetireEndpoint);
    EXPECT_EQ(classify(IBV_WC_REM_OP_ERR, true, true), Action::RetireEndpoint);
    EXPECT_EQ(classify(IBV_WC_REM_ACCESS_ERR, true, true),
              Action::RetireEndpoint);
    EXPECT_EQ(classify(IBV_WC_REM_INV_REQ_ERR, true, true),
              Action::RetireEndpoint);
    EXPECT_EQ(classify(IBV_WC_FATAL_ERR, true, true), Action::RetireEndpoint);
    // Nothing put this QP in ERR on our side, so the peer or the path did.
    EXPECT_EQ(classify(IBV_WC_WR_FLUSH_ERR, true, true),
              Action::RetireEndpoint);
}

// A bootstrap RPC that failed says the peer's control plane is not answering,
// so a notification must not be handed to the RPC fallback: that would only
// wait out a second RPC timeout on the thread that polls the batch.
TEST(RdmaNotifyFaultTriageTest, BootstrapRpcFailureNotEligibleForFallback) {
    const Status mapped = RdmaTransportTestPeer::notifyStatusForEndpointFailure(
        Status::RpcServiceError("Failed to call RPC function"));
    EXPECT_TRUE(mapped.IsRpcServiceError()) << mapped.ToString();
    EXPECT_NE(mapped.message().find("Failed to call RPC function"),
              std::string_view::npos);
}

// Every other reason getEndpoint() comes back empty - no enabled context,
// allocation, QP setup, a stale segment - leaves the control plane reachable,
// so the engine may still deliver over RPC.
TEST(RdmaNotifyFaultTriageTest, OtherEndpointFailuresStayEligible) {
    const Status failures[] = {
        Status::InternalError("Failed to configure RDMA endpoint"),
        Status::DeviceNotFound("No enabled RDMA context"),
        Status::InvalidArgument("Missing peer GID in bootstrap"),
        Status::NeedsRefreshCache("Empty target segment or device name"),
    };
    for (const auto& failure : failures) {
        const Status mapped =
            RdmaTransportTestPeer::notifyStatusForEndpointFailure(failure);
        EXPECT_TRUE(mapped.IsDeviceNotFound())
            << failure.ToString() << " -> " << mapped.ToString();
    }
}

TEST(RdmaNotifyFaultTriageTest, TeardownFlushesStayQuiet) {
    using Action = RdmaTransportTestPeer::NotifyAction;
    const auto classify = &RdmaTransportTestPeer::classifyNotifyCompletion;

    // Every WR still posted on a retiring endpoint's notify QP flushes.
    // Reporting each one floods the log and re-triggers teardown.
    EXPECT_EQ(classify(IBV_WC_WR_FLUSH_ERR, true, false), Action::SkipSilently);
    EXPECT_EQ(classify(IBV_WC_WR_FLUSH_ERR, false, false),
              Action::SkipSilently);
    // A real fault surfacing after the endpoint is gone has nothing left to
    // act on.
    EXPECT_EQ(classify(IBV_WC_RETRY_EXC_ERR, false, false), Action::ReportOnly);
    // The notify QP stays published while the endpoint retires, so a real
    // fault can still arrive on a not-ready endpoint: it is triaged as on any
    // other live endpoint, and only flushes are skipped.
    EXPECT_EQ(classify(IBV_WC_RETRY_EXC_ERR, true, false),
              Action::RetireEndpoint);
    EXPECT_EQ(classify(IBV_WC_LOC_LEN_ERR, true, false),
              Action::DisableNotification);
}

// context_set_ is subscripted by NicID, so it must keep one slot per NIC even
// when a device is skipped. It used to push_back only on the success path,
// compacting the array so a later dev_id named the wrong RNIC or ran off it.
void expectInertContextPerNic(const RdmaContextSet& contexts, size_t expected) {
    ASSERT_EQ(contexts.size(), expected);
    for (size_t i = 0; i < contexts.size(); ++i) {
        ASSERT_NE(contexts[i], nullptr) << "slot " << i << " must be occupied";
        EXPECT_NE(contexts[i]->status(), RdmaContext::DEVICE_ENABLED)
            << "slot " << i << " must not report itself usable";
        // Inert contexts must stay safe for the whole-list consumers.
        EXPECT_EQ(contexts[i]->cq(0), nullptr);
        EXPECT_EQ(contexts[i]->notifyCq(), nullptr);
        EXPECT_LT(contexts[i]->eventFd(), 0);
        EXPECT_EQ(contexts[i]->nativeContext(), nullptr);
        // construct() sets device_name_ before it can fail, so an empty name
        // is what tells a fresh placeholder from a kept half-built context.
        EXPECT_TRUE(contexts[i]->name().empty())
            << "slot " << i << " kept a half-built context for "
            << contexts[i]->name();
    }
}

// Non-RDMA entries are skipped before construct() is ever called, so this runs
// without libibverbs devices.
TEST(RdmaNicIndexAlignmentTest, ContextSetKeepsOneSlotPerNonRdmaNic) {
    auto topology = std::make_shared<Topology>();
    ASSERT_TRUE(topology
                    ->parse(R"({"nics":[
                        {"name":"mc-tcp-0","type":1,"numa_node":0},
                        {"name":"mc-unknown-1","type":2,"numa_node":0},
                        {"name":"mc-tcp-2","type":1,"numa_node":0}]})")
                    .ok());
    ASSERT_EQ(topology->getNicCount(), static_cast<size_t>(3));

    RdmaTransport transport;
    RdmaTransportTestPeer::bindTopology(transport, topology);

    EXPECT_EQ(RdmaTransportTestPeer::initializeContexts(transport),
              static_cast<size_t>(0));
    expectInertContextPerNic(RdmaTransportTestPeer::contextSet(transport),
                             topology->getNicCount());
}

// monitorThread()'s 1 Hz tick walks every slot. An inert context never built
// an endpoint store, so an unguarded endpointStore()->reclaim() would crash --
// and only on the first heartbeat, well after startup.
TEST(RdmaNicIndexAlignmentTest, ReclaimTickSkipsInertContexts) {
    auto topology = std::make_shared<Topology>();
    ASSERT_TRUE(topology
                    ->parse(R"({"nics":[
                        {"name":"mc-tcp-0","type":1,"numa_node":0},
                        {"name":"mc-unknown-1","type":2,"numa_node":0}]})")
                    .ok());

    RdmaTransport transport;
    RdmaTransportTestPeer::bindTopology(transport, topology);
    ASSERT_EQ(RdmaTransportTestPeer::initializeContexts(transport),
              static_cast<size_t>(0));

    // Precondition that makes the unguarded call fatal.
    for (const auto& context : RdmaTransportTestPeer::contextSet(transport)) {
        ASSERT_EQ(context->endpointStore(), nullptr);
    }

    RdmaTransportTestPeer::reclaimEndpoints(transport);
}

// The construct()-failure branch. Runs on any host: this binary links
// libibverbs directly, so IbvLoader's dlclose does not unmap it.
TEST(RdmaNicIndexAlignmentTest, ContextSetKeepsOneSlotWhenConstructFails) {
    // Device names that resolve to no real RNIC, so construct() fails on any
    // host, with a non-RDMA entry in the middle to offset the indexes.
    auto topology = std::make_shared<Topology>();
    ASSERT_TRUE(topology
                    ->parse(R"({"nics":[
                        {"name":"mc-absent-rnic-0","type":0,"numa_node":0},
                        {"name":"mc-tcp-1","type":1,"numa_node":0},
                        {"name":"mc-absent-rnic-2","type":0,"numa_node":0}]})")
                    .ok());
    ASSERT_EQ(topology->getNicCount(), static_cast<size_t>(3));

    RdmaTransport transport;
    RdmaTransportTestPeer::bindTopology(transport, topology);

    EXPECT_EQ(RdmaTransportTestPeer::initializeContexts(transport),
              static_cast<size_t>(0));
    expectInertContextPerNic(RdmaTransportTestPeer::contextSet(transport),
                             topology->getNicCount());
}

// A NIC whose construct() failed is still an RDMA entry in the topology, so
// loadTopology() gives it a DeviceSelector slot. Workers must mark it
// unavailable: it can carry no traffic, so it must be neither a selection
// candidate nor part of the aggregate bandwidth the admission queue reads --
// the configured default speed is for usable NICs only.
TEST(RdmaNicIndexAlignmentTest, FailedContextIsUnavailableToSelector) {
    auto topology = std::make_shared<Topology>();
    ASSERT_TRUE(topology
                    ->parse(R"({"nics":[
                        {"name":"mc-tcp-0","type":1,"numa_node":0},
                        {"name":"mc-absent-rnic-1","type":0,"numa_node":0}]})")
                    .ok());

    RdmaTransport transport;
    RdmaTransportTestPeer::bindTopology(transport, topology);
    ASSERT_EQ(RdmaTransportTestPeer::initializeContexts(transport),
              static_cast<size_t>(0));

    auto workers = RdmaTransportTestPeer::makeWorkers(transport);
    auto* selector = workers->getDeviceSelector();
    ASSERT_NE(selector, nullptr);
    EXPECT_FALSE(selector->isDeviceAvailable(1));
    // Nothing usable: no bandwidth to predict with, rather than 400G of it.
    EXPECT_LT(selector->getAggregateEwmaBandwidth(), 0.0);
}

// refreshPortAttributes() is called from the monitor thread on port events.
// On a slot that never opened a device it must fail cleanly and leave the
// (zero) speed alone rather than touch a null ibv_context.
// Port events carry the port they concern, and a device's async fd delivers
// events for every port of that device. A context opens exactly one port, so
// an event for another port must not touch its availability. These run on an
// inert context: pause()/resume() are no-ops there and the decision under
// test is the selector flip.
class RdmaContextEventTest : public ::testing::Test {
   protected:
    void SetUp() override {
        topology_ = std::make_shared<Topology>();
        ASSERT_TRUE(topology_
                        ->parse(R"({"nics":[
                            {"name":"mc-tcp-0","type":1,"numa_node":0},
                            {"name":"mc-absent-rnic-1","type":0,"numa_node":0}]})")
                        .ok());
        RdmaTransportTestPeer::bindTopology(transport_, topology_);
        ASSERT_EQ(RdmaTransportTestPeer::initializeContexts(transport_), 0u);
        workers_ = RdmaTransportTestPeer::makeWorkers(transport_);
        selector_ = workers_->getDeviceSelector();
        ASSERT_NE(selector_, nullptr);
        // Init marked the failed context unavailable; pretend it recovered so
        // the flips below are observable.
        ASSERT_TRUE(selector_->setDeviceAvailable(kDev, true).ok());
    }

    RdmaContext& context() {
        return *RdmaTransportTestPeer::contextSet(transport_)[kDev];
    }

    void fire(ibv_event_type type, int port_num) {
        ibv_async_event event{};
        event.event_type = type;
        event.element.port_num = port_num;
        RdmaTransportTestPeer::applyContextEvent(*workers_, kDev, context(),
                                                 event);
    }

    int ourPort() { return context().portNum(); }
    int otherPort() { return ourPort() + 1; }

    static constexpr int kDev = 1;
    std::shared_ptr<Topology> topology_;
    RdmaTransport transport_;
    std::unique_ptr<Workers> workers_;
    DeviceSelector* selector_ = nullptr;
};

TEST_F(RdmaContextEventTest,
       PortActiveKeepsDeviceUnavailableWhenAddressRefreshFails) {
    fire(IBV_EVENT_PORT_ERR, ourPort());
    EXPECT_FALSE(selector_->isDeviceAvailable(kDev));
    EXPECT_LT(selector_->getAggregateEwmaBandwidth(), 0.0);

    // This fixture deliberately has no usable verbs context. PORT_ACTIVE must
    // not re-admit a NIC whose current address cannot be queried. The success
    // path is covered by RdmaAddressRefreshEventTest below.
    fire(IBV_EVENT_PORT_ACTIVE, ourPort());
    EXPECT_FALSE(selector_->isDeviceAvailable(kDev));
    EXPECT_LT(selector_->getAggregateEwmaBandwidth(), 0.0);
}

TEST_F(RdmaContextEventTest, EventsForAnotherPortAreIgnored) {
    fire(IBV_EVENT_PORT_ERR, otherPort());
    EXPECT_TRUE(selector_->isDeviceAvailable(kDev));

    fire(IBV_EVENT_PORT_ERR, ourPort());
    ASSERT_FALSE(selector_->isDeviceAvailable(kDev));
    fire(IBV_EVENT_PORT_ACTIVE, otherPort());
    EXPECT_FALSE(selector_->isDeviceAvailable(kDev));
}

TEST_F(RdmaContextEventTest, DeviceFatalMarksUnavailableRegardlessOfPort) {
    fire(IBV_EVENT_DEVICE_FATAL, otherPort());  // device-scoped: no port
    EXPECT_FALSE(selector_->isDeviceAvailable(kDev));
}

TEST_F(RdmaContextEventTest, CqErrLeavesAvailabilityAlone) {
    fire(IBV_EVENT_CQ_ERR, ourPort());
    EXPECT_TRUE(selector_->isDeviceAvailable(kDev));
}

// ---- how a request is cut into slices ------------------------------------

// Walk a plan the way submitTransferTasks() walks it: a block each, and
// whatever is left for the last. Returns the lengths handed out.
std::vector<uint64_t> walkPlan(const RdmaSlicePlan& plan, uint64_t length) {
    std::vector<uint64_t> lengths;
    uint64_t offset = 0;
    for (uint64_t i = 0; i < plan.count; ++i) {
        const uint64_t n =
            (i + 1 == plan.count) ? length - offset : plan.block_size;
        lengths.push_back(n);
        offset += n;
    }
    return lengths;
}

// The whole contract, over a sweep of lengths against both caps: the slices
// cover the request exactly, none is empty, the cap holds, and the block
// stays a whole number of configured blocks.
TEST(RdmaSlicePlanTest, EverySliceCarriesDataAndTheyCoverTheRequest) {
    constexpr uint64_t kBase = 65536;
    for (uint64_t max_slices : {32ul, 64ul}) {
        for (uint64_t length :
             {1ul, 2ul, kBase - 1, kBase, kBase + 1, 3 * kBase, 3 * kBase + 7,
              100 * kBase, 100 * kBase + 1, 160 * kBase, 160 * kBase + 8192,
              1000 * kBase, 1000 * kBase - 1}) {
            const auto plan = planRdmaSlices(length, kBase, max_slices);
            SCOPED_TRACE("length=" + std::to_string(length) +
                         " max=" + std::to_string(max_slices));
            EXPECT_LE(plan.count, max_slices);
            EXPECT_GT(plan.count, 0u);
            EXPECT_EQ(plan.block_size % kBase, 0u);

            const auto lengths = walkPlan(plan, length);
            uint64_t total = 0;
            for (size_t i = 0; i < lengths.size(); ++i) {
                EXPECT_GT(lengths[i], 0u) << "empty slice";
                if (i + 1 < lengths.size()) {
                    EXPECT_EQ(lengths[i], plan.block_size);
                } else {
                    // The last one carries a folded tail at most.
                    EXPECT_LE(lengths[i], 2 * plan.block_size);
                }
                total += lengths[i];
            }
            EXPECT_EQ(total, length);
        }
    }
}

// Under the cap nothing is rounded: blocks are not enlarged unasked.
TEST(RdmaSlicePlanTest, BelowTheCapTheBlockIsTheConfiguredOne) {
    constexpr uint64_t kBase = 65536;
    for (uint64_t blocks = 1; blocks <= 32; ++blocks) {
        const auto exact = planRdmaSlices(blocks * kBase, kBase, 64);
        EXPECT_EQ(exact.block_size, kBase) << "blocks=" << blocks;
        EXPECT_EQ(exact.count, blocks) << "blocks=" << blocks;

        // One byte over is a tail far too short to post on its own, so it
        // joins the slice before it instead of adding one.
        const auto ragged = planRdmaSlices(blocks * kBase + 1, kBase, 64);
        EXPECT_EQ(ragged.block_size, kBase) << "blocks=" << blocks;
        EXPECT_EQ(ragged.count, blocks) << "blocks=" << blocks;
    }
}

// A tail under a quarter block joins the slice before it: one work request
// and one completion saved, and the request still spread over as many
// slices as its size deserves. Reducing the count before choosing the block
// -- what this used to do -- would round the block up to 128 KB instead,
// which both halves the slices and leaves the 8 KB tail on its own anyway.
TEST(RdmaSlicePlanTest, AShortTailJoinsTheSliceBeforeIt) {
    constexpr uint64_t kBase = 65536;
    const uint64_t length = 8 * kBase + 8192;  // 520 KB

    const auto plan = planRdmaSlices(length, kBase, 64);
    EXPECT_EQ(plan.block_size, kBase);  // not widened
    EXPECT_EQ(plan.count, 8u);          // not 9, and not 5

    const auto lengths = walkPlan(plan, length);
    ASSERT_EQ(lengths.size(), 8u);
    EXPECT_EQ(lengths.back(), kBase + 8192);
    for (size_t i = 0; i + 1 < lengths.size(); ++i)
        EXPECT_EQ(lengths[i], kBase);
}

// A tail that is worth a slice of its own keeps one.
TEST(RdmaSlicePlanTest, ALongTailKeepsItsOwnSlice) {
    constexpr uint64_t kBase = 65536;
    const uint64_t length = 8 * kBase + kBase / 2;  // half a block over

    const auto plan = planRdmaSlices(length, kBase, 64);
    EXPECT_EQ(plan.block_size, kBase);
    EXPECT_EQ(plan.count, 9u);
    EXPECT_EQ(walkPlan(plan, length).back(), kBase / 2);
}

// The ratio is the whole policy, so a caller can turn folding off.
TEST(RdmaSlicePlanTest, AZeroRatioNeverFolds) {
    constexpr uint64_t kBase = 65536;
    const uint64_t length = 8 * kBase + 1;

    const auto folded = planRdmaSlices(length, kBase, 64);
    const auto plain = planRdmaSlices(length, kBase, 64, /*merge_ratio=*/0.0);
    EXPECT_EQ(folded.count, 8u);
    EXPECT_EQ(plain.count, 9u);
    EXPECT_EQ(walkPlan(plain, length).back(), 1u);
}

// Folding never empties the plan: two slices whose tail is short become one
// slice holding everything, not zero.
TEST(RdmaSlicePlanTest, FoldingNeverDropsTheLastSlice) {
    constexpr uint64_t kBase = 65536;
    const auto plan = planRdmaSlices(kBase + 1, kBase, 64);
    EXPECT_EQ(plan.count, 1u);
    EXPECT_EQ(walkPlan(plan, kBase + 1).front(), kBase + 1);
}

// The regression: a 10 MB read asks for 64 slices of 160 KB, rounded up to
// 192 KB, and 54 of those cover it. Asking for 64 anyway left ten empty.
TEST(RdmaSlicePlanTest, RoundingUpTheBlockTakesTheSurplusOutOfTheCount) {
    constexpr uint64_t kBase = 65536;
    const auto plan = planRdmaSlices(10ull << 20, kBase, 64);
    EXPECT_EQ(plan.block_size, 3 * kBase);  // 192 KB
    EXPECT_EQ(plan.count, 54u);             // not 64

    // The same shape one cap down, where writes and CUDA sources live.
    const auto write = planRdmaSlices(3ull << 20, kBase, 32);
    EXPECT_EQ(write.block_size, 2 * kBase);  // 128 KB
    EXPECT_EQ(write.count, 24u);             // not 32
}

// Dividing evenly needs no rounding, so the count is the cap -- nothing was
// wasted here before the change either.
TEST(RdmaSlicePlanTest, ArequestThatDividesEvenlyUsesTheWholeCap) {
    constexpr uint64_t kBase = 65536;
    const auto plan = planRdmaSlices(6ull << 20, kBase, 32);
    EXPECT_EQ(plan.block_size, 3 * kBase);  // 192 KB
    EXPECT_EQ(plan.count, 32u);
}

// However large the request, the count stops at the cap and the block grows.
TEST(RdmaSlicePlanTest, TheCapBoundsTheCountAndTheBlockGrowsInstead) {
    constexpr uint64_t kBase = 65536;
    const auto small = planRdmaSlices(1ull << 30, kBase, 32);
    const auto large = planRdmaSlices(1ull << 30, kBase, 64);
    EXPECT_LE(small.count, 32u);
    EXPECT_LE(large.count, 64u);
    EXPECT_GT(small.block_size, large.block_size);
    EXPECT_EQ(small.block_size % kBase, 0u);
    EXPECT_EQ(large.block_size % kBase, 0u);
}

// A zero-length request keeps its one slice; a zero cap or block is treated
// as one rather than dividing by zero.
TEST(RdmaSlicePlanTest, DegenerateInputsStayInRange) {
    constexpr uint64_t kBase = 65536;
    const auto empty = planRdmaSlices(0, kBase, 64);
    EXPECT_EQ(empty.count, 1u);
    EXPECT_EQ(empty.block_size, kBase);

    const auto no_cap = planRdmaSlices(4096, kBase, 0);
    EXPECT_EQ(no_cap.count, 1u);

    const auto no_block = planRdmaSlices(4096, 0, 64);
    EXPECT_GT(no_block.count, 0u);
    EXPECT_LE(no_block.count, 64u);
    EXPECT_EQ(walkPlan(no_block, 4096).size(), no_block.count);
}

// ibv_query_port_speed() exists only in rdma-core >= 62. It must be resolved
// as an optional symbol: present -> non-null, absent -> null, and either way
// the mandatory verbs are still there (an older libibverbs must not lose
// RDMA over it). Compared against a direct dlsym so the expectation is
// whatever this host's library actually has.
TEST(RdmaContextPortSpeedTest, EffectiveSpeedVerbIsOptional) {
    void* lib = dlopen("libibverbs.so.1", RTLD_NOW | RTLD_LOCAL);
    if (!lib) GTEST_SKIP() << "libibverbs.so.1 not loadable";
    const bool host_has_verb = dlsym(lib, "ibv_query_port_speed") != nullptr;
    dlclose(lib);

    const auto& sym = IbvLoader::Instance().sym();
    EXPECT_EQ(sym.ibv_query_port_speed != nullptr, host_has_verb);
    // Mandatory symbols resolve regardless of the optional one.
    EXPECT_NE(sym.ibv_query_port_default, nullptr);
    EXPECT_NE(sym.ibv_open_device, nullptr);
}

// ibv_fork_init() fails with EINVAL once memory is registered, even where
// the kernel makes fork protection unnecessary. The context must report that
// and go on rather than abort the process.
int forkInitFailsWithEinval() { return EINVAL; }

TEST(RdmaContextForkInitTest, FailureIsLoggedNotFatal) {
    IbvSymbols verbs = IbvLoader::Instance().sym();
    verbs.ibv_fork_init = &forkInitFailsWithEinval;
    RdmaContextTestPeer::initForkCompatibility(verbs);
    SUCCEED();
}

// Verbs stand-ins wired through RdmaContextTestPeer::verbs(). Plain function
// pointers, so state lives in one static block.
struct FakePortVerbs {
    ibv_context native{};      // placeholder handle, never dereferenced
    uint8_t active_speed = 0;  // what ibv_query_port reports
    uint8_t active_width = 0;
    ibv_port_state state = IBV_PORT_ACTIVE;
    uint16_t lid = 0;
    int gid_table_len = 8;
    int query_port_rc = 0;
    int query_port_calls = 0;
    int query_port_fail_from = -1;  // fail that call onwards; -1 = never
    ibv_gid gid{};
    int expected_gid_index = 3;
    int query_gid_rc = 0;
    int query_gid_calls = 0;
    uint64_t speed_100mbps = 0;  // what ibv_query_port_speed reports
    int query_speed_rc = 0;
    int query_speed_calls = 0;
};
FakePortVerbs fake_port;

int fakeQueryPort(ibv_context* context, uint8_t, ibv_port_attr* attr) {
    const int call = fake_port.query_port_calls++;
    if (context != &fake_port.native) return EINVAL;
    if (fake_port.query_port_rc) return fake_port.query_port_rc;
    if (fake_port.query_port_fail_from >= 0 &&
        call >= fake_port.query_port_fail_from)
        return EIO;
    *attr = {};
    attr->state = fake_port.state;
    attr->active_speed = fake_port.active_speed;
    attr->active_width = fake_port.active_width;
    attr->lid = fake_port.lid;
    attr->gid_tbl_len = fake_port.gid_table_len;
    return 0;
}

int fakeQueryGid(ibv_context* context, uint8_t, int gid_index, ibv_gid* gid) {
    ++fake_port.query_gid_calls;
    if (context != &fake_port.native ||
        gid_index != fake_port.expected_gid_index)
        return EINVAL;
    if (fake_port.query_gid_rc) {
        errno = fake_port.query_gid_rc;
        return fake_port.query_gid_rc;
    }
    *gid = fake_port.gid;
    return 0;
}

int fakeQueryPortSpeed(ibv_context* context, uint32_t, uint64_t* speed) {
    ++fake_port.query_speed_calls;
    if (context != &fake_port.native) return EINVAL;
    if (fake_port.query_speed_rc) return fake_port.query_speed_rc;
    *speed = fake_port.speed_100mbps;
    return 0;
}

// A context whose port-attribute verbs are the fakes above, "opened" on the
// placeholder device. Exercises refreshPortAttributes()/linkSpeedGbps()
// exactly as the monitor thread does, without an RNIC.
class RdmaContextFakeVerbsTest : public ::testing::Test {
   protected:
    void SetUp() override {
        fake_port = FakePortVerbs{};
        fake_port.active_speed = 128;  // NDR
        fake_port.active_width = 2;    // 4x -> 400 Gbps encoded
        context_ = std::make_unique<RdmaContext>(transport_);
        auto& verbs = RdmaContextTestPeer::verbs(*context_);
        verbs.ibv_query_port_default = fakeQueryPort;
        verbs.ibv_query_gid = fakeQueryGid;
        verbs.ibv_query_port_speed = fakeQueryPortSpeed;
        params_ = std::make_shared<RdmaParams>();
        RdmaContextTestPeer::bindDevice(*context_, &fake_port.native, params_);
    }

    void TearDown() override {
        // The context never owned the placeholder; keep its destructor away
        // from it.
        RdmaContextTestPeer::unbindDevice(*context_);
    }

    RdmaTransport transport_;
    std::unique_ptr<RdmaContext> context_;
    std::shared_ptr<RdmaParams> params_;
};

TEST_F(RdmaContextFakeVerbsTest, EffectiveSpeedPreferredWhenVerbReportsIt) {
    fake_port.speed_100mbps = 2000;  // LAG down to one 200G PF
    ASSERT_EQ(context_->refreshPortAttributes(), 0);
    EXPECT_DOUBLE_EQ(context_->linkSpeedGbps(), 200.0);
    EXPECT_EQ(fake_port.query_speed_calls, 1);
}

// A transient verb failure must not revert a degraded LAG to the higher
// encoded rate: the last known effective speed is held until a query
// succeeds again (a real recovery re-fires PORT_ACTIVE / SPEED_CHANGE).
TEST_F(RdmaContextFakeVerbsTest, EffectiveSpeedHeldWhenVerbFails) {
    fake_port.speed_100mbps = 2000;
    ASSERT_EQ(context_->refreshPortAttributes(), 0);
    ASSERT_DOUBLE_EQ(context_->linkSpeedGbps(), 200.0);
    fake_port.query_speed_rc = EIO;
    ASSERT_EQ(context_->refreshPortAttributes(), 0);
    EXPECT_DOUBLE_EQ(context_->linkSpeedGbps(), 200.0);
    ASSERT_EQ(context_->refreshPortAttributes(), 0);
    EXPECT_DOUBLE_EQ(context_->linkSpeedGbps(), 200.0);
    EXPECT_EQ(context_->effectiveSpeedQueryFailures(), 2u);
    // Recovery at a new speed is picked up again.
    fake_port.query_speed_rc = 0;
    fake_port.speed_100mbps = 4000;
    ASSERT_EQ(context_->refreshPortAttributes(), 0);
    EXPECT_DOUBLE_EQ(context_->linkSpeedGbps(), 400.0);
    EXPECT_EQ(context_->effectiveSpeedQueryFailures(), 2u);
}

// A verb that succeeds but reports 0 means "nothing to say", not a failure:
// the encodings decide, as when the verb is absent.
TEST_F(RdmaContextFakeVerbsTest, EncodedRateWhenVerbReportsZero) {
    fake_port.speed_100mbps = 2000;
    ASSERT_EQ(context_->refreshPortAttributes(), 0);
    ASSERT_DOUBLE_EQ(context_->linkSpeedGbps(), 200.0);
    fake_port.speed_100mbps = 0;
    ASSERT_EQ(context_->refreshPortAttributes(), 0);
    EXPECT_DOUBLE_EQ(context_->linkSpeedGbps(), 400.0);
    EXPECT_EQ(context_->effectiveSpeedQueryFailures(), 0u);
}

TEST_F(RdmaContextFakeVerbsTest, EncodedRateWhenVerbAbsent) {
    fake_port.speed_100mbps = 2000;
    RdmaContextTestPeer::verbs(*context_).ibv_query_port_speed = nullptr;
    ASSERT_EQ(context_->refreshPortAttributes(), 0);
    EXPECT_DOUBLE_EQ(context_->linkSpeedGbps(), 400.0);
    EXPECT_EQ(fake_port.query_speed_calls, 0);
}

TEST_F(RdmaContextFakeVerbsTest, RefreshSeesRenegotiatedLink) {
    ASSERT_EQ(context_->refreshPortAttributes(), 0);
    ASSERT_DOUBLE_EQ(context_->linkSpeedGbps(), 400.0);
    fake_port.active_speed = 32;  // came back as EDR 4x
    ASSERT_EQ(context_->refreshPortAttributes(), 0);
    EXPECT_DOUBLE_EQ(context_->linkSpeedGbps(), 100.0);
}

TEST_F(RdmaContextFakeVerbsTest, RefreshFailsCleanlyWhenQueryPortFails) {
    ASSERT_EQ(context_->refreshPortAttributes(), 0);
    fake_port.query_port_rc = EIO;
    fake_port.active_speed = 32;
    EXPECT_EQ(context_->refreshPortAttributes(), -1);
    EXPECT_DOUBLE_EQ(context_->linkSpeedGbps(), 400.0);  // cached values kept
}

// ---- enable() over a whole stand-in RNIC ---------------------------------

// Every verb enable() walks, with counters for what is currently held and a
// switch to fail one step, so a test can cut enable() short anywhere and
// assert that whatever it had already acquired was given back. The fds are
// real: enable() puts the async fd and every completion-channel fd into an
// epoll set.
struct FakeRnic {
    // Two live contexts each need a data channel and a notification channel.
    static constexpr int kChannels = 4;
    static constexpr int kCqs = 8;
    static constexpr const char* kName = "mc-fake-rnic-0";

    ibv_device device{};
    ibv_device* device_list[1] = {nullptr};
    ibv_context native{};
    ibv_pd pd{};
    ibv_comp_channel channel[kChannels]{};
    ibv_cq cq[kCqs]{};

    // What the device reports.
    int phys_port_cnt = 1;
    int max_cqe = 4096;
    int max_qp_wr = 1024;
    ibv_mtu active_mtu = IBV_MTU_1024;
    ibv_port_state port_state = IBV_PORT_ACTIVE;
    uint64_t effective_speed_100mbps = 0;

    // Where to fail; false / -1 means "never".
    bool fail_open_device = false;
    bool fail_query_device = false;
    bool no_valid_gid = false;  // every GID entry unreadable
    bool fail_alloc_pd = false;
    int fail_comp_channel_at = -1;  // index of the create call that fails
    int fail_create_cq_at = -1;     // data CQs first, notification CQ last
    int fail_query_port_from = -1;  // that call onwards

    // Attempts, so a test can say how far enable() got.
    int list_calls = 0;
    int free_list_calls = 0;
    int open_attempts = 0;
    int alloc_pd_attempts = 0;
    int channel_attempts = 0;
    int cq_attempts = 0;
    int query_port_calls = 0;
    int query_speed_calls = 0;

    // Held right now: every one must be back to zero once enable() has
    // failed or disable() has run.
    int devices_open = 0;
    int pds_open = 0;
    int channels_open = 0;
    int cqs_open = 0;

    int notify_cq_arms = 0;
    int cq_event_acks = 0;
    int req_notify_rc = 0;
    ibv_comp_channel* cq_channel[kCqs] = {};
};
FakeRnic fake_rnic;

ibv_device** fakeGetDeviceList(int* num_devices) {
    ++fake_rnic.list_calls;
    fake_rnic.device_list[0] = &fake_rnic.device;
    *num_devices = 1;
    return fake_rnic.device_list;
}

void fakeFreeDeviceList(ibv_device**) { ++fake_rnic.free_list_calls; }

const char* fakeGetDeviceName(ibv_device*) { return FakeRnic::kName; }

ibv_context* fakeOpenDevice(ibv_device* device) {
    ++fake_rnic.open_attempts;
    if (fake_rnic.fail_open_device || device != &fake_rnic.device)
        return nullptr;
    ++fake_rnic.devices_open;
    return &fake_rnic.native;
}

int fakeCloseDevice(ibv_context* context) {
    if (context != &fake_rnic.native) return EINVAL;
    --fake_rnic.devices_open;
    return 0;
}

int fakeQueryDevice(ibv_context* context, ibv_device_attr* attr) {
    if (fake_rnic.fail_query_device || context != &fake_rnic.native)
        return EINVAL;
    *attr = {};
    attr->phys_port_cnt = fake_rnic.phys_port_cnt;
    attr->max_cqe = fake_rnic.max_cqe;
    attr->max_cq = 64;
    attr->max_sge = 8;
    attr->max_qp_wr = fake_rnic.max_qp_wr;
    return 0;
}

int fakeRnicQueryPort(ibv_context* context, uint8_t, ibv_port_attr* attr) {
    const int call = fake_rnic.query_port_calls++;
    if (context != &fake_rnic.native) return EINVAL;
    if (fake_rnic.fail_query_port_from >= 0 &&
        call >= fake_rnic.fail_query_port_from)
        return EIO;
    *attr = {};
    attr->state = fake_rnic.port_state;
    attr->active_speed = 128;  // NDR
    attr->active_width = 2;    // 4x -> 400 Gbps encoded
    attr->active_mtu = fake_rnic.active_mtu;
    attr->lid = 7;
    attr->gid_tbl_len = 4;
    return 0;
}

// One usable entry, index 0: IB type, non-zero, and with no netdev behind it
// (the stand-in has no sysfs), which is what auto-select settles on.
int fakeQueryGidEx(ibv_context* context, uint32_t, uint32_t gid_index,
                   ibv_gid_entry* entry, uint32_t, size_t) {
    if (fake_rnic.no_valid_gid || context != &fake_rnic.native ||
        gid_index != 0)
        return EINVAL;
    *entry = {};
    entry->gid_type = IBV_GID_TYPE_IB;
    entry->gid.raw[15] = 1;
    return 0;
}

int fakeRnicQueryGid(ibv_context* context, uint8_t, int index, ibv_gid* gid) {
    if (fake_rnic.no_valid_gid || context != &fake_rnic.native || index != 0)
        return EINVAL;
    *gid = {};
    gid->raw[15] = 1;
    return 0;
}

ibv_pd* fakeAllocPd(ibv_context* context) {
    ++fake_rnic.alloc_pd_attempts;
    if (fake_rnic.fail_alloc_pd || context != &fake_rnic.native) return nullptr;
    ++fake_rnic.pds_open;
    return &fake_rnic.pd;
}

int fakeDeallocPd(ibv_pd* pd) {
    if (pd != &fake_rnic.pd) return EINVAL;
    --fake_rnic.pds_open;
    return 0;
}

ibv_comp_channel* fakeCreateCompChannel(ibv_context* context) {
    const int index = fake_rnic.channel_attempts++;
    if (context != &fake_rnic.native || index >= FakeRnic::kChannels) {
        return nullptr;
    }
    if (index == fake_rnic.fail_comp_channel_at) return nullptr;
    ++fake_rnic.channels_open;
    return &fake_rnic.channel[index];
}

int fakeDestroyCompChannel(ibv_comp_channel*) {
    --fake_rnic.channels_open;
    return 0;
}

int fakeReqNotifyCq(ibv_cq*, int) {
    ++fake_rnic.notify_cq_arms;
    return fake_rnic.req_notify_rc;
}

int fakePollNoCompletion(ibv_cq*, int, ibv_wc*) { return 0; }

int fakePollFlushedCompletion(ibv_cq*, int, ibv_wc* wc) {
    wc[0] = {};
    wc[0].status = IBV_WC_WR_FLUSH_ERR;
    return 1;
}

int fakeGetCqEvent(ibv_comp_channel* channel, ibv_cq** cq, void** cq_context) {
    uint64_t events = 0;
    if (read(channel->fd, &events, sizeof(events)) != sizeof(events)) return -1;
    *cq = &fake_rnic.cq[0];
    *cq_context = nullptr;
    return 0;
}

void fakeAckCqEvents(ibv_cq*, unsigned int nevents) {
    fake_rnic.cq_event_acks += nevents;
}

ibv_cq* fakeCreateCq(ibv_context* context, int, void*,
                     ibv_comp_channel* channel, int) {
    const int index = fake_rnic.cq_attempts++;
    if (context != &fake_rnic.native || index >= FakeRnic::kCqs) return nullptr;
    if (index == fake_rnic.fail_create_cq_at) return nullptr;
    fake_rnic.cq_channel[index] = channel;
    ++fake_rnic.cqs_open;
    return &fake_rnic.cq[index];
}

int fakeDestroyCq(ibv_cq*) {
    --fake_rnic.cqs_open;
    return 0;
}

int fakeRnicQueryPortSpeed(ibv_context* context, uint32_t, uint64_t* speed) {
    ++fake_rnic.query_speed_calls;
    if (context != &fake_rnic.native) return EINVAL;
    *speed = fake_rnic.effective_speed_100mbps;
    return 0;
}

// A context one call short of enable(), with the whole verbs table replaced.
// The #3325 fix -- release everything already acquired when a later step
// fails -- has no other way to be exercised without an RNIC.
class RdmaContextEnableTest : public ::testing::Test {
   protected:
    void SetUp() override {
        fake_rnic = FakeRnic{};
        channel_fd_.fill(-1);
        async_fd_ = eventfd(0, 0);
        ASSERT_GE(async_fd_, 0);
        fake_rnic.native.async_fd = async_fd_;
        fake_rnic.native.num_comp_vectors = 4;
        for (int i = 0; i < FakeRnic::kChannels; ++i) {
            channel_fd_[i] = eventfd(0, 0);
            ASSERT_GE(channel_fd_[i], 0);
            fake_rnic.channel[i].fd = channel_fd_[i];
        }

        auto topology = std::make_shared<Topology>();
        ASSERT_TRUE(topology
                        ->parse(R"({"nics":[
                            {"name":"mc-fake-rnic-0","type":0,"numa_node":0}]})")
                        .ok());
        RdmaTransportTestPeer::bindTopology(transport_, topology);

        context_ = std::make_unique<RdmaContext>(transport_);
        auto& verbs = RdmaContextTestPeer::verbs(*context_);
        verbs.ibv_get_device_list = fakeGetDeviceList;
        verbs.ibv_free_device_list = fakeFreeDeviceList;
        verbs.ibv_get_device_name = fakeGetDeviceName;
        verbs.ibv_open_device = fakeOpenDevice;
        verbs.ibv_close_device = fakeCloseDevice;
        verbs.ibv_query_device = fakeQueryDevice;
        verbs.ibv_query_port_default = fakeRnicQueryPort;
        verbs.ibv_query_gid = fakeRnicQueryGid;
        verbs.ibv_query_gid_ex = fakeQueryGidEx;
        verbs.ibv_query_port_speed = fakeRnicQueryPortSpeed;
        verbs.ibv_alloc_pd = fakeAllocPd;
        verbs.ibv_dealloc_pd = fakeDeallocPd;
        verbs.ibv_create_comp_channel = fakeCreateCompChannel;
        verbs.ibv_destroy_comp_channel = fakeDestroyCompChannel;
        verbs.ibv_get_cq_event = fakeGetCqEvent;
        verbs.ibv_ack_cq_events = fakeAckCqEvents;
        verbs.ibv_create_cq = fakeCreateCq;
        verbs.ibv_destroy_cq = fakeDestroyCq;

        params_ = std::make_shared<RdmaParams>();
        params_->device.num_cq_list = 2;
        params_->device.num_comp_channels = 1;
        RdmaContextTestPeer::prepareForEnable(*context_, FakeRnic::kName,
                                              params_);
    }

    void TearDown() override {
        context_.reset();  // ~RdmaContext -> disable()
        close(async_fd_);
        for (int fd : channel_fd_)
            if (fd >= 0) close(fd);
    }

    // The postcondition the #3325 fix is about, from both sides: the device
    // holds nothing, and the context points at nothing.
    void expectNothingHeld() {
        EXPECT_EQ(fake_rnic.devices_open, 0);
        EXPECT_EQ(fake_rnic.pds_open, 0);
        EXPECT_EQ(fake_rnic.channels_open, 0);
        EXPECT_EQ(fake_rnic.cqs_open, 0);
        EXPECT_EQ(fake_rnic.free_list_calls, fake_rnic.list_calls);
        EXPECT_EQ(context_->nativeContext(), nullptr);
        EXPECT_EQ(context_->nativePD(), nullptr);
        EXPECT_EQ(context_->eventFd(), -1);
        EXPECT_EQ(RdmaContextTestPeer::compChannelCount(*context_), 0u);
        EXPECT_EQ(RdmaContextTestPeer::cqCount(*context_), 0u);
        EXPECT_EQ(context_->notifyCq(), nullptr);
        EXPECT_EQ(context_->status(), RdmaContext::DEVICE_DISABLED);
    }

    RdmaTransport transport_;
    std::unique_ptr<RdmaContext> context_;
    std::shared_ptr<RdmaParams> params_;
    int async_fd_ = -1;
    std::array<int, FakeRnic::kChannels> channel_fd_;
};

TEST_F(RdmaContextEnableTest, ReportUsesEachCqLimitBeforeSharedParamsConverge) {
    const auto& keys = TentConfigKeys::all();
    ConfigResolver resolver;
    resolver.resolve(keys.rdma_gid_index, -1, -1);
    resolver.resolve(keys.rdma_max_cqe, 8192, 4096);
    params_->device.max_cqe = fake_rnic.max_cqe = 8192;
    params_->endpoint.max_qp_wr = fake_rnic.max_qp_wr = 4096;
    ASSERT_EQ(context_->enable(), 0);
    auto second = std::make_shared<RdmaContext>(transport_);
    RdmaContextTestPeer::verbs(*second) = RdmaContextTestPeer::verbs(*context_);
    RdmaContextTestPeer::prepareForEnable(*second, FakeRnic::kName, params_);
    fake_rnic.max_cqe = 4096;
    fake_rnic.max_qp_wr = 1024;
    fake_rnic.port_state = IBV_PORT_DOWN;
    ASSERT_EQ(second->enable(), 0);
    EXPECT_EQ(fake_rnic.channels_open, 4);
    ASSERT_EQ(second->status(), RdmaContext::DEVICE_PAUSED);
    RdmaContextTestPeer::seedAddress(*second, "mc-fake-rnic-1", 7, 3, {},
                                     second->status());
    auto first = std::shared_ptr<RdmaContext>(std::move(context_));
    RdmaTransportTestPeer::bindContexts(
        transport_, {second, std::make_shared<RdmaContext>(transport_), first});
    RdmaTransportTestPeer::observeDeviceSettings(transport_, resolver);
    // A later refresh must not change the startup observations.
    RdmaContextTestPeer::seedAddress(*second, "mc-fake-rnic-1", 7, 5, {},
                                     RdmaContext::DEVICE_ENABLED);
    resolver.resolve(keys.transportEnable(RDMA), true);
    resolver.record(RDMA, true);
    EXPECT_EQ(params_->endpoint.max_qp_wr, 1024);
    const auto settings = json::parse(resolver.freezeReport()).at("settings");
    const auto& cqe =
        settings.at("mooncake.tent.transports.rdma.device.max_cqe");
    EXPECT_EQ(cqe.at("reason"), "heterogeneous_devices");
    const auto& devices = cqe.at("devices");
    ASSERT_EQ(devices.size(), 2u);
    EXPECT_EQ(devices.at(0).at("effective"), 8192);
    EXPECT_FALSE(devices.at(0).contains("reason"));
    EXPECT_EQ(devices.at(1).at("effective"), 4096);
    EXPECT_EQ(devices.at(1).at("reason"), "device_limit");
    EXPECT_EQ(devices.at(1).at("state"), "DEVICE_PAUSED");
    const auto& gid =
        settings.at("mooncake.tent.transports.rdma.device.gid_index");
    EXPECT_EQ(gid.at("reason"), "heterogeneous_devices");
    EXPECT_EQ(gid.at("devices").at(1).at("effective"), 3);
    EXPECT_EQ(gid.at("devices").at(1).at("reason"), "auto_selected");
    RdmaTransportTestPeer::bindContexts(transport_, {});
}

TEST_F(RdmaContextEnableTest, ShortCqListCannotAttestToDeviceLimit) {
    params_->device.num_cq_list = 1;
    EXPECT_EQ(context_->cq(0), nullptr);
    ASSERT_EQ(context_->enable(), 0);
    // The configured count can differ from the resources actually present.
    params_->device.num_cq_list = 2;
    EXPECT_EQ(context_->cq(-1), nullptr);
    EXPECT_NE(context_->cq(0), nullptr);
    EXPECT_EQ(context_->cq(1), nullptr);
    RdmaTransportTestPeer::bindContexts(
        transport_, {std::shared_ptr<RdmaContext>(std::move(context_))});
    ConfigResolver resolver;
    const auto& keys = TentConfigKeys::all();
    resolver.resolve(keys.rdma_gid_index, -1, -1);
    resolver.resolve(keys.rdma_max_cqe, 4096, 4096);
    RdmaTransportTestPeer::observeDeviceSettings(transport_, resolver);
    resolver.resolve(keys.transportEnable(RDMA), true);
    resolver.record(RDMA, true);
    const auto settings = json::parse(resolver.freezeReport()).at("settings");
    const auto& cqe =
        settings.at("mooncake.tent.transports.rdma.device.max_cqe");
    EXPECT_EQ(cqe.at("reason"), "unavailable");
    EXPECT_TRUE(cqe.at("devices").at(0).at("effective").is_null());
    RdmaTransportTestPeer::bindContexts(transport_, {});
}

TEST_F(RdmaContextEnableTest, EnableBuildsEverythingAndDisableGivesItBack) {
    ASSERT_EQ(context_->enable(), 0);
    EXPECT_EQ(context_->status(), RdmaContext::DEVICE_ENABLED);
    EXPECT_EQ(fake_rnic.devices_open, 1);
    EXPECT_EQ(fake_rnic.pds_open, 1);
    EXPECT_EQ(fake_rnic.channels_open, 2);  // data plus notification channel
    EXPECT_EQ(fake_rnic.cqs_open, 3);  // two data CQs plus the notification CQ
    EXPECT_EQ(RdmaContextTestPeer::cqCount(*context_), 2u);
    EXPECT_NE(context_->notifyCq(), nullptr);
    EXPECT_GE(context_->notifyEventFd(), 0);
    EXPECT_EQ(fake_rnic.cq_channel[0], &fake_rnic.channel[0]);
    EXPECT_EQ(fake_rnic.cq_channel[1], &fake_rnic.channel[0]);
    EXPECT_EQ(fake_rnic.cq_channel[2], &fake_rnic.channel[1]);
    EXPECT_GE(context_->eventFd(), 0);

    ASSERT_EQ(context_->disable(), 0);
    expectNothingHeld();
}

TEST_F(RdmaContextEnableTest, NotifyChannelFailureLeavesTheNotifyCqPolled) {
    fake_rnic.fail_comp_channel_at = 1;  // after the one data channel
    ASSERT_EQ(context_->enable(), 0);
    EXPECT_NE(context_->notifyCq(), nullptr);
    EXPECT_EQ(context_->notifyEventFd(), -1);
    EXPECT_FALSE(context_->armNotifyCq());
    ASSERT_EQ(context_->disable(), 0);
    expectNothingHeld();
}

TEST_F(RdmaContextEnableTest, NicWithoutNotifyChannelKeepsTheWorkerPolling) {
    fake_rnic.fail_comp_channel_at = 1;
    ASSERT_EQ(context_->enable(), 0);
    std::shared_ptr<RdmaContext> context = std::move(context_);
    RdmaTransportTestPeer::bindContexts(transport_, {context});
    const int wakeup_fd = eventfd(0, EFD_NONBLOCK);
    ASSERT_GE(wakeup_fd, 0);
    RdmaTransportTestPeer::setNotifyWakeupFd(transport_, wakeup_fd);
    EXPECT_FALSE(RdmaTransportTestPeer::canSleepOnNotifyEvents(transport_));
    RdmaTransportTestPeer::setNotifyWakeupFd(transport_, -1);
    close(wakeup_fd);
    RdmaTransportTestPeer::bindContexts(transport_, {});
}

class RdmaNotifyWaitTest : public RdmaContextEnableTest {
   protected:
    void SetUp() override {
        RdmaContextEnableTest::SetUp();
        fake_rnic.native.ops.req_notify_cq = fakeReqNotifyCq;
        fake_rnic.native.ops.poll_cq = fakePollNoCompletion;
        for (auto& cq : fake_rnic.cq) cq.context = &fake_rnic.native;
        ASSERT_EQ(context_->enable(), 0);
        context_shared_ = std::move(context_);
        RdmaTransportTestPeer::bindContexts(transport_, {context_shared_});
        wakeup_fd_ = eventfd(0, EFD_NONBLOCK);
        ASSERT_GE(wakeup_fd_, 0);
        RdmaTransportTestPeer::setNotifyWakeupFd(transport_, wakeup_fd_);
    }

    void TearDown() override {
        RdmaTransportTestPeer::setNotifyWakeupFd(transport_, -1);
        close(wakeup_fd_);
        RdmaTransportTestPeer::bindContexts(transport_, {});
        context_shared_.reset();
        RdmaContextEnableTest::TearDown();
    }

    static void signal(int fd) {
        const uint64_t one = 1;
        ASSERT_EQ(write(fd, &one, sizeof(one)),
                  static_cast<ssize_t>(sizeof(one)));
    }

    std::shared_ptr<RdmaContext> context_shared_;
    int wakeup_fd_ = -1;
};

TEST_F(RdmaNotifyWaitTest, CompletionEventWakesTheWaitAndIsAcknowledged) {
    signal(context_shared_->notifyEventFd());
    EXPECT_TRUE(RdmaTransportTestPeer::waitKeepsSleepingOnEvents(transport_));
    EXPECT_EQ(fake_rnic.notify_cq_arms, 1);
    EXPECT_EQ(fake_rnic.cq_event_acks, 1);
}

TEST_F(RdmaNotifyWaitTest, CompletionCaughtWhileArmingIsReported) {
    fake_rnic.native.ops.poll_cq = fakePollFlushedCompletion;
    signal(context_shared_->notifyEventFd());
    EXPECT_TRUE(RdmaTransportTestPeer::waitForNotifyCompletions(transport_));
    EXPECT_EQ(fake_rnic.cq_event_acks, 1);
}

TEST_F(RdmaNotifyWaitTest, IdleTimeoutReportsNoCompletion) {
    EXPECT_FALSE(RdmaTransportTestPeer::waitForNotifyCompletions(transport_));
    EXPECT_EQ(fake_rnic.notify_cq_arms, 1);
}

TEST_F(RdmaNotifyWaitTest, WakeupFdEndsTheWaitAndIsDrained) {
    signal(wakeup_fd_);
    EXPECT_TRUE(RdmaTransportTestPeer::waitKeepsSleepingOnEvents(transport_));
    EXPECT_EQ(fake_rnic.notify_cq_arms, 1);
    EXPECT_EQ(fake_rnic.cq_event_acks, 0);
    uint64_t pending = 0;
    EXPECT_EQ(read(wakeup_fd_, &pending, sizeof(pending)), -1);
}

TEST_F(RdmaNotifyWaitTest, ArmFailureFallsBackAndDrainsEvents) {
    fake_rnic.req_notify_rc = EINVAL;
    signal(context_shared_->notifyEventFd());
    EXPECT_FALSE(RdmaTransportTestPeer::waitKeepsSleepingOnEvents(transport_));
    EXPECT_EQ(fake_rnic.notify_cq_arms, 1);
    EXPECT_EQ(fake_rnic.cq_event_acks, 1);
}

TEST_F(RdmaNotifyWaitTest, FdErrorFallsBackInsteadOfSpinning) {
    int pipe_fds[2];
    ASSERT_EQ(pipe(pipe_fds), 0);
    close(pipe_fds[1]);
    const int channel_fd = fake_rnic.channel[1].fd;
    fake_rnic.channel[1].fd = pipe_fds[0];
    EXPECT_FALSE(RdmaTransportTestPeer::waitKeepsSleepingOnEvents(transport_));
    fake_rnic.channel[1].fd = channel_fd;
    close(pipe_fds[0]);
}

TEST_F(RdmaNotifyWaitTest, SleepNeedsTheWakeupFd) {
    EXPECT_TRUE(RdmaTransportTestPeer::canSleepOnNotifyEvents(transport_));
    RdmaTransportTestPeer::setNotifyWakeupFd(transport_, -1);
    EXPECT_FALSE(RdmaTransportTestPeer::canSleepOnNotifyEvents(transport_));
}

// Nothing is opened when the name does not match, and the device list is
// still freed.
TEST_F(RdmaContextEnableTest, UnknownDeviceNameOpensNothing) {
    RdmaContextTestPeer::prepareForEnable(*context_, "mc-not-here", params_);
    EXPECT_EQ(context_->enable(), -1);
    expectNothingHeld();
    EXPECT_EQ(fake_rnic.open_attempts, 0);
}

// A port outside the device's range is rejected after the device is open:
// the scoped handle openDevice holds must close it on the way out.
TEST_F(RdmaContextEnableTest, PortOutOfRangeClosesTheDeviceItOpened) {
    params_->device.port = 2;  // the stand-in reports one physical port
    EXPECT_EQ(context_->enable(), -1);
    expectNothingHeld();
    EXPECT_EQ(fake_rnic.open_attempts, 1);
}

// The device list is freed whether or not the open that follows it works.
TEST_F(RdmaContextEnableTest, OpenDeviceFailureStillFreesTheDeviceList) {
    fake_rnic.fail_open_device = true;
    EXPECT_EQ(context_->enable(), -1);
    expectNothingHeld();
    EXPECT_EQ(fake_rnic.open_attempts, 1);
    EXPECT_EQ(fake_rnic.alloc_pd_attempts, 0);
}

// Two more exits with the device already open, one before the port check and
// one after it: the scoped handle has to close the device on both.
TEST_F(RdmaContextEnableTest, QueryDeviceFailureClosesTheDevice) {
    fake_rnic.fail_query_device = true;
    EXPECT_EQ(context_->enable(), -1);
    expectNothingHeld();
    EXPECT_EQ(fake_rnic.open_attempts, 1);
    EXPECT_EQ(fake_rnic.query_port_calls, 0);
}

TEST_F(RdmaContextEnableTest, NoUsableGidClosesTheDevice) {
    fake_rnic.no_valid_gid =
        true;  // auto-select scans the table and finds nothing
    EXPECT_EQ(context_->enable(), -1);
    expectNothingHeld();
    EXPECT_EQ(fake_rnic.open_attempts, 1);
    EXPECT_EQ(fake_rnic.alloc_pd_attempts, 0);
}

TEST_F(RdmaContextEnableTest, AllocPdFailureClosesTheDevice) {
    params_->endpoint.max_qp_wr = 4096;
    fake_rnic.fail_alloc_pd = true;
    EXPECT_EQ(context_->enable(), -1);
    EXPECT_EQ(params_->endpoint.max_qp_wr, fake_rnic.max_qp_wr);
    expectNothingHeld();
    EXPECT_EQ(fake_rnic.alloc_pd_attempts, 1);
}

TEST_F(RdmaContextEnableTest, CompChannelFailureReleasesThePdAndTheDevice) {
    params_->device.num_comp_channels = 2;
    fake_rnic.fail_comp_channel_at = 1;  // the second one
    EXPECT_EQ(context_->enable(), -1);
    expectNothingHeld();
    EXPECT_EQ(fake_rnic.channel_attempts, 2);
}

TEST_F(RdmaContextEnableTest, DataCqFailureReleasesTheChannelAndThePd) {
    fake_rnic.fail_create_cq_at = 1;  // the second data CQ
    EXPECT_EQ(context_->enable(), -1);
    expectNothingHeld();
    EXPECT_EQ(fake_rnic.cq_attempts, 2);
}

TEST_F(RdmaContextEnableTest, NotifyCqFailureReleasesTheDataCqs) {
    fake_rnic.fail_create_cq_at = 2;  // after the two data CQs
    EXPECT_EQ(context_->enable(), -1);
    expectNothingHeld();
    EXPECT_EQ(fake_rnic.cq_attempts, 3);
}

// The last step of enable() re-reads the port to decide ENABLED vs PAUSED.
// Everything is built by then, so this is the failure point that releases
// the most.
TEST_F(RdmaContextEnableTest, FinalPortQueryFailureReleasesEverything) {
    fake_rnic.fail_query_port_from = 1;  // openDevice's read is call 0
    EXPECT_EQ(context_->enable(), -1);
    expectNothingHeld();
    EXPECT_EQ(fake_rnic.query_port_calls, 2);
}

// A port that is not ACTIVE at open is not a failure: everything is built and
// the context waits in DEVICE_PAUSED for a PORT_ACTIVE event.
TEST_F(RdmaContextEnableTest, PortThatIsNotActiveEnablesPaused) {
    RdmaTransportTestPeer::params(transport_) = params_;
    transport_.config()->set(TentConfigKeys::all().rdma_num_lanes.path, 2);
    ConfigResolver resolver;
    ASSERT_TRUE(
        RdmaTransportTestPeer::parseSettings(transport_, resolver).ok());
    fake_rnic.active_mtu = static_cast<ibv_mtu>(0);
    fake_rnic.port_state = IBV_PORT_DOWN;
    ASSERT_EQ(context_->enable(), 0);
    EXPECT_EQ(context_->status(), RdmaContext::DEVICE_PAUSED);
    EXPECT_EQ(fake_rnic.pds_open, 1);
    EXPECT_EQ(fake_rnic.cqs_open, 3);
    EXPECT_NE(context_->notifyCq(), nullptr);
    RdmaTransportTestPeer::recordSettings(transport_, resolver);
    const auto settings = json::parse(resolver.freezeReport()).at("settings");
    const auto& mtu =
        settings.at("mooncake.tent.transports.rdma.endpoint.path_mtu");
    EXPECT_TRUE(mtu.at("effective").is_null());
    EXPECT_EQ(mtu.at("reason"), "unavailable");
}

// openDevice() seeds the link speed, so a context is never selected on the
// encoded rate when the effective one is available -- the first transfer
// does not have to wait for a monitor tick.
TEST_F(RdmaContextEnableTest, OpenDeviceSeedsTheEffectiveSpeed) {
    fake_rnic.effective_speed_100mbps = 2000;  // LAG down to one 200G member
    ASSERT_EQ(context_->enable(), 0);
    EXPECT_EQ(fake_rnic.query_speed_calls, 1);
    EXPECT_DOUBLE_EQ(context_->linkSpeedGbps(), 200.0);
}

TEST_F(RdmaContextEnableTest, OpenDeviceFallsBackToTheEncodedRate) {
    fake_rnic.effective_speed_100mbps = 0;  // the verb has nothing to say
    ASSERT_EQ(context_->enable(), 0);
    EXPECT_EQ(fake_rnic.query_speed_calls, 1);
    EXPECT_DOUBLE_EQ(context_->linkSpeedGbps(), 400.0);  // NDR 4x encoded
}

#ifdef USE_CUDA
struct ScopedEnvVar {
    std::string name;
    bool had_prev = false;
    std::string prev_val;

    ScopedEnvVar(const char* var_name, const char* value) : name(var_name) {
        if (const char* cur = std::getenv(var_name)) {
            had_prev = true;
            prev_val = cur;
        }
        ::setenv(var_name, value, 1);
    }

    ~ScopedEnvVar() {
        if (had_prev) {
            ::setenv(name.c_str(), prev_val.c_str(), 1);
        } else {
            ::unsetenv(name.c_str());
        }
    }
};
#endif

// Keep these stand-ins separate from the multi-NIC registration test helpers.
namespace dmabuf_registration {

TEST(XpuDmabufRangeTest, ChecksBoundsBeforeSubtracting) {
    constexpr uint64_t size = 1 << 20;
    constexpr uint64_t interior = 4096;
    constexpr uint64_t max = std::numeric_limits<uint64_t>::max();
    EXPECT_TRUE(xpu_detail::validateDmabufRange(0, size, size).ok());
    EXPECT_TRUE(
        xpu_detail::validateDmabufRange(interior, size - interior, size).ok());
    EXPECT_TRUE(xpu_detail::validateDmabufRange(size, 0, size).ok());
    EXPECT_TRUE(
        xpu_detail::validateDmabufRange(interior, size - interior + 1, size)
            .IsInternalError());
    EXPECT_TRUE(
        xpu_detail::validateDmabufRange(size + 1, 1, size).IsInternalError());
    EXPECT_TRUE(
        xpu_detail::validateDmabufRange(max, 1, size).IsInternalError());
    EXPECT_TRUE(xpu_detail::validateDmabufRange(1, max, max).IsInternalError());
}

TEST(XpuDmabufBackingTest, RoundedForeignBackingIsNotProofOfNoPooling) {
    constexpr uint64_t page = 64 << 10;
    EXPECT_FALSE(xpu_detail::hasDedicatedDmabuf(page / 2, page, false));
    EXPECT_FALSE(xpu_detail::hasDedicatedDmabuf(1 << 20, 2 << 20, false));
    EXPECT_FALSE(xpu_detail::hasDedicatedDmabuf(2 << 20, 16 << 20, false));
    EXPECT_TRUE(xpu_detail::hasDedicatedDmabuf(page, page, false));
    EXPECT_TRUE(xpu_detail::hasDedicatedDmabuf(page / 2, page, true));
    EXPECT_FALSE(xpu_detail::hasDedicatedDmabuf(page, page / 2, true));
    EXPECT_FALSE(xpu_detail::hasDedicatedDmabuf(0, page, true));
}

// Memory-registration verbs stand-ins. registerMemReg() picks between
// ibv_reg_mr and ibv_reg_dmabuf_mr from what the platform's dma-buf exporter
// says about the address; the fake records which one it was handed and the
// dma-buf arguments, so a test can check both the choice and the plumbing
// (offset, iova, fd) without a device or an RNIC.
struct FakeMrVerbs {
    ibv_pd pd{};
    ibv_mr host_mr{};
    ibv_mr dmabuf_mr{};
    int reg_mr_calls = 0;
    int reg_dmabuf_calls = 0;
    int dereg_calls = 0;
    bool fail_reg_mr = false;
    bool fail_dmabuf_reg = false;
    uint64_t last_offset = 0;
    size_t last_length = 0;
    uint64_t last_iova = 0;
    int last_fd = -1;
    int last_access = 0;
};
FakeMrVerbs fake_mr;

ibv_mr* fakeRegMr(ibv_pd*, void* addr, size_t length, int) {
    ++fake_mr.reg_mr_calls;
    if (fake_mr.fail_reg_mr) {
        errno = EFAULT;
        return nullptr;
    }
    fake_mr.host_mr.addr = addr;
    fake_mr.host_mr.length = length;
    return &fake_mr.host_mr;
}

ibv_mr* fakeRegDmabufMr(ibv_pd*, uint64_t offset, size_t length, uint64_t iova,
                        int fd, int access) {
    ++fake_mr.reg_dmabuf_calls;
    fake_mr.last_offset = offset;
    fake_mr.last_length = length;
    fake_mr.last_iova = iova;
    fake_mr.last_fd = fd;
    fake_mr.last_access = access;
    if (fake_mr.fail_dmabuf_reg) {
        errno = EINVAL;
        return nullptr;
    }
    // rdma-core stores the dma-buf offset, not a host VA or the supplied iova.
    fake_mr.dmabuf_mr.addr = reinterpret_cast<void*>(offset);
    fake_mr.dmabuf_mr.length = length;
    return &fake_mr.dmabuf_mr;
}

int fakeDeregMr(ibv_mr*) {
    ++fake_mr.dereg_calls;
    return 0;
}

// A context enabled on a placeholder device with the fake MR verbs and an
// injected dma-buf exporter. Exercises registerMemReg()/unregisterMemReg()
// exactly as LocalBufferManager does when a buffer is added.
class RdmaContextDmabufTest : public ::testing::Test {
   protected:
    void SetUp() override {
        fake_mr = FakeMrVerbs{};
        context_ = std::make_unique<RdmaContext>(transport_);
        auto& verbs = RdmaContextTestPeer::verbs(*context_);
        verbs.ibv_reg_mr_default = fakeRegMr;
        verbs.ibv_reg_dmabuf_mr = fakeRegDmabufMr;
        verbs.ibv_dereg_mr = fakeDeregMr;
        params_ = std::make_shared<RdmaParams>();
        RdmaContextTestPeer::bindDevice(*context_, &fake_port.native, params_);
        RdmaContextTestPeer::bindResources(*context_, &fake_mr.pd, {}, nullptr);
        RdmaContextTestPeer::seedAddress(*context_, "mc-fake-rnic", /*lid=*/1,
                                         /*gid_index=*/0, ibv_gid{},
                                         RdmaContext::DEVICE_ENABLED);
    }

    void TearDown() override {
        RdmaContextTestPeer::unbindResources(*context_);
        RdmaContextTestPeer::unbindDevice(*context_);
    }

    // A real fd standing in for the dma-buf, so the test can observe that
    // registerMemReg() leaves it open: the exporting runtime owns it.
    static int openFd() {
        int fd = open("/dev/null", O_RDONLY);
        EXPECT_GE(fd, 0);
        return fd;
    }
    static bool fdOpen(int fd) { return fcntl(fd, F_GETFD) != -1; }

    RdmaTransport transport_;
    std::unique_ptr<RdmaContext> context_;
    std::shared_ptr<RdmaParams> params_;
    std::vector<char> host_buffer_ = std::vector<char>(4096);
};

TEST_F(RdmaContextDmabufTest, ExportableMemoryUsesDmabufRegistration) {
    int fd = openFd();
    context_->setDmabufExporter([&](void*, size_t, DmabufExport& out) {
        out.fd = fd;
        out.offset = 512;
        return Status::OK();
    });
    void* addr = host_buffer_.data() + 512;
    auto mr = context_->registerMemReg(addr, 1024, IBV_ACCESS_LOCAL_WRITE);
    ASSERT_EQ(mr, &fake_mr.dmabuf_mr);
    EXPECT_EQ(fake_mr.reg_dmabuf_calls, 1);
    EXPECT_EQ(fake_mr.reg_mr_calls, 0);
    EXPECT_EQ(fake_mr.last_offset, 512u);
    EXPECT_EQ(fake_mr.last_length, 1024u);
    EXPECT_EQ(fake_mr.last_iova, reinterpret_cast<uint64_t>(addr));
    EXPECT_EQ(static_cast<ibv_mr*>(mr)->addr, reinterpret_cast<void*>(512));
    EXPECT_EQ(fake_mr.last_fd, fd);
    EXPECT_EQ(fake_mr.last_access, IBV_ACCESS_LOCAL_WRITE);
    // The MR owns its dma-buf reference; the exporter's fd is left to the
    // runtime that handed it out (Level Zero caches it per allocation).
    EXPECT_TRUE(fdOpen(fd));

    // The unaligned offset is not a host VMA. Any accidental MADV_DOFORK on
    // it would fail and log a warning, even though unregister returns success.
    testing::internal::CaptureStderr();
    const int unregister_result = context_->unregisterMemReg(mr);
    const std::string unregister_log = testing::internal::GetCapturedStderr();
    EXPECT_EQ(unregister_result, 0);
    EXPECT_EQ(unregister_log.find("Failed to restore fork state"),
              std::string::npos);
    EXPECT_EQ(fake_mr.dereg_calls, 1);
    close(fd);
}

TEST_F(RdmaContextDmabufTest, CallerOwnedExportIsClosedAfterRegistration) {
    int fd = openFd();
    context_->setDmabufExporter([&](void*, size_t, DmabufExport& out) {
        out.fd = fd;
        out.offset = 128;
        out.close_fd = true;
        return Status::OK();
    });
    auto mr = context_->registerMemReg(host_buffer_.data(), 1024,
                                       IBV_ACCESS_LOCAL_WRITE);
    ASSERT_EQ(mr, &fake_mr.dmabuf_mr);
    EXPECT_EQ(fake_mr.last_fd, fd);
    EXPECT_FALSE(fdOpen(fd));
    EXPECT_EQ(context_->unregisterMemReg(mr), 0);
}

TEST_F(RdmaContextDmabufTest, CallerOwnedExportIsClosedOnRegistrationFailure) {
    int fd = openFd();
    context_->setDmabufExporter([&](void*, size_t, DmabufExport& out) {
        out.fd = fd;
        out.close_fd = true;
        return Status::OK();
    });
    fake_mr.fail_dmabuf_reg = true;
    EXPECT_EQ(context_->registerMemReg(host_buffer_.data(), 1024,
                                       IBV_ACCESS_LOCAL_WRITE),
              nullptr);
    EXPECT_FALSE(fdOpen(fd));
    EXPECT_EQ(fake_mr.reg_mr_calls, 0);
}

TEST_F(RdmaContextDmabufTest, HostMemoryTakesThePlainPath) {
    int exporter_calls = 0;
    context_->setDmabufExporter([&](void*, size_t, DmabufExport&) {
        ++exporter_calls;
        return Status::InvalidArgument("not device memory");
    });
    auto mr = context_->registerMemReg(host_buffer_.data(), 4096,
                                       IBV_ACCESS_LOCAL_WRITE);
    ASSERT_EQ(mr, &fake_mr.host_mr);
    EXPECT_EQ(exporter_calls, 1);
    EXPECT_EQ(fake_mr.reg_dmabuf_calls, 0);
    EXPECT_EQ(fake_mr.reg_mr_calls, 1);
    EXPECT_EQ(context_->unregisterMemReg(mr), 0);
}

TEST_F(RdmaContextDmabufTest, PlatformWithoutExportTakesThePlainPath) {
    context_->setDmabufExporter([](void*, size_t, DmabufExport&) {
        return Status::NotImplemented("no dma-buf on this platform");
    });
    auto mr = context_->registerMemReg(host_buffer_.data(), 4096,
                                       IBV_ACCESS_LOCAL_WRITE);
    ASSERT_EQ(mr, &fake_mr.host_mr);
    EXPECT_EQ(fake_mr.reg_dmabuf_calls, 0);
    EXPECT_EQ(fake_mr.reg_mr_calls, 1);
    EXPECT_EQ(context_->unregisterMemReg(mr), 0);
}

TEST_F(RdmaContextDmabufTest, DefaultExporterIsThePlatform) {
    // No exporter injected: the CPU platform in this test process has no
    // dma-buf export, so registration must land on ibv_reg_mr.
    auto mr = context_->registerMemReg(host_buffer_.data(), 4096,
                                       IBV_ACCESS_LOCAL_WRITE);
    ASSERT_EQ(mr, &fake_mr.host_mr);
    EXPECT_EQ(fake_mr.reg_dmabuf_calls, 0);
    EXPECT_EQ(context_->unregisterMemReg(mr), 0);
}

TEST_F(RdmaContextDmabufTest, ExportFailureIsARegistrationFailure) {
    // Device memory the driver refused to export must not be handed to
    // ibv_reg_mr as if it were host memory.
    context_->setDmabufExporter([](void*, size_t, DmabufExport&) {
        return Status::InternalError("zeMemGetAllocProperties failed");
    });
    auto mr = context_->registerMemReg(host_buffer_.data(), 4096,
                                       IBV_ACCESS_LOCAL_WRITE);
    EXPECT_EQ(mr, nullptr);
    EXPECT_EQ(fake_mr.reg_dmabuf_calls, 0);
    EXPECT_EQ(fake_mr.reg_mr_calls, 0);
}

TEST_F(RdmaContextDmabufTest,
       OutOfBoundsDeviceRangeNeverUsesPlainRegistration) {
    int exporter_calls = 0;
    context_->setDmabufExporter([&](void*, size_t length, DmabufExport&) {
        ++exporter_calls;
        // Use the platform's validator for a device allocation of 4096 bytes
        // with an interior start. The requested length must not be clipped.
        EXPECT_EQ(length, 4096u);
        return xpu_detail::validateDmabufRange(512, length, 4096);
    });
    auto mr = context_->registerMemReg(host_buffer_.data(), 4096,
                                       IBV_ACCESS_LOCAL_WRITE);
    EXPECT_EQ(mr, nullptr);
    EXPECT_EQ(exporter_calls, 1);
    EXPECT_EQ(fake_mr.reg_dmabuf_calls, 0);
    EXPECT_EQ(fake_mr.reg_mr_calls, 0);
}

TEST_F(RdmaContextDmabufTest, DmabufRegistrationFailureFailsWithoutClosingFd) {
    int fd = openFd();
    context_->setDmabufExporter([&](void*, size_t, DmabufExport& out) {
        out.fd = fd;
        return Status::OK();
    });
    fake_mr.fail_dmabuf_reg = true;
    auto mr = context_->registerMemReg(host_buffer_.data(), 4096,
                                       IBV_ACCESS_LOCAL_WRITE);
    EXPECT_EQ(mr, nullptr);
    EXPECT_EQ(fake_mr.reg_dmabuf_calls, 1);
    EXPECT_EQ(fake_mr.reg_mr_calls, 0);
    EXPECT_TRUE(fdOpen(fd));
    close(fd);
}

TEST_F(RdmaContextDmabufTest, VerbsWithoutDmabufNeverConsultTheExporter) {
    RdmaContextTestPeer::verbs(*context_).ibv_reg_dmabuf_mr = nullptr;
    EXPECT_FALSE(context_->supportsDmabuf());
    int exporter_calls = 0;
    context_->setDmabufExporter([&](void*, size_t, DmabufExport& out) {
        ++exporter_calls;
        out.fd = openFd();
        return Status::OK();
    });
    auto mr = context_->registerMemReg(host_buffer_.data(), 4096,
                                       IBV_ACCESS_LOCAL_WRITE);
    ASSERT_EQ(mr, &fake_mr.host_mr);
    EXPECT_EQ(exporter_calls, 0);
    EXPECT_EQ(fake_mr.reg_mr_calls, 1);
    EXPECT_EQ(context_->unregisterMemReg(mr), 0);
}

TEST_F(RdmaContextDmabufTest, SharedExportWithoutDmabufVerbsFails) {
    RdmaContextTestPeer::verbs(*context_).ibv_reg_dmabuf_mr = nullptr;
    DmabufExport shared;
    shared.fd = openFd();
    shared.close_fd = true;
    EXPECT_EQ(context_->registerMemReg(host_buffer_.data(), 4096,
                                       IBV_ACCESS_LOCAL_WRITE, &shared),
              nullptr);
    EXPECT_EQ(fake_mr.reg_mr_calls, 0);
    // This context must not close the caller's shared export on failure.
    EXPECT_TRUE(fdOpen(shared.fd));
    close(shared.fd);
}

#ifdef USE_CUDA
TEST_F(RdmaContextDmabufTest, CudaPeermemSuccessSkipsDmabufAndRestoresContext) {
    int count = 0;
    if (cudaGetDeviceCount(&count) != cudaSuccess || count == 0) GTEST_SKIP();
    void* dev_ptr = nullptr;
    ASSERT_EQ(cudaSuccess, cudaMalloc(&dev_ptr, 4096));
    ScopedEnvVar peermem_env("WITH_NVIDIA_PEERMEM", "1");

    int exporter_calls = 0;
    context_->setDmabufExporter([&](void*, size_t, DmabufExport& out) {
        ++exporter_calls;
        out.fd = openFd();
        out.close_fd = true;
        return Status::OK();
    });

    RdmaContext::MemReg mr = nullptr;
    std::thread worker([&] {
        CUcontext before = nullptr;
        CUcontext after = nullptr;
        ASSERT_EQ(CUDA_SUCCESS, MOONCAKE_CUDA_SYMBOL(cuCtxGetCurrent)(&before));
        ASSERT_EQ(nullptr, before);
        mr = context_->registerMemReg(dev_ptr, 4096, IBV_ACCESS_LOCAL_WRITE);
        ASSERT_EQ(CUDA_SUCCESS, MOONCAKE_CUDA_SYMBOL(cuCtxGetCurrent)(&after));
        EXPECT_EQ(nullptr, after);
    });
    worker.join();

    ASSERT_EQ(mr, &fake_mr.host_mr);
    EXPECT_EQ(fake_mr.reg_mr_calls, 1);
    EXPECT_EQ(fake_mr.reg_dmabuf_calls, 0);
    EXPECT_EQ(exporter_calls, 0);
    EXPECT_EQ(context_->unregisterMemReg(mr), 0);
    EXPECT_EQ(cudaSuccess, cudaFree(dev_ptr));
}

TEST_F(RdmaContextDmabufTest,
       CudaPeermemFailureFallsBackToDmabufAndRestoresContext) {
    int count = 0;
    if (cudaGetDeviceCount(&count) != cudaSuccess || count == 0) GTEST_SKIP();
    void* dev_ptr = nullptr;
    ASSERT_EQ(cudaSuccess, cudaMalloc(&dev_ptr, 4096));
    ScopedEnvVar peermem_env("WITH_NVIDIA_PEERMEM", "1");

    fake_mr.fail_reg_mr = true;
    int fd = openFd();
    int exporter_calls = 0;
    context_->setDmabufExporter([&](void*, size_t, DmabufExport& out) {
        ++exporter_calls;
        out.fd = fd;
        out.offset = 64;
        out.close_fd = true;
        return Status::OK();
    });

    RdmaContext::MemReg mr = nullptr;
    std::thread worker([&] {
        CUcontext before = nullptr;
        CUcontext after = nullptr;
        ASSERT_EQ(CUDA_SUCCESS, MOONCAKE_CUDA_SYMBOL(cuCtxGetCurrent)(&before));
        ASSERT_EQ(nullptr, before);
        mr = context_->registerMemReg(dev_ptr, 4096, IBV_ACCESS_LOCAL_WRITE);
        ASSERT_EQ(CUDA_SUCCESS, MOONCAKE_CUDA_SYMBOL(cuCtxGetCurrent)(&after));
        EXPECT_EQ(nullptr, after);
    });
    worker.join();

    ASSERT_EQ(mr, &fake_mr.dmabuf_mr);
    EXPECT_EQ(fake_mr.reg_mr_calls, 1);
    EXPECT_EQ(exporter_calls, 1);
    EXPECT_EQ(fake_mr.reg_dmabuf_calls, 1);
    EXPECT_EQ(fake_mr.last_fd, fd);
    EXPECT_EQ(fake_mr.last_offset, 64u);
    EXPECT_FALSE(fdOpen(fd));
    EXPECT_EQ(context_->unregisterMemReg(mr), 0);
    EXPECT_EQ(cudaSuccess, cudaFree(dev_ptr));
}

TEST_F(RdmaContextDmabufTest,
       CudaPeermemFailureWithoutDmabufDoesNotRetryPeermem) {
    int count = 0;
    if (cudaGetDeviceCount(&count) != cudaSuccess || count == 0) GTEST_SKIP();
    void* dev_ptr = nullptr;
    ASSERT_EQ(cudaSuccess, cudaMalloc(&dev_ptr, 4096));
    ScopedEnvVar peermem_env("WITH_NVIDIA_PEERMEM", "1");

    fake_mr.fail_reg_mr = true;
    RdmaContextTestPeer::verbs(*context_).ibv_reg_dmabuf_mr = nullptr;

    EXPECT_EQ(context_->registerMemReg(dev_ptr, 4096, IBV_ACCESS_LOCAL_WRITE),
              nullptr);
    EXPECT_EQ(fake_mr.reg_mr_calls, 1);
    EXPECT_EQ(fake_mr.reg_dmabuf_calls, 0);
    EXPECT_EQ(cudaSuccess, cudaFree(dev_ptr));
}
#endif

TEST(RdmaContextDmabufSymbolTest, LoaderExposesOptionalDmabufVerb) {
    // ibv_reg_dmabuf_mr is optional: the loader must come up either way, and
    // supportsDmabuf() must mirror what it found.
    auto& loader = IbvLoader::Instance();
    if (!loader.available()) GTEST_SKIP() << "libibverbs not loadable";
    RdmaTransport transport;
    RdmaContext context(transport);
    RdmaContextTestPeer::verbs(context) = loader.sym();
    EXPECT_EQ(context.supportsDmabuf(),
              loader.sym().ibv_reg_dmabuf_mr != nullptr);
}

}  // namespace dmabuf_registration

// The whole runtime chain: an async event reaches Workers::applyContextEvent,
// the context re-reads its (fake) port, and the selector is re-seeded only
// when the speed actually changed -- with the device marked available again
// on the new rate, not the old one.
class RdmaContextLinkSpeedEventTest : public ::testing::Test {
   protected:
    static constexpr int kDev = 1;

    void SetUp() override {
        auto topology = std::make_shared<Topology>();
        ASSERT_TRUE(topology
                        ->parse(R"({"nics":[
                        {"name":"mc-tcp-0","type":1,"numa_node":0},
                        {"name":"mc-absent-rnic-1","type":0,"numa_node":0}]})")
                        .ok());
        RdmaTransportTestPeer::bindTopology(transport_, topology);
        ASSERT_EQ(RdmaTransportTestPeer::initializeContexts(transport_), 0u);
        workers_ = RdmaTransportTestPeer::makeWorkers(transport_);
        selector_ = workers_->getDeviceSelector();
        context_ = RdmaTransportTestPeer::contextSet(transport_)[kDev].get();

        fake_port = FakePortVerbs{};
        fake_port.active_speed = 128;
        fake_port.active_width = 2;  // 400G
        fake_port.lid = 1;
        fake_port.gid.raw[15] = 1;
        auto& verbs = RdmaContextTestPeer::verbs(*context_);
        verbs.ibv_query_port_default = fakeQueryPort;
        verbs.ibv_query_gid = fakeQueryGid;
        verbs.ibv_query_port_speed = fakeQueryPortSpeed;
        params_ = std::make_shared<RdmaParams>();
        params_->device.gid_index = fake_port.expected_gid_index;
        RdmaContextTestPeer::bindDevice(*context_, &fake_port.native, params_);
        RdmaContextTestPeer::seedAddress(
            *context_, "mc-absent-rnic-1", fake_port.lid,
            fake_port.expected_gid_index, fake_port.gid,
            RdmaContext::DEVICE_ENABLED);
        metadata_ = std::make_shared<ControlService>("p2p", "", nullptr);
        RdmaTransportTestPeer::bindMetadata(transport_, metadata_);
        ASSERT_TRUE(transport_.setupLocalSegment().ok());

        // Pretend init seeded it at 400G and it learned ~45 GB/s since.
        ASSERT_EQ(context_->refreshPortAttributes(), 0);
        ASSERT_TRUE(
            selector_->setDeviceBandwidth(kDev, context_->linkSpeedGbps())
                .ok());
        ASSERT_TRUE(selector_->setDeviceAvailable(kDev, true).ok());
        for (int i = 0; i < 64; ++i)
            ASSERT_TRUE(
                selector_->release(kDev, 1 << 20, (1 << 20) / 45e9).ok());
        ASSERT_NEAR(selector_->getAggregateEwmaBandwidth(), 45e9, 45e9 * 0.02);
    }

    void TearDown() override { RdmaContextTestPeer::unbindDevice(*context_); }

    ibv_async_event portActive() const {
        ibv_async_event event{};
        event.event_type = IBV_EVENT_PORT_ACTIVE;
        event.element.port_num = context_->portNum();
        return event;
    }

    // Device-scoped, so it names no port.
    static ibv_async_event speedChange() {
        ibv_async_event event{};
        event.event_type =
            static_cast<ibv_event_type>(kIbvEventDeviceSpeedChange);
        return event;
    }

    void fire(const ibv_async_event& event) {
        RdmaTransportTestPeer::applyContextEvent(*workers_, kDev, *context_,
                                                 event);
    }

    RdmaTransport transport_;
    std::unique_ptr<Workers> workers_;
    DeviceSelector* selector_ = nullptr;
    RdmaContext* context_ = nullptr;
    std::shared_ptr<RdmaParams> params_;
    std::shared_ptr<ControlService> metadata_;
};

TEST_F(RdmaContextLinkSpeedEventTest,
       PortActiveReseedsOnlyWhenTheSpeedChanged) {
    // Same speed after the flap: keep what was learned.
    fire(portActive());
    EXPECT_NEAR(selector_->getAggregateEwmaBandwidth(), 45e9, 45e9 * 0.02);
    EXPECT_TRUE(selector_->isDeviceAvailable(kDev));

    // LAG lost a PF: the effective speed halves, the seed and clamp follow.
    fake_port.speed_100mbps = 2000;
    fire(portActive());
    EXPECT_DOUBLE_EQ(context_->linkSpeedGbps(), 200.0);
    EXPECT_DOUBLE_EQ(selector_->getAggregateEwmaBandwidth(), 25e9);
    EXPECT_TRUE(selector_->isDeviceAvailable(kDev));
}

// The re-read that decides whether to re-seed is the last step of bringing a
// port back up, after the address refresh has already succeeded. Losing it
// must not cost the device its recovery: no re-seed, but selectable again on
// what is still known about the link.
TEST_F(RdmaContextLinkSpeedEventTest, PortActiveRecoversWhenTheReReadFails) {
    fake_port.speed_100mbps = 2000;  // a change the failed read cannot see
    fake_port.query_port_calls = 0;
    fake_port.query_port_fail_from = 1;  // the address refresh is call 0

    fire(portActive());
    EXPECT_EQ(fake_port.query_port_calls, 2);
    EXPECT_DOUBLE_EQ(context_->linkSpeedGbps(), 400.0);  // last known kept
    EXPECT_NEAR(selector_->getAggregateEwmaBandwidth(), 45e9, 45e9 * 0.02);
    EXPECT_TRUE(selector_->isDeviceAvailable(kDev));
    EXPECT_EQ(context_->status(), RdmaContext::DEVICE_ENABLED);
}

// A speed change with no link flap: re-query and re-seed, but leave
// availability and the endpoints alone -- the port never went down.
TEST_F(RdmaContextLinkSpeedEventTest,
       SpeedChangeReseedsWithoutTouchingTheLink) {
    fake_port.speed_100mbps = 2000;  // LAG down to one 200G member
    fire(speedChange());
    EXPECT_DOUBLE_EQ(context_->linkSpeedGbps(), 200.0);
    EXPECT_DOUBLE_EQ(selector_->getAggregateEwmaBandwidth(), 25e9);
    EXPECT_TRUE(selector_->isDeviceAvailable(kDev));
    EXPECT_EQ(context_->status(), RdmaContext::DEVICE_ENABLED);
}

// The same event when nothing actually changed -- a spurious or duplicated
// notification -- must not throw away what the EWMA has learned.
TEST_F(RdmaContextLinkSpeedEventTest, SpeedChangeAtTheSameSpeedKeepsTheEwma) {
    fake_port.query_port_calls = 0;
    fire(speedChange());
    EXPECT_EQ(fake_port.query_port_calls, 1);  // it did re-read
    EXPECT_DOUBLE_EQ(context_->linkSpeedGbps(), 400.0);
    EXPECT_NEAR(selector_->getAggregateEwmaBandwidth(), 45e9, 45e9 * 0.02);
    EXPECT_TRUE(selector_->isDeviceAvailable(kDev));
}

// A failed re-query keeps the last known speed, so there is nothing to
// re-seed from and the learned estimate stands.
TEST_F(RdmaContextLinkSpeedEventTest,
       SpeedChangeWithAFailedReReadChangesNothing) {
    fake_port.query_port_rc = EIO;
    fake_port.query_port_calls = 0;
    fire(speedChange());
    EXPECT_EQ(fake_port.query_port_calls, 1);  // it tried
    EXPECT_DOUBLE_EQ(context_->linkSpeedGbps(), 400.0);
    EXPECT_NEAR(selector_->getAggregateEwmaBandwidth(), 45e9, 45e9 * 0.02);
    EXPECT_TRUE(selector_->isDeviceAvailable(kDev));
}

// The complete address-refresh chain: a GID_CHANGE event re-queries both
// address components, publishes them into the local segment descriptor, and
// leaves the device available. All verbs are fakes, so no RNIC is required.
class RdmaAddressRefreshEventTest : public ::testing::Test {
   protected:
    void SetUp() override {
        fake_port = FakePortVerbs{};
        fake_port.active_speed = 128;
        fake_port.active_width = 2;
        fake_port.lid = kNewLid;
        fake_port.gid.raw[15] = kNewGidByte;

        topology_ = std::make_shared<Topology>();
        ASSERT_TRUE(topology_
                        ->parse(R"({"nics":[
                            {"name":"mc-fake-rnic","type":0,"numa_node":0}]})")
                        .ok());
        RdmaTransportTestPeer::bindTopology(transport_, topology_);

        metadata_ = std::make_shared<ControlService>("p2p", "", nullptr);
        RdmaTransportTestPeer::bindMetadata(transport_, metadata_);

        context_ = std::make_shared<RdmaContext>(transport_);
        params_ = std::make_shared<RdmaParams>();
        params_->device.port = kPort;
        params_->device.gid_index = fake_port.expected_gid_index;
        auto& verbs = RdmaContextTestPeer::verbs(*context_);
        verbs.ibv_query_port_default = fakeQueryPort;
        verbs.ibv_query_gid = fakeQueryGid;
        verbs.ibv_query_port_speed = fakeQueryPortSpeed;
        RdmaContextTestPeer::bindDevice(*context_, &fake_port.native, params_);

        ibv_gid old_gid{};
        old_gid.raw[15] = kOldGidByte;
        RdmaContextTestPeer::seedAddress(*context_, kDeviceName, kOldLid,
                                         fake_port.expected_gid_index, old_gid,
                                         RdmaContext::DEVICE_ENABLED);
        RdmaTransportTestPeer::bindContexts(transport_, {context_});

        ASSERT_TRUE(
            metadata_->segmentManager()
                .updateLocal([&](SegmentDesc& segment) -> Status {
                    segment.name = "local";
                    segment.type = SegmentType::Memory;
                    auto& devices =
                        std::get<MemorySegmentDesc>(segment.detail).devices;
                    DeviceDesc device;
                    device.name = kDeviceName;
                    device.lid = kOldLid;
                    device.gid = context_->gid();
                    devices.push_back(std::move(device));
                    return Status::OK();
                })
                .ok());

        workers_ = RdmaTransportTestPeer::makeWorkers(transport_);
        selector_ = workers_->getDeviceSelector();
        ASSERT_NE(selector_, nullptr);
        ASSERT_TRUE(selector_->isDeviceAvailable(kDev));
    }

    void TearDown() override {
        workers_.reset();
        RdmaTransportTestPeer::bindContexts(transport_, {});
        RdmaContextTestPeer::unbindDevice(*context_);
        context_.reset();
    }

    void fire(ibv_event_type type, int port = kPort) {
        ibv_async_event event{};
        event.event_type = type;
        event.element.port_num = port;
        RdmaTransportTestPeer::applyContextEvent(*workers_, kDev, *context_,
                                                 event);
    }

    DeviceDesc publishedDevice() const {
        auto local = metadata_->segmentManager().getLocal();
        auto* device = local ? local->findDevice(kDeviceName) : nullptr;
        return device ? *device : DeviceDesc{};
    }

    static constexpr int kDev = 0;
    static constexpr uint8_t kPort = 1;
    static constexpr uint16_t kOldLid = 7;
    static constexpr uint16_t kNewLid = 9;
    static constexpr uint8_t kOldGidByte = 0x11;
    static constexpr uint8_t kNewGidByte = 0x22;
    static constexpr const char* kDeviceName = "mc-fake-rnic";

    RdmaTransport transport_;
    std::shared_ptr<Topology> topology_;
    std::shared_ptr<ControlService> metadata_;
    std::shared_ptr<RdmaContext> context_;
    std::shared_ptr<RdmaParams> params_;
    std::unique_ptr<Workers> workers_;
    DeviceSelector* selector_ = nullptr;
};

TEST_F(RdmaAddressRefreshEventTest, GidChangeRefreshesPublishedAddress) {
    fire(IBV_EVENT_GID_CHANGE);

    const auto address = context_->address();
    EXPECT_EQ(address.lid, kNewLid);
    EXPECT_EQ(address.gid_index, fake_port.expected_gid_index);
    EXPECT_EQ(address.gid, "00:00:00:00:00:00:00:00:00:00:00:00:00:00:00:22");
    const auto published = publishedDevice();
    ASSERT_EQ(published.name, kDeviceName);
    EXPECT_EQ(published.lid, address.lid);
    EXPECT_EQ(published.gid, address.gid);
    EXPECT_TRUE(selector_->isDeviceAvailable(kDev));
}

TEST_F(RdmaAddressRefreshEventTest, LidChangeRefreshesPublishedAddress) {
    fake_port.gid.raw[15] = kOldGidByte;
    fire(IBV_EVENT_LID_CHANGE);

    const auto address = context_->address();
    EXPECT_EQ(address.lid, kNewLid);
    EXPECT_EQ(address.gid, "00:00:00:00:00:00:00:00:00:00:00:00:00:00:00:11");
    const auto published = publishedDevice();
    ASSERT_EQ(published.name, kDeviceName);
    EXPECT_EQ(published.lid, kNewLid);
}

TEST_F(RdmaAddressRefreshEventTest, AddressEventForAnotherPortIsIgnored) {
    const auto before = context_->address();

    fire(IBV_EVENT_GID_CHANGE, kPort + 1);

    const auto after = context_->address();
    EXPECT_EQ(after.lid, before.lid);
    EXPECT_EQ(after.gid, before.gid);
    EXPECT_EQ(fake_port.query_gid_calls, 0);
}

TEST_F(RdmaAddressRefreshEventTest, CqErrDoesNotResumePausedContext) {
    fire(IBV_EVENT_PORT_ERR);
    ASSERT_EQ(context_->status(), RdmaContext::DEVICE_PAUSED);
    ASSERT_FALSE(selector_->isDeviceAvailable(kDev));

    fire(IBV_EVENT_CQ_ERR);

    EXPECT_EQ(context_->status(), RdmaContext::DEVICE_PAUSED);
    EXPECT_FALSE(selector_->isDeviceAvailable(kDev));
}

TEST_F(RdmaAddressRefreshEventTest,
       NonPausableContextSkipsAddressAndMetadataRefresh) {
    ibv_gid old_gid{};
    old_gid.raw[15] = kOldGidByte;
    RdmaContextTestPeer::seedAddress(*context_, kDeviceName, kOldLid,
                                     fake_port.expected_gid_index, old_gid,
                                     RdmaContext::DEVICE_DISABLED);
    const auto before = context_->address();

    fire(IBV_EVENT_GID_CHANGE);

    EXPECT_EQ(fake_port.query_gid_calls, 0);
    EXPECT_EQ(context_->status(), RdmaContext::DEVICE_DISABLED);
    EXPECT_FALSE(selector_->isDeviceAvailable(kDev));
    const auto after = context_->address();
    EXPECT_EQ(after.lid, before.lid);
    EXPECT_EQ(after.gid, before.gid);
    const auto published = publishedDevice();
    EXPECT_EQ(published.lid, before.lid);
    EXPECT_EQ(published.gid, before.gid);
}

TEST_F(RdmaAddressRefreshEventTest,
       AddressChangeWhilePortDownKeepsNicUnavailable) {
    fake_port.state = IBV_PORT_DOWN;
    const auto before = context_->address();

    fire(IBV_EVENT_GID_CHANGE);

    const auto after = context_->address();
    EXPECT_EQ(after.lid, before.lid);
    EXPECT_EQ(after.gid, before.gid);
    EXPECT_EQ(fake_port.query_gid_calls, 0);
    EXPECT_EQ(context_->status(), RdmaContext::DEVICE_PAUSED);
    EXPECT_FALSE(selector_->isDeviceAvailable(kDev));
}

TEST_F(RdmaAddressRefreshEventTest, RefreshFailureKeepsOldAddressAndPausesNic) {
    fake_port.query_gid_rc = EIO;
    const auto before = context_->address();

    fire(IBV_EVENT_GID_CHANGE);

    const auto after = context_->address();
    EXPECT_EQ(after.lid, before.lid);
    EXPECT_EQ(after.gid, before.gid);
    EXPECT_EQ(context_->status(), RdmaContext::DEVICE_PAUSED);
    EXPECT_FALSE(selector_->isDeviceAvailable(kDev));
    const auto published = publishedDevice();
    ASSERT_EQ(published.name, kDeviceName);
    EXPECT_EQ(published.lid, before.lid);
    EXPECT_EQ(published.gid, before.gid);
}

TEST_F(RdmaAddressRefreshEventTest, PortActivePublishesInitiallyMissingNic) {
    // The port was down during setupLocalSegment(), so this NIC was omitted.
    // Its hardware address did not change while down; publication is still
    // required before it can be made selectable.
    fake_port.lid = kOldLid;
    fake_port.gid = {};
    fake_port.gid.raw[15] = kOldGidByte;
    ASSERT_TRUE(
        metadata_->segmentManager()
            .updateLocal([&](SegmentDesc& segment) -> Status {
                std::get<MemorySegmentDesc>(segment.detail).devices.clear();
                return Status::OK();
            })
            .ok());
    context_->pause();
    ASSERT_TRUE(selector_->setDeviceAvailable(kDev, false).ok());

    fire(IBV_EVENT_PORT_ACTIVE);

    EXPECT_EQ(context_->status(), RdmaContext::DEVICE_ENABLED);
    EXPECT_TRUE(selector_->isDeviceAvailable(kDev));
    const auto published = publishedDevice();
    ASSERT_EQ(published.name, kDeviceName);
    EXPECT_EQ(published.lid, kOldLid);
    EXPECT_EQ(published.gid, context_->address().gid);
}

TEST_F(RdmaAddressRefreshEventTest, PortActiveRefreshesBeforeReenable) {
    context_->pause();
    ASSERT_TRUE(selector_->setDeviceAvailable(kDev, false).ok());

    fire(IBV_EVENT_PORT_ACTIVE);

    EXPECT_EQ(context_->status(), RdmaContext::DEVICE_ENABLED);
    EXPECT_TRUE(selector_->isDeviceAvailable(kDev));
    EXPECT_EQ(context_->address().lid, kNewLid);
    EXPECT_EQ(publishedDevice().gid, context_->address().gid);
}

// A slice that hits the software timeout turns terminal here, not on the CQ,
// and its flush completion is not guaranteed to be polled, so the timeout
// path must return the selector's inflight charge itself.
class RdmaWorkersTimeoutTest : public ::testing::Test {
   protected:
    static constexpr int kDev = 1;
    static constexpr uint64_t kLen = 1 << 20;

    void SetUp() override {
        auto topology = std::make_shared<Topology>();
        ASSERT_TRUE(topology
                        ->parse(R"({"nics":[
                        {"name":"mc-tcp-0","type":1,"numa_node":0},
                        {"name":"mc-absent-rnic-1","type":0,"numa_node":0}]})")
                        .ok());
        Topology::MemEntry mem;
        mem.name = "cpu:0";
        mem.type = Topology::MEM_HOST;
        mem.numa_node = 0;
        mem.device_list[0].push_back(1);
        topology->mem_list_.push_back(mem);

        RdmaTransportTestPeer::bindTopology(transport_, topology);
        ASSERT_EQ(RdmaTransportTestPeer::initializeContexts(transport_), 0u);
        workers_ = RdmaTransportTestPeer::makeWorkers(transport_);
        selector_ = workers_->getDeviceSelector();
        ASSERT_TRUE(selector_->setDeviceAvailable(kDev, true).ok());

        // Charge the slice to the NIC exactly as selectOptimalDevice() does.
        task_ = RdmaTaskStorage::Get().allocate();
        task_->num_slices = 1;
        task_->status_word = PENDING;
        task_->first_error = PENDING;
        task_->ref();  // the batch's reference
        task_->ref();  // the slice's reference, dropped by updateSliceStatus()
        slice_ = RdmaSliceStorage::Get().allocate();
        slice_->task = task_;
        slice_->length = kLen;
        slice_->word = PENDING;
        slice_->enqueue_ts = 0;  // enqueued at t=0
        slice_->rail_monitor = nullptr;
        int chosen = -1;
        ASSERT_TRUE(selector_->allocate(kLen, "cpu:0", chosen).ok());
        ASSERT_EQ(chosen, kDev);
        slice_->source_dev_id = chosen;
        slice_->charged_dev = chosen;
        slice_->counted_lane = 0;  // as Workers::submit() marks it
        ASSERT_EQ(selector_->getInflightBytes(kDev), kLen);

        ctx_.inflight_slice_set.insert(slice_);
        RdmaTransportTestPeer::setSliceTimeout(*workers_, 1'000'000);  // 1 ms
    }

    void TearDown() override {
        if (slice_) RdmaSliceStorage::Get().deallocate(slice_);
        if (task_) task_->deref();  // drops the batch's reference; frees it
    }

    void expire() {
        RdmaTransportTestPeer::expireTimedOutSlices(*workers_, ctx_,
                                                    /*now_ns=*/2'000'000);
    }

    void expectTimedOutAndReleased() {
        EXPECT_EQ(slice_->word, TIMEOUT);
        EXPECT_TRUE(ctx_.inflight_slice_set.empty());
        EXPECT_EQ(slice_->charged_dev, -1);
        EXPECT_EQ(selector_->getInflightBytes(kDev), 0u);
    }

    RdmaTransport transport_;
    std::unique_ptr<Workers> workers_;
    DeviceSelector* selector_ = nullptr;
    RdmaTask* task_ = nullptr;
    RdmaSlice* slice_ = nullptr;
    RdmaTransportTestPeer::WorkerContext ctx_;
};

TEST_F(RdmaWorkersTimeoutTest, EndpointGoneReleasesSelectorInflightCharge) {
    slice_->ep_weak_ptr.reset();  // endpoint already gone
    ctx_.inflight_slices.store(1);

    expire();

    expectTimedOutAndReleased();
    EXPECT_EQ(ctx_.inflight_slices.load(), 0);
}

// The slice's endpoint is alive but no longer holds it (a neighbour's retry
// popped it with PENDING and its count), so markPrefix() finds no WR;
// the timeout path still has to fail it and return its charge.
TEST_F(RdmaWorkersTimeoutTest, NotOnQueueStillReleasesSelectorInflightCharge) {
    auto endpoint = std::make_shared<RdmaEndPoint>();  // never constructed
    slice_->ep_weak_ptr = endpoint;
    slice_->qp_index = 0;
    ctx_.inflight_slices.store(0);  // already dropped with the neighbour's

    expire();

    expectTimedOutAndReleased();
    EXPECT_EQ(ctx_.inflight_slices.load(), 0);
}

// The selector charges every slice when it is allocated, before it reaches a
// worker queue, so a NIC's inflight bytes already cover the slices being
// ordered. What actually precedes them is what the NIC owes minus this
// batch; each slice then also waits for the ones ordered ahead of it.
class RdmaWorkersArbitrationTest : public ::testing::Test {
   protected:
    static constexpr int kDev = 0;
    static constexpr uint64_t kNow = 1'000'000'000;

    void SetUp() override {
        auto topology = std::make_shared<Topology>();
        ASSERT_TRUE(
            topology
                ->parse(
                    R"({"nics":[{"name":"mc-absent-rnic-0","type":0,"numa_node":0}]})")
                .ok());
        Topology::MemEntry mem;
        mem.name = "cpu:0";
        mem.type = Topology::MEM_HOST;
        mem.numa_node = 0;
        mem.device_list[0].push_back(kDev);
        topology->mem_list_.push_back(mem);

        RdmaTransportTestPeer::bindTopology(transport_, topology);
        ASSERT_EQ(RdmaTransportTestPeer::initializeContexts(transport_), 0u);
        workers_ = RdmaTransportTestPeer::makeWorkers(transport_);
        selector_ = workers_->getDeviceSelector();
        ASSERT_TRUE(selector_->setDeviceAvailable(kDev, true).ok());

        // Pin the transmit estimate at exactly 1 GB/s, so one byte of
        // queueing is one nanosecond of predicted time: one metered interval
        // that moved 1 MiB in 1 MiB nanoseconds.
        auto params = selector_->getSchedulingParams();
        params.transmit_bandwidth_learning_rate = 0.0;  // adopt outright
        params.transmit_meter_interval_ns = 0;          // sample on demand
        selector_->setSchedulingParams(params);
        ASSERT_TRUE(selector_->setDeviceBandwidth(kDev, 25.0).ok());
        selector_->notePosted(kDev, 1 << 20, kNow);
        selector_->maybeSampleTransmit(kDev, kNow);
        selector_->notePostEnded(kDev, 1 << 20, kNow + (1 << 20));
        selector_->noteCompleted(kDev, 1 << 20);
        selector_->maybeSampleTransmit(kDev, kNow + (1 << 20));
        ASSERT_NEAR(selector_->getTransmitBandwidth(kDev), 1e9, 1.0);
        ASSERT_EQ(selector_->getPostedBytes(kDev), 0u);
    }

    void TearDown() override {
        for (auto* slice : slices_) RdmaSliceStorage::Get().deallocate(slice);
        for (auto* task : tasks_) task->deref();
    }

    // A slice of `length` bytes due `window_ns` from kNow, charged to the NIC
    // by the selector exactly as selectOptimalDevice() charges it.
    RdmaSlice* makeSlice(uint64_t length, uint64_t window_ns) {
        auto* task = RdmaTaskStorage::Get().allocate();
        task->num_slices = 1;
        task->status_word = PENDING;
        task->first_error = PENDING;
        task->ref();  // the batch's reference, dropped in TearDown
        task->request.deadline_ns = kNow + window_ns;
        auto* slice = RdmaSliceStorage::Get().allocate();
        slice->task = task;
        slice->length = length;
        slice->word = PENDING;
        slice->rail_monitor = nullptr;
        int chosen = -1;
        EXPECT_TRUE(selector_->allocate(length, "cpu:0", chosen).ok());
        EXPECT_EQ(chosen, kDev);
        slice->source_dev_id = chosen;
        slice->charged_dev = chosen;
        tasks_.push_back(task);
        slices_.push_back(slice);
        return slice;
    }

    RdmaTransport transport_;
    std::unique_ptr<Workers> workers_;
    DeviceSelector* selector_ = nullptr;
    std::vector<RdmaTask*> tasks_;
    std::vector<RdmaSlice*> slices_;
};

TEST_F(RdmaWorkersArbitrationTest, QueueAheadExcludesTheSlicesBeingOrdered) {
    auto* big = makeSlice(40'000, 200'000);    // 40us of a 200us window: 0.20
    auto* small = makeSlice(15'000, 100'000);  // 15us of a 100us window: 0.15
    // Charged to the NIC by the selector, but not yet handed to hardware.
    ASSERT_EQ(selector_->getInflightBytes(kDev), 55'000u);
    ASSERT_EQ(selector_->getPostedBytes(kDev), 0u);

    std::vector<RdmaSlice*> slices{small, big};
    RdmaTransportTestPeer::orderByDeadline(*workers_, slices, kDev, kNow);

    // The NIC has nothing to move yet, so `big` is simply the more urgent of
    // the two. Reading the allocation charge as queueing would count the
    // batch's own 55'000 bytes and put `small`'s tighter window on top
    // instead (0.70 vs 0.48).
    EXPECT_EQ(slices[0], big);
    EXPECT_EQ(slices[1], small);
}

TEST_F(RdmaWorkersArbitrationTest, QueueAheadCountsWorkOutsideTheBatch) {
    auto* big = makeSlice(40'000, 200'000);
    auto* small = makeSlice(15'000, 100'000);
    // Another batch's slices, already posted to this NIC: 200us of work
    // these two really do wait behind.
    selector_->notePosted(kDev, 200'000, kNow);

    std::vector<RdmaSlice*> slices{big, small};
    RdmaTransportTestPeer::orderByDeadline(*workers_, slices, kDev, kNow);

    // Behind it `small`'s 100us window is already gone (2.15) while `big`'s
    // 200us one is not (1.20), so the order flips.
    EXPECT_EQ(slices[0], small);
    EXPECT_EQ(slices[1], big);
    selector_->notePostEnded(kDev, 200'000, kNow);
}

// Two RDMA NICs, both reachable from the host buffer, and a Workers whose
// selector is set to adopt every selection sample outright.
class RdmaWorkersChargeTest : public ::testing::Test {
   protected:
    static constexpr uint64_t kLen = 1 << 20;
    static constexpr uint64_t kNow = 1'000'000'000;

    void SetUp() override {
        auto topology = std::make_shared<Topology>();
        ASSERT_TRUE(topology
                        ->parse(R"({"nics":[
                        {"name":"mc-absent-rnic-0","type":0,"numa_node":0},
                        {"name":"mc-absent-rnic-1","type":0,"numa_node":0}]})")
                        .ok());
        Topology::MemEntry mem;
        mem.name = "cpu:0";
        mem.type = Topology::MEM_HOST;
        mem.numa_node = 0;
        mem.device_list[0].push_back(0);
        mem.device_list[0].push_back(1);
        topology->mem_list_.push_back(mem);

        RdmaTransportTestPeer::bindTopology(transport_, topology);
        ASSERT_EQ(RdmaTransportTestPeer::initializeContexts(transport_), 0u);
        workers_ = RdmaTransportTestPeer::makeWorkers(transport_);
        selector_ = workers_->getDeviceSelector();
        auto params = selector_->getSchedulingParams();
        params.bandwidth_learning_rate = 0.0;  // adopt the sample
        selector_->setSchedulingParams(params);
        for (int dev : {0, 1}) {
            ASSERT_TRUE(selector_->setDeviceAvailable(dev, true).ok());
            ASSERT_TRUE(selector_->setDeviceBandwidth(dev, 25.0).ok());
        }

        task_ = RdmaTaskStorage::Get().allocate();
        task_->num_slices = 1;
        task_->status_word = PENDING;
        task_->first_error = PENDING;
        task_->ref();
        slice_ = RdmaSliceStorage::Get().allocate();
        slice_->task = task_;
        slice_->length = kLen;
        slice_->word = PENDING;
        slice_->rail_monitor = nullptr;
        // Allocated on NIC 0, as submitTransferTasks charges it.
        int chosen = -1;
        ASSERT_TRUE(
            selector_->allocate(kLen, "cpu:0", chosen, PRIO_HIGH, 1ULL << 0)
                .ok());
        ASSERT_EQ(chosen, 0);
        slice_->source_dev_id = chosen;
        slice_->charged_dev = chosen;
        ASSERT_EQ(selector_->getInflightBytes(0), kLen);
    }

    void TearDown() override {
        RdmaSliceStorage::Get().deallocate(slice_);
        task_->deref();
    }

    RdmaTransport transport_;
    std::unique_ptr<Workers> workers_;
    DeviceSelector* selector_ = nullptr;
    RdmaTask* task_ = nullptr;
    RdmaSlice* slice_ = nullptr;
};

// The CQ error path returns a slice's charge before re-submitting it, and
// the retry picks its device again. Without a fresh charge the NIC's
// inflight bytes miss the retry entirely and its completion teaches neither
// estimate, because the release is a no-op on an uncharged slice.
TEST_F(RdmaWorkersChargeTest, RetryIsRechargedAndStillLearns) {
    // The error path hands the charge back and re-submits.
    RdmaTransportTestPeer::releaseSliceQuota(*workers_, slice_, kNow, 0.0);
    ASSERT_EQ(slice_->charged_dev, -1);
    ASSERT_EQ(selector_->getInflightBytes(0), 0u);

    // The retry settles on the fallback NIC.
    RdmaTransportTestPeer::rechargeSlice(*workers_, slice_, 1);
    slice_->source_dev_id = 1;  // as selectFallbackDevice does next
    EXPECT_EQ(slice_->charged_dev, 1);
    EXPECT_EQ(selector_->getInflightBytes(1), kLen);
    EXPECT_EQ(selector_->getInflightBytes(0), 0u);

    // Its completion returns the charge and teaches the selector the rate
    // it saw. Without the recharge above the release would be a no-op on an
    // uncharged slice: the bytes would stay charged to nobody and the
    // sample would be lost.
    const double before = selector_->getAggregateEwmaBandwidth();
    RdmaTransportTestPeer::releaseSliceQuota(*workers_, slice_, kNow + kLen,
                                             kLen / 5e8);
    EXPECT_EQ(selector_->getInflightBytes(1), 0u);
    // Device 0 is untaught; device 1 adopted 0.5 GB/s in place of its seed.
    EXPECT_NEAR(selector_->getAggregateEwmaBandwidth(),
                before - 3.125e9 + 0.5e9, 1.0);
}

// A first attempt that falls back to another NIC is still charged to the
// one the allocator picked. The charge moves with the routing: the fallback
// NIC is charged first, then the original is paid back, so a release racing
// in between finds one of them on record and never both.
TEST_F(RdmaWorkersChargeTest, FallbackMovesTheChargeToTheNicItPostsOn) {
    RdmaTransportTestPeer::rechargeSlice(*workers_, slice_, 1);
    slice_->source_dev_id = 1;

    EXPECT_EQ(slice_->charged_dev, 1);
    EXPECT_EQ(selector_->getInflightBytes(0), 0u);
    EXPECT_EQ(selector_->getInflightBytes(1), kLen);

    RdmaTransportTestPeer::releaseSliceQuota(*workers_, slice_, kNow, 0.0);
    EXPECT_EQ(slice_->charged_dev, -1);
    EXPECT_EQ(selector_->getInflightBytes(0), 0u);
    EXPECT_EQ(selector_->getInflightBytes(1), 0u);
}

// A device the selector does not track cannot be charged. The slice keeps
// the charge it has rather than ending up charged to nobody, so the release
// still balances the NIC that was charged and nothing underflows.
TEST_F(RdmaWorkersChargeTest, ChargeOnAnUntrackedDeviceKeepsTheOldOne) {
    RdmaTransportTestPeer::rechargeSlice(*workers_, slice_, 999);

    EXPECT_EQ(slice_->charged_dev, 0);
    EXPECT_EQ(selector_->getInflightBytes(0), kLen);

    RdmaTransportTestPeer::releaseSliceQuota(*workers_, slice_, kNow, 0.0);
    EXPECT_EQ(slice_->charged_dev, -1);
    EXPECT_EQ(selector_->getInflightBytes(0), 0u);
}

// With qp_pools several worker lanes share a queue pair, so the lane that
// sweeps a slice off it is often not the lane that enqueued it. The sweep
// must give the accounting back to the owner: its set entry, its place in
// its inflight count, and its selector charge.
TEST(RdmaWorkersOwnershipTest, SweepByAnotherLaneIsRoutedToTheOwner) {
    constexpr int kDev = 1;
    constexpr uint64_t kLen = 1 << 20;
    auto topology = std::make_shared<Topology>();
    ASSERT_TRUE(topology
                    ->parse(R"({"nics":[
                        {"name":"mc-tcp-0","type":1,"numa_node":0},
                        {"name":"mc-absent-rnic-1","type":0,"numa_node":0}]})")
                    .ok());
    Topology::MemEntry mem;
    mem.name = "cpu:0";
    mem.type = Topology::MEM_HOST;
    mem.numa_node = 0;
    mem.device_list[0].push_back(kDev);
    topology->mem_list_.push_back(mem);

    RdmaTransport transport;
    RdmaTransportTestPeer::bindTopology(transport, topology);
    ASSERT_EQ(RdmaTransportTestPeer::initializeContexts(transport), 0u);
    auto workers = RdmaTransportTestPeer::makeWorkers(transport);
    auto* selector = workers->getDeviceSelector();
    ASSERT_TRUE(selector->setDeviceAvailable(kDev, true).ok());
    RdmaTransportTestPeer::makeWorkerContexts(*workers, 2);
    auto& lane_a = RdmaTransportTestPeer::workerContext(*workers, 0);
    auto& lane_b = RdmaTransportTestPeer::workerContext(*workers, 1);

    // Lane B enqueued and posted the slice.
    auto* task = RdmaTaskStorage::Get().allocate();
    task->num_slices = 1;
    task->status_word = PENDING;
    task->first_error = PENDING;
    task->ref();
    auto* slice = RdmaSliceStorage::Get().allocate();
    slice->task = task;
    slice->length = kLen;
    slice->word = PENDING;
    slice->rail_monitor = nullptr;
    slice->owner_worker = 1;
    slice->counted_lane = 1;  // as Workers::submit() marks it
    int chosen = -1;
    ASSERT_TRUE(selector->allocate(kLen, "cpu:0", chosen).ok());
    slice->source_dev_id = chosen;
    slice->charged_dev = chosen;
    RdmaTransportTestPeer::notePostedSlice(*workers, slice);
    lane_b.inflight_slice_set.insert(slice);
    lane_b.inflight_slices.store(1);
    // Lane A still holds an entry from an earlier attempt of the same slice
    // (a retry moved it to lane B before A's set was drained).
    lane_a.inflight_slice_set.insert(slice);
    ASSERT_EQ(selector->getInflightBytes(kDev), kLen);
    ASSERT_EQ(selector->getPostedBytes(kDev), kLen);

    // Lane A sweeps it off the shared queue pair.
    RdmaTransportTestPeer::retireSweptSlice(*workers, lane_a, slice,
                                            getCurrentTimeInNano());

    EXPECT_EQ(lane_a.inflight_slices.load(), 0);  // not lane A's to discount
    EXPECT_EQ(lane_b.inflight_slices.load(), 0);
    // A took out its own stale entry; B's is handed over, not touched.
    EXPECT_TRUE(lane_a.inflight_slice_set.empty());
    EXPECT_EQ(lane_b.inflight_slice_set.count(slice), 1u);  // owner erases it
    EXPECT_EQ(selector->getInflightBytes(kDev), 0u);
    EXPECT_EQ(selector->getPostedBytes(kDev), 0u);

    // ...on its own next pass.
    RdmaTransportTestPeer::drainReclaimed(*workers, lane_b);
    EXPECT_TRUE(lane_b.inflight_slice_set.empty());

    RdmaTransportTestPeer::destroyWorkerContexts(*workers);
    RdmaSliceStorage::Get().deallocate(slice);
    task->deref();
}

TEST(TentUpdateSliceStatusTest, SingleSliceDoesNotOverwriteCanceledTask) {
    auto* task = RdmaTaskStorage::Get().allocate();
    task->num_slices = 1;
    task->status_word = CANCELED;
    task->ref_count.store(2, std::memory_order_relaxed);

    auto* slice = RdmaSliceStorage::Get().allocate();
    slice->task = task;
    slice->length = 4096;
    slice->word = PENDING;

    EXPECT_TRUE(updateSliceStatus(slice, COMPLETED));
    EXPECT_EQ(task->status_word, CANCELED);
    EXPECT_EQ(task->ref_count.load(std::memory_order_acquire), 1);

    RdmaSliceStorage::Get().deallocate(slice);
    task->deref();
}

TEST(TentSlabAllocatorTest, ExitingThreadReturnsCachedBlocksToGlobalPool) {
    struct EphemeralObj {
        uint64_t magic = 0xabcdef0123456789ULL;
    };
    auto& slab = Slab<EphemeralObj>::Get();
    // Stay strictly below kMaxFreeListSizeInThread so nothing overflows to
    // the global free list before the thread exits.
    constexpr size_t kCount = SlabBase::kMaxFreeListSizeInThread / 2;
    std::unordered_set<EphemeralObj*> thread_blocks;
    thread_blocks.reserve(kCount);
    std::thread short_lived([&]() {
        std::vector<EphemeralObj*> ptrs;
        ptrs.reserve(kCount);
        for (size_t i = 0; i < kCount; ++i) {
            auto* p = slab.allocate();
            ASSERT_NE(p, nullptr);
            ptrs.push_back(p);
            thread_blocks.insert(p);
        }
        for (auto* p : ptrs) slab.deallocate(p);
    });
    short_lived.join();

    // A fresh thread must reuse the exited thread's returned blocks from the
    // global pool instead of leaking them for the process lifetime.
    std::thread consumer([&]() {
        std::vector<EphemeralObj*> reused;
        reused.reserve(kCount);
        size_t hits = 0;
        for (size_t i = 0; i < kCount; ++i) {
            auto* p = slab.allocate();
            ASSERT_NE(p, nullptr);
            if (thread_blocks.count(p)) ++hits;
            reused.push_back(p);
        }
        EXPECT_EQ(hits, kCount);
        for (auto* p : reused) slab.deallocate(p);
    });
    consumer.join();
}

TEST(TentSlabAllocatorTest, ThreadExitAfterSlabDestroyedIsSafe) {
    std::atomic<bool> cached{false};
    std::atomic<bool> slab_destroyed{false};
    std::thread worker;
    {
        SlabBase local_slab(64);
        worker = std::thread([&]() {
            void* p = local_slab.allocate();
            EXPECT_NE(p, nullptr);
            if (p) local_slab.deallocate(p);
            cached.store(true, std::memory_order_release);
            while (!slab_destroyed.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
        });
        while (!cached.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
    }
    slab_destroyed.store(true, std::memory_order_release);
    worker.join();
}

TEST(TentSlabAllocatorTest, CrossThreadGlobalFreeListTransfer) {
    struct CrossThreadObj {
        uint64_t val = 42;
    };
    auto& slab = Slab<CrossThreadObj>::Get();
    constexpr size_t kCount = SlabBase::kMaxFreeListSizeInThread + 1024;
    std::vector<CrossThreadObj*> produced;
    produced.reserve(kCount);
    std::thread producer([&]() {
        for (size_t i = 0; i < kCount; ++i) {
            auto* p = slab.allocate();
            ASSERT_NE(p, nullptr);
            p->val = i + 1;
            produced.push_back(p);
        }
    });
    producer.join();

    // Consumer deallocates on a different thread, overflowing its local ring
    // into the global vector free list.
    std::thread consumer([&]() {
        for (auto* p : produced) slab.deallocate(p);
    });
    consumer.join();

    // Another thread refills from the global vector free list.
    std::vector<CrossThreadObj*> reallocated;
    reallocated.reserve(kCount);
    for (size_t i = 0; i < kCount; ++i) {
        auto* p = slab.allocate();
        ASSERT_NE(p, nullptr);
        EXPECT_EQ(p->val, 42u);
        reallocated.push_back(p);
    }
    for (auto* p : reallocated) slab.deallocate(p);
}

// What the completion path owes the NIC's accounting, driven with a
// synthesized work completion: a successful one hands back the slice's
// charge and its place in the backlog, then feeds the meter the bytes it
// moved. An unsuccessful one returns the same accounting but teaches
// nothing -- a flush burst must not drag the estimate down.
class RdmaWorkersCompletionTest : public ::testing::Test {
   protected:
    static constexpr int kDev = 1;
    static constexpr uint64_t kLen = 1 << 20;
    static constexpr uint64_t kNow = 1'000'000'000;

    void SetUp() override {
        auto topology = std::make_shared<Topology>();
        ASSERT_TRUE(topology
                        ->parse(R"({"nics":[
                        {"name":"mc-tcp-0","type":1,"numa_node":0},
                        {"name":"mc-absent-rnic-1","type":0,"numa_node":0}]})")
                        .ok());
        Topology::MemEntry mem;
        mem.name = "cpu:0";
        mem.type = Topology::MEM_HOST;
        mem.numa_node = 0;
        mem.device_list[0].push_back(kDev);
        topology->mem_list_.push_back(mem);

        RdmaTransportTestPeer::bindTopology(transport_, topology);
        ASSERT_EQ(RdmaTransportTestPeer::initializeContexts(transport_), 0u);
        workers_ = RdmaTransportTestPeer::makeWorkers(transport_);
        selector_ = workers_->getDeviceSelector();
        ASSERT_TRUE(selector_->setDeviceAvailable(kDev, true).ok());
        auto params = selector_->getSchedulingParams();
        params.transmit_bandwidth_learning_rate = 0.0;  // adopt outright
        params.transmit_meter_interval_ns = 0;          // sample on demand
        selector_->setSchedulingParams(params);
        ASSERT_TRUE(selector_->setDeviceBandwidth(kDev, 25.0).ok());

        task_ = RdmaTaskStorage::Get().allocate();
        task_->num_slices = 1;
        task_->status_word = PENDING;
        task_->first_error = PENDING;
        task_->ref();  // the batch's reference
        task_->ref();  // the slice's, dropped when it turns terminal
        slice_ = RdmaSliceStorage::Get().allocate();
        slice_->task = task_;
        slice_->length = kLen;
        slice_->word = PENDING;
        slice_->rail_monitor = nullptr;
        // Queued for a while before it was posted: the busy stretch must
        // start at submit_ts, not enqueue_ts.
        slice_->enqueue_ts = kNow - kLen;
        slice_->submit_ts = kNow;
        int chosen = -1;
        ASSERT_TRUE(selector_->allocate(kLen, "cpu:0", chosen).ok());
        ASSERT_EQ(chosen, kDev);
        slice_->source_dev_id = chosen;
        slice_->charged_dev = chosen;
        // Posted to the hardware, and its endpoint is still around (never
        // constructed, so acknowledge() sweeps nothing).
        endpoint_ = std::make_shared<RdmaEndPoint>();
        slice_->ep_weak_ptr = endpoint_;
        RdmaTransportTestPeer::notePostedSlice(*workers_, slice_);
        ASSERT_EQ(selector_->getPostedBytes(kDev), kLen);
        // The meter's interval opens with the NIC holding this backlog.
        selector_->maybeSampleTransmit(kDev, kNow);
    }

    void TearDown() override {
        for (auto* slice : extra_slices_)
            RdmaSliceStorage::Get().deallocate(slice);
        for (auto* task : extra_tasks_) releaseTask(task);
        if (slice_) RdmaSliceStorage::Get().deallocate(slice_);
        if (task_) releaseTask(task_);
    }

    // The endpoint is never constructed, so acknowledge() sweeps nothing
    // and a slice completed here never turns terminal; only the cancel
    // paths drop the slice's reference. Drop whatever is left.
    static void releaseTask(RdmaTask* task) {
        for (int n = task->ref_count.load(); n > 0; --n) task->deref();
    }

    // Another slice on the same NIC, charged and posted at `submit_ts` the
    // way asyncPostSend does it.
    RdmaSlice* makeSlice(uint64_t submit_ts) {
        auto* task = RdmaTaskStorage::Get().allocate();
        task->num_slices = 1;
        task->status_word = PENDING;
        task->first_error = PENDING;
        task->ref();  // the batch's reference
        task->ref();  // the slice's, dropped when it turns terminal
        auto* slice = RdmaSliceStorage::Get().allocate();
        slice->task = task;
        slice->length = kLen;
        slice->word = PENDING;
        slice->rail_monitor = nullptr;
        slice->enqueue_ts = submit_ts - kLen;
        slice->submit_ts = submit_ts;
        int chosen = -1;
        EXPECT_TRUE(selector_->allocate(kLen, "cpu:0", chosen).ok());
        slice->source_dev_id = chosen;
        slice->charged_dev = chosen;
        slice->ep_weak_ptr = endpoint_;
        RdmaTransportTestPeer::notePostedSlice(*workers_, slice);
        extra_tasks_.push_back(task);
        extra_slices_.push_back(slice);
        return slice;
    }

    void completeAt(RdmaSlice* slice, ibv_wc_status status, uint64_t poll_ts,
                    bool last_in_pass = true) {
        ibv_wc wc{};
        wc.wr_id = reinterpret_cast<uint64_t>(slice);
        wc.status = status;
        RdmaTransportTestPeer::handleCompletion(
            *workers_, ctx_, *RdmaTransportTestPeer::contextSet(transport_)[0],
            wc, poll_ts, last_in_pass);
    }

    void complete(ibv_wc_status status) {
        completeAt(slice_, status, kNow + kLen);  // one byte per nanosecond
    }

    RdmaTransport transport_;
    std::unique_ptr<Workers> workers_;
    DeviceSelector* selector_ = nullptr;
    RdmaTask* task_ = nullptr;
    RdmaSlice* slice_ = nullptr;
    std::shared_ptr<RdmaEndPoint> endpoint_;
    RdmaTransportTestPeer::WorkerContext ctx_;
    std::vector<RdmaTask*> extra_tasks_;
    std::vector<RdmaSlice*> extra_slices_;
};

// One poll pass stamps every completion it reaps with the same timestamp.
// Sampled at each of them, the first would divide its own bytes by the
// busy time of the whole group, and the rest -- same timestamp, no later
// than the baseline it just moved -- would be ignored: 0.5 GB/s for a
// link that moved 2 MiB in 2 MiB ns. The pass samples once, at its end.
TEST_F(RdmaWorkersCompletionTest, OnlyTheLastCompletionOfAPassSamples) {
    auto* second = makeSlice(kNow);  // same burst: 2 MiB posted at kNow
    ASSERT_EQ(selector_->getPostedBytes(kDev), 2 * kLen);

    completeAt(slice_, IBV_WC_SUCCESS, kNow + 2 * kLen, /*last_in_pass=*/false);
    completeAt(second, IBV_WC_SUCCESS, kNow + 2 * kLen, /*last_in_pass=*/true);

    EXPECT_NEAR(selector_->getTransmitBandwidth(kDev), 1e9, 1.0);
}

TEST_F(RdmaWorkersCompletionTest, SuccessFeedsTheMeter) {
    complete(IBV_WC_SUCCESS);

    EXPECT_EQ(slice_->charged_dev, -1);
    EXPECT_EQ(selector_->getInflightBytes(kDev), 0u);
    EXPECT_EQ(selector_->getPostedBytes(kDev), 0u);
    EXPECT_NEAR(selector_->getTransmitBandwidth(kDev), 1e9, 1.0);
}

// The workers' half of the busy-time meter. Which stretches get charged for
// the bytes is decided by the timestamps this layer hands down -- the
// slice's submit_ts when it reaches the hardware, the poll timestamp when it
// leaves -- and nothing else pins that wiring. Two bursts far apart, each
// moved at one byte per nanosecond, have to read as one byte per nanosecond:
// the wait between them is the NIC having nothing to do, not a slow link.
TEST_F(RdmaWorkersCompletionTest, IdleBetweenBurstsIsNotChargedToTheLink) {
    complete(IBV_WC_SUCCESS);  // kNow -> kNow + kLen
    ASSERT_NEAR(selector_->getTransmitBandwidth(kDev), 1e9, 1.0);
    ASSERT_EQ(selector_->getPostedBytes(kDev), 0u);  // the NIC goes idle

    // The next burst starts ten times its own wire time later.
    const uint64_t start = kNow + 10 * kLen;
    auto* second = makeSlice(start);
    completeAt(second, IBV_WC_SUCCESS, start + kLen);

    EXPECT_NEAR(selector_->getTransmitBandwidth(kDev), 1e9, 1.0);
}

// A slice that fails carries no wire time to learn from, but it does end a
// busy stretch: the meter must not later charge its bytes-less span to the
// next sample.
TEST_F(RdmaWorkersCompletionTest, AFailedSliceEndsItsStretchWithoutTeaching) {
    task_->cancel_requested.store(true);  // stop short of a re-submit
    complete(IBV_WC_RETRY_EXC_ERR);
    ASSERT_DOUBLE_EQ(selector_->getTransmitBandwidth(kDev), 3.125e9);  // seed
    ASSERT_EQ(selector_->getPostedBytes(kDev), 0u);

    // The failure abandoned the meter's interval: the next completion only
    // rebuilds the baselines, and its busy time -- not the failed slice's --
    // is what the completion after that divides its bytes into.
    const uint64_t start = kNow + 10 * kLen;
    auto* second = makeSlice(start);
    completeAt(second, IBV_WC_SUCCESS, start + kLen);
    ASSERT_DOUBLE_EQ(selector_->getTransmitBandwidth(kDev), 3.125e9);

    auto* third = makeSlice(start + kLen);
    completeAt(third, IBV_WC_SUCCESS, start + 2 * kLen);  // one byte per ns
    EXPECT_NEAR(selector_->getTransmitBandwidth(kDev), 1e9, 1.0);
}

// A slice resolved before its completion is polled -- timed out through a
// stale entry on another lane, or cancelled by a teardown -- was re-counted
// here when it was re-queued, and nothing but its completion is left to
// take it out of this lane's count again.
TEST_F(RdmaWorkersCompletionTest, ResolvedSliceStillLeavesTheLaneCount) {
    slice_->word = TIMEOUT;
    slice_->counted_lane = 0;
    ctx_.inflight_slices.store(1);

    complete(IBV_WC_SUCCESS);

    EXPECT_EQ(ctx_.inflight_slices.load(), 0);
    EXPECT_EQ(slice_->charged_dev, -1);
    EXPECT_EQ(selector_->getPostedBytes(kDev), 0u);
}

// A predecessor swept along with a COMPLETED slice did move its bytes; its
// own completion is still coming to credit them, so the meter's interval
// must survive the sweep.
TEST_F(RdmaWorkersCompletionTest, SweptAsCompletedKeepsTheMeterInterval) {
    RdmaTransportTestPeer::retireSweptSlice(*workers_, ctx_, slice_,
                                            kNow + kLen, /*bytes_moved=*/true);
    selector_->noteCompleted(kDev, kLen);
    selector_->maybeSampleTransmit(kDev, kNow + kLen);  // one byte per ns
    EXPECT_NEAR(selector_->getTransmitBandwidth(kDev), 1e9, 1.0);
}

// One swept with FAILED or TIMEOUT did not: its busy time has nothing to be
// divided into, so the next sample only rebuilds the baselines.
TEST_F(RdmaWorkersCompletionTest, SweptAsFailedAbandonsTheMeterInterval) {
    RdmaTransportTestPeer::retireSweptSlice(*workers_, ctx_, slice_,
                                            kNow + kLen);
    selector_->noteCompleted(kDev, kLen);
    selector_->maybeSampleTransmit(kDev, kNow + kLen);
    EXPECT_DOUBLE_EQ(selector_->getTransmitBandwidth(kDev), 3.125e9);  // seed
}

TEST_F(RdmaWorkersCompletionTest, FlushedCompletionTeachesNothing) {
    // A queue pair reset flushes every posted work request at once; those
    // completions carry no wire time.
    task_->cancel_requested.store(true);  // stop short of a re-submit
    complete(IBV_WC_WR_FLUSH_ERR);

    EXPECT_EQ(slice_->charged_dev, -1);
    EXPECT_EQ(selector_->getInflightBytes(kDev), 0u);
    EXPECT_EQ(selector_->getPostedBytes(kDev), 0u);
    EXPECT_DOUBLE_EQ(selector_->getTransmitBandwidth(kDev), 3.125e9);  // seed
}

// A queue pair shared by two worker lanes (the qp_pools layout): the lane
// that sweeps a completion off it is not the lane that enqueued the slices,
// so acknowledge() hands back slices belonging to somebody else. Everything
// the sweep gives back has to land on the owner.
class RdmaWorkersSharedQpTest : public ::testing::Test {
   protected:
    static constexpr int kDev = 1;
    static constexpr uint64_t kLen = 1 << 20;

    // Verbs stand-ins: enough for a context to hand out a protection domain
    // and a completion queue, and for an endpoint to create its queue pairs.
    struct FakeState {
        ibv_context native{};
        ibv_pd pd{};
        ibv_cq cq{};
        ibv_qp qp[16]{};
        int next_qp = 0;
        int post_send_rc = 0;
        int post_send_bad_wr_index = -1;
        ibv_mr mr{};
    };
    static FakeState fake;
    // Posting order as the hardware saw it: postSend appends every work
    // request it is handed, so a poller can replay completions in that order.
    static std::mutex post_mutex;
    static std::vector<RdmaSlice*> post_order;
    static std::vector<int> post_flags;
    static std::vector<ibv_wc> cq_completions;

    static ibv_cq* createCq(ibv_context*, int, void*, ibv_comp_channel*, int) {
        return &fake.cq;
    }
    static int destroyCq(ibv_cq*) { return 0; }
    static ibv_qp* createQp(ibv_pd*, ibv_qp_init_attr*) {
        return &fake.qp[fake.next_qp++];
    }
    static int destroyQp(ibv_qp*) { return 0; }
    static int modifyQp(ibv_qp*, ibv_qp_attr*, int) { return 0; }
    static ibv_mr* regMr(ibv_pd*, void*, size_t, int) { return &fake.mr; }
    static int deregMr(ibv_mr*) { return 0; }
    static int pollCq(ibv_cq*, int num_entries, ibv_wc* wc) {
        const int count = std::min(num_entries, (int)cq_completions.size());
        std::copy_n(cq_completions.begin(), count, wc);
        cq_completions.erase(cq_completions.begin(),
                             cq_completions.begin() + count);
        return count;
    }

    // ibv_post_send is an inline over qp->context->ops, so a fake context
    // with this op lets submitSlices run for real against the fake QPs.
    static int postSend(ibv_qp*, ibv_send_wr* wr, ibv_send_wr** bad_wr) {
        std::lock_guard<std::mutex> guard(post_mutex);
        if (fake.post_send_rc) {
            const int index = fake.post_send_bad_wr_index;
            auto* failed = wr;
            for (int i = 0; failed && i < index; ++i) {
                post_order.push_back(
                    reinterpret_cast<RdmaSlice*>(failed->wr_id));
                post_flags.push_back(failed->send_flags);
                failed = failed->next;
            }
            *bad_wr = index >= 0 ? failed : nullptr;
            return fake.post_send_rc;
        }
        for (auto* w = wr; w; w = w->next) {
            post_order.push_back(reinterpret_cast<RdmaSlice*>(w->wr_id));
            post_flags.push_back(w->send_flags);
        }
        *bad_wr = nullptr;
        return 0;
    }

    void SetUp() override {
        fake = FakeState{};
        {
            std::lock_guard<std::mutex> guard(post_mutex);
            post_order.clear();
            post_flags.clear();
            cq_completions.clear();
        }
        fake.native.num_comp_vectors = 1;
        fake.native.ops.poll_cq = pollCq;
        fake.native.ops.post_send = postSend;
        fake.cq.context = &fake.native;
        for (auto& qp : fake.qp) qp.context = &fake.native;

        auto topology = std::make_shared<Topology>();
        ASSERT_TRUE(topology
                        ->parse(R"({"nics":[
                        {"name":"mc-tcp-0","type":1,"numa_node":0},
                        {"name":"mc-absent-rnic-1","type":0,"numa_node":0}]})")
                        .ok());
        Topology::MemEntry mem;
        mem.name = "cpu:0";
        mem.type = Topology::MEM_HOST;
        mem.numa_node = 0;
        mem.device_list[0].push_back(kDev);
        topology->mem_list_.push_back(mem);
        RdmaTransportTestPeer::bindTopology(transport_, topology);
        ASSERT_EQ(RdmaTransportTestPeer::initializeContexts(transport_), 0u);
        workers_ = RdmaTransportTestPeer::makeWorkers(transport_);
        selector_ = workers_->getDeviceSelector();
        ASSERT_TRUE(selector_->setDeviceAvailable(kDev, true).ok());
        RdmaTransportTestPeer::makeWorkerContexts(*workers_, 2);

        // One queue pair for both lanes, the layout that makes the sweep
        // cross lanes.
        params_ = std::make_shared<RdmaParams>();
        params_->device.num_cq_list = 1;
        params_->endpoint.qp_mul_factor = 1;

        context_ = RdmaTransportTestPeer::contextSet(transport_)[kDev];
        auto& verbs = RdmaContextTestPeer::verbs(*context_);
        verbs.ibv_create_cq = createCq;
        verbs.ibv_destroy_cq = destroyCq;
        verbs.ibv_create_qp = createQp;
        verbs.ibv_destroy_qp = destroyQp;
        verbs.ibv_modify_qp = modifyQp;
        verbs.ibv_reg_mr_default = regMr;
        verbs.ibv_dereg_mr = deregMr;
        RdmaContextTestPeer::bindDevice(*context_, &fake.native, params_);
        ASSERT_EQ(cq_.construct(context_.get(), 4096, 0), 0);
        ASSERT_EQ(notify_cq_.construct(context_.get(), 4096, 0), 0);
        RdmaContextTestPeer::bindResources(*context_, &fake.pd, {&cq_},
                                           &notify_cq_);
        ibv_gid local_gid{};
        local_gid.raw[15] = 0x11;
        RdmaContextTestPeer::seedAddress(*context_, "mc-absent-rnic-1",
                                         /*lid=*/7, /*gid_index=*/3, local_gid,
                                         RdmaContext::DEVICE_ENABLED);

        endpoint_ = std::make_shared<RdmaEndPoint>();
        ASSERT_EQ(
            endpoint_->construct(context_.get(), &params_->endpoint, "peer:0"),
            0);
    }

    void TearDown() override {
        cancelQueuedRetries();
        // The endpoint goes first: deconstruct() returns its work-request
        // quota through the context's completion queue, which
        // unbindResources takes away below.
        endpoint_.reset();
        tl_wid = -1;
        for (auto* slice : slices_) RdmaSliceStorage::Get().deallocate(slice);
        for (auto* task : tasks_) task->deref();
        if (workers_) RdmaTransportTestPeer::destroyWorkerContexts(*workers_);
        if (context_) {
            ASSERT_EQ(RdmaContextTestPeer::unbindResources(*context_), 0);
            RdmaContextTestPeer::unbindDevice(*context_);
        }
    }

    void loadRailMonitor(RailMonitor& rail, int cooldown_secs = 30,
                         int error_threshold = 1) {
        auto local = std::make_shared<Topology>();
        auto remote = std::make_shared<Topology>();
        const auto kTopologyJson =
            std::string(R"({"nics":[{"name":"test-tcp","type":1,
                "numa_node":0},{"name":"test-rdma","type":0,
                "numa_node":0}],"mems":[{"name":"host0","type":0,
                "numa_node":0,"device_list":{"rank0":[)") +
            std::to_string(kDev) + R"(]}}]})";
        ASSERT_TRUE(local->parse(kTopologyJson).ok());
        ASSERT_TRUE(remote->parse(kTopologyJson).ok());
        Config config;
        config.set(RailMonitor::kCfgErrorThreshold, error_threshold);
        config.set(RailMonitor::kCfgCooldownSecs, cooldown_secs);
        ASSERT_TRUE(rail.load(local, remote, "", &config).ok());
    }

    void cancelQueuedRetries() {
        if (!workers_) return;
        for (int lane_id = 0; lane_id < 2; ++lane_id) {
            auto& lane =
                RdmaTransportTestPeer::workerContext(*workers_, lane_id);
            for (int priority = PRIO_HIGH; priority <= PRIO_LOW; ++priority) {
                std::vector<RdmaSliceList> queued;
                lane.queues[priority].pop(queued);
                for (const auto& list : queued) {
                    auto* slice = list.first;
                    for (int i = 0; i < list.num_slices && slice; ++i) {
                        RdmaTransportTestPeer::discountFromOwner(*workers_,
                                                                 lane, slice);
                        lane.inflight_slice_set.erase(slice);
                        if (slice->word == PENDING) {
                            updateSliceStatus(slice, CANCELED);
                        }
                        EXPECT_EQ(slice->task->ref_count.load(), 1);
                        slice->rail_monitor = nullptr;
                        slice = slice->next;
                    }
                }
            }
        }
    }

    // A slice with a task behind it, not yet posted anywhere.
    RdmaSlice* makeSlice() {
        auto* task = RdmaTaskStorage::Get().allocate();
        task->num_slices = 1;
        task->status_word = PENDING;
        task->first_error = PENDING;
        task->request.opcode = Request::WRITE;
        task->ref();  // the batch's reference
        task->ref();  // the slice's, dropped by updateSliceStatus()
        auto* slice = RdmaSliceStorage::Get().allocate();
        slice->task = task;
        slice->length = kLen;
        slice->word = PENDING;
        slice->rail_monitor = nullptr;
        tasks_.push_back(task);
        slices_.push_back(slice);
        return slice;
    }

    // A slice charged to the NIC, owned by `lane`, and posted on the shared
    // queue pair.
    RdmaSlice* postSlice(
        int lane, uint64_t enqueue_ts, bool signaled = true,
        const std::shared_ptr<RdmaEndPoint>& endpoint = nullptr) {
        auto* task = RdmaTaskStorage::Get().allocate();
        task->num_slices = 1;
        task->status_word = PENDING;
        task->first_error = PENDING;
        task->ref();  // the batch's reference
        task->ref();  // the slice's, dropped by updateSliceStatus()
        auto* slice = RdmaSliceStorage::Get().allocate();
        slice->task = task;
        slice->length = kLen;
        slice->word = PENDING;
        slice->rail_monitor = nullptr;
        slice->enqueue_ts = enqueue_ts;
        slice->owner_worker = lane;
        int chosen = -1;
        EXPECT_TRUE(selector_->allocate(kLen, "cpu:0", chosen).ok());
        slice->source_dev_id = chosen;
        slice->charged_dev = chosen;
        slice->counted_lane = lane;  // as Workers::submit() marks it
        auto& ctx = RdmaTransportTestPeer::workerContext(*workers_, lane);
        ctx.inflight_slices.fetch_add(1);
        // Posted straight away, as the hook inside submitSlices does it.
        RdmaTransportTestPeer::markPosted(*workers_, ctx, slice, enqueue_ts);
        RdmaEndPointTestPeer::pretendPosted(endpoint ? endpoint : endpoint_, 0,
                                            slice, signaled);
        tasks_.push_back(task);
        slices_.push_back(slice);
        return slice;
    }

    // Drive one completion for `slice` through lane 0's poll path.
    void completeWith(RdmaSlice* slice, ibv_wc_status status,
                      uint64_t poll_ts = 1'000'000,
                      bool queue_already_drained = false,
                      bool completion_owed = true) {
        ibv_wc wc{};
        wc.wr_id = reinterpret_cast<uint64_t>(slice);
        wc.status = status;
        RdmaTransportTestPeer::handleCompletion(
            *workers_, RdmaTransportTestPeer::workerContext(*workers_, 0),
            *context_, wc, poll_ts, true, queue_already_drained,
            completion_owed);
    }

    // What asyncPostSend does with a re-queued slice on its next pass, minus
    // the routing it needs a live segment for: take it off the lane's queue,
    // charge it again and put it back on the queue pair at `post_ts`.
    void repost(RdmaSlice* slice, int lane, uint64_t post_ts = 1'000'000) {
        auto& ctx = RdmaTransportTestPeer::workerContext(*workers_, lane);
        std::vector<RdmaSliceList> drained;
        ctx.queues[slice->priority].pop(drained);
        ASSERT_EQ(drained.size(), 1u);
        ASSERT_EQ(drained[0].first, slice);
        RdmaTransportTestPeer::rechargeSlice(*workers_, slice, kDev);
        RdmaTransportTestPeer::markPosted(*workers_, ctx, slice, post_ts);
        RdmaEndPointTestPeer::pretendPosted(endpoint_, 0, slice);
    }

    RdmaTransport transport_;
    std::shared_ptr<RdmaParams> params_;
    std::shared_ptr<RdmaContext> context_;
    RdmaCQ cq_;
    RdmaCQ notify_cq_;
    std::shared_ptr<RdmaEndPoint> endpoint_;
    std::unique_ptr<Workers> workers_;
    DeviceSelector* selector_ = nullptr;
    std::vector<RdmaTask*> tasks_;
    std::vector<RdmaSlice*> slices_;
};

RdmaWorkersSharedQpTest::FakeState RdmaWorkersSharedQpTest::fake;
std::mutex RdmaWorkersSharedQpTest::post_mutex;
std::vector<RdmaSlice*> RdmaWorkersSharedQpTest::post_order;
std::vector<int> RdmaWorkersSharedQpTest::post_flags;
std::vector<ibv_wc> RdmaWorkersSharedQpTest::cq_completions;

TEST_F(RdmaWorkersSharedQpTest, DisabledNotificationsCreateNoNotifyQp) {
    EndPointParams params = params_->endpoint;
    const int qps_before_enabled = fake.next_qp;
    auto enabled = std::make_shared<RdmaEndPoint>();
    ASSERT_EQ(enabled->construct(context_.get(), &params, "peer:1"), 0);
    EXPECT_EQ(fake.next_qp - qps_before_enabled, 2);

    params.enable_notifications = false;
    const int qps_before_disabled = fake.next_qp;
    auto disabled = std::make_shared<RdmaEndPoint>();
    ASSERT_EQ(disabled->construct(context_.get(), &params, "peer:2"), 0);
    EXPECT_EQ(fake.next_qp - qps_before_disabled, 1);
    EXPECT_EQ(disabled->notifyQpNum(), 0u);
    EXPECT_EQ(disabled->deconstruct(), 0);
    EXPECT_EQ(enabled->deconstruct(), 0);
}

TEST_F(RdmaWorkersSharedQpTest, EndpointPinsConstructionAddressGeneration) {
    const auto endpoint_address =
        RdmaEndPointTestPeer::localAddress(*endpoint_);
    ASSERT_EQ(endpoint_address.lid, 7);
    ASSERT_EQ(endpoint_address.gid_index, 3);

    ibv_gid next_gid{};
    next_gid.raw[15] = 0x22;
    RdmaContextTestPeer::seedAddress(*context_, "mc-absent-rnic-1", /*lid=*/9,
                                     /*gid_index=*/4, next_gid,
                                     RdmaContext::DEVICE_ENABLED);

    const auto pinned = RdmaEndPointTestPeer::localAddress(*endpoint_);
    EXPECT_EQ(pinned.lid, endpoint_address.lid);
    EXPECT_EQ(pinned.gid, endpoint_address.gid);
    EXPECT_EQ(pinned.gid_index, endpoint_address.gid_index);
    EXPECT_NE(context_->address().gid, pinned.gid);
}

TEST_F(RdmaWorkersSharedQpTest,
       EndpointLookupFailureCancelsFinalProbeBeforeDisablingEndpoint) {
    auto metadata = std::make_shared<ControlService>("p2p", "", nullptr);
    RdmaTransportTestPeer::bindMetadata(transport_, metadata);
    auto target_topology = std::make_shared<Topology>();
    ASSERT_TRUE(target_topology
                    ->parse(R"({"nics":[
                        {"name":"mc-tcp-0","type":1,"numa_node":0},
                        {"name":"mc-absent-rnic-1","type":0,"numa_node":0}]})")
                    .ok());
    ASSERT_TRUE(metadata->segmentManager()
                    .updateLocal([&](SegmentDesc& segment) {
                        segment.type = SegmentType::Memory;
                        segment.name = "endpoint-lookup-failure";
                        segment.machine_id = "endpoint-lookup-failure";
                        auto& memory =
                            std::get<MemorySegmentDesc>(segment.detail);
                        memory.topology = *target_topology;
                        return Status::OK();
                    })
                    .ok());

    context_->pause();  // getEndpoint() must return before creating a QP.
    RdmaTransportTestPeer::params(transport_)->workers.max_retry_count = 1;

    auto rail = std::make_shared<RailMonitor>();
    loadRailMonitor(*rail, /*cooldown_secs=*/1, /*error_threshold=*/1);
    rail->markFailed(kDev, kDev, /*probe_token=*/0);
    std::this_thread::sleep_for(std::chrono::milliseconds(1100));
    uint64_t probe_token = 0;
    ASSERT_TRUE(rail->admit(kDev, kDev, probe_token));
    ASSERT_NE(probe_token, 0u);

    auto* slice = makeSlice();
    slice->source_dev_id = kDev;
    slice->target_dev_id = kDev;
    slice->task->request.target_id = LOCAL_SEGMENT_ID;
    slice->rail_monitor = rail;
    slice->rail_probe_token.store(probe_token, std::memory_order_release);
    RdmaTransportTestPeer::queuePostPath(*workers_, /*worker_id=*/0,
                                         /*local_device_id=*/kDev,
                                         /*remote_segment_id=*/LOCAL_SEGMENT_ID,
                                         /*remote_device_id=*/kDev, slice);

    RdmaTransportTestPeer::postSend(*workers_, /*worker_id=*/0);

    EXPECT_EQ(slice->word, FAILED);
    uint64_t retry_token = 0;
    EXPECT_TRUE(rail->admit(kDev, kDev, retry_token))
        << "A final pre-wire endpoint lookup failure must cancel its trial, "
           "not escalate the cooldown as a failed on-wire probe";
    EXPECT_NE(retry_token, probe_token);
    rail->cancelProbe(kDev, kDev, retry_token);
}

// A worker gives up its core after a pass that found nothing to do. A slice
// that is only waiting for the wire is nothing to do.
TEST_F(RdmaWorkersSharedQpTest, PassReportsWhetherItFoundWork) {
    RdmaTransportTestPeer::setSliceTimeout(*workers_, UINT64_MAX);
    EXPECT_FALSE(RdmaTransportTestPeer::postSend(*workers_, 0));
    EXPECT_FALSE(RdmaTransportTestPeer::pollCompletions(*workers_, 0));

    auto* posted = postSlice(/*lane=*/0, getCurrentTimeInNano());
    EXPECT_FALSE(RdmaTransportTestPeer::postSend(*workers_, 0));
    EXPECT_FALSE(RdmaTransportTestPeer::pollCompletions(*workers_, 0));

    ibv_wc wc{};
    wc.wr_id = reinterpret_cast<uint64_t>(posted);
    wc.status = IBV_WC_SUCCESS;
    cq_completions.push_back(wc);
    EXPECT_TRUE(RdmaTransportTestPeer::pollCompletions(*workers_, 0));
    EXPECT_EQ(posted->word, COMPLETED);
    EXPECT_FALSE(RdmaTransportTestPeer::pollCompletions(*workers_, 0));

    // Canceled before it was posted, so the pass drops it.
    auto* queued = makeSlice();
    queued->task->cancel_requested = true;
    queued->counted_lane = 0;
    auto& lane = RdmaTransportTestPeer::workerContext(*workers_, 0);
    lane.inflight_slices.fetch_add(1);
    RdmaSliceList list{queued, 1};
    lane.queues[PRIO_HIGH].push(list);
    EXPECT_TRUE(RdmaTransportTestPeer::postSend(*workers_, 0));
    EXPECT_EQ(queued->word, CANCELED);
    EXPECT_FALSE(RdmaTransportTestPeer::postSend(*workers_, 0));
}

TEST(IdleYieldTest, YieldsOnEveryIdlePassWhileTheCoreComesBackSoon) {
    IdleYield idle_yield;
    uint64_t now = 1'000'000'000;
    idle_yield.onProgress(now);
    for (int pass = 0; pass < 3; ++pass) {
        EXPECT_TRUE(idle_yield.shouldYield(now));
        idle_yield.onReturn(now, now + IdleYield::kLongAbsenceNs - 1);
        now += IdleYield::kLongAbsenceNs;
    }
}

TEST(IdleYieldTest, WaitsForAnIdleSpellAfterALongAbsence) {
    IdleYield idle_yield;
    const uint64_t back = 1'000'000'000;
    idle_yield.onReturn(back - IdleYield::kLongAbsenceNs, back);
    EXPECT_FALSE(idle_yield.shouldYield(back));
    EXPECT_FALSE(idle_yield.shouldYield(back + IdleYield::kPatienceNs - 1));

    // A completion in between starts the wait again.
    const uint64_t progress = back + IdleYield::kPatienceNs - 1;
    idle_yield.onProgress(progress);
    EXPECT_FALSE(idle_yield.shouldYield(progress + IdleYield::kPatienceNs - 1));
    EXPECT_TRUE(idle_yield.shouldYield(progress + IdleYield::kPatienceNs));

    // The core came back soon this time: no more waiting.
    const uint64_t left = progress + IdleYield::kPatienceNs;
    idle_yield.onReturn(left, left + 1000);
    EXPECT_TRUE(idle_yield.shouldYield(left + 1000));
}

TEST_F(RdmaWorkersSharedQpTest,
       BoundedPreparationPostsFullCreditAndKeepsTheTail) {
    constexpr int kBudget = 4;
    params_->endpoint.max_qp_wr = kBudget;
    RdmaTransportTestPeer::params(transport_)->endpoint.max_qp_wr = kBudget;
    RdmaTransportTestPeer::setSliceTimeout(*workers_, UINT64_MAX);
    selector_->setSmartSelection(false);
    auto metadata = std::make_shared<ControlService>("p2p", "", nullptr);
    RdmaTransportTestPeer::bindMetadata(transport_, metadata);
    std::vector<char> buffer(4096);
    ASSERT_TRUE(metadata->segmentManager()
                    .updateLocal([&](SegmentDesc& segment) {
                        segment.type = SegmentType::Memory;
                        segment.name = "pipeline-local";
                        segment.machine_id = "pipeline-host";
                        auto& memory =
                            std::get<MemorySegmentDesc>(segment.detail);
                        auto status = memory.topology.parse(
                            R"({"nics":[{"name":"mc-tcp-0","type":1},
                            {"name":"mc-absent-rnic-1","type":0}],
                            "mems":[{"name":"cpu:0","type":0,
                            "device_list":{"rank0":[1]}}]})");
                        if (!status.ok()) return status;
                        BufferDesc desc;
                        desc.addr = reinterpret_cast<uint64_t>(buffer.data());
                        desc.length = buffer.size();
                        desc.location = "cpu:0";
                        desc.lkey = {0, 101};
                        desc.rkey = {0, 201};
                        memory.buffers = {desc};
                        return Status::OK();
                    })
                    .ok());
    auto endpoint = context_->endpointStore()->getOrInsert(
        MakeNicPath("pipeline-local", "mc-absent-rnic-1"));
    ASSERT_NE(endpoint, nullptr);
    RdmaEndPointTestPeer::markReady(endpoint);
    auto& worker = RdmaTransportTestPeer::workerContext(*workers_, 0);
    for (int i = 0; i < 2 * kBudget + 1; ++i) {
        auto* slice = makeSlice();
        slice->source_addr = buffer.data();
        slice->target_addr = reinterpret_cast<uint64_t>(buffer.data());
        slice->length = buffer.size();
        slice->task->request.target_id = LOCAL_SEGMENT_ID;
        slice->owner_worker = 0;
        slice->counted_lane = 0;
        slice->enqueue_ts = getCurrentTimeInNano();
        worker.inflight_slices.fetch_add(1);
        RdmaSliceList list{slice, 1};
        worker.queues[PRIO_HIGH].push(list);
    }

    RdmaTransportTestPeer::postSend(*workers_, 0);
    ASSERT_EQ(post_order.size(), kBudget);
    EXPECT_EQ(RdmaEndPointTestPeer::wrDepth(endpoint, 0), kBudget);
    EXPECT_EQ(worker.queues[PRIO_HIGH].tail.load() -
                  worker.queues[PRIO_HIGH].head.load(),
              kBudget + 1);
    // Prepare another window while the QP is full. Its ready tail must stay
    // pending, and a later CQ poll must make it postable without re-enqueue.
    RdmaTransportTestPeer::postSend(*workers_, 0);
    ASSERT_EQ(post_order.size(), kBudget);
    EXPECT_EQ(worker.queues[PRIO_HIGH].tail.load() -
                  worker.queues[PRIO_HIGH].head.load(),
              1u);
    for (int i = 0; i < kBudget; ++i) {
        ibv_wc wc{};
        wc.wr_id = reinterpret_cast<uint64_t>(post_order[i]);
        wc.status = IBV_WC_SUCCESS;
        cq_completions.push_back(wc);
    }
    RdmaTransportTestPeer::pollCompletions(*workers_, 0);
    EXPECT_EQ(RdmaEndPointTestPeer::wrDepth(endpoint, 0), 0);
    RdmaTransportTestPeer::postSend(*workers_, 0);
    ASSERT_EQ(post_order.size(), 2 * kBudget);
    EXPECT_EQ(RdmaEndPointTestPeer::wrDepth(endpoint, 0), kBudget);
    for (int i = kBudget; i < 2 * kBudget; ++i) {
        ibv_wc wc{};
        wc.wr_id = reinterpret_cast<uint64_t>(post_order[i]);
        wc.status = IBV_WC_SUCCESS;
        cq_completions.push_back(wc);
    }
    RdmaTransportTestPeer::pollCompletions(*workers_, 0);
    // Queue empty, one ready slice: post it now instead of waiting to fill Q.
    RdmaTransportTestPeer::postSend(*workers_, 0);
    ASSERT_EQ(post_order.size(), 2 * kBudget + 1);
    ibv_wc wc{};
    wc.wr_id = reinterpret_cast<uint64_t>(post_order.back());
    wc.status = IBV_WC_SUCCESS;
    cq_completions.push_back(wc);
    RdmaTransportTestPeer::pollCompletions(*workers_, 0);
    EXPECT_EQ(worker.inflight_slices.load(), 0);
    EXPECT_EQ(RdmaEndPointTestPeer::wrDepth(endpoint, 0), 0);
    EXPECT_EQ(cq_.getQuota(), 0);
    EXPECT_EQ(
        std::unordered_set<RdmaSlice*>(post_order.begin(), post_order.end())
            .size(),
        2 * kBudget + 1);
    for (auto* task : tasks_) {
        EXPECT_EQ(task->status_word, COMPLETED);
        EXPECT_EQ(task->transferred_bytes, buffer.size());
        EXPECT_EQ(task->ref_count.load(), 1);
    }
}

// A posting round charges the selector once per device: the round's
// placements and the post's backlog land in the shared counters before the
// work requests are posted, and a completion pass gives both back, so the
// counters read what is on the wire and return to zero.
TEST_F(RdmaWorkersSharedQpTest, RoundChargesComeBackWhenTheSlicesComplete) {
    constexpr int kSlices = 6;
    params_->endpoint.max_qp_wr = 64;
    RdmaTransportTestPeer::params(transport_)->endpoint.max_qp_wr = 64;
    RdmaTransportTestPeer::setSliceTimeout(*workers_, UINT64_MAX);
    ASSERT_TRUE(selector_->getSmartSelection());
    auto metadata = std::make_shared<ControlService>("p2p", "", nullptr);
    RdmaTransportTestPeer::bindMetadata(transport_, metadata);
    std::vector<char> buffer(kSlices * 4096);
    ASSERT_TRUE(metadata->segmentManager()
                    .updateLocal([&](SegmentDesc& segment) {
                        segment.type = SegmentType::Memory;
                        segment.name = "round-local";
                        segment.machine_id = "round-host";
                        auto& memory =
                            std::get<MemorySegmentDesc>(segment.detail);
                        auto status = memory.topology.parse(
                            R"({"nics":[{"name":"mc-tcp-0","type":1},
                            {"name":"mc-absent-rnic-1","type":0}],
                            "mems":[{"name":"cpu:0","type":0,
                            "device_list":{"rank0":[1]}}]})");
                        if (!status.ok()) return status;
                        BufferDesc desc;
                        desc.addr = reinterpret_cast<uint64_t>(buffer.data());
                        desc.length = buffer.size();
                        desc.location = "cpu:0";
                        desc.lkey = {0, 101};
                        desc.rkey = {0, 201};
                        memory.buffers = {desc};
                        return Status::OK();
                    })
                    .ok());
    auto endpoint = context_->endpointStore()->getOrInsert(
        MakeNicPath("round-local", "mc-absent-rnic-1"));
    ASSERT_NE(endpoint, nullptr);
    RdmaEndPointTestPeer::markReady(endpoint);
    auto& worker = RdmaTransportTestPeer::workerContext(*workers_, 0);
    for (int i = 0; i < kSlices; ++i) {
        auto* slice = makeSlice();
        // Fragments: none continues another on both sides.
        slice->source_addr = buffer.data() + i * 4096;
        slice->target_addr = reinterpret_cast<uint64_t>(buffer.data()) +
                             (kSlices - 1 - i) * 4096;
        slice->length = 4096;
        slice->task->request.target_id = LOCAL_SEGMENT_ID;
        slice->owner_worker = 0;
        slice->counted_lane = 0;
        slice->enqueue_ts = getCurrentTimeInNano();
        worker.inflight_slices.fetch_add(1);
        RdmaSliceList list{slice, 1};
        worker.queues[PRIO_HIGH].push(list);
    }

    RdmaTransportTestPeer::postSend(*workers_, 0);
    ASSERT_EQ(post_order.size(), kSlices);
    EXPECT_FALSE(worker.sel_round.active());
    EXPECT_EQ(selector_->getInflightBytes(kDev), kSlices * 4096u);
    EXPECT_EQ(selector_->getPostedBytes(kDev), kSlices * 4096u);
    for (auto* slice : post_order) {
        EXPECT_EQ(slice->source_dev_id, kDev);
        EXPECT_EQ(slice->charged_dev.load(), kDev);
        EXPECT_EQ(slice->posted_dev.load(), kDev);
    }

    // The first two complete in one poll, the rest in another.
    for (int i = 0; i < kSlices; ++i) {
        ibv_wc wc{};
        wc.wr_id = reinterpret_cast<uint64_t>(post_order[i]);
        wc.status = IBV_WC_SUCCESS;
        cq_completions.push_back(wc);
        if (i == 1) {
            RdmaTransportTestPeer::pollCompletions(*workers_, 0);
            EXPECT_EQ(selector_->getInflightBytes(kDev), (kSlices - 2) * 4096u);
            EXPECT_EQ(selector_->getPostedBytes(kDev), (kSlices - 2) * 4096u);
        }
    }
    RdmaTransportTestPeer::pollCompletions(*workers_, 0);
    EXPECT_EQ(selector_->getInflightBytes(kDev), 0u);
    EXPECT_EQ(selector_->getPostedBytes(kDev), 0u);
    EXPECT_EQ(worker.inflight_slices.load(), 0);
    for (auto* task : tasks_) {
        EXPECT_EQ(task->status_word, COMPLETED);
        EXPECT_EQ(task->ref_count.load(), 1);
    }
}

TEST_F(RdmaWorkersSharedQpTest,
       SelectiveSignalingMarksPeriodicWrAndPostedChainTail) {
    params_->endpoint.signal_interval = 3;
    RdmaEndPointTestPeer::markReady(endpoint_);
    std::vector<RdmaSlice*> slices;
    for (int index = 0; index < 5; ++index) slices.push_back(makeSlice());

    ASSERT_EQ(endpoint_->submitSlices(slices, /*qp_index=*/0, nullptr), 5);
    ASSERT_EQ(post_flags.size(), slices.size());
    EXPECT_EQ(post_flags[0] & IBV_SEND_SIGNALED, 0);
    EXPECT_EQ(post_flags[1] & IBV_SEND_SIGNALED, 0);
    EXPECT_NE(post_flags[2] & IBV_SEND_SIGNALED, 0);
    EXPECT_EQ(post_flags[3] & IBV_SEND_SIGNALED, 0);
    EXPECT_NE(post_flags[4] & IBV_SEND_SIGNALED, 0);
    EXPECT_EQ(slices[0]->completions_owed.load(), 1);
    EXPECT_EQ(slices[1]->completions_owed.load(), 1);
    EXPECT_EQ(slices[2]->completions_owed.load(), 1);
    EXPECT_EQ(slices[3]->completions_owed.load(), 1);
    EXPECT_EQ(slices[4]->completions_owed.load(), 1);
    EXPECT_EQ(cq_.getQuota(), 5);
}

TEST_F(RdmaWorkersSharedQpTest, PostedSlicesShareTheirEndpointReference) {
    RdmaEndPointTestPeer::markReady(endpoint_);
    std::vector<RdmaSlice*> first, second;
    for (int index = 0; index < 3; ++index) first.push_back(makeSlice());
    for (int index = 0; index < 2; ++index) second.push_back(makeSlice());

    ASSERT_EQ(endpoint_->submitSlices(first, /*qp_index=*/0, nullptr), 3);
    ASSERT_EQ(endpoint_->submitSlices(second, /*qp_index=*/0, nullptr), 2);
    for (auto* slice : {first[0], first[2], second[0], second[1]}) {
        EXPECT_TRUE(slice->ep_weak_ptr.refersTo(endpoint_));
        // The five slices and the posting thread.
        EXPECT_EQ(slice->ep_weak_ptr.shareCount(), 6);
    }
}

// Slices own the monitor, so it outlives the worker, but handing it to a
// slice leaves the monitor's own reference count alone.
TEST(WorkerRailTest, GroupsOfSlicesShareAReferenceToTheMonitor) {
    RdmaTransportTestPeer::WorkerContext::Rail rail;
    std::weak_ptr<RailMonitor> monitor = rail.monitor;
    std::vector<std::shared_ptr<RailMonitor>> held;
    for (int i = 0; i < 2 * kSlicesPerSharedRef; ++i) {
        held.push_back(rail.forSlice());
        ASSERT_EQ(held.back(), rail.monitor);
    }
    EXPECT_EQ(rail.monitor.use_count(), 3);  // the worker and two groups
    EXPECT_EQ(held.front().use_count(), kSlicesPerSharedRef);

    rail = {};
    held.resize(1);
    EXPECT_FALSE(monitor.expired());
    held.clear();
    EXPECT_TRUE(monitor.expired());
}

TEST_F(RdmaWorkersSharedQpTest,
       SelectiveSignalingCapsIntervalAtHalfTheSqDepth) {
    params_->endpoint.max_qp_wr = 8;
    params_->endpoint.signal_interval = 32;
    RdmaEndPointTestPeer::markReady(endpoint_);
    std::vector<RdmaSlice*> slices;
    for (int index = 0; index < 8; ++index) slices.push_back(makeSlice());

    ASSERT_EQ(endpoint_->submitSlices(slices, /*qp_index=*/0, nullptr), 8);
    ASSERT_EQ(post_flags.size(), slices.size());
    EXPECT_EQ(post_flags[0] & IBV_SEND_SIGNALED, 0);
    EXPECT_EQ(post_flags[1] & IBV_SEND_SIGNALED, 0);
    EXPECT_EQ(post_flags[2] & IBV_SEND_SIGNALED, 0);
    EXPECT_NE(post_flags[3] & IBV_SEND_SIGNALED, 0);
    EXPECT_EQ(post_flags[4] & IBV_SEND_SIGNALED, 0);
    EXPECT_EQ(post_flags[5] & IBV_SEND_SIGNALED, 0);
    EXPECT_EQ(post_flags[6] & IBV_SEND_SIGNALED, 0);
    EXPECT_NE(post_flags[7] & IBV_SEND_SIGNALED, 0);
}

TEST_F(RdmaWorkersSharedQpTest,
       PostFailureWithoutBadWrReleasesAllReservedQuota) {
    params_->endpoint.signal_interval = 3;
    fake.post_send_rc = EIO;
    RdmaEndPointTestPeer::markReady(endpoint_);
    std::vector<RdmaSlice*> slices;
    for (int index = 0; index < 5; ++index) slices.push_back(makeSlice());

    EXPECT_EQ(endpoint_->submitSlices(slices, /*qp_index=*/0, nullptr),
              slices.size());
    for (auto* slice : slices) EXPECT_TRUE(slice->failed);
    EXPECT_EQ(RdmaEndPointTestPeer::queueSize(endpoint_, 0), 0u);
    EXPECT_EQ(RdmaEndPointTestPeer::wrDepth(endpoint_, 0), 0);
    EXPECT_EQ(cq_.getQuota(), 0);
}

TEST_F(RdmaWorkersSharedQpTest,
       PartialPostLeavesAcceptedUnsignaledPrefixTracked) {
    params_->endpoint.signal_interval = 4;
    fake.post_send_rc = EIO;
    fake.post_send_bad_wr_index = 2;
    RdmaEndPointTestPeer::markReady(endpoint_);
    std::vector<RdmaSlice*> slices;
    for (int index = 0; index < 4; ++index) slices.push_back(makeSlice());

    ASSERT_EQ(endpoint_->submitSlices(slices, /*qp_index=*/0, nullptr), 4);
    ASSERT_EQ(post_order.size(), 2u);
    EXPECT_EQ(post_order[0], slices[0]);
    EXPECT_EQ(post_order[1], slices[1]);
    EXPECT_EQ(post_flags[0] & IBV_SEND_SIGNALED, 0);
    EXPECT_EQ(post_flags[1] & IBV_SEND_SIGNALED, 0);
    EXPECT_FALSE(slices[0]->failed);
    EXPECT_FALSE(slices[1]->failed);
    EXPECT_TRUE(slices[2]->failed);
    EXPECT_TRUE(slices[3]->failed);
    EXPECT_EQ(RdmaEndPointTestPeer::queueSize(endpoint_, 0), 2u);
    EXPECT_EQ(RdmaEndPointTestPeer::wrDepth(endpoint_, 0), 2);
    EXPECT_EQ(cq_.getQuota(), 2);
    EXPECT_EQ(slices[0]->completions_owed.load(), 1);
    EXPECT_EQ(slices[1]->completions_owed.load(), 1);
    EXPECT_EQ(slices[2]->completions_owed.load(), 0);
}

TEST_F(RdmaWorkersSharedQpTest,
       CompletionPrefixReturnsPostingOrderWithoutResolvingSlices) {
    auto* first = makeSlice();
    auto* second = makeSlice();
    auto* third = makeSlice();
    RdmaEndPointTestPeer::pretendPosted(endpoint_, 0, first);
    RdmaEndPointTestPeer::pretendPosted(endpoint_, 0, second);
    RdmaEndPointTestPeer::pretendPosted(endpoint_, 0, third);
    ASSERT_EQ(RdmaEndPointTestPeer::queueSize(endpoint_, 0), 3u);
    ASSERT_EQ(cq_.getQuota(), 3);

    std::vector<RdmaSlice*> prefix;
    ASSERT_TRUE(endpoint_->collectCompletionPrefix(third, prefix));

    ASSERT_EQ(prefix.size(), 3u);
    EXPECT_EQ(cq_.getQuota(), 0);
    EXPECT_EQ(prefix[0], first);
    EXPECT_EQ(prefix[1], second);
    EXPECT_EQ(prefix[2], third);
    EXPECT_EQ(RdmaEndPointTestPeer::wrDepth(endpoint_, 0), 0);
    EXPECT_EQ(cq_.getQuota(), 0);
    for (auto* slice : prefix) {
        EXPECT_EQ(slice->word, PENDING);
        EXPECT_EQ(slice->completions_owed.fetch_sub(1), 1);
    }
}

// Another lane may handle a completion on a shared queue pair before
// ibv_post_send() returns, so a slice owes its completion by then.
TEST_F(RdmaWorkersSharedQpTest, SliceOwesItsCompletionBeforeThePost) {
    static std::vector<int> owed_at_post;
    owed_at_post.clear();
    fake.native.ops.post_send = [](ibv_qp* qp, ibv_send_wr* wr,
                                   ibv_send_wr** bad_wr) {
        for (auto* w = wr; w; w = w->next)
            owed_at_post.push_back(
                reinterpret_cast<RdmaSlice*>(w->wr_id)->completions_owed);
        return postSend(qp, wr, bad_wr);
    };
    RdmaEndPointTestPeer::markReady(endpoint_);
    std::vector<RdmaSlice*> slices{makeSlice(), makeSlice()};
    // A retry can go out while its first work request is still live.
    slices[1]->completions_owed = 1;
    ASSERT_EQ(endpoint_->submitSlices(slices, /*qp_index=*/0, nullptr), 2);
    EXPECT_EQ(owed_at_post, (std::vector<int>{1, 2}));
    EXPECT_EQ(slices[0]->completions_owed.load(), 1);
    EXPECT_EQ(slices[1]->completions_owed.load(), 2);

    // What the hardware rejects owes nothing for it.
    fake.post_send_rc = EIO;
    std::vector<RdmaSlice*> rejected{makeSlice(), makeSlice()};
    rejected[1]->completions_owed = 1;
    ASSERT_EQ(endpoint_->submitSlices(rejected, /*qp_index=*/0, nullptr), 2);
    EXPECT_EQ(rejected[0]->completions_owed.load(), 0);
    EXPECT_EQ(rejected[1]->completions_owed.load(), 1);
}

// The slices of one completion run tell each of their rails once, and leave
// none out.
TEST_F(RdmaWorkersSharedQpTest, CompletionRunClearsTheErrorsOfEveryRail) {
    RdmaTransportTestPeer::params(transport_)->endpoint.signal_interval = 1;
    RdmaTransportTestPeer::setSliceTimeout(*workers_, UINT64_MAX);
    RdmaEndPointTestPeer::markReady(endpoint_);
    auto one = std::make_shared<RailMonitor>();
    auto other = std::make_shared<RailMonitor>();
    for (auto& rail : {one, other}) {
        loadRailMonitor(*rail, /*cooldown_secs=*/30, /*error_threshold=*/2);
        rail->markFailed(kDev, kDev, /*probe_token=*/0);
        ASSERT_TRUE(rail->isAvailable(kDev, kDev));
    }
    std::vector<RdmaSlice*> slices;
    for (auto& rail : {one, one, other, one}) {
        auto* slice = postSlice(/*lane=*/0, getCurrentTimeInNano());
        slice->source_dev_id = kDev;
        slice->target_dev_id = kDev;
        slice->rail_monitor = rail;
        slices.push_back(slice);
        ibv_wc wc{};
        wc.wr_id = reinterpret_cast<uint64_t>(slice);
        wc.status = IBV_WC_SUCCESS;
        cq_completions.push_back(wc);
    }
    RdmaTransportTestPeer::pollCompletions(*workers_, /*worker_id=*/0);
    for (auto* slice : slices) {
        EXPECT_EQ(slice->word, COMPLETED);
        EXPECT_EQ(slice->completions_owed.load(), 0);
    }
    // One more error pauses a rail only if the first one still counts.
    for (auto& rail : {one, other}) {
        rail->markFailed(kDev, kDev, /*probe_token=*/0);
        EXPECT_TRUE(rail->isAvailable(kDev, kDev));
    }
}

TEST_F(RdmaWorkersSharedQpTest, PollingLooksForTimeoutsOnceInAWhile) {
    RdmaTransportTestPeer::setSliceTimeout(*workers_, 800'000);
    auto& lane = RdmaTransportTestPeer::workerContext(*workers_, 0);
    auto* slice = postSlice(/*lane=*/0, /*enqueue_ts=*/0);

    lane.next_expiry_scan_ns = UINT64_MAX;
    RdmaTransportTestPeer::pollCompletions(*workers_, /*worker_id=*/0);
    EXPECT_EQ(slice->word, PENDING);

    lane.next_expiry_scan_ns = 0;
    const uint64_t before = getCurrentTimeInNano();
    RdmaTransportTestPeer::pollCompletions(*workers_, /*worker_id=*/0);
    EXPECT_EQ(slice->word, TIMEOUT);
    // Short timeouts are looked for more often.
    EXPECT_GE(lane.next_expiry_scan_ns, before + 100'000);
    EXPECT_LE(lane.next_expiry_scan_ns, getCurrentTimeInNano() + 100'000);
}

TEST_F(RdmaWorkersSharedQpTest, AcknowledgeBatchReportsOnlyActualTransitions) {
    auto* s_ok = makeSlice();
    auto* s_canceled = makeSlice();
    auto* s_missing = makeSlice();
    RdmaEndPointTestPeer::pretendPosted(endpoint_, 0, s_ok);
    RdmaEndPointTestPeer::pretendPosted(endpoint_, 0, s_canceled);
    // Simulate a concurrent cancel/timeout resolving s_canceled before poll.
    ASSERT_TRUE(updateSliceStatus(s_canceled, CANCELED));

    RdmaSlice* batch[3] = {s_ok, s_canceled, s_missing};
    uint8_t transitioned[3] = {0xff, 0xff, 0xff};
    const size_t popped =
        endpoint_->acknowledgeBatch(0, batch, 3, COMPLETED, {}, transitioned);

    EXPECT_EQ(popped, 2u);
    EXPECT_EQ(transitioned[0], 1u);
    EXPECT_EQ(transitioned[1], 0u);
    EXPECT_EQ(transitioned[2], 0u);
    EXPECT_EQ(s_ok->word, COMPLETED);
    EXPECT_EQ(s_canceled->word, CANCELED);
    EXPECT_EQ(s_missing->word, PENDING);
    EXPECT_TRUE(RdmaEndPointTestPeer::queueEmpty(endpoint_, 0));
    EXPECT_EQ(RdmaEndPointTestPeer::wrDepth(endpoint_, 0), 0);
    EXPECT_EQ(cq_.getQuota(), 0);
    // Caller pays completions_owed after post-ack handling.
    EXPECT_EQ(s_ok->completions_owed.fetch_sub(1), 1);
    EXPECT_EQ(s_canceled->completions_owed.fetch_sub(1), 1);
    EXPECT_TRUE(updateSliceStatus(s_missing, CANCELED));
}

TEST_F(RdmaWorkersSharedQpTest, TimeoutSweepGivesTheOtherLaneItsSliceBack) {
    // Lane 1 posted first, so lane 0's timeout marks it along with lane 0's
    // own slice. Both remain on the queue pair until their completions drain.
    auto* theirs = postSlice(/*lane=*/1, /*enqueue_ts=*/0);
    auto* ours = postSlice(/*lane=*/0, /*enqueue_ts=*/0);
    auto& lane0 = RdmaTransportTestPeer::workerContext(*workers_, 0);
    auto& lane1 = RdmaTransportTestPeer::workerContext(*workers_, 1);
    ASSERT_EQ(selector_->getInflightBytes(kDev), 2 * kLen);
    ASSERT_EQ(selector_->getPostedBytes(kDev), 2 * kLen);

    RdmaTransportTestPeer::setSliceTimeout(*workers_, 1'000'000);  // 1 ms
    RdmaTransportTestPeer::expireTimedOutSlices(*workers_, lane0,
                                                /*now_ns=*/2'000'000);

    // Both are terminal and neither is charged to the NIC any more.
    EXPECT_EQ(ours->word, TIMEOUT);
    EXPECT_EQ(theirs->word, TIMEOUT);
    EXPECT_EQ(ours->charged_dev, -1);
    EXPECT_EQ(theirs->charged_dev, -1);
    EXPECT_EQ(selector_->getInflightBytes(kDev), 0u);
    EXPECT_EQ(selector_->getPostedBytes(kDev), 0u);

    // Each lane's own count came back down, and lane 1's set entry is waiting
    // for lane 1 rather than having been erased from under it.
    EXPECT_EQ(lane0.inflight_slices.load(), 0);
    EXPECT_EQ(lane1.inflight_slices.load(), 0);
    EXPECT_TRUE(lane0.inflight_slice_set.empty());
    EXPECT_EQ(lane1.inflight_slice_set.count(theirs), 1u);
    RdmaTransportTestPeer::drainReclaimed(*workers_, lane1);
    EXPECT_TRUE(lane1.inflight_slice_set.empty());
}

TEST_F(RdmaWorkersSharedQpTest,
       TimeoutKeepsQuotaUntilFlushCompletionsArePolled) {
    params_->endpoint.signal_interval = 3;
    std::shared_ptr<RailMonitor> rails[] = {std::make_shared<RailMonitor>(),
                                            std::make_shared<RailMonitor>(),
                                            std::make_shared<RailMonitor>()};
    uint64_t probe_tokens[3]{};
    for (int i = 0; i < 3; ++i) {
        loadRailMonitor(*rails[i], /*cooldown_secs=*/0);
        rails[i]->markFailed(kDev, kDev, 0);
        ASSERT_TRUE(rails[i]->admit(kDev, kDev, probe_tokens[i]));
    }
    auto* first = postSlice(/*lane=*/0, /*enqueue_ts=*/0, /*signaled=*/false);
    auto* second = postSlice(/*lane=*/0, /*enqueue_ts=*/0, /*signaled=*/false);
    auto* third = postSlice(/*lane=*/0, /*enqueue_ts=*/0, /*signaled=*/true);
    RdmaSlice* slices[] = {first, second, third};
    for (int i = 0; i < 3; ++i) {
        slices[i]->source_dev_id = kDev;
        slices[i]->target_dev_id = kDev;
        slices[i]->rail_monitor = rails[i];
        slices[i]->rail_probe_token = probe_tokens[i];
    }
    auto& lane = RdmaTransportTestPeer::workerContext(*workers_, 0);

    RdmaTransportTestPeer::setSliceTimeout(*workers_, 1'000'000);
    RdmaTransportTestPeer::expireTimedOutSlices(*workers_, lane,
                                                /*now_ns=*/2'000'000);

    EXPECT_EQ(first->word, TIMEOUT);
    EXPECT_EQ(second->word, TIMEOUT);
    EXPECT_EQ(third->word, TIMEOUT);
    EXPECT_EQ(cq_.getQuota(), 3);
    EXPECT_EQ(RdmaEndPointTestPeer::queueSize(endpoint_, 0), 3u);
    EXPECT_EQ(RdmaEndPointTestPeer::wrDepth(endpoint_, 0), 3);
    for (const auto& rail : rails) {
        uint64_t unexpected_probe_token = 0;
        const bool unexpectedly_admitted =
            rail->admit(kDev, kDev, unexpected_probe_token);
        EXPECT_FALSE(unexpectedly_admitted)
            << "Timeout marking alone must not release an outstanding probe";
        if (unexpectedly_admitted)
            rail->cancelProbe(kDev, kDev, unexpected_probe_token);
    }

    for (auto* slice : {first, second, third}) {
        ibv_wc wc{};
        wc.wr_id = reinterpret_cast<uint64_t>(slice);
        wc.status = IBV_WC_WR_FLUSH_ERR;
        cq_completions.push_back(wc);
    }
    RdmaTransportTestPeer::setSliceTimeout(*workers_, UINT64_MAX);
    RdmaTransportTestPeer::pollCompletions(*workers_, /*worker_id=*/0);

    EXPECT_EQ(cq_.getQuota(), 0);
    EXPECT_TRUE(RdmaEndPointTestPeer::queueEmpty(endpoint_, 0));
    EXPECT_EQ(RdmaEndPointTestPeer::wrDepth(endpoint_, 0), 0);
    EXPECT_EQ(first->completions_owed.load(), 0);
    EXPECT_EQ(second->completions_owed.load(), 0);
    EXPECT_EQ(third->completions_owed.load(), 0);
    for (const auto& rail : rails) {
        uint64_t retry_probe_token = 0;
        EXPECT_TRUE(rail->admit(kDev, kDev, retry_probe_token))
            << "A timed-out owner must release its probe when the flush CQE "
               "lands";
        rail->cancelProbe(kDev, kDev, retry_probe_token);
    }
}

TEST_F(RdmaWorkersSharedQpTest,
       EndpointTeardownAfterTimeoutReleasesProbeWithoutFlushCqe) {
    auto rail = std::make_shared<RailMonitor>();
    loadRailMonitor(*rail, /*cooldown_secs=*/0);
    rail->markFailed(kDev, kDev, 0);
    uint64_t probe_token = 0;
    ASSERT_TRUE(rail->admit(kDev, kDev, probe_token));
    auto* slice = postSlice(/*lane=*/0, /*enqueue_ts=*/0);
    slice->source_dev_id = kDev;
    slice->target_dev_id = kDev;
    slice->rail_monitor = rail;
    slice->rail_probe_token = probe_token;
    auto& lane = RdmaTransportTestPeer::workerContext(*workers_, 0);

    RdmaTransportTestPeer::setSliceTimeout(*workers_, 1'000'000);
    RdmaTransportTestPeer::expireTimedOutSlices(*workers_, lane,
                                                /*now_ns=*/2'000'000);
    EXPECT_EQ(slice->word, TIMEOUT);
    uint64_t unexpected_probe_token = 0;
    const bool unexpectedly_admitted =
        rail->admit(kDev, kDev, unexpected_probe_token);
    EXPECT_FALSE(unexpectedly_admitted)
        << "The outstanding flush CQE must retain probe ownership";
    if (unexpectedly_admitted)
        rail->cancelProbe(kDev, kDev, unexpected_probe_token);

    ASSERT_EQ(endpoint_->deconstruct(), 0);
    uint64_t retry_probe_token = 0;
    EXPECT_TRUE(rail->admit(kDev, kDev, retry_probe_token))
        << "Destroying the QP discards its flush CQE and releases the probe";
    rail->cancelProbe(kDev, kDev, retry_probe_token);
}

// Tearing an endpoint down cancels whatever is still queued on it without
// going through a sweep, so each lane is left holding a slice that will
// never complete. The owner's next pass has to take those out: otherwise
// their NIC charge, their share of its posted backlog and their place in the
// lane's count are held for the life of the process, and the lane never goes
// idle again.
TEST_F(RdmaWorkersSharedQpTest, TeardownLeftoversAreReclaimedByTheirLane) {
    auto rail = std::make_shared<RailMonitor>();
    loadRailMonitor(*rail, /*cooldown_secs=*/0);
    rail->markFailed(kDev, kDev, 0);
    uint64_t probe_token = 0;
    ASSERT_TRUE(rail->admit(kDev, kDev, probe_token));
    auto* theirs = postSlice(/*lane=*/1, /*enqueue_ts=*/0);
    auto* ours = postSlice(/*lane=*/0, /*enqueue_ts=*/0);
    ours->source_dev_id = kDev;
    ours->target_dev_id = kDev;
    ours->rail_monitor = rail;
    ours->rail_probe_token = probe_token;
    auto& lane0 = RdmaTransportTestPeer::workerContext(*workers_, 0);
    auto& lane1 = RdmaTransportTestPeer::workerContext(*workers_, 1);
    ASSERT_EQ(selector_->getPostedBytes(kDev), 2 * kLen);

    ASSERT_EQ(endpoint_->deconstruct(), 0);
    EXPECT_EQ(cq_.getQuota(), 0);
    ASSERT_EQ(ours->word, CANCELED);
    ASSERT_EQ(theirs->word, CANCELED);

    RdmaTransportTestPeer::setSliceTimeout(*workers_, 1'000'000);
    RdmaTransportTestPeer::expireTimedOutSlices(*workers_, lane0,
                                                /*now_ns=*/2'000'000);
    RdmaTransportTestPeer::expireTimedOutSlices(*workers_, lane1,
                                                /*now_ns=*/2'000'000);

    EXPECT_EQ(selector_->getInflightBytes(kDev), 0u);
    EXPECT_EQ(selector_->getPostedBytes(kDev), 0u);
    EXPECT_EQ(lane0.inflight_slices.load(), 0);
    EXPECT_EQ(lane1.inflight_slices.load(), 0);
    EXPECT_TRUE(lane0.inflight_slice_set.empty());
    EXPECT_TRUE(lane1.inflight_slice_set.empty());
    uint64_t retry_probe_token = 0;
    EXPECT_TRUE(rail->admit(kDev, kDev, retry_probe_token))
        << "A teardown-retired probe owner must release its trial";
    rail->cancelProbe(kDev, kDev, retry_probe_token);
}

// A slice whose attempt fails with a transient error is swept off the queue
// pair and put back on its lane's queue. The sweep takes it out of that
// lane's count, so the re-submit puts it back in -- and whatever guards the
// next decrement has to come back with it. Otherwise the completion that
// finally resolves the slice cannot take it out of the count again, and the
// lane it belongs to never reaches zero: it stops suspending, and it looks
// permanently loaded to submit()'s least-loaded-lane pick. The retry's
// own completion is a transmit sample like any other.
TEST_F(RdmaWorkersSharedQpTest, RetriedSliceIsStillCountedByItsLane) {
    auto params = selector_->getSchedulingParams();
    params.transmit_bandwidth_learning_rate = 0.0;  // adopt outright
    params.transmit_meter_interval_ns = 0;          // sample on demand
    selector_->setSchedulingParams(params);
    ASSERT_TRUE(selector_->setDeviceBandwidth(kDev, 25.0).ok());
    constexpr uint64_t kPosted = 1'000'000;

    auto* slice = postSlice(/*lane=*/0, /*enqueue_ts=*/kPosted);
    auto& lane0 = RdmaTransportTestPeer::workerContext(*workers_, 0);
    ASSERT_EQ(lane0.inflight_slices.load(), 1);

    // First attempt: a transient error, well short of max_retry_count.
    completeWith(slice, IBV_WC_RETRY_EXC_ERR, kPosted + kLen);
    ASSERT_EQ(slice->word, PENDING);
    ASSERT_EQ(slice->retry_count, 1);
    EXPECT_EQ(lane0.inflight_slices.load(), 1);  // queued again, still counted
    EXPECT_EQ(selector_->getPostedBytes(kDev), 0u);

    // Second attempt reaches the hardware and succeeds. The failure ended
    // the meter's interval, so the next sample only rebuilds its baselines:
    // taken at the re-post, as a poll pass in between would, so that the
    // retry's own 1 MiB over its own 1 MiB ns is what the completion
    // measures.
    repost(slice, /*lane=*/0, kPosted + 2 * kLen);
    selector_->maybeSampleTransmit(kDev, kPosted + 2 * kLen);
    ASSERT_DOUBLE_EQ(selector_->getTransmitBandwidth(kDev), 3.125e9);
    completeWith(slice, IBV_WC_SUCCESS, kPosted + 3 * kLen);

    EXPECT_EQ(slice->word, COMPLETED);
    EXPECT_EQ(lane0.inflight_slices.load(), 0);
    EXPECT_EQ(selector_->getInflightBytes(kDev), 0u);
    EXPECT_EQ(selector_->getPostedBytes(kDev), 0u);
    EXPECT_NEAR(selector_->getTransmitBandwidth(kDev), 1e9, 1.0);
}

// A completion sweeps everything posted before it on the queue pair off
// with COMPLETED. Those bytes moved -- their own completions, still to be
// polled, credit them -- so the sweep must not abandon the meter's
// interval the way a FAILED or TIMEOUT sweep does. The completion samples
// before it sweeps, so the evidence is the sample after: 1 MiB over the
// next 1 MiB ns reads 1 GB/s, where a reset would have that sample rebuild
// its baselines and learn nothing.
TEST_F(RdmaWorkersSharedQpTest, CompletionSweepKeepsTheMeterInterval) {
    auto params = selector_->getSchedulingParams();
    params.transmit_bandwidth_learning_rate = 0.0;  // adopt outright
    params.transmit_meter_interval_ns = 0;          // sample on demand
    selector_->setSchedulingParams(params);
    ASSERT_TRUE(selector_->setDeviceBandwidth(kDev, 25.0).ok());
    constexpr uint64_t kPosted = 1'000'000;

    auto* first = postSlice(/*lane=*/0, /*enqueue_ts=*/kPosted);
    auto* second = postSlice(/*lane=*/0, /*enqueue_ts=*/kPosted);
    selector_->maybeSampleTransmit(kDev, kPosted);  // baseline
    ASSERT_DOUBLE_EQ(selector_->getTransmitBandwidth(kDev), 3.125e9);

    // Its own sample, with `first` still posted: 1 MiB over 2 MiB ns.
    completeWith(second, IBV_WC_SUCCESS, kPosted + 2 * kLen);
    ASSERT_EQ(first->word, COMPLETED);
    ASSERT_EQ(second->word, COMPLETED);
    ASSERT_EQ(selector_->getPostedBytes(kDev), 0u);
    ASSERT_NEAR(selector_->getTransmitBandwidth(kDev), 0.5e9, 1.0);

    auto* third = postSlice(/*lane=*/0, /*enqueue_ts=*/kPosted + 2 * kLen);
    completeWith(third, IBV_WC_SUCCESS, kPosted + 3 * kLen);

    EXPECT_NEAR(selector_->getTransmitBandwidth(kDev), 1e9, 1.0);
}

TEST_F(RdmaWorkersSharedQpTest,
       SelectiveCompletionResolvesPrefixBeforeSignaledTail) {
    auto* first = postSlice(/*lane=*/0, /*enqueue_ts=*/1'000'000,
                            /*signaled=*/false);
    auto* second = postSlice(/*lane=*/0, /*enqueue_ts=*/1'000'000,
                             /*signaled=*/false);
    auto* tail = postSlice(/*lane=*/0, /*enqueue_ts=*/1'000'000,
                           /*signaled=*/true);
    ASSERT_EQ(RdmaEndPointTestPeer::queueSize(endpoint_, 0), 3u);

    std::vector<RdmaSlice*> prefix;
    ASSERT_TRUE(endpoint_->collectCompletionPrefix(tail, prefix));
    ASSERT_EQ(prefix.size(), 3u);
    EXPECT_EQ(cq_.getQuota(), 0);
    ASSERT_EQ(RdmaEndPointTestPeer::queueSize(endpoint_, 0), 0u);

    completeWith(first, IBV_WC_SUCCESS, 2'000'000,
                 /*queue_already_drained=*/true,
                 /*completion_owed=*/true);
    completeWith(second, IBV_WC_SUCCESS, 2'000'000,
                 /*queue_already_drained=*/true,
                 /*completion_owed=*/true);
    completeWith(tail, IBV_WC_SUCCESS, 2'000'000,
                 /*queue_already_drained=*/true);

    EXPECT_EQ(first->word, COMPLETED);
    EXPECT_EQ(second->word, COMPLETED);
    EXPECT_EQ(tail->word, COMPLETED);
    EXPECT_EQ(RdmaTransportTestPeer::workerContext(*workers_, 0)
                  .inflight_slices.load(),
              0);
    EXPECT_EQ(selector_->getPostedBytes(kDev), 0u);
}

TEST_F(RdmaWorkersSharedQpTest, PollPathKeepsNonFlushErrorOnSignaledTail) {
    RdmaTransportTestPeer::params(transport_)->endpoint.signal_interval = 3;
    RdmaTransportTestPeer::params(transport_)->workers.max_retry_count = 1;
    auto local = std::make_shared<Topology>();
    auto remote = std::make_shared<Topology>();
    constexpr auto kTopologyJson = R"({
        "nics": [{"name":"test-rdma","type":0,"numa_node":0}],
        "mems": [{"name":"host0","type":0,"numa_node":0,
                  "device_list":{"rank0":[0]}}]
    })";
    ASSERT_TRUE(local->parse(kTopologyJson).ok());
    ASSERT_TRUE(remote->parse(kTopologyJson).ok());
    Config rail_config;
    rail_config.set(RailMonitor::kCfgErrorThreshold, 3);
    auto rail = std::make_shared<RailMonitor>();
    ASSERT_TRUE(rail->load(local, remote, "", &rail_config).ok());

    const uint64_t now = getCurrentTimeInNano();
    auto* first = postSlice(/*lane=*/0, now, /*signaled=*/false);
    auto* second = postSlice(/*lane=*/0, now, /*signaled=*/false);
    auto* tail = postSlice(/*lane=*/0, now, /*signaled=*/true);
    for (auto* slice : {first, second, tail}) {
        slice->source_dev_id = 0;
        slice->target_dev_id = 0;
        slice->rail_monitor = rail;
    }
    ASSERT_TRUE(rail->isAvailable(0, 0));
    ibv_wc wc{};
    wc.wr_id = reinterpret_cast<uint64_t>(tail);
    wc.status = IBV_WC_RETRY_EXC_ERR;
    cq_completions.push_back(wc);

    RdmaTransportTestPeer::setSliceTimeout(*workers_, UINT64_MAX);
    RdmaTransportTestPeer::pollCompletions(*workers_, /*worker_id=*/0);

    EXPECT_EQ(first->word, COMPLETED);
    EXPECT_EQ(second->word, COMPLETED);
    EXPECT_EQ(tail->word, FAILED);
    EXPECT_TRUE(rail->isAvailable(0, 0));
    EXPECT_TRUE(RdmaEndPointTestPeer::queueEmpty(endpoint_, 0));
    EXPECT_EQ(cq_.getQuota(), 0);
}

TEST_F(RdmaWorkersSharedQpTest,
       PollPathRetiresEndpointOnFirstFlushWithoutFailingRail) {
    RdmaTransportTestPeer::params(transport_)->endpoint.signal_interval = 1;
    RdmaTransportTestPeer::params(transport_)->workers.max_retry_count = 2;
    auto rail = std::make_shared<RailMonitor>();
    loadRailMonitor(*rail);
    RdmaEndPointTestPeer::markReady(endpoint_);

    auto* slice = postSlice(/*lane=*/0, getCurrentTimeInNano());
    auto& lane = RdmaTransportTestPeer::workerContext(*workers_, 0);
    slice->source_dev_id = kDev;
    slice->target_dev_id = kDev;
    slice->rail_monitor = rail;
    ASSERT_TRUE(rail->isAvailable(kDev, kDev));
    ibv_wc wc{};
    wc.wr_id = reinterpret_cast<uint64_t>(slice);
    wc.status = IBV_WC_WR_FLUSH_ERR;
    cq_completions.push_back(wc);

    RdmaTransportTestPeer::setSliceTimeout(*workers_, UINT64_MAX);
    RdmaTransportTestPeer::pollCompletions(*workers_, /*worker_id=*/0);

    EXPECT_EQ(endpoint_->status(), RdmaEndPoint::EP_DESTROYING);
    EXPECT_TRUE(rail->isAvailable(kDev, kDev));
    EXPECT_EQ(slice->word, PENDING);
    EXPECT_EQ(slice->retry_count, 1);
    EXPECT_TRUE(RdmaEndPointTestPeer::queueEmpty(endpoint_, 0));
    EXPECT_EQ(RdmaEndPointTestPeer::wrDepth(endpoint_, 0), 0);
    EXPECT_EQ(cq_.getQuota(), 0);
    EXPECT_EQ(slice->completions_owed.load(), 0);
    EXPECT_EQ(selector_->getInflightBytes(kDev), 0u);
    EXPECT_EQ(selector_->getPostedBytes(kDev), 0u);
    EXPECT_EQ(lane.inflight_slices.load(), 1);
    cancelQueuedRetries();
    EXPECT_EQ(slice->word, CANCELED);
    EXPECT_EQ(slice->task->ref_count.load(), 1);
    EXPECT_EQ(lane.inflight_slices.load(), 0);
}

TEST_F(RdmaWorkersSharedQpTest, PollPathFlushCancelsHalfOpenRailTrial) {
    RdmaTransportTestPeer::params(transport_)->endpoint.signal_interval = 1;
    RdmaTransportTestPeer::params(transport_)->workers.max_retry_count = 2;
    auto rail = std::make_shared<RailMonitor>();
    loadRailMonitor(*rail, /*cooldown_secs=*/0);
    rail->markFailed(kDev, kDev, 0);
    uint64_t probe_token = 0;
    ASSERT_TRUE(rail->admit(kDev, kDev, probe_token))
        << "Expired rail admits one trial";
    uint64_t blocked_probe_token = 0;
    EXPECT_FALSE(rail->admit(kDev, kDev, blocked_probe_token))
        << "Trial remains in flight";

    RdmaEndPointTestPeer::markReady(endpoint_);
    auto* slice = postSlice(/*lane=*/0, getCurrentTimeInNano());
    auto& lane = RdmaTransportTestPeer::workerContext(*workers_, 0);
    slice->source_dev_id = kDev;
    slice->target_dev_id = kDev;
    slice->rail_monitor = rail;
    slice->rail_probe_token = probe_token;
    ibv_wc wc{};
    wc.wr_id = reinterpret_cast<uint64_t>(slice);
    wc.status = IBV_WC_WR_FLUSH_ERR;
    cq_completions.push_back(wc);

    RdmaTransportTestPeer::setSliceTimeout(*workers_, UINT64_MAX);
    RdmaTransportTestPeer::pollCompletions(*workers_, /*worker_id=*/0);

    EXPECT_EQ(endpoint_->status(), RdmaEndPoint::EP_DESTROYING);
    EXPECT_FALSE(rail->isAvailable(kDev, kDev));
    uint64_t retry_probe_token = 0;
    EXPECT_TRUE(rail->admit(kDev, kDev, retry_probe_token))
        << "Flush cancels the trial without reopening or failing the rail";
    EXPECT_FALSE(rail->admit(kDev, kDev, blocked_probe_token))
        << "The next trial is again protected by in-flight state";
    EXPECT_EQ(slice->word, PENDING);
    EXPECT_EQ(slice->retry_count, 1);
    EXPECT_EQ(lane.inflight_slices.load(), 1);

    rail->cancelProbe(kDev, kDev, retry_probe_token);
    cancelQueuedRetries();
    EXPECT_EQ(slice->word, CANCELED);
    EXPECT_EQ(slice->task->ref_count.load(), 1);
    EXPECT_EQ(lane.inflight_slices.load(), 0);
}

TEST_F(RdmaWorkersSharedQpTest, PollPathFlushDoesNotCancelAnotherSliceProbe) {
    RdmaTransportTestPeer::params(transport_)->endpoint.signal_interval = 1;
    RdmaTransportTestPeer::params(transport_)->workers.max_retry_count = 2;
    auto rail = std::make_shared<RailMonitor>();
    loadRailMonitor(*rail, /*cooldown_secs=*/0);
    rail->markFailed(kDev, kDev, 0);
    uint64_t probe_token = 0;
    ASSERT_TRUE(rail->admit(kDev, kDev, probe_token))
        << "Expired rail admits one trial";
    uint64_t blocked_probe_token = 0;
    EXPECT_FALSE(rail->admit(kDev, kDev, blocked_probe_token))
        << "Trial remains in flight";

    RdmaEndPointTestPeer::markReady(endpoint_);
    auto* stale_slice = postSlice(/*lane=*/0, getCurrentTimeInNano());
    stale_slice->source_dev_id = kDev;
    stale_slice->target_dev_id = kDev;
    stale_slice->rail_monitor = rail;
    ibv_wc wc{};
    wc.wr_id = reinterpret_cast<uint64_t>(stale_slice);
    wc.status = IBV_WC_WR_FLUSH_ERR;
    cq_completions.push_back(wc);

    RdmaTransportTestPeer::setSliceTimeout(*workers_, UINT64_MAX);
    RdmaTransportTestPeer::pollCompletions(*workers_, /*worker_id=*/0);

    EXPECT_EQ(endpoint_->status(), RdmaEndPoint::EP_DESTROYING);
    EXPECT_FALSE(rail->admit(kDev, kDev, blocked_probe_token))
        << "A stale slice flush must not release another slice's trial";
    rail->cancelProbe(kDev, kDev, probe_token);
    cancelQueuedRetries();
    EXPECT_EQ(stale_slice->word, CANCELED);
    EXPECT_EQ(stale_slice->task->ref_count.load(), 1);
}

TEST_F(RdmaWorkersSharedQpTest,
       PollPathFlushWithExpiredEndpointReleasesOwnedProbe) {
    auto rail = std::make_shared<RailMonitor>();
    loadRailMonitor(*rail, /*cooldown_secs=*/0);
    rail->markFailed(kDev, kDev, 0);
    uint64_t probe_token = 0;
    ASSERT_TRUE(rail->admit(kDev, kDev, probe_token));

    auto* slice = postSlice(/*lane=*/0, getCurrentTimeInNano());
    slice->target_dev_id = kDev;
    slice->rail_monitor = rail;
    slice->rail_probe_token = probe_token;
    slice->ep_weak_ptr.reset();
    ibv_wc wc{};
    wc.wr_id = reinterpret_cast<uint64_t>(slice);
    wc.status = IBV_WC_WR_FLUSH_ERR;
    cq_completions.push_back(wc);

    RdmaTransportTestPeer::setSliceTimeout(*workers_, UINT64_MAX);
    RdmaTransportTestPeer::pollCompletions(*workers_, /*worker_id=*/0);

    EXPECT_EQ(slice->word, FAILED);
    uint64_t retry_probe_token = 0;
    EXPECT_TRUE(rail->admit(kDev, kDev, retry_probe_token))
        << "An expired endpoint must not strand its owner's probe";
    rail->cancelProbe(kDev, kDev, retry_probe_token);
}

TEST_F(RdmaWorkersSharedQpTest,
       PollPathFlushAfterEarlierErrorDoesNotFailRailAgain) {
    RdmaTransportTestPeer::params(transport_)->endpoint.signal_interval = 1;
    RdmaTransportTestPeer::params(transport_)->workers.max_retry_count = 1;
    auto rail = std::make_shared<RailMonitor>();
    loadRailMonitor(*rail, /*cooldown_secs=*/30, /*error_threshold=*/2);
    RdmaEndPointTestPeer::markReady(endpoint_);

    const uint64_t now = getCurrentTimeInNano();
    auto* first = postSlice(/*lane=*/0, now);
    auto* second = postSlice(/*lane=*/0, now);
    auto& lane = RdmaTransportTestPeer::workerContext(*workers_, 0);
    for (auto* slice : {first, second}) {
        slice->source_dev_id = kDev;
        slice->target_dev_id = kDev;
        slice->rail_monitor = rail;
    }
    ASSERT_TRUE(rail->isAvailable(kDev, kDev));

    ibv_wc error_wc{};
    error_wc.wr_id = reinterpret_cast<uint64_t>(first);
    error_wc.status = IBV_WC_RETRY_EXC_ERR;
    cq_completions.push_back(error_wc);
    ibv_wc flush_wc{};
    flush_wc.wr_id = reinterpret_cast<uint64_t>(second);
    flush_wc.status = IBV_WC_WR_FLUSH_ERR;
    cq_completions.push_back(flush_wc);

    RdmaTransportTestPeer::setSliceTimeout(*workers_, UINT64_MAX);
    RdmaTransportTestPeer::pollCompletions(*workers_, /*worker_id=*/0);

    EXPECT_EQ(first->word, FAILED);
    EXPECT_EQ(second->word, FAILED);
    EXPECT_EQ(endpoint_->status(), RdmaEndPoint::EP_DESTROYING);
    EXPECT_TRUE(rail->isAvailable(kDev, kDev))
        << "The flush CQE must not count as a second rail failure";
    EXPECT_TRUE(RdmaEndPointTestPeer::queueEmpty(endpoint_, 0));
    EXPECT_EQ(RdmaEndPointTestPeer::wrDepth(endpoint_, 0), 0);
    EXPECT_EQ(cq_.getQuota(), 0);
    EXPECT_EQ(first->completions_owed.load(), 0);
    EXPECT_EQ(second->completions_owed.load(), 0);
    EXPECT_EQ(lane.inflight_slices.load(), 0);
}

TEST_F(RdmaWorkersSharedQpTest,
       PollPathFlushRemovesEndpointFromStoreBeforeRecreation) {
    RdmaTransportTestPeer::params(transport_)->workers.max_retry_count = 2;
    constexpr char kEndpointKey[] = "flush-store-peer:0";
    auto store = context_->endpointStore();
    ASSERT_NE(store, nullptr);
    auto endpoint = store->getOrInsert(kEndpointKey);
    ASSERT_NE(endpoint, nullptr);
    RdmaEndPointTestPeer::markReady(endpoint);

    auto* slice = postSlice(/*lane=*/0, getCurrentTimeInNano(),
                            /*signaled=*/true, endpoint);
    ibv_wc wc{};
    wc.wr_id = reinterpret_cast<uint64_t>(slice);
    wc.status = IBV_WC_WR_FLUSH_ERR;
    cq_completions.push_back(wc);

    RdmaTransportTestPeer::setSliceTimeout(*workers_, UINT64_MAX);
    RdmaTransportTestPeer::pollCompletions(*workers_, /*worker_id=*/0);

    EXPECT_EQ(endpoint->status(), RdmaEndPoint::EP_DESTROYING);
    EXPECT_EQ(store->get(kEndpointKey), nullptr);
    auto replacement = store->getOrInsert(kEndpointKey);
    ASSERT_NE(replacement, nullptr);
    EXPECT_NE(replacement.get(), endpoint.get());
    cancelQueuedRetries();
    EXPECT_EQ(slice->word, CANCELED);
    EXPECT_EQ(slice->task->ref_count.load(), 1);
    EXPECT_EQ(RdmaTransportTestPeer::workerContext(*workers_, 0)
                  .inflight_slices.load(),
              0);
}

TEST_F(RdmaWorkersSharedQpTest,
       SelectivePollPathFlushRetiresStoredEndpointAndFailsPrefix) {
    RdmaTransportTestPeer::params(transport_)->endpoint.signal_interval = 3;
    RdmaTransportTestPeer::params(transport_)->workers.max_retry_count = 1;
    constexpr char kEndpointKey[] = "selective-flush-store-peer:0";
    auto store = context_->endpointStore();
    ASSERT_NE(store, nullptr);
    auto endpoint = store->getOrInsert(kEndpointKey);
    ASSERT_NE(endpoint, nullptr);
    auto rail = std::make_shared<RailMonitor>();
    loadRailMonitor(*rail);
    RdmaEndPointTestPeer::markReady(endpoint);

    const uint64_t now = getCurrentTimeInNano();
    auto* first = postSlice(/*lane=*/0, now, /*signaled=*/false, endpoint);
    auto* second = postSlice(/*lane=*/0, now, /*signaled=*/false, endpoint);
    auto* tail = postSlice(/*lane=*/0, now, /*signaled=*/true, endpoint);
    for (auto* slice : {first, second, tail}) {
        slice->source_dev_id = kDev;
        slice->target_dev_id = kDev;
        slice->rail_monitor = rail;
    }
    ASSERT_TRUE(rail->isAvailable(kDev, kDev));
    ibv_wc wc{};
    wc.wr_id = reinterpret_cast<uint64_t>(tail);
    wc.status = IBV_WC_WR_FLUSH_ERR;
    cq_completions.push_back(wc);

    RdmaTransportTestPeer::setSliceTimeout(*workers_, UINT64_MAX);
    RdmaTransportTestPeer::pollCompletions(*workers_, /*worker_id=*/0);

    EXPECT_EQ(first->word, FAILED);
    EXPECT_EQ(second->word, FAILED);
    EXPECT_EQ(tail->word, FAILED);
    EXPECT_EQ(endpoint->status(), RdmaEndPoint::EP_DESTROYING);
    EXPECT_TRUE(rail->isAvailable(kDev, kDev));
    EXPECT_TRUE(RdmaEndPointTestPeer::queueEmpty(endpoint, 0));
    EXPECT_EQ(RdmaEndPointTestPeer::wrDepth(endpoint, 0), 0);
    EXPECT_EQ(cq_.getQuota(), 0);
    EXPECT_EQ(first->completions_owed.load(), 0);
    EXPECT_EQ(second->completions_owed.load(), 0);
    EXPECT_EQ(tail->completions_owed.load(), 0);
    EXPECT_EQ(store->get(kEndpointKey), nullptr);
    auto replacement = store->getOrInsert(kEndpointKey);
    ASSERT_NE(replacement, nullptr);
    EXPECT_NE(replacement.get(), endpoint.get());
    EXPECT_EQ(selector_->getInflightBytes(kDev), 0u);
    EXPECT_EQ(selector_->getPostedBytes(kDev), 0u);
    EXPECT_EQ(RdmaTransportTestPeer::workerContext(*workers_, 0)
                  .inflight_slices.load(),
              0);
}

TEST_F(RdmaWorkersSharedQpTest,
       SelectivePollPathRetiresEndpointOnFirstFlushWithoutFailingRail) {
    RdmaTransportTestPeer::params(transport_)->endpoint.signal_interval = 3;
    RdmaTransportTestPeer::params(transport_)->workers.max_retry_count = 2;
    auto rail = std::make_shared<RailMonitor>();
    loadRailMonitor(*rail);
    RdmaEndPointTestPeer::markReady(endpoint_);

    const uint64_t now = getCurrentTimeInNano();
    auto* first = postSlice(/*lane=*/0, now, /*signaled=*/false);
    auto* second = postSlice(/*lane=*/0, now, /*signaled=*/false);
    auto* tail = postSlice(/*lane=*/0, now, /*signaled=*/true);
    auto& lane = RdmaTransportTestPeer::workerContext(*workers_, 0);
    for (auto* slice : {first, second, tail}) {
        slice->source_dev_id = kDev;
        slice->target_dev_id = kDev;
        slice->rail_monitor = rail;
    }
    ASSERT_TRUE(rail->isAvailable(kDev, kDev));
    ibv_wc wc{};
    wc.wr_id = reinterpret_cast<uint64_t>(tail);
    wc.status = IBV_WC_WR_FLUSH_ERR;
    cq_completions.push_back(wc);

    RdmaTransportTestPeer::setSliceTimeout(*workers_, UINT64_MAX);
    RdmaTransportTestPeer::pollCompletions(*workers_, /*worker_id=*/0);

    EXPECT_EQ(endpoint_->status(), RdmaEndPoint::EP_DESTROYING);
    EXPECT_TRUE(rail->isAvailable(kDev, kDev));
    for (auto* slice : {first, second, tail}) {
        EXPECT_EQ(slice->word, PENDING);
        EXPECT_EQ(slice->retry_count, 1);
        EXPECT_EQ(slice->completions_owed.load(), 0);
    }
    EXPECT_TRUE(RdmaEndPointTestPeer::queueEmpty(endpoint_, 0));
    EXPECT_EQ(RdmaEndPointTestPeer::wrDepth(endpoint_, 0), 0);
    EXPECT_EQ(cq_.getQuota(), 0);
    EXPECT_EQ(selector_->getInflightBytes(kDev), 0u);
    EXPECT_EQ(selector_->getPostedBytes(kDev), 0u);
    EXPECT_EQ(lane.inflight_slices.load(), 3);
    cancelQueuedRetries();
    for (auto* slice : {first, second, tail}) {
        EXPECT_EQ(slice->word, CANCELED);
        EXPECT_EQ(slice->task->ref_count.load(), 1);
    }
    EXPECT_EQ(lane.inflight_slices.load(), 0);
}

TEST_F(RdmaWorkersSharedQpTest,
       PollPathRetriesFlushedPrefixAndTransfersCrossLaneOwnership) {
    RdmaTransportTestPeer::params(transport_)->endpoint.signal_interval = 3;
    RdmaTransportTestPeer::params(transport_)->workers.max_retry_count = 2;
    const uint64_t now = getCurrentTimeInNano();
    // Lane 1 owns the first and last WR; lane 0 polls their shared QP.
    auto* first = postSlice(/*lane=*/1, now, /*signaled=*/false);
    auto* second = postSlice(/*lane=*/0, now, /*signaled=*/false);
    auto* tail = postSlice(/*lane=*/1, now, /*signaled=*/true);
    auto& lane0 = RdmaTransportTestPeer::workerContext(*workers_, 0);
    auto& lane1 = RdmaTransportTestPeer::workerContext(*workers_, 1);
    ASSERT_EQ(lane0.inflight_slices.load(), 1);
    ASSERT_EQ(lane1.inflight_slices.load(), 2);
    ASSERT_EQ(selector_->getPostedBytes(kDev), 3 * kLen);

    ibv_wc wc{};
    wc.wr_id = reinterpret_cast<uint64_t>(tail);
    wc.status = IBV_WC_WR_FLUSH_ERR;
    cq_completions.push_back(wc);

    RdmaTransportTestPeer::setSliceTimeout(*workers_, UINT64_MAX);
    RdmaTransportTestPeer::pollCompletions(*workers_, /*worker_id=*/0);

    for (auto* slice : {first, second, tail}) {
        EXPECT_EQ(slice->word, PENDING);
        EXPECT_EQ(slice->retry_count, 1);
        EXPECT_EQ(slice->counted_lane.load(), 0);
        EXPECT_EQ(slice->charged_dev, -1);
        EXPECT_EQ(slice->completions_owed.load(), 0);
    }
    EXPECT_TRUE(RdmaEndPointTestPeer::queueEmpty(endpoint_, 0));
    EXPECT_EQ(RdmaEndPointTestPeer::wrDepth(endpoint_, 0), 0);
    EXPECT_EQ(cq_.getQuota(), 0);
    EXPECT_EQ(selector_->getInflightBytes(kDev), 0u);
    EXPECT_EQ(selector_->getPostedBytes(kDev), 0u);
    EXPECT_EQ(lane0.inflight_slices.load(), 3);
    EXPECT_EQ(lane1.inflight_slices.load(), 0);

    // The old owner drains its stale set entries before the retry is posted.
    RdmaTransportTestPeer::drainReclaimed(*workers_, lane1);
    EXPECT_TRUE(lane1.inflight_slice_set.empty());
    std::vector<RdmaSliceList> retries;
    lane0.queues[first->priority].pop(retries);
    ASSERT_EQ(retries.size(), 3u);
    const std::vector<RdmaSlice*> expected_retries{first, second, tail};
    for (size_t index = 0; index < retries.size(); ++index) {
        auto* slice = retries[index].first;
        ASSERT_EQ(slice, expected_retries[index]);
        RdmaTransportTestPeer::rechargeSlice(*workers_, slice, kDev);
        RdmaTransportTestPeer::markPosted(*workers_, lane0, slice, now + 1);
        RdmaEndPointTestPeer::pretendPosted(endpoint_, 0, slice);
    }

    ASSERT_EQ(RdmaEndPointTestPeer::queueSize(endpoint_, 0), 3u);
    ASSERT_EQ(RdmaEndPointTestPeer::wrDepth(endpoint_, 0), 3);
    ASSERT_EQ(cq_.getQuota(), 3);
    ASSERT_EQ(selector_->getInflightBytes(kDev), 3 * kLen);
    ASSERT_EQ(selector_->getPostedBytes(kDev), 3 * kLen);
    EXPECT_EQ(lane0.inflight_slices.load(), 3);
    EXPECT_EQ(lane1.inflight_slices.load(), 0);

    // A second flush reaches the retry limit and retires each reposted slice.
    wc.wr_id = reinterpret_cast<uint64_t>(tail);
    cq_completions.push_back(wc);
    RdmaTransportTestPeer::pollCompletions(*workers_, /*worker_id=*/0);

    for (auto* slice : {first, second, tail}) {
        EXPECT_EQ(slice->word, FAILED);
        EXPECT_EQ(slice->retry_count, 2);
        EXPECT_EQ(slice->completions_owed.load(), 0);
    }
    EXPECT_TRUE(RdmaEndPointTestPeer::queueEmpty(endpoint_, 0));
    EXPECT_EQ(RdmaEndPointTestPeer::wrDepth(endpoint_, 0), 0);
    EXPECT_EQ(cq_.getQuota(), 0);
    EXPECT_EQ(selector_->getInflightBytes(kDev), 0u);
    EXPECT_EQ(selector_->getPostedBytes(kDev), 0u);
    EXPECT_EQ(lane0.inflight_slices.load(), 0);
    EXPECT_EQ(lane1.inflight_slices.load(), 0);
}

TEST_F(RdmaWorkersSharedQpTest,
       SelectiveCompletionKeepsNonFlushErrorOnSignaledTail) {
    RdmaTransportTestPeer::params(transport_)->workers.max_retry_count = 1;
    auto* first = postSlice(/*lane=*/0, /*enqueue_ts=*/1'000'000,
                            /*signaled=*/false);
    auto* second = postSlice(/*lane=*/0, /*enqueue_ts=*/1'000'000,
                             /*signaled=*/false);
    auto* tail = postSlice(/*lane=*/0, /*enqueue_ts=*/1'000'000,
                           /*signaled=*/true);
    std::vector<RdmaSlice*> prefix;
    ASSERT_TRUE(endpoint_->collectCompletionPrefix(tail, prefix));
    ASSERT_EQ(prefix.size(), 3u);

    completeWith(first, IBV_WC_SUCCESS, 2'000'000,
                 /*queue_already_drained=*/true,
                 /*completion_owed=*/true);
    completeWith(second, IBV_WC_SUCCESS, 2'000'000,
                 /*queue_already_drained=*/true,
                 /*completion_owed=*/true);
    completeWith(tail, IBV_WC_RETRY_EXC_ERR, 2'000'000,
                 /*queue_already_drained=*/true);

    EXPECT_EQ(first->word, COMPLETED);
    EXPECT_EQ(second->word, COMPLETED);
    EXPECT_EQ(tail->word, FAILED);
    EXPECT_EQ(RdmaTransportTestPeer::workerContext(*workers_, 0)
                  .inflight_slices.load(),
              0);
    EXPECT_EQ(selector_->getPostedBytes(kDev), 0u);
}

// Same retry, on the layout this fixture exists for: lane 1 enqueued the
// slice, lane 0 polls the queue pair they share. The re-submit goes onto
// lane 0's queue, so lane 0 is the lane counting it from then on and the
// slice's ownership has to move with it. Left pointing at lane 1, the
// completion that finally resolves it discounts a lane that is no longer
// carrying it -- lane 1 goes negative and lane 0 never comes back down.
TEST_F(RdmaWorkersSharedQpTest, RetryPolledByAnotherLaneMovesOwnership) {
    auto* slice = postSlice(/*lane=*/1, /*enqueue_ts=*/0);
    auto& lane0 = RdmaTransportTestPeer::workerContext(*workers_, 0);
    auto& lane1 = RdmaTransportTestPeer::workerContext(*workers_, 1);
    ASSERT_EQ(lane1.inflight_slices.load(), 1);

    completeWith(slice, IBV_WC_RETRY_EXC_ERR);  // polled by lane 0
    ASSERT_EQ(slice->word, PENDING);
    EXPECT_EQ(lane0.inflight_slices.load(), 1);  // lane 0 queued it
    EXPECT_EQ(lane1.inflight_slices.load(), 0);

    repost(slice, /*lane=*/0);
    completeWith(slice, IBV_WC_SUCCESS);

    EXPECT_EQ(slice->word, COMPLETED);
    EXPECT_EQ(lane0.inflight_slices.load(), 0);
    EXPECT_EQ(lane1.inflight_slices.load(), 0);
    EXPECT_TRUE(lane0.inflight_slice_set.empty());
}

// The same retry seen from the lane the slice is leaving. Lane 1's set still
// holds an entry for it: the handover goes through lane 1's reclaim list, and
// until lane 1 drains that list its sweep can still walk onto the entry. What
// decides whether a lane may take an entry out of its set is whether the entry
// is in that set -- not whether the lane still owns the slice, which the retry
// has just changed. Keyed on ownership, lane 1 hands its own entry to lane 0,
// which does not have it, and lane 1 keeps walking a slice it no longer holds.
TEST_F(RdmaWorkersSharedQpTest, StaleSetEntryIsTakenOutByTheLaneHoldingIt) {
    auto* slice = postSlice(/*lane=*/1, /*enqueue_ts=*/0);
    auto& lane1 = RdmaTransportTestPeer::workerContext(*workers_, 1);

    completeWith(slice, IBV_WC_RETRY_EXC_ERR);  // lane 0 retries it
    ASSERT_EQ(lane1.inflight_slice_set.count(slice), 1u);

    // Lane 1 drained just before lane 0 handed the entry over, so the entry
    // is in its set with nothing queued to take it out.
    RdmaTransportTestPeer::clearReclaimed(lane1);

    RdmaTransportTestPeer::setSliceTimeout(*workers_, 1'000'000);
    RdmaTransportTestPeer::expireTimedOutSlices(*workers_, lane1,
                                                /*now_ns=*/2'000'000);

    EXPECT_TRUE(lane1.inflight_slice_set.empty());
}

// The other half of that window. While the slice waits on lane 0's queue for
// its re-post, lane 1's sweep resolves it. Posting it now would move bytes for
// a transfer that is already over, and its completion returns early at
// `word != PENDING` -- before any discount -- so lane 0's count would never
// come back down. The pre-post check has to drop an already-resolved slice the
// same way it drops a cancelled one.
TEST_F(RdmaWorkersSharedQpTest, SliceResolvedWhileQueuedIsDroppedNotPosted) {
    auto* slice = postSlice(/*lane=*/1, /*enqueue_ts=*/0);
    auto& lane0 = RdmaTransportTestPeer::workerContext(*workers_, 0);
    auto& lane1 = RdmaTransportTestPeer::workerContext(*workers_, 1);

    completeWith(slice, IBV_WC_RETRY_EXC_ERR);  // re-queued on lane 0
    ASSERT_EQ(lane0.inflight_slices.load(), 1);

    RdmaTransportTestPeer::clearReclaimed(lane1);
    RdmaTransportTestPeer::setSliceTimeout(*workers_, 1'000'000);
    RdmaTransportTestPeer::expireTimedOutSlices(*workers_, lane1,
                                                /*now_ns=*/2'000'000);
    ASSERT_EQ(slice->word, TIMEOUT);
    ASSERT_FALSE(slice->task->cancel_requested.load());

    // What lane 0's next pass does with it before generating a post path.
    EXPECT_TRUE(
        RdmaTransportTestPeer::dropUnpostableSlice(*workers_, lane0, slice));
    EXPECT_EQ(lane0.inflight_slices.load(), 0);
}

// A qp_pools layout with fewer queue pairs than lanes has two lanes posting
// to and acknowledging on one queue pair at once. They share the endpoint's
// read guard, so the queue pair's slice queue has to serialize them itself:
// every slice posted is acknowledged exactly once, and the queue and its
// work-request depth end empty.
std::shared_ptr<RdmaEndPoint> setupLocalAbsentRnicEndpoint(
    RdmaTransport& transport, RdmaContext& context,
    const std::shared_ptr<ControlService>& metadata, const std::string& name,
    const std::string& machine_id, std::vector<char>& buffer) {
    RdmaTransportTestPeer::bindMetadata(transport, metadata);
    const auto st =
        metadata->segmentManager().updateLocal([&](SegmentDesc& segment) {
            segment.type = SegmentType::Memory;
            segment.name = name;
            segment.machine_id = machine_id;
            auto& memory = std::get<MemorySegmentDesc>(segment.detail);
            auto status = memory.topology.parse(
                R"({"nics":[{"name":"mc-tcp-0","type":1},
                {"name":"mc-absent-rnic-1","type":0}],
                "mems":[{"name":"cpu:0","type":0,
                "device_list":{"rank0":[1]}}]})");
            if (!status.ok()) return status;
            BufferDesc desc;
            desc.addr = reinterpret_cast<uint64_t>(buffer.data());
            desc.length = buffer.size();
            desc.location = "cpu:0";
            desc.lkey = {0, 101};
            desc.rkey = {0, 201};
            memory.buffers = {desc};
            return Status::OK();
        });
    EXPECT_TRUE(st.ok());
    auto endpoint = context.endpointStore()->getOrInsert(
        MakeNicPath(name, "mc-absent-rnic-1"));
    EXPECT_NE(endpoint, nullptr);
    if (endpoint) RdmaEndPointTestPeer::markReady(endpoint);
    return endpoint;
}

TEST_F(RdmaWorkersSharedQpTest,
       CancelEpochPrunesQueuedAndLateIncomingWithoutPosting) {
    RdmaTransportTestPeer::setSliceTimeout(*workers_, UINT64_MAX);
    selector_->setSmartSelection(false);
    auto metadata = std::make_shared<ControlService>("p2p", "", nullptr);
    std::vector<char> buffer(4096);
    auto endpoint = setupLocalAbsentRnicEndpoint(transport_, *context_,
                                                 metadata, "cancel-epoch-local",
                                                 "cancel-epoch-host", buffer);
    ASSERT_NE(endpoint, nullptr);
    auto& worker = RdmaTransportTestPeer::workerContext(*workers_, 0);

    RdmaTransportTestPeer::postSend(*workers_, 0);
    const uint64_t epoch_before =
        RdmaTransportTestPeer::unpostableEpoch(*workers_);
    EXPECT_EQ(RdmaTransportTestPeer::cleanUnpostableEpoch(worker),
              epoch_before);

    auto* cancelled_queued = makeSlice();
    auto* cancelled_incoming = makeSlice();
    auto* cancelled_late = makeSlice();
    cancelled_incoming->task = cancelled_queued->task;
    cancelled_late->task = cancelled_queued->task;
    cancelled_queued->task->num_slices = 3;
    cancelled_queued->task->ref_count.store(4);

    auto* live_queued = makeSlice();
    for (auto* s :
         {cancelled_queued, cancelled_incoming, cancelled_late, live_queued}) {
        s->source_addr = buffer.data();
        s->target_addr = reinterpret_cast<uint64_t>(buffer.data());
        s->length = buffer.size();
        s->source_dev_id = kDev;
        s->target_dev_id = kDev;
        s->task->request.target_id = LOCAL_SEGMENT_ID;
        s->owner_worker = 0;
        s->counted_lane = 0;
        s->enqueue_ts = getCurrentTimeInNano();
        worker.inflight_slices.fetch_add(1);
    }

    RdmaTransportTestPeer::queuePostPath(*workers_, 0, kDev, LOCAL_SEGMENT_ID,
                                         kDev, cancelled_queued);
    RdmaTransportTestPeer::queuePostPath(*workers_, 0, kDev, LOCAL_SEGMENT_ID,
                                         kDev, live_queued);
    RdmaSliceList incoming_list{cancelled_incoming, 1};
    worker.queues[PRIO_HIGH].push(incoming_list);

    ASSERT_TRUE(workers_->cancel(cancelled_queued->task).ok());
    const uint64_t epoch_after =
        RdmaTransportTestPeer::unpostableEpoch(*workers_);
    EXPECT_EQ(epoch_after, epoch_before + 1);

    RdmaTransportTestPeer::postSend(*workers_, 0);
    ASSERT_EQ(post_order.size(), 1u);
    EXPECT_EQ(post_order[0], live_queued);
    EXPECT_EQ(cancelled_queued->word, CANCELED);
    EXPECT_EQ(cancelled_queued->retry_count, 0u);
    EXPECT_EQ(cancelled_incoming->word, CANCELED);
    EXPECT_EQ(cancelled_incoming->retry_count, 0u);
    EXPECT_EQ(RdmaTransportTestPeer::cleanUnpostableEpoch(worker), epoch_after);

    RdmaSliceList late_list{cancelled_late, 1};
    worker.queues[PRIO_HIGH].push(late_list);
    RdmaTransportTestPeer::postSend(*workers_, 0);
    EXPECT_EQ(post_order.size(), 1u);
    EXPECT_EQ(cancelled_late->word, CANCELED);
    EXPECT_EQ(cancelled_late->retry_count, 0u);
    EXPECT_EQ(RdmaTransportTestPeer::unpostableEpoch(*workers_), epoch_after);

    ibv_wc wc{};
    wc.wr_id = reinterpret_cast<uint64_t>(live_queued);
    wc.status = IBV_WC_SUCCESS;
    cq_completions.push_back(wc);
    RdmaTransportTestPeer::pollCompletions(*workers_, 0);
    EXPECT_EQ(worker.inflight_slices.load(), 0);
}

TEST_F(RdmaWorkersSharedQpTest,
       CrossLaneTimeoutAdvancesEpochAndPrunesQueuedRequest) {
    auto* slice = postSlice(/*lane=*/1, /*enqueue_ts=*/0);
    auto& lane0 = RdmaTransportTestPeer::workerContext(*workers_, 0);
    auto& lane1 = RdmaTransportTestPeer::workerContext(*workers_, 1);

    completeWith(slice, IBV_WC_RETRY_EXC_ERR);
    ASSERT_EQ(lane0.inflight_slices.load(), 1);
    RdmaSliceList popped = lane0.queues[PRIO_HIGH].pop();
    ASSERT_EQ(popped.num_slices, 1);
    RdmaTransportTestPeer::queuePostPath(*workers_, 0, kDev, LOCAL_SEGMENT_ID,
                                         kDev, slice);

    const uint64_t epoch_before =
        RdmaTransportTestPeer::unpostableEpoch(*workers_);
    RdmaTransportTestPeer::clearReclaimed(lane1);
    RdmaTransportTestPeer::setSliceTimeout(*workers_, 1'000'000);
    RdmaTransportTestPeer::expireTimedOutSlices(*workers_, lane1,
                                                /*now_ns=*/2'000'000);
    ASSERT_EQ(slice->word, TIMEOUT);
    const uint64_t epoch_after =
        RdmaTransportTestPeer::unpostableEpoch(*workers_);
    EXPECT_GT(epoch_after, epoch_before);

    const size_t posts_before = post_order.size();
    RdmaTransportTestPeer::postSend(*workers_, 0);
    EXPECT_EQ(post_order.size(), posts_before);
    EXPECT_EQ(lane0.inflight_slices.load(), 0);
    EXPECT_EQ(RdmaTransportTestPeer::cleanUnpostableEpoch(lane0), epoch_after);
}

TEST_F(RdmaWorkersSharedQpTest,
       RetriedSliceTimedOutBeforeEpochAdvanceIsDroppedNotPosted) {
    constexpr int kBudget = 1;
    params_->endpoint.max_qp_wr = kBudget;
    RdmaTransportTestPeer::params(transport_)->endpoint.max_qp_wr = kBudget;
    RdmaTransportTestPeer::setSliceTimeout(*workers_, UINT64_MAX);
    selector_->setSmartSelection(false);
    auto metadata = std::make_shared<ControlService>("p2p", "", nullptr);
    std::vector<char> buffer(4096);
    auto endpoint = setupLocalAbsentRnicEndpoint(transport_, *context_,
                                                 metadata, "retry-race-local",
                                                 "retry-race-host", buffer);
    ASSERT_NE(endpoint, nullptr);
    auto& lane0 = RdmaTransportTestPeer::workerContext(*workers_, 0);

    // Fill the single QP slot so the next retried slice parks in
    // lane0.requests.
    auto* blocker = makeSlice();
    auto* retried = makeSlice();
    retried->retry_count = 1;
    for (auto* s : {blocker, retried}) {
        s->source_addr = buffer.data();
        s->target_addr = reinterpret_cast<uint64_t>(buffer.data());
        s->length = buffer.size();
        s->task->request.target_id = LOCAL_SEGMENT_ID;
        s->owner_worker = 0;
        s->counted_lane = 0;
        s->enqueue_ts = getCurrentTimeInNano();
        lane0.inflight_slices.fetch_add(1);
    }
    RdmaSliceList b_list{blocker, 1};
    RdmaSliceList r_list{retried, 1};
    lane0.queues[PRIO_HIGH].push(b_list);
    RdmaTransportTestPeer::postSend(*workers_, 0);
    ASSERT_EQ(post_order.size(), 1u);
    ASSERT_EQ(post_order[0], blocker);

    // Pop retried slice into lane0.requests while QP is full.
    lane0.queues[PRIO_HIGH].push(r_list);
    RdmaTransportTestPeer::postSend(*workers_, 0);
    ASSERT_EQ(post_order.size(), 1u);

    // Model lane 1 writing TIMEOUT and being preempted BEFORE
    // noteUnpostableEvent(): unpostable_epoch_ does NOT advance, yet lane 0
    // must still drop retried.
    const uint64_t epoch_before =
        RdmaTransportTestPeer::unpostableEpoch(*workers_);
    updateSliceStatus(retried, TIMEOUT);
    ASSERT_EQ(RdmaTransportTestPeer::unpostableEpoch(*workers_), epoch_before);

    ibv_wc wc{};
    wc.wr_id = reinterpret_cast<uint64_t>(blocker);
    wc.status = IBV_WC_SUCCESS;
    cq_completions.push_back(wc);
    RdmaTransportTestPeer::pollCompletions(*workers_, 0);

    RdmaTransportTestPeer::postSend(*workers_, 0);
    EXPECT_EQ(post_order.size(), 1u);
    EXPECT_EQ(lane0.inflight_slices.load(), 0);
}

TEST_F(RdmaWorkersSharedQpTest, TwoLanesOnOneQueuePairKeepTheSliceQueueIntact) {
    constexpr int kSlices = 20000;
    RdmaEndPointTestPeer::markReady(endpoint_);
    std::vector<RdmaSlice*> slices;
    for (int i = 0; i < kSlices; ++i) slices.push_back(makeSlice());

    std::atomic<int> posted{0};
    std::atomic<int> overflows{0};
    std::thread poster([&] {
        for (int i = 0; i < kSlices; ++i) {
            std::vector<RdmaSlice*> one{slices[i]};
            for (;;) {
                int n = 0;
                try {
                    n = endpoint_->submitSlices(one, /*qp_index=*/0, nullptr);
                } catch (const std::runtime_error&) {
                    overflows.fetch_add(1);
                    break;
                }
                if (n == 1) break;
                std::this_thread::yield();  // queue pair full; the poller
                                            // drains
            }
            posted.store(i + 1, std::memory_order_release);
        }
    });
    std::thread poller([&] {
        for (int i = 0; i < kSlices; ++i) {
            while (posted.load(std::memory_order_acquire) <= i)
                std::this_thread::yield();
            endpoint_->acknowledge(slices[i], COMPLETED);
        }
    });
    poster.join();
    poller.join();

    EXPECT_EQ(overflows.load(), 0);
    int completed = 0, tasks_completed = 0;
    for (auto* slice : slices) {
        completed += (slice->word == COMPLETED);
        tasks_completed += (slice->task->status_word == COMPLETED);
    }
    EXPECT_EQ(completed, kSlices);
    EXPECT_EQ(tasks_completed, kSlices);
    EXPECT_TRUE(RdmaEndPointTestPeer::queueEmpty(endpoint_, 0));
    EXPECT_EQ(RdmaEndPointTestPeer::wrDepth(endpoint_, 0), 0);
    EXPECT_EQ(RdmaEndPointTestPeer::inflightSlices(endpoint_), 0);
}

// Two lanes posting to one queue pair must leave the slice queue in the order
// the hardware received the work requests: acknowledge() retires everything
// ahead of a completed slice, so a queue that disagrees with the QP would
// stamp a later slice with an earlier one's outcome. The fake post_send
// records the hardware order; replaying completions in that order must find
// each slice at the head and pop exactly one.
TEST_F(RdmaWorkersSharedQpTest, TwoPostersOnOneQueuePairKeepPostingOrder) {
    constexpr size_t kPerLane = 10000;
    RdmaEndPointTestPeer::markReady(endpoint_);
    std::vector<RdmaSlice*> lane0, lane1;
    for (size_t i = 0; i < kPerLane; ++i) {
        lane0.push_back(makeSlice());
        lane1.push_back(makeSlice());
    }

    auto post_all = [&](std::vector<RdmaSlice*>& mine) {
        for (auto* slice : mine) {
            std::vector<RdmaSlice*> one{slice};
            while (endpoint_->submitSlices(one, /*qp_index=*/0, nullptr) != 1)
                std::this_thread::yield();  // queue pair full; the poller
                                            // drains
        }
    };
    std::atomic<size_t> popped_one{0};
    std::thread poster0(post_all, std::ref(lane0));
    std::thread poster1(post_all, std::ref(lane1));
    std::thread poller([&] {
        for (size_t i = 0; i < 2 * kPerLane; ++i) {
            RdmaSlice* next = nullptr;
            while (!next) {
                {
                    std::lock_guard<std::mutex> guard(post_mutex);
                    if (post_order.size() > i) next = post_order[i];
                }
                if (!next) std::this_thread::yield();
            }
            if (endpoint_->acknowledge(next, COMPLETED) == 1u)
                popped_one.fetch_add(1);
        }
    });
    poster0.join();
    poster1.join();
    poller.join();

    // Every completion found its slice at the head of the queue.
    EXPECT_EQ(popped_one.load(), 2 * kPerLane);
    EXPECT_TRUE(RdmaEndPointTestPeer::queueEmpty(endpoint_, 0));
    EXPECT_EQ(RdmaEndPointTestPeer::wrDepth(endpoint_, 0), 0);
    EXPECT_EQ(RdmaEndPointTestPeer::inflightSlices(endpoint_), 0);
}

// A peer that registers a range again can get new keys for it. This side learns
// that from an update notification, and the notification can be lost. These
// tests leave it out: the peer below changes its segment with updateLocal()
// alone, which notifies nobody, so the workers keep the copy they cached.
// Each thread has a copy of its own, and there is one that all threads share.
// When a lane finds neither, a background thread reads the segment again, and
// the slice stays on the queue for a later pass.
class RdmaStaleRemoteKeyTest : public RdmaWorkersSharedQpTest {
   protected:
    static constexpr uint32_t kLocalKey = 101;
    static constexpr uint32_t kOldKey = 201;
    static constexpr uint32_t kNewKey = 301;
    // The local segment's own remote key: wrong in any request to the peer.
    static constexpr uint32_t kOwnKey = 401;
    static constexpr const char* kNic = "mc-absent-rnic-1";
    // How long a test waits for a background read of the peer's segment.
    static constexpr std::chrono::seconds kLookupLimit{10};

    void SetUp() override {
        RdmaWorkersSharedQpTest::SetUp();
        if (HasFatalFailure()) return;
        RdmaTransportTestPeer::setSliceTimeout(*workers_, UINT64_MAX);

        metadata_ = std::make_shared<ControlService>("p2p", "", nullptr);
        RdmaTransportTestPeer::bindMetadata(transport_, metadata_);
        uint16_t local_port = 0;
        ASSERT_TRUE(metadata_->start(local_port).ok());
        const auto local_name = "127.0.0.1:" + std::to_string(local_port);
        ASSERT_TRUE(metadata_->segmentManager()
                        .updateLocal([&](SegmentDesc& segment) {
                            return fill(segment, local_name, "stale-key-local",
                                        /*with_buffer=*/true, kOwnKey);
                        })
                        .ok());

        peer_ = std::make_shared<ControlService>("p2p", "", nullptr);
        uint16_t peer_port = 0;
        ASSERT_TRUE(peer_->start(peer_port).ok());
        peer_name_ = "127.0.0.1:" + std::to_string(peer_port);
        publishPeer(/*with_buffer=*/true, kOldKey);
        ASSERT_TRUE(metadata_->segmentManager()
                        .openRemote(target_id_, peer_name_)
                        .ok());
        // Read the segment here, as the thread that submits a transfer does.
        // That leaves both copies with the old key. A peer that does not
        // answer would show up below as a request that was never posted. Say
        // so here instead.
        SegmentDescRef desc;
        const auto status =
            metadata_->segmentManager().getRemoteCached(desc, target_id_);
        ASSERT_TRUE(status.ok()) << "no answer from the peer at " << peer_name_
                                 << ": " << status.ToString();
    }

    void TearDown() override {
        // A failed expectation can leave a work request on the wire.
        // Complete it, so the base fixture finds nothing in flight.
        if (workers_) {
            for (auto* slice : slices_) {
                if (slice->word != PENDING ||
                    slice->completions_owed.load() == 0)
                    continue;
                ibv_wc wc{};
                wc.wr_id = reinterpret_cast<uint64_t>(slice);
                wc.status = IBV_WC_SUCCESS;
                cq_completions.push_back(wc);
            }
            if (!cq_completions.empty())
                RdmaTransportTestPeer::pollCompletions(*workers_, 0);
        }
        RdmaWorkersSharedQpTest::TearDown();
    }

    Status fill(SegmentDesc& segment, const std::string& name,
                const std::string& machine_id, bool with_buffer,
                uint32_t rkey) {
        segment.type = SegmentType::Memory;
        segment.name = name;
        segment.rpc_server_addr = name;
        segment.machine_id = machine_id;
        auto& memory = std::get<MemorySegmentDesc>(segment.detail);
        memory.topology = Topology();
        CHECK_STATUS(memory.topology.parse(
            R"({"nics":[{"name":"mc-tcp-0","type":1},
            {"name":"mc-absent-rnic-1","type":0}],
            "mems":[{"name":"cpu:0","type":0,
            "device_list":{"rank0":[1]}}]})"));
        memory.buffers.clear();
        if (with_buffer) {
            BufferDesc desc;
            desc.addr = reinterpret_cast<uint64_t>(buffer_.data());
            desc.length = buffer_.size();
            desc.location = "cpu:0";
            desc.lkey = {0, kLocalKey};
            desc.rkey = {0, rkey};
            memory.buffers = {desc};
        }
        return Status::OK();
    }

    // What the peer's segment says from now on. Nobody is notified.
    void publishPeer(bool with_buffer, uint32_t rkey) {
        ASSERT_TRUE(peer_->segmentManager()
                        .updateLocal([&](SegmentDesc& segment) {
                            return fill(segment, peer_name_, "stale-key-peer",
                                        with_buffer, rkey);
                        })
                        .ok());
    }

    // A slice for the peer's buffer, waiting on a lane's queue.
    RdmaSlice* queueSlice(int lane_id = 0) {
        auto* slice = makeSlice();
        slice->source_addr = buffer_.data();
        slice->target_addr = reinterpret_cast<uint64_t>(buffer_.data());
        slice->length = buffer_.size();
        slice->task->request.target_id = target_id_;
        slice->owner_worker = lane_id;
        slice->counted_lane = lane_id;
        slice->enqueue_ts = getCurrentTimeInNano();
        auto& lane = RdmaTransportTestPeer::workerContext(*workers_, lane_id);
        lane.inflight_slices.fetch_add(1);
        RdmaSliceList list{slice, 1};
        lane.queues[PRIO_HIGH].push(list);
        return slice;
    }

    // The connection to the peer, as if the handshake had been done: an
    // error retires the endpoint, and there is no RDMA peer here to answer
    // a new handshake.
    std::shared_ptr<RdmaEndPoint> connectPeer() {
        auto endpoint = context_->endpointStore()->getOrInsert(
            MakeNicPath(peer_name_, kNic));
        if (endpoint) RdmaEndPointTestPeer::markReady(endpoint);
        return endpoint;
    }

    // A lane posts what is on its queue; returns how many work requests
    // reached the queue pair in this pass.
    size_t post(int lane_id = 0) {
        const size_t before = post_order.size();
        RdmaTransportTestPeer::postSend(*workers_, lane_id);
        return post_order.size() - before;
    }

    // Lets a lane pass over its queue until `done` says so, for a slice that
    // waits for the peer's segment to be read. Returns how many work requests
    // reached the queue pair meanwhile.
    template <typename Done>
    size_t postUntil(Done done, int lane_id = 0) {
        const size_t before = post_order.size();
        const auto deadline = std::chrono::steady_clock::now() + kLookupLimit;
        while (true) {
            RdmaTransportTestPeer::postSend(*workers_, lane_id);
            if (done()) break;
            if (std::chrono::steady_clock::now() >= deadline) {
                ADD_FAILURE() << "lane " << lane_id << " still waits after "
                              << kLookupLimit.count() << " s";
                break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        return post_order.size() - before;
    }

    // The same, until `count` work requests have reached the queue pair, or
    // the lane has no slice left, neither queued nor on the wire.
    size_t postAfterLookup(size_t count, int lane_id = 0) {
        const size_t wanted = post_order.size() + count;
        return postUntil(
            [&] {
                return post_order.size() >= wanted ||
                       inflightSlices(lane_id) == 0;
            },
            lane_id);
    }

    // The same, until `slice` has failed or has gone out on the wire again.
    size_t postUntilSettled(const RdmaSlice* slice, int lane_id = 0) {
        const size_t before = post_order.size();
        return postUntil(
            [&] {
                return slice->word != PENDING || post_order.size() != before;
            },
            lane_id);
    }

    // A lane polls one completion for the work request posted last.
    void complete(ibv_wc_status status, int lane_id = 0) {
        ASSERT_FALSE(post_order.empty());
        ibv_wc wc{};
        wc.wr_id = reinterpret_cast<uint64_t>(post_order.back());
        wc.status = status;
        cq_completions.push_back(wc);
        RdmaTransportTestPeer::pollCompletions(*workers_, lane_id);
    }

    int64_t inflightSlices(int lane_id) {
        return RdmaTransportTestPeer::workerContext(*workers_, lane_id)
            .inflight_slices.load();
    }

    std::shared_ptr<ControlService> metadata_;
    std::shared_ptr<ControlService> peer_;
    std::string peer_name_;
    SegmentID target_id_ = 0;
    std::vector<char> buffer_ = std::vector<char>(4096);
};

// The rejected slice is tried again by the lane that polled the rejection.
// The peer's keys have to be read again first: with a cached copy the retry
// carries the old key once more and is rejected again.
TEST_F(RdmaStaleRemoteKeyTest, RetryAfterRemoteAccessErrorUsesTheNewKey) {
    auto* slice = queueSlice();
    ASSERT_NE(connectPeer(), nullptr);
    ASSERT_EQ(post(), 1u);
    ASSERT_EQ(slice->target_rkey, kOldKey);

    publishPeer(/*with_buffer=*/true, kNewKey);
    complete(IBV_WC_REM_ACCESS_ERR);
    ASSERT_EQ(slice->word, PENDING);
    ASSERT_EQ(slice->retry_count, 1);

    ASSERT_NE(connectPeer(), nullptr);
    // The first pass finds no copy, and a lane does not wait for the peer.
    ASSERT_EQ(post(), 0u);
    ASSERT_EQ(postAfterLookup(1), 1u);
    EXPECT_EQ(slice->target_rkey, kNewKey);
    EXPECT_EQ(slice->source_lkey, kLocalKey);
    EXPECT_EQ(selector_->getInflightBytes(kDev), buffer_.size());

    complete(IBV_WC_SUCCESS);
    EXPECT_EQ(slice->word, COMPLETED);
    EXPECT_EQ(slice->retry_count, 1);
    EXPECT_EQ(inflightSlices(0), 0);
    EXPECT_EQ(selector_->getInflightBytes(kDev), 0u);
}

// The rejection takes the queue pair down, so what was posted behind it comes
// back flushed. Those retries need the new key as well, and a second
// rejection has to lead to another look.
TEST_F(RdmaStaleRemoteKeyTest, EveryRejectionLeadsToAFreshLookup) {
    auto* rejected = queueSlice();
    auto* flushed = queueSlice();
    ASSERT_NE(connectPeer(), nullptr);
    ASSERT_EQ(post(), 2u);
    ASSERT_EQ(rejected->target_rkey, kOldKey);
    ASSERT_EQ(flushed->target_rkey, kOldKey);

    int retries = 0;
    // Two rejections only: a third in a row would pause the one rail there is.
    for (uint32_t key : {kNewKey, kNewKey + 1}) {
        SCOPED_TRACE(key);
        publishPeer(/*with_buffer=*/true, key);
        ibv_wc wc[2]{};
        wc[0].wr_id = reinterpret_cast<uint64_t>(rejected);
        wc[0].status = IBV_WC_REM_ACCESS_ERR;
        wc[1].wr_id = reinterpret_cast<uint64_t>(flushed);
        wc[1].status = IBV_WC_WR_FLUSH_ERR;
        cq_completions.assign(wc, wc + 2);
        RdmaTransportTestPeer::pollCompletions(*workers_, 0);
        ++retries;
        ASSERT_EQ(rejected->retry_count, retries);
        ASSERT_EQ(flushed->retry_count, retries);

        ASSERT_NE(connectPeer(), nullptr);
        ASSERT_EQ(postAfterLookup(2), 2u);
        EXPECT_EQ(rejected->target_rkey, key);
        EXPECT_EQ(flushed->target_rkey, key);
    }

    // The completion of the last one posted stands for the one before it.
    complete(IBV_WC_SUCCESS);
    EXPECT_EQ(rejected->word, COMPLETED);
    EXPECT_EQ(flushed->word, COMPLETED);
    EXPECT_EQ(inflightSlices(0), 0);
}

// A slice that fails for good on a remote access error may have failed on a
// stale key as well: the next request must not start with the same copy.
TEST_F(RdmaStaleRemoteKeyTest, LastRetryStillDropsTheCachedKeys) {
    RdmaTransportTestPeer::params(transport_)->workers.max_retry_count = 1;
    auto* first = queueSlice();
    ASSERT_NE(connectPeer(), nullptr);
    ASSERT_EQ(post(), 1u);
    ASSERT_EQ(first->target_rkey, kOldKey);

    publishPeer(/*with_buffer=*/true, kNewKey);
    complete(IBV_WC_REM_ACCESS_ERR);
    ASSERT_EQ(first->word, FAILED);

    auto* second = queueSlice();
    ASSERT_NE(connectPeer(), nullptr);
    ASSERT_EQ(postAfterLookup(1), 1u);
    EXPECT_EQ(second->target_rkey, kNewKey);
    complete(IBV_WC_SUCCESS);
    EXPECT_EQ(second->word, COMPLETED);
}

// If the peer has let go of the buffer, the retry finds that out from the
// fresh copy and fails where it looks up its route, instead of going back
// on the wire with a key that no longer exists.
TEST_F(RdmaStaleRemoteKeyTest, RetryIsNotPostedWhenTheBufferIsGone) {
    auto* slice = queueSlice();
    ASSERT_NE(connectPeer(), nullptr);
    ASSERT_EQ(post(), 1u);

    publishPeer(/*with_buffer=*/false, 0);
    complete(IBV_WC_REM_ACCESS_ERR);
    ASSERT_EQ(slice->word, PENDING);

    ASSERT_NE(connectPeer(), nullptr);
    EXPECT_EQ(postUntilSettled(slice), 0u);
    EXPECT_EQ(slice->word, FAILED);
    EXPECT_EQ(slice->retry_count, 1);

    // The buffer is all that was missing: with it back, the lane writes again.
    publishPeer(/*with_buffer=*/true, kNewKey);
    auto* next = queueSlice();
    ASSERT_EQ(postAfterLookup(1), 1u);
    EXPECT_EQ(next->target_rkey, kNewKey);
    complete(IBV_WC_SUCCESS);
    EXPECT_EQ(next->word, COMPLETED);
}

// The retry after a rejection depends on the peer's metadata. If that cannot
// be read again, the request fails without going back on the wire.
TEST_F(RdmaStaleRemoteKeyTest, RetryIsNotPostedWhenTheKeysCannotBeReadAgain) {
    auto* slice = queueSlice();
    ASSERT_NE(connectPeer(), nullptr);
    ASSERT_EQ(post(), 1u);

    peer_.reset();
    complete(IBV_WC_REM_ACCESS_ERR);
    ASSERT_EQ(slice->word, PENDING);

    ASSERT_NE(connectPeer(), nullptr);
    EXPECT_EQ(postUntilSettled(slice), 0u);
    EXPECT_EQ(slice->word, FAILED);
    EXPECT_EQ(slice->retry_count, 1);
    EXPECT_EQ(inflightSlices(0), 0);
}

// Only a remote access error says anything about the keys. After any other
// error the retry uses the cached copy: it must not come to depend on the
// peer's metadata being reachable.
TEST_F(RdmaStaleRemoteKeyTest, OtherErrorsKeepTheCachedKeys) {
    auto* slice = queueSlice();
    ASSERT_NE(connectPeer(), nullptr);
    ASSERT_EQ(post(), 1u);
    ASSERT_EQ(slice->target_rkey, kOldKey);

    publishPeer(/*with_buffer=*/true, kNewKey);
    int retries = 0;
    // Only the first two count against the rail; a third would pause it.
    for (auto status :
         {IBV_WC_RETRY_EXC_ERR, IBV_WC_REM_OP_ERR, IBV_WC_WR_FLUSH_ERR}) {
        SCOPED_TRACE(status);
        complete(status);
        ASSERT_EQ(slice->word, PENDING);
        ASSERT_EQ(slice->retry_count, ++retries);

        ASSERT_NE(connectPeer(), nullptr);
        // One pass is enough: the lane still has its copy.
        ASSERT_EQ(post(), 1u);
        EXPECT_EQ(slice->target_rkey, kOldKey);
    }
    complete(IBV_WC_SUCCESS);
    EXPECT_EQ(slice->word, COMPLETED);
}

// Only the copies of the rejected peer's segment go. Dropping more would hold
// up the requests of every lane to every other peer until its segment has been
// read again.
TEST_F(RdmaStaleRemoteKeyTest, OtherSegmentsStayCached) {
    // Any other segment will do, and a file needs no other process. Opening it
    // drops all copies, so it comes first.
    auto& segments = metadata_->segmentManager();
    SegmentID other_id = 0;
    ASSERT_TRUE(
        segments
            .openRemote(other_id, kLocalFileSegmentPrefix + "/proc/self/exe")
            .ok());
    SegmentDescRef before;
    ASSERT_TRUE(segments.getRemoteCached(before, other_id).ok());

    auto* slice = queueSlice();
    ASSERT_NE(connectPeer(), nullptr);
    ASSERT_EQ(postAfterLookup(1), 1u);
    complete(IBV_WC_REM_ACCESS_ERR);
    ASSERT_EQ(slice->word, PENDING);

    SegmentDescRef after;
    bool pending = false;
    EXPECT_TRUE(segments.tryGetRemoteCached(after, other_id, pending).ok());
    EXPECT_EQ(after, before);
}

// The copy that is dropped has to be the one the retry is routed with. With
// a queue pair that two lanes share, the lane that polls a rejection is not
// always the lane that posted the request: the rejected slice then goes to
// the polling lane's queue, and it is that lane's thread, with its own cached
// copy, that routes the retry.
TEST_F(RdmaStaleRemoteKeyTest, RetryIsRoutedByTheLaneThatPolled) {
    // The transport's own settings say six completion queues, this context
    // has one, and here both lanes poll it. A real transport gets into this
    // position with qp_pools: a lane posts to a queue pair of a small pool,
    // and another lane polls that queue pair's completion queue.
    RdmaTransportTestPeer::params(transport_)->device.num_cq_list = 1;

    // This thread is lane 1. Its own copy of the peer's segment has the old
    // key, and so has the one that all threads share: both have to go.
    auto* warm = queueSlice(/*lane_id=*/1);
    ASSERT_NE(connectPeer(), nullptr);
    ASSERT_EQ(post(/*lane_id=*/1), 1u);
    ASSERT_EQ(warm->target_rkey, kOldKey);
    complete(IBV_WC_SUCCESS, /*lane_id=*/1);
    ASSERT_EQ(warm->word, COMPLETED);

    // Lane 0 posts from a thread of its own, so with a copy of its own.
    auto* slice = queueSlice(/*lane_id=*/0);
    size_t posted = 0;
    std::thread([&] { posted = post(/*lane_id=*/0); }).join();
    ASSERT_EQ(posted, 1u);
    ASSERT_EQ(slice->target_rkey, kOldKey);

    // Lane 1 polls the rejection and is the one to try again.
    publishPeer(/*with_buffer=*/true, kNewKey);
    complete(IBV_WC_REM_ACCESS_ERR, /*lane_id=*/1);
    ASSERT_EQ(slice->word, PENDING);
    EXPECT_EQ(slice->retry_count, 1);
    EXPECT_EQ(slice->counted_lane.load(), 1);

    ASSERT_NE(connectPeer(), nullptr);
    ASSERT_EQ(postAfterLookup(1, /*lane_id=*/1), 1u);
    EXPECT_EQ(slice->target_rkey, kNewKey);

    complete(IBV_WC_SUCCESS, /*lane_id=*/1);
    EXPECT_EQ(slice->word, COMPLETED);
    EXPECT_EQ(inflightSlices(0), 0);
    EXPECT_EQ(inflightSlices(1), 0);
}

// Stops one verb until the test lets it go, to look at the endpoint store
// while an endpoint is being built or retired. Verbs are plain function
// pointers, hence the static state.
class EndpointStoreGateTest : public RdmaWorkersSharedQpTest,
                              public ::testing::WithParamInterface<bool> {
   protected:
    struct Gate {
        std::mutex mutex;
        std::condition_variable changed;
        bool closed = false;
        int waiting = 0;

        void pass() {
            std::unique_lock<std::mutex> lock(mutex);
            if (!closed) return;
            ++waiting;
            changed.notify_all();
            changed.wait(lock, [this] { return !closed; });
        }
        void close() {
            std::lock_guard<std::mutex> lock(mutex);
            closed = true;
            waiting = 0;
        }
        void open() {
            std::lock_guard<std::mutex> lock(mutex);
            closed = false;
            changed.notify_all();
        }
        bool reached() {
            std::unique_lock<std::mutex> lock(mutex);
            return changed.wait_for(lock, kPatience,
                                    [this] { return waiting > 0; });
        }
    };
    static constexpr auto kPatience = std::chrono::seconds(10);
    static Gate create_gate, retire_gate;
    static std::atomic<int> qps_created;

    static ibv_qp* gatedCreateQp(ibv_pd*, ibv_qp_init_attr*) {
        create_gate.pass();
        return &fake.qp[qps_created++ % 8];
    }
    static int gatedModifyQp(ibv_qp*, ibv_qp_attr* attr, int) {
        if (attr->qp_state == IBV_QPS_ERR) retire_gate.pass();
        return 0;
    }

    void SetUp() override {
        RdmaWorkersSharedQpTest::SetUp();
        auto& verbs = RdmaContextTestPeer::verbs(*context_);
        verbs.ibv_create_qp = gatedCreateQp;
        verbs.ibv_modify_qp = gatedModifyQp;
        qps_created = 0;
        store_ = makeStore(/*capacity=*/64);
    }
    void TearDown() override {
        create_gate.open();
        retire_gate.open();
        if (store_) EXPECT_EQ(store_->clear(), 0);
        store_.reset();
        RdmaWorkersSharedQpTest::TearDown();
    }

    std::shared_ptr<EndpointStore> makeStore(size_t capacity) {
        if (GetParam())
            return std::make_shared<SIEVEEndpointStore>(*context_, capacity);
        return std::make_shared<FIFOEndpointStore>(*context_, capacity);
    }
    std::shared_ptr<RdmaEndPoint> addReady(const std::string& peer) {
        auto endpoint = store_->getOrInsert(peer);
        if (endpoint) RdmaEndPointTestPeer::markReady(endpoint);
        return endpoint;
    }
    std::future<std::shared_ptr<RdmaEndPoint>> getAsync(
        const std::string& peer) {
        return std::async(std::launch::async,
                          [this, peer] { return store_->getOrInsert(peer); });
    }
    template <typename T>
    static bool done(const std::future<T>& result) {
        return result.wait_for(kPatience) == std::future_status::ready;
    }

    std::shared_ptr<EndpointStore> store_;
};

EndpointStoreGateTest::Gate EndpointStoreGateTest::create_gate;
EndpointStoreGateTest::Gate EndpointStoreGateTest::retire_gate;
std::atomic<int> EndpointStoreGateTest::qps_created{0};

INSTANTIATE_TEST_SUITE_P(FifoAndSieve, EndpointStoreGateTest,
                         ::testing::Bool());

TEST_P(EndpointStoreGateTest, BuildingAnEndpointDoesNotHoldUpOtherPeers) {
    auto known = addReady("known:0");
    ASSERT_NE(known, nullptr);

    create_gate.close();
    auto building = getAsync("new:0");
    ASSERT_TRUE(create_gate.reached());
    auto lookup = getAsync("known:0");
    EXPECT_TRUE(done(lookup));
    auto removal = std::async(std::launch::async,
                              [&] { return store_->remove(known.get()); });
    EXPECT_TRUE(done(removal));

    create_gate.open();
    EXPECT_EQ(lookup.get(), known);
    EXPECT_EQ(removal.get(), 0);
    auto built = building.get();
    ASSERT_NE(built, nullptr);
    EXPECT_EQ(store_->get("new:0"), built);
}

TEST_P(EndpointStoreGateTest, ThreadsThatNeedOnePeerShareItsEndpoint) {
    ASSERT_NE(addReady("known:0"), nullptr);
    const int qps_per_endpoint = qps_created;

    create_gate.close();
    std::vector<std::future<std::shared_ptr<RdmaEndPoint>>> requests;
    for (int i = 0; i < 8; ++i) requests.push_back(getAsync("new:0"));
    ASSERT_TRUE(create_gate.reached());
    create_gate.open();

    auto endpoint = requests.front().get();
    ASSERT_NE(endpoint, nullptr);
    for (size_t i = 1; i < requests.size(); ++i)
        EXPECT_EQ(requests[i].get(), endpoint);
    EXPECT_EQ(qps_created, 2 * qps_per_endpoint);
    EXPECT_EQ(store_->size(), 2u);
}

TEST_P(EndpointStoreGateTest, RetiringAnEndpointDoesNotHoldUpOtherPeers) {
    auto retired = addReady("retired:0");
    auto known = addReady("known:0");
    ASSERT_NE(retired, nullptr);
    ASSERT_NE(known, nullptr);

    auto remove = [&] { return store_->remove(retired.get()); };
    retire_gate.close();
    auto removal = std::async(std::launch::async, remove);
    ASSERT_TRUE(retire_gate.reached());
    auto lookup = getAsync("known:0");
    EXPECT_TRUE(done(lookup));
    auto replacement = getAsync("retired:0");
    EXPECT_TRUE(done(replacement));

    // Neither does removing it a second time, and it is retired by then.
    auto second_removal = std::async(std::launch::async, remove);
    EXPECT_TRUE(done(second_removal));
    EXPECT_EQ(retired->status(), RdmaEndPoint::EP_DESTROYING);

    retire_gate.open();
    EXPECT_EQ(removal.get(), 0);
    EXPECT_EQ(second_removal.get(), 0);
    EXPECT_EQ(lookup.get(), known);
    auto fresh = replacement.get();
    ASSERT_NE(fresh, nullptr);
    EXPECT_NE(fresh, retired);
    EXPECT_EQ(store_->get("retired:0"), fresh);

    store_->reclaim();
    EXPECT_EQ(retired->status(), RdmaEndPoint::EP_DESTROYED);
}

// Eviction follows a change of the local address, which an endpoint that is
// being built has already read.
TEST_P(EndpointStoreGateTest, EvictAllCoversEndpointsBeingBuilt) {
    auto known = addReady("known:0");
    ASSERT_NE(known, nullptr);

    create_gate.close();
    auto building = getAsync("new:0");
    ASSERT_TRUE(create_gate.reached());
    auto eviction = std::async(std::launch::async, [&] { store_->evictAll(); });
    EXPECT_EQ(eviction.wait_for(std::chrono::milliseconds(50)),
              std::future_status::timeout);
    create_gate.open();

    auto built = building.get();
    eviction.get();
    ASSERT_NE(built, nullptr);
    EXPECT_EQ(built->status(), RdmaEndPoint::EP_DESTROYING);
    EXPECT_EQ(known->status(), RdmaEndPoint::EP_DESTROYING);
    EXPECT_EQ(store_->size(), 0u);
}

TEST_P(EndpointStoreGateTest, FullStoreRetiresTheEndpointItEvicts) {
    ASSERT_EQ(store_->clear(), 0);
    store_ = makeStore(/*capacity=*/2);
    auto oldest = addReady("a:0");
    auto newer = addReady("b:0");
    ASSERT_NE(oldest, nullptr);
    ASSERT_NE(newer, nullptr);

    retire_gate.close();
    auto added = getAsync("c:0");
    ASSERT_TRUE(retire_gate.reached());
    // The new endpoint is in place while the old one is being retired.
    auto lookup = getAsync("c:0");
    EXPECT_TRUE(done(lookup));
    retire_gate.open();

    auto endpoint = added.get();
    ASSERT_NE(endpoint, nullptr);
    EXPECT_EQ(lookup.get(), endpoint);
    EXPECT_EQ(store_->size(), 2u);
    EXPECT_EQ(oldest->status(), RdmaEndPoint::EP_DESTROYING);
    EXPECT_EQ(newer->status(), RdmaEndPoint::EP_READY);
    store_->reclaim();
    EXPECT_EQ(oldest->status(), RdmaEndPoint::EP_DESTROYED);
}

// The orphan list is about slice storage outliving a work request; it has
// nothing to do with lane sharing. The fixture above is borrowed only for
// its fake verbs and a live endpoint to post on.
class RdmaSliceOrphanTest : public RdmaWorkersSharedQpTest {
   protected:
    // Stop TearDown from freeing this slice: something else owns it now.
    void forgetSlice(RdmaSlice* slice) {
        slices_.erase(std::remove(slices_.begin(), slices_.end(), slice),
                      slices_.end());
    }

    // A sub-batch holding exactly `slice`, handed to freeSubBatch(). Listed,
    // the slice is also in `slices`, as submitTransferTasks leaves it;
    // otherwise it is only on a chain.
    void freeBatchHolding(RdmaSlice* slice, bool listed = false) {
        Transport::SubBatchRef batch = nullptr;
        ASSERT_TRUE(transport_.allocateSubBatch(batch, 1).ok());
        auto* rdma_batch = dynamic_cast<RdmaSubBatch*>(batch);
        ASSERT_NE(rdma_batch, nullptr);
        rdma_batch->slice_chain.push_back(slice);
        if (listed) rdma_batch->slices.push_back(slice);
        forgetSlice(slice);
        ASSERT_TRUE(transport_.freeSubBatch(batch).ok());
    }
};

// The same through the slice array that submitTransferTasks() fills.
TEST_F(RdmaSliceOrphanTest, AListedSliceStillOwedACompletionIsHeldBack) {
    auto* slice = postSlice(/*lane=*/0, /*enqueue_ts=*/0);
    ASSERT_EQ(slice->completions_owed.load(), 1);

    freeBatchHolding(slice, /*listed=*/true);
    EXPECT_EQ(RdmaTransportTestPeer::orphanSliceCount(transport_), 1u);
    RdmaTransportTestPeer::reapOrphanSlices(transport_);
    EXPECT_EQ(RdmaTransportTestPeer::orphanSliceCount(transport_), 1u);

    completeWith(slice, IBV_WC_SUCCESS);
    EXPECT_EQ(slice->completions_owed.load(), 0);
    RdmaTransportTestPeer::reapOrphanSlices(transport_);
    EXPECT_EQ(RdmaTransportTestPeer::orphanSliceCount(transport_), 0u);
}

// A timeout resolves a slice without waiting for its completion, so the batch
// can read terminal and be freed while a work request is still live. Returning
// that slice to the slab would let the stale completion resolve whoever gets
// the storage next, reporting bytes that never moved.
TEST_F(RdmaSliceOrphanTest, AFreedBatchHoldsBackASliceStillOwedACompletion) {
    auto* slice = postSlice(/*lane=*/0, /*enqueue_ts=*/0);
    ASSERT_EQ(slice->completions_owed.load(), 1);

    freeBatchHolding(slice);
    EXPECT_EQ(RdmaTransportTestPeer::orphanSliceCount(transport_), 1u);

    // Still nothing to reap: the completion has not arrived and the endpoint
    // that owes it is alive.
    RdmaTransportTestPeer::reapOrphanSlices(transport_);
    EXPECT_EQ(RdmaTransportTestPeer::orphanSliceCount(transport_), 1u);

    completeWith(slice, IBV_WC_SUCCESS);
    EXPECT_EQ(slice->completions_owed.load(), 0);
    RdmaTransportTestPeer::reapOrphanSlices(transport_);
    EXPECT_EQ(RdmaTransportTestPeer::orphanSliceCount(transport_), 0u);
}

TEST_F(RdmaSliceOrphanTest,
       AFreedBatchHoldsBackAnUnsignaledSliceUntilFlushCompletion) {
    auto* slice = postSlice(/*lane=*/0, /*enqueue_ts=*/0,
                            /*signaled=*/false);
    ASSERT_EQ(slice->completions_owed.load(), 1);
    EXPECT_EQ(cq_.getQuota(), 1);

    RdmaTransportTestPeer::setSliceTimeout(*workers_, 1'000'000);
    RdmaTransportTestPeer::expireTimedOutSlices(
        *workers_, RdmaTransportTestPeer::workerContext(*workers_, 0),
        /*now_ns=*/2'000'000);
    ASSERT_EQ(slice->word, TIMEOUT);
    ASSERT_EQ(slice->completions_owed.load(), 1);

    freeBatchHolding(slice);
    EXPECT_EQ(RdmaTransportTestPeer::orphanSliceCount(transport_), 1u);
    RdmaTransportTestPeer::reapOrphanSlices(transport_);
    EXPECT_EQ(RdmaTransportTestPeer::orphanSliceCount(transport_), 1u);

    completeWith(slice, IBV_WC_WR_FLUSH_ERR);
    EXPECT_EQ(slice->completions_owed.load(), 0);
    EXPECT_EQ(cq_.getQuota(), 0);
    RdmaTransportTestPeer::reapOrphanSlices(transport_);
    EXPECT_EQ(RdmaTransportTestPeer::orphanSliceCount(transport_), 0u);
}

// The ordinary path: every slice already polled, nothing held back.
TEST_F(RdmaSliceOrphanTest, AFreedBatchReturnsASettledSliceStraightAway) {
    auto* slice = makeSlice();  // never posted
    ASSERT_EQ(slice->completions_owed.load(), 0);
    freeBatchHolding(slice);
    EXPECT_EQ(RdmaTransportTestPeer::orphanSliceCount(transport_), 0u);
}

// The completion may never arrive -- destroying a queue pair clears the
// completions naming it -- so a gone endpoint settles the orphan too.
TEST_F(RdmaSliceOrphanTest, AnOrphanIsReapedOnceItsEndpointIsGone) {
    auto* slice = postSlice(/*lane=*/0, /*enqueue_ts=*/0);
    freeBatchHolding(slice);
    ASSERT_EQ(RdmaTransportTestPeer::orphanSliceCount(transport_), 1u);

    endpoint_.reset();
    ASSERT_TRUE(slice->ep_weak_ptr.expired());
    RdmaTransportTestPeer::reapOrphanSlices(transport_);
    EXPECT_EQ(RdmaTransportTestPeer::orphanSliceCount(transport_), 0u);
}

// An orphan is only held while its endpoint is alive, so one that outlives
// the threshold means a queue pair is not being destroyed. That is reported
// once per slice, and the slice stays held: freeing it on age would hand the
// completion queue a dangling address again.
TEST_F(RdmaSliceOrphanTest, ALingeringOrphanIsReportedOnceAndStillHeld) {
    RdmaTransportTestPeer::setOrphanWarnAfterPasses(transport_, 3);
    auto* slice = postSlice(/*lane=*/0, /*enqueue_ts=*/0);
    freeBatchHolding(slice);

    for (int pass = 0; pass < 2; ++pass)
        RdmaTransportTestPeer::reapOrphanSlices(transport_);
    EXPECT_EQ(RdmaTransportTestPeer::orphanWarnings(transport_), 0u);
    RdmaTransportTestPeer::reapOrphanSlices(transport_);  // third pass
    EXPECT_EQ(RdmaTransportTestPeer::orphanWarnings(transport_), 1u);
    for (int pass = 0; pass < 5; ++pass)
        RdmaTransportTestPeer::reapOrphanSlices(transport_);
    EXPECT_EQ(RdmaTransportTestPeer::orphanWarnings(transport_), 1u);    // once
    EXPECT_EQ(RdmaTransportTestPeer::orphanSliceCount(transport_), 1u);  // held

    completeWith(slice, IBV_WC_SUCCESS);
    RdmaTransportTestPeer::reapOrphanSlices(transport_);
    EXPECT_EQ(RdmaTransportTestPeer::orphanSliceCount(transport_), 0u);
}

// A notification picks its send slot from its wr_id, and the slot is only
// free while every lower wr_id was posted. The fixture is borrowed for its
// fake verbs; its post_send is swapped for one that can refuse a post.
class RdmaNotifySendSlotTest : public RdmaWorkersSharedQpTest {
   protected:
    static std::vector<uint64_t> posted;
    static bool refuse;
    static int registrations;
    static int deregistrations;
    static bool fail_registration;
    static ibv_mr* countRegMr(ibv_pd*, void*, size_t, int) {
        ++registrations;
        return fail_registration ? nullptr : &fake.mr;
    }
    static int countDeregMr(ibv_mr*) {
        ++deregistrations;
        return 0;
    }
    static int postNotify(ibv_qp*, ibv_send_wr* wr, ibv_send_wr** bad_wr) {
        posted.push_back(wr->wr_id);
        *bad_wr = refuse ? wr : nullptr;
        return refuse ? EINVAL : 0;
    }
    void SetUp() override {
        RdmaWorkersSharedQpTest::SetUp();
        posted.clear();
        refuse = false;
        registrations = 0;
        deregistrations = 0;
        fail_registration = false;
        fake.native.ops.post_send = postNotify;
        auto& verbs = RdmaContextTestPeer::verbs(*context_);
        verbs.ibv_reg_mr_default = countRegMr;
        verbs.ibv_dereg_mr = countDeregMr;
    }
};
std::vector<uint64_t> RdmaNotifySendSlotTest::posted;
bool RdmaNotifySendSlotTest::refuse = false;
int RdmaNotifySendSlotTest::registrations = 0;
int RdmaNotifySendSlotTest::deregistrations = 0;
bool RdmaNotifySendSlotTest::fail_registration = false;

TEST_F(RdmaNotifySendSlotTest, AFailedPostDoesNotTakeASendSlot) {
    RdmaEndPointTestPeer::markNotifyConnected(endpoint_);
    for (int i = 0; i < 255; ++i)  // wr_id 0..254, none completed
        ASSERT_TRUE(endpoint_->sendNotification("n", "m"));
    refuse = true;
    EXPECT_FALSE(endpoint_->sendNotification("n", "m"));
    EXPECT_EQ(RdmaEndPointTestPeer::notifySendWrId(endpoint_), 255u);
    refuse = false;
    ASSERT_TRUE(endpoint_->sendNotification("n", "m"));
    // 256 would reuse slot 0, whose wr_id 0 is still in flight.
    EXPECT_EQ(posted.back(), 255u);
}

TEST_F(RdmaNotifySendSlotTest, OnlyTheFirstSendRegistersTheSendBuffer) {
    auto endpoint = std::make_shared<RdmaEndPoint>();
    ASSERT_EQ(endpoint->construct(context_.get(), &params_->endpoint, "peer:1"),
              0);
    EXPECT_EQ(registrations, 1);  // the receive buffer
    RdmaEndPointTestPeer::markNotifyConnected(endpoint);
    ASSERT_TRUE(endpoint->sendNotification("n", "m"));
    EXPECT_EQ(registrations, 2);
    ASSERT_TRUE(endpoint->sendNotification("n", "m"));
    EXPECT_EQ(registrations, 2);
    EXPECT_EQ(endpoint->deconstruct(), 0);
    EXPECT_EQ(deregistrations, 2);
}

TEST_F(RdmaNotifySendSlotTest, AFailedSendBufferRegistrationIsRetried) {
    RdmaEndPointTestPeer::markNotifyConnected(endpoint_);
    fail_registration = true;
    EXPECT_FALSE(endpoint_->sendNotification("n", "m"));
    EXPECT_TRUE(posted.empty());
    EXPECT_TRUE(endpoint_->notifyConnected());
    fail_registration = false;
    EXPECT_TRUE(endpoint_->sendNotification("n", "m"));
    EXPECT_EQ(posted, std::vector<uint64_t>{0});
}

// The handler reads the slice well past acknowledge(), which is what
// publishes the terminal status the caller is waiting for. A batch freed in
// that window must not return the storage, and the reaper must not take it
// either: the completion is paid at the end of the handler, so both see the
// slice as still owed until it returns.
TEST_F(RdmaSliceOrphanTest, ASliceIsHeldWhileItsCompletionIsBeingHandled) {
    auto* slice = postSlice(/*lane=*/0, /*enqueue_ts=*/0);

    // Stall the handler where it resolves the slice: acknowledge() takes the
    // queue pair's lock, which this thread holds until the checks below are
    // done.
    auto& qp_lock = RdmaEndPointTestPeer::qpLock(endpoint_, 0);
    qp_lock.lock();
    const int tickets_before = TicketLockTestPeer::ticketsIssued(qp_lock);
    std::thread poller([&] { completeWith(slice, IBV_WC_SUCCESS); });
    // It is where we want it once it holds a ticket behind ours: queued on
    // the lock, past everything the handler does before acknowledge().
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (TicketLockTestPeer::ticketsIssued(qp_lock) == tickets_before) {
        if (std::chrono::steady_clock::now() > deadline) {
            qp_lock.unlock();
            poller.join();
            FAIL() << "the handler never queued on the queue pair lock";
        }
        std::this_thread::yield();
    }

    freeBatchHolding(slice);
    EXPECT_EQ(RdmaTransportTestPeer::orphanSliceCount(transport_), 1u);
    RdmaTransportTestPeer::reapOrphanSlices(transport_);
    EXPECT_EQ(RdmaTransportTestPeer::orphanSliceCount(transport_), 1u);

    qp_lock.unlock();
    poller.join();
    RdmaTransportTestPeer::reapOrphanSlices(transport_);
    EXPECT_EQ(RdmaTransportTestPeer::orphanSliceCount(transport_), 0u);
}

// What the counter is for, end to end. A freed slice goes to the back of the
// thread's ring in the slab, so a ring's worth of allocations is all it takes
// for the address to come back -- a handful of transfers, not a rare event.
// Handed out, it would be the work-request id of a live post naming somebody
// else's slice, and the stale completion would resolve that one instead.
TEST_F(RdmaSliceOrphanTest, AHeldSliceIsNeverHandedToTheNextTransfer) {
    auto* held = postSlice(/*lane=*/0, /*enqueue_ts=*/0);
    freeBatchHolding(held);
    ASSERT_EQ(RdmaTransportTestPeer::orphanSliceCount(transport_), 1u);

    // Drain the ring: without the hold, the address is in here.
    std::vector<RdmaSlice*> reused;
    for (size_t i = 0; i < SlabBase::kMaxFreeListSizeInThread; ++i)
        reused.push_back(RdmaSliceStorage::Get().allocate());
    EXPECT_EQ(std::count(reused.begin(), reused.end(), held), 0)
        << "a slice still owed a completion was handed to a new transfer";
    for (auto* slice : reused) RdmaSliceStorage::Get().deallocate(slice);

    // The completion really is still live: it lands on the held slice and
    // resolves it, which is what it would have done to whoever had the
    // storage instead -- COMPLETED, with the length of a transfer that never
    // ran added to that task's byte count.
    completeWith(held, IBV_WC_SUCCESS);
    EXPECT_EQ(held->word, COMPLETED);
    RdmaTransportTestPeer::reapOrphanSlices(transport_);
    EXPECT_EQ(RdmaTransportTestPeer::orphanSliceCount(transport_), 0u);
}

// A batch free reaps opportunistically so a straggler is not held for a whole
// monitor tick. Those reaps must not age an orphan: counting them would report
// a lingering one after a handful of transfers instead of after about a
// minute, which is the only reading that says a queue pair is stuck.
TEST_F(RdmaSliceOrphanTest, AnOpportunisticReapDoesNotAgeAnOrphan) {
    RdmaTransportTestPeer::setOrphanWarnAfterPasses(transport_, 1);
    auto* held = postSlice(/*lane=*/0, /*enqueue_ts=*/0);
    freeBatchHolding(held);
    ASSERT_EQ(RdmaTransportTestPeer::orphanSliceCount(transport_), 1u);

    // Every one of these runs the reap inside freeSubBatch().
    for (int pass = 0; pass < 3; ++pass) freeBatchHolding(makeSlice());
    EXPECT_EQ(RdmaTransportTestPeer::orphanWarnings(transport_), 0u);
    EXPECT_EQ(RdmaTransportTestPeer::orphanSliceCount(transport_), 1u);

    // The monitor's tick is the one that ages it.
    RdmaTransportTestPeer::reapOrphanSlices(transport_);
    EXPECT_EQ(RdmaTransportTestPeer::orphanWarnings(transport_), 1u);
}

// The reaper empties the list before scanning it, so an unsettled slice has
// to be put back -- and put back once, not dropped and not duplicated.
TEST_F(RdmaSliceOrphanTest, AnUnsettledOrphanSurvivesRepeatedReaps) {
    auto* kept = postSlice(/*lane=*/0, /*enqueue_ts=*/0);
    auto* settled = postSlice(/*lane=*/1, /*enqueue_ts=*/0);
    freeBatchHolding(kept);
    freeBatchHolding(settled);
    ASSERT_EQ(RdmaTransportTestPeer::orphanSliceCount(transport_), 2u);

    // One of them gets its completion; the other is scanned three times and
    // stays exactly once in the list.
    completeWith(settled, IBV_WC_SUCCESS);
    for (int pass = 0; pass < 3; ++pass) {
        RdmaTransportTestPeer::reapOrphanSlices(transport_);
        ASSERT_EQ(RdmaTransportTestPeer::orphanSliceCount(transport_), 1u)
            << "pass " << pass;
    }
    completeWith(kept, IBV_WC_SUCCESS);
    RdmaTransportTestPeer::reapOrphanSlices(transport_);
    EXPECT_EQ(RdmaTransportTestPeer::orphanSliceCount(transport_), 0u);
}

TEST(RdmaContextPortSpeedTest, RefreshOnInertContextIsRejected) {
    RdmaTransport transport;
    RdmaContext context(transport);
    ASSERT_EQ(context.status(), RdmaContext::DEVICE_UNINIT);
    EXPECT_EQ(context.refreshPortAttributes(), -1);
    EXPECT_DOUBLE_EQ(context.linkSpeedGbps(), 0.0);
}

// The 1 Hz recovery poll only reactivates contexts that are actually paused.
// An inert slot never opened a device, so there is no port to consult and
// nothing to hand back to the selector.
TEST_F(RdmaContextEventTest, RecoveryPollLeavesInertContextsAlone) {
    fire(IBV_EVENT_PORT_ERR, ourPort());
    ASSERT_FALSE(selector_->isDeviceAvailable(kDev));
    ASSERT_EQ(context().status(), RdmaContext::DEVICE_UNINIT);

    RdmaTransportTestPeer::resumePausedContexts(*workers_);

    EXPECT_FALSE(selector_->isDeviceAvailable(kDev));
}

TEST(RdmaContextPauseTest, TransitionAndAlreadyPausedAreSuccessful) {
    RdmaTransport transport;
    RdmaContext context(transport);
    ibv_gid gid{};
    gid.raw[15] = 1;
    RdmaContextTestPeer::seedAddress(context, "fake-rnic", /*lid=*/1,
                                     /*gid_index=*/0, gid,
                                     RdmaContext::DEVICE_ENABLED);

    EXPECT_EQ(context.pause(), 0);
    EXPECT_EQ(context.status(), RdmaContext::DEVICE_PAUSED);
    EXPECT_EQ(context.pause(), 0);  // idempotent
    EXPECT_EQ(context.status(), RdmaContext::DEVICE_PAUSED);
}

TEST(RdmaContextPauseTest, RejectsUninitializedAndDisabledStates) {
    RdmaTransport transport;
    RdmaContext context(transport);
    EXPECT_EQ(context.pause(), -1);
    EXPECT_EQ(context.status(), RdmaContext::DEVICE_UNINIT);

    ibv_gid gid{};
    gid.raw[15] = 1;
    RdmaContextTestPeer::seedAddress(context, "fake-rnic", /*lid=*/1,
                                     /*gid_index=*/0, gid,
                                     RdmaContext::DEVICE_DISABLED);
    EXPECT_EQ(context.pause(), -1);
    EXPECT_EQ(context.status(), RdmaContext::DEVICE_DISABLED);
}

TEST(RdmaContextPortStateTest, QueryOnInertContextIsRejected) {
    RdmaTransport transport;
    RdmaContext context(transport);
    ASSERT_EQ(context.status(), RdmaContext::DEVICE_UNINIT);

    ibv_port_state state = IBV_PORT_DOWN;
    EXPECT_EQ(context.queryPortState(&state), -1);
    EXPECT_EQ(state, IBV_PORT_DOWN) << "a failed query must not invent a state";
    EXPECT_EQ(context.queryPortState(nullptr), -1);
}

// A context paused by IBV_EVENT_PORT_ERR whose IBV_EVENT_PORT_ACTIVE never
// arrives (the async fd is edge-triggered, so a queued event can be stranded)
// used to stay DEVICE_PAUSED for the rest of the process' life, failing every
// transfer routed to that NIC. The monitor thread's poll must notice that the
// hardware reports the port as up and reactivate the context.
TEST(RdmaPausedContextRecoveryTest, PollActivatesPausedContextWithLivePort) {
    if (!hasRdmaDevice()) GTEST_SKIP() << "no RDMA device detected";

    int count = 0;
    ibv_device** devices = ibv_get_device_list(&count);
    ASSERT_NE(devices, nullptr);
    ASSERT_GT(count, 0);
    const std::string device_name = ibv_get_device_name(devices[0]);
    ibv_free_device_list(devices);

    auto topology = std::make_shared<Topology>();
    const std::string spec = R"({"nics":[{"name":")" + device_name +
                             R"(","type":0,"numa_node":0}]})";
    ASSERT_TRUE(topology->parse(spec).ok());

    RdmaTransport transport;
    RdmaTransportTestPeer::bindTopology(transport, topology);
    RdmaTransportTestPeer::initializeContexts(transport);
    const auto& contexts = RdmaTransportTestPeer::contextSet(transport);
    ASSERT_EQ(contexts.size(), 1u);
    RdmaContext& context = *contexts[0];
    if (context.status() != RdmaContext::DEVICE_ENABLED)
        GTEST_SKIP() << device_name << " has no usable active port";
    auto metadata = std::make_shared<ControlService>("p2p", "", nullptr);
    RdmaTransportTestPeer::bindMetadata(transport, metadata);
    ASSERT_TRUE(transport.setupLocalSegment().ok());

    auto workers = RdmaTransportTestPeer::makeWorkers(transport);
    auto* selector = workers->getDeviceSelector();
    ASSERT_NE(selector, nullptr);

    // Exactly the state IBV_EVENT_PORT_ERR leaves behind, minus the event
    // that would have undone it.
    context.pause();
    ASSERT_EQ(context.status(), RdmaContext::DEVICE_PAUSED);
    ASSERT_TRUE(selector->setDeviceAvailable(0, false).ok());

    RdmaTransportTestPeer::resumePausedContexts(*workers);

    EXPECT_EQ(context.status(), RdmaContext::DEVICE_ENABLED);
    EXPECT_TRUE(selector->isDeviceAvailable(0));
}

TEST(RdmaTransportIntegrationTest, WriteThenReadAcrossProcesses) {
    if (!hasRdmaDevice()) GTEST_SKIP() << "no RDMA device detected";

    constexpr size_t kDataLength = 4 * 1024 * 1024;
    constexpr size_t kCancelTaskCount = 16;
    constexpr size_t kCancelStride = 8 * 1024 * 1024;
    constexpr size_t kBufferLength = kCancelTaskCount * kCancelStride;
    int ready_pipe[2];
    int stop_pipe[2];
    ASSERT_EQ(pipe(ready_pipe), 0);
    ASSERT_EQ(pipe(stop_pipe), 0);

    pid_t child = fork();
    ASSERT_GE(child, 0);
    if (child == 0) {
        close(ready_pipe[0]);
        close(stop_pipe[1]);

        TransferEngine server(makeRdmaConfig());
        if (!server.available()) _exit(2);
        std::vector<uint8_t> buffer(kBufferLength);
        if (!server.registerLocalMemory(buffer.data(), buffer.size()).ok())
            _exit(3);

        const std::string segment = server.getSegmentName();
        uint32_t length = static_cast<uint32_t>(segment.size());
        if (write(ready_pipe[1], &length, sizeof(length)) != sizeof(length))
            _exit(4);
        if (write(ready_pipe[1], segment.data(), length) !=
            static_cast<ssize_t>(length))
            _exit(5);

        char stop = 0;
        const ssize_t stop_result = read(stop_pipe[0], &stop, 1);
        (void)stop_result;
        (void)server.unregisterLocalMemory(buffer.data(), buffer.size());
        _exit(0);
    }

    close(ready_pipe[1]);
    close(stop_pipe[0]);
    ChildProcessGuard child_guard(child, stop_pipe[1]);

    uint32_t segment_length = 0;
    ssize_t received =
        read(ready_pipe[0], &segment_length, sizeof(segment_length));
    if (received != static_cast<ssize_t>(sizeof(segment_length))) {
        const int status = child_guard.reap();
        GTEST_SKIP() << "RDMA server initialization failed, child status "
                     << status;
    }
    std::string server_segment(segment_length, '\0');
    ASSERT_EQ(read(ready_pipe[0], server_segment.data(), segment_length),
              static_cast<ssize_t>(segment_length));

    TransferEngine client(makeRdmaConfig());
    ASSERT_TRUE(client.available());
    std::vector<uint8_t> buffer(kBufferLength);
    for (size_t i = 0; i < kDataLength; ++i) {
        buffer[i] = static_cast<uint8_t>((i * 31) & 0xff);
    }
    ASSERT_TRUE(client.registerLocalMemory(buffer.data(), buffer.size()).ok());

    SegmentID segment = 0;
    Status result;
    for (int i = 0; i < 100; ++i) {
        result = client.openSegment(segment, server_segment);
        if (result.ok()) break;
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    ASSERT_TRUE(result.ok()) << result.ToString();

    SegmentInfo info;
    ASSERT_TRUE(client.getSegmentInfo(segment, info).ok());
    ASSERT_FALSE(info.buffers.empty());

    Request request{};
    request.opcode = Request::WRITE;
    request.source = buffer.data();
    request.target_id = segment;
    request.target_offset = info.buffers[0].base;
    request.length = kDataLength;
    request.transport_hint = RDMA;

    BatchID batch = client.allocateBatch(1);
    ASSERT_TRUE(client.submitTransfer(batch, {request}).ok());
    ASSERT_TRUE(waitBatchDone(client, batch));
    ASSERT_TRUE(client.freeBatch(batch).ok());

    request.opcode = Request::READ;
    request.source = buffer.data() + kDataLength;
    batch = client.allocateBatch(1);
    ASSERT_TRUE(client.submitTransfer(batch, {request}).ok());
    ASSERT_TRUE(waitBatchDone(client, batch));
    ASSERT_TRUE(client.freeBatch(batch).ok());
    EXPECT_EQ(
        std::memcmp(buffer.data(), buffer.data() + kDataLength, kDataLength),
        0);

    // Keep one QP/worker and one outstanding WR so the tail task remains in
    // the worker's unposted set long enough to exercise real cancellation.
    std::vector<Request> cancel_requests;
    cancel_requests.reserve(kCancelTaskCount);
    for (size_t i = 0; i < kCancelTaskCount; ++i) {
        Request cancel_request{};
        cancel_request.opcode = Request::WRITE;
        cancel_request.source = buffer.data() + i * kCancelStride;
        cancel_request.target_id = segment;
        cancel_request.target_offset = info.buffers[0].base + i * kCancelStride;
        cancel_request.length = kDataLength;
        cancel_request.transport_hint = RDMA;
        cancel_requests.push_back(cancel_request);
    }

    batch = client.allocateBatch(kCancelTaskCount);
    ASSERT_TRUE(client.submitTransfer(batch, cancel_requests).ok());
    const size_t cancel_task_id = kCancelTaskCount - 1;
    ASSERT_TRUE(client.cancelTransfer(batch, cancel_task_id).ok());
    ASSERT_TRUE(client.cancelTransfer(batch, cancel_task_id).ok());

    std::vector<TransferStatus> statuses;
    for (int poll = 0; poll < 10000; ++poll) {
        ASSERT_TRUE(client.getTransferStatus(batch, statuses).ok());
        if (std::all_of(statuses.begin(), statuses.end(),
                        [](const TransferStatus& task_status) {
                            return task_status.s != TransferStatusEnum::PENDING;
                        }))
            break;
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_EQ(statuses.size(), kCancelTaskCount);
    for (size_t i = 0; i < cancel_task_id; ++i) {
        EXPECT_EQ(statuses[i].s, TransferStatusEnum::COMPLETED);
    }
    EXPECT_EQ(statuses[cancel_task_id].s, TransferStatusEnum::CANCELED);
    EXPECT_LE(statuses[cancel_task_id].transferred_bytes, kDataLength);
    ASSERT_TRUE(client.freeBatch(batch).ok());

    EXPECT_TRUE(client.closeSegment(segment).ok());
    EXPECT_TRUE(
        client.unregisterLocalMemory(buffer.data(), buffer.size()).ok());

    const int status = child_guard.finish();
    ASSERT_TRUE(WIFEXITED(status));
    EXPECT_EQ(WEXITSTATUS(status), 0);
}

TEST(RdmaQuiesceTest, TransportQuiesceWithoutInstallIsOk) {
    RdmaTransport transport;
    EXPECT_TRUE(transport.quiesce().ok());
    EXPECT_TRUE(transport.quiesce().ok());
}

TEST(RdmaQuiesceTest, TransportQuiesceSyncsTopologyDevicesViaPlatform) {
    auto topology = std::make_shared<Topology>();
    Topology::MemEntry memory;
    memory.name = "cuda:0";
    memory.type = Topology::MEM_CUDA;
    memory.numa_node = 0;
    topology->mem_list_.push_back(std::move(memory));

    RdmaTransport transport;
    RdmaTransportTestPeer::bindTopology(transport, topology);
    EXPECT_TRUE(transport.quiesce().ok());
    EXPECT_TRUE(Platform::getLoader().synchronizeDevices(topology.get()).ok());
}

#ifdef USE_CUDA
TEST(RdmaQuiesceTest, SynchronizeDevicesDoesNotCreateIdlePrimaryContexts) {
    int device_count = 0;
    if (cudaGetDeviceCount(&device_count) != cudaSuccess || device_count < 2) {
        GTEST_SKIP() << "need at least 2 CUDA devices";
    }
    ASSERT_EQ(MOONCAKE_CUDA_SYMBOL(cuInit)(0), CUDA_SUCCESS);

    auto primary_active = [](int device) {
        CUdevice cu_dev = 0;
        if (MOONCAKE_CUDA_SYMBOL(cuDeviceGet)(&cu_dev, device) != CUDA_SUCCESS)
            return false;
        unsigned int flags = 0;
        int active = 0;
        return MOONCAKE_CUDA_SYMBOL(cuDevicePrimaryCtxGetState)(
                   cu_dev, &flags, &active) == CUDA_SUCCESS &&
               active != 0;
    };

    int idle = -1;
    for (int i = 1; i < device_count; ++i) {
        if (!primary_active(i)) {
            idle = i;
            break;
        }
    }
    if (idle < 0) {
        GTEST_SKIP() << "need an idle GPU besides cuda:0";
    }

    // Only cuda:0 is in use. Topology still lists every visible GPU.
    ASSERT_EQ(cudaSetDevice(0), cudaSuccess);
    ASSERT_TRUE(primary_active(0));

    auto topology = std::make_shared<Topology>();
    for (int i = 0; i < device_count; ++i) {
        Topology::MemEntry memory;
        memory.name = "cuda:" + std::to_string(i);
        memory.type = Topology::MEM_CUDA;
        memory.numa_node = 0;
        topology->mem_list_.push_back(std::move(memory));
    }

    RdmaTransport transport;
    RdmaTransportTestPeer::bindTopology(transport, topology);
    EXPECT_TRUE(transport.quiesce().ok());
    EXPECT_TRUE(Platform::getLoader().synchronizeDevices(topology.get()).ok());
    EXPECT_TRUE(primary_active(0));
    EXPECT_FALSE(primary_active(idle));
}
#endif

TEST(RdmaQuiesceTest, WorkersQuiesceWithoutStartRejectsSubmit) {
    auto topology = std::make_shared<Topology>();
    RdmaTransport transport;
    RdmaTransportTestPeer::bindTopology(transport, topology);
    auto workers = RdmaTransportTestPeer::makeWorkers(transport);

    EXPECT_TRUE(workers->quiesce().ok());
    EXPECT_TRUE(workers->quiesce().ok());

    RdmaSliceList slice_list;
    EXPECT_TRUE(workers->submit(slice_list).IsInternalError());
}

TEST(RdmaQuiesceTest, IdleWorkersDrainAndRejectSubmit) {
    auto topology = std::make_shared<Topology>();
    RdmaTransport transport;
    RdmaTransportTestPeer::bindTopology(transport, topology);
    RdmaTransportTestPeer::setNumWorkers(transport, 1);
    auto workers = RdmaTransportTestPeer::makeWorkers(transport);
    ASSERT_TRUE(workers->start().ok());

    EXPECT_TRUE(workers->quiesce().ok());
    RdmaSliceList slice_list;
    EXPECT_TRUE(workers->submit(slice_list).IsInternalError());
    EXPECT_TRUE(workers->quiesce().ok());
    ASSERT_TRUE(workers->stop().ok());
}

TEST(RdmaQuiesceTest, DrainTimeoutLeavesInflight) {
    auto topology = std::make_shared<Topology>();
    RdmaTransport transport;
    RdmaTransportTestPeer::bindTopology(transport, topology);
    RdmaTransportTestPeer::setNumWorkers(transport, 1);
    auto workers = RdmaTransportTestPeer::makeWorkers(transport);
    ASSERT_TRUE(workers->start().ok());
    RdmaTransportTestPeer::addInflight(*workers, 0, 1);

    const auto started = std::chrono::steady_clock::now();
    EXPECT_TRUE(workers->quiesce(50'000'000ull).IsInternalError());
    EXPECT_LT(std::chrono::steady_clock::now() - started,
              std::chrono::milliseconds(500));

    ASSERT_TRUE(workers->stop().ok());
}

// LocalBufferManager registers one buffer on every enabled NIC. These tests
// drive it with two contexts whose verbs are faked per protection domain, so
// one NIC can refuse a registration while the other accepts it.
struct FakeMrVerbs {
    static constexpr int kNics = 2;
    ibv_context native{};
    ibv_pd pd[kNics]{};
    // One MR object per (NIC, buffer slot): the fake has to hand out
    // distinct pointers so unregisterMemReg() can account for each.
    static constexpr int kSlots = 4;
    ibv_mr mr[kNics][kSlots]{};
    std::atomic<int> next_slot[kNics]{};
    std::atomic<int> reg_calls[kNics]{};
    std::atomic<int> dmabuf_reg_calls[kNics]{};
    std::atomic<int> dereg_calls[kNics]{};
    int dmabuf_fd[kNics][kSlots]{};
    // Registrations the fake refuses: NIC index, and either any address
    // (nullptr) or one specific buffer.
    std::atomic<int> fail_nic{-1};
    std::atomic<bool> fail_plain_reg_mr{false};
    void* fail_addr = nullptr;

    int nicOf(ibv_pd* p) const { return p == &pd[0] ? 0 : 1; }
    int nicOf(ibv_mr* m) const {
        return (m >= &mr[0][0] && m <= &mr[0][kSlots - 1]) ? 0 : 1;
    }
};

FakeMrVerbs fake_mr;

ibv_mr* allocFakeMr(ibv_pd* pd, void* addr, size_t length) {
    int nic = fake_mr.nicOf(pd);
    if (fake_mr.fail_nic.load() == nic &&
        (fake_mr.fail_addr == nullptr || fake_mr.fail_addr == addr)) {
        errno = ENOMEM;
        return nullptr;
    }
    int slot = fake_mr.next_slot[nic]++;
    if (slot >= FakeMrVerbs::kSlots) return nullptr;
    auto* mr = &fake_mr.mr[nic][slot];
    mr->addr = addr;
    mr->length = length;
    mr->lkey = 0x100 * (nic + 1) + slot;
    mr->rkey = 0x1000 * (nic + 1) + slot;
    return mr;
}

ibv_mr* fakeRegMr(ibv_pd* pd, void* addr, size_t length, int) {
    int nic = fake_mr.nicOf(pd);
    fake_mr.reg_calls[nic]++;
    if (fake_mr.fail_plain_reg_mr.load()) {
        errno = EFAULT;
        return nullptr;
    }
    return allocFakeMr(pd, addr, length);
}

ibv_mr* fakeRegDmabufMr(ibv_pd* pd, uint64_t offset, size_t length,
                        uint64_t iova, int fd, int access) {
    (void)access;
    // Check during every import, including a failing NIC and the second NIC
    // in the sequential batch path: a borrowed fd must remain open for both.
    EXPECT_NE(fcntl(fd, F_GETFD), -1);
    EXPECT_EQ(offset, 17u);
    const int nic = fake_mr.nicOf(pd);
    fake_mr.reg_calls[nic]++;
    fake_mr.dmabuf_reg_calls[nic]++;
    auto* mr = allocFakeMr(pd, reinterpret_cast<void*>(iova), length);
    if (mr) {
        const auto slot = mr - &fake_mr.mr[nic][0];
        fake_mr.dmabuf_fd[nic][slot] = fd;
        mr->addr = reinterpret_cast<void*>(offset);
    }
    return mr;
}

int fakeDeregMr(ibv_mr* mr) {
    fake_mr.dereg_calls[fake_mr.nicOf(mr)]++;
    return 0;
}

class RdmaBufferRegistrationTest : public ::testing::Test {
   protected:
    void SetUp() override {
        fake_mr.~FakeMrVerbs();
        new (&fake_mr) FakeMrVerbs();

        topology_ = std::make_shared<Topology>();
        ASSERT_TRUE(topology_
                        ->parse(R"({"nics":[
                        {"name":"mc-fake-rnic-0","type":0,"numa_node":0},
                        {"name":"mc-fake-rnic-1","type":0,"numa_node":0}]})")
                        .ok());
        manager_.setTopology(topology_);
        params_ = std::make_shared<RdmaParams>();
        for (int i = 0; i < FakeMrVerbs::kNics; ++i) {
            contexts_[i] = std::make_unique<RdmaContext>(transport_);
            auto& verbs = RdmaContextTestPeer::verbs(*contexts_[i]);
            verbs.ibv_reg_mr_default = fakeRegMr;
            verbs.ibv_dereg_mr = fakeDeregMr;
            RdmaContextTestPeer::bindDevice(*contexts_[i], &fake_mr.native,
                                            params_);
            RdmaContextTestPeer::bindResources(*contexts_[i], &fake_mr.pd[i],
                                               {}, nullptr);
            ibv_gid gid{};
            gid.raw[15] = static_cast<uint8_t>(0x20 + i);
            RdmaContextTestPeer::seedAddress(
                *contexts_[i], "mc-fake-rnic-" + std::to_string(i),
                /*lid=*/10 + i, /*gid_index=*/3, gid,
                RdmaContext::DEVICE_ENABLED);
            ASSERT_TRUE(manager_.addDevice(contexts_[i].get()).ok());
        }
    }

    void TearDown() override {
        // The manager's destructor would otherwise deregister through
        // contexts that are already gone.
        ASSERT_TRUE(manager_.clear().ok());
        for (auto& context : contexts_) {
            if (!context) continue;
            ASSERT_EQ(RdmaContextTestPeer::unbindResources(*context), 0);
            RdmaContextTestPeer::unbindDevice(*context);
        }
    }

    BufferDesc describe(void* addr, size_t length) {
        BufferDesc desc;
        desc.addr = reinterpret_cast<uint64_t>(addr);
        desc.length = length;
        return desc;
    }

    RdmaTransport transport_;
    std::shared_ptr<Topology> topology_;
    std::shared_ptr<RdmaParams> params_;
    std::unique_ptr<RdmaContext> contexts_[FakeMrVerbs::kNics];
    LocalBufferManager manager_;
    MemoryOptions options_;
    alignas(4096) char buffer_a_[4096];
    alignas(4096) char buffer_b_[4096];
};

TEST_F(RdmaBufferRegistrationTest, EveryNicRegistersAndKeysAreNicIndexed) {
    auto desc = describe(buffer_a_, sizeof(buffer_a_));
    ASSERT_TRUE(manager_.addBuffer(desc, options_).ok());

    ASSERT_EQ(desc.lkey.size(), 2u);
    ASSERT_EQ(desc.rkey.size(), 2u);
    EXPECT_EQ(desc.lkey[0], 0x100u);
    EXPECT_EQ(desc.rkey[0], 0x1000u);
    EXPECT_EQ(desc.lkey[1], 0x200u);
    EXPECT_EQ(desc.rkey[1], 0x2000u);
    EXPECT_EQ(RdmaContextTestPeer::mrCount(*contexts_[0]), 1u);
    EXPECT_EQ(RdmaContextTestPeer::mrCount(*contexts_[1]), 1u);
    EXPECT_EQ(fake_mr.dereg_calls[0].load(), 0);
    EXPECT_EQ(fake_mr.dereg_calls[1].load(), 0);

    ASSERT_TRUE(manager_.removeBuffer(desc).ok());
    EXPECT_TRUE(desc.lkey.empty());
    EXPECT_TRUE(desc.rkey.empty());
    EXPECT_EQ(fake_mr.dereg_calls[0].load(), 1);
    EXPECT_EQ(fake_mr.dereg_calls[1].load(), 1);
    EXPECT_EQ(RdmaContextTestPeer::mrCount(*contexts_[0]), 0u);
    EXPECT_EQ(RdmaContextTestPeer::mrCount(*contexts_[1]), 0u);
}

// Single-buffer registration runs NICs in parallel; a batch registers each
// buffer's NICs sequentially. Exercise both with owned and borrowed exports,
// including rollback when the second NIC refuses an import.
class RdmaSharedDmabufTest
    : public RdmaBufferRegistrationTest,
      public ::testing::WithParamInterface<std::tuple<bool, bool, bool>> {
   protected:
    void TearDown() override {
        RdmaBufferRegistrationTest::TearDown();
        for (const auto& entry : exports_) {
            if (fcntl(entry.second, F_GETFD) != -1) close(entry.second);
        }
    }

    std::mutex exports_mutex_;
    std::vector<std::pair<void*, int>> exports_;
};

TEST_P(RdmaSharedDmabufTest,
       ExportsOncePerBufferAndSharesUntilAllImportsFinish) {
    const auto [batch, owned, fail] = GetParam();
    for (auto& context : contexts_) {
        RdmaContextTestPeer::verbs(*context).ibv_reg_dmabuf_mr =
            fakeRegDmabufMr;
        context->setDmabufExporter([&](void* addr, size_t, DmabufExport& out) {
            out.fd = open("/dev/null", O_RDONLY);
            EXPECT_GE(out.fd, 0);
            out.offset = 17;
            out.close_fd = owned;
            std::lock_guard<std::mutex> lock(exports_mutex_);
            exports_.emplace_back(addr, out.fd);
            return Status::OK();
        });
    }
    if (fail) {
        fake_mr.fail_nic = 1;
        fake_mr.fail_addr = buffer_a_;
    }
    std::vector<BufferDesc> descs{describe(buffer_a_, sizeof(buffer_a_))};
    if (batch) descs.push_back(describe(buffer_b_, sizeof(buffer_b_)));
    auto status = batch ? manager_.addBuffer(descs, options_)
                        : manager_.addBuffer(descs.front(), options_);
    EXPECT_EQ(status.ok(), !fail) << status;
    ASSERT_EQ(exports_.size(), descs.size());
    for (const auto& entry : exports_) {
        EXPECT_EQ(fcntl(entry.second, F_GETFD) != -1, !owned);
        for (int nic = 0; nic < FakeMrVerbs::kNics; ++nic) {
            bool found = false;
            for (int slot = 0; slot < fake_mr.next_slot[nic].load(); ++slot) {
                if (fake_mr.dmabuf_fd[nic][slot] == entry.second) found = true;
            }
            if (fail && nic == 1 && entry.first == buffer_a_) continue;
            EXPECT_TRUE(found);
        }
    }
    for (int nic = 0; nic < FakeMrVerbs::kNics; ++nic) {
        EXPECT_EQ(fake_mr.reg_calls[nic].load(), descs.size());
        EXPECT_EQ(RdmaContextTestPeer::mrCount(*contexts_[nic]),
                  fail ? 0u : descs.size());
        if (fail)
            EXPECT_EQ(fake_mr.dereg_calls[nic].load(),
                      descs.size() - (nic == 1 ? 1 : 0));
    }
}

INSTANTIATE_TEST_SUITE_P(ParallelAndSequential, RdmaSharedDmabufTest,
                         ::testing::Combine(::testing::Bool(),
                                            ::testing::Bool(),
                                            ::testing::Bool()));

TEST_F(RdmaBufferRegistrationTest, ExportFailureDoesNotRegisterAnyNic) {
    int export_calls = 0;
    for (auto& context : contexts_) {
        RdmaContextTestPeer::verbs(*context).ibv_reg_dmabuf_mr =
            fakeRegDmabufMr;
        context->setDmabufExporter([&](void*, size_t, DmabufExport&) {
            ++export_calls;
            return Status::InternalError("dma-buf export failed");
        });
    }
    auto desc = describe(buffer_a_, sizeof(buffer_a_));
    EXPECT_FALSE(manager_.addBuffer(desc, options_).ok());
    EXPECT_EQ(export_calls, 1);
    EXPECT_EQ(fake_mr.reg_calls[0].load(), 0);
    EXPECT_EQ(fake_mr.reg_calls[1].load(), 0);
    EXPECT_TRUE(desc.rkey.empty());
}

#ifdef USE_CUDA
TEST_F(RdmaBufferRegistrationTest,
       CudaPeermemFailureFallsBackToOneSharedDmabufAcrossNics) {
    int count = 0;
    if (cudaGetDeviceCount(&count) != cudaSuccess || count == 0) GTEST_SKIP();
    void* dev_ptr = nullptr;
    ASSERT_EQ(cudaSuccess, cudaMalloc(&dev_ptr, 4096));

    ScopedEnvVar peermem_env("WITH_NVIDIA_PEERMEM", "1");

    int exported_fd = open("/dev/null", O_RDONLY);
    ASSERT_GE(exported_fd, 0);
    std::atomic<int> export_calls{0};
    for (auto& context : contexts_) {
        RdmaContextTestPeer::verbs(*context).ibv_reg_dmabuf_mr =
            fakeRegDmabufMr;
        context->setDmabufExporter([&](void*, size_t, DmabufExport& out) {
            ++export_calls;
            out.fd = exported_fd;
            out.offset = 17;
            out.close_fd = true;
            return Status::OK();
        });
    }

    fake_mr.fail_plain_reg_mr = true;
    auto desc = describe(dev_ptr, 4096);
    auto status = manager_.addBuffer(desc, options_);

    ASSERT_TRUE(status.ok()) << status.ToString();
    EXPECT_EQ(export_calls.load(), 1);
    EXPECT_EQ(fake_mr.dmabuf_reg_calls[0].load(), 1);
    EXPECT_EQ(fake_mr.dmabuf_reg_calls[1].load(), 1);
    EXPECT_EQ(fake_mr.reg_calls[0].load(), 2);
    EXPECT_EQ(fake_mr.reg_calls[1].load(), 2);
    EXPECT_EQ(fcntl(exported_fd, F_GETFD), -1);
    EXPECT_EQ(RdmaContextTestPeer::mrCount(*contexts_[0]), 1u);
    EXPECT_EQ(RdmaContextTestPeer::mrCount(*contexts_[1]), 1u);
    ASSERT_EQ(desc.rkey.size(), 2u);
    EXPECT_NE(desc.rkey[0], 0u);
    EXPECT_NE(desc.rkey[1], 0u);

    ASSERT_TRUE(manager_.removeBuffer(desc).ok());
    EXPECT_EQ(cudaSuccess, cudaFree(dev_ptr));
}
#endif

TEST_F(RdmaBufferRegistrationTest,
       ANicThatRefusesReleasesTheRegistrationsThatSucceeded) {
    fake_mr.fail_nic = 1;
    auto desc = describe(buffer_a_, sizeof(buffer_a_));

    auto status = manager_.addBuffer(desc, options_);
    ASSERT_FALSE(status.ok());
    EXPECT_NE(std::string(status.message()).find("mc-fake-rnic-1"),
              std::string::npos)
        << status.ToString();

    // NIC 0 registered and must have been deregistered again; NIC 1 never
    // produced an MR, so there is nothing to release there.
    EXPECT_EQ(fake_mr.reg_calls[0].load(), 1);
    EXPECT_EQ(fake_mr.dereg_calls[0].load(), 1);
    EXPECT_EQ(fake_mr.reg_calls[1].load(), 1);
    EXPECT_EQ(fake_mr.dereg_calls[1].load(), 0);
    EXPECT_EQ(RdmaContextTestPeer::mrCount(*contexts_[0]), 0u);
    EXPECT_EQ(RdmaContextTestPeer::mrCount(*contexts_[1]), 0u);
    // A failed registration leaves the descriptor as it found it, so the
    // caller can retry it.
    EXPECT_TRUE(desc.lkey.empty());
    EXPECT_TRUE(desc.rkey.empty());

    // The retry after the NIC recovers registers normally.
    fake_mr.fail_nic = -1;
    ASSERT_TRUE(manager_.addBuffer(desc, options_).ok());
    EXPECT_EQ(RdmaContextTestPeer::mrCount(*contexts_[0]), 1u);
    EXPECT_EQ(RdmaContextTestPeer::mrCount(*contexts_[1]), 1u);
    ASSERT_EQ(desc.rkey.size(), 2u);
    EXPECT_NE(desc.rkey[0], 0u);
    EXPECT_NE(desc.rkey[1], 0u);
}

TEST_F(RdmaBufferRegistrationTest, ABatchWithOneFailureRegistersNothing) {
    std::vector<BufferDesc> descs{describe(buffer_a_, sizeof(buffer_a_)),
                                  describe(buffer_b_, sizeof(buffer_b_))};
    // Only the second buffer is refused, and only by NIC 1.
    fake_mr.fail_nic = 1;
    fake_mr.fail_addr = buffer_b_;

    ASSERT_FALSE(manager_.addBuffer(descs, options_).ok());

    // Buffer A registered on both NICs and buffer B on NIC 0: three MRs were
    // created, and all three must be gone.
    EXPECT_EQ(fake_mr.reg_calls[0].load() + fake_mr.reg_calls[1].load(), 4);
    EXPECT_EQ(fake_mr.dereg_calls[0].load(), 2);
    EXPECT_EQ(fake_mr.dereg_calls[1].load(), 1);
    EXPECT_EQ(RdmaContextTestPeer::mrCount(*contexts_[0]), 0u);
    EXPECT_EQ(RdmaContextTestPeer::mrCount(*contexts_[1]), 0u);
    for (auto& desc : descs) {
        EXPECT_TRUE(desc.lkey.empty());
        EXPECT_TRUE(desc.rkey.empty());
    }

    // The manager tracks neither buffer: removing them again releases
    // nothing more.
    ASSERT_TRUE(manager_.removeBuffer(descs[0]).ok());
    ASSERT_TRUE(manager_.removeBuffer(descs[1]).ok());
    EXPECT_EQ(fake_mr.dereg_calls[0].load(), 2);
    EXPECT_EQ(fake_mr.dereg_calls[1].load(), 1);
}

TEST_F(RdmaBufferRegistrationTest,
       EveryNicRefusingNamesThemAllAndReleasesNothing) {
    fake_mr.fail_nic = 0;
    auto desc = describe(buffer_a_, sizeof(buffer_a_));
    // The fake refuses one NIC at a time; refuse the other through its
    // slot budget instead, so neither produces an MR.
    fake_mr.next_slot[1] = FakeMrVerbs::kSlots;

    auto status = manager_.addBuffer(desc, options_);
    ASSERT_FALSE(status.ok());
    const std::string message(status.message());
    EXPECT_NE(message.find("mc-fake-rnic-0"), std::string::npos) << message;
    EXPECT_NE(message.find("mc-fake-rnic-1"), std::string::npos) << message;

    EXPECT_EQ(fake_mr.dereg_calls[0].load(), 0);
    EXPECT_EQ(fake_mr.dereg_calls[1].load(), 0);
    EXPECT_TRUE(desc.lkey.empty());
    EXPECT_TRUE(desc.rkey.empty());
}

// The key vectors are NicID-indexed and the topology may name a NIC that has
// no context (not RC capable, failed to open). Such a slot is not a failed
// registration: it stays a zero key and the buffer registers on the rest.
TEST(RdmaBufferRegistrationGapTest, ANicWithoutAContextIsNotAFailure) {
    fake_mr.~FakeMrVerbs();
    new (&fake_mr) FakeMrVerbs();

    auto topology = std::make_shared<Topology>();
    ASSERT_TRUE(topology
                    ->parse(R"({"nics":[
                    {"name":"mc-fake-rnic-0","type":0,"numa_node":0},
                    {"name":"mc-fake-rnic-gap","type":0,"numa_node":0},
                    {"name":"mc-fake-rnic-1","type":0,"numa_node":0}]})")
                    .ok());
    RdmaTransport transport;
    LocalBufferManager manager;
    manager.setTopology(topology);
    auto params = std::make_shared<RdmaParams>();
    std::unique_ptr<RdmaContext> contexts[FakeMrVerbs::kNics];
    for (int i = 0; i < FakeMrVerbs::kNics; ++i) {
        contexts[i] = std::make_unique<RdmaContext>(transport);
        auto& verbs = RdmaContextTestPeer::verbs(*contexts[i]);
        verbs.ibv_reg_mr_default = fakeRegMr;
        verbs.ibv_dereg_mr = fakeDeregMr;
        RdmaContextTestPeer::bindDevice(*contexts[i], &fake_mr.native, params);
        RdmaContextTestPeer::bindResources(*contexts[i], &fake_mr.pd[i], {},
                                           nullptr);
        ibv_gid gid{};
        gid.raw[15] = static_cast<uint8_t>(0x30 + i);
        RdmaContextTestPeer::seedAddress(
            *contexts[i], "mc-fake-rnic-" + std::to_string(i), /*lid=*/20 + i,
            /*gid_index=*/3, gid, RdmaContext::DEVICE_ENABLED);
        ASSERT_TRUE(manager.addDevice(contexts[i].get()).ok());
    }

    alignas(4096) static char buffer[4096];
    BufferDesc desc;
    desc.addr = reinterpret_cast<uint64_t>(buffer);
    desc.length = sizeof(buffer);
    ASSERT_TRUE(manager.addBuffer(desc, MemoryOptions{}).ok());

    // Slot 1 is the gap: NicID-indexed, zero key, no registration attempted.
    ASSERT_EQ(desc.rkey.size(), 3u);
    EXPECT_EQ(desc.rkey[0], 0x1000u);
    EXPECT_EQ(desc.rkey[1], 0u);
    EXPECT_EQ(desc.rkey[2], 0x2000u);
    EXPECT_EQ(fake_mr.reg_calls[0].load() + fake_mr.reg_calls[1].load(), 2);

    ASSERT_TRUE(manager.clear().ok());
    EXPECT_EQ(fake_mr.dereg_calls[0].load(), 1);
    EXPECT_EQ(fake_mr.dereg_calls[1].load(), 1);
    for (auto& context : contexts) {
        ASSERT_EQ(RdmaContextTestPeer::unbindResources(*context), 0);
        RdmaContextTestPeer::unbindDevice(*context);
    }
}

TEST(TentSlabAllocatorTest, LargeBatchReuseAcrossGlobalFreeList) {
    struct TestObj {
        uint64_t magic = 0x123456789abcdef0ULL;
        uint64_t tag = 0;
    };
    auto& slab = Slab<TestObj>::Get();
    constexpr size_t kCount = SlabBase::kMaxFreeListSizeInThread + 2048;
    std::vector<TestObj*> objs;
    objs.reserve(kCount);
    std::unordered_set<TestObj*> unique;
    unique.reserve(kCount);
    for (size_t i = 0; i < kCount; ++i) {
        auto* p = slab.allocate();
        ASSERT_NE(p, nullptr);
        EXPECT_EQ(p->magic, 0x123456789abcdef0ULL);
        p->tag = i;
        objs.push_back(p);
        EXPECT_TRUE(unique.insert(p).second);
    }
    for (auto* p : objs) slab.deallocate(p);

    std::vector<TestObj*> reused;
    reused.reserve(kCount);
    unique.clear();
    for (size_t i = 0; i < kCount; ++i) {
        auto* p = slab.allocate();
        ASSERT_NE(p, nullptr);
        EXPECT_EQ(p->tag, 0u);
        reused.push_back(p);
        EXPECT_TRUE(unique.insert(p).second);
    }
    for (auto* p : reused) slab.deallocate(p);
}

TEST(TentInflightSliceSetTest, InsertEraseRehashAndBackwardShift) {
    RdmaTransportTestPeer::WorkerContext ctx;
    constexpr size_t kCount = 3000;
    std::vector<RdmaSlice*> ptrs;
    ptrs.reserve(kCount);
    for (size_t i = 0; i < kCount; ++i) {
        ptrs.push_back(reinterpret_cast<RdmaSlice*>((i + 1) * 64));
    }

    EXPECT_TRUE(ctx.inflight_slice_set.empty());
    for (auto* p : ptrs) ctx.inflight_slice_set.insert(p);
    ctx.inflight_slice_set.insert(ptrs[0]);
    EXPECT_EQ(ctx.inflight_slice_set.size(), kCount);
    for (auto* p : ptrs) EXPECT_EQ(ctx.inflight_slice_set.count(p), 1u);

    for (size_t i = 0; i < kCount; i += 2) {
        EXPECT_EQ(ctx.inflight_slice_set.erase(ptrs[i]), 1u);
        EXPECT_EQ(ctx.inflight_slice_set.erase(ptrs[i]), 0u);
    }
    EXPECT_EQ(ctx.inflight_slice_set.size(), kCount / 2);

    size_t iterated = 0;
    for (auto* p : ctx.inflight_slice_set) {
        EXPECT_EQ(ctx.inflight_slice_set.count(p), 1u);
        ++iterated;
    }
    EXPECT_EQ(iterated, kCount / 2);

    for (size_t i = 1; i < kCount; i += 2) {
        EXPECT_EQ(ctx.inflight_slice_set.count(ptrs[i]), 1u);
        EXPECT_EQ(ctx.inflight_slice_set.erase(ptrs[i]), 1u);
    }
    EXPECT_TRUE(ctx.inflight_slice_set.empty());
}

TEST(TentBoundedSliceQueueTest, FlatSetMembershipAndMultiQueueRetries) {
    RdmaSlice s0{}, s1{}, s2{};
    RdmaEndPointTestPeer::BoundedSliceQueue q0(4);
    RdmaEndPointTestPeer::BoundedSliceQueue q1(4);
    EXPECT_TRUE(q0.empty());
    EXPECT_FALSE(q0.contains(&s0));

    q0.push(&s0);
    q0.push(&s1);
    q0.push(&s2);
    // Simulate a slice retried onto a second QP while still tracked in q0.
    q1.push(&s1);
    EXPECT_TRUE(q0.contains(&s0));
    EXPECT_TRUE(q0.contains(&s1));
    EXPECT_TRUE(q0.contains(&s2));
    EXPECT_TRUE(q1.contains(&s1));

    EXPECT_EQ(q0.pop(), &s0);
    EXPECT_FALSE(q0.contains(&s0));
    EXPECT_EQ(q0.pop(), &s1);
    EXPECT_FALSE(q0.contains(&s1));
    // Popping from q0 must not disturb q1 membership.
    EXPECT_TRUE(q1.contains(&s1));
    EXPECT_EQ(q1.pop(), &s1);
    EXPECT_FALSE(q1.contains(&s1));
    EXPECT_EQ(q0.pop(), &s2);
    EXPECT_TRUE(q0.empty());
}

TEST(TentUpdateSliceStatusTest, SingleSliceCompletedFastPath) {
    auto* task = RdmaTaskStorage::Get().allocate();
    task->num_slices = 1;
    task->status_word = PENDING;
    task->transferred_bytes = 0;
    task->ref_count.store(2, std::memory_order_relaxed);

    auto* slice = RdmaSliceStorage::Get().allocate();
    slice->task = task;
    slice->length = 4096;
    slice->word = PENDING;

    EXPECT_TRUE(updateSliceStatus(slice, COMPLETED));
    EXPECT_EQ(slice->word, COMPLETED);
    EXPECT_EQ(task->status_word, COMPLETED);
    EXPECT_EQ(task->transferred_bytes, 4096u);
    EXPECT_EQ(task->success_slices.load(std::memory_order_acquire), 1);
    EXPECT_EQ(task->resolved_slices.load(std::memory_order_acquire), 1);
    EXPECT_EQ(task->ref_count.load(std::memory_order_acquire), 1);

    EXPECT_FALSE(updateSliceStatus(slice, COMPLETED));
    EXPECT_EQ(task->ref_count.load(std::memory_order_acquire), 1);
    EXPECT_EQ(task->transferred_bytes, 4096u);

    RdmaSliceStorage::Get().deallocate(slice);
    task->deref();
}

}  // namespace
}  // namespace tent
}  // namespace mooncake
