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

#ifndef MULTI_TRANSFER_ENGINE_IMPL_H_
#define MULTI_TRANSFER_ENGINE_IMPL_H_

#include <limits.h>
#include <string.h>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <shared_mutex>
#include <string>
#include <thread>
#include <vector>

#include "memory_location.h"
#include "multi_transport.h"
#include "transfer_metadata.h"
#include "transfer_engine.h"
#include "transport/transport.h"
#include "config.h"
#if (defined(USE_CUDA) || defined(USE_MUSA) || defined(USE_MACA)) && \
    !defined(USE_CXI)
#include "transport/device/device_transport.h"
#endif
#ifdef USE_NCCL_DEVICE
#include "transport/device/nccl_device_transport.h"
#endif
#ifdef WITH_METRICS
#include "timer_scheduler.h"
#include "ylt/metric/counter.hpp"
#include "ylt/metric/histogram.hpp"
#endif

namespace mooncake {
class TransferEngineImplTestPeer;

// Whether an Ascend build installs the Ascend transport for a protocol hint.
// Hints that name no protocol or name Ascend install it; a hint naming a host
// transport (e.g. "rdma") leaves the classic host-transport selection in
// charge. USE_ASCEND and USE_ASCEND_DIRECT both build the Ascend Direct
// transport, so they behave identically here.
static inline bool shouldInstallAscendTransport(const std::string& protocol) {
#if defined(USE_ASCEND) || defined(USE_ASCEND_DIRECT)
    return protocol.empty() || protocol == "ascend" ||
           protocol == "ascend_direct";
#else
    (void)protocol;
    return false;
#endif
}

using TransferRequest = Transport::TransferRequest;
using TransferStatus = Transport::TransferStatus;
using TransferStatusEnum = Transport::TransferStatusEnum;
using SegmentHandle = Transport::SegmentHandle;
using SegmentID = Transport::SegmentID;
using BatchID = Transport::BatchID;
using BufferEntry = Transport::BufferEntry;

#ifdef ENABLE_MULTI_PROTOCOL
using RegisteredBuffer = TransferEngine::RegisteredBuffer;
#endif

class TransferEngineImpl {
    friend class TransferEngineImplTestPeer;

   public:
    TransferEngineImpl(bool auto_discover = false)
        : metadata_(nullptr),
          local_topology_(std::make_shared<Topology>()),
          pending_(legacyConfig(auto_discover, {})),
          settings_from_environment_(true) {
#ifdef WITH_METRICS
        InitializeMetricsConfig();
        StartMetricsReportingThread();
#endif
    }

    TransferEngineImpl(bool auto_discover,
                       const std::vector<std::string>& filter)
        : metadata_(nullptr),
          local_topology_(std::make_shared<Topology>()),
          pending_(legacyConfig(auto_discover, filter)),
          settings_from_environment_(true) {
#ifdef WITH_METRICS
        InitializeMetricsConfig();
        StartMetricsReportingThread();
#endif
    }

    // See TransferEngine(const TransferEngineConfig&).
    explicit TransferEngineImpl(const TransferEngineConfig& config)
        : metadata_(nullptr),
          local_topology_(std::make_shared<Topology>()),
          pending_(std::make_shared<const TransferEngineConfig>(config)),
          settings_from_environment_(false) {
#ifdef WITH_METRICS
        InitializeMetricsConfig();
        StartMetricsReportingThread();
#endif
    }

    ~TransferEngineImpl() {
#ifdef WITH_METRICS
        StopMetricsReportingThread();
#endif
        freeEngine();
    }

    int init(const std::string& metadata_conn_string,
             const std::string& local_server_name,
             const std::string& ip_or_host_name = "",
             uint64_t rpc_port = 12345);

    int freeEngine();

    // Only for testing.
    Transport* installTransport(const std::string& proto, void** args);

    int uninstallTransport(const std::string& proto);

    std::string getLocalIpAndPort();

    int getRpcPort();

    SegmentHandle openSegment(const std::string& segment_name);

    Status CheckSegmentStatus(SegmentID sid);

    int closeSegment(SegmentHandle handle);

    int removeLocalSegment(const std::string& segment_name);

    int enableMemoryRegistrationReuse();

    void releaseFailedRegistrationBuffer(TransferEngine::OwnedBuffer buffer);

    int registerLocalMemory(void* addr, size_t length,
                            const std::string& location = kWildcardLocation,
                            bool remote_accessible = true,
                            bool update_metadata = true);

    int unregisterLocalMemory(void* addr, bool update_metadata = true);

    Status submitTransfer(BatchID batch_id,
                          const std::vector<TransferRequest>& entries) {
        return multi_transports_->submitTransfer(batch_id, entries);
    }

    Status submitScatter(const std::vector<TransferRequest>& entries,
                         MultiTransport::ScatterSubmission& submission) {
        return multi_transports_->submitScatter(entries, submission);
    }

    Status submitTransferWithNotify(BatchID batch_id,
                                    const std::vector<TransferRequest>& entries,
                                    TransferMetadata::NotifyDesc notify_msg) {
        if (entries.empty()) {
            return Status::InvalidArgument("entries must not be empty");
        }
        // The notify is stored after submit and sent only from
        // getBatchTransferStatus. An event-enabled batch can be drained and
        // freed before it is stored and is not polled, so reject it.
        if (Transport::toBatchDesc(batch_id).event_enabled) {
            return Status::InvalidArgument(
                "submitTransferWithNotify is not supported on an "
                "event-enabled batch; send the notify after draining");
        }
        auto target_id = entries[0].target_id;
        Status s = multi_transports_->submitTransfer(batch_id, entries);
        if (!s.ok()) {
            return s;
        }

        // store notify
        RWSpinlock::WriteGuard guard(send_notifies_lock_);
        notifies_to_send_[batch_id] = std::make_pair(target_id, notify_msg);

        return s;
    }

#ifdef ENABLE_MULTI_PROTOCOL
    // Multi-protocol API
    // Supports registering memory for multiple protocols (CXL, TCP / RDMA)
    int mp_registerLocalMemory(
        std::unordered_map<std::string, std::vector<RegisteredBuffer>>&
            buffer_map);

    int mp_unregisterLocalMemory(
        std::unordered_map<std::string, std::vector<RegisteredBuffer>>&
            buffer_map);

    Status mp_submitTransfer(BatchID batch_id,
                             const std::vector<TransferRequest>& entries,
                             std::string& proto) {
        return multi_transports_->mp_submitTransfer(batch_id, entries, proto);
    }

    Status mp_submitTransferWithNotify(
        BatchID batch_id, const std::vector<TransferRequest>& entries,
        TransferMetadata::NotifyDesc notify_msg, std::string& proto) {
        if (entries.empty()) {
            return Status::InvalidArgument("entries must not be empty");
        }
        auto target_id = entries[0].target_id;
        Status s =
            multi_transports_->mp_submitTransfer(batch_id, entries, proto);
        if (!s.ok()) {
            return s;
        }

        // store notify
        RWSpinlock::WriteGuard guard(send_notifies_lock_);
        notifies_to_send_[batch_id] = std::make_pair(target_id, notify_msg);

        return s;
    }
#endif

    int registerLocalMemoryBatch(const std::vector<BufferEntry>& buffer_list,
                                 const std::string& location);

    int unregisterLocalMemoryBatch(const std::vector<void*>& addr_list);

    BatchID allocateBatchID(size_t batch_size) {
        return multi_transports_->allocateBatchID(batch_size);
    }

    Status freeBatchID(BatchID batch_id) {
        return multi_transports_->freeBatchID(batch_id, [this, batch_id] {
            // BatchID is pointer-derived. Remove side-table state before the
            // descriptor is deleted and its address can be reused.
            RWSpinlock::WriteGuard guard(send_notifies_lock_);
            notifies_to_send_.erase(batch_id);
        });
    }

    Status cancelBatch(BatchID batch_id) {
        return multi_transports_->cancelBatch(batch_id);
    }

    int getNotifies(std::vector<TransferMetadata::NotifyDesc>& notifies);

    int sendNotifyByID(SegmentID target_id,
                       TransferMetadata::NotifyDesc notify_msg);

    int sendNotifyByName(std::string remote_agent,
                         TransferMetadata::NotifyDesc notify_msg);

    int probePeerAliveByID(SegmentID target_id);

    Status getTaskCongestionState(BatchID batch_id, size_t task_id,
                                  TaskCongestionState& state) const {
        return multi_transports_->getTaskCongestionState(batch_id, task_id,
                                                         state);
    }

    Status getTaskCongestionDetail(BatchID batch_id, size_t task_id,
                                   TaskCongestionDetail& detail) const {
        return multi_transports_->getTaskCongestionDetail(batch_id, task_id,
                                                          detail);
    }

    Status getTransferStatus(BatchID batch_id, size_t task_id,
                             TransferStatus& status) {
        Status result =
            multi_transports_->getTransferStatus(batch_id, task_id, status);
#ifdef WITH_METRICS
        if (!metrics_enabled_ || !result.ok()) {
            goto metrics_done;
        }

        {
            bool is_terminal = (status.s == TransferStatusEnum::COMPLETED ||
                                status.s == TransferStatusEnum::FAILED ||
                                status.s == TransferStatusEnum::CANCELED ||
                                status.s == TransferStatusEnum::TIMEOUT);
            if (!is_terminal) {
                goto metrics_done;
            }

            auto& batch = Transport::toBatchDesc(batch_id);
            if (task_id >= batch.task_list.size()) {
                goto metrics_done;
            }

            auto& task = batch.task_list[task_id];
            auto start = task.start_time;
            if (start.time_since_epoch().count() == 0) {
                goto metrics_done;
            }
            if (__atomic_load_n(&task.slice_count, __ATOMIC_ACQUIRE) == 0) {
                goto metrics_done;
            }
            if (__atomic_exchange_n(&task.log_metrics_recorded, true,
                                    __ATOMIC_ACQ_REL)) {
                goto metrics_done;
            }

            // Only record metrics for successful completions
            if (status.s == TransferStatusEnum::COMPLETED) {
                if (status.transferred_bytes > 0) {
                    transferred_bytes_counter_.inc(status.transferred_bytes);
                }
                auto now = std::chrono::steady_clock::now();
                auto duration =
                    std::chrono::duration_cast<std::chrono::microseconds>(
                        now - start);
                task_completion_latency_us_.observe(duration.count());
            }
        }
    metrics_done:
#endif
#ifdef USE_ASCEND_DIRECT
        return result;
#endif
        if (result.ok() && status.s == TransferStatusEnum::COMPLETED) {
            // call getBatchTransferStatus to post notify message
            // when the overall status is COMPLETED
            // skip_metrics=true to avoid double counting since we already
            // recorded metrics above
            //
            // This task's COMPLETED comes from its slice counters, which a
            // worker publishes before it bumps the batch's finished-task
            // counter. If a notification is pending, walk the tasks instead of
            // trusting that counter: the caller may free the batch next, and
            // that drops a notification not sent by then.
            bool notify_pending;
            {
                RWSpinlock::ReadGuard guard(send_notifies_lock_);
                notify_pending = notifies_to_send_.count(batch_id) != 0;
            }
            TransferStatus dummy_status;
            auto status = getBatchTransferStatus(batch_id, dummy_status, true,
                                                 notify_pending);
            if (!status.ok()) {
                LOG(ERROR) << status.ToString();
            }
        }
        return result;
    }

    Status getScatterRequestStatuses(
        BatchID batch_id, size_t task_id,
        std::vector<TransferStatusEnum>& request_statuses) {
        return multi_transports_->getScatterRequestStatuses(batch_id, task_id,
                                                            request_statuses);
    }

    Status getBatchTransferStatus(BatchID batch_id, TransferStatus& status,
                                  bool skip_metrics = false,
                                  bool walk_tasks = false) {
        Status result = multi_transports_->getBatchTransferStatus(
            batch_id, status, walk_tasks);
#ifdef WITH_METRICS
        if (metrics_enabled_ && !skip_metrics && result.ok() &&
            status.s == TransferStatusEnum::COMPLETED) {
            if (status.transferred_bytes > 0) {
                transferred_bytes_counter_.inc(status.transferred_bytes);
            }
        }
#endif
        if (result.ok() && status.s == TransferStatusEnum::COMPLETED) {
            // Post a pending submitTransferWithNotify message once. Not
            // invoked from the eventfd / CQ completion path (RFC #5164).
            std::pair<SegmentID, TransferMetadata::NotifyDesc> value;
            {
                RWSpinlock::WriteGuard guard(send_notifies_lock_);
                auto notify = notifies_to_send_.find(batch_id);
                if (notify == notifies_to_send_.end()) return result;
                value = std::move(notify->second);
                notifies_to_send_.erase(notify);
            }
            auto rc = sendNotifyByID(value.first, std::move(value.second));
            if (rc) {
                LOG(ERROR) << "Failed to send notify message, error code: "
                           << rc;
            }
        }
        return result;
    }

    int completionFd() const {
        if (!multi_transports_) return -1;
        return multi_transports_->completionFd();
    }

    Status enableBatchCompletionNotification(BatchID batch_id) {
        if (!multi_transports_) {
            return Status::NotSupportedTransport(
                "transfer engine is not initialized");
        }
        return multi_transports_->enableBatchCompletionNotification(batch_id);
    }

    Status drainCompletions(std::vector<BatchCompletion>& out) {
        if (!multi_transports_) {
            out.clear();
            return Status::NotSupportedTransport(
                "transfer engine is not initialized");
        }
        return multi_transports_->drainCompletions(out);
    }

    Transport* getTransport(const std::string& proto) {
        if (!multi_transports_) return nullptr;
        return multi_transports_->getTransport(proto);
    }

#if (defined(USE_CUDA) || defined(USE_MUSA) || defined(USE_MACA)) && \
    !defined(USE_CXI)
    // Device transport accessors — lazily created, owned by this impl.
    device::P2pTransport* getOrCreateP2pTransport(int num_ranks);
    device::RdmaTransport* getOrCreateRdmaTransport(
        const std::vector<std::string>& device_filter = {});
#endif
#ifdef USE_NCCL_DEVICE
    device::NcclTransport* getOrCreateNcclTransport();
#endif

    bool isTcpOnly() const { return multi_transports_->isTcpOnly(); }

    int syncSegmentCache(const std::string& segment_name = "") {
        return metadata_->syncSegmentCache(segment_name);
    }

    std::shared_ptr<TransferMetadata> getMetadata() { return metadata_; }

    bool checkOverlap(void* addr, uint64_t length);

#ifdef ENABLE_MULTI_PROTOCOL
    struct RegisteredRecord {
        Transport* transport;
        void* addr;
        uint64_t length;
        std::string location;
        bool remote_accessible;
    };
    void rollbackAllRegistrations(const std::vector<RegisteredRecord>& records);
#endif

    void setAutoDiscover(bool auto_discover) {
        setAutoDiscover(
            AutoDiscoverConfig{.enabled = auto_discover, .protocol = ""});
    }

    void setAutoDiscover(const AutoDiscoverConfig& config) {
        updatePending([&](TransferEngineConfig& pending) {
            pending.auto_discover = config;
        });
    }

    // See TransferEngine::setRdmaNotifyEnabled().
    void setRdmaNotifyEnabled(bool enabled) {
        if (multi_transports_) {
            LOG(ERROR) << "setRdmaNotifyEnabled() must be called before "
                          "init(); ignoring it";
            return;
        }
        rdma_notify_enabled_ = enabled;
    }

    // The notification switches of the configuration the last successful
    // init() fixed; before init(), and after an init() that failed, of the one
    // init() would fix. Not through config(), which copies the whole
    // configuration: sendNotifyByName() reads these.
    bool rdmaNotifyEnabled() const {
        return frozen_ ? frozen_->rdma_notify_enabled
                       : configForInit().rdma_notify_enabled;
    }

    bool rdmaNotifyOobFallback() const {
        return frozen_ ? frozen_->rdma_notify_oob_fallback
                       : configForInit().rdma_notify_oob_fallback;
    }

    // Optional transport hint carried by the protocol argument of init(). An
    // empty value keeps the config written by setAutoDiscover(), which Store
    // uses to pass the protocol of the client before calling init(). A hint
    // for a transport this build does not provide is dropped, so discovery
    // still falls back to the host transports rather than failing the install.
    void applyProtocolHint(const std::string& protocol) {
        if (protocol.empty()) return;
#ifndef USE_EFA
        if (protocol == "efa") return;
#endif
        updatePending([&](TransferEngineConfig& pending) {
            pending.auto_discover.protocol = protocol;
        });
    }

    void* getBaseAddr() { return multi_transports_->getBaseAddr(); }

    void* allocateSharedMemory(size_t length);
    void* allocateSharedMemory(size_t length, const SharedMemoryOptions& opt);

    int freeSharedMemory(void* addr);

    void setWhitelistFilters(std::vector<std::string>&& filters) {
        updatePending([&](TransferEngineConfig& pending) {
            pending.whitelist_filters = std::move(filters);
        });
    }

    // See TransferEngine::config().
    TransferEngineConfig config() const {
        return frozen_ ? *frozen_ : configForInit();
    }

    int numContexts() const {
        return (int)local_topology_->getHcaList().size();
    }

    std::shared_ptr<Topology> getLocalTopology() const {
        return local_topology_;
    }

    bool supportsParallelBatchSubmit(Transport::SegmentID peer) const {
        return multi_transports_ &&
               multi_transports_->supportsParallelBatchSubmit(peer);
    }

   private:
    struct MemoryRegion {
        void* addr;
        uint64_t length;
        std::string location;
        bool remote_accessible;
        size_t users = 0;
        bool releasing = false;
    };

    using MemoryRegionMap = std::map<uintptr_t, MemoryRegion>;

    int registerReusableMemory(const std::vector<BufferEntry>& buffers,
                               const std::string& location);
    int unregisterReusableMemory(const std::vector<void*>& addresses);
    int releaseReusableRegions(const std::vector<void*>& regions);
    void retryFailedRollbacks();
    int registerLocalMemoryBatchImpl(const std::vector<BufferEntry>& buffers,
                                     const std::string& location);
    int unregisterLocalMemoryBatchImpl(const std::vector<void*>& addresses);

    std::atomic<bool> memory_registration_reuse_{false};
    std::mutex registration_reuse_mutex_;
    std::map<uintptr_t, size_t> registration_users_;
    std::vector<void*> failed_rollbacks_;
    // Declared before multi_transports_ so any outstanding allocations
    // outlive the transports during engine destruction.
    std::vector<TransferEngine::OwnedBuffer> failed_rollback_buffers_;

    bool hasOverlapLocked(uintptr_t addr, uint64_t length) const;

    bool hasOverlapInMapLocked(const MemoryRegionMap& regions, uintptr_t addr,
                               uint64_t length) const;

    bool tryReserveMemoryRegions(const std::vector<MemoryRegion>& regions);

    void commitMemoryRegions(const std::vector<MemoryRegion>& regions);

    void releaseMemoryRegions(const std::vector<MemoryRegion>& regions);

    void insertMemoryRegionLocked(const MemoryRegion& region);

    void eraseMemoryRegionLocked(void* addr);

    void clearSkipRegistrationLocked(void* addr);

    std::shared_ptr<TransferMetadata> metadata_;
    bool rpc_meta_entry_conflict_ = false;
    std::string local_server_name_;
    std::shared_mutex mutex_;
    MemoryRegionMap local_memory_regions_;
    MemoryRegionMap registering_memory_regions_;
    std::shared_ptr<Topology> local_topology_;

    RWSpinlock send_notifies_lock_;
    std::unordered_map<BatchID,
                       std::pair<SegmentID, TransferMetadata::NotifyDesc>>
        notifies_to_send_;

    std::string autoDiscoverTransport(
        const AutoDiscoverConfig& auto_discover) const {
        if (use_barex_) {
            return "barex";
        }
        if (auto_discover.protocol == "efa") {
            return "efa";
        }
        if (globalConfig().use_rdma_twosided) {
            return "rdma_twosided";
        }
        return "rdma";
    }

    // True when auto-discovery should set up the EFA transport. Only USE_EFA
    // builds can construct it; elsewhere protocol=efa keeps the RDMA-style
    // discovery that excludes EFA NICs.
    bool autoDiscoverUsesEfa(const AutoDiscoverConfig& auto_discover) const {
#ifdef USE_EFA
        return autoDiscoverTransport(auto_discover) == "efa";
#else
        (void)auto_discover;
        return false;
#endif
    }

    // The pending configuration of the two constructors that take no
    // TransferEngineConfig.
    static std::shared_ptr<const TransferEngineConfig> legacyConfig(
        bool auto_discover, const std::vector<std::string>& filter);

    // The configuration init() would fix if it started now; see
    // TransferEngine::config().
    TransferEngineConfig configForInit() const;

    // The body of init(), which reads auto-discovery, the protocol hint and
    // the whitelist from `config` (the frozen configuration) only.
    int initWithConfig(std::shared_ptr<const TransferEngineConfig> config,
                       const std::string& metadata_conn_string,
                       const std::string& local_server_name,
                       const std::string& ip_or_host_name, uint64_t rpc_port);

    // Replaces pending_ with a copy that `update` changed; the object pending_
    // pointed to stays as it was.
    template <typename Update>
    void updatePending(Update&& update) {
        auto next = std::make_shared<TransferEngineConfig>(*pending_);
        update(*next);
        pending_ = std::move(next);
    }

    // The engine's configuration as the constructor and the setters left it,
    // which init() starts from. Never changed in place: a setter swaps in a
    // changed copy.
    std::shared_ptr<const TransferEngineConfig> pending_;
    // What the last successful init() fixed: null before init() and after an
    // init() that failed. The MultiTransport and every transport hold this
    // same object. As before, the setters, init(), config() and freeEngine()
    // of one engine must not run at the same time; after a successful init()
    // config(), rdmaNotifyEnabled() and rdmaNotifyOobFallback() read only
    // frozen_, which the setters leave alone.
    std::shared_ptr<const TransferEngineConfig> frozen_;
    // Set by setRdmaNotifyEnabled(); unset follows the configuration.
    std::optional<bool> rdma_notify_enabled_;
    // Built by one of the two constructors that take no TransferEngineConfig:
    // the notification settings then come from globalConfig() through
    // TransferEngineConfig::FromEnvironment(), and only auto-discovery and the
    // whitelist from pending_.
    const bool settings_from_environment_;
    bool use_barex_ = false;

#if (defined(USE_CUDA) || defined(USE_MUSA) || defined(USE_MACA)) && \
    !defined(USE_CXI)
    // Device transports (P2P + IBGDA) — lazily created, owned by this impl.
    // Referenced by EP and future CPU-proxy paths.
    std::unique_ptr<device::P2pTransport> p2p_transport_;
    std::unique_ptr<device::RdmaTransport> rdma_transport_;
#endif
#ifdef USE_NCCL_DEVICE
    std::unique_ptr<device::NcclTransport> nccl_transport_;
#endif

#ifdef WITH_METRICS
    // Latency bucket in microseconds
    inline static const std::vector<double> kTaskLatencyBuckets = {
        10,     20,      50,      100,     200,     500,    1000,
        2000,   5000,    10000,   20000,   50000,   100000, 200000,
        500000, 1000000, 2000000, 5000000, 10000000};

    ylt::metric::counter_t transferred_bytes_counter_{
        "transferred bytes", "Measure transferred bytes"};
    ylt::metric::histogram_t task_completion_latency_us_{
        "transfer_task_completion_latency",
        "Transfer task completion latency (us)", kTaskLatencyBuckets};

    std::vector<int64_t> prev_bucket_counts_;
    std::mutex metrics_snapshot_mutex_;

    TimerScheduler metrics_reporting_scheduler_{1};
    TimerScheduler::TimerPtr metrics_reporting_timer_;
    bool metrics_enabled_{false};
    uint64_t metrics_interval_seconds_{5};

    // Helper methods for metrics reporting thread management
    void InitializeMetricsConfig();
    void StartMetricsReportingThread();
    void StopMetricsReportingThread();
#endif

    // Join deferred cleanup before destroying state used by its callbacks.
    std::unique_ptr<MultiTransport> multi_transports_;
};
}  // namespace mooncake

#endif
