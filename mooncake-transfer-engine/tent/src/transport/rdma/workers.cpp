// Copyright 2025 KVCache.AI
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

#include "tent/transport/rdma/workers.h"

#include "tent/transport/rdma/gdr_reachability.h"

#include <sys/epoll.h>

#include <algorithm>
#include <cassert>
#include <cerrno>
#include <chrono>
#include <fstream>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>
#include <unordered_set>

#include "tent/transport/rdma/bw_arbitration.h"
#include "tent/transport/rdma/endpoint_store.h"
#include "tent/transport/rdma/idle_yield.h"
#include "tent/transport/rdma/promotion_policy.h"
#include "tent/transport/rdma/shared_quota.h"
#include "tent/common/utils/ip.h"
#include "tent/common/utils/string_builder.h"
#include "tent/common/utils/os.h"
#include "tent/common/utils/random.h"

namespace mooncake {
namespace tent {
thread_local int tl_wid = -1;

namespace {
constexpr uint64_t kExpiryScanIntervalNs = 1000000;

template <class T>
void prefetchForWrite(const T* object) {
    const char* begin = reinterpret_cast<const char*>(object);
    for (size_t offset = 0; offset < sizeof(T); offset += 64)
        __builtin_prefetch(begin + offset, 1);
}

// The thread that submitted a list wrote its slices and tasks last, so their
// lines are all misses for the worker. Bring in what the next two slices need
// while the current one is resolved.
void prefetchAfter(const RdmaSlice* slice) {
    const RdmaSlice* next = slice->next;
    if (!next) return;
    prefetchForWrite(next->task);
    if (next->next) prefetchForWrite(next->next);
}

RailMonitor& getOrCreateRail(
    std::unordered_map<std::string, std::unique_ptr<RailMonitor>>& rails,
    const std::string& machine_id) {
    auto it = rails.find(machine_id);
    if (it != rails.end()) return *it->second;
    auto [ins, _] = rails.emplace(machine_id, std::make_unique<RailMonitor>());
    return *ins->second;
}

// True when [addr, addr + length) lies inside [begin, end).
bool rangeWithin(uint64_t addr, uint64_t length, uint64_t begin, uint64_t end) {
    return addr >= begin && addr <= end && length <= end - addr;
}

// True when no other buffer of `segment` overlaps `buffer`. Every range
// inside `buffer` then resolves to it in SegmentDesc::findBuffer(), which
// returns the first buffer that contains the range.
bool soleBuffer(const SegmentDesc* segment, const BufferDesc* buffer) {
    const auto& buffers = std::get<MemorySegmentDesc>(segment->detail).buffers;
    const uint64_t begin = buffer->addr;
    const uint64_t end = buffer->addr + buffer->length;
    for (const auto& entry : buffers) {
        if (&entry == buffer) continue;
        if (entry.addr + entry.length < entry.addr) continue;
        if (entry.addr < end && begin < entry.addr + entry.length) return false;
    }
    return true;
}

// A machine id is boot id plus machine id, about 70 characters, so a copy per
// slice is a heap allocation in the worker and a free wherever the batch is
// released. Peers are few: keep one copy per id for the life of the process
// and hand slices a pointer to it. Each worker remembers the last id it saw,
// which is nearly always the next one asked for.
const std::string* internMachineId(const std::string& machine_id) {
    thread_local const std::string* last = nullptr;
    if (last && *last == machine_id) return last;
    static std::mutex mutex;
    // Never destroyed: completions may still read it during exit.
    static auto* interned = new std::unordered_set<std::string>();
    std::lock_guard<std::mutex> lock(mutex);
    last = &*interned->insert(machine_id).first;
    return last;
}

void cancelSliceProbe(RdmaSlice* slice) {
    if (!slice) return;
    const auto token =
        slice->rail_probe_token.exchange(0, std::memory_order_acq_rel);
    auto rail = slice->rail_monitor;
    if (rail && token != 0)
        rail->cancelProbe(slice->source_dev_id, slice->target_dev_id, token);
}
}  // namespace

Workers::Workers(RdmaTransport* transport)
    : transport_(transport),
      num_workers_(0),
      running_(false),
      accepting_submits_(true),
      worker_context_(nullptr) {
    device_selector_ = std::make_unique<DeviceSelector>();
    device_selector_->loadTopology(transport_->local_topology_);
    auto& conf = transport_->conf_;
    GdrReachability::instance().configure(conf.get());

    // RailMonitor consumes JSON text, while the public configuration is a file
    // path. Load it once here instead of reopening the file for every worker
    // and every remote machine. Invalid/missing files fall back to automatic
    // topology matching in RailMonitor::load().
    const auto& rail_topo_path = transport_->params_->workers.rail_topo_path;
    if (!rail_topo_path.empty()) {
        std::ifstream input(rail_topo_path);
        if (!input.is_open()) {
            LOG(WARNING) << "Unable to open RDMA rail topology file "
                         << rail_topo_path << "; using automatic rail mapping";
        } else {
            std::ostringstream contents;
            contents << input.rdbuf();
            rail_topo_json_ = contents.str();
            if (rail_topo_json_.empty()) {
                LOG(WARNING) << "RDMA rail topology file " << rail_topo_path
                             << " is empty; using automatic rail mapping";
            }
        }
    }

    // ============================================================
    // Core Scheduling Configuration
    // ============================================================

    // Keep smart scheduling opt-in while platform-specific scheduling issues
    // are investigated (false = simple round-robin).
    device_selector_->setSmartSelection(
        transport_->params_->workers.enable_smart_scheduling);

    // ============================================================
    // NUMA Distance Penalties
    // Higher values = higher penalty for cross-NUMA access
    // Format: [local_numa, remote_numa1, remote_numa2, ...]
    // ============================================================
    DeviceSelector::SchedulingParams params;

    auto numa_penalties =
        conf->get("transports/rdma/numa_penalties", std::vector<double>{});
    if (numa_penalties.size() == Topology::DevicePriorityRanks) {
        for (size_t i = 0; i < Topology::DevicePriorityRanks; ++i) {
            params.numa_tier_weights[i] = numa_penalties[i];
        }
    }

    params.strict_local_numa =
        conf->get("transports/rdma/strict_local_numa", false);
    params.closest_tier_only =
        conf->get("transports/rdma/closest_tier_only", false);
    dest_device_affinity_ =
        conf->get("transports/rdma/dest_device_affinity", false);
    if (dest_device_affinity_) {
        LOG(INFO) << "RDMA dest device affinity enabled: remote NIC follows "
                     "the same-name direct rail";
    }

    // ============================================================
    // Bandwidth Estimation (EWMA)
    // ============================================================

    // Learning rate: 0.0 = full adaptation, 1.0 = no adaptation
    params.bandwidth_learning_rate =
        conf->get("transports/rdma/bandwidth_learning_rate", 0.01);

    // Same convention for the transmit estimate the deadline predictors read
    params.transmit_bandwidth_learning_rate =
        conf->get("transports/rdma/transmit_bandwidth_learning_rate",
                  params.transmit_bandwidth_learning_rate);

    // How often that estimate is metered, and how stale an interval may be
    // before it is re-baselined instead of learned from.
    params.transmit_meter_interval_ns =
        conf->get("transports/rdma/transmit_meter_interval_ns",
                  params.transmit_meter_interval_ns);
    params.transmit_meter_max_interval_ns =
        conf->get("transports/rdma/transmit_meter_max_interval_ns",
                  params.transmit_meter_max_interval_ns);

    // EWMA bounds as multipliers of theoretical bandwidth
    params.ewma_min_multiplier =
        conf->get("transports/rdma/ewma_min_bandwidth_multiplier", 0.1);
    params.ewma_max_multiplier =
        conf->get("transports/rdma/ewma_max_bandwidth_multiplier", 10.0);

    // ============================================================
    // Device Selection Scoring
    // ============================================================

    // Random jitter to avoid deterministic selection
    params.score_jitter_range =
        conf->get("transports/rdma/score_jitter_range", 1e-9);

    // Small value to prevent division by zero
    params.score_epsilon = conf->get("transports/rdma/score_epsilon", 1e-12);

    // ============================================================
    // Priority-Based Filtering
    // ============================================================

    params.enable_priority_filtering =
        conf->get("transports/rdma/enable_priority_filtering", true);

    // Local device priority rotation interval (microseconds)
    params.local_rotation_interval_us =
        conf->get("transports/rdma/local_rotation_interval_us", 200);

    // ============================================================
    // Priority Promotion (Anti-Starvation)
    // ============================================================

    // Timeout after which low-priority requests get promoted (nanoseconds)
    // Default: 10ms (10000000 ns)
    priority_promotion_timeout_ns_ =
        conf->get("transports/rdma/priority_promotion_timeout_us", 10000) *
        1000ull;

    // Opt-in deadline-aware bandwidth arbitration within a priority tier
    // (RFC #2792). Default false = original FIFO order.
    deadline_bw_arbitration_ =
        conf->get("transports/rdma/deadline_bw_arbitration", false);

    // Opt-in per-entry promotion (issue #2528). Default false = historical
    // head-only "flush the tier" behavior.
    priority_promotion_per_entry_ =
        conf->get("transports/rdma/priority_promotion_per_entry", false);

    // ============================================================
    // Global Slot Coordination (Multi-Process)
    // ============================================================

    params.slot_rotation_interval_ms =
        conf->get("transports/rdma/slot_rotation_interval_ms", 2);

    // ============================================================
    // Bandwidth Constants (Gbps)
    // ============================================================

    params.default_bandwidth_gbps =
        conf->get("transports/rdma/default_bandwidth_gbps",
                  params.default_bandwidth_gbps);
    params.min_bandwidth_gbps = conf->get("transports/rdma/min_bandwidth_gbps",
                                          params.min_bandwidth_gbps);
    params.max_bandwidth_gbps = conf->get("transports/rdma/max_bandwidth_gbps",
                                          params.max_bandwidth_gbps);

    device_selector_->setSchedulingParams(params);
    device_selector_->auditStrictLocalNuma();

    // Seed each device from its context. context_set_ is indexed by NicID,
    // the same id the selector uses. Three cases:
    //   - no usable context (DEVICE_UNINIT: initializeContexts() replaced a
    //     failed construct() with an inert slot; DEVICE_DISABLED handled the
    //     same way defensively): the NIC cannot carry traffic, so it gets no
    //     bandwidth at all -- not the default -- and leaves candidate
    //     selection and the aggregate.
    //   - port down at open (DEVICE_PAUSED): seeded from whatever the port
    //     reports (possibly 0, i.e. the default), but unavailable until
    //     IBV_EVENT_PORT_ACTIVE.
    //   - DEVICE_ENABLED: seeded from the negotiated speed, or the configured
    //     default (with a warning) when the speed could not be read.
    for (size_t dev_id = 0; dev_id < transport_->context_set_.size();
         ++dev_id) {
        const auto* nic = transport_->local_topology_->getNicEntry(dev_id);
        // Only NIC_RDMA entries have a selector slot (see loadTopology()).
        if (!nic || nic->type != Topology::NIC_RDMA) continue;
        const auto& context = transport_->context_set_[dev_id];
        const auto status =
            context ? context->status() : RdmaContext::DEVICE_UNINIT;
        if (status == RdmaContext::DEVICE_UNINIT ||
            status == RdmaContext::DEVICE_DISABLED) {
            device_selector_->setDeviceAvailable(dev_id, false);
            continue;
        }
        device_selector_->setDeviceBandwidth(dev_id, context->linkSpeedGbps());
        device_selector_->setDeviceAvailable(
            dev_id, status == RdmaContext::DEVICE_ENABLED);
    }

    // ============================================================
    // Shared Memory Configuration
    // ============================================================

    auto shared_quota_shm_path =
        conf->get("transports/rdma/shared_quota_shm_path", "");
    if (!shared_quota_shm_path.empty())
        device_selector_->enableSharedQuota(shared_quota_shm_path);
}

Workers::~Workers() {
    if (running_) stop();
    stopConnectThreads();
}

Status Workers::start() {
    const static uint64_t kDefaultMaxTimeoutNs = 10000000000ull;
    if (!running_) {
        {
            std::lock_guard<std::mutex> lock(connect_mu_);
            connect_stop_ = false;
        }
        accepting_submits_.store(true, std::memory_order_release);
        running_ = true;
        monitor_ = std::thread([this] { monitorThread(); });
        num_workers_ = transport_->params_->workers.num_workers;
        slice_timeout_ns_ = transport_->conf_->get(
            "transports/rdma/max_timeout_ns", kDefaultMaxTimeoutNs);
        worker_context_ = new WorkerContext[num_workers_];
        for (size_t id = 0; id < num_workers_; ++id) {
            worker_context_[id].thread =
                std::thread([this, id] { workerThread(id); });
        }
    }
    return Status::OK();
}

Status Workers::stop() {
    if (!running_) return Status::OK();
    accepting_submits_.store(false, std::memory_order_release);
    running_ = false;
    for (size_t id = 0; id < num_workers_; ++id) {
        auto& worker = worker_context_[id];
        {
            std::lock_guard<std::mutex> lock(worker.mutex);
            worker.cv.notify_all();
        }
        worker.thread.join();
    }
    monitor_.join();
    stopConnectThreads();
    for (size_t id = 0; id < num_workers_; ++id) {
        auto& worker = worker_context_[id];
        for (auto* slice : worker.inflight_slice_set) {
            slice->inflight_set_refs.fetch_sub(1, std::memory_order_acq_rel);
        }
        worker.inflight_slice_set.clear();
        worker.reclaimed.clear();
        worker.reclaim_pending.store(false, std::memory_order_relaxed);
    }
    delete[] worker_context_;
    worker_context_ = nullptr;
    return Status::OK();
}

Status Workers::quiesce(uint64_t timeout_ns) {
    accepting_submits_.store(false, std::memory_order_release);
    if (!running_.load(std::memory_order_acquire) || !worker_context_ ||
        num_workers_ == 0) {
        return Status::OK();
    }

    for (size_t id = 0; id < num_workers_; ++id) {
        auto& worker = worker_context_[id];
        std::lock_guard<std::mutex> lock(worker.mutex);
        if (worker.in_suspend) worker.cv.notify_all();
    }

    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::nanoseconds(timeout_ns);
    while (true) {
        int64_t inflight = 0;
        for (size_t id = 0; id < num_workers_; ++id) {
            inflight += worker_context_[id].inflight_slices.load(
                std::memory_order_acquire);
        }
        if (inflight == 0) return Status::OK();
        if (std::chrono::steady_clock::now() >= deadline) {
            return Status::InternalError("RDMA quiesce timed out with " +
                                         std::to_string(inflight) +
                                         " inflight slices" LOC_MARK);
        }
        std::this_thread::sleep_for(std::chrono::microseconds(100));
    }
}

Status Workers::submit(RdmaSliceList& slice_list, int worker_id) {
    if (!accepting_submits_.load(std::memory_order_acquire)) {
        return Status::InternalError("RDMA transport is quiescing" LOC_MARK);
    }
    if (!running_.load(std::memory_order_acquire) || !worker_context_ ||
        num_workers_ == 0) {
        return Status::InternalError("RDMA workers are not running" LOC_MARK);
    }
    if (worker_id < 0 || worker_id >= (int)num_workers_) {
        // If caller didn't specify the worker, find the least loaded one
        long min_inflight = INT64_MAX;
        int start_id = SimpleRandom::Get().next(num_workers_);
        for (size_t i = start_id; i < start_id + num_workers_; ++i) {
            auto current =
                worker_context_[i % num_workers_].inflight_slices.load(
                    std::memory_order_relaxed);
            if (current < min_inflight) {
                worker_id = i % num_workers_;
                min_inflight = current;
            }
        }
    }
    auto& worker = worker_context_[worker_id];

    // This lane's set and counter now account for the slices, wherever they
    // are later swept from. First entry only: a slice arriving here has
    // never been counted, so there is nothing to move.
    auto* owned = slice_list.first;
    for (int i = 0; i < slice_list.num_slices && owned; ++i) {
        owned->owner_worker.store(worker_id, std::memory_order_relaxed);
        owned->counted_lane.store(worker_id, std::memory_order_relaxed);
        owned = owned->next;
    }

    // Get priority from first slice (all slices in list have same priority)
    int priority = PRIO_HIGH;
    if (slice_list.first && slice_list.first->task) {
        priority = slice_list.first->priority;
    }

    // A worker may finish immediately after queue publication.
    const auto previous =
        worker.inflight_slices.fetch_add(slice_list.num_slices);
    worker.queues[priority].push(slice_list);
    if (!previous) {
        std::lock_guard<std::mutex> lock(worker.mutex);
        if (worker.in_suspend) worker.cv.notify_all();
    }
    return Status::OK();
}

int64_t Workers::inflightSlices(int worker_id) const {
    return worker_context_[worker_id].inflight_slices.load(
        std::memory_order_relaxed);
}

Status Workers::submit(RdmaSlice* slice) {
    RdmaSliceList slice_list;
    slice_list.first = slice;
    slice_list.num_slices = 1;
    return submit(slice_list);
}

void Workers::submitFromTick(WorkerContext& worker, RdmaSlice* slice) {
    RdmaSliceList slice_list;
    slice_list.first = slice;
    slice_list.num_slices = 1;
    int priority = PRIO_HIGH;
    if (slice && slice->task) {
        priority = slice->priority;
    }
    // This lane's queue and counter are about to account for the slice, so
    // move the count here before it is visible on the queue. With a shared
    // queue pair the lane re-queueing the slice is the one that polled the
    // completion, not necessarily the one that first enqueued it: whichever
    // lane still counts it is paid back in the same exchange, so the slice
    // is never in two counts or in none. A sweep that already discounted it
    // left -1 behind and there is nothing to pay.
    if (slice) {
        const int lane = laneIndex(worker);
        slice->owner_worker.store(lane, std::memory_order_relaxed);
        const int prev =
            slice->counted_lane.exchange(lane, std::memory_order_acq_rel);
        if (prev >= 0 && prev != lane && prev < (int)num_workers_)
            worker_context_[prev].inflight_slices.fetch_sub(1);
        if (prev != lane) worker.inflight_slices.fetch_add(1);
    }
    // The worker must never block on its own queue (issue #3637): a full
    // queue parks the slice in requeue_overflow and the next tick retries.
    // Either way it stays counted as inflight, which keeps the worker from
    // suspending while a parked flush is pending.
    if (!worker.queues[priority].try_push(slice_list)) {
        worker.requeue_overflow.emplace_back(priority, slice_list);
    }
}

Status Workers::cancel(RdmaTask* task) {
    if (!task) return Status::InvalidArgument("Invalid RDMA task" LOC_MARK);
    const bool already_cancelled =
        task->cancel_requested.exchange(true, std::memory_order_acq_rel);
    // Advance even on duplicate cancel so a caller cannot return while the
    // first cancel() is still preempted before publishing the epoch bump.
    noteUnpostableEvent();
    if (already_cancelled) {
        return Status::OK();
    }
    if (!running_.load(std::memory_order_acquire) || !worker_context_ ||
        !num_workers_) {
        return Status::OK();
    }
    // Wake every worker because one task may have slices distributed across
    // several queues. Cancellation remains best effort for slices already
    // posted to a QP; those drain through the normal CQ path.
    for (size_t id = 0; id < num_workers_; ++id) {
        auto& worker = worker_context_[id];
        std::lock_guard<std::mutex> lock(worker.mutex);
        if (worker.in_suspend) worker.cv.notify_all();
    }
    return Status::OK();
}

void Workers::orderByDeadline(std::vector<RdmaSlice*>& slices, int dev_id,
                              uint64_t now_ns) {
    if (!device_selector_ || slices.size() < 2) return;
    // This NIC's transmit estimate answers "how fast do these bytes move";
    // <= 0 means nothing to predict from, so the order stays as it is.
    const double bw_bps = device_selector_->getTransmitBandwidth(dev_id);
    if (bw_bps <= 0.0) return;

    thread_local std::vector<ArbFlow> flows;
    flows.clear();
    flows.reserve(slices.size());
    bool any_deadline = false;
    for (const RdmaSlice* s : slices) {
        flows.push_back(s && s->task
                            ? ArbFlow{s->task->request.deadline_ns, s->length}
                            : ArbFlow{0, 0});
        any_deadline |= flows.back().deadline_ns != 0;
    }
    // Without a deadline anywhere every MLU is 0 and the order would come
    // out as it went in; skip the greedy pass rather than run it for that.
    if (!any_deadline) return;

    // What actually precedes these slices: bytes already posted to the NIC.
    // None of the candidates is in it -- they are about to be posted -- and
    // neither is work still sitting in a worker queue.
    const size_t bytes_ahead = device_selector_->getPostedBytes(dev_id);
    const auto order = OrderByUrgency(flows, now_ns, bw_bps, bytes_ahead);

    thread_local std::vector<RdmaSlice*> ordered;
    ordered.clear();
    ordered.reserve(order.size());
    for (size_t i : order) ordered.push_back(slices[i]);
    std::copy(ordered.begin(), ordered.end(), slices.begin());
}

void Workers::rechargeSlice(RdmaSlice* slice, int dev_id) {
    if (!device_selector_ || !slice || dev_id < 0) return;
    if (slice->charged_dev.load(std::memory_order_relaxed) == dev_id) return;
    if (auto status = device_selector_->chargeDevice(dev_id, slice->length);
        !status.ok()) {
        // A device the selector does not track (a topology/quota mismatch).
        // The transfer can still go, so the slice is not failed; it keeps
        // the charge it has, if any, so the release stays balanced -- but
        // this NIC's load is under-counted, so say so (rate-limited).
        LOG_EVERY_N(WARNING, 100)
            << "rechargeSlice: device " << dev_id
            << " is not tracked by DeviceSelector; slice " << slice
            << " keeps its previous charge: " << status.ToString();
        return;
    }
    // Charge the new device before letting go of the old one, so a release
    // racing in between pays back whichever device is on record and never
    // both, and never one that has not been charged. No latency sample --
    // this is not a completion.
    const int prev =
        slice->charged_dev.exchange(dev_id, std::memory_order_acq_rel);
    if (prev >= 0) device_selector_->release(prev, slice->length, 0.0);
}

bool Workers::dropUnpostableSlice(WorkerContext& worker, RdmaSlice* slice) {
    if (!slice || !slice->task) return false;
    // Two reasons not to post. The caller cancelled the transfer; or another
    // lane already resolved this slice while it waited here for a re-post --
    // with a shared queue pair that lane's timeout sweep can still reach it
    // through a set entry it has not drained. Posting a resolved slice would
    // move bytes for a transfer that is already over.
    if (slice->word == PENDING &&
        !slice->task->cancel_requested.load(std::memory_order_acquire))
        return false;
    // Retire it the way a sweep would -- charge, count and set entry all go
    // back where they came from, each idempotently, since whichever path
    // resolved the slice may already have run them -- and updateSliceStatus
    // is a no-op once the slice is terminal.
    // Roll back any probe/trial admission before updateSliceStatus() publishes
    // terminal status and allows the caller to free the batch and slice.
    cancelSliceProbe(slice);
    retireSweptSlice(worker, slice, getCurrentTimeInNano(), nullptr);
    updateSliceStatus(slice, CANCELED);
    return true;
}

void Workers::pruneUnpostableSlices(WorkerContext& worker,
                                    std::vector<RdmaSlice*>& slices) {
    slices.erase(std::remove_if(slices.begin(), slices.end(),
                                [&](RdmaSlice* slice) {
                                    return dropUnpostableSlice(worker, slice);
                                }),
                 slices.end());
}

void Workers::releaseSliceQuota(RdmaSlice* slice, uint64_t now_ns,
                                double latency) {
    if (!slice || !device_selector_) return;
    // Each field names the device it was charged to, so the release goes
    // there even if a fallback has since rewritten source_dev_id.
    const int posted =
        slice->posted_dev.exchange(-1, std::memory_order_acq_rel);
    if (posted >= 0)
        device_selector_->notePostEnded(posted, slice->length, now_ns);
    const int charged =
        slice->charged_dev.exchange(-1, std::memory_order_acq_rel);
    if (charged >= 0)
        device_selector_->release(charged, slice->length, latency);
}

void Workers::releaseSliceQuotaInPass(WorkerContext& worker, RdmaSlice* slice,
                                      uint64_t now_ns, double latency) {
    auto& run = worker.release_run;
    if (!run.active || run.now_ns != now_ns) {
        releaseSliceQuota(slice, now_ns, latency);
        return;
    }
    if (!slice || !device_selector_) return;
    // The slice gives up both devices now, as releaseSliceQuota() does, so
    // no other path releases it again; only the shared counters wait for
    // the rest of the pass.
    const int posted =
        slice->posted_dev.exchange(-1, std::memory_order_acq_rel);
    const int charged =
        slice->charged_dev.exchange(-1, std::memory_order_acq_rel);
    if ((posted >= 0 && run.ended_bytes > 0 && posted != run.ended_dev) ||
        (charged >= 0 && run.released_bytes > 0 && charged != run.released_dev))
        settleReleases(worker);
    if (posted >= 0) {
        run.ended_dev = posted;
        run.ended_bytes += slice->length;
    }
    if (charged >= 0) {
        run.released_dev = charged;
        run.released_bytes += slice->length;
        if (latency > 0.0) {
            ++run.samples;
            run.sum_observed_bps += slice->length / latency;
        }
    }
}

void Workers::settleReleases(WorkerContext& worker) {
    auto& run = worker.release_run;
    // As releaseSliceQuota() does per slice: the posted backlog first, then
    // the charge.
    if (run.ended_bytes > 0)
        device_selector_->notePostEnded(run.ended_dev, run.ended_bytes,
                                        run.now_ns);
    if (run.released_bytes > 0)
        device_selector_->releaseBatch(run.released_dev, run.released_bytes,
                                       run.samples, run.sum_observed_bps);
    run.ended_dev = -1;
    run.ended_bytes = 0;
    run.released_dev = -1;
    run.released_bytes = 0;
    run.samples = 0;
    run.sum_observed_bps = 0.0;
}

Workers::WorkerContext* Workers::ownerContext(const RdmaSlice* slice) {
    if (!worker_context_ || !slice) return nullptr;
    const int lane = slice->owner_worker.load(std::memory_order_relaxed);
    if (lane < 0 || lane >= (int)num_workers_) return nullptr;
    return &worker_context_[lane];
}

int Workers::laneIndex(const WorkerContext& worker) const {
    if (!worker_context_) return -1;
    return static_cast<int>(&worker - worker_context_);
}

bool Workers::routeSetRemoval(WorkerContext& self, RdmaSlice* slice) {
    // Two sets can hold an entry for one slice: a retry re-queued by another
    // lane moves ownership while the lane it left still holds the old
    // entry. So this lane takes out whatever it holds itself, and the
    // owning lane, if it is somebody else, is handed the slice regardless --
    // a hand-over for an entry it does not hold costs one erase of nothing.
    auto* owner = ownerContext(slice);
    if (!owner || owner == &self) return true;
    bool should_notify = false;
    {
        std::lock_guard<std::mutex> lock(owner->reclaim_mutex);
        should_notify = owner->reclaimed.empty();
        owner->reclaimed.push_back(slice);
        owner->reclaim_pending.store(true, std::memory_order_release);
    }
    if (should_notify) {
        std::lock_guard<std::mutex> lock(owner->mutex);
        if (owner->in_suspend) owner->cv.notify_all();
    }
    return self.inflight_slice_set.count(slice) > 0;
}

void Workers::retireSweptSlice(WorkerContext& self, RdmaSlice* slice,
                               uint64_t now_ns,
                               std::vector<RdmaSlice*>* deferred,
                               bool bytes_moved) {
    if (!slice) return;
    const int posted_dev = slice->posted_dev.load(std::memory_order_relaxed);
    releaseSliceQuota(slice, now_ns);
    // A slice swept off with FAILED or TIMEOUT leaves the hardware without
    // its bytes being counted, so the stretch it was part of cannot be
    // divided into the next sample. One swept with COMPLETED did move them;
    // its own completion, still to be polled, credits them.
    if (posted_dev >= 0 && !bytes_moved && device_selector_)
        device_selector_->resetTransmitMeter(posted_dev);
    discountFromOwner(self, slice);
    if (!routeSetRemoval(self, slice)) return;
    if (deferred)
        deferred->push_back(slice);
    else
        eraseInflightSet(self, slice);
}

void Workers::discountFromOwner(WorkerContext& self, RdmaSlice* slice) {
    if (!slice) return;
    // Several paths can reach one slice -- its own completion, another
    // lane's sweep of a shared queue pair, this lane's timeout pass -- and
    // only the first of them takes it out of the count: the field says
    // which lane's, and comes back -1 for everyone after.
    const int lane =
        slice->counted_lane.exchange(-1, std::memory_order_acq_rel);
    if (lane < 0) return;
    const bool known = worker_context_ && lane < (int)num_workers_;
    (known ? worker_context_[lane] : self).inflight_slices.fetch_sub(1);
}

void Workers::insertInflightSet(WorkerContext& worker, RdmaSlice* slice) {
    if (worker.inflight_slice_set.insert(slice)) {
        // Common first-post path: only one lane posts a slice at a time, so
        // reading 0 with acquire proves every prior holding lane has finished
        // its fetch_sub and avoids a locked RMW on the hot path.
        if (slice->inflight_set_refs.load(std::memory_order_acquire) == 0)
            slice->inflight_set_refs.store(1, std::memory_order_release);
        else
            slice->inflight_set_refs.fetch_add(1, std::memory_order_acq_rel);
    }
}

void Workers::eraseInflightSet(WorkerContext& worker, RdmaSlice* slice) {
    if (worker.inflight_slice_set.erase(slice) > 0) {
        slice->inflight_set_refs.fetch_sub(1, std::memory_order_acq_rel);
    }
}

void Workers::eraseInflightSetTerminal(WorkerContext& worker,
                                       RdmaSlice* slice) {
    if (worker.inflight_slice_set.erase(slice) > 0) {
        // Caller already won the unique PENDING -> terminal transition, so no
        // lane can retry/insert this slice again. Seeing 1 with acquire means
        // this lane holds the sole remaining set entry and any prior lane's
        // fetch_sub has already completed.
        if (slice->inflight_set_refs.load(std::memory_order_acquire) == 1)
            slice->inflight_set_refs.store(0, std::memory_order_release);
        else
            slice->inflight_set_refs.fetch_sub(1, std::memory_order_acq_rel);
    }
}

void Workers::drainReclaimed(WorkerContext& worker) {
    if (!worker.reclaim_pending.load(std::memory_order_acquire)) return;
    std::vector<RdmaSlice*> taken;
    {
        std::lock_guard<std::mutex> lock(worker.reclaim_mutex);
        worker.reclaim_pending.store(false, std::memory_order_release);
        if (worker.reclaimed.empty()) return;
        taken.swap(worker.reclaimed);
    }
    for (auto* slice : taken) eraseInflightSet(worker, slice);
}

void Workers::notePostedSlice(RdmaSlice* slice) {
    if (!slice || !device_selector_) return;
    // Only the lane about to post a slice gives it a device, and the paths
    // that release one leave a slice without a device alone. So once it reads
    // -1 there is no race to win, and no locked instruction to pay for one.
    if (slice->posted_dev.load(std::memory_order_acquire) != -1) return;
    slice->posted_dev.store(slice->source_dev_id, std::memory_order_release);
    device_selector_->notePosted(slice->source_dev_id, slice->length,
                                 slice->submit_ts);
}

void Workers::markPosted(WorkerContext& worker, RdmaSlice* slice,
                         uint64_t post_ts) {
    slice->submit_ts = post_ts;
    // Within a submitSlices() call every slice goes to one device, whose
    // backlog flushPostCharge() charges once, before the post. Each slice
    // still records the device, so its release goes there.
    auto& charge = worker.post_charge;
    if (charge.active && charge.dev == slice->source_dev_id &&
        device_selector_) {
        int none = -1;
        if (slice->posted_dev.compare_exchange_strong(
                none, slice->source_dev_id, std::memory_order_acq_rel))
            charge.bytes += slice->length;
    } else {
        notePostedSlice(slice);
    }
    insertInflightSet(worker, slice);
}

void Workers::flushPostCharge(WorkerContext& worker) {
    auto& charge = worker.post_charge;
    if (charge.bytes == 0 || !device_selector_) return;
    device_selector_->notePosted(charge.dev, charge.bytes, charge.ts);
    charge.bytes = 0;
}

std::shared_ptr<RdmaEndPoint> Workers::getEndpoint(Workers::PostPath path,
                                                   bool& pending,
                                                   uint64_t fresh_since,
                                                   uint64_t& retry_at) {
    retry_at = 0;
    std::string rpc_server_addr, target_seg_name, target_dev_name,
        target_nic_path_name;
    RouteHint hint;
    auto& segment_manager = transport_->metadata_->segmentManager();
    auto target_id = path.remote_segment_id;
    auto device_id = path.remote_device_id;

    auto status = segment_manager.withCachedSegmentNoWait(
        target_id, hint.pin, pending, fresh_since, [&](SegmentDesc* segment) {
            hint.segment = segment;
            if (segment->type != SegmentType::Memory) {
                return Status::NeedsRefreshCache(
                    "Segment type is not Memory" LOC_MARK);
            }
            hint.topo = &std::get<MemorySegmentDesc>(segment->detail).topology;
            if (target_id != LOCAL_SEGMENT_ID) {
                rpc_server_addr = segment->rpc_server_addr;
            }
            target_seg_name = segment->name;
            target_nic_path_name = segment->nicPathServerName();
            target_dev_name = hint.topo->getNicName(device_id);
            if (target_seg_name.empty() || target_dev_name.empty()) {
                return Status::NeedsRefreshCache(
                    "Empty target segment or device name" LOC_MARK);
            }
            return Status::OK();
        });

    if (pending) return nullptr;
    if (!status.ok()) {
        LOG(ERROR) << status.ToString();
        // A failed fetch is held, and only a lookup after the hold starts
        // another one.
        retry_at = getCurrentTimeInNano() + SegmentManager::kFailedFetchHoldNs;
        return nullptr;
    }

    auto context = transport_->context_set_[path.local_device_id].get();
    if (context->status() != RdmaContext::DEVICE_ENABLED) {
        // LOG(WARNING) << "Context " << context->name() << " is not serving";
        return nullptr;  // experimental: force to fail this slice and mark this
                         // connection unavailable
    }
    std::shared_ptr<RdmaEndPoint> endpoint;
    auto peer_name = MakeNicPath(target_nic_path_name, target_dev_name);
    endpoint = context->endpointStore()->getOrInsert(peer_name);
    if (!endpoint) {
        LOG(ERROR) << "Cannot allocate endpoint " << peer_name;
        return nullptr;
    }
    if (endpoint->status() != RdmaEndPoint::EP_READY) {
        pending = scheduleConnect(
            std::to_string(path.local_device_id) + "/" + peer_name, endpoint,
            target_seg_name, target_dev_name, rpc_server_addr, retry_at);
        return nullptr;
    }
    return endpoint;
}

bool Workers::scheduleConnect(const std::string& key,
                              std::shared_ptr<RdmaEndPoint> endpoint,
                              const std::string& segment_name,
                              const std::string& device_name,
                              const std::string& rpc_server_addr,
                              uint64_t& retry_at) {
    std::lock_guard<std::mutex> lock(connect_mu_);
    auto it = connect_states_.find(key);
    if (it != connect_states_.end()) {
        if (it->second.inflight) return true;
        const uint64_t hold_end = it->second.failed_at + kConnectFailureHoldNs;
        if (getCurrentTimeInNano() < hold_end) {
            retry_at = hold_end;
            return false;
        }
    }
    if (connect_stop_) return false;
    connect_states_[key] = {true, 0};
    connect_queue_.push_back(
        {key, std::move(endpoint), segment_name, device_name, rpc_server_addr});
    // Grow while every thread is busy, so setups stuck on unresponsive peers
    // do not hold up the others.
    if (connect_queue_.size() > connect_idle_ &&
        connect_threads_.size() < kMaxConnectThreads)
        connect_threads_.emplace_back([this] { connectLoop(); });
    connect_cv_.notify_one();
    return true;
}

void Workers::connectLoop() {
    std::unique_lock<std::mutex> lock(connect_mu_);
    while (true) {
        ++connect_idle_;
        connect_cv_.wait(
            lock, [this] { return connect_stop_ || !connect_queue_.empty(); });
        --connect_idle_;
        if (connect_stop_) return;
        ConnectJob job = std::move(connect_queue_.front());
        connect_queue_.pop_front();
        lock.unlock();
        // connect() releases the endpoint lock around the bootstrap RPC and
        // re-validates afterwards, so a concurrent passive setup is safe.
        auto status = job.endpoint->connect(job.segment_name, job.device_name,
                                            job.rpc_server_addr);
        if (!status.ok()) {
            thread_local uint64_t tl_last_output_ts = 0;
            uint64_t current_ts = getCurrentTimeInNano();
            if (current_ts - tl_last_output_ts > 10000000000ull) {
                tl_last_output_ts = current_ts;
                LOG(ERROR) << "Unable to connect endpoint " << job.key << ": "
                           << status.ToString();
            }
        }
        job.endpoint.reset();
        lock.lock();
        // Only a failure is remembered, for the hold.
        if (status.ok())
            connect_states_.erase(job.key);
        else
            connect_states_[job.key] = {
                false, static_cast<uint64_t>(getCurrentTimeInNano())};
    }
}

void Workers::stopConnectThreads() {
    std::vector<std::thread> threads;
    {
        std::lock_guard<std::mutex> lock(connect_mu_);
        connect_stop_ = true;
        connect_queue_.clear();
        threads.swap(connect_threads_);
    }
    connect_cv_.notify_all();
    // A setup blocked on an unresponsive peer holds its thread until the RPC
    // times out, as a worker blocked in connect() did before.
    for (auto& thread : threads) thread.join();
    std::lock_guard<std::mutex> lock(connect_mu_);
    connect_states_.clear();
}

void Workers::disableEndpoint(RdmaSlice* slice) {
    const auto probe_token =
        slice->rail_probe_token.exchange(0, std::memory_order_acq_rel);
    if (auto rail = slice->rail_monitor) {
        rail->markFailed(slice->source_dev_id, slice->target_dev_id,
                         probe_token);
    }
    if (auto ep = slice->ep_weak_ptr.lock()) {
        ep->acknowledge(slice, FAILED);
        ep->resetConnection("Endpoint failed");
    }
}

bool Workers::asyncPostSend() {
    auto& worker = worker_context_[tl_wid];
    // Drain stale cross-lane handovers before posting any new or retried
    // slices, so a later drainReclaimed() in asyncPollCq() cannot erase a
    // freshly posted slice that reused the same pointer (ABA). Note: a narrow
    // residual edge case remains if a late duplicate cross-lane handover
    // arrives mid-asyncPostSend() after drainReclaimed() ran and
    // inflight_set_refs had already dropped to 0.
    drainReclaimed(worker);
    std::vector<RdmaSliceList> result;
    const size_t slice_budget = transport_->params_->endpoint.max_qp_wr;
    size_t new_slices = 0;

    auto shared_quota =
        device_selector_ ? device_selector_->getSharedSlotManager() : nullptr;

    // Promote timed-out low priority requests
    promoteTimedOutRequests(worker);

    // Priority selection: HIGH -> MEDIUM -> LOW. The worker-local overflow is
    // drained before the shared queues, so a parked retry can never starve
    // behind producers that keep refilling freed slots (issue #3637).
    auto& overflow = worker.requeue_overflow;
    // Read the clock only when a parked slice needs it, not on every pass.
    uint64_t pass_ts = 0;
    auto now = [&pass_ts] {
        if (!pass_ts) pass_ts = getCurrentTimeInNano();
        return pass_ts;
    };
    for (int prio = PRIO_HIGH; prio < kNumPriorityLevels; ++prio) {
        if (shared_quota && !shared_quota->canSend(prio)) continue;
        for (auto it = overflow.begin();
             it != overflow.end() &&
             (deadline_bw_arbitration_ || new_slices < slice_budget);) {
            // A parked slice still waiting for background setup must not
            // stop this lane from draining its queue.
            if (it->first == prio &&
                (!it->second.first->not_before_ts ||
                 it->second.first->not_before_ts <= now())) {
                new_slices += it->second.num_slices;
                result.push_back(it->second);
                it = overflow.erase(it);
            } else {
                ++it;
            }
        }
        if (!result.empty()) break;
        if (deadline_bw_arbitration_) {
            worker.queues[prio].pop(result);
        } else {
            // Prepare one QP window, then post and return to CQ polling. Do
            // not wait for a full window when the producer has less ready.
            while (new_slices < slice_budget) {
                auto list = worker.queues[prio].pop();
                if (!list.num_slices) break;
                new_slices += list.num_slices;
                result.push_back(list);
            }
        }
        if (!result.empty()) break;
    }

    bool found_work = !result.empty();
    bool has_last_path = false;
    PostPath last_path{};
    std::vector<RdmaSlice*>* last_path_vec = nullptr;
    // A round of one slice has nothing to share its route with.
    size_t round_slices = 0;
    for (const auto& slice_list : result) round_slices += slice_list.num_slices;
    worker.route_memo.active = round_slices > 1;
    // One device choice for the round's slices: the load each device had
    // when the round began, plus what the round itself placed.
    if (device_selector_ && round_slices > 1)
        device_selector_->beginRound(worker.sel_round);
    for (auto& slice_list : result) {
        if (slice_list.num_slices == 0) continue;
        auto slice = slice_list.first;
        for (int id = 0; id < slice_list.num_slices; ++id) {
            auto* next_slice = slice->next;
            if (dropUnpostableSlice(worker, slice)) {
                slice = next_slice;
                continue;
            }
            bool pending = false;
            if (slice->not_before_ts) {
                if (slice->not_before_ts > now())
                    pending = true;
                else
                    slice->not_before_ts = 0;
            }
            Status status;
            if (!pending) {
                prefetchAfter(slice);
                status = generatePostPath(slice, &pending);
            }
            if (pending) {
                // Its peer's descriptor is being fetched in the background.
                // Put it back instead of waiting here, which would hold up
                // every other slice on this lane.
                if (!slice->not_before_ts)
                    slice->not_before_ts = now() + kPendingRetryNs;
                cancelSliceProbe(slice);
                submitFromTick(worker, slice);
                slice = next_slice;
                continue;
            }
            if (!status.ok()) {
                VLOG(1) << "Failed to generate post path for slice " << slice
                        << ": " << status.ToString();
                LOG_EVERY_N(ERROR, 10000)
                    << "Failed to generate post path for slice " << slice
                    << ": " << status.ToString();
                // generatePostPath may have armed a probe/trial via admit()
                // before a later validation failed (e.g. rkey out of bounds).
                // The slice never reaches the wire, so roll back the admission
                // or the rail is permanently blocked (Half-Open).
                cancelSliceProbe(slice);
                releaseSliceQuota(slice, getCurrentTimeInNano());
                // Count first: resolving the slice lets the batch be freed.
                discountFromOwner(worker, slice);
                updateSliceStatus(slice, slice->task->cancel_requested.load(
                                             std::memory_order_acquire)
                                             ? CANCELED
                                             : FAILED);
            } else if (dropUnpostableSlice(worker, slice)) {
                slice = next_slice;
                continue;
            } else {
                PostPath path{
                    .local_device_id = slice->source_dev_id,
                    .remote_segment_id = slice->task->request.target_id,
                    .remote_device_id = slice->target_dev_id};
                if (!has_last_path || !(path == last_path)) {
                    last_path = path;
                    last_path_vec = &worker.requests[path];
                    has_last_path = true;
                }
                if (slice->retry_count > 0) worker.has_retried_requests = true;
                last_path_vec->push_back(slice);
            }
            slice = next_slice;
        }
    }
    // Release the round's snapshot pins; the next round resolves afresh.
    if (worker.route_memo.active) {
        worker.route_memo.active = false;
        if (worker.route_memo.valid) worker.route_memo.clear();
    }
    // Settle the round's charges before anything is posted.
    if (worker.sel_round.active()) device_selector_->endRound(worker.sel_round);

    const uint64_t pre_unpostable_epoch = unpostableEpoch();
    if (worker.clean_unpostable_epoch != pre_unpostable_epoch) {
        for (auto& entry : worker.requests) {
            if (!entry.second.empty())
                pruneUnpostableSlices(worker, entry.second);
        }
        worker.clean_unpostable_epoch = pre_unpostable_epoch;
    }

    for (auto& entry : worker.requests) {
        auto& path = entry.first;
        auto& slices = entry.second;
        if (slices.empty()) continue;
        // Re-check before posting when a retried slice is queued (another
        // lane's timeout sweep could resolve it before incrementing the epoch)
        // or when a cancel/timeout arrived while posting an earlier path.
        if (worker.has_retried_requests ||
            unpostableEpoch() != worker.clean_unpostable_epoch) {
            pruneUnpostableSlices(worker, slices);
            if (slices.empty()) continue;
        }
        bool pending = false;
        uint64_t retry_at = 0;
        // The front slice stands for all of them: finding the oldest would
        // read every slice waiting for this path, in every round.
        auto endpoint =
            getEndpoint(path, pending, slices.front()->enqueue_ts, retry_at);
        if (!endpoint) {
            std::vector<RdmaSlice*> clone;
            slices.swap(clone);
            for (auto slice : clone) {
                if (dropUnpostableSlice(worker, slice)) {
                    continue;
                }
                // Waiting for a background descriptor fetch or endpoint
                // setup is not a failed attempt. A failed one is held, and
                // no new attempt starts until the hold ends: count it once
                // and keep the slice out until then, so that each retry the
                // slice spends is a real attempt, as when the worker
                // connected inline.
                uint64_t not_before = 0;
                if (pending) {
                    not_before = now() + kPendingRetryNs;
                } else {
                    slice->retry_count++;
                    not_before = retry_at;
                }
                releaseSliceQuota(slice, getCurrentTimeInNano());
                if (slice->retry_count >=
                    transport_->params_->workers.max_retry_count) {
                    VLOG(1)
                        << "Slice " << slice << " failed: retry count exceeded";
                    LOG_EVERY_N(WARNING, 100)
                        << "Slice " << slice << " failed: retry count exceeded";
                    // No endpoint was obtained, so the admitted probe/trial
                    // never reached the wire. Roll back its ownership before
                    // recording the terminal endpoint failure.
                    cancelSliceProbe(slice);
                    disableEndpoint(slice);
                    discountFromOwner(worker, slice);
                    updateSliceStatus(slice, FAILED);
                } else {
                    // The re-submit moves the count to the lane it lands on.
                    // No endpoint was obtained, so this slice never reached the
                    // wire on the rail admit() selected: clear any probe/trial
                    // it armed so the rail is not stranded.
                    cancelSliceProbe(slice);
                    slice->not_before_ts = not_before;
                    submitFromTick(worker, slice);
                }
            }
            continue;
        }

        // RFC #2792 (opt-in): these slices all contend for one NIC path
        // (local NIC -> remote NIC). submitSlices posts as many as the QP
        // budget allows and returns num_submitted; the rest wait for the next
        // round. Ordering by deadline urgency here means a flow about to miss
        // its deadline claims the shared NIC's QP slots ahead of looser flows.
        // Default (deadline_bw_arbitration_ == false) leaves order untouched,
        // so behavior is byte-identical to today's FIFO / equal split.
        if (deadline_bw_arbitration_) {
            orderByDeadline(slices, path.local_device_id,
                            getCurrentTimeInNano());
        }

        // Everything a completion's poller must find is written before the
        // work request can reach the wire: with a shared queue pair another
        // lane may poll the completion before submitSlices returns, and a
        // poller that finds no posted device on the slice would leave the
        // device's backlog holding these bytes for good.
        const uint64_t post_ts = getCurrentTimeInNano();
        auto& post_charge = worker.post_charge;
        post_charge.active = device_selector_ != nullptr;
        post_charge.dev = path.local_device_id;
        post_charge.bytes = 0;
        post_charge.ts = post_ts;
        int num_submitted = endpoint->submitSlices(
            slices, tl_wid,
            [&](RdmaSlice* posted) { markPosted(worker, posted, post_ts); },
            [&]() { flushPostCharge(worker); });
        // Nothing is left unless submitSlices() returned before posting.
        flushPostCharge(worker);
        post_charge.active = false;
        int first_failed = num_submitted;
        for (int id = 0; id < num_submitted; ++id) {
            if (slices[id]->failed) {
                first_failed = id;
                break;
            }
        }
        // A partial post can leave an accepted prefix with no signaled tail.
        // Retire this local QP so ERR flushes every accepted WR; this local
        // posting failure must not be recorded as a failed rail.
        if (first_failed > 0 && first_failed < num_submitted &&
            !slices[first_failed - 1]->completion_signaled &&
            path.local_device_id >= 0 &&
            path.local_device_id <
                static_cast<int>(transport_->context_set_.size())) {
            auto* context =
                transport_->context_set_[path.local_device_id].get();
            if (context && context->endpointStore())
                context->endpointStore()->remove(endpoint.get());
        }
        for (int id = first_failed; id < num_submitted; ++id) {
            auto slice = slices[id];
            if (!slice->failed) continue;
            // Rejected by the hardware: it never went on the wire, so take
            // back what the hook put in place.
            eraseInflightSet(worker, slice);
            releaseSliceQuota(slice, post_ts);
            if (slice->task->cancel_requested.load(std::memory_order_acquire)) {
                // Canceled after admit() armed a probe/trial and HW rejected
                // the post: roll back the admission.
                cancelSliceProbe(slice);
                discountFromOwner(worker, slice);
                updateSliceStatus(slice, CANCELED);
                continue;
            }
            slice->retry_count++;
            if (slice->retry_count >=
                transport_->params_->workers.max_retry_count) {
                LOG(WARNING)
                    << "Slice " << slice << " failed: retry count exceeded";
                // This attempt never reached the wire, including its final
                // retry, so it cannot complete the probe it admitted.
                cancelSliceProbe(slice);
                discountFromOwner(worker, slice);
                updateSliceStatus(slice, FAILED);
            } else {
                // Rejected by hardware before reaching the wire: clear any
                // probe/trial admit() armed on the selected rail.
                cancelSliceProbe(slice);
                submitFromTick(worker, slice);
            }
        }

        if (num_submitted) {
            found_work = true;
            slices.erase(slices.begin(), slices.begin() + num_submitted);
        }
    }
    if (worker.has_retried_requests) {
        bool any_remaining = false;
        for (const auto& entry : worker.requests) {
            if (!entry.second.empty()) {
                any_remaining = true;
                break;
            }
        }
        if (!any_remaining) worker.has_retried_requests = false;
    }
    return found_work;
}

void Workers::promoteTimedOutRequests(WorkerContext& worker) {
    uint64_t current_ts = getCurrentTimeInNano();
    if (current_ts < worker.next_promotion_check_ns) return;

    // Set next check time (1ms from now)
    worker.next_promotion_check_ns = current_ts + 1000000ull;

    // Drain one level, promote the entries the policy selects to `to`, and put
    // the rest back on `from` in their original order. Returns true if anything
    // was promoted (used to preserve the historical "one level per tick" stop).
    auto promote_level = [&](int from, int to) -> bool {
        std::vector<RdmaSliceList> drained;
        worker.queues[from].pop(drained);
        if (drained.empty()) return false;

        // The worker must never block on its own queue: a full target parks
        // the entry in requeue_overflow and the next tick retries (issue
        // #3637). Parked entries stay counted as inflight throughout.
        auto requeue = [&](int target, RdmaSliceList& slice_list) {
            if (!worker.queues[target].try_push(slice_list)) {
                worker.requeue_overflow.emplace_back(target, slice_list);
            }
        };

        std::vector<uint64_t> enqueue_ts;
        enqueue_ts.reserve(drained.size());
        for (auto& slice_list : drained) {
            auto* slice = slice_list.first;
            enqueue_ts.push_back(slice ? slice->enqueue_ts : 0);
        }

        PromotionDecision decision =
            priority_promotion_per_entry_
                ? DecidePromotionPerEntry(enqueue_ts, current_ts,
                                          priority_promotion_timeout_ns_)
                : DecidePromotionHeadOnly(enqueue_ts, current_ts,
                                          priority_promotion_timeout_ns_);

        if (!decision.promoted_any()) {
            for (auto& slice_list : drained) requeue(from, slice_list);
            return false;
        }

        std::vector<bool> promote(drained.size(), false);
        for (size_t idx : decision.promote_indices) {
            if (idx < drained.size()) promote[idx] = true;
        }
        for (size_t i = 0; i < drained.size(); ++i) {
            requeue(promote[i] ? to : from, drained[i]);
        }
        return true;
    };

    // Check MEDIUM -> HIGH promotion. Preserve the historical behavior of
    // handling at most one level per tick when the head-only policy is active;
    // with per-entry promotion, both levels are considered each tick so a
    // starving LOW entry is not stalled behind an unrelated MEDIUM promotion.
    bool promoted_medium = promote_level(PRIO_MEDIUM, PRIO_HIGH);
    if (promoted_medium && !priority_promotion_per_entry_) return;

    // Check LOW -> MEDIUM promotion
    promote_level(PRIO_LOW, PRIO_MEDIUM);
}

void Workers::expireTimedOutSlices(WorkerContext& worker, uint64_t now_ns) {
    drainReclaimed(worker);
    std::vector<RdmaSlice*> slice_to_remove;
    // Erasing from this lane's set has to wait until the loop below is done
    // with it; slices belonging to another lane are handed over instead.
    // One captured reference keeps the std::function inside its small-buffer
    // storage, so a sweep does not allocate.
    struct Sweep {
        Workers* self;
        WorkerContext* worker;
        uint64_t now_ns;
        std::vector<RdmaSlice*>* deferred;
    } sweep{this, &worker, now_ns, &slice_to_remove};
    auto retire = [&sweep](RdmaSlice* swept) {
        sweep.self->retireSweptSlice(*sweep.worker, swept, sweep.now_ns,
                                     sweep.deferred);
    };
    for (auto& slice : worker.inflight_slice_set) {
        if (slice->word != PENDING) {
            // Terminal but still counted here: an endpoint teardown cancels
            // whatever is queued on it without going through a sweep, so
            // nothing has given this lane its slice back. Do it now, or the
            // charge, the NIC's posted bytes and this lane's count carry it
            // for the life of the process.
            retire(slice);
            continue;
        }
        if (now_ns - slice->enqueue_ts > slice_timeout_ns_) {
            auto ep = slice->ep_weak_ptr.lock();
            LOG(WARNING) << "Slice " << slice
                         << " failed: transfer timeout (software)";
            // Resolve the task and return its selector charge now, but keep
            // WR/CQ reservations until polling drains them. The QP's ERR
            // transition can produce flush CQEs on a CQ shared by endpoints.
            if (!ep) {
                // The endpoint is already gone, so no CQE can arrive to release
                // this slice's probe ownership.
                cancelSliceProbe(slice);
                retire(slice);
                updateSliceStatus(slice, TIMEOUT);
                noteUnpostableEvent();
                continue;
            }
            auto num_slices = ep->markPrefix(slice, TIMEOUT, retire);
            if (num_slices > 0) {
                bool retired = false;
                if (slice->source_dev_id >= 0 &&
                    slice->source_dev_id <
                        static_cast<int>(transport_->context_set_.size())) {
                    auto* context =
                        transport_->context_set_[slice->source_dev_id].get();
                    if (context && context->endpointStore()) {
                        retired =
                            context->endpointStore()->remove(ep.get()) == 0;
                    }
                }
                if (!retired) ep->beginDestroy();
            }
            if (num_slices == 0) {
                // A neighbour's retry already popped it off the queue pair
                // and discounted it there, so only its charge and its set
                // entry are still outstanding.
                releaseSliceQuota(slice, now_ns);
                if (routeSetRemoval(worker, slice))
                    slice_to_remove.push_back(slice);
                updateSliceStatus(slice, TIMEOUT);
            }
            noteUnpostableEvent();
        }
    }
    for (auto& slice : slice_to_remove) eraseInflightSet(worker, slice);
}

void Workers::handleCompletion(WorkerContext& worker, RdmaContext& context,
                               const ibv_wc& wc, uint64_t poll_ts,
                               bool last_in_pass, bool queue_already_drained,
                               bool completion_owed) {
    auto slice = (RdmaSlice*)wc.wr_id;
    // The completion this post owed, paid back only once this handler is
    // done with the slice. Paying it on entry is not enough: acknowledge()
    // further down publishes the terminal status the caller is waiting for,
    // so the batch can be freed, and the slice with it, while the lines
    // after it still read the slice. Above zero, freeSubBatch() hands the
    // slice to the orphan list instead of the slab and the reaper leaves it
    // there.
    struct CompletionPaid {
        RdmaSlice* slice;
        bool owed;
        ~CompletionPaid() {
            if (owed)
                slice->completions_owed.fetch_sub(1, std::memory_order_acq_rel);
        }
    } completion_paid{slice, completion_owed};
    // What the acknowledge callbacks below need, behind one reference so
    // the std::function stays in its small-buffer storage (no allocation
    // per completion).
    struct Sweep {
        Workers* self;
        WorkerContext* worker;
        uint64_t now_ns;
    } sweep{this, &worker, static_cast<uint64_t>(poll_ts)};
    // The lane that enqueued this slice owns its set entry; with a
    // shared queue pair that is not necessarily this one.
    if (routeSetRemoval(worker, slice)) eraseInflightSet(worker, slice);
    auto ep = slice->ep_weak_ptr.lock();
    double enqueue_lat = (slice->submit_ts - slice->enqueue_ts) / 1000.0;
    double inflight_lat = (poll_ts - slice->submit_ts) / 1000.0;
    // The selection EWMA learns only from a successful transfer, and only
    // from this attempt's own post->completion time (#3511): the time since
    // first enqueue folds in queueing and earlier failed attempts on other
    // NICs. A failed or flushed work request, or a slice another path has
    // already resolved, contributes no sample and only returns its charge.
    const bool ewma_sample =
        ep && slice->word == PENDING && wc.status == IBV_WC_SUCCESS;
    const double sample_lat_sec =
        ewma_sample ? (poll_ts - slice->submit_ts) / 1e9 : 0.0;
    const int dev_id = slice->source_dev_id;
    const uint64_t moved = slice->length;
    releaseSliceQuotaInPass(worker, slice, poll_ts, sample_lat_sec);
    // The pass's releases are all in before its transmit sample below.
    if (last_in_pass && worker.release_run.active) settleReleases(worker);
    // The transmit estimate is metered from bytes completed over the time
    // the NIC spent busy, so it needs the release above to have taken this
    // slice out of the backlog first -- that is what closes the stretch.
    // Only successful bytes moved on the wire.
    if (device_selector_) {
        if (wc.status == IBV_WC_SUCCESS) {
            device_selector_->noteCompleted(dev_id, moved);
            // Only once the whole poll pass has been counted. Every work
            // request it reaps carries the same timestamp, so a sample taken
            // partway through would end its interval at that timestamp while
            // leaving the rest of the pass's bytes to the next one -- which
            // then gets them for free. The estimate is an average of
            // per-interval rates, so the short interval that is paid twice
            // and the long one that is paid once do not cancel: at 2 GB/s
            // with sixteen-deep polling that read 8% high.
            if (last_in_pass)
                device_selector_->maybeSampleTransmit(dev_id, poll_ts);
        } else {
            // The bytes of a failed or flushed work request never moved, but
            // the stretch the NIC held it for did. Start over here rather
            // than divide that time into whatever completes next.
            device_selector_->resetTransmitMeter(dev_id);
        }
    }
    if (slice->word != PENDING) {
        // Resolved before its completion was polled -- swept off the queue
        // pair by a neighbour, timed out, or cancelled by a teardown. A
        // timeout leaves the WR queued so its flush CQE can release the WR
        // and CQ reservations. A prefix already drained by asyncPollCq has
        // already paid those reservations back.
        // If this was the probe owner's late completion, release only its
        // token; a stale/unrelated slice cannot clear another trial.
        cancelSliceProbe(slice);
        if (ep && !queue_already_drained) {
            const auto retired =
                ep->acknowledge(slice, slice->word, [&sweep](RdmaSlice* swept) {
                    sweep.self->retireSweptSlice(*sweep.worker, swept,
                                                 sweep.now_ns, nullptr);
                });
            if (retired == 0) discountFromOwner(worker, slice);
        } else {
            discountFromOwner(worker, slice);
        }
        return;
    }
    if (!ep) {
        // The endpoint can disappear before its completion is polled. This
        // slice cannot resolve its probe through normal endpoint handling.
        cancelSliceProbe(slice);
        updateSliceStatus(slice, FAILED);
        discountFromOwner(worker, slice);
        return;
    }
    if (wc.status != IBV_WC_SUCCESS) {
        const bool flush_error = wc.status == IBV_WC_WR_FLUSH_ERR;
        auto handleEndpointError = [&] {
            if (flush_error) {
                cancelSliceProbe(slice);
                ep->resetConnection("QP flush completion");
            } else {
                disableEndpoint(slice);
            }
        };
        if (!flush_error) {
            // TE handles them automatically
            LOG(INFO) << "Detected error WQE for slice " << slice
                      << " (opcode: " << slice->task->request.opcode
                      << ", source_addr: " << (void*)slice->source_addr
                      << ", dest_addr: " << (void*)slice->target_addr
                      << ", length: " << slice->length
                      << ", local_nic: " << context.name()
                      << "): " << ibv_wc_status_str(wc.status);
        }
        // GPUDirect reachability learning: a protection/access error
        // on a GPU buffer means the chosen NIC cannot P2P-DMA to that
        // GPU (ibv_reg_mr succeeded but the PCIe path is unusable).
        // Record it so selection avoids that NIC and converges onto a
        // reachable rail instead of exhausting retries. The local side
        // (source NIC -> source GPU) surfaces as LOC_PROT; the remote
        // side (target NIC -> target GPU) as REM_ACCESS or, for a
        // remote GDR-read failure, REM_OP (observed on strict fabrics).
        bool local_gdr_err = (wc.status == IBV_WC_LOC_PROT_ERR);
        bool remote_gdr_err = (wc.status == IBV_WC_REM_ACCESS_ERR ||
                               wc.status == IBV_WC_REM_OP_ERR);
        if (local_gdr_err && slice->source_gpu_ordinal >= 0 &&
            !slice->source_nic_name.empty()) {
            GdrReachability::instance().reportLocalFailure(
                slice->source_nic_name, slice->source_gpu_ordinal);
        } else if (remote_gdr_err && slice->target_gpu_ordinal >= 0 &&
                   !slice->target_nic_name.empty() &&
                   slice->target_machine_id) {
            GdrReachability::instance().reportRemoteFailure(
                *slice->target_machine_id, slice->target_nic_name,
                slice->target_gpu_ordinal);
        }
        slice->retry_count++;
        if (slice->retry_count >=
            transport_->params_->workers.max_retry_count) {
            LOG(WARNING) << "Slice " << slice
                         << " failed: retry count exceeded";
            if (queue_already_drained) {
                retireSweptSlice(worker, slice, poll_ts, nullptr);
                updateSliceStatus(slice, FAILED);
            } else {
                ep->acknowledge(slice, FAILED, [&sweep](RdmaSlice* swept) {
                    sweep.self->retireSweptSlice(*sweep.worker, swept,
                                                 sweep.now_ns, nullptr);
                });
            }
            handleEndpointError();
        } else {
            // Popped but still in flight: their work requests are
            // live and their completions are still coming, so only
            // the owning lane's count stops tracking them here.
            if (queue_already_drained) {
                discountFromOwner(worker, slice);
            } else {
                ep->acknowledge(slice, PENDING, [&](RdmaSlice* swept) {
                    discountFromOwner(worker, swept);
                });
            }
            handleEndpointError();
            if (slice->task->cancel_requested.load(std::memory_order_acquire)) {
                updateSliceStatus(slice, CANCELED);
            } else {
                submitFromTick(worker, slice);
            }
        }
    } else {
        if (queue_already_drained) {
            retireSweptSlice(worker, slice, poll_ts, nullptr,
                             /*bytes_moved=*/true);
            updateSliceStatus(slice, COMPLETED);
        } else {
            ep->acknowledge(slice, COMPLETED, [&sweep](RdmaSlice* swept) {
                sweep.self->retireSweptSlice(*sweep.worker, swept, sweep.now_ns,
                                             nullptr,
                                             /*bytes_moved=*/true);
            });
        }
        // A successful GPU transfer re-admits any learned GDR
        // unreachability for the (GPU, NIC) pair(s) it used, so a
        // transient exclusion (or a recovered path) heals. Skipped
        // entirely until something has actually been excluded.
        if (GdrReachability::hasAnyExclusion()) {
            auto& gdr = GdrReachability::instance();
            if (slice->source_gpu_ordinal >= 0 &&
                !slice->source_nic_name.empty())
                gdr.reportLocalSuccess(slice->source_nic_name,
                                       slice->source_gpu_ordinal);
            if (slice->target_gpu_ordinal >= 0 &&
                !slice->target_nic_name.empty() && slice->target_machine_id)
                gdr.reportRemoteSuccess(*slice->target_machine_id,
                                        slice->target_nic_name,
                                        slice->target_gpu_ordinal);
        }
        // A successful transfer proves this rail is healthy; clear
        // any accumulated error count so a previously-cooled-down
        // rail can be used again without waiting for the full
        // cooldown to expire. The monitor pointer is resolved once
        // in generatePostPath, so no map lookup is needed here.
        const auto probe_token =
            slice->rail_probe_token.load(std::memory_order_relaxed) != 0
                ? slice->rail_probe_token.exchange(0, std::memory_order_acq_rel)
                : 0;
        if (auto rail = slice->rail_monitor; rail && rail->ready())
            rail->markRecovered(slice->source_dev_id, slice->target_dev_id,
                                probe_token);
        if (transport_->params_->workers.show_latency_info) {
            worker.perf.inflight_lat.add(inflight_lat);
            worker.perf.enqueue_lat.add(enqueue_lat);
        }
    }
}

bool Workers::asyncPollCq() {
    auto& worker = worker_context_[tl_wid];
    constexpr size_t kPollCount = 256;
    int num_contexts = (int)transport_->context_set_.size();
    int num_cq_list = transport_->params_->device.num_cq_list;

    drainReclaimed(worker);
    // The scan visits every slice this lane has in flight, for a timeout of
    // seconds, so it does not belong in every poll.
    const uint64_t scan_ts = getCurrentTimeInNano();
    if (scan_ts >= worker.next_expiry_scan_ns) {
        expireTimedOutSlices(worker, scan_ts);
        worker.next_expiry_scan_ns =
            scan_ts + std::min(kExpiryScanIntervalNs, slice_timeout_ns_ / 8);
    }

    const bool use_prefix = transport_->params_->endpoint.signal_interval > 1;
    const bool show_lat = transport_->params_->workers.show_latency_info;
    const int self_lane = laneIndex(worker);
    bool found_work = false;

    for (int index = 0; index < num_contexts; index++) {
        auto& context = transport_->context_set_[index];
        auto cq = context->cq(tl_wid % num_cq_list);
        if (!cq) continue;  // inert context for a non-RDMA or failed NIC
        ibv_wc wc[kPollCount];
        int nr_poll = cq->poll(kPollCount, wc);
        if (nr_poll <= 0) continue;
        found_work = true;
        auto poll_ts = getCurrentTimeInNano();
        // The pass's selector releases, settled per device.
        auto& release_run = worker.release_run;
        release_run.active = device_selector_ != nullptr && nr_poll > 0;
        release_run.now_ns = poll_ts;

        if (!use_prefix) {
            // Fast path: batch consecutive IBV_WC_SUCCESS CQEs targeting the
            // same (endpoint, qp_index) so endpoint/QP locks, quota release,
            // inflight_slices decrements, and selector byte accounting run once
            // per run instead of once per CQE.
            struct Sweep {
                Workers* self;
                WorkerContext* worker;
                uint64_t now_ns;
            } sweep{this, &worker, static_cast<uint64_t>(poll_ts)};
            auto on_swept = [&sweep](RdmaSlice* swept) {
                sweep.self->retireSweptSlice(*sweep.worker, swept, sweep.now_ns,
                                             nullptr, /*bytes_moved=*/true);
            };
            const bool has_gdr_exclusions = GdrReachability::hasAnyExclusion();

            std::shared_ptr<RdmaEndPoint> cached_ep;
            RdmaSlice* run_slices[kPollCount];
            uint8_t run_transitioned[kPollCount];
            size_t run_count = 0;
            int run_qp = -1;
            int64_t local_discounted = 0;
            int moved_dev = -1;
            uint64_t moved_bytes = 0;
            int last_success_dev = -1;

            auto flush_moved = [&]() {
                // The run's selector releases go first, as
                // releaseSliceQuota() releases a slice before its bytes
                // count as completed.
                if (release_run.active) settleReleases(worker);
                if (device_selector_ && moved_bytes > 0 && moved_dev >= 0) {
                    device_selector_->noteCompleted(moved_dev, moved_bytes);
                }
                moved_bytes = 0;
                moved_dev = -1;
            };
            auto flush_run = [&]() {
                if (run_count == 0) return;
                if (local_discounted > 0) {
                    worker.inflight_slices.fetch_sub(local_discounted);
                    local_discounted = 0;
                }
                flush_moved();
                cached_ep->acknowledgeBatch(run_qp, run_slices, run_count,
                                            COMPLETED, on_swept,
                                            run_transitioned);
                // Run post-ack recovery/probe handling while completions_owed
                // still pins each slice alive, then pay completions_owed last.
                // Slices without a probe token all tell their rail the same,
                // so the first one speaks for those that follow on that rail.
                const RailMonitor* told_rail = nullptr;
                int told_source = -1, told_target = -1;
                for (size_t j = 0; j < run_count; ++j) {
                    RdmaSlice* s = run_slices[j];
                    if (routeSetRemoval(worker, s)) {
                        if (run_transitioned[j]) {
                            eraseInflightSetTerminal(worker, s);
                        } else {
                            eraseInflightSet(worker, s);
                        }
                    }
                    if (run_transitioned[j]) {
                        if (has_gdr_exclusions) {
                            auto& gdr = GdrReachability::instance();
                            if (s->source_gpu_ordinal >= 0 &&
                                !s->source_nic_name.empty())
                                gdr.reportLocalSuccess(s->source_nic_name,
                                                       s->source_gpu_ordinal);
                            if (s->target_gpu_ordinal >= 0 &&
                                !s->target_nic_name.empty() &&
                                s->target_machine_id)
                                gdr.reportRemoteSuccess(*s->target_machine_id,
                                                        s->target_nic_name,
                                                        s->target_gpu_ordinal);
                        }
                        const auto probe_token =
                            s->rail_probe_token.load(
                                std::memory_order_relaxed) != 0
                                ? s->rail_probe_token.exchange(
                                      0, std::memory_order_acq_rel)
                                : 0;
                        auto* rail = s->rail_monitor.get();
                        const bool told = probe_token == 0 &&
                                          rail == told_rail &&
                                          s->source_dev_id == told_source &&
                                          s->target_dev_id == told_target;
                        if (rail && !told && rail->ready()) {
                            rail->markRecovered(s->source_dev_id,
                                                s->target_dev_id, probe_token);
                            told_rail = rail;
                            told_source = s->source_dev_id;
                            told_target = s->target_dev_id;
                        }
                        if (show_lat) {
                            worker.perf.inflight_lat.add(
                                (poll_ts - s->submit_ts) / 1000.0);
                            worker.perf.enqueue_lat.add(
                                (s->submit_ts - s->enqueue_ts) / 1000.0);
                        }
                    } else {
                        cancelSliceProbe(s);
                    }
                    s->completions_owed.fetch_sub(1, std::memory_order_acq_rel);
                }
                run_count = 0;
                run_qp = -1;
            };

            for (int i = 0; i < nr_poll; ++i) {
                const auto& raw = wc[i];
                auto* slice = reinterpret_cast<RdmaSlice*>(raw.wr_id);
                // Require completions_owed == 1 so a retried slice with
                // multiple live WRs falls back to handleCompletion() and cannot
                // appear twice in the same batched run.
                if (raw.status == IBV_WC_SUCCESS && slice &&
                    __atomic_load_n(&slice->word, __ATOMIC_ACQUIRE) ==
                        PENDING &&
                    slice->completions_owed.load(std::memory_order_relaxed) ==
                        1) {
                    // Compares control blocks (ABA-free and lock-free) instead
                    // of raw endpoint addresses so a late CQE from a destroyed
                    // endpoint cannot alias a new one at the same address.
                    const bool same_ep =
                        cached_ep && slice->ep_weak_ptr.refersTo(cached_ep);
                    if (!same_ep) {
                        flush_run();
                        cached_ep = slice->ep_weak_ptr.lock();
                    }
                    if (cached_ep) {
                        const int qp_idx = slice->qp_index;
                        if (run_count > 0 && qp_idx != run_qp) {
                            flush_run();
                        }
                        run_qp = qp_idx;

                        const double sample_lat_sec =
                            (poll_ts - slice->submit_ts) / 1e9;
                        const int dev_id = slice->source_dev_id;
                        const uint64_t len = slice->length;
                        if (device_selector_) {
                            if (dev_id != moved_dev) {
                                flush_moved();
                                moved_dev = dev_id;
                            }
                            moved_bytes += len;
                            last_success_dev = dev_id;
                        }
                        // After the device check above, so a slice is
                        // settled with the rest of its device's run.
                        releaseSliceQuotaInPass(worker, slice, poll_ts,
                                                sample_lat_sec);
                        const int lane = slice->counted_lane.exchange(
                            -1, std::memory_order_acq_rel);
                        if (lane == self_lane) {
                            ++local_discounted;
                        } else if (lane >= 0) {
                            const bool known =
                                worker_context_ && lane < (int)num_workers_;
                            (known ? worker_context_[lane] : worker)
                                .inflight_slices.fetch_sub(1);
                        }
                        run_slices[run_count++] = slice;
                        continue;
                    }
                }
                flush_run();
                last_success_dev = -1;
                handleCompletion(worker, *context, raw, poll_ts,
                                 i + 1 == nr_poll);
            }
            flush_run();
            if (release_run.active) {
                settleReleases(worker);
                release_run.active = false;
            }
            if (device_selector_ && last_success_dev >= 0) {
                device_selector_->maybeSampleTransmit(last_success_dev,
                                                      poll_ts);
            }
            continue;
        }

        thread_local std::vector<RdmaSlice*> completion_prefix;
        if (completion_prefix.capacity() <
            static_cast<size_t>(transport_->params_->endpoint.max_qp_wr))
            completion_prefix.reserve(transport_->params_->endpoint.max_qp_wr);
        for (int i = 0; i < nr_poll; ++i) {
            const auto& raw = wc[i];

            auto* tail = reinterpret_cast<RdmaSlice*>(raw.wr_id);
            auto ep = tail ? tail->ep_weak_ptr.lock() : nullptr;
            if (!ep || !ep->collectCompletionPrefix(tail, completion_prefix)) {
                handleCompletion(worker, *context, raw, poll_ts,
                                 i + 1 == nr_poll);
                continue;
            }
            for (size_t index = 0; index < completion_prefix.size(); ++index) {
                auto logical = raw;
                logical.wr_id =
                    reinterpret_cast<uint64_t>(completion_prefix[index]);
                // A regular completion identifies its tail, so earlier WRs
                // in its ordered SQ prefix completed successfully. A flush
                // completion instead applies to every outstanding WR in the
                // prefix because the QP entered ERR before they completed.
                if (raw.status != IBV_WC_WR_FLUSH_ERR &&
                    index + 1 != completion_prefix.size())
                    logical.status = IBV_WC_SUCCESS;
                handleCompletion(
                    worker, *context, logical, poll_ts,
                    i + 1 == nr_poll && index + 1 == completion_prefix.size(),
                    true, true);
            }
        }
        if (release_run.active) {
            settleReleases(worker);
            release_run.active = false;
        }
    }
    return found_work;
}

void Workers::showLatencyInfo() {
    auto& worker = worker_context_[tl_wid];
    LOG(INFO) << "[W" << tl_wid << "] enqueue count "
              << worker.perf.enqueue_lat.count() << " avg "
              << worker.perf.enqueue_lat.avg() << " p99 "
              << worker.perf.enqueue_lat.p99() << " p999 "
              << worker.perf.enqueue_lat.p999();
    LOG(INFO) << "[W" << tl_wid << "] submit count "
              << worker.perf.inflight_lat.count() << " avg "
              << worker.perf.inflight_lat.avg() << " p99 "
              << worker.perf.inflight_lat.p99() << " p999 "
              << worker.perf.inflight_lat.p999();
    worker.perf.enqueue_lat.clear();
    worker.perf.inflight_lat.clear();
}

void Workers::workerThread(int thread_id) {
    bindToSocket(thread_id % numa_num_configured_nodes());
    tl_wid = thread_id;
    auto& worker = worker_context_[thread_id];

    uint64_t grace_ts = 0;
    uint64_t last_perf_logging_ts = 0;
    IdleYield idle_yield;
    while (running_) {
        auto current_ts = getCurrentTimeInNano();
        auto inflight_slices =
            worker.inflight_slices.load(std::memory_order_relaxed);
        if (inflight_slices ||
            current_ts - grace_ts <
                transport_->params_->workers.grace_period_ns) {
            const bool posted = asyncPostSend();
            const bool completed = asyncPollCq();
            if (inflight_slices) grace_ts = current_ts;
            if (posted || completed)
                idle_yield.onProgress(current_ts);
            else
                idle_yield.onIdle(current_ts);
            const static uint64_t ONE_SECOND = 1000000000;
            if (transport_->params_->workers.show_latency_info &&
                current_ts - last_perf_logging_ts > ONE_SECOND) {
                showLatencyInfo();
                last_perf_logging_ts = current_ts;
            }
        } else {
            drainReclaimed(worker);
            std::unique_lock<std::mutex> lock(worker.mutex);
            worker.in_suspend = true;
            worker.cv.wait(lock, [&]() -> bool {
                return !running_ ||
                       worker.inflight_slices.load(std::memory_order_acquire) >
                           0 ||
                       worker.reclaim_pending.load(std::memory_order_acquire);
            });
            worker.in_suspend = false;
            lock.unlock();
            drainReclaimed(worker);
        }
    }
}

int Workers::handleContextEvents(int dev_id,
                                 std::shared_ptr<RdmaContext>& context) {
    // The async fd is non-blocking and edge-triggered
    // (joinNonblockingPollList), and ibv_get_async_event() dequeues one record
    // per call, so every queued event has to be consumed here: epoll only
    // reports readiness again once a *new* event arrives. Bursts are routine
    // (IBV_EVENT_COMM_EST fires once per connection), and a PORT_ACTIVE
    // stranded behind one keeps the context paused until some unrelated event
    // happens to release it -- which may be never.
    while (true) {
        ibv_async_event event;
        errno = 0;
        if (ibv_get_async_event(context->nativeContext(), &event) < 0) {
            if (errno == EAGAIN || errno == EWOULDBLOCK) return 0;  // drained
            if (errno == EINTR) continue;
            PLOG(ERROR) << "ibv_get_async_event for context "
                        << context->name();
            return -1;
        }
        if (event.event_type == IBV_EVENT_COMM_EST) {
            VLOG(1) << "Received context async event "
                    << ibv_event_type_str(event.event_type) << " for context "
                    << context->name();
        } else {
            LOG(WARNING) << "Received context async event "
                         << ibv_event_type_str(event.event_type)
                         << " for context " << context->name();
        }
        applyContextEvent(dev_id, *context, event);
        ibv_ack_async_event(&event);
    }
}

void Workers::applyContextEvent(int dev_id, RdmaContext& context,
                                const ibv_async_event& event) {
    // Switched as an int, not as the enum: kIbvEventDeviceSpeedChange is not
    // an enumerator on older headers, and the default below already covers
    // every event this does not act on.
    switch (static_cast<int>(event.event_type)) {
        case IBV_EVENT_QP_FATAL:
        case IBV_EVENT_WQ_FATAL: {
            auto endpoint = (RdmaEndPoint*)event.element.qp->qp_context;
            context.endpointStore()->remove(endpoint);
            break;
        }
        case IBV_EVENT_CQ_ERR:
            if (context.status() != RdmaContext::DEVICE_ENABLED) {
                LOG(WARNING) << "Action: ignore CQ error for " << context.name()
                             << " in state " << context.status();
                break;
            }
            context.pause();
            context.resume();
            LOG(WARNING) << "Action: " << context.name() << " restarted";
            break;
        case IBV_EVENT_DEVICE_FATAL:
            // Device-scoped: every port is gone.
            context.pause();
            device_selector_->setDeviceAvailable(dev_id, false);
            LOG(WARNING) << "Action: " << context.name() << " down";
            break;
        case IBV_EVENT_PORT_ERR:
        case IBV_EVENT_PORT_ACTIVE: {
            if (event.element.port_num != context.portNum()) {
                LOG(INFO) << context.name() << ": ignoring "
                          << ibv_event_type_str(event.event_type)
                          << " for port " << event.element.port_num
                          << " (this context uses port "
                          << static_cast<int>(context.portNum()) << ")";
                break;
            }
            if (event.event_type == IBV_EVENT_PORT_ERR) {
                context.pause();
                // Out of selection and out of the aggregate until the port
                // returns; its EWMA cannot learn anything while no traffic
                // flows.
                device_selector_->setDeviceAvailable(dev_id, false);
                LOG(WARNING) << "Action: " << context.name() << " down";
            } else if (activateContext(dev_id, context)) {
                LOG(WARNING) << "Action: " << context.name() << " up";
            }
            break;
        }
        case IBV_EVENT_GID_CHANGE:
        case IBV_EVENT_LID_CHANGE: {
            if (event.element.port_num != context.portNum()) {
                LOG(INFO) << context.name() << ": ignoring "
                          << ibv_event_type_str(event.event_type)
                          << " for port " << event.element.port_num
                          << " (this context uses port "
                          << static_cast<int>(context.portNum()) << ")";
                break;
            }
            if (activateContext(dev_id, context)) {
                LOG(WARNING)
                    << "Action: " << context.name() << " refreshed after "
                    << ibv_event_type_str(event.event_type);
            }
            break;
        }
        case kIbvEventDeviceSpeedChange:
            // A port speed changed without a link flap (e.g. a VF over LAG
            // losing a PF). Device-level, so the event names no port; each
            // context opens exactly one, so re-query that one. See
            // kIbvEventDeviceSpeedChange for why this is not behind an
            // #ifdef on the header's enumerator.
            refreshLinkSpeed(dev_id, context);
            break;
        default:
            break;
    }
}

RdmaAddressRefreshResult Workers::refreshAddress(RdmaContext& context) {
    RdmaAddressSnapshot previous;
    RdmaAddressSnapshot current;
    auto result = context.refreshAddress(&previous, &current);
    if (result == RdmaAddressRefreshResult::CHANGED) {
        LOG(WARNING) << "Refreshed RDMA address for " << context.name()
                     << ": LID " << previous.lid << " -> " << current.lid
                     << ", GID[" << previous.gid_index << "] " << previous.gid
                     << " -> GID[" << current.gid_index << "] " << current.gid;
    } else if (result == RdmaAddressRefreshResult::UNCHANGED) {
        VLOG(1) << "RDMA address for " << context.name() << " is unchanged";
    }
    return result;
}

bool Workers::activateContext(int dev_id, RdmaContext& context) {
    // Stop new work from selecting this NIC while its address generation is
    // being replaced. Incoming bootstrap also rejects paused contexts.
    if (context.pause() != 0 ||
        context.status() != RdmaContext::DEVICE_PAUSED) {
        if (device_selector_)
            device_selector_->setDeviceAvailable(dev_id, false);
        LOG(WARNING) << "Action: " << context.name()
                     << " cannot refresh RDMA address from context state "
                     << context.status();
        return false;
    }
    if (device_selector_) device_selector_->setDeviceAvailable(dev_id, false);

    auto result = refreshAddress(context);
    if (result == RdmaAddressRefreshResult::FAILED) {
        LOG(WARNING) << "Action: " << context.name()
                     << " remains down because its RDMA address could not be "
                        "refreshed";
        return false;
    }

    // resume() evicts every endpoint built with the previous address before
    // the NIC becomes selectable again. This is deliberately conservative for
    // a spurious change event whose queried value is unchanged.
    if (context.resume() != 0) return false;
    // The link may have renegotiated while down: re-seed before the device
    // becomes selectable so no worker scores it on the old rate.
    refreshLinkSpeed(dev_id, context);
    if (device_selector_) device_selector_->setDeviceAvailable(dev_id, true);
    return true;
}

void Workers::refreshLinkSpeed(int dev_id, RdmaContext& context) {
    if (!device_selector_) return;
    const double before = context.linkSpeedGbps();
    if (context.refreshPortAttributes() != 0) return;  // already logged
    const double after = context.linkSpeedGbps();
    // Both values decode from the same integer encodings, so exact
    // comparison is meaningful. A speed that can no longer be read (0)
    // counts as a change: setDeviceBandwidth() then falls back to the
    // configured default and warns, the same as at startup.
    if (after == before) return;
    LOG(WARNING) << context.name() << " link speed " << before << " -> "
                 << after << " Gbps ("
                 << (context.effectiveSpeedKnown() ? "effective speed"
                                                   : "encoded rate")
                 << "), re-seeding its bandwidth estimate";
    device_selector_->setDeviceBandwidth(dev_id, after);
}

void Workers::reclaimEndpoints() {
    for (auto& context : transport_->context_set_) {
        // Inert contexts never built an endpoint store.
        auto store = context->endpointStore();
        if (store) store->reclaim();
    }
}

void Workers::resumePausedContexts() {
    for (size_t dev_id = 0; dev_id < transport_->context_set_.size();
         ++dev_id) {
        auto& context = transport_->context_set_[dev_id];
        // Only a paused context is waiting for a recovery event; this also
        // filters out inert slots, which never leave DEVICE_UNINIT.
        if (!context || context->status() != RdmaContext::DEVICE_PAUSED)
            continue;
        ibv_port_state state;
        if (context->queryPortState(&state) != 0) continue;  // already logged
        // Only a fully active port carries traffic. Intermediate states
        // (INIT/ARMED/ACTIVE_DEFER) mean the link is still settling, so leave
        // the context paused and re-check on the next tick.
        if (state != IBV_PORT_ACTIVE) continue;
        LOG(WARNING) << "Action: " << context->name()
                     << " up (port reports ACTIVE without an "
                        "IBV_EVENT_PORT_ACTIVE event)";
        activateContext(static_cast<int>(dev_id), *context);
    }
}

void Workers::monitorThread() {
    // Track time for periodic endpoint reclaim (1 Hz heartbeat)
    auto last_reclaim_time = std::chrono::steady_clock::now();

    while (running_) {
        // Periodic endpoint reclaim: runs every 1 second to drain waiting_list_
        // Under failure load, insertions stall but endpoints still need cleanup
        auto current_time = std::chrono::steady_clock::now();
        auto time_since_last_reclaim =
            std::chrono::duration_cast<std::chrono::milliseconds>(
                current_time - last_reclaim_time)
                .count();

        if (time_since_last_reclaim >= 1000) {  // 1 second = 1000 ms
            reclaimEndpoints();
            // An endpoint destroyed above settles its orphans right here.
            transport_->reapOrphanSlices(/*on_tick=*/true);
            // Safety net for a recovery event that never reached us.
            resumePausedContexts();
            last_reclaim_time = current_time;
        }

        for (size_t dev_id = 0; dev_id < transport_->context_set_.size();
             ++dev_id) {
            auto& context = transport_->context_set_[dev_id];
            struct epoll_event event;
            if (context->eventFd() < 0) continue;
            int num_events = epoll_wait(context->eventFd(), &event, 1, 100);
            if (num_events < 0) {
                PLOG(ERROR) << "epoll_wait()";
                continue;
            }
            if (num_events == 0) continue;
            if (!(event.events & EPOLLIN)) continue;
            if (event.data.fd == context->nativeContext()->async_fd)
                handleContextEvents(static_cast<int>(dev_id), context);
        }
    }
}

Status Workers::getRouteHint(RouteHint& hint, SegmentID segment_id,
                             uint64_t addr, uint64_t length, bool* pending,
                             uint64_t fresh_since) {
    auto& segment_manager = transport_->metadata_->segmentManager();
    auto resolve = [&](SegmentDesc* segment) {
        hint.segment = segment;
        hint.buffer = segment->findBuffer(addr, length);
        if (!hint.buffer)
            return Status::NeedsRefreshCache(
                "No matched buffer in given address range" LOC_MARK);

        if (hint.segment->type != SegmentType::Memory)
            return Status::NeedsRefreshCache(
                "Segment type not memory" LOC_MARK);
        return Status::OK();
    };
    if (pending) {
        CHECK_STATUS(segment_manager.withCachedSegmentNoWait(
            segment_id, hint.pin, *pending, fresh_since, resolve));
    } else {
        CHECK_STATUS(
            segment_manager.withCachedSegment(segment_id, hint.pin, resolve));
    }

    hint.topo = &std::get<MemorySegmentDesc>(hint.segment->detail).topology;
    std::string location = hint.buffer->location;
    if (!hint.buffer->regions.empty()) {
        size_t offset = hint.buffer->addr;
        size_t best_overlap = 0;
        size_t target_start = addr;
        size_t target_end = addr + length;
        for (auto& entry : hint.buffer->regions) {
            size_t region_start = offset;
            size_t region_end = offset + entry.size;
            size_t overlap_start = std::max(region_start, target_start);
            size_t overlap_end = std::min(region_end, target_end);
            size_t overlap = (overlap_end > overlap_start)
                                 ? (overlap_end - overlap_start)
                                 : 0;
            if (overlap > best_overlap) {
                best_overlap = overlap;
                location = entry.location;
            }
            offset += entry.size;
        }
    }
    auto mem_id = hint.topo->getMemId(location);
    if (mem_id < 0) mem_id = hint.topo->getMemId(kWildcardLocation);
    hint.topo_entry = hint.topo->getMemEntry(mem_id);
    if (!hint.topo_entry)
        return Status::DeviceNotFound(
            "Unknown memory topology location" LOC_MARK);
    hint.location = std::move(location);
    return Status::OK();
}

uint64_t Workers::allocationDeviceMask(const RouteHint& source,
                                       const RouteHint& target) {
    const auto& machine = target.segment->machine_id;
    const bool same_machine = source.segment->machine_id == machine;
    {
        std::shared_lock<std::shared_mutex> guard(allocation_rails_mutex_);
        auto it = allocation_rails_.find(machine);
        if (it != allocation_rails_.end() &&
            it->second->local() == source.topo &&
            it->second->remote() == target.topo)
            return it->second->localDeviceMask(*target.topo_entry,
                                               same_machine);
    }
    std::unique_lock<std::shared_mutex> guard(allocation_rails_mutex_);
    auto& rail = getOrCreateRail(allocation_rails_, machine);
    // No admission state or per-worker configuration is needed in this cache.
    rail.load(std::shared_ptr<const Topology>(source.pin, source.topo),
              std::shared_ptr<const Topology>(target.pin, target.topo),
              rail_topo_json_);
    return rail.localDeviceMask(*target.topo_entry, same_machine);
}

Status Workers::allocateDevices(const Request& request, uint32_t num_slices,
                                uint64_t slice_bytes, uint64_t device_mask,
                                std::vector<int>& slice_dev_ids) {
    slice_dev_ids.clear();
    RouteHint source, target;
    CHECK_STATUS(getRouteHint(source, LOCAL_SEGMENT_ID,
                              reinterpret_cast<uint64_t>(request.source),
                              request.length));
    CHECK_STATUS(getRouteHint(target, request.target_id, request.target_offset,
                              request.length));
    // A whole-request location is chosen by largest overlap. It cannot stand
    // in for every slice when coalesced memory has different locations. Keep
    // those requests on the per-slice path, before charging any allocation.
    auto uniform_location = [&](const RouteHint& hint, uint64_t addr) {
        uint64_t offset = hint.buffer->addr;
        for (const auto& region : hint.buffer->regions) {
            if (offset < addr + request.length && addr < offset + region.size &&
                region.location != hint.location)
                return false;
            offset += region.size;
        }
        return true;
    };
    if (!uniform_location(source, reinterpret_cast<uint64_t>(request.source)) ||
        !uniform_location(target, request.target_offset))
        return Status::OK();
    device_mask &= allocationDeviceMask(source, target);
    return device_selector_->allocate(request.length, num_slices, slice_bytes,
                                      source.topo_entry->name, slice_dev_ids,
                                      request.priority, device_mask);
}

int Workers::getDeviceRank(const RouteHint& hint, int device_id) {
    for (size_t rank = 0; rank < Topology::DevicePriorityRanks; ++rank) {
        auto& list = hint.topo_entry->device_list[rank];
        for (auto& entry : list)
            if (entry == device_id) return rank;
    }
    return -1;
}

Status Workers::selectOptimalDevice(RouteHint& source, RouteHint& target,
                                    RdmaSlice* slice) {
    auto& worker = worker_context_[tl_wid];
    auto& worker_rail = worker.rails[target.segment->machine_id];
    auto& rail = *worker_rail.monitor;
    if (!rail.ready() || source.topo != rail.local() ||
        target.topo != rail.remote())
        CHECK_STATUS(
            rail.load(std::shared_ptr<const Topology>(source.pin, source.topo),
                      std::shared_ptr<const Topology>(target.pin, target.topo),
                      rail_topo_json_, transport_->conf_.get()));
    if (slice->source_dev_id < 0) {
        const uint64_t device_mask =
            slice->task->device_mask &
            rail.localDeviceMask(
                *target.topo_entry,
                source.segment->machine_id == target.segment->machine_id);
        if (!worker.sel_round.active() ||
            !device_selector_->allocateInRound(
                worker.sel_round, source.topo_entry, slice->length,
                slice->priority, device_mask, slice->source_dev_id))
            CHECK_STATUS(device_selector_->allocate(
                slice->length, source.topo_entry->name, slice->source_dev_id,
                slice->priority, device_mask));
        slice->charged_dev = slice->source_dev_id;
    }

    if (slice->source_dev_id < 0)
        return Status::DeviceNotFound(
            "No device could access the slice memory region" LOC_MARK);

    // Use the same-name direct rail and skip the memory-tier check. Without
    // a same-name peer, keep the existing selection path.
    bool affinity_pinned = false;
    if (dest_device_affinity_) {
        int direct = rail.directRemoteDevice(slice->source_dev_id);
        if (direct >= 0) {
            slice->target_dev_id = direct;
            affinity_pinned = true;
        } else if (!affinity_miss_warned_.exchange(true)) {
            // The switch only pins a rail when both ends have a NIC with the
            // same name. Say so once instead of silently falling back, which
            // otherwise looks like the switch did nothing.
            const auto* local_nic =
                source.topo->getNicEntry(slice->source_dev_id);
            LOG(WARNING) << "MC_ENABLE_DEST_DEVICE_AFFINITY is set, but peer "
                         << target.segment->machine_id << " has no NIC named "
                         << (local_nic ? local_nic->name : "<unknown>")
                         << " that matches local NIC; keeping the normal "
                            "selection path";
        }
    }
    if (!affinity_pinned && slice->target_dev_id < 0) {
        int mapped_dev_id = rail.findBestRemoteDevice(
            slice->source_dev_id, target.topo_entry->numa_node);
        // A receiver NIC outside the target's closest rank DMAs into GPU
        // memory across the host bridge; at line rate that triggers PFC.
        const bool closest_tier_only =
            device_selector_->getSchedulingParams().closest_tier_only;
        for (size_t rank = 0; rank < Topology::DevicePriorityRanks; ++rank) {
            const auto& list = target.topo_entry->device_list[rank];
            if (list.empty()) continue;
            if (std::find(list.begin(), list.end(), mapped_dev_id) !=
                list.end()) {
                slice->target_dev_id = mapped_dev_id;
                break;
            }
            if (closest_tier_only) break;
        }
    }

    if (slice->target_dev_id < 0) {
        for (size_t rank = 0; rank < Topology::DevicePriorityRanks; ++rank) {
            const auto& list = target.topo_entry->device_list[rank];
            if (list.empty()) continue;
            size_t start = SimpleRandom::Get().next(list.size());
            slice->target_dev_id = list[start];
            // Prefer a same-NUMA peer NIC; do not fail if none exist.
            if (strictLocalNuma()) {
                for (size_t i = 0; i < list.size(); ++i) {
                    int tdev = list[(start + i) % list.size()];
                    if (!target.topo->isCrossNuma(*target.topo_entry, tdev)) {
                        slice->target_dev_id = tdev;
                        break;
                    }
                }
            }
            break;
        }
    }
    /*
    if (slice->target_dev_id < 0) {
        int mapped_dev_id = rail.findBestRemoteDevice(
            slice->source_dev_id, target.topo_entry->numa_node);
        for (size_t rank = 0; rank < Topology::DevicePriorityRanks; ++rank) {
            auto &list = target.topo_entry->device_list[rank];
            if (list.empty()) continue;
            auto it = std::find(list.begin(), list.end(), mapped_dev_id);
            if (it != list.end()) {
                slice->target_dev_id = mapped_dev_id;
                break;
            }
            slice->target_dev_id = list[SimpleRandom::Get().next(list.size())];
            break;
        }
    }
    */

    if (slice->target_dev_id < 0)
        return Status::DeviceNotFound(
            "No device could access the slice memory region" LOC_MARK);

    // Proactively steer away from a NIC/GPU pair already known to be
    // GPUDirect-unreachable (learned from earlier completion errors) so we
    // never post to a dead rail; the fallback path re-selects a reachable one.
    // Reactive learning in asyncPollCq still covers pairs not yet observed.
    bool gdr_excluded = false;
    if (GdrReachability::hasAnyExclusion()) {
        LocationParser s(source.location), d(target.location);
        const int src_gpu = gdrOrdinal(s);
        const int dst_gpu = gdrOrdinal(d);
        gdr_excluded = gdrPairExcluded(source, target, slice->source_dev_id,
                                       slice->target_dev_id, src_gpu, dst_gpu);
    }

    uint64_t probe_token = 0;
    if (gdr_excluded ||
        !rail.admit(slice->source_dev_id, slice->target_dev_id, probe_token)) {
        VLOG(1) << "Optimal device pair not available: source_dev_id "
                << slice->source_dev_id << ", target_dev_id "
                << slice->target_dev_id;
        LOG_EVERY_N(WARNING, 10000)
            << "Optimal device pair not available: source_dev_id "
            << slice->source_dev_id << ", target_dev_id "
            << slice->target_dev_id;
        // Stay on the pinned NIC instead of falling back to another rail.
        if (affinity_pinned) {
            return Status::DeviceNotFound(
                "Same-name remote NIC is not available" LOC_MARK);
        }
        return selectFallbackDevice(source, target, slice);
    }

    // A retry released its charge before coming back here. allocate() does
    // not run again when the local NIC is already chosen, so recharge the
    // device this attempt will actually use. The first attempt already set
    // charged_dev, and rechargeSlice is a no-op in that case.
    rechargeSlice(slice, slice->source_dev_id);
    slice->rail_monitor = worker_rail.forSlice();
    slice->rail_probe_token = probe_token;
    return Status::OK();
}

bool Workers::strictLocalNuma() const {
    return device_selector_ &&
           device_selector_->getSchedulingParams().strict_local_numa;
}

int Workers::getDeviceByFlatIndex(const RouteHint& hint, size_t flat_idx) {
    for (size_t rank = 0; rank < Topology::DevicePriorityRanks; ++rank) {
        auto& list = hint.topo_entry->device_list[rank];
        if (flat_idx < list.size()) return list[flat_idx];
        flat_idx -= list.size();
    }
    return -1;
}

bool Workers::gdrPairExcluded(const RouteHint& source, const RouteHint& target,
                              int sdev, int tdev, int src_gpu, int dst_gpu) {
    auto& gdr = GdrReachability::instance();
    if (src_gpu >= 0) {
        const auto* lnic = source.topo->getNicEntry(sdev);
        if (lnic && !gdr.localReachable(lnic->name, src_gpu)) return true;
    }
    // Target-GPU reachability applies whether or not the peer is remote: on a
    // same-host transfer the "remote" GPU is still a physical GPU some NICs
    // cannot P2P to. The failure is reported under the (target machine_id, nic,
    // gpu) key either way, so the check is keyed consistently.
    if (dst_gpu >= 0) {
        const auto* rnic = target.topo->getNicEntry(tdev);
        if (rnic && !gdr.remoteReachable(target.segment->machine_id, rnic->name,
                                         dst_gpu))
            return true;
    }
    return false;
}

Status Workers::selectFallbackDevice(RouteHint& source, RouteHint& target,
                                     RdmaSlice* slice) {
    // Mirrors selectOptimalDevice: a rare WARNING sample so a sustained
    // fallback storm is visible without flooding; VLOG(1) for debugging.
    VLOG(1) << "fallback device selection for slice " << slice;
    LOG_EVERY_N(WARNING, 10000)
        << "fallback device selection for slice " << slice;
    bool same_machine =
        (source.segment->machine_id == target.segment->machine_id);

    // GPUDirect reachability filtering (only when something has been learned).
    bool gdr_learned = GdrReachability::hasAnyExclusion();
    int src_gpu = -1, dst_gpu = -1;
    if (gdr_learned) {
        LocationParser s(source.location), d(target.location);
        src_gpu = gdrOrdinal(s);
        dst_gpu = gdrOrdinal(d);
    }

    size_t src_total = 0;
    for (size_t srank = 0; srank < Topology::DevicePriorityRanks; ++srank)
        src_total += source.topo_entry->device_list[srank].size();

    size_t dst_total = 0;
    for (size_t trank = 0; trank < Topology::DevicePriorityRanks; ++trank)
        dst_total += target.topo_entry->device_list[trank].size();

    size_t total_combos = src_total * dst_total;
    if (total_combos == 0)
        return Status::DeviceNotFound("No available path" LOC_MARK);

    // Rotate through source/target combinations with wraparound, resuming just
    // past the pair this slice tried last (last_fallback_idx, seeded to -1 so
    // the first fallback starts at flat index 0). This keeps a retry from
    // immediately re-picking the same path -- a non-GDR failure would otherwise
    // burn the whole retry budget on one path before RailMonitor's error
    // threshold excludes it -- while still preferring higher-priority pairs:
    // getDeviceByFlatIndex walks the per-GPU priority-ranked NIC list, so flat
    // index 0 is (source PIX NIC, target PIX NIC), the ideal GPUDirect-capable
    // pair. Rail-down and GDR-excluded pairs are skipped, so the scan converges
    // onto a reachable rail instead of exhausting retries.
    auto& worker = worker_context_[tl_wid];
    auto* worker_rail =
        same_machine ? nullptr : &worker.rails[target.segment->machine_id];
    auto* rail_mon = worker_rail ? worker_rail->monitor.get() : nullptr;
    if (rail_mon && (!rail_mon->ready() || source.topo != rail_mon->local() ||
                     target.topo != rail_mon->remote())) {
        CHECK_STATUS(rail_mon->load(
            std::shared_ptr<const Topology>(source.pin, source.topo),
            std::shared_ptr<const Topology>(target.pin, target.topo),
            rail_topo_json_, transport_->conf_.get()));
    }
    size_t start =
        static_cast<size_t>(slice->last_fallback_idx + 1) % total_combos;
    const uint64_t device_mask = slice->task->device_mask;
    for (size_t k = 0; k < total_combos; ++k) {
        size_t idx = (start + k) % total_combos;
        size_t src_idx = idx / dst_total;
        size_t dst_idx = idx % dst_total;
        int sdev = getDeviceByFlatIndex(source, src_idx);
        int tdev = getDeviceByFlatIndex(target, dst_idx);
        if (sdev < 0 || sdev >= 64 || (device_mask & (1ULL << sdev)) == 0)
            continue;
        if (strictLocalNuma() &&
            source.topo->isCrossNuma(*source.topo_entry, sdev))
            continue;
        // Skip NICs that cannot GPUDirect-DMA to the source/target GPU.
        // Checked BEFORE admit() so a probe/trial is never armed on a rail
        // that GDR will reject -- arming then discarding would orphan the
        // in-flight flag and strand the rail.
        if (!same_machine && gdr_learned &&
            gdrPairExcluded(source, target, sdev, tdev, src_gpu, dst_gpu))
            continue;
        uint64_t probe_token = 0;
        bool reachable = same_machine
                             ? (sdev == tdev)  // loopback is safe
                             : rail_mon->admit(sdev, tdev, probe_token);

        if (reachable) {
            // A retry gets here after the failure path returned the slice's
            // charge, so charge the device this attempt will actually use:
            // otherwise the NIC's inflight bytes miss it and its completion
            // teaches neither bandwidth estimate.
            rechargeSlice(slice, sdev);
            slice->source_dev_id = sdev;
            slice->target_dev_id = tdev;
            if (worker_rail) slice->rail_monitor = worker_rail->forSlice();
            slice->rail_probe_token = probe_token;
            // Keys are assigned by generatePostPath() once the device pair is
            // settled.
            slice->last_fallback_idx = static_cast<int>(idx);
            return Status::OK();
        }
    }

    return Status::DeviceNotFound("No available path" LOC_MARK);
}

Status Workers::generatePostPath(RdmaSlice* slice, bool* pending) {
    // Retries acquire a fresh admission. Do not carry an earlier attempt's
    // ownership token across route resolution or fallback selection.
    slice->rail_monitor.reset();
    slice->rail_probe_token = 0;
    // Within one posting round, consecutive slices usually come from the same
    // local buffer and go to the same remote buffer, so their route hints are
    // identical. Resolve them once per round: the memo keeps the pinned
    // snapshots and is used only while both buffers have a single location
    // and no other buffer overlaps them, which is exactly when getRouteHint()
    // would return the same hints.
    auto& memo = worker_context_[tl_wid].route_memo;
    const uint64_t source_addr = (uint64_t)slice->source_addr;
    const uint64_t target_addr = (uint64_t)slice->target_addr;
    const uint64_t length = slice->length;
    auto target_id = slice->task->request.target_id;
    RouteHint fresh_source, fresh_target;
    RouteHint* source_ptr = &fresh_source;
    RouteHint* target_ptr = &fresh_target;
    bool from_memo = false;
    if (memo.active && memo.valid && memo.target_id == target_id &&
        rangeWithin(source_addr, length, memo.source_begin, memo.source_end) &&
        rangeWithin(target_addr, length, memo.target_begin, memo.target_end)) {
        source_ptr = &memo.source;
        target_ptr = &memo.target;
        from_memo = true;
    } else {
        // A fresh lookup replaces what the memo held: its buffers become the
        // memo below, or the memo stays empty. A later slice of this round is
        // never served hints older than the last lookup.
        if (memo.valid) memo.clear();
        CHECK_STATUS(
            getRouteHint(fresh_source, LOCAL_SEGMENT_ID, source_addr, length));
        CHECK_STATUS(getRouteHint(fresh_target, target_id, target_addr, length,
                                  pending, slice->enqueue_ts));
        if (memo.active && fresh_source.buffer->regions.empty() &&
            fresh_target.buffer->regions.empty() &&
            soleBuffer(fresh_source.segment, fresh_source.buffer) &&
            soleBuffer(fresh_target.segment, fresh_target.buffer)) {
            memo.target_id = target_id;
            memo.source_begin = fresh_source.buffer->addr;
            memo.source_end =
                fresh_source.buffer->addr + fresh_source.buffer->length;
            memo.target_begin = fresh_target.buffer->addr;
            memo.target_end =
                fresh_target.buffer->addr + fresh_target.buffer->length;
            LocationParser s(fresh_source.location), d(fresh_target.location);
            memo.source_gpu_ordinal = gdrOrdinal(s);
            memo.target_gpu_ordinal = gdrOrdinal(d);
            memo.source = std::move(fresh_source);
            memo.target = std::move(fresh_target);
            memo.valid = true;
            source_ptr = &memo.source;
            target_ptr = &memo.target;
            from_memo = true;
        }
    }
    RouteHint& source = *source_ptr;
    RouteHint& target = *target_ptr;

    // Stay on the optimal path for a retry only when this local NIC is
    // actually pinned to a same-name peer. The affinity switch alone must
    // not stop the original rotation.
    bool same_name_pinned = false;
    if (slice->retry_count != 0 && dest_device_affinity_ &&
        slice->source_dev_id >= 0 && target.segment) {
        auto& worker = worker_context_[tl_wid];
        auto& rail = worker.rails[target.segment->machine_id].monitor;
        if (!rail->ready() || source.topo != rail->local() ||
            target.topo != rail->remote()) {
            CHECK_STATUS(rail->load(
                std::shared_ptr<const Topology>(source.pin, source.topo),
                std::shared_ptr<const Topology>(target.pin, target.topo),
                rail_topo_json_, transport_->conf_.get()));
        }
        same_name_pinned = rail->directRemoteDevice(slice->source_dev_id) >= 0;
    }
    if (slice->retry_count == 0 || same_name_pinned)
        CHECK_STATUS(selectOptimalDevice(source, target, slice));
    else
        CHECK_STATUS(selectFallbackDevice(source, target, slice));
    // Cache the RailMonitor pointer as soon as select* succeeds, BEFORE the
    // rkey bounds check below: select* may have armed a probe/trial via
    // admit(), and any later failure (rkey out of bounds, a pre-wire cancel)
    // must be able to cancel only this slice's token. Assigning this after the
    // check left rail_monitor null on the OOB path, stranding a Half-Open
    // trial.
    // select* has usually set it already; look it up only if not.
    if (!slice->rail_monitor)
        slice->rail_monitor = worker_context_[tl_wid]
                                  .rails[target.segment->machine_id]
                                  .forSlice();
    // Keys are NicID-indexed. A peer running an older build publishes a
    // compacted rkey vector, so a NicID from its device_list can point past the
    // end; fail the slice instead of reading out of bounds.
    const auto& lkeys = source.buffer->lkey;
    const auto& rkeys = target.buffer->rkey;
    if (slice->source_dev_id < 0 ||
        (size_t)slice->source_dev_id >= lkeys.size() ||
        slice->target_dev_id < 0 ||
        (size_t)slice->target_dev_id >= rkeys.size())
        return Status::DeviceNotFound(
            "Selected device has no registered memory key" LOC_MARK);
    slice->source_lkey = lkeys[slice->source_dev_id];
    slice->target_rkey = rkeys[slice->target_dev_id];
    // Copy identifiers for GPUDirect reachability learning in asyncPollCq.
    // RouteHint pins the metadata snapshot only through this call; completion
    // handling may happen after the segment publishes a replacement snapshot.
    {
        if (from_memo) {
            slice->source_gpu_ordinal = memo.source_gpu_ordinal;
            slice->target_gpu_ordinal = memo.target_gpu_ordinal;
        } else {
            LocationParser s(source.location), d(target.location);
            slice->source_gpu_ordinal = gdrOrdinal(s);
            slice->target_gpu_ordinal = gdrOrdinal(d);
        }
        // Only GPU sides are ever reported, so host memory copies nothing.
        if (slice->source_gpu_ordinal >= 0) {
            const auto* lnic = source.topo->getNicEntry(slice->source_dev_id);
            slice->source_nic_name = lnic ? lnic->name : "";
        }
        if (slice->target_gpu_ordinal >= 0) {
            const auto* rnic = target.topo->getNicEntry(slice->target_dev_id);
            slice->target_nic_name = rnic ? rnic->name : "";
            slice->target_machine_id =
                internMachineId(target.segment->machine_id);
        }
    }
    if (transport_->params_->log_slice_affinity) {
        const auto* local_nic = source.topo->getNicEntry(slice->source_dev_id);
        const auto* remote_nic = target.topo->getNicEntry(slice->target_dev_id);
        VLOG(1) << "RDMA slice affinity: source_location=" << source.location
                << ", target_location=" << target.location
                << ", local_device_name="
                << (local_nic ? local_nic->name : "<unknown>")
                << ", peer_device_name="
                << (remote_nic ? remote_nic->name : "<unknown>")
                << ", target_id=" << slice->task->request.target_id
                << ", source_addr=" << static_cast<void*>(slice->source_addr)
                << ", dest_addr=" << reinterpret_cast<void*>(slice->target_addr)
                << ", length=" << slice->length
                << ", retry_count=" << slice->retry_count;
    }
    return Status::OK();
}
}  // namespace tent
}  // namespace mooncake
