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

#ifndef TENT_WORKERS_H
#define TENT_WORKERS_H

#include <future>
#include <memory>
#include <queue>
#include <shared_mutex>
#include <thread>
#include <unordered_set>
#include <unordered_map>
#include <vector>
#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <deque>
#include <numeric>

#include "context.h"
#include "quota.h"
#include "rail_monitor.h"
#include "tent/common/utils/os.h"
#include "tent/common/concurrent/bounded_mpsc_queue.h"
#include "tent/common/types.h"

namespace mooncake {
namespace tent {

class RdmaTransport;
class DeviceSelector;

// IBV_EVENT_DEVICE_SPEED_CHANGE: a port speed changed without a link flap
// (a VF over LAG losing a PF, say). Newer rdma-core names it; the async
// event ABI is append-only, so an older header means only that the
// enumerator is missing, never that the kernel cannot raise the event.
// Naming it here keeps the branch that handles it -- and its test --
// compiled everywhere, so an old userspace on a new kernel still reacts.
inline constexpr int kIbvEventDeviceSpeedChange = 20;  // after WQ_FATAL (19)
#ifdef HAVE_IBV_EVENT_DEVICE_SPEED_CHANGE
// A build against a header that names it pins the value above.
static_assert(kIbvEventDeviceSpeedChange == IBV_EVENT_DEVICE_SPEED_CHANGE,
              "verbs async-event values are append-only; update the fallback");
#endif

class Workers {
    friend class RdmaTransportTestPeer;

   public:
    static constexpr size_t kCapacity = 1024 * 8;
    using BoundedSliceQueue = BoundedMPSCQueue<RdmaSliceList, kCapacity>;

   public:
    Workers(RdmaTransport* transport);

    ~Workers();

    Status start();

    Status stop();

    // Stop accepting new submits and wait until every worker's inflight
    // count hits 0. Workers keep polling CQ so in-flight GPUDirect writes
    // can complete. timeout_ns bounds the wait so teardown cannot hang.
    static constexpr uint64_t kDefaultQuiesceTimeoutNs = 10000000000ull;
    Status quiesce(uint64_t timeout_ns = kDefaultQuiesceTimeoutNs);

    Status submit(RdmaSlice* slice);

    Status submit(RdmaSliceList& slice_list, int worker_id = -1);

    int64_t inflightSlices(int worker_id) const;

    Status cancel(RdmaTask* task);

    DeviceSelector* getDeviceSelector() const { return device_selector_.get(); }

    // Submit-side allocation with pinned peer metadata. An empty result leaves
    // allocation to each worker slice (e.g. a request spans memory locations).
    Status allocateDevices(const Request& request, uint32_t num_slices,
                           uint64_t slice_bytes, uint64_t device_mask,
                           std::vector<int>& slice_dev_ids);

   private:
    using Task = std::function<void()>;
    struct WorkerContext;

    void workerThread(int thread_id);

    // One pass over the lane's send queue and one over its completion queues.
    // Return whether the pass found anything to do.
    bool asyncPostSend();

    bool asyncPollCq();

    // Resolve one completion: give back what the slice's lane accounts for,
    // feed the transmit meter, and either finish, retry or fail it. Split
    // from asyncPollCq so a test can drive it with a synthesized ibv_wc.
    // `last_in_pass` is true for the final work completion of a poll pass:
    // the meter is only offered a sample there, so an interval never ends
    // partway through a group of completions that share one timestamp.
    void handleCompletion(WorkerContext& worker, RdmaContext& context,
                          const ibv_wc& wc, uint64_t poll_ts,
                          bool last_in_pass = true,
                          bool queue_already_drained = false,
                          bool completion_owed = true);

    // The lane whose inflight_slice_set holds `slice`'s entry, or nullptr
    // when it cannot be resolved (no lane recorded, or the worker array is
    // not up yet).
    WorkerContext* ownerContext(const RdmaSlice* slice);

    // Index of `worker` in the lane array, or -1 when that array is not up
    // yet: the inverse of ownerContext().
    int laneIndex(const WorkerContext& worker) const;

    // Give back everything a slice swept off a queue pair with a terminal
    // status still holds: its selector charge, its place in whichever
    // lane's inflight count has it, and its entry in whichever lane's set.
    // Unless `bytes_moved` (the sweep finished it with COMPLETED and its own
    // completion will credit the bytes), a posted slice also ends a stretch
    // of busy time with nothing to show for it, so the transmit meter
    // starts over. `deferred`, when given, collects the entries `self` is
    // to erase, so the caller can do it after it stops iterating that set.
    void retireSweptSlice(WorkerContext& self, RdmaSlice* slice,
                          uint64_t now_ns, std::vector<RdmaSlice*>* deferred,
                          bool bytes_moved = false);

    // Take `slice` out of whichever lane's inflight count holds it, exactly
    // once (`counted_lane` comes back -1 for everyone after): for a slice
    // popped off a queue pair that is still in flight, for one dropped
    // before it was posted, and for one finished by any path that leaves
    // the count to be settled here. A re-submit needs no prior discount;
    // submitFromTick moves the count itself.
    void discountFromOwner(WorkerContext& self, RdmaSlice* slice);

    // Decide who takes `slice` out of an inflight set. Returns true when the
    // entry is `self`'s to erase -- because `self` holds it, or because
    // nobody else does -- and false when it has been handed to the owning
    // lane's reclaim list instead.
    bool routeSetRemoval(WorkerContext& self, RdmaSlice* slice);

    // Insert/erase a slice from `worker.inflight_slice_set` while keeping
    // `slice->inflight_set_refs` synchronized with actual set membership.
    // `eraseInflightSetTerminal` avoids a locked RMW on the common single-lane
    // completion path once the caller has already won the unique PENDING ->
    // terminal transition so no retry can concurrently insert the slice.
    void insertInflightSet(WorkerContext& worker, RdmaSlice* slice);
    void eraseInflightSet(WorkerContext& worker, RdmaSlice* slice);
    void eraseInflightSetTerminal(WorkerContext& worker, RdmaSlice* slice);

    // Take out the slices other lanes swept on this lane's behalf.
    void drainReclaimed(WorkerContext& worker);

    // This lane's pass over its inflight set: take out what other lanes
    // handed back, retire entries that turned terminal behind its back, and
    // fail every slice that has waited longer than slice_timeout_ns_ since
    // it was enqueued (software timeout). Split from asyncPollCq so it can
    // be driven with a synthetic clock in tests.
    void expireTimedOutSlices(WorkerContext& worker, uint64_t now_ns);

    // Reorder `slices` (all contending for one NIC path) most-urgent-first
    // by predicted MLU, RFC #2792. Split from asyncPostSend so a test can
    // drive it with a live DeviceSelector and no endpoint.
    void orderByDeadline(std::vector<RdmaSlice*>& slices, int dev_id,
                         uint64_t now_ns);

    // Charge `slice` to `dev_id`, moving or establishing the selector's
    // accounting for it. Called when a retry or a fallback settles on a
    // device: a retry's charge was returned by the failure path that
    // re-submitted it, a fallback's still sits on the NIC the allocator
    // picked. A device the selector does not know cannot be charged; the
    // slice then keeps whatever charge it has, so the release still balances.
    void rechargeSlice(RdmaSlice* slice, int dev_id);

    // True when `slice` must not be posted -- the transfer was cancelled, or
    // another lane resolved the slice while it waited for a re-post. Retires
    // it like a sweep would (retireSweptSlice), so the caller can simply
    // skip it.
    bool dropUnpostableSlice(WorkerContext& worker, RdmaSlice* slice);
    void pruneUnpostableSlices(WorkerContext& worker,
                               std::vector<RdmaSlice*>& slices);
    uint64_t unpostableEpoch() const {
        return unpostable_epoch_.load(std::memory_order_acquire);
    }
    void noteUnpostableEvent() {
        unpostable_epoch_.fetch_add(1, std::memory_order_release);
    }

    // Hand back everything the selector accounts for this slice: its
    // allocation charge and, if it reached the hardware, its share of the
    // NIC's posted backlog. `now_ns` closes the NIC's busy stretch when
    // that share was the last of it, so it must come from the same clock as
    // the timestamps the slice was posted with. `latency` is a successful
    // attempt's post->completion time in seconds; 0 = no sample. See
    // DeviceSelector::release.
    void releaseSliceQuota(RdmaSlice* slice, uint64_t now_ns,
                           double latency = 0.0);

    // releaseSliceQuota() for a completion polled in the pass `worker` is
    // running: the slice gives up its devices at once, and its bytes join
    // the pass's release, settled per device by settleReleases().
    void releaseSliceQuotaInPass(WorkerContext& worker, RdmaSlice* slice,
                                 uint64_t now_ns, double latency);
    void settleReleases(WorkerContext& worker);

    // Record that `slice` has reached its source device's hardware. Its
    // submit_ts opens the device's busy stretch when nothing else was
    // posted to it.
    void notePostedSlice(RdmaSlice* slice);

    // What a posting lane writes for a slice the moment it goes on the
    // wire: the post timestamp, the device's posted backlog and the lane's
    // set entry. Runs inside submitSlices, before ibv_post_send, so a
    // completion polled on a shared queue pair finds all three in place.
    void markPosted(WorkerContext& worker, RdmaSlice* slice, uint64_t post_ts);

    // Charge the bytes markPosted() gathered for one submitSlices() call to
    // their device's posted backlog in one step, before the post.
    void flushPostCharge(WorkerContext& worker);

    void monitorThread();

    // 1 Hz heartbeat from monitorThread(): drains every context's retiring
    // endpoints so reclaim is not gated on new insertions, which stall under
    // failure load.
    void reclaimEndpoints();

    // dev_id is the NicID (context_set_ index), which is also the
    // DeviceSelector id, so port events can flip that device's availability.
    // Drains the whole async event queue: the async fd is edge-triggered and
    // ibv_get_async_event() dequeues one record per call, so an event left
    // behind waits for an unrelated later event to release it.
    int handleContextEvents(int dev_id, std::shared_ptr<RdmaContext>& context);

    // The decision half of handleContextEvents, kept apart from
    // ibv_get_async_event/ibv_ack_async_event so a synthesized event can
    // drive it in tests. Port events (PORT_ERR/PORT_ACTIVE) name their port;
    // a device's async fd delivers them for every port of the device, and a
    // context opens exactly one, so events for another port are ignored.
    void applyContextEvent(int dev_id, RdmaContext& context,
                           const ibv_async_event& event);

    // Re-query and publish one context's GID/LID.
    RdmaAddressRefreshResult refreshAddress(RdmaContext& context);

    // Everything a recovered port needs: refresh its address, resume the
    // context, re-seed its bandwidth and make it selectable again. Shared by
    // the IBV_EVENT_PORT_ACTIVE path and by resumePausedContexts(). Returns
    // false when the address cannot be refreshed, keeping the context paused.
    bool activateContext(int dev_id, RdmaContext& context);

    // Re-read the link speed after a port event and re-seed the selector if
    // it changed; a link that returns at the same speed keeps what it
    // learned.
    void refreshLinkSpeed(int dev_id, RdmaContext& context);

    // 1 Hz heartbeat from monitorThread(): safety net for a lost
    // IBV_EVENT_PORT_ACTIVE. Nothing else ever leaves DEVICE_PAUSED, so a
    // context whose recovery event was dropped (edge-triggered fd, event
    // queue overflow, ...) would fail every transfer on that NIC forever.
    // Polls the port state of paused contexts and activates the ones the
    // hardware reports as up.
    void resumePausedContexts();

    // With `pending` (the worker loop), a remote descriptor that is not
    // cached yet is fetched in the background instead of inline: `pending` is
    // set and the slice should be retried. Without it the lookup may block.
    Status generatePostPath(RdmaSlice* slice, bool* pending = nullptr);

   private:
    struct RouteHint {
        // Owning reference to the segment snapshot; keeps all raw pointers
        // below valid for the lifetime of this hint.
        SegmentDescRef pin;
        SegmentDesc* segment;
        BufferDesc* buffer;
        const Topology::MemEntry* topo_entry;
        const Topology* topo;
        std::string location;
    };

    Status getRouteHint(RouteHint& hint, SegmentID segment_id, uint64_t addr,
                        uint64_t length, bool* pending = nullptr,
                        uint64_t fresh_since = 0);

    uint64_t allocationDeviceMask(const RouteHint& source,
                                  const RouteHint& target);

    Status selectOptimalDevice(RouteHint& source, RouteHint& target,
                               RdmaSlice* slice);

    Status selectFallbackDevice(RouteHint& source, RouteHint& target,
                                RdmaSlice* slice);

    int getDeviceByFlatIndex(const RouteHint& hint, size_t flat_idx);

    bool strictLocalNuma() const;

    // True if the (sdev -> tdev) NIC pair is known-unable to GPUDirect-DMA to
    // the source/target GPU (learned from prior completion errors). Used to
    // steer selection away from dead rails before posting.
    bool gdrPairExcluded(const RouteHint& source, const RouteHint& target,
                         int sdev, int tdev, int src_gpu, int dst_gpu);

    int getDeviceRank(const RouteHint& hint, int device_id);

    void showLatencyInfo();

   private:
    RdmaTransport* transport_;
    size_t num_workers_;
    std::thread monitor_;

    std::atomic<bool> running_;
    std::atomic<bool> accepting_submits_{true};

    struct ConnectJob {
        std::string key;
        std::shared_ptr<RdmaEndPoint> endpoint;
        std::string segment_name, device_name, rpc_server_addr;
    };
    struct ConnectState {
        bool inflight = false;
        uint64_t failed_at = 0;
    };
    static constexpr uint64_t kConnectFailureHoldNs = 1000000000ull;  // 1 s
    // How long a slice that is waiting for a background descriptor fetch or
    // endpoint setup stays out of path generation after being put back.
    static constexpr uint64_t kPendingRetryNs = 200000;  // 200 us
    static constexpr int kMaxConnectThreads = 8;
    std::mutex connect_mu_;
    std::condition_variable connect_cv_;
    std::deque<ConnectJob> connect_queue_;
    std::unordered_map<std::string, ConnectState> connect_states_;
    std::vector<std::thread> connect_threads_;
    size_t connect_idle_ = 0;
    bool connect_stop_ = false;

    struct PostPath {
        int local_device_id;
        SegmentID remote_segment_id;
        int remote_device_id;

        bool operator==(const PostPath& rhs) const {
            return local_device_id == rhs.local_device_id &&
                   remote_segment_id == rhs.remote_segment_id &&
                   remote_device_id == rhs.remote_device_id;
        }
    };

    struct PostPathHash {
        size_t operator()(const PostPath& postPath) const {
            size_t h1 = std::hash<int>{}(postPath.local_device_id);
            size_t h2 = std::hash<SegmentID>{}(postPath.remote_segment_id);
            size_t h3 = std::hash<int>{}(postPath.remote_device_id);
            return (h1 * 10007 + h2) * 10007 + h3;
        }
    };

    // Returns nullptr with `pending` set while the remote descriptor is being
    // fetched or the endpoint is being connected in the background; the
    // worker never waits on a peer here. When the last descriptor fetch or
    // endpoint setup failed and the next one cannot start yet, returns
    // nullptr with `retry_at` set to the earliest time it can; otherwise
    // `retry_at` is 0.
    std::shared_ptr<RdmaEndPoint> getEndpoint(PostPath path, bool& pending,
                                              uint64_t fresh_since,
                                              uint64_t& retry_at);

    // Background endpoint setup. ControlClient::bootstrap() waits out its RPC
    // timeout on an unresponsive peer, so it runs on setup threads and never
    // on a worker, which would stall every other peer's slices on its lane.
    // Returns true while a setup for `key` is queued or running (`pending`)
    // and false if the last one failed less than kConnectFailureHoldNs ago,
    // with `retry_at` set to when that hold ends.
    bool scheduleConnect(const std::string& key,
                         std::shared_ptr<RdmaEndPoint> endpoint,
                         const std::string& segment_name,
                         const std::string& device_name,
                         const std::string& rpc_server_addr,
                         uint64_t& retry_at);
    void connectLoop();
    void stopConnectThreads();

    void disableEndpoint(RdmaSlice* slice);

    using GroupedRequests =
        std::unordered_map<PostPath, std::vector<RdmaSlice*>, PostPathHash>;

    struct PerfMetric {
        void add(double val) { samples.push_back(val); }
        size_t count() { return samples.size(); }
        void clear() { samples.clear(); }
        double p50() { return percentile(50.0); }
        double p95() { return percentile(95.0); }
        double p99() { return percentile(99.0); }
        double p999() { return percentile(99.9); }

        double avg() const {
            if (samples.empty()) return 0.0;
            double sum = std::accumulate(samples.begin(), samples.end(), 0.0);
            return sum / samples.size();
        }

        double min() const {
            if (samples.empty()) return 0.0;
            return *std::min_element(samples.begin(), samples.end());
        }

        double max() const {
            if (samples.empty()) return 0.0;
            return *std::max_element(samples.begin(), samples.end());
        }

        double percentile(double p) {
            if (samples.empty()) return 0.0;
            if (p <= 0) return min();
            if (p >= 100) return max();
            std::vector<double> sorted = samples;
            std::sort(sorted.begin(), sorted.end());
            double rank = (p / 100.0) * (sorted.size() - 1);
            size_t idx = static_cast<size_t>(rank);
            double frac = rank - idx;
            if (idx + 1 < sorted.size()) {
                return sorted[idx] * (1.0 - frac) + sorted[idx + 1] * frac;
            } else {
                return sorted[idx];
            }
        }

        std::vector<double> samples;
    };

    struct PerfMetricSummary {
        PerfMetric enqueue_lat;
        PerfMetric inflight_lat;
    };

    static constexpr int kNumPriorityLevels = PRIO_LOW + 1;

    struct WorkerContext {
        std::thread thread;
        BoundedSliceQueue queues[kNumPriorityLevels];  // Priority queues
        GroupedRequests requests;
        // Only this lane may touch its own set, so slices swept by another
        // lane are handed over here and erased on this lane's next pass.
        // Empty unless queue pairs are shared (qp_pools), so the mutex is
        // cold.
        // Flat open-addressed pointer set with backward-shift deletion:
        // avoids per-slice node malloc/free while keeping std::unordered_set
        // API compatibility (separate per-lane sets allow stale retry entries
        // across lanes; callers must not call insert() during iteration).
        class InflightSliceSet {
           public:
            InflightSliceSet() = default;

            bool empty() const noexcept { return size_ == 0; }
            size_t size() const noexcept { return size_; }

            size_t count(RdmaSlice* key) const noexcept {
                if (!key || slots_.empty()) return 0;
                const size_t mask = slots_.size() - 1;
                size_t idx = hashPtr(key) & mask;
                while (RdmaSlice* cur = slots_[idx]) {
                    if (cur == key) return 1;
                    idx = (idx + 1) & mask;
                }
                return 0;
            }

            bool insert(RdmaSlice* key) {
                if (!key) return false;
                if (slots_.empty()) {
                    slots_.assign(kInitialCapacity, nullptr);
                } else {
                    const size_t mask = slots_.size() - 1;
                    size_t idx = hashPtr(key) & mask;
                    while (RdmaSlice* cur = slots_[idx]) {
                        if (cur == key) return false;
                        idx = (idx + 1) & mask;
                    }
                    if ((size_ + 1) * 10 < slots_.size() * 7) {
                        slots_[idx] = key;
                        ++size_;
                        return true;
                    }
                    rehash(slots_.size() * 2);
                }
                const size_t mask = slots_.size() - 1;
                size_t idx = hashPtr(key) & mask;
                while (slots_[idx] != nullptr) idx = (idx + 1) & mask;
                slots_[idx] = key;
                ++size_;
                return true;
            }

            size_t erase(RdmaSlice* key) noexcept {
                if (!key || slots_.empty()) return 0;
                const size_t mask = slots_.size() - 1;
                size_t idx = hashPtr(key) & mask;
                while (RdmaSlice* cur = slots_[idx]) {
                    if (cur == key) {
                        // Knuth backward-shift deletion: zero tombstones.
                        size_t hole = idx;
                        size_t scan = (hole + 1) & mask;
                        while (RdmaSlice* moved = slots_[scan]) {
                            const size_t home = hashPtr(moved) & mask;
                            const bool wraps =
                                (hole < scan) ? (home <= hole || home > scan)
                                              : (home <= hole && home > scan);
                            if (wraps) {
                                slots_[hole] = moved;
                                hole = scan;
                            }
                            scan = (scan + 1) & mask;
                        }
                        slots_[hole] = nullptr;
                        --size_;
                        return 1;
                    }
                    idx = (idx + 1) & mask;
                }
                return 0;
            }

            void clear() noexcept {
                std::fill(slots_.begin(), slots_.end(), nullptr);
                size_ = 0;
            }

            class Iterator {
               public:
                Iterator(const std::vector<RdmaSlice*>* slots, size_t idx)
                    : slots_(slots), idx_(idx) {
                    advanceToOccupied();
                }
                RdmaSlice* const& operator*() const noexcept {
                    return (*slots_)[idx_];
                }
                Iterator& operator++() noexcept {
                    ++idx_;
                    advanceToOccupied();
                    return *this;
                }
                bool operator!=(const Iterator& other) const noexcept {
                    return idx_ != other.idx_;
                }
                bool operator==(const Iterator& other) const noexcept {
                    return idx_ == other.idx_;
                }

               private:
                void advanceToOccupied() noexcept {
                    if (!slots_) return;
                    const size_t n = slots_->size();
                    while (idx_ < n && (*slots_)[idx_] == nullptr) ++idx_;
                }
                const std::vector<RdmaSlice*>* slots_;
                size_t idx_;
            };

            Iterator begin() const noexcept { return Iterator(&slots_, 0); }
            Iterator end() const noexcept {
                return Iterator(&slots_, slots_.size());
            }

           private:
            static constexpr size_t kInitialCapacity = 1024;
            static size_t hashPtr(RdmaSlice* p) noexcept {
                uint64_t x = reinterpret_cast<uintptr_t>(p);
                x ^= x >> 33;
                x *= 0xff51afd7ed558ccdULL;
                x ^= x >> 33;
                return static_cast<size_t>(x);
            }
            void rehash(size_t new_cap) {
                std::vector<RdmaSlice*> next(new_cap, nullptr);
                const size_t mask = new_cap - 1;
                for (RdmaSlice* cur : slots_) {
                    if (!cur) continue;
                    size_t idx = hashPtr(cur) & mask;
                    while (next[idx] != nullptr) idx = (idx + 1) & mask;
                    next[idx] = cur;
                }
                slots_.swap(next);
            }

            std::vector<RdmaSlice*> slots_;
            size_t size_ = 0;
        };

        InflightSliceSet inflight_slice_set;
        // When asyncPollCq() next looks through that set for timeouts.
        uint64_t next_expiry_scan_ns = 0;
        std::mutex reclaim_mutex;
        std::vector<RdmaSlice*> reclaimed;
        std::atomic<bool> reclaim_pending{false};
        std::atomic<int64_t> inflight_slices = 0;

        std::mutex mutex;
        std::condition_variable cv;
        volatile bool in_suspend = false;

        // Next time to check for priority promotions (nanoseconds)
        uint64_t next_promotion_check_ns = 0;
        // Last unpostable_epoch_ observed clean for worker.requests.
        uint64_t clean_unpostable_epoch = 0;
        // True while worker.requests may hold a retried slice (retry_count > 0)
        // that another lane's timeout sweep could resolve without waiting for
        // unpostable_epoch_ to advance.
        bool has_retried_requests = false;

        // Tick-internal re-enqueues that found their target queue full
        // (target priority, entry). Parked items stay counted in
        // inflight_slices, which both keeps the accounting continuous and
        // keeps the worker from suspending while they are pending. The
        // asyncPostSend drain consumes this list before the shared queues,
        // so parked entries can never starve behind contending producers.
        std::vector<std::pair<int, RdmaSliceList>> requeue_overflow;

        // This worker's rail to one machine.
        struct Rail {
            // Shared ownership keeps the monitor alive while a slice is
            // retained by an endpoint through delayed teardown.
            std::shared_ptr<RailMonitor> monitor =
                std::make_shared<RailMonitor>();

            // A reference for one slice to keep. It owns the monitor like a
            // copy of `monitor` would, but through a count that it shares
            // with few other slices (see kSlicesPerSharedRef).
            const std::shared_ptr<RailMonitor>& forSlice() {
                if (left_ == 0) {
                    auto owner =
                        std::make_shared<std::shared_ptr<RailMonitor>>(monitor);
                    ref_ = std::shared_ptr<RailMonitor>(owner, owner->get());
                    left_ = kSlicesPerSharedRef;
                }
                --left_;
                return ref_;
            }

           private:
            std::shared_ptr<RailMonitor> ref_;
            int left_ = 0;
        };
        std::unordered_map<std::string, Rail> rails;
        PerfMetricSummary perf;
        // Route hints of the last slice resolved in this posting round,
        // reused for later slices of the round whose source and target lie
        // inside the same two buffers (see generatePostPath). Active only
        // while asyncPostSend resolves a round of more than one slice.
        struct RouteMemo {
            bool active = false;
            bool valid = false;
            SegmentID target_id = 0;
            uint64_t source_begin = 0;
            uint64_t source_end = 0;
            uint64_t target_begin = 0;
            uint64_t target_end = 0;
            int source_gpu_ordinal = -1;
            int target_gpu_ordinal = -1;
            RouteHint source;
            RouteHint target;
            void clear() {
                valid = false;
                source = RouteHint{};
                target = RouteHint{};
            }
        } route_memo;
        // The device selector's per-slice bookkeeping, done for a run of
        // slices at a time so a lane writes the counters every lane shares
        // once per device instead of once per slice:
        // - the devices of the slices one asyncPostSend() round resolves
        //   (DeviceSelector::SliceRound);
        DeviceSelector::SliceRound sel_round;
        // - the bytes one submitSlices() call posts to its device: gathered
        //   by markPosted() and charged by flushPostCharge(), before the
        //   post;
        struct PostCharge {
            bool active = false;
            int dev = -1;
            uint64_t bytes = 0;
            uint64_t ts = 0;
        } post_charge;
        // - the releases of one completion pass (asyncPollCq() over one
        //   completion queue), settled per device by settleReleases().
        struct ReleaseRun {
            bool active = false;
            uint64_t now_ns = 0;
            int ended_dev = -1;
            uint64_t ended_bytes = 0;
            int released_dev = -1;
            uint64_t released_bytes = 0;
            uint32_t samples = 0;
            double sum_observed_bps = 0.0;
        } release_run;
        uint64_t padding[15];
    };

    // Promote timed-out low priority requests to higher priority queues
    void promoteTimedOutRequests(WorkerContext& worker);

    // Tick-internal re-enqueue: the worker thread must never block on its own
    // queue (issue #3637), so these park into requeue_overflow on a full queue
    // and the asyncPostSend drain consumes them first. Moves the slice's
    // inflight count to `worker` from whichever lane still holds it.
    void submitFromTick(WorkerContext& worker, RdmaSlice* slice);

    WorkerContext* worker_context_;
    uint64_t slice_timeout_ns_;
    uint64_t priority_promotion_timeout_ns_;  // Timeout for priority promotion
    // Opt-in (issue #2528): when true, a promotion pass promotes exactly the
    // entries that have themselves timed out (DecidePromotionPerEntry).
    // Default false keeps DecidePromotionHeadOnly ("flush the tier").
    bool priority_promotion_per_entry_ = false;

    std::unique_ptr<DeviceSelector> device_selector_;
    // File contents loaded once from workers.rail_topo_path and shared by all
    // per-worker/per-peer RailMonitor instances.
    std::string rail_topo_json_;
    // Separate from worker-owned dynamic rail state. Submitters only query
    // static compatibility, refreshing pinned snapshots under the write lock.
    std::shared_mutex allocation_rails_mutex_;
    std::unordered_map<std::string, std::unique_ptr<RailMonitor>>
        allocation_rails_;
    // MC_ENABLE_DEST_DEVICE_AFFINITY: pin the remote NIC to the same name.
    bool dest_device_affinity_ = false;
    // One-shot warning for a peer that has no same-name NIC at all. Read on the
    // selection hot path, so it is a plain atomic exchange rather than a lock.
    std::atomic<bool> affinity_miss_warned_{false};
    // Opt-in deadline-aware bandwidth arbitration within a priority tier
    // (RFC #2792). Default false = original FIFO order (equal bandwidth split).
    bool deadline_bw_arbitration_ = false;
    // Monotonic epoch incremented whenever a task is cancelled or a timeout
    // sweep resolves a slice, so workers prune queued requests at most once
    // per invalidation event instead of scanning every posting tick.
    std::atomic<uint64_t> unpostable_epoch_{0};
};
}  // namespace tent
}  // namespace mooncake

#endif  // WORKER_H
