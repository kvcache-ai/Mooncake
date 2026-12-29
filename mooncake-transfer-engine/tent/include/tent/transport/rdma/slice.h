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

#ifndef TENT_SLICE_H
#define TENT_SLICE_H

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <iostream>
#include <list>
#include <memory>
#include <mutex>
#include <new>
#include <string>
#include <thread>
#include <type_traits>
#include <vector>

#include "tent/runtime/transport.h"
#include "tent/runtime/slab.h"

namespace mooncake {
namespace tent {
struct RdmaSlice;
class RailMonitor;

struct RdmaSliceList {
    RdmaSlice* first = nullptr;
    int num_slices = 0;
};

// `count` slices: the first count - 1 of `block_size` bytes and the last
// holding what remains, which is a short tail folded in when one was worth
// folding -- so up to `block_size` more than a block, never less than one
// byte.
struct RdmaSlicePlan {
    uint64_t block_size = 0;
    uint64_t count = 0;
};

// Cut `length` into at most `max_slices` slices, each a whole number of
// `base_block` bytes. Rounding the block up covers the request in fewer
// slices than were asked for, so the count comes from the block and not the
// other way round: an empty slice would still cost a work request, a CQE, a
// path selection and a completion.
//
// A last slice shorter than `merge_ratio` of a block is given to the slice
// before it instead of being posted on its own, trading a fraction of a
// block of extra work on that one slice for a work request, a CQE and a
// completion. This has to happen after the block is chosen: asking for one
// slice fewer up front only makes the block round up to the next whole one,
// which leaves the short tail as its own slice anyway and spreads the
// request over half as many slices. A ratio of 0 never folds.
//
// Zero length keeps one slice -- task accounting counts slices, and a task
// with none never reaches a terminal status.
inline RdmaSlicePlan planRdmaSlices(uint64_t length, uint64_t base_block,
                                    uint64_t max_slices,
                                    double merge_ratio = 0.25) {
    if (base_block == 0) base_block = 1;
    if (max_slices == 0) max_slices = 1;
    if (length == 0) return {base_block, 1};

    uint64_t count = (length + base_block - 1) / base_block;
    if (count > max_slices) count = max_slices;

    const uint64_t per_slice = (length + count - 1) / count;
    const uint64_t block_size = (per_slice % base_block == 0)
                                    ? per_slice
                                    : (per_slice / base_block + 1) * base_block;

    count = (length + block_size - 1) / block_size;
    if (count > 1) {
        const uint64_t tail = length - (count - 1) * block_size;
        if (static_cast<double>(tail) < merge_ratio * block_size) --count;
    }
    return {block_size, count};
}

// Forward declarations
class RdmaEndPoint;
struct RdmaTask;

using RdmaSliceStorage = Slab<RdmaSlice>;
using RdmaTaskStorage = Slab<RdmaTask>;

// The part of a Request the RDMA path reads once the task is submitted. A
// whole Request is more than twice the size, and a task is written for every
// request of a submit.
struct RdmaTaskRequest {
    Request::OpCode opcode{Request::READ};
    int priority{PRIO_HIGH};
    void* source{nullptr};
    SegmentID target_id{0};
    uint64_t target_offset{0};
    size_t length{0};
    uint64_t deadline_ns{0};

    RdmaTaskRequest& operator=(const Request& request) {
        opcode = request.opcode;
        priority = request.priority;
        source = request.source;
        target_id = request.target_id;
        target_offset = request.target_offset;
        length = request.length;
        deadline_ns = request.deadline_ns;
        return *this;
    }
};

struct RdmaTask {
    int num_slices;
    RdmaTaskRequest request;
    // Resolved by TransportSelector and copied from RdmaSubBatch. The
    // per-slice path runs later on worker threads, so it must carry the same
    // device policy as the aggregate allocation path.
    uint64_t device_mask{~0ULL};
    // Named QP pool this task's slices should use (RFC #2568 step 3). Empty =
    // no pool selected: slices spray across all data QPs as before. Resolved
    // from SelectionResult.qp_pool at task creation.
    std::string qp_pool;
    volatile TransferStatusEnum status_word;
    volatile size_t transferred_bytes;
    std::atomic<int> success_slices{0};
    std::atomic<int> resolved_slices{0};
    volatile TransferStatusEnum first_error = PENDING;

    // Set by the control thread. Workers observe this flag before posting or
    // retrying a slice. Already-posted WRs are allowed to drain normally.
    std::atomic<bool> cancel_requested{false};

    // Reference counting for UAF protection
    std::atomic<int> ref_count{0};

    void ref() { ref_count.fetch_add(1, std::memory_order_relaxed); }
    void deref() {
        if (ref_count.fetch_sub(1, std::memory_order_acq_rel) == 1) {
            RdmaTaskStorage::Get().deallocate(this);
        }
    }
};

class RdmaEndPoint;

// Slices keep a reference to their endpoint and to their rail. Taking and
// dropping a reference both write to its count, and slices are posted by the
// workers but freed by the threads that own the batches. With one count per
// endpoint or rail, all of them contend for the same cache line, twice per
// slice. So a worker gives this many slices one count of their own and then
// moves on to a new one.
constexpr int kSlicesPerSharedRef = 128;

// Weak reference to the endpoint a slice was posted on. Copies share the
// holder of the weak reference and leave the endpoint's own count alone.
class SliceEndpointRef {
   public:
    SliceEndpointRef() = default;
    SliceEndpointRef(const std::shared_ptr<RdmaEndPoint>& endpoint)
        : holder_(
              std::make_shared<const std::weak_ptr<RdmaEndPoint>>(endpoint)) {}

    std::shared_ptr<RdmaEndPoint> lock() const {
        return holder_ ? holder_->lock() : nullptr;
    }
    bool expired() const { return !holder_ || holder_->expired(); }
    void reset() { holder_.reset(); }

    // Compares control blocks, not addresses: a new endpoint can live at the
    // address of a destroyed one.
    bool refersTo(const std::shared_ptr<RdmaEndPoint>& endpoint) const {
        return holder_ && !holder_->owner_before(endpoint) &&
               !endpoint.owner_before(*holder_);
    }
    // Number of copies that share this holder, for tests.
    long shareCount() const { return holder_.use_count(); }

   private:
    std::shared_ptr<const std::weak_ptr<RdmaEndPoint>> holder_;
};

struct RdmaSlice {
    void* source_addr = nullptr;
    uint64_t target_addr = 0;
    size_t length = 0;

    RdmaTask* task = nullptr;
    RdmaSlice* next = nullptr;

    uint32_t source_lkey = 0;
    uint32_t target_rkey = 0;
    int source_dev_id = -1;
    int target_dev_id = -1;
    // GPUDirect reachability learning (see GdrReachability). Resolved once per
    // (re)submit in Workers::generatePostPath. GPU ordinals are -1 for host
    // memory; these copies must survive metadata snapshot replacement until
    // asynchronous completion handling has finished with the slice.
    int source_gpu_ordinal = -1;
    int target_gpu_ordinal = -1;
    // Set only for GPU memory (ordinal >= 0 on that side), the only case
    // GdrReachability learns about; empty or null otherwise. The machine id
    // points at a process-wide interned copy that is never freed, so a slice
    // does not copy and free the long id string on every use.
    std::string source_nic_name;
    std::string target_nic_name;
    const std::string* target_machine_id = nullptr;

    SliceEndpointRef ep_weak_ptr;
    // Whether this slice's posted WR generates a CQE during normal operation.
    // An unsignaled WR can still generate a CQE when its QP is flushed.
    bool completion_signaled = false;
    // Posted work requests whose completion has not been polled and fully
    // handled yet; every WR owes one because a QP error can produce a flush
    // CQE for an unsignaled WR too. The status cannot stand in for this: a
    // timeout or teardown can resolve a slice while its WR is still live.
    // While nonzero, the CQ can still hand this address back, or a handler
    // can still be reading the slice, so the storage must outlive the
    // batch: see RdmaTransport::freeSubBatch() and Workers::handleCompletion().
    std::atomic<int> completions_owed{0};
    TransferStatusEnum word = TransferStatusEnum::INITIAL;
    int qp_index = 0;
    // Worker lane that enqueued this slice: the one whose inflight_slice_set
    // holds it. Whichever lane later sweeps the slice off a queue pair must
    // hand the set entry back to this one -- with qp_pools several lanes can
    // share a queue pair, so the sweeper is often somebody else. -1 until
    // Workers::submit() picks a lane. Atomic because a retry re-points it to
    // the lane that re-queued the slice (Workers::submitFromTick) while the
    // lane it is leaving may still hold a set entry it has not drained, and
    // reads that entry to route the removal home.
    std::atomic<int> owner_worker{-1};
    // Worker lane whose inflight_slices counts this slice, -1 while none
    // does. Each accounting the slice carries names the counter it sits in,
    // so whichever path takes it out -- its own completion, another lane's
    // sweep of the queue pair they share, the timeout pass that finds it
    // already terminal -- exchanges the field for -1 and pays back exactly
    // what it read; a second path reads -1 and does nothing. Usually the
    // owner lane, but a retry moves the count in one exchange
    // (Workers::submitFromTick) while the old set entry drains later.
    std::atomic<int> counted_lane{-1};
    int retry_count = 0;
    // Flat (source,target) combination index last tried by
    // selectFallbackDevice; the next fallback resumes just past it so retries
    // rotate through all combinations with wraparound instead of hammering one.
    int last_fallback_idx = -1;
    // The pair selection gave this slice, set when it is sent to another one
    // because its own had just failed to connect: see returnToOwnPair().
    int own_source_dev_id = -1;
    int own_target_dev_id = -1;
    bool failed = false;
    // Device DeviceSelector accounts this slice against, -1 while none.
    // Same discipline as counted_lane: whoever releases the charge --
    // completion, failure, timeout or cancel -- exchanges it for -1 and
    // pays that device, so a fallback that has already rewritten
    // source_dev_id cannot misdirect the release. Atomic because on a pooled
    // QP the timeout sweep and the CQ poller run on different workers.
    std::atomic<int> charged_dev{-1};
    // Device whose posted backlog counts this slice: set when the work
    // request reaches the hardware, -1 again once the slice leaves the queue
    // pair. A charged slice waiting in a worker queue is not posted.
    std::atomic<int> posted_dev{-1};
    uint64_t enqueue_ts = 0;
    uint64_t submit_ts = 0;
    // Non-owning pointer to the per-worker RailMonitor for this slice's
    // target machine, resolved once in generatePostPath. Lets asyncPollCq
    // and disableEndpoint call markRecovered / markFailed without a
    // string-keyed map lookup on the RDMA hot path. Shared ownership keeps it
    // alive through endpoint teardown and stable across map rehashes.
    std::shared_ptr<RailMonitor> rail_monitor;
    // Nonzero only when this slice owns an admitted probe/trial on
    // rail_monitor. A stale completion/flush must not cancel another slice's
    // in-flight probe on the same per-worker RailMonitor.
    std::atomic<uint64_t> rail_probe_token{0};
    int priority = PRIO_HIGH;
};

// Puts a slice back on its own pair if it is on its first attempt on the pair
// it was sent to instead, and says whether it did. own_source_dev_id stays
// set, so a slice is sent to another pair only once.
static inline bool returnToOwnPair(RdmaSlice* slice) {
    if (slice->retry_count != 0 || slice->own_target_dev_id < 0) return false;
    slice->source_dev_id = slice->own_source_dev_id;
    slice->target_dev_id = slice->own_target_dev_id;
    slice->own_target_dev_id = -1;
    return true;
}

static inline bool updateSliceStatus(RdmaSlice* slice,
                                     TransferStatusEnum status) {
    if (status == PENDING) return false;
    RdmaTask* task = slice->task;
    if (!__sync_bool_compare_and_swap(&slice->word, PENDING, status)) {
        return false;
    }
    // Common single-slice completion: winning the slice->word CAS guarantees
    // exclusive completion of this task, avoiding 3 extra atomic RMWs.
    if (status == COMPLETED && task->num_slices == 1) {
        __atomic_store_n(&task->transferred_bytes, slice->length,
                         __ATOMIC_RELAXED);
        task->success_slices.store(1, std::memory_order_relaxed);
        task->resolved_slices.store(1, std::memory_order_relaxed);
        __sync_bool_compare_and_swap(&task->status_word, PENDING, COMPLETED);
        task->deref();
        return true;
    }
    if (status == COMPLETED) {
        __sync_fetch_and_add(&task->transferred_bytes, slice->length);
        task->success_slices.fetch_add(1, std::memory_order_acq_rel);
    } else {
        __sync_bool_compare_and_swap(&task->first_error, PENDING, status);
    }
    int resolved =
        task->resolved_slices.fetch_add(1, std::memory_order_acq_rel) + 1;
    if (resolved >= task->num_slices) {
        TransferStatusEnum final_st =
            (task->success_slices.load(std::memory_order_acquire) ==
             task->num_slices)
                ? COMPLETED
                : task->first_error;
        if (final_st == PENDING) final_st = FAILED;
        __sync_bool_compare_and_swap(&task->status_word, PENDING, final_st);
    }
    task->deref();
    return true;
}

}  // namespace tent
}  // namespace mooncake

#endif  // TENT_SLICE_H
