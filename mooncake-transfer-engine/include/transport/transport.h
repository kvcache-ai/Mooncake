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

#ifndef TRANSPORT_H_
#define TRANSPORT_H_

#include <bits/stdint-uintn.h>
#include <errno.h>
#include <stddef.h>
#include <stdint.h>

#include <cstddef>
#include <cstdint>
#include <iostream>
#include <memory>
#include <queue>
#include <string>
#include <atomic>
#include <functional>
#include <mutex>
#include <condition_variable>

#include "mooncake_te_build_config.h"
#include "common/base/status.h"
#include "error.h"
#include "transfer_metadata.h"
#ifdef MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL
#include "adaptive_congestion_control.h"
#include "task_congestion_observation.h"
#endif

namespace mooncake {

class RdmaEndPoint;
class RdmaRegistrationLease;
class TransferMetadata;
/// By default, these functions return 0 (or non-null pointer) on success and
/// return -1 (or null pointer) on failure. The errno is set accordingly on
/// failure.
class Transport {
    friend class TransferEngine;
    friend class TransferEngineImpl;
    friend class MultiTransport;

   public:
    using SegmentID = uint64_t;
    using SegmentHandle = SegmentID;

    using BatchID = uint64_t;

    using BufferDesc = TransferMetadata::BufferDesc;
    using SegmentDesc = TransferMetadata::SegmentDesc;
    using HandShakeDesc = TransferMetadata::HandShakeDesc;
    using NotifyDesc = TransferMetadata::NotifyDesc;

    struct TransferRequest {
        enum OpCode { READ, WRITE };
        enum Priority { PRIO_HIGH = 0, PRIO_MEDIUM = 1, PRIO_LOW = 2 };

        static constexpr uint64_t kNoTaskGroup = 0;

        OpCode opcode;
        void *source;
        SegmentID target_id;
        uint64_t target_offset;
        size_t length;
        int advise_retry_cnt = 0;
        // Per-request transport pin, TENT only.
        int transport_hint = 0;
        // Runtime event (e.g. cudaEvent_t) the source must wait on before the
        // copy, TENT only. Must stay valid, and must not be re-recorded, until
        // the request reaches a terminal state: runtime-queue dispatch and
        // transport failover may still read it after submitTransfer returns.
        void *producer_event = nullptr;
        // Business intent for TENT scheduling (0 = unspecified).
        int intent_type = 0;
        // Adjacent requests in a group may be scheduled as one unit.
        uint64_t task_group_id = kNoTaskGroup;
        // TENT transport selection priority; ignored by classic TE.
        int priority = PRIO_MEDIUM;
        // Optional local RNIC index for the classic RDMA and barex transports.
        // The index refers to Topology::getHcaList(); -1 keeps normal
        // topology-based selection. The hint is advisory and only affects
        // initial submission.
        int nic_hint = -1;
    };

    enum TransferStatusEnum {
        WAITING,
        PENDING,
        INVALID,
        CANCELED,
        COMPLETED,
        TIMEOUT,
        FAILED
    };

    struct TransferStatus {
        TransferStatusEnum s;
        size_t transferred_bytes;
    };

    struct NicLoadStats {
        std::string device_name;
        uint64_t inflight_bytes{0};
        double ewma_bandwidth_bps{0.0};
    };

    struct BatchDesc;
    struct TransferTask;

    // `Slice::task` is produced on the submit thread and consumed on the
    // completion thread, so it must be read/written atomically. `std::atomic`
    // is neither copyable nor movable, which breaks the transports/tests that
    // reset a `Slice` by value (`slice = Transport::Slice()`); wrap it while
    // keeping the pointer ergonomics (`->`, bool, store/load) the transports
    // rely on.
    struct SliceTaskPtr {
        std::atomic<TransferTask *> value{nullptr};

        SliceTaskPtr() = default;
        SliceTaskPtr(const SliceTaskPtr &) = delete;
        SliceTaskPtr &operator=(const SliceTaskPtr &) = delete;

        SliceTaskPtr(SliceTaskPtr &&other) noexcept
            : value(other.value.load(std::memory_order_relaxed)) {}

        SliceTaskPtr &operator=(SliceTaskPtr &&other) noexcept {
            value.store(other.value.load(std::memory_order_relaxed),
                        std::memory_order_relaxed);
            return *this;
        }

        SliceTaskPtr &operator=(TransferTask *task) {
            value.store(task, std::memory_order_seq_cst);
            return *this;
        }

        TransferTask *operator->() const {
            return value.load(std::memory_order_seq_cst);
        }

        operator TransferTask *() const {
            return value.load(std::memory_order_seq_cst);
        }

        TransferTask *load(
            std::memory_order order = std::memory_order_seq_cst) const {
            return value.load(order);
        }
    };

    // NOTE ABOUT BatchID → BatchDesc conversion:
    //
    // BatchID is an opaque 64‑bit unsigned integer that carries a
    // BatchDesc pointer value. For performance reasons, this helper
    // reinterprets the integral handle directly as a BatchDesc
    // reference.
    //
    // The conversion intentionally bypasses any map or lookup to
    // minimize overhead on hot paths. The caller must ensure that
    // the underlying BatchDesc object remains alive and valid for
    // as long as the handle is in use.
    static inline bool isValidBatchID(BatchID id) {
        return id != 0 && id != UINT64_MAX &&
               id != static_cast<BatchID>(ERR_MEMORY);
    }

    static inline BatchDesc &toBatchDesc(BatchID id) {
        return *reinterpret_cast<BatchDesc *>(id);
    }

    struct Slice;
    static inline bool isSliceCancelled(const Slice *slice);

    // Slice must be allocated on heap, as it will delete self on markSuccess
    // or markFailed.
    struct Slice {
        enum SliceStatus { PENDING, POSTED, SUCCESS, TIMEOUT, FAILED };

        struct RdmaCompletionToken {
            uint64_t endpoint_id;
            uint64_t selection_epoch;
            bool valid;
            bool observe_success;
        };

        void *source_addr;
        size_t length;
        TransferRequest::OpCode opcode;
        SegmentID target_id;
        std::string peer_nic_path;
        // Non-owning pointer into the process-lifetime NIC-path intern pool.
        // When set, peerNicPath() returns *interned_peer_nic_path so the
        // mapping path does not allocate a per-slice std::string.
        const std::string *interned_peer_nic_path = nullptr;
        const std::string &peerNicPath() const {
            return interned_peer_nic_path ? *interned_peer_nic_path
                                          : peer_nic_path;
        }
        std::string source_location;
        SliceStatus status;
        SliceTaskPtr task;
        // EFA/CXI's libfabric MR keys are 64-bit (fi_mr_key()); RDMA verbs keys
        // are 32-bit. Use a scoped alias so the width is defined in one place.
#if defined(USE_EFA) || defined(USE_CXI)
        using mr_key_t = uint64_t;
#else
        using mr_key_t = uint32_t;
#endif
        std::vector<mr_key_t> dest_rkeys;
        bool from_cache;
        bool cleanup_on_terminal = false;

        // Optional resource cleanup invoked once on cache deallocation, or on
        // terminal completion when cleanup_on_terminal is set. Must not delete
        // the slice.
        using CleanupCallback = void (*)(Slice *);
        CleanupCallback cleanup_callback = nullptr;
#ifdef MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL
        adaptive_congestion_control::Permit rdma_congestion_control_permit;
        size_t rdma_congestion_control_slice_ordinal = 0;
        std::atomic<bool> rdma_congestion_control_observed_blocked{false};
        // Accessed only by the slice's current worker owner.
        uint64_t rdma_congestion_control_window_episode = 0;
        void *rdma_congestion_control_route = nullptr;
        RdmaEndPoint *rdma_congestion_control_endpoint = nullptr;
        uint64_t rdma_congestion_control_endpoint_generation = 0;
#endif

        union {
            struct {
                uint64_t dest_addr;
                mr_key_t source_lkey;
                mr_key_t dest_rkey;
                int lkey_index;
                int rkey_index;
                std::atomic<int> *qp_depth;
                uint32_t retry_cnt;
                uint32_t max_retry_cnt;
                RdmaEndPoint *endpoint;  // Endpoint used for this transfer
                void *dc_target;  // Resolved DcPeerTarget* when DC mode is used
                RdmaCompletionToken auto_gid_token;
                RdmaRegistrationLease *registration_lease;
                int qp_index;
            } rdma;
            struct {
                uint64_t dest_addr;
                volatile int *jetty_depth;
                uint32_t retry_cnt;
                uint32_t max_retry_cnt;
                void *r_seg;
                void *l_seg;
                void *endpoint;
            } ub;
            struct {
                void *dest_addr;
                void *cuda_stream;  // cudaStream_t, used by async NVLink
                                    // transport
                int cuda_device;    // device that owns cuda_stream
                void *mapping;      // NVLink peer mapping pinned by the copy
                void *hip_event;    // completion event of the async HIP
                                    // transport (see hip_transport.cpp)
            } local;
            struct {
                void *event;  // cudaEvent_t
                int device_id;
            } nccl;
            struct {
                uint64_t dest_addr;
            } tcp;
            struct {
                uint64_t offset;
                int cufile_desc;
                uint64_t start;
                const char *file_path;
            } nvmeof;
            struct {
                void *dest_addr;
            } cxl;
            struct {
                uint64_t dest_addr;
            } hccl;
            struct {
                uint64_t dest_addr;
                void *handle;
                int64_t start_time;
                int32_t engine_id;
            } ascend_direct;
            struct {
                uint64_t dest_addr;
            } ubshmem;
            struct {
                uint64_t dest_offset;
            } flagcx;
        };

       public:
        // Packed handshake word: bit 63 = sealed, bits 0..62 = completed
        // slices. One location so last-slice CQ and seal share a modification
        // order (no Dekker pair on two atomics).
        static constexpr uint64_t kCompletionSealBit = 1ull << 63;
        static constexpr uint64_t kCompletionDoneMask = kCompletionSealBit - 1;

        // Every slice must be marked exactly once; the pin protocol below
        // assumes a single terminal publish per slice.
        void markSuccess() {
            // Pin the BatchDesc before publishing the terminal slice count:
            // a waiter that observes the task complete may freeBatchID()
            // while this callback still dereferences task/batch state.
            // slice->status is transport-internal, not a terminal channel,
            // so its store may stay outside the pin.
            CompletionCallbackPin pin(task);
            status = Slice::SUCCESS;
            if (cleanup_on_terminal) invokeCleanupOnce();
            TransferTask *t = task.load(std::memory_order_acquire);
            __atomic_fetch_add(&t->transferred_bytes, length, __ATOMIC_RELAXED);
            __atomic_fetch_add(&t->success_slice_count, 1, __ATOMIC_ACQ_REL);
            // Second CQ RMW: handshake word. success_slice_count stays for
            // getTransferStatus; packing both into one word is a follow-up.
            const uint64_t state =
                __atomic_add_fetch(&t->completion_state, 1, __ATOMIC_ACQ_REL);
            finishIfComplete(t, state);
        }

        // Batched fast path for transports that complete many single-slice
        // tasks of the same BatchDesc together.
        //
        // Compared to calling slice->markSuccess() in a loop:
        // 1. Pins BatchDesc and updates finished_task_count once per call
        //    instead of 3 contended BatchDesc RMWs per slice.
        // 2. Processes slices in fixed-size blocks using block-level acquire
        //    and release fences rather than per-slice acquire/release ops.
        //    On weakly ordered CPUs (e.g., ARMv8 where STLR->LDAR cannot be
        //    reordered), per-slice release-then-acquire serializes DRAM misses
        //    across scattered Slice/TransferTask objects; block-level fences
        //    restore memory-level parallelism while preserving standard C++11
        //    synchronizes-with edges ([atomics.fences]).
        // 3. Iterates in reverse so a waiter polling from task 0 stays on task
        //    0 until the rest of the batch is published.
        //
        // Any slice that does not match the single-slice, sealed, same-batch
        // fast path falls back to markSuccess().
        static void markSuccessBatch(const std::vector<Slice *> &slices) {
            if (slices.empty()) return;
            TransferTask *first_task =
                slices[0] ? slices[0]->task.load(std::memory_order_acquire)
                          : nullptr;
            const BatchID batch_id = first_task ? first_task->batch_id : 0;
            if (!batch_id) {
                for (auto *s : slices) {
                    if (s) s->markSuccess();
                }
                return;
            }
            auto &batch_desc = toBatchDesc(batch_id);
            if (batch_desc.event_enabled) {
                for (auto *s : slices) {
                    if (s) s->markSuccess();
                }
                return;
            }
            batch_desc.active_completion_callbacks.fetch_add(
                1, std::memory_order_acq_rel);

            constexpr size_t kBlockSize = 64;
            Slice *block_slices[kBlockSize];
            TransferTask *block_tasks[kBlockSize];
            size_t block_lengths[kBlockSize];
            BatchID block_batch_ids[kBlockSize];
            uint64_t block_states[kBlockSize];
            TransferTask *ready[kBlockSize];

            uint64_t batch_completed = 0;
            size_t remaining = slices.size();
            while (remaining > 0) {
                const size_t n =
                    remaining < kBlockSize ? remaining : kBlockSize;
                const size_t base = remaining - n;

                // Pass 1: Load Slice->task pointers in reverse order (relaxed)
                // so the CPU overlaps DRAM misses across the block.
                for (size_t k = 0; k < n; ++k) {
                    Slice *s = slices[base + n - 1 - k];
                    block_slices[k] = s;
                    if (s != nullptr) {
#if defined(__GNUC__) || defined(__clang__)
                        __builtin_prefetch(&s->status, 1, 3);
#endif
                        block_tasks[k] =
                            s->task.load(std::memory_order_relaxed);
                        block_lengths[k] = s->length;
                    } else {
                        block_tasks[k] = nullptr;
                        block_lengths[k] = 0;
                    }
                }
                // Synchronizes-with Slice::task stores so TransferTask
                // pointers are safe to dereference in Pass 2.
                std::atomic_thread_fence(std::memory_order_acquire);

                // Pass 2: Load completion_state and batch_id (relaxed) while
                // prefetching each TransferTask cacheline for write.
                for (size_t k = 0; k < n; ++k) {
                    TransferTask *t = block_tasks[k];
                    if (t != nullptr) {
#if defined(__GNUC__) || defined(__clang__)
                        __builtin_prefetch(t, 1, 3);
#endif
                        block_states[k] = __atomic_load_n(&t->completion_state,
                                                          __ATOMIC_RELAXED);
                        block_batch_ids[k] = t->batch_id;
                    } else {
                        block_states[k] = 0;
                        block_batch_ids[k] = 0;
                    }
                }
                // Synchronizes-with sealTaskSubmission() so slice_count and
                // task metadata observed below are final.
                std::atomic_thread_fence(std::memory_order_acquire);

                // Pass 3: Prepare all eligible tasks with relaxed stores.
                size_t ready_count = 0;
                for (size_t k = 0; k < n; ++k) {
                    Slice *s = block_slices[k];
                    TransferTask *t = block_tasks[k];
                    if (t != nullptr && block_batch_ids[k] == batch_id &&
                        block_states[k] == kCompletionSealBit &&
                        __atomic_load_n(&t->slice_count, __ATOMIC_RELAXED) ==
                            1 &&
                        !__atomic_load_n(&t->completion_published,
                                         __ATOMIC_RELAXED)) {
                        s->status = Slice::SUCCESS;
                        if (s->cleanup_on_terminal) s->invokeCleanupOnce();
                        __atomic_store_n(&t->transferred_bytes,
                                         block_lengths[k], __ATOMIC_RELAXED);
                        __atomic_store_n(&t->completion_state,
                                         kCompletionSealBit | 1,
                                         __ATOMIC_RELAXED);
                        __atomic_store_n(&t->completion_published, true,
                                         __ATOMIC_RELAXED);
#ifdef USE_EVENT_DRIVEN_COMPLETION
                        stampMetricsOutcome(t);
#endif
                        ready[ready_count++] = t;
                    } else if (s != nullptr) {
                        s->markSuccess();
                    }
                }

                // Pass 4: Publish success_slice_count with a single release
                // fence for the block, pairing with acquire loads in
                // getTransferStatus().
                if (ready_count > 0) {
                    std::atomic_thread_fence(std::memory_order_release);
                    for (size_t k = 0; k < ready_count; ++k) {
                        __atomic_store_n(&ready[k]->success_slice_count, 1,
                                         __ATOMIC_RELAXED);
                    }
#ifdef USE_EVENT_DRIVEN_COMPLETION
                    std::atomic_thread_fence(std::memory_order_release);
                    for (size_t k = 0; k < ready_count; ++k) {
                        __atomic_store_n(&ready[k]->is_finished, true,
                                         __ATOMIC_RELAXED);
                    }
#endif
                    batch_completed += ready_count;
                }

                remaining = base;
            }
            if (batch_completed > 0) {
#ifndef USE_EVENT_DRIVEN_COMPLETION
                batch_desc.recordFinishedTasks(batch_completed);
#else
                const auto prev = batch_desc.finished_task_count.fetch_add(
                    batch_completed, std::memory_order_acq_rel);
                const uint64_t wake_at =
                    static_cast<uint64_t>(batch_desc.batch_size);
                if (prev < wake_at && prev + batch_completed >= wake_at) {
                    {
                        std::lock_guard<std::mutex> lock(
                            batch_desc.completion_mutex);
                        batch_desc.is_finished.store(true,
                                                     std::memory_order_release);
                    }
                    batch_desc.completion_cv.notify_all();
                }
#endif
            }
            batch_desc.active_completion_callbacks.fetch_sub(
                1, std::memory_order_acq_rel);
        }

        void markFailed() {
            CompletionCallbackPin pin(task);
            status = Slice::FAILED;
            if (cleanup_on_terminal) invokeCleanupOnce();
            TransferTask *t = task.load(std::memory_order_acquire);
            __atomic_fetch_add(&t->failed_slice_count, 1, __ATOMIC_ACQ_REL);
            // Another slice may publish the final event or wake an EDC
            // waiter. Make failure visible before advancing the shared count.
            if (t->batch_id) {
                toBatchDesc(t->batch_id)
                    .has_failure.store(true, std::memory_order_release);
            }
            const uint64_t state =
                __atomic_add_fetch(&t->completion_state, 1, __ATOMIC_ACQ_REL);
            finishIfComplete(t, state);
        }

        void invokeCleanupOnce() {
            auto cleanup = cleanup_callback;
            cleanup_callback = nullptr;
            cleanup_on_terminal = false;
            if (cleanup) cleanup(this);
        }

        static void unsealTaskSubmission(TransferTask *task) {
            __atomic_store_n(&task->completion_state, 0, __ATOMIC_RELEASE);
        }

        static void sealTaskSubmission(TransferTask *task) {
            CompletionCallbackPin pin(task);
            const uint64_t state = __atomic_or_fetch(
                &task->completion_state, kCompletionSealBit, __ATOMIC_ACQ_REL);
            finishIfComplete(task, state);
        }

        volatile int64_t ts;

       private:
        // Stamp the completion time for metrics. No-op unless collection
        // was enabled before submit (start_time is left at 0 otherwise).
        // Does not set is_finished.
        static inline void stampMetricsOutcome(TransferTask *task) {
#ifdef WITH_METRICS
            if (task->start_time.time_since_epoch().count() == 0) return;
            __atomic_store_n(
                &task->end_ticks,
                std::chrono::steady_clock::now().time_since_epoch().count(),
                __ATOMIC_RELAXED);
            const bool failed = __atomic_load_n(&task->failed_slice_count,
                                                __ATOMIC_ACQUIRE) != 0;
            __atomic_store_n(&task->end_status,
                             failed ? TransferStatusEnum::FAILED
                                    : TransferStatusEnum::COMPLETED,
                             __ATOMIC_RELAXED);
#else
            (void)task;
#endif
        }

        static inline void finishIfComplete(TransferTask *task,
                                            uint64_t state) {
            // Handshake / dummy slices are not attached to a BatchDesc.
            if (!task->batch_id) return;
            // Callers hold a pin on this BatchDesc across the publish and
            // this callback; see CompletionCallbackPin.
            auto &batch_desc = toBatchDesc(task->batch_id);
            const uint64_t done = state & kCompletionDoneMask;
            const uint64_t slice_count =
                __atomic_load_n(&task->slice_count, __ATOMIC_ACQUIRE);
            if ((state & kCompletionSealBit) == 0 || done != slice_count) {
                return;
            }
            if (__atomic_exchange_n(&task->completion_published, true,
                                    __ATOMIC_ACQ_REL)) {
                return;
            }

#ifndef USE_EVENT_DRIVEN_COMPLETION
            // Non-EDC: is_finished stays with getTransferStatus on the
            // completion walk. The WAITING fast path never frees the batch;
            // COMPLETED always walks first, so CQ must not write is_finished.
            // The terminal notify is a separate wake. It does not settle
            // is_finished and does not require a status poll.
            // Metrics still need the callback time. A later free or status
            // query would otherwise time the task until that call.
            if (batch_desc.event_enabled) stampMetricsOutcome(task);
            batch_desc.recordFinishedTasks(1);
            batch_desc.releaseCompletionLatchToken();
#else
            // EDC waiters can freeBatchID after the CV without a walk.
            stampMetricsOutcome(task);
            __atomic_store_n(&task->is_finished, true, __ATOMIC_RELEASE);

            auto prev = batch_desc.finished_task_count.fetch_add(
                1, std::memory_order_acq_rel);
            // #5147 sync wait stays on allocated capacity. A legacy batch
            // may submit again, so this thread must not read task_list.size()
            // unless the batch opted into the eventfd path, which rejects a
            // second submit and keeps that size stable. The eventfd latch
            // is the only submitted-count boundary.
            const uint64_t wake_at =
                batch_desc.event_enabled
                    ? static_cast<uint64_t>(batch_desc.task_list.size())
                    : static_cast<uint64_t>(batch_desc.batch_size);
            if (prev + 1 == wake_at) {
                // Wake transferSync on the boundary chosen above.
                // Publish completion under the same mutex used by the waiter
                // to avoid lost notifications.
                //
                // Keep a release-store because the reader has a fast path
                // that may observe completion without taking the mutex. The
                // acquire load in that fast path pairs with this release to
                // make all prior updates visible. For the predicate checked
                // under the mutex, relaxed would suffice since the mutex
                // acquire provides the necessary visibility.
                {
                    std::lock_guard<std::mutex> lock(
                        batch_desc.completion_mutex);
                    batch_desc.is_finished.store(true,
                                                 std::memory_order_release);
                }
                // Notify after releasing the lock to avoid waking threads
                // only to block again on the mutex.
                batch_desc.completion_cv.notify_all();
            }
            batch_desc.releaseCompletionLatchToken();
#endif
        }

        // The terminal slice counters are visible to waiters before this
        // callback finishes unwinding, so a racing freeBatchID() could
        // otherwise delete the BatchDesc (and the TransferTask objects it
        // owns) out from under finishIfComplete(). Pin the BatchDesc across
        // the publish and the callback; freeBatchID() defers deletion until
        // the pin count drains. Handshake/dummy slices have no BatchDesc.
        struct CompletionCallbackPin {
            explicit CompletionCallbackPin(TransferTask *task) : task_(task) {
                if (task_ && task_->batch_id) {
                    toBatchDesc(task_->batch_id)
                        .active_completion_callbacks.fetch_add(
                            1, std::memory_order_acq_rel);
                } else {
                    task_ = nullptr;
                }
            }
            ~CompletionCallbackPin() {
                if (task_) {
                    toBatchDesc(task_->batch_id)
                        .active_completion_callbacks.fetch_sub(
                            1, std::memory_order_acq_rel);
                }
            }
            CompletionCallbackPin(const CompletionCallbackPin &) = delete;
            CompletionCallbackPin &operator=(const CompletionCallbackPin &) =
                delete;

           private:
            TransferTask *task_;
        };
    };

    struct ThreadLocalSliceCache {
        ThreadLocalSliceCache() : head_(0), tail_(0) {
            lazy_delete_slices_.resize(kLazyDeleteSliceCapacity);
        }

        ~ThreadLocalSliceCache() {
            for (uint64_t i = tail_; i != head_; i++) {
                auto slice = lazy_delete_slices_[i % kLazyDeleteSliceCapacity];
                delete slice;
            }
        }

        Slice *allocate() {
            Slice *slice;

            if (head_ - tail_ == 0) {
                slice = new Slice();
                slice->from_cache = false;
            } else {
                slice = lazy_delete_slices_[tail_ % kLazyDeleteSliceCapacity];
                tail_++;
                slice->from_cache = true;
            }

            return slice;
        }

        void deallocate(Slice *slice) {
            slice->invokeCleanupOnce();
            slice->interned_peer_nic_path = nullptr;
#ifdef MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL
            Transport::releaseCongestionPermit(slice);
            slice->rdma_congestion_control_route = nullptr;
            slice->rdma_congestion_control_endpoint = nullptr;
            slice->rdma_congestion_control_endpoint_generation = 0;
            slice->rdma_congestion_control_window_episode = 0;
            if (slice->rdma_congestion_control_observed_blocked.load(
                    std::memory_order_relaxed))
                slice->rdma_congestion_control_observed_blocked.store(
                    false, std::memory_order_relaxed);
#endif

            if (head_ - tail_ == kLazyDeleteSliceCapacity) {
                delete slice;
                return;
            }
            lazy_delete_slices_[head_ % kLazyDeleteSliceCapacity] = slice;
            head_++;
        }

        const static size_t kLazyDeleteSliceCapacity = 65536;
        std::vector<Slice *> lazy_delete_slices_;
        uint64_t head_, tail_;
    };

    struct TransferTask {
        volatile uint64_t slice_count = 0;
        volatile uint64_t success_slice_count = 0;
        volatile uint64_t failed_slice_count = 0;
        // Keep handshake state on the same cacheline as the CQ counters.
        // markSuccess RMWs success_slice_count and completion_state; if
        // completion_state sat past offset 64 those would bounce two lines
        // across CQ workers.
        volatile bool completion_published = false;
        // Default sealed so tests/legacy markSuccess paths publish without an
        // explicit seal. Counter submit unseals, then sealTaskSubmission
        // republishes.
        volatile uint64_t completion_state = Slice::kCompletionSealBit;
        volatile uint64_t transferred_bytes = 0;
        volatile bool is_finished = false;
        uint64_t total_bytes = 0;
        BatchID batch_id = 0;

        // Pointer to the transport that handles this task, set by
        // MultiTransport::submitTransfer(). Used to delegate
        // transport-specific completion polling (e.g., CUDA stream
        // query for NVLink async transfers) in getTransferStatus().
        Transport *transport_ = nullptr;

#ifdef MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL
        // Allocated only when RDMA admission or feedback reports an anomaly.
        std::shared_ptr<adaptive_congestion_control::TaskCongestionObservation>
            congestion_observation;
        // Captured once per logical task from its actual Classic RDMA workers.
        TaskCongestionObserved<TaskCongestionControllerMode>
            rdma_congestion_control_mode;
#endif

#ifdef WITH_METRICS
        // Stamped once at submit and never cleared; zero means not stamped.
        std::chrono::steady_clock::time_point start_time;
        TransferRequest::OpCode metrics_opcode = TransferRequest::READ;
        // Separate flags until export and log collection are unified.
        // Accessed with __atomic builtins like is_finished (std::atomic would
        // make the task non-movable).
        volatile bool export_metrics_recorded = false;
        volatile bool log_metrics_recorded = false;
        // Set by the event-driven completion callback when it finishes the
        // task: steady_clock ticks (else 0) and COMPLETED or FAILED (else
        // WAITING). Atomic: a poll may read them while the callback writes.
        volatile int64_t end_ticks = 0;
        volatile int end_status = WAITING;
#endif

        // record the origin request
#ifdef USE_ASCEND_HETEROGENEOUS
        // need to modify the request's source address, changing it from an NPU
        // address to a CPU address.
        TransferRequest *request = nullptr;
#else
        const TransferRequest *request = nullptr;
#endif
        size_t request_count = 1;
        // record the slice list for freeing objects
        std::vector<Slice *> slice_list;
        ~TransferTask() {
            for (auto &slice : slice_list)
                Transport::getSliceCache().deallocate(slice);
        }
    };

    // One heap node per published event batch. Freeing the BatchDesc does
    // not unlink the queue.
    struct CompletionRecord {
        std::atomic<CompletionRecord *> next{nullptr};
        BatchID batch_id = 0;
        TransferStatus status{};
        // Drain and batch teardown claim this once. Delivered copies the id
        // out. Suppressed drops it. The loser does not touch the id.
        static constexpr uint32_t kOpen = 0;
        static constexpr uint32_t kDelivered = 1;
        static constexpr uint32_t kSuppressed = 2;
        std::atomic<uint32_t> claim{kOpen};
        // The queue and the batch each own a reference.
        std::atomic<uint32_t> refs{2};

        void suppress() {
            uint32_t expected = kOpen;
            claim.compare_exchange_strong(expected, kSuppressed,
                                          std::memory_order_acq_rel,
                                          std::memory_order_acquire);
        }

        static void release(CompletionRecord *record) {
            if (record->refs.fetch_sub(1, std::memory_order_acq_rel) == 1) {
                delete record;
            }
        }
    };

    struct BatchDesc {
        BatchID id;
        size_t batch_size;
        std::vector<TransferTask> task_list;
        void *context;  // for transport implementers.
        int64_t start_timestamp;

        // Track batch progress and notifies waiters
        std::atomic<bool> has_failure{false};
        std::atomic<bool> is_finished{
            false};  // Completion flag for wait predicate
        // Completion events do not populate the status-query byte cache.
        std::atomic<bool> status_cached{false};
        std::atomic<uint64_t> finished_transfer_bytes{0};
        std::atomic<uint64_t> finished_task_count{0};

        // Set before dispatch; true only if every submitted task uses a
        // transport that publishes completion without foreground polling.
        // As with task_list, submission and polling must be serialized.
        bool counter_eligible = false;

        // Opt-in for the engine-owned completion eventfd (RFC #5164 v1).
        // Set by enableBatchCompletionNotification before the first submit.
        // Only an event-enabled, counter-eligible batch installs
        // terminal_notify and writes the fd. Legacy batches leave this false
        // and keep today's submit/status path with no eventfd write.
        bool event_enabled = false;

        // Fills existing padding, keeping the legacy event fields in place.
        std::atomic<bool> cancelled{false};

        // Number of completion callbacks currently holding a pin on this
        // BatchDesc and therefore still allowed to read or update it and the
        // TransferTask objects in task_list. freeBatchID() must not delete
        // this object while a pin is held.
        std::atomic<uint64_t> active_completion_callbacks{0};

        // Installed once by enableBatchCompletionNotification. Null when
        // this batch did not opt in. The callback must not throw and must
        // not call getBatchTransferStatus.
        using TerminalNotifyFn = void (*)(void *ctx, BatchID batch_id,
                                          TransferStatus status);
        TerminalNotifyFn terminal_notify = nullptr;
        void *terminal_notify_ctx = nullptr;

        // Event-batch publish state. The queue node is not stored here.
        // Suppressed means freeBatchID won before publish, so the callback
        // must not enqueue. After publish, free and drain claim the node's
        // record. Drain does not need this object to drop a lost claim.
        static constexpr uint32_t kCompletionIdle = 0;
        static constexpr uint32_t kCompletionQueued = 1;
        static constexpr uint32_t kCompletionSuppressed = 2;
        std::atomic<uint32_t> completion_queue_state{kCompletionIdle};
        std::atomic<CompletionRecord *> completion_record{nullptr};

        // Event-batch completion latch (RFC #5164 v1). Separate from
        // finished_task_count, which EDC and the status path still use.
        //
        // Invariants:
        // - Armed to N+1 after rejection checks and before the first
        //   submitTransferTask (N = submitted tasks). Non-opt-in batches
        //   leave it at 0 and never touch it.
        // - Each finished task releases one token from finishIfComplete.
        //   Any future path that finishes a task (timeout, cancel) must
        //   go through finishIfComplete so the latch still publishes.
        // - The submit tail releases the extra token only on success.
        //   Whoever drops the counter to 0 is the single publisher.
        // - A failed submit never releases the extra token, so the latch
        //   never reaches 0 and nothing is erased from the ready queue.
        std::atomic<uint64_t> pending{0};

        // Keep the normal RDMA post path off task and batch cache lines.
        // `cancelled_batches` tracks active cancelled batches; `cancel_epoch`
        // advances once per false->true transition so workers scan queued
        // slices at most once per cancel event rather than on every post tick.
        // The posting gate orders these updates with workers.
        inline static std::atomic<size_t> cancelled_batches{0};
        inline static std::atomic<uint64_t> cancel_epoch{0};

        static uint64_t cancelEpoch() {
            return cancel_epoch.load(std::memory_order_acquire);
        }

        void markCancelled() {
            cancelled_batches.fetch_add(1, std::memory_order_relaxed);
            if (cancelled.exchange(true, std::memory_order_release)) {
                cancelled_batches.fetch_sub(1, std::memory_order_relaxed);
                return;
            }
            cancel_epoch.fetch_add(1, std::memory_order_release);
        }

        ~BatchDesc() {
            if (cancelled.load(std::memory_order_relaxed))
                cancelled_batches.fetch_sub(1, std::memory_order_relaxed);
            // Publishers must be quiescent before destruction. A consumer
            // may still hold the queue reference.
            if (auto *record = completion_record.exchange(
                    nullptr, std::memory_order_acq_rel)) {
                record->suppress();
                CompletionRecord::release(record);
            }
        }

        // Same accounting as a settled getBatchTransferStatus walk: a
        // FAILED task contributes no bytes.
        uint64_t settledTransferredBytes() const {
            uint64_t bytes = 0;
            for (const auto &task : task_list) {
                if (__atomic_load_n(&task.failed_slice_count,
                                    __ATOMIC_ACQUIRE) != 0)
                    continue;
                bytes +=
                    __atomic_load_n(&task.transferred_bytes, __ATOMIC_RELAXED);
            }
            return bytes;
        }

        // Publish COMPLETED or FAILED onto the engine queue. v1 does not
        // publish TIMEOUT or CANCELED. The notify target drops the event
        // if freeBatchID already suppressed it.
        void publishTerminalSnapshot() {
            if (terminal_notify == nullptr) return;
            TransferStatus status;
            status.s = has_failure.load(std::memory_order_acquire)
                           ? TransferStatusEnum::FAILED
                           : TransferStatusEnum::COMPLETED;
            status.transferred_bytes = settledTransferredBytes();
            terminal_notify(terminal_notify_ctx, id, status);
        }

        // Release one latch token. No-op for non-event batches. Whoever
        // observes the previous value as 1 publishes the terminal snapshot.
        void releaseCompletionLatchToken() {
            if (!event_enabled) return;
            if (pending.fetch_sub(1, std::memory_order_acq_rel) == 1) {
                publishTerminalSnapshot();
            }
        }

#ifndef USE_EVENT_DRIVEN_COMPLETION
        uint64_t completionThreshold() const {
            return event_enabled ? static_cast<uint64_t>(task_list.size())
                                 : static_cast<uint64_t>(batch_size);
        }

        void recordFinishedTasks(uint64_t count) {
            const auto prev =
                finished_task_count.fetch_add(count, std::memory_order_seq_cst);
            const uint64_t wake_at = completionThreshold();
            if (prev < wake_at && prev + count >= wake_at &&
                completion_waiters.load(std::memory_order_seq_cst) > 0) {
                {
                    std::lock_guard<std::mutex> lock(completion_mutex);
                }
                completion_cv.notify_all();
            }
        }

        void waitForCompletionCounter(int64_t remaining_ms) {
            const uint64_t wake_at = static_cast<uint64_t>(batch_size);
            if (!counter_eligible || wake_at == 0 ||
                task_list.size() != wake_at || remaining_ms <= 0 ||
                finished_task_count.load(std::memory_order_acquire) >=
                    wake_at) {
                return;
            }
            std::unique_lock<std::mutex> lock(completion_mutex);
            completion_waiters.fetch_add(1, std::memory_order_seq_cst);
            completion_cv.wait_for(
                lock, std::chrono::milliseconds(remaining_ms), [this, wake_at] {
                    return finished_task_count.load(
                               std::memory_order_seq_cst) >= wake_at;
                });
            completion_waiters.fetch_sub(1, std::memory_order_relaxed);
        }

        // Waiter count avoids taking completion_mutex on poll-only batches.
        std::atomic<uint32_t> completion_waiters{0};
#endif
        // Synchronization primitives for completion notification.
        std::mutex completion_mutex;
        std::condition_variable completion_cv;
    };

   public:
    virtual ~Transport() {}

    /// @brief Create a batch with specified maximum outstanding transfers.
    virtual BatchID allocateBatchID(size_t batch_size);

    /// @brief Free an allocated batch.
    /// May return BatchBusy while completion callbacks are still unwinding;
    /// the caller must retry then. MultiTransport wraps this with a deferred
    /// cleanup thread so engine callers see BatchCleanupDeferred instead.
    virtual Status freeBatchID(BatchID batch_id);

    /// @brief Submit a batch of transfer requests to the batch.
    /// @return The number of successfully submitted transfers on success. If
    /// that number is less than nr, errno is set.
    virtual Status submitTransfer(
        BatchID batch_id, const std::vector<TransferRequest> &entries) = 0;

    // Implementations must publish every slice synchronously before this
    // method returns. After any return status, no worker may append or publish
    // additional slices for these tasks.
    virtual Status submitTransferTask(
        const std::vector<TransferTask *> &task_list) {
        return Status::NotImplemented(
            "Transport::submitTransferTask is not implemented");
    }

    virtual Status submitTransferTaskGroup(
        const std::vector<TransferTask *> &task_list) {
        return submitTransferTask(task_list);
    }

    // Grouped transports must append slices in request order so scatter can
    // recover per-request status after a grouped task fails.
    virtual bool supportsGroupedScatter() const { return false; }

    // Opt in only if all tasks publish Slice completion without requiring
    // getTransferStatus() to drive progress. MultiTransport unseals those
    // tasks, submits, then seals each task after submitTransferTask() has
    // finished constructing its slices.
    virtual bool supportsBatchCompletionCounter() const { return false; }

    /// @brief Get the status of a submitted transfer. This function shall not
    /// be called again after completion.
    /// @return Return 1 on completed (either success or failure); 0 if still in
    /// progress.
    virtual Status getTransferStatus(BatchID batch_id, size_t task_id,
                                     TransferStatus &status) = 0;

    std::shared_ptr<TransferMetadata> &meta() { return metadata_; }

    struct BufferEntry {
        void *addr;
        size_t length;
    };

    virtual Status OpenChannel(const std::string &segment_name, SegmentID sid) {
        return Status::OK();
    }
    virtual Status CheckStatus(SegmentID sid) { return Status::OK(); }

    // Can an independent ordinary batch be submitted from a batch submit worker
    // without losing caller-thread context or execution dependencies?
    // This does not strengthen ordinary failure, timeout or cleanup semantics.
    virtual bool supportsParallelBatchSubmit() const { return false; }

   protected:
    virtual int install(std::string &local_server_name,
                        std::shared_ptr<TransferMetadata> meta,
                        std::shared_ptr<Topology> topo);

    std::string local_server_name_;
    std::shared_ptr<TransferMetadata> metadata_;

    RWSpinlock batch_desc_lock_;
    std::unordered_map<BatchID, std::shared_ptr<BatchDesc>> batch_desc_set_;

    static ThreadLocalSliceCache &getSliceCache();

   private:
#ifdef MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL
    static void releaseCongestionPermit(Slice *slice);
#endif

    virtual int registerLocalMemory(void *addr, size_t length,
                                    const std::string &location,
                                    bool remote_accessible,
                                    bool update_metadata = true) = 0;

    virtual int unregisterLocalMemory(void *addr,
                                      bool update_metadata = true) = 0;

    virtual int registerLocalMemoryBatch(
        const std::vector<BufferEntry> &buffer_list,
        const std::string &location) = 0;

    virtual int unregisterLocalMemoryBatch(
        const std::vector<void *> &addr_list) = 0;

    virtual const char *getName() const = 0;
};

inline bool Transport::isSliceCancelled(const Slice *slice) {
    if (!slice) return false;
    const TransferTask *task = slice->task.load(std::memory_order_acquire);
    if (!task || !task->batch_id) return false;
    return toBatchDesc(task->batch_id)
        .cancelled.load(std::memory_order_acquire);
}

}  // namespace mooncake

#endif  // TRANSPORT_H_
