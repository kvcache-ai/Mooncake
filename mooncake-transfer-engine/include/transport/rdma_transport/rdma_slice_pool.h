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

#ifndef RDMA_SLICE_POOL_H
#define RDMA_SLICE_POOL_H

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <vector>

#include "transport/transport.h"

namespace mooncake {

// Internal growing FIFO slice pool for Classic RDMA small-page batches.
// Keeps Transport::ThreadLocalSliceCache in public transport.h untouched so
// there is no public-header layout or inline ABI change; slices allocated here
// are still plain `new Transport::Slice()` objects, so any caller that destroys
// a TransferTask outside MultiTransport::freeBatchID() safely falls back to
// Transport::getSliceCache().deallocate().
class RdmaSlicePool {
   public:
    static constexpr size_t kInitialCapacity = 4096;
    static constexpr size_t kMaxCapacity = 65536;
    static constexpr size_t kMaxCachedVecCapacity = 4;

    RdmaSlicePool()
        : lazy_delete_slices_(kInitialCapacity), head_(0), tail_(0) {}

    ~RdmaSlicePool() {
        const size_t mask = lazy_delete_slices_.size() - 1;
        for (uint64_t i = tail_; i != head_; ++i) {
            delete lazy_delete_slices_[i & mask];
        }
    }

    RdmaSlicePool(const RdmaSlicePool&) = delete;
    RdmaSlicePool& operator=(const RdmaSlicePool&) = delete;

    static RdmaSlicePool& get();

    Transport::Slice* allocate(
        Transport::ThreadLocalSliceCache* fallback = nullptr) {
        if (head_ != tail_) {
            const size_t mask = lazy_delete_slices_.size() - 1;
            Transport::Slice* slice = lazy_delete_slices_[tail_ & mask];
            ++tail_;
            slice->from_cache = true;
            return slice;
        }
        if (fallback != nullptr) {
            return fallback->allocate();
        }
        auto* slice = new Transport::Slice();
        slice->from_cache = false;
        return slice;
    }

    void deallocate(Transport::Slice* slice) {
        // Terminal markSuccess/markFailed already ran cleanup. This covers
        // slices that never reached a terminal publish, and clearing
        // cleanup_arg keeps a pooled slice from carrying a stale transport
        // cookie (e.g. a registration lease) into its next use.
        slice->invokeCleanupOnce();
        slice->cleanup_arg = nullptr;
        slice->interned_peer_nic_path = nullptr;
#ifdef MOONCAKE_ENABLE_ADAPTIVE_CONGESTION_CONTROL
        adaptive_congestion_control::complete(
            slice->rdma_congestion_control_permit,
            adaptive_congestion_control::OutcomeClass::kDerivedFlush,
            adaptive_congestion_control::FailureScope::kOperation);
        slice->rdma_congestion_control_route = nullptr;
        slice->rdma_congestion_control_endpoint = nullptr;
        slice->rdma_congestion_control_endpoint_generation = 0;
        slice->rdma_congestion_control_window_episode = 0;
        if (slice->rdma_congestion_control_observed_blocked.load(
                std::memory_order_relaxed)) {
            slice->rdma_congestion_control_observed_blocked.store(
                false, std::memory_order_relaxed);
        }
#endif

        const size_t count = static_cast<size_t>(head_ - tail_);
        if (count == lazy_delete_slices_.size()) {
            if (count >= kMaxCapacity || !grow()) {
                delete slice;
                return;
            }
        }
        const size_t mask = lazy_delete_slices_.size() - 1;
        lazy_delete_slices_[head_ & mask] = slice;
        ++head_;
    }

    // Reuse empty std::vector<Slice*> backing buffers across RDMA batches so
    // single-slice tasks avoid per-task malloc/free without changing the
    // public TransferTask::slice_list type in transport.h.
    void acquireSliceList(std::vector<Transport::Slice*>& dst) noexcept {
        if (dst.capacity() == 0 && !free_slice_lists_.empty()) {
            dst = std::move(free_slice_lists_.back());
            free_slice_lists_.pop_back();
        }
    }

    void recycleSliceList(std::vector<Transport::Slice*>& src) noexcept {
        src.clear();
        const size_t cap = src.capacity();
        if (cap > 0 && cap <= kMaxCachedVecCapacity &&
            free_slice_lists_.size() < kMaxCapacity) {
            try {
                free_slice_lists_.push_back(std::move(src));
            } catch (...) {
                // OOM on pool vector growth: leave src to be freed normally.
            }
        }
    }

   private:
    bool grow() noexcept {
        const size_t old_cap = lazy_delete_slices_.size();
        const size_t new_cap = std::min(old_cap * 2, size_t{kMaxCapacity});
        try {
            std::vector<Transport::Slice*> next(new_cap);
            const size_t old_mask = old_cap - 1;
            const size_t count = static_cast<size_t>(head_ - tail_);
            for (size_t i = 0; i < count; ++i) {
                next[i] = lazy_delete_slices_[(tail_ + i) & old_mask];
            }
            lazy_delete_slices_.swap(next);
            tail_ = 0;
            head_ = count;
            return true;
        } catch (...) {
            return false;
        }
    }

    std::vector<Transport::Slice*> lazy_delete_slices_;
    uint64_t head_;
    uint64_t tail_;
    std::vector<std::vector<Transport::Slice*>> free_slice_lists_;
};

}  // namespace mooncake

#endif  // RDMA_SLICE_POOL_H
