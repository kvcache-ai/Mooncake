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

#include "tent/runtime/slab.h"

#include <atomic>
#include <unordered_map>

namespace mooncake {
namespace tent {

static std::atomic<uint64_t> g_next_slab_index(1);
thread_local std::unordered_map<uint64_t, SlabBase::ThreadLocal> tl_slice_set;

SlabBase::SlabBase(size_t block_size)
    : block_size_(block_size),
      slab_index_(g_next_slab_index.fetch_add(1, std::memory_order_relaxed)),
      state_(std::make_shared<SharedState>()) {}

SlabBase::~SlabBase() {
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->alive.store(false, std::memory_order_release);
        state_->free_list.clear();
    }
    for (auto entry : alloc_list_) free(entry);
    alloc_list_.clear();
}

SlabBase::ThreadLocal &SlabBase::getThreadLocal() {
    auto it = tl_slice_set.find(slab_index_);
    if (it != tl_slice_set.end()) return it->second;

    // Cold path: opportunistically sweep entries whose owning SlabBase is gone.
    for (auto cur = tl_slice_set.begin(); cur != tl_slice_set.end();) {
        if (!cur->second.state ||
            !cur->second.state->alive.load(std::memory_order_acquire)) {
            cur = tl_slice_set.erase(cur);
        } else {
            ++cur;
        }
    }

    auto &tl_slice = tl_slice_set.try_emplace(slab_index_).first->second;
    tl_slice.state = state_;
    return tl_slice;
}

void *SlabBase::allocate() {
    auto &tl_slice = getThreadLocal();
    void *object = nullptr;
    if (tl_slice.dequeue(object)) return object;

    std::lock_guard<std::mutex> global_lock(state_->mutex);
    while (!tl_slice.full() && !state_->free_list.empty()) {
        tl_slice.enqueue(state_->free_list.front());
        state_->free_list.pop_front();
    }

    if (tl_slice.empty()) {
        void *slab = malloc(kAllocateBatchSize * block_size_);
        if (!slab) return nullptr;
        alloc_list_.push_back(slab);
        for (size_t i = 0; i < kAllocateBatchSize; ++i)
            tl_slice.enqueue((char *)slab + i * block_size_);
    }

    tl_slice.dequeue(object);
    return object;
}

void SlabBase::deallocate(void *object) {
    auto &tl_slice = getThreadLocal();
    if (tl_slice.full()) {
        std::lock_guard<std::mutex> global_lock(state_->mutex);
        while (!tl_slice.empty()) {
            void *item = nullptr;
            tl_slice.dequeue(item);
            state_->free_list.push_back(item);
        }
    }
    tl_slice.enqueue(object);
}

}  // namespace tent
}  // namespace mooncake
