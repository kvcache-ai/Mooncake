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
#include <memory>

namespace mooncake {
namespace tent {

namespace {
struct SlotRegistry {
    std::mutex mutex;
    std::vector<size_t> free_slots;
    size_t next_slot = 0;
    std::atomic<uint64_t> next_gen{1};
};

// Intentionally leaked to avoid static destruction order fiasco when
// function-local static Slab<T> singletons are destroyed at process exit.
SlotRegistry &getSlotRegistry() {
    static auto *registry = new SlotRegistry();
    return *registry;
}

thread_local std::vector<std::unique_ptr<SlabBase::ThreadLocal>> tl_slabs;
}  // namespace

SlabBase::SlabBase(size_t block_size)
    : block_size_(block_size), state_(std::make_shared<SharedState>()) {
    auto &reg = getSlotRegistry();
    generation_ = reg.next_gen.fetch_add(1, std::memory_order_relaxed);
    std::lock_guard<std::mutex> lock(reg.mutex);
    if (!reg.free_slots.empty()) {
        slab_index_ = reg.free_slots.back();
        reg.free_slots.pop_back();
    } else {
        slab_index_ = reg.next_slot++;
    }
}

SlabBase::~SlabBase() {
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->alive.store(false, std::memory_order_release);
        state_->free_list.clear();
    }
    state_.reset();
    auto &reg = getSlotRegistry();
    std::lock_guard<std::mutex> lock(reg.mutex);
    reg.free_slots.push_back(slab_index_);
}

SlabBase::ThreadLocal &SlabBase::getThreadLocal() {
    if (slab_index_ < tl_slabs.size()) {
        auto *slot = tl_slabs[slab_index_].get();
        if (slot && slot->generation == generation_) {
            return *slot;
        }
    }
    return getThreadLocalSlow();
}

SlabBase::ThreadLocal &SlabBase::getThreadLocalSlow() {
    for (auto &entry : tl_slabs) {
        if (entry && entry->expired()) {
            entry.reset();
        }
    }
    if (slab_index_ >= tl_slabs.size()) {
        tl_slabs.resize(slab_index_ + 1);
    }
    tl_slabs[slab_index_] =
        std::make_unique<SlabBase::ThreadLocal>(generation_, state_);
    return *tl_slabs[slab_index_];
}

void *SlabBase::allocate() {
    auto &tl_slice = getThreadLocal();
    void *object = nullptr;
    if (tl_slice.dequeue(object)) return object;

    std::lock_guard<std::mutex> global_lock(state_->mutex);
    while (tl_slice.size() < kTransferBatchSize && !state_->free_list.empty()) {
        tl_slice.enqueue(state_->free_list.back());
        state_->free_list.pop_back();
    }

    if (tl_slice.empty()) {
        void *slab = malloc(kAllocateBatchSize * block_size_);
        if (!slab) return nullptr;
        state_->alloc_list.push_back(slab);
        for (size_t i = 0; i < kAllocateBatchSize; ++i)
            tl_slice.enqueue(static_cast<char *>(slab) + i * block_size_);
    }

    tl_slice.dequeue(object);
    return object;
}

void SlabBase::deallocate(void *object) {
    if (!object) return;
    try {
        auto &tl_slice = getThreadLocal();
        if (tl_slice.full()) {
            std::lock_guard<std::mutex> global_lock(state_->mutex);
            state_->free_list.reserve(state_->free_list.size() +
                                      kTransferBatchSize);
            for (size_t i = 0; i < kTransferBatchSize; ++i) {
                void *item = nullptr;
                if (!tl_slice.dequeue(item)) break;
                state_->free_list.push_back(item);
            }
        }
        tl_slice.enqueue(object);
    } catch (...) {
        // Deallocation may run from destructors; never terminate on OOM.
        // The underlying slab chunk remains tracked in state_->alloc_list.
    }
}

}  // namespace tent
}  // namespace mooncake
