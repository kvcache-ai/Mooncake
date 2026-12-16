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

#ifndef SLAB_H_
#define SLAB_H_

#include <array>
#include <atomic>
#include <cstdint>
#include <cstdlib>
#include <memory>
#include <mutex>
#include <utility>
#include <vector>

namespace mooncake {
namespace tent {

class SlabBase {
   public:
    struct SharedState {
        std::mutex mutex;
        std::vector<void *> free_list;
        std::vector<void *> alloc_list;
        std::atomic<bool> alive{true};

        ~SharedState() {
            for (auto entry : alloc_list) free(entry);
            alloc_list.clear();
            free_list.clear();
        }
    };

    explicit SlabBase(size_t block_size);

    ~SlabBase();

    SlabBase(const SlabBase &) = delete;
    SlabBase &operator=(const SlabBase &) = delete;

    void *allocate();

    void deallocate(void *object);

    // constexpr so ODR-use (for example gtest binding a const reference) does
    // not need an out-of-line definition.
    static constexpr size_t kMaxFreeListSizeInThread = 4096;
    static constexpr size_t kTransferBatchSize = kMaxFreeListSizeInThread / 2;
    static constexpr size_t kAllocateBatchSize = 512;
    static_assert((kMaxFreeListSizeInThread & (kMaxFreeListSizeInThread - 1)) ==
                      0,
                  "kMaxFreeListSizeInThread must be a power of two");

    struct ThreadLocal {
       public:
        ThreadLocal(uint64_t gen, std::weak_ptr<SharedState> owner)
            : generation(gen), owner_(std::move(owner)) {}
        ThreadLocal(const ThreadLocal &) = delete;
        ThreadLocal &operator=(const ThreadLocal &) = delete;

        // noexcept: reserve/push_back can throw. Unreturned blocks remain in
        // state->alloc_list and are freed with the owning SharedState.
        ~ThreadLocal() noexcept {
            if (count == 0) return;
            auto state = owner_.lock();
            if (!state) return;
            try {
                std::lock_guard<std::mutex> global_lock(state->mutex);
                if (!state->alive.load(std::memory_order_acquire)) return;
                state->free_list.reserve(state->free_list.size() + count);
                void *item = nullptr;
                while (dequeue(item)) {
                    state->free_list.push_back(item);
                }
            } catch (...) {
            }
        }

        bool enqueue(void *item) {
            if (full()) return false;
            buffer[tail] = item;
            tail = (tail + 1) & kMask;
            ++count;
            return true;
        }

        bool dequeue(void *&item) {
            if (empty()) return false;
            item = buffer[head];
            head = (head + 1) & kMask;
            --count;
            return true;
        }

        bool empty() const { return count == 0; }
        bool full() const { return count == kMaxFreeListSizeInThread; }
        size_t size() const { return count; }
        bool expired() const { return owner_.expired(); }

        const uint64_t generation;

       private:
        static constexpr size_t kMask = kMaxFreeListSizeInThread - 1;
        std::weak_ptr<SharedState> owner_;
        std::array<void *, kMaxFreeListSizeInThread> buffer;
        size_t head = 0, tail = 0, count = 0;
    };

   private:
    ThreadLocal &getThreadLocal();
    ThreadLocal &getThreadLocalSlow();

    const size_t block_size_;
    size_t slab_index_;
    uint64_t generation_;
    std::shared_ptr<SharedState> state_;
};

template <class T>
class Slab {
   public:
    static Slab &Get() {
        static Slab<T> instance;
        return instance;
    }

   public:
    Slab() : base(sizeof(T)) {}

    ~Slab() = default;

    template <typename... Args>
    T *allocate(Args &&...args) {
        void *memory = base.allocate();
        if (!memory) return nullptr;
        return new (memory) T(std::forward<Args>(args)...);
    }

    void deallocate(T *object) {
        if (object) {
            object->~T();
            base.deallocate(object);
        }
    }

   private:
    SlabBase base;
};

}  // namespace tent
}  // namespace mooncake

#endif  // SLAB_H_
