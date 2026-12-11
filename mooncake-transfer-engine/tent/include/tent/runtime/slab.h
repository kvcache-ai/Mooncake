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
#include <list>
#include <memory>
#include <mutex>

namespace mooncake {
namespace tent {

class SlabBase {
   private:
    struct SharedState {
        std::mutex mutex;
        std::list<void *> free_list;
        std::atomic<bool> alive{true};
    };

   public:
    SlabBase(size_t block_size);

    ~SlabBase();

    SlabBase(const SlabBase &) = delete;
    SlabBase &operator=(const SlabBase &) = delete;

    void *allocate();

    void deallocate(void *object);

    // constexpr so ODR-use (for example gtest binding a const reference) does
    // not need an out-of-line definition.
    static constexpr size_t kMaxFreeListSizeInThread = 128;
    static constexpr size_t kAllocateBatchSize = 128;

    struct ThreadLocal {
       public:
        ThreadLocal() = default;
        ThreadLocal(const ThreadLocal &) = delete;
        ThreadLocal &operator=(const ThreadLocal &) = delete;

        // noexcept: push_back allocates a list node and can throw. Unreturned
        // blocks remain in alloc_list_ and are freed with the owning SlabBase.
        ~ThreadLocal() noexcept {
            if (empty() || !state) return;
            try {
                std::lock_guard<std::mutex> lock(state->mutex);
                if (!state->alive.load(std::memory_order_acquire)) return;
                while (!empty()) {
                    void *item = nullptr;
                    dequeue(item);
                    state->free_list.push_back(item);
                }
            } catch (...) {
            }
        }

        bool enqueue(void *item) {
            if (full()) return false;
            buffer[tail] = item;
            tail = (tail + 1) % kMaxFreeListSizeInThread;
            ++count;
            return true;
        }

        bool dequeue(void *&item) {
            if (empty()) return false;
            item = buffer[head];
            head = (head + 1) % kMaxFreeListSizeInThread;
            --count;
            return true;
        }

        bool empty() const { return count == 0; }
        bool full() const { return count == kMaxFreeListSizeInThread; }
        size_t size() const { return count; }

        std::shared_ptr<SharedState> state;

       private:
        std::array<void *, kMaxFreeListSizeInThread> buffer;
        int head = 0, tail = 0, count = 0;
    };

   private:
    ThreadLocal &getThreadLocal();

    const size_t block_size_;
    uint64_t slab_index_;
    std::shared_ptr<SharedState> state_;
    std::list<void *> alloc_list_;
};

template <class T>
class Slab {
   public:
    static Slab &Get() {
        static Slab<T> g_slice;
        return g_slice;
    }

   public:
    Slab() : base(sizeof(T)) {}

    virtual ~Slab() {}

    T *allocate() {
        auto ptr = (T *)base.allocate();
        if (ptr) new (ptr) T();
        return ptr;
    }

    void deallocate(T *object) {
        object->~T();
        return base.deallocate(object);
    }

   private:
    SlabBase base;
};
}  // namespace tent
}  // namespace mooncake

#endif  // SLAB_H_
