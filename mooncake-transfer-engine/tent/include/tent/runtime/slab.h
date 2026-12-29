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

#include <algorithm>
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

        // What dequeue() returns after `n` more calls, null if unknown.
        void *peek(size_t n) const {
            return n < count ? buffer[(head + n) & kMask] : nullptr;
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

    // This thread's cache of free blocks. Valid while the thread runs.
    ThreadLocal &getThreadLocal();

    void *allocate() { return allocate(getThreadLocal()); }
    void deallocate(void *object) {
        if (!object) return;
        if (auto *local = findThreadLocal()) deallocate(object, *local);
    }
    // getThreadLocal() for a caller that must not throw. Null when a new cache
    // cannot be allocated: deallocation may run from destructors and never
    // terminates on OOM, and an unreturned block stays tracked in alloc_list.
    ThreadLocal *findThreadLocal() noexcept;

    // For a caller with many blocks to go, which looks its cache up once.
    void *allocate(ThreadLocal &local) {
        void *object = nullptr;
        if (!local.dequeue(object)) return refill(local);
        // Another thread may have used the free blocks last (RDMA slices and
        // tasks go through a worker). The caller is about to construct an
        // object in each, so fetch one a few calls ahead for writing.
        constexpr size_t kPrefetchAhead = 4;
        constexpr size_t kPrefetchBytes = 256;
        if (const char *ahead =
                static_cast<const char *>(local.peek(kPrefetchAhead))) {
            const size_t bytes = std::min(block_size_, kPrefetchBytes);
            for (size_t line = 0; line < bytes; line += 64)
                __builtin_prefetch(ahead + line, 1);
        }
        return object;
    }
    void deallocate(void *object, ThreadLocal &local) {
        if (local.full())
            spill(object, local);
        else
            local.enqueue(object);
    }

   private:
    ThreadLocal &getThreadLocalSlow();
    // The parts of allocate() and deallocate() that take the shared lock.
    void *refill(ThreadLocal &local);
    void spill(void *object, ThreadLocal &local);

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

    // allocate() and deallocate() for a loop over many objects. Not to be
    // kept: it is this thread's, and only while the thread runs.
    class Local {
       public:
        explicit Local(SlabBase &base)
            : base_(base), local_(base.findThreadLocal()) {}

        template <typename... Args>
        T *allocate(Args &&...args) {
            void *memory = local_ ? base_.allocate(*local_) : nullptr;
            if (!memory) return nullptr;
            return new (memory) T(std::forward<Args>(args)...);
        }

        void deallocate(T *object) {
            if (!object) return;
            object->~T();
            if (local_) base_.deallocate(object, *local_);
        }

       private:
        SlabBase &base_;
        SlabBase::ThreadLocal *local_;
    };
    Local local() { return Local(base); }

   private:
    SlabBase base;
};

}  // namespace tent
}  // namespace mooncake

#endif  // SLAB_H_
