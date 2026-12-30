// ThreadPool.h
#pragma once

#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <exception>
#include <functional>
#include <memory>
#include <mutex>
#include <queue>
#include <stdexcept>
#include <thread>
#include <utility>
#include <vector>

#include "common/noncopyable.h"

namespace mooncake {
/**
 * @class ThreadPool
 * @brief A thread pool implementation for concurrent task execution.
 *
 * Manages a fixed number of worker threads that process tasks from a queue.
 * Supports asynchronous enqueueing, synchronous fork-join parallelFor, and
 * RAII-scoped background launches.
 */
class ThreadPool : private NonMovable {
   public:
    class JobGuard : private NonCopyable {
       public:
        JobGuard() = default;
        ~JobGuard() { wait(); }
        JobGuard(JobGuard&&) noexcept = default;
        JobGuard& operator=(JobGuard&& other) noexcept {
            if (this != &other) {
                wait();
                state_ = std::move(other.state_);
            }
            return *this;
        }

        void wait() {
            if (!state_) {
                return;
            }
            {
                std::unique_lock<std::mutex> lock(state_->done_mutex);
                state_->done_cv.wait(lock,
                                     [&] { return state_->remaining == 0; });
            }
            state_.reset();
        }

        bool active() const noexcept { return state_ != nullptr; }

       private:
        friend class ThreadPool;
        struct State {
            std::mutex done_mutex;
            std::condition_variable done_cv;
            size_t remaining{0};
            std::function<void(size_t)> task;
        };
        explicit JobGuard(std::unique_ptr<State> state) noexcept
            : state_(std::move(state)) {}

        std::unique_ptr<State> state_;
    };

    /// Constructs a thread pool with specified number of worker threads
    explicit ThreadPool(size_t num_threads);

    /// Destructor (stops all threads and completes pending tasks)
    ~ThreadPool();

    /**
     * @brief Enqueues a task for execution
     * @tparam F Callable type
     * @tparam Args Argument types
     * @param f Callable object to execute
     * @param args Arguments to forward to the callable
     * @throws std::runtime_error if enqueued after stop
     */
    template <class F, class... Args>
    void enqueue(F&& f, Args&&... args);

    /**
     * @brief Executes fn(i) for i in [0, count) across the caller and up to
     *        size() pool workers, blocking until all work completes.
     *
     * Caller runs index 0 (and steals remaining work when count > workers + 1),
     * avoiding heap allocations per task. Rethrows the first exception observed
     * after all workers have finished.
     */
    template <class Fn>
    void parallelFor(size_t count, Fn&& fn);

    /**
     * @brief Launches worker_count background invocations of fn(worker_idx)
     *        and returns an RAII guard that joins them on destruction or
     *        wait().
     */
    template <class Fn>
    JobGuard launch(size_t worker_count, Fn&& fn);

    /// Stops the thread pool (waits for current tasks to complete)
    void stop();

    /// Number of worker threads in the pool
    size_t size() const { return workers.size(); }

   private:
    std::vector<std::thread> workers;         ///< Worker thread pool
    std::queue<std::function<void()>> tasks;  ///< Task queue

    std::mutex queue_mutex;             ///< Protects task queue access
    std::condition_variable condition;  ///< Synchronizes task assignment
    std::atomic<bool> stop_flag;        ///< Termination signal
};

/**
 * @brief Enqueues a task by wrapping it in a void() function object
 * @details Locks the queue, checks stop condition, and notifies a worker
 */
template <class F, class... Args>
void ThreadPool::enqueue(F&& f, Args&&... args) {
    auto task = std::make_shared<std::function<void()>>(
        [f = std::forward<F>(f),
         ... args = std::forward<Args>(args)]() mutable {
            std::invoke(f, args...);
        });
    {
        std::unique_lock<std::mutex> lock(queue_mutex);
        if (stop_flag) {
            throw std::runtime_error("enqueue on stopped ThreadPool");
        }
        tasks.emplace([task] { (*task)(); });
    }
    condition.notify_one();  ///< Wake one waiting worker
}

template <class Fn>
void ThreadPool::parallelFor(size_t count, Fn&& fn) {
    if (count == 0) {
        return;
    }
    if (count == 1 || workers.empty()) {
        for (size_t i = 0; i < count; ++i) {
            fn(i);
        }
        return;
    }

    const size_t bg = std::min(count - 1, workers.size());
    const bool direct_lane = (count <= bg + 1);

    struct ParallelState {
        ParallelState(Fn& f, size_t c, bool d, size_t start_idx) noexcept
            : fn(f), count(c), direct_lane(d), next_idx(start_idx) {}

        Fn& fn;
        size_t count;
        bool direct_lane;
        std::atomic<size_t> next_idx;
        std::mutex done_mutex;
        std::condition_variable done_cv;
        size_t remaining{0};
        std::exception_ptr first_exception;

        void RunLane(size_t first_idx) {
            try {
                fn(first_idx);
                if (!direct_lane) {
                    for (size_t idx =
                             next_idx.fetch_add(1, std::memory_order_relaxed);
                         idx < count; idx = next_idx.fetch_add(
                                          1, std::memory_order_relaxed)) {
                        fn(idx);
                    }
                }
            } catch (...) {
                std::lock_guard<std::mutex> lock(done_mutex);
                if (!first_exception) {
                    first_exception = std::current_exception();
                }
            }
        }
    } state(fn, count, direct_lane, bg + 1);

    struct JoinGuard {
        ParallelState& state;
        ~JoinGuard() {
            std::unique_lock<std::mutex> lock(state.done_mutex);
            state.done_cv.wait(lock, [&] { return state.remaining == 0; });
        }
    } join_guard{state};

    try {
        std::unique_lock<std::mutex> lock(queue_mutex);
        if (stop_flag) {
            throw std::runtime_error("parallelFor on stopped ThreadPool");
        }
        for (size_t w = 0; w < bg; ++w) {
            const size_t first_idx = w + 1;
            tasks.emplace([&state, first_idx] {
                state.RunLane(first_idx);
                std::lock_guard<std::mutex> done_lock(state.done_mutex);
                if (--state.remaining == 0) {
                    state.done_cv.notify_one();
                }
            });
            ++state.remaining;
        }
    } catch (...) {
        condition.notify_all();
        throw;
    }
    condition.notify_all();

    state.RunLane(0);
    {
        std::unique_lock<std::mutex> lock(state.done_mutex);
        state.done_cv.wait(lock, [&] { return state.remaining == 0; });
    }
    if (state.first_exception) {
        std::rethrow_exception(state.first_exception);
    }
}

template <class Fn>
ThreadPool::JobGuard ThreadPool::launch(size_t worker_count, Fn&& fn) {
    const size_t n = std::min(worker_count, workers.size());
    if (n == 0) {
        return {};
    }
    auto state = std::make_unique<JobGuard::State>();
    state->task = std::forward<Fn>(fn);
    JobGuard::State* raw = state.get();
    JobGuard guard(std::move(state));
    try {
        std::unique_lock<std::mutex> lock(queue_mutex);
        if (stop_flag) {
            throw std::runtime_error("launch on stopped ThreadPool");
        }
        for (size_t w = 0; w < n; ++w) {
            tasks.emplace([raw, w] {
                try {
                    raw->task(w);
                } catch (...) {
                    // Background launch tasks own their own error reporting;
                    // always decrement remaining so JobGuard never deadlocks.
                }
                std::lock_guard<std::mutex> done_lock(raw->done_mutex);
                if (--raw->remaining == 0) {
                    raw->done_cv.notify_one();
                }
            });
            ++raw->remaining;
        }
    } catch (...) {
        condition.notify_all();
        throw;
    }
    condition.notify_all();
    return guard;
}

}  // namespace mooncake
