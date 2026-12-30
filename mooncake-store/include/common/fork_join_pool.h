#pragma once

#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <functional>
#include <mutex>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

namespace mooncake {

// Exception-safe one-shot helper for cold-path parallel loops without keeping
// persistent threads. Caller executes index 0 while `workers - 1` temporary
// threads execute indices `1 .. workers - 1`.
template <typename Fn>
void RunParallelThreads(size_t workers, Fn&& fn) {
    if (workers == 0) return;
    if (workers == 1) {
        fn(static_cast<size_t>(0));
        return;
    }
    std::mutex err_mutex;
    std::exception_ptr worker_exception;
    {
        std::vector<std::thread> threads;
        threads.reserve(workers - 1);
        struct JoinGuard {
            std::vector<std::thread>& threads;
            ~JoinGuard() {
                for (auto& t : threads) {
                    if (t.joinable()) t.join();
                }
            }
        } join_guard{threads};
        for (size_t i = 1; i < workers; ++i) {
            threads.emplace_back([&, i]() {
                try {
                    fn(i);
                } catch (...) {
                    std::lock_guard<std::mutex> lock(err_mutex);
                    if (!worker_exception) {
                        worker_exception = std::current_exception();
                    }
                }
            });
        }
        fn(static_cast<size_t>(0));
    }
    if (worker_exception) std::rethrow_exception(worker_exception);
}

// Persistent zero-allocation epoch-barrier worker pool.
// Owns `max_workers` background threads. `ParallelFor(count, fn)` runs lane 0
// on the caller and dispatches `1 .. count - 1` across background workers with
// zero heap allocation and an RAII join barrier. `Launch(worker_count, task)`
// runs background workers asynchronously while the caller consumes output.
class ForkJoinPool {
   public:
    class JobGuard {
       public:
        explicit JobGuard(ForkJoinPool* pool) noexcept : pool_(pool) {}
        JobGuard(const JobGuard&) = delete;
        JobGuard& operator=(const JobGuard&) = delete;
        ~JobGuard() {
            if (pool_ != nullptr) pool_->Wait();
        }

       private:
        ForkJoinPool* pool_{nullptr};
    };

    explicit ForkJoinPool(size_t max_workers) {
        workers_.reserve(max_workers);
        try {
            for (size_t w = 0; w < max_workers; ++w) {
                workers_.emplace_back([this, w] { WorkerLoop(w); });
            }
        } catch (...) {
            Stop();
            throw;
        }
    }

    ~ForkJoinPool() { Stop(); }
    ForkJoinPool(const ForkJoinPool&) = delete;
    ForkJoinPool& operator=(const ForkJoinPool&) = delete;

    size_t WorkerCount() const noexcept { return workers_.size(); }

    template <typename Fn>
    void ParallelFor(size_t count, Fn&& fn) {
        if (count == 0) return;
        if (count == 1 || workers_.empty()) {
            for (size_t i = 0; i < count; ++i) fn(i);
            return;
        }
        const size_t bg = std::min(count - 1, workers_.size());
        const bool direct_lane = (count <= bg + 1);
        std::atomic<size_t> next_idx{bg + 1};
        auto run_lane = [&](size_t first_idx) {
            fn(first_idx);
            if (!direct_lane) {
                for (size_t idx =
                         next_idx.fetch_add(1, std::memory_order_relaxed);
                     idx < count;
                     idx = next_idx.fetch_add(1, std::memory_order_relaxed)) {
                    fn(idx);
                }
            }
        };
        using LaneFn = decltype(run_lane);
        auto trampoline = +[](void* raw, size_t worker_id) {
            (*static_cast<LaneFn*>(raw))(worker_id + 1);
        };
        std::exception_ptr caller_exception;
        {
            JobGuard guard = LaunchImpl(bg, trampoline, &run_lane, nullptr);
            try {
                run_lane(0);
            } catch (...) {
                caller_exception = std::current_exception();
            }
        }
        if (caller_exception) std::rethrow_exception(caller_exception);
        if (worker_exception_) {
            std::rethrow_exception(std::exchange(worker_exception_, nullptr));
        }
    }

    JobGuard Launch(size_t worker_count, std::function<void()> task) {
        auto trampoline = +[](void* raw, size_t) {
            (*static_cast<std::function<void()>*>(raw))();
        };
        return LaunchImpl(worker_count, trampoline, &owned_task_,
                          std::move(task));
    }

    void Wait() {
        std::unique_lock<std::mutex> lock(mutex_);
        done_cv_.wait(lock, [this] { return active_workers_ == 0; });
        raw_fn_ = nullptr;
        raw_ctx_ = nullptr;
        owned_task_ = nullptr;
    }

   private:
    using RawFn = void (*)(void*, size_t);

    JobGuard LaunchImpl(size_t worker_count, RawFn fn, void* ctx,
                        std::function<void()> owned) {
        std::unique_lock<std::mutex> lock(mutex_);
        done_cv_.wait(lock, [this] { return active_workers_ == 0; });
        const size_t n = std::min(worker_count, workers_.size());
        if (n == 0) return JobGuard(nullptr);
        owned_task_ = std::move(owned);
        raw_fn_ = fn;
        raw_ctx_ = ctx;
        worker_exception_ = nullptr;
        requested_workers_ = n;
        active_workers_ = n;
        ++job_epoch_;
        lock.unlock();
        worker_cv_.notify_all();
        return JobGuard(this);
    }

    void Stop() {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            stop_ = true;
        }
        worker_cv_.notify_all();
        for (auto& t : workers_) {
            if (t.joinable()) t.join();
        }
        workers_.clear();
    }

    void WorkerLoop(size_t worker_id) {
        uint64_t seen_epoch = 0;
        while (true) {
            RawFn fn = nullptr;
            void* ctx = nullptr;
            {
                std::unique_lock<std::mutex> lock(mutex_);
                worker_cv_.wait(lock, [&] {
                    return stop_ || (job_epoch_ != seen_epoch &&
                                     worker_id < requested_workers_);
                });
                if (stop_) return;
                seen_epoch = job_epoch_;
                fn = raw_fn_;
                ctx = raw_ctx_;
            }
            std::exception_ptr ex;
            if (fn != nullptr) {
                try {
                    fn(ctx, worker_id);
                } catch (...) {
                    ex = std::current_exception();
                }
            }
            bool all_done = false;
            {
                std::lock_guard<std::mutex> lock(mutex_);
                if (ex && !worker_exception_) worker_exception_ = ex;
                all_done = (--active_workers_ == 0);
            }
            if (all_done) done_cv_.notify_all();
        }
    }

    std::mutex mutex_;
    std::condition_variable worker_cv_;
    std::condition_variable done_cv_;
    std::vector<std::thread> workers_;
    uint64_t job_epoch_{0};
    size_t requested_workers_{0};
    size_t active_workers_{0};
    RawFn raw_fn_{nullptr};
    void* raw_ctx_{nullptr};
    std::function<void()> owned_task_;
    std::exception_ptr worker_exception_;
    bool stop_{false};
};

}  // namespace mooncake
