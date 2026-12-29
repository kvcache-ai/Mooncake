#include "io_worker_pool.h"

#include <condition_variable>
#include <list>
#include <mutex>
#include <new>
#include <optional>
#include <string>
#include <thread>
#include <utility>

#include <glog/logging.h>
#if defined(__linux__) || defined(__APPLE__)
#include <pthread.h>
#endif
#ifdef __linux__
#include <sys/syscall.h>
#include <unistd.h>
#endif

namespace mooncake {

struct IoWorkerPool::TaskGroup::State {
    std::optional<ErrorCode> Error() {
        std::lock_guard lock(mutex);
        return error;
    }

    void Finish(Result result) {
        {
            std::lock_guard lock(mutex);
            if (!result && !error) error = result.error();
            if (--remaining != 0) return;
        }

        // No other worker can update the result once the last job reports.
        // Release the callback and its captures before publishing completion.
        auto finalize = std::move(complete);
        if (finalize) {
            try {
                result = finalize(error ? Result(tl::make_unexpected(*error))
                                        : Result{});
            } catch (...) {
                result = tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
            }
            finalize = {};
        }
        {
            std::lock_guard lock(mutex);
            if (!result && !error) error = result.error();
            finished = true;
        }
        done.notify_all();
    }

    // Initialized before publication. Thereafter the mutex protects the
    // completion state and only the last job consumes the finalizer.
    std::mutex mutex;
    std::condition_variable done;
    std::optional<ErrorCode> error;
    size_t remaining = 0;
    bool finished = true;
    Complete complete;
};

class IoWorkerPool::Impl {
    struct Node {
        std::shared_ptr<TaskGroup::State> group;
        Task run;
        size_t queue;
    };

    struct Queue {
        std::condition_variable ready;
        std::list<Node> jobs;
    };

   public:
    ~Impl() { Shutdown(); }

    void Start(size_t workers, std::string_view name_prefix, Ready ready,
               std::chrono::milliseconds backoff) {
        ready_ = std::move(ready);
        backoff_ = backoff;
        queues_.reserve(workers);
        workers_.reserve(workers);
        for (size_t i = 0; i < workers; ++i) {
            queues_.push_back(std::make_unique<Queue>());
        }
        for (size_t i = 0; i < workers; ++i) {
            auto name = std::string(name_prefix) + std::to_string(i);
            // Linux thread names have room for 15 characters plus NUL.
            if (name.size() > 15) name.resize(15);
            workers_.emplace_back(
                [this, i, name = std::move(name)] { Work(i, name); });
        }
    }

    tl::expected<std::vector<TaskGroup>, ErrorCode> SubmitGroups(
        std::vector<Job>& jobs, std::vector<Complete>& finalizers) {
        try {
            std::vector<TaskGroup> groups;
            groups.reserve(finalizers.size());
            for (size_t i = 0; i < finalizers.size(); ++i) {
                groups.push_back(
                    TaskGroup(std::make_shared<TaskGroup::State>()));
            }

            // Allocate every node before taking the queue lock so that a
            // failed allocation cannot publish only part of a submission.
            std::list<Node> pending;
            for (auto& job : jobs) {
                if (job.group >= groups.size() || !job.run) {
                    return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
                }
                auto& group = groups[job.group].state_;
                ++group->remaining;
                group->finished = false;
                pending.push_back({group, std::move(job.run),
                                   job.affinity_key % queues_.size()});
            }
            for (size_t i = 0; i < groups.size(); ++i) {
                auto& group = *groups[i].state_;
                if (group.remaining != 0)
                    group.complete = std::move(finalizers[i]);
            }
            if (pending.empty()) return groups;

            std::lock_guard lock(mutex_);
            if (stopping_) {
                return tl::make_unexpected(
                    ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
            }
            while (!pending.empty()) {
                auto& queue = *queues_[pending.front().queue];
                const bool was_empty = queue.jobs.empty();
                queue.jobs.splice(queue.jobs.end(), pending, pending.begin());
                if (was_empty) queue.ready.notify_one();
            }
            return groups;
        } catch (const std::bad_alloc&) {
            return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
        } catch (...) {
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        }
    }

    void Shutdown() {
        std::lock_guard shutdown_lock(shutdown_mutex_);
        {
            std::lock_guard lock(mutex_);
            stopping_ = true;
        }
        for (auto& queue : queues_) queue->ready.notify_all();
        for (auto& worker : workers_) worker.join();
        workers_.clear();
    }

   private:
    Result Run(const Node& node, Queue& queue, bool stopped) {
        try {
            while (!stopped) {
                if (auto error = node.group->Error()) {
                    return tl::make_unexpected(*error);
                }
                if (!ready_) return node.run();

                const bool ready = ready_();
                std::unique_lock lock(mutex_);
                if (stopping_) break;
                if (ready) {
                    lock.unlock();
                    if (auto error = node.group->Error()) {
                        return tl::make_unexpected(*error);
                    }
                    return node.run();
                }
                // The gate covers the whole pool, so no later job is eligible
                // to bypass this one while it is closed. Shutdown interrupts
                // the wait and lets this job and its queued siblings settle.
                stopped = queue.ready.wait_for(lock, backoff_,
                                               [&] { return stopping_; });
            }
        } catch (...) {
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        }
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }

    void Work(size_t index, const std::string& name) {
#if defined(__linux__)
        const int error = pthread_setname_np(pthread_self(), name.c_str());
        const auto tid = ::syscall(SYS_gettid);
#elif defined(__APPLE__)
        const int error = pthread_setname_np(name.c_str());
        const auto tid = std::this_thread::get_id();
#else
        const int error = 0;
        const auto tid = std::this_thread::get_id();
#endif
        if (error != 0) {
            LOG(WARNING) << "Failed to name I/O worker: name=" << name
                         << " error=" << error;
        }
        LOG(INFO) << "I/O worker started: name=" << name
                  << " worker_index=" << index << " tid=" << tid;

        auto& queue = *queues_[index];
        while (true) {
            std::unique_lock lock(mutex_);
            queue.ready.wait(lock,
                             [&] { return stopping_ || !queue.jobs.empty(); });
            if (queue.jobs.empty()) return;
            const bool stopped = stopping_;
            auto node = std::move(queue.jobs.front());
            queue.jobs.pop_front();
            lock.unlock();

            auto result = Run(node, queue, stopped);
            node.run = {};
            node.group->Finish(result);
        }
    }

    // Protects all queues and stopping_. No callbacks run under this lock.
    std::mutex mutex_;
    std::mutex shutdown_mutex_;
    std::vector<std::unique_ptr<Queue>> queues_;
    std::vector<std::thread> workers_;
    Ready ready_;
    std::chrono::milliseconds backoff_{0};
    bool stopping_ = false;
};

IoWorkerPool::TaskGroup::TaskGroup(std::shared_ptr<State> state)
    : state_(std::move(state)) {}

IoWorkerPool::Result IoWorkerPool::TaskGroup::Wait() const {
    if (!state_) return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    std::unique_lock lock(state_->mutex);
    state_->done.wait(lock, [&] { return state_->finished; });
    if (state_->error) return tl::make_unexpected(*state_->error);
    return {};
}

tl::expected<std::unique_ptr<IoWorkerPool>, ErrorCode> IoWorkerPool::Create(
    size_t workers, std::string_view worker_name_prefix, Ready ready,
    std::chrono::milliseconds backoff) {
    if (workers == 0 || backoff.count() <= 0) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    try {
        auto impl = std::make_unique<Impl>();
        impl->Start(workers, worker_name_prefix, std::move(ready), backoff);
        return std::make_unique<IoWorkerPool>(PrivateTag{}, std::move(impl));
    } catch (...) {
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
}

IoWorkerPool::IoWorkerPool(PrivateTag, std::unique_ptr<Impl> impl) noexcept
    : impl_(std::move(impl)) {}

IoWorkerPool::~IoWorkerPool() = default;

tl::expected<IoWorkerPool::TaskGroup, ErrorCode> IoWorkerPool::SubmitGroup(
    std::vector<Job> jobs, Complete complete) {
    try {
        std::vector<Complete> finalizers;
        finalizers.push_back(std::move(complete));
        auto groups = SubmitGroups(std::move(jobs), std::move(finalizers));
        if (!groups) return tl::make_unexpected(groups.error());
        return std::move(groups->front());
    } catch (const std::bad_alloc&) {
        return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
    }
}

tl::expected<std::vector<IoWorkerPool::TaskGroup>, ErrorCode>
IoWorkerPool::SubmitGroups(std::vector<Job> jobs,
                           std::vector<Complete> finalizers) {
    return impl_->SubmitGroups(jobs, finalizers);
}

IoWorkerPool::Result IoWorkerPool::RunAll(std::vector<Job> jobs) {
    auto group = SubmitGroup(std::move(jobs));
    if (!group) return tl::make_unexpected(group.error());
    return group->Wait();
}

void IoWorkerPool::Shutdown() { impl_->Shutdown(); }

}  // namespace mooncake
