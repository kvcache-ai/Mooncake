#include "io_worker_pool.h"

#include <atomic>
#include <condition_variable>
#include <cstring>
#include <deque>
#include <memory>
#include <mutex>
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

class IoWorkerPool::Impl {
   public:
    // Completion state of one RunAll batch: unfinished job count and the
    // wait for them.
    struct Batch {
        std::mutex mutex;
        std::condition_variable done;
        size_t remaining = 0;
    };
    // One queued job: its batch and its callback.
    struct Node {
        std::shared_ptr<Batch> batch;
        Task run;
    };
    // One queue per worker. A worker claims jobs only from its own queue, so
    // one work source's jobs stay on one thread.
    struct Queue {
        std::mutex mutex;
        std::condition_variable ready;
        std::deque<Node> nodes;
    };

    tl::expected<void, ErrorCode> Init(size_t workers,
                                       std::string_view worker_name_prefix) {
        try {
            // Append only fully constructed queues so a partial failure
            // cannot leave null entries behind for Shutdown().
            queues_.reserve(workers);
            for (size_t i = 0; i < workers; ++i) {
                queues_.push_back(std::make_unique<Queue>());
            }
            workers_.reserve(workers);
            for (size_t i = 0; i < workers; ++i) {
                auto name = std::string(worker_name_prefix) + std::to_string(i);
                // Linux thread names include a terminating NUL in 16 bytes.
                if (name.size() > 15) name.resize(15);
                workers_.emplace_back(
                    [this, i, name = std::move(name)] { Work(i, name); });
            }
        } catch (...) {
            Shutdown();
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        }
        return {};
    }

    ~Impl() { Shutdown(); }

    void RunAll(const std::vector<Job>& jobs) {
        if (jobs.empty()) return;
        auto batch = std::make_shared<Batch>();
        batch->remaining = jobs.size();
        for (const auto& job : jobs) {
            auto& queue = *queues_[job.affinity_key % queues_.size()];
            {
                std::lock_guard<std::mutex> lock(queue.mutex);
                queue.nodes.push_back(Node{batch, job.run});
            }
            queue.ready.notify_one();
        }
        std::unique_lock<std::mutex> lock(batch->mutex);
        batch->done.wait(lock, [&] { return batch->remaining == 0; });
    }

    void Shutdown() {
        {
            std::lock_guard<std::mutex> lock(shutdown_mutex_);
            for (auto& queue : queues_) {
                {
                    // Publish stopping_ under the queue lock: a worker's
                    // predicate check and its wait are serialised on that
                    // lock, so the wakeup cannot slip between them.
                    std::lock_guard<std::mutex> lock(queue->mutex);
                    stopping_.store(true, std::memory_order_release);
                }
                queue->ready.notify_all();
            }
            // Workers drain the queues without executing discarded jobs;
            // their batches still count down so no RunAll waiter hangs.
            for (auto& worker : workers_) {
                if (worker.joinable()) worker.join();
            }
            workers_.clear();
        }
    }

   private:
    // Worker main loop for `worker_index`: claims jobs from its own queue,
    // runs each one outside the queue lock, and reports its completion.
    void Work(size_t worker_index, const std::string& name) {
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
                         << " error=" << std::strerror(error);
        }
        LOG(INFO) << "I/O worker started: name=" << name
                  << " worker_index=" << worker_index << " tid=" << tid;

        auto& queue = *queues_[worker_index];
        for (;;) {
            Node node;
            {
                std::unique_lock<std::mutex> lock(queue.mutex);
                queue.ready.wait(lock, [&] {
                    return stopping_.load(std::memory_order_acquire) ||
                           !queue.nodes.empty();
                });
                if (queue.nodes.empty()) return;
                node = std::move(queue.nodes.front());
                queue.nodes.pop_front();
            }
            if (!stopping_.load(std::memory_order_acquire) && node.run) {
                try {
                    node.run();
                } catch (const std::exception& error) {
                    LOG(ERROR) << "I/O worker job threw: " << error.what();
                } catch (...) {
                    LOG(ERROR) << "I/O worker job threw an unknown exception";
                }
            }
            bool finished = false;
            {
                std::lock_guard<std::mutex> lock(node.batch->mutex);
                finished = --node.batch->remaining == 0;
            }
            if (finished) node.batch->done.notify_all();
        }
    }

   public:
    std::mutex shutdown_mutex_;  // Serializes concurrent Shutdown calls.
    std::vector<std::unique_ptr<Queue>> queues_;  // One queue per worker.
    std::vector<std::thread> workers_;            // The resident workers.
    std::atomic<bool> stopping_{false};  // Set by Shutdown; workers discard
                                         // queued jobs and exit.
};

tl::expected<std::unique_ptr<IoWorkerPool>, ErrorCode> IoWorkerPool::Create(
    size_t workers, std::string_view worker_name_prefix) {
    if (workers == 0) return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    try {
        auto impl = std::make_unique<Impl>();
        auto result = impl->Init(workers, worker_name_prefix);
        if (!result) return tl::make_unexpected(result.error());
        return std::unique_ptr<IoWorkerPool>(new IoWorkerPool(std::move(impl)));
    } catch (...) {
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
}

IoWorkerPool::IoWorkerPool(std::unique_ptr<Impl> impl) noexcept
    : impl_(std::move(impl)) {}
IoWorkerPool::~IoWorkerPool() = default;

void IoWorkerPool::RunAll(const std::vector<Job>& jobs) { impl_->RunAll(jobs); }

void IoWorkerPool::Shutdown() { impl_->Shutdown(); }

}  // namespace mooncake
