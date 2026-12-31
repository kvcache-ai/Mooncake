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

#ifndef PROGRESS_WORKER_H_
#define PROGRESS_WORKER_H_

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <mutex>
#include <thread>
#include <unordered_map>

#include "tent/common/types.h"

namespace mooncake {
namespace tent {

class TransferEngineImpl;

// Event-driven progress worker for issue #2116. When the engine is configured
// with enable_progress_worker=true, transports call
// notifyBatchMaybeReady to wake this worker, which then drives one
// progressBatch step per notification. When the runtime queue has active work,
// the worker also uses a low-frequency fallback tick so transports that do not
// yet emit completion wakes can still drain the queue. Sub-batches without
// completion wakes can opt into per-batch polling with or without that queue.
class ProgressWorker {
   public:
    explicit ProgressWorker(TransferEngineImpl* impl,
                            std::chrono::microseconds fallback_interval =
                                std::chrono::microseconds(0));
    ~ProgressWorker();

    ProgressWorker(const ProgressWorker&) = delete;
    ProgressWorker& operator=(const ProgressWorker&) = delete;

    void start();

    // Idempotent. Signals the worker thread to exit and joins it. After stop()
    // returns, notifyBatchMaybeReady becomes a no-op.
    void stop();

    // Coalesce wakes for one allocation. A late wake cannot replace work
    // for a newer batch at the same address. Safe from any thread.
    void notifyBatchMaybeReady(BatchID batch_id, bool poll_until_terminal,
                               uint64_t generation);

    // Safe from any thread. Coalesces multiple runtime queue wakes into one
    // bounded refill step.
    void notifyRuntimeQueueReady();

   private:
    void runner();

    TransferEngineImpl* impl_;
    std::chrono::microseconds fallback_interval_;
    std::atomic<bool> running_{false};
    std::thread thread_;

    std::mutex mu_;
    std::condition_variable cv_;
    struct Wake {
        uint64_t generation{0};
        bool poll{false};
        bool event{false};  // never defer a real completion behind a poll
    };
    std::unordered_map<BatchID, Wake> queued_;
    std::deque<BatchID> order_;
    bool queue_ready_{false};
};

}  // namespace tent
}  // namespace mooncake

#endif  // PROGRESS_WORKER_H_
