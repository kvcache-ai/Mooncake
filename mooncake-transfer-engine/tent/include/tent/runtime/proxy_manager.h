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

#ifndef PROXY_MANAGER_H_
#define PROXY_MANAGER_H_

#include <chrono>
#include <memory>
#include <mutex>
#include <shared_mutex>

#include "tent/common/types.h"
#include "tent/common/status.h"

#include "tent/runtime/transport.h"

// Beta version -- use with own risk

namespace mooncake {
class TransferEngineImplTestPeer;
namespace tent {
class TransferEngineImpl;
class TaskInfo;
struct StagedRoute;
struct StageBufferCache;
namespace internal {
class RemoteStageOperation;
}

struct StagingTask {
    TaskInfo* native{nullptr};
    BatchID batch{0};
    std::vector<std::string> params;
    // Route for the host-to-host hops; null routes each hop by itself.
    std::shared_ptr<const StagedRoute> route;
};

class ProxyManager {
    struct StageBuffers {
        void* chunks;
        std::atomic_flag* bitmap;
        uint64_t local_stage_buffer = 0;
        uint64_t remote_stage_buffer = 0;
    };

   public:
    explicit ProxyManager(TransferEngineImpl* impl,
                          size_t chunk_size = 4 * 1024 * 1024,
                          size_t chunk_count = 64, size_t worker_count = 8);

    ~ProxyManager();

    Status deconstruct();

    Status submit(TaskInfo* task, BatchID batch,
                  const std::vector<std::string>& params,
                  std::shared_ptr<const StagedRoute> route = nullptr);

    Status getStatus(TaskInfo* task, TransferStatus& task_status);

    Status pinStageBuffer(const std::string& location, uint64_t& addr);

    Status unpinStageBuffer(uint64_t addr);

   private:
    Status deconstruct(bool retry_rdma);

    void runner(size_t id);

    // Pins `count` buffers per staged side, all or none. A full pool makes it
    // wait while holding none: the other workers share the pool.
    Status reserveStageBuffers(const StagingTask& task, StageBufferCache* cache,
                               size_t count, uint64_t* local, uint64_t* remote);

    Status transferEventLoop(
        StagingTask& task, StageBufferCache* cache,
        bool& buffers_safe_to_release, bool& suppress_failover,
        std::vector<BatchID>& undrained_batches,
        std::vector<std::shared_ptr<internal::RemoteStageOperation>>&
            undrained_remote_operations);

    Status transferSync(StagingTask& task, StageBufferCache* cache);

    Status allocateStageBuffers(const std::string& location);

    Status freeStageBuffers(const std::string& location);

    Status cleanupRetainedStageBuffersLocked(const std::string* location,
                                             bool retry_rdma = false);

    BatchID submitCrossStage(const Request& request,
                             const std::shared_ptr<const StagedRoute>& route,
                             uint64_t local_stage_buffer,
                             uint64_t remote_stage_buffer,
                             uint64_t chunk_length);

    BatchID submitLocalStage(const Request& request,
                             uint64_t local_stage_buffer, uint64_t chunk_length,
                             uint64_t offset);

    Status waitCrossStage(const Request& request, uint64_t local_stage_buffer,
                          uint64_t remote_stage_buffer, uint64_t chunk_length);

    Status waitLocalStage(const Request& request, uint64_t local_stage_buffer,
                          uint64_t chunk_length, uint64_t offset);

    Status waitRemoteStage(const std::string& server_addr,
                           const Request& request, uint64_t remote_stage_buffer,
                           uint64_t chunk_length, uint64_t offset);

    void submitRemoteStage(
        const std::string& server_addr, const Request& request,
        uint64_t remote_stage_buffer, uint64_t chunk_length, uint64_t offset,
        std::shared_ptr<internal::RemoteStageOperation>& operation);

    void flushPendingCleanups(bool unpin_remote_buffers = true);

   private:
    struct PendingBufferCleanup {
        std::vector<uint64_t> local_addrs;
        std::vector<std::pair<std::string, uint64_t>> remote_addrs;
        std::vector<BatchID> batches;
        std::vector<std::shared_ptr<internal::RemoteStageOperation>>
            remote_operations;
    };

    const size_t chunk_size_;
    const size_t chunk_count_;
    TransferEngineImpl* impl_;
    // How long deconstruct() waits for in-flight staging batches to reach a
    // terminal state before handing the survivors to the engine for deferred
    // teardown. Read from "staging/shutdown_drain_timeout_ms" so a regression
    // test can exercise the timeout path without the 30s default.
    const std::chrono::milliseconds shutdown_drain_timeout_;
    // How long reserveStageBuffers() retries when stage buffers are exhausted.
    // Atomic so tests (via TransferEngineImplTestPeer) can lower it without
    // racing worker threads.
    std::atomic<int64_t> reserve_wait_timeout_ms_{30000};
    // Total staged tasks accepted by submit() (inspected by tests).
    std::atomic<uint64_t> submitted_count_{0};
    struct RetainedStageBuffer {
        std::string location;
        void* chunks{nullptr};
        bool unregistered{false};
        bool rdma_cleanup_failed{false};
    };
    // Guards the map, not the chunk bitmaps in it: those are atomic_flags and
    // stay lock-free under a shared lock. Exclusive only to insert or erase an
    // entry, at most once per location. Reached by the staging workers
    // via StageBufferCache and by the RPC thread via Pin/Unpin.
    mutable std::shared_mutex stage_buffers_mutex_;
    std::unordered_map<std::string, StageBuffers> stage_buffers_;
    // Arenas detached from stage_buffers_ whose unregisterLocalMemory() or
    // freeLocalMemory() failed. Guarded by stage_buffers_mutex_.
    std::vector<RetainedStageBuffer> retained_stage_buffers_;
    std::recursive_mutex stage_buffers_mu_;
    std::mutex deconstruct_mutex_;
    std::vector<PendingBufferCleanup> pending_cleanups_;
    std::mutex pending_cleanups_mu_;
    std::atomic<bool> has_pending_cleanups_{false};
    std::atomic<bool> running_;
    struct WorkerShard {
        std::thread thread;
        std::mutex mu;
        std::condition_variable cv;
        std::queue<StagingTask> queue;
        // Tasks queued on or running in this worker.
        std::atomic<size_t> pending{0};
    };
    const size_t worker_count_;
    std::unique_ptr<WorkerShard[]> shards_;

    friend class ::mooncake::TransferEngineImplTestPeer;
};
}  // namespace tent
}  // namespace mooncake

#endif  // PROXY_MANAGER_H_
