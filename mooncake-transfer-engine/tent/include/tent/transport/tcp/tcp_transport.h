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

#ifndef TCP_TRANSPORT_H_
#define TCP_TRANSPORT_H_

#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <iostream>
#include <memory>
#include <mutex>
#include <optional>
#include <queue>
#include <string>

#include "tent/common/concurrent/thread_pool.h"
#include "tent/runtime/control_plane.h"
#include "tent/runtime/tcp_data_plane.h"
#include "tent/runtime/transport.h"

namespace mooncake {
namespace tent {

struct TcpParams {
    size_t max_retry_count = 3;
    uint64_t retry_base_delay_ms = 100;   // 100ms initial backoff
    uint64_t retry_max_delay_ms = 2'000;  // 2s max backoff
    size_t max_concurrent_tasks = 16;     // worker thread pool size
    bool allow_unsafe_legacy_data_rpc = false;
};

// Next sleep used by doTransferWithRetry after a failed attempt. Kept as a
// pure function so the cap is unit-testable without standing up a peer.
inline uint64_t nextTcpRetryDelay(uint64_t delay_ms, uint64_t cap) {
    return std::min(delay_ms * 2, cap);
}

class TcpTransportTestPeer;

struct TcpTask {
    Request request;
    BatchID progress_batch_id{0};
    std::function<void(BatchID)> notify_progress;
    std::atomic<TransferStatusEnum> status_word{TransferStatusEnum::PENDING};
    std::atomic<size_t> transferred_bytes{0};
    bool non_replayable_failure{false};  // Published by status_word.
    uint64_t target_addr = 0;
    TcpBufferRegistry::Lease local_lease;
    std::atomic<bool> cancel_requested{false};

    TcpTask() = default;
    TcpTask(TcpTask &&other) noexcept
        : request(std::move(other.request)),
          progress_batch_id(other.progress_batch_id),
          notify_progress(std::move(other.notify_progress)),
          status_word(other.status_word.load(std::memory_order_relaxed)),
          transferred_bytes(
              other.transferred_bytes.load(std::memory_order_relaxed)),
          non_replayable_failure(other.non_replayable_failure),
          target_addr(other.target_addr),
          local_lease(std::move(other.local_lease)),
          cancel_requested(
              other.cancel_requested.load(std::memory_order_relaxed)) {}
    TcpTask(const TcpTask &) = delete;
    TcpTask &operator=(const TcpTask &) = delete;
};

struct TcpSubBatch : public Transport::SubBatch {
    std::vector<TcpTask> task_list;
    size_t max_size;
    virtual size_t size() const { return task_list.size(); }
};

class TcpTransport : public Transport {
    friend class TcpTransportTestPeer;

   public:
    TcpTransport();

    ~TcpTransport();

    virtual Status install(std::string &local_segment_name,
                           std::shared_ptr<ControlService> metadata,
                           std::shared_ptr<Topology> local_topology,
                           std::shared_ptr<Config> conf = nullptr);

    virtual Status uninstall();

    virtual Status quiesce() override;

    virtual Status allocateSubBatch(SubBatchRef &batch, size_t max_size);

    virtual Status freeSubBatch(SubBatchRef &batch);

    virtual Status submitTransferTasks(
        SubBatchRef batch, const std::vector<Request> &request_list);

    virtual Status getTransferStatus(SubBatchRef batch, int task_id,
                                     TransferStatus &status);

    virtual Status addMemoryBuffer(BufferDesc &desc,
                                   const MemoryOptions &options);

    virtual Status removeMemoryBuffer(BufferDesc &desc);

    virtual const char *getName() const { return "tcp"; }

    virtual bool supportNotification() const { return true; }

    virtual Status sendNotification(SegmentID target_id,
                                    const Notification &notify);

    virtual Status receiveNotification(std::vector<Notification> &notify_list);

    bool supportsCancellation() const override { return true; }

    Status cancelTransferTask(SubBatchRef batch, int task_id) override;

    bool supportsParallelBatchSubmit() const override { return true; }

   private:
    Status uninstallImpl(bool force);

    void startTransfer(TcpTask *task);

    Status doTransferWithRetry(TcpTask *task);

    Status findRemoteSegment(uint64_t dest_addr, uint64_t length,
                             uint64_t target_id, std::string &rpc_server_addr,
                             std::optional<TcpDataPlaneIdentity> &identity);

   private:
    bool installed_;
    std::string local_segment_name_;
    std::shared_ptr<Topology> local_topology_;
    std::shared_ptr<ControlService> metadata_;
    TcpParams params_;
    std::mutex registration_mutex_;
    std::mutex lifecycle_mutex_;
    std::mutex backoff_mutex_;
    std::condition_variable backoff_cv_;
    size_t backoff_wait_count_{0};
    std::function<void(size_t)> enqueue_hook_for_test_;
    std::unique_ptr<ThreadPool> thread_pool_;
    std::atomic<bool> shutting_down_{false};

    RWSpinlock notify_lock_;
    std::vector<Notification> notify_list_;
};
}  // namespace tent
}  // namespace mooncake

#endif  // TCP_TRANSPORT_H_
