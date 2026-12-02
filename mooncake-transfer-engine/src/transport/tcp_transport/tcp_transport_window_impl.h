// Copyright 2026 KVCache.AI
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Included inside namespace mooncake by tcp_transport.cpp.
#ifdef MOONCAKE_TCP_TRANSPORT_TEST_HOOKS
namespace {
using WindowPollHook = void (*)(Transport::BatchID, TransferStatusEnum);
std::atomic<WindowPollHook> window_poll_hook{nullptr};
}  // namespace

void tcpTransportSetWindowPollHookForTest(WindowPollHook hook) noexcept {
    window_poll_hook.store(hook, std::memory_order_release);
}
#endif

class TcpTransferWindow {
    using Clock = std::chrono::steady_clock;

    struct Peer {
        std::mutex mutex;
        std::condition_variable changed;
        std::deque<const void*> waiters;
        size_t descriptors = 0;
        size_t bytes = 0;
    };

    struct Reservation {
        std::shared_ptr<Peer> peer;
        size_t descriptors;
        size_t bytes;
        ~Reservation() {
            {
                std::lock_guard lock(peer->mutex);
                peer->descriptors -= descriptors;
                peer->bytes -= bytes;
            }
            peer->changed.notify_all();
        }
    };

   public:
    TcpTransferWindow(size_t queue_capacity, uint64_t queued_byte_capacity) {
        descriptors_ = std::min(queue_capacity,
                                setting("MC_TCP_SUBMIT_MAX_DESCRIPTORS", 1024));
        bytes_ = setting("MC_TCP_SUBMIT_MAX_BYTES", 64 * 1024 * 1024);
        if (queued_byte_capacity != 0)
            bytes_ = std::min<uint64_t>(bytes_, queued_byte_capacity);
        window_descriptors_ = std::min(
            descriptors_, setting("MC_TCP_SUBMIT_WINDOW_DESCRIPTORS", 256));
        window_bytes_ = std::min(
            bytes_, setting("MC_TCP_SUBMIT_WINDOW_BYTES", 4 * 1024 * 1024));
    }

    Status run(TransferEngine& engine,
               const std::vector<TransferRequest>& entries,
               Clock::time_point deadline, bool* submit_failed) {
        if (submit_failed) *submit_failed = false;
        if (entries.empty()) return Status::OK();
        const auto target = entries.front().target_id;
        for (const auto& entry : entries) {
            if (entry.target_id != target ||
                entry.length > std::numeric_limits<uintptr_t>::max() -
                                   reinterpret_cast<uintptr_t>(entry.source) ||
                entry.length >
                    std::numeric_limits<uint64_t>::max() - entry.target_offset)
                return Status::InvalidArgument(
                    "TCP window requires one peer and valid address ranges");
        }

        std::shared_ptr<Peer> peer;
        {
            std::lock_guard lock(mutex_);
            peer = peers_[target].lock();
            if (!peer) peers_[target] = peer = std::make_shared<Peer>();
        }
        size_t index = 0, offset = 0;
        while (index < entries.size()) {
            std::vector<TransferRequest> window;
            window.reserve(window_descriptors_);
            size_t bytes = 0;
            while (index < entries.size() &&
                   window.size() < window_descriptors_ &&
                   bytes < window_bytes_) {
                const auto& input = entries[index];
                if (input.length == offset) {
                    ++index;
                    offset = 0;
                    continue;
                }
                auto entry = input;
                entry.length =
                    std::min(input.length - offset, window_bytes_ - bytes);
                entry.source = reinterpret_cast<void*>(
                    reinterpret_cast<uintptr_t>(input.source) + offset);
                entry.target_offset += offset;
                bytes += entry.length;
                offset += entry.length;
                window.push_back(entry);
            }
            if (window.empty()) continue;

            // A waiter represents one window, not an entire logical batch.
            // Rejoining the FIFO after completion lets small requests advance
            // between windows from a much larger request.
            int waiter;
            {
                std::unique_lock lock(peer->mutex);
                peer->waiters.push_back(&waiter);
                const bool admitted =
                    peer->changed.wait_until(lock, deadline, [&] {
                        return peer->waiters.front() == &waiter &&
                               window.size() <=
                                   descriptors_ - peer->descriptors &&
                               bytes <= bytes_ - peer->bytes;
                    });
                peer->waiters.erase(std::find(peer->waiters.begin(),
                                              peer->waiters.end(), &waiter));
                if (!admitted || Clock::now() >= deadline) {
                    lock.unlock();
                    peer->changed.notify_all();
                    return Status::Clock("TCP window admission timed out");
                }
                peer->descriptors += window.size();
                peer->bytes += bytes;
            }
            peer->changed.notify_all();
            Reservation reservation{peer, window.size(), bytes};
            auto result = transfer(engine, window, deadline, submit_failed);
            if (!result.ok()) return result;
        }
        return Status::OK();
    }

   private:
    static size_t setting(const char* name, size_t fallback) {
        const char* value = std::getenv(name);
        if (!value) return fallback;
        try {
            size_t end = 0;
            const auto parsed = std::stoull(value, &end);
            if (value[0] != '-' && value[end] == '\0' && parsed > 0 &&
                parsed <= std::numeric_limits<size_t>::max())
                return parsed;
        } catch (const std::exception&) {
        }
        LOG(WARNING) << "Invalid " << name << "; using " << fallback;
        return fallback;
    }

    static bool drained(const Transport::BatchDesc& batch) {
        for (const auto& task : batch.task_list) {
            const auto success =
                __atomic_load_n(&task.success_slice_count, __ATOMIC_ACQUIRE);
            const auto failed =
                __atomic_load_n(&task.failed_slice_count, __ATOMIC_ACQUIRE);
            if (success + failed != task.slice_count) return false;
        }
        return batch.active_completion_callbacks.load(
                   std::memory_order_acquire) == 0;
    }

    static Status transfer(TransferEngine& engine,
                           const std::vector<TransferRequest>& window,
                           Clock::time_point deadline, bool* submit_failed) {
        const auto id = engine.allocateBatchID(window.size());
        if (id == INVALID_BATCH_ID || id == 0)
            return Status::Memory("Unable to allocate TCP window batch");
        Status result;
        try {
            result = engine.submitTransfer(id, window);
        } catch (const std::exception& error) {
            // Submission can fail after publishing a prefix of the tasks.
            result = Status::Context(error.what());
        }
        if (!result.ok() && submit_failed) *submit_failed = true;
        auto& batch = Transport::toBatchDesc(id);
        for (;;) {
            TransferStatus status{};
            Status polled;
            try {
                polled = engine.getBatchTransferStatus(id, status);
            } catch (const std::exception& error) {
                polled = Status::Context(error.what());
            }
#ifdef MOONCAKE_TCP_TRANSPORT_TEST_HOOKS
            if (auto hook = window_poll_hook.load(std::memory_order_acquire))
                hook(id, status.s);
#endif
            if (result.ok()) {
                if (!polled.ok())
                    result = polled;
                else if (status.s == TransferStatusEnum::FAILED ||
                         status.s == TransferStatusEnum::CANCELED ||
                         status.s == TransferStatusEnum::TIMEOUT)
                    result = Status::Context("TCP window transfer failed");
                else if (Clock::now() >= deadline)
                    result = Status::Clock("TCP window transfer timed out");
            }
            // FAILED may describe one task while siblings still own payload
            // buffers. A deadline ends submission, but cannot cancel CUDA DMA
            // or hand those buffers back to the application prematurely.
            if (drained(batch)) {
                // A completion can publish failure after the status poll but
                // before drained(). Quiescence permits releasing buffers; it
                // does not imply success. Recheck the now-stable counters.
                if (result.ok()) {
                    for (const auto& task : batch.task_list) {
                        if (__atomic_load_n(&task.failed_slice_count,
                                            __ATOMIC_ACQUIRE) != 0) {
                            result =
                                Status::Context("TCP window transfer failed");
                            break;
                        }
                    }
                }
                break;
            }
            std::this_thread::sleep_for(std::chrono::microseconds(100));
        }
        auto released = engine.freeBatchID(id);
        return result.ok() ? released : result;
    }

    size_t descriptors_, bytes_, window_descriptors_, window_bytes_;
    std::mutex mutex_;
    std::unordered_map<Transport::SegmentID, std::weak_ptr<Peer>> peers_;
};

Status TcpTransport::transferBatchSync(
    TransferEngine& engine, const std::vector<TransferRequest>& entries,
    std::chrono::steady_clock::time_point deadline, bool* submit_failed) {
    if (engine.getTransport("tcp") != this)
        return Status::InvalidArgument(
            "TCP windows require the owning classic Transfer Engine");
    if (io_pool_) {
        for (size_t i = 0; i < num_io_threads_; ++i)
            if (io_pool_->context(i).get_executor().running_in_this_thread())
                return Status::InvalidArgument(
                    "TCP window admission must not run on a TCP I/O thread");
    }
    return transfer_window_->run(engine, entries, deadline, submit_failed);
}
