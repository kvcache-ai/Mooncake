#pragma once

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <string>
#include <thread>
#include <vector>

#include "conductor/zmq/transport.h"
#include "conductor/zmq/event_type.h"

namespace mooncake::conductor::zmq {

class ZMQClientTestPeer;

// EventHandler processes received KV events.
class EventHandler {
   public:
    virtual ~EventHandler() = default;
    // Returns empty string on success, error message otherwise.
    virtual std::string HandleBatch(const DecodedBatch& batch,
                                    const MessageMetadata& metadata) = 0;

    // Called once when this source can no longer be recovered without risking
    // out-of-order mutations. Implementations that maintain an index should
    // stop serving or invalidate entries attributed to this source until a
    // full resynchronization has completed.
    virtual void OnSourceStale(const std::string& cache_pool_key,
                               const MessageMetadata& metadata,
                               const std::string& reason) = 0;

    // A grouped source needs the engine's deployment layout to index a page.
    virtual bool ReadyForSnapshot() const { return true; }

    // Called before this source is rebuilt from a snapshot of the publisher's
    // state. Implementations drop the entries attributed to this source and
    // stay available: the snapshot and the live stream after it follow.
    // metadata.sequence is the last sequence applied before the reset.
    virtual void OnSourceReset(const std::string& cache_pool_key,
                               const MessageMetadata& metadata,
                               const std::string& reason) = 0;
};

struct ZMQClientConfig {
    std::string cache_pool_key;
    std::string endpoint;
    // vLLM and SGLang: the ZMQ replay endpoint. Mooncake: the master's admin
    // endpoint (http://host:port), from which the source is rebuilt.
    std::string replay_endpoint;
    // Tenant whose objects a Mooncake snapshot lists.
    std::string tenant_id = "default";
    common::PublisherKind publisher_kind = common::PublisherKind::kVllm;
    std::chrono::milliseconds poll_timeout{100};
    std::chrono::milliseconds replay_timeout{5000};
    // Total time allowed to close a sequence gap, including retries.
    std::chrono::milliseconds replay_recovery_timeout{30000};
    std::chrono::milliseconds reconnect_delay{1000};
    // Application-level recovery buffer limits. These bound live messages held
    // behind a gap as well as replay records waiting to be merged with them.
    size_t max_recovery_buffered_messages = 10000;
    size_t max_recovery_buffered_bytes = 64 * 1024 * 1024;
    // SUB receive high-water mark. Zero leaves the ZeroMQ default unchanged.
    int rcv_hwm = 200000;
    // Includes additional registered tenants served by an ordinary vLLM source.
    std::vector<std::string> snapshot_tenants;
    std::chrono::milliseconds snapshot_status_interval{5000};
};

// Returns empty string when valid, error message otherwise.
std::string ValidateConfig(const ZMQClientConfig& config);

class ZMQClient {
   public:
    ZMQClient(ZMQClientConfig config, std::shared_ptr<EventHandler> handler);
    ~ZMQClient();
    ZMQClient(const ZMQClient&) = delete;
    ZMQClient& operator=(const ZMQClient&) = delete;

    // Establishes the SUB and DEALER sockets. Returns empty string on
    // success. Safe to call when already connected (no-op).
    std::string Connect();

    // Connects and starts the background event loop thread. Returns
    // empty string on success.
    std::string Start();

    // Stops the event loop (stop flag + join) and closes all sockets.
    // Idempotent — stop, wait for the loop to join, then clean up; safe
    // to invoke repeatedly.
    void Stop();

    int64_t GetLastSequence() const;
    bool IsStale() const;
    std::string GetStaleReason() const;

    // Cumulative counts inferred from transport sequence gaps.
    int64_t GetDroppedEvents() const { return dropped_events_.load(); }
    int64_t GetGapCount() const { return gap_count_.load(); }
    int64_t GetSnapshotRebuilds() const { return snapshot_rebuilds_.load(); }

    // A pending walk covers a newly registered engine if it includes the
    // tenant and has not started applying pages.
    void RequestSnapshotForTenant(const std::string& tenant_id);
    // Mooncake source with a master admin endpoint: rebuild it from a fresh
    // snapshot after `delay`. Messages read before then are covered by the
    // snapshot and dropped. A request made during a walk schedules another
    // walk.
    void RequestSnapshot(
        const std::string& reason,
        std::chrono::milliseconds delay = std::chrono::milliseconds::zero());

   private:
    friend class ZMQClientTestPeer;

    void Loop();
    void HandleReconnect();
    bool IsConnected() const;
    void MarkDisconnected();
    // The following require holding mu_ (exclusive):
    void CleanupSocketsLocked();

    std::string Consume();
    std::string ProcessMessage();

    struct BufferedMessage {
        std::string topic;
        int64_t sequence;
        std::string payload;
    };

    enum class ReplayFailure {
        kNone,
        kRetryable,
        kUnrecoverable,
    };

    struct ReplayResult {
        std::vector<BufferedMessage> messages;
        std::string error;
        ReplayFailure failure = ReplayFailure::kNone;

        bool ok() const { return failure == ReplayFailure::kNone; }
    };

    ReplayResult RequestReplay(
        int64_t from_seq, std::optional<int64_t> until_seq,
        std::chrono::steady_clock::time_point recovery_deadline);
    std::string ResetReplaySocket();
    std::string DispatchMessage(const std::string& topic, int64_t sequence,
                                const char* payload, size_t payload_size);
    void UpdateLastSequence(int64_t sequence);
    bool BufferMessage(BufferedMessage message, std::string* error);
    std::string DrainBufferedMessages(bool allow_initial_baseline = false);
    void StartRecovery(const std::string& reason);
    std::string AttemptRecovery();
    void MarkStale(const std::string& reason);
    std::string ProcessSnapshotSourceMessage(const std::string& topic,
                                             int64_t sequence,
                                             const char* payload,
                                             size_t payload_size);
    void MaybeRebuildFromSnapshot();
    void RequestSnapshotLocked(const std::string& reason,
                               std::chrono::milliseconds delay);
    struct PublisherStatus {
        std::string id;
        int64_t sequence = 0;
        std::string error;
    };
    static PublisherStatus ReadPublisherStatus(
        const std::string& url, std::chrono::milliseconds timeout);
    void CheckSnapshotStatus(bool idle);
    std::string RebuildFromSnapshot(const std::vector<std::string>& tenants);
    void ResetSourceForSnapshot(const std::string& reason);

    ZMQClientConfig config_;
    std::shared_ptr<EventHandler> event_handler_;

    detail::Context zmq_context_{1};
    std::unique_ptr<detail::Socket> sub_socket_;
    std::unique_ptr<detail::Socket> replay_socket_;

    // State management.
    mutable std::shared_mutex mu_;
    bool connected_ = false;
    // Highest sequence applied contiguously. It must never advance across a
    // gap; buffered_messages_ holds live/replay records beyond such a gap.
    int64_t last_seq_ = -1;
    int64_t last_live_seq_ = -1;
    std::map<int64_t, BufferedMessage> buffered_messages_;
    size_t buffered_message_bytes_ = 0;
    bool recovery_in_progress_ = false;
    std::chrono::steady_clock::time_point recovery_deadline_{};
    bool stale_ = false;
    std::string stale_reason_;
    // Snapshot rebuilds of a Mooncake source.
    bool snapshot_pending_ = false;
    bool snapshot_waiting_for_first_page_ = false;
    uint64_t snapshot_request_generation_ = 0;
    std::chrono::steady_clock::time_point next_snapshot_attempt_{};
    // Only the loop thread reads the publisher identity and status deadline.
    std::string snapshot_publisher_id_;
    std::chrono::steady_clock::time_point next_status_check_{};
    std::future<PublisherStatus> status_probe_;
    int64_t status_probe_rebuild_ = -1;
    std::optional<int64_t> idle_watermark_;
    // Loop thread only: the source's entries were retracted and no snapshot
    // page has been applied since.
    bool snapshot_source_reset_ = false;
    std::atomic<int64_t> snapshot_rebuilds_{0};
    // Counters updated when a transport sequence skips one or more events.
    std::atomic<int64_t> dropped_events_{0};
    std::atomic<int64_t> gap_count_{0};

    // Lifecycle.
    std::atomic<bool> stop_requested_{false};
    std::thread loop_thread_;
    std::mutex stop_mu_;  // serialises concurrent Stop() calls
};

}  // namespace mooncake::conductor::zmq
