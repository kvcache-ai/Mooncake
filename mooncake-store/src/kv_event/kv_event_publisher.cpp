#include "kv_event/kv_event_publisher.h"

#include <glog/logging.h>

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstring>
#include <deque>
#include <exception>
#include <mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "object_metadata.h"
#include "replica.h"

#if defined(MOONCAKE_ENABLE_KV_EVENTS) && MOONCAKE_ENABLE_KV_EVENTS
#include <endian.h>
#include <msgpack.hpp>
#include <zmq.h>
#endif

namespace mooncake {

#if defined(MOONCAKE_ENABLE_KV_EVENTS) && MOONCAKE_ENABLE_KV_EVENTS

namespace {

constexpr int kZmqSendHwm = 10000;
constexpr size_t kMaxBatchSize = 64;

int64_t CurrentUnixTimeMs() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
}

void PackOptionalString(msgpack::packer<msgpack::sbuffer>& packer,
                        const std::string& value) {
    if (value.empty()) {
        packer.pack_nil();
    } else {
        packer.pack(value);
    }
}

size_t ComputeEventMapSize(bool is_stored, bool is_cleared, bool emit_legacy,
                           bool emit_object_key) {
    if (is_cleared) {
        // Envelope only: event_id, timestamp, event_type, model_name,
        // block_size, additional_salt, lora_name, tenant_id, backend_id,
        // medium, dp_rank.
        return 11 + (emit_legacy ? 1 : 0);
    }
    // Base envelope: event_id, timestamp, event_type, model_name, block_size,
    // additional_salt, lora_name, tenant_id, backend_id, medium, dp_rank,
    // seq_hashes, group_id.
    constexpr size_t kBaseFields = 13;
    size_t map_size = kBaseFields;
    if (emit_legacy) {
        map_size += 2;  // type, block_hashes
    }
    if (emit_object_key) {
        map_size += 1;  // object_key
    }
    if (is_stored) {
        map_size += 4;  // base_block_idx, parent_hash, token_ids, session_id
        if (emit_legacy) {
            map_size += 1;  // parent_block_hash
        }
    } else {
        map_size += 1;  // base_block_idx
    }
    return map_size;
}

// Events always carry a concrete tenant so subscribers can key on it without
// having to model an unset value.
std::string NormalizeTenant(std::string_view tenant_id) {
    return tenant_id.empty() ? "default" : std::string(tenant_id);
}

}  // namespace

struct KvEventPublisher::Transport {
    enum class EventKind { kStored, kRemoved, kCleared };

    struct PendingEvent {
        EventKind kind;
        std::string object_key;
        std::string medium;
        std::string tenant_id;
        std::string group_id;
        std::string session_id{};
    };

    Transport(KvEventPublisher& owner, const KvEventConfig& config)
        : owner_(owner), config_(config) {
        if (config.recovery && config.emit_object_key)
            recovery_ = std::make_unique<KvEventRecovery>();
    }

    std::optional<KvRecoveryPage> Recover(const KvRecoveryRequest& request,
                                          const Scan& scan) {
        if (!recovery_) return std::nullopt;
        return recovery_->Recover(request, scan, [this] {
            std::lock_guard lock(queue_mutex_);
            return enqueued_;
        });
    }

    ~Transport() { Stop(); }

    ErrorCode Start() {
        if (!config_.emit_object_key) {
            // object_key is the only key-identifying field on the wire, so
            // without it a stored/removed event carries nothing a subscriber
            // can act on and is dropped. Say so at startup: the flag name
            // reads like a formatting switch, but it silences the whole
            // per-object stream.
            LOG(WARNING)
                << "kv_events: emit_object_key=false suppresses all stored "
                   "and removed events; only cleared will be published. "
                   "Suppressed events are counted as skipped_keyless_events";
        }

        zmq_context_ = zmq_ctx_new();
        if (!zmq_context_) {
            LOG(ERROR) << "kv_events: failed to create ZMQ context";
            return ErrorCode::INTERNAL_ERROR;
        }
        zmq_socket_ = zmq_socket(zmq_context_, ZMQ_PUB);
        if (!zmq_socket_) {
            LOG(ERROR) << "kv_events: failed to create ZMQ PUB socket: "
                       << zmq_strerror(zmq_errno());
            zmq_ctx_destroy(zmq_context_);
            zmq_context_ = nullptr;
            return ErrorCode::INTERNAL_ERROR;
        }
        int hwm = kZmqSendHwm;
        zmq_setsockopt(zmq_socket_, ZMQ_SNDHWM, &hwm, sizeof(hwm));
        int linger_ms = 0;
        zmq_setsockopt(zmq_socket_, ZMQ_LINGER, &linger_ms, sizeof(linger_ms));

        if (zmq_bind(zmq_socket_, config_.bind_endpoint.c_str()) != 0) {
            LOG(ERROR) << "kv_events: zmq_bind failed for "
                       << config_.bind_endpoint << ": "
                       << zmq_strerror(zmq_errno());
            CloseZmq();
            return ErrorCode::INTERNAL_ERROR;
        }

        try {
            worker_ = std::thread(&Transport::WorkerLoop, this);
        } catch (const std::exception& e) {
            LOG(ERROR) << "kv_events: failed to start publisher thread: "
                       << e.what();
            CloseZmq();
            return ErrorCode::INTERNAL_ERROR;
        } catch (...) {
            LOG(ERROR)
                << "kv_events: failed to start publisher thread: unknown error";
            CloseZmq();
            return ErrorCode::INTERNAL_ERROR;
        }

        LOG(INFO) << "kv_events publisher enabled on " << config_.bind_endpoint
                  << " backend_id=" << config_.backend_id;
        return ErrorCode::OK;
    }

    void Stop() {
        if (!worker_.joinable() && !zmq_socket_ && !zmq_context_) {
            return;
        }
        {
            std::lock_guard<std::mutex> lock(queue_mutex_);
            stop_.store(true, std::memory_order_release);
        }
        queue_cv_.notify_all();
        if (worker_.joinable()) {
            worker_.join();
        }
        CloseZmq();
    }

    void PublishTransition(std::string_view object_key,
                           std::string_view tenant_id,
                           std::string_view group_id,
                           std::string_view session_id, uint8_t removed_mask,
                           uint8_t stored_mask) {
        const std::string normalized_tenant = NormalizeTenant(tenant_id);
        bool notify = false;
        {
            std::lock_guard<std::mutex> lock(queue_mutex_);
            const size_t previous_size = queue_.size();
            notify = previous_size == 0 ||
                     (stored_mask & (kMediumCpu | kMediumDisk)) != 0;
            if ((removed_mask & kMediumCpu) != 0) {
                PushEventLocked(PendingEvent{
                    EventKind::kRemoved, std::string(object_key), "cpu",
                    normalized_tenant, std::string(group_id)});
            }
            if ((removed_mask & kMediumDisk) != 0) {
                PushEventLocked(PendingEvent{
                    EventKind::kRemoved, std::string(object_key), "disk",
                    normalized_tenant, std::string(group_id)});
            }
            if ((stored_mask & kMediumCpu) != 0) {
                PushEventLocked(PendingEvent{
                    EventKind::kStored, std::string(object_key), "cpu",
                    normalized_tenant, std::string(group_id),
                    std::string(session_id)});
            }
            if ((stored_mask & kMediumDisk) != 0) {
                PushEventLocked(PendingEvent{
                    EventKind::kStored, std::string(object_key), "disk",
                    normalized_tenant, std::string(group_id),
                    std::string(session_id)});
            }
            notify = notify || (previous_size < kMaxBatchSize &&
                                queue_.size() >= kMaxBatchSize);
        }
        if (notify) {
            queue_cv_.notify_one();
        }
    }

    void PublishCleared(std::string_view tenant_id) {
        {
            std::lock_guard<std::mutex> lock(queue_mutex_);
            PushEventLocked(PendingEvent{EventKind::kCleared, "", "",
                                         NormalizeTenant(tenant_id), ""});
        }
        queue_cv_.notify_one();
    }

    bool PublishClearedIfUnchanged(std::string_view tenant_id,
                                   const std::atomic<uint64_t>& epoch,
                                   uint64_t expected_epoch) {
        {
            std::lock_guard<std::mutex> lock(queue_mutex_);
            if (epoch.load(std::memory_order_acquire) != expected_epoch) {
                return false;
            }
            PushEventLocked(PendingEvent{EventKind::kCleared, "", "",
                                         NormalizeTenant(tenant_id), ""});
        }
        queue_cv_.notify_one();
        return true;
    }

   private:
    void CloseZmq() {
        if (zmq_socket_) {
            zmq_close(zmq_socket_);
            zmq_socket_ = nullptr;
        }
        if (zmq_context_) {
            zmq_ctx_destroy(zmq_context_);
            zmq_context_ = nullptr;
        }
    }

    void PushEventLocked(PendingEvent&& event) {
        if (config_.queue_capacity > 0 &&
            queue_.size() >= config_.queue_capacity) {
            queue_.pop_front();
            owner_.dropped_events_.fetch_add(1, std::memory_order_relaxed);
            // The gap belongs after any batch already being encoded.
            ++pending_drops_;
        }
        queue_.push_back(std::move(event));
        ++enqueued_;
    }

    void TakeBatchLocked(std::vector<PendingEvent>& batch) {
        next_zmq_sequence_ += std::exchange(pending_drops_, 0);
        while (!queue_.empty() && batch.size() < kMaxBatchSize) {
            batch.push_back(std::move(queue_.front()));
            queue_.pop_front();
        }
        taken_ = enqueued_ - queue_.size();
    }

    void DrainRemainingQueue(std::vector<PendingEvent>& batch) {
        while (true) {
            batch.clear();
            {
                std::lock_guard<std::mutex> lock(queue_mutex_);
                if (queue_.empty()) {
                    break;
                }
                TakeBatchLocked(batch);
            }
            PublishBatch(batch);
        }
    }

    void WorkerLoop() {
        std::vector<PendingEvent> batch;
        batch.reserve(kMaxBatchSize);
        while (!stop_.load(std::memory_order_acquire)) {
            {
                std::unique_lock<std::mutex> lock(queue_mutex_);
                queue_cv_.wait(lock, [this] {
                    return stop_.load(std::memory_order_acquire) ||
                           !queue_.empty();
                });
                if (!queue_.empty() &&
                    queue_.front().kind == EventKind::kRemoved &&
                    config_.removal_batch_timeout_us > 0) {
                    // Keep one FIFO for all mutations: delaying removals
                    // outside this queue could retract a later same-key Stored
                    // event. The deadline is fixed for this batch, not reset
                    // on arrivals.
                    const auto deadline = std::chrono::steady_clock::now() +
                                          std::chrono::microseconds(
                                              config_.removal_batch_timeout_us);
                    queue_cv_.wait_until(lock, deadline, [this] {
                        // The scan is bounded by kMaxBatchSize. Control events
                        // bypass the delay even when followed by more
                        // removals.
                        return stop_.load(std::memory_order_acquire) ||
                               queue_.size() >= kMaxBatchSize ||
                               std::any_of(queue_.begin(), queue_.end(),
                                           [](const PendingEvent& event) {
                                               return event.kind !=
                                                      EventKind::kRemoved;
                                           });
                    });
                }
                TakeBatchLocked(batch);
            }
            if (!batch.empty()) {
                PublishBatch(batch);
                batch.clear();
            }
        }
        DrainRemainingQueue(batch);
    }

    void PublishBatch(const std::vector<PendingEvent>& batch) {
        struct EncodedEvent {
            PendingEvent pending;
            uint64_t event_id{0};
        };
        std::vector<EncodedEvent> encoded;
        encoded.reserve(batch.size());
        for (const auto& pending : batch) {
            if (pending.kind != EventKind::kCleared &&
                (!config_.emit_object_key || pending.object_key.empty())) {
                owner_.skipped_keyless_events_.fetch_add(
                    1, std::memory_order_relaxed);
                continue;
            }
            encoded.push_back(EncodedEvent{
                pending,
                next_event_id_.fetch_add(1, std::memory_order_relaxed)});
        }
        if (encoded.empty()) {
            return;
        }

        msgpack::sbuffer payload_buffer;
        msgpack::packer<msgpack::sbuffer> packer(&payload_buffer);

        const int64_t timestamp_ms = CurrentUnixTimeMs();

        packer.pack_array(3);
        packer.pack(timestamp_ms);

        packer.pack_array(encoded.size());
        for (const auto& item : encoded) {
            const bool is_stored = item.pending.kind == EventKind::kStored;
            const bool is_cleared = item.pending.kind == EventKind::kCleared;
            const char* rfc_type =
                is_stored ? "stored" : (is_cleared ? "cleared" : "removed");
            const char* legacy_type =
                is_stored ? "BlockStored"
                          : (is_cleared ? "AllBlocksCleared" : "BlockRemoved");
            // Every enqueue path normalizes an empty tenant to "default" before
            // building the PendingEvent, so no re-check is needed here.
            const std::string& tenant_id = item.pending.tenant_id;

            const size_t map_size = ComputeEventMapSize(
                is_stored, is_cleared, config_.emit_legacy_compat_fields,
                config_.emit_object_key);

            packer.pack_map(map_size);
            packer.pack("event_id");
            packer.pack(item.event_id);
            packer.pack("timestamp");
            packer.pack(timestamp_ms);
            packer.pack("event_type");
            packer.pack(rfc_type);
            if (config_.emit_legacy_compat_fields) {
                packer.pack("type");
                packer.pack(legacy_type);
            }
            packer.pack("model_name");
            PackOptionalString(packer, config_.model_name);
            packer.pack("block_size");
            if (config_.block_size == 0) {
                packer.pack_nil();
            } else {
                packer.pack(config_.block_size);
            }
            packer.pack("additional_salt");
            PackOptionalString(packer, config_.additional_salt);
            packer.pack("lora_name");
            PackOptionalString(packer, config_.lora_name);
            packer.pack("tenant_id");
            packer.pack(tenant_id);
            packer.pack("backend_id");
            packer.pack(config_.backend_id);
            packer.pack("medium");
            PackOptionalString(packer, item.pending.medium);
            packer.pack("dp_rank");
            packer.pack(config_.dp_rank);

            if (is_cleared) {
                continue;
            }

            packer.pack("group_id");
            PackOptionalString(packer, item.pending.group_id);

            if (config_.emit_object_key) {
                packer.pack("object_key");
                packer.pack(item.pending.object_key);
            }

            packer.pack("seq_hashes");
            packer.pack_array(0);

            if (config_.emit_legacy_compat_fields) {
                packer.pack("block_hashes");
                packer.pack_array(0);
            }

            if (is_stored) {
                packer.pack("session_id");
                PackOptionalString(packer, item.pending.session_id);
                packer.pack("base_block_idx");
                packer.pack_nil();
                packer.pack("parent_hash");
                packer.pack_nil();
                packer.pack("token_ids");
                packer.pack_nil();
                if (config_.emit_legacy_compat_fields) {
                    packer.pack("parent_block_hash");
                    packer.pack_nil();
                }
            } else {
                packer.pack("base_block_idx");
                packer.pack_nil();
            }
        }

        packer.pack(config_.dp_rank);

        const uint64_t seq = next_zmq_sequence_++;
        if (recovery_) {
            std::vector<KvRecoveryEvent> events;
            events.reserve(encoded.size());
            for (auto& item : encoded) {
                auto& p = item.pending;
                const char* type = p.kind == EventKind::kStored    ? "stored"
                                   : p.kind == EventKind::kRemoved ? "removed"
                                                                   : "cleared";
                events.push_back({type, std::move(p.object_key),
                                  std::move(p.medium), std::move(p.tenant_id),
                                  std::move(p.group_id),
                                  std::move(p.session_id)});
            }
            recovery_->Record(seq, taken_, std::move(events));
        }
        const uint64_t seq_be = htobe64(seq);

        zmq_msg_t topic_msg;
        zmq_msg_t seq_msg;
        zmq_msg_t payload_msg;
        zmq_msg_init_size(&topic_msg, 0);
        zmq_msg_init_size(&seq_msg, sizeof(seq_be));
        std::memcpy(zmq_msg_data(&seq_msg), &seq_be, sizeof(seq_be));
        zmq_msg_init_size(&payload_msg, payload_buffer.size());
        std::memcpy(zmq_msg_data(&payload_msg), payload_buffer.data(),
                    payload_buffer.size());

        const int rc_topic = zmq_sendmsg(zmq_socket_, &topic_msg, ZMQ_SNDMORE);
        const int rc_seq = (rc_topic >= 0)
                               ? zmq_sendmsg(zmq_socket_, &seq_msg, ZMQ_SNDMORE)
                               : -1;
        const int rc_payload =
            (rc_seq >= 0) ? zmq_sendmsg(zmq_socket_, &payload_msg, 0) : -1;

        zmq_msg_close(&topic_msg);
        zmq_msg_close(&seq_msg);
        zmq_msg_close(&payload_msg);

        if (rc_topic >= 0 && rc_seq >= 0 && rc_payload >= 0) {
            owner_.published_batches_.fetch_add(1, std::memory_order_relaxed);
            owner_.published_events_.fetch_add(encoded.size(),
                                               std::memory_order_relaxed);
        } else {
            owner_.dropped_events_.fetch_add(encoded.size(),
                                             std::memory_order_relaxed);
        }
    }

    KvEventPublisher& owner_;
    const KvEventConfig& config_;
    void* zmq_context_{nullptr};
    void* zmq_socket_{nullptr};

    mutable std::mutex queue_mutex_;
    std::deque<PendingEvent> queue_;
    std::condition_variable queue_cv_;
    std::thread worker_;
    std::atomic<bool> stop_{false};

    std::atomic<uint64_t> next_event_id_{1};
    std::unique_ptr<KvEventRecovery> recovery_;
    uint64_t enqueued_{0}, pending_drops_{0};   // queue_mutex_
    uint64_t taken_{0}, next_zmq_sequence_{1};  // worker only
};

#else

struct KvEventPublisher::Transport {};

#endif  // MOONCAKE_ENABLE_KV_EVENTS

KvEventPublisher::KvEventPublisher(KvEventConfig config)
    : config_(std::move(config)) {}

KvEventPublisher::~KvEventPublisher() { Stop(); }

ErrorCode KvEventPublisher::Start() {
#if !defined(MOONCAKE_ENABLE_KV_EVENTS) || !MOONCAKE_ENABLE_KV_EVENTS
    if (config_.enabled) {
        LOG(WARNING)
            << "kv_events enabled in configuration, but Mooncake Store was "
               "built with ENABLE_KV_EVENTS=OFF; continuing with KV event "
               "publishing disabled";
    }
    return ErrorCode::OK;
#else
    if (!config_.enabled || publishing_.load(std::memory_order_acquire)) {
        return ErrorCode::OK;
    }
    if (config_.bind_endpoint.empty()) {
        LOG(ERROR) << "kv_events enabled but bind_endpoint is empty";
        return ErrorCode::INVALID_PARAMS;
    }
    if (config_.backend_id.empty()) {
        LOG(ERROR) << "kv_events enabled but backend_id is empty";
        return ErrorCode::INVALID_PARAMS;
    }

    auto transport = std::make_shared<Transport>(*this, config_);
    if (const ErrorCode err = transport->Start(); err != ErrorCode::OK) {
        return err;
    }

    {
        std::lock_guard lock(recovery_mutex_);
        transport_ = std::move(transport);
    }
    publishing_.store(true, std::memory_order_release);
    tracking_epochs_.store(true, std::memory_order_release);
    return ErrorCode::OK;
#endif
}

void KvEventPublisher::Stop() {
    publishing_.store(false, std::memory_order_release);
    tracking_epochs_.store(test_epoch_tracking_, std::memory_order_release);
#if defined(MOONCAKE_ENABLE_KV_EVENTS) && MOONCAKE_ENABLE_KV_EVENTS
    std::shared_ptr<Transport> transport;
    {
        std::lock_guard lock(recovery_mutex_);
        transport = std::move(transport_);
    }
    if (transport) transport->Stop();
#endif
}

std::optional<KvRecoveryPage> KvEventPublisher::Recover(
    const KvRecoveryRequest& request, const Scan& scan) {
#if defined(MOONCAKE_ENABLE_KV_EVENTS) && MOONCAKE_ENABLE_KV_EVENTS
    std::shared_ptr<Transport> transport;
    {
        std::lock_guard lock(recovery_mutex_);
        transport = transport_;
    }
    if (!transport) return std::nullopt;
    auto page = transport->Recover(request, scan);
    std::lock_guard lock(recovery_mutex_);
    if (transport_ == transport) return page;
#else
    (void)request;
    (void)scan;
#endif
    return std::nullopt;
}

KvEventPublisher::Stats KvEventPublisher::GetStats() const noexcept {
    Stats stats;
    stats.published_batches = published_batches_.load();
    stats.published_events = published_events_.load();
    stats.dropped_events = dropped_events_.load();
    stats.skipped_keyless_events = skipped_keyless_events_.load();
    return stats;
}

void KvEventPublisher::PublishTransition(std::string_view object_key,
                                         std::string_view tenant_id,
                                         std::string_view group_id,
                                         std::string_view session_id,
                                         uint8_t removed_mask,
                                         uint8_t stored_mask) {
    if (!publishing_.load(std::memory_order_acquire) ||
        (removed_mask | stored_mask) == 0) {
        return;
    }
#if defined(MOONCAKE_ENABLE_KV_EVENTS) && MOONCAKE_ENABLE_KV_EVENTS
    transport_->PublishTransition(object_key, tenant_id, group_id, session_id,
                                  removed_mask, stored_mask);
#else
    (void)object_key;
    (void)tenant_id;
    (void)group_id;
    (void)session_id;
#endif
}

void KvEventPublisher::PublishCleared(std::string_view tenant_id) {
    if (!publishing_.load(std::memory_order_acquire)) {
        return;
    }
#if defined(MOONCAKE_ENABLE_KV_EVENTS) && MOONCAKE_ENABLE_KV_EVENTS
    transport_->PublishCleared(tenant_id);
#else
    (void)tenant_id;
#endif
}

void KvEventPublisher::SeedRestoredObject(const ObjectMetadata& metadata,
                                          route::ObjectState& state) {
    const uint8_t live_media = ComputeMediaMasks(metadata).live;
    state.announced_kv_media = live_media;
    state.live_kv_media = live_media;
}

void KvEventPublisher::InvalidateContent(route::ObjectState& state) noexcept {
    state.kv_content_invalidated = true;
}

// Every non-memory replica type, including DFS, is normalized to the "disk"
// medium so subscribers see one logical tier per storage class.
KvEventPublisher::KvMediaMasks KvEventPublisher::ComputeMediaMasks(
    const ObjectMetadata& metadata) {
    KvMediaMasks masks;
    for (const Replica& replica : metadata.GetAllReplicas()) {
        const bool complete = replica.is_completed();
        // HA removal marks replicas before the OpLog is durable. Retain their
        // announced tiers until the finalizer erases them. An explicit content
        // invalidation (in-place Upsert) overrides this retention on release.
        if (!complete && replica.status() != ReplicaStatus::REMOVED) {
            continue;
        }
        if (replica.is_memory_replica()) {
            masks.retained |= kMediumCpu;
            if (complete && !replica.has_invalid_mem_handle()) {
                masks.live |= kMediumCpu;
            }
        } else if (replica.is_nof_replica()) {
            masks.retained |= kMediumDisk;
            if (complete && !replica.has_invalid_nof_handle()) {
                masks.live |= kMediumDisk;
            }
        } else if (replica.is_local_disk_replica()) {
            masks.retained |= kMediumDisk;
            if (complete && !replica.has_invalid_local_disk_handle()) {
                masks.live |= kMediumDisk;
            }
        } else if (replica.is_disk_replica() || replica.is_dfs_replica() ||
                   replica.is_shared_kv_replica()) {
            masks.retained |= kMediumDisk;
            if (complete) {
                masks.live |= kMediumDisk;
            }
        }
    }
    return masks;
}

void KvEventPublisher::OnBeforeTearDown(const TenantId& tenant_id,
                                        const route::WriteGuard& guard) {
    route::ObjectState& state = guard.state();
    const uint8_t announced = state.announced_kv_media;
    state.announced_kv_media = 0;
    if (announced == 0 || !publishing_.load(std::memory_order_acquire)) {
        return;
    }
    PublishTransition(guard.key(), tenant_id.value(), guard.metadata().group_id,
                      std::string_view{}, announced, 0);
}

void KvEventPublisher::OnWriteRelease(const TenantId& tenant_id,
                                      const route::WriteGuard& guard) {
    if (!tracking_epochs_.load(std::memory_order_acquire) ||
        !guard.has_object()) {
        return;
    }
    route::ObjectState& state = guard.state();
    const ObjectMetadata& metadata = guard.metadata();
    const uint8_t old_mask = state.announced_kv_media;

    const KvMediaMasks masks = ComputeMediaMasks(metadata);
    const uint8_t removed =
        std::exchange(state.kv_content_invalidated, false)
            ? old_mask
            : static_cast<uint8_t>(old_mask & ~masks.retained);
    // A retained announcement is not proof that a tier stayed available: a
    // tenant-wide clear may have followed its pending removal. Re-announce
    // recovery even on the same tier, and order it against any racing clear.
    const uint8_t stored = static_cast<uint8_t>(
        masks.live & (~old_mask | ~state.live_kv_media | removed));
    state.live_kv_media = masks.live;
    state.announced_kv_media =
        static_cast<uint8_t>((old_mask & ~removed) | stored);

    if ((removed | stored) == 0) {
        return;
    }
    // Both a new tier and a recovered tier can contradict `cleared`; pure
    // retractions safely precede or follow it.
    if (stored != 0) {
        BumpTenantEpoch(tenant_id.value());
    }
    if (publishing_.load(std::memory_order_acquire)) {
        PublishTransition(guard.key(), tenant_id.value(), metadata.group_id,
                          metadata.session_id, removed, stored);
    }
}

void KvEventPublisher::BumpTenantEpoch(std::string_view tenant) noexcept {
    tenant_epochs_[TenantEpochSlot(tenant)].fetch_add(
        1, std::memory_order_acq_rel);
}

std::optional<uint64_t> KvEventPublisher::ReadEpoch(
    const TenantId& tenant_id) const {
    if (!tracking_epochs_.load(std::memory_order_acquire)) {
        return std::nullopt;
    }
    return tenant_epochs_[TenantEpochSlot(tenant_id.value())].load(
        std::memory_order_acquire);
}

std::optional<KvEventPublisher::EpochSnapshot>
KvEventPublisher::SnapshotEpochs() const {
    std::optional<EpochSnapshot> snapshot;
    if (!tracking_epochs_.load(std::memory_order_acquire)) {
        return snapshot;
    }
    auto& epochs = snapshot.emplace();
    for (size_t i = 0; i < kTenantEpochSlots; ++i) {
        epochs[i] = tenant_epochs_[i].load(std::memory_order_acquire);
    }
    return snapshot;
}

void KvEventPublisher::PublishClearedIfEpochUnchanged(const TenantId& tenant_id,
                                                      uint64_t expected_epoch) {
    if (!tracking_epochs_.load(std::memory_order_acquire)) {
        return;
    }
    const auto& epoch = tenant_epochs_[TenantEpochSlot(tenant_id.value())];
    bool unchanged = false;
#if defined(MOONCAKE_ENABLE_KV_EVENTS) && MOONCAKE_ENABLE_KV_EVENTS
    if (publishing_.load(std::memory_order_acquire)) {
        unchanged = transport_->PublishClearedIfUnchanged(
            tenant_id.value(), epoch, expected_epoch);
    } else {
        unchanged = epoch.load(std::memory_order_acquire) == expected_epoch;
    }
#else
    unchanged = epoch.load(std::memory_order_acquire) == expected_epoch;
#endif
    if (!unchanged) {
        cleared_suppressed_by_epoch_.fetch_add(1, std::memory_order_relaxed);
        return;
    }
    cleared_published_.fetch_add(1, std::memory_order_relaxed);
}

void KvEventPublisher::PublishClearedIfEpochUnchanged(
    const TenantId& tenant_id, const EpochSnapshot& baseline) {
    PublishClearedIfEpochUnchanged(
        tenant_id, baseline[TenantEpochSlot(tenant_id.value())]);
}

void KvEventPublisher::SetEpochTrackingForTesting(bool enabled) {
    test_epoch_tracking_ = enabled;
    tracking_epochs_.store(
        enabled || publishing_.load(std::memory_order_acquire),
        std::memory_order_release);
}

}  // namespace mooncake
