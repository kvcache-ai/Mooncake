#include "kv_event/kv_event_publisher.h"

#if defined(MOONCAKE_ENABLE_KV_EVENTS) && MOONCAKE_ENABLE_KV_EVENTS

#include <glog/logging.h>
#include <msgpack.hpp>
#include <zmq.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <endian.h>
#include <iterator>
#include <map>
#include <span>
#include <vector>

#include "random.h"

namespace mooncake {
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

bool SendBatch(void* socket, std::string_view topic, uint64_t sequence,
               const msgpack::sbuffer& payload) {
    const uint64_t seq_be = htobe64(sequence);
    return zmq_send(socket, topic.data(), topic.size(), ZMQ_SNDMORE) >= 0 &&
           zmq_send(socket, &seq_be, sizeof(seq_be), ZMQ_SNDMORE) >= 0 &&
           zmq_send(socket, payload.data(), payload.size(), 0) >= 0;
}

// The empty subscription is a wildcard. A single NUL is the control
// stream for tenant clears and queue loss, independent of business keys.
constexpr std::string_view kControl{"\0", 1};

}  // namespace

// Only the worker updates the table. The lock lets status readers look up
// one cursor without copying the table or blocking the producer queue.
struct KvEventPublisher::TopicPublisher {
    std::mutex mutex;
    std::map<std::string, TopicCursor, std::less<>> streams;
    uint64_t next_epoch = randomUniform<uint64_t>(1, UINT64_MAX / 2);
    uint64_t control_sequence{0};

    std::string_view Match(std::string_view key) const {
        while (!key.empty()) {
            auto it = streams.upper_bound(key);
            if (it == streams.begin()) break;
            const auto& candidate = std::prev(it)->first;
            // A nonmatching predecessor rules out every prefix longer
            // than the bytes it shares with the key. Skip that whole range.
            auto [end, other] = std::mismatch(
                key.begin(), key.end(), candidate.begin(), candidate.end());
            if (other == candidate.end()) return candidate;
            key = key.substr(0, end - key.begin());
        }
        return "";
    }

    // XPUB reports first subscribe and last unsubscribe. Limit work per
    // turn, not the number or size of active subscriptions.
    void Poll(void* socket) {
        constexpr size_t kUpdatesPerPoll = 256;
        zmq_msg_t msg;
        zmq_msg_init(&msg);
        for (size_t n = 0; n < kUpdatesPerPoll; ++n) {
            const int size = zmq_msg_recv(&msg, socket, ZMQ_DONTWAIT);
            if (size < 0) break;
            if (size <= 1) continue;
            const auto* data = static_cast<const char*>(zmq_msg_data(&msg));
            std::string_view prefix(data + 1, zmq_msg_size(&msg) - 1);
            if (prefix.find('\0') != std::string_view::npos) continue;
            std::lock_guard lock(mutex);
            if (data[0] == 1) {
                streams.try_emplace(std::string(prefix),
                                    TopicCursor{next_epoch++, 0});
            } else if (data[0] == 0) {
                auto it = streams.find(prefix);
                if (it != streams.end()) streams.erase(it);
            }
        }
        zmq_msg_close(&msg);
    }
};

KvEventPublisher::KvEventPublisher(KvEventConfig config)
    : config_(std::move(config)) {
    if (!config_.enabled) {
        return;
    }
    if (config_.bind_endpoint.empty()) {
        LOG(ERROR) << "kv_events enabled but bind_endpoint is empty";
        config_.enabled = false;
        return;
    }
    if (config_.backend_id.empty()) {
        LOG(ERROR) << "kv_events enabled but backend_id is empty";
        config_.enabled = false;
        return;
    }
    if (!config_.emit_object_key) {
        // object_key is the only key-identifying field on the wire, so without
        // it a stored/removed event carries nothing a subscriber can act on and
        // is dropped. Say so at startup: the flag name reads like a formatting
        // switch, but it silences the whole per-object stream.
        LOG(WARNING)
            << "kv_events: emit_object_key=false suppresses all stored "
               "and removed events; only cleared will be published. "
               "Suppressed events are counted as skipped_keyless_events";
    }

    zmq_context_ = zmq_ctx_new();
    if (!zmq_context_) {
        LOG(ERROR) << "kv_events: failed to create ZMQ context";
        config_.enabled = false;
        return;
    }
    zmq_socket_ = zmq_socket(zmq_context_, ZMQ_XPUB);
    if (!zmq_socket_) {
        LOG(ERROR) << "kv_events: failed to create ZMQ XPUB socket: "
                   << zmq_strerror(zmq_errno());
        zmq_ctx_destroy(zmq_context_);
        zmq_context_ = nullptr;
        config_.enabled = false;
        return;
    }
    int hwm = kZmqSendHwm;
    zmq_setsockopt(zmq_socket_, ZMQ_SNDHWM, &hwm, sizeof(hwm));
    int linger_ms = 0;
    zmq_setsockopt(zmq_socket_, ZMQ_LINGER, &linger_ms, sizeof(linger_ms));

    if (zmq_bind(zmq_socket_, config_.bind_endpoint.c_str()) != 0) {
        LOG(ERROR) << "kv_events: zmq_bind failed for " << config_.bind_endpoint
                   << ": " << zmq_strerror(zmq_errno());
        zmq_close(zmq_socket_);
        zmq_ctx_destroy(zmq_context_);
        zmq_socket_ = nullptr;
        zmq_context_ = nullptr;
        config_.enabled = false;
        return;
    }

    topics_ = std::make_unique<TopicPublisher>();
    worker_ = std::thread(&KvEventPublisher::WorkerLoop, this);
    LOG(INFO) << "kv_events publisher enabled on " << config_.bind_endpoint
              << " backend_id=" << config_.backend_id;
}

KvEventPublisher::~KvEventPublisher() {
    if (!config_.enabled) {
        return;
    }
    {
        std::lock_guard<std::mutex> lock(queue_mutex_);
        stop_.store(true);
    }
    queue_cv_.notify_all();
    if (worker_.joinable()) {
        worker_.join();
    }
    if (zmq_socket_) {
        zmq_close(zmq_socket_);
        zmq_socket_ = nullptr;
    }
    if (zmq_context_) {
        zmq_ctx_destroy(zmq_context_);
        zmq_context_ = nullptr;
    }
}

void KvEventPublisher::PublishTransition(std::string_view object_key,
                                         std::string_view tenant_id,
                                         std::string_view group_id,
                                         std::string_view session_id,
                                         uint8_t removed_mask,
                                         uint8_t stored_mask) {
    if (!config_.enabled || (removed_mask | stored_mask) == 0) {
        return;
    }
    const std::string normalized_tenant = NormalizeTenant(tenant_id);
    bool notify = false;
    {
        std::lock_guard<std::mutex> lock(queue_mutex_);
        const size_t previous_size = queue_.size();
        notify = previous_size == 0 ||
                 (stored_mask & (kMediumCpu | kMediumDisk)) != 0;
        if ((removed_mask & kMediumCpu) != 0) {
            PushEventLocked(
                PendingEvent{EventKind::kRemoved, std::string(object_key),
                             "cpu", normalized_tenant, std::string(group_id)});
        }
        if ((removed_mask & kMediumDisk) != 0) {
            PushEventLocked(
                PendingEvent{EventKind::kRemoved, std::string(object_key),
                             "disk", normalized_tenant, std::string(group_id)});
        }
        if ((stored_mask & kMediumCpu) != 0) {
            PushEventLocked(
                PendingEvent{EventKind::kStored, std::string(object_key), "cpu",
                             normalized_tenant, std::string(group_id),
                             std::string(session_id)});
        }
        if ((stored_mask & kMediumDisk) != 0) {
            PushEventLocked(
                PendingEvent{EventKind::kStored, std::string(object_key),
                             "disk", normalized_tenant, std::string(group_id),
                             std::string(session_id)});
        }
        notify = notify || (previous_size < kMaxBatchSize &&
                            queue_.size() >= kMaxBatchSize);
    }
    if (notify) {
        queue_cv_.notify_one();
    }
}

void KvEventPublisher::PublishCleared(std::string_view tenant_id) {
    if (!config_.enabled) {
        return;
    }
    {
        std::lock_guard<std::mutex> lock(queue_mutex_);
        PushEventLocked(PendingEvent{EventKind::kCleared, "", "",
                                     NormalizeTenant(tenant_id), ""});
    }
    queue_cv_.notify_one();
}

bool KvEventPublisher::PublishClearedIfUnchanged(
    std::string_view tenant_id, const std::atomic<uint64_t>& epoch,
    uint64_t expected_epoch) {
    if (!config_.enabled) {
        return epoch.load(std::memory_order_acquire) == expected_epoch;
    }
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

KvEventPublisher::Stats KvEventPublisher::GetStats(
    std::string_view prefix) const {
    Stats stats;
    stats.published_batches = published_batches_.load();
    stats.published_events = published_events_.load();
    stats.dropped_events = dropped_events_.load();
    stats.skipped_keyless_events = skipped_keyless_events_.load();
    if (topics_) {
        std::lock_guard lock(topics_->mutex);
        stats.active_topics = topics_->streams.size();
        if (!prefix.empty()) {
            auto it = topics_->streams.find(prefix);
            if (it != topics_->streams.end()) stats.topic = it->second;
        }
        stats.control_sequence = topics_->control_sequence;
    }
    return stats;
}

void KvEventPublisher::PushEventLocked(PendingEvent&& event) {
    if (config_.queue_capacity > 0 && queue_.size() >= config_.queue_capacity) {
        ++pending_drops_;
        queue_.pop_front();
        dropped_events_.fetch_add(1, std::memory_order_relaxed);
    }
    queue_.push_back(std::move(event));
}

void KvEventPublisher::WorkerLoop() {
    std::vector<PendingEvent> batch;
    batch.reserve(kMaxBatchSize);
    while (true) {
        uint64_t drops;
        {
            std::unique_lock<std::mutex> lock(queue_mutex_);
            auto ready = [this] { return stop_.load() || !queue_.empty(); };
            // Process subscriptions even when there are no writes.
            queue_cv_.wait_for(lock, std::chrono::milliseconds(10), ready);
            // On shutdown, drain through the same path without waiting.
            if (stop_.load() && queue_.empty()) return;
            if (!queue_.empty() && queue_.front().kind == EventKind::kRemoved &&
                config_.removal_batch_timeout_us > 0) {
                // Keep one FIFO for all mutations: delaying removals outside
                // this queue could retract a later same-key Stored event.
                // The deadline is fixed for this batch, not reset on arrivals.
                const auto deadline =
                    std::chrono::steady_clock::now() +
                    std::chrono::microseconds(config_.removal_batch_timeout_us);
                queue_cv_.wait_until(lock, deadline, [this] {
                    // The scan is bounded by kMaxBatchSize. Control events
                    // bypass the delay even when followed by more removals.
                    return stop_.load() || queue_.size() >= kMaxBatchSize ||
                           std::any_of(queue_.begin(), queue_.end(),
                                       [](const PendingEvent& event) {
                                           return event.kind !=
                                                  EventKind::kRemoved;
                                       });
                });
            }
            // Drops during serialization belong to the following dequeue.
            drops = std::exchange(pending_drops_, 0);
            while (!queue_.empty() && batch.size() < kMaxBatchSize) {
                batch.push_back(std::move(queue_.front()));
                queue_.pop_front();
            }
        }
        topics_->Poll(zmq_socket_);
        if (!batch.empty()) {
            next_zmq_sequence_ += drops;
            PublishBatch(batch, drops != 0);
            batch.clear();
        }
    }
}

void KvEventPublisher::PublishBatch(const std::vector<PendingEvent>& batch,
                                    bool queue_loss) {
    std::array<const PendingEvent*, kMaxBatchSize> items;
    size_t count = 0;
    for (const auto& pending : batch) {
        if (pending.kind != EventKind::kCleared &&
            (!config_.emit_object_key || pending.object_key.empty())) {
            skipped_keyless_events_.fetch_add(1, std::memory_order_relaxed);
            continue;
        }
        items[count++] = &pending;
    }
    const std::span<const PendingEvent* const> encoded(items.data(), count);
    if (topics_->streams.empty()) {
        if (!encoded.empty()) Send("", encoded);
        return;
    }

    // Send each mutation once. Wildcard subscribers see every group,
    // including unclaimed keys on the empty topic. A clear is a barrier.
    if (queue_loss) Send(kControl, {});
    std::map<std::string_view, std::vector<const PendingEvent*>> groups;
    auto flush = [&] {
        for (const auto& [prefix, group] : groups) Send(prefix, group);
        groups.clear();
    };
    for (const auto* item : encoded) {
        if (item->kind == EventKind::kCleared) {
            flush();
            Send(kControl, {&item, 1});
        } else {
            groups[topics_->Match(item->object_key)].push_back(item);
        }
    }
    flush();
}

void KvEventPublisher::Send(std::string_view topic,
                            std::span<const PendingEvent* const> encoded) {
    TopicCursor cursor;
    uint64_t control = 0;
    if (!topic.empty()) {
        // Reserve before sending. A failed send must also leave a gap.
        std::lock_guard lock(topics_->mutex);
        if (topic == kControl) {
            ++topics_->control_sequence;
        } else {
            auto& stream = topics_->streams.find(topic)->second;
            ++stream.sequence;
            cursor = stream;
        }
        control = topics_->control_sequence;
    }

    msgpack::sbuffer payload_buffer;
    msgpack::packer<msgpack::sbuffer> packer(&payload_buffer);
    const int64_t timestamp_ms = CurrentUnixTimeMs();
    packer.pack_array(3);
    packer.pack(timestamp_ms);
    packer.pack_array(encoded.size());
    for (const auto* item : encoded) {
        const bool is_stored = item->kind == EventKind::kStored;
        const bool is_cleared = item->kind == EventKind::kCleared;
        const char* rfc_type =
            is_stored ? "stored" : (is_cleared ? "cleared" : "removed");
        const char* legacy_type =
            is_stored ? "BlockStored"
                      : (is_cleared ? "AllBlocksCleared" : "BlockRemoved");
        // Every enqueue path normalizes an empty tenant to "default" before
        // building the PendingEvent, so no re-check is needed here.
        const std::string& tenant_id = item->tenant_id;

        const size_t map_size = ComputeEventMapSize(
            is_stored, is_cleared, config_.emit_legacy_compat_fields,
            config_.emit_object_key);

        // Batch metadata lives on the first event to keep the existing
        // three-frame transport and three-element MessagePack envelope.
        const bool first = !topic.empty() && item == encoded.front();
        packer.pack_map(map_size + (first ? (is_cleared ? 1 : 3) : 0));
        if (first) {
            packer.pack("control_sequence");
            packer.pack(control);
            if (!is_cleared) {
                packer.pack("topic_epoch");
                packer.pack(cursor.epoch);
                packer.pack("topic_sequence");
                packer.pack(cursor.sequence);
            }
        }
        packer.pack("event_id");
        packer.pack(next_event_id_++);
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
        PackOptionalString(packer, item->medium);
        packer.pack("dp_rank");
        packer.pack(config_.dp_rank);

        if (is_cleared) {
            continue;
        }

        packer.pack("group_id");
        PackOptionalString(packer, item->group_id);

        if (config_.emit_object_key) {
            packer.pack("object_key");
            packer.pack(item->object_key);
        }

        packer.pack("seq_hashes");
        packer.pack_array(0);

        if (config_.emit_legacy_compat_fields) {
            packer.pack("block_hashes");
            packer.pack_array(0);
        }

        if (is_stored) {
            packer.pack("session_id");
            PackOptionalString(packer, item->session_id);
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

    if (SendBatch(zmq_socket_, topic, next_zmq_sequence_++, payload_buffer)) {
        published_batches_.fetch_add(1, std::memory_order_relaxed);
        published_events_.fetch_add(encoded.size(), std::memory_order_relaxed);
    } else {
        dropped_events_.fetch_add(encoded.size(), std::memory_order_relaxed);
        LOG_EVERY_N(ERROR, 100)
            << "kv_events: send failed on " << config_.bind_endpoint << ": "
            << zmq_strerror(zmq_errno());
    }
}

}  // namespace mooncake

#endif  // MOONCAKE_ENABLE_KV_EVENTS
