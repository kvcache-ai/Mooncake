#include "kv_event/kv_event_publisher.h"

#if defined(MOONCAKE_ENABLE_KV_EVENTS) && MOONCAKE_ENABLE_KV_EVENTS

#include <glog/logging.h>
#include <msgpack.hpp>
#include <zmq.h>

#include <algorithm>
#include <array>
#include <cctype>
#include <chrono>
#include <endian.h>
#include <filesystem>
#include <list>
#include <map>
#include <span>
#include <vector>

namespace mooncake {
namespace {

constexpr int kZmqSendHwm = 10000;
constexpr size_t kMaxBatchSize = 64;

int64_t CurrentUnixTimeMs() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
}

void PackBatchHeader(msgpack::packer<msgpack::sbuffer>& packer,
                     int64_t timestamp_ms, size_t count) {
    packer.pack_array(3);
    packer.pack(timestamp_ms);
    packer.pack_array(count);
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

// ZMQ can unlink a bound IPC pathname on a second bind. Check the actual
// socket file after the legacy bind, including path aliases and symlinks.
bool SameEndpoint(const std::string& legacy, const std::string& topic) {
    if (legacy == topic) return true;
    constexpr std::string_view ipc = "ipc://";
    if (!legacy.starts_with(ipc) || !topic.starts_with(ipc)) return false;
    std::error_code ec;
    return std::filesystem::equivalent(legacy.substr(ipc.size()),
                                       topic.substr(ipc.size()), ec);
}

constexpr std::string_view kHiCache = "sglang-hicache:";
constexpr size_t kMaxPrefixes = 128;
constexpr size_t kMaxKeyPartBytes = 256;
constexpr size_t kHashBytes = 64;
using EventOffsets = std::array<size_t, kMaxBatchSize + 1>;

// Reject malformed UTF-8 and ASCII controls, including the NUL reserved
// for the subscription boundary.
bool ValidPrefix(std::string_view entry) {
    while (!entry.empty()) {
        const unsigned char lead = entry.front();
        entry.remove_prefix(1);
        if (lead < ' ' || lead == 0x7f) return false;
        if (lead < 0x80) continue;
        if (lead < 0xc2 || lead > 0xf4) return false;
        const size_t extra = lead < 0xe0 ? 1 : (lead < 0xf0 ? 2 : 3);
        if (entry.size() < extra) return false;
        // Exclude overlong encodings, surrogates and values above U+10FFFF.
        const unsigned char second = entry.front();
        if ((lead == 0xe0 && second < 0xa0) ||
            (lead == 0xed && second >= 0xa0) ||
            (lead == 0xf0 && second < 0x90) || (lead == 0xf4 && second >= 0x90))
            return false;
        for (size_t i = 0; i < extra; ++i) {
            if ((entry[i] & 0xc0) != 0x80) return false;
        }
        entry.remove_prefix(extra);
    }
    return true;
}

bool IsHex(std::string_view value) {
    return std::all_of(value.begin(), value.end(),
                       [](unsigned char c) { return std::isxdigit(c); });
}

// Consume a labeled decimal field without converting or allocating.
bool ConsumeNumber(std::string_view& rest, std::string_view label) {
    if (!rest.starts_with(label)) return false;
    size_t end = label.size();
    while (end < rest.size() && rest[end] >= '0' && rest[end] <= '9') ++end;
    if (end == label.size()) return false;
    rest.remove_prefix(end);
    return true;
}

// Direct Linker uses labeled ranks and one object per writer-defined pool.
bool LinkerSuffix(std::string_view rest) {
    constexpr std::string_view shared = "_tpshared_v1";
    if (rest.starts_with(shared)) {
        rest.remove_prefix(shared.size());
    } else if (rest.starts_with("_tp") && !ConsumeNumber(rest, "_tp")) {
        return false;
    }
    if (rest.starts_with("_dcp") &&
        (!ConsumeNumber(rest, "_dcp") || !ConsumeNumber(rest, "r")))
        return false;
    if (rest.starts_with("_cp") && !ConsumeNumber(rest, "_cp")) return false;
    if (!ConsumeNumber(rest, "_pp") || !rest.starts_with('_')) return false;
    rest.remove_prefix(1);
    return !rest.empty() && rest.front() >= 'a' && rest.front() <= 'z' &&
           std::all_of(rest.begin(), rest.end(), [](char c) {
               return (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') ||
                      c == '_';
           });
}

bool WindowPool(std::string_view rest) {
    return rest == "_swa" || rest == "_draft_swa" || rest == "_window" ||
           (ConsumeNumber(rest, "_window_") && rest.empty());
}

bool PhysicalSuffix(std::string_view rest) {
    if (rest == "__k" || rest == "_0_k" || rest == "_0_v") return true;
    if (rest.starts_with("_tp") || rest.starts_with("_cp") ||
        rest.starts_with("_pp"))
        return LinkerSuffix(rest);

    constexpr std::string_view ukv = "_ukv1-";
    if (rest.starts_with(ukv)) {
        rest.remove_prefix(ukv.size());
        if (rest.size() < 16 || !IsHex(rest.substr(0, 16))) return false;
        rest.remove_prefix(16);
        return ConsumeNumber(rest, "_L") && ConsumeNumber(rest, "-") &&
               (rest.empty() || (ConsumeNumber(rest, "_H") && rest.empty()));
    }

    // One number can be an MHA tensor rank or an MLA pipeline rank.
    // Only MHA writes two numeric ranks (tensor and pipeline).
    if (ConsumeNumber(rest, "_")) {
        const bool two_ranks = ConsumeNumber(rest, "_");
        if (rest.ends_with("_k") || rest.ends_with("_v")) {
            rest.remove_suffix(2);
            return rest.empty() || rest == "_draft" || WindowPool(rest);
        }
        if (rest == "_temporal") return true;
        if (ConsumeNumber(rest, "_conv_")) return rest.empty();
        if (two_ranks) return false;
    } else if (rest.starts_with("__")) {
        rest.remove_prefix(1);
    } else if (ConsumeNumber(rest, "_dcp") && ConsumeNumber(rest, "_cp")) {
        ConsumeNumber(rest, "_");
    } else {
        return false;
    }

    // Page-packed MLA components have no separate value object.
    if (ConsumeNumber(rest, "_deepseek_v4_c"))
        return rest.empty() || rest == "_indexer" || rest == "_indexer_scale" ||
               rest == "_rope" || rest == "_state" || rest == "_indexer_state";
    return rest == "_k" || rest == "_draft_k" || rest == "_indexer" ||
           rest == "_indexer_scale" || rest == "_draft_indexer" ||
           rest == "_ernie55_mla" || rest == "_ernie55_mla_indexer" ||
           WindowPool(rest);
}

std::string_view HiCachePrefix(std::string_view object,
                               std::string_view group) {
    constexpr size_t max_logical = kMaxKeyPartBytes + 1 + kHashBytes;
    if (object.size() <= kHashBytes + 1 ||
        object.size() > max_logical + kMaxKeyPartBytes)
        return {};
    if (!group.empty() && !group.starts_with(kHiCache)) return {};

    // Identify the physical page first. A hash inside the model name must
    // never let a shorter group ID override the rightmost page hash.
    for (auto sep = object.rfind('_', object.size() - kHashBytes - 1);
         sep != object.npos && sep > 0; sep = object.rfind('_', sep - 1)) {
        const auto end = sep + 1 + kHashBytes;
        const auto suffix = object.substr(end);
        if (suffix.size() > kMaxKeyPartBytes) return {};
        if (!suffix.empty() && suffix.front() != '_') continue;
        const auto hash = object.substr(sep + 1, kHashBytes);
        if (!IsHex(hash)) continue;
        if (sep > kMaxKeyPartBytes) return {};
        if (!group.empty()) {
            if (group.substr(kHiCache.size()) != object.substr(0, end))
                return {};
        } else if (!PhysicalSuffix(suffix)) {
            return {};
        }
        const auto prefix = object.substr(0, sep);
        return ValidPrefix(prefix) ? prefix : std::string_view{};
    }
    return {};
}

}  // namespace

// Only the publisher worker touches the streams, socket and batch scratch.
// Producers record queue losses separately under queue_mutex_.
struct KvEventPublisher::TopicPublisher {
    struct Stream {
        std::string topic;
        uint64_t sequence;
        std::list<std::string_view>::iterator recency{};
        std::array<uint8_t, kMaxBatchSize> indices{};
        size_t count{0};
        size_t slot{kMaxPrefixes};  // An active stream may have only a gap.
    };

    struct Losses {
        std::map<std::string, uint64_t, std::less<>> prefixes;
        uint64_t all{0};
    };
    Losses pending;   // Protected by queue_mutex_.
    Losses dequeued;  // Swapped with pending when taking a batch.

    std::map<std::string, Stream, std::less<>> streams;
    // Views refer to stable map keys. Unlink each before erasing its key.
    std::list<std::string_view> lru;
    uint64_t initial_sequence{1};
    void* socket{nullptr};
    std::atomic<uint64_t> published{0}, errors{0}, active_topics{0},
        evictions{0};

    ~TopicPublisher() {
        if (socket) zmq_close(socket);
    }

    bool Init(void* context, const KvEventConfig& config) {
        const auto& endpoint = config.topic_bind_endpoint;
        if (endpoint.empty() || SameEndpoint(config.bind_endpoint, endpoint) ||
            endpoint.find('\0') != endpoint.npos || !config.emit_object_key ||
            !config.queue_capacity) {
            LOG(ERROR)
                << "kv_events: topics require a distinct endpoint, bounded "
                   "queue and object keys";
            return false;
        }
        socket = zmq_socket(context, ZMQ_PUB);
        const int linger = 0;
        if (!socket ||
            zmq_setsockopt(socket, ZMQ_LINGER, &linger, sizeof(linger)) ||
            zmq_setsockopt(socket, ZMQ_SNDHWM, &kZmqSendHwm,
                           sizeof(kZmqSendHwm)) ||
            zmq_bind(socket, endpoint.c_str())) {
            LOG(ERROR) << "kv_events: topic PUB failed for " << endpoint << ": "
                       << zmq_strerror(zmq_errno());
            return false;
        }
        LOG(INFO) << "kv_events: automatic HiCache topics on " << endpoint;
        return true;
    }

    void RecordDrop(const PendingEvent& event) {
        if (event.kind == EventKind::kCleared) {
            ++pending.all;
            return;
        }
        const auto prefix = HiCachePrefix(event.object_key, event.group_id);
        if (prefix.empty()) return;
        auto it = pending.prefixes.find(prefix);
        if (it != pending.prefixes.end()) {
            ++it->second;
        } else if (pending.prefixes.size() < kMaxPrefixes) {
            pending.prefixes.emplace(prefix, 1);
        } else {
            // Bounded even if producers outrun the worker with unique keys.
            // A conservative gap is safer than silently missing a removal.
            ++pending.all;
        }
    }

    Stream& Insert(std::string_view prefix) {
        std::string topic(kHiCache);
        topic.append(prefix).push_back('\0');
        auto sequence = initial_sequence;
        // A lost first event matters only if this batch starts the stream.
        if (!dequeued.prefixes.empty()) {
            auto loss = dequeued.prefixes.find(prefix);
            if (loss != dequeued.prefixes.end()) sequence += loss->second;
        }
        auto it =
            streams.emplace(prefix, Stream{std::move(topic), sequence}).first;
        it->second.recency = lru.insert(lru.end(), it->first);
        active_topics.store(streams.size(), std::memory_order_relaxed);
        return it->second;
    }

    void ApplyLosses(auto activate) {
        if (dequeued.all) {
            for (auto& [_, stream] : streams) {
                stream.sequence += dequeued.all;
                activate(stream);
            }
            dequeued.all = 0;
        }
        for (auto& [prefix, drops] : dequeued.prefixes) {
            auto it = streams.find(prefix);
            if (it == streams.end()) continue;
            it->second.sequence += std::exchange(drops, 0);
            activate(it->second);
        }
    }

    void Send(Stream& stream, const msgpack::sbuffer& body,
              const KvEventConfig& config) {
        if (SendBatch(socket, stream.topic, stream.sequence++, body)) {
            published.fetch_add(1, std::memory_order_relaxed);
        } else {
            errors.fetch_add(1, std::memory_order_relaxed);
            LOG_EVERY_N(ERROR, 100) << "kv_events: topic send failed on "
                                    << config.topic_bind_endpoint << ": "
                                    << zmq_strerror(zmq_errno());
        }
    }

    void Publish(std::span<const PendingEvent* const> events,
                 const msgpack::sbuffer& payload, const EventOffsets& offsets,
                 int64_t timestamp_ms, const KvEventConfig& config) {
        std::array<Stream*, kMaxPrefixes> active;
        size_t active_count = 0;
        auto activate = [&](Stream& stream) {
            if (stream.slot == kMaxPrefixes) {
                stream.slot = active_count;
                active[active_count++] = &stream;
            }
        };
        // Coalesce loss with this batch, or send a single empty batch to
        // an idle subscriber before waiting for more work.
        ApplyLosses(activate);
        msgpack::sbuffer subset(0);
        auto flush = [&](Stream& stream) {
            const auto count = std::exchange(stream.count, 0);
            if (count && count == events.size()) {
                Send(stream, payload, config);
                return;
            }
            subset.clear();
            msgpack::packer<msgpack::sbuffer> packer(&subset);
            PackBatchHeader(packer, timestamp_ms, count);
            for (size_t pos = 0; pos < count; ++pos) {
                const size_t i = stream.indices[pos];
                subset.write(payload.data() + offsets[i],
                             offsets[i + 1] - offsets[i]);
            }
            packer.pack(config.dp_rank);
            Send(stream, subset, config);
        };

        auto evict = [&] {
            auto victim = streams.find(lru.front());
            lru.pop_front();
            auto& retired = victim->second;
            // A preceding clear may have queued data for the victim.
            if (retired.count) flush(retired);
            if (retired.slot != kMaxPrefixes) {
                auto* last = active[--active_count];
                active[retired.slot] = last;
                last->slot = retired.slot;
            }
            // Signal invalidation even if the prefix never returns. Keep
            // one high-water mark instead of unbounded tombstones. A
            // returning prefix has a gap even if the marker was lost.
            ++retired.sequence;
            flush(retired);  // Empty batch with a sequence gap.
            initial_sequence = std::max(initial_sequence, retired.sequence + 1);
            streams.erase(victim);
            evictions.fetch_add(1, std::memory_order_relaxed);
        };

        for (size_t i = 0; i < events.size(); ++i) {
            auto append = [&](Stream& stream) {
                activate(stream);
                stream.indices[stream.count++] = static_cast<uint8_t>(i);
            };
            const auto& event = *events[i];
            if (event.kind == EventKind::kCleared) {
                for (auto& [_, stream] : streams) append(stream);
                continue;
            }
            const auto prefix = HiCachePrefix(event.object_key, event.group_id);
            if (prefix.empty()) continue;
            auto it = streams.find(prefix);
            if (it == streams.end()) {
                if (streams.size() == kMaxPrefixes) evict();
                append(Insert(prefix));
            } else {
                auto& stream = it->second;
                lru.splice(lru.end(), lru, stream.recency);
                append(stream);
            }
        }
        dequeued.prefixes.clear();
        for (size_t i = 0; i < active_count; ++i) {
            flush(*active[i]);
            active[i]->slot = kMaxPrefixes;
        }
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
    zmq_socket_ = zmq_socket(zmq_context_, ZMQ_PUB);
    if (!zmq_socket_) {
        LOG(ERROR) << "kv_events: failed to create ZMQ PUB socket: "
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

    if (!config_.topic_bind_endpoint.empty()) {
        topics_ = std::make_unique<TopicPublisher>();
        if (!topics_->Init(zmq_context_, config_)) topics_.reset();
    }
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
    topics_.reset();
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

KvEventPublisher::Stats KvEventPublisher::GetStats() const {
    Stats stats;
    stats.published_batches = published_batches_.load();
    stats.published_events = published_events_.load();
    stats.dropped_events = dropped_events_.load();
    stats.skipped_keyless_events = skipped_keyless_events_.load();
    if (topics_) {
        stats.topics_enabled = true;
        stats.topic_published_batches = topics_->published.load();
        stats.topic_send_errors = topics_->errors.load();
        stats.active_topics = topics_->active_topics.load();
        stats.topic_evictions = topics_->evictions.load();
    }
    return stats;
}

void KvEventPublisher::PushEventLocked(PendingEvent&& event) {
    if (config_.queue_capacity > 0 && queue_.size() >= config_.queue_capacity) {
        if (topics_) topics_->RecordDrop(queue_.front());
        ++pending_drops_;
        queue_.pop_front();
        dropped_events_.fetch_add(1, std::memory_order_relaxed);
    }
    queue_.push_back(std::move(event));
}

void KvEventPublisher::TakeBatchLocked(std::vector<PendingEvent>& batch) {
    // A drop behind an already dequeued batch must create a gap *after*
    // that batch, even if its serialization is still in progress.
    if (pending_drops_) {
        next_zmq_sequence_ += std::exchange(pending_drops_, 0);
        if (topics_) std::swap(topics_->pending, topics_->dequeued);
    }
    while (!queue_.empty() && batch.size() < kMaxBatchSize) {
        batch.push_back(std::move(queue_.front()));
        queue_.pop_front();
    }
}

void KvEventPublisher::DrainRemainingQueue(std::vector<PendingEvent>& batch) {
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

void KvEventPublisher::WorkerLoop() {
    std::vector<PendingEvent> batch;
    batch.reserve(kMaxBatchSize);
    while (!stop_.load()) {
        {
            std::unique_lock<std::mutex> lock(queue_mutex_);
            queue_cv_.wait(lock,
                           [this] { return stop_.load() || !queue_.empty(); });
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
            TakeBatchLocked(batch);
        }
        if (!batch.empty()) {
            PublishBatch(batch);
            batch.clear();
        }
    }
    DrainRemainingQueue(batch);
}

void KvEventPublisher::PublishBatch(const std::vector<PendingEvent>& batch) {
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
    if (encoded.empty()) {
        // Even a batch suppressed for missing keys can follow a queue loss.
        if (topics_)
            topics_->Publish({}, msgpack::sbuffer(0), {}, CurrentUnixTimeMs(),
                             config_);
        return;
    }

    msgpack::sbuffer payload_buffer;
    msgpack::packer<msgpack::sbuffer> packer(&payload_buffer);

    const int64_t timestamp_ms = CurrentUnixTimeMs();

    PackBatchHeader(packer, timestamp_ms, encoded.size());
    EventOffsets offsets;
    size_t index = 0;
    for (const auto* item : encoded) {
        offsets[index++] = payload_buffer.size();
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

        packer.pack_map(map_size);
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

    offsets[index] = payload_buffer.size();
    packer.pack(config_.dp_rank);

    if (SendBatch(zmq_socket_, "", next_zmq_sequence_++, payload_buffer)) {
        published_batches_.fetch_add(1, std::memory_order_relaxed);
        published_events_.fetch_add(encoded.size(), std::memory_order_relaxed);
    } else {
        dropped_events_.fetch_add(encoded.size(), std::memory_order_relaxed);
        LOG_EVERY_N(ERROR, 100)
            << "kv_events: send failed on " << config_.bind_endpoint << ": "
            << zmq_strerror(zmq_errno());
    }
    if (topics_) {
        topics_->Publish(encoded, payload_buffer, offsets, timestamp_ms,
                         config_);
    }
}

}  // namespace mooncake

#endif  // MOONCAKE_ENABLE_KV_EVENTS
