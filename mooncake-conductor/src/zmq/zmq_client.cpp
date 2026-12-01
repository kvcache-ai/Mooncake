#include "conductor/zmq/zmq_client.h"

#include <glog/logging.h>
#include <json/json.h>

#include <algorithm>
#include <array>
#include <cctype>
#include <charconv>
#include <limits>
#include <utility>
#include <vector>

#include <ylt/coro_http/coro_http_client.hpp>

#include "conductor/zmq/msg_decoder.h"

namespace mooncake::conductor::zmq {

namespace {

// 8-byte big-endian sequence number frames.
uint64_t BigEndianToU64(const unsigned char* b) {
    uint64_t v = 0;
    for (int i = 0; i < 8; ++i) {
        v = (v << 8) | b[i];
    }
    return v;
}

void U64ToBigEndian(uint64_t v, unsigned char* out) {
    for (int i = 7; i >= 0; --i) {
        out[i] = static_cast<unsigned char>(v & 0xFF);
        v >>= 8;
    }
}

bool ReplayEnabled(const ZMQClientConfig& config) {
    return (config.publisher_kind == common::PublisherKind::kVllm ||
            config.publisher_kind == common::PublisherKind::kSglang) &&
           !config.replay_endpoint.empty();
}

bool SnapshotEnabled(const ZMQClientConfig& config) {
    return config.publisher_kind == common::PublisherKind::kMooncake &&
           config.replay_endpoint.starts_with("http://");
}

std::string PercentEncode(std::string_view value) {
    static constexpr char kHex[] = "0123456789ABCDEF";
    std::string encoded;
    for (const unsigned char c : value) {
        if (std::isalnum(c) || c == '-' || c == '_' || c == '.' || c == '~') {
            encoded.push_back(static_cast<char>(c));
        } else {
            encoded.push_back('%');
            encoded.push_back(kHex[c >> 4]);
            encoded.push_back(kHex[c & 0xF]);
        }
    }
    return encoded;
}

bool HeaderNameEquals(std::string_view name, std::string_view expected) {
    return std::equal(name.begin(), name.end(), expected.begin(),
                      expected.end(), [](char a, char b) {
                          return std::tolower(static_cast<unsigned char>(a)) ==
                                 std::tolower(static_cast<unsigned char>(b));
                      });
}

std::string AdminUrl(const ZMQClientConfig& config, std::string_view path) {
    std::string_view base = config.replay_endpoint;
    while (base.ends_with('/')) base.remove_suffix(1);
    return std::string(base).append(path);
}

std::string ResponseError(const coro_http::resp_data& response,
                          const std::string& url) {
    if (response.net_err) {
        return "GET " + url + " failed: " + response.net_err.message();
    }
    if (response.status != 200) {
        return "GET " + url + " returned HTTP " +
               std::to_string(response.status) + ": " +
               std::string(response.resp_body.substr(0, 256));
    }
    return "";
}

struct SnapshotPage {
    std::string publisher_id;
    std::optional<int64_t> sequence;
    std::optional<uint64_t> next_cursor;
    MooncakeEventBatch batch;
};

std::string ReadSnapshotPage(const ZMQClientConfig& config,
                             const std::string& url, SnapshotPage* page) {
    // Each page is an independent request. HTTP/1.0 proxies can close a
    // successful response without sending an explicit Connection header.
    coro_http::coro_http_client client;
    client.set_conn_timeout(config.replay_timeout);
    client.set_req_timeout(config.replay_recovery_timeout);
    auto response = client.get(url);
    if (auto error = ResponseError(response, url); !error.empty()) return error;
    for (const auto& header : response.resp_headers) {
        if (HeaderNameEquals(header.name, "Kv-Events-Publisher-Id")) {
            page->publisher_id = header.value;
            continue;
        }
        const bool is_sequence =
            HeaderNameEquals(header.name, "Kv-Events-Sequence");
        if (!is_sequence &&
            !HeaderNameEquals(header.name, "Kv-Events-Next-Cursor")) {
            continue;
        }
        uint64_t value = 0;
        const char* last = header.value.data() + header.value.size();
        const auto [end, ec] =
            std::from_chars(header.value.data(), last, value);
        if (ec != std::errc() || end != last ||
            value >
                static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
            return "snapshot response has an invalid " +
                   std::string(header.name) + " header";
        }
        if (is_sequence) {
            page->sequence = static_cast<int64_t>(value);
        } else {
            page->next_cursor = value;
        }
    }
    if (!page->sequence || page->publisher_id.empty()) {
        return "snapshot response has no publisher identity or sequence";
    }
    auto decoded = DecodeMooncakeEventBatch(response.resp_body.data(),
                                            response.resp_body.size());
    if (!decoded.ok) return "failed to decode snapshot page: " + decoded.error;
    page->batch = std::move(decoded.batch);
    return "";
}

}  // namespace

std::string ValidateConfig(const ZMQClientConfig& config) {
    if (config.endpoint.empty()) {
        return "endpoint is required";
    }
    if (config.replay_timeout <= std::chrono::milliseconds::zero()) {
        return "replay_timeout must be positive";
    }
    if (config.replay_recovery_timeout <= std::chrono::milliseconds::zero()) {
        return "replay_recovery_timeout must be positive";
    }
    if (config.max_recovery_buffered_messages == 0) {
        return "max_recovery_buffered_messages must be positive";
    }
    if (config.max_recovery_buffered_bytes == 0) {
        return "max_recovery_buffered_bytes must be positive";
    }
    return "";
}

ZMQClient::ZMQClient(ZMQClientConfig config,
                     std::shared_ptr<EventHandler> handler)
    : config_(std::move(config)), event_handler_(std::move(handler)) {
    auto& tenants = config_.snapshot_tenants;
    if (std::find(tenants.begin(), tenants.end(), config_.tenant_id) ==
        tenants.end()) {
        tenants.push_back(config_.tenant_id);
    }
}

ZMQClient::~ZMQClient() { Stop(); }

std::string ZMQClient::Start() {
    // Attempt initial connection
    if (auto err = Connect(); !err.empty()) {
        return "initial connection failed: " + err;
    }

    if (SnapshotEnabled(config_)) {
        RequestSnapshot("source started");
    }
    loop_thread_ = std::thread([this] { Loop(); });

    LOG(INFO) << "ZMQ client started service=" << config_.cache_pool_key
              << " endpoint=" << config_.endpoint << " publisher_kind="
              << common::PublisherKindName(config_.publisher_kind);
    return "";
}

void ZMQClient::Stop() {
    std::lock_guard<std::mutex> stop_lock(stop_mu_);
    stop_requested_.store(true);
    if (loop_thread_.joinable()) {
        loop_thread_.join();
    }

    {
        std::unique_lock lock(mu_);
        CleanupSocketsLocked();
    }

    LOG(INFO) << "ZMQ client stopped service=" << config_.cache_pool_key;
}

// Loop is the main background loop handling events and reconnections.
// Fixed reconnect interval, single loop structure.
void ZMQClient::Loop() {
    while (true) {
        // Check if we should stop
        if (stop_requested_.load()) {
            return;
        }

        // 1. If disconnected, wait for the delay then try to reconnect
        if (!IsConnected()) {
            HandleReconnect();
            continue;
        }

        // 2. Rebuild a Mooncake source from the master when one is due
        MaybeRebuildFromSnapshot();

        // 3. If connected, consume events
        if (auto err = Consume(); !err.empty()) {
            LOG(ERROR) << "Consumption error service=" << config_.cache_pool_key
                       << " error=" << err;
            MarkDisconnected();
        }
    }
}

void ZMQClient::HandleReconnect() {
    LOG(INFO) << "Attempting to reconnect to the service. service="
              << config_.cache_pool_key
              << " reconnectDelay=" << config_.reconnect_delay.count() << "ms";

    // Poll the stop flag in slices so Stop() is honored within ~one poll
    // interval.
    const auto deadline =
        std::chrono::steady_clock::now() + config_.reconnect_delay;
    while (std::chrono::steady_clock::now() < deadline) {
        if (stop_requested_.load()) {
            return;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }

    if (auto err = Connect(); !err.empty()) {
        LOG(ERROR) << "Reconnect failed service=" << config_.cache_pool_key
                   << " error=" << err;
        return;
    }
    if (SnapshotEnabled(config_)) {
        RequestSnapshot("connection was interrupted", config_.poll_timeout);
        return;
    }

    int64_t last_seq;
    bool stale;
    {
        std::shared_lock lock(mu_);
        last_seq = last_seq_;
        stale = stale_;
    }
    if (ReplayEnabled(config_) && last_seq >= 0 &&
        last_seq != std::numeric_limits<int64_t>::max() && !stale) {
        LOG(INFO) << "Reconnected service=" << config_.cache_pool_key
                  << " resuming_from=" << last_seq + 1;
        StartRecovery("connection was interrupted");
        if (auto err = AttemptRecovery(); !err.empty()) {
            LOG(ERROR) << "Failed to process replay after reconnect service="
                       << config_.cache_pool_key << " error=" << err;
        }
    }
}

std::string ZMQClient::Connect() {
    std::unique_lock lock(mu_);

    if (connected_) {
        return "";
    }

    // Ensure clean state
    CleanupSocketsLocked();

    try {
        auto sock = std::make_unique<detail::Socket>(zmq_context_, ZMQ_SUB);
        // Enable IPv6 for dual-stack support
        sock->set(ZMQ_IPV6, 1);
        // Set the receive HWM before connect; ZeroMQ applies it at connection
        // setup.
        if (config_.rcv_hwm > 0) {
            sock->set(ZMQ_RCVHWM, config_.rcv_hwm);
        }
        sock->connect(config_.endpoint);
        // Important: Subscribe to all topics
        sock->SubscribeAll();

        sub_socket_ = std::move(sock);
        if (ReplayEnabled(config_)) {
            auto replay_socket =
                std::make_unique<detail::Socket>(zmq_context_, ZMQ_DEALER);
            replay_socket->set(ZMQ_IPV6, 1);
            replay_socket->connect(config_.replay_endpoint);
            replay_socket_ = std::move(replay_socket);
        }
        connected_ = true;
    } catch (const detail::Error& e) {
        CleanupSocketsLocked();
        return std::string("failed to connect to ") + config_.endpoint + ": " +
               e.what();
    }

    LOG(INFO) << "Successfully connected to publisher service="
              << config_.cache_pool_key << " endpoint=" << config_.endpoint
              << " publisher_kind="
              << common::PublisherKindName(config_.publisher_kind)
              << " live_only="
              << (!ReplayEnabled(config_) && !SnapshotEnabled(config_));
    if (!config_.replay_endpoint.empty() && !ReplayEnabled(config_) &&
        !SnapshotEnabled(config_)) {
        LOG(WARNING) << "Ignoring replay_endpoint for publisher kind="
                     << common::PublisherKindName(config_.publisher_kind)
                     << "; a Mooncake source takes the master's http:// "
                        "admin endpoint";
    }

    return "";
}

std::string ZMQClient::Consume() {
    // Grab the socket pointer under the read lock and poll outside the
    // lock; the socket is only destroyed by Stop() (after this thread
    // joins) or by Connect() on this same thread, so that is safe here.
    detail::Socket* socket;
    {
        std::shared_lock lock(mu_);
        socket = sub_socket_.get();
    }
    if (socket == nullptr) {
        return "socket is nil";
    }

    try {
        zmq_pollitem_t items[] = {{socket->handle(), 0, ZMQ_POLLIN, 0}};
        const int rc =
            detail::Check(zmq_poll(items, 1, config_.poll_timeout.count()));
        if (rc == 0) {
            CheckSnapshotStatus(true);
            return AttemptRecovery();
        }
        if (!(items[0].revents & ZMQ_POLLIN)) {
            return "";
        }
    } catch (const detail::Error& e) {
        return std::string("poll error: ") + e.what();
    }

    CheckSnapshotStatus(false);
    if (auto err = ProcessMessage(); !err.empty()) {
        return "failed to process message: " + err;
    }

    return "";
}

std::string ZMQClient::ProcessMessage() {
    detail::Socket* socket;
    {
        std::shared_lock lock(mu_);
        socket = sub_socket_.get();
    }
    if (socket == nullptr) {
        return "socket is nil";
    }

    // Once the first frame is readable, the complete multipart message is
    // available. Consume it through the final frame so malformed frame counts
    // cannot block shutdown or leak a tail into the next message.
    std::vector<detail::Message> frames;
    try {
        const auto frame_count = detail::ReceiveMultipart(*socket, frames);
        if (!frame_count) {
            return "failed to receive multipart message";
        }
    } catch (const detail::Error& e) {
        return std::string("recv error: ") + e.what();
    }

    if (frames.size() != 3) {
        return "invalid multipart frame count: expected 3, got " +
               std::to_string(frames.size());
    }

    auto& topic_msg = frames[0];
    auto& seq_msg = frames[1];
    auto& payload_msg = frames[2];

    if (seq_msg.size() != 8) {
        return "invalid sequence length";
    }
    const uint64_t raw_seq =
        BigEndianToU64(static_cast<const unsigned char*>(seq_msg.data()));
    if (raw_seq > static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
        return "sequence exceeds int64 range";
    }
    const int64_t seq = static_cast<int64_t>(raw_seq);

    const std::string topic(static_cast<const char*>(topic_msg.data()),
                            topic_msg.size());
    int64_t last_live_seq;
    bool stale;
    {
        std::shared_lock lock(mu_);
        last_live_seq = last_live_seq_;
        stale = stale_;
    }

    if (stale) {
        VLOG(1) << "Dropping event from stale source service="
                << config_.cache_pool_key << " seq=" << seq;
        return "";
    }

    if (SnapshotEnabled(config_)) {
        return ProcessSnapshotSourceMessage(
            topic, seq, static_cast<const char*>(payload_msg.data()),
            payload_msg.size());
    }

    const bool new_gap = last_live_seq != -1 &&
                         last_live_seq != std::numeric_limits<int64_t>::max() &&
                         seq > last_live_seq + 1;
    if (new_gap) {
        const int64_t missed = seq - last_live_seq - 1;
        const int64_t total = dropped_events_.fetch_add(missed) + missed;
        const int64_t gaps = gap_count_.fetch_add(1) + 1;
        LOG(WARNING) << "Event gap detected service=" << config_.cache_pool_key
                     << " missed=" << missed << " last=" << last_live_seq
                     << " current=" << seq << " cumulative_dropped=" << total
                     << " gaps=" << gaps;
        if (!ReplayEnabled(config_)) {
            LOG(WARNING) << "No replay_endpoint configured; " << missed
                         << " events are permanently lost from the index "
                            "service="
                         << config_.cache_pool_key;
            MarkStale(
                "sequence gap cannot be recovered without a replay "
                "endpoint");
            return "";
        }
    }
    {
        std::unique_lock lock(mu_);
        last_live_seq_ = std::max(last_live_seq_, seq);
    }

    if (!ReplayEnabled(config_)) {
        if (auto err = DispatchMessage(
                topic, seq, static_cast<const char*>(payload_msg.data()),
                payload_msg.size());
            !err.empty()) {
            // The handler may have applied only part of the batch.  The
            // source therefore cannot safely advance or retry this sequence
            // without a full resynchronization.
            MarkStale("failed to dispatch live sequence " +
                      std::to_string(seq) + ": " + err);
            return "";
        }
        UpdateLastSequence(seq);
        return "";
    }

    std::string buffer_error;
    if (!BufferMessage({.topic = topic,
                        .sequence = seq,
                        .payload = std::string(
                            static_cast<const char*>(payload_msg.data()),
                            payload_msg.size())},
                       &buffer_error)) {
        if (!buffer_error.empty()) {
            MarkStale(buffer_error);
            return "";
        }
        return AttemptRecovery();
    }

    bool allow_initial_baseline = false;
    {
        std::shared_lock lock(mu_);
        allow_initial_baseline = last_seq_ == -1 && !recovery_in_progress_;
    }
    if (auto err = DrainBufferedMessages(allow_initial_baseline);
        !err.empty()) {
        return err;
    }

    bool gap_remains = false;
    {
        std::shared_lock lock(mu_);
        gap_remains = !buffered_messages_.empty() && last_seq_ >= 0 &&
                      last_seq_ != std::numeric_limits<int64_t>::max() &&
                      buffered_messages_.begin()->first > last_seq_ + 1;
    }
    if (gap_remains) {
        StartRecovery("live sequence gap detected");
    }
    return AttemptRecovery();
}

std::string ZMQClient::DispatchMessage(const std::string& topic,
                                       int64_t sequence, const char* payload,
                                       size_t payload_size) {
    const MessageMetadata metadata{
        .publisher_kind = config_.publisher_kind,
        .endpoint = config_.endpoint,
        .topic = topic,
        .sequence = sequence,
    };

    DecodedBatch batch;
    std::string decode_error;
    if (config_.publisher_kind == common::PublisherKind::kMooncake) {
        auto decoded = DecodeMooncakeEventBatch(payload, payload_size);
        if (decoded.ok) {
            batch = std::move(decoded.batch);
        } else {
            decode_error = std::move(decoded.error);
        }
    } else if (config_.publisher_kind == common::PublisherKind::kSglang) {
        auto decoded = DecodeSglangEventBatch(payload, payload_size);
        if (decoded.ok) {
            batch = std::move(decoded.batch);
        } else {
            decode_error = std::move(decoded.error);
        }
    } else {
        auto decoded = DecodeVllmEventBatch(payload, payload_size);
        if (decoded.ok) {
            batch = std::move(decoded.batch);
        } else {
            decode_error = std::move(decoded.error);
        }
    }
    if (!decode_error.empty()) {
        LOG(WARNING) << "Rejected KV event envelope endpoint="
                     << metadata.endpoint << " topic=" << metadata.topic
                     << " seq=" << metadata.sequence << " publisher_kind="
                     << common::PublisherKindName(metadata.publisher_kind)
                     << " error=" << decode_error;
        return "";
    }
    if (event_handler_ == nullptr) {
        return "event handler is nil";
    }
    if (auto err = event_handler_->HandleBatch(batch, metadata); !err.empty()) {
        return "event handler failed: " + err;
    }

    VLOG(1) << "Processed batch service=" << config_.cache_pool_key
            << " seq=" << sequence << " topic=" << topic;
    return "";
}

void ZMQClient::UpdateLastSequence(int64_t sequence) {
    std::unique_lock lock(mu_);
    last_seq_ = std::max(last_seq_, sequence);
}

bool ZMQClient::BufferMessage(BufferedMessage message, std::string* error) {
    const size_t message_bytes = message.topic.size() + message.payload.size();
    std::unique_lock lock(mu_);
    if (stale_ || message.sequence <= last_seq_) {
        return false;
    }
    if (const auto existing = buffered_messages_.find(message.sequence);
        existing != buffered_messages_.end()) {
        if (existing->second.payload != message.payload) {
            *error = "conflicting payloads for sequence " +
                     std::to_string(message.sequence);
        }
        return false;
    }
    if (buffered_messages_.size() + 1 >
        config_.max_recovery_buffered_messages) {
        *error = "recovery message buffer limit exceeded";
        return false;
    }
    if (message_bytes > config_.max_recovery_buffered_bytes ||
        buffered_message_bytes_ >
            config_.max_recovery_buffered_bytes - message_bytes) {
        *error = "recovery byte buffer limit exceeded";
        return false;
    }
    buffered_message_bytes_ += message_bytes;
    buffered_messages_.emplace(message.sequence, std::move(message));
    return true;
}

std::string ZMQClient::DrainBufferedMessages(bool allow_initial_baseline) {
    while (true) {
        BufferedMessage message;
        {
            std::unique_lock lock(mu_);
            if (stale_ || buffered_messages_.empty()) return "";

            auto next = buffered_messages_.end();
            if (last_seq_ == -1) {
                if (!allow_initial_baseline) return "";
                next = buffered_messages_.begin();
            } else {
                if (last_seq_ == std::numeric_limits<int64_t>::max()) {
                    return "";
                }
                next = buffered_messages_.find(last_seq_ + 1);
                if (next == buffered_messages_.end()) return "";
            }

            message = std::move(next->second);
            buffered_message_bytes_ -=
                message.topic.size() + message.payload.size();
            buffered_messages_.erase(next);
        }

        if (auto err =
                DispatchMessage(message.topic, message.sequence,
                                message.payload.data(), message.payload.size());
            !err.empty()) {
            MarkStale("failed to dispatch buffered sequence " +
                      std::to_string(message.sequence) + ": " + err);
            return "";
        }
        UpdateLastSequence(message.sequence);
        allow_initial_baseline = false;
    }
}

void ZMQClient::StartRecovery(const std::string& reason) {
    bool started = false;
    {
        std::unique_lock lock(mu_);
        if (!stale_ && !recovery_in_progress_) {
            recovery_in_progress_ = true;
            recovery_deadline_ = std::chrono::steady_clock::now() +
                                 config_.replay_recovery_timeout;
            started = true;
        }
    }
    if (started) {
        LOG(WARNING) << "Starting bounded replay recovery service="
                     << config_.cache_pool_key << " reason=" << reason
                     << " timeout_ms="
                     << config_.replay_recovery_timeout.count();
    }
}

std::string ZMQClient::AttemptRecovery() {
    if (!ReplayEnabled(config_)) return "";

    while (true) {
        int64_t from_seq;
        std::optional<int64_t> until_seq;
        std::chrono::steady_clock::time_point deadline;
        {
            std::shared_lock lock(mu_);
            if (stale_ || !recovery_in_progress_) return "";
            deadline = recovery_deadline_;
            if (last_seq_ == std::numeric_limits<int64_t>::max()) {
                lock.unlock();
                MarkStale("sequence space exhausted during replay recovery");
                return "";
            }
            from_seq = last_seq_ + 1;
            if (!buffered_messages_.empty()) {
                until_seq = buffered_messages_.begin()->first;
            }
        }

        if (std::chrono::steady_clock::now() >= deadline) {
            MarkStale("replay recovery deadline exceeded");
            return "";
        }

        // A message may have become contiguous after replay records from the
        // previous iteration were inserted.
        if (until_seq.has_value() && *until_seq == from_seq) {
            if (auto err = DrainBufferedMessages(); !err.empty()) return err;
            continue;
        }

        auto result = RequestReplay(from_seq, until_seq, deadline);
        if (!result.ok()) {
            LOG(WARNING) << "Replay recovery request failed service="
                         << config_.cache_pool_key << " from=" << from_seq
                         << (until_seq.has_value()
                                 ? " until=" + std::to_string(*until_seq)
                                 : "")
                         << " error=" << result.error;
            if (result.failure == ReplayFailure::kUnrecoverable ||
                std::chrono::steady_clock::now() >= deadline) {
                MarkStale("unable to recover sequence range starting at " +
                          std::to_string(from_seq) + ": " + result.error);
            }
            return "";
        }

        const int64_t before = GetLastSequence();
        for (auto& message : result.messages) {
            std::string buffer_error;
            if (!BufferMessage(std::move(message), &buffer_error) &&
                !buffer_error.empty()) {
                MarkStale(buffer_error);
                return "";
            }
        }
        if (auto err = DrainBufferedMessages(); !err.empty()) return err;

        bool gap_remains;
        {
            std::unique_lock lock(mu_);
            if (stale_) return "";
            gap_remains = !buffered_messages_.empty() && last_seq_ >= 0 &&
                          last_seq_ != std::numeric_limits<int64_t>::max() &&
                          buffered_messages_.begin()->first > last_seq_ + 1;
            if (!gap_remains) {
                recovery_in_progress_ = false;
            }
        }
        if (!gap_remains) {
            LOG(INFO) << "Replay recovery completed service="
                      << config_.cache_pool_key
                      << " last_sequence=" << GetLastSequence();
            return "";
        }
        if (GetLastSequence() == before) {
            MarkStale("replay completed without closing the sequence gap");
            return "";
        }
    }
}

void ZMQClient::MarkStale(const std::string& reason) {
    MessageMetadata metadata;
    {
        std::unique_lock lock(mu_);
        if (stale_) return;
        stale_ = true;
        stale_reason_ = reason;
        recovery_in_progress_ = false;
        buffered_messages_.clear();
        buffered_message_bytes_ = 0;
        metadata = {
            .publisher_kind = config_.publisher_kind,
            .endpoint = config_.endpoint,
            .topic = "",
            .sequence = last_seq_,
        };
    }

    LOG(ERROR) << "ZMQ event source marked stale service="
               << config_.cache_pool_key << " endpoint=" << config_.endpoint
               << " last_sequence=" << metadata.sequence
               << " reason=" << reason;
    if (event_handler_ != nullptr) {
        event_handler_->OnSourceStale(config_.cache_pool_key, metadata, reason);
    }
}

std::string ZMQClient::ProcessSnapshotSourceMessage(const std::string& topic,
                                                    int64_t sequence,
                                                    const char* payload,
                                                    size_t payload_size) {
    int64_t last_seq;
    int64_t last_received;
    bool pending;
    {
        std::unique_lock lock(mu_);
        last_seq = last_seq_;
        last_received = last_live_seq_;
        pending = snapshot_pending_;
        last_live_seq_ = sequence;
    }
    // The stream is ordered, so a sequence below the previous one comes from
    // a publisher that restarted with a new counter.
    if (last_received != -1 && sequence < last_received) {
        RequestSnapshot("sequence moved backwards from " +
                        std::to_string(last_received) + " to " +
                        std::to_string(sequence));
        return "";
    }
    // A message read before the snapshot is taken was sent before its
    // sequence, so the snapshot already covers it.
    if (pending || sequence <= last_seq) {
        return "";
    }
    if (sequence > last_seq + 1) {
        const int64_t missed = sequence - last_seq - 1;
        const int64_t total = dropped_events_.fetch_add(missed) + missed;
        const int64_t gaps = gap_count_.fetch_add(1) + 1;
        LOG(WARNING) << "Event gap detected service=" << config_.cache_pool_key
                     << " missed=" << missed << " last=" << last_seq
                     << " current=" << sequence
                     << " cumulative_dropped=" << total << " gaps=" << gaps;
        RequestSnapshot("sequence gap");
        return "";
    }
    if (auto err = DispatchMessage(topic, sequence, payload, payload_size);
        !err.empty()) {
        // The handler may have applied only part of the batch.
        RequestSnapshot("failed to dispatch live sequence " +
                        std::to_string(sequence) + ": " + err);
        return "";
    }
    UpdateLastSequence(sequence);
    return "";
}

void ZMQClient::RequestSnapshotForTenant(const std::string& tenant_id) {
    if (!SnapshotEnabled(config_)) return;
    std::unique_lock lock(mu_);
    auto& tenants = config_.snapshot_tenants;
    if (std::find(tenants.begin(), tenants.end(), tenant_id) == tenants.end()) {
        tenants.push_back(tenant_id);
    } else if (snapshot_pending_ && snapshot_waiting_for_first_page_) {
        return;
    }
    RequestSnapshotLocked("an engine registered the context", {});
}

void ZMQClient::RequestSnapshot(const std::string& reason,
                                std::chrono::milliseconds delay) {
    if (!SnapshotEnabled(config_)) {
        return;
    }
    std::unique_lock lock(mu_);
    RequestSnapshotLocked(reason, delay);
}

void ZMQClient::RequestSnapshotLocked(const std::string& reason,
                                      std::chrono::milliseconds delay) {
    ++snapshot_request_generation_;
    if (snapshot_pending_) return;
    snapshot_pending_ = true;
    next_snapshot_attempt_ = std::chrono::steady_clock::now() + delay;
    LOG(INFO) << "Rebuilding source from the master snapshot service="
              << config_.cache_pool_key << " reason=" << reason;
}

ZMQClient::PublisherStatus ZMQClient::ReadPublisherStatus(
    const std::string& url, std::chrono::milliseconds timeout) {
    coro_http::coro_http_client client;
    client.set_conn_timeout(timeout);
    client.set_req_timeout(timeout);
    auto response = client.get(url);
    if (auto error = ResponseError(response, url); !error.empty()) {
        return {.error = std::move(error)};
    }
    Json::Value body;
    std::string parse_error;
    auto reader = std::unique_ptr<Json::CharReader>(
        Json::CharReaderBuilder().newCharReader());
    const auto data = response.resp_body;
    if (data.empty() ||
        !reader->parse(data.data(), data.data() + data.size(), &body,
                       &parse_error) ||
        !body.isObject() || !body["enabled"].isBool()) {
        return {.error = "invalid master publisher status"};
    }
    if (!body["enabled"].asBool()) return {};
    if (!body["publisher_id"].isString() ||
        body["publisher_id"].asString().empty() ||
        !body["last_sequence"].isInt64() ||
        body["last_sequence"].asInt64() < 0) {
        return {.error = "master status has no publisher identity or sequence"};
    }
    return {.id = body["publisher_id"].asString(),
            .sequence = body["last_sequence"].asInt64()};
}

void ZMQClient::CheckSnapshotStatus(bool idle) {
    const auto now = std::chrono::steady_clock::now();
    if (snapshot_publisher_id_.empty() || now < next_status_check_) return;
    {
        std::shared_lock lock(mu_);
        if (snapshot_pending_) return;
    }
    // Keep draining the SUB socket while the admin endpoint answers.
    next_status_check_ = now + config_.poll_timeout;
    if (!status_probe_.valid()) {
        status_probe_rebuild_ = snapshot_rebuilds_.load();
        status_probe_ = std::async(
            std::launch::async, &ZMQClient::ReadPublisherStatus,
            AdminUrl(config_, "/kv_events/status"), config_.replay_timeout);
        return;
    }
    if (status_probe_.wait_for(std::chrono::milliseconds::zero()) !=
        std::future_status::ready)
        return;
    const auto status = status_probe_.get();
    next_status_check_ = now + config_.snapshot_status_interval;
    if (status_probe_rebuild_ != snapshot_rebuilds_.load()) return;
    if (!status.error.empty()) {
        LOG(WARNING) << "Could not check publisher status service="
                     << config_.cache_pool_key << " error=" << status.error;
        return;
    }
    if (status.id != snapshot_publisher_id_) {
        snapshot_publisher_id_.clear();
        RequestSnapshot("master publisher changed");
        return;
    }
    if (!idle) return;
    const auto applied = GetLastSequence();
    if (status.sequence <= applied) {
        idle_watermark_.reset();
    } else if (idle_watermark_ && applied < *idle_watermark_) {
        // Nothing caught up to the previous watermark. A later live frame is
        // not required to discover a missing final event.
        RequestSnapshot("idle stream has not reached the master's sequence");
    } else {
        // A healthy publisher can assign a sequence just before the frame
        // becomes readable. Allow an interval to receive it.
        idle_watermark_ = status.sequence;
    }
}

void ZMQClient::MaybeRebuildFromSnapshot() {
    uint64_t generation;
    std::vector<std::string> tenants;
    {
        std::shared_lock lock(mu_);
        if (!snapshot_pending_ ||
            std::chrono::steady_clock::now() < next_snapshot_attempt_) {
            return;
        }
    }
    {
        std::unique_lock lock(mu_);
        generation = snapshot_request_generation_;
        tenants = config_.snapshot_tenants;
        snapshot_waiting_for_first_page_ = true;
    }
    // Live updates are skipped while rebuilding. Withdraw the old entries
    // before waiting for the layout or the master's first page.
    ResetSourceForSnapshot("rebuilding from the master snapshot");
    if (event_handler_ && !event_handler_->ReadyForSnapshot()) {
        std::unique_lock lock(mu_);
        next_snapshot_attempt_ =
            std::chrono::steady_clock::now() + config_.reconnect_delay;
        return;
    }
    if (auto err = RebuildFromSnapshot(tenants); !err.empty()) {
        LOG(WARNING) << "Snapshot rebuild failed service="
                     << config_.cache_pool_key << " error=" << err
                     << " retry_in_ms=" << config_.reconnect_delay.count();
        // A later page may have failed after earlier pages were applied.
        ResetSourceForSnapshot("snapshot unavailable: " + err);
        std::unique_lock lock(mu_);
        next_snapshot_attempt_ =
            std::chrono::steady_clock::now() + config_.reconnect_delay;
    } else {
        std::unique_lock lock(mu_);
        snapshot_pending_ = snapshot_request_generation_ != generation;
    }
}

void ZMQClient::ResetSourceForSnapshot(const std::string& reason) {
    if (snapshot_source_reset_ || event_handler_ == nullptr) {
        return;
    }
    snapshot_source_reset_ = true;
    event_handler_->OnSourceReset(config_.cache_pool_key,
                                  {.publisher_kind = config_.publisher_kind,
                                   .endpoint = config_.endpoint,
                                   .topic = "",
                                   .sequence = GetLastSequence()},
                                  reason);
}

std::string ZMQClient::RebuildFromSnapshot(
    const std::vector<std::string>& tenants) {
    const auto started = std::chrono::steady_clock::now();
    if (!event_handler_) return "event handler is nil";
    // Discard frames still queued on the previous publisher's SUB socket. A
    // new publisher can reuse any sequence, including the old high water.
    if (snapshot_publisher_id_.empty()) {
        auto status = ReadPublisherStatus(
            AdminUrl(config_, "/kv_events/status"), config_.replay_timeout);
        if (!status.error.empty()) return status.error;
        if (status.id.empty()) return "master publisher is disabled";
        MarkDisconnected();
        if (auto err = Connect(); !err.empty()) return err;
        snapshot_publisher_id_ = std::move(status.id);
        std::unique_lock lock(mu_);
        last_live_seq_ = -1;
    }

    std::optional<int64_t> anchor;
    int64_t previous_sequence = -1;
    size_t pages = 0;
    size_t events = 0;
    for (const auto& tenant : tenants) {
        const auto url_prefix =
            AdminUrl(config_, "/kv_events/snapshot?tenant_id=") +
            PercentEncode(tenant) + "&cursor=";
        std::optional<uint64_t> cursor = 0;
        while (cursor) {
            if (stop_requested_.load()) return "client is stopping";
            SnapshotPage page;
            if (auto error = ReadSnapshotPage(
                    config_, url_prefix + std::to_string(*cursor), &page);
                !error.empty())
                return error;
            if (page.publisher_id != snapshot_publisher_id_) {
                snapshot_publisher_id_.clear();
                return "master publisher changed during snapshot";
            }
            if (*page.sequence < previous_sequence) {
                return "the master's sequence moved backwards between pages";
            }
            if (page.next_cursor && *page.next_cursor <= *cursor) {
                return "snapshot cursor did not advance";
            }
            previous_sequence = *page.sequence;
            if (!anchor) {
                std::unique_lock lock(mu_);
                snapshot_waiting_for_first_page_ = false;
                anchor = page.sequence;
            }
            snapshot_source_reset_ = false;
            events += page.batch.events.size();
            if (auto error = event_handler_->HandleBatch(
                    std::move(page.batch),
                    {.publisher_kind = config_.publisher_kind,
                     .endpoint = config_.endpoint,
                     .topic = "",
                     .sequence = *anchor});
                !error.empty()) {
                return "failed to apply snapshot page: " + error;
            }
            ++pages;
            cursor = page.next_cursor;
        }
    }
    {
        std::unique_lock lock(mu_);
        last_seq_ = *anchor;
    }
    next_status_check_ =
        std::chrono::steady_clock::now() + config_.snapshot_status_interval;
    idle_watermark_.reset();
    snapshot_rebuilds_.fetch_add(1);
    LOG(INFO) << "Rebuilt source from the master snapshot service="
              << config_.cache_pool_key << " pages=" << pages
              << " events=" << events << " sequence=" << *anchor
              << " elapsed_ms="
              << std::chrono::duration_cast<std::chrono::milliseconds>(
                     std::chrono::steady_clock::now() - started)
                     .count();
    return "";
}

ZMQClient::ReplayResult ZMQClient::RequestReplay(
    int64_t from_seq, std::optional<int64_t> until_seq,
    std::chrono::steady_clock::time_point recovery_deadline) {
    detail::Socket* socket;
    {
        std::shared_lock lock(mu_);
        socket = replay_socket_.get();
    }
    if (socket == nullptr) {
        return {.error = "replay socket is nil",
                .failure = ReplayFailure::kRetryable};
    }

    auto fail = [this](std::string error, ReplayFailure failure) {
        if (auto reset_error = ResetReplaySocket(); !reset_error.empty()) {
            error += "; failed to reset replay socket: " + reset_error;
        }
        return ReplayResult{.error = std::move(error), .failure = failure};
    };

    unsigned char req[8];
    U64ToBigEndian(static_cast<uint64_t>(from_seq), req);

    try {
        // A DEALER must add the empty delimiter that a REQ socket would add
        // automatically. vLLM's ROUTER expects [identity, empty, from_seq].
        const std::string empty;
        const std::array<std::string_view, 2> request = {
            detail::Buffer(empty),
            detail::Buffer(req, sizeof(req)),
        };
        if (!detail::SendMultipart(*socket, request)) {
            return fail("failed to send replay request",
                        ReplayFailure::kRetryable);
        }

        size_t existing_messages;
        size_t existing_bytes;
        {
            std::shared_lock lock(mu_);
            existing_messages = buffered_messages_.size();
            existing_bytes = buffered_message_bytes_;
        }

        std::vector<BufferedMessage> messages;
        size_t replay_bytes = 0;
        int64_t next_expected = from_seq;
        while (true) {
            const auto now = std::chrono::steady_clock::now();
            if (now >= recovery_deadline) {
                return fail("replay recovery deadline exceeded",
                            ReplayFailure::kRetryable);
            }
            auto receive_timeout =
                std::min(config_.replay_timeout,
                         std::chrono::duration_cast<std::chrono::milliseconds>(
                             recovery_deadline - now));
            receive_timeout =
                std::max(receive_timeout, std::chrono::milliseconds(1));
            socket->set(ZMQ_RCVTIMEO, static_cast<int>(std::min<int64_t>(
                                          receive_timeout.count(),
                                          std::numeric_limits<int>::max())));

            std::vector<detail::Message> frames;
            const auto frame_count = detail::ReceiveMultipart(*socket, frames);
            if (!frame_count) {
                return fail("failed to receive replay response: timed out",
                            ReplayFailure::kRetryable);
            }
            // DEALER strips only the ROUTER identity. SGLang/older vLLM reply
            // [empty, sequence, payload]; newer vLLM adds topic after empty,
            // including an empty topic in its end marker.
            if ((frames.size() != 3 && frames.size() != 4) ||
                !frames[0].empty()) {
                return fail("invalid replay response frame count or delimiter",
                            ReplayFailure::kRetryable);
            }

            auto& seq_msg = frames[frames.size() - 2];
            auto& payload_msg = frames.back();
            if (seq_msg.size() != 8) {
                return fail("invalid replay sequence length",
                            ReplayFailure::kRetryable);
            }
            const uint64_t raw_seq = BigEndianToU64(
                static_cast<const unsigned char*>(seq_msg.data()));
            if (raw_seq == std::numeric_limits<uint64_t>::max()) {
                if (!payload_msg.empty()) {
                    return fail("invalid replay end marker",
                                ReplayFailure::kRetryable);
                }
                if (until_seq.has_value() && next_expected < *until_seq) {
                    return fail(
                        "replay buffer did not contain every missing sequence",
                        ReplayFailure::kUnrecoverable);
                }
                LOG(INFO) << "Replay completed service="
                          << config_.cache_pool_key << " from=" << from_seq
                          << " replayed=" << messages.size();
                return {.messages = std::move(messages)};
            }
            if (raw_seq >
                static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
                return fail("replay sequence exceeds int64 range",
                            ReplayFailure::kRetryable);
            }

            const int64_t replay_seq = static_cast<int64_t>(raw_seq);
            if (replay_seq < from_seq ||
                (until_seq.has_value() && replay_seq >= *until_seq)) {
                continue;
            }
            if (replay_seq < next_expected) {
                continue;
            }
            if (replay_seq > next_expected) {
                return fail("replay response skipped a sequence",
                            ReplayFailure::kUnrecoverable);
            }
            if (replay_seq == std::numeric_limits<int64_t>::max()) {
                return fail("replay sequence cannot be incremented",
                            ReplayFailure::kUnrecoverable);
            }
            next_expected = replay_seq + 1;

            const size_t payload_size = payload_msg.size();
            const size_t topic_size = frames.size() == 4 ? frames[1].size() : 0;
            const bool message_limit_exceeded =
                existing_messages >= config_.max_recovery_buffered_messages ||
                messages.size() >=
                    config_.max_recovery_buffered_messages - existing_messages;
            const bool byte_limit_exceeded =
                existing_bytes > config_.max_recovery_buffered_bytes ||
                replay_bytes >
                    config_.max_recovery_buffered_bytes - existing_bytes ||
                payload_size > config_.max_recovery_buffered_bytes -
                                   existing_bytes - replay_bytes ||
                topic_size > config_.max_recovery_buffered_bytes -
                                 existing_bytes - replay_bytes - payload_size;
            if (message_limit_exceeded || byte_limit_exceeded) {
                return fail("replay response exceeds recovery buffer limits",
                            ReplayFailure::kUnrecoverable);
            }
            replay_bytes += payload_size + topic_size;
            messages.push_back(
                {.topic =
                     frames.size() == 4 ? frames[1].to_string() : std::string{},
                 .sequence = replay_seq,
                 .payload =
                     std::string(static_cast<const char*>(payload_msg.data()),
                                 payload_size)});
        }
    } catch (const detail::Error& e) {
        return fail(std::string("replay request failed: ") + e.what(),
                    ReplayFailure::kRetryable);
    }
}

std::string ZMQClient::ResetReplaySocket() {
    std::unique_lock lock(mu_);
    if (replay_socket_) {
        replay_socket_.reset();
    }
    if (!connected_ || !ReplayEnabled(config_)) {
        return "";
    }

    try {
        auto socket =
            std::make_unique<detail::Socket>(zmq_context_, ZMQ_DEALER);
        socket->set(ZMQ_IPV6, 1);
        socket->connect(config_.replay_endpoint);
        replay_socket_ = std::move(socket);
    } catch (const detail::Error& e) {
        return e.what();
    }
    return "";
}

void ZMQClient::CleanupSocketsLocked() {
    if (sub_socket_) {
        sub_socket_->close();
        sub_socket_.reset();
    }
    if (replay_socket_) {
        replay_socket_->close();
        replay_socket_.reset();
    }
    connected_ = false;
}

void ZMQClient::MarkDisconnected() {
    std::unique_lock lock(mu_);
    connected_ = false;
}

bool ZMQClient::IsConnected() const {
    std::shared_lock lock(mu_);
    return connected_;
}

int64_t ZMQClient::GetLastSequence() const {
    std::shared_lock lock(mu_);
    return last_seq_;
}

bool ZMQClient::IsStale() const {
    std::shared_lock lock(mu_);
    return stale_;
}

std::string ZMQClient::GetStaleReason() const {
    std::shared_lock lock(mu_);
    return stale_reason_;
}

}  // namespace mooncake::conductor::zmq
