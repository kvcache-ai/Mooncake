// Tests for ZMQClient source routing, metadata propagation, lifecycle,
// sequence tracking, gap handling, and replay-after-reconnect.

#include <gtest/gtest.h>
#include <msgpack.hpp>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <functional>
#include <future>
#include <mutex>
#include <optional>
#include <sstream>
#include <string>
#include <thread>
#include <unordered_set>
#include <utility>
#include <variant>
#include <vector>

#include <ylt/coro_http/coro_http_server.hpp>

#include "conductor/kvevent/event_manager.h"
#include "conductor/prefixindex/hash_strategy.h"
#include "conductor/zmq/transport.h"
#include "conductor/zmq/zmq_client.h"

namespace transport = mooncake::conductor::zmq::detail;

namespace mooncake::conductor::zmq {

class ZMQClientTestPeer {
   public:
    static void SetEndpoint(ZMQClient& client, std::string endpoint) {
        std::unique_lock lock(client.mu_);
        client.config_.endpoint = std::move(endpoint);
    }

    static void SetLastSequence(ZMQClient& client, int64_t sequence) {
        std::unique_lock lock(client.mu_);
        client.last_seq_ = sequence;
    }

    static void HandleReconnect(ZMQClient& client) { client.HandleReconnect(); }

    static void MaybeRebuildFromSnapshot(ZMQClient& client) {
        client.MaybeRebuildFromSnapshot();
    }

    static void MarkDisconnected(ZMQClient& client) {
        client.MarkDisconnected();
    }

    static bool IsConnected(ZMQClient& client) { return client.IsConnected(); }

    static bool HasReplaySocket(ZMQClient& client) {
        std::shared_lock lock(client.mu_);
        return client.replay_socket_ != nullptr;
    }
};

}  // namespace mooncake::conductor::zmq

namespace {

using mooncake::conductor::common::PublisherKind;
using mooncake::conductor::zmq::DecodedBatch;
using mooncake::conductor::zmq::EventHandler;
using mooncake::conductor::zmq::MessageMetadata;
using mooncake::conductor::zmq::MooncakeEventBatch;
using mooncake::conductor::zmq::MooncakeStoredEvent;
using mooncake::conductor::zmq::ValidateConfig;
using mooncake::conductor::zmq::VllmEventBatch;
using mooncake::conductor::zmq::VllmRemovedEvent;
using mooncake::conductor::zmq::VllmStoredEvent;
using mooncake::conductor::zmq::ZMQClient;
using mooncake::conductor::zmq::ZMQClientConfig;
using mooncake::conductor::zmq::ZMQClientTestPeer;

struct HandledBatch {
    DecodedBatch batch;
    MessageMetadata metadata;
};

class MockEventHandler : public EventHandler {
   public:
    std::string HandleBatch(const DecodedBatch& batch,
                            const MessageMetadata& metadata) override {
        std::lock_guard<std::mutex> lock(mu_);
        if (!handle_error_.empty()) return handle_error_;
        batches_.push_back({batch, metadata});
        if (const auto* vllm = std::get_if<VllmEventBatch>(&batch)) {
            for (const auto& decoded : vllm->events) {
                if (!decoded.event.has_value()) continue;
                if (const auto* stored =
                        std::get_if<VllmStoredEvent>(&*decoded.event)) {
                    for (const auto& hash : stored->block_hashes) {
                        if (const auto* value = std::get_if<uint64_t>(&hash)) {
                            present_hashes_.insert(*value);
                        }
                    }
                } else if (const auto* removed =
                               std::get_if<VllmRemovedEvent>(&*decoded.event)) {
                    for (const auto& hash : removed->block_hashes) {
                        if (const auto* value = std::get_if<uint64_t>(&hash)) {
                            present_hashes_.erase(*value);
                        }
                    }
                }
            }
        }
        return "";
    }

    void SetHandleError(std::string error) {
        std::lock_guard<std::mutex> lock(mu_);
        handle_error_ = std::move(error);
    }

    void OnSourceStale(const std::string& cache_pool_key,
                       const MessageMetadata& metadata,
                       const std::string& reason) override {
        std::lock_guard<std::mutex> lock(mu_);
        ++stale_notifications_;
        stale_cache_pool_key_ = cache_pool_key;
        stale_metadata_ = metadata;
        stale_reason_ = reason;
    }

    void OnSourceReset(const std::string&, const MessageMetadata&,
                       const std::string&) override {
        std::lock_guard<std::mutex> lock(mu_);
        ++reset_notifications_;
    }

    size_t ResetNotificationCount() {
        std::lock_guard<std::mutex> lock(mu_);
        return reset_notifications_;
    }

    std::optional<HandledBatch> FindBatch(int64_t sequence,
                                          const std::string& endpoint) {
        std::lock_guard<std::mutex> lock(mu_);
        for (const auto& handled : batches_) {
            if (handled.metadata.sequence == sequence &&
                handled.metadata.endpoint == endpoint) {
                return handled;
            }
        }
        return std::nullopt;
    }

    bool WaitForBatch(int64_t sequence, const std::string& endpoint,
                      std::chrono::milliseconds timeout) {
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        while (std::chrono::steady_clock::now() < deadline) {
            if (FindBatch(sequence, endpoint).has_value()) return true;
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        return FindBatch(sequence, endpoint).has_value();
    }

    size_t CountBatches(int64_t sequence, const std::string& endpoint) {
        std::lock_guard<std::mutex> lock(mu_);
        return static_cast<size_t>(std::count_if(
            batches_.begin(), batches_.end(), [&](const HandledBatch& handled) {
                return handled.metadata.sequence == sequence &&
                       handled.metadata.endpoint == endpoint;
            }));
    }

    std::vector<int64_t> Sequences(const std::string& endpoint,
                                   int64_t minimum = 0) {
        std::lock_guard<std::mutex> lock(mu_);
        std::vector<int64_t> sequences;
        for (const auto& handled : batches_) {
            if (handled.metadata.endpoint == endpoint &&
                handled.metadata.sequence >= minimum) {
                sequences.push_back(handled.metadata.sequence);
            }
        }
        return sequences;
    }

    bool ContainsHash(uint64_t hash) {
        std::lock_guard<std::mutex> lock(mu_);
        return present_hashes_.contains(hash);
    }

    size_t StaleNotificationCount() {
        std::lock_guard<std::mutex> lock(mu_);
        return stale_notifications_;
    }

    bool WasSourceMarkedStale(const std::string& cache_pool_key,
                              const std::string& endpoint,
                              int64_t last_sequence) {
        std::lock_guard<std::mutex> lock(mu_);
        return stale_cache_pool_key_ == cache_pool_key &&
               stale_metadata_.endpoint == endpoint &&
               stale_metadata_.sequence == last_sequence &&
               !stale_reason_.empty();
    }

   private:
    std::mutex mu_;
    std::vector<HandledBatch> batches_;
    std::unordered_set<uint64_t> present_hashes_;
    std::string handle_error_;
    size_t stale_notifications_ = 0;
    size_t reset_notifications_ = 0;
    std::string stale_cache_pool_key_;
    MessageMetadata stale_metadata_;
    std::string stale_reason_;
};

std::string PackVllmStoredBatch(uint64_t hash, int64_t dp_rank = 3) {
    std::stringstream buf;
    msgpack::packer<std::stringstream> pk(buf);
    pk.pack_array(3);
    pk.pack_double(1.25);
    pk.pack_array(1);
    pk.pack_map(9);
    pk.pack(std::string("type"));
    pk.pack(std::string("BlockStored"));
    pk.pack(std::string("block_hashes"));
    pk.pack_array(1);
    pk.pack_uint64(hash);
    pk.pack(std::string("parent_block_hash"));
    pk.pack_nil();
    pk.pack(std::string("token_ids"));
    pk.pack_array(2);
    pk.pack_int32(1);
    pk.pack_int32(2);
    pk.pack(std::string("block_size"));
    pk.pack_int64(2);
    pk.pack(std::string("lora_id"));
    pk.pack_nil();
    pk.pack(std::string("medium"));
    pk.pack(std::string("GPU"));
    pk.pack(std::string("lora_name"));
    pk.pack_nil();
    pk.pack(std::string("group_idx"));
    pk.pack_int64(0);
    pk.pack_int64(dp_rank);
    return buf.str();
}

std::string PackVllmRemovedBatch(uint64_t hash, int64_t dp_rank = 3) {
    std::stringstream buf;
    msgpack::packer<std::stringstream> pk(buf);
    pk.pack_array(3);
    pk.pack_double(1.25);
    pk.pack_array(1);
    pk.pack_map(4);
    pk.pack(std::string("type"));
    pk.pack(std::string("BlockRemoved"));
    pk.pack(std::string("block_hashes"));
    pk.pack_array(1);
    pk.pack_uint64(hash);
    pk.pack(std::string("medium"));
    pk.pack(std::string("GPU"));
    pk.pack(std::string("group_idx"));
    pk.pack_int64(0);
    pk.pack_int64(dp_rank);
    return buf.str();
}

// SGLang wraps tagged map events in a positional [ts, events, attn_dp_rank]
// envelope; hashes are signed on the wire.
std::string PackSglangStoredBatch(int64_t hash, int64_t dp_rank = 3) {
    std::stringstream buf;
    msgpack::packer<std::stringstream> pk(buf);
    pk.pack_array(3);
    pk.pack_double(1.25);
    pk.pack_array(1);
    pk.pack_map(7);
    pk.pack(std::string("type"));
    pk.pack(std::string("BlockStored"));
    pk.pack(std::string("block_hashes"));
    pk.pack_array(1);
    pk.pack_int64(hash);
    pk.pack(std::string("parent_block_hash"));
    pk.pack_nil();
    pk.pack(std::string("token_ids"));
    pk.pack_array(2);
    pk.pack_int32(1);
    pk.pack_int32(2);
    pk.pack(std::string("block_size"));
    pk.pack_int64(2);
    pk.pack(std::string("lora_id"));
    pk.pack_nil();
    pk.pack(std::string("medium"));
    pk.pack(std::string("GPU"));
    pk.pack_int64(dp_rank);
    return buf.str();
}

std::string PackMooncakeStoredBatch(uint64_t event_id, uint64_t hash,
                                    int64_t batch_dp_rank = 7) {
    constexpr int64_t kTimestampMilliseconds = 1700000000123;
    std::stringstream buf;
    msgpack::packer<std::stringstream> pk(buf);
    pk.pack_array(3);
    pk.pack_int64(kTimestampMilliseconds);
    pk.pack_array(1);
    pk.pack_map(24);
    pk.pack(std::string("event_id"));
    pk.pack_uint64(event_id);
    pk.pack(std::string("timestamp"));
    pk.pack_int64(kTimestampMilliseconds);
    pk.pack(std::string("event_type"));
    pk.pack(std::string("stored"));
    pk.pack(std::string("type"));
    pk.pack(std::string("BlockStored"));
    pk.pack(std::string("model_name"));
    pk.pack(std::string("test-model"));
    pk.pack(std::string("block_size"));
    pk.pack_int64(2);
    pk.pack(std::string("additional_salt"));
    pk.pack_nil();
    pk.pack(std::string("lora_name"));
    pk.pack_nil();
    pk.pack(std::string("tenant_id"));
    pk.pack(std::string("tenant-a"));
    pk.pack(std::string("backend_id"));
    pk.pack(std::string("backend-a"));
    pk.pack(std::string("medium"));
    pk.pack(std::string("cpu"));
    pk.pack(std::string("dp_rank"));
    pk.pack_int64(7);
    pk.pack(std::string("group_id"));
    pk.pack_nil();
    pk.pack(std::string("object_key"));
    pk.pack(std::string("object-42"));
    pk.pack(std::string("connector_block_hash"));
    pk.pack(std::string("0001020304050607000000000000002a"));
    pk.pack(std::string("cache_prefix"));
    pk.pack(std::string("prefix"));
    pk.pack(std::string("tp_rank"));
    pk.pack_int64(1);
    pk.pack(std::string("head_or_tp_rank"));
    pk.pack_nil();
    pk.pack(std::string("pp_rank"));
    pk.pack_int64(0);
    pk.pack(std::string("seq_hashes"));
    pk.pack_array(1);
    pk.pack_uint64(hash);
    pk.pack(std::string("base_block_idx"));
    pk.pack_int64(0);
    pk.pack(std::string("parent_hash"));
    pk.pack_nil();
    pk.pack(std::string("parent_block_hash"));
    pk.pack_nil();
    pk.pack(std::string("token_ids"));
    pk.pack_nil();
    pk.pack_int64(batch_dp_rank);
    return buf.str();
}

class MockPublisher {
   public:
    explicit MockPublisher(bool replay_with_topic = false,
                           std::string replay_topic = "",
                           bool bad_delimiter = false,
                           bool bad_sequence = false,
                           PublisherKind publisher_kind = PublisherKind::kVllm)
        : ctx_(1),
          pub_(ctx_, ZMQ_PUB),
          router_(ctx_, ZMQ_ROUTER),
          replay_with_topic_(replay_with_topic),
          replay_topic_(std::move(replay_topic)),
          bad_delimiter_(bad_delimiter),
          bad_sequence_(bad_sequence),
          publisher_kind_(publisher_kind) {
        pub_.set(ZMQ_IPV6, 1);
        pub_.bind("tcp://127.0.0.1:*");
        router_.set(ZMQ_IPV6, 1);
        router_.bind("tcp://127.0.0.1:*");
        replay_thread_ = std::thread([this] { HandleReplay(); });
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }

    ~MockPublisher() { Close(); }

    void Close() {
        if (!closed_.exchange(true)) {
            if (replay_thread_.joinable()) replay_thread_.join();
            pub_.close();
            router_.close();
        }
    }

    std::string PubEndpoint() { return pub_.Endpoint(); }

    std::string RouterEndpoint() { return router_.Endpoint(); }

    void Publish(const std::string& topic, const std::string& payload,
                 uint64_t sequence) {
        unsigned char sequence_bytes[8];
        for (int index = 7; index >= 0; --index) {
            sequence_bytes[index] = static_cast<unsigned char>(sequence & 0xFF);
            sequence >>= 8;
        }
        std::array<std::string_view, 3> frames = {
            transport::Buffer(topic),
            transport::Buffer(sequence_bytes, sizeof(sequence_bytes)),
            transport::Buffer(payload),
        };
        transport::SendMultipart(pub_, frames);
    }

    void PublishFrames(const std::vector<std::string>& frames) {
        std::vector<std::string_view> buffers;
        buffers.reserve(frames.size());
        for (const auto& frame : frames) {
            buffers.push_back(transport::Buffer(frame));
        }
        transport::SendMultipart(pub_, buffers);
    }

    size_t ReplayRequestCount() const { return replay_requests_.load(); }

    size_t ReplayEventCount() const { return replay_events_.load(); }

    void SetReplayEndDelay(std::chrono::milliseconds delay) {
        replay_end_delay_ms_.store(delay.count());
    }

    void SetReplayMaxSequence(uint64_t sequence) {
        replay_max_sequence_.store(sequence);
    }

    uint64_t LastReplayFromSequence() const {
        return last_replay_from_sequence_.load();
    }

    bool WaitForReplayRequests(size_t count,
                               std::chrono::milliseconds timeout) const {
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        while (ReplayRequestCount() < count &&
               std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
        return ReplayRequestCount() >= count;
    }

   private:
    void HandleReplay() {
        router_.set(ZMQ_RCVTIMEO, 100);
        while (!closed_.load()) {
            std::vector<transport::Message> frames;
            const auto count = transport::ReceiveMultipart(router_, frames);
            if (!count) continue;
            // REQ adds the empty delimiter automatically; Conductor's DEALER
            // adds it explicitly. ROUTER therefore sees the vLLM shape below.
            if (frames.size() != 3 || !frames[1].empty() ||
                frames[2].size() != 8) {
                continue;
            }

            const auto* bytes =
                static_cast<const unsigned char*>(frames[2].data());
            uint64_t from_sequence = 0;
            for (int index = 0; index < 8; ++index) {
                from_sequence = (from_sequence << 8) | bytes[index];
            }
            last_replay_from_sequence_.store(from_sequence);
            replay_requests_.fetch_add(1);

            const std::string empty;
            const uint64_t max_sequence = replay_max_sequence_.load();
            for (uint64_t sequence = from_sequence; sequence <= max_sequence;
                 ++sequence) {
                std::array<unsigned char, 8> sequence_bytes{};
                uint64_t value = sequence;
                for (int index = 7; index >= 0; --index) {
                    sequence_bytes[index] =
                        static_cast<unsigned char>(value & 0xFF);
                    value >>= 8;
                }
                const auto payload = publisher_kind_ == PublisherKind::kSglang
                                         ? PackSglangStoredBatch(sequence)
                                         : PackVllmStoredBatch(sequence);
                // SGLang/older vLLM omit topic; newer vLLM includes it.
                const std::string delimiter = bad_delimiter_ ? "bad" : "";
                std::vector<std::string_view> reply = {
                    transport::Buffer(frames[0].data(), frames[0].size()),
                    transport::Buffer(delimiter),
                };
                if (replay_with_topic_)
                    reply.push_back(transport::Buffer(replay_topic_));
                reply.push_back(transport::Buffer(sequence_bytes.data(),
                                                  bad_sequence_ ? 7 : 8));
                reply.push_back(transport::Buffer(payload));
                transport::SendMultipart(router_, reply);
                replay_events_.fetch_add(1);
            }

            const auto delay = replay_end_delay_ms_.load();
            if (delay > 0) {
                std::this_thread::sleep_for(std::chrono::milliseconds(delay));
            }
            std::array<unsigned char, 8> end_sequence{};
            end_sequence.fill(0xFF);
            std::vector<std::string_view> end = {
                transport::Buffer(frames[0].data(), frames[0].size()),
                transport::Buffer(empty),
            };
            if (replay_with_topic_) end.push_back(transport::Buffer(empty));
            end.push_back(
                transport::Buffer(end_sequence.data(), end_sequence.size()));
            end.push_back(transport::Buffer(empty));
            transport::SendMultipart(router_, end);
        }
    }

    transport::Context ctx_;
    transport::Socket pub_;
    transport::Socket router_;
    const bool replay_with_topic_;
    const std::string replay_topic_;
    const bool bad_delimiter_;
    const bool bad_sequence_;
    const PublisherKind publisher_kind_;
    std::atomic<bool> closed_{false};
    std::atomic<size_t> replay_requests_{0};
    std::atomic<size_t> replay_events_{0};
    std::atomic<int64_t> replay_end_delay_ms_{0};
    std::atomic<uint64_t> replay_max_sequence_{15};
    std::atomic<uint64_t> last_replay_from_sequence_{0};
    std::thread replay_thread_;
};

// Serves /kv_events/snapshot the way the master's admin port does.
class FakeMasterAdmin {
   public:
    FakeMasterAdmin() : server_(1, 0) {
        server_.set_http_handler<coro_http::GET>(
            "/kv_events/snapshot", [this](coro_http::coro_http_request& req,
                                          coro_http::coro_http_response& resp) {
                const size_t page =
                    std::stoul(std::string(req.get_query_value("cursor")));
                std::function<void(size_t)> hook;
                {
                    std::lock_guard<std::mutex> lock(mu_);
                    hook = on_page_;
                }
                if (hook) hook(page);
                std::lock_guard<std::mutex> lock(mu_);
                ++requests_;
                tenant_ = req.get_decode_query_value("tenant_id");
                if (failing_ || page >= pages_.size()) {
                    resp.set_status_and_content(
                        coro_http::status_type::service_unavailable, "down");
                    return;
                }
                resp.add_header("Kv-Events-Publisher-Id", publisher_id_);
                resp.add_header("Kv-Events-Sequence",
                                std::to_string(pages_[page].first));
                if (page + 1 < pages_.size()) {
                    resp.add_header("Kv-Events-Next-Cursor",
                                    std::to_string(page + 1));
                }
                resp.set_status_and_content(coro_http::status_type::ok,
                                            std::string(pages_[page].second));
            });
        server_.set_http_handler<coro_http::GET>(
            "/kv_events/status", [this](coro_http::coro_http_request&,
                                        coro_http::coro_http_response& resp) {
                std::function<void()> hook;
                {
                    std::lock_guard<std::mutex> lock(mu_);
                    hook = on_status_;
                }
                if (hook) hook();
                std::lock_guard<std::mutex> lock(mu_);
                ++status_requests_;
                if (failing_ || pages_.empty()) {
                    resp.set_status_and_content(
                        coro_http::status_type::service_unavailable, "down");
                    return;
                }
                resp.set_status_and_content(
                    coro_http::status_type::ok,
                    R"({"enabled":true,"publisher_id":")" + publisher_id_ +
                        R"(","last_sequence":)" +
                        std::to_string(pages_.back().first) + "}");
            });
        server_.async_start();
    }

    ~FakeMasterAdmin() { server_.stop(); }

    std::string Endpoint() {
        return "http://127.0.0.1:" + std::to_string(server_.port());
    }

    void SetSnapshot(int64_t sequence, std::string batch) {
        SetPages({{sequence, std::move(batch)}});
    }

    // Each page is served with its own sequence; cursor N names page N.
    void SetPages(std::vector<std::pair<int64_t, std::string>> pages) {
        std::lock_guard<std::mutex> lock(mu_);
        pages_ = std::move(pages);
    }

    void OnPage(std::function<void(size_t)> hook) {
        std::lock_guard<std::mutex> lock(mu_);
        on_page_ = std::move(hook);
    }

    void OnStatus(std::function<void()> hook) {
        std::lock_guard<std::mutex> lock(mu_);
        on_status_ = std::move(hook);
    }

    void Restart(std::string publisher_id, int64_t sequence,
                 std::string batch) {
        std::lock_guard<std::mutex> lock(mu_);
        publisher_id_ = std::move(publisher_id);
        pages_ = {{sequence, std::move(batch)}};
    }

    void SetPublisherId(std::string id) {
        std::lock_guard<std::mutex> lock(mu_);
        publisher_id_ = std::move(id);
    }

    void SetFailing(bool failing) {
        std::lock_guard<std::mutex> lock(mu_);
        failing_ = failing;
    }

    size_t Requests() {
        std::lock_guard<std::mutex> lock(mu_);
        return requests_;
    }

    size_t StatusRequests() {
        std::lock_guard<std::mutex> lock(mu_);
        return status_requests_;
    }

    std::string Tenant() {
        std::lock_guard<std::mutex> lock(mu_);
        return tenant_;
    }

   private:
    coro_http::coro_http_server server_;
    std::mutex mu_;
    std::vector<std::pair<int64_t, std::string>> pages_;
    std::string publisher_id_ = "first";
    std::function<void(size_t)> on_page_;
    std::function<void()> on_status_;
    bool failing_ = false;
    size_t requests_ = 0;
    size_t status_requests_ = 0;
    std::string tenant_;
};

template <typename Predicate>
bool WaitUntil(Predicate predicate, std::chrono::milliseconds timeout) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (!predicate() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    return predicate();
}

ZMQClientConfig TestConfig(MockPublisher& publisher) {
    ZMQClientConfig config;
    config.cache_pool_key = "test-pod";
    config.endpoint = publisher.PubEndpoint();
    config.replay_endpoint = publisher.RouterEndpoint();
    config.publisher_kind = PublisherKind::kVllm;
    config.poll_timeout = std::chrono::milliseconds(100);
    config.replay_timeout = std::chrono::milliseconds(1000);
    config.reconnect_delay = std::chrono::milliseconds(100);
    return config;
}

template <typename Publish>
bool PublishUntilHandled(MockEventHandler& handler, int64_t sequence,
                         const std::string& endpoint, Publish publish) {
    for (int attempt = 0; attempt < 20; ++attempt) {
        publish();
        if (handler.WaitForBatch(sequence, endpoint,
                                 std::chrono::milliseconds(200))) {
            return true;
        }
    }
    return false;
}

bool WaitForStale(ZMQClient& client, std::chrono::milliseconds timeout) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (!client.IsStale() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    return client.IsStale();
}

const VllmStoredEvent* GetVllmStored(const HandledBatch& handled) {
    const auto* batch = std::get_if<VllmEventBatch>(&handled.batch);
    if (batch == nullptr || batch->events.size() != 1 ||
        !batch->events[0].event.has_value()) {
        return nullptr;
    }
    return std::get_if<VllmStoredEvent>(&*batch->events[0].event);
}

const MooncakeStoredEvent* GetMooncakeStored(const HandledBatch& handled) {
    const auto* batch = std::get_if<MooncakeEventBatch>(&handled.batch);
    if (batch == nullptr || batch->events.size() != 1 ||
        !batch->events[0].event.has_value()) {
        return nullptr;
    }
    return std::get_if<MooncakeStoredEvent>(&*batch->events[0].event);
}

TEST(ValidateConfig, RequiresOnlyLiveEndpoint) {
    ZMQClientConfig config;
    EXPECT_FALSE(ValidateConfig(config).empty());
    config.endpoint = "tcp://127.0.0.1:5557";
    config.replay_endpoint.clear();
    EXPECT_TRUE(ValidateConfig(config).empty());
}

TEST(ZMQClient, ConnectSuccessWithReplaySocket) {
    MockPublisher publisher;
    auto handler = std::make_shared<MockEventHandler>();
    ZMQClient client(TestConfig(publisher), handler);
    EXPECT_EQ(client.Connect(), "");
    EXPECT_TRUE(ZMQClientTestPeer::HasReplaySocket(client));
    client.Stop();
}

TEST(ZMQClient, MooncakeIgnoresVllmReplayEndpoint) {
    MockPublisher publisher;
    auto handler = std::make_shared<MockEventHandler>();
    auto config = TestConfig(publisher);
    config.publisher_kind = PublisherKind::kMooncake;
    ZMQClient client(config, handler);
    ASSERT_EQ(client.Connect(), "");
    EXPECT_FALSE(ZMQClientTestPeer::HasReplaySocket(client));
    client.Stop();
}

TEST(ZMQClient, SglangEnablesReplaySocket) {
    MockPublisher publisher;
    auto handler = std::make_shared<MockEventHandler>();
    auto config = TestConfig(publisher);
    config.publisher_kind = PublisherKind::kSglang;
    ZMQClient client(config, handler);
    ASSERT_EQ(client.Connect(), "");
    EXPECT_TRUE(ZMQClientTestPeer::HasReplaySocket(client));
    client.Stop();
}

TEST(ZMQClient, SglangRejectsMooncakeEnvelopeAndContinuesNativeStream) {
    MockPublisher publisher;
    auto handler = std::make_shared<MockEventHandler>();
    auto config = TestConfig(publisher);
    config.publisher_kind = PublisherKind::kSglang;
    const std::string endpoint = config.endpoint;
    ZMQClient client(config, handler);
    ASSERT_EQ(client.Start(), "");

    ASSERT_TRUE(PublishUntilHandled(*handler, 10, endpoint, [&] {
        publisher.Publish("", PackSglangStoredBatch(-42), 10);
    }));
    const auto native = handler->FindBatch(10, endpoint);
    ASSERT_TRUE(native.has_value());
    EXPECT_TRUE(
        std::holds_alternative<mooncake::conductor::zmq::SglangEventBatch>(
            native->batch));
    EXPECT_EQ(native->metadata.publisher_kind, PublisherKind::kSglang);

    ASSERT_TRUE(PublishUntilHandled(*handler, 12, endpoint, [&] {
        publisher.Publish("", PackMooncakeStoredBatch(9001, 42), 11);
        publisher.Publish("", PackSglangStoredBatch(-43), 12);
    }));
    EXPECT_FALSE(handler->FindBatch(11, endpoint).has_value());
    EXPECT_TRUE(
        std::holds_alternative<mooncake::conductor::zmq::SglangEventBatch>(
            handler->FindBatch(12, endpoint)->batch));
    client.Stop();
}

TEST(ZMQClient, ConnectAlreadyConnectedIsNoop) {
    MockPublisher publisher;
    auto handler = std::make_shared<MockEventHandler>();
    ZMQClient client(TestConfig(publisher), handler);
    EXPECT_EQ(client.Connect(), "");
    EXPECT_EQ(client.Connect(), "");
    EXPECT_TRUE(ZMQClientTestPeer::HasReplaySocket(client));
    client.Stop();
}

TEST(ZMQClient, StartStopGracefulWithReplayConfigured) {
    MockPublisher publisher;
    auto handler = std::make_shared<MockEventHandler>();
    ZMQClient client(TestConfig(publisher), handler);
    EXPECT_EQ(client.Start(), "");
    std::this_thread::sleep_for(std::chrono::milliseconds(50));

    const auto start = std::chrono::steady_clock::now();
    client.Stop();
    EXPECT_LT(std::chrono::steady_clock::now() - start,
              std::chrono::seconds(2));
}

TEST(ZMQClient, StopIsIdempotentWithReplayConfigured) {
    MockPublisher publisher;
    auto handler = std::make_shared<MockEventHandler>();
    ZMQClient client(TestConfig(publisher), handler);
    ASSERT_EQ(client.Start(), "");
    client.Stop();
    client.Stop();
}

TEST(ZMQClient, TruncatedMultipartDoesNotBlockStop) {
    MockPublisher publisher;
    auto handler = std::make_shared<MockEventHandler>();
    ZMQClient client(TestConfig(publisher), handler);
    ASSERT_EQ(client.Start(), "");

    ASSERT_TRUE(PublishUntilHandled(*handler, 76, publisher.PubEndpoint(), [&] {
        publisher.Publish("", PackVllmStoredBatch(76), 76);
    }));

    publisher.PublishFrames({"truncated"});
    std::this_thread::sleep_for(std::chrono::milliseconds(250));

    auto stopped = std::async(std::launch::async, [&] { client.Stop(); });
    const auto status = stopped.wait_for(std::chrono::milliseconds(500));
    if (status != std::future_status::ready) {
        // Release an old three-recv implementation so a regression reports a
        // failure instead of hanging the entire test process.
        publisher.PublishFrames({"12345678", "rescue"});
    }
    EXPECT_EQ(status, std::future_status::ready);
    stopped.get();
}

TEST(ZMQClient, ExtraMultipartFramesAreDrainedBeforeNextMessage) {
    MockPublisher publisher;
    auto handler = std::make_shared<MockEventHandler>();
    ZMQClient client(TestConfig(publisher), handler);
    ASSERT_EQ(client.Start(), "");

    for (int attempt = 0; attempt < 10; ++attempt) {
        publisher.PublishFrames({"topic", "12345678", "payload", "extra"});
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    ASSERT_TRUE(PublishUntilHandled(*handler, 77, publisher.PubEndpoint(), [&] {
        publisher.Publish("", PackVllmStoredBatch(77), 77);
    }));

    EXPECT_TRUE(handler->FindBatch(77, publisher.PubEndpoint()).has_value());
    client.Stop();
}

TEST(ZMQClient, VllmKindRoutesEmptyAndMisleadingTopics) {
    MockPublisher publisher;
    auto handler = std::make_shared<MockEventHandler>();
    const auto config = TestConfig(publisher);
    const std::string endpoint = config.endpoint;
    ZMQClient client(config, handler);
    ASSERT_EQ(client.Start(), "");

    const auto empty_topic_payload = PackVllmStoredBatch(42);
    ASSERT_TRUE(PublishUntilHandled(*handler, 41, endpoint, [&] {
        publisher.Publish("", empty_topic_payload, 41);
    }));
    const auto misleading_topic_payload = PackVllmStoredBatch(43);
    ASSERT_TRUE(PublishUntilHandled(*handler, 42, endpoint, [&] {
        publisher.Publish("mooncake", misleading_topic_payload, 42);
    }));

    const auto empty_topic = handler->FindBatch(41, endpoint);
    ASSERT_TRUE(empty_topic.has_value());
    EXPECT_EQ(empty_topic->metadata.publisher_kind, PublisherKind::kVllm);
    EXPECT_EQ(empty_topic->metadata.endpoint, endpoint);
    EXPECT_EQ(empty_topic->metadata.topic, "");
    EXPECT_EQ(empty_topic->metadata.sequence, 41);
    const auto* empty_batch = std::get_if<VllmEventBatch>(&empty_topic->batch);
    ASSERT_NE(empty_batch, nullptr);
    EXPECT_DOUBLE_EQ(empty_batch->timestamp_seconds, 1.25);
    EXPECT_EQ(empty_batch->data_parallel_rank, std::optional<int64_t>(3));
    const auto* empty_stored = GetVllmStored(*empty_topic);
    ASSERT_NE(empty_stored, nullptr);
    ASSERT_EQ(empty_stored->block_hashes.size(), 1u);
    EXPECT_EQ(std::get<uint64_t>(empty_stored->block_hashes[0]), 42u);

    const auto misleading_topic = handler->FindBatch(42, endpoint);
    ASSERT_TRUE(misleading_topic.has_value());
    EXPECT_EQ(misleading_topic->metadata.publisher_kind, PublisherKind::kVllm);
    EXPECT_EQ(misleading_topic->metadata.endpoint, endpoint);
    EXPECT_EQ(misleading_topic->metadata.topic, "mooncake");
    EXPECT_EQ(misleading_topic->metadata.sequence, 42);
    const auto* misleading_stored = GetVllmStored(*misleading_topic);
    ASSERT_NE(misleading_stored, nullptr);
    ASSERT_EQ(misleading_stored->block_hashes.size(), 1u);
    EXPECT_EQ(std::get<uint64_t>(misleading_stored->block_hashes[0]), 43u);
    client.Stop();
}

TEST(ZMQClient, EqualTopicsOnDistinctEndpointsPreserveProvenance) {
    MockPublisher publisher_a;
    MockPublisher publisher_b;
    auto handler = std::make_shared<MockEventHandler>();
    auto config_a = TestConfig(publisher_a);
    auto config_b = TestConfig(publisher_b);
    config_a.cache_pool_key = "instance-a";
    config_b.cache_pool_key = "instance-b";
    const std::string endpoint_a = config_a.endpoint;
    const std::string endpoint_b = config_b.endpoint;
    ASSERT_NE(endpoint_a, endpoint_b);
    ZMQClient client_a(config_a, handler);
    ZMQClient client_b(config_b, handler);
    ASSERT_EQ(client_a.Start(), "");
    ASSERT_EQ(client_b.Start(), "");

    const auto payload_a = PackVllmStoredBatch(101);
    const auto payload_b = PackVllmStoredBatch(202);
    ASSERT_TRUE(PublishUntilHandled(*handler, 77, endpoint_a, [&] {
        publisher_a.Publish("shared-topic", payload_a, 77);
    }));
    ASSERT_TRUE(PublishUntilHandled(*handler, 77, endpoint_b, [&] {
        publisher_b.Publish("shared-topic", payload_b, 77);
    }));

    const auto handled_a = handler->FindBatch(77, endpoint_a);
    const auto handled_b = handler->FindBatch(77, endpoint_b);
    ASSERT_TRUE(handled_a.has_value());
    ASSERT_TRUE(handled_b.has_value());
    EXPECT_EQ(handled_a->metadata.topic, "shared-topic");
    EXPECT_EQ(handled_b->metadata.topic, "shared-topic");
    EXPECT_EQ(handled_a->metadata.publisher_kind, PublisherKind::kVllm);
    EXPECT_EQ(handled_b->metadata.publisher_kind, PublisherKind::kVllm);
    const auto* stored_a = GetVllmStored(*handled_a);
    const auto* stored_b = GetVllmStored(*handled_b);
    ASSERT_NE(stored_a, nullptr);
    ASSERT_NE(stored_b, nullptr);
    EXPECT_EQ(std::get<uint64_t>(stored_a->block_hashes[0]), 101u);
    EXPECT_EQ(std::get<uint64_t>(stored_b->block_hashes[0]), 202u);
    client_a.Stop();
    client_b.Stop();
}

TEST(ZMQClient, MooncakeLiveOnlyConsumesEmptyAndMisleadingTopics) {
    MockPublisher publisher;
    auto handler = std::make_shared<MockEventHandler>();
    auto config = TestConfig(publisher);
    config.publisher_kind = PublisherKind::kMooncake;
    config.replay_endpoint.clear();
    const std::string endpoint = config.endpoint;
    ZMQClient client(config, handler);
    ASSERT_EQ(client.Start(), "");
    EXPECT_FALSE(ZMQClientTestPeer::HasReplaySocket(client));

    const auto empty_topic_payload = PackMooncakeStoredBatch(9001, 42);
    ASSERT_TRUE(PublishUntilHandled(*handler, 101, endpoint, [&] {
        publisher.Publish("", empty_topic_payload, 101);
    }));
    const auto misleading_topic_payload = PackMooncakeStoredBatch(9002, 43);
    ASSERT_TRUE(PublishUntilHandled(*handler, 102, endpoint, [&] {
        publisher.Publish("vllm", misleading_topic_payload, 102);
    }));

    const auto empty_topic = handler->FindBatch(101, endpoint);
    ASSERT_TRUE(empty_topic.has_value());
    EXPECT_EQ(empty_topic->metadata.publisher_kind, PublisherKind::kMooncake);
    EXPECT_EQ(empty_topic->metadata.endpoint, endpoint);
    EXPECT_EQ(empty_topic->metadata.topic, "");
    EXPECT_EQ(empty_topic->metadata.sequence, 101);
    const auto* empty_batch =
        std::get_if<MooncakeEventBatch>(&empty_topic->batch);
    ASSERT_NE(empty_batch, nullptr);
    EXPECT_EQ(empty_batch->timestamp_milliseconds, 1700000000123);
    EXPECT_EQ(empty_batch->data_parallel_rank, std::optional<int64_t>(7));
    const auto* empty_stored = GetMooncakeStored(*empty_topic);
    ASSERT_NE(empty_stored, nullptr);
    EXPECT_EQ(empty_stored->fields.event_id, 9001u);
    EXPECT_EQ(empty_stored->fields.backend_id, "backend-a");
    EXPECT_EQ(empty_stored->object.object_key,
              std::optional<std::string>("object-42"));
    EXPECT_EQ(empty_stored->object.seq_hashes, (std::vector<uint64_t>{42}));
    EXPECT_FALSE(empty_stored->parent_hash.has_value());
    EXPECT_FALSE(empty_stored->token_ids.has_value());

    const auto misleading_topic = handler->FindBatch(102, endpoint);
    ASSERT_TRUE(misleading_topic.has_value());
    EXPECT_EQ(misleading_topic->metadata.publisher_kind,
              PublisherKind::kMooncake);
    EXPECT_EQ(misleading_topic->metadata.endpoint, endpoint);
    EXPECT_EQ(misleading_topic->metadata.topic, "vllm");
    EXPECT_EQ(misleading_topic->metadata.sequence, 102);
    const auto* misleading_stored = GetMooncakeStored(*misleading_topic);
    ASSERT_NE(misleading_stored, nullptr);
    EXPECT_EQ(misleading_stored->fields.event_id, 9002u);
    EXPECT_EQ(misleading_stored->object.seq_hashes,
              (std::vector<uint64_t>{43}));
    EXPECT_EQ(publisher.ReplayRequestCount(), 0u);

    const auto start = std::chrono::steady_clock::now();
    client.Stop();
    EXPECT_LT(std::chrono::steady_clock::now() - start,
              std::chrono::seconds(2));
    EXPECT_FALSE(ZMQClientTestPeer::HasReplaySocket(client));
}

TEST(ZMQClient, SequenceTrackingWithReplayConfigured) {
    MockPublisher publisher;
    auto handler = std::make_shared<MockEventHandler>();
    const auto config = TestConfig(publisher);
    const std::string endpoint = config.endpoint;
    ZMQClient client(config, handler);
    ASSERT_EQ(client.Start(), "");
    EXPECT_EQ(client.GetLastSequence(), -1);

    const auto first_payload = PackVllmStoredBatch(1);
    ASSERT_TRUE(PublishUntilHandled(*handler, 10, endpoint, [&] {
        publisher.Publish("", first_payload, 10);
    }));
    for (uint64_t sequence = 11; sequence <= 14; ++sequence) {
        publisher.Publish("", PackVllmStoredBatch(sequence), sequence);
    }
    ASSERT_TRUE(handler->WaitForBatch(14, endpoint, std::chrono::seconds(2)));
    EXPECT_EQ(client.GetLastSequence(), 14);
    EXPECT_EQ(publisher.ReplayRequestCount(), 0u);
    client.Stop();
}

TEST(ZMQClient, EventGapReplaysMissingMessagesBeforeLiveMessage) {
    for (auto kind : {PublisherKind::kVllm, PublisherKind::kSglang}) {
        SCOPED_TRACE(static_cast<int>(kind));
        MockPublisher publisher(false, "", false, false, kind);
        auto handler = std::make_shared<MockEventHandler>();
        auto config = TestConfig(publisher);
        config.publisher_kind = kind;
        const auto pack = [kind](int64_t hash) {
            return kind == PublisherKind::kSglang ? PackSglangStoredBatch(hash)
                                                  : PackVllmStoredBatch(hash);
        };
        const std::string endpoint = config.endpoint;
        ZMQClient client(config, handler);
        ASSERT_EQ(client.Start(), "");

        const auto first_payload = pack(1);
        ASSERT_TRUE(PublishUntilHandled(*handler, 10, endpoint, [&] {
            publisher.Publish("", first_payload, 10);
        }));
        EXPECT_EQ(client.GetDroppedEvents(), 0);
        EXPECT_EQ(client.GetGapCount(), 0);

        publisher.Publish("", pack(2), 15);
        for (int64_t sequence = 11; sequence <= 14; ++sequence) {
            ASSERT_TRUE(handler->WaitForBatch(sequence, endpoint,
                                              std::chrono::seconds(2)));
        }
        ASSERT_TRUE(
            handler->WaitForBatch(15, endpoint, std::chrono::seconds(2)));
        EXPECT_EQ(client.GetLastSequence(), 15);
        EXPECT_EQ(publisher.ReplayRequestCount(), 1u);
        EXPECT_EQ(publisher.ReplayEventCount(), 5u);
        EXPECT_EQ(handler->CountBatches(15, endpoint), 1u);
        EXPECT_EQ(handler->Sequences(endpoint, 11),
                  (std::vector<int64_t>{11, 12, 13, 14, 15}));
        EXPECT_EQ(client.GetDroppedEvents(), 4);
        EXPECT_EQ(client.GetGapCount(), 1);
        client.Stop();
    }
}

TEST(ZMQClient, ReplayWithTopicRecoversGapAndPreservesMetadata) {
    for (const std::string topic : {"", "kv-events"}) {
        SCOPED_TRACE(topic);
        MockPublisher publisher(true, topic);
        auto handler = std::make_shared<MockEventHandler>();
        auto config = TestConfig(publisher);
        config.replay_recovery_timeout = std::chrono::milliseconds(500);
        ZMQClient client(config, handler);
        ASSERT_EQ(client.Start(), "");
        ASSERT_TRUE(PublishUntilHandled(*handler, 10, config.endpoint, [&] {
            publisher.Publish(topic, PackVllmStoredBatch(1), 10);
        }));
        publisher.Publish(topic, PackVllmStoredBatch(2), 15);
        ASSERT_TRUE(handler->WaitForBatch(15, config.endpoint,
                                          std::chrono::seconds(2)));
        EXPECT_EQ(handler->Sequences(config.endpoint, 11),
                  (std::vector<int64_t>{11, 12, 13, 14, 15}));
        const auto replayed = handler->FindBatch(11, config.endpoint);
        ASSERT_TRUE(replayed.has_value());
        EXPECT_EQ(replayed->metadata.topic, topic);
        EXPECT_FALSE(client.IsStale());
        client.Stop();
    }
}

TEST(ZMQClient, ReplayWithTopicStillRejectsMalformedFrames) {
    for (const bool bad_delimiter : {true, false}) {
        SCOPED_TRACE(bad_delimiter);
        MockPublisher publisher(true, "kv-events", bad_delimiter,
                                !bad_delimiter);
        auto handler = std::make_shared<MockEventHandler>();
        auto config = TestConfig(publisher);
        config.replay_recovery_timeout = std::chrono::milliseconds(150);
        ZMQClient client(config, handler);
        ASSERT_EQ(client.Start(), "");
        ASSERT_TRUE(PublishUntilHandled(*handler, 10, config.endpoint, [&] {
            publisher.Publish("kv-events", PackVllmStoredBatch(1), 10);
        }));
        publisher.Publish("kv-events", PackVllmStoredBatch(2), 15);
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(2);
        while (!client.IsStale() &&
               std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        EXPECT_TRUE(client.IsStale());
        EXPECT_EQ(client.GetLastSequence(), 10);
        EXPECT_FALSE(handler->FindBatch(15, config.endpoint).has_value());
        client.Stop();
    }
}

TEST(ZMQClient, ReplayTopicCountsTowardsRecoveryByteLimit) {
    MockPublisher publisher(true, std::string(8192, 't'));
    auto handler = std::make_shared<MockEventHandler>();
    auto config = TestConfig(publisher);
    config.max_recovery_buffered_bytes = 4096;
    ZMQClient client(config, handler);
    ASSERT_EQ(client.Start(), "");
    ASSERT_TRUE(PublishUntilHandled(*handler, 10, config.endpoint, [&] {
        publisher.Publish("", PackVllmStoredBatch(1), 10);
    }));
    publisher.Publish("", PackVllmStoredBatch(2), 15);
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    // MarkStale publishes the state before invoking the handler outside its
    // lock. Wait for the notification too before asserting callback metadata.
    while ((!client.IsStale() || handler->StaleNotificationCount() == 0) &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    EXPECT_TRUE(client.IsStale());
    EXPECT_NE(client.GetStaleReason().find(
                  "replay response exceeds recovery buffer limits"),
              std::string::npos);
    EXPECT_FALSE(handler->FindBatch(15, config.endpoint).has_value());
    client.Stop();
}

TEST(ZMQClient, ReplayTimeoutBuffersLiveBoundaryAndPreservesOrder) {
    MockPublisher publisher;
    auto handler = std::make_shared<MockEventHandler>();
    auto config = TestConfig(publisher);
    config.replay_timeout = std::chrono::milliseconds(100);
    config.replay_recovery_timeout = std::chrono::seconds(2);
    const std::string endpoint = config.endpoint;
    ZMQClient client(config, handler);
    ASSERT_EQ(client.Start(), "");

    ASSERT_TRUE(PublishUntilHandled(*handler, 10, endpoint, [&] {
        publisher.Publish("", PackVllmStoredBatch(1), 10);
    }));

    publisher.SetReplayEndDelay(std::chrono::milliseconds(150));
    publisher.Publish("", PackVllmRemovedBatch(11), 12);
    ASSERT_TRUE(publisher.WaitForReplayRequests(1, std::chrono::seconds(1)));
    EXPECT_FALSE(
        handler->WaitForBatch(12, endpoint, std::chrono::milliseconds(50)));
    EXPECT_EQ(client.GetLastSequence(), 10);

    publisher.SetReplayEndDelay(std::chrono::milliseconds(0));
    ASSERT_TRUE(handler->WaitForBatch(12, endpoint, std::chrono::seconds(2)));
    EXPECT_EQ(handler->Sequences(endpoint, 11), (std::vector<int64_t>{11, 12}));
    EXPECT_EQ(handler->CountBatches(11, endpoint), 1u);
    EXPECT_EQ(handler->CountBatches(12, endpoint), 1u);
    EXPECT_FALSE(handler->ContainsHash(11));
    EXPECT_GE(publisher.ReplayRequestCount(), 2u);
    EXPECT_EQ(client.GetLastSequence(), 12);
    EXPECT_FALSE(client.IsStale());
    client.Stop();
}

TEST(ZMQClient, PendingLiveBoundaryIsRecoveredAcrossReconnect) {
    MockPublisher publisher;
    auto handler = std::make_shared<MockEventHandler>();
    auto config = TestConfig(publisher);
    config.replay_timeout = std::chrono::milliseconds(100);
    config.replay_recovery_timeout = std::chrono::seconds(2);
    const std::string endpoint = config.endpoint;
    ZMQClient client(config, handler);
    ASSERT_EQ(client.Start(), "");

    ASSERT_TRUE(PublishUntilHandled(*handler, 10, endpoint, [&] {
        publisher.Publish("", PackVllmStoredBatch(1), 10);
    }));

    publisher.SetReplayEndDelay(std::chrono::milliseconds(150));
    publisher.Publish("", PackVllmStoredBatch(2), 15);
    ASSERT_TRUE(publisher.WaitForReplayRequests(1, std::chrono::seconds(1)));
    EXPECT_FALSE(
        handler->WaitForBatch(15, endpoint, std::chrono::milliseconds(50)));

    publisher.SetReplayEndDelay(std::chrono::milliseconds(0));
    publisher.SetReplayMaxSequence(15);
    ZMQClientTestPeer::MarkDisconnected(client);
    ASSERT_TRUE(handler->WaitForBatch(15, endpoint, std::chrono::seconds(3)));

    for (int64_t sequence = 11; sequence <= 14; ++sequence) {
        ASSERT_TRUE(
            handler->WaitForBatch(sequence, endpoint, std::chrono::seconds(2)));
    }
    EXPECT_EQ(handler->CountBatches(15, endpoint), 1u);
    EXPECT_EQ(handler->Sequences(endpoint, 11),
              (std::vector<int64_t>{11, 12, 13, 14, 15}));
    EXPECT_EQ(client.GetLastSequence(), 15);
    EXPECT_GE(publisher.ReplayRequestCount(), 2u);
    EXPECT_EQ(publisher.LastReplayFromSequence(), 11u);
    EXPECT_FALSE(client.IsStale());
    client.Stop();
}

TEST(ZMQClient, UnrecoverableGapMarksSourceStaleWithoutApplyingBoundary) {
    MockPublisher publisher;
    auto handler = std::make_shared<MockEventHandler>();
    auto config = TestConfig(publisher);
    const std::string endpoint = config.endpoint;
    ZMQClient client(config, handler);
    ASSERT_EQ(client.Start(), "");

    ASSERT_TRUE(PublishUntilHandled(*handler, 10, endpoint, [&] {
        publisher.Publish("", PackVllmStoredBatch(1), 10);
    }));
    publisher.SetReplayMaxSequence(10);
    publisher.Publish("", PackVllmStoredBatch(2), 15);

    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    // MarkStale publishes the state before invoking the handler outside its
    // lock. Wait for the notification too before asserting callback metadata.
    while ((!client.IsStale() || handler->StaleNotificationCount() == 0) &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    EXPECT_TRUE(client.IsStale());
    EXPECT_FALSE(client.GetStaleReason().empty());
    EXPECT_EQ(handler->StaleNotificationCount(), 1u);
    EXPECT_TRUE(handler->WasSourceMarkedStale("test-pod", endpoint, 10));
    EXPECT_FALSE(handler->FindBatch(15, endpoint).has_value());
    EXPECT_EQ(client.GetLastSequence(), 10);
    client.Stop();
}

TEST(ZMQClient, RecoveryDeadlineMarksSourceStale) {
    MockPublisher publisher;
    auto handler = std::make_shared<MockEventHandler>();
    auto config = TestConfig(publisher);
    config.replay_timeout = std::chrono::milliseconds(50);
    config.replay_recovery_timeout = std::chrono::milliseconds(150);
    const std::string endpoint = config.endpoint;
    ZMQClient client(config, handler);
    ASSERT_EQ(client.Start(), "");

    ASSERT_TRUE(PublishUntilHandled(*handler, 10, endpoint, [&] {
        publisher.Publish("", PackVllmStoredBatch(1), 10);
    }));
    publisher.SetReplayEndDelay(std::chrono::milliseconds(500));
    publisher.Publish("", PackVllmStoredBatch(2), 15);

    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    // MarkStale publishes the state before invoking the handler outside its
    // lock. Wait for the notification too before asserting callback metadata.
    while ((!client.IsStale() || handler->StaleNotificationCount() == 0) &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    EXPECT_TRUE(client.IsStale());
    EXPECT_EQ(handler->StaleNotificationCount(), 1u);
    EXPECT_FALSE(handler->FindBatch(15, endpoint).has_value());
    EXPECT_EQ(client.GetLastSequence(), 10);
    client.Stop();
}

TEST(ZMQClient, RecoveryBufferLimitMarksSourceStale) {
    MockPublisher publisher;
    auto handler = std::make_shared<MockEventHandler>();
    auto config = TestConfig(publisher);
    config.max_recovery_buffered_messages = 3;
    const std::string endpoint = config.endpoint;
    ZMQClient client(config, handler);
    ASSERT_EQ(client.Start(), "");

    ASSERT_TRUE(PublishUntilHandled(*handler, 10, endpoint, [&] {
        publisher.Publish("", PackVllmStoredBatch(1), 10);
    }));
    publisher.Publish("", PackVllmStoredBatch(2), 15);

    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    // MarkStale publishes the state before invoking the handler outside its
    // lock. Wait for the notification too before asserting callback metadata.
    while ((!client.IsStale() || handler->StaleNotificationCount() == 0) &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    EXPECT_TRUE(client.IsStale());
    EXPECT_EQ(handler->StaleNotificationCount(), 1u);
    EXPECT_FALSE(handler->FindBatch(15, endpoint).has_value());
    EXPECT_EQ(client.GetLastSequence(), 10);
    client.Stop();
}

TEST(ZMQClient, EventGapMarksSourceStaleWhenReplayUnavailable) {
    MockPublisher publisher;
    auto handler = std::make_shared<MockEventHandler>();
    auto config = TestConfig(publisher);
    config.replay_endpoint.clear();
    const std::string endpoint = config.endpoint;
    ZMQClient client(config, handler);
    ASSERT_EQ(client.Start(), "");

    const auto first_payload = PackVllmStoredBatch(1);
    ASSERT_TRUE(PublishUntilHandled(*handler, 10, endpoint, [&] {
        publisher.Publish("", first_payload, 10);
    }));
    publisher.Publish("", PackVllmStoredBatch(2), 13);
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    // MarkStale publishes the state before invoking the handler outside its
    // lock. Wait for the notification too before asserting callback metadata.
    while ((!client.IsStale() || handler->StaleNotificationCount() == 0) &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    EXPECT_TRUE(client.IsStale());
    EXPECT_FALSE(handler->FindBatch(13, endpoint).has_value());
    EXPECT_EQ(handler->StaleNotificationCount(), 1u);
    EXPECT_EQ(client.GetLastSequence(), 10);
    EXPECT_EQ(publisher.ReplayRequestCount(), 0u);
    EXPECT_EQ(client.GetDroppedEvents(), 2);
    EXPECT_EQ(client.GetGapCount(), 1);
    client.Stop();
}

TEST(ZMQClient, HandlerFailureMarksLiveOnlySourceStaleWithoutAdvancing) {
    MockPublisher publisher;
    auto handler = std::make_shared<MockEventHandler>();
    handler->SetHandleError("index write failed");
    auto config = TestConfig(publisher);
    config.replay_endpoint.clear();
    const std::string endpoint = config.endpoint;
    ZMQClient client(config, handler);
    ASSERT_EQ(client.Start(), "");

    for (int attempt = 0; attempt < 20 && !client.IsStale(); ++attempt) {
        publisher.Publish("", PackVllmStoredBatch(1), 10);
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }

    ASSERT_TRUE(WaitForStale(client, std::chrono::seconds(1)));
    EXPECT_EQ(client.GetLastSequence(), -1);
    EXPECT_EQ(handler->StaleNotificationCount(), 1u);
    EXPECT_TRUE(handler->WasSourceMarkedStale("test-pod", endpoint, -1));
    EXPECT_NE(client.GetStaleReason().find(
                  "event handler failed: index write failed"),
              std::string::npos);
    EXPECT_FALSE(handler->FindBatch(10, endpoint).has_value());
    client.Stop();
}

TEST(ZMQClient, HandlerFailureMarksReplaySourceStaleWithoutAdvancing) {
    MockPublisher publisher;
    auto handler = std::make_shared<MockEventHandler>();
    handler->SetHandleError("index write failed");
    auto config = TestConfig(publisher);
    const std::string endpoint = config.endpoint;
    ZMQClient client(config, handler);
    ASSERT_EQ(client.Start(), "");

    for (int attempt = 0; attempt < 20 && !client.IsStale(); ++attempt) {
        publisher.Publish("", PackVllmStoredBatch(1), 10);
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }

    ASSERT_TRUE(WaitForStale(client, std::chrono::seconds(1)));
    EXPECT_EQ(client.GetLastSequence(), -1);
    EXPECT_EQ(handler->StaleNotificationCount(), 1u);
    EXPECT_TRUE(handler->WasSourceMarkedStale("test-pod", endpoint, -1));
    EXPECT_NE(client.GetStaleReason().find(
                  "event handler failed: index write failed"),
              std::string::npos);
    EXPECT_FALSE(handler->FindBatch(10, endpoint).has_value());
    client.Stop();
}

TEST(ZMQClient, ReconnectRequestsReplayFromNextSequence) {
    MockPublisher publisher;
    auto handler = std::make_shared<MockEventHandler>();
    ZMQClient client(TestConfig(publisher), handler);
    ASSERT_EQ(client.Connect(), "");
    ASSERT_TRUE(ZMQClientTestPeer::HasReplaySocket(client));
    ZMQClientTestPeer::SetLastSequence(client, 10);

    ZMQClientTestPeer::MarkDisconnected(client);
    ZMQClientTestPeer::HandleReconnect(client);

    EXPECT_TRUE(ZMQClientTestPeer::IsConnected(client));
    ASSERT_TRUE(publisher.WaitForReplayRequests(1, std::chrono::seconds(2)));
    for (int64_t sequence = 11; sequence <= 15; ++sequence) {
        ASSERT_TRUE(handler->WaitForBatch(sequence, publisher.PubEndpoint(),
                                          std::chrono::seconds(2)));
    }
    EXPECT_EQ(publisher.ReplayRequestCount(), 1u);
    EXPECT_EQ(publisher.LastReplayFromSequence(), 11u);
    EXPECT_EQ(publisher.ReplayEventCount(), 5u);
    EXPECT_EQ(client.GetLastSequence(), 15);

    publisher.Publish("", PackVllmStoredBatch(15), 15);
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    EXPECT_EQ(handler->CountBatches(15, publisher.PubEndpoint()), 1u);
    client.Stop();
}

TEST(ZMQClient, FailedReconnectDoesNotRequestReplayUntilSuccess) {
    MockPublisher publisher;
    auto handler = std::make_shared<MockEventHandler>();
    ZMQClient client(TestConfig(publisher), handler);
    ZMQClientTestPeer::SetLastSequence(client, 10);

    ZMQClientTestPeer::SetEndpoint(client, "not-a-valid-zmq-endpoint");
    ZMQClientTestPeer::HandleReconnect(client);
    EXPECT_FALSE(ZMQClientTestPeer::IsConnected(client));
    EXPECT_FALSE(ZMQClientTestPeer::HasReplaySocket(client));
    EXPECT_EQ(publisher.ReplayRequestCount(), 0u);

    ZMQClientTestPeer::SetEndpoint(client, publisher.PubEndpoint());
    ZMQClientTestPeer::HandleReconnect(client);
    EXPECT_TRUE(ZMQClientTestPeer::IsConnected(client));
    EXPECT_TRUE(ZMQClientTestPeer::HasReplaySocket(client));
    ASSERT_TRUE(publisher.WaitForReplayRequests(1, std::chrono::seconds(2)));
    EXPECT_EQ(publisher.ReplayRequestCount(), 1u);
    EXPECT_EQ(publisher.LastReplayFromSequence(), 11u);
    client.Stop();
}

ZMQClientConfig MooncakeSnapshotConfig(MockPublisher& publisher,
                                       FakeMasterAdmin& master) {
    auto config = TestConfig(publisher);
    config.publisher_kind = PublisherKind::kMooncake;
    config.replay_endpoint = master.Endpoint();
    return config;
}

TEST(ZMQClient, MooncakeSnapshotRebuildsSourceBeforeLaterMessages) {
    MockPublisher publisher;
    FakeMasterAdmin master;
    master.SetSnapshot(10, PackMooncakeStoredBatch(0, 100));
    auto handler = std::make_shared<MockEventHandler>();
    auto config = MooncakeSnapshotConfig(publisher, master);
    config.tenant_id = "tenant a&b";
    const std::string endpoint = config.endpoint;
    ZMQClient client(config, handler);
    ASSERT_EQ(client.Start(), "");

    ASSERT_TRUE(WaitUntil([&] { return client.GetSnapshotRebuilds() == 1; },
                          std::chrono::seconds(2)));
    EXPECT_EQ(master.Tenant(), "tenant a&b");
    EXPECT_EQ(handler->ResetNotificationCount(), 1u);
    const auto snapshot = handler->FindBatch(10, endpoint);
    ASSERT_TRUE(snapshot.has_value());
    ASSERT_NE(GetMooncakeStored(*snapshot), nullptr);
    EXPECT_EQ(client.GetLastSequence(), 10);

    // Sent before the snapshot's sequence, so the snapshot covers it.
    publisher.Publish("", PackMooncakeStoredBatch(9, 9), 9);
    ASSERT_TRUE(PublishUntilHandled(*handler, 11, endpoint, [&] {
        publisher.Publish("", PackMooncakeStoredBatch(11, 11), 11);
    }));
    EXPECT_FALSE(handler->FindBatch(9, endpoint).has_value());
    EXPECT_EQ(client.GetLastSequence(), 11);
    EXPECT_EQ(client.GetSnapshotRebuilds(), 1);
    EXPECT_FALSE(client.IsStale());
    client.Stop();
}

TEST(ZMQClient, MooncakeSnapshotAppliesEveryPageAfterOneReset) {
    MockPublisher publisher;
    FakeMasterAdmin master;
    master.SetPages({{10, PackMooncakeStoredBatch(0, 100)},
                     {12, PackMooncakeStoredBatch(0, 200)},
                     {15, PackMooncakeStoredBatch(0, 300)}});
    auto handler = std::make_shared<MockEventHandler>();
    const auto config = MooncakeSnapshotConfig(publisher, master);
    const std::string endpoint = config.endpoint;
    ZMQClient client(config, handler);
    ASSERT_EQ(client.Start(), "");

    ASSERT_TRUE(WaitUntil([&] { return client.GetSnapshotRebuilds() == 1; },
                          std::chrono::seconds(2)));
    EXPECT_EQ(master.Requests(), 3u);
    // Every page is applied under the first page's sequence, after a single
    // retraction.
    EXPECT_EQ(handler->CountBatches(10, endpoint), 3u);
    EXPECT_EQ(handler->ResetNotificationCount(), 1u);
    EXPECT_EQ(client.GetLastSequence(), 10);
    ASSERT_TRUE(PublishUntilHandled(*handler, 11, endpoint, [&] {
        publisher.Publish("", PackMooncakeStoredBatch(11, 11), 11);
    }));
    client.Stop();
}

TEST(ZMQClient, MooncakeSnapshotRetractsAPartialPageWalkBeforeRetry) {
    using namespace mooncake::conductor;
    MockPublisher publisher;
    FakeMasterAdmin master;
    auto config = MooncakeSnapshotConfig(publisher, master);
    config.tenant_id = "tenant-a";
    config.reconnect_delay = std::chrono::milliseconds::zero();
    common::ServiceConfig pool{.endpoint = config.endpoint,
                               .replay_endpoint = config.replay_endpoint,
                               .publisher_kind = PublisherKind::kMooncake,
                               .model_name = "test-model",
                               .tenant_id = config.tenant_id,
                               .block_size = 2};
    ASSERT_EQ(prefixindex::ResolveHashProfile({.strategy = "vllm_v1",
                                               .algorithm = "sha256_cbor",
                                               .python_hash_seed = "0",
                                               .index_projection = "low64_be"},
                                              &pool.hash_profile),
              "");
    kvevent::EventManager manager({}, 0);
    auto* index = manager.GetIndexer();
    const auto registration =
        index->Register({.context = {"tenant-a", "test-model", "", 2},
                         .profile = pool.hash_profile,
                         .instance_id = "engine",
                         .effective_block_size = 2});
    ASSERT_EQ(registration.error, "");
    auto prefix_count = [&] {
        return index->GetGlobalView().contexts.at(0).prefix_count;
    };
    auto handler = std::make_shared<kvevent::KVEventHandler>(&manager, pool);
    ZMQClient client(config, handler);

    const auto stored = PackMooncakeStoredBatch(0, 42);
    master.SetPages({{10, stored}, {10, {}}});
    master.OnPage([&](size_t cursor) {
        if (cursor == 1) {
            EXPECT_EQ(prefix_count(), 1u);
            master.SetFailing(true);
        }
    });
    client.RequestSnapshot("source started");
    ZMQClientTestPeer::MaybeRebuildFromSnapshot(client);
    EXPECT_EQ(master.Requests(), 2u);
    EXPECT_EQ(client.GetSnapshotRebuilds(), 0);
    EXPECT_EQ(prefix_count(), 0u);
    ZMQClientTestPeer::MaybeRebuildFromSnapshot(client);
    EXPECT_EQ(prefix_count(), 0u);

    master.SetSnapshot(11, stored);
    master.SetFailing(false);
    ZMQClientTestPeer::MaybeRebuildFromSnapshot(client);
    EXPECT_EQ(client.GetLastSequence(), 11);
    EXPECT_EQ(prefix_count(), 1u);
}

TEST(ZMQClient, MooncakeSnapshotRebuildsAfterGapInsteadOfMarkingStale) {
    MockPublisher publisher;
    FakeMasterAdmin master;
    master.SetSnapshot(10, PackMooncakeStoredBatch(0, 100));
    auto handler = std::make_shared<MockEventHandler>();
    const auto config = MooncakeSnapshotConfig(publisher, master);
    const std::string endpoint = config.endpoint;
    ZMQClient client(config, handler);
    ASSERT_EQ(client.Start(), "");
    ASSERT_TRUE(WaitUntil([&] { return client.GetSnapshotRebuilds() == 1; },
                          std::chrono::seconds(2)));
    ASSERT_TRUE(PublishUntilHandled(*handler, 11, endpoint, [&] {
        publisher.Publish("", PackMooncakeStoredBatch(11, 11), 11);
    }));

    master.SetSnapshot(20, PackMooncakeStoredBatch(0, 200));
    // The skipped frame could have removed an entry. Retract it before
    // waiting for the master to return the first page.
    master.OnPage(
        [&](size_t) { EXPECT_EQ(handler->ResetNotificationCount(), 2u); });
    publisher.Publish("", PackMooncakeStoredBatch(13, 13), 13);
    ASSERT_TRUE(WaitUntil([&] { return client.GetSnapshotRebuilds() == 2; },
                          std::chrono::seconds(2)));
    EXPECT_FALSE(handler->FindBatch(13, endpoint).has_value());
    EXPECT_TRUE(handler->FindBatch(20, endpoint).has_value());
    EXPECT_EQ(handler->ResetNotificationCount(), 2u);
    EXPECT_EQ(client.GetGapCount(), 1);
    EXPECT_EQ(client.GetDroppedEvents(), 1);
    ASSERT_TRUE(PublishUntilHandled(*handler, 21, endpoint, [&] {
        publisher.Publish("", PackMooncakeStoredBatch(21, 21), 21);
    }));
    EXPECT_FALSE(client.IsStale());
    EXPECT_EQ(handler->StaleNotificationCount(), 0u);
    client.Stop();
}

TEST(ZMQClient, MooncakeSnapshotRebuildsWhenSequenceMovesBackwards) {
    MockPublisher publisher;
    FakeMasterAdmin master;
    master.SetSnapshot(10, PackMooncakeStoredBatch(0, 100));
    auto handler = std::make_shared<MockEventHandler>();
    const auto config = MooncakeSnapshotConfig(publisher, master);
    const std::string endpoint = config.endpoint;
    ZMQClient client(config, handler);
    ASSERT_EQ(client.Start(), "");
    ASSERT_TRUE(WaitUntil([&] { return client.GetSnapshotRebuilds() == 1; },
                          std::chrono::seconds(2)));
    ASSERT_TRUE(PublishUntilHandled(*handler, 11, endpoint, [&] {
        publisher.Publish("", PackMooncakeStoredBatch(11, 11), 11);
    }));

    // A restarted master counts from 1 again.
    master.SetSnapshot(3, PackMooncakeStoredBatch(0, 300));
    publisher.Publish("", PackMooncakeStoredBatch(3, 3), 3);
    ASSERT_TRUE(WaitUntil([&] { return client.GetSnapshotRebuilds() == 2; },
                          std::chrono::seconds(2)));
    EXPECT_EQ(client.GetLastSequence(), 3);
    ASSERT_TRUE(PublishUntilHandled(*handler, 4, endpoint, [&] {
        publisher.Publish("", PackMooncakeStoredBatch(4, 4), 4);
    }));
    client.Stop();
}

TEST(ZMQClient, MooncakeSnapshotRetriesWhileMasterIsUnavailable) {
    MockPublisher publisher;
    FakeMasterAdmin master;
    master.SetFailing(true);
    master.SetSnapshot(10, PackMooncakeStoredBatch(0, 100));
    auto handler = std::make_shared<MockEventHandler>();
    const auto config = MooncakeSnapshotConfig(publisher, master);
    const std::string endpoint = config.endpoint;
    ZMQClient client(config, handler);
    ASSERT_EQ(client.Start(), "");

    ASSERT_TRUE(WaitUntil(
        [&] { return master.StatusRequests() + master.Requests() >= 3; },
        std::chrono::seconds(3)));
    publisher.Publish("", PackMooncakeStoredBatch(5, 5), 5);
    EXPECT_EQ(client.GetSnapshotRebuilds(), 0);
    EXPECT_EQ(handler->ResetNotificationCount(), 1u);

    master.SetFailing(false);
    ASSERT_TRUE(WaitUntil([&] { return client.GetSnapshotRebuilds() == 1; },
                          std::chrono::seconds(2)));
    EXPECT_EQ(handler->ResetNotificationCount(), 1u);
    EXPECT_FALSE(handler->FindBatch(5, endpoint).has_value());
    ASSERT_TRUE(PublishUntilHandled(*handler, 11, endpoint, [&] {
        publisher.Publish("", PackMooncakeStoredBatch(11, 11), 11);
    }));
    EXPECT_FALSE(client.IsStale());
    client.Stop();
}

TEST(ZMQClient, MooncakeRebuildsAfterMissingTheLastLiveMessage) {
    MockPublisher publisher;
    FakeMasterAdmin master;
    master.SetSnapshot(10, PackMooncakeStoredBatch(0, 100));
    auto handler = std::make_shared<MockEventHandler>();
    auto config = MooncakeSnapshotConfig(publisher, master);
    config.snapshot_status_interval = std::chrono::milliseconds(100);
    ZMQClient client(config, handler);
    ASSERT_EQ(client.Start(), "");
    ASSERT_TRUE(
        handler->WaitForBatch(10, config.endpoint, std::chrono::seconds(2)));

    // The last mutation never reaches the SUB socket. There is no later frame
    // to expose a sequence gap.
    master.SetSnapshot(11, PackMooncakeStoredBatch(0, 110));
    EXPECT_TRUE(
        handler->WaitForBatch(11, config.endpoint, std::chrono::seconds(5)));
    EXPECT_EQ(handler->ResetNotificationCount(), 2u);
}

TEST(ZMQClient, MooncakeRebuildsAfterQuietRestartAtSameSequence) {
    MockPublisher publisher;
    FakeMasterAdmin master;
    master.SetSnapshot(10, PackMooncakeStoredBatch(0, 100));
    auto handler = std::make_shared<MockEventHandler>();
    auto config = MooncakeSnapshotConfig(publisher, master);
    config.snapshot_status_interval = std::chrono::milliseconds(100);
    ZMQClient client(config, handler);
    ASSERT_EQ(client.Start(), "");
    ASSERT_TRUE(
        handler->WaitForBatch(10, config.endpoint, std::chrono::seconds(2)));

    // A replacement reached the same high water before the subscriber saw its
    // first live frame. Only the publisher identity distinguishes these states.
    master.Restart("replacement", 10, PackMooncakeStoredBatch(0, 200));
    EXPECT_TRUE(WaitUntil(
        [&] { return handler->CountBatches(10, config.endpoint) == 2; },
        std::chrono::seconds(5)));
    EXPECT_EQ(handler->ResetNotificationCount(), 2u);
}

TEST(ZMQClient, MooncakeRejectsPagesFromDifferentPublishers) {
    MockPublisher publisher;
    FakeMasterAdmin master;
    master.SetPages({{10, PackMooncakeStoredBatch(0, 100)},
                     {11, PackMooncakeStoredBatch(0, 110)}});
    master.OnPage([&](size_t page) {
        if (page == 1) master.SetPublisherId("replacement");
    });
    auto handler = std::make_shared<MockEventHandler>();
    const auto config = MooncakeSnapshotConfig(publisher, master);
    ZMQClient client(config, handler);
    ASSERT_EQ(client.Start(), "");
    ASSERT_TRUE(WaitUntil([&] { return client.GetSnapshotRebuilds() >= 1; },
                          std::chrono::seconds(3)));
    EXPECT_GE(master.Requests(), 4u);
    EXPECT_GE(handler->ResetNotificationCount(), 2u);
}

TEST(ZMQClient, MooncakeCoalescesRegistrationsCoveredByTheCurrentWalk) {
    MockPublisher publisher;
    FakeMasterAdmin master;
    master.SetPages({{10, PackMooncakeStoredBatch(0, 100)},
                     {10, PackMooncakeStoredBatch(0, 200)}});
    const auto config = MooncakeSnapshotConfig(publisher, master);
    struct Request {
        size_t cursor;
        const char* tenant;  // A null tenant requests an explicit refresh.
        size_t walks;
        size_t pages;
    };
    for (const auto& request :
         {Request{0, "default", 1, 2}, Request{1, "default", 2, 4},
          Request{0, "second tenant", 2, 6}, Request{1, "second tenant", 2, 6},
          Request{0, nullptr, 2, 4}}) {
        SCOPED_TRACE(::testing::Message()
                     << "cursor=" << request.cursor << " tenant="
                     << (request.tenant ? request.tenant : "refresh"));
        auto handler = std::make_shared<MockEventHandler>();
        ZMQClient client(config, handler);
        std::atomic<bool> requested{false};
        master.OnPage([&](size_t cursor) {
            if (cursor != request.cursor || requested.exchange(true)) return;
            if (request.tenant) {
                client.RequestSnapshotForTenant(request.tenant);
            } else {
                client.RequestSnapshot("explicit refresh");
            }
        });
        client.RequestSnapshot("source started");
        ZMQClientTestPeer::MaybeRebuildFromSnapshot(client);
        ZMQClientTestPeer::MaybeRebuildFromSnapshot(client);
        EXPECT_EQ(handler->ResetNotificationCount(), request.walks);
        EXPECT_EQ(handler->CountBatches(10, config.endpoint), request.pages);
        EXPECT_EQ(master.Tenant(), request.tenant ? request.tenant : "default");
    }
}

TEST(ZMQClient, MooncakeContinuesConsumingDuringStatusProbe) {
    auto release = std::promise<void>();
    auto release_signal = release.get_future().share();
    std::promise<void> started;
    auto probing = started.get_future();
    std::atomic<bool> first{true};
    MockPublisher publisher;
    FakeMasterAdmin master;
    master.SetSnapshot(10, PackMooncakeStoredBatch(0, 100));
    auto handler = std::make_shared<MockEventHandler>();
    auto config = MooncakeSnapshotConfig(publisher, master);
    config.snapshot_status_interval = std::chrono::milliseconds(100);
    ZMQClient client(config, handler);
    ASSERT_EQ(client.Start(), "");
    ASSERT_TRUE(
        handler->WaitForBatch(10, config.endpoint, std::chrono::seconds(2)));
    master.OnStatus([&] {
        if (!first.exchange(false)) return;
        started.set_value();
        release_signal.wait_for(std::chrono::seconds(2));
    });
    EXPECT_EQ(probing.wait_for(std::chrono::seconds(2)),
              std::future_status::ready);
    publisher.Publish("", PackMooncakeStoredBatch(11, 110), 11);
    EXPECT_TRUE(handler->WaitForBatch(11, config.endpoint,
                                      std::chrono::milliseconds(500)));
    release.set_value();
    client.Stop();
}

TEST(ZMQClient, MooncakeAllowsAnInFlightFrameToReachTheIdleWatermark) {
    MockPublisher publisher;
    FakeMasterAdmin master;
    master.SetSnapshot(10, PackMooncakeStoredBatch(0, 100));
    auto handler = std::make_shared<MockEventHandler>();
    auto config = MooncakeSnapshotConfig(publisher, master);
    config.snapshot_status_interval = std::chrono::milliseconds(150);
    config.poll_timeout = std::chrono::milliseconds(20);
    ZMQClient client(config, handler);
    ASSERT_EQ(client.Start(), "");
    ASSERT_TRUE(
        handler->WaitForBatch(10, config.endpoint, std::chrono::seconds(2)));
    master.SetSnapshot(11, PackMooncakeStoredBatch(0, 110));
    ASSERT_TRUE(WaitUntil([&] { return master.StatusRequests() >= 2; },
                          std::chrono::seconds(2)));
    publisher.Publish("", PackMooncakeStoredBatch(11, 110), 11);
    ASSERT_TRUE(
        handler->WaitForBatch(11, config.endpoint, std::chrono::seconds(1)));
    ASSERT_TRUE(WaitUntil([&] { return master.StatusRequests() >= 4; },
                          std::chrono::seconds(2)));
    EXPECT_EQ(handler->ResetNotificationCount(), 1u);
    client.Stop();
}

}  // namespace
