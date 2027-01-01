#include <gtest/gtest.h>

#include "kv_event/kv_event_publisher.h"

#if defined(MOONCAKE_ENABLE_KV_EVENTS) && MOONCAKE_ENABLE_KV_EVENTS

#include <msgpack.hpp>
#include <zmq.h>

#include <atomic>
#include <chrono>
#include <cstring>
#include <endian.h>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <tuple>
#include <unistd.h>
#include <vector>

namespace mooncake {
namespace {

using Clock = std::chrono::steady_clock;

struct Event {
    uint64_t id;
    std::string type, key, tenant, medium, group, session;
};

struct Batch {
    uint64_t sequence;
    std::vector<Event> events;
};

class Subscriber {
   public:
    ~Subscriber() {
        if (socket_) zmq_close(socket_);
        if (context_) zmq_ctx_term(context_);
    }

    bool Connect(const std::string& endpoint) {
        context_ = zmq_ctx_new();
        if (!context_) return false;
        socket_ = zmq_socket(context_, ZMQ_SUB);
        if (!socket_) return false;
        const int timeout = 2000;
        const int hwm = 100000;
        if (zmq_setsockopt(socket_, ZMQ_RCVTIMEO, &timeout, sizeof(timeout)) !=
                0 ||
            zmq_setsockopt(socket_, ZMQ_RCVHWM, &hwm, sizeof(hwm)) != 0 ||
            zmq_setsockopt(socket_, ZMQ_SUBSCRIBE, "", 0) != 0 ||
            zmq_connect(socket_, endpoint.c_str()) != 0) {
            return false;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
        return true;
    }

    std::optional<Batch> Receive() {
        std::vector<std::string> frames;
        while (true) {
            zmq_msg_t message;
            zmq_msg_init(&message);
            if (zmq_msg_recv(&message, socket_, 0) < 0) {
                zmq_msg_close(&message);
                return std::nullopt;
            }
            frames.emplace_back(
                static_cast<const char*>(zmq_msg_data(&message)),
                zmq_msg_size(&message));
            const bool more = zmq_msg_more(&message);
            zmq_msg_close(&message);
            if (!more) break;
        }
        if (frames.size() != 3 || frames[1].size() != 8) return std::nullopt;
        Batch batch;
        std::memcpy(&batch.sequence, frames[1].data(), 8);
        batch.sequence = be64toh(batch.sequence);
        auto payload = msgpack::unpack(frames[2].data(), frames[2].size());
        using Fields = std::map<std::string, msgpack::object>;
        auto envelope =
            payload.get()
                .as<std::tuple<int64_t, std::vector<Fields>, uint32_t>>();
        for (const auto& fields : std::get<1>(envelope)) {
            auto text = [&fields](const char* name) {
                const auto it = fields.find(name);
                return it == fields.end() || it->second.is_nil()
                           ? std::string{}
                           : it->second.as<std::string>();
            };
            batch.events.push_back({fields.at("event_id").as<uint64_t>(),
                                    text("event_type"), text("object_key"),
                                    text("tenant_id"), text("medium"),
                                    text("group_id"), text("session_id")});
        }
        return batch;
    }

   private:
    void* context_ = nullptr;
    void* socket_ = nullptr;
};

KvEventConfig Config(std::optional<uint32_t> timeout_us = std::nullopt) {
    static std::atomic<unsigned> next{0};
    KvEventConfig config;
    config.enabled = true;
    config.backend_id = "batching-test";
    config.bind_endpoint = "ipc:///tmp/mooncake-kv-batch-" +
                           std::to_string(getpid()) + "-" +
                           std::to_string(next.fetch_add(1));
    if (timeout_us) config.removal_batch_timeout_us = *timeout_us;
    return config;
}

TEST(KvEventPublisherBatchingTest, PacedRemovalsFlushWhenFull) {
    auto config = Config(5000000);
    KvEventPublisher publisher(config);
    ASSERT_EQ(ErrorCode::OK, publisher.Start());
    Subscriber subscriber;
    ASSERT_TRUE(subscriber.Connect(config.bind_endpoint));
    std::jthread producer([&] {
        for (size_t i = 0; i < 64; ++i) {
            publisher.PublishTransition(std::to_string(i), "tenant-a", "g", "",
                                        KvEventPublisher::kMediumCpu, 0);
            std::this_thread::sleep_for(std::chrono::microseconds(100));
        }
    });
    const auto batch = subscriber.Receive();
    ASSERT_TRUE(batch);
    ASSERT_EQ(batch->events.size(), 64u);
    EXPECT_EQ(batch->sequence, 1u);
    for (size_t i = 0; i < 64; ++i) {
        const auto& event = batch->events[i];
        EXPECT_EQ(event.id, i + 1);
        EXPECT_EQ(event.key, std::to_string(i));
        EXPECT_EQ(event.type, "removed");
        EXPECT_EQ(event.tenant, "tenant-a");
        EXPECT_EQ(event.medium, "cpu");
        EXPECT_EQ(event.group, "g");
    }
}

TEST(KvEventPublisherBatchingTest, PartialRemovalBatchFlushesAtDeadline) {
    const auto config = Config();
    KvEventPublisher publisher(config);
    ASSERT_EQ(ErrorCode::OK, publisher.Start());
    Subscriber subscriber;
    ASSERT_TRUE(subscriber.Connect(config.bind_endpoint));
    publisher.PublishTransition("a", "", "", "", KvEventPublisher::kMediumDisk,
                                0);
    const auto batch = subscriber.Receive();
    ASSERT_TRUE(batch);
    ASSERT_EQ(batch->events.size(), 1u);
    EXPECT_EQ(batch->events[0].key, "a");
    EXPECT_EQ(batch->events[0].medium, "disk");
}

TEST(KvEventPublisherBatchingTest, ContinuousArrivalsDoNotResetDeadline) {
    const auto config = Config(20000);
    KvEventPublisher publisher(config);
    ASSERT_EQ(ErrorCode::OK, publisher.Start());
    Subscriber subscriber;
    ASSERT_TRUE(subscriber.Connect(config.bind_endpoint));
    std::jthread producer([&] {
        for (unsigned i = 0; i < 100; ++i) {
            publisher.PublishTransition(std::to_string(i), "", "", "",
                                        KvEventPublisher::kMediumCpu, 0);
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
    });
    const auto batch = subscriber.Receive();
    ASSERT_TRUE(batch);
    EXPECT_GT(batch->events.size(), 1u);
    EXPECT_LT(batch->events.size(), 64u);
}

TEST(KvEventPublisherBatchingTest, StoresAndClearsFlushAndKeepMutationOrder) {
    const auto config = Config(5000000);
    KvEventPublisher publisher(config);
    ASSERT_EQ(ErrorCode::OK, publisher.Start());
    Subscriber subscriber;
    ASSERT_TRUE(subscriber.Connect(config.bind_endpoint));
    publisher.PublishTransition("a", "tenant-a", "", "",
                                KvEventPublisher::kMediumCpu, 0);
    publisher.PublishTransition("a", "tenant-a", "", "new-a", 0,
                                KvEventPublisher::kMediumCpu);
    publisher.PublishCleared("tenant-a");
    publisher.PublishTransition("b", "tenant-b", "", "",
                                KvEventPublisher::kMediumDisk, 0);
    publisher.PublishTransition("b", "tenant-b", "", "new-b", 0,
                                KvEventPublisher::kMediumDisk);
    const std::vector<std::string> types{"removed", "stored", "cleared",
                                         "removed", "stored"};
    const std::vector<std::string> keys{"a", "a", "", "b", "b"};
    size_t seen = 0;
    uint64_t sequence = 0;
    while (seen < types.size()) {
        const auto batch = subscriber.Receive();
        ASSERT_TRUE(batch);
        EXPECT_EQ(batch->sequence, ++sequence);
        for (const auto& event : batch->events) {
            ASSERT_LT(seen, types.size());
            EXPECT_EQ(event.id, seen + 1);
            EXPECT_EQ(event.type, types[seen]);
            EXPECT_EQ(event.key, keys[seen]);
            EXPECT_EQ(event.tenant, seen < 3 ? "tenant-a" : "tenant-b");
            if (seen == 1) {
                EXPECT_EQ(event.session, "new-a");
            }
            if (seen == 4) {
                EXPECT_EQ(event.session, "new-b");
            }
            ++seen;
        }
    }
}

TEST(KvEventPublisherBatchingTest, StoreAloneDoesNotWaitForRemovalDeadline) {
    const auto config = Config(5000000);
    KvEventPublisher publisher(config);
    ASSERT_EQ(ErrorCode::OK, publisher.Start());
    Subscriber subscriber;
    ASSERT_TRUE(subscriber.Connect(config.bind_endpoint));
    publisher.PublishTransition("a", "", "", "", 0,
                                KvEventPublisher::kMediumCpu);
    const auto batch = subscriber.Receive();
    ASSERT_TRUE(batch);
    ASSERT_EQ(batch->events.size(), 1u);
    EXPECT_EQ(batch->events[0].type, "stored");
}

TEST(KvEventPublisherBatchingTest, ZeroTimeoutKeepsImmediatePartialFlush) {
    const auto config = Config(0);
    KvEventPublisher publisher(config);
    ASSERT_EQ(ErrorCode::OK, publisher.Start());
    Subscriber subscriber;
    ASSERT_TRUE(subscriber.Connect(config.bind_endpoint));
    publisher.PublishTransition("a", "", "", "", KvEventPublisher::kMediumCpu,
                                0);
    ASSERT_TRUE(subscriber.Receive());
}

TEST(KvEventPublisherBatchingTest, ShutdownInterruptsRemovalDeadline) {
    const auto config = Config(5000000);
    auto publisher = std::make_unique<KvEventPublisher>(config);
    ASSERT_EQ(ErrorCode::OK, publisher->Start());
    publisher->PublishTransition("a", "", "", "", KvEventPublisher::kMediumCpu,
                                 0);
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    const auto before = Clock::now();
    publisher.reset();
    EXPECT_LT(Clock::now() - before, std::chrono::seconds(1));
}

TEST(KvEventPublisherBatchingTest, ConfiguredTimeoutIsHonouredOverDefault) {
    // The window is configuration, not a constant: a value far above the
    // default must be the one the worker actually waits on.
    const auto config = Config(400000);  // 400ms, far above the 100us default
    KvEventPublisher publisher(config);
    Subscriber subscriber;
    ASSERT_TRUE(subscriber.Connect(config.bind_endpoint));
    const auto start = Clock::now();
    publisher.PublishRemoved("paced", "cpu");
    const auto batch = subscriber.Receive();
    const auto elapsed = Clock::now() - start;
    ASSERT_TRUE(batch);
    ASSERT_EQ(batch->events.size(), 1u);
    EXPECT_GE(elapsed, std::chrono::milliseconds(300));
    EXPECT_LT(elapsed, std::chrono::seconds(2));
}

TEST(KvEventPublisherBatchingTest,
     OverflowDuringCoalescingStillLeavesSequenceGap) {
    // The subscriber guide promises every queue-overflow drop reserves its
    // sequence number. Delaying removals must not make that loss silent.
    auto config = Config(1000000);  // 1s window keeps the worker parked
    config.queue_capacity = 16;
    auto publisher = std::make_unique<KvEventPublisher>(config);
    Subscriber subscriber;
    ASSERT_TRUE(subscriber.Connect(config.bind_endpoint));

    // Baseline batch so the subscriber has a sequence number to compare
    // against.
    publisher->PublishCleared();
    const auto baseline = subscriber.Receive();
    ASSERT_TRUE(baseline);
    ASSERT_EQ(baseline->sequence, 1u);

    publisher->PublishRemoved("seed", "cpu");
    std::this_thread::sleep_for(std::chrono::milliseconds(60));
    for (int i = 0; i < 200; ++i) {
        publisher->PublishRemoved("k" + std::to_string(i), "cpu");
    }
    publisher->PublishCleared();

    // The control event ends the coalescing window, so one further batch
    // carries the surviving removals and the reserved sequence gap.
    const auto next = subscriber.Receive();
    ASSERT_TRUE(next);
    const auto stats = publisher->GetStats();
    ASSERT_GT(stats.dropped_events, 0u);
    EXPECT_EQ(next->sequence - baseline->sequence - 1, stats.dropped_events);
}

}  // namespace
}  // namespace mooncake

#endif  // MOONCAKE_ENABLE_KV_EVENTS
