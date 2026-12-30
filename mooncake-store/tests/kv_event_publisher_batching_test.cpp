#include <gtest/gtest.h>

#include "kv_event/kv_event_publisher.h"

#if defined(MOONCAKE_ENABLE_KV_EVENTS) && MOONCAKE_ENABLE_KV_EVENTS

#include <msgpack.hpp>
#include <zmq.h>

#include <atomic>
#include <chrono>
#include <cstring>
#include <endian.h>
#include <initializer_list>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <tuple>
#include <unistd.h>
#include <vector>

namespace mooncake {

class KvEventPublisherTestPeer {
   public:
    static void* Context(KvEventPublisher& publisher) {
        return publisher.zmq_context_;
    }

    // Put a deterministic burst in one dequeue, with "" denoting a clear.
    static void Burst(KvEventPublisher& publisher,
                      const std::vector<std::string>& keys) {
        using Kind = KvEventPublisher::EventKind;
        {
            std::lock_guard lock(publisher.queue_mutex_);
            for (const auto& key : keys) {
                publisher.PushEventLocked(
                    {key.empty() ? Kind::kCleared : Kind::kRemoved, key,
                     key.empty() ? "" : "cpu", "tenant", ""});
            }
        }
        publisher.queue_cv_.notify_one();
    }
};

namespace {

using Clock = std::chrono::steady_clock;

struct Event {
    uint64_t id;
    std::string type, key, tenant, medium, group, session;
};

struct Batch {
    std::string topic;
    uint64_t epoch{}, local{}, control{};
    uint64_t sequence;
    std::vector<Event> events;
};

class Subscriber {
   public:
    ~Subscriber() {
        if (socket_) zmq_close(socket_);
        if (context_) zmq_ctx_term(context_);
    }

    bool Subscribe(KvEventPublisher& publisher, const std::string& endpoint,
                   const std::string& prefix) {
        socket_ =
            zmq_socket(KvEventPublisherTestPeer::Context(publisher), ZMQ_SUB);
        const int timeout = 2000;
        return socket_ &&
               zmq_setsockopt(socket_, ZMQ_RCVTIMEO, &timeout,
                              sizeof(timeout)) == 0 &&
               zmq_setsockopt(socket_, ZMQ_SUBSCRIBE, "\0", 1) == 0 &&
               AddPrefix(prefix) && zmq_connect(socket_, endpoint.c_str()) == 0;
    }

    bool AddPrefix(const std::string& prefix) {
        return zmq_setsockopt(socket_, ZMQ_SUBSCRIBE, prefix.data(),
                              prefix.size()) == 0;
    }

    bool Unsubscribe(const std::string& prefix) {
        return zmq_setsockopt(socket_, ZMQ_UNSUBSCRIBE, prefix.data(),
                              prefix.size()) == 0;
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
        batch.topic = frames[0];
        std::memcpy(&batch.sequence, frames[1].data(), 8);
        batch.sequence = be64toh(batch.sequence);
        auto payload = msgpack::unpack(frames[2].data(), frames[2].size());
        using Fields = std::map<std::string, msgpack::object>;
        auto envelope =
            payload.get()
                .as<std::tuple<int64_t, std::vector<Fields>, uint32_t>>();
        for (const auto& fields : std::get<1>(envelope)) {
            if (batch.events.empty()) {
                auto read = [&](const char* field) -> uint64_t {
                    auto it = fields.find(field);
                    return it == fields.end() ? 0 : it->second.as<uint64_t>();
                };
                batch.epoch = read("topic_epoch");
                batch.local = read("topic_sequence");
                batch.control = read("control_sequence");
            }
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
    EXPECT_TRUE(batch->topic.empty());
    EXPECT_EQ(publisher.GetStats().active_topics, 0u);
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
    Subscriber subscriber;
    ASSERT_TRUE(subscriber.Connect(config.bind_endpoint));
    publisher.PublishTransition("a", "", "", "", KvEventPublisher::kMediumCpu,
                                0);
    ASSERT_TRUE(subscriber.Receive());
}

TEST(KvEventPublisherBatchingTest, ShutdownInterruptsRemovalDeadline) {
    const auto config = Config(5000000);
    auto publisher = std::make_unique<KvEventPublisher>(config);
    publisher->PublishTransition("a", "", "", "", KvEventPublisher::kMediumCpu,
                                 0);
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    const auto before = Clock::now();
    publisher.reset();
    EXPECT_LT(Clock::now() - before, std::chrono::seconds(1));
}

KvEventConfig TopicConfig() {
    auto config = Config(0);
    config.bind_endpoint = "inproc://events";
    return config;
}

template <typename Predicate>
bool Await(KvEventPublisher& publisher, Predicate ready) {
    auto end = Clock::now() + std::chrono::seconds(2);
    do {
        if (ready(publisher.GetStats())) return true;
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    } while (Clock::now() < end);
    return false;
}

TEST(KvEventTopicsTest, PrefixesScaleAndLastDisconnectRestoresWildcardBatch) {
    const auto config = TopicConfig();
    KvEventPublisher pub(config);
    Subscriber all;
    ASSERT_TRUE(all.Subscribe(pub, config.bind_endpoint, ""));
    auto wildcard = [&](uint64_t seq) {
        KvEventPublisherTestPeer::Burst(pub, {"p0/a", "", "p299/b"});
        auto batch = all.Receive();
        ASSERT_TRUE(batch);
        EXPECT_TRUE(batch->topic.empty());
        EXPECT_EQ(batch->sequence, seq);
        ASSERT_EQ(batch->events.size(), 3u);
        EXPECT_EQ(batch->events[1].type, "cleared");
    };
    wildcard(1);
    {
        Subscriber filtered;
        ASSERT_TRUE(filtered.Subscribe(pub, config.bind_endpoint, "p0/"));
        for (int i = 1; i < 300; ++i)
            ASSERT_TRUE(filtered.AddPrefix("p" + std::to_string(i) + "/"));
        ASSERT_TRUE(
            Await(pub, [](const auto& s) { return s.active_topics == 300; }));
        KvEventPublisherTestPeer::Burst(pub, {"p299/key"});
        auto data = filtered.Receive(), copy = all.Receive();
        ASSERT_TRUE(data && copy);
        EXPECT_EQ(data->topic, "p299/");
        EXPECT_EQ(data->local, 1u);
        EXPECT_EQ(data->sequence, 2u);
        EXPECT_EQ(copy->sequence, data->sequence);
        auto stats = pub.GetStats("p299/");
        EXPECT_EQ(stats.topic.epoch, data->epoch);
        EXPECT_EQ(stats.topic.sequence, data->local);
    }
    ASSERT_TRUE(Await(pub, [](const auto& s) { return s.active_topics == 0; }));
    EXPECT_EQ(pub.GetStats("p299/").topic.epoch, 0u);
    wildcard(3);
}

TEST(KvEventTopicsTest, OneEndpointBatchesPrefixesAndDeliversEachEventOnce) {
    auto config = TopicConfig();
    KvEventPublisher pub(config);
    Subscriber all, a, b;
    ASSERT_TRUE(all.Subscribe(pub, config.bind_endpoint, ""));
    ASSERT_TRUE(a.Subscribe(pub, config.bind_endpoint, "a/"));
    ASSERT_TRUE(b.Subscribe(pub, config.bind_endpoint, "b:"));
    ASSERT_TRUE(Await(pub, [](const auto& s) { return s.active_topics == 2; }));
    std::vector<std::string> keys;
    for (int i = 0; i < 64; ++i)
        keys.push_back((i % 2 ? "b:" : "a/") + std::to_string(i));
    KvEventPublisherTestPeer::Burst(pub, keys);
    auto left = a.Receive(), right = b.Receive();
    ASSERT_TRUE(left && right);
    EXPECT_EQ(left->topic, "a/");
    EXPECT_EQ(right->topic, "b:");
    EXPECT_EQ(left->local, 1u);
    EXPECT_EQ(right->local, 1u);
    EXPECT_NE(left->sequence, right->sequence);
    ASSERT_EQ(left->events.size(), 32u);
    ASSERT_EQ(right->events.size(), 32u);
    for (size_t i = 0; i < 32; ++i) {
        EXPECT_EQ(left->events[i].key, keys[2 * i]);
        EXPECT_EQ(right->events[i].key, keys[2 * i + 1]);
    }
    for (uint64_t seq = 1; seq <= 2; ++seq) {
        auto copy = all.Receive();
        ASSERT_TRUE(copy);
        EXPECT_EQ(copy->sequence, seq);
        EXPECT_EQ(copy->topic, seq == left->sequence ? "a/" : "b:");
        EXPECT_EQ(copy->events.size(), 32u);
    }
    pub.PublishTransition("unclaimed", "", "", "", 0,
                          KvEventPublisher::kMediumCpu);
    auto fallback = all.Receive();
    ASSERT_TRUE(fallback);
    EXPECT_TRUE(fallback->topic.empty());
    EXPECT_EQ(fallback->sequence, 3u);
    pub.PublishTransition("a/x", "", "group", "session", 0,
                          KvEventPublisher::kMediumCpu);
    auto next = a.Receive();
    ASSERT_TRUE(next);
    EXPECT_EQ(next->sequence, 4u);
    EXPECT_EQ(next->local, 2u);
    EXPECT_EQ(next->epoch, left->epoch);
    ASSERT_EQ(next->events.size(), 1u);
    EXPECT_EQ(next->events[0].group, "group");
    EXPECT_EQ(next->events[0].session, "session");
    EXPECT_TRUE(
        Await(pub, [](const auto& s) { return s.published_events == 66; }));
}

TEST(KvEventTopicsTest, ClearSeparatesBatchesAndAlsoReachesIdleSubscribers) {
    auto config = TopicConfig();
    KvEventPublisher pub(config);
    Subscriber a, idle;
    ASSERT_TRUE(a.Subscribe(pub, config.bind_endpoint, "active"));
    ASSERT_TRUE(idle.Subscribe(pub, config.bind_endpoint, "idle"));
    ASSERT_TRUE(Await(pub, [](const auto& s) { return s.active_topics == 2; }));
    KvEventPublisherTestPeer::Burst(pub, {"active-1", "", "active-2"});
    auto before = a.Receive(), clear = a.Receive(), after = a.Receive();
    auto other = idle.Receive();
    ASSERT_TRUE(before && clear && after && other);
    EXPECT_EQ(before->control, 0u);
    EXPECT_EQ(before->local, 1u);
    EXPECT_EQ(clear->sequence, 2u);
    EXPECT_EQ(clear->topic, std::string(1, '\0'));
    EXPECT_EQ(clear->control, 1u);
    EXPECT_EQ(other->sequence, clear->sequence);
    ASSERT_EQ(other->events.size(), 1u);
    EXPECT_EQ(other->events[0].type, "cleared");
    EXPECT_EQ(other->events[0].tenant, "tenant");
    EXPECT_EQ(after->sequence, 3u);
    EXPECT_EQ(after->local, 2u);
    EXPECT_EQ(after->control, 1u);
}

TEST(KvEventTopicsTest, QueueLossInvalidatesEvenIfTheDroppedKeyIsIdle) {
    auto config = TopicConfig();
    config.queue_capacity = 1;
    KvEventPublisher pub(config);
    Subscriber a, b;
    ASSERT_TRUE(a.Subscribe(pub, config.bind_endpoint, "a"));
    ASSERT_TRUE(b.Subscribe(pub, config.bind_endpoint, "b"));
    ASSERT_TRUE(Await(pub, [](const auto& s) { return s.active_topics == 2; }));
    KvEventPublisherTestPeer::Burst(pub, {"a1", "", "b1"});
    auto marker = a.Receive(), other = b.Receive(), kept = b.Receive();
    ASSERT_TRUE(marker && other && kept);
    EXPECT_TRUE(marker->events.empty());
    EXPECT_EQ(marker->sequence, 3u);
    EXPECT_EQ(other->sequence, marker->sequence);
    EXPECT_EQ(kept->control, 1u);
    EXPECT_EQ(kept->sequence, 4u);
    EXPECT_EQ(pub.GetStats().dropped_events, 2u);
    EXPECT_EQ(pub.GetStats().control_sequence, 1u);
}

TEST(KvEventTopicsTest, SharedPrefixRetiresOnlyAfterLastUnsubscribe) {
    auto config = TopicConfig();
    KvEventPublisher pub(config);
    Subscriber first, second;
    ASSERT_TRUE(first.Subscribe(pub, config.bind_endpoint, "shared"));
    ASSERT_TRUE(second.Subscribe(pub, config.bind_endpoint, "shared"));
    ASSERT_TRUE(Await(pub, [](const auto& s) { return s.active_topics == 1; }));
    KvEventPublisherTestPeer::Burst(pub, {"shared-1"});
    auto a = first.Receive(), b = second.Receive();
    ASSERT_TRUE(a && b);
    EXPECT_EQ(a->epoch, b->epoch);
    EXPECT_NE(a->epoch, 0u);
    ASSERT_TRUE(first.Unsubscribe("shared"));
    KvEventPublisherTestPeer::Burst(pub, {"shared-2"});
    auto next = second.Receive();
    ASSERT_TRUE(next);
    EXPECT_EQ(next->local, 2u);
    EXPECT_EQ(next->epoch, b->epoch);
    ASSERT_TRUE(second.Unsubscribe("shared"));
    ASSERT_TRUE(Await(pub, [](const auto& s) { return s.active_topics == 0; }));
    Subscriber again;
    ASSERT_TRUE(again.Subscribe(pub, config.bind_endpoint, "shared"));
    ASSERT_TRUE(Await(pub, [](const auto& s) { return s.active_topics == 1; }));
    auto cursor = pub.GetStats("shared");
    EXPECT_NE(cursor.topic.epoch, 0u);
    EXPECT_NE(cursor.topic.epoch, b->epoch);
    EXPECT_EQ(cursor.topic.sequence, 0u);
}

TEST(KvEventTopicsTest,
     LongestPrefixPublishesOnceAndFallsBackAfterUnsubscribe) {
    auto config = TopicConfig();
    KvEventPublisher pub(config);
    Subscriber parent, child, leaf;
    const std::string deep = "model/v4/" + std::string(1024, 'a');
    ASSERT_TRUE(child.Subscribe(pub, config.bind_endpoint, "model/v4/"));
    ASSERT_TRUE(parent.Subscribe(pub, config.bind_endpoint, "model/"));
    ASSERT_TRUE(leaf.Subscribe(pub, config.bind_endpoint, deep));
    ASSERT_TRUE(Await(pub, [](const auto& s) { return s.active_topics == 3; }));

    // The immediate predecessor of each "z" key is a non-matching child.
    auto check = [&](const std::string& key, const std::string& topic,
                     uint64_t local,
                     std::initializer_list<Subscriber*> readers) {
        KvEventPublisherTestPeer::Burst(pub, {key});
        const auto cursor = pub.GetStats(topic);
        for (auto* reader : readers) {
            auto batch = reader->Receive();
            ASSERT_TRUE(batch);
            EXPECT_EQ(batch->topic, topic);
            EXPECT_EQ(batch->epoch, cursor.topic.epoch);
            EXPECT_EQ(batch->local, local);
            ASSERT_EQ(batch->events.size(), 1u);
            EXPECT_EQ(batch->events[0].key, key);
        }
    };
    check("model/z", "model/", 1, {&parent});
    check("model/v4/z", "model/v4/", 1, {&parent, &child});
    check(deep, deep, 1, {&parent, &child, &leaf});
    ASSERT_TRUE(leaf.Unsubscribe(deep));
    ASSERT_TRUE(Await(pub, [](const auto& s) { return s.active_topics == 2; }));
    check(deep + "/key", "model/v4/", 2, {&parent, &child});
    ASSERT_TRUE(child.Unsubscribe("model/v4/"));
    ASSERT_TRUE(Await(pub, [](const auto& s) { return s.active_topics == 1; }));
    check(deep, "model/", 2, {&parent});
    EXPECT_TRUE(
        Await(pub, [](const auto& s) { return s.published_events == 5; }));
}

}  // namespace
}  // namespace mooncake

#endif  // MOONCAKE_ENABLE_KV_EVENTS
