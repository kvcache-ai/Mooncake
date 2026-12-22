#include <gtest/gtest.h>

#include "kv_event/kv_event_publisher.h"

#if defined(MOONCAKE_ENABLE_KV_EVENTS) && MOONCAKE_ENABLE_KV_EVENTS

#include <msgpack.hpp>
#include <zmq.h>

#include <atomic>
#include <chrono>
#include <initializer_list>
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

class KvEventPublisherTestPeer {
   public:
    static void* Context(KvEventPublisher& publisher) {
        return publisher.zmq_context_;
    }

    // Submit a whole burst under one lock for deterministic queue overflow.
    // With no removals, the first event is a tenant clear.
    static void ClearOrRemoveThenStore(
        KvEventPublisher& publisher, const std::string& store,
        const std::vector<std::string>& removals = {}) {
        using Kind = KvEventPublisher::EventKind;
        {
            std::lock_guard lock(publisher.queue_mutex_);
            if (removals.empty())
                publisher.PushEventLocked(
                    {Kind::kCleared, "", "", "tenant", ""});
            for (const auto& key : removals)
                publisher.PushEventLocked(
                    {Kind::kRemoved, key, "cpu", "tenant", ""});
            publisher.PushEventLocked(
                {Kind::kStored, store, "cpu", "tenant", ""});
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
    std::string topic, payload;
    uint64_t sequence;
    std::vector<Event> events;
};

class Subscriber {
   public:
    ~Subscriber() {
        if (socket_) zmq_close(socket_);
        if (context_) zmq_ctx_term(context_);
    }

    // Inproc shares the publisher context and installs subscriptions on
    // connect, so the first sequence can be checked without startup sleeps.
    bool Subscribe(KvEventPublisher& publisher, const std::string& endpoint,
                   const std::string& topic) {
        socket_ =
            zmq_socket(KvEventPublisherTestPeer::Context(publisher), ZMQ_SUB);
        const int timeout = 2000;
        return socket_ &&
               zmq_setsockopt(socket_, ZMQ_RCVTIMEO, &timeout,
                              sizeof(timeout)) == 0 &&
               zmq_setsockopt(socket_, ZMQ_SUBSCRIBE, topic.data(),
                              topic.size()) == 0 &&
               zmq_connect(socket_, endpoint.c_str()) == 0;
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
        batch.payload = frames[2];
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
    auto config = Config(5000000);
    config.bind_endpoint = "inproc://legacy";
    config.topic_bind_endpoint = "inproc://topics";
    return config;
}

std::string Topic(const std::string& prefix) {
    return "sglang-hicache:" + prefix + '\0';
}

std::string Page(const std::string& prefix) {
    return prefix + "_" + std::string(64, 'f');
}

TEST(KvEventTopicsTest, MixedRemovalBatchAndClearPreserveLegacyOrder) {
    const auto config = TopicConfig();
    KvEventPublisher publisher(config);
    ASSERT_TRUE(publisher.GetStats().topics_enabled);
    Subscriber legacy, a, ab, model, dynamic;
    ASSERT_TRUE(legacy.Subscribe(publisher, config.bind_endpoint, ""));
    ASSERT_TRUE(a.Subscribe(publisher, config.topic_bind_endpoint, Topic("a")));
    ASSERT_TRUE(
        ab.Subscribe(publisher, config.topic_bind_endpoint, Topic("ab")));
    ASSERT_TRUE(model.Subscribe(publisher, config.topic_bind_endpoint,
                                Topic("a_b_Model_X")));
    ASSERT_TRUE(dynamic.Subscribe(publisher, config.topic_bind_endpoint,
                                  Topic("模型")));

    auto remove = [&](const std::string& key, const std::string& group = "") {
        publisher.PublishTransition(key, "tenant", group, "",
                                    KvEventPublisher::kMediumCpu, 0);
    };
    remove(Page("ab") + "_0_v");
    remove(Page("a") + "__k");
    remove("a_ordinary_key");
    remove(Page("a_b_Model_X") + "_1_k",
           "sglang-hicache:" + Page("a_b_Model_X"));
    remove(Page("ab") + "_0_k");
    remove(std::string(64, 'a') + "_0_v");
    remove(Page("a_b_Unknown") + "_0_k");
    remove(Page("a") + "_0_k", "non-sglang");
    remove(Page("模型") + "_0_k");
    remove(Page("ab") + "_0_k", "sglang-hicache:" + Page("a"));
    remove(Page("a") + "_1_indexer");
    publisher.PublishCleared("tenant");

    auto all = legacy.Receive();
    ASSERT_TRUE(all);
    EXPECT_TRUE(all->topic.empty());
    EXPECT_EQ(all->sequence, 1u);
    ASSERT_EQ(all->events.size(), 12u);
    auto check = [&](Subscriber& subscriber, const std::string& tag,
                     std::vector<uint64_t> ids) {
        auto batch = subscriber.Receive();
        ASSERT_TRUE(batch);
        EXPECT_EQ(batch->topic, Topic(tag));
        EXPECT_EQ(batch->sequence, 1u);
        ASSERT_EQ(batch->events.size(), ids.size());
        for (size_t i = 0; i < ids.size(); ++i) {
            EXPECT_EQ(batch->events[i].id, ids[i]);
            EXPECT_EQ(batch->events[i].key, all->events[ids[i] - 1].key);
            EXPECT_EQ(batch->events[i].type,
                      ids[i] == all->events.size() ? "cleared" : "removed");
            EXPECT_EQ(batch->events[i].tenant, "tenant");
        }
    };
    check(a, "a", {2, 11, 12});
    check(ab, "ab", {1, 5, 12});
    check(model, "a_b_Model_X", {4, 12});
    check(dynamic, "模型", {9, 12});

    publisher.PublishTransition(Page("a") + "__k", "tenant", "", "session",
                                KvEventPublisher::kMediumCpu,
                                KvEventPublisher::kMediumDisk);
    auto update = a.Receive();
    ASSERT_TRUE(update);
    EXPECT_EQ(update->sequence, 2u);
    ASSERT_EQ(update->events.size(), 2u);
    EXPECT_EQ(update->events[0].type, "removed");
    EXPECT_EQ(update->events[1].type, "stored");
    EXPECT_EQ(update->events[1].medium, "disk");
    EXPECT_EQ(update->events[1].session, "session");
}

TEST(KvEventTopicsTest, OverflowOnlySkipsAffectedSequences) {
    auto config = TopicConfig();
    config.queue_capacity = 1;
    KvEventPublisher publisher(config);
    Subscriber a, ab, legacy;
    ASSERT_TRUE(a.Subscribe(publisher, config.topic_bind_endpoint, Topic("a")));
    ASSERT_TRUE(
        ab.Subscribe(publisher, config.topic_bind_endpoint, Topic("ab")));
    ASSERT_TRUE(legacy.Subscribe(publisher, config.bind_endpoint, ""));
    // Both stores enqueue under one lock, so CPU is always evicted.
    publisher.PublishTransition(
        Page("a") + "_0_v", "", "", "", 0,
        KvEventPublisher::kMediumCpu | KvEventPublisher::kMediumDisk);
    auto first = a.Receive();
    ASSERT_TRUE(first);
    EXPECT_EQ(first->sequence, 2u);
    ASSERT_EQ(first->events.size(), 1u);
    EXPECT_EQ(first->events[0].medium, "disk");
    auto original = legacy.Receive();
    ASSERT_TRUE(original);
    EXPECT_EQ(original->sequence, 2u);
    EXPECT_EQ(first->payload, original->payload);

    publisher.PublishTransition(Page("ab") + "__k", "", "", "", 0,
                                KvEventPublisher::kMediumCpu);
    auto other = ab.Receive();
    ASSERT_TRUE(other);
    EXPECT_EQ(other->sequence, 1u);

    KvEventPublisherTestPeer::ClearOrRemoveThenStore(publisher,
                                                     Page("a") + "_0_v");
    auto after_loss = a.Receive();
    ASSERT_TRUE(after_loss);
    EXPECT_EQ(after_loss->sequence, 4u);
    ASSERT_EQ(after_loss->events.size(), 1u);
    EXPECT_EQ(after_loss->events.front().type, "stored");
    // ab has no traffic. It must learn about the lost clear immediately.
    auto idle = ab.Receive();
    ASSERT_TRUE(idle);
    EXPECT_EQ(idle->sequence, 3u);
    EXPECT_TRUE(idle->events.empty());
    publisher.PublishCleared("tenant");
    auto clear = ab.Receive();
    ASSERT_TRUE(clear);
    EXPECT_EQ(clear->sequence, 4u);
    ASSERT_EQ(clear->events.size(), 1u);
    EXPECT_EQ(clear->events[0].type, "cleared");
    EXPECT_EQ(publisher.GetStats().dropped_events, 2u);
}

TEST(KvEventTopicsTest, LostRemovalsNotifyIdlePrefixOnce) {
    constexpr auto cpu = KvEventPublisher::kMediumCpu;
    auto config = TopicConfig();
    config.queue_capacity = 1;
    for (const auto& survivor : {Page("b") + "__k", std::string{}}) {
        KvEventPublisher publisher(config);
        Subscriber a, b, legacy;
        ASSERT_TRUE(
            a.Subscribe(publisher, config.topic_bind_endpoint, Topic("a")));
        ASSERT_TRUE(
            b.Subscribe(publisher, config.topic_bind_endpoint, Topic("b")));
        ASSERT_TRUE(legacy.Subscribe(publisher, config.bind_endpoint, ""));
        const auto key = Page("a") + "_cp0_pp0_swa";
        publisher.PublishTransition(key, "tenant",
                                    "sglang-hicache:" + Page("a"), "", 0, cpu);
        ASSERT_TRUE(a.Receive());
        ASSERT_TRUE(legacy.Receive());
        KvEventPublisherTestPeer::ClearOrRemoveThenStore(
            publisher, survivor, {key, key, Page("a") + "_1_indexer"});
        auto gap = a.Receive();
        ASSERT_TRUE(gap);
        EXPECT_TRUE(gap->events.empty());
        EXPECT_EQ(gap->sequence, 5u);
        if (!survivor.empty()) {
            auto other = b.Receive();
            ASSERT_TRUE(other);
            EXPECT_EQ(other->sequence, 1u);
            EXPECT_EQ(other->events.size(), 1u);
        }
        publisher.PublishTransition(key, "tenant", "", "", 0, cpu);
        auto next = a.Receive();
        ASSERT_TRUE(next);
        EXPECT_EQ(next->sequence, 6u);
        EXPECT_EQ(next->events.size(), 1u);
        auto global = legacy.Receive();
        ASSERT_TRUE(global);
        EXPECT_EQ(global->sequence, 5u);
        ASSERT_EQ(global->events.size(), 1u);
        EXPECT_EQ(global->events.front().key,
                  survivor.empty() ? key : survivor);
    }
}

void CheckPhysicalKeys(std::initializer_list<const char*> suffixes) {
    constexpr auto cpu = KvEventPublisher::kMediumCpu;
    const auto config = TopicConfig();
    const std::string prefix = "prod_deepseek-ai-DeepSeek-V4-Flash";
    const auto page = Page(prefix);
    for (bool grouped : {false, true}) {
        KvEventPublisher publisher(config);
        Subscriber model, legacy;
        ASSERT_TRUE(model.Subscribe(publisher, config.topic_bind_endpoint,
                                    Topic(prefix)));
        ASSERT_TRUE(legacy.Subscribe(publisher, config.bind_endpoint, ""));
        uint64_t sequence = 0;
        for (auto suffix : suffixes) {
            SCOPED_TRACE(suffix);
            publisher.PublishTransition(page + suffix, "tenant",
                                        grouped ? "sglang-hicache:" + page : "",
                                        "", cpu, cpu);
            auto global = legacy.Receive();
            auto part = model.Receive();
            ASSERT_TRUE(global && part);
            ++sequence;
            EXPECT_EQ(part->sequence, sequence);
            EXPECT_EQ(part->payload, global->payload);
            ASSERT_EQ(part->events.size(), 2u);
            EXPECT_EQ(part->events[0].type, "removed");
            EXPECT_EQ(part->events[1].type, "stored");
        }
    }
}

TEST(KvEventTopicsTest, DirectLinkerStoresAndRemovalsUseFullPrefix) {
    CheckPhysicalKeys(
        {"_cp0_pp0_deepseek_v4_c4", "_cp0_pp0_swa", "_tp1_cp0_pp0_k", "_pp0_k",
         "_tpshared_v1_cp0_pp0_k", "_tp2_dcp4r1_pp3_indexer",
         "_tpshared_v1_dcp128r127_cp127_pp127_deepseek_v4_c4_indexer_"
         "scale"});
}

TEST(KvEventTopicsTest, HybridAndUnifiedKeysPreserveStoresAndRemovals) {
    CheckPhysicalKeys({"__swa",
                       "__deepseek_v4_c4",
                       "_0_conv_0",
                       "_1_2_temporal",
                       "_0_draft_v",
                       "__draft_k",
                       "_1_draft_swa_k",
                       "_3_swa_v",
                       "_0_1_window_128_k",
                       "__window",
                       "_dcp0_cp1_2_indexer",
                       "__draft_indexer",
                       "__deepseek_v4_c4_indexer_scale",
                       "__ernie55_mla",
                       "__ernie55_mla_indexer",
                       "__indexer_scale",
                       "__draft_swa",
                       "__deepseek_v4_c128_rope",
                       "__deepseek_v4_c4_state",
                       "__deepseek_v4_c4_indexer_state",
                       "_ukv1-0123456789abcdef_L0-32_H0",
                       "_ukv1-0123456789abcdef_L32-64"});
}

TEST(KvEventTopicsTest, SingleRankSupportsMlaPipelineAndMhaTensorShards) {
    CheckPhysicalKeys({"_0_indexer", "_1_indexer_scale", "_1_draft_indexer",
                       "_0_swa", "_1_draft_swa", "_12_window_128",
                       "_1_deepseek_v4_c4", "_1_deepseek_v4_c4_indexer_scale",
                       "_1_ernie55_mla", "_1_k", "_1_v", "_1_swa_k",
                       "_1_swa_v"});
}

TEST(KvEventTopicsTest, RejectMalformedComponentsAndBoundTheSuffix) {
    const auto config = TopicConfig();
    KvEventPublisher publisher(config);
    Subscriber topics, legacy;
    ASSERT_TRUE(topics.Subscribe(publisher, config.topic_bind_endpoint, ""));
    ASSERT_TRUE(legacy.Subscribe(publisher, config.bind_endpoint, ""));
    const auto page = Page("model");
    auto remove = [&](const std::string& suffix, bool grouped = false) {
        publisher.PublishTransition(page + suffix, "t",
                                    grouped ? "sglang-hicache:" + page : "", "",
                                    KvEventPublisher::kMediumCpu, 0);
    };
    const std::vector<std::string> bad = {
        "__other",
        "__v",
        "_dcp0_cp1_v",
        "_0_1_indexer",
        "_0_1_swa",
        "_0_1_deepseek_v4_c4",
        "_1_indexer_k",
        "_1_indexer_extra",
        "_1_2_3_k",
        "_0_window_k_more",
        "_1_x_k",
        "_0_conv_",
        "_0_conv_2_extra",
        "__window_extra",
        "__deepseek_v4_cX",
        "_ukv1-0123456789abcdeg_L0-32",
        "_ukv1-0123456789abcdef_L0",
        "_ukv1-0123456789abcdef_L0-32_H",
        "_ukv1-0123456789abcdef_L0-32_H1_extra"};
    for (const auto& suffix : bad) remove(suffix);
    remove("_pp0_" + std::string(252, 'x'), true);
    remove("_pp0_" + std::string(124, 'x'), true);
    remove("_pp0_" + std::string(251, 'x'));
    publisher.PublishCleared("t");
    auto all = legacy.Receive();
    auto part = topics.Receive();
    ASSERT_TRUE(all && part);
    EXPECT_EQ(all->events.size(), bad.size() + 4);
    ASSERT_EQ(part->events.size(), 3u);
    EXPECT_EQ(part->events[0].id, bad.size() + 2);
    EXPECT_EQ(part->events[1].id, bad.size() + 3);
}

TEST(KvEventTopicsTest, ConflictingGroupDoesNotOverridePhysicalPrefix) {
    constexpr auto cpu = KvEventPublisher::kMediumCpu;
    const auto config = TopicConfig();
    KvEventPublisher publisher(config);
    Subscriber topics, legacy;
    ASSERT_TRUE(topics.Subscribe(publisher, config.topic_bind_endpoint, ""));
    ASSERT_TRUE(legacy.Subscribe(publisher, config.bind_endpoint, ""));
    const auto nested = Page("a");
    const auto page = Page(nested);
    const auto key = page + "_cp0_pp0_swa";
    publisher.PublishTransition(key, "t", "sglang-hicache:" + nested, "", cpu,
                                0);
    publisher.PublishTransition(page + "_0_k", "t", "sglang-hicache:" + nested,
                                "", cpu, 0);
    publisher.PublishTransition(key, "t", "sglang-hicache:" + page, "", cpu, 0);
    publisher.PublishCleared("t");
    auto all = legacy.Receive();
    auto valid = topics.Receive();
    ASSERT_TRUE(all && valid);
    EXPECT_EQ(all->events.size(), 4u);
    EXPECT_EQ(valid->topic, Topic(nested));
    ASSERT_EQ(valid->events.size(), 2u);
    EXPECT_EQ(valid->events.front().id, 3u);
    EXPECT_EQ(publisher.GetStats().active_topics, 1u);
}

TEST(KvEventTopicsTest, HashInModelNameIsPartOfFullPrefix) {
    auto config = TopicConfig();
    const auto known = Page("a");
    KvEventPublisher publisher(config);
    Subscriber a, nested, legacy;
    ASSERT_TRUE(a.Subscribe(publisher, config.topic_bind_endpoint, Topic("a")));
    ASSERT_TRUE(
        nested.Subscribe(publisher, config.topic_bind_endpoint, Topic(known)));
    ASSERT_TRUE(legacy.Subscribe(publisher, config.bind_endpoint, ""));
    // A model identifier can itself look like a page hash.
    const auto unknown = "a_" + std::string(64, 'b');
    for (const auto& prefix : {unknown, known, std::string("a")}) {
        publisher.PublishTransition(Page(prefix) + "_0_k", "t", "", "",
                                    KvEventPublisher::kMediumCpu, 0);
    }
    publisher.PublishCleared("t");
    auto global = legacy.Receive();
    auto short_tag = a.Receive();
    auto long_tag = nested.Receive();
    ASSERT_TRUE(global && short_tag && long_tag);
    EXPECT_EQ(global->events.size(), 4u);
    ASSERT_EQ(short_tag->events.size(), 2u);
    ASSERT_EQ(long_tag->events.size(), 2u);
    EXPECT_EQ(short_tag->events[0].key, Page("a") + "_0_k");
    EXPECT_EQ(long_tag->events[0].key, Page(known) + "_0_k");
}

TEST(KvEventTopicsTest, IpcAliasCannotReplaceLegacySocket) {
    auto config = Config();
    config.topic_bind_endpoint = config.bind_endpoint;
    config.topic_bind_endpoint.insert(config.topic_bind_endpoint.rfind('/') + 1,
                                      "./");
    KvEventPublisher publisher(config);
    ASSERT_TRUE(publisher.enabled());
    EXPECT_FALSE(publisher.GetStats().topics_enabled);
}

TEST(KvEventTopicsTest, LastRemovalArrivesWithoutAnotherBatch) {
    auto config = TopicConfig();
    config.removal_batch_timeout_us = 0;
    KvEventPublisher publisher(config);
    Subscriber a, legacy;
    ASSERT_TRUE(a.Subscribe(publisher, config.topic_bind_endpoint, Topic("a")));
    ASSERT_TRUE(legacy.Subscribe(publisher, config.bind_endpoint, ""));
    const auto key = Page("a") + "_0_k";
    for (uint64_t i = 1; i <= 4; ++i) {
        const bool remove = i == 4;
        publisher.PublishTransition(key, "t", "", "",
                                    remove ? KvEventPublisher::kMediumCpu : 0,
                                    remove ? 0 : KvEventPublisher::kMediumCpu);
        auto global = legacy.Receive();
        auto batch = a.Receive();
        ASSERT_TRUE(global && batch);
        EXPECT_EQ(batch->sequence, i);
        EXPECT_EQ(batch->payload, global->payload);
        ASSERT_EQ(batch->events.size(), 1u);
        EXPECT_EQ(batch->events.front().type, remove ? "removed" : "stored");
    }
    EXPECT_EQ(publisher.GetStats().dropped_events, 0u);
}

TEST(KvEventTopicsTest, InterleavedPrefixesHaveIndependentSequences) {
    auto config = TopicConfig();
    config.emit_legacy_compat_fields = false;
    config.dp_rank = 3;
    KvEventPublisher publisher(config);
    Subscriber legacy, a;
    ASSERT_TRUE(legacy.Subscribe(publisher, config.bind_endpoint, ""));
    ASSERT_TRUE(a.Subscribe(publisher, config.topic_bind_endpoint, Topic("a")));
    const std::string tags[] = {"a", "ab", "a_b", "模型"};
    for (int i = 0; i < 64; ++i) {
        publisher.PublishTransition(
            Page(tags[i % 4]) + "_" + std::to_string(i) + "_v", "tenant", "",
            "", KvEventPublisher::kMediumDisk, 0);
    }
    auto global = legacy.Receive();
    auto filtered = a.Receive();
    ASSERT_TRUE(global && filtered);
    ASSERT_EQ(global->events.size(), 64u);
    ASSERT_EQ(filtered->events.size(), 16u);
    for (size_t i = 0; i < filtered->events.size(); ++i) {
        EXPECT_EQ(filtered->events[i].key, global->events[4 * i].key);
    }
    RecordProperty("global_bytes",
                   static_cast<int>(global->payload.size() + 8));
    RecordProperty("topic_bytes", static_cast<int>(filtered->payload.size() +
                                                   filtered->topic.size() + 8));
    EXPECT_LT(filtered->payload.size(), global->payload.size());

    for (auto prefix : {"ab", "a_b", "模型", "a_model", "a"}) {
        publisher.PublishTransition(Page(prefix) + "__k", "", "", "", 0,
                                    KvEventPublisher::kMediumCpu);
        ASSERT_TRUE(legacy.Receive());
    }
    auto next = a.Receive();
    ASSERT_TRUE(next);
    EXPECT_EQ(next->sequence, 2u);
    EXPECT_EQ(next->topic, Topic("a"));
    ASSERT_EQ(next->events.size(), 1u);
    EXPECT_EQ(next->events.front().id, 69u);
}

TEST(KvEventTopicsTest, DefaultAndUnboundedQueuesDoNotEnableTopics) {
    auto config = TopicConfig();
    config.queue_capacity = 0;
    KvEventPublisher unbounded(config);
    EXPECT_TRUE(unbounded.enabled());
    EXPECT_FALSE(unbounded.GetStats().topics_enabled);
    config.queue_capacity = 64;
    config.topic_bind_endpoint.clear();
    KvEventPublisher legacy(config);
    EXPECT_TRUE(legacy.enabled());
    EXPECT_FALSE(legacy.GetStats().topics_enabled);
}

TEST(KvEventTopicsTest, OnlyRecognizedPageKeysCreateTopics) {
    auto config = TopicConfig();
    KvEventPublisher publisher(config);
    Subscriber topics, legacy;
    ASSERT_TRUE(topics.Subscribe(publisher, config.topic_bind_endpoint, ""));
    ASSERT_TRUE(legacy.Subscribe(publisher, config.bind_endpoint, ""));
    auto remove = [&](const std::string& key, const std::string& group = "") {
        publisher.PublishTransition(key, "t", group, "",
                                    KvEventPublisher::kMediumCpu, 0);
    };
    for (const auto& prefix : std::vector<std::string>{
             "", std::string("a\0b", 3), "a\xc0\x80", "a\xed\xa0\x80", "a\xe1",
             "a\xf4\x90\x80\x80", std::string(257, 'x')}) {
        remove(Page(prefix) + "_0_k");
    }
    remove(std::string(64, 'a') + "_0_v");
    remove("a_ordinary_key");
    remove(Page("a") + "_garbage");
    remove(Page("a") + "_1_x_k");
    for (auto suffix : {"_cp0_k", "_pp_k", "_tpX_pp0_k", "_tp0_dcp4_pp0_k",
                        "_tpshared_v1_cp0_pp1_", "_pp0_bad/pool"}) {
        remove(Page("a") + suffix);
    }
    remove(Page("a") + "_0_k", "sglang-hicache:" + Page("ab"));
    remove(Page("a") + "_0_k", "other:" + Page("a"));
    remove(Page("a") + "x_0_k");
    const std::string prefix(256, 'x');
    remove(Page(prefix) + "_3_2_v");
    remove(Page(prefix) + "_dcp0_cp1_2_k");
    remove(Page(prefix) + "_0_conv_1", "sglang-hicache:" + Page(prefix));
    publisher.PublishCleared("t");
    auto all = legacy.Receive();
    auto batch = topics.Receive();
    ASSERT_TRUE(all && batch);
    EXPECT_EQ(all->events.size(), 24u);
    EXPECT_EQ(batch->topic, Topic(prefix));
    ASSERT_EQ(batch->events.size(), 4u);
    EXPECT_EQ(batch->events.back().type, "cleared");
}

TEST(KvEventTopicsTest, EvictedPrefixCannotResumeAnOldSequence) {
    auto config = TopicConfig();
    KvEventPublisher publisher(config);
    Subscriber topics;
    ASSERT_TRUE(topics.Subscribe(publisher, config.topic_bind_endpoint, ""));
    auto store = [&](int i) {
        publisher.PublishTransition(Page("t" + std::to_string(i)) + "__k", "t",
                                    "", "", 0, KvEventPublisher::kMediumCpu);
    };
    for (int i = 0; i < 128; ++i) {
        store(i);
        auto first = topics.Receive();
        ASSERT_TRUE(first);
        EXPECT_EQ(first->sequence, 1u);
    }
    store(0);
    auto hot = topics.Receive();
    ASSERT_TRUE(hot);
    EXPECT_EQ(hot->sequence, 2u);
    store(128);
    auto retired = topics.Receive();
    auto added = topics.Receive();
    ASSERT_TRUE(retired && added);
    EXPECT_EQ(retired->topic, Topic("t1"));
    EXPECT_TRUE(retired->events.empty());
    EXPECT_GT(retired->sequence, 2u);
    EXPECT_EQ(added->topic, Topic("t128"));
    store(1);
    auto next_retired = topics.Receive();
    auto resumed = topics.Receive();
    ASSERT_TRUE(next_retired && resumed);
    EXPECT_EQ(next_retired->topic, Topic("t2"));
    EXPECT_EQ(resumed->topic, Topic("t1"));
    EXPECT_GT(resumed->sequence, retired->sequence + 1);
    publisher.PublishCleared("t");
    std::map<std::string, uint64_t> cleared;
    for (int i = 0; i < 128; ++i) {
        auto batch = topics.Receive();
        ASSERT_TRUE(batch);
        ASSERT_EQ(batch->events.size(), 1u);
        EXPECT_EQ(batch->events.front().type, "cleared");
        cleared[batch->topic] = batch->sequence;
    }
    EXPECT_EQ(cleared.size(), 128u);
    EXPECT_FALSE(cleared.contains(Topic("t2")));
    EXPECT_EQ(cleared.at(Topic("t0")), 3u);
    EXPECT_EQ(cleared.at(Topic("t1")), resumed->sequence + 1);
    EXPECT_EQ(publisher.GetStats().active_topics, 128u);
    EXPECT_EQ(publisher.GetStats().topic_evictions, 2u);

    // A clear already queued for the victim must precede its gap marker.
    KvEventPublisherTestPeer::ClearOrRemoveThenStore(publisher,
                                                     Page("new") + "_0_k");
    auto last = topics.Receive();
    auto marker = topics.Receive();
    ASSERT_TRUE(last && marker);
    EXPECT_EQ(last->topic, Topic("t3"));
    ASSERT_EQ(last->events.size(), 1u);
    EXPECT_EQ(last->events.front().type, "cleared");
    EXPECT_EQ(marker->topic, last->topic);
    EXPECT_TRUE(marker->events.empty());
    EXPECT_GT(marker->sequence, last->sequence + 1);
    size_t stores = 0;
    for (int i = 0; i < 128; ++i) {
        auto batch = topics.Receive();
        ASSERT_TRUE(batch);
        ASSERT_EQ(batch->events.size(), 1u);
        if (batch->topic == Topic("new")) {
            ++stores;
            EXPECT_EQ(batch->events.front().type, "stored");
        } else {
            EXPECT_EQ(batch->events.front().type, "cleared");
        }
    }
    EXPECT_EQ(stores, 1u);
}

TEST(KvEventTopicsTest, LostClearAndEvictionShareOneInvalidation) {
    auto config = TopicConfig();
    config.queue_capacity = 1;
    KvEventPublisher publisher(config);
    Subscriber topics;
    ASSERT_TRUE(topics.Subscribe(publisher, config.topic_bind_endpoint, ""));
    for (int i = 0; i < 128; ++i) {
        publisher.PublishTransition(Page(std::to_string(i)) + "__k", "tenant",
                                    "", "", 0, KvEventPublisher::kMediumCpu);
        ASSERT_TRUE(topics.Receive());
    }
    KvEventPublisherTestPeer::ClearOrRemoveThenStore(publisher,
                                                     Page("new") + "__k");
    std::map<std::string, uint64_t> seen;
    for (int i = 0; i < 129; ++i) {
        auto batch = topics.Receive();
        ASSERT_TRUE(batch);
        EXPECT_TRUE(seen.emplace(batch->topic, batch->sequence).second);
        if (batch->topic == Topic("new")) {
            ASSERT_EQ(batch->events.size(), 1u);
            EXPECT_EQ(batch->events.front().type, "stored");
        } else {
            EXPECT_TRUE(batch->events.empty());
            EXPECT_GT(batch->sequence, 2u);
        }
    }
    EXPECT_TRUE(seen.contains(Topic("new")));
    EXPECT_EQ(publisher.GetStats().topic_evictions, 1u);
    publisher.PublishTransition(Page("1") + "__k", "tenant", "", "", 0,
                                KvEventPublisher::kMediumCpu);
    auto next = topics.Receive();
    ASSERT_TRUE(next);
    EXPECT_EQ(next->topic, Topic("1"));
    EXPECT_EQ(next->sequence, seen.at(Topic("1")) + 1);
    EXPECT_EQ(next->events.size(), 1u);
}

TEST(KvEventTopicsTest, LossTrackingIsBoundedDuringPrefixChurn) {
    auto config = TopicConfig();
    config.queue_capacity = 1;
    KvEventPublisher publisher(config);
    Subscriber topics;
    ASSERT_TRUE(topics.Subscribe(publisher, config.topic_bind_endpoint, ""));
    const auto key = Page("a") + "_0_v";
    publisher.PublishTransition(key, "t", "", "", 0,
                                KvEventPublisher::kMediumCpu);
    auto first = topics.Receive();
    ASSERT_TRUE(first);
    std::vector<std::string> lost;
    for (int i = 0; i < 129; ++i) lost.push_back(std::to_string(i) + "_" + key);
    KvEventPublisherTestPeer::ClearOrRemoveThenStore(publisher, key, lost);
    auto next = topics.Receive();
    ASSERT_TRUE(next);
    EXPECT_GT(next->sequence, first->sequence + 1);
    EXPECT_EQ(publisher.GetStats().active_topics, 1u);
    EXPECT_EQ(publisher.GetStats().topic_evictions, 0u);
    EXPECT_EQ(publisher.GetStats().dropped_events, 129u);

    // Only the real topic sees the clear. A new prefix must not evict a
    // phantom stream or inherit its sequence.
    publisher.PublishCleared("tenant");
    auto clear = topics.Receive();
    ASSERT_TRUE(clear);
    EXPECT_EQ(clear->topic, Topic("a"));
    publisher.PublishTransition(lost.front(), "tenant", "", "", 0,
                                KvEventPublisher::kMediumCpu);
    auto added = topics.Receive();
    ASSERT_TRUE(added);
    EXPECT_EQ(added->topic, Topic("0_a"));
    EXPECT_EQ(added->sequence, 1u);
    EXPECT_EQ(publisher.GetStats().active_topics, 2u);
    EXPECT_EQ(publisher.GetStats().topic_evictions, 0u);
}

TEST(KvEventTopicsTest, InvalidTopicSettingsLeaveLegacyUsable) {
    auto config = TopicConfig();
    config.topic_bind_endpoint = "invalid-transport://topics";
    KvEventPublisher failed_bind(config);
    EXPECT_TRUE(failed_bind.enabled());
    EXPECT_FALSE(failed_bind.GetStats().topics_enabled);
    config.topic_bind_endpoint = config.bind_endpoint;
    KvEventPublisher publisher(config);
    EXPECT_FALSE(publisher.GetStats().topics_enabled);
    Subscriber legacy;
    ASSERT_TRUE(legacy.Subscribe(publisher, config.bind_endpoint, ""));
    publisher.PublishCleared();
    auto batch = legacy.Receive();
    ASSERT_TRUE(batch);
    EXPECT_TRUE(batch->topic.empty());
    EXPECT_EQ(batch->sequence, 1u);
}

}  // namespace
}  // namespace mooncake

#endif  // MOONCAKE_ENABLE_KV_EVENTS
