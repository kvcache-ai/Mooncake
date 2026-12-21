#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstring>
#include <memory>
#include <string>
#include <thread>
#include <unistd.h>
#include <vector>

#include "kv_event/kv_event_publisher.h"
#include "master_service.h"
#include "master_service/master_service_test_peer.h"

#if defined(MOONCAKE_ENABLE_KV_EVENTS) && MOONCAKE_ENABLE_KV_EVENTS
#include <msgpack.hpp>
#include <zmq.h>
#endif

namespace mooncake {
namespace {

TEST(KvEventPublisherTest, DisabledPublisherIsNoop) {
    KvEventConfig config;
    config.enabled = false;
    KvEventPublisher publisher(config);
    EXPECT_FALSE(publisher.enabled());
    publisher.PublishTransition("42", "default", "", "session",
                                KvEventPublisher::kMediumCpu,
                                KvEventPublisher::kMediumDisk);
    publisher.PublishCleared("tenant-a");
    std::atomic<uint64_t> epoch{7};
    EXPECT_TRUE(publisher.PublishClearedIfUnchanged("tenant-a", epoch, 7));
    EXPECT_FALSE(publisher.PublishClearedIfUnchanged("tenant-a", epoch, 6));
    const auto stats = publisher.GetStats();
    EXPECT_EQ(stats.published_events, 0u);
    EXPECT_EQ(stats.dropped_events, 0u);
}

#if defined(MOONCAKE_ENABLE_KV_EVENTS) && MOONCAKE_ENABLE_KV_EVENTS

namespace {

std::string MakeIpcEndpoint() {
    return "ipc:///tmp/kv_event_test_" + std::to_string(getpid()) + "_" +
           std::to_string(
               std::chrono::steady_clock::now().time_since_epoch().count());
}

bool ReceiveZmqMultipart(void* socket, std::vector<std::string>& frames) {
    frames.clear();
    while (true) {
        zmq_msg_t msg;
        if (zmq_msg_init(&msg) != 0) {
            return false;
        }
        const int rc = zmq_msg_recv(&msg, socket, 0);
        if (rc < 0) {
            zmq_msg_close(&msg);
            return false;
        }
        const char* data = static_cast<const char*>(zmq_msg_data(&msg));
        frames.emplace_back(data, data + zmq_msg_size(&msg));
        const int more = zmq_msg_more(&msg);
        zmq_msg_close(&msg);
        if (!more) {
            break;
        }
    }
    return true;
}

bool ReceivePayload(void* socket, msgpack::object_handle* payload) {
    std::vector<std::string> frames;
    if (!ReceiveZmqMultipart(socket, frames) || frames.size() != 3) {
        return false;
    }
    *payload = msgpack::unpack(frames[2].data(), frames[2].size());
    return true;
}

const msgpack::object* FindMapValue(const msgpack::object& map,
                                    const std::string& field) {
    if (map.type != msgpack::type::MAP) {
        return nullptr;
    }
    for (uint32_t i = 0; i < map.via.map.size; ++i) {
        const auto& key = map.via.map.ptr[i].key;
        if (key.type == msgpack::type::STR &&
            std::string(key.via.str.ptr, key.via.str.size) == field) {
            return &map.via.map.ptr[i].val;
        }
    }
    return nullptr;
}

std::string MsgpackString(const msgpack::object& value) {
    return value.type == msgpack::type::STR
               ? std::string(value.via.str.ptr, value.via.str.size)
               : std::string{};
}

const msgpack::object& FirstEvent(const msgpack::object_handle& payload) {
    return payload.get().via.array.ptr[1].via.array.ptr[0];
}

void ExpectObjectEvent(const msgpack::object& event, const std::string& type,
                       const std::string& object_key) {
    ASSERT_EQ(event.type, msgpack::type::MAP);
    const auto* event_type = FindMapValue(event, "event_type");
    const auto* actual_key = FindMapValue(event, "object_key");
    const auto* seq_hashes = FindMapValue(event, "seq_hashes");
    ASSERT_NE(event_type, nullptr);
    ASSERT_NE(actual_key, nullptr);
    ASSERT_NE(seq_hashes, nullptr);
    EXPECT_EQ(MsgpackString(*event_type), type);
    EXPECT_EQ(MsgpackString(*actual_key), object_key);
    ASSERT_EQ(seq_hashes->type, msgpack::type::ARRAY);
    EXPECT_EQ(seq_hashes->via.array.size, 0u);
    EXPECT_EQ(FindMapValue(event, "connector_block_hash"), nullptr);
    EXPECT_EQ(FindMapValue(event, "cache_prefix"), nullptr);
}

KvEventConfig MakeEnabledConfig(const std::string& endpoint) {
    KvEventConfig config;
    config.enabled = true;
    config.bind_endpoint = endpoint;
    config.backend_id = "mooncake-test";
    config.emit_object_key = true;
    return config;
}

uint32_t EventCount(const msgpack::object_handle& payload) {
    return payload.get().via.array.ptr[1].via.array.size;
}

const msgpack::object& EventAt(const msgpack::object_handle& payload,
                               uint32_t index) {
    return payload.get().via.array.ptr[1].via.array.ptr[index];
}

// Confirms the publisher emitted nothing more, using a short receive timeout so
// negative assertions do not stall the suite.
bool ExpectNoMessage(void* socket) {
    int short_timeout_ms = 200;
    zmq_setsockopt(socket, ZMQ_RCVTIMEO, &short_timeout_ms,
                   sizeof(short_timeout_ms));
    std::vector<std::string> frames;
    const bool received = ReceiveZmqMultipart(socket, frames);
    int restore_timeout_ms = 2000;
    zmq_setsockopt(socket, ZMQ_RCVTIMEO, &restore_timeout_ms,
                   sizeof(restore_timeout_ms));
    return !received;
}

// Owns the SUB socket lifetime so each test body stays focused on assertions.
struct ScopedSubscriber {
    void* ctx{nullptr};
    void* sub{nullptr};

    bool Connect(const std::string& endpoint, int timeout_ms = 2000) {
        ctx = zmq_ctx_new();
        if (ctx == nullptr) {
            return false;
        }
        sub = zmq_socket(ctx, ZMQ_SUB);
        if (sub == nullptr) {
            return false;
        }
        if (zmq_setsockopt(sub, ZMQ_RCVTIMEO, &timeout_ms,
                           sizeof(timeout_ms)) != 0 ||
            zmq_connect(sub, endpoint.c_str()) != 0 ||
            zmq_setsockopt(sub, ZMQ_SUBSCRIBE, "", 0) != 0) {
            return false;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
        return true;
    }

    ~ScopedSubscriber() {
        if (sub != nullptr) {
            zmq_close(sub);
        }
        if (ctx != nullptr) {
            zmq_ctx_destroy(ctx);
        }
    }
};

}  // namespace

TEST(KvEventPublisherTest, SessionTagIsStoredAttributionOnly) {
    for (bool legacy : {false, true}) {
        auto endpoint = MakeIpcEndpoint();
        auto config = MakeEnabledConfig(endpoint);
        config.emit_legacy_compat_fields = legacy;
        KvEventPublisher publisher(config);
        ScopedSubscriber subscriber;
        ASSERT_TRUE(subscriber.Connect(endpoint));
        std::string session = "session-a";
        publisher.PublishTransition("a", "default", "group", session, 0,
                                    KvEventPublisher::kMediumCpu);
        session = "changed-after-enqueue";
        publisher.PublishTransition(
            "b", "default", "", "session-b", 0,
            KvEventPublisher::kMediumCpu | KvEventPublisher::kMediumDisk);
        publisher.PublishTransition("c", "default", "", "session-c",
                                    KvEventPublisher::kMediumCpu,
                                    KvEventPublisher::kMediumDisk);
        publisher.PublishTransition("untagged", "", "", "", 0,
                                    KvEventPublisher::kMediumCpu);
        publisher.PublishCleared();
        size_t received = 0;
        while (received < 7) {
            msgpack::object_handle payload;
            ASSERT_TRUE(ReceivePayload(subscriber.sub, &payload));
            for (uint32_t i = 0; i < EventCount(payload); ++i) {
                const auto& event = EventAt(payload, i);
                const auto* tag = FindMapValue(event, "session_id");
                const auto kind =
                    MsgpackString(*FindMapValue(event, "event_type"));
                if (kind == "stored") {
                    ASSERT_NE(tag, nullptr);
                    const auto key =
                        MsgpackString(*FindMapValue(event, "object_key"));
                    if (key == "untagged")
                        EXPECT_EQ(tag->type, msgpack::type::NIL);
                    else
                        EXPECT_EQ(MsgpackString(*tag), "session-" + key);
                } else {
                    EXPECT_EQ(tag, nullptr);
                }
                ++received;
            }
        }
        EXPECT_EQ(received, 7u);
    }
}

TEST(KvEventPublisherTest, PublishesSglangObjectKeyOverZmq) {
    const std::string endpoint = MakeIpcEndpoint();
    const std::string object_key =
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855_0_k";
    const std::string group_id =
        "sglang-hicache:"
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

    KvEventConfig config;
    config.enabled = true;
    config.bind_endpoint = endpoint;
    config.backend_id = "mooncake-test";
    config.model_name = "configured-model";
    config.block_size = 128;
    config.additional_salt = "salt-a";
    config.lora_name = "adapter-a";
    config.dp_rank = 5;
    config.emit_object_key = true;
    config.emit_legacy_compat_fields = true;
    config.queue_capacity = 64;
    KvEventPublisher publisher(config);
    ASSERT_TRUE(publisher.enabled());

    void* ctx = zmq_ctx_new();
    ASSERT_NE(ctx, nullptr);
    void* sub = zmq_socket(ctx, ZMQ_SUB);
    ASSERT_NE(sub, nullptr);
    const int timeout_ms = 2000;
    ASSERT_EQ(
        zmq_setsockopt(sub, ZMQ_RCVTIMEO, &timeout_ms, sizeof(timeout_ms)), 0);
    ASSERT_EQ(zmq_connect(sub, endpoint.c_str()), 0);
    ASSERT_EQ(zmq_setsockopt(sub, ZMQ_SUBSCRIBE, "", 0), 0);
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    publisher.PublishTransition(object_key, "tenant-a", group_id, "", 0,
                                KvEventPublisher::kMediumCpu);
    msgpack::object_handle payload;
    ASSERT_TRUE(ReceivePayload(sub, &payload));
    ASSERT_EQ(payload.get().type, msgpack::type::ARRAY);
    ASSERT_EQ(payload.get().via.array.size, 3u);
    ExpectObjectEvent(FirstEvent(payload), "stored", object_key);
    const auto& event = FirstEvent(payload);
    EXPECT_EQ(MsgpackString(*FindMapValue(event, "group_id")), group_id);
    EXPECT_EQ(MsgpackString(*FindMapValue(event, "backend_id")),
              "mooncake-test");
    EXPECT_EQ(MsgpackString(*FindMapValue(event, "tenant_id")), "tenant-a");
    EXPECT_EQ(FindMapValue(event, "model_name")->as<std::string>(),
              "configured-model");
    EXPECT_EQ(FindMapValue(event, "block_size")->as<uint32_t>(), 128u);
    EXPECT_EQ(FindMapValue(event, "dp_rank")->as<uint32_t>(), 5u);

    publisher.PublishTransition(object_key, "tenant-a", group_id, "",
                                KvEventPublisher::kMediumCpu, 0);
    ASSERT_TRUE(ReceivePayload(sub, &payload));
    ExpectObjectEvent(FirstEvent(payload), "removed", object_key);

    publisher.PublishCleared("tenant-a");
    ASSERT_TRUE(ReceivePayload(sub, &payload));
    const auto& cleared = FirstEvent(payload);
    EXPECT_EQ(MsgpackString(*FindMapValue(cleared, "event_type")), "cleared");
    EXPECT_EQ(MsgpackString(*FindMapValue(cleared, "tenant_id")), "tenant-a");
    EXPECT_EQ(FindMapValue(cleared, "object_key"), nullptr);

    for (int i = 0; i < 50; ++i) {
        const auto stats = publisher.GetStats();
        if (stats.published_events == 3 && stats.published_batches == 3) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    const auto stats = publisher.GetStats();
    EXPECT_EQ(stats.published_events, 3u);
    EXPECT_EQ(stats.published_batches, 3u);
    EXPECT_EQ(stats.dropped_events, 0u);

    zmq_close(sub);
    zmq_ctx_destroy(ctx);
}

TEST(KvEventPublisherTest, PublishesStoreMetadataAndMediumDelta) {
    const std::string endpoint = MakeIpcEndpoint();
    KvEventConfig config;
    config.enabled = true;
    config.bind_endpoint = endpoint;
    config.backend_id = "mooncake-test";
    config.model_name = "model-a";
    config.block_size = 64;
    config.additional_salt = "salt-a";
    config.lora_name = "adapter-a";
    config.dp_rank = 4;
    config.emit_object_key = true;
    config.emit_legacy_compat_fields = true;
    KvEventPublisher publisher(config);
    ASSERT_TRUE(publisher.enabled());

    void* ctx = zmq_ctx_new();
    ASSERT_NE(ctx, nullptr);
    void* sub = zmq_socket(ctx, ZMQ_SUB);
    ASSERT_NE(sub, nullptr);
    const int timeout_ms = 2000;
    ASSERT_EQ(
        zmq_setsockopt(sub, ZMQ_RCVTIMEO, &timeout_ms, sizeof(timeout_ms)), 0);
    ASSERT_EQ(zmq_connect(sub, endpoint.c_str()), 0);
    ASSERT_EQ(zmq_setsockopt(sub, ZMQ_SUBSCRIBE, "", 0), 0);
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    const std::string object_key =
        "deployment-a@model-a@tp_rank:2@pcp1@dcp0@pp_rank:3@group:7@"
        "0123456789abcdef000000000000002a";
    msgpack::object_handle payload;
    publisher.PublishTransition(object_key, "tenant-a", "group-a", "", 0,
                                KvEventPublisher::kMediumCpu);
    ASSERT_TRUE(ReceivePayload(sub, &payload));
    ExpectObjectEvent(FirstEvent(payload), "stored", object_key);

    publisher.PublishTransition(object_key, "tenant-a", "group-a", "",
                                KvEventPublisher::kMediumCpu, 0);
    ASSERT_TRUE(ReceivePayload(sub, &payload));
    ExpectObjectEvent(FirstEvent(payload), "removed", object_key);

    publisher.PublishTransition(object_key, "tenant-a", "group-a", "", 0,
                                KvEventPublisher::kMediumCpu);
    ASSERT_TRUE(ReceivePayload(sub, &payload));
    ExpectObjectEvent(FirstEvent(payload), "stored", object_key);

    publisher.PublishTransition(object_key, "tenant-a", "group-a", "",
                                KvEventPublisher::kMediumCpu,
                                KvEventPublisher::kMediumDisk);
    ASSERT_TRUE(ReceivePayload(sub, &payload));
    ASSERT_EQ(payload.get().via.array.ptr[1].via.array.size, 2u);
    ExpectObjectEvent(payload.get().via.array.ptr[1].via.array.ptr[0],
                      "removed", object_key);
    ExpectObjectEvent(payload.get().via.array.ptr[1].via.array.ptr[1], "stored",
                      object_key);

    publisher.PublishTransition(object_key, "tenant-a", "group-a", "",
                                KvEventPublisher::kMediumDisk, 0);
    ASSERT_TRUE(ReceivePayload(sub, &payload));
    ExpectObjectEvent(FirstEvent(payload), "removed", object_key);

    zmq_close(sub);
    zmq_ctx_destroy(ctx);
}

TEST(KvEventPublisherTest, ClearIsTenantScoped) {
    const std::string endpoint = MakeIpcEndpoint();
    KvEventConfig config;
    config.enabled = true;
    config.bind_endpoint = endpoint;
    config.backend_id = "mooncake-test";
    config.model_name = "model-a";
    config.block_size = 64;
    KvEventPublisher publisher(config);
    ASSERT_TRUE(publisher.enabled());

    void* ctx = zmq_ctx_new();
    ASSERT_NE(ctx, nullptr);
    void* sub = zmq_socket(ctx, ZMQ_SUB);
    ASSERT_NE(sub, nullptr);
    const int timeout_ms = 2000;
    ASSERT_EQ(
        zmq_setsockopt(sub, ZMQ_RCVTIMEO, &timeout_ms, sizeof(timeout_ms)), 0);
    ASSERT_EQ(zmq_connect(sub, endpoint.c_str()), 0);
    ASSERT_EQ(zmq_setsockopt(sub, ZMQ_SUBSCRIBE, "", 0), 0);
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    msgpack::object_handle payload;
    publisher.PublishTransition("tenant-a-key", "tenant-a", "", "", 0,
                                KvEventPublisher::kMediumCpu);
    ASSERT_TRUE(ReceivePayload(sub, &payload));
    publisher.PublishTransition("tenant-b-key", "tenant-b", "", "", 0,
                                KvEventPublisher::kMediumCpu);
    ASSERT_TRUE(ReceivePayload(sub, &payload));
    publisher.PublishCleared("tenant-a");
    ASSERT_TRUE(ReceivePayload(sub, &payload));
    const auto& event = FirstEvent(payload);
    EXPECT_EQ(MsgpackString(*FindMapValue(event, "event_type")), "cleared");
    EXPECT_EQ(MsgpackString(*FindMapValue(event, "tenant_id")), "tenant-a");

    zmq_close(sub);
    zmq_ctx_destroy(ctx);
}

TEST(KvEventPublisherTest, DisabledObjectKeySkipsObjectEventsButKeepsClear) {
    KvEventConfig config;
    config.enabled = true;
    config.bind_endpoint = MakeIpcEndpoint();
    config.backend_id = "mooncake-test";
    config.emit_object_key = false;
    config.queue_capacity = 1;
    KvEventPublisher publisher(config);
    ASSERT_TRUE(publisher.enabled());

    publisher.PublishTransition("object-a", "tenant-a", "", "",
                                KvEventPublisher::kMediumCpu,
                                KvEventPublisher::kMediumDisk);
    publisher.PublishCleared("tenant-a");

    for (int i = 0; i < 50; ++i) {
        const auto stats = publisher.GetStats();
        if (stats.skipped_keyless_events == 2 && stats.published_events == 1) {
            EXPECT_EQ(stats.published_batches, 1u);
            EXPECT_EQ(stats.dropped_events, 0u);
            EXPECT_EQ(stats.last_sequence, 1u);
            return;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    const auto stats = publisher.GetStats();
    FAIL() << "unexpected publisher stats: skipped="
           << stats.skipped_keyless_events
           << " published_events=" << stats.published_events
           << " published_batches=" << stats.published_batches;
}

TEST(KvEventPublisherTest, DropsOldestWhenQueueFull) {
    const std::string endpoint = MakeIpcEndpoint();
    KvEventConfig config;
    config.enabled = true;
    config.bind_endpoint = endpoint;
    config.backend_id = "mooncake-test";
    config.emit_object_key = true;
    config.queue_capacity = 2;
    KvEventPublisher publisher(config);
    ASSERT_TRUE(publisher.enabled());

    for (int i = 0; i < 100; ++i) {
        publisher.PublishTransition(std::to_string(i), "", "", "", 0,
                                    KvEventPublisher::kMediumCpu);
    }

    for (int i = 0; i < 50; ++i) {
        const auto stats = publisher.GetStats();
        if (stats.dropped_events >= 1) {
            EXPECT_GE(stats.dropped_events, 1u);
            return;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    FAIL() << "expected dropped_events after queue overflow";
}

// Multi-medium transitions emit "cpu" before "disk" so subscribers observe a
// deterministic event sequence regardless of replica insertion order.
TEST(KvEventPublisherTest, RemovalEmitsEveryMediumInDeterministicOrder) {
    const std::string endpoint = MakeIpcEndpoint();
    KvEventPublisher publisher(MakeEnabledConfig(endpoint));
    ASSERT_TRUE(publisher.enabled());
    ScopedSubscriber subscriber;
    ASSERT_TRUE(subscriber.Connect(endpoint));

    msgpack::object_handle payload;
    publisher.PublishTransition(
        "object-a", "tenant-a", "group-a", "",
        KvEventPublisher::kMediumCpu | KvEventPublisher::kMediumDisk, 0);
    ASSERT_TRUE(ReceivePayload(subscriber.sub, &payload));
    ASSERT_EQ(EventCount(payload), 2u);
    ExpectObjectEvent(EventAt(payload, 0), "removed", "object-a");
    ExpectObjectEvent(EventAt(payload, 1), "removed", "object-a");
    EXPECT_EQ(MsgpackString(*FindMapValue(EventAt(payload, 0), "medium")),
              "cpu");
    EXPECT_EQ(MsgpackString(*FindMapValue(EventAt(payload, 1), "medium")),
              "disk");
}

TEST(KvEventPublisherTest, MemoryEvictionRetractsLastReplica) {
    for (bool grouped : {false, true}) {
        SCOPED_TRACE(grouped);
        const std::string endpoint = MakeIpcEndpoint();
        MasterServiceConfig config;
        config.enable_kv_events = true;
        config.kv_events_bind_endpoint = endpoint;
        config.kv_events_backend_id = "eviction-test";
        config.default_kv_lease_ttl = 0;
        MasterService service(config);
        ScopedSubscriber subscriber;
        ASSERT_TRUE(subscriber.Connect(endpoint));

        Segment segment;
        segment.id = generate_uuid();
        segment.name = "kv_event_eviction_segment";
        segment.te_endpoint = segment.name;
        segment.base = 0x300000000;
        segment.size = 16 * 1024 * 1024;
        const UUID client = generate_uuid();
        ASSERT_TRUE(service.MountSegment(segment, client));

        const std::string key = "kv_event_eviction_key";
        ReplicateConfig replication;
        if (grouped) {
            replication.group_ids = std::vector<std::string>{"event-group"};
        }
        ASSERT_TRUE(service.PutStart(client, key, TenantId::Default(), 1024,
                                     replication));
        ASSERT_TRUE(service.PutEnd(client, key, TenantId::Default(),
                                   ReplicaType::MEMORY));
        msgpack::object_handle payload;
        ASSERT_TRUE(ReceivePayload(subscriber.sub, &payload));
        ASSERT_EQ(EventCount(payload), 1u);
        ExpectObjectEvent(FirstEvent(payload), "stored", key);

        test::MasterServiceTestPeer(service).RunBatchEvictForTesting(1.0, 1.0);
        const auto replicas =
            service.GetReplicaListForAdmin(key, TenantId::Default());
        ASSERT_FALSE(replicas.has_value());
        ASSERT_EQ(replicas.error(), ErrorCode::OBJECT_NOT_FOUND);

        ASSERT_TRUE(ReceivePayload(subscriber.sub, &payload));
        ASSERT_EQ(EventCount(payload), 1u);
        ExpectObjectEvent(FirstEvent(payload), "removed", key);
        EXPECT_EQ(MsgpackString(*FindMapValue(FirstEvent(payload), "medium")),
                  "cpu");
        EXPECT_TRUE(ExpectNoMessage(subscriber.sub));
    }
}

// The snapshot carries available media as stored events and anchors the
// handoff to the live stream at the highest reserved sequence.
TEST(KvEventPublisherTest, SnapshotListsAvailableMediaUpToLastSequence) {
    const std::string endpoint = MakeIpcEndpoint();
    MasterServiceConfig config;
    config.enable_kv_events = true;
    config.kv_events_bind_endpoint = endpoint;
    config.kv_events_backend_id = "snapshot-test";
    config.kv_events_model_name = "model-a";
    config.default_kv_lease_ttl = 0;
    MasterService service(config);
    ScopedSubscriber subscriber;
    ASSERT_TRUE(subscriber.Connect(endpoint));

    Segment segment;
    segment.id = generate_uuid();
    segment.name = "kv_event_snapshot_segment";
    segment.te_endpoint = segment.name;
    segment.base = 0x300000000;
    segment.size = 16 * 1024 * 1024;
    const UUID client = generate_uuid();
    ASSERT_TRUE(service.MountSegment(segment, client));

    auto snapshot_keys = [&](uint64_t expected_sequence) {
        auto snapshot = service.GetKvEventSnapshot(TenantId::Default());
        EXPECT_TRUE(snapshot.has_value());
        if (!snapshot) return std::vector<std::string>{};
        EXPECT_EQ(snapshot->sequence, expected_sequence);
        auto payload =
            msgpack::unpack(snapshot->batch.data(), snapshot->batch.size());
        std::vector<std::string> keys;
        for (uint32_t i = 0; i < EventCount(payload); ++i) {
            const auto& event = EventAt(payload, i);
            EXPECT_EQ(MsgpackString(*FindMapValue(event, "event_type")),
                      "stored");
            EXPECT_EQ(MsgpackString(*FindMapValue(event, "medium")), "cpu");
            EXPECT_EQ(MsgpackString(*FindMapValue(event, "tenant_id")),
                      "default");
            EXPECT_EQ(MsgpackString(*FindMapValue(event, "model_name")),
                      "model-a");
            EXPECT_EQ(FindMapValue(event, "event_id")->via.u64, 0u);
            keys.push_back(MsgpackString(*FindMapValue(event, "object_key")));
        }
        EXPECT_EQ(snapshot->object_count, keys.size());
        std::sort(keys.begin(), keys.end());
        return keys;
    };

    EXPECT_TRUE(snapshot_keys(0).empty());

    msgpack::object_handle payload;
    for (const std::string key : {"key-a", "key-b"}) {
        ASSERT_TRUE(service.PutStart(client, key, TenantId::Default(), 1024,
                                     ReplicateConfig{}));
        ASSERT_TRUE(service.PutEnd(client, key, TenantId::Default(),
                                   ReplicaType::MEMORY));
        ASSERT_TRUE(ReceivePayload(subscriber.sub, &payload));
    }
    // Not complete, so never announced.
    ASSERT_TRUE(service.PutStart(client, "key-c", TenantId::Default(), 1024,
                                 ReplicateConfig{}));
    EXPECT_EQ(snapshot_keys(2), (std::vector<std::string>{"key-a", "key-b"}));

    // Pages of whole stripes, one object or more each, add up to the listing.
    std::vector<std::string> paged;
    std::optional<size_t> cursor = 0;
    while (cursor.has_value()) {
        auto page = service.GetKvEventSnapshot(TenantId::Default(), *cursor, 1);
        ASSERT_TRUE(page.has_value());
        EXPECT_EQ(page->sequence, 2u);
        auto payload = msgpack::unpack(page->batch.data(), page->batch.size());
        for (uint32_t i = 0; i < EventCount(payload); ++i) {
            paged.push_back(MsgpackString(
                *FindMapValue(EventAt(payload, i), "object_key")));
        }
        ASSERT_TRUE(!page->next_stripe.has_value() ||
                    *page->next_stripe > *cursor);
        cursor = page->next_stripe;
    }
    std::sort(paged.begin(), paged.end());
    EXPECT_EQ(paged, (std::vector<std::string>{"key-a", "key-b"}));

    ASSERT_TRUE(service.Remove("key-a", TenantId::Default(), true));
    ASSERT_TRUE(ReceivePayload(subscriber.sub, &payload));
    ExpectObjectEvent(FirstEvent(payload), "removed", "key-a");
    EXPECT_EQ(snapshot_keys(3), (std::vector<std::string>{"key-b"}));
}

TEST(KvEventPublisherTest, SnapshotIsUnavailableWithoutKvEvents) {
    MasterService service{MasterServiceConfig{}};
    auto snapshot = service.GetKvEventSnapshot(TenantId::Default());
    ASSERT_FALSE(snapshot.has_value());
    EXPECT_EQ(snapshot.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
}

TEST(KvEventPublisherTest, SnapshotOmitsObjectsWithoutPublishedKeys) {
    for (bool emit_keys : {true, false}) {
        SCOPED_TRACE(emit_keys);
        MasterServiceConfig config;
        config.enable_kv_events = true;
        config.kv_events_bind_endpoint = MakeIpcEndpoint();
        config.kv_events_backend_id = "snapshot-test";
        config.kv_events_emit_object_key = emit_keys;
        config.enable_offload = true;
        MasterService service(config);

        const auto tenant = TenantId::Default();
        const UUID client = generate_uuid();
        ASSERT_TRUE(service.MountLocalDiskSegment(client, true));
        Replica disk(client, 1024, "local://snapshot", ReplicaStatus::COMPLETE);
        ASSERT_TRUE(
            service.AddReplica(client, emit_keys ? "" : "key", tenant, disk)
                .value_or(false));

        auto page = service.GetKvEventSnapshot(tenant, 0, 1);
        ASSERT_TRUE(page);
        EXPECT_EQ(
            EventCount(msgpack::unpack(page->batch.data(), page->batch.size())),
            0u);
        EXPECT_EQ(page->object_count, 0u);
        EXPECT_FALSE(page->next_stripe.has_value());
    }
}

TEST(KvEventPublisherTest, SegmentUnmountRetractsOnlyLastCpuReplica) {
    for (int replica_count : {1, 2}) {
        SCOPED_TRACE(replica_count);
        const std::string endpoint = MakeIpcEndpoint();
        MasterServiceConfig config;
        config.enable_kv_events = true;
        config.kv_events_bind_endpoint = endpoint;
        config.kv_events_backend_id = "unmount-test";
        MasterService service(config);
        ScopedSubscriber subscriber;
        ASSERT_TRUE(subscriber.Connect(endpoint));

        std::vector<Segment> segments;
        std::vector<UUID> clients;
        for (int i = 0; i < replica_count; ++i) {
            Segment segment;
            segment.id = generate_uuid();
            segment.name = "kv_event_unmount_segment_" + std::to_string(i);
            segment.te_endpoint = segment.name;
            segment.base = 0x300000000 + i * 0x10000000;
            segment.size = 16 * 1024 * 1024;
            clients.push_back(generate_uuid());
            ASSERT_TRUE(service.MountSegment(segment, clients.back()));
            segments.push_back(segment);
        }
        const std::string key = "kv_event_unmount_key";
        ReplicateConfig replication;
        replication.replica_num = replica_count;
        ASSERT_TRUE(service.PutStart(clients[0], key, TenantId::Default(), 1024,
                                     replication));
        ASSERT_TRUE(service.PutEnd(clients[0], key, TenantId::Default(),
                                   ReplicaType::MEMORY));
        msgpack::object_handle payload;
        ASSERT_TRUE(ReceivePayload(subscriber.sub, &payload));
        ASSERT_EQ(EventCount(payload), 1u);
        ExpectObjectEvent(FirstEvent(payload), "stored", key);

        for (int i = 0; i < replica_count; ++i) {
            ASSERT_TRUE(service.UnmountSegment(segments[i].id, clients[i]));
            const auto exists = service.ExistKey(key, TenantId::Default());
            ASSERT_TRUE(exists.has_value());
            EXPECT_EQ(*exists, i + 1 < replica_count);
            if (i + 1 < replica_count) {
                EXPECT_TRUE(ExpectNoMessage(subscriber.sub));
            }
        }
        ASSERT_TRUE(ReceivePayload(subscriber.sub, &payload));
        ASSERT_EQ(EventCount(payload), 1u);
        ExpectObjectEvent(FirstEvent(payload), "removed", key);
        EXPECT_EQ(MsgpackString(*FindMapValue(FirstEvent(payload), "medium")),
                  "cpu");
        EXPECT_TRUE(ExpectNoMessage(subscriber.sub));
        // Repeated unmount is idempotent, including its event side effects.
        ASSERT_TRUE(service.UnmountSegment(segments.back().id, clients.back()));
        EXPECT_TRUE(ExpectNoMessage(subscriber.sub));
    }
}

TEST(KvEventPublisherTest, MemoryCleanupDefersInvalidNoFRemoval) {
    for (bool surviving_nof : {false, true}) {
        SCOPED_TRACE(surviving_nof);
        const std::string endpoint = MakeIpcEndpoint();
        MasterServiceConfig config;
        config.enable_kv_events = true;
        config.kv_events_bind_endpoint = endpoint;
        config.kv_events_backend_id = "mixed-cleanup-test";
        MasterService service(config);
        test::MasterServiceTestPeer peer(service);
        ScopedSubscriber subscriber;
        ASSERT_TRUE(subscriber.Connect(endpoint));

        Segment segment;
        segment.id = generate_uuid();
        segment.name = "kv_event_mixed_segment";
        segment.te_endpoint = segment.name;
        segment.base = 0x300000000;
        segment.size = 16 * 1024 * 1024;
        const UUID client = generate_uuid();
        ASSERT_TRUE(service.MountSegment(segment, client));
        const std::string key = "kv_event_mixed_key";
        const auto tenant = TenantId::Default();
        ASSERT_TRUE(
            service.PutStart(client, key, tenant, 1024, ReplicateConfig{}));

        // Inject NoF buffers without a physical device. Releasing one allocator
        // below models segment teardown while its COMPLETE record remains.
        auto expired_allocator = std::make_shared<DummyBufferAllocator>(
            "expired-nof", "expired-nof");
        auto live_allocator =
            std::make_shared<DummyBufferAllocator>("live-nof", "live-nof");
        using Accessor = test::MasterServiceTestPeer::MetadataAccessorRW;
        const test::MasterServiceTestPeer::ObjectIdentity object_id{tenant,
                                                                    key};
        {
            Accessor accessor(&service, object_id, Accessor::AsIs{});
            ASSERT_TRUE(accessor.IsPublished());
            std::vector<Replica> replicas;
            replicas.emplace_back(std::make_unique<AllocatedBuffer>(
                                      expired_allocator, nullptr, 1024),
                                  ReplicaStatus::PROCESSING,
                                  ReplicaType::NOF_SSD);
            if (surviving_nof) {
                replicas.emplace_back(std::make_unique<AllocatedBuffer>(
                                          live_allocator, nullptr, 1024),
                                      ReplicaStatus::PROCESSING,
                                      ReplicaType::NOF_SSD);
            }
            accessor.Get().AddReplicas(std::move(replicas));
        }
        ASSERT_TRUE(service.PutEnd(client, key, tenant, ReplicaType::ALL));
        msgpack::object_handle payload;
        ASSERT_TRUE(ReceivePayload(subscriber.sub, &payload));
        ASSERT_EQ(EventCount(payload), 2u);
        ExpectObjectEvent(EventAt(payload, 0), "stored", key);
        ExpectObjectEvent(EventAt(payload, 1), "stored", key);
        EXPECT_EQ(MsgpackString(*FindMapValue(EventAt(payload, 0), "medium")),
                  "cpu");
        EXPECT_EQ(MsgpackString(*FindMapValue(EventAt(payload, 1), "medium")),
                  "disk");
        expired_allocator.reset();

        // Each ordinary write accessor runs memory-only cleanup. Neither may
        // retract the invalid NoF replica that it leaves in metadata.
        for (int i = 0; i < 2; ++i) {
            {
                Accessor accessor(&service, object_id);
                ASSERT_TRUE(accessor.IsPublished());
                EXPECT_EQ(accessor.Get().GetAllReplicas().size(),
                          surviving_nof ? 3u : 2u);
            }
            EXPECT_TRUE(ExpectNoMessage(subscriber.sub));
        }

        peer.ClearInvalidHandles();
        if (!surviving_nof) {
            ASSERT_TRUE(ReceivePayload(subscriber.sub, &payload));
            ASSERT_EQ(EventCount(payload), 1u);
            ExpectObjectEvent(FirstEvent(payload), "removed", key);
            EXPECT_EQ(
                MsgpackString(*FindMapValue(FirstEvent(payload), "medium")),
                "disk");
        }
        EXPECT_TRUE(ExpectNoMessage(subscriber.sub));
        {
            Accessor accessor(&service, object_id);
            ASSERT_TRUE(accessor.IsPublished());
            EXPECT_EQ(accessor.Get().GetAllReplicas().size(),
                      surviving_nof ? 2u : 1u);
        }
        peer.ClearInvalidHandles();
        EXPECT_TRUE(ExpectNoMessage(subscriber.sub));
    }
}

TEST(KvEventPublisherTest,
     UncommittedPutRevokeEmitsNothingAndUpsertRetractsOnce) {
    const std::string endpoint = MakeIpcEndpoint();
    MasterServiceConfig config;
    config.enable_kv_events = true;
    config.kv_events_bind_endpoint = endpoint;
    config.kv_events_backend_id = "route-observer-test";
    config.default_kv_lease_ttl = 0;
    MasterService service(config);
    ScopedSubscriber subscriber;
    ASSERT_TRUE(subscriber.Connect(endpoint));

    Segment segment;
    segment.id = generate_uuid();
    segment.name = "kv_event_route_segment";
    segment.te_endpoint = segment.name;
    segment.base = 0x300000000;
    segment.size = 16 * 1024 * 1024;
    const UUID client = generate_uuid();
    ASSERT_TRUE(service.MountSegment(segment, client));

    // Uncommitted PutStart -> PutRevoke must never emit a bogus `removed`.
    ASSERT_TRUE(service.PutStart(client, "aborted_key", TenantId::Default(),
                                 1024, ReplicateConfig{}));
    ASSERT_TRUE(service.PutRevoke(client, "aborted_key", TenantId::Default(),
                                  ReplicaType::MEMORY));
    EXPECT_TRUE(ExpectNoMessage(subscriber.sub));

    // In-place Upsert (same size) and reallocating Upsert (different size) both
    // retract the prior tier on UpsertStart and re-announce on UpsertEnd.
    ASSERT_TRUE(service.PutStart(client, "upsert_key", TenantId::Default(),
                                 1024, ReplicateConfig{}));
    ASSERT_TRUE(service.PutEnd(client, "upsert_key", TenantId::Default(),
                               ReplicaType::MEMORY));
    msgpack::object_handle payload;
    ASSERT_TRUE(ReceivePayload(subscriber.sub, &payload));
    ExpectObjectEvent(FirstEvent(payload), "stored", "upsert_key");

    for (uint64_t next_size : {1024ULL, 2048ULL}) {
        ASSERT_TRUE(service.UpsertStart(client, "upsert_key",
                                        TenantId::Default(), next_size,
                                        ReplicateConfig{}));
        ASSERT_TRUE(ReceivePayload(subscriber.sub, &payload));
        ASSERT_EQ(EventCount(payload), 1u);
        ExpectObjectEvent(FirstEvent(payload), "removed", "upsert_key");

        ASSERT_TRUE(service.UpsertEnd(client, "upsert_key", TenantId::Default(),
                                      ReplicaType::MEMORY));
        ASSERT_TRUE(ReceivePayload(subscriber.sub, &payload));
        ASSERT_EQ(EventCount(payload), 1u);
        ExpectObjectEvent(FirstEvent(payload), "stored", "upsert_key");
    }
}

// A tier that survives a partial eviction must stay announced; only the evicted
// tier is retracted, and tearing down the object later retracts the survivor.
TEST(KvEventPublisherTest, SurvivingTierIsNotRetractedOnPartialEviction) {
    const std::string endpoint = MakeIpcEndpoint();
    MasterServiceConfig config;
    config.enable_kv_events = true;
    config.kv_events_bind_endpoint = endpoint;
    config.kv_events_backend_id = "partial-evict-test";
    config.default_kv_lease_ttl = 0;
    MasterService service(config);
    test::MasterServiceTestPeer peer(service);
    ScopedSubscriber subscriber;
    ASSERT_TRUE(subscriber.Connect(endpoint));

    Segment segment;
    segment.id = generate_uuid();
    segment.name = "kv_event_partial_evict_segment";
    segment.te_endpoint = segment.name;
    segment.base = 0x300000000;
    segment.size = 16 * 1024 * 1024;
    const UUID client = generate_uuid();
    ASSERT_TRUE(service.MountSegment(segment, client));

    const std::string key = "kv_event_partial_evict_key";
    const auto tenant = TenantId::Default();
    ASSERT_TRUE(service.PutStart(client, key, tenant, 1024, ReplicateConfig{}));
    auto live_allocator =
        std::make_shared<DummyBufferAllocator>("live-nof", "live-nof");
    using Accessor = test::MasterServiceTestPeer::MetadataAccessorRW;
    {
        Accessor accessor(&service, {tenant, key}, Accessor::AsIs{});
        ASSERT_TRUE(accessor.IsPublished());
        std::vector<Replica> replicas;
        replicas.emplace_back(
            std::make_unique<AllocatedBuffer>(live_allocator, nullptr, 1024),
            ReplicaStatus::PROCESSING, ReplicaType::NOF_SSD);
        accessor.Get().AddReplicas(std::move(replicas));
    }
    ASSERT_TRUE(service.PutEnd(client, key, tenant, ReplicaType::ALL));

    msgpack::object_handle payload;
    ASSERT_TRUE(ReceivePayload(subscriber.sub, &payload));
    ASSERT_EQ(EventCount(payload), 2u);
    EXPECT_EQ(MsgpackString(*FindMapValue(EventAt(payload, 0), "medium")),
              "cpu");
    EXPECT_EQ(MsgpackString(*FindMapValue(EventAt(payload, 1), "medium")),
              "disk");

    // Lease renewal / metadata writes that leave media unchanged emit nothing.
    ASSERT_TRUE(service.GetReplicaList(key, tenant).has_value());
    EXPECT_TRUE(ExpectNoMessage(subscriber.sub));

    // Memory eviction demotes the object to disk: only "cpu" is retracted.
    peer.RunBatchEvictForTesting(1.0, 1.0);
    ASSERT_TRUE(ReceivePayload(subscriber.sub, &payload));
    ASSERT_EQ(EventCount(payload), 1u);
    ExpectObjectEvent(FirstEvent(payload), "removed", key);
    EXPECT_EQ(MsgpackString(*FindMapValue(FirstEvent(payload), "medium")),
              "cpu");
    EXPECT_TRUE(ExpectNoMessage(subscriber.sub));

    // Removing the surviving object retracts the remaining "disk" tier.
    ASSERT_TRUE(service.Remove(key, tenant, true).has_value());
    ASSERT_TRUE(ReceivePayload(subscriber.sub, &payload));
    ASSERT_EQ(EventCount(payload), 1u);
    ExpectObjectEvent(FirstEvent(payload), "removed", key);
    EXPECT_EQ(MsgpackString(*FindMapValue(FirstEvent(payload), "medium")),
              "disk");
    EXPECT_TRUE(ExpectNoMessage(subscriber.sub));
}

TEST(KvEventPublisherTest, PendingRemovalOnlyRetainsAlreadyAnnouncedTiers) {
    for (bool committed : {false, true}) {
        SCOPED_TRACE(committed);
        const std::string endpoint = MakeIpcEndpoint();
        MasterServiceConfig config;
        config.enable_kv_events = true;
        config.kv_events_bind_endpoint = endpoint;
        config.kv_events_backend_id = "pending-removal-test";
        MasterService service(config);
        test::MasterServiceTestPeer peer(service);
        ScopedSubscriber subscriber;
        ASSERT_TRUE(subscriber.Connect(endpoint));

        Segment segment;
        segment.id = generate_uuid();
        segment.name = "kv_event_pending_removal_segment";
        segment.te_endpoint = segment.name;
        segment.base = 0x300000000;
        segment.size = 16 * 1024 * 1024;
        const UUID client = generate_uuid();
        ASSERT_TRUE(service.MountSegment(segment, client));

        const std::string key = "kv_event_pending_removal_key";
        const auto tenant = TenantId::Default();
        ASSERT_TRUE(
            service.PutStart(client, key, tenant, 1024, ReplicateConfig{}));
        auto allocator = std::make_shared<DummyBufferAllocator>("pending-nof",
                                                                "pending-nof");
        using Accessor = test::MasterServiceTestPeer::MetadataAccessorRW;
        {
            Accessor accessor(&service, {tenant, key}, Accessor::AsIs{});
            ASSERT_TRUE(accessor.IsPublished());
            std::vector<Replica> replicas;
            replicas.emplace_back(
                std::make_unique<AllocatedBuffer>(allocator, nullptr, 1024),
                ReplicaStatus::PROCESSING, ReplicaType::NOF_SSD);
            accessor.Get().AddReplicas(std::move(replicas));
        }
        msgpack::object_handle payload;
        if (committed) {
            ASSERT_TRUE(service.PutEnd(client, key, tenant, ReplicaType::ALL));
            ASSERT_TRUE(ReceivePayload(subscriber.sub, &payload));
            ASSERT_EQ(EventCount(payload), 2u);
            ExpectObjectEvent(EventAt(payload, 0), "stored", key);
            ExpectObjectEvent(EventAt(payload, 1), "stored", key);
        }

        // Model pending durable removals, including a revoked write whose
        // tiers were never announced. REMOVED can retain, but not add, a tier.
        std::vector<ReplicaID> pending_ids;
        {
            Accessor accessor(&service, {tenant, key}, Accessor::AsIs{});
            ASSERT_TRUE(accessor.IsPublished());
            accessor.Get().VisitReplicas(
                [](const Replica&) { return true; },
                [&](Replica& replica) {
                    pending_ids.push_back(replica.id());
                    replica.mark_removed();
                });
        }
        EXPECT_TRUE(ExpectNoMessage(subscriber.sub));
        ASSERT_EQ(pending_ids.size(), 2u);

        // RemoveAll can already have announced a tenant clear while durable
        // finalization is pending. Joining the stream must not recreate either
        // unavailable tier from its retained announcement bit.
        auto snapshot = service.GetKvEventSnapshot(tenant);
        ASSERT_TRUE(snapshot);
        EXPECT_EQ(snapshot->object_count, 0u);
        EXPECT_EQ(EventCount(msgpack::unpack(snapshot->batch.data(),
                                             snapshot->batch.size())),
                  0u);

        OpLogEntry durable_entry;
        durable_entry.tenant_id = tenant.value();
        durable_entry.object_key = key;
        // Finalizing CPU exercises the write-release delta with disk still
        // pending; finalizing disk exercises the full teardown hook.
        for (size_t i = 0; i < pending_ids.size(); ++i) {
            peer.FinalizeRemovedReplicasAfterDurable(durable_entry,
                                                     {pending_ids[i]});
            if (committed) {
                ASSERT_TRUE(ReceivePayload(subscriber.sub, &payload));
                ASSERT_EQ(EventCount(payload), 1u);
                ExpectObjectEvent(FirstEvent(payload), "removed", key);
                EXPECT_EQ(
                    MsgpackString(*FindMapValue(FirstEvent(payload), "medium")),
                    i == 0 ? "cpu" : "disk");
            }
            EXPECT_TRUE(ExpectNoMessage(subscriber.sub));
            // A repeated callback must not publish the removal again.
            peer.FinalizeRemovedReplicasAfterDurable(durable_entry,
                                                     {pending_ids[i]});
            EXPECT_TRUE(ExpectNoMessage(subscriber.sub));
        }
    }
}

TEST(KvEventPublisherTest, PendingRemovalDoesNotHideUpsertOrTierRecovery) {
    const std::string endpoint = MakeIpcEndpoint();
    MasterServiceConfig config;
    config.enable_kv_events = true;
    config.kv_events_bind_endpoint = endpoint;
    config.kv_events_backend_id = "pending-removal-recovery-test";
    config.default_kv_lease_ttl = 0;
    MasterService service(config);
    test::MasterServiceTestPeer peer(service);
    ScopedSubscriber subscriber;
    ASSERT_TRUE(subscriber.Connect(endpoint));

    const UUID client = generate_uuid();
    for (int i = 0; i < 2; ++i) {
        Segment segment;
        segment.id = generate_uuid();
        segment.name = "kv_event_recovery_segment_" + std::to_string(i);
        segment.te_endpoint = segment.name;
        segment.base = 0x300000000 + i * 16 * 1024 * 1024;
        segment.size = 16 * 1024 * 1024;
        ASSERT_TRUE(service.MountSegment(segment, client));
    }

    const auto tenant = TenantId::Default();
    const std::string key = "pending_removal_recovery";
    ReplicateConfig write_config;
    write_config.replica_num = 2;
    write_config.session_ids = std::vector<std::string>{"old-session"};
    auto started = service.PutStart(client, key, tenant, 1024, write_config);
    ASSERT_TRUE(started);
    ASSERT_EQ(started->size(), 2u);
    ASSERT_TRUE(service.PutEnd(client, key, tenant, ReplicaType::MEMORY));
    msgpack::object_handle payload;
    ASSERT_TRUE(ReceivePayload(subscriber.sub, &payload));
    ASSERT_EQ(EventCount(payload), 1u);
    ExpectObjectEvent(FirstEvent(payload), "stored", key);

    // Model a partial HA removal whose durable finalizer has not run yet.
    // The other CPU replica can still be overwritten by an in-place Upsert.
    const ReplicaID removed_cpu = started->front().id;
    using Accessor = test::MasterServiceTestPeer::MetadataAccessorRW;
    {
        Accessor accessor(&service, {tenant, key}, Accessor::AsIs{});
        ASSERT_TRUE(accessor.IsPublished());
        accessor.Get().GetReplicaByID(removed_cpu)->mark_removed();
    }
    EXPECT_TRUE(ExpectNoMessage(subscriber.sub));

    write_config.session_ids = std::vector<std::string>{"new-session"};
    ASSERT_TRUE(service.UpsertStart(client, key, tenant, 1024, write_config));
    ASSERT_TRUE(ReceivePayload(subscriber.sub, &payload));
    ASSERT_EQ(EventCount(payload), 1u);
    ExpectObjectEvent(FirstEvent(payload), "removed", key);
    EXPECT_TRUE(ExpectNoMessage(subscriber.sub));

    ASSERT_TRUE(service.UpsertEnd(client, key, tenant, ReplicaType::MEMORY));
    ASSERT_TRUE(ReceivePayload(subscriber.sub, &payload));
    ASSERT_EQ(EventCount(payload), 1u);
    ExpectObjectEvent(FirstEvent(payload), "stored", key);
    const auto* session = FindMapValue(FirstEvent(payload), "session_id");
    ASSERT_NE(session, nullptr);
    EXPECT_EQ(MsgpackString(*session), "new-session");

    OpLogEntry durable_entry;
    durable_entry.tenant_id = tenant.value();
    durable_entry.object_key = key;
    peer.FinalizeRemovedReplicasAfterDurable(durable_entry, {removed_cpu});
    EXPECT_TRUE(ExpectNoMessage(subscriber.sub));

    // Add an announced disk tier, then leave it pending removal. Registering
    // LOCAL_DISK must re-announce availability even though the old NOF_SSD
    // replica still retains the same disk announcement bit.
    auto allocator =
        std::make_shared<DummyBufferAllocator>("recovery-nof", "recovery-nof");
    ReplicaID removed_disk;
    {
        Accessor accessor(&service, {tenant, key}, Accessor::AsIs{});
        ASSERT_TRUE(accessor.IsPublished());
        std::vector<Replica> replicas;
        replicas.emplace_back(
            std::make_unique<AllocatedBuffer>(allocator, nullptr, 1024),
            ReplicaStatus::COMPLETE, ReplicaType::NOF_SSD);
        removed_disk = replicas.front().id();
        accessor.Get().AddReplicas(std::move(replicas));
    }
    ASSERT_TRUE(ReceivePayload(subscriber.sub, &payload));
    ASSERT_EQ(EventCount(payload), 1u);
    ExpectObjectEvent(FirstEvent(payload), "stored", key);
    {
        Accessor accessor(&service, {tenant, key}, Accessor::AsIs{});
        ASSERT_TRUE(accessor.IsPublished());
        accessor.Get().GetReplicaByID(removed_disk)->mark_removed();
    }
    EXPECT_TRUE(ExpectNoMessage(subscriber.sub));

    Replica disk(client, 1024, "local://recovery", ReplicaStatus::COMPLETE);
    auto added = service.AddReplica(client, key, tenant, disk);
    ASSERT_TRUE(added);
    ASSERT_TRUE(*added);
    ASSERT_TRUE(ReceivePayload(subscriber.sub, &payload));
    ASSERT_EQ(EventCount(payload), 1u);
    ExpectObjectEvent(FirstEvent(payload), "stored", key);
    const auto* medium = FindMapValue(FirstEvent(payload), "medium");
    ASSERT_NE(medium, nullptr);
    EXPECT_EQ(MsgpackString(*medium), "disk");
    session = FindMapValue(FirstEvent(payload), "session_id");
    ASSERT_NE(session, nullptr);
    EXPECT_EQ(MsgpackString(*session), "new-session");

    peer.FinalizeRemovedReplicasAfterDurable(durable_entry, {removed_disk});
    ASSERT_TRUE(service.PutEnd(client, key, tenant, ReplicaType::MEMORY));
    EXPECT_TRUE(ExpectNoMessage(subscriber.sub));
}

TEST(KvEventPublisherTest, DisabledObjectKeyCountsSkippedObjectEvents) {
    const std::string endpoint = MakeIpcEndpoint();
    KvEventConfig config = MakeEnabledConfig(endpoint);
    config.emit_object_key = false;
    KvEventPublisher publisher(config);
    ASSERT_TRUE(publisher.enabled());
    ScopedSubscriber subscriber;
    ASSERT_TRUE(subscriber.Connect(endpoint));

    publisher.PublishTransition("object-a", "tenant-a", "group-a", "", 0,
                                KvEventPublisher::kMediumCpu);
    publisher.PublishTransition("object-a", "tenant-a", "group-a", "",
                                KvEventPublisher::kMediumCpu, 0);
    EXPECT_TRUE(ExpectNoMessage(subscriber.sub));

    // Clear carries no object key, so it survives the filter.
    msgpack::object_handle payload;
    publisher.PublishCleared("tenant-a");
    ASSERT_TRUE(ReceivePayload(subscriber.sub, &payload));
    ASSERT_EQ(EventCount(payload), 1u);
    EXPECT_EQ(MsgpackString(*FindMapValue(EventAt(payload, 0), "event_type")),
              "cleared");

    const auto stats = publisher.GetStats();
    EXPECT_GT(stats.skipped_keyless_events, 0u);
}

TEST(KvEventPublisherTest, ClearedEventIsEnvelopeOnlyWithNilMedium) {
    const std::string endpoint = MakeIpcEndpoint();
    KvEventConfig config = MakeEnabledConfig(endpoint);
    config.model_name = "model-a";
    config.block_size = 64;
    config.additional_salt = "salt-a";
    config.lora_name = "adapter-a";
    config.dp_rank = 3;
    config.emit_legacy_compat_fields = true;
    KvEventPublisher publisher(config);
    ASSERT_TRUE(publisher.enabled());
    ScopedSubscriber subscriber;
    ASSERT_TRUE(subscriber.Connect(endpoint));

    msgpack::object_handle payload;
    publisher.PublishCleared("tenant-a");
    ASSERT_TRUE(ReceivePayload(subscriber.sub, &payload));
    ASSERT_EQ(EventCount(payload), 1u);
    const auto& cleared = EventAt(payload, 0);

    EXPECT_EQ(MsgpackString(*FindMapValue(cleared, "event_type")), "cleared");
    EXPECT_EQ(MsgpackString(*FindMapValue(cleared, "type")),
              "AllBlocksCleared");
    ASSERT_NE(FindMapValue(cleared, "medium"), nullptr);
    EXPECT_EQ(FindMapValue(cleared, "medium")->type, msgpack::type::NIL);

    // A cleared envelope carries no object, hash, token, or group fields.
    EXPECT_EQ(FindMapValue(cleared, "object_key"), nullptr);
    EXPECT_EQ(FindMapValue(cleared, "group_id"), nullptr);
    EXPECT_EQ(FindMapValue(cleared, "seq_hashes"), nullptr);
    EXPECT_EQ(FindMapValue(cleared, "block_hashes"), nullptr);
    EXPECT_EQ(FindMapValue(cleared, "base_block_idx"), nullptr);

    EXPECT_EQ(MsgpackString(*FindMapValue(cleared, "tenant_id")), "tenant-a");
    EXPECT_EQ(MsgpackString(*FindMapValue(cleared, "model_name")), "model-a");
    EXPECT_EQ(MsgpackString(*FindMapValue(cleared, "additional_salt")),
              "salt-a");
    EXPECT_EQ(MsgpackString(*FindMapValue(cleared, "lora_name")), "adapter-a");
    EXPECT_EQ(FindMapValue(cleared, "block_size")->as<uint32_t>(), 64u);
    EXPECT_EQ(FindMapValue(cleared, "dp_rank")->as<uint32_t>(), 3u);
}

TEST(KvEventPublisherTest, EmptyTransitionProducesNoEvent) {
    const std::string endpoint = MakeIpcEndpoint();
    KvEventPublisher publisher(MakeEnabledConfig(endpoint));
    ScopedSubscriber subscriber;
    ASSERT_TRUE(subscriber.Connect(endpoint));

    publisher.PublishTransition("object-a", "tenant-a", "group-a", "", 0, 0);
    EXPECT_TRUE(ExpectNoMessage(subscriber.sub));
}

#endif  // MOONCAKE_ENABLE_KV_EVENTS

}  // namespace
}  // namespace mooncake
