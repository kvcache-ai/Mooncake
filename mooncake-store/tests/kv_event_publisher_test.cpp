#include <gtest/gtest.h>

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

// Every event received until the stream goes quiet, re-encoded with its
// timestamp zeroed so a test can compare exact bytes regardless of batching.
std::vector<std::string> DrainEvents(void* socket) {
    int timeout_ms = 300;
    zmq_setsockopt(socket, ZMQ_RCVTIMEO, &timeout_ms, sizeof(timeout_ms));
    std::vector<std::string> events;
    msgpack::object_handle payload;
    while (ReceivePayload(socket, &payload)) {
        for (uint32_t i = 0; i < EventCount(payload); ++i) {
            msgpack::object event = EventAt(payload, i);
            for (uint32_t k = 0; k < event.via.map.size; ++k) {
                if (MsgpackString(event.via.map.ptr[k].key) == "timestamp") {
                    event.via.map.ptr[k].val = msgpack::object(0);
                }
            }
            msgpack::sbuffer buffer;
            msgpack::pack(buffer, event);
            events.emplace_back(buffer.data(), buffer.size());
        }
    }
    timeout_ms = 2000;
    zmq_setsockopt(socket, ZMQ_RCVTIMEO, &timeout_ms, sizeof(timeout_ms));
    return events;
}

std::string Hex(const std::string& bytes) {
    static constexpr char kDigits[] = "0123456789abcdef";
    std::string hex;
    for (const unsigned char c : bytes) {
        hex += kDigits[c >> 4];
        hex += kDigits[c & 0xf];
    }
    return hex;
}

// The event's map keys in wire order, which pins its exact shape.
std::vector<std::string> EventKeys(const std::string& event_bytes) {
    const auto handle = msgpack::unpack(event_bytes.data(), event_bytes.size());
    std::vector<std::string> keys;
    for (uint32_t i = 0; i < handle.get().via.map.size; ++i) {
        keys.push_back(MsgpackString(handle.get().via.map.ptr[i].key));
    }
    return keys;
}

// "event_type medium object_key size_bytes-or-hit", with "-" for nil/absent.
std::string DescribeEvent(const std::string& event_bytes) {
    const auto handle = msgpack::unpack(event_bytes.data(), event_bytes.size());
    const auto field = [&](const char* name) -> std::string {
        const auto* value = FindMapValue(handle.get(), name);
        if (value == nullptr || value->type == msgpack::type::NIL) return "-";
        if (value->type == msgpack::type::STR) return MsgpackString(*value);
        if (value->type == msgpack::type::BOOLEAN)
            return value->via.boolean ? "hit" : "miss";
        return std::to_string(value->as<uint64_t>());
    };
    const std::string last =
        field("hit") != "-" ? field("hit") : field("size_bytes");
    return field("event_type") + " " + field("medium") + " " +
           field("object_key") + " " + last;
}

UUID MountTestSegment(MasterService& service, const std::string& name) {
    Segment segment;
    segment.id = generate_uuid();
    segment.name = name;
    segment.te_endpoint = name;
    segment.base = 0x300000000;
    segment.size = 16 * 1024 * 1024;
    const UUID client = generate_uuid();
    EXPECT_TRUE(service.MountSegment(segment, client));
    return client;
}

// Calls every client read and lookup entry point for `key` and a missing key,
// plus the admin reads, which are not client reads.
void CallReadPaths(MasterService& service, const std::string& key) {
    const auto tenant = TenantId::Default();
    EXPECT_TRUE(service.GetReplicaList(key, tenant).has_value());
    EXPECT_TRUE(service.GetReplicaListForAdmin(key, tenant).has_value());
    service.BatchGetReplicaList({key, "missing"}, tenant);
    service.BatchGetReplicaListForAdmin({key}, tenant);
    EXPECT_TRUE(service.ExistKey(key, tenant).value());
    service.BatchExistKey({key, "missing"}, tenant);
    EXPECT_TRUE(service.ProbeKey(key, tenant).value());
    service.BatchProbeKey(GrantLeasePolicy{}, {key, "missing"}, tenant);
    service.BatchProbeKey(GrantLeasePolicy{ProbeLeaseMode::LastHitOnly, 1},
                          {key, "missing"}, tenant);
}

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

// With emit_access_events at its default (off), reads and lookups publish
// nothing and stored/removed keep the bytes the encoder produced before access
// events existed (timestamps zeroed).
TEST(KvEventPublisherTest, AccessEventsOffKeepsFramesUnchanged) {
    const std::string endpoint = MakeIpcEndpoint();
    MasterServiceConfig config;
    config.enable_kv_events = true;
    config.kv_events_bind_endpoint = endpoint;
    config.kv_events_backend_id = "access-off-test";
    config.default_kv_lease_ttl = 0;
    MasterService service(config);
    ScopedSubscriber subscriber;
    ASSERT_TRUE(subscriber.Connect(endpoint));

    const UUID client = MountTestSegment(service, "access_off_segment");
    const std::string key = "access_off_key";
    const auto tenant = TenantId::Default();
    ASSERT_TRUE(service.PutStart(client, key, tenant, 1024, ReplicateConfig{}));
    ASSERT_TRUE(service.PutEnd(client, key, tenant, ReplicaType::MEMORY));
    CallReadPaths(service, key);
    ASSERT_TRUE(service.Remove(key, tenant, true).has_value());

    const auto events = DrainEvents(subscriber.sub);
    ASSERT_EQ(events.size(), 2u);
    // The stored (21 keys) and removed (17 keys) maps as encoded before
    // access events existed, legacy aliases on (the default).
    EXPECT_EQ(Hex(events[0]),
              "de0015a86576656e745f696401a974696d657374616d7000aa6576656e745f74"
              "797065a673746f726564a474797065ab426c6f636b53746f726564aa6d6f6465"
              "6c5f6e616d65c0aa626c6f636b5f73697a65c0af6164646974696f6e616c5f73"
              "616c74c0a96c6f72615f6e616d65c0a974656e616e745f6964a764656661756c"
              "74aa6261636b656e645f6964af6163636573732d6f66662d74657374a66d6564"
              "69756da3637075a764705f72616e6b00a867726f75705f6964c0aa6f626a6563"
              "745f6b6579ae6163636573735f6f66665f6b6579aa7365715f68617368657390"
              "ac626c6f636b5f68617368657390aa73657373696f6e5f6964c0ae626173655f"
              "626c6f636b5f696478c0ab706172656e745f68617368c0a9746f6b656e5f6964"
              "73c0b1706172656e745f626c6f636b5f68617368c0");
    EXPECT_EQ(
        Hex(events[1]),
        "de0011a86576656e745f696402a974696d657374616d7000aa6576656e745f74"
        "797065a772656d6f766564a474797065ac426c6f636b52656d6f766564aa6d6f"
        "64656c5f6e616d65c0aa626c6f636b5f73697a65c0af6164646974696f6e616c"
        "5f73616c74c0a96c6f72615f6e616d65c0a974656e616e745f6964a764656661"
        "756c74aa6261636b656e645f6964af6163636573732d6f66662d74657374a66d"
        "656469756da3637075a764705f72616e6b00a867726f75705f6964c0aa6f626a"
        "6563745f6b6579ae6163636573735f6f66665f6b6579aa7365715f6861736865"
        "7390ac626c6f636b5f68617368657390ae626173655f626c6f636b5f696478c0");
}

TEST(KvEventPublisherTest, AccessEventsOffPublishNothing) {
    const std::string endpoint = MakeIpcEndpoint();
    KvEventPublisher publisher(MakeEnabledConfig(endpoint));
    ASSERT_FALSE(publisher.access_events_enabled());
    ScopedSubscriber subscriber;
    ASSERT_TRUE(subscriber.Connect(endpoint));

    publisher.PublishAccessed("k", "", "", "", KvEventPublisher::kMediumCpu,
                              4096);
    publisher.PublishLookup("k", "", true);
    publisher.PublishTransition("k", "", "", "", 0,
                                KvEventPublisher::kMediumCpu, 4096);
    const auto events = DrainEvents(subscriber.sub);
    ASSERT_EQ(events.size(), 1u);
    EXPECT_EQ(DescribeEvent(events[0]), "stored cpu k -");
}

// accessed/lookup share the queue and event_id sequence, have an exact map
// size, and never carry the legacy `type` (it has no vLLM equivalent).
TEST(KvEventPublisherTest, AccessEventShapes) {
    for (bool legacy : {false, true}) {
        SCOPED_TRACE(legacy);
        const std::string endpoint = MakeIpcEndpoint();
        KvEventConfig config = MakeEnabledConfig(endpoint);
        config.emit_legacy_compat_fields = legacy;
        config.emit_access_events = true;
        KvEventPublisher publisher(config);
        ASSERT_TRUE(publisher.access_events_enabled());
        ScopedSubscriber subscriber;
        ASSERT_TRUE(subscriber.Connect(endpoint));

        publisher.PublishTransition("k", "tenant-a", "group-a", "session-a", 0,
                                    KvEventPublisher::kMediumCpu, 4096);
        publisher.PublishAccessed("k", "tenant-a", "group-a", "session-a",
                                  KvEventPublisher::kMediumDisk, 4096);
        publisher.PublishLookup("missing", "", false);
        const auto events = DrainEvents(subscriber.sub);
        ASSERT_EQ(events.size(), 3u);

        const std::vector<std::string> envelope = {
            "event_id",   "timestamp",       "event_type", "model_name",
            "block_size", "additional_salt", "lora_name",  "tenant_id",
            "backend_id", "medium",          "dp_rank"};
        std::vector<std::string> stored = envelope;
        if (legacy) stored.insert(stored.begin() + 3, "type");
        stored.insert(stored.end(), {"group_id", "object_key", "seq_hashes"});
        if (legacy) stored.push_back("block_hashes");
        stored.insert(stored.end(), {"session_id", "base_block_idx",
                                     "parent_hash", "token_ids"});
        if (legacy) stored.push_back("parent_block_hash");
        stored.push_back("size_bytes");
        std::vector<std::string> accessed = envelope;
        accessed.insert(accessed.end(),
                        {"group_id", "object_key", "session_id", "size_bytes"});
        std::vector<std::string> lookup = envelope;
        lookup.insert(lookup.end(), {"object_key", "hit"});
        ASSERT_EQ(EventKeys(events[0]), stored);
        ASSERT_EQ(EventKeys(events[1]), accessed);
        ASSERT_EQ(EventKeys(events[2]), lookup);

        EXPECT_EQ(DescribeEvent(events[0]), "stored cpu k 4096");
        EXPECT_EQ(DescribeEvent(events[1]), "accessed disk k 4096");
        EXPECT_EQ(DescribeEvent(events[2]), "lookup - missing miss");
        for (uint64_t i = 0; i < events.size(); ++i) {
            const auto event =
                msgpack::unpack(events[i].data(), events[i].size());
            EXPECT_EQ(FindMapValue(event.get(), "event_id")->as<uint64_t>(),
                      i + 1);
        }
        const auto accessed_event =
            msgpack::unpack(events[1].data(), events[1].size());
        EXPECT_EQ(
            MsgpackString(*FindMapValue(accessed_event.get(), "group_id")),
            "group-a");
        EXPECT_EQ(
            MsgpackString(*FindMapValue(accessed_event.get(), "session_id")),
            "session-a");
        EXPECT_EQ(
            MsgpackString(*FindMapValue(accessed_event.get(), "tenant_id")),
            "tenant-a");
        const auto lookup_event =
            msgpack::unpack(events[2].data(), events[2].size());
        EXPECT_EQ(MsgpackString(*FindMapValue(lookup_event.get(), "tenant_id")),
                  "default");
    }
}

// Client reads publish `accessed` with the offered tier and the object size,
// existence queries publish one `lookup` per key, and admin reads publish
// nothing.
TEST(KvEventPublisherTest, MasterPublishesAccessAndLookupEvents) {
    const std::string endpoint = MakeIpcEndpoint();
    MasterServiceConfig config;
    config.enable_kv_events = true;
    config.kv_events_bind_endpoint = endpoint;
    config.kv_events_backend_id = "access-on-test";
    config.kv_events_emit_access_events = true;
    config.default_kv_lease_ttl = 0;
    MasterService service(config);
    test::MasterServiceTestPeer peer(service);
    ScopedSubscriber subscriber;
    ASSERT_TRUE(subscriber.Connect(endpoint));

    const UUID client = MountTestSegment(service, "access_on_segment");
    const std::string key = "access_on_key";
    const auto tenant = TenantId::Default();
    ASSERT_TRUE(service.PutStart(client, key, tenant, 1024, ReplicateConfig{}));
    auto nof_allocator =
        std::make_shared<DummyBufferAllocator>("live-nof", "live-nof");
    using Accessor = test::MasterServiceTestPeer::MetadataAccessorRW;
    {
        Accessor accessor(&service, {tenant, key}, Accessor::AsIs{});
        ASSERT_TRUE(accessor.IsPublished());
        std::vector<Replica> replicas;
        replicas.emplace_back(
            std::make_unique<AllocatedBuffer>(nof_allocator, nullptr, 1024),
            ReplicaStatus::PROCESSING, ReplicaType::NOF_SSD);
        accessor.Get().AddReplicas(std::move(replicas));
    }
    ASSERT_TRUE(service.PutEnd(client, key, tenant, ReplicaType::ALL));
    CallReadPaths(service, key);
    // Evicting the memory replica leaves only disk to offer.
    peer.RunBatchEvictForTesting(1.0, 1.0);
    ASSERT_TRUE(service.GetReplicaList(key, tenant).has_value());

    std::vector<std::string> described;
    for (const auto& event : DrainEvents(subscriber.sub)) {
        described.push_back(DescribeEvent(event));
    }
    const std::vector<std::string> expected = {
        "stored cpu access_on_key 1024",
        "stored disk access_on_key 1024",
        "accessed cpu access_on_key 1024",  // GetReplicaList
        "accessed cpu access_on_key 1024",  // BatchGetReplicaList
        "lookup - access_on_key hit",       // ExistKey
        "lookup - access_on_key hit",       // BatchExistKey
        "lookup - missing miss",
        "lookup - access_on_key hit",  // ProbeKey
        "lookup - access_on_key hit",  // BatchProbeKey, no lease
        "lookup - missing miss",
        "lookup - access_on_key hit",  // BatchProbeKey, LastHitOnly
        "lookup - missing miss",
        "removed cpu access_on_key -",
        "accessed disk access_on_key 1024",
    };
    EXPECT_EQ(described, expected);
}

#endif  // MOONCAKE_ENABLE_KV_EVENTS

}  // namespace
}  // namespace mooncake
