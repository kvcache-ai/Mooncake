#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstring>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <unistd.h>
#include <vector>

#include "kv_event/kv_event_publisher.h"
#include "master_service.h"
#include "master_service/master_service_test_peer.h"
#include "metadata/namespace.h"

#if defined(MOONCAKE_ENABLE_KV_EVENTS) && MOONCAKE_ENABLE_KV_EVENTS
#include <msgpack.hpp>
#include <zmq.h>

#include "ha/snapshot/batch_oplog/promotion.h"
#include "ha/standby_metadata_store.h"
#endif

namespace mooncake {
namespace {

constexpr size_t kRestoreSegmentBase = 0x300000000ULL;
constexpr size_t kRestoreSegmentSize = 16ULL * 1024ULL * 1024ULL;

void PublishDiskObject(metadata::Namespace& ns, const std::string& key,
                       UUID client_id = UUID{1, 1}) {
    auto guard = ns.objects.WriteKey(key);
    std::vector<Replica> reps;
    reps.emplace_back("/tmp/" + key, 128, ReplicaStatus::COMPLETE);
    guard.Publish(size_t{1}, std::string{}, ObjectDataType::UNKNOWN, false,
                  std::nullopt);
    ASSERT_TRUE(guard.metadata()
                    .BeginWrite(0, 128, std::move(reps), client_id, "",
                                std::chrono::system_clock::now())
                    .has_value());
}

UUID MountTestSegment(MasterService& service, const std::string& name = "ep1",
                      size_t base = kRestoreSegmentBase,
                      size_t size = kRestoreSegmentSize) {
    Segment segment;
    segment.id = generate_uuid();
    segment.name = name;
    segment.base = base;
    segment.size = size;
    segment.te_endpoint = name;
    const UUID client_id = generate_uuid();
    EXPECT_TRUE(service.MountSegment(segment, client_id).has_value());
    return client_id;
}

void PutCompletedCpuObject(MasterService& service, const UUID& client_id,
                           const std::string& key, uint64_t size = 128,
                           const TenantId& tenant = TenantId::Default()) {
    ReplicateConfig cfg;
    cfg.replica_num = 1;
    ASSERT_TRUE(
        service.PutStart(client_id, key, tenant, size, cfg).has_value());
    ASSERT_TRUE(service.PutEnd(client_id, key, tenant, ReplicaType::MEMORY)
                    .has_value());
}

MasterServiceConfig MakeKvMasterConfig(const std::string& endpoint,
                                       const std::string& backend_id,
                                       uint64_t lease_ttl_ms = 60000) {
    MasterServiceConfig config;
    config.enable_kv_events = true;
    config.kv_events_bind_endpoint = endpoint;
    config.kv_events_backend_id = backend_id;
    config.default_kv_lease_ttl = lease_ttl_ms;
    return config;
}

TEST(KvEventPublisherTest, DisabledPublisherIsNoop) {
    KvEventConfig config;
    config.enabled = false;
    KvEventPublisher publisher(config);

    // Stop-before-start must complete cleanly.
    publisher.Stop();
    EXPECT_FALSE(publisher.enabled());
    EXPECT_EQ(std::nullopt, publisher.ReadEpoch(TenantId::Default()));
    EXPECT_EQ(std::nullopt, publisher.SnapshotEpochs());
    EXPECT_EQ(ErrorCode::OK, publisher.Start());
    EXPECT_FALSE(publisher.enabled());
    EXPECT_EQ(std::nullopt, publisher.ReadEpoch(TenantId::Default()));
    EXPECT_EQ(std::nullopt, publisher.SnapshotEpochs());

    publisher.PublishTransition("42", "default", "", "session",
                                KvEventPublisher::kMediumCpu,
                                KvEventPublisher::kMediumDisk);
    publisher.PublishCleared("tenant-a");
    publisher.PublishClearedIfEpochUnchanged(TenantId("tenant-a"), 0);
    EXPECT_EQ(0u, publisher.cleared_published_count());
    EXPECT_EQ(0u, publisher.cleared_suppressed_count());

    metadata::Namespace ns(TenantId::Default(), nullptr, nullptr, nullptr,
                           &publisher);
    PublishDiskObject(ns, "inactive_k", UUID{1, 2});
    {
        auto guard = ns.objects.Write("inactive_k");
        ASSERT_TRUE(guard.has_value());
        guard->TearDown();
    }
    const auto stats = publisher.GetStats();
    EXPECT_EQ(stats.published_events, 0u);
    EXPECT_EQ(stats.dropped_events, 0u);

    publisher.Stop();
    publisher.Stop();
}

TEST(KvEventPublisherTest,
     SeedRestoredObjectSeedsUnmountedSegmentAndMultiPart) {
    // A restored object on a not-yet-remounted segment has a valid memory
    // allocator handle (has_invalid_mem_handle() == false). SeedRestoredObject
    // must mark it announced before Start() so a post-Start removal after
    // pre-Start remount does not drop the removed event.
    MasterServiceConfig cfg;
    MasterService service(cfg);
    StandbySegmentInfo seg;
    seg.segment_name = "ep_restore";
    seg.transport_endpoint = "ep_restore";
    seg.capacity = kRestoreSegmentSize;
    seg.is_memory_segment = true;

    StandbyObjectEntry entry;
    entry.tenant_id = "default";
    entry.key = "restored_before_remount";
    entry.metadata.client_id = UUID{1, 2};
    entry.metadata.size = 4096;
    AllocatedBuffer::Descriptor buf;
    buf.size_ = 4096;
    buf.buffer_address_ = kRestoreSegmentBase;
    buf.transport_endpoint_ = seg.transport_endpoint;
    Replica::Descriptor desc;
    desc.id = kRestoreSegmentBase;
    desc.descriptor_variant = MemoryDescriptor{buf};
    desc.status = ReplicaStatus::COMPLETE;
    entry.metadata.replicas.push_back(desc);

    ASSERT_TRUE(
        service.RestoreFromStandbySnapshot({entry}, 0, {seg}).has_value());
    auto guard = test::MasterServiceTestPeer::ReadObject(
        service, {TenantId::Default(), "restored_before_remount"});
    ASSERT_TRUE(guard.has_value());
    EXPECT_EQ(guard->state().announced_kv_media, KvEventPublisher::kMediumCpu);
    EXPECT_EQ(guard->state().live_kv_media, KvEventPublisher::kMediumCpu);

    // Multi-part mask must remain 0 while any part is missing or PROCESSING,
    // and become live once every part has a complete valid replica.
    metadata::Namespace ns(TenantId::Default());
    auto mp = ns.objects.WriteKey("mp_mask");
    mp.Publish(size_t{2}, std::string{}, ObjectDataType::UNKNOWN, false,
               std::nullopt);
    {
        std::vector<Replica> p0;
        p0.emplace_back("/tmp/mp_mask_0", 128, ReplicaStatus::COMPLETE);
        ASSERT_TRUE(mp.metadata()
                        .BeginWrite(0, 128, std::move(p0), UUID{1, 2}, "",
                                    std::chrono::system_clock::now())
                        .has_value());
    }
    KvEventPublisher::SeedRestoredObject(mp.metadata(), mp.state());
    EXPECT_EQ(mp.state().live_kv_media, 0u);
    {
        std::vector<Replica> p1;
        p1.emplace_back("/tmp/mp_mask_1", 128, ReplicaStatus::PROCESSING);
        ASSERT_TRUE(mp.metadata()
                        .BeginWrite(1, 128, std::move(p1), UUID{1, 2}, "",
                                    std::chrono::system_clock::now())
                        .has_value());
    }
    KvEventPublisher::SeedRestoredObject(mp.metadata(), mp.state());
    EXPECT_EQ(mp.state().live_kv_media, 0u);

    mp.metadata().MutablePart(1).replicas().front().mark_complete();
    KvEventPublisher::SeedRestoredObject(mp.metadata(), mp.state());
    EXPECT_EQ(mp.state().live_kv_media, KvEventPublisher::kMediumDisk);
    EXPECT_EQ(mp.state().announced_kv_media, KvEventPublisher::kMediumDisk);
}

#if !defined(MOONCAKE_ENABLE_KV_EVENTS) || !MOONCAKE_ENABLE_KV_EVENTS

TEST(KvEventPublisherTest, DisabledBuildStartRemainsInactiveEvenWhenEnabled) {
    KvEventConfig config;
    config.enabled = true;
    config.bind_endpoint = "tcp://127.0.0.1:*";
    config.backend_id = "disabled-build";

    KvEventPublisher publisher(config);
    EXPECT_EQ(ErrorCode::OK, publisher.Start());
    EXPECT_FALSE(publisher.enabled());
    EXPECT_EQ(std::nullopt, publisher.ReadEpoch(TenantId::Default()));
    EXPECT_EQ(std::nullopt, publisher.SnapshotEpochs());
    EXPECT_EQ(0u, publisher.GetStats().published_events);
    publisher.Stop();
    publisher.Stop();

    MasterService service(
        MakeKvMasterConfig("tcp://127.0.0.1:*", "disabled-build-master"));
    ErrorCode kv_err = ErrorCode::INTERNAL_ERROR;
    EXPECT_EQ(ErrorCode::OK, service.Start(&kv_err));
    EXPECT_EQ(ErrorCode::OK, kv_err);
    EXPECT_TRUE(service.IsStarted());
    EXPECT_EQ(MasterService::LifecycleState::kRunning,
              service.GetLifecycleState());
    EXPECT_FALSE(service.KvEventsEnabled());

    const UUID client_id = MountTestSegment(service, "ep1");
    PutCompletedCpuObject(service, client_id, "disabled_build_ok", 128);
    EXPECT_TRUE(service.ExistKey("disabled_build_ok", TenantId::Default())
                    .value_or(false));
    EXPECT_TRUE(
        service.Remove("disabled_build_ok", TenantId::Default(), /*force=*/true)
            .has_value());
    EXPECT_EQ(0u, service.GetKvEventStats().published_events);

    service.Stop();
    service.Stop();
}

#endif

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

    bool Connect(const std::string& endpoint, int timeout_ms = 2000,
                 bool handshake_sleep = true) {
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
        if (handshake_sleep) {
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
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
        ASSERT_EQ(ErrorCode::OK, publisher.Start());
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
    ASSERT_EQ(ErrorCode::OK, publisher.Start());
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
    ASSERT_EQ(ErrorCode::OK, publisher.Start());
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
    ASSERT_EQ(ErrorCode::OK, publisher.Start());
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
    ASSERT_EQ(ErrorCode::OK, publisher.Start());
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
    ASSERT_EQ(ErrorCode::OK, publisher.Start());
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
    ASSERT_EQ(ErrorCode::OK, publisher.Start());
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
        ASSERT_EQ(ErrorCode::OK, service.Start());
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
        ASSERT_EQ(ErrorCode::OK, service.Start());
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
        ASSERT_EQ(ErrorCode::OK, service.Start());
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
                EXPECT_EQ(accessor.Get().CountReplicas(),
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
            EXPECT_EQ(accessor.Get().CountReplicas(), surviving_nof ? 2u : 1u);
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
    ASSERT_EQ(ErrorCode::OK, service.Start());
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
    ASSERT_EQ(ErrorCode::OK, service.Start());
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
        ASSERT_EQ(ErrorCode::OK, service.Start());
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
    ASSERT_EQ(ErrorCode::OK, service.Start());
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
    ASSERT_EQ(ErrorCode::OK, publisher.Start());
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
    ASSERT_EQ(ErrorCode::OK, publisher.Start());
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
    ASSERT_EQ(ErrorCode::OK, publisher.Start());
    ScopedSubscriber subscriber;
    ASSERT_TRUE(subscriber.Connect(endpoint));

    publisher.PublishTransition("object-a", "tenant-a", "group-a", "", 0, 0);
    EXPECT_TRUE(ExpectNoMessage(subscriber.sub));
}

// A stored event says how many parts the object's content is split into, so a
// reader of a parted object learns the part index space from the event instead
// of from a read. An object of one part says one.
TEST(KvEventPublisherTest, StoredEventCarriesPartCount) {
    const std::string endpoint = MakeIpcEndpoint();
    KvEventPublisher publisher(MakeEnabledConfig(endpoint));
    ASSERT_EQ(ErrorCode::OK, publisher.Start());
    ScopedSubscriber subscriber;
    ASSERT_TRUE(subscriber.Connect(endpoint));

    publisher.PublishTransition("parted", "default", "", "", 0,
                                KvEventPublisher::kMediumCpu, 8);
    publisher.PublishTransition("single", "", "", "", 0,
                                KvEventPublisher::kMediumCpu);

    size_t seen = 0;
    while (seen < 2) {
        msgpack::object_handle payload;
        ASSERT_TRUE(ReceivePayload(subscriber.sub, &payload));
        for (uint32_t i = 0; i < EventCount(payload); ++i) {
            const auto& event = EventAt(payload, i);
            const auto* parts = FindMapValue(event, "part_count");
            ASSERT_NE(parts, nullptr);
            ASSERT_EQ(parts->type, msgpack::type::POSITIVE_INTEGER);
            const auto key = MsgpackString(*FindMapValue(event, "object_key"));
            if (key == "parted") {
                EXPECT_EQ(parts->via.u64, 8u);
            } else {
                EXPECT_EQ(key, "single");
                EXPECT_EQ(parts->via.u64, 1u);
            }
            ++seen;
        }
    }
}

namespace {

StandbyObjectEntry MakeStandbyCpuEntry(const std::string& key,
                                       uint64_t obj_size, uintptr_t addr,
                                       const std::string& endpoint,
                                       std::string tenant_id = "default") {
    StandbyObjectEntry entry;
    entry.tenant_id = std::move(tenant_id);
    entry.key = key;
    entry.metadata.client_id = {1, 2};
    entry.metadata.size = obj_size;
    AllocatedBuffer::Descriptor buf;
    buf.size_ = obj_size;
    buf.buffer_address_ = addr;
    buf.transport_endpoint_ = endpoint;
    Replica::Descriptor desc;
    desc.id = addr;
    desc.descriptor_variant = MemoryDescriptor{buf};
    desc.status = ReplicaStatus::COMPLETE;
    entry.metadata.replicas.push_back(desc);
    return entry;
}

StandbySegmentInfo MakeStandbyMemorySegment(const std::string& name,
                                            const std::string& endpoint,
                                            uint64_t capacity) {
    StandbySegmentInfo seg;
    seg.segment_name = name;
    seg.transport_endpoint = endpoint;
    seg.capacity = capacity;
    seg.is_memory_segment = true;
    return seg;
}

template <typename Pred>
bool PollUntil(Pred&& pred,
               std::chrono::milliseconds timeout = std::chrono::seconds(5)) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        if (pred()) {
            return true;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return pred();
}

class TcpPubBlocker {
   public:
    ~TcpPubBlocker() { Reset(); }

    bool Bind(const std::string& endpoint = "tcp://127.0.0.1:*") {
        Reset();
        ctx_ = zmq_ctx_new();
        if (!ctx_) return false;
        pub_ = zmq_socket(ctx_, ZMQ_PUB);
        if (!pub_) {
            Reset();
            return false;
        }
        const int linger = 0;
        zmq_setsockopt(pub_, ZMQ_LINGER, &linger, sizeof(linger));
        if (zmq_bind(pub_, endpoint.c_str()) != 0) {
            Reset();
            return false;
        }
        std::array<char, 128> buf{};
        size_t len = buf.size();
        if (zmq_getsockopt(pub_, ZMQ_LAST_ENDPOINT, buf.data(), &len) == 0) {
            endpoint_.assign(buf.data());
        }
        return !endpoint_.empty();
    }

    void Reset() {
        if (pub_) {
            zmq_close(pub_);
            pub_ = nullptr;
        }
        if (ctx_) {
            zmq_ctx_destroy(ctx_);
            ctx_ = nullptr;
        }
    }

    const std::string& endpoint() const noexcept { return endpoint_; }

   private:
    std::string endpoint_;
    void* ctx_{nullptr};
    void* pub_{nullptr};
};

std::string AllocateTcpEndpoint() {
    TcpPubBlocker probe;
    return probe.Bind() ? probe.endpoint() : std::string{};
}

bool IsEndpointUnbound(const std::string& endpoint) {
    if (endpoint.empty()) return false;
    TcpPubBlocker probe;
    return probe.Bind(endpoint);
}

// Synchronizes the asynchronous ZMQ SUB handshake without a fixed sleep by
// emitting probes via `emit_probe(probe_key)` until one arrives.
bool AwaitSubscription(
    void* socket, const std::function<void(const std::string&)>& emit_probe,
    uint64_t* probes_emitted = nullptr) {
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    uint64_t attempt = 0;
    while (std::chrono::steady_clock::now() < deadline) {
        const std::string probe_key =
            "__kv_pub_sub_sync_" + std::to_string(attempt++);
        emit_probe(probe_key);
        zmq_pollitem_t item{socket, 0, ZMQ_POLLIN, 0};
        if (zmq_poll(&item, 1, 25) > 0 && (item.revents & ZMQ_POLLIN) != 0) {
            msgpack::object_handle payload;
            if (ReceivePayload(socket, &payload)) {
                for (uint32_t i = 0; i < EventCount(payload); ++i) {
                    const auto* key =
                        FindMapValue(EventAt(payload, i), "object_key");
                    if (key != nullptr && MsgpackString(*key).rfind(
                                              "__kv_pub_sub_sync_", 0) == 0) {
                        while (zmq_poll(&item, 1, 5) > 0 &&
                               (item.revents & ZMQ_POLLIN) != 0 &&
                               ReceivePayload(socket, &payload)) {
                        }
                        if (probes_emitted != nullptr) {
                            *probes_emitted = attempt;
                        }
                        return true;
                    }
                }
            }
        }
    }
    return false;
}

std::vector<std::pair<std::string, std::string>> CollectUntilEvent(
    void* socket, std::string_view target_type,
    std::string_view target_key = "") {
    std::vector<std::pair<std::string, std::string>> seen;
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (std::chrono::steady_clock::now() < deadline) {
        zmq_pollitem_t item{socket, 0, ZMQ_POLLIN, 0};
        if (zmq_poll(&item, 1, 50) <= 0 || (item.revents & ZMQ_POLLIN) == 0) {
            continue;
        }
        msgpack::object_handle payload;
        if (!ReceivePayload(socket, &payload)) {
            continue;
        }
        bool matched = false;
        for (uint32_t i = 0; i < EventCount(payload); ++i) {
            const auto& ev = EventAt(payload, i);
            const auto* type = FindMapValue(ev, "event_type");
            const auto* key = FindMapValue(ev, "object_key");
            const std::string t = type ? MsgpackString(*type) : std::string{};
            const std::string k = key ? MsgpackString(*key) : std::string{};
            seen.emplace_back(t, k);
            if (t == target_type && (target_key.empty() || k == target_key)) {
                matched = true;
            }
        }
        if (matched) {
            break;
        }
    }
    return seen;
}

}  // namespace

TEST(KvEventPublisherTest, DirectObserverEpochClearOrderingAndStopDrain) {
    const std::string endpoint = AllocateTcpEndpoint();
    ASSERT_FALSE(endpoint.empty());

    KvEventConfig config = MakeEnabledConfig(endpoint);
    config.removal_batch_timeout_us = 2000000;  // 2s coalesce window
    KvEventPublisher publisher(config);
    EXPECT_TRUE(IsEndpointUnbound(endpoint));
    publisher.Stop();  // Stop-before-Start is safe.

    ASSERT_EQ(ErrorCode::OK, publisher.Start());
    EXPECT_TRUE(publisher.enabled());
    EXPECT_FALSE(IsEndpointUnbound(endpoint));

    metadata::Namespace ns(TenantId::Default(), nullptr, nullptr, nullptr,
                           &publisher);
    ScopedSubscriber subscriber;
    ASSERT_TRUE(subscriber.Connect(endpoint, 2000, /*handshake_sleep=*/false));
    uint64_t probes_emitted = 0;
    ASSERT_TRUE(AwaitSubscription(
        subscriber.sub,
        [&](const std::string& probe_key) { PublishDiskObject(ns, probe_key); },
        &probes_emitted));

    // Order 1 (stored before clear check -> cleared suppressed), exercising
    // both ReadEpoch (tenant-scoped) and SnapshotEpochs (global).
    for (const bool use_snapshot : {false, true}) {
        const auto pre_epoch = publisher.ReadEpoch(TenantId::Default());
        const auto snapshot = publisher.SnapshotEpochs();
        ASSERT_TRUE(pre_epoch.has_value());
        ASSERT_TRUE(snapshot.has_value());

        const std::string racer = use_snapshot ? "racer_snap" : "racer_read";
        PublishDiskObject(ns, racer, UUID{1, 2});
        EXPECT_EQ(*pre_epoch + 1, *publisher.ReadEpoch(TenantId::Default()));

        const uint64_t prev_suppressed = publisher.cleared_suppressed_count();
        if (use_snapshot) {
            publisher.PublishClearedIfEpochUnchanged(TenantId::Default(),
                                                     *snapshot);
        } else {
            publisher.PublishClearedIfEpochUnchanged(TenantId::Default(),
                                                     *pre_epoch);
        }
        EXPECT_EQ(prev_suppressed + 1, publisher.cleared_suppressed_count());

        const std::string sentinel =
            use_snapshot ? "sentinel_snap" : "sentinel_read";
        PublishDiskObject(ns, sentinel, UUID{1, 3});
        const auto events =
            CollectUntilEvent(subscriber.sub, "stored", sentinel);
        EXPECT_TRUE(
            std::any_of(events.begin(), events.end(), [&](const auto& e) {
                return e.first == "stored" && e.second == racer;
            }));
        EXPECT_FALSE(
            std::any_of(events.begin(), events.end(),
                        [](const auto& e) { return e.first == "cleared"; }));
    }

    // Order 2 (cleared before stored) -> wire sees cleared then stored.
    const uint64_t epoch = *publisher.ReadEpoch(TenantId::Default());
    const uint64_t prev_published = publisher.cleared_published_count();
    publisher.PublishClearedIfEpochUnchanged(TenantId::Default(), epoch);
    EXPECT_EQ(prev_published + 1, publisher.cleared_published_count());

    PublishDiskObject(ns, "after_clear", UUID{1, 4});
    const auto ordered =
        CollectUntilEvent(subscriber.sub, "stored", "after_clear");
    int cleared_idx = -1;
    int stored_idx = -1;
    for (int i = 0; i < static_cast<int>(ordered.size()); ++i) {
        if (cleared_idx < 0 && ordered[i].first == "cleared") cleared_idx = i;
        if (ordered[i].first == "stored" &&
            ordered[i].second == "after_clear") {
            stored_idx = i;
        }
    }
    EXPECT_GE(cleared_idx, 0);
    EXPECT_GT(stored_idx, cleared_idx);

    const uint64_t expected_before_rm = probes_emitted + 6;
    ASSERT_TRUE(PollUntil([&] {
        return publisher.GetStats().published_events == expected_before_rm;
    }));

    // TearDown retracts without bumping epoch; Stop() interrupts the 2s
    // removal coalesce window, drains promptly, unbinds the socket, and keeps
    // cumulative published_events readable with no zero window.
    const uint64_t epoch_before_td = *publisher.ReadEpoch(TenantId::Default());
    {
        auto guard = ns.objects.Write("after_clear");
        ASSERT_TRUE(guard.has_value());
        guard->TearDown();
    }
    EXPECT_EQ(epoch_before_td, *publisher.ReadEpoch(TenantId::Default()));

    const auto stop_begin = std::chrono::steady_clock::now();
    publisher.Stop();
    EXPECT_LT(std::chrono::steady_clock::now() - stop_begin,
              std::chrono::seconds(1));
    EXPECT_FALSE(publisher.enabled());
    EXPECT_TRUE(IsEndpointUnbound(endpoint));
    EXPECT_EQ(expected_before_rm + 1, publisher.GetStats().published_events);
    publisher.Stop();
}

TEST(KvEventPublisherTest, PrivateRestoreAndRetryKeepEndpointUnbound) {
    const std::string endpoint = AllocateTcpEndpoint();
    ASSERT_FALSE(endpoint.empty());

    // HA enables durable repairs. An empty connection string leaves the
    // writer unavailable so a conflict forces rollback after installation.
    MasterServiceConfig config =
        MakeKvMasterConfig(endpoint, "private-restore");
    config.enable_ha = true;
    config.enable_oplog = true;
    config.cluster_id = "late-repair-rollback-cluster";
    config.ha_backend_connstring = "";

    MasterService service(config);
    EXPECT_FALSE(service.IsStarted());
    EXPECT_FALSE(service.KvEventsEnabled());
    EXPECT_EQ(0u, service.GetKvEventStats().published_events);
    EXPECT_TRUE(IsEndpointUnbound(endpoint));

    // Early invalid-segment failure leaves endpoint unbound and silent.
    StandbySegmentInfo invalid_seg;
    invalid_seg.is_memory_segment = true;
    invalid_seg.capacity = 4096;
    EXPECT_FALSE(service
                     .RestoreFromStandbySnapshot(
                         {}, /*initial_oplog_sequence_id=*/0, {invalid_seg})
                     .has_value());
    EXPECT_FALSE(service.KvEventsEnabled());
    EXPECT_EQ(0u, service.GetKvEventStats().published_events);
    EXPECT_TRUE(IsEndpointUnbound(endpoint));

    // Late durable-repair failure after installing `surviving_key` rolls back
    // the installed object while keeping the endpoint unbound and silent.
    [[maybe_unused]] const UUID client_id = MountTestSegment(service, "ep1");
    const auto seg =
        MakeStandbyMemorySegment("ep1", "ep1", kRestoreSegmentSize);
    auto surviving =
        MakeStandbyCpuEntry("surviving_key", 128, kRestoreSegmentBase, "ep1");
    auto overlap_a = MakeStandbyCpuEntry("overlap_a", 128,
                                         kRestoreSegmentBase + 4096, "ep1");
    auto overlap_b = MakeStandbyCpuEntry(
        "overlap_b", 128, kRestoreSegmentBase + 4096 + 64, "ep1");
    const auto repair_fail = service.RestoreFromStandbySnapshot(
        {surviving, overlap_a, overlap_b}, 0, {seg});
    ASSERT_FALSE(repair_fail.has_value());
    EXPECT_EQ(ErrorCode::INTERNAL_ERROR, repair_fail.error());
    EXPECT_FALSE(
        service.ExistKey("surviving_key", TenantId::Default()).value_or(true));
    EXPECT_FALSE(service.KvEventsEnabled());
    EXPECT_EQ(0u, service.GetKvEventStats().published_events);
    EXPECT_TRUE(IsEndpointUnbound(endpoint));

    // A clean retry succeeds, leaving the endpoint unbound until Start().
    auto valid_entry =
        MakeStandbyCpuEntry("restored_k", 128, kRestoreSegmentBase, "ep1");
    ASSERT_TRUE(service.RestoreFromStandbySnapshot({valid_entry}, 0, {seg})
                    .has_value());
    EXPECT_TRUE(
        service.ExistKey("restored_k", TenantId::Default()).value_or(false));
    EXPECT_FALSE(service.KvEventsEnabled());
    EXPECT_EQ(0u, service.GetKvEventStats().published_events);
    EXPECT_TRUE(IsEndpointUnbound(endpoint));

    ASSERT_EQ(ErrorCode::OK, service.Start());
    EXPECT_EQ(MasterService::LifecycleState::kRunning,
              service.GetLifecycleState());
    EXPECT_TRUE(service.IsStarted());
    EXPECT_TRUE(service.KvEventsEnabled());
    EXPECT_FALSE(IsEndpointUnbound(endpoint));
    EXPECT_EQ(0u, service.GetKvEventStats().published_events);
    EXPECT_EQ(ErrorCode::OK, service.Start());

    service.Stop();
    EXPECT_TRUE(IsEndpointUnbound(endpoint));
}

TEST(KvEventPublisherTest, FirstEventAfterRestoreIsRemovedAndNewKeyIsStored) {
    for (const bool use_promotion : {false, true}) {
        SCOPED_TRACE(use_promotion ? "batch_oplog_promotion" : "snapshot");
        const std::string endpoint = MakeIpcEndpoint();

        MasterService service(
            MakeKvMasterConfig(endpoint, use_promotion ? "promo-first-event"
                                                       : "snap-first-event"));
        const UUID client_id = MountTestSegment(service, "ep1");
        const auto seg =
            MakeStandbyMemorySegment("ep1", "ep1", kRestoreSegmentSize);
        const std::string restored_key =
            use_promotion ? "restored_promo" : "restored_snap";
        const std::string fresh_key =
            use_promotion ? "fresh_promo" : "fresh_snap";
        auto restored =
            MakeStandbyCpuEntry(restored_key, 128, kRestoreSegmentBase, "ep1");

        if (!use_promotion) {
            ASSERT_TRUE(service.RestoreFromStandbySnapshot({restored}, 0, {seg})
                            .has_value());
        } else {
            auto metadata = std::make_unique<StandbyMetadataStore>();
            ASSERT_TRUE(metadata->PutMetadata("default", restored_key,
                                              restored.metadata));
            BatchOpLogPromotionHandoff handoff;
            handoff.metadata_store = std::move(metadata);
            handoff.segments = {seg};
            handoff.applied_cursor = {.batch_id = 1, .last_seq = 1};
            handoff.max_replica_id = kRestoreSegmentBase;
            ASSERT_TRUE(
                service.RestoreFromBatchOpLogPromotion(handoff, 1).has_value());
        }

        ASSERT_EQ(ErrorCode::OK, service.Start());
        ASSERT_EQ(0u, service.GetKvEventStats().published_events);

        ScopedSubscriber subscriber;
        ASSERT_TRUE(
            subscriber.Connect(endpoint, 2000, /*handshake_sleep=*/false));
        uint64_t probes_emitted = 0;
        ASSERT_TRUE(AwaitSubscription(
            subscriber.sub,
            [&](const std::string& probe_key) {
                PutCompletedCpuObject(service, client_id, probe_key, 64);
            },
            &probes_emitted));

        ASSERT_TRUE(
            service.Remove(restored_key, TenantId::Default(), /*force=*/true)
                .has_value());
        const auto removed =
            CollectUntilEvent(subscriber.sub, "removed", restored_key);
        int removed_cnt = 0;
        int stored_cnt = 0;
        for (const auto& [type, key] : removed) {
            if (key == restored_key) {
                if (type == "removed") ++removed_cnt;
                if (type == "stored") ++stored_cnt;
            }
        }
        EXPECT_EQ(1, removed_cnt);
        EXPECT_EQ(0, stored_cnt);
        ASSERT_TRUE(PollUntil([&] {
            return service.GetKvEventStats().published_events >=
                   probes_emitted + 1;
        }));
        EXPECT_EQ(probes_emitted + 1,
                  service.GetKvEventStats().published_events);

        PutCompletedCpuObject(service, client_id, fresh_key, 128);
        const auto fresh =
            CollectUntilEvent(subscriber.sub, "stored", fresh_key);
        EXPECT_TRUE(std::any_of(fresh.begin(), fresh.end(), [&](const auto& e) {
            return e.first == "stored" && e.second == fresh_key;
        }));

        service.Stop();
        EXPECT_EQ(probes_emitted + 2,
                  service.GetKvEventStats().published_events);
    }
}

TEST(KvEventPublisherTest, WorkerAndIngressWaitForPublisherStartupBeforeEvict) {
    const std::string endpoint = MakeIpcEndpoint();

    MasterServiceConfig config =
        MakeKvMasterConfig(endpoint, "worker-order", /*lease_ttl_ms=*/0);
    config.eviction_high_watermark_ratio = 0.0;
    config.eviction_ratio = 1.0;

    MasterService service(config);
    const auto seg =
        MakeStandbyMemorySegment("ep1", "ep1", kRestoreSegmentSize);
    auto restored =
        MakeStandbyCpuEntry("evict_target", 4096, kRestoreSegmentBase, "ep1");

    ASSERT_TRUE(
        service.RestoreFromStandbySnapshot({restored}, 0, {seg}).has_value());

    Segment segment;
    segment.id = generate_uuid();
    segment.name = seg.segment_name;
    segment.te_endpoint = seg.transport_endpoint;
    segment.base = kRestoreSegmentBase;
    segment.size = seg.capacity;
    ASSERT_TRUE(service.ReMountSegment({segment}, generate_uuid()).has_value());

    EXPECT_FALSE(service.IsStarted());
    EXPECT_FALSE(service.KvEventsEnabled());
    for (int i = 0; i < 16; ++i) {
        EXPECT_TRUE(service.ProbeKey("evict_target", TenantId::Default())
                        .value_or(false));
        std::this_thread::yield();
    }
    EXPECT_EQ(0u, service.GetKvEventStats().published_events);

    ASSERT_EQ(ErrorCode::OK, service.Start());
    ASSERT_TRUE(service.IsStarted());
    ASSERT_TRUE(service.KvEventsEnabled());

    ASSERT_TRUE(PollUntil([&]() {
        if (service.GetKvEventStats().published_events != 1) {
            return false;
        }
        const auto exists =
            service.ProbeKey("evict_target", TenantId::Default());
        return exists.has_value() && !exists.value();
    }));
    const auto stats = service.GetKvEventStats();
    EXPECT_EQ(1u, stats.published_events);
    EXPECT_EQ(0u, stats.dropped_events);

    service.Stop();
}

TEST(KvEventPublisherTest, BindFailureReportsErrorAndMasterContinuesServing) {
    TcpPubBlocker blocker;
    ASSERT_TRUE(blocker.Bind());
    const std::string& endpoint = blocker.endpoint();

    KvEventConfig pub_cfg = MakeEnabledConfig(endpoint);
    KvEventPublisher direct_pub(pub_cfg);
    EXPECT_NE(ErrorCode::OK, direct_pub.Start());
    EXPECT_FALSE(direct_pub.enabled());
    direct_pub.Stop();

    MasterService service(MakeKvMasterConfig(endpoint, "bind-fail-master"));
    ErrorCode kv_err = ErrorCode::OK;
    ASSERT_EQ(ErrorCode::OK, service.Start(&kv_err));
    EXPECT_NE(ErrorCode::OK, kv_err);
    EXPECT_TRUE(service.IsStarted());
    EXPECT_EQ(MasterService::LifecycleState::kRunning,
              service.GetLifecycleState());
    EXPECT_FALSE(service.KvEventsEnabled());

    ErrorCode repeat_kv_err = ErrorCode::INTERNAL_ERROR;
    EXPECT_EQ(ErrorCode::OK, service.Start(&repeat_kv_err));
    EXPECT_EQ(ErrorCode::OK, repeat_kv_err);

    const UUID client_id = MountTestSegment(service, "ep1");
    PutCompletedCpuObject(service, client_id, "serving_ok", 256);
    EXPECT_TRUE(
        service.ExistKey("serving_ok", TenantId::Default()).value_or(false));
    EXPECT_TRUE(
        service.GetReplicaList("serving_ok", TenantId::Default()).has_value());
    EXPECT_TRUE(
        service.Remove("serving_ok", TenantId::Default(), /*force=*/true)
            .has_value());
    EXPECT_EQ(0u, service.GetKvEventStats().published_events);

    service.Stop();
}

#endif  // MOONCAKE_ENABLE_KV_EVENTS

}  // namespace
}  // namespace mooncake
