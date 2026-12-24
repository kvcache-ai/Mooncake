#include <gtest/gtest.h>
#include <glog/logging.h>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <mutex>
#include <stop_token>
#include <thread>
#include <vector>
#define private public
#define protected public
#include "master/p2p_client_manager.h"
#undef private
#undef protected
#include "master/p2p_client_meta.h"
#include "master/p2p_master_metric_manager.h"
#include <set>

namespace mooncake {

class P2PClientManagerTest : public ::testing::Test {
   protected:
    void SetUp() override {
        google::InitGoogleLogging("P2PClientManagerTest");
        FLAGS_logtostderr = 1;
    }

    void TearDown() override { google::ShutdownGoogleLogging(); }

    std::unique_ptr<P2PClientManager> create_manager_(
        int64_t disconnect_sec = 2, int64_t crash_sec = 5,
        ViewVersionId view_version = 1) {
        return std::make_unique<P2PClientManager>(disconnect_sec, crash_sec,
                                                  view_version);
    }

    P2PRegisterClientRequest make_p2p_register_request_(
        UUID client_id = {100, 200}, const std::string& ip = "10.0.0.1",
        uint16_t rpc_port = 50051, std::vector<P2PSegment> segments = {}) {
        P2PRegisterClientRequest req;
        req.client_id = client_id;
        req.ip_address = ip;
        req.rpc_port = rpc_port;
        req.segments = std::move(segments);
        return req;
    }

    P2PSegment make_p2p_segment_(UUID id, const std::string& name = "seg",
                                 size_t size = 1024 * 1024, int priority = 1) {
        return P2PSegment{
            .id = id,
            .name = name,
            .size = size,
            .priority = priority,
            .tags = {},
            .memory_type = MemoryType::DRAM,
            .usage = 0,
        };
    }
};

// ============================================================
// RegisterClient
// ============================================================

TEST_F(P2PClientManagerTest, RegisterClientSuccess) {
    auto mgr = create_manager_();
    mgr->start();

    auto seg = make_p2p_segment_({1, 1}, "seg1");
    auto req = make_p2p_register_request_({100, 200}, "10.0.0.1", 50051, {seg});

    auto res = mgr->register_client(req);
    ASSERT_TRUE(res.has_value());
    EXPECT_EQ(res.value(), 1);
}

TEST_F(P2PClientManagerTest, TimeoutPolicyIsIsolatedBetweenManagers) {
    auto long_lived = create_manager_(100, 200);
    const UUID first_id{101, 201};
    const UUID short_id{102, 202};
    const UUID later_id{103, 203};
    ASSERT_TRUE(
        long_lived->register_client(make_p2p_register_request_(first_id))
            .has_value());
    auto short_lived = create_manager_(1, 2);
    ASSERT_TRUE(
        short_lived->register_client(make_p2p_register_request_(short_id))
            .has_value());
    ASSERT_TRUE(
        long_lived->register_client(make_p2p_register_request_(later_id))
            .has_value());
    const auto previous =
        std::chrono::steady_clock::now() - std::chrono::seconds(3);
    for (auto id : {first_id, later_id}) {
        auto client = long_lived->get_client(id);
        ASSERT_NE(client, nullptr);
        client->health_state_.last_heartbeat = previous;
        EXPECT_EQ(client->check_health().second, P2PClientStatus::HEALTH);
    }
    auto client = short_lived->get_client(short_id);
    ASSERT_NE(client, nullptr);
    client->health_state_.last_heartbeat = previous;
    EXPECT_EQ(client->check_health().second, P2PClientStatus::CRASHED);
}

TEST_F(P2PClientManagerTest, RegisterClientDuplicate) {
    auto mgr = create_manager_();
    mgr->start();

    auto req = make_p2p_register_request_();
    ASSERT_TRUE(mgr->register_client(req).has_value());

    // Second registration with same client_id should fail
    auto res = mgr->register_client(req);
    EXPECT_FALSE(res.has_value());
    EXPECT_EQ(res.error(), ErrorCode::CLIENT_ALREADY_EXISTS);
}

TEST_F(P2PClientManagerTest, RegisterComplexScenario) {
    auto mgr = create_manager_();
    mgr->start();

    // 1. Register multiple clients, where some share common segment names
    auto common_seg_name = "shared_name";
    for (int i = 0; i < 5; i++) {
        std::string seg_name = (i < 3) ? ("seg_" + std::to_string(i))
                                       : std::string(common_seg_name);
        auto seg = make_p2p_segment_({static_cast<uint64_t>(i), 0}, seg_name);
        auto req = make_p2p_register_request_({static_cast<uint64_t>(i), 0},
                                              "10.0.0." + std::to_string(i),
                                              50051, {seg});
        ASSERT_TRUE(mgr->register_client(req).has_value());
    }
    EXPECT_EQ(mgr->get_all_clients().size(), 5);

    // 2. Register a client with multiple segments
    UUID client_id3 = {999, 999};
    std::vector<P2PSegment> segs;
    for (int i = 0; i < 5; i++) {
        segs.push_back(make_p2p_segment_({999, static_cast<uint64_t>(i)},
                                         "c3_seg_" + std::to_string(i)));
    }
    auto req3 =
        make_p2p_register_request_(client_id3, "10.0.0.254", 50051, segs);
    ASSERT_TRUE(mgr->register_client(req3).has_value());

    // Final verification
    EXPECT_EQ(mgr->get_all_clients().size(), 6);
    auto client3 = mgr->get_client(client_id3);
    ASSERT_NE(client3, nullptr);
    auto segments_res = client3->get_segments();
    ASSERT_TRUE(segments_res.has_value());
    EXPECT_EQ(segments_res->size(), 5);
}

// ============================================================
// UnregisterClient
// ============================================================

TEST_F(P2PClientManagerTest, UnregisterClientSuccess) {
    std::atomic<int> removal_count{0};
    auto mgr = create_manager_();
    mgr->set_segment_removal_callback(
        [&removal_count](const P2PRouteLocation&) {
            removal_count.fetch_add(1);
        });
    mgr->start();

    UUID client_id = {100, 200};
    auto seg1 = make_p2p_segment_({1, 1}, "seg1");
    auto seg2 = make_p2p_segment_({1, 2}, "seg2");
    auto req =
        make_p2p_register_request_(client_id, "10.0.0.1", 50051, {seg1, seg2});
    ASSERT_TRUE(mgr->register_client(req).has_value());
    EXPECT_EQ(mgr->get_all_clients().size(), 1);

    auto res = mgr->unregister_client(client_id);
    ASSERT_TRUE(res.has_value());

    // Client and all its segments are gone.
    EXPECT_EQ(mgr->get_client(client_id), nullptr);
    EXPECT_EQ(mgr->get_all_clients().size(), 0);
    // Both segments unmounted -> removal callback fired twice.
    EXPECT_EQ(removal_count.load(), 2);
}

TEST_F(P2PClientManagerTest, UnregisterClientNotFoundIsIdempotent) {
    auto mgr = create_manager_();
    mgr->start();

    // Unregistering an absent client is a no-op success.
    auto res = mgr->unregister_client({999, 999});
    EXPECT_TRUE(res.has_value());
}

TEST_F(P2PClientManagerTest, UnregisterThenReRegister) {
    auto mgr = create_manager_();
    mgr->start();

    UUID client_id = {100, 200};
    auto seg = make_p2p_segment_({1, 1}, "seg1");
    ASSERT_TRUE(mgr->register_client(make_p2p_register_request_(
                                         client_id, "10.0.0.1", 50051, {seg}))
                    .has_value());

    ASSERT_TRUE(mgr->unregister_client(client_id).has_value());
    EXPECT_EQ(mgr->get_client(client_id), nullptr);

    // Re-registering the same client_id succeeds (no CLIENT_ALREADY_EXISTS).
    ASSERT_TRUE(mgr->register_client(make_p2p_register_request_(
                                         client_id, "10.0.0.1", 50051, {seg}))
                    .has_value());
    EXPECT_NE(mgr->get_client(client_id), nullptr);
}

// ============================================================
// Lifecycle Metrics (active_clients gauge / disconnected /
// recovered / crashed counters). The register/unregister RPC
// request/failure counters live in the WrappedMasterService layer
// (see MasterMetricsTest.RegisterUnregisterRpcMetrics).
// ============================================================

TEST_F(P2PClientManagerTest, RegisterUnregisterActiveGauge) {
    P2PMasterMetricManager::instance().reset_all_metrics();
    auto& m = P2PMasterMetricManager::instance();

    auto mgr = create_manager_();
    mgr->start();

    ASSERT_TRUE(
        mgr->register_client(make_p2p_register_request_({1, 0})).has_value());
    ASSERT_TRUE(
        mgr->register_client(make_p2p_register_request_({2, 0})).has_value());
    EXPECT_EQ(m.get_active_clients(), 2);

    // Proactively unregister a HEALTH client: active-- and NOT counted a crash.
    ASSERT_TRUE(mgr->unregister_client({1, 0}).has_value());
    EXPECT_EQ(m.get_active_clients(), 1);
    EXPECT_EQ(m.get_clients_crashed_total(), 0);
}

TEST_F(P2PClientManagerTest, HealthTransitionMetrics) {
    P2PMasterMetricManager::instance().reset_all_metrics();
    auto& m = P2PMasterMetricManager::instance();

    const int disconnect_sec = 1;
    const int crash_sec = 2;
    auto mgr = create_manager_(disconnect_sec, crash_sec);
    // Manual control over status transitions (mirror
    // ForEachClientHealthEffect).
    mgr->stop();

    ASSERT_TRUE(
        mgr->register_client(make_p2p_register_request_({1, 0})).has_value());
    EXPECT_EQ(m.get_active_clients(), 1);

    // > disconnect_sec, < crash_sec -> DISCONNECTION.
    std::this_thread::sleep_for(std::chrono::milliseconds(1100));
    mgr->client_monitor_func_();
    EXPECT_EQ(m.get_clients_disconnected_total(), 1);
    EXPECT_EQ(m.get_active_clients(), 0);  // disconnect decrements active gauge

    // Heartbeat recovers the client -> recovered++, active++.
    ASSERT_TRUE(mgr->heartbeat(P2PHeartbeatRequest{.client_id = UUID{1, 0},
                                                   .tasks = {}})
                    .has_value());
    EXPECT_EQ(m.get_clients_recovered_total(), 1);
    EXPECT_EQ(m.get_active_clients(), 1);

    // Cross disconnect threshold again, then crash threshold.
    std::this_thread::sleep_for(std::chrono::milliseconds(1100));
    mgr->client_monitor_func_();  // -> DISCONNECTION (disconnected_total = 2)
    std::this_thread::sleep_for(std::chrono::milliseconds(1100));
    mgr->client_monitor_func_();  // -> CRASHED + removed
    EXPECT_EQ(m.get_clients_crashed_total(), 1);
    EXPECT_EQ(mgr->get_all_clients().size(), 0);
}

// ============================================================
// Heartbeat
// ============================================================

TEST_F(P2PClientManagerTest, HeartbeatSuccess) {
    auto mgr = create_manager_();
    mgr->start();

    auto req = make_p2p_register_request_();
    ASSERT_TRUE(mgr->register_client(req).has_value());

    P2PHeartbeatRequest hb_req;
    hb_req.client_id = {100, 200};

    auto res = mgr->heartbeat(hb_req);
    ASSERT_TRUE(res.has_value());
    EXPECT_EQ(res.value().status, P2PClientStatus::HEALTH);
}

TEST_F(P2PClientManagerTest, HeartbeatSyncClientMetric) {
    auto mgr = create_manager_();
    mgr->start();

    ASSERT_TRUE(mgr->register_client(make_p2p_register_request_()).has_value());

    // First snapshot is added in full: cluster counter becomes 5.
    ClientMetricSnapshot first;
    first.total_request.get_requests = 5;
    HeartbeatTask task1(HeartbeatTaskType::SYNC_CLIENT_METRIC,
                        SyncClientMetricParam{.snapshot = first});
    P2PHeartbeatRequest hb_req1;
    hb_req1.client_id = {100, 200};
    hb_req1.tasks.push_back(task1);
    auto res1 = mgr->heartbeat(hb_req1);
    ASSERT_TRUE(res1.has_value());
    ASSERT_EQ(res1.value().task_results.size(), 1);
    EXPECT_EQ(res1.value().task_results[0].error, ErrorCode::OK);
    EXPECT_NE(P2PMasterMetricManager::instance().serialize_metrics().find(
                  "master_cluster_total_get_requests 5\n"),
              std::string::npos);

    // Second snapshot applies total 8.
    ClientMetricSnapshot second;
    second.total_request.get_requests = 8;
    HeartbeatTask task2(HeartbeatTaskType::SYNC_CLIENT_METRIC,
                        SyncClientMetricParam{.snapshot = second});
    P2PHeartbeatRequest hb_req2;
    hb_req2.client_id = {100, 200};
    hb_req2.tasks.push_back(task2);
    auto res2 = mgr->heartbeat(hb_req2);
    ASSERT_TRUE(res2.has_value());
    EXPECT_EQ(res2.value().task_results[0].error, ErrorCode::OK);
    EXPECT_NE(P2PMasterMetricManager::instance().serialize_metrics().find(
                  "master_cluster_total_get_requests 8\n"),
              std::string::npos);
}

TEST_F(P2PClientManagerTest, HeartbeatSyncClientMetricInvalidParam) {
    auto mgr = create_manager_();
    mgr->start();

    ASSERT_TRUE(mgr->register_client(make_p2p_register_request_()).has_value());

    // Wrong variant alternative for the SYNC_CLIENT_METRIC type.
    HeartbeatTask task(HeartbeatTaskType::SYNC_CLIENT_METRIC,
                       SyncSegmentMetaParam{});
    P2PHeartbeatRequest hb_req;
    hb_req.client_id = {100, 200};
    hb_req.tasks.push_back(task);
    auto res = mgr->heartbeat(hb_req);
    ASSERT_TRUE(res.has_value());
    ASSERT_EQ(res.value().task_results.size(), 1);
    EXPECT_EQ(res.value().task_results[0].error, ErrorCode::INVALID_PARAMS);
}

TEST_F(P2PClientManagerTest, HeartbeatUnregisteredClient) {
    auto mgr = create_manager_();
    mgr->start();

    P2PHeartbeatRequest hb_req;
    hb_req.client_id = {999, 999};

    auto res = mgr->heartbeat(hb_req);
    ASSERT_TRUE(res.has_value());
    EXPECT_EQ(res.value().status, P2PClientStatus::UNDEFINED);
}

TEST_F(P2PClientManagerTest, HeartbeatRecoverFromDisconnection) {
    const int disconnect_sec = 1;
    auto mgr = create_manager_(disconnect_sec);
    mgr->start();

    UUID client_id = {100, 200};
    auto req = make_p2p_register_request_(client_id);
    ASSERT_TRUE(mgr->register_client(req).has_value());

    auto client = mgr->get_client(client_id);
    ASSERT_NE(client, nullptr);
    EXPECT_EQ(client->get_health_state().status, P2PClientStatus::HEALTH);

    // Wait for internal timeout
    std::this_thread::sleep_for(std::chrono::seconds(disconnect_sec + 1));

    // Background client_monitor_thread_ will transition status
    EXPECT_EQ(client->get_health_state().status,
              P2PClientStatus::DISCONNECTION);

    P2PHeartbeatRequest hb_req;
    hb_req.client_id = client_id;
    auto res = mgr->heartbeat(hb_req);
    ASSERT_TRUE(res.has_value());
    EXPECT_EQ(res.value().status, P2PClientStatus::HEALTH);
    EXPECT_EQ(client->get_health_state().status, P2PClientStatus::HEALTH);
}

TEST_F(P2PClientManagerTest, HeartbeatKeepCrashedStatus) {
    const int disconnect_sec = 1;
    const int crash_sec = 2;
    auto mgr = create_manager_(disconnect_sec, crash_sec);
    mgr->start();

    UUID client_id = {100, 200};
    auto req = make_p2p_register_request_(client_id);
    ASSERT_TRUE(mgr->register_client(req).has_value());

    // Wait for crash (crash_sec + safety margin)
    std::this_thread::sleep_for(std::chrono::seconds(crash_sec + 2));

    P2PHeartbeatRequest hb_req;
    hb_req.client_id = client_id;
    auto res = mgr->heartbeat(hb_req);
    ASSERT_TRUE(res.has_value());
    // Once crashed, client_monitor_func_ removes it from client_metas_
    EXPECT_EQ(res.value().status, P2PClientStatus::UNDEFINED);
}

TEST_F(P2PClientManagerTest, ClientMonitorStatusTransition) {
    std::atomic<int> removal_count{0};
    const int disconnect_sec = 1;
    const int crash_sec = 4;
    auto mgr = create_manager_(disconnect_sec, crash_sec);
    mgr->set_segment_removal_callback(
        [&removal_count](const P2PRouteLocation&) {
            removal_count.fetch_add(1);
        });
    mgr->start();

    UUID client_id = {100, 200};
    auto seg = make_p2p_segment_({1, 1}, "seg1");
    auto req = make_p2p_register_request_(client_id, "10.0.0.1", 50051, {seg});
    ASSERT_TRUE(mgr->register_client(req).has_value());

    EXPECT_EQ(mgr->get_all_clients().size(), 1);

    // HEALTH -> DISCONNECTION
    std::this_thread::sleep_for(std::chrono::seconds(disconnect_sec + 2));
    auto client = mgr->get_client(client_id);
    ASSERT_NE(client, nullptr);
    EXPECT_EQ(client->get_health_state().status,
              P2PClientStatus::DISCONNECTION);
    EXPECT_EQ(removal_count.load(), 0);

    // DISCONNECTION -> CRASHED -> REMOVED
    std::this_thread::sleep_for(std::chrono::seconds(crash_sec));
    EXPECT_EQ(mgr->get_all_clients().size(), 0);
    EXPECT_EQ(removal_count.load(), 1);
}

// ============================================================
// GetClient / GetAllClients
// ============================================================

TEST_F(P2PClientManagerTest, GetClientReturnsNull) {
    auto mgr = create_manager_();
    mgr->start();

    auto client = mgr->get_client({999, 999});
    EXPECT_EQ(client, nullptr);
}

TEST_F(P2PClientManagerTest, GetAllClientsEmpty) {
    auto mgr = create_manager_();
    mgr->start();

    auto clients = mgr->get_all_clients();
    EXPECT_TRUE(clients.empty());
}

TEST_F(P2PClientManagerTest, GetAllClientsMultiple) {
    auto mgr = create_manager_();
    mgr->start();

    for (int i = 0; i < 3; i++) {
        auto req = make_p2p_register_request_({static_cast<uint64_t>(i), 0},
                                              "10.0.0." + std::to_string(i));
        ASSERT_TRUE(mgr->register_client(req).has_value());
    }

    auto clients = mgr->get_all_clients();
    EXPECT_EQ(clients.size(), 3);
}

// ============================================================
// QueryIp / QuerySegments / QuerySegment / GetClientSegments
// ============================================================

TEST_F(P2PClientManagerTest, QueryIpAfterRegister) {
    auto mgr = create_manager_();
    mgr->start();

    UUID client_id = {100, 200};
    auto seg = make_p2p_segment_({1, 1}, "seg1");
    auto req = make_p2p_register_request_(client_id, "10.0.0.42", 50051, {seg});
    ASSERT_TRUE(mgr->register_client(req).has_value());

    auto res = mgr->query_ip(client_id);
    ASSERT_TRUE(res.has_value());
    ASSERT_FALSE(res.value().empty());
    EXPECT_EQ(res.value()[0], "10.0.0.42");
}

TEST_F(P2PClientManagerTest, QuerySegmentsAfterRegister) {
    auto mgr = create_manager_();
    mgr->start();

    auto seg = make_p2p_segment_({1, 1}, "my_segment", 4096);
    auto req = make_p2p_register_request_({100, 200}, "10.0.0.1", 50051, {seg});
    ASSERT_TRUE(mgr->register_client(req).has_value());

    auto res = mgr->query_segments("my_segment");
    ASSERT_TRUE(res.has_value());
    auto [used, capacity] = res.value();
    EXPECT_EQ(capacity, 4096);
}

TEST_F(P2PClientManagerTest, QuerySegmentAndGetClientSegments) {
    auto mgr = create_manager_();
    mgr->start();

    // Client 1 with 2 segments
    UUID client_id1 = {100, 200};
    auto seg1_1 = make_p2p_segment_({1, 1}, "c1_seg1", 1024, 10);
    auto seg1_2 = make_p2p_segment_({1, 2}, "c1_seg2", 2048, 20);
    auto req1 = make_p2p_register_request_(client_id1, "10.0.0.1", 50051,
                                           {seg1_1, seg1_2});
    ASSERT_TRUE(mgr->register_client(req1).has_value());

    // Client 2 with 1 segment
    UUID client_id2 = {300, 400};
    auto seg2_1 = make_p2p_segment_({2, 1}, "c2_seg1", 4096, 30);
    auto req2 =
        make_p2p_register_request_(client_id2, "10.0.0.2", 50052, {seg2_1});
    ASSERT_TRUE(mgr->register_client(req2).has_value());

    // Verify GetClientSegments for Client 1
    auto names_res1 = mgr->get_client_segments(client_id1);
    ASSERT_TRUE(names_res1.has_value());
    EXPECT_EQ(names_res1.value().size(), 2);
    std::set<std::string> expected_names1 = {"c1_seg1", "c1_seg2"};
    std::set<std::string> actual_names1(names_res1.value().begin(),
                                        names_res1.value().end());
    EXPECT_EQ(actual_names1, expected_names1);

    // Detailed verification of QuerySegment for Client 1, Segment 2
    auto seg_res = mgr->query_segment(client_id1, {1, 2});
    ASSERT_TRUE(seg_res.has_value());
    auto found_seg = seg_res.value();
    EXPECT_EQ(found_seg.id, (UUID{1, 2}));
    EXPECT_EQ(found_seg.name, "c1_seg2");
    EXPECT_EQ(found_seg.size, 2048);
    EXPECT_EQ(found_seg.priority, 20);

    // Verify QuerySegment for non-existent segment or cross-client query
    EXPECT_FALSE(mgr->query_segment(client_id1, {2, 1}).has_value());
}

TEST_F(P2PClientManagerTest, QueryInterfacesNonHealth) {
    const int disconnect_sec = 1;
    const int crash_sec = 4;
    auto mgr = create_manager_(disconnect_sec, crash_sec);
    mgr->start();

    auto seg = make_p2p_segment_({1, 1}, "seg1");
    auto req = make_p2p_register_request_({100, 200}, "10.0.0.1", 50051, {seg});
    ASSERT_TRUE(mgr->register_client(req).has_value());

    // Wait for DISCONNECTION
    std::this_thread::sleep_for(std::chrono::seconds(disconnect_sec + 1));

    EXPECT_FALSE(mgr->query_segments("seg1").has_value());
    EXPECT_FALSE(mgr->query_ip({100, 200}).has_value());

    // Recover via Heartbeat
    P2PHeartbeatRequest hb_req;
    hb_req.client_id = {100, 200};
    ASSERT_TRUE(mgr->heartbeat(hb_req).has_value());

    // Query should succeed after recovery
    EXPECT_TRUE(mgr->query_segments("seg1").has_value());
    EXPECT_TRUE(mgr->query_ip({100, 200}).has_value());
}

// ============================================================
// ForEachClient
// ============================================================

TEST_F(P2PClientManagerTest, ForEachClientOrdered) {
    auto mgr = create_manager_();
    mgr->start();

    std::vector<UUID> expected_ids;
    for (int i = 0; i < 3; i++) {
        UUID id = {static_cast<uint64_t>(i), 0};
        expected_ids.push_back(id);
        auto req =
            make_p2p_register_request_(id, "10.0.0." + std::to_string(i));
        ASSERT_TRUE(mgr->register_client(req).has_value());
    }

    std::vector<UUID> ids1, ids2;
    auto visitor1 = [&ids1](const std::shared_ptr<P2PClientMeta>& client)
        -> tl::expected<bool, ErrorCode> {
        ids1.push_back(client->get_client_id());
        return false;
    };
    auto visitor2 = [&ids2](const std::shared_ptr<P2PClientMeta>& client)
        -> tl::expected<bool, ErrorCode> {
        ids2.push_back(client->get_client_id());
        return false;
    };

    ASSERT_TRUE(
        mgr->for_each_client(P2PClientSelectionStrategy::ORDERED, visitor1)
            .has_value());
    ASSERT_TRUE(
        mgr->for_each_client(P2PClientSelectionStrategy::ORDERED, visitor2)
            .has_value());
    EXPECT_EQ(ids1, ids2);
    EXPECT_EQ(ids1.size(), 3);
}

TEST_F(P2PClientManagerTest, ForEachClientCapacityPriority) {
    auto mgr = create_manager_();
    mgr->start();

    for (int i = 0; i < 3; i++) {
        auto seg =
            make_p2p_segment_({static_cast<uint64_t>(i), 0},
                              "seg_" + std::to_string(i), 1024 * (i + 1));
        auto req = make_p2p_register_request_({static_cast<uint64_t>(i), 0},
                                              "10.0.0." + std::to_string(i),
                                              50051, {seg});
        ASSERT_TRUE(mgr->register_client(req).has_value());
    }

    std::vector<UUID> ids;
    auto visitor = [&ids](const std::shared_ptr<P2PClientMeta>& client)
        -> tl::expected<bool, ErrorCode> {
        ids.push_back(client->get_client_id());
        return false;
    };

    ASSERT_TRUE(mgr->for_each_client(
                       P2PClientSelectionStrategy::CAPACITY_PRIORITY, visitor)
                    .has_value());
    ASSERT_EQ(ids.size(), 3);
    EXPECT_EQ(ids[0], (UUID{2, 0}));
    EXPECT_EQ(ids[1], (UUID{1, 0}));
    EXPECT_EQ(ids[2], (UUID{0, 0}));

    // Test sorting change after usage update (simulated via SYNC_SEGMENT_META)
    ids.clear();
    P2PHeartbeatRequest hb_req;
    hb_req.client_id = {2, 0};
    hb_req.tasks.push_back(
        {HeartbeatTaskType::SYNC_SEGMENT_META,
         SyncSegmentMetaParam{.tier_usages = {{UUID{2, 0}, 2500}}}});
    ASSERT_TRUE(mgr->heartbeat(hb_req).has_value());
    // New capacity for {2,0} is 3072 - 2500 = 572.
    // Order should be: {1,0} (2048), {0,0} (1024), {2,0} (572)
    ASSERT_TRUE(mgr->for_each_client(
                       P2PClientSelectionStrategy::CAPACITY_PRIORITY, visitor)
                    .has_value());
    ASSERT_EQ(ids.size(), 3);
    EXPECT_EQ(ids[0], (UUID{1, 0}));
    EXPECT_EQ(ids[1], (UUID{0, 0}));
    EXPECT_EQ(ids[2], (UUID{2, 0}));
}

TEST_F(P2PClientManagerTest, ForEachClientHealthEffect) {
    const int disconnect_sec = 1;
    const int crash_sec = 2;
    auto mgr = create_manager_(disconnect_sec, crash_sec);
    // STOP the background monitor thread to manually control status transitions
    mgr->stop();

    // Register 4 clients
    for (int i = 1; i <= 4; ++i) {
        mgr->register_client(
            make_p2p_register_request_({static_cast<uint64_t>(i), 0}));
    }

    // Phase 1: All HEALTH initially
    // Phase 2: Wait 1.1s. (1s < 1.1s < 2s)
    std::this_thread::sleep_for(std::chrono::milliseconds(1100));

    // Heartbeat Client 1, 3, 4. (Reset their timers)
    mgr->heartbeat(P2PHeartbeatRequest{.client_id = UUID{1, 0}, .tasks = {}});
    mgr->heartbeat(P2PHeartbeatRequest{.client_id = UUID{3, 0}, .tasks = {}});
    mgr->heartbeat(P2PHeartbeatRequest{.client_id = UUID{4, 0}, .tasks = {}});

    // Manually trigger monitor.
    // Client 1, 3, 4: HEALTH
    // Client 2: transition to DISCONNECTION
    mgr->client_monitor_func_();

    // Phase 3: Wait another 1.1s
    std::this_thread::sleep_for(std::chrono::milliseconds(1100));

    // Refresh 1 & 4 again
    mgr->heartbeat(P2PHeartbeatRequest{.client_id = UUID{1, 0}, .tasks = {}});
    mgr->heartbeat(P2PHeartbeatRequest{.client_id = UUID{4, 0}, .tasks = {}});

    // Manually trigger monitor again.
    // Client 1, 4: HEALTH (HB recently)
    // Client 2: transition to CRASHED (and removed)
    // Client 3: transition to DISCONNECTION (no HB in last 1.1s)
    mgr->client_monitor_func_();

    int count = 0;
    std::set<UUID> found_ids;
    mgr->for_each_client(
        P2PClientSelectionStrategy::ORDERED,
        [&count, &found_ids](const std::shared_ptr<P2PClientMeta>& client)
            -> tl::expected<bool, ErrorCode> {
            count++;
            found_ids.insert(client->get_client_id());
            return false;
        });

    // 3 clients should be visible (HEALTHY 1, 4 and DISCONNECTION 3)
    // Client 2 should be removed because it transitioned to CRASHED.
    EXPECT_EQ(count, 3);
    EXPECT_TRUE(found_ids.count({1, 0}));
    EXPECT_FALSE(found_ids.count({2, 0}));
    EXPECT_TRUE(found_ids.count({3, 0}));
    EXPECT_TRUE(found_ids.count({4, 0}));
}

// ============================================================
// Concurrency Tests
// ============================================================

TEST_F(P2PClientManagerTest, ConcurrentRegister) {
    auto mgr = create_manager_();
    mgr->start();

    constexpr int NUM_THREADS = 16;
    std::vector<std::thread> threads;
    std::atomic<int> success_count{0};

    for (int i = 0; i < NUM_THREADS; i++) {
        threads.emplace_back([this, &mgr, &success_count, i]() {
            UUID client_id = {static_cast<uint64_t>(i + 1), 0};
            auto seg = make_p2p_segment_({static_cast<uint64_t>(i + 100), 0},
                                         "seg_" + std::to_string(i));
            auto req = make_p2p_register_request_(
                client_id, "10.0.0." + std::to_string(i + 1),
                static_cast<uint16_t>(50051 + i), {seg});
            auto res = mgr->register_client(req);
            if (res.has_value()) {
                success_count.fetch_add(1);
            }
        });
    }

    for (auto& t : threads) {
        t.join();
    }

    EXPECT_EQ(success_count.load(), NUM_THREADS);

    // Verify all clients registered via ForEachClient
    std::set<UUID> registered_ids;
    auto res = mgr->for_each_client(
        P2PClientSelectionStrategy::ORDERED,
        [&registered_ids](const std::shared_ptr<P2PClientMeta>& client)
            -> tl::expected<bool, ErrorCode> {
            registered_ids.insert(client->get_client_id());
            return false;
        });
    EXPECT_TRUE(res.has_value());
    EXPECT_EQ(registered_ids.size(), NUM_THREADS);
    for (int i = 1; i <= NUM_THREADS; i++) {
        EXPECT_TRUE(registered_ids.count({static_cast<uint64_t>(i), 0}));
    }
}

TEST_F(P2PClientManagerTest, ConcurrentHeartbeat) {
    auto mgr = create_manager_();
    mgr->start();

    constexpr int NUM_CLIENTS = 8;
    for (int i = 0; i < NUM_CLIENTS; i++) {
        UUID client_id = {static_cast<uint64_t>(i + 1), 0};
        auto seg = make_p2p_segment_({static_cast<uint64_t>(i + 100), 0},
                                     "seg_" + std::to_string(i));
        auto req = make_p2p_register_request_(
            client_id, "10.0.0." + std::to_string(i + 1),
            static_cast<uint16_t>(50051 + i), {seg});
        ASSERT_TRUE(mgr->register_client(req).has_value());
    }

    std::vector<std::thread> threads;
    std::atomic<int> success_count{0};

    for (int i = 0; i < NUM_CLIENTS; i++) {
        threads.emplace_back([&mgr, &success_count, i]() {
            UUID client_id = {static_cast<uint64_t>(i + 1), 0};
            P2PHeartbeatRequest req;
            req.client_id = client_id;
            auto res = mgr->heartbeat(req);
            if (res.has_value()) {
                success_count.fetch_add(1);
            }
        });
    }

    for (auto& t : threads) {
        t.join();
    }

    EXPECT_EQ(success_count.load(), NUM_CLIENTS);
}

TEST_F(P2PClientManagerTest, ConcurrentRegisterSameClient) {
    P2PMasterMetricManager::instance().reset_all_metrics();
    auto mgr = create_manager_();
    mgr->start();

    constexpr int NUM_THREADS = 8;
    UUID client_id = {42, 0};
    auto seg = make_p2p_segment_({1, 0}, "seg");

    std::vector<std::thread> threads;
    std::atomic<int> success_count{0};

    for (int i = 0; i < NUM_THREADS; i++) {
        threads.emplace_back([this, &mgr, &client_id, &seg, &success_count]() {
            auto req =
                make_p2p_register_request_(client_id, "10.0.0.1", 50051, {seg});
            auto res = mgr->register_client(req);
            if (res.has_value()) {
                success_count.fetch_add(1);
            }
        });
    }

    for (auto& t : threads) {
        t.join();
    }

    EXPECT_EQ(success_count.load(), 1);
    EXPECT_EQ(P2PMasterMetricManager::instance().get_active_clients(), 1);
    EXPECT_EQ(P2PMasterMetricManager::instance().get_total_mem_capacity(),
              seg.size);

    int count = 0;
    auto res = mgr->for_each_client(
        P2PClientSelectionStrategy::ORDERED,
        [&count](const std::shared_ptr<P2PClientMeta>& client)
            -> tl::expected<bool, ErrorCode> {
            count++;
            return false;
        });
    EXPECT_TRUE(res.has_value());
    EXPECT_EQ(count, 1);
}

TEST_F(P2PClientManagerTest, MonitorDoesNotEraseReRegisteredClient) {
    auto mgr = create_manager_(/*disconnect_sec=*/1, /*crash_sec=*/2);
    mgr->stop();

    std::mutex mutex;
    std::condition_variable callback_started;
    std::condition_variable release_callback;
    bool entered = false;
    bool release = false;
    mgr->set_segment_removal_callback([&](const P2PRouteLocation&) {
        std::unique_lock lock(mutex);
        entered = true;
        callback_started.notify_one();
        release_callback.wait(lock, [&] { return release; });
    });

    const UUID client_id{42, 42};
    auto old_segment = make_p2p_segment_({1, 1}, "old");
    ASSERT_TRUE(
        mgr->register_client(make_p2p_register_request_(client_id, "10.0.0.1",
                                                        50051, {old_segment}))
            .has_value());
    auto old_client = mgr->get_client(client_id);
    ASSERT_NE(old_client, nullptr);
    old_client->health_state_.last_heartbeat =
        std::chrono::steady_clock::now() - std::chrono::seconds(3);

    std::jthread monitor([&](std::stop_token stop) {
        // jthread destruction must also release a blocked callback after
        // ASSERT.
        std::stop_callback unblock(stop, [&] {
            {
                std::lock_guard lock(mutex);
                release = true;
            }
            release_callback.notify_one();
        });
        mgr->client_monitor_func_();
    });
    {
        std::unique_lock lock(mutex);
        ASSERT_TRUE(callback_started.wait_for(lock, std::chrono::seconds(2),
                                              [&] { return entered; }));
    }

    ASSERT_TRUE(mgr->unregister_client(client_id).has_value());
    auto new_segment = make_p2p_segment_({2, 2}, "new");
    ASSERT_TRUE(
        mgr->register_client(make_p2p_register_request_(client_id, "10.0.0.2",
                                                        50052, {new_segment}))
            .has_value());
    auto new_client = mgr->get_client(client_id);
    ASSERT_NE(new_client, nullptr);
    ASSERT_NE(new_client, old_client);

    {
        std::lock_guard lock(mutex);
        release = true;
    }
    release_callback.notify_one();
    monitor.join();

    EXPECT_EQ(mgr->get_client(client_id), new_client);
    auto segment = new_client->query_segment(new_segment.id);
    ASSERT_TRUE(segment.has_value());
    EXPECT_EQ(segment->name, "new");
}

TEST_F(P2PClientManagerTest, StopInterruptsMonitorWait) {
    auto mgr = create_manager_();
    mgr->start();
    const auto start = std::chrono::steady_clock::now();
    mgr->stop();
    const auto elapsed = std::chrono::steady_clock::now() - start;
    EXPECT_LT(elapsed, std::chrono::milliseconds(200));
}

TEST_F(P2PClientManagerTest, HeartbeatSyncSegmentMeta) {
    auto mgr = create_manager_();
    mgr->start();

    UUID client_id = {100, 200};
    auto seg = make_p2p_segment_({1, 1}, "seg1", 3 * 1024 * 1024);
    auto req = make_p2p_register_request_(client_id, "10.0.0.1", 50051, {seg});
    ASSERT_TRUE(mgr->register_client(req).has_value());

    P2PHeartbeatRequest hb_req;
    hb_req.client_id = client_id;
    SyncSegmentMetaParam sync_param;
    sync_param.tier_usages.push_back({UUID{1, 1}, 1 * 1024 * 1024});
    hb_req.tasks.push_back({HeartbeatTaskType::SYNC_SEGMENT_META, sync_param});

    auto res = mgr->heartbeat(hb_req);
    ASSERT_TRUE(res.has_value());
    EXPECT_EQ(res.value().task_results.size(), 1);
    EXPECT_EQ(res.value().task_results[0].error, ErrorCode::OK);

    // Verify usage update in P2PClientMeta
    auto p2p_meta = mgr->get_client(client_id);
    ASSERT_NE(p2p_meta, nullptr);
    auto seg_res = p2p_meta->query_segment({1, 1});
    ASSERT_TRUE(seg_res.has_value());
    EXPECT_EQ(seg_res.value().usage, 1 * 1024 * 1024);
}

TEST_F(P2PClientManagerTest, HeartbeatSyncSegmentMetaErrorPaths) {
    auto mgr = create_manager_();
    mgr->start();

    UUID client_id = {100, 200};
    auto seg = make_p2p_segment_({1, 1}, "seg1", 1024);
    ASSERT_TRUE(mgr->register_client(make_p2p_register_request_(
                                         client_id, "10.0.0.1", 50051, {seg}))
                    .has_value());

    // 1. Unregistered Client (Heartbeat interface level)
    {
        P2PHeartbeatRequest req;
        req.client_id = {999, 999};
        req.tasks.push_back(
            {HeartbeatTaskType::SYNC_SEGMENT_META, SyncSegmentMetaParam{}});
        auto res = mgr->heartbeat(req);
        // Heartbeat should return success but status UNDEFINED
        ASSERT_TRUE(res.has_value());
        EXPECT_EQ(res.value().status, P2PClientStatus::UNDEFINED);
    }

    // 2. Mix valid and invalid Segment IDs
    {
        P2PHeartbeatRequest req;
        req.client_id = client_id;
        SyncSegmentMetaParam param;
        param.tier_usages.push_back({UUID{1, 1}, 100});    // Valid
        param.tier_usages.push_back({UUID{88, 88}, 500});  // Invalid
        req.tasks.push_back({HeartbeatTaskType::SYNC_SEGMENT_META, param});

        auto res = mgr->heartbeat(req);
        ASSERT_TRUE(res.has_value());

        auto& task_res = res.value().task_results[0];
        // failed sub-task should not affect the overall error code
        EXPECT_EQ(task_res.error, ErrorCode::OK);

        ASSERT_TRUE(
            std::holds_alternative<SyncSegmentMetaResult>(task_res.detail));
        auto sync_detail = std::get<SyncSegmentMetaResult>(task_res.detail);
        ASSERT_EQ(sync_detail.sub_results.size(), 2);

        EXPECT_EQ(sync_detail.sub_results[0].segment_id, (UUID{1, 1}));
        EXPECT_EQ(sync_detail.sub_results[0].error, ErrorCode::OK);

        EXPECT_EQ(sync_detail.sub_results[1].segment_id, (UUID{88, 88}));
        EXPECT_EQ(sync_detail.sub_results[1].error,
                  ErrorCode::SEGMENT_NOT_FOUND);

        auto p2p_meta = mgr->get_client(client_id);
        EXPECT_EQ(p2p_meta->query_segment({1, 1}).value().usage, 100);
    }

    // 3. Not supported task type (Force casting)
    {
        HeartbeatTask task;
        task.type = static_cast<HeartbeatTaskType>(999);
        auto res = mgr->process_task_(mgr->get_client(client_id), task);
        EXPECT_EQ(res.error, ErrorCode::NOT_IMPLEMENTED);
    }
}

}  // namespace mooncake
