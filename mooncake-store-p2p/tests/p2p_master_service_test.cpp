#include <glog/logging.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <barrier>
#include <chrono>
#include <functional>
#include <future>
#include <memory>
#include <string>
#include <thread>
#include <unordered_set>
#include <vector>

#define private public
#define protected public
#include "master/p2p_master_service.h"
#undef protected
#undef private

#include "master/p2p_client_meta.h"
#include "master/p2p_master_metric_manager.h"
#include "common/p2p_rpc_types.h"
#include "common/types.h"

namespace mooncake::test {

class P2PMasterServiceTest : public ::testing::Test {
   protected:
    void SetUp() override {
        google::InitGoogleLogging("P2PMasterServiceTest");
        FLAGS_logtostderr = true;
    }

    void TearDown() override { google::ShutdownGoogleLogging(); }

    static constexpr size_t DEFAULT_SEGMENT_SIZE = 1024 * 1024 * 16;  // 16MB

    /// Create a P2P segment with tags and priority
    P2PSegment make_p2p_segment_(std::string name = "p2p_segment",
                                 size_t size = DEFAULT_SEGMENT_SIZE,
                                 std::vector<std::string> tags = {},
                                 int priority = 0,
                                 MemoryType memory_type = MemoryType::DRAM) {
        P2PSegment segment;
        segment.id = GenerateUuid();
        segment.name = std::move(name);
        segment.size = size;
        segment.priority = priority;
        segment.tags = std::move(tags);
        segment.memory_type = memory_type;
        return segment;
    }

    /// Create the service with given max_replicas config
    std::unique_ptr<P2PMasterService> create_service_(
        uint64_t max_client_per_key = 0) {
        P2PMasterConfig config;
        config.routes.max_clients_per_key = max_client_per_key;
        return std::make_unique<P2PMasterService>(config);
    }

    /// Register a client with given segments, returns client_id
    UUID register_p2p_client_(P2PMasterService& service, const UUID& client_id,
                              const std::vector<P2PSegment>& segments,
                              const std::string& ip = "127.0.0.1",
                              uint16_t port = 50051, bool ready = true) {
        P2PRegisterClientRequest req;
        req.client_id = client_id;
        req.ip_address = ip;
        req.rpc_port = port;
        req.segments = segments;
        auto res = service.register_client(req);
        EXPECT_TRUE(res.has_value())
            << "Failed to register client: " << res.error();
        if (ready)
            EXPECT_TRUE(
                service
                    .heartbeat({.client_id = client_id,
                                .service_state = P2PClientServiceState::ONLINE})
                    .has_value());
        return req.client_id;
    }

    /// Helper to add a replica via PublishRoute
    void add_replica_helper_(P2PMasterService& service, const std::string& key,
                             size_t size, const UUID& client_id,
                             const UUID& segment_id) {
        P2PPublishRouteRequest req;
        req.key = key;
        req.object_size = size;
        req.client_id = client_id;
        req.segment_id = segment_id;
        auto res = service.publish_route(req);
        EXPECT_TRUE(res.has_value())
            << "Failed to add replica: " << res.error();
    }
};

// ============================================================
// RegisterClient Tests
// ============================================================

TEST_F(P2PMasterServiceTest, ClientQueriesDoNotFilterOrDuplicateOwners) {
    auto service = create_service_();
    service->get_client_manager().stop();
    const UUID first_id{1, 1}, second_id{2, 2}, third_id{3, 3};
    const auto first =
        make_p2p_segment_("first", DEFAULT_SEGMENT_SIZE, {"skip"}, -1);
    const auto second =
        make_p2p_segment_("second", DEFAULT_SEGMENT_SIZE, {}, 10);
    const auto third = make_p2p_segment_("third");
    register_p2p_client_(*service, first_id, {first, second}, "10.0.0.1",
                         50001);
    register_p2p_client_(*service, second_id, {third}, "10.0.0.2", 50002);
    register_p2p_client_(*service, third_id, {}, "10.0.0.3", 50003, false);
    add_replica_helper_(*service, "owners", 64, first_id, first.id);
    add_replica_helper_(*service, "owners", 64, first_id, second.id);
    add_replica_helper_(*service, "owners", 64, second_id, third.id);

    auto first_client = service->get_client_manager().get_client(first_id);
    auto second_client = service->get_client_manager().get_client(second_id);
    first_client->set_service_state(P2PClientServiceState::DEGRADED);
    second_client->health_state_.last_heartbeat =
        std::chrono::steady_clock::now() -
        std::chrono::seconds(second_client->disconnect_timeout_sec_ + 1);
    ASSERT_EQ(second_client->check_health().second,
              P2PClientStatus::DISCONNECTION);
    EXPECT_FALSE(service->get_read_route("owners").has_value());

    auto owners = service->get_key_clients("owners");
    ASSERT_TRUE(owners.has_value());
    ASSERT_EQ(owners->size(), 2u);
    std::sort(owners->begin(), owners->end(), [](const auto& a, const auto& b) {
        return a.client_id < b.client_id;
    });
    EXPECT_EQ((*owners)[0].client_id, first_id);
    EXPECT_EQ((*owners)[0].ip_address, "10.0.0.1");
    EXPECT_EQ((*owners)[0].rpc_port, 50001);
    EXPECT_EQ((*owners)[1].client_id, second_id);
    EXPECT_EQ((*owners)[1].ip_address, "10.0.0.2");
    EXPECT_EQ((*owners)[1].rpc_port, 50002);
    auto all = service->list_clients();
    ASSERT_TRUE(all.has_value());
    EXPECT_EQ(all->size(), 3u);
    EXPECT_TRUE(std::any_of(all->begin(), all->end(), [&](const auto& info) {
        return info.client_id == third_id && info.ip_address == "10.0.0.3" &&
               info.rpc_port == 50003;
    }));
    // Queries must not mutate route metadata.
    EXPECT_EQ(service->get_route_snapshot_("owners")->locations.size(), 3u);
}

TEST_F(P2PMasterServiceTest, ClientQueriesReportMissingMetadata) {
    auto service = create_service_();
    service->get_client_manager().stop();
    auto all = service->list_clients();
    ASSERT_TRUE(all.has_value());
    EXPECT_TRUE(all->empty());
    auto absent = service->get_key_clients("absent");
    ASSERT_FALSE(absent.has_value());
    EXPECT_EQ(absent.error(), ErrorCode::OBJECT_NOT_FOUND);
    auto empty = service->get_key_clients("");
    ASSERT_FALSE(empty.has_value());
    EXPECT_EQ(empty.error(), ErrorCode::INVALID_PARAMS);

    const auto id = GenerateUuid();
    const auto segment = make_p2p_segment_();
    register_p2p_client_(*service, id, {segment});
    add_replica_helper_(*service, "orphan", 64, id, segment.id);
    // Inject an orphan route without running normal unregister cleanup.
    auto& manager = service->get_client_manager();
    {
        SharedMutexLocker lock(&manager.clients_mutex_);
        manager.client_metas_.erase(id);
    }
    auto orphan = service->get_key_clients("orphan");
    ASSERT_FALSE(orphan.has_value());
    EXPECT_EQ(orphan.error(), ErrorCode::CLIENT_NOT_FOUND);
    EXPECT_TRUE(service->get_route_snapshot_("orphan").has_value());
}

TEST_F(P2PMasterServiceTest, RegisterClientBasic) {
    auto service = create_service_();
    auto seg = make_p2p_segment_("seg1", DEFAULT_SEGMENT_SIZE, {"memory"}, 5);
    auto client_id = GenerateUuid();
    register_p2p_client_(*service, client_id, {seg}, "127.0.0.1", 50051);

    // Verify client exists by querying segments
    auto seg_res = service->query_segments(seg.name);
    EXPECT_TRUE(seg_res.has_value());
}

TEST_F(P2PMasterServiceTest, RegisterClientDuplicate) {
    auto service = create_service_();
    auto seg = make_p2p_segment_();
    auto client_id = GenerateUuid();
    register_p2p_client_(*service, client_id, {seg}, "127.0.0.1", 50051);

    add_replica_helper_(*service, "existing_key", 1024, client_id, seg.id);
    auto original_client = service->get_client_manager().get_client(client_id);

    // HA re-registration fills missing tiers while preserving existing
    // metadata.
    P2PRegisterClientRequest req;
    req.client_id = client_id;
    auto second_segment = make_p2p_segment_("seg2");
    req.segments = {seg, second_segment};
    req.ip_address = "127.0.0.1";
    req.rpc_port = 50051;
    for (int attempt = 0; attempt < 2; ++attempt) {
        auto res = service->register_client(req);
        ASSERT_TRUE(res.has_value()) << res.error();
        EXPECT_EQ(service->get_client_manager().get_client(client_id),
                  original_client);
        auto segments = original_client->get_segments();
        ASSERT_TRUE(segments.has_value());
        EXPECT_EQ(segments->size(), 2u);
        EXPECT_TRUE(original_client->is_ready());
        EXPECT_EQ(original_client->get_available_capacity(),
                  seg.size + second_segment.size);
        EXPECT_TRUE(service->query_segments(seg.name).has_value());
        EXPECT_TRUE(service->query_segments(second_segment.name).has_value());
        EXPECT_TRUE(service->get_read_route("existing_key").has_value());
    }
}

// ============================================================
// GetWriteRoute Tests
// ============================================================

TEST_F(P2PMasterServiceTest, GetWriteRouteBasic) {
    auto service = create_service_();
    auto seg = make_p2p_segment_("seg1", DEFAULT_SEGMENT_SIZE, {}, 1);
    auto client_id = GenerateUuid();
    register_p2p_client_(*service, client_id, {seg}, "127.0.0.1", 50051);

    P2PGetWriteRouteRequest req;
    req.key = "test_key";
    req.client_id = GenerateUuid();  // different client requesting
    req.object_size = 1024;
    req.config.max_candidates = 1;
    req.config.strategy = P2PClientSelectionStrategy::CAPACITY_PRIORITY;

    auto res = service->get_write_route(req);
    ASSERT_TRUE(res.has_value()) << "GetWriteRoute failed: " << res.error();
    EXPECT_EQ(1, res.value().size());
    EXPECT_EQ(client_id, res.value()[0].client_id);
}

TEST_F(P2PMasterServiceTest, GetWriteRouteNoCapacity) {
    auto service = create_service_();
    auto seg = make_p2p_segment_("seg1", 1024);  // only 1024 bytes
    auto client_id = GenerateUuid();
    register_p2p_client_(*service, client_id, {seg}, "127.0.0.1", 50051);

    P2PGetWriteRouteRequest req;
    req.key = "test_key";
    req.client_id = GenerateUuid();
    req.object_size = 2048;  // larger than segment capacity
    req.config.max_candidates = 1;

    auto res = service->get_write_route(req);
    EXPECT_FALSE(res.has_value());
    EXPECT_EQ(ErrorCode::NO_AVAILABLE_CANDIDATE, res.error());
}

TEST_F(P2PMasterServiceTest, GetWriteRouteTagFilter) {
    auto service = create_service_();
    auto seg_memory = make_p2p_segment_("seg_memory", DEFAULT_SEGMENT_SIZE,
                                        {"memory", "fast"}, 1);
    auto seg_disk =
        make_p2p_segment_("seg_disk", DEFAULT_SEGMENT_SIZE, {"disk"}, 1);

    auto client1 = GenerateUuid();
    auto client2 = GenerateUuid();
    register_p2p_client_(*service, client1, {seg_memory}, "10.0.0.1", 50051);
    register_p2p_client_(*service, client2, {seg_disk}, "10.0.0.2", 50052);

    // Request with tag filter "disk" — only seg_memory remains
    P2PGetWriteRouteRequest req;
    req.key = "test_key";
    req.client_id = GenerateUuid();
    req.object_size = 1024;
    req.config.max_candidates = 10;
    req.config.tag_filters = {"disk"};

    auto res = service->get_write_route(req);
    ASSERT_TRUE(res.has_value());
    EXPECT_EQ(1, res.value().size());
    EXPECT_EQ(client1, res.value()[0].client_id);
}

TEST_F(P2PMasterServiceTest, GetWriteRoutePriorityFilter) {
    auto service = create_service_();
    auto seg_low = make_p2p_segment_("seg_low", DEFAULT_SEGMENT_SIZE, {}, 1);
    auto seg_high = make_p2p_segment_("seg_high", DEFAULT_SEGMENT_SIZE, {}, 10);

    auto client1 = GenerateUuid();
    auto client2 = GenerateUuid();
    register_p2p_client_(*service, client1, {seg_low}, "10.0.0.1", 50051);
    register_p2p_client_(*service, client2, {seg_high}, "10.0.0.2", 50052);

    // Request with priority_limit = 5 — only seg_high qualifies
    P2PGetWriteRouteRequest req;
    req.key = "test_key";
    req.client_id = GenerateUuid();
    req.object_size = 1024;
    req.config.max_candidates = 10;
    req.config.priority_limit = 5;

    auto res = service->get_write_route(req);
    ASSERT_TRUE(res.has_value());
    EXPECT_EQ(1, res.value().size());
    EXPECT_EQ(client2, res.value()[0].client_id);
}

TEST_F(P2PMasterServiceTest, GetWriteRouteForceRemoteExcludesLocal) {
    auto service = create_service_();
    auto seg = make_p2p_segment_("seg1", DEFAULT_SEGMENT_SIZE, {}, 1);
    auto client_id = GenerateUuid();
    register_p2p_client_(*service, client_id, {seg}, "127.0.0.1", 50051);

    // Same client requesting, remote_weight = 1 (force remote) — should skip
    // self
    P2PGetWriteRouteRequest req;
    req.key = "test_key";
    req.client_id = client_id;
    req.object_size = 1024;
    req.config.max_candidates = 1;
    req.config.remote_weight = 1.0;

    auto res = service->get_write_route(req);
    EXPECT_FALSE(res.has_value());  // only candidate is self, which is skipped

    // remote_weight < 1 — should include self
    req.config.remote_weight = 0.5;
    auto res2 = service->get_write_route(req);
    ASSERT_TRUE(res2.has_value());
    EXPECT_EQ(1, res2.value().size());
    EXPECT_EQ(client_id, res2.value()[0].client_id);
}

TEST_F(P2PMasterServiceTest, GetWriteRouteEarlyReturn) {
    auto service = create_service_();

    // Register 3 clients with segments
    for (int i = 0; i < 3; ++i) {
        auto seg = make_p2p_segment_("seg_" + std::to_string(i),
                                     DEFAULT_SEGMENT_SIZE, {}, 1);
        auto client_id = GenerateUuid();
        register_p2p_client_(*service, client_id, {seg},
                             "10.0.0." + std::to_string(i + 1), 50051 + i);
    }

    P2PGetWriteRouteRequest req;
    req.key = "test_key";
    req.client_id = GenerateUuid();
    req.object_size = 1024;
    req.config.max_candidates = 2;
    req.config.early_return = true;

    auto res = service->get_write_route(req);
    ASSERT_TRUE(res.has_value());
    // With early_return, should stop at max_candidates
    EXPECT_EQ(2, res.value().size());
}

TEST_F(P2PMasterServiceTest, GetWriteRouteMultipleSegments) {
    auto service = create_service_();
    auto seg1 = make_p2p_segment_("seg1", DEFAULT_SEGMENT_SIZE, {"memory"}, 5);
    auto seg2 = make_p2p_segment_("seg2", DEFAULT_SEGMENT_SIZE, {"disk"}, 3);
    auto seg3 = make_p2p_segment_("seg3", DEFAULT_SEGMENT_SIZE, {"memory"}, 5);
    auto seg4 = make_p2p_segment_("seg4", DEFAULT_SEGMENT_SIZE, {"disk"}, 3);
    auto client_id = GenerateUuid();
    auto client_id2 = GenerateUuid();
    auto client_id3 = GenerateUuid();
    register_p2p_client_(*service, client_id, {seg1}, "127.0.0.1", 50051);
    register_p2p_client_(*service, client_id2, {seg2}, "127.0.0.2", 50051);
    register_p2p_client_(*service, client_id3, {seg3, seg4}, "127.0.0.3",
                         50051);

    P2PGetWriteRouteRequest req;
    req.key = "test_key";
    req.client_id = client_id;
    req.object_size = 1024;
    req.config.max_candidates = P2PWriteRouteConfig::RETURN_ALL_CANDIDATES;
    req.config.remote_weight =
        1.0;  // force remote: exclude the requesting client
    req.config.early_return = false;

    auto res = service->get_write_route(req);
    ASSERT_TRUE(res.has_value());
    EXPECT_EQ(2, res.value().size());
}

TEST_F(P2PMasterServiceTest, GetWriteRouteRejectsWhenOwnerClientLimitReached) {
    auto service = create_service_(/* max_client_per_key= */ 2);
    auto owner_seg1 =
        make_p2p_segment_("owner_seg1", DEFAULT_SEGMENT_SIZE, {}, 1);
    auto owner_seg2 =
        make_p2p_segment_("owner_seg2", DEFAULT_SEGMENT_SIZE, {}, 2);
    auto new_owner_seg =
        make_p2p_segment_("new_owner_seg", DEFAULT_SEGMENT_SIZE);
    auto owner1 = GenerateUuid();
    auto owner2 = GenerateUuid();
    auto new_owner = GenerateUuid();
    register_p2p_client_(*service, owner1, {owner_seg1}, "10.0.0.1", 50051);
    register_p2p_client_(*service, owner2, {owner_seg2}, "10.0.0.2", 50052);
    register_p2p_client_(*service, new_owner, {new_owner_seg}, "10.0.0.3",
                         50053);

    add_replica_helper_(*service, "key1", 1024, owner1, owner_seg1.id);
    add_replica_helper_(*service, "key1", 1024, owner2, owner_seg2.id);

    P2PGetWriteRouteRequest req;
    req.key = "key1";
    req.client_id = GenerateUuid();
    req.object_size = 1024;
    req.config.max_candidates = 1;
    req.config.early_return = false;

    auto res = service->get_write_route(req);
    EXPECT_FALSE(res.has_value());
    EXPECT_EQ(ErrorCode::REPLICA_NUM_EXCEEDED, res.error());
}

// A nearly-full local client is visited last under CAPACITY_PRIORITY, but a
// strong local preference (remote_weight close to 0) still lets it win after
// sorting. early_return is disabled so all candidates are collected.
TEST_F(P2PMasterServiceTest, GetWriteRouteLocalFirstBeatsCapacityOrdering) {
    auto service = create_service_();
    auto local_seg = make_p2p_segment_("local", 1000, {}, 1);
    local_seg.usage = 900;  // free 100 -> free_ratio 0.1
    auto local_id = GenerateUuid();
    register_p2p_client_(*service, local_id, {local_seg}, "10.0.0.1", 50051);

    // Several near-empty, high-capacity remotes (visited first).
    for (int i = 0; i < 3; ++i) {
        auto seg =
            make_p2p_segment_("remote_" + std::to_string(i), 100000, {}, 1);
        register_p2p_client_(*service, GenerateUuid(), {seg},
                             "10.0.0." + std::to_string(i + 2), 50052 + i);
    }

    P2PGetWriteRouteRequest req;
    req.key = "k";
    req.client_id = local_id;  // the requesting client is the local one
    req.object_size = 50;
    req.config.strategy = P2PClientSelectionStrategy::CAPACITY_PRIORITY;
    req.config.max_candidates = 1;
    req.config.early_return = false;  // collect all, then sort
    req.config.remote_weight = 0.02;  // strong local preference

    auto res = service->get_write_route(req);
    ASSERT_TRUE(res.has_value()) << res.error();
    ASSERT_EQ(1u, res.value().size());
    EXPECT_EQ(local_id, res.value()[0].client_id);
}

// With a weak local preference, a much-emptier remote out-scores the
// nearly-full local client after sorting.
TEST_F(P2PMasterServiceTest, GetWriteRouteWeightedRemoteCanWin) {
    auto service = create_service_();
    auto local_seg = make_p2p_segment_("local", 1000, {}, 1);
    local_seg.usage = 900;  // free_ratio 0.1
    auto local_id = GenerateUuid();
    register_p2p_client_(*service, local_id, {local_seg}, "10.0.0.1", 50051);

    auto remote_seg =
        make_p2p_segment_("remote", 100000, {}, 1);  // free_ratio 1.0
    auto remote_id = GenerateUuid();
    register_p2p_client_(*service, remote_id, {remote_seg}, "10.0.0.2", 50052);

    P2PGetWriteRouteRequest req;
    req.key = "k";
    req.client_id = local_id;
    req.object_size = 50;
    req.config.strategy = P2PClientSelectionStrategy::CAPACITY_PRIORITY;
    req.config.max_candidates = 1;
    req.config.early_return = false;  // collect all, then sort
    req.config.remote_weight = 0.4;   // weak local preference

    auto res = service->get_write_route(req);
    ASSERT_TRUE(res.has_value()) << res.error();
    ASSERT_EQ(1u, res.value().size());
    EXPECT_EQ(remote_id, res.value()[0].client_id);
}

// Strategy traversal precedes early stop; only the selected candidates are
// ranked by weighted score. Moving score ranking before early stop changes
// which client wins this request.
TEST_F(P2PMasterServiceTest, GetWriteRouteEarlyReturnStopsAtFirstCandidate) {
    auto service = create_service_();
    auto local_seg = make_p2p_segment_("local", 1000, {}, 1);
    local_seg.usage = 900;  // free_ratio 0.1
    auto local_id = GenerateUuid();
    register_p2p_client_(*service, local_id, {local_seg}, "10.0.0.1", 50051);

    auto remote_seg =
        make_p2p_segment_("remote", 100000, {}, 1);  // free_ratio 1.0
    auto remote_id = GenerateUuid();
    register_p2p_client_(*service, remote_id, {remote_seg}, "10.0.0.2", 50052);

    P2PGetWriteRouteRequest req;
    req.key = "k";
    req.client_id = local_id;
    req.object_size = 50;
    req.config.strategy = P2PClientSelectionStrategy::CAPACITY_PRIORITY;
    req.config.max_candidates = 1;
    req.config.early_return = true;
    req.config.remote_weight = 0.02;

    auto res = service->get_write_route(req);
    ASSERT_TRUE(res.has_value()) << res.error();
    ASSERT_EQ(1u, res.value().size());
    // CAPACITY_PRIORITY visits the 100 000-capacity remote first; early stop.
    EXPECT_EQ(remote_id, res.value()[0].client_id);

    // Without early stop, the local score (0.1 * 0.98) beats the remote
    // score (1.0 * 0.02), despite having less absolute available capacity.
    req.config.early_return = false;
    auto all_candidates = service->get_write_route(req);
    ASSERT_TRUE(all_candidates.has_value());
    ASSERT_EQ(all_candidates->size(), 1);
    EXPECT_EQ(local_id, all_candidates->front().client_id);
}

// Problem 3: top_tier_only changes which client wins by scoring only the
// highest-priority tier's free ratio instead of summing all tiers.
TEST_F(P2PMasterServiceTest, GetWriteRouteTopTierCapacityAffectsScore) {
    auto service = create_service_();

    // Client A: small high-prio DRAM mostly free; large low-prio NVMe mostly
    // full.
    auto a_dram = make_p2p_segment_("a_dram", 1000, {}, 10);
    a_dram.usage = 100;  // free 900 -> top-tier ratio 0.9
    auto a_nvme = make_p2p_segment_("a_nvme", 100000, {}, 0);
    a_nvme.usage = 99000;  // free 1000
    auto a_id = GenerateUuid();
    register_p2p_client_(*service, a_id, {a_dram, a_nvme}, "10.0.0.1", 50051);

    // Client B: high-prio DRAM half free; large low-prio NVMe fully free.
    auto b_dram = make_p2p_segment_("b_dram", 1000, {}, 10);
    b_dram.usage = 500;  // free 500 -> top-tier ratio 0.5
    auto b_nvme = make_p2p_segment_("b_nvme", 100000, {}, 0);
    b_nvme.usage = 0;  // free 100000
    auto b_id = GenerateUuid();
    register_p2p_client_(*service, b_id, {b_dram, b_nvme}, "10.0.0.2", 50052);

    P2PGetWriteRouteRequest req;
    req.key = "k";
    req.client_id = GenerateUuid();  // non-local requester
    req.object_size = 50;
    req.config.strategy = P2PClientSelectionStrategy::CAPACITY_PRIORITY;
    req.config.max_candidates = P2PWriteRouteConfig::RETURN_ALL_CANDIDATES;
    req.config.early_return = false;
    req.config.remote_weight = 0.5;

    // All tiers: B is much emptier overall -> B wins.
    req.config.top_tier_only = false;
    auto res_all = service->get_write_route(req);
    ASSERT_TRUE(res_all.has_value()) << res_all.error();
    EXPECT_EQ(b_id, res_all.value()[0].client_id);

    // Top tier only: A's DRAM tier is emptier than B's -> A wins.
    req.config.top_tier_only = true;
    auto res_top = service->get_write_route(req);
    ASSERT_TRUE(res_top.has_value()) << res_top.error();
    EXPECT_EQ(a_id, res_top.value()[0].client_id);
}

// A client that already owns the key is excluded from write-route candidates so
// a write is never routed to create a duplicate replica on it.
TEST_F(P2PMasterServiceTest, GetWriteRouteExcludesExistingOwner) {
    auto service = create_service_();  // unlimited owners
    auto owner_seg =
        make_p2p_segment_("owner_seg", DEFAULT_SEGMENT_SIZE, {}, 1);
    auto other_seg =
        make_p2p_segment_("other_seg", DEFAULT_SEGMENT_SIZE, {}, 1);
    auto owner = GenerateUuid();
    auto other = GenerateUuid();
    register_p2p_client_(*service, owner, {owner_seg}, "10.0.0.1", 50051);
    register_p2p_client_(*service, other, {other_seg}, "10.0.0.2", 50052);

    // owner already holds "k".
    add_replica_helper_(*service, "k", 1024, owner, owner_seg.id);

    P2PGetWriteRouteRequest req;
    req.key = "k";
    req.client_id = GenerateUuid();  // non-local, non-owner requester
    req.object_size = 1024;
    req.config.max_candidates = P2PWriteRouteConfig::RETURN_ALL_CANDIDATES;
    req.config.early_return = false;

    auto res = service->get_write_route(req);
    ASSERT_TRUE(res.has_value()) << res.error();
    ASSERT_EQ(1u, res.value().size());
    EXPECT_EQ(other, res.value()[0].client_id);
    for (const auto& c : res.value()) {
        EXPECT_NE(owner, c.client_id);
    }
}

// Existing owners (including the requesting client itself) are excluded from
// write-route candidates. Self-overwrite is handled client-side via the local
// write path (remote_weight=0 bypasses the master entirely).
TEST_F(P2PMasterServiceTest, GetWriteRouteExcludesSelfOwner) {
    auto service = create_service_();
    auto seg = make_p2p_segment_("self_seg", DEFAULT_SEGMENT_SIZE, {}, 1);
    auto self = GenerateUuid();
    register_p2p_client_(*service, self, {seg}, "10.0.0.1", 50051);

    // self already holds "k".
    add_replica_helper_(*service, "k", 1024, self, seg.id);

    P2PGetWriteRouteRequest req;
    req.key = "k";
    req.client_id = self;  // requester is the existing owner
    req.object_size = 1024;
    req.config.max_candidates = 1;

    // The only registered client is the existing owner -> no candidate.
    auto res = service->get_write_route(req);
    EXPECT_FALSE(res.has_value());
    EXPECT_EQ(ErrorCode::NO_AVAILABLE_CANDIDATE, res.error());
}

// When the client limit is reached, GetWriteRoute rejects all requesters
// (including existing owners) — the key already has enough owner clients.
TEST_F(P2PMasterServiceTest, GetWriteRouteRejectsAllWhenOwnerLimitReached) {
    auto service = create_service_(/* max_client_per_key= */ 1);
    auto seg_a = make_p2p_segment_("seg_a", DEFAULT_SEGMENT_SIZE, {}, 1);
    auto seg_b = make_p2p_segment_("seg_b", DEFAULT_SEGMENT_SIZE, {}, 1);
    auto owner = GenerateUuid();
    auto other = GenerateUuid();
    register_p2p_client_(*service, owner, {seg_a}, "10.0.0.1", 50051);
    register_p2p_client_(*service, other, {seg_b}, "10.0.0.2", 50052);

    // owner already holds "k" -> 1 owner == limit.
    add_replica_helper_(*service, "k", 1024, owner, seg_a.id);

    P2PGetWriteRouteRequest req;
    req.key = "k";
    req.object_size = 1024;
    req.config.max_candidates = 1;

    // owner requests write route: rejected (limit reached).
    req.client_id = owner;
    auto res = service->get_write_route(req);
    EXPECT_FALSE(res.has_value());
    EXPECT_EQ(ErrorCode::REPLICA_NUM_EXCEEDED, res.error());

    // other (non-owner) requests write route: also rejected.
    req.client_id = other;
    auto res2 = service->get_write_route(req);
    EXPECT_FALSE(res2.has_value());
    EXPECT_EQ(ErrorCode::REPLICA_NUM_EXCEEDED, res2.error());
}

// w=0 fallback via master: single registered client is returned.
TEST_F(P2PMasterServiceTest, GetWriteRouteLocalOnlyFallback) {
    auto service = create_service_();
    auto seg = make_p2p_segment_("seg1", DEFAULT_SEGMENT_SIZE, {}, 1);
    auto client_id = GenerateUuid();
    register_p2p_client_(*service, client_id, {seg}, "10.0.0.1", 50051);

    P2PGetWriteRouteRequest req;
    req.key = "k";
    req.client_id = client_id;
    req.object_size = 1024;
    req.config.max_candidates = 1;
    req.config.remote_weight = 0.0;

    auto res = service->get_write_route(req);
    ASSERT_TRUE(res.has_value()) << res.error();
    ASSERT_EQ(1u, res.value().size());
    EXPECT_EQ(client_id, res.value()[0].client_id);
}

// w=0 fallback via master with no registered clients: NO_AVAILABLE_CANDIDATE.
TEST_F(P2PMasterServiceTest, GetWriteRouteLocalOnlyFallbackNoClient) {
    auto service = create_service_();

    P2PGetWriteRouteRequest req;
    req.key = "k";
    req.client_id = GenerateUuid();  // not registered
    req.object_size = 1024;
    req.config.max_candidates = 1;
    req.config.remote_weight = 0.0;

    auto res = service->get_write_route(req);
    EXPECT_FALSE(res.has_value());
    EXPECT_EQ(ErrorCode::NO_AVAILABLE_CANDIDATE, res.error());
}

// Invalid config (waterline=0 + remote_weight=0, a dead-end combo) is
// rejected at entry.
TEST_F(P2PMasterServiceTest, GetWriteRouteInvalidConfig) {
    auto service = create_service_();
    auto seg = make_p2p_segment_("seg1", DEFAULT_SEGMENT_SIZE, {}, 1);
    auto client_id = GenerateUuid();
    register_p2p_client_(*service, client_id, {seg}, "10.0.0.1", 50051);

    P2PGetWriteRouteRequest req;
    req.key = "k";
    req.client_id = client_id;
    req.object_size = 1024;
    req.config.remote_weight = 0.0;
    req.config.local_write_waterline = 0.0;  // contradictory: dead end

    auto res = service->get_write_route(req);
    EXPECT_FALSE(res.has_value());
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, res.error());
}

// Invalid config (waterline=1 + remote_weight=1, a dead-end combo) is
// also rejected at entry.
TEST_F(P2PMasterServiceTest, GetWriteRouteInvalidConfigSecondContradiction) {
    auto service = create_service_();
    auto seg = make_p2p_segment_("seg1", DEFAULT_SEGMENT_SIZE, {}, 1);
    auto client_id = GenerateUuid();
    register_p2p_client_(*service, client_id, {seg}, "10.0.0.1", 50051);

    P2PGetWriteRouteRequest req;
    req.key = "k";
    req.client_id = client_id;
    req.object_size = 1024;
    req.config.remote_weight = 1.0;
    req.config.local_write_waterline = 1.0;  // contradictory: dead end

    auto res = service->get_write_route(req);
    EXPECT_FALSE(res.has_value());
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, res.error());
}

TEST_F(P2PMasterServiceTest, BatchWriteRoutesMatchSingleRequests) {
    auto service = create_service_(/*max_client_per_key=*/2);
    service->get_client_manager().stop();
    const UUID local_id{1, 1};
    const UUID remote_id{2, 2};
    auto local_top = make_p2p_segment_("local-top", 1000, {}, 10);
    local_top.usage = 100;
    auto local_disk = make_p2p_segment_("local-disk", 10000, {}, 1);
    local_disk.usage = 8000;
    auto remote = make_p2p_segment_("remote", 4000, {}, 5);
    remote.usage = 1000;
    auto excluded = make_p2p_segment_("excluded", 20000, {"excluded"}, 2);
    register_p2p_client_(*service, local_id, {local_top, local_disk});
    register_p2p_client_(*service, remote_id, {remote});
    register_p2p_client_(*service, UUID{3, 3}, {excluded});
    add_replica_helper_(*service, "owned", 64, local_id, local_top.id);
    add_replica_helper_(*service, "capped", 64, local_id, local_top.id);
    add_replica_helper_(*service, "capped", 64, remote_id, remote.id);

    P2PBatchGetWriteRouteRequest request;
    request.client_id = local_id;
    request.keys = {"new", "owned", "large", "capped", "", "new"};
    request.object_sizes = {64, 64, 100000, 64, 64, 64};
    for (auto strategy : {P2PClientSelectionStrategy::ORDERED,
                          P2PClientSelectionStrategy::CAPACITY_PRIORITY,
                          P2PClientSelectionStrategy::RANDOM}) {
        for (bool early_return : {false, true}) {
            for (double weight : {0.0, 0.2, 1.0}) {
                request.config.strategy = strategy;
                request.config.early_return = early_return;
                // A limit could select different subsets on independent
                // RANDOM calls, even with early return disabled.
                request.config.max_candidates =
                    strategy == P2PClientSelectionStrategy::RANDOM
                        ? P2PWriteRouteConfig::RETURN_ALL_CANDIDATES
                        : 1;
                request.config.remote_weight = weight;
                request.config.top_tier_only = early_return;
                request.config.tag_filters =
                    early_return ? std::vector<std::string>{"excluded"}
                                 : std::vector<std::string>{};
                request.config.priority_limit = early_return ? 4 : 0;

                auto batch = service->batch_get_write_route(request);
                ASSERT_EQ(batch.responses.size(), request.keys.size());
                ASSERT_EQ(batch.error_codes.size(), request.keys.size());
                EXPECT_EQ(batch.error_codes[2],
                          ErrorCode::NO_AVAILABLE_CANDIDATE);
                EXPECT_EQ(batch.error_codes[3],
                          ErrorCode::REPLICA_NUM_EXCEEDED);
                for (size_t i = 0; i < request.keys.size(); ++i) {
                    auto single = service->get_write_route(
                        {.key = request.keys[i],
                         .client_id = request.client_id,
                         .object_size = request.object_sizes[i],
                         .config = request.config});
                    EXPECT_EQ(batch.error_codes[i],
                              single ? ErrorCode::OK : single.error());
                    if (!single) {
                        EXPECT_TRUE(batch.responses[i].empty());
                        continue;
                    }
                    ASSERT_EQ(batch.responses[i].size(), single->size());
                    if (strategy == P2PClientSelectionStrategy::RANDOM) {
                        // Independent shuffles return the same full set in
                        // potentially different orders.
                        const auto by_id = [](const auto& a, const auto& b) {
                            return a.client_id < b.client_id;
                        };
                        auto& candidates = batch.responses[i];
                        std::sort(candidates.begin(), candidates.end(), by_id);
                        std::sort(single->begin(), single->end(), by_id);
                    }
                    for (size_t j = 0; j < single->size(); ++j) {
                        const auto& actual = batch.responses[i][j];
                        const auto& expected = (*single)[j];
                        EXPECT_EQ(actual.client_id, expected.client_id);
                        EXPECT_EQ(actual.ip_address, expected.ip_address);
                        EXPECT_EQ(actual.rpc_port, expected.rpc_port);
                        EXPECT_EQ(actual.available_capacity,
                                  expected.available_capacity);
                        EXPECT_DOUBLE_EQ(actual.score, expected.score);
                    }
                }
            }
        }
    }
}

TEST_F(P2PMasterServiceTest, BatchWriteRouteHandlesEmptyInvalidAndSingleInput) {
    auto service = create_service_(/*max_client_per_key=*/1);
    service->get_client_manager().stop();
    const UUID client_id{1, 1};
    auto segment = make_p2p_segment_("segment", 4096);
    register_p2p_client_(*service, client_id, {segment});
    add_replica_helper_(*service, "capped", 64, client_id, segment.id);

    P2PBatchGetWriteRouteRequest request;
    request.client_id = client_id;
    EXPECT_TRUE(service->batch_get_write_route(request).responses.empty());
    request.keys = {"new", "capped"};
    request.object_sizes = {64};
    auto result = service->batch_get_write_route(request);
    EXPECT_EQ(result.error_codes,
              (std::vector<ErrorCode>(2, ErrorCode::INVALID_PARAMS)));

    request.object_sizes.push_back(64);
    request.config.remote_weight = 0;
    request.config.local_write_waterline = 0;
    result = service->batch_get_write_route(request);
    EXPECT_EQ(result.error_codes,
              (std::vector<ErrorCode>(2, ErrorCode::INVALID_PARAMS)));

    request.config = P2PWriteRouteConfig{};
    request.config.strategy = static_cast<P2PClientSelectionStrategy>(99);
    result = service->batch_get_write_route(request);
    // The manager rejects the strategy while preparing clients, before any
    // per-key selection or owner-limit check can run.
    EXPECT_EQ(result.error_codes,
              (std::vector<ErrorCode>(2, ErrorCode::INTERNAL_ERROR)));

    request.config = P2PWriteRouteConfig{};
    request.keys = {"new"};
    request.object_sizes = {64};
    result = service->batch_get_write_route(request);
    ASSERT_EQ(result.error_codes, (std::vector<ErrorCode>{ErrorCode::OK}));
    ASSERT_EQ(result.responses.front().size(), 1);
    EXPECT_EQ(result.responses.front().front().client_id, client_id);
    request.keys = {"capped", "capped"};
    request.object_sizes = {64, 64};
    EXPECT_EQ(service->batch_get_write_route(request).error_codes,
              (std::vector<ErrorCode>(2, ErrorCode::REPLICA_NUM_EXCEEDED)));
}

TEST_F(P2PMasterServiceTest, BatchWriteRouteChecksEachObjectSize) {
    auto service = create_service_();
    service->get_client_manager().stop();
    const UUID client_id{1, 1};
    auto segment = make_p2p_segment_("segment", 1000);
    segment.usage = 900;
    register_p2p_client_(*service, client_id, {segment});

    P2PBatchGetWriteRouteRequest request;
    request.client_id = client_id;
    request.keys = {"too-large", "fits", "zero"};
    request.object_sizes = {101, 100, 0};
    auto result = service->batch_get_write_route(request);
    EXPECT_EQ(result.error_codes,
              (std::vector<ErrorCode>{ErrorCode::NO_AVAILABLE_CANDIDATE,
                                      ErrorCode::OK, ErrorCode::OK}));
    ASSERT_EQ(result.responses.size(), 3);
    EXPECT_TRUE(result.responses[0].empty());
    for (size_t i : {size_t{1}, size_t{2}}) {
        ASSERT_EQ(result.responses[i].size(), 1);
        EXPECT_EQ(result.responses[i].front().client_id, client_id);
        EXPECT_EQ(result.responses[i].front().available_capacity, 100);
    }

    auto client = service->get_client_manager().get_client(client_id);
    ASSERT_NE(client, nullptr);
    auto update = client->update_segment_usages({{segment.id, 1000}});
    ASSERT_EQ(update.sub_results.size(), 1);
    ASSERT_EQ(update.sub_results.front().error, ErrorCode::OK);
    request.keys = {"positive", "zero"};
    request.object_sizes = {1, 0};
    result = service->batch_get_write_route(request);
    EXPECT_EQ(result.error_codes,
              (std::vector<ErrorCode>{ErrorCode::NO_AVAILABLE_CANDIDATE,
                                      ErrorCode::OK}));
    ASSERT_EQ(result.responses.size(), 2);
    EXPECT_TRUE(result.responses[0].empty());
    ASSERT_EQ(result.responses[1].size(), 1);
    EXPECT_EQ(result.responses[1].front().available_capacity, 0);
    EXPECT_DOUBLE_EQ(result.responses[1].front().score, 0);
}

TEST_F(P2PMasterServiceTest, RandomBatchWriteRouteSharesClientOrder) {
    auto service = create_service_();
    service->get_client_manager().stop();
    const UUID owner{1, 1};
    auto owner_segment = make_p2p_segment_("owner", 4096);
    register_p2p_client_(*service, owner, {owner_segment});
    add_replica_helper_(*service, "owned", 64, owner, owner_segment.id);
    add_replica_helper_(*service, "other", 64, owner, owner_segment.id);
    for (uint64_t i = 2; i <= 4; ++i) {
        auto segment =
            make_p2p_segment_("remote-" + std::to_string(i), i * 4096);
        segment.usage = 4096;
        register_p2p_client_(*service, UUID{i, i}, {segment});
    }
    P2PBatchGetWriteRouteRequest request;
    request.client_id = owner;
    request.keys = {"owned", "other", "owned", "other"};
    request.object_sizes.assign(request.keys.size(), 64);
    ASSERT_EQ(request.config.strategy, P2PClientSelectionStrategy::RANDOM);
    request.config.early_return = true;
    request.config.max_candidates = 2;

    // Re-ranking each pair by score would keep the smallest client out of
    // first place. Stop as soon as all three clients have been first.
    std::unordered_set<UUID, boost::hash<UUID>> primaries;
    for (int attempt = 0; attempt < 96 && primaries.size() < 3; ++attempt) {
        auto result = service->batch_get_write_route(request);
        ASSERT_EQ(result.responses.size(), request.keys.size());
        ASSERT_EQ(result.error_codes.size(), request.keys.size());
        const auto& first = result.responses.front();
        for (size_t i = 0; i < result.responses.size(); ++i) {
            ASSERT_EQ(result.error_codes[i], ErrorCode::OK);
            const auto& candidates = result.responses[i];
            ASSERT_EQ(candidates.size(), 2u);
            EXPECT_NE(candidates[0].client_id, candidates[1].client_id);
            EXPECT_EQ(candidates[0].client_id, first[0].client_id);
            EXPECT_EQ(candidates[1].client_id, first[1].client_id);
            for (const auto& candidate : candidates) {
                EXPECT_NE(candidate.client_id, owner);
                EXPECT_GE(candidate.available_capacity, 64);
            }
        }
        primaries.insert(first[0].client_id);
    }
    EXPECT_EQ(primaries.size(), 3u);
}

TEST_F(P2PMasterServiceTest, BatchWriteRouteCompletesKeysAtDifferentClients) {
    auto service = create_service_(/*max_client_per_key=*/3);
    service->get_client_manager().stop();
    const UUID first_id{1, 1}, second_id{2, 2}, third_id{3, 3};
    auto first = make_p2p_segment_("first", 300);
    auto second = make_p2p_segment_("second", 200);
    auto third = make_p2p_segment_("third", 100);
    register_p2p_client_(*service, first_id, {first});
    register_p2p_client_(*service, second_id, {second});
    register_p2p_client_(*service, third_id, {third});
    add_replica_helper_(*service, "owned-a", 64, first_id, first.id);
    add_replica_helper_(*service, "owned-ab", 64, first_id, first.id);
    add_replica_helper_(*service, "owned-ab", 64, second_id, second.id);
    add_replica_helper_(*service, "capped", 64, first_id, first.id);
    add_replica_helper_(*service, "capped", 64, second_id, second.id);
    add_replica_helper_(*service, "capped", 64, third_id, third.id);

    P2PBatchGetWriteRouteRequest request;
    request.client_id = UUID{99, 99};
    request.keys = {"new",      "owned-a",    "capped", "large",
                    "owned-ab", "impossible", "owned-a"};
    request.object_sizes = {64, 64, 64, 250, 64, 400, 64};
    request.config.strategy = P2PClientSelectionStrategy::CAPACITY_PRIORITY;
    request.config.max_candidates = 1;
    auto result = service->batch_get_write_route(request);
    ASSERT_EQ(result.responses.size(), request.keys.size());
    EXPECT_EQ(result.error_codes,
              (std::vector<ErrorCode>{
                  ErrorCode::OK, ErrorCode::OK, ErrorCode::REPLICA_NUM_EXCEEDED,
                  ErrorCode::OK, ErrorCode::OK,
                  ErrorCode::NO_AVAILABLE_CANDIDATE, ErrorCode::OK}));
    const std::array<std::pair<size_t, UUID>, 5> expected = {{{0, first_id},
                                                              {1, second_id},
                                                              {3, first_id},
                                                              {4, third_id},
                                                              {6, second_id}}};
    for (const auto& [index, client_id] : expected) {
        // Completed keys must not collect more clients while another key is
        // still pending, including one that cannot be satisfied at all.
        ASSERT_EQ(result.responses[index].size(), 1u);
        EXPECT_EQ(result.responses[index].front().client_id, client_id);
    }
    EXPECT_TRUE(result.responses[2].empty());
    EXPECT_TRUE(result.responses[5].empty());
    EXPECT_EQ(service->remove_all(), 3);
}

TEST_F(P2PMasterServiceTest, BatchWriteRouteStopsBeforeUnusedClient) {
    auto service = create_service_();
    service->get_client_manager().stop();
    const UUID first_id{1, 1}, second_id{2, 2}, unused_id{3, 3};
    auto first = make_p2p_segment_("first", 300);
    auto second = make_p2p_segment_("second", 200);
    auto unused = make_p2p_segment_("unused", 100);
    register_p2p_client_(*service, first_id, {first});
    register_p2p_client_(*service, second_id, {second});
    register_p2p_client_(*service, unused_id, {unused});
    add_replica_helper_(*service, "owned", 64, first_id, first.id);
    auto unused_client = service->get_client_manager().get_client(unused_id);
    ASSERT_NE(unused_client, nullptr);

    P2PBatchGetWriteRouteRequest request;
    request.client_id = UUID{99, 99};
    request.keys = {"new", "owned"};
    request.object_sizes = {64, 64};
    request.config.strategy = P2PClientSelectionStrategy::CAPACITY_PRIORITY;
    request.config.max_candidates = 1;
    std::promise<P2PBatchGetWriteRouteResponse> completed;
    auto result = completed.get_future();
    std::jthread worker;
    {
        // Capacity ordering only needs the segment aggregate. Scoring the
        // unused client would block here, so completion proves early exit.
        // Always release this lock before joining, including on a failure.
        SharedMutexLocker block(&unused_client->client_mutex_);
        worker = std::jthread([&] {
            completed.set_value(service->batch_get_write_route(request));
        });
        EXPECT_EQ(result.wait_for(std::chrono::seconds(2)),
                  std::future_status::ready);
    }
    worker.join();
    auto response = result.get();
    ASSERT_EQ(response.error_codes,
              (std::vector<ErrorCode>{ErrorCode::OK, ErrorCode::OK}));
    ASSERT_EQ(response.responses.size(), 2u);
    ASSERT_EQ(response.responses[0].size(), 1u);
    ASSERT_EQ(response.responses[1].size(), 1u);
    EXPECT_EQ(response.responses[0].front().client_id, first_id);
    EXPECT_EQ(response.responses[1].front().client_id, second_id);
    EXPECT_EQ(service->remove_all(), 1);
}

TEST_F(P2PMasterServiceTest,
       BatchWriteRouteFullRankingAndReturnAllVisitAllClients) {
    auto service = create_service_();
    service->get_client_manager().stop();
    const UUID first_id{1, 1}, best_id{2, 2}, next_id{3, 3};
    auto first = make_p2p_segment_("first", 1000);
    first.usage = 500;  // Most free bytes, but a lower free ratio.
    auto best = make_p2p_segment_("best", 300);
    auto next = make_p2p_segment_("next", 200);
    register_p2p_client_(*service, first_id, {first});
    register_p2p_client_(*service, best_id, {best});
    register_p2p_client_(*service, next_id, {next});
    add_replica_helper_(*service, "owned", 64, best_id, best.id);
    P2PBatchGetWriteRouteRequest request;
    request.client_id = UUID{99, 99};
    request.keys = {"new", "owned"};
    request.object_sizes = {64, 64};
    request.config.strategy = P2PClientSelectionStrategy::CAPACITY_PRIORITY;
    request.config.max_candidates = 1;
    request.config.early_return = false;
    auto result = service->batch_get_write_route(request);
    ASSERT_EQ(result.error_codes,
              (std::vector<ErrorCode>{ErrorCode::OK, ErrorCode::OK}));
    ASSERT_EQ(result.responses.size(), 2u);
    ASSERT_EQ(result.responses[0].size(), 1u);
    ASSERT_EQ(result.responses[1].size(), 1u);
    EXPECT_EQ(result.responses[0].front().client_id, best_id);
    EXPECT_EQ(result.responses[1].front().client_id, next_id);

    request.config.max_candidates = P2PWriteRouteConfig::RETURN_ALL_CANDIDATES;
    request.config.early_return = true;
    result = service->batch_get_write_route(request);
    ASSERT_EQ(result.error_codes,
              (std::vector<ErrorCode>{ErrorCode::OK, ErrorCode::OK}));
    ASSERT_EQ(result.responses.size(), 2u);
    ASSERT_EQ(result.responses[0].size(), 3u);
    ASSERT_EQ(result.responses[1].size(), 2u);
    EXPECT_EQ(result.responses[0][0].client_id, best_id);
    EXPECT_EQ(result.responses[0][1].client_id, next_id);
    EXPECT_EQ(result.responses[0][2].client_id, first_id);
    EXPECT_EQ(result.responses[1][0].client_id, next_id);
    EXPECT_EQ(result.responses[1][1].client_id, first_id);
    EXPECT_EQ(service->remove_all(), 1);
}

TEST_F(P2PMasterServiceTest, BatchWriteRouteUsesCurrentCapacityTiersAndHealth) {
    auto service = create_service_();
    service->get_client_manager().stop();
    const UUID first_id{1, 1}, second_id{2, 2};
    auto first = make_p2p_segment_("first", 1000, {}, 10);
    first.usage = 100;
    auto second_top = make_p2p_segment_("second-top", 100, {}, 10);
    auto second_low = make_p2p_segment_("second-low", 10000, {}, 1);
    auto excluded = make_p2p_segment_("excluded", 50000, {"skip"}, 10);
    register_p2p_client_(*service, first_id, {first});
    register_p2p_client_(*service, second_id, {second_top, second_low});
    register_p2p_client_(*service, UUID{3, 3}, {excluded});
    auto second = service->get_client_manager().get_client(second_id);
    ASSERT_NE(second, nullptr);
    second->health_state_.last_heartbeat =
        std::chrono::steady_clock::now() -
        std::chrono::seconds(second->disconnect_timeout_sec_ + 1);
    ASSERT_EQ(second->check_health().second, P2PClientStatus::DISCONNECTION);

    P2PBatchGetWriteRouteRequest request;
    request.client_id = UUID{99, 99};
    request.keys = {"small", "large", "zero"};
    request.object_sizes = {64, 128, 0};
    request.config.strategy = P2PClientSelectionStrategy::CAPACITY_PRIORITY;
    request.config.tag_filters = {"skip"};
    request.config.priority_limit = 5;
    request.config.max_candidates = 1;
    auto result = service->batch_get_write_route(request);
    ASSERT_EQ(result.error_codes, std::vector<ErrorCode>(3, ErrorCode::OK));
    ASSERT_EQ(result.responses.size(), 3u);
    for (const auto& candidates : result.responses) {
        ASSERT_EQ(candidates.size(), 1u);
        EXPECT_EQ(candidates.front().client_id, first_id);
    }
    ASSERT_EQ(second->heartbeat().second, P2PClientStatus::HEALTH);
    result = service->batch_get_write_route(request);
    ASSERT_EQ(result.error_codes, std::vector<ErrorCode>(3, ErrorCode::OK));
    ASSERT_EQ(result.responses.size(), 3u);
    for (const auto& candidates : result.responses) {
        ASSERT_EQ(candidates.size(), 1u);
    }
    EXPECT_EQ(result.responses[0].front().client_id, second_id);
    EXPECT_EQ(result.responses[1].front().client_id, first_id);
    EXPECT_EQ(result.responses[2].front().client_id, second_id);

    auto usage = second->update_segment_usages({{second_top.id, 100}});
    ASSERT_EQ(usage.sub_results.front().error, ErrorCode::OK);
    result = service->batch_get_write_route(request);
    ASSERT_EQ(result.error_codes, std::vector<ErrorCode>(3, ErrorCode::OK));
    ASSERT_EQ(result.responses.size(), 3u);
    for (const auto& candidates : result.responses) {
        ASSERT_EQ(candidates.size(), 1u);
    }
    EXPECT_EQ(result.responses[0].front().client_id, first_id);
    EXPECT_EQ(result.responses[1].front().client_id, first_id);
    EXPECT_EQ(result.responses[2].front().client_id, second_id);
    EXPECT_EQ(result.responses[2].front().available_capacity, 0u);

    ASSERT_TRUE(service->unregister_client(second_id).has_value());
    add_replica_helper_(*service, "small", 64, first_id, first.id);
    result = service->batch_get_write_route(request);
    EXPECT_EQ(result.error_codes,
              (std::vector<ErrorCode>{ErrorCode::NO_AVAILABLE_CANDIDATE,
                                      ErrorCode::OK, ErrorCode::OK}));
    ASSERT_EQ(result.responses.size(), 3u);
    EXPECT_TRUE(result.responses[0].empty());
    EXPECT_EQ(service->remove_all(), 1);
}

TEST_F(P2PMasterServiceTest, BatchWriteRouteAppliesWeightsOncePerClient) {
    auto service = create_service_();
    service->get_client_manager().stop();
    const UUID local_id{1, 1}, remote_id{2, 2};
    auto local = make_p2p_segment_("local", 1000);
    local.usage = 200;
    auto remote = make_p2p_segment_("remote", 2000);
    remote.usage = 1000;
    auto excluded = make_p2p_segment_("excluded", 10000, {"skip"});
    register_p2p_client_(*service, local_id, {local});
    register_p2p_client_(*service, remote_id, {remote});
    register_p2p_client_(*service, UUID{3, 3}, {excluded});
    P2PBatchGetWriteRouteRequest request;
    request.client_id = local_id;
    request.keys = {"first", "second"};
    request.object_sizes = {64, 64};
    request.config.tag_filters = {"skip"};
    request.config.max_candidates = P2PWriteRouteConfig::RETURN_ALL_CANDIDATES;
    auto check = [&](P2PClientSelectionStrategy strategy, double weight) {
        SCOPED_TRACE(strategy);
        request.config.strategy = strategy;
        request.config.remote_weight = weight;
        auto result = service->batch_get_write_route(request);
        ASSERT_EQ(result.error_codes, std::vector<ErrorCode>(2, ErrorCode::OK));
        ASSERT_EQ(result.responses.size(), 2u);
        for (const auto& candidates : result.responses) {
            ASSERT_EQ(candidates.size(), weight == 0.25 ? 2u : 1u);
            for (const auto& candidate : candidates) {
                if (candidate.client_id == local_id) {
                    EXPECT_LT(weight, 1.0);
                    EXPECT_DOUBLE_EQ(candidate.score, 0.8 * (1.0 - weight));
                } else {
                    EXPECT_EQ(candidate.client_id, remote_id);
                    EXPECT_GT(weight, 0.0);
                    EXPECT_DOUBLE_EQ(candidate.score, 0.5 * weight);
                }
            }
        }
    };
    for (double weight : {0.0, 1.0, 0.25}) {
        check(P2PClientSelectionStrategy::CAPACITY_PRIORITY, weight);
        check(P2PClientSelectionStrategy::RANDOM, weight);
    }
}

// ============================================================
// PublishRoute Tests
// ============================================================

TEST_F(P2PMasterServiceTest, AddReplicaBasic) {
    auto service = create_service_();
    auto seg = make_p2p_segment_("seg1", DEFAULT_SEGMENT_SIZE, {}, 1);
    auto client_id = GenerateUuid();
    register_p2p_client_(*service, client_id, {seg}, "127.0.0.1", 50051);

    // Add a replica
    P2PPublishRouteRequest req;
    req.key = "key1";
    req.object_size = 1024;
    req.client_id = client_id;
    req.segment_id = seg.id;
    auto res = service->publish_route(req);
    ASSERT_TRUE(res.has_value());

    // Verify it shows up in GetReadRoute
    auto get_res = service->get_read_route(req.key);
    ASSERT_TRUE(get_res.has_value());
    EXPECT_EQ(1, get_res.value().size());

    auto& desc = get_res.value()[0];
    EXPECT_EQ(client_id, desc.client_id);
    EXPECT_EQ(seg.id, desc.segment_id);
}

TEST_F(P2PMasterServiceTest, AddReplicaDuplicate) {
    auto service = create_service_();
    auto seg = make_p2p_segment_();
    auto client_id = GenerateUuid();
    register_p2p_client_(*service, client_id, {seg}, "127.0.0.1", 50051);

    P2PPublishRouteRequest req;
    req.key = "key1";
    req.object_size = 1024;
    req.client_id = client_id;
    req.segment_id = seg.id;

    // First add
    auto res1 = service->publish_route(req);
    ASSERT_TRUE(res1.has_value());

    // Duplicate add
    auto res2 = service->publish_route(req);
    EXPECT_FALSE(res2.has_value());
    EXPECT_EQ(ErrorCode::REPLICA_ALREADY_EXISTS, res2.error());
}

TEST_F(P2PMasterServiceTest, AddReplicaRejectsObjectSizeMismatch) {
    auto service = create_service_();
    auto seg1 = make_p2p_segment_("seg1");
    auto seg2 = make_p2p_segment_("seg2");
    auto client1 = GenerateUuid();
    auto client2 = GenerateUuid();
    register_p2p_client_(*service, client1, {seg1}, "10.0.0.1", 50051);
    register_p2p_client_(*service, client2, {seg2}, "10.0.0.2", 50052);

    add_replica_helper_(*service, "key1", 1024, client1, seg1.id);
    P2PPublishRouteRequest mismatch;
    mismatch.key = "key1";
    mismatch.object_size = 2048;
    mismatch.client_id = client2;
    mismatch.segment_id = seg2.id;
    auto result = service->publish_route(mismatch);
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);

    auto route = service->get_read_route("key1");
    ASSERT_TRUE(route.has_value());
    EXPECT_EQ(route.value().size(), 1);
    EXPECT_EQ(route.value().front().object_size, 1024);
}

TEST_F(P2PMasterServiceTest, AddReplicaMaxLimit) {
    auto service = create_service_(/* max_client_per_key= */ 2);
    auto seg1 = make_p2p_segment_("seg1");
    auto seg1_b = make_p2p_segment_("seg1_b");
    auto seg2 = make_p2p_segment_("seg2");
    auto seg3 = make_p2p_segment_("seg3");
    auto client1 = GenerateUuid();
    auto client2 = GenerateUuid();
    auto client3 = GenerateUuid();
    register_p2p_client_(*service, client1, {seg1, seg1_b}, "10.0.0.1", 50051);
    register_p2p_client_(*service, client2, {seg2}, "10.0.0.2", 50052);
    register_p2p_client_(*service, client3, {seg3}, "10.0.0.3", 50053);

    // Multiple replicas on one client are allowed.
    add_replica_helper_(*service, "key1", 1024, client1, seg1.id);
    add_replica_helper_(*service, "key1", 1024, client1, seg1_b.id);

    // The second owner client is allowed.
    add_replica_helper_(*service, "key1", 1024, client2, seg2.id);

    // GetReadRoute aggregates per client: client1's two segment-replicas
    // collapse to one route, plus client2 -> 2 routes. (Both PublishRoute calls
    // on client1 already succeeded above, confirming multiple replicas per
    // client are allowed.)
    auto get_res = service->get_read_route("key1");
    ASSERT_TRUE(get_res.has_value());
    EXPECT_EQ(2, get_res.value().size());

    // The third owner client should exceed the limit.
    P2PPublishRouteRequest req;
    req.key = "key1";
    req.object_size = 1024;
    req.client_id = client3;
    req.segment_id = seg3.id;
    auto res = service->publish_route(req);
    EXPECT_FALSE(res.has_value());
    EXPECT_EQ(ErrorCode::REPLICA_NUM_EXCEEDED, res.error());
}

TEST_F(P2PMasterServiceTest, AddReplicaClientNotFound) {
    auto service = create_service_();
    auto seg = make_p2p_segment_();

    P2PPublishRouteRequest req;
    req.key = "key1";
    req.object_size = 1024;
    req.client_id = GenerateUuid();  // non-existent
    req.segment_id = seg.id;
    auto res = service->publish_route(req);
    EXPECT_FALSE(res.has_value());
    EXPECT_EQ(ErrorCode::CLIENT_NOT_FOUND, res.error());
}

TEST_F(P2PMasterServiceTest, AddReplicaSegmentNotFound) {
    auto service = create_service_();
    auto seg = make_p2p_segment_();
    auto client_id = GenerateUuid();
    register_p2p_client_(*service, client_id, {seg}, "127.0.0.1", 50051);

    P2PPublishRouteRequest req;
    req.key = "key1";
    req.object_size = 1024;
    req.client_id = client_id;
    req.segment_id = GenerateUuid();  // non-existent segment
    auto res = service->publish_route(req);
    EXPECT_FALSE(res.has_value());
    EXPECT_EQ(ErrorCode::SEGMENT_NOT_FOUND, res.error());
}

// ============================================================
// WithdrawRoute Tests
// ============================================================

TEST_F(P2PMasterServiceTest, RemoveReplicaBasic) {
    auto service = create_service_();
    auto seg = make_p2p_segment_();
    auto client_id = GenerateUuid();
    register_p2p_client_(*service, client_id, {seg}, "127.0.0.1", 50051);

    add_replica_helper_(*service, "key1", 1024, client_id, seg.id);

    // Remove the replica
    P2PWithdrawRouteRequest req;
    req.key = "key1";
    req.client_id = client_id;
    req.segment_id = seg.id;
    auto res = service->withdraw_route(req);
    ASSERT_TRUE(res.has_value());

    // Verify key is gone (last replica removed → object removed)
    auto get_res = service->get_read_route("key1");
    EXPECT_FALSE(get_res.has_value());
    EXPECT_EQ(ErrorCode::OBJECT_NOT_FOUND, get_res.error());
}

TEST_F(P2PMasterServiceTest, RemoveReplicaPartial) {
    auto service = create_service_();
    auto seg1 = make_p2p_segment_("seg1");
    auto seg2 = make_p2p_segment_("seg2");
    auto client1 = GenerateUuid();
    auto client2 = GenerateUuid();
    register_p2p_client_(*service, client1, {seg1}, "10.0.0.1", 50051);
    register_p2p_client_(*service, client2, {seg2}, "10.0.0.2", 50052);

    add_replica_helper_(*service, "key1", 1024, client1, seg1.id);
    add_replica_helper_(*service, "key1", 1024, client2, seg2.id);

    // Remove one replica
    P2PWithdrawRouteRequest req;
    req.key = "key1";
    req.client_id = client1;
    req.segment_id = seg1.id;
    auto res = service->withdraw_route(req);
    ASSERT_TRUE(res.has_value());

    // Object still exists with one replica
    auto get_res = service->get_read_route("key1");
    ASSERT_TRUE(get_res.has_value());
    EXPECT_EQ(1, get_res.value().size());
}

TEST_F(P2PMasterServiceTest, RemoveReplicaNotFound) {
    auto service = create_service_();
    auto seg = make_p2p_segment_();
    auto client_id = GenerateUuid();
    register_p2p_client_(*service, client_id, {seg}, "127.0.0.1", 50051);

    add_replica_helper_(*service, "key1", 1024, client_id, seg.id);

    // Try removing non-existent replica
    P2PWithdrawRouteRequest req;
    req.key = "key1";
    req.client_id = client_id;
    req.segment_id = GenerateUuid();  // wrong segment
    auto res = service->withdraw_route(req);
    EXPECT_FALSE(res.has_value());
    EXPECT_EQ(ErrorCode::REPLICA_NOT_FOUND, res.error());
}

TEST_F(P2PMasterServiceTest, RemoveReplicaObjectNotFound) {
    auto service = create_service_();

    P2PWithdrawRouteRequest req;
    req.key = "non_existent_key";
    req.client_id = GenerateUuid();
    req.segment_id = GenerateUuid();
    auto res = service->withdraw_route(req);
    EXPECT_FALSE(res.has_value());
    EXPECT_EQ(ErrorCode::OBJECT_NOT_FOUND, res.error());
}

TEST_F(P2PMasterServiceTest, BatchSyncRoutesAppliesMixedOperations) {
    auto service = create_service_();
    auto segment = make_p2p_segment_();
    auto client_id = GenerateUuid();
    register_p2p_client_(*service, client_id, {segment});
    add_replica_helper_(*service, "existing", 1024, client_id, segment.id);

    P2PBatchSyncRoutesRequest request;
    request.client_id = client_id;
    request.publish_operations = {
        {.key = "new", .object_size = 1024, .segment_id = segment.id},
        {.key = "invalid-segment",
         .object_size = 1024,
         .segment_id = GenerateUuid()},
        {.key = "cycle", .object_size = 1024, .segment_id = segment.id},
    };
    request.withdraw_operations = {
        {.key = "existing", .segment_id = segment.id},
        {.key = "missing", .segment_id = segment.id},
        {.key = "cycle", .segment_id = segment.id},
    };

    auto response = service->batch_sync_routes(request);
    EXPECT_EQ(response.publish_results,
              (std::vector<ErrorCode>{
                  ErrorCode::OK, ErrorCode::SEGMENT_NOT_FOUND, ErrorCode::OK}));
    EXPECT_EQ(
        response.withdraw_results,
        (std::vector<ErrorCode>{ErrorCode::OK, ErrorCode::OK, ErrorCode::OK}));
    EXPECT_TRUE(*service->exist_key("new"));
    EXPECT_FALSE(*service->exist_key("existing"));
    EXPECT_FALSE(*service->exist_key("cycle"));
}

TEST_F(P2PMasterServiceTest,
       BatchSyncRoutesPreservesDuplicateErrorsAcrossShards) {
    auto service = create_service_();
    const auto client = GenerateUuid();
    const auto segment = make_p2p_segment_();
    register_p2p_client_(*service, client, {segment});
    P2PBatchSyncRoutesRequest request;
    request.client_id = client;
    auto response = service->batch_sync_routes(request);
    EXPECT_TRUE(response.publish_results.empty());
    EXPECT_TRUE(response.withdraw_results.empty());

    // Pick two keys in the same shard and a third in another shard.
    const std::string first = "batch-shard-key";
    std::string same, other;
    for (size_t i = 0; i < 100000 && (same.empty() || other.empty()); ++i) {
        std::string key = "batch-shard-" + std::to_string(i);
        if (service->get_route_shard_index_(key) ==
            service->get_route_shard_index_(first)) {
            if (same.empty()) same = key;
        } else if (other.empty()) {
            other = key;
        }
    }
    ASSERT_FALSE(same.empty());
    ASSERT_FALSE(other.empty());
    request.publish_operations = {
        {.key = first, .object_size = 64, .segment_id = segment.id},
        {.key = other, .object_size = 64, .segment_id = segment.id},
        {.key = first, .object_size = 64, .segment_id = segment.id},
        {.key = same, .object_size = 64, .segment_id = segment.id},
        {.key = first, .object_size = 65, .segment_id = segment.id},
    };
    response = service->batch_sync_routes(request);
    EXPECT_EQ(
        response.publish_results,
        (std::vector<ErrorCode>{ErrorCode::OK, ErrorCode::OK,
                                ErrorCode::REPLICA_ALREADY_EXISTS,
                                ErrorCode::OK, ErrorCode::INVALID_PARAMS}));
    EXPECT_TRUE(response.withdraw_results.empty());
    EXPECT_EQ(service->get_key_count(), 3u);
    auto route = service->get_read_route(first);
    ASSERT_TRUE(route.has_value());
    ASSERT_EQ(route->size(), 1u);
    EXPECT_EQ(route->front().object_size, 64u);

    request.publish_operations.clear();
    request.withdraw_operations = {
        {.key = other, .segment_id = segment.id},
        {.key = first, .segment_id = segment.id},
        {.key = first, .segment_id = segment.id},
        {.key = same, .segment_id = segment.id},
    };
    for (int replay = 0; replay < 2; ++replay) {
        response = service->batch_sync_routes(request);
        EXPECT_TRUE(response.publish_results.empty());
        EXPECT_EQ(response.withdraw_results,
                  std::vector<ErrorCode>(request.withdraw_operations.size(),
                                         ErrorCode::OK));
        EXPECT_EQ(service->get_key_count(), 0u);
    }
}

TEST_F(P2PMasterServiceTest,
       RegexAndRoutesRemainConsistentDuringClientRemoval) {
    auto service = create_service_();
    service->get_client_manager().stop();
    auto& metrics = P2PMasterMetricManager::instance();
    const auto initial_keys = metrics.get_key_count();
    const UUID retiring{1, 1}, writer{2, 2};
    auto old_segment = make_p2p_segment_("retiring");
    auto live_segment = make_p2p_segment_("writer");
    register_p2p_client_(*service, retiring, {old_segment});
    register_p2p_client_(*service, writer, {live_segment});
    add_replica_helper_(*service, "live", 64, retiring, old_segment.id);
    add_replica_helper_(*service, "retained", 64, writer, live_segment.id);
    std::barrier start(4);
    std::jthread mutations([&] {
        start.arrive_and_wait();
        for (int i = 0; i < 128; ++i) {
            auto published =
                service->publish_route({.key = "live",
                                        .object_size = 64,
                                        .client_id = writer,
                                        .segment_id = live_segment.id});
            EXPECT_TRUE(published.has_value());
            auto withdrawn =
                service->withdraw_route({.key = "live",
                                         .client_id = writer,
                                         .segment_id = live_segment.id});
            if (!withdrawn) {
                EXPECT_TRUE(withdrawn.error() == ErrorCode::OBJECT_NOT_FOUND ||
                            withdrawn.error() == ErrorCode::REPLICA_NOT_FOUND);
            }
        }
    });
    std::jthread reads([&] {
        start.arrive_and_wait();
        for (int i = 0; i < 128; ++i) {
            auto routes = service->get_read_route("live");
            if (routes) {
                for (const auto& route : *routes) {
                    EXPECT_EQ(route.object_size, 64u);
                    EXPECT_TRUE(route.client_id == retiring ||
                                route.client_id == writer);
                }
            } else {
                EXPECT_TRUE(routes.error() == ErrorCode::OBJECT_NOT_FOUND ||
                            routes.error() == ErrorCode::REPLICA_IS_NOT_READY);
            }
            auto matched = service->get_read_route_by_regex("^live$");
            EXPECT_TRUE(matched.has_value());
            auto removed = service->remove_by_regex("^live$");
            EXPECT_TRUE(removed.has_value());
        }
    });
    std::jthread lifecycle([&] {
        start.arrive_and_wait();
        EXPECT_TRUE(
            service->unmount_segment(old_segment.id, retiring).has_value());
        EXPECT_TRUE(service->unregister_client(retiring).has_value());
    });
    start.arrive_and_wait();
    mutations.join();
    reads.join();
    lifecycle.join();
    EXPECT_EQ(service->get_key_count(), 1u);
    EXPECT_EQ(metrics.get_key_count(), initial_keys + 1);
    add_replica_helper_(*service, "live", 64, writer, live_segment.id);
    ASSERT_TRUE(service->unregister_client(writer).has_value());
    EXPECT_EQ(service->get_key_count(), 0u);
    EXPECT_EQ(metrics.get_key_count(), initial_keys);
}

TEST_F(P2PMasterServiceTest, RouteShardLockSerializesConcurrentMutations) {
    constexpr size_t REPLICA_COUNT = 16;
    auto service = create_service_();
    auto client_id = GenerateUuid();
    std::vector<P2PSegment> segments;
    segments.reserve(REPLICA_COUNT);
    for (size_t index = 0; index < REPLICA_COUNT; ++index) {
        segments.push_back(
            make_p2p_segment_("segment-" + std::to_string(index)));
    }
    register_p2p_client_(*service, client_id, segments);

    const std::string key = "concurrent-route";
    std::vector<ErrorCode> errors(REPLICA_COUNT, ErrorCode::INTERNAL_ERROR);
    std::vector<std::thread> workers;
    workers.reserve(REPLICA_COUNT);
    for (size_t index = 0; index < REPLICA_COUNT; ++index) {
        workers.emplace_back([&, index] {
            P2PPublishRouteRequest request;
            request.key = key;
            request.object_size = 1024;
            request.client_id = client_id;
            request.segment_id = segments[index].id;
            auto result = service->publish_route(request);
            errors[index] = result.has_value() ? ErrorCode::OK : result.error();
        });
    }
    for (auto& worker : workers) {
        worker.join();
    }
    EXPECT_TRUE(std::all_of(errors.begin(), errors.end(), [](ErrorCode error) {
        return error == ErrorCode::OK;
    }));
    EXPECT_TRUE(*service->exist_key(key));

    std::fill(errors.begin(), errors.end(), ErrorCode::INTERNAL_ERROR);
    workers.clear();
    for (size_t index = 0; index < REPLICA_COUNT; ++index) {
        workers.emplace_back([&, index] {
            P2PWithdrawRouteRequest request;
            request.key = key;
            request.client_id = client_id;
            request.segment_id = segments[index].id;
            auto result = service->withdraw_route(request);
            errors[index] = result.has_value() ? ErrorCode::OK : result.error();
        });
    }
    for (auto& worker : workers) {
        worker.join();
    }
    EXPECT_TRUE(std::all_of(errors.begin(), errors.end(), [](ErrorCode error) {
        return error == ErrorCode::OK;
    }));
    EXPECT_FALSE(*service->exist_key(key));
}

// ============================================================
// UnregisterClient Tests
// ============================================================

TEST_F(P2PMasterServiceTest, UnregisterClientRemovesReplicasAndSegments) {
    auto service = create_service_();
    auto seg = make_p2p_segment_("seg1");
    auto client_id = GenerateUuid();
    register_p2p_client_(*service, client_id, {seg}, "127.0.0.1", 50051);
    add_replica_helper_(*service, "key1", 1024, client_id, seg.id);

    // Sanity: replica + segment + client present.
    ASSERT_TRUE(service->get_read_route("key1").has_value());
    ASSERT_TRUE(service->query_segments(seg.name).has_value());
    ASSERT_NE(service->get_client_manager().get_client(client_id), nullptr);

    // Unregister cascades: segment unmount -> replica/object removal.
    auto res = service->unregister_client(client_id);
    ASSERT_TRUE(res.has_value());

    EXPECT_EQ(service->get_client_manager().get_client(client_id), nullptr);
    EXPECT_FALSE(service->query_segments(seg.name).has_value());
    auto get_res = service->get_read_route("key1");
    EXPECT_FALSE(get_res.has_value());
    EXPECT_EQ(ErrorCode::OBJECT_NOT_FOUND, get_res.error());
}

TEST_F(P2PMasterServiceTest, UnregisterClientPartialKeepsOtherOwner) {
    auto service = create_service_();
    auto seg1 = make_p2p_segment_("seg1");
    auto seg2 = make_p2p_segment_("seg2");
    auto client1 = GenerateUuid();
    auto client2 = GenerateUuid();
    register_p2p_client_(*service, client1, {seg1}, "10.0.0.1", 50051);
    register_p2p_client_(*service, client2, {seg2}, "10.0.0.2", 50052);
    add_replica_helper_(*service, "key1", 1024, client1, seg1.id);
    add_replica_helper_(*service, "key1", 1024, client2, seg2.id);

    // Unregister client1 -> only its replica is removed.
    ASSERT_TRUE(service->unregister_client(client1).has_value());

    EXPECT_EQ(service->get_client_manager().get_client(client1), nullptr);
    EXPECT_NE(service->get_client_manager().get_client(client2), nullptr);

    auto get_res = service->get_read_route("key1");
    ASSERT_TRUE(get_res.has_value());
    EXPECT_EQ(1, get_res.value().size());
    EXPECT_EQ(client2, get_res.value()[0].client_id);
}

TEST_F(P2PMasterServiceTest,
       UnregisterClientDoesNotCleanSameSegmentIdOnOtherClient) {
    auto service = create_service_();
    const UUID shared_segment_id = GenerateUuid();
    auto seg1 = make_p2p_segment_("seg1");
    auto seg2 = make_p2p_segment_("seg2");
    seg1.id = shared_segment_id;
    seg2.id = shared_segment_id;
    auto client1 = GenerateUuid();
    auto client2 = GenerateUuid();
    register_p2p_client_(*service, client1, {seg1}, "10.0.0.1", 50051);
    register_p2p_client_(*service, client2, {seg2}, "10.0.0.2", 50052);
    add_replica_helper_(*service, "key1", 1024, client1, shared_segment_id);
    add_replica_helper_(*service, "key1", 1024, client2, shared_segment_id);

    ASSERT_TRUE(service->unregister_client(client1).has_value());

    auto route = service->get_read_route("key1");
    ASSERT_TRUE(route.has_value());
    ASSERT_EQ(route.value().size(), 1);
    EXPECT_EQ(route.value().front().client_id, client2);
}

TEST_F(P2PMasterServiceTest, UnregisterClientIdempotent) {
    auto service = create_service_();
    auto seg = make_p2p_segment_();
    auto client_id = GenerateUuid();
    register_p2p_client_(*service, client_id, {seg}, "127.0.0.1", 50051);

    ASSERT_TRUE(service->unregister_client(client_id).has_value());
    // Second call: client already gone -> still OK (idempotent).
    EXPECT_TRUE(service->unregister_client(client_id).has_value());
}

TEST_F(P2PMasterServiceTest, CapturedClientCannotPublishAfterUnregister) {
    auto service = create_service_();
    service->get_client_manager().stop();
    auto segment = make_p2p_segment_("segment");
    const UUID client_id{1, 1};
    register_p2p_client_(*service, client_id, {segment});
    auto old_client = service->get_client_manager().get_client(client_id);
    ASSERT_NE(old_client, nullptr);
    add_replica_helper_(*service, "existing", 64, client_id, segment.id);
    ASSERT_TRUE(service->unregister_client(client_id).has_value());

    // Model requests that captured the old shared_ptr before unregister and
    // resume after its cleanup has completed.
    auto mount = old_client->mount_segment(segment);
    ASSERT_FALSE(mount.has_value());
    EXPECT_EQ(mount.error(), ErrorCode::CLIENT_UNHEALTHY);
    auto publish = service->inner_publish_route_("late", client_id, segment.id,
                                                 64, old_client);
    ASSERT_FALSE(publish.has_value());
    EXPECT_EQ(publish.error(), ErrorCode::CLIENT_UNHEALTHY);
    EXPECT_EQ(old_client->get_available_capacity(), 0);
    EXPECT_EQ(service->get_key_count(), 0);
    EXPECT_FALSE(*service->exist_key("late"));
    EXPECT_FALSE(*service->exist_key("existing"));
}

// ============================================================
// GetReadRoute + FilterReplicas Tests
// ============================================================

TEST_F(P2PMasterServiceTest, GetReplicaListBasic) {
    auto service = create_service_();
    auto seg = make_p2p_segment_("seg", DEFAULT_SEGMENT_SIZE, {"fast"}, 5,
                                 MemoryType::DRAM);
    auto client_id = GenerateUuid();
    register_p2p_client_(*service, client_id, {seg}, "127.0.0.1", 50051);
    add_replica_helper_(*service, "key1", 1024, client_id, seg.id);

    auto res = service->get_read_route("key1");
    ASSERT_TRUE(res.has_value());
    EXPECT_EQ(1, res.value().size());
}

TEST_F(P2PMasterServiceTest, GetReplicaListNotFound) {
    auto service = create_service_();
    auto res = service->get_read_route("non_existent");
    EXPECT_FALSE(res.has_value());
    EXPECT_EQ(ErrorCode::OBJECT_NOT_FOUND, res.error());
}

TEST_F(P2PMasterServiceTest, GetReadRouteByRegexReturnsMatchingRoutes) {
    auto service = create_service_();
    auto segment = make_p2p_segment_();
    auto client_id = GenerateUuid();
    register_p2p_client_(*service, client_id, {segment});
    add_replica_helper_(*service, "prefix-a", 1024, client_id, segment.id);
    add_replica_helper_(*service, "prefix-b", 1024, client_id, segment.id);
    add_replica_helper_(*service, "other", 1024, client_id, segment.id);

    auto result = service->get_read_route_by_regex("^prefix-");
    ASSERT_TRUE(result.has_value());
    EXPECT_EQ(result->size(), 2);
    EXPECT_TRUE(result->contains("prefix-a"));
    EXPECT_TRUE(result->contains("prefix-b"));
    EXPECT_FALSE(result->contains("other"));
}

TEST_F(P2PMasterServiceTest, RegexHandlesEmptyInvalidAndUnmatchedPatterns) {
    auto service = create_service_();
    auto empty = service->get_read_route_by_regex(".*");
    ASSERT_TRUE(empty.has_value());
    EXPECT_TRUE(empty->empty());
    auto removed = service->remove_by_regex(".*");
    ASSERT_TRUE(removed.has_value());
    EXPECT_EQ(*removed, 0);

    const auto client = GenerateUuid();
    const auto segment = make_p2p_segment_();
    register_p2p_client_(*service, client, {segment});
    add_replica_helper_(*service, "retained", 64, client, segment.id);
    auto invalid_read = service->get_read_route_by_regex("[");
    ASSERT_FALSE(invalid_read.has_value());
    EXPECT_EQ(invalid_read.error(), ErrorCode::INVALID_PARAMS);
    auto invalid_remove = service->remove_by_regex("[");
    ASSERT_FALSE(invalid_remove.has_value());
    EXPECT_EQ(invalid_remove.error(), ErrorCode::INVALID_PARAMS);
    auto unmatched = service->get_read_route_by_regex("^absent$");
    ASSERT_TRUE(unmatched.has_value());
    EXPECT_TRUE(unmatched->empty());
    removed = service->remove_by_regex("^absent$");
    ASSERT_TRUE(removed.has_value());
    EXPECT_EQ(*removed, 0);
    EXPECT_EQ(service->get_key_count(), 1);
    EXPECT_EQ(service->remove_all(), 1);
}

TEST_F(P2PMasterServiceTest,
       RegexPreservesLongKeysAndAllLocationsAcrossShards) {
    auto service = create_service_();
    auto& metrics = P2PMasterMetricManager::instance();
    const auto initial_key_count = metrics.get_key_count();
    const auto client = GenerateUuid();
    const auto first = make_p2p_segment_("first");
    const auto second = make_p2p_segment_("second");
    register_p2p_client_(*service, client, {first, second});
    std::vector<std::string> keys;
    std::unordered_set<size_t> shards;
    for (size_t i = 0; i < 128; ++i) {
        keys.push_back("match-" + std::string(256, 'x') + std::to_string(i));
        shards.insert(service->get_route_shard_index_(keys.back()));
        add_replica_helper_(*service, keys.back(), 64, client, first.id);
        add_replica_helper_(*service, keys.back(), 64, client, second.id);
    }
    ASSERT_GT(shards.size(), 1u);
    add_replica_helper_(*service, "retained", 64, client, first.id);

    auto routes = service->get_read_route_by_regex("^match-");
    ASSERT_TRUE(routes.has_value());
    ASSERT_EQ(routes->size(), keys.size());
    for (const auto& key : keys) {
        ASSERT_TRUE(routes->contains(key));
        const auto& locations = routes->at(key);
        ASSERT_EQ(locations.size(), 2u);
        std::unordered_set<UUID, boost::hash<UUID>> segments;
        for (const auto& route : locations) {
            EXPECT_EQ(route.client_id, client);
            EXPECT_EQ(route.object_size, 64u);
            EXPECT_EQ(route.ip_address, "127.0.0.1");
            EXPECT_EQ(route.rpc_port, 50051);
            segments.insert(route.segment_id);
        }
        EXPECT_TRUE(segments.contains(first.id));
        EXPECT_TRUE(segments.contains(second.id));
    }
    auto removed = service->remove_by_regex("^match-");
    ASSERT_TRUE(removed.has_value());
    EXPECT_EQ(*removed, static_cast<long>(keys.size()));
    EXPECT_EQ(service->get_key_count(), 1u);
    EXPECT_EQ(metrics.get_key_count(), initial_key_count + 1);
    removed = service->remove_by_regex("^match-");
    ASSERT_TRUE(removed.has_value());
    EXPECT_EQ(*removed, 0);
    removed = service->remove_by_regex("");
    ASSERT_TRUE(removed.has_value());
    EXPECT_EQ(*removed, 1);
    EXPECT_EQ(service->get_key_count(), 0u);
    EXPECT_EQ(metrics.get_key_count(), initial_key_count);
    auto all = service->get_read_route_by_regex("");
    ASSERT_TRUE(all.has_value());
    EXPECT_TRUE(all->empty());
}

TEST_F(P2PMasterServiceTest, FilterReplicasWithTagAndPriority) {
    auto service = create_service_();
    auto seg_a = make_p2p_segment_("seg_a", DEFAULT_SEGMENT_SIZE,
                                   {"memory", "fast"}, 10);
    auto seg_b = make_p2p_segment_("seg_b", DEFAULT_SEGMENT_SIZE, {"disk"}, 2);
    auto client1 = GenerateUuid();
    auto client2 = GenerateUuid();
    register_p2p_client_(*service, client1, {seg_a}, "10.0.0.1", 50051);
    register_p2p_client_(*service, client2, {seg_b}, "10.0.0.2", 50052);

    add_replica_helper_(*service, "key1", 1024, client1, seg_a.id);
    add_replica_helper_(*service, "key1", 1024, client2, seg_b.id);

    // Filter out replicas with tag "memory" — only seg_b remains
    P2PReadRouteConfig config;
    config.max_candidates = 10;
    config.tag_filters = {"memory"};
    config.priority_limit = 2;

    auto res = service->get_read_route("key1", config);
    ASSERT_TRUE(res.has_value());
    ASSERT_EQ(res->size(), 1u);
    EXPECT_EQ(res->front().client_id, client2);
    config.priority_limit = 3;
    res = service->get_read_route("key1", config);
    ASSERT_FALSE(res.has_value());
    EXPECT_EQ(res.error(), ErrorCode::REPLICA_IS_NOT_READY);
    config.tag_filters.clear();
    config.priority_limit = 10;
    res = service->get_read_route("key1", config);
    ASSERT_TRUE(res.has_value());
    ASSERT_EQ(res->size(), 1u);
    EXPECT_EQ(res->front().client_id, client1);
    config.priority_limit = 11;
    res = service->get_read_route("key1", config);
    ASSERT_FALSE(res.has_value());
    EXPECT_EQ(res.error(), ErrorCode::REPLICA_IS_NOT_READY);
}

TEST_F(P2PMasterServiceTest, ReadRouteChoosesEligibleTierAndRechecksHealth) {
    auto service = create_service_();
    service->get_client_manager().stop();
    const auto client_id = GenerateUuid();
    auto high = make_p2p_segment_("high", 4096, {"skip"}, 10);
    auto low = make_p2p_segment_("low", 4096, {}, 5);
    register_p2p_client_(*service, client_id, {high, low});
    add_replica_helper_(*service, "key", 64, client_id, high.id);
    add_replica_helper_(*service, "key", 64, client_id, low.id);
    P2PReadRouteConfig config;
    config.tag_filters = {"skip"};
    auto route = service->get_read_route("key", config);
    ASSERT_TRUE(route.has_value());
    ASSERT_EQ(route->size(), 1u);
    EXPECT_EQ(route->front().segment_id, low.id);
    config.tag_filters.clear();
    route = service->get_read_route("key", config);
    ASSERT_TRUE(route.has_value());
    ASSERT_EQ(route->size(), 1u);
    EXPECT_EQ(route->front().segment_id, high.id);
    auto client = service->get_client_manager().get_client(client_id);
    ASSERT_NE(client, nullptr);
    client->health_state_.last_heartbeat =
        std::chrono::steady_clock::now() -
        std::chrono::seconds(client->disconnect_timeout_sec_ + 1);
    ASSERT_EQ(client->check_health().second, P2PClientStatus::DISCONNECTION);
    route = service->get_read_route("key", config);
    ASSERT_FALSE(route.has_value());
    EXPECT_EQ(route.error(), ErrorCode::REPLICA_IS_NOT_READY);
    ASSERT_EQ(client->heartbeat().second, P2PClientStatus::HEALTH);
    EXPECT_TRUE(service->get_read_route("key", config).has_value());
    EXPECT_EQ(service->remove_all(), 1);
}

TEST_F(P2PMasterServiceTest, FilterReplicasWithMaxCandidates) {
    auto service = create_service_();

    // Create 5 replicas across different clients
    std::vector<UUID> client_ids;
    for (int i = 0; i < 5; ++i) {
        auto seg = make_p2p_segment_("seg_" + std::to_string(i),
                                     DEFAULT_SEGMENT_SIZE, {}, i + 1);
        auto cid = GenerateUuid();
        register_p2p_client_(*service, cid, {seg},
                             "10.0.0." + std::to_string(i + 1), 50051 + i);
        add_replica_helper_(*service, "key1", 1024, cid, seg.id);
        client_ids.push_back(cid);
    }

    // Limit to 3 candidates — should return top 3 by priority
    P2PReadRouteConfig config;
    config.max_candidates = 3;
    config.priority_limit = 0;

    auto res = service->get_read_route("key1", config);
    ASSERT_TRUE(res.has_value());
    ASSERT_EQ(res->size(), 3u);
    for (size_t i = 0; i < res->size(); ++i) {
        EXPECT_EQ((*res)[i].client_id, client_ids[4 - i]);
    }
}

// A client holding the key on multiple segments (tiers) is aggregated into a
// single read route (representative = highest-priority segment).
TEST_F(P2PMasterServiceTest, GetReplicaListAggregatesPerClient) {
    auto service = create_service_();
    auto seg_hi = make_p2p_segment_("seg_hi", DEFAULT_SEGMENT_SIZE, {}, 10);
    auto seg_lo = make_p2p_segment_("seg_lo", DEFAULT_SEGMENT_SIZE, {}, 1);
    auto client_id = GenerateUuid();
    register_p2p_client_(*service, client_id, {seg_hi, seg_lo}, "10.0.0.1",
                         50051);
    add_replica_helper_(*service, "key1", 1024, client_id, seg_hi.id);
    add_replica_helper_(*service, "key1", 1024, client_id, seg_lo.id);

    auto res = service->get_read_route("key1");
    ASSERT_TRUE(res.has_value());
    // Two segment-replicas on the same client collapse to one route.
    EXPECT_EQ(1, res.value().size());
    EXPECT_EQ(client_id, res.value()[0].client_id);
    // Representative is the highest-priority segment.
    EXPECT_EQ(seg_hi.id, res.value()[0].segment_id);
}

// ============================================================
// ExistKey / Remove / RemoveAll Tests
// ============================================================

TEST_F(P2PMasterServiceTest, ExistKeyAndRemove) {
    auto service = create_service_();
    auto seg = make_p2p_segment_();
    auto client_id = GenerateUuid();
    register_p2p_client_(*service, client_id, {seg}, "127.0.0.1", 50051);
    add_replica_helper_(*service, "key1", 1024, client_id, seg.id);

    auto exist = service->exist_key("key1");
    ASSERT_TRUE(exist.has_value());
    EXPECT_TRUE(exist.value());

    auto not_exist = service->exist_key("non_existent");
    ASSERT_TRUE(not_exist.has_value());
    EXPECT_FALSE(not_exist.value());

    // Remove
    auto rm = service->remove("key1");
    ASSERT_TRUE(rm.has_value());

    auto exist2 = service->exist_key("key1");
    ASSERT_TRUE(exist2.has_value());
    EXPECT_FALSE(exist2.value());
}

TEST_F(P2PMasterServiceTest, RemoveAll) {
    auto service = create_service_();
    auto seg = make_p2p_segment_();
    auto client_id = GenerateUuid();
    register_p2p_client_(*service, client_id, {seg}, "127.0.0.1", 50051);

    for (int i = 0; i < 10; ++i) {
        add_replica_helper_(*service, "key_" + std::to_string(i), 1024,
                            client_id, seg.id);
    }

    EXPECT_EQ(10, service->get_key_count());

    long removed = service->remove_all();
    EXPECT_EQ(10, removed);
    EXPECT_EQ(0, service->get_key_count());
}

TEST_F(P2PMasterServiceTest, RemoveByRegexRemovesOnlyMatchingRoutes) {
    auto service = create_service_();
    auto segment = make_p2p_segment_();
    auto client_id = GenerateUuid();
    register_p2p_client_(*service, client_id, {segment});
    add_replica_helper_(*service, "prefix-a", 1024, client_id, segment.id);
    add_replica_helper_(*service, "prefix-b", 1024, client_id, segment.id);
    add_replica_helper_(*service, "other", 1024, client_id, segment.id);

    auto result = service->remove_by_regex("^prefix-");
    ASSERT_TRUE(result.has_value());
    EXPECT_EQ(*result, 2);
    EXPECT_FALSE(*service->exist_key("prefix-a"));
    EXPECT_FALSE(*service->exist_key("prefix-b"));
    EXPECT_TRUE(*service->exist_key("other"));
}

TEST_F(P2PMasterServiceTest, GetKeyCountEmpty) {
    auto service = create_service_();
    EXPECT_EQ(0u, service->get_key_count());
}

TEST_F(P2PMasterServiceTest, GetKeyCountsDistinctKeys) {
    auto service = create_service_();
    auto seg1 = make_p2p_segment_("seg1");
    auto seg2 = make_p2p_segment_("seg2");
    auto client_id = GenerateUuid();
    register_p2p_client_(*service, client_id, {seg1, seg2}, "127.0.0.1", 50051);

    // Two replicas of the same key on different segments count only once.
    add_replica_helper_(*service, "key1", 1024, client_id, seg1.id);
    add_replica_helper_(*service, "key1", 1024, client_id, seg2.id);
    add_replica_helper_(*service, "key2", 1024, client_id, seg1.id);

    EXPECT_EQ(2u, service->get_key_count());

    auto all_keys = service->get_all_keys();
    ASSERT_TRUE(all_keys.has_value());
    EXPECT_EQ(2u, all_keys.value().size());
}

// ============================================================
// MountSegment / UnmountSegment Tests
// ============================================================

TEST_F(P2PMasterServiceTest, MountUnmountSegment) {
    auto service = create_service_();
    auto seg = make_p2p_segment_();
    auto client_id = GenerateUuid();
    register_p2p_client_(*service, client_id, {}, "127.0.0.1", 50051);

    // Mount
    auto mount_res = service->mount_segment(seg, client_id);
    ASSERT_TRUE(mount_res.has_value());

    // Mount again — should succeed (idempotent)
    auto mount_res2 = service->mount_segment(seg, client_id);
    ASSERT_TRUE(mount_res2.has_value());

    // Unmount
    auto unmount_res = service->unmount_segment(seg.id, client_id);
    ASSERT_TRUE(unmount_res.has_value());

    // Unmount again — should succeed (idempotent)
    auto unmount_res2 = service->unmount_segment(seg.id, client_id);
    ASSERT_TRUE(unmount_res2.has_value());
}

// ============================================================
// Integration: Write Route → Add → Read → Remove cycle
// ============================================================

TEST_F(P2PMasterServiceTest, FullWriteReadCycle) {
    auto service = create_service_();
    auto seg = make_p2p_segment_("seg1", DEFAULT_SEGMENT_SIZE, {"memory"}, 5,
                                 MemoryType::DRAM);
    auto writer_id = GenerateUuid();
    auto reader_id = GenerateUuid();
    register_p2p_client_(*service, writer_id, {seg}, "10.0.0.1", 50051);
    register_p2p_client_(*service, reader_id, {}, "10.0.0.2", 50052);

    // Step 1: Get write route
    P2PGetWriteRouteRequest w_req;
    w_req.key = "data_001";
    w_req.client_id = reader_id;  // reader asks for write route
    w_req.object_size = 4096;
    w_req.config.max_candidates = 1;

    auto w_res = service->get_write_route(w_req);
    ASSERT_TRUE(w_res.has_value());
    EXPECT_EQ(1, w_res.value().size());

    auto& candidate = w_res.value()[0];
    EXPECT_EQ(writer_id, candidate.client_id);

    // Step 2: Add replica (simulate write completion). The route is
    // client-only; the client registers the concrete segment it actually wrote
    // (here seg.id).
    P2PPublishRouteRequest a_req;
    a_req.key = "data_001";
    a_req.object_size = 4096;
    a_req.client_id = candidate.client_id;
    a_req.segment_id = seg.id;
    auto a_res = service->publish_route(a_req);
    ASSERT_TRUE(a_res.has_value());

    // Step 3: Read — GetReadRoute
    auto r_res = service->get_read_route("data_001");
    ASSERT_TRUE(r_res.has_value());
    EXPECT_EQ(1, r_res.value().size());

    // Step 4: Remove
    P2PWithdrawRouteRequest rm_req;
    rm_req.key = "data_001";
    rm_req.client_id = candidate.client_id;
    rm_req.segment_id = seg.id;
    auto rm_res = service->withdraw_route(rm_req);
    ASSERT_TRUE(rm_res.has_value());

    // Verify gone
    auto r_res2 = service->get_read_route("data_001");
    EXPECT_FALSE(r_res2.has_value());
    EXPECT_EQ(ErrorCode::OBJECT_NOT_FOUND, r_res2.error());
}

// ============================================================
// Heartbeat service-state tests
// ============================================================

TEST_F(P2PMasterServiceTest, HeartbeatPublishesServiceReadiness) {
    auto service = create_service_();
    auto client_id = GenerateUuid();
    register_p2p_client_(*service, client_id, {make_p2p_segment_()},
                         "127.0.0.1", 50051, false);
    auto client = service->get_client_manager().get_client(client_id);
    ASSERT_NE(client, nullptr);
    EXPECT_EQ(client->get_service_state_(),
              P2PClientServiceState::INITIALIZING);
    for (auto state :
         {P2PClientServiceState::ONLINE, P2PClientServiceState::DEGRADED,
          P2PClientServiceState::LOCAL_ONLY, P2PClientServiceState::STOPPING,
          P2PClientServiceState::STOPPED, P2PClientServiceState::INITIALIZING,
          P2PClientServiceState::ONLINE}) {
        auto heartbeat = service->heartbeat(
            {.client_id = client_id, .service_state = state});
        ASSERT_TRUE(heartbeat.has_value());
        EXPECT_EQ(heartbeat->status, P2PClientStatus::HEALTH);
        EXPECT_EQ(client->get_service_state_(), state);
        EXPECT_EQ(client->is_ready(), state == P2PClientServiceState::ONLINE);
    }
    auto invalid = service->heartbeat(
        {.client_id = client_id,
         .service_state = static_cast<P2PClientServiceState>(99)});
    ASSERT_TRUE(invalid.has_value());
    // Preserve the current raw-state storage policy: an unknown report must
    // never be interpreted as ONLINE or make the client routable.
    EXPECT_EQ(client->get_service_state_(),
              static_cast<P2PClientServiceState>(99));
    EXPECT_FALSE(client->is_ready());
}

TEST_F(P2PMasterServiceTest, ServiceStateIsPreservedWhenLivenessExpires) {
    auto service = create_service_();
    service->get_client_manager().stop();
    const auto client_id = GenerateUuid();
    const auto segment = make_p2p_segment_();
    register_p2p_client_(*service, client_id, {segment});
    add_replica_helper_(*service, "expired-service", 64, client_id, segment.id);
    auto client = service->get_client_manager().get_client(client_id);
    ASSERT_NE(client, nullptr);
    client->health_state_.last_heartbeat =
        std::chrono::steady_clock::now() -
        std::chrono::seconds(client->crash_timeout_sec_ + 1);
    ASSERT_EQ(client->check_health().second, P2PClientStatus::CRASHED);
    EXPECT_EQ(client->get_service_state_(), P2PClientServiceState::ONLINE);

    // Even a valid ONLINE report must not overwrite Master's CRASHED judgement.
    auto heartbeat =
        service->heartbeat({.client_id = client_id,
                            .service_state = P2PClientServiceState::ONLINE});
    ASSERT_TRUE(heartbeat.has_value());
    EXPECT_EQ(heartbeat->status, P2PClientStatus::CRASHED);
    EXPECT_EQ(client->get_service_state_(), P2PClientServiceState::ONLINE);
    EXPECT_TRUE(client->is_ready());
    EXPECT_FALSE(client->is_health());
    EXPECT_FALSE(service->get_read_route("expired-service").has_value());
    auto regex = service->get_read_route_by_regex("^expired-service$");
    ASSERT_TRUE(regex.has_value());
    EXPECT_TRUE(regex->empty());
    EXPECT_FALSE(service->query_ip(client_id).has_value());
    P2PGetWriteRouteRequest request;
    request.client_id = GenerateUuid();
    request.key = "new-key";
    request.object_size = 64;
    EXPECT_FALSE(service->get_write_route(request).has_value());
}

TEST_F(P2PMasterServiceTest, UnreadyClientIsHiddenFromAllRouteQueries) {
    auto service = create_service_();
    auto segment = make_p2p_segment_();
    const auto cold = GenerateUuid();
    register_p2p_client_(*service, cold, {segment}, "127.0.0.1", 50051, false);
    // Metadata may be restored or arrive before the readiness confirmation.
    add_replica_helper_(*service, "ready-gate", 64, cold, segment.id);

    P2PHeartbeatRequest heartbeat{.client_id = cold};
    auto hb = service->heartbeat(heartbeat);
    ASSERT_TRUE(hb.has_value());
    EXPECT_EQ(hb->status, P2PClientStatus::HEALTH);
    auto read = service->get_read_route("ready-gate");
    ASSERT_FALSE(read.has_value());
    EXPECT_EQ(read.error(), ErrorCode::REPLICA_IS_NOT_READY);
    auto regex = service->get_read_route_by_regex("^ready-gate$");
    ASSERT_TRUE(regex.has_value());
    EXPECT_TRUE(regex->empty());
    auto ip = service->query_ip(cold);
    ASSERT_FALSE(ip.has_value());
    EXPECT_EQ(ip.error(), ErrorCode::REPLICA_IS_NOT_READY);
    auto ips = service->batch_query_ip({cold});
    ASSERT_TRUE(ips.has_value());
    EXPECT_TRUE(ips->empty());

    P2PGetWriteRouteRequest request;
    request.client_id = GenerateUuid();
    request.key = "new-ready-gate";
    request.object_size = 64;
    auto write = service->get_write_route(request);
    ASSERT_FALSE(write.has_value());
    EXPECT_EQ(write.error(), ErrorCode::NO_AVAILABLE_CANDIDATE);
    P2PBatchGetWriteRouteRequest batch;
    batch.client_id = request.client_id;
    batch.keys = {"new-ready-gate", "another-key"};
    batch.object_sizes = {64, 64};
    auto writes = service->batch_get_write_route(batch);
    ASSERT_EQ(writes.responses.size(), 2);
    EXPECT_TRUE(writes.responses[0].empty());
    EXPECT_TRUE(writes.responses[1].empty());
    EXPECT_EQ(writes.error_codes[0], ErrorCode::NO_AVAILABLE_CANDIDATE);
    EXPECT_EQ(writes.error_codes[1], ErrorCode::NO_AVAILABLE_CANDIDATE);

    const auto warm = GenerateUuid();
    auto warm_segment = make_p2p_segment_();
    register_p2p_client_(*service, warm, {warm_segment});
    add_replica_helper_(*service, "ready-gate", 64, warm, warm_segment.id);
    read = service->get_read_route("ready-gate");
    ASSERT_TRUE(read.has_value());
    ASSERT_EQ(read->size(), 1);
    EXPECT_EQ(read->front().client_id, warm);
    write = service->get_write_route(request);
    ASSERT_TRUE(write.has_value());
    ASSERT_EQ(write->size(), 1);
    EXPECT_EQ(write->front().client_id, warm);
    ips = service->batch_query_ip({cold, warm});
    ASSERT_TRUE(ips.has_value());
    ASSERT_EQ(ips->size(), 1);
    EXPECT_TRUE(ips->contains(warm));

    ASSERT_TRUE(
        service
            ->heartbeat({.client_id = cold,
                         .service_state = P2PClientServiceState::ONLINE})
            .has_value());
    // Filtering must not erase the stored location while it is unready.
    read = service->get_read_route("ready-gate");
    ASSERT_TRUE(read.has_value());
    EXPECT_EQ(read->size(), 2);
    write = service->get_write_route(request);
    ASSERT_TRUE(write.has_value());
    EXPECT_EQ(write->size(), 2);
    regex = service->get_read_route_by_regex("^ready-gate$");
    ASSERT_TRUE(regex.has_value());
    ASSERT_TRUE(regex->contains("ready-gate"));
    EXPECT_EQ(regex->at("ready-gate").size(), 2);
    EXPECT_TRUE(service->query_ip(cold).has_value());
    heartbeat.service_state = P2PClientServiceState::ONLINE;
    hb = service->heartbeat(heartbeat);
    ASSERT_TRUE(hb.has_value());

    P2PRegisterClientRequest duplicate{.client_id = cold,
                                       .segments = {segment},
                                       .ip_address = "127.0.0.1",
                                       .rpc_port = 50051};
    ASSERT_TRUE(service->register_client(duplicate).has_value());
    EXPECT_TRUE(service->get_client_manager().get_client(cold)->is_ready());
    ASSERT_TRUE(service->unregister_client(cold).has_value());
    ASSERT_TRUE(service->register_client(duplicate).has_value());
    EXPECT_FALSE(service->get_client_manager().get_client(cold)->is_ready());
}

TEST_F(P2PMasterServiceTest, HeartbeatDoesNotRegisterUnknownClient) {
    auto service = create_service_();
    auto result =
        service->heartbeat({.client_id = GenerateUuid(),
                            .service_state = P2PClientServiceState::ONLINE});
    ASSERT_TRUE(result.has_value());
    EXPECT_EQ(result->status, P2PClientStatus::UNDEFINED);
    EXPECT_TRUE(service->get_client_manager().get_all_clients().empty());
}

TEST_F(P2PMasterServiceTest, ReadyHeartbeatsAreIdempotent) {
    auto service = create_service_();
    auto seg = make_p2p_segment_();
    auto client_id = GenerateUuid();
    register_p2p_client_(*service, client_id, {seg}, "127.0.0.1", 50051, false);

    // Call twice — should succeed both times
    EXPECT_TRUE(
        service
            ->heartbeat({.client_id = client_id,
                         .service_state = P2PClientServiceState::ONLINE})
            .has_value());
    EXPECT_TRUE(
        service
            ->heartbeat({.client_id = client_id,
                         .service_state = P2PClientServiceState::ONLINE})
            .has_value());

    auto p2p_client = service->client_manager_->get_client(client_id);
    EXPECT_TRUE(p2p_client->is_ready());
}

}  // namespace mooncake::test
