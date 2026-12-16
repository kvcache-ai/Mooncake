#include <gtest/gtest.h>

#include "control_plane/control_types.h"
#include "control_plane/host_identity.h"

namespace mooncake {
namespace {

TEST(PgHostIdentityTest, OverrideTakesPrecedence) {
    EXPECT_EQ(makePGHostId("node-a", "boot-a", "container-a"),
              "override:node-a");
    EXPECT_EQ(makePGHostId("node-a", {}, {}), "override:node-a");
}

TEST(PgHostIdentityTest, DistinguishesBootsAndHostnames) {
    const auto id = makePGHostId({}, "boot-a", "container-a");
    EXPECT_EQ(id, "boot:boot-a:container-a");
    EXPECT_NE(id, makePGHostId({}, "boot-b", "container-a"));
    EXPECT_NE(id, makePGHostId({}, "boot-a", "container-b"));
}

TEST(PgHostIdentityTest, MissingIdentityIsEmpty) {
    EXPECT_TRUE(makePGHostId({}, {}, "container-a").empty());
    EXPECT_TRUE(makePGHostId({}, "boot-a", {}).empty());
}

TEST(PgLLPeerScopeTest, RequiresDirectAccessAndNativeAtomics) {
    for (const bool direct : {false, true}) {
        for (const bool atomics : {false, true}) {
            const DeviceTransferRouteInfo route{
                .reachable = true,
                .directly_addressable = direct,
                .native_atomics = atomics,
            };
            EXPECT_EQ(route.supportsDirectLl(), direct && atomics);
        }
    }
}

}  // namespace
}  // namespace mooncake


#include "control_plane/hierarchical_oneshot_ring_topology.h"

namespace mooncake {
namespace {

TEST(PgHierarchicalTopologyTest, ReelectsLeaderAndChecksRingRoutes) {
    DeviceTransferSnapshot snapshot;
    snapshot.endpoints.resize(8);
    snapshot.endpoints[1].emplace().host_id = "a";
    snapshot.endpoints[3].emplace().host_id = "b";
    snapshot.endpoints[5].emplace().host_id = "a";
    snapshot.endpoints[7].emplace().host_id = "c";
    std::vector routes(8, std::vector<DeviceTransferRouteInfo>(8));
    for (auto& row : routes) {
        for (auto& route : row) route.reachable = true;
    }
    for (auto [from, to] : {std::pair{1, 5}, std::pair{5, 1}}) {
        routes[from][to].directly_addressable = true;
        routes[from][to].native_atomics = true;
    }

    const std::vector<GlobalRank> active{1, 3, 5, 7};
    auto plan = planHierarchicalOneShotRing(active, snapshot, routes);
    ASSERT_TRUE(plan);
    EXPECT_EQ(plan->nodes,
              (std::vector<std::vector<size_t>>{{0, 2}, {1}, {3}}));

    const std::vector<GlobalRank> survivors{3, 5, 7};
    plan = planHierarchicalOneShotRing(survivors, snapshot, routes);
    ASSERT_TRUE(plan);
    EXPECT_EQ(plan->nodes, (std::vector<std::vector<size_t>>{{0}, {1}, {2}}));

    routes[5][7].reachable = false;
    EXPECT_FALSE(planHierarchicalOneShotRing(survivors, snapshot, routes));
    const std::vector<GlobalRank> single_host{1, 5};
    EXPECT_FALSE(planHierarchicalOneShotRing(single_host, snapshot, routes));
    EXPECT_TRUE(planHierarchicalOneShotRing(single_host, snapshot, routes, true));
}

}  // namespace
}  // namespace mooncake
