// Copyright 2026 KVCache.AI

#include "transport/ascend_transport/ascend_direct_transport/local_memory_routing.h"

#include <gtest/gtest.h>

#include <atomic>
#include <thread>

namespace mooncake {
namespace {

TEST(AscendLocalMemoryRoutingTest, HostStagingUsesNonzeroRegistrationEngine) {
    AscendLocalMemoryRouting routes;
    routes.Add(0x1000, 0x1000, {3}, 3);
    int queries = 0;
    EXPECT_EQ(routes.Resolve(0x1080, 512,
                             [&] {
                                 ++queries;
                                 return -1;
                             }),
              3);
    EXPECT_EQ(queries, 0);
}

TEST(AscendLocalMemoryRoutingTest, RegistrationOverridesWrongCallerContext) {
    AscendLocalMemoryRouting routes;
    routes.Add(0x1000, 0x1000, {3}, 3);
    EXPECT_EQ(routes.Resolve(0x1100, 512, [] { return 0; }), 3);
}

TEST(AscendLocalMemoryRoutingTest, OneBatchCanUseDifferentLocalEngines) {
    AscendLocalMemoryRouting routes;
    routes.Add(0x1000, 0x1000, {3}, 3);
    routes.Add(0x4000, 0x1000, {1}, 1);
    EXPECT_EQ(routes.Resolve(0x1100, 512, [] { return -1; }), 3);
    EXPECT_EQ(routes.Resolve(0x4100, 512, [] { return -1; }), 1);
}

TEST(AscendLocalMemoryRoutingTest, AllEngineRegistrationPreservesCallerChoice) {
    AscendLocalMemoryRouting routes;
    routes.Add(0x1000, 0x1000, {0, 1, 2, 3}, 2);
    EXPECT_EQ(routes.Resolve(0x1100, 512, [] { return 3; }), 3);
    EXPECT_EQ(routes.Resolve(0x1100, 512, [] { return -1; }), 2);
    EXPECT_EQ(routes.Resolve(0x1100, 512, [] { return 16; }), 2);
}

TEST(AscendLocalMemoryRoutingTest, PoolRouteWorksWithoutDirectMemHandle) {
    AscendLocalMemoryRouting routes;
    routes.Add(0x1000, 0x1000, {0, 1, 2, 3}, 3);
    EXPECT_EQ(routes.Resolve(0x1100, 512, [] { return -1; }), 3);
    EXPECT_EQ(routes.Resolve(0x1100, 512, [] { return 1; }), 1);
}

TEST(AscendLocalMemoryRoutingTest, UnknownBufferPreservesLegacyContract) {
    AscendLocalMemoryRouting routes;
    EXPECT_EQ(routes.Resolve(0x1000, 512, [] { return 2; }), 2);
    EXPECT_EQ(routes.Resolve(0x1000, 512, [] { return -1; }), -1);
}

TEST(AscendLocalMemoryRoutingTest, RejectsTransfersCrossingRegistrationBounds) {
    AscendLocalMemoryRouting routes;
    routes.Add(0x1000, 0x1000, {3}, 3);
    routes.Add(0x2000, 0x1000, {1}, 1);
    int queries = 0;
    auto current = [&] {
        ++queries;
        return 0;
    };
    EXPECT_EQ(routes.Resolve(0x1f00, 512, current), -1);
    EXPECT_EQ(routes.Resolve(0x0f00, 512, current), -1);
    EXPECT_EQ(routes.Resolve(0x1000, 0x1000, current), 3);
    EXPECT_EQ(queries, 0);
}

TEST(AscendLocalMemoryRoutingTest, RejectsEmptyAndOverflowingRanges) {
    AscendLocalMemoryRouting routes;
    int queries = 0;
    auto current = [&] {
        ++queries;
        return 0;
    };
    EXPECT_EQ(routes.Resolve(0x1000, 0, current), -1);
    EXPECT_EQ(routes.Resolve(UINTPTR_MAX - 8, 16, current), -1);
    EXPECT_EQ(queries, 0);
}

TEST(AscendLocalMemoryRoutingTest, NestedRegistrationDoesNotHideOuterRange) {
    AscendLocalMemoryRouting routes;
    routes.Add(0x1000, 0x3000, {3}, 3);
    routes.Add(0x2000, 0x100, {1}, 1);
    EXPECT_EQ(routes.Resolve(0x2080, 128, [] { return -1; }), 1);
    EXPECT_EQ(routes.Resolve(0x2080, 512, [] { return -1; }), 3);
}

TEST(AscendLocalMemoryRoutingTest,
     PartialUnregisterCannotSelectRetainedHandles) {
    AscendLocalMemoryRouting routes;
    routes.Add(0x1000, 0x1000, {1, 3}, 3);
    routes.Disable(0x1000);
    EXPECT_EQ(routes.Resolve(0x1100, 512, [] { return 1; }), -1);
    routes.Remove(0x1000);
    EXPECT_EQ(routes.Resolve(0x1100, 512, [] { return -1; }), -1);
}

TEST(AscendLocalMemoryRoutingTest, ReRegisterChangesOwnerAndLength) {
    AscendLocalMemoryRouting routes;
    routes.Add(0x1000, 0x1000, {3}, 3);
    routes.Disable(0x1000);
    routes.Add(0x1000, 0x800, {2}, 2);
    EXPECT_EQ(routes.Resolve(0x1100, 512, [] { return -1; }), 2);
    EXPECT_EQ(routes.Resolve(0x1700, 512, [] { return 0; }), -1);
}

TEST(AscendLocalMemoryRoutingTest, ConcurrentWorkersRouteIndependently) {
    AscendLocalMemoryRouting routes;
    routes.Add(0x1000, 0x1000, {3}, 3);
    routes.Add(0x4000, 0x1000, {1}, 1);
    std::atomic<bool> correct{true};
    auto run = [&](uintptr_t address, int engine) {
        for (int i = 0; i < 1000; ++i) {
            if (routes.Resolve(address, 512, [] { return -1; }) != engine) {
                correct.store(false);
            }
        }
    };
    std::thread first(run, 0x1100, 3);
    std::thread second(run, 0x4100, 1);
    first.join();
    second.join();
    EXPECT_TRUE(correct.load());
}

}  // namespace
}  // namespace mooncake
