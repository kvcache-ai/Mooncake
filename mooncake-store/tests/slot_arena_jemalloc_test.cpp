#include "allocator_status.h"
#include "metadata/object_route.h"
#include "object_test_helpers.h"

#include <algorithm>
#include <cstddef>
#include <memory>
#include <optional>
#include <string>
#include <thread>

#include <gtest/gtest.h>

namespace mooncake {
namespace {

using route::ObjectRoute;
using test::ObjectRouteTestPeer;
using test::PublishObject;

std::optional<unsigned> LookupArena(const void* ptr) {
    unsigned arena = 0;
    size_t sz = sizeof(arena);
    void* p = const_cast<void*>(ptr);
    if (mallctl("arenas.lookup", &arena, &sz, &p, sizeof(p)) != 0) {
        return std::nullopt;
    }
    return arena;
}

bool IsSlotArena(unsigned arena) {
    return std::find(detail::g_slot_arenas.begin(), detail::g_slot_arenas.end(),
                     arena) != detail::g_slot_arenas.end();
}

TEST(SlotArenaJemallocTest, CrossThreadLifecycleAndPostTlsFallback) {
    InstallSlotArenas();
    ASSERT_EQ(g_slot_arena_hooks.load(std::memory_order_acquire),
              &detail::kJemallocSlotHooks);

    const auto arenas_before = detail::g_slot_arenas;
    InstallSlotArenas();
    EXPECT_EQ(detail::g_slot_arenas, arenas_before);

    // Publish from a worker thread (creates per-thread tcache), let the worker
    // exit (destroys its tcache), verify every slot node landed in one of the
    // dedicated slot arenas, then tear down from the main thread (cross-thread
    // free) and verify ordinary default-arena allocations remain isolated.
    constexpr size_t kKeys = 16;
    ObjectRoute route;
    bool worker_has_tcache = false;
    unsigned worker_arena = 0;
    std::thread([&] {
        for (size_t i = 0; i < kKeys; ++i) {
            ASSERT_NE(PublishObject(route, "cross-thread-" + std::to_string(i)),
                      0u);
        }
        const auto& st = detail::GetSlotThreadState();
        worker_has_tcache = st.has_tcache;
        worker_arena = st.arena;
    }).join();

    EXPECT_TRUE(worker_has_tcache);
    EXPECT_TRUE(IsSlotArena(worker_arena));

    for (size_t i = 0; i < kKeys; ++i) {
        auto slot = ObjectRouteTestPeer::SlotRef(
            route, "cross-thread-" + std::to_string(i));
        ASSERT_TRUE(slot);
        const auto arena = LookupArena(slot.get());
        ASSERT_TRUE(arena.has_value());
        EXPECT_EQ(*arena, worker_arena);
    }

    for (size_t i = 0; i < kKeys; ++i) {
        auto guard = route.Write("cross-thread-" + std::to_string(i));
        ASSERT_TRUE(guard);
        guard->TearDown();
    }
    EXPECT_EQ(ObjectRouteTestPeer::SlotCount(route), 0u);

    auto default_slot = std::make_unique<route::KeySlot>();
    const auto default_arena = LookupArena(default_slot.get());
    ASSERT_TRUE(default_arena.has_value());
    EXPECT_FALSE(IsSlotArena(*default_arena));

    // Post-TLS-destruction fallback: construct a thread_local holder before
    // GetSlotThreadState() so ~SlotThreadState() runs first on thread exit
    // (setting g_slot_tls_destroyed and destroying the tcache), and the
    // holder's destructor exercises both JemallocSlotAlloc and JemallocSlotFree
    // via MALLOCX_TCACHE_NONE.
    bool saw_tls_destroyed = false;
    std::optional<unsigned> fallback_arena;
    struct PostTlsHolder {
        std::optional<ObjectRoute> route;
        bool* saw_destroyed{nullptr};
        std::optional<unsigned>* arena_out{nullptr};

        ~PostTlsHolder() {
            if (!route) {
                return;
            }
            *saw_destroyed = detail::g_slot_tls_destroyed;
            if (PublishObject(*route, "post-tls-alloc") != 0u) {
                if (auto slot = ObjectRouteTestPeer::SlotRef(
                        *route, "post-tls-alloc")) {
                    *arena_out = LookupArena(slot.get());
                }
            }
            route.reset();
        }
    };

    std::thread([&] {
        thread_local PostTlsHolder holder;
        holder.saw_destroyed = &saw_tls_destroyed;
        holder.arena_out = &fallback_arena;
        holder.route.emplace();
        ASSERT_NE(PublishObject(*holder.route, "pre-tls-exit"), 0u);
    }).join();

    EXPECT_TRUE(saw_tls_destroyed);
    ASSERT_TRUE(fallback_arena.has_value());
    EXPECT_EQ(*fallback_arena, detail::g_slot_arenas[0]);
}

}  // namespace
}  // namespace mooncake
