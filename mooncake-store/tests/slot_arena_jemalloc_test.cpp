#include "allocator_status.h"
#include "metadata/object_route.h"
#include "object_test_helpers.h"

#include <algorithm>
#include <atomic>
#include <cstddef>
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
    // free).
    constexpr size_t kKeys = 64;
    ObjectRoute route;
    std::atomic<bool> worker_has_tcache{false};
    std::atomic<unsigned> worker_arena{0};
    std::thread([&] {
        for (size_t i = 0; i < kKeys; ++i) {
            ASSERT_NE(PublishObject(route, "cross-thread-" + std::to_string(i)),
                      0u);
        }
        const auto& st = detail::GetSlotThreadState();
        worker_has_tcache.store(st.has_tcache, std::memory_order_relaxed);
        worker_arena.store(st.arena, std::memory_order_relaxed);
    }).join();

    EXPECT_TRUE(worker_has_tcache.load(std::memory_order_relaxed));
    EXPECT_TRUE(IsSlotArena(worker_arena.load(std::memory_order_relaxed)));

    void* default_alloc = ::operator new(sizeof(route::KeySlot));
    const auto default_arena = LookupArena(default_alloc);
    ASSERT_TRUE(default_arena.has_value());
    EXPECT_FALSE(IsSlotArena(*default_arena));
    ::operator delete(default_alloc);

    for (size_t i = 0; i < kKeys; ++i) {
        const std::string key = "cross-thread-" + std::to_string(i);
        auto slot = ObjectRouteTestPeer::SlotRef(route, key);
        ASSERT_TRUE(slot);
        const auto arena = LookupArena(slot.get());
        ASSERT_TRUE(arena.has_value());
        EXPECT_TRUE(IsSlotArena(*arena));
        EXPECT_EQ(*arena, worker_arena.load(std::memory_order_relaxed));
    }

    for (size_t i = 0; i < kKeys; ++i) {
        auto guard = route.Write("cross-thread-" + std::to_string(i));
        ASSERT_TRUE(guard);
        guard->TearDown();
    }
    EXPECT_EQ(ObjectRouteTestPeer::SlotCount(route), 0u);

    // Post-TLS-destruction fallback: construct a thread_local holder before
    // GetSlotThreadState() so ~SlotThreadState() runs first on thread exit
    // (setting g_slot_tls_destroyed and destroying the tcache), and the
    // holder's destructor exercises both JemallocSlotAlloc and JemallocSlotFree
    // via the MALLOCX_TCACHE_NONE fallback.
    std::atomic<bool> saw_tls_destroyed{false};
    std::atomic<bool> fallback_lookup_ok{false};
    std::atomic<unsigned> fallback_arena{0};
    struct PostTlsHolder {
        std::optional<ObjectRoute> route;
        std::atomic<bool>* saw_destroyed{nullptr};
        std::atomic<bool>* lookup_ok{nullptr};
        std::atomic<unsigned>* arena_out{nullptr};

        ~PostTlsHolder() {
            if (!route) {
                return;
            }
            saw_destroyed->store(detail::g_slot_tls_destroyed,
                                 std::memory_order_relaxed);
            if (PublishObject(*route, "post-tls-alloc") != 0u) {
                auto slot =
                    ObjectRouteTestPeer::SlotRef(*route, "post-tls-alloc");
                if (slot) {
                    if (auto arena = LookupArena(slot.get())) {
                        arena_out->store(*arena, std::memory_order_relaxed);
                        lookup_ok->store(true, std::memory_order_relaxed);
                    }
                }
            }
            route.reset();
        }
    };

    std::thread([&] {
        thread_local PostTlsHolder holder;
        holder.saw_destroyed = &saw_tls_destroyed;
        holder.lookup_ok = &fallback_lookup_ok;
        holder.arena_out = &fallback_arena;
        holder.route.emplace();
        ASSERT_NE(PublishObject(*holder.route, "pre-tls-exit"), 0u);
    }).join();

    EXPECT_TRUE(saw_tls_destroyed.load(std::memory_order_relaxed));
    ASSERT_TRUE(fallback_lookup_ok.load(std::memory_order_relaxed));
    EXPECT_EQ(fallback_arena.load(std::memory_order_relaxed),
              detail::g_slot_arenas[0]);
}

}  // namespace
}  // namespace mooncake
