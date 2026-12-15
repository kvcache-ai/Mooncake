// object_test_helpers.h
//
// Builders shared by the per-object metadata suites.

#pragma once

#include <chrono>
#include <cstddef>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "object_metadata.h"
#include "metadata/object_route.h"

namespace mooncake {
namespace test {

// Publishes a minimal 128 B, replica-less envelope under the key `guard` holds,
// which holds no object, and returns its generation. These suites exercise the
// object model, not replica validity, so nothing here sets a real replica. The
// write time is fixed rather than read from the clock so a suite that ages a
// lease cannot pick up a moving value.
inline route::Generation PublishEnvelope(const route::WriteGuard& guard,
                                         const std::string& group_id = {}) {
    const auto write_time =
        std::chrono::system_clock::time_point(std::chrono::seconds(1));
    return guard.Publish(UUID{1, 2}, write_time, 128, std::vector<Replica>{},
                         std::nullopt, false, ObjectDataType::UNKNOWN,
                         group_id);
}

// Publishes that envelope under `key` and returns its generation, or 0 when
// the key already holds an object (the route never hands out generation 0).
inline route::Generation PublishObject(route::ObjectRoute& route,
                                       const std::string& key,
                                       const std::string& group_id = {}) {
    auto guard = route.WriteKey(key);
    if (guard.has_object()) {
        return 0;
    }
    return PublishEnvelope(guard, group_id);
}

// Reaches beneath the route's public surface: for the route's own suite,
// which counts slots and keeps one referenced, and for fixtures that need a
// restored route's state, such as a group table that starts empty.
struct ObjectRouteTestPeer {
    // Every slot in the stripes, whether or not it holds an object.
    static size_t SlotCount(const route::ObjectRoute& route) {
        size_t count = 0;
        for (const auto& stripe : route.stripes_) {
            std::shared_lock<std::shared_mutex> lock(stripe.lock);
            count += stripe.slots.size();
        }
        return count;
    }

    // The stripe `key` is filed in, for tests that need two keys visited in
    // a known order.
    static size_t StripeIndex(std::string_view key) {
        return route::ObjectRoute::StripeIndex(key);
    }

    // The bucket count of one stripe's map.
    static size_t StripeBucketCount(const route::ObjectRoute& route,
                                    size_t stripe_idx) {
        const route::Stripe& stripe = route.stripes_[stripe_idx];
        std::shared_lock<std::shared_mutex> lock(stripe.lock);
        return stripe.slots.bucket_count();
    }

    // Active split count (number of currently split buckets) of one stripe.
    static size_t StripeSplitCount(const route::ObjectRoute& route,
                                   size_t stripe_idx) {
        const route::Stripe& stripe = route.stripes_[stripe_idx];
        std::shared_lock<std::shared_mutex> lock(stripe.lock);
        return stripe.slots.split_count();
    }

    // Per-stripe growth threshold numerator (out of SlotMap::kLoadDenom).
    static uint16_t StripeGrowLoadNum(const route::ObjectRoute& route,
                                      size_t stripe_idx) {
        return route.stripes_[stripe_idx].slots.grow_load_num();
    }

    // Per-stripe shrink threshold numerator (out of SlotMap::kLoadDenom).
    static uint16_t StripeShrinkLoadNum(const route::ObjectRoute& route,
                                        size_t stripe_idx) {
        return route.stripes_[stripe_idx].slots.shrink_load_num();
    }

    // Arms a stripe's grow OOM backoff counter (for testing grow/shrink
    // backoff isolation).
    static void SetStripeGrowBackoff(route::ObjectRoute& route,
                                     size_t stripe_idx, uint8_t value) {
        route::Stripe& stripe = route.stripes_[stripe_idx];
        std::unique_lock<std::shared_mutex> lock(stripe.lock);
        stripe.grow_backoff = value;
    }

    // Returns {non_empty_buckets, max_chain_len} for one stripe to verify hash
    // mixing prevents stripe-bit correlation collisions.
    static std::pair<size_t, size_t> StripeBucketStats(
        const route::ObjectRoute& route, size_t stripe_idx) {
        const route::Stripe& stripe = route.stripes_[stripe_idx];
        std::shared_lock<std::shared_mutex> lock(stripe.lock);
        const size_t bc = stripe.slots.bucket_count();
        size_t non_empty = 0;
        size_t max_chain = 0;
        for (size_t b = 0; b < bc; ++b) {
            const size_t len = stripe.slots.bucket_size(b);
            if (len > 0) {
                ++non_empty;
                if (len > max_chain) {
                    max_chain = len;
                }
            }
        }
        return {non_empty, max_chain};
    }

    // A handle on `key`'s slot, empty when the route has none. Holding it
    // keeps an empty slot in the map.
    static route::SlotHandle SlotRef(const route::ObjectRoute& route,
                                     std::string_view key) {
        return route.FindSlot(key);
    }

    // Whether `key`'s lock could be taken exclusively right now; a key the
    // route has no slot for is free.
    static bool KeyLockFree(const route::ObjectRoute& route,
                            std::string_view key) {
        const route::SlotHandle slot = route.FindSlot(key);
        if (!slot) {
            return true;
        }
        std::unique_lock<std::shared_mutex> lock(slot->mutex_,
                                                 std::try_to_lock);
        return lock.owns_lock();
    }

    // `key`'s stripe locked exclusively, as a release that drops a slot holds
    // it.
    static std::unique_lock<std::shared_mutex> LockStripe(
        const route::ObjectRoute& route, std::string_view key) {
        return std::unique_lock<std::shared_mutex>(route.StripeOf(key).lock);
    }

    // A handle on `key`'s slot made under a stripe lock the caller already
    // holds, as a lookup does.
    static route::SlotHandle SlotRefLocked(const route::ObjectRoute& route,
                                           std::string_view key) {
        route::Stripe& stripe = route.StripeOf(key);
        const auto it = stripe.slots.find(key);
        return it == stripe.slots.end() ? route::SlotHandle()
                                        : route::SlotHandle(stripe, it.node());
    }

    // Drops every grouped object's membership from the group index, leaving
    // the objects (and the leases their metadata holds) as they are: the
    // state a restore starts from before RebuildGroupState(). The slots are
    // gathered under the stripe locks and locked only after those are let go,
    // since nothing waits for a slot lock while holding a stripe.
    static void DropGroupMemberships(route::ObjectRoute& route) {
        std::vector<route::SlotHandle> slots;
        for (auto& stripe : route.stripes_) {
            std::shared_lock<std::shared_mutex> lock(stripe.lock);
            for (auto it = stripe.slots.begin(); it != stripe.slots.end();
                 ++it) {
                slots.emplace_back(stripe, it.node());
            }
        }
        for (const auto& slot : slots) {
            std::unique_lock<std::shared_mutex> lock(slot->mutex_);
            if (!slot->record_.has_value()) {
                continue;
            }
            const std::string& group_id = slot->record_->metadata.group_id;
            if (!group_id.empty()) {
                (void)route.groups_.RemoveMember(group_id, slot->key());
            }
        }
    }
};

}  // namespace test
}  // namespace mooncake
