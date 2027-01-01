// Tests for BlockRegistry, the cross-tiler key-identity layer.
//
// The registry owns identity and nothing else: it stores weak references only,
// hands out one canonical handle per live key, and mints a brand new identity
// once the previous one has been retired. The cases below pin exactly the
// identity invariants -- canonical reuse, fresh
// identity after retire, automatic removal when the last strong handle dies,
// idempotent presence hints, and the pointer-identity check that keeps a late
// destructor from evicting a re-created registration.

#include "client/data_manager/block_registry.h"

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <optional>
#include <ostream>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/types.h"

namespace mooncake {

// Declared in mooncake (not in the anonymous namespace below) so that gtest's
// ADL finds it; otherwise every id mismatch is reported as a byte dump.
void PrintTo(const RegistrationId& id, std::ostream* os) {
    *os << "{shard=" << id.registry_shard << " seq=" << id.shard_sequence
        << "}";
}

namespace {

BlockRegistrationHandle MustRegister(const BlockRegistry& registry,
                                     std::string_view key) {
    auto result = registry.register_block(key);
    if (!result.has_value()) {
        ADD_FAILURE() << "Register(" << key << ") failed: " << result.error();
        return BlockRegistrationHandle{};
    }
    return std::move(result.value());
}

// Retirement is only legal under this key's serialization point, so every
// test that kills a registration goes through the guard.
void RetireUnderGuard(const BlockRegistrationHandle& handle) {
    auto guard = handle.lock_mutation();
    ASSERT_TRUE(guard.owns_lock());
    handle.retire(guard);
}

// Releases every worker at once so the racing window is as wide as possible.
class StartGate {
   public:
    void wait() const {
        while (!open_.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
    }

    void open() { open_.store(true, std::memory_order_release); }

   private:
    std::atomic<bool> open_{false};
};

class BlockRegistryTest : public ::testing::Test {
   protected:
    static void SetUpTestSuite() {
        static std::once_flag logging_once;
        std::call_once(logging_once, [] {
            google::InitGoogleLogging("BlockRegistryTest");
            FLAGS_logtostderr = 1;
        });
    }

    BlockRegistry registry_{BlockRegistryConfig{}};
};

TEST_F(BlockRegistryTest, RegisterReusesTheLiveRegistrationForTheSameKey) {
    auto first = MustRegister(registry_, "key-alpha");
    auto second = MustRegister(registry_, "key-alpha");

    // Dedup is what makes the registration canonical: two tilers registering
    // the same key must end up coordinating through one identity.
    EXPECT_EQ(first.id(), second.id());
    EXPECT_EQ(first.identity_ptr(), second.identity_ptr());
    EXPECT_EQ(first.key(), "key-alpha");
    EXPECT_EQ(second.key(), "key-alpha");
    EXPECT_FALSE(first.is_retired());
    EXPECT_EQ(registry_.size_for_test(), 1u);
}

TEST_F(BlockRegistryTest, RegisterMintsAFreshIdentityForEachUnknownKey) {
    // One shard makes the minting order observable without depending on where
    // the string hash sends each key.
    BlockRegistry registry{BlockRegistryConfig{.shard_count = 1}};

    std::vector<BlockRegistrationHandle> handles;
    for (int i = 0; i < 4; ++i) {
        handles.push_back(MustRegister(registry, "key-" + std::to_string(i)));
    }

    std::unordered_set<RegistrationId, RegistrationIdHash> ids;
    uint64_t previous_sequence = 0;
    for (const auto& handle : handles) {
        // A minted id must never look like the default one an empty handle
        // reports, or a stale command could pass a staleness check by luck.
        EXPECT_NE(handle.id(), RegistrationId{});
        EXPECT_EQ(handle.id().registry_shard, 0u);
        EXPECT_GT(handle.id().shard_sequence, previous_sequence);
        previous_sequence = handle.id().shard_sequence;
        EXPECT_TRUE(ids.insert(handle.id()).second);
    }
    EXPECT_EQ(registry.size_for_test(), handles.size());
}

TEST_F(BlockRegistryTest, RegisterNeverReusesASequenceAfterTheEntryDisappears) {
    BlockRegistry registry{BlockRegistryConfig{.shard_count = 1}};

    RegistrationId first_id;
    {
        auto first = MustRegister(registry, "recycled");
        first_id = first.id();
    }
    ASSERT_EQ(registry.size_for_test(), 0u);

    // The shard sequence must move forward even though the map is empty
    // again: an async command still carrying `first_id` has to stay
    // recognizable as stale forever.
    auto second = MustRegister(registry, "recycled");
    EXPECT_NE(second.id(), first_id);
    EXPECT_GT(second.id().shard_sequence, first_id.shard_sequence);
    EXPECT_EQ(second.key(), "recycled");
}

TEST_F(BlockRegistryTest, MatchMissesAnUnknownKey) {
    // A populated registry: a miss must come from the key not being there, not
    // from the shard being empty.
    auto present = MustRegister(registry_, "present");
    ASSERT_TRUE(static_cast<bool>(present));

    EXPECT_FALSE(registry_.match("absent").has_value());
    EXPECT_FALSE(registry_.match("").has_value());
    EXPECT_FALSE(registry_.match("presen").has_value());
    EXPECT_FALSE(registry_.match("present-suffix").has_value());
}

TEST_F(BlockRegistryTest, RetireMakesMatchMissWhileTheEntryIsStillStored) {
    auto handle = MustRegister(registry_, "retired-key");
    ASSERT_TRUE(registry_.match("retired-key").has_value());

    {
        auto guard = handle.lock_mutation();
        ASSERT_TRUE(guard.owns_lock());
        EXPECT_FALSE(guard.is_retired());
        handle.retire(guard);
        EXPECT_TRUE(guard.is_retired());

        // The miss has to be visible before the guard is released, otherwise a
        // concurrent Get could still adopt a key whose delete already
        // committed.
        EXPECT_FALSE(registry_.match("retired-key").has_value());
    }

    EXPECT_TRUE(handle.is_retired());
    EXPECT_FALSE(registry_.match("retired-key").has_value());
    // Retiring is not removal: the entry lives as long as the identity does,
    // which is what lets the destructor's identity check work.
    EXPECT_EQ(registry_.size_for_test(), 1u);
}

TEST_F(BlockRegistryTest, ReRegisterAfterRetireMintsADifferentIdentity) {
    auto old_handle = MustRegister(registry_, "same-key");
    const RegistrationId old_id = old_handle.id();
    const BlockRegistrationHandleInner* old_identity =
        old_handle.identity_ptr();
    RetireUnderGuard(old_handle);

    auto fresh = MustRegister(registry_, "same-key");

    // Same key string, deliberately different identity: that difference is the
    // only signal a delete-then-recreate leaves for in-flight work.
    EXPECT_EQ(fresh.key(), old_handle.key());
    EXPECT_NE(fresh.id(), old_id);
    EXPECT_NE(fresh.identity_ptr(), old_identity);
    EXPECT_FALSE(fresh.is_retired());
    EXPECT_TRUE(old_handle.is_retired());

    auto matched = registry_.match("same-key");
    ASSERT_TRUE(matched.has_value());
    EXPECT_EQ(matched->id(), fresh.id());
    EXPECT_EQ(matched->identity_ptr(), fresh.identity_ptr());
    EXPECT_EQ(registry_.size_for_test(), 1u);
}

TEST_F(BlockRegistryTest, DroppingEveryStrongHandleRemovesTheKey) {
    WeakBlockRegistrationHandle weak;
    {
        auto first = MustRegister(registry_, "weak-only");
        weak = first.downgrade();
        {
            auto second = MustRegister(registry_, "weak-only");
            EXPECT_EQ(second.identity_ptr(), first.identity_ptr());
            EXPECT_EQ(registry_.size_for_test(), 1u);
        }
        // Dropping a duplicate handle must not remove anything: the strong
        // count belongs to the identity, not to each handle copy.
        EXPECT_EQ(registry_.size_for_test(), 1u);
        EXPECT_TRUE(weak.lock().has_value());
    }

    EXPECT_EQ(registry_.size_for_test(), 0u);
    EXPECT_FALSE(registry_.match("weak-only").has_value());
}

TEST_F(BlockRegistryTest, MutationGuardKeepsTheIdentityAliveWithoutAHandle) {
    auto handle = MustRegister(registry_, "guarded");
    {
        auto guard = handle.lock_mutation();
        // A mutation in progress must survive the caller dropping its handle,
        // or Delete could race the entry out from under itself.
        handle = BlockRegistrationHandle{};
        EXPECT_EQ(registry_.size_for_test(), 1u);

        auto matched = registry_.match("guarded");
        ASSERT_TRUE(matched.has_value());
        EXPECT_EQ(matched->key(), "guarded");
    }

    EXPECT_EQ(registry_.size_for_test(), 0u);
}

TEST_F(BlockRegistryTest, DestructorOfSupersededIdentityKeepsTheNewEntry) {
    auto old_handle = MustRegister(registry_, "recreated");
    RetireUnderGuard(old_handle);
    auto fresh = MustRegister(registry_, "recreated");
    ASSERT_NE(fresh.identity_ptr(), old_handle.identity_ptr());

    // The stale identity dies *after* the key was re-registered. Erasing by
    // key alone here would silently drop a live registration, which is the
    // exact failure the entry's identity_ptr/id check exists to prevent.
    old_handle = BlockRegistrationHandle{};

    EXPECT_EQ(registry_.size_for_test(), 1u);
    auto matched = registry_.match("recreated");
    ASSERT_TRUE(matched.has_value());
    EXPECT_EQ(matched->id(), fresh.id());
    EXPECT_EQ(matched->identity_ptr(), fresh.identity_ptr());
    EXPECT_TRUE(registry_.is_canonical(fresh));
}

TEST_F(BlockRegistryTest, PresenceMarkersAreIdempotent) {
    auto handle = MustRegister(registry_, "presence");
    const UUID tiler_a{1, 11};
    const UUID tiler_b{2, 22};

    EXPECT_TRUE(handle.presence_hint().empty());

    // Repeated marks come from repeated Put/Migrate on the same tiler; they
    // must not accumulate duplicates in the hint.
    handle.mark_present(tiler_a);
    handle.mark_present(tiler_a);
    EXPECT_EQ(handle.presence_hint(), std::vector<UUID>{tiler_a});

    handle.mark_present(tiler_b);
    auto hint = handle.presence_hint();
    std::sort(hint.begin(), hint.end());
    EXPECT_EQ(hint, (std::vector<UUID>{tiler_a, tiler_b}));

    handle.mark_absent(tiler_b);
    handle.mark_absent(tiler_b);
    EXPECT_EQ(handle.presence_hint(), std::vector<UUID>{tiler_a});

    // Clearing a tiler that was never marked must leave the rest intact.
    handle.mark_absent(UUID{3, 33});
    EXPECT_EQ(handle.presence_hint(), std::vector<UUID>{tiler_a});

    handle.mark_absent(tiler_a);
    EXPECT_TRUE(handle.presence_hint().empty());
}

TEST_F(BlockRegistryTest, PresenceHintIsAHintBoundToTheIdentity) {
    auto handle = MustRegister(registry_, "hint-only");
    handle.mark_present(UUID{7, 7});
    EXPECT_TRUE(registry_.match("hint-only").has_value());

    RetireUnderGuard(handle);
    // The hint is advisory, so marking a dead registration is allowed and must
    // neither resurrect it nor make Match lie.
    handle.mark_present(UUID{8, 8});
    EXPECT_FALSE(registry_.match("hint-only").has_value());
    EXPECT_EQ(handle.presence_hint().size(), 2u);

    auto fresh = MustRegister(registry_, "hint-only");
    // Presence follows the identity, not the key string: the new registration
    // starts with no claims about where the key lives.
    EXPECT_TRUE(fresh.presence_hint().empty());
}

TEST_F(BlockRegistryTest, IsCanonicalTurnsFalseOnlyWhenSuperseded) {
    auto handle = MustRegister(registry_, "canonical");
    EXPECT_TRUE(registry_.is_canonical(handle));

    RetireUnderGuard(handle);
    // Retired but not yet replaced: still the stored registration, which is
    // why canonicity and retirement are two separate staleness checks.
    EXPECT_TRUE(registry_.is_canonical(handle));

    auto fresh = MustRegister(registry_, "canonical");
    EXPECT_FALSE(registry_.is_canonical(handle));
    EXPECT_TRUE(registry_.is_canonical(fresh));
}

TEST_F(BlockRegistryTest, WeakHandleFailsToLockOnceTheIdentityIsGone) {
    WeakBlockRegistrationHandle weak;
    RegistrationId id;
    {
        auto handle = MustRegister(registry_, "async-command");
        weak = handle.downgrade();
        id = handle.id();

        auto locked = weak.lock();
        ASSERT_TRUE(locked.has_value());
        EXPECT_EQ(locked->id(), id);
        EXPECT_EQ(locked->identity_ptr(), handle.identity_ptr());
    }

    // Failing to upgrade is the first of the three staleness checks an async
    // command performs.
    EXPECT_FALSE(weak.lock().has_value());
    // The id outlives the identity so the stale command can still report what
    // it was carrying.
    EXPECT_EQ(weak.id(), id);
}

TEST_F(BlockRegistryTest, WeakHandleOfRetiredRegistrationUpgradesAsRetired) {
    auto handle = MustRegister(registry_, "staleness");
    auto weak = handle.downgrade();
    RetireUnderGuard(handle);

    // Upgrade succeeding is not enough: the second check (retired) is what
    // stops a queued command from acting on a deleted key.
    auto locked = weak.lock();
    ASSERT_TRUE(locked.has_value());
    EXPECT_TRUE(locked->is_retired());
    EXPECT_EQ(locked->id(), weak.id());
}

TEST_F(BlockRegistryTest, DefaultHandleIsEmptyAndReportsRetired) {
    BlockRegistrationHandle handle;

    EXPECT_FALSE(static_cast<bool>(handle));
    EXPECT_TRUE(handle.key().empty());
    EXPECT_EQ(handle.id(), RegistrationId{});
    // "No identity" must read as dead, so callers that only test is_retired()
    // cannot mistake an empty handle for a usable one.
    EXPECT_TRUE(handle.is_retired());
    EXPECT_FALSE(registry_.is_canonical(handle));

    handle.mark_present(UUID{1, 1});
    EXPECT_TRUE(handle.presence_hint().empty());
    EXPECT_FALSE(handle.downgrade().lock().has_value());

    auto guard = handle.lock_mutation();
    EXPECT_FALSE(guard.owns_lock());
    EXPECT_TRUE(guard.is_retired());
}

TEST_F(BlockRegistryTest, RegisterRejectsAnEmptyKey) {
    auto result = registry_.register_block("");
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(registry_.size_for_test(), 0u);
}

TEST_F(BlockRegistryTest, DefaultConstructedRegistryRefusesRegister) {
    BlockRegistry stateless;

    EXPECT_FALSE(static_cast<bool>(stateless));
    EXPECT_EQ(stateless.shard_count(), 0u);
    EXPECT_EQ(stateless.size_for_test(), 0u);

    auto result = stateless.register_block("key");
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INTERNAL_ERROR);
    EXPECT_FALSE(stateless.match("key").has_value());
    EXPECT_TRUE(stateless.snapshot_shard(0).empty());
    EXPECT_FALSE(stateless.is_canonical(BlockRegistrationHandle{}));
}

TEST_F(BlockRegistryTest, ShardCountFollowsConfigAndNeverDropsToZero) {
    EXPECT_EQ(
        BlockRegistry(BlockRegistryConfig{.shard_count = 8}).shard_count(), 8u);

    // A zero-shard config would make the shard modulo divide by zero, so it is
    // clamped rather than rejected.
    BlockRegistry degenerate{BlockRegistryConfig{.shard_count = 0}};
    EXPECT_EQ(degenerate.shard_count(), 1u);
    auto handle = MustRegister(degenerate, "still-works");
    EXPECT_EQ(handle.id().registry_shard, 0u);
    EXPECT_TRUE(degenerate.is_canonical(handle));
}

TEST_F(BlockRegistryTest, SnapshotShardHandsOutWeakHandlesOnly) {
    BlockRegistry registry{BlockRegistryConfig{.shard_count = 1}};
    auto handle = MustRegister(registry, "snap");

    auto snapshot = registry.snapshot_shard(0);
    ASSERT_EQ(snapshot.size(), 1u);
    EXPECT_EQ(snapshot[0].key, "snap");
    EXPECT_EQ(snapshot[0].registration.id(), handle.id());
    {
        auto locked = snapshot[0].registration.lock();
        ASSERT_TRUE(locked.has_value());
        EXPECT_EQ(locked->identity_ptr(), handle.identity_ptr());
    }

    handle = BlockRegistrationHandle{};
    // A walk holding a snapshot must not pin registrations alive; observing a
    // vanished key mid-walk is the expected outcome, not a leak.
    EXPECT_EQ(registry.size_for_test(), 0u);
    EXPECT_FALSE(snapshot[0].registration.lock().has_value());
    EXPECT_TRUE(registry.snapshot_shard(1).empty());
}

TEST_F(BlockRegistryTest, ConcurrentRegisterOfTheSameKeyYieldsOneIdentity) {
    constexpr int THREADS = 16;
    constexpr int ROUNDS = 200;

    // Held for the whole race so no legal re-mint can happen: any divergence
    // below is a dedup bug, not a registration that expired and came back.
    auto anchor = MustRegister(registry_, "hot-key");

    StartGate gate;
    std::vector<std::vector<BlockRegistrationHandle>> observed(THREADS);
    std::atomic<int> failures{0};
    std::vector<std::thread> threads;
    for (int t = 0; t < THREADS; ++t) {
        threads.emplace_back([&, t] {
            observed[t].reserve(ROUNDS);
            gate.wait();
            for (int i = 0; i < ROUNDS; ++i) {
                auto result = registry_.register_block("hot-key");
                if (!result.has_value()) {
                    failures.fetch_add(1, std::memory_order_relaxed);
                    continue;
                }
                observed[t].push_back(std::move(result.value()));
            }
        });
    }
    gate.open();
    for (auto& thread : threads) {
        thread.join();
    }

    EXPECT_EQ(failures.load(), 0);
    size_t divergent = 0;
    for (const auto& handles : observed) {
        EXPECT_EQ(handles.size(), static_cast<size_t>(ROUNDS));
        for (const auto& handle : handles) {
            if (handle.id() != anchor.id() ||
                handle.identity_ptr() != anchor.identity_ptr()) {
                ++divergent;
            }
        }
    }
    EXPECT_EQ(divergent, 0u);
    EXPECT_EQ(registry_.size_for_test(), 1u);
}

TEST_F(BlockRegistryTest, ConcurrentRegisterOfDistinctKeysAllSucceed) {
    constexpr int THREADS = 8;
    constexpr int KEYS_PER_THREAD = 250;

    StartGate gate;
    std::vector<std::vector<BlockRegistrationHandle>> observed(THREADS);
    std::atomic<int> failures{0};
    std::vector<std::thread> threads;
    for (int t = 0; t < THREADS; ++t) {
        threads.emplace_back([&, t] {
            observed[t].reserve(KEYS_PER_THREAD);
            gate.wait();
            for (int i = 0; i < KEYS_PER_THREAD; ++i) {
                const std::string key =
                    "key-" + std::to_string(t) + "-" + std::to_string(i);
                auto result = registry_.register_block(key);
                if (!result.has_value()) {
                    failures.fetch_add(1, std::memory_order_relaxed);
                    continue;
                }
                observed[t].push_back(std::move(result.value()));
            }
        });
    }
    gate.open();
    for (auto& thread : threads) {
        thread.join();
    }

    EXPECT_EQ(failures.load(), 0);
    // Sequences are minted per shard under that shard's lock, so ids must stay
    // globally unique even when unrelated keys race through different shards.
    std::unordered_set<RegistrationId, RegistrationIdHash> ids;
    size_t total = 0;
    for (int t = 0; t < THREADS; ++t) {
        for (int i = 0; i < static_cast<int>(observed[t].size()); ++i) {
            const auto& handle = observed[t][i];
            EXPECT_EQ(handle.key(),
                      "key-" + std::to_string(t) + "-" + std::to_string(i));
            EXPECT_TRUE(ids.insert(handle.id()).second);
            ++total;
        }
    }
    EXPECT_EQ(total, static_cast<size_t>(THREADS) * KEYS_PER_THREAD);
    EXPECT_EQ(registry_.size_for_test(), total);
}

TEST_F(BlockRegistryTest, ConcurrentRetireAndReRegisterLeavesNoStaleEntry) {
    constexpr int THREADS = 8;
    constexpr int ROUNDS = 200;

    StartGate gate;
    std::atomic<int> failures{0};
    std::atomic<int> resurrected{0};
    std::vector<std::thread> threads;
    for (int t = 0; t < THREADS; ++t) {
        threads.emplace_back([&] {
            gate.wait();
            for (int i = 0; i < ROUNDS; ++i) {
                auto result = registry_.register_block("churn");
                if (!result.has_value()) {
                    failures.fetch_add(1, std::memory_order_relaxed);
                    continue;
                }
                auto handle = std::move(result.value());
                {
                    auto guard = handle.lock_mutation();
                    if (!guard.is_retired()) {
                        handle.retire(guard);
                    }
                }
                // Whatever Match returns now, it must never be the identity
                // this thread just retired.
                auto matched = registry_.match("churn");
                if (matched.has_value() &&
                    matched->identity_ptr() == handle.identity_ptr()) {
                    resurrected.fetch_add(1, std::memory_order_relaxed);
                }
            }
        });
    }
    gate.open();
    for (auto& thread : threads) {
        thread.join();
    }

    EXPECT_EQ(failures.load(), 0);
    EXPECT_EQ(resurrected.load(), 0);
    // Every identity created during the race is gone, so the destructor's
    // identity check must have erased exactly the entries it owned -- no more
    // (a leaked entry) and no fewer (an entry erased by a stale destructor
    // would have shown up as a resurrected match above).
    EXPECT_EQ(registry_.size_for_test(), 0u);
    EXPECT_FALSE(registry_.match("churn").has_value());
}

TEST_F(BlockRegistryTest, MutationGuardSerializesMutationsOnTheSameIdentity) {
    constexpr int THREADS = 8;
    constexpr int ROUNDS = 500;

    auto anchor = MustRegister(registry_, "serialized");

    StartGate gate;
    std::atomic<int> concurrent{0};
    std::atomic<int> overlaps{0};
    int guarded_counter = 0;  // deliberately unsynchronized
    std::vector<std::thread> threads;
    for (int t = 0; t < THREADS; ++t) {
        threads.emplace_back([&] {
            // Each thread locks through its own handle: the mutex belongs to
            // the identity, not to a particular handle copy.
            auto handle = MustRegister(registry_, "serialized");
            gate.wait();
            for (int i = 0; i < ROUNDS; ++i) {
                auto guard = handle.lock_mutation();
                if (concurrent.fetch_add(1, std::memory_order_acq_rel) != 0) {
                    overlaps.fetch_add(1, std::memory_order_relaxed);
                }
                ++guarded_counter;
                concurrent.fetch_sub(1, std::memory_order_acq_rel);
            }
        });
    }
    gate.open();
    for (auto& thread : threads) {
        thread.join();
    }

    EXPECT_EQ(overlaps.load(), 0);
    EXPECT_EQ(guarded_counter, THREADS * ROUNDS);
    EXPECT_TRUE(registry_.is_canonical(anchor));
}

}  // namespace
}  // namespace mooncake
