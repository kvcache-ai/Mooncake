#include "client/data_manager/block_index.h"

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <atomic>
#include <cstddef>
#include <latch>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_set>
#include <vector>

#include "client/data_manager/block.h"
#include "client/data_manager/block_pool.h"
#include "client/data_manager/block_registry.h"
#include "common/types.h"

namespace mooncake {
namespace {

constexpr UUID TILER_ID{0xA11CE, 0xB10C};
constexpr size_t ARENA_BYTES = 4u << 20;
constexpr size_t BLOCK_BYTES = 64;

std::span<const std::byte> AsBytes(std::string_view s) {
    return std::as_bytes(std::span<const char>(s.data(), s.size()));
}

std::span<std::byte> AsWritableBytes(std::string& s) {
    return std::as_writable_bytes(std::span<char>(s.data(), s.size()));
}

// Every key gets its own byte pattern so a snapshot that survives an Erase can
// be proven to still see *its* data rather than a recycled neighbour's.
std::string PayloadFor(std::string_view key) {
    std::string payload(key);
    payload.resize(BLOCK_BYTES, '.');
    return payload;
}

class BlockIndexTest : public ::testing::TestWithParam<const char*> {
   protected:
    static void SetUpTestSuite() {
        static std::once_flag logging_once;
        std::call_once(logging_once, [] {
            google::InitGoogleLogging("BlockIndexTest");
            FLAGS_logtostderr = 1;
        });
    }

    void SetUp() override {
        DramArenaConfig arena;
        arena.capacity_bytes = ARENA_BYTES;
        // A single arena with alignment 1 makes usage() exactly the sum of the
        // block sizes, so the deferred-reclaim assertions can be equalities
        // instead of inequalities.
        arena.alignment = 1;
        DramBlockPoolConfig pool_config;
        pool_config.arenas.push_back(arena);

        // No TransferEngine: BlockIndex never touches one, and registering
        // memory would drag an RDMA device into a pure index test.
        pool_ = std::make_shared<DramBlockPool>(pool_config, nullptr);
        ASSERT_TRUE(pool_->init().has_value());

        registry_ = BlockRegistry(BlockRegistryConfig{});
        BlockIndexConfig config;
        config.type = GetParam();
        config.max_victim_candidates = 1024;
        auto index = CreateBlockIndex(config, TILER_ID, ARENA_BYTES);
        ASSERT_TRUE(index.has_value()) << ToString(index.error());
        index_ = std::move(index.value());
    }

    BlockRegistrationHandle register_(std::string_view key) {
        auto handle = registry_.register_block(key);
        CHECK(handle.has_value()) << "test setup: Register failed";
        return handle.value();
    }

    CompletedBlock make_completed_(std::string_view key,
                                   std::string_view payload) {
        auto allocation = pool_->allocate(payload.size(), /*alignment=*/1);
        CHECK(allocation.has_value()) << "test setup: Allocate failed";
        auto mutable_block =
            MutableBlock::make_for_tiler(std::move(allocation.value()));
        CHECK(mutable_block.write(0, AsBytes(payload)).has_value());
        auto completed = std::move(mutable_block).complete(std::string(key));
        CHECK(completed.has_value()) << "test setup: Complete failed";
        return std::move(completed.value());
    }

    tl::expected<ImmutableBlock, ErrorCode> insert_payload_(
        const BlockRegistrationHandle& registration, std::string_view payload) {
        return index_->insert(make_completed_(registration.key(), payload),
                              registration);
    }

    // Drops the snapshot Insert returns, so a test that reasons about
    // reference counts starts from "the index is the only holder".
    void insert_and_forget_(const BlockRegistrationHandle& registration,
                            std::string_view payload) {
        auto inserted = insert_payload_(registration, payload);
        CHECK(inserted.has_value()) << "test setup: Insert failed, error="
                                    << ToString(inserted.error());
    }

    std::string read_all_(const ImmutableBlock& block) {
        std::string out(block.size(), '\0');
        auto read = block.read(0, AsWritableBytes(out));
        CHECK(read.has_value()) << "Read failed on a live snapshot";
        return out;
    }

    std::shared_ptr<DramBlockPool> pool_;
    BlockRegistry registry_;
    std::unique_ptr<BlockIndex> index_;
};

TEST_P(BlockIndexTest, InsertedBlockIsVisibleWithItsKeySizeAndRegistration) {
    const std::string payload = PayloadFor("alpha");
    auto registration = register_("alpha");

    auto inserted = insert_payload_(registration, payload);
    ASSERT_TRUE(inserted.has_value());
    EXPECT_TRUE(static_cast<bool>(inserted.value()));

    auto found = index_->lookup(registration);
    ASSERT_TRUE(found.has_value());
    EXPECT_EQ(found->key(), "alpha");
    EXPECT_EQ(found->size(), payload.size());
    EXPECT_EQ(found->registration(), registration.id());
    // The entry is owned by this tiler and by no other, which is what makes a
    // BlockId from another tiler's policy token impossible to confuse here.
    EXPECT_EQ(found->id().tiler_id, TILER_ID);
    EXPECT_EQ(found->id(), inserted->id());
    EXPECT_EQ(read_all_(*found), payload);
    // Lookup hands out a second reference to the same entry, never a copy.
    EXPECT_EQ(found->entry().get(), inserted->entry().get());
}

TEST_P(BlockIndexTest, InsertConsumesTheCompletedBlockOnSuccess) {
    auto registration = register_("consumed");
    CompletedBlock block = make_completed_("consumed", PayloadFor("consumed"));
    ASSERT_TRUE(static_cast<bool>(block));

    auto inserted = index_->insert(std::move(block), registration);
    ASSERT_TRUE(inserted.has_value());
    // A consumed wrapper cannot be aborted or re-inserted, so its destructor
    // will not double-free the allocation the index now owns.
    EXPECT_FALSE(static_cast<bool>(block));
}

TEST_P(BlockIndexTest,
       DuplicateRegistrationIsRejectedAndTheRejectedBlockIsReclaimed) {
    auto registration = register_("dup");
    insert_and_forget_(registration, PayloadFor("dup"));
    const size_t usage_after_first = pool_->usage();

    CompletedBlock second = make_completed_("dup", PayloadFor("dup-second"));
    ASSERT_TRUE(static_cast<bool>(second));
    EXPECT_GT(pool_->usage(), usage_after_first);

    auto rejected = index_->insert(std::move(second), registration);
    ASSERT_FALSE(rejected.has_value());
    EXPECT_EQ(rejected.error(), ErrorCode::OBJECT_ALREADY_EXISTS);
    // Failure is a rollback, not a retry point: the wrapper is spent and its
    // allocation has already gone back to the pool.
    EXPECT_FALSE(static_cast<bool>(second));
    EXPECT_EQ(pool_->usage(), usage_after_first);

    // The rejected insert must not have disturbed the winner.
    auto found = index_->lookup(registration);
    ASSERT_TRUE(found.has_value());
    EXPECT_EQ(read_all_(*found), PayloadFor("dup"));
    EXPECT_EQ(index_->stats().entry_count, 1u);
}

TEST_P(BlockIndexTest,
       InsertWithoutARegistrationIsRejectedAndStillConsumesTheBlock) {
    CompletedBlock block = make_completed_("orphan", PayloadFor("orphan"));
    ASSERT_TRUE(static_cast<bool>(block));

    auto rejected = index_->insert(std::move(block), BlockRegistrationHandle{});
    ASSERT_FALSE(rejected.has_value());
    EXPECT_EQ(rejected.error(), ErrorCode::INVALID_PARAMS);
    EXPECT_FALSE(static_cast<bool>(block));
    EXPECT_EQ(pool_->usage(), 0u);
    EXPECT_EQ(index_->stats().entry_count, 0u);
}

TEST_P(BlockIndexTest, LookupOfAnUnindexedRegistrationMisses) {
    auto indexed = register_("present");
    insert_and_forget_(indexed, PayloadFor("present"));

    // A registration that exists in the registry but was never inserted here
    // is the normal "this tiler does not hold the key" answer.
    auto absent = register_("absent");
    EXPECT_FALSE(index_->lookup(absent).has_value());
    // An empty handle must miss rather than dereference anything.
    EXPECT_FALSE(index_->lookup(BlockRegistrationHandle{}).has_value());
    EXPECT_EQ(index_->erase(BlockRegistrationHandle{}), nullptr);
    EXPECT_EQ(index_->erase(absent), nullptr);
}

TEST_P(BlockIndexTest, EraseDetachesTheEntryAndSubsequentLookupsMiss) {
    auto registration = register_("gone");
    insert_and_forget_(registration, PayloadFor("gone"));

    BlockEntryPtr detached = index_->erase(registration);
    ASSERT_NE(detached, nullptr);
    // Ownership moves to the caller: the physical free happens where the
    // caller drops this, outside any shard lock.
    EXPECT_EQ(detached->block.key, "gone");
    EXPECT_EQ(detached->block.registration.id(), registration.id());

    EXPECT_FALSE(index_->lookup(registration).has_value());
    EXPECT_EQ(index_->stats().entry_count, 0u);
    // Erasing twice must not hand the same entry out to two owners.
    EXPECT_EQ(index_->erase(registration), nullptr);
}

TEST_P(BlockIndexTest, EraseWithAStaleBlockIdLeavesTheEntryInPlace) {
    auto registration = register_("guarded");
    insert_and_forget_(registration, PayloadFor("guarded"));

    auto live = index_->lookup(registration);
    ASSERT_TRUE(live.has_value());
    BlockId stale = live->id();
    stale.local_id += 1;

    // A policy token naming a block that has already been replaced must not
    // remove whatever currently occupies the registration.
    EXPECT_EQ(index_->erase(registration, stale), nullptr);
    EXPECT_TRUE(index_->lookup(registration).has_value());
    EXPECT_EQ(index_->stats().entry_count, 1u);

    BlockId wrong_generation = live->id();
    wrong_generation.generation += 1;
    EXPECT_EQ(index_->erase(registration, wrong_generation), nullptr);
    EXPECT_TRUE(index_->lookup(registration).has_value());

    // The matching token is the only one allowed through.
    EXPECT_NE(index_->erase(registration, live->id()), nullptr);
    EXPECT_FALSE(index_->lookup(registration).has_value());
}

TEST_P(BlockIndexTest, PhysicalMemoryIsHeldUntilTheLastSnapshotIsReleased) {
    const std::string payload = PayloadFor("deferred-snapshot");
    auto registration = register_("deferred-snapshot");
    ASSERT_EQ(pool_->usage(), 0u);
    insert_and_forget_(registration, payload);
    ASSERT_EQ(pool_->usage(), payload.size());

    auto snapshot = index_->lookup(registration);
    ASSERT_TRUE(snapshot.has_value());

    BlockEntryPtr detached = index_->erase(registration);
    ASSERT_NE(detached, nullptr);
    EXPECT_FALSE(index_->lookup(registration).has_value());
    EXPECT_EQ(pool_->usage(), payload.size());

    // An in-flight read started before the Erase must still see its own data;
    // this is the invariant that lets Delete run without draining readers.
    EXPECT_EQ(read_all_(*snapshot), payload);

    detached.reset();
    EXPECT_EQ(pool_->usage(), payload.size());

    snapshot.reset();
    EXPECT_EQ(pool_->usage(), 0u);
}

TEST_P(BlockIndexTest, PhysicalMemoryIsHeldUntilTheDetachedEntryIsReleased) {
    const std::string payload = PayloadFor("deferred-detached");
    auto registration = register_("deferred-detached");
    insert_and_forget_(registration, payload);
    ASSERT_EQ(pool_->usage(), payload.size());

    auto snapshot = index_->lookup(registration);
    ASSERT_TRUE(snapshot.has_value());
    BlockEntryPtr detached = index_->erase(registration);
    ASSERT_NE(detached, nullptr);

    // Mirror of the previous test with the release order swapped: neither
    // holder alone may trigger the free.
    snapshot.reset();
    EXPECT_EQ(pool_->usage(), payload.size());

    detached.reset();
    EXPECT_EQ(pool_->usage(), 0u);
}

TEST_P(BlockIndexTest, EveryEntryLivesOnlyInTheShardShardForSelects) {
    constexpr int KEYS = 200;
    std::vector<BlockRegistrationHandle> registrations;
    for (int i = 0; i < KEYS; ++i) {
        const std::string key = "route-" + std::to_string(i);
        registrations.push_back(register_(key));
        insert_and_forget_(registrations.back(), PayloadFor(key));
    }

    // Nothing may be reachable through a shard other than the one the hash
    // names, otherwise an Erase taking a single shard lock could miss it.
    size_t seen = 0;
    for (size_t shard = 0; shard < index_->shard_count(); ++shard) {
        for (const auto& entry : index_->snapshot_shard(shard)) {
            EXPECT_EQ(index_->shard_for(entry->block.registration.id()), shard);
            ++seen;
        }
    }
    EXPECT_EQ(seen, static_cast<size_t>(KEYS));

    for (const auto& registration : registrations) {
        const size_t owner = index_->shard_for(registration.id());
        bool found = false;
        for (const auto& entry : index_->snapshot_shard(owner)) {
            found =
                found || entry->block.registration.id() == registration.id();
        }
        EXPECT_TRUE(found) << "key " << registration.key()
                           << " missing from shard " << owner;
    }
}

TEST_P(BlockIndexTest, SnapshotOfEveryShardYieldsEachEntryExactlyOnce) {
    constexpr int KEYS = 128;
    // The handles are dropped at the end of each iteration on purpose: the
    // registry only holds weak references, so the walk below is also a check
    // that the entry keeps its registration identity alive on its own.
    std::unordered_set<std::string> expected_keys;
    for (int i = 0; i < KEYS; ++i) {
        const std::string key = "walk-" + std::to_string(i);
        auto registration = register_(key);
        insert_and_forget_(registration, PayloadFor(key));
        expected_keys.insert(key);
    }

    std::unordered_set<std::string> walked;
    size_t total = 0;
    for (size_t shard = 0; shard < index_->shard_count(); ++shard) {
        for (const auto& entry : index_->snapshot_shard(shard)) {
            ++total;
            walked.insert(entry->block.key);
        }
    }
    EXPECT_EQ(total, static_cast<size_t>(KEYS));
    EXPECT_EQ(walked, expected_keys);

    // An out-of-range shard is an empty batch, not a crash: callers iterate
    // shard ids without re-reading shard_count() under a lock.
    EXPECT_TRUE(index_->snapshot_shard(index_->shard_count()).empty());
}

TEST_P(BlockIndexTest, StatsFollowInsertedAndErasedBytes) {
    auto stats = index_->stats();
    EXPECT_EQ(stats.entry_count, 0u);
    EXPECT_EQ(stats.indexed_bytes, 0u);

    const std::string small(16, 'a');
    const std::string medium(128, 'b');
    const std::string large(512, 'c');
    auto small_reg = register_("small");
    auto medium_reg = register_("medium");
    auto large_reg = register_("large");
    insert_and_forget_(small_reg, small);
    insert_and_forget_(medium_reg, medium);
    insert_and_forget_(large_reg, large);

    stats = index_->stats();
    EXPECT_EQ(stats.entry_count, 3u);
    EXPECT_EQ(stats.indexed_bytes, small.size() + medium.size() + large.size());

    ASSERT_NE(index_->erase(medium_reg), nullptr);
    stats = index_->stats();
    EXPECT_EQ(stats.entry_count, 2u);
    // Erase must subtract the erased block's own size, not a running average.
    EXPECT_EQ(stats.indexed_bytes, small.size() + large.size());

    // A rejected Erase must not move the counters at all.
    BlockId stale{TILER_ID, 999999, 1};
    EXPECT_EQ(index_->erase(large_reg, stale), nullptr);
    stats = index_->stats();
    EXPECT_EQ(stats.entry_count, 2u);
    EXPECT_EQ(stats.indexed_bytes, small.size() + large.size());
}

TEST_P(BlockIndexTest, DrainEmptiesEveryShardAndHandsBackEveryEntry) {
    constexpr int KEYS = 100;
    std::vector<BlockRegistrationHandle> registrations;
    for (int i = 0; i < KEYS; ++i) {
        const std::string key = "drain-" + std::to_string(i);
        registrations.push_back(register_(key));
        insert_and_forget_(registrations.back(), PayloadFor(key));
    }
    const size_t usage_before = pool_->usage();
    ASSERT_EQ(usage_before, static_cast<size_t>(KEYS) * BLOCK_BYTES);

    std::vector<BlockEntryPtr> drained = index_->drain();
    EXPECT_EQ(drained.size(), static_cast<size_t>(KEYS));

    auto stats = index_->stats();
    EXPECT_EQ(stats.entry_count, 0u);
    EXPECT_EQ(stats.indexed_bytes, 0u);
    for (size_t shard = 0; shard < index_->shard_count(); ++shard) {
        EXPECT_TRUE(index_->snapshot_shard(shard).empty());
    }
    for (const auto& registration : registrations) {
        EXPECT_FALSE(index_->lookup(registration).has_value());
    }

    // Drain transfers ownership rather than destroying: the caller decides
    // when the physical memory goes back, exactly as with Erase.
    EXPECT_EQ(pool_->usage(), usage_before);
    drained.clear();
    EXPECT_EQ(pool_->usage(), 0u);

    EXPECT_TRUE(index_->drain().empty());
    EXPECT_TRUE(index_->select_victims(ARENA_BYTES).empty());
}

TEST_P(BlockIndexTest, BlockLocalIdsAreUniqueAcrossShards) {
    constexpr int KEYS = 500;
    std::unordered_set<uint64_t> local_ids;
    for (int i = 0; i < KEYS; ++i) {
        const std::string key = "id-" + std::to_string(i);
        auto registration = register_(key);
        auto inserted = insert_payload_(registration, PayloadFor(key));
        ASSERT_TRUE(inserted.has_value());
        // Per-shard sequences are interleaved by shard id; a collision would
        // let a stale policy token match a block it never named.
        EXPECT_TRUE(local_ids.insert(inserted->id().local_id).second)
            << "duplicate local_id " << inserted->id().local_id;
    }
    EXPECT_EQ(local_ids.size(), static_cast<size_t>(KEYS));
}

TEST_P(BlockIndexTest,
       ConcurrentInsertsOfDistinctRegistrationsAllBecomeVisible) {
    constexpr int THREADS = 8;
    constexpr int PER_THREAD = 64;
    std::vector<std::string> keys;
    std::vector<BlockRegistrationHandle> registrations;
    for (int i = 0; i < THREADS * PER_THREAD; ++i) {
        keys.push_back("concurrent-" + std::to_string(i));
        registrations.push_back(register_(keys.back()));
    }

    std::atomic<bool> go{false};
    std::atomic<int> failures{0};
    std::vector<std::thread> writers;
    for (int t = 0; t < THREADS; ++t) {
        writers.emplace_back([&, t] {
            while (!go.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            for (int i = 0; i < PER_THREAD; ++i) {
                const int index = t * PER_THREAD + i;
                auto inserted = index_->insert(
                    make_completed_(keys[index], PayloadFor(keys[index])),
                    registrations[index]);
                if (!inserted) ++failures;
            }
        });
    }
    go.store(true, std::memory_order_release);
    for (auto& writer : writers) writer.join();

    EXPECT_EQ(failures.load(), 0);
    auto stats = index_->stats();
    EXPECT_EQ(stats.entry_count, keys.size());
    EXPECT_EQ(stats.indexed_bytes, keys.size() * BLOCK_BYTES);
    EXPECT_EQ(index_->select_victims(ARENA_BYTES).size(), keys.size());

    // Every writer's entry must be readable and carry its own bytes: a lost
    // update or a crossed allocation would show up here.
    std::unordered_set<uint64_t> local_ids;
    for (size_t i = 0; i < keys.size(); ++i) {
        auto found = index_->lookup(registrations[i]);
        ASSERT_TRUE(found.has_value()) << "missing key " << keys[i];
        EXPECT_EQ(read_all_(*found), PayloadFor(keys[i]));
        EXPECT_TRUE(local_ids.insert(found->id().local_id).second);
    }
}

TEST_P(BlockIndexTest, LookupRacingEraseNeverReadsTornOrFreedBytes) {
    constexpr int KEYS = 128;
    constexpr int READERS = 2;
    std::vector<std::string> keys;
    std::vector<BlockRegistrationHandle> registrations;
    for (int i = 0; i < KEYS; ++i) {
        keys.push_back("race-" + std::to_string(i));
        registrations.push_back(register_(keys.back()));
        insert_and_forget_(registrations.back(), PayloadFor(keys.back()));
    }

    std::latch snapshots_ready{READERS};
    std::latch first_erased{1};
    std::atomic<int> corrupted{0};
    std::atomic<int> hits{0};
    auto reader = [&] {
        for (int round = 0; round < 8; ++round) {
            for (int i = 0; i < KEYS; ++i) {
                auto found = index_->lookup(registrations[i]);
                if (round == 0 && i == 0) {
                    // Pin the first block in every reader before Erase, then
                    // read it only after the detached pointer is dropped.
                    // A common start flag alone lets the eraser win every key.
                    EXPECT_TRUE(found.has_value());
                    snapshots_ready.count_down();
                    first_erased.wait();
                }
                // A miss is a legal outcome of the race; a wrong hit is not.
                if (!found.has_value()) continue;
                ++hits;
                std::string out(found->size(), '\0');
                if (!found->read(0, AsWritableBytes(out)) ||
                    out != PayloadFor(keys[i])) {
                    ++corrupted;
                }
            }
        }
    };

    std::vector<std::thread> threads;
    for (int i = 0; i < READERS; ++i) {
        threads.emplace_back(reader);
    }
    threads.emplace_back([&] {
        snapshots_ready.wait();
        index_->erase(registrations.front());
        first_erased.count_down();
        // Dropping the detached pointer immediately is the aggressive case:
        // the free lands while readers may still hold a snapshot.
        for (int i = 1; i < KEYS; ++i) {
            index_->erase(registrations[i]);
        }
    });
    for (auto& thread : threads) thread.join();

    EXPECT_EQ(corrupted.load(), 0);
    EXPECT_GE(hits.load(), READERS)
        << "every reader must read a snapshot held across Erase";
    EXPECT_EQ(index_->stats().entry_count, 0u);
    EXPECT_EQ(index_->stats().indexed_bytes, 0u);
    EXPECT_TRUE(index_->select_victims(ARENA_BYTES).empty());
    for (const auto& registration : registrations) {
        EXPECT_FALSE(index_->lookup(registration).has_value());
    }
    // Nothing leaked: every snapshot taken during the race is gone by now.
    EXPECT_EQ(pool_->usage(), 0u);
}

TEST_P(BlockIndexTest,
       ValidateBlockIndexConfigRejectsZeroShardsAndOutOfRangeLoadFactor) {
    EXPECT_TRUE(ValidateBlockIndexConfig(BlockIndexConfig{}).has_value());

    BlockIndexConfig no_shards;
    no_shards.shard_count = 0;
    auto rejected = ValidateBlockIndexConfig(no_shards);
    ASSERT_FALSE(rejected.has_value());
    EXPECT_EQ(rejected.error(), ErrorCode::INVALID_PARAMS);

    BlockIndexConfig zero_load;
    zero_load.max_load_factor = 0.0F;
    EXPECT_FALSE(ValidateBlockIndexConfig(zero_load).has_value());

    BlockIndexConfig over_one;
    over_one.max_load_factor = 1.5F;
    EXPECT_FALSE(ValidateBlockIndexConfig(over_one).has_value());

    // 1.0 is the boundary and must be accepted, not rounded away.
    BlockIndexConfig exactly_one;
    exactly_one.max_load_factor = 1.0F;
    EXPECT_TRUE(ValidateBlockIndexConfig(exactly_one).has_value());
}

INSTANTIATE_TEST_SUITE_P(Orderings, BlockIndexTest,
                         ::testing::Values("lru", "multi_lru", "tinylfu_lru"));

}  // namespace
}  // namespace mooncake
