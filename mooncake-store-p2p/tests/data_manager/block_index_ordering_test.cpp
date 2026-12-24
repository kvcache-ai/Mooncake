#include "client/data_manager/block_index.h"

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <barrier>
#include <chrono>
#include <cstddef>
#include <memory>
#include <mutex>
#include <span>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "client/data_manager/block_pool.h"
#include "client/data_manager/block_registry.h"
#include "client/data_manager/common.h"
#include "client/data_manager/frequency_sketch.h"
#include "common/types.h"
#include "common/utils.h"

namespace mooncake {
namespace {

using namespace std::chrono_literals;

constexpr UUID FAST_TILER{0xFA57, 0x0001};
constexpr UUID SLOW_TILER{0x5104, 0x0002};
constexpr size_t BLOCK_BYTES = 100;
constexpr size_t CAPACITY = 1u << 20;

struct ManualClock final : Clock {
    time_point Now() const override {
        const auto current = now;
        now += tick;
        return current;
    }

    mutable time_point now{};
    std::chrono::microseconds tick{};
};

std::vector<std::string> KeysOf(const std::vector<BlockToken>& victims) {
    std::vector<std::string> keys;
    for (const auto& victim : victims) keys.push_back(victim.key);
    return keys;
}

TEST(HeatBandTest, CutoffsAreInclusiveAndConfigurable) {
    const BandThresholds defaults;
    EXPECT_EQ(BandOf(0, defaults), HeatBand::COLD);
    EXPECT_EQ(BandOf(2, defaults), HeatBand::COLD);
    EXPECT_EQ(BandOf(3, defaults), HeatBand::WARM);
    EXPECT_EQ(BandOf(7, defaults), HeatBand::WARM);
    EXPECT_EQ(BandOf(8, defaults), HeatBand::HOT);
    EXPECT_EQ(BandOf(14, defaults), HeatBand::HOT);
    EXPECT_EQ(BandOf(15, defaults), HeatBand::VERY_HOT);

    const BandThresholds custom{1, 2, 3};
    EXPECT_EQ(BandOf(0, custom), HeatBand::COLD);
    EXPECT_EQ(BandOf(1, custom), HeatBand::WARM);
    EXPECT_EQ(BandOf(2, custom), HeatBand::HOT);
    EXPECT_EQ(BandOf(3, custom), HeatBand::VERY_HOT);
}

class BlockIndexFixture : public ::testing::Test {
   protected:
    static void SetUpTestSuite() {
        static std::once_flag logging_once;
        std::call_once(logging_once, [] {
            google::InitGoogleLogging("BlockIndexOrderingTest");
            FLAGS_logtostderr = 1;
        });
    }

    void SetUp() override {
        DramArenaConfig arena;
        arena.capacity_bytes = CAPACITY;
        arena.alignment = 1;
        DramBlockPoolConfig config;
        config.arenas.push_back(arena);
        pool_ = std::make_shared<DramBlockPool>(config, nullptr);
        ASSERT_TRUE(pool_->Init());
        registry_ = BlockRegistry(BlockRegistryConfig{});
    }

    CompletedBlock make_completed_(std::string_view key) {
        auto allocation = pool_->Allocate(BLOCK_BYTES, 1);
        CHECK(allocation);
        auto mutable_block = MutableBlock::MakeForTiler(std::move(*allocation));
        const std::string payload(BLOCK_BYTES, 'x');
        CHECK(mutable_block.Write(
            0, std::as_bytes(std::span<const char>(payload))));
        auto completed = std::move(mutable_block).Complete(std::string(key));
        CHECK(completed);
        return std::move(*completed);
    }

    BlockToken insert_(BlockIndex& index, std::string_view key) {
        auto registration = registry_.Register(key);
        CHECK(registration);
        handles_.insert_or_assign(std::string(key), *registration);
        auto inserted = index.Insert(make_completed_(key), *registration);
        CHECK(inserted) << toString(inserted.error());
        BlockToken token;
        token.key = inserted->Key();
        token.registration_id = inserted->Registration();
        token.registration = registration->Downgrade();
        token.tiler_id = index.TilerId();
        token.block_id = inserted->Id();
        token.size_bytes = inserted->Size();
        tokens_.insert_or_assign(std::string(key), token);
        return token;
    }

    std::vector<std::string> insert_keys_(BlockIndex& index, size_t count,
                                          std::string_view prefix) {
        std::vector<std::string> keys;
        for (size_t i = 0; i < count; ++i) {
            keys.push_back(std::string(prefix) + std::to_string(i));
            insert_(index, keys.back());
        }
        return keys;
    }

    const BlockToken& token_of_(const std::string& key) const {
        return tokens_.at(key);
    }

    // Advance directly to the next scheduled visit without sleeping.
    auto run_batch_(BlockIndex& index) {
        const auto start = clock_.now;
        clock_.now = index.MaintainIfDue(clock_);
        return clock_.now - start;
    }

    void finish_sweep_(BlockIndex& index, size_t max_batches,
                       std::chrono::microseconds interval = 1ms) {
        for (size_t i = 0; i < max_batches; ++i) {
            const auto delay = run_batch_(index);
            if (delay == 20ms) return;
            ASSERT_EQ(delay, interval);
        }
        FAIL() << "Sweep did not return to idle polling";
    }

    ManualClock clock_;
    std::shared_ptr<DramBlockPool> pool_;
    BlockRegistry registry_;
    std::unordered_map<std::string, BlockRegistrationHandle> handles_;
    std::unordered_map<std::string, BlockToken> tokens_;
};

class BlockIndexOrderingTest
    : public BlockIndexFixture,
      public ::testing::WithParamInterface<const char*> {
   protected:
    void SetUp() override {
        ASSERT_NO_FATAL_FAILURE(BlockIndexFixture::SetUp());
        fast_ = make_index_(FAST_TILER);
        slow_ = make_index_(SLOW_TILER);
    }

    std::unique_ptr<BlockIndex> make_index_(const UUID& tiler_id,
                                            size_t max_candidates = 256) {
        BlockIndexConfig config;
        config.type = GetParam();
        config.shard_count = 4;
        config.max_victim_candidates = max_candidates;
        auto index = CreateBlockIndex(config, tiler_id, CAPACITY);
        CHECK(index) << toString(index.error());
        return std::move(*index);
    }

    std::unique_ptr<BlockIndex> fast_;
    std::unique_ptr<BlockIndex> slow_;
};

TEST_P(BlockIndexOrderingTest, SelectVictimsStopsAtTheByteTarget) {
    const auto keys = insert_keys_(*fast_, 5, "cold/");
    EXPECT_EQ(KeysOf(fast_->SelectVictims(250)),
              (std::vector<std::string>{keys[0], keys[1], keys[2]}));
    EXPECT_EQ(KeysOf(fast_->SelectVictims(CAPACITY)), keys);
    EXPECT_EQ(fast_->Stats().entry_count, keys.size());
    EXPECT_EQ(fast_->Stats().indexed_bytes, keys.size() * BLOCK_BYTES);
    // Selection is read-only: another round sees the same committed entries.
    EXPECT_EQ(KeysOf(fast_->SelectVictims(CAPACITY)), keys);
}

TEST_P(BlockIndexOrderingTest, IndexesAreIndependentAndZeroTargetsAreEmpty) {
    const auto fast_keys = insert_keys_(*fast_, 3, "own/");
    const auto slow_keys = insert_keys_(*slow_, 2, "other/");
    EXPECT_EQ(KeysOf(fast_->SelectVictims(CAPACITY)), fast_keys);
    EXPECT_EQ(KeysOf(slow_->SelectVictims(CAPACITY)), slow_keys);
    EXPECT_TRUE(fast_->SelectVictims(0).empty());
}

TEST_P(BlockIndexOrderingTest,
       CandidatesCarryLiveIdentityWithoutOwningStorage) {
    const auto committed = insert_(*fast_, "token/alpha");
    const auto victims = fast_->SelectVictims(BLOCK_BYTES);
    ASSERT_EQ(victims.size(), 1u);
    const auto& victim = victims.front();
    EXPECT_EQ(victim.key, committed.key);
    EXPECT_EQ(victim.size_bytes, BLOCK_BYTES);
    EXPECT_EQ(victim.tiler_id, FAST_TILER);
    EXPECT_EQ(victim.block_id, committed.block_id);
    EXPECT_EQ(victim.registration_id, committed.registration_id);
    ASSERT_TRUE(victim.registration.Lock());

    // Only the index and actual read snapshots retain physical allocations.
    // Keeping candidates alive must not pin either storage or registration.
    fast_->EraseById(committed.registration_id, committed.block_id).reset();
    handles_.erase(committed.key);
    EXPECT_EQ(pool_->Usage(), 0u);
    EXPECT_FALSE(victim.registration.Lock());
    EXPECT_TRUE(fast_->SelectVictims(CAPACITY).empty());
}

TEST_P(BlockIndexOrderingTest, EraseAndDrainRemoveTheirOrderingNodes) {
    const auto keys = insert_keys_(*fast_, 3, "deleted/");
    insert_keys_(*slow_, 2, "other/");
    const auto token = token_of_(keys[1]);
    ASSERT_NE(fast_->EraseById(token.registration_id, token.block_id), nullptr);
    EXPECT_EQ(KeysOf(fast_->SelectVictims(CAPACITY)),
              (std::vector<std::string>{keys[0], keys[2]}));
    EXPECT_EQ(fast_->Stats().entry_count, 2u);
    EXPECT_EQ(fast_->Stats().indexed_bytes, 2 * BLOCK_BYTES);

    auto drained = fast_->Drain();
    EXPECT_EQ(drained.size(), 2u);
    EXPECT_TRUE(fast_->SelectVictims(CAPACITY).empty());
    EXPECT_EQ(fast_->Stats().entry_count, 0u);
    EXPECT_EQ(slow_->SelectVictims(CAPACITY).size(), 2u);
    insert_(*fast_, "refilled");
    EXPECT_EQ(KeysOf(fast_->SelectVictims(CAPACITY)),
              (std::vector<std::string>{"refilled"}));
}

TEST_P(BlockIndexOrderingTest, AccessMovesAReadBlockBehindUntouchedBlocks) {
    const auto keys = insert_keys_(*fast_, 4, "heat/");
    for (int i = 0; i < 16; ++i) fast_->OnAccess(token_of_(keys[2]));
    EXPECT_EQ(KeysOf(fast_->SelectVictims(CAPACITY)),
              (std::vector<std::string>{keys[0], keys[1], keys[3], keys[2]}));
}

TEST_P(BlockIndexOrderingTest, StrategyDistinguishesRecencyFromFrequency) {
    const auto keys = insert_keys_(*fast_, 3, "strategy/");
    for (int i = 0; i < 16; ++i) fast_->OnAccess(token_of_(keys[0]));
    fast_->OnAccess(token_of_(keys[1]));
    fast_->OnAccess(token_of_(keys[2]));
    const auto expected =
        std::string_view(GetParam()) == "lru"
            ? keys
            : std::vector<std::string>{keys[1], keys[2], keys[0]};
    EXPECT_EQ(KeysOf(fast_->SelectVictims(CAPACITY)), expected);
}

TEST_P(BlockIndexOrderingTest, OnlyInsertionAndValidAccessesCountAsTouches) {
    const auto tracked = insert_(*fast_, "tracked");
    auto duplicate =
        fast_->Insert(make_completed_(tracked.key), handles_.at(tracked.key));
    ASSERT_FALSE(duplicate);
    EXPECT_EQ(duplicate.error(), ErrorCode::OBJECT_ALREADY_EXISTS);
    auto stale = tracked;
    ++stale.block_id.local_id;
    fast_->OnAccess(stale);

    // Frequency-based policies reach Warm on the third valid touch.
    fast_->OnAccess(tracked);
    insert_(*fast_, "first");
    EXPECT_EQ(KeysOf(fast_->SelectVictims(CAPACITY)),
              (std::vector<std::string>{"tracked", "first"}));
    fast_->OnAccess(tracked);
    insert_(*fast_, "second");
    const auto expected =
        std::string_view(GetParam()) == "lru"
            ? std::vector<std::string>{"first", "tracked", "second"}
            : std::vector<std::string>{"first", "second", "tracked"};
    EXPECT_EQ(KeysOf(fast_->SelectVictims(CAPACITY)), expected);
}

TEST_P(BlockIndexOrderingTest, OnlySketchDecayDemotesAnUntouchedBlock) {
    BlockIndexConfig config;
    config.type = GetParam();
    config.sketch_capacity = 1;
    config.band_warm_threshold = 7;
    config.band_hot_threshold = 10;
    auto index = CreateBlockIndex(config, FAST_TILER, CAPACITY);
    ASSERT_TRUE(index);
    auto& blocks = **index;
    const auto old = insert_(blocks, "old");
    for (int i = 0; i < 8; ++i) blocks.OnAccess(old);
    const bool decays = config.type == "tinylfu_lru";
    const auto due = blocks.MaintainIfDue(clock_);
    ASSERT_EQ(due, decays ? clock_.now + 20ms : Clock::time_point::max());

    // The tenth increment halves every counter to at most five. Selection
    // still uses the old bands until the worker gets to run.
    insert_(blocks, "new");
    clock_.now += 20ms - 1us;
    EXPECT_EQ(blocks.MaintainIfDue(clock_), due);
    const std::vector<std::string> old_first{"old", "new"};
    const std::vector<std::string> new_first{"new", "old"};
    EXPECT_EQ(KeysOf(blocks.SelectVictims(CAPACITY)),
              config.type == "lru" ? old_first : new_first);
    clock_.now += 1us;
    EXPECT_EQ(blocks.MaintainIfDue(clock_),
              decays ? clock_.now + 20ms : Clock::time_point::max());
    EXPECT_EQ(KeysOf(blocks.SelectVictims(CAPACITY)),
              config.type == "multi_lru" ? new_first : old_first);
}

TEST_F(BlockIndexFixture, DefaultBandsKeepAnOldHotKeyWarmUntilTheThirdReset) {
    BlockIndexConfig config;
    config.sketch_capacity = 3;  // Reset at 30 increments, default bands.
    auto index = CreateBlockIndex(config, FAST_TILER, CAPACITY);
    ASSERT_TRUE(index);
    auto& blocks = **index;

    // Each key must contribute four distinct counters, independent of the
    // platform's string hash. No other key may heat the untouched resident.
    std::vector<std::string> keys;
    for (int i = 0; i < 256 && keys.size() < 4; ++i) {
        FrequencySketch probe(config.sketch_capacity);
        for (const auto& key : keys) probe.Increment(StringHash{}(key));
        const auto candidate = "decay/" + std::to_string(i);
        probe.Increment(StringHash{}(candidate));
        if (probe.NonZeroCounterCount() == 4 * (keys.size() + 1)) {
            keys.push_back(candidate);
        }
    }
    ASSERT_EQ(keys.size(), 4u);
    const auto& old = keys[0];
    const auto& cold = keys[1];
    const auto& warm = keys[2];
    const auto& active = keys[3];

    FrequencySketch reference(config.sketch_capacity);
    auto touch = [&](const std::string& key, int count) {
        for (int i = 0; i < count; ++i) {
            if (tokens_.contains(key)) {
                blocks.OnAccess(token_of_(key));
            } else {
                insert_(blocks, key);
            }
            reference.Increment(StringHash{}(key));
        }
    };
    touch(old, 15);
    touch(cold, 1);
    touch(warm, 3);
    touch(active, 8);
    ASSERT_EQ(reference.Estimate(StringHash{}(old)), 15u);
    EXPECT_EQ(KeysOf(blocks.SelectVictims(CAPACITY)),
              (std::vector<std::string>{cold, warm, active, old}));

    for (const auto frequency : {7u, 3u, 1u}) {
        SCOPED_TRACE(frequency);
        // The warm key triggers each reset at counts 6, 8 and 12, so it
        // returns to Warm each time. Only the active key is reheated to 15.
        const auto epoch = reference.reset_count();
        for (int i = 0; i < 15 && reference.reset_count() == epoch; ++i) {
            touch(warm, 1);
        }
        ASSERT_EQ(reference.reset_count(), epoch + 1);
        touch(active, 15);
        ASSERT_EQ(reference.Estimate(StringHash{}(old)), frequency);
        ASSERT_EQ(
            BandOf(reference.Estimate(StringHash{}(warm)), BandThresholds{}),
            HeatBand::WARM);
        ASSERT_EQ(reference.Estimate(StringHash{}(active)), 15u);

        ASSERT_NO_FATAL_FAILURE(finish_sweep_(blocks, keys.size()));
        const std::vector<std::string> expected =
            frequency == 1 ? std::vector<std::string>{old, cold, warm, active}
                           : std::vector<std::string>{cold, old, warm, active};
        EXPECT_EQ(KeysOf(blocks.SelectVictims(CAPACITY)), expected);
    }
}

class TinyLfuMaintenanceTest : public BlockIndexFixture {
   protected:
    void SetUp() override {
        ASSERT_NO_FATAL_FAILURE(BlockIndexFixture::SetUp());
        BlockIndexConfig config;
        config.sketch_capacity = SKETCH_CAPACITY;
        // Even two colliding touches after halving leave a cold count (<= 9).
        config.band_warm_threshold = 10;
        config.band_hot_threshold = 12;
        auto index = CreateBlockIndex(config, FAST_TILER, CAPACITY);
        ASSERT_TRUE(index);
        index_ = std::move(*index);
    }

    // Mirror the increments to stop exactly at a real reset without assuming
    // any particular string hash. Keep only fully saturated residents.
    std::vector<std::string> fill_until_reset_(const std::string& prefix) {
        const auto epoch = reference_.reset_count();
        std::vector<std::string> keys;
        for (size_t i = 0; i < SKETCH_CAPACITY; ++i) {
            const auto key = prefix + std::to_string(i);
            const auto token = insert_(*index_, key);
            for (int touch = 0; touch < 15; ++touch) {
                if (touch > 0) index_->OnAccess(token);
                reference_.Increment(StringHash{}(key));
                if (reference_.reset_count() != epoch) {
                    index_->EraseById(token.registration_id, token.block_id);
                    return keys;
                }
            }
            keys.push_back(key);
        }
        ADD_FAILURE() << "Expected a sketch reset";
        return keys;
    }

    static constexpr size_t SKETCH_CAPACITY = 128;
    FrequencySketch reference_{SKETCH_CAPACITY};
    std::unique_ptr<BlockIndex> index_;
};

TEST_F(TinyLfuMaintenanceTest, EachIndexSchedulesFromItsOwnBatchCompletion) {
    const auto keys = fill_until_reset_("busy/");
    ASSERT_GT(keys.size(), 64u);
    auto idle = CreateBlockIndex(BlockIndexConfig{}, SLOW_TILER, CAPACITY);
    ASSERT_TRUE(idle);
    const auto start = clock_.now;
    const auto idle_due = (*idle)->MaintainIfDue(clock_);
    ASSERT_EQ(idle_due, start + 20ms);

    // Simulate time spent waiting for the lock and working on this batch.
    clock_.tick = 100us;
    const auto due = index_->MaintainIfDue(clock_);
    clock_.tick = 0us;
    ASSERT_EQ(due, start + 100us + 1ms);
    const auto partial = KeysOf(index_->SelectVictims(CAPACITY));
    clock_.now = due - 1us;
    EXPECT_EQ(index_->MaintainIfDue(clock_), due);
    EXPECT_EQ(KeysOf(index_->SelectVictims(CAPACITY)), partial);

    clock_.now = due;
    EXPECT_EQ(index_->MaintainIfDue(clock_), due + 1ms);
    EXPECT_NE(KeysOf(index_->SelectVictims(CAPACITY)), partial);
    EXPECT_EQ((*idle)->MaintainIfDue(clock_), idle_due);
}

TEST_F(TinyLfuMaintenanceTest, OverlappingResetsFinishTheSweepThenCatchUp) {
    const auto first = fill_until_reset_("first/");
    ASSERT_GT(first.size(), 64u);
    ASSERT_EQ(run_batch_(*index_), 1ms);
    const auto partial = KeysOf(index_->SelectVictims(CAPACITY));
    ASSERT_EQ(partial.size(), first.size());
    // At most 32 nodes moved from the MRU end to the cold tail.
    const auto oldest =
        std::find(partial.begin(), partial.end(), first.front());
    const size_t moved = oldest - partial.begin();
    ASSERT_GE(moved, 1u);
    ASSERT_LE(moved, 32u);
    EXPECT_EQ(partial.front(), first[first.size() - moved]);

    auto expected = fill_until_reset_("second/");
    ASSERT_GT(expected.size(), 32u);
    expected.insert(expected.end(), first.begin(), first.end());
    ASSERT_EQ(run_batch_(*index_), 250us);
    ASSERT_NO_FATAL_FAILURE(finish_sweep_(*index_, expected.size(), 250us));
    EXPECT_EQ(KeysOf(index_->SelectVictims(CAPACITY)), expected);
}

TEST_F(TinyLfuMaintenanceTest, AccessAndReplacementAdvanceTheLiveCursor) {
    auto expected = fill_until_reset_("before/");
    ASSERT_GT(expected.size(), 64u);
    ASSERT_EQ(run_batch_(*index_), 1ms);
    const auto partial = index_->SelectVictims(CAPACITY);
    ASSERT_EQ(partial.size(), expected.size());

    // The MRU of the remaining very-hot nodes is the next scan position.
    // Access moves it to cold, then erase and recreate its successor.
    const auto& accessed = partial.back();
    const auto& erased = partial[partial.size() - 2];
    index_->OnAccess(accessed);
    ASSERT_NE(index_->EraseById(erased.registration_id, erased.block_id),
              nullptr);
    auto replacement = insert_(*index_, erased.key);
    ASSERT_NE(replacement.block_id, erased.block_id);
    std::erase(expected, accessed.key);
    std::erase(expected, erased.key);
    expected.push_back(accessed.key);
    expected.push_back(erased.key);

    ASSERT_NO_FATAL_FAILURE(finish_sweep_(*index_, expected.size()));
    const auto victims = index_->SelectVictims(CAPACITY);
    ASSERT_EQ(KeysOf(victims), expected);
    EXPECT_EQ(victims.back().block_id, replacement.block_id);
}

TEST_F(TinyLfuMaintenanceTest, DrainDetachesTheCursorBetweenBatches) {
    const auto keys = fill_until_reset_("drain/");
    ASSERT_EQ(run_batch_(*index_), 1ms);
    ASSERT_EQ(index_->Drain().size(), keys.size());
    insert_(*index_, "refilled");
    EXPECT_EQ(run_batch_(*index_), 20ms);
    EXPECT_EQ(KeysOf(index_->SelectVictims(CAPACITY)),
              (std::vector<std::string>{"refilled"}));
}

TEST_F(TinyLfuMaintenanceTest, DestructionReleasesBlocksWithAPendingSweep) {
    fill_until_reset_("destroy/");
    ASSERT_EQ(run_batch_(*index_), 1ms);
    ASSERT_GT(pool_->Usage(), 0u);
    index_.reset();
    EXPECT_EQ(pool_->Usage(), 0u);
}

TEST_F(TinyLfuMaintenanceTest, ConcurrentMaintenanceSurvivesBlockReplacement) {
    constexpr size_t LANES = 2;
    constexpr size_t ROUNDS = 16;
    const auto seeds = fill_until_reset_("seed/");
    ASSERT_GT(seeds.size(), 64u);
    ASSERT_EQ(run_batch_(*index_), 1ms);
    // The last two victims are the next two nodes of the unfinished sweep.
    auto live = index_->SelectVictims(CAPACITY);
    ASSERT_EQ(live.size(), seeds.size());
    const size_t first_writer = live.size();
    for (size_t i = 0; i < SKETCH_CAPACITY; ++i) {
        live.push_back(insert_(*index_, "writer/" + std::to_string(i)));
    }
    const auto keys = KeysOf(live);
    const std::unordered_set<std::string> expected(keys.begin(), keys.end());
    ASSERT_EQ(expected.size(), live.size());
    ASSERT_LE(live.size(), BlockIndexConfig{}.max_victim_candidates);

    // Choose an unscanned seed with at least one counter untouched by every
    // writer. It must cool below the threshold regardless of thread order.
    FrequencySketch touched(SKETCH_CAPACITY);
    for (size_t i = first_writer - LANES; i < keys.size(); ++i) {
        touched.Increment(StringHash{}(keys[i]));
    }
    const auto seed_end = keys.begin() + first_writer - LANES;
    const auto oldest = std::find(keys.begin(), seed_end, seeds.front());
    const auto untouched = std::find_if(oldest, seed_end, [&](const auto& key) {
        return touched.Estimate(StringHash{}(key)) == 0;
    });
    ASSERT_NE(untouched, seed_end);

    // Freeze the fixture maps. Only one worker updates each live token.
    const auto& registrations = handles_;
    auto replace = [&](BlockToken& token) {
        const auto& registration = registrations.at(token.key);
        ASSERT_NE(index_->Erase(registration, token.block_id), nullptr);
        auto inserted =
            index_->Insert(make_completed_(token.key), registration);
        ASSERT_TRUE(inserted) << token.key << " " << toString(inserted.error());
        EXPECT_NE(inserted->Id(), token.block_id);
        index_->OnAccess(token);
        EXPECT_EQ(index_->Erase(registration, token.block_id), nullptr);
        token.block_id = inserted->Id();
    };

    // Each lane pairs a writer with a replacement worker. Selection and
    // maintenance join every round. A failed step still reaches the next round.
    std::barrier round(2 * LANES + 2);
    std::vector<std::thread> workers;
    auto launch = [&](auto step) {
        workers.emplace_back([&, step] {
            for (size_t i = 0; i < ROUNDS; ++i) {
                round.arrive_and_wait();
                step();
            }
        });
    };
    for (size_t lane = 0; lane < LANES; ++lane) {
        launch([&, lane] {
            replace(live[first_writer + lane]);
            auto read = token_of_(keys[first_writer - 1 - lane]);
            const auto& registration = registrations.at(read.key);
            for (size_t i = first_writer + lane; i < live.size(); i += LANES) {
                // Reheat enough distinct keys to reset the sketch mid-sweep.
                for (int hit = 0; hit < 15; ++hit) index_->OnAccess(live[i]);
                if (auto block = index_->Lookup(registration)) {
                    read.block_id = block->Id();
                    index_->OnAccess(read);  // May already be stale.
                }
            }
        });
        launch([&, lane] {
            for (int i = 0; i < 16; ++i) replace(live[first_writer - 1 - lane]);
        });
    }
    launch([&] {
        auto missing = expected;
        for (const auto& token : index_->SelectVictims(CAPACITY)) {
            EXPECT_EQ(missing.erase(token.key), 1u) << token.key;
        }
        // Only the four keys between erase and insert may be absent.
        for (size_t i = first_writer - LANES; i < first_writer + LANES; ++i) {
            missing.erase(keys[i]);
        }
        EXPECT_TRUE(missing.empty());
    });

    // The test thread is the sole maintenance worker and clock owner.
    bool saw_catch_up = false;
    for (size_t i = 0; i < ROUNDS; ++i) {
        round.arrive_and_wait();
        if (run_batch_(*index_) == 250us) saw_catch_up = true;
    }
    for (auto& worker : workers) worker.join();
    EXPECT_TRUE(saw_catch_up);

    // At most one unfinished sweep and one catch-up sweep remain.
    for (size_t i = 0; i < 2 * live.size(); ++i) {
        if (run_batch_(*index_) == 20ms) break;
    }
    ASSERT_EQ(run_batch_(*index_), 20ms);
    const auto stats = index_->Stats();
    EXPECT_EQ(stats.entry_count, live.size());
    EXPECT_EQ(stats.indexed_bytes, live.size() * BLOCK_BYTES);
    const auto victims = index_->SelectVictims(CAPACITY);
    std::unordered_map<std::string, BlockId> missing;
    for (const auto& token : live) missing.emplace(token.key, token.block_id);
    for (const auto& token : victims) {
        const auto it = missing.find(token.key);
        ASSERT_NE(it, missing.end()) << token.key;
        EXPECT_EQ(it->second, token.block_id);
        auto block = index_->Lookup(registrations.at(token.key));
        ASSERT_TRUE(block);
        EXPECT_EQ(block->Id(), token.block_id);
        missing.erase(it);
    }
    ASSERT_TRUE(missing.empty());
    // The cooled seed must now precede the first batch's cold tail.
    const auto order = KeysOf(victims);
    const auto tail = std::find(order.begin(), order.end(), keys.front());
    EXPECT_NE(std::find(order.begin(), tail, *untouched), tail);
    for (size_t i = first_writer - LANES; i < first_writer + LANES; ++i) {
        index_->OnAccess(token_of_(keys[i]));
    }
    EXPECT_EQ(KeysOf(index_->SelectVictims(CAPACITY)), order);
    EXPECT_EQ(index_->Drain().size(), live.size());
    EXPECT_EQ(pool_->Usage(), 0u);
}

TEST_P(BlockIndexOrderingTest, StaleCandidatesAndAccessesPreserveAReplacement) {
    const auto old = insert_(*fast_, "rewritten");
    ASSERT_NE(fast_->EraseById(old.registration_id, old.block_id), nullptr);
    const auto replacement = insert_(*fast_, "rewritten");
    insert_(*fast_, "untouched");
    ASSERT_NE(replacement.block_id, old.block_id);
    ASSERT_EQ(replacement.registration_id, old.registration_id);

    for (int i = 0; i < 16; ++i) fast_->OnAccess(old);
    EXPECT_EQ(fast_->EraseById(old.registration_id, old.block_id), nullptr);
    auto registration = replacement.registration.Lock();
    ASSERT_TRUE(registration);
    auto found = fast_->Lookup(*registration);
    ASSERT_TRUE(found);
    EXPECT_EQ(found->Id(), replacement.block_id);
    EXPECT_EQ(KeysOf(fast_->SelectVictims(CAPACITY)),
              (std::vector<std::string>{"rewritten", "untouched"}));
}

TEST_P(BlockIndexOrderingTest, ForeignTilerAccessDoesNotReorderAnEntry) {
    auto foreign = insert_(*fast_, "first");
    insert_(*fast_, "second");
    foreign.tiler_id = SLOW_TILER;
    foreign.block_id.tiler_id = SLOW_TILER;
    for (int i = 0; i < 16; ++i) fast_->OnAccess(foreign);
    EXPECT_EQ(KeysOf(fast_->SelectVictims(CAPACITY)),
              (std::vector<std::string>{"first", "second"}));
}

TEST_P(BlockIndexOrderingTest, OneRoundRespectsTheCandidateLimit) {
    auto bounded = make_index_(FAST_TILER, 2);
    const auto keys = insert_keys_(*bounded, 5, "bounded/");
    EXPECT_EQ(KeysOf(bounded->SelectVictims(CAPACITY)),
              (std::vector<std::string>{keys[0], keys[1]}));
    EXPECT_EQ(bounded->Stats().entry_count, 5u);
}

TEST_P(BlockIndexOrderingTest, ConcurrentMutationAndSelectionRemainConsistent) {
    constexpr size_t THREADS = 4;
    constexpr size_t ROUNDS = 100;
    std::vector<BlockRegistrationHandle> registrations;
    for (size_t i = 0; i < THREADS; ++i) {
        auto registered = registry_.Register("racing/" + std::to_string(i));
        ASSERT_TRUE(registered);
        registrations.push_back(*registered);
    }
    std::atomic<size_t> failures{0};
    std::vector<std::thread> threads;
    for (size_t i = 0; i < THREADS; ++i) {
        threads.emplace_back([&, i] {
            const auto& registration = registrations[i];
            for (size_t round = 0; round < ROUNDS; ++round) {
                auto inserted = fast_->Insert(
                    make_completed_(registration.Key()), registration);
                if (!inserted) {
                    ++failures;
                    continue;
                }
                BlockToken token;
                token.key = inserted->Key();
                token.registration_id = registration.Id();
                token.registration = registration.Downgrade();
                token.tiler_id = FAST_TILER;
                token.block_id = inserted->Id();
                token.size_bytes = inserted->Size();
                fast_->OnAccess(token);
                if (!fast_->Lookup(registration)) ++failures;
                const auto victims = fast_->SelectVictims(CAPACITY);
                bool selected = false;
                for (const auto& victim : victims) {
                    if (victim.block_id == token.block_id) selected = true;
                }
                // Each thread owns its registration, so its committed block
                // stays present throughout this selection despite other
                // writers.
                if (!selected) ++failures;
                if (!fast_->Erase(registration, token.block_id)) ++failures;
            }
        });
    }
    for (auto& thread : threads) thread.join();
    EXPECT_EQ(failures.load(), 0u);
    EXPECT_EQ(fast_->Stats().entry_count, 0u);
    EXPECT_EQ(fast_->Stats().indexed_bytes, 0u);
    EXPECT_TRUE(fast_->SelectVictims(CAPACITY).empty());
    EXPECT_EQ(pool_->Usage(), 0u);
}

INSTANTIATE_TEST_SUITE_P(Orderings, BlockIndexOrderingTest,
                         ::testing::Values("lru", "multi_lru", "tinylfu_lru"));

}  // namespace
}  // namespace mooncake
