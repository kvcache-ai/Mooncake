// Component tests for EvictEngine.
//
// The invariant this file exists to protect: detaching an entry from an index
// is a *logical* removal, and the physical bytes only come back when the last
// snapshot of them is released. A round therefore reports two numbers, and the
// second one is read from the pool rather than summed from the victim list --
// reporting a still-referenced block as reclaimed would tell a caller to
// expect an allocation to succeed when nothing was freed.
//
// The engine is driven directly here: rounds, the deadline and the try_evict
// switch belong to AllocateWithPolicy, so every ReclaimOneRound below is one
// call by one caller, never a loop.
//
// Time is injected. The reclaim deadline moves because ManualClock was
// advanced, never because a thread waited.

#include "client/data_manager/evict_engine.h"

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "client/data_manager_types.h"
#include "client/data_manager/block.h"
#include "client/data_manager/block_pool.h"
#include "client/data_manager/block_registry.h"
#include "client/data_manager/event_center.h"
#include "client/data_manager/frequency_tracker.h"
#include "client/data_manager/p2p_local_copy_engine.h"
#include "client/data_manager/migration_engine.h"
#include "client/data_manager/block_index.h"
#include "client/data_manager/tiler_manager.h"
#include "client/data_manager/common.h"
#include "common/types.h"

namespace mooncake {
namespace {

using namespace std::chrono_literals;

constexpr size_t TEST_BLOCK_SIZE = 4096;
constexpr size_t FAST_CAPACITY = 4u << 20;
constexpr size_t SLOW_CAPACITY = 4u << 20;
constexpr UUID UNKNOWN_TILER{0xdead, 0xbeef};

/**
 * @class ManualClock
 * @brief The only time source in this file. Its origin is unrelated to the
 *        real steady clock, so a test that accidentally depended on wall time
 *        would fail rather than pass slowly.
 */
class ManualClock final : public Clock {
   public:
    time_point now() const override {
        return now_.load(std::memory_order_acquire);
    }

    void advance(std::chrono::milliseconds delta) {
        now_.store(now_.load(std::memory_order_acquire) + delta,
                   std::memory_order_release);
    }

   private:
    std::atomic<time_point> now_{Clock::time_point{} + 24h};
};

/**
 * @class AcceptingSink
 * @brief Swallows the facts the tilers publish.
 *
 * Victim ordering belongs to the injected BlockIndex. This sink gives the
 * tilers somewhere to publish their lifecycle facts.
 */
class AcceptingSink final : public EventSink {
   public:
    QueuePushResult publish(BlockEvent) override {
        return QueuePushResult::ENQUEUED;
    }
};

// A replaceable backend can return candidates captured before a concurrent
// mutation. Inject such a candidate at this boundary without corrupting the
// real index's unified membership or ordering.
class CandidateInjectingIndex final : public BlockIndex {
   public:
    explicit CandidateInjectingIndex(std::unique_ptr<BlockIndex> delegate)
        : delegate_(std::move(delegate)) {}

    void inject(BlockToken token) { injected_.push_back(std::move(token)); }

    tl::expected<ImmutableBlock, ErrorCode> insert(
        CompletedBlock&& block,
        const BlockRegistrationHandle& registration) override {
        return delegate_->insert(std::move(block), registration);
    }
    std::optional<ImmutableBlock> lookup(
        const BlockRegistrationHandle& registration) const override {
        return delegate_->lookup(registration);
    }
    BlockEntryPtr erase(const BlockRegistrationHandle& registration,
                        std::optional<BlockId> expected_id) override {
        return delegate_->erase(registration, expected_id);
    }
    BlockEntryPtr erase_by_id(RegistrationId id,
                              std::optional<BlockId> expected_id) override {
        return delegate_->erase_by_id(id, expected_id);
    }
    void on_access(const BlockToken& token) override {
        delegate_->on_access(token);
    }
    std::vector<BlockToken> select_victims(size_t target_bytes) override {
        if (target_bytes == 0) return {};
        std::vector<BlockToken> victims;
        victims.swap(injected_);
        size_t selected_bytes = 0;
        for (const auto& token : victims) selected_bytes += token.size_bytes;
        if (selected_bytes < target_bytes) {
            auto live =
                delegate_->select_victims(target_bytes - selected_bytes);
            for (auto& token : live) victims.push_back(std::move(token));
        }
        return victims;
    }
    std::vector<BlockEntryPtr> snapshot_shard(size_t shard_id) const override {
        return delegate_->snapshot_shard(shard_id);
    }
    std::vector<BlockEntryPtr> drain() override {
        injected_.clear();
        return delegate_->drain();
    }
    size_t shard_count() const override { return delegate_->shard_count(); }
    BlockIndexStats stats() const override { return delegate_->stats(); }
    UUID tiler_id() const override { return delegate_->tiler_id(); }
    size_t shard_for(RegistrationId id) const override {
        return delegate_->shard_for(id);
    }

   private:
    std::unique_ptr<BlockIndex> delegate_;
    std::vector<BlockToken> injected_;
};

std::vector<uint8_t> Pattern(size_t size, uint8_t seed) {
    std::vector<uint8_t> out(size);
    for (size_t i = 0; i < size; ++i) {
        out[i] = static_cast<uint8_t>((i * 31 + seed) & 0xff);
    }
    return out;
}

std::span<const std::byte> AsBytes(const std::vector<uint8_t>& data) {
    return {reinterpret_cast<const std::byte*>(data.data()), data.size()};
}

std::span<std::byte> AsWritableBytes(std::vector<uint8_t>& data) {
    return {reinterpret_cast<std::byte*>(data.data()), data.size()};
}

}  // namespace

class EvictEngineTest : public ::testing::Test {
   protected:
    static void SetUpTestSuite() {
        static std::once_flag logging_once;
        std::call_once(logging_once, [] {
            google::InitGoogleLogging("EvictEngineTest");
            FLAGS_logtostderr = 1;
        });
    }

    void SetUp() override {
        storage_dir_ = std::filesystem::temp_directory_path() /
                       ("mooncake_p2p_evict_" +
                        std::to_string(reinterpret_cast<uintptr_t>(this)));
        std::filesystem::remove_all(storage_dir_);
        std::filesystem::create_directories(storage_dir_);

        clock_ = std::make_shared<ManualClock>();
        registry_ = BlockRegistry(BlockRegistryConfig{/*shard_count=*/8});
        sink_ = std::make_shared<AcceptingSink>();

        auto fast = make_dram_tiler_(/*priority=*/100, FAST_CAPACITY);
        auto slow = make_ssd_tiler_(/*priority=*/10, SLOW_CAPACITY);
        ASSERT_NE(fast, nullptr);
        ASSERT_NE(slow, nullptr);
        fast_ = fast.get();
        slow_ = slow.get();
        tilers_.by_priority.push_back(std::move(fast));
        tilers_.by_priority.push_back(std::move(slow));
        tilers_.rebuild();

        tracker_ = std::make_shared<FrequencyTracker>();

        for (auto* tiler : tilers_.all()) {
            tiler->set_event_publisher(EventPublisher(sink_));
        }

        callbacks_.remove_replica =
            [this](std::string_view key,
                   const UUID& tier_id) -> tl::expected<void, ErrorCode> {
            std::lock_guard<std::mutex> lock(removed_mu_);
            removed_.emplace_back(std::string(key), tier_id);
            return {};
        };

        migration_ = std::make_unique<MigrationEngine>(
            &tilers_, &registry_, &copier_, &callbacks_,
            [this](const UUID& tiler_id, size_t size, size_t alignment,
                   AllocationSource) -> tl::expected<MutableBlock, ErrorCode> {
                TilerManager* tiler = tilers_.find(tiler_id);
                if (tiler == nullptr) {
                    return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
                }
                return tiler->allocate(size, alignment);
            });
        evict_ = std::make_unique<EvictEngine>(
            &tilers_, &registry_, &callbacks_, clock_,
            [this](const std::string& key) {
                std::lock_guard<std::mutex> lock(removed_mu_);
                orphaned_.push_back(key);
            });
    }

    void TearDown() override {
        evict_.reset();
        migration_.reset();
        tilers_ = MultiTiler{};
        std::filesystem::remove_all(storage_dir_);
    }

    std::unique_ptr<TilerManager> make_dram_tiler_(int32_t priority,
                                                   size_t capacity) {
        DramArenaConfig arena;
        arena.capacity_bytes = capacity;
        // Alignment 1 makes usage() exactly the sum of the block sizes, so the
        // free_bytes bracket can be asserted as equalities rather than bounds.
        arena.alignment = 1;
        DramBlockPoolConfig pool_config;
        pool_config.arenas.push_back(arena);

        auto pool = CreateBlockPool(BlockPoolConfig(pool_config),
                                    std::shared_ptr<TransferEngine>{});
        if (!pool) {
            ADD_FAILURE() << "CreateBlockPool(DRAM) failed: "
                          << ToString(pool.error());
            return nullptr;
        }
        LogicalTilerConfig logical;
        logical.tiler_id = GenerateUuid();
        logical.memory_type = MemoryType::DRAM;
        logical.priority = priority;
        logical.tags = {"fast"};
        auto index = CreateBlockIndex(BlockIndexConfig{}, logical.tiler_id,
                                      (*pool)->capacity());
        if (!index) {
            ADD_FAILURE() << "CreateBlockIndex failed: "
                          << ToString(index.error());
            return nullptr;
        }
        return std::make_unique<TilerManager>(
            logical,
            std::make_unique<CandidateInjectingIndex>(std::move(index.value())),
            std::move(pool.value()), registry_, EventPublisher());
    }

    std::unique_ptr<TilerManager> make_ssd_tiler_(int32_t priority,
                                                  size_t capacity) {
        SSDDeviceConfig device;
        device.file_path = (storage_dir_ / "slow.data").string();
        device.capacity_bytes = capacity;
        SSDBlockPoolConfig pool_config;
        pool_config.devices.push_back(device);

        auto pool = CreateBlockPool(BlockPoolConfig(pool_config),
                                    std::shared_ptr<TransferEngine>{});
        if (!pool) {
            ADD_FAILURE() << "CreateBlockPool(SSD) failed: "
                          << ToString(pool.error());
            return nullptr;
        }
        LogicalTilerConfig logical;
        logical.tiler_id = GenerateUuid();
        logical.memory_type = MemoryType::NVME;
        logical.priority = priority;
        logical.tags = {"slow"};
        auto index = CreateBlockIndex(BlockIndexConfig{}, logical.tiler_id,
                                      (*pool)->capacity());
        if (!index) {
            ADD_FAILURE() << "CreateBlockIndex failed: "
                          << ToString(index.error());
            return nullptr;
        }
        return std::make_unique<TilerManager>(
            logical,
            std::make_unique<CandidateInjectingIndex>(std::move(index.value())),
            std::move(pool.value()), registry_, EventPublisher());
    }

    /** Allocate, fill and register `key`, returning the caller's snapshot. */
    ImmutableBlock commit_(TilerManager& tiler, std::string_view key,
                           uint8_t seed) {
        const std::vector<uint8_t> payload = Pattern(TEST_BLOCK_SIZE, seed);
        auto allocated = tiler.allocate(payload.size());
        CHECK(allocated.has_value()) << "test setup: Allocate failed";
        CHECK(allocated->write(0, AsBytes(payload)).has_value());
        auto completed =
            std::move(allocated.value()).complete(std::string(key));
        CHECK(completed.has_value()) << "test setup: Complete failed";
        auto registered =
            tiler.register_block(key, std::move(completed.value()));
        CHECK(registered.has_value()) << "test setup: Register failed";
        return std::move(registered.value());
    }

    /** Drops the snapshot, so the index is the only holder of the bytes. */
    void commit_and_forget_(TilerManager& tiler, std::string_view key,
                            uint8_t seed) {
        commit_(tiler, key, seed);
    }

    BlockRegistrationHandle handle_for_(std::string_view key) {
        auto handle = registry_.match(key);
        CHECK(handle.has_value()) << "test setup: no live registration";
        return handle.value();
    }

    bool present_(TilerManager& tiler, std::string_view key) {
        auto handle = registry_.match(key);
        if (!handle.has_value()) return false;
        return tiler.match(handle.value()).has_value();
    }

    /**
     * @brief A read of the key, the way the data plane reports one.
     *
     * Through TilerManager::notify_access, which is what DataManager::Get
     * calls: it updates the tier's eviction ordering and publishes the fact.
     * Feeding the policy directly would leave the ordering that actually
     * chooses victims untouched, so the test would assert nothing.
     */
    void record_access_(TilerManager& tiler, std::string_view key) {
        auto handle = registry_.match(key);
        CHECK(handle.has_value()) << "test setup: no live registration";
        auto block = tiler.match(handle.value());
        CHECK(block.has_value()) << "test setup: no replica to read";
        tiler.notify_access(handle.value(), block.value());
    }

    /** Offer a candidate captured before a mutation through the test backend.
     */
    void inject_stale_token_(TilerManager& tiler,
                             const BlockRegistrationHandle& handle,
                             const BlockId& block_id, size_t size_bytes) {
        BlockToken token;
        token.key = handle.key();
        token.registration_id = handle.id();
        token.registration = handle.downgrade();
        token.tiler_id = tiler.id();
        token.block_id = block_id;
        token.size_bytes = size_bytes;
        auto* index = dynamic_cast<CandidateInjectingIndex*>(tiler.index());
        CHECK(index != nullptr);
        index->inject(std::move(token));
    }

    ReclaimRequest request_for_(size_t target_bytes) const {
        ReclaimRequest request;
        request.tiler_id = fast_->id();
        request.source = AllocationSource::PUT;
        request.allocation_size = TEST_BLOCK_SIZE;
        request.reclaim_target_bytes = target_bytes;
        request.round = 0;
        request.deadline = clock_->now() + 10s;
        return request;
    }

    BlockToken evict_token_(const BlockRegistrationHandle& registration,
                            const UUID& source_tiler,
                            const BlockId& block_id) const {
        BlockToken token;
        token.key = registration.key();
        token.registration_id = registration.id();
        token.registration = registration.downgrade();
        token.tiler_id = source_tiler;
        token.block_id = block_id;
        return token;
    }

    /** Keys whose last replica went with an eviction. */
    std::vector<std::string> get_orphaned_() const {
        std::lock_guard<std::mutex> lock(removed_mu_);
        return orphaned_;
    }

    std::vector<std::pair<std::string, UUID>> removed_replicas_() const {
        std::lock_guard<std::mutex> lock(removed_mu_);
        return removed_;
    }

    std::filesystem::path storage_dir_;
    std::shared_ptr<ManualClock> clock_;
    BlockRegistry registry_;
    std::shared_ptr<FrequencyTracker> tracker_;
    std::shared_ptr<AcceptingSink> sink_;
    MultiTiler tilers_;
    TilerManager* fast_ = nullptr;
    TilerManager* slow_ = nullptr;
    P2PLocalCopyEngine copier_{LocalTransferConfig{}};
    mutable std::mutex removed_mu_;
    std::vector<std::string> orphaned_;
    std::vector<std::pair<std::string, UUID>> removed_;
    MetadataCallbacks callbacks_;
    std::unique_ptr<MigrationEngine> migration_;
    std::unique_ptr<EvictEngine> evict_;
};

// A round is sized by the caller's target, not by the tier: reclaiming more
// than was asked for would throw away hot data the caller never needed freed.
TEST_F(EvictEngineTest, ColdestVictimsGoFirstAndTheRoundStopsAtTheTarget) {
    for (int i = 0; i < 6; ++i) {
        commit_and_forget_(*fast_, "evict/cold/" + std::to_string(i),
                           static_cast<uint8_t>(i));
    }
    ASSERT_EQ(fast_->index_stats().entry_count, 6U);

    auto result = evict_->reclaim_one_round(request_for_(2 * TEST_BLOCK_SIZE));
    ASSERT_TRUE(result.has_value()) << ToString(result.error());

    EXPECT_EQ(result->candidates_examined, 2U);
    EXPECT_EQ(result->logically_detached_bytes, 2 * TEST_BLOCK_SIZE);
    EXPECT_EQ(result->physically_reclaimed_bytes, 2 * TEST_BLOCK_SIZE);
    EXPECT_FALSE(result->deadline_reached);

    // The two oldest committed keys went; the other four stayed.
    EXPECT_FALSE(present_(*fast_, "evict/cold/0"));
    EXPECT_FALSE(present_(*fast_, "evict/cold/1"));
    for (int i = 2; i < 6; ++i) {
        EXPECT_TRUE(present_(*fast_, "evict/cold/" + std::to_string(i)))
            << "round drained past its target at index " << i;
    }
    EXPECT_EQ(fast_->index_stats().entry_count, 4U);

    const auto removed = removed_replicas_();
    ASSERT_EQ(removed.size(), 2U);
    EXPECT_EQ(removed[0].first, "evict/cold/0");
    EXPECT_EQ(removed[0].second, fast_->id());
    EXPECT_EQ(removed[1].first, "evict/cold/1");
}

// Recency and frequency, not commit order, decide who goes first: a key that
// has been read is banded warmer and must outlive the untouched ones.
TEST_F(EvictEngineTest, AReadKeyIsNotTheFirstVictimDespiteBeingOldest) {
    for (int i = 0; i < 4; ++i) {
        commit_and_forget_(*fast_, "evict/warm/" + std::to_string(i),
                           static_cast<uint8_t>(i));
    }
    for (int i = 0; i < 3; ++i) record_access_(*fast_, "evict/warm/0");

    auto result = evict_->reclaim_one_round(request_for_(2 * TEST_BLOCK_SIZE));
    ASSERT_TRUE(result.has_value()) << ToString(result.error());
    EXPECT_EQ(result->logically_detached_bytes, 2 * TEST_BLOCK_SIZE);

    EXPECT_TRUE(present_(*fast_, "evict/warm/0"));
    EXPECT_FALSE(present_(*fast_, "evict/warm/1"));
    EXPECT_FALSE(present_(*fast_, "evict/warm/2"));
    EXPECT_TRUE(present_(*fast_, "evict/warm/3"));
}

// The central distinction. A reader's snapshot keeps the bytes alive, so the
// round detached them logically but freed nothing; reporting them as
// reclaimed would tell AllocateWithPolicy to retry an allocation that has no
// more room than before.
TEST_F(EvictEngineTest, ADetachedButHeldVictimIsNotReportedAsReclaimed) {
    ImmutableBlock held = commit_(*fast_, "evict/held", 0x11);
    ASSERT_TRUE(static_cast<bool>(held));
    commit_and_forget_(*fast_, "evict/held/other", 0x12);
    const size_t usage_before = fast_->usage();

    auto result = evict_->reclaim_one_round(request_for_(TEST_BLOCK_SIZE));
    ASSERT_TRUE(result.has_value()) << ToString(result.error());

    EXPECT_EQ(result->candidates_examined, 1U);
    EXPECT_EQ(result->logically_detached_bytes, TEST_BLOCK_SIZE);
    EXPECT_EQ(result->physically_reclaimed_bytes, 0U);
    EXPECT_EQ(result->free_bytes_after, result->free_bytes_before);
    EXPECT_EQ(fast_->usage(), usage_before);

    // Logically gone for every new lookup, physically still there.
    EXPECT_FALSE(present_(*fast_, "evict/held"));
    std::vector<uint8_t> readback(TEST_BLOCK_SIZE, 0);
    ASSERT_TRUE(held.read(0, AsWritableBytes(readback)).has_value());
    EXPECT_EQ(readback, Pattern(TEST_BLOCK_SIZE, 0x11));

    // Only the last reader going away gives the space back.
    held = ImmutableBlock();
    EXPECT_EQ(fast_->usage(), usage_before - TEST_BLOCK_SIZE);
}

// The bracket is what the pool reported before and after, not an accumulator
// over the victims: an allocation nobody indexed still occupies space, and a
// caller that trusted a victim-derived number would over-count its room.
TEST_F(EvictEngineTest, FreeBytesAreReadFromThePoolAroundTheRound) {
    for (int i = 0; i < 4; ++i) {
        commit_and_forget_(*fast_, "evict/bracket/" + std::to_string(i),
                           static_cast<uint8_t>(i));
    }
    // Allocated but never completed or registered: invisible to the index and
    // to the policy, yet very much charged to the pool.
    auto reserved = fast_->allocate(TEST_BLOCK_SIZE);
    ASSERT_TRUE(reserved.has_value()) << ToString(reserved.error());

    const size_t free_before = fast_->free_bytes();
    ASSERT_EQ(free_before, FAST_CAPACITY - 5 * TEST_BLOCK_SIZE);

    auto result = evict_->reclaim_one_round(request_for_(2 * TEST_BLOCK_SIZE));
    ASSERT_TRUE(result.has_value()) << ToString(result.error());

    EXPECT_EQ(result->free_bytes_before, free_before);
    EXPECT_EQ(result->free_bytes_after, fast_->free_bytes());
    EXPECT_EQ(result->free_bytes_after, FAST_CAPACITY - 3 * TEST_BLOCK_SIZE);
    EXPECT_EQ(result->physically_reclaimed_bytes,
              result->free_bytes_after - result->free_bytes_before);
}

// A token names a block, not a key. The block under this key was replaced
// while the policy still remembered the old one; honouring the token would
// drop the live replacement.
TEST_F(EvictEngineTest, AReplacedBlockIsSkippedAndTheLiveOneSurvives) {
    const std::string key = "evict/replaced";
    ImmutableBlock first = commit_(*fast_, key, 0x21);
    ASSERT_TRUE(static_cast<bool>(first));
    const BlockRegistrationHandle registration = handle_for_(key);

    const BlockId first_id = first.id();
    ASSERT_TRUE(fast_->delete_key(registration, first.id()).has_value());
    first = ImmutableBlock();
    const std::vector<uint8_t> payload = Pattern(TEST_BLOCK_SIZE, 0x22);
    auto allocated = fast_->allocate(payload.size());
    ASSERT_TRUE(allocated.has_value());
    ASSERT_TRUE(allocated->write(0, AsBytes(payload)).has_value());
    auto completed = std::move(allocated.value()).complete(key);
    ASSERT_TRUE(completed.has_value());
    auto second =
        fast_->register_with_handle(std::move(completed.value()), registration);
    ASSERT_TRUE(second.has_value()) << ToString(second.error());

    // Offer the candidate that was captured before the replacement.
    inject_stale_token_(*fast_, registration, first_id, TEST_BLOCK_SIZE);

    auto result = evict_->reclaim_one_round(request_for_(TEST_BLOCK_SIZE));
    ASSERT_TRUE(result.has_value()) << ToString(result.error());

    EXPECT_EQ(result->candidates_examined, 1U);
    EXPECT_EQ(result->logically_detached_bytes, 0U);
    EXPECT_EQ(result->physically_reclaimed_bytes, 0U);
    EXPECT_EQ(evict_->stats().victims_stale, 1U);
    EXPECT_EQ(evict_->stats().victims_detached, 0U);

    auto live = fast_->match(registration);
    ASSERT_TRUE(live.has_value());
    EXPECT_EQ(live->id(), second->id());
    std::vector<uint8_t> readback(TEST_BLOCK_SIZE, 0);
    ASSERT_TRUE(live->read(0, AsWritableBytes(readback)).has_value());
    EXPECT_EQ(readback, payload);
    EXPECT_TRUE(removed_replicas_().empty());

    // Skipping the stale candidate must leave the live block selectable.
    const auto candidates = fast_->index()->select_victims(TEST_BLOCK_SIZE);
    ASSERT_EQ(candidates.size(), 1U);
    EXPECT_EQ(candidates[0].block_id, second->id());
}

// Delete-then-recreate gives the key a new identity. The old token upgrades
// and even matches a block, so only the canonical check stands between it and
// the data a caller has just written under the same name.
TEST_F(EvictEngineTest, ARetiredRegistrationIsSkippedAndTheNewKeySurvives) {
    const std::string key = "evict/recreated";
    ImmutableBlock first = commit_(*fast_, key, 0x31);
    ASSERT_TRUE(static_cast<bool>(first));
    // Held on purpose: the weak handle in the victim must still upgrade, so
    // the skip is decided by retirement and canonicality, not by a dead
    // pointer.
    const BlockRegistrationHandle retired = handle_for_(key);

    {
        auto guard = retired.lock_mutation();
        retired.retire(guard);
    }
    ImmutableBlock recreated = commit_(*fast_, key, 0x32);
    ASSERT_TRUE(static_cast<bool>(recreated));
    ASSERT_NE(recreated.registration(), retired.id());

    auto result = evict_->reclaim_one_round(request_for_(TEST_BLOCK_SIZE));
    ASSERT_TRUE(result.has_value()) << ToString(result.error());

    EXPECT_EQ(result->candidates_examined, 1U);
    EXPECT_EQ(result->logically_detached_bytes, 0U);
    EXPECT_EQ(evict_->stats().victims_stale, 1U);

    // The key a caller can see today is untouched.
    EXPECT_TRUE(present_(*fast_, key));
    auto live = fast_->match(handle_for_(key));
    ASSERT_TRUE(live.has_value());
    EXPECT_EQ(live->id(), recreated.id());
    EXPECT_TRUE(removed_replicas_().empty());
}

// A request thread waits on this round. Overrunning the deadline would turn a
// full tier into a latency cliff, so an expired deadline means no candidate is
// even examined -- and the round still returns instead of retrying.
TEST_F(EvictEngineTest, AnExpiredDeadlineExaminesNothingAndRemovesNothing) {
    for (int i = 0; i < 6; ++i) {
        commit_and_forget_(*fast_, "evict/deadline/" + std::to_string(i),
                           static_cast<uint8_t>(i));
    }
    const size_t usage_before = fast_->usage();

    ReclaimRequest request = request_for_(3 * TEST_BLOCK_SIZE);
    request.deadline = clock_->now() + 10ms;
    clock_->advance(20ms);

    auto result = evict_->reclaim_one_round(request);
    ASSERT_TRUE(result.has_value()) << ToString(result.error());

    EXPECT_TRUE(result->deadline_reached);
    EXPECT_EQ(result->candidates_examined, 0U);
    EXPECT_EQ(result->logically_detached_bytes, 0U);
    EXPECT_EQ(result->physically_reclaimed_bytes, 0U);
    EXPECT_EQ(fast_->index_stats().entry_count, 6U);
    EXPECT_EQ(fast_->usage(), usage_before);
    EXPECT_TRUE(removed_replicas_().empty());

    const EvictStats stats = evict_->stats();
    EXPECT_EQ(stats.rounds, 1U);
    EXPECT_EQ(stats.deadline_reached, 1U);
    EXPECT_EQ(stats.victims_detached, 0U);
}

// An unknown tier is a caller bug, not an empty tier: it must not be reported
// as a round that found nothing to reclaim.
TEST_F(EvictEngineTest, AnUnknownTilerIsRejectedAndCountsNoRound) {
    commit_and_forget_(*fast_, "evict/unknown", 0x41);

    ReclaimRequest request = request_for_(TEST_BLOCK_SIZE);
    request.tiler_id = UNKNOWN_TILER;
    auto result = evict_->reclaim_one_round(request);

    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(evict_->stats().rounds, 0U);
    EXPECT_TRUE(present_(*fast_, "evict/unknown"));
}

// A watermark loop that has nothing to reclaim still calls in; asking for zero
// bytes must not cost the tier a block.
TEST_F(EvictEngineTest, AZeroTargetReclaimsNothing) {
    for (int i = 0; i < 3; ++i) {
        commit_and_forget_(*fast_, "evict/zero/" + std::to_string(i),
                           static_cast<uint8_t>(i));
    }
    const size_t usage_before = fast_->usage();

    auto result = evict_->reclaim_one_round(request_for_(0));
    ASSERT_TRUE(result.has_value()) << ToString(result.error());

    EXPECT_EQ(result->candidates_examined, 0U);
    EXPECT_EQ(result->logically_detached_bytes, 0U);
    EXPECT_EQ(result->physically_reclaimed_bytes, 0U);
    EXPECT_FALSE(result->deadline_reached);
    EXPECT_EQ(result->free_bytes_before, result->free_bytes_after);
    EXPECT_EQ(fast_->index_stats().entry_count, 3U);
    EXPECT_EQ(fast_->usage(), usage_before);
    EXPECT_TRUE(removed_replicas_().empty());
    EXPECT_EQ(evict_->stats().rounds, 1U);
    EXPECT_EQ(evict_->stats().victims_detached, 0U);
}

// An evict command names one replica of one identity. The other tier's copy is
// a different block under the same registration, and Master must be told about
// exactly the replica that went.
TEST_F(EvictEngineTest, ExecuteRemovesTheNamedReplicaAndLeavesTheOtherTier) {
    const std::string key = "evict/execute";
    const std::vector<uint8_t> payload = Pattern(TEST_BLOCK_SIZE, 0x51);
    ImmutableBlock fast_block = commit_(*fast_, key, 0x51);
    ASSERT_TRUE(static_cast<bool>(fast_block));
    const BlockRegistrationHandle registration = handle_for_(key);

    auto slow_allocation = slow_->allocate(payload.size());
    ASSERT_TRUE(slow_allocation.has_value());
    ASSERT_TRUE(copier_.copy(fast_block, slow_allocation.value()).has_value());
    auto slow_completed = std::move(slow_allocation.value()).complete(key);
    ASSERT_TRUE(slow_completed.has_value());
    auto slow_replica = slow_->register_with_handle(
        std::move(slow_completed.value()), registration);
    ASSERT_TRUE(slow_replica.has_value()) << ToString(slow_replica.error());

    const BlockId evicted_id = fast_block.id();
    fast_block = ImmutableBlock();
    auto executed =
        evict_->evict_one(evict_token_(registration, fast_->id(), evicted_id));
    ASSERT_TRUE(executed.has_value()) << ToString(executed.error());

    EXPECT_FALSE(fast_->match(registration).has_value());
    EXPECT_EQ(fast_->usage(), 0U);

    // The registration outlives the evicted replica because another one
    // exists, and that copy is still readable.
    ASSERT_TRUE(registry_.match(key).has_value());
    auto surviving = slow_->match(registration);
    ASSERT_TRUE(surviving.has_value());
    std::vector<uint8_t> readback(TEST_BLOCK_SIZE, 0);
    ASSERT_TRUE(surviving->read(0, AsWritableBytes(readback)).has_value());
    EXPECT_EQ(readback, payload);

    const auto removed = removed_replicas_();
    ASSERT_EQ(removed.size(), 1U);
    EXPECT_EQ(removed[0].first, key);
    EXPECT_EQ(removed[0].second, fast_->id());
    EXPECT_EQ(evict_->stats().victims_detached, 1U);
}

// ---------------------------------------------------------------------------
// Reclamation is tier-local
// ---------------------------------------------------------------------------

// The decided trade-off, asserted rather than left implicit: a replica that
// exists nowhere else IS destroyed. Reclamation does not consult other tiers,
// does not demote and does not wait for an offload -- keeping the object alive
// is the offload pipeline's job, and if it has not run yet the object is gone.
//
// This test exists so the loss is a stated property with a counter behind it.
// The previous behaviour (demote instead of drop) is deliberately gone.
TEST_F(EvictEngineTest, AnUnreadSoleReplicaIsDestroyedAndCounted) {
    const std::string key = "evict/sole";
    ImmutableBlock original = commit_(*fast_, key, 0x71);
    ASSERT_TRUE(static_cast<bool>(original));
    original = ImmutableBlock();  // release the snapshot so the space can go

    auto registration = registry_.match(key);
    ASSERT_TRUE(registration.has_value());
    ASSERT_FALSE(slow_->match(*registration).has_value())
        << "the fixture must start with a single replica";

    auto result = evict_->reclaim_one_round(request_for_(TEST_BLOCK_SIZE));
    ASSERT_TRUE(result.has_value()) << ToString(result.error());
    EXPECT_EQ(result->logically_detached_bytes, TEST_BLOCK_SIZE);
    EXPECT_EQ(result->physically_reclaimed_bytes, TEST_BLOCK_SIZE)
        << "the point of dropping it was to get the bytes back";

    EXPECT_FALSE(present_(*fast_, key)) << "the fast tier was not reclaimed";
    EXPECT_FALSE(slow_->match(*registration).has_value())
        << "nothing may be copied to another tier on the reclaim path";

    EXPECT_EQ(evict_->stats().victims_detached, 1U);
    EXPECT_EQ(evict_->stats().victims_sole_replica, 1U)
        << "the accepted data loss has to be countable, or it is "
           "indistinguishable from a bug";
}

// Master must be told even when the object is gone entirely. Skipping the
// report for a destroyed object would leave Master routing readers to a
// replica that no longer exists, turning accepted loss into an unexplained
// read failure somewhere else.
TEST_F(EvictEngineTest, DestroyingTheLastReplicaIsStillReportedToMaster) {
    const std::string key = "evict/sole/reported";
    ImmutableBlock original = commit_(*fast_, key, 0x72);
    ASSERT_TRUE(static_cast<bool>(original));
    original = ImmutableBlock();

    ASSERT_TRUE(
        evict_->reclaim_one_round(request_for_(TEST_BLOCK_SIZE)).has_value());

    const auto removed = removed_replicas_();
    ASSERT_EQ(removed.size(), 1U);
    EXPECT_EQ(removed[0].first, key);
    EXPECT_EQ(removed[0].second, fast_->id());
}

// And the access tracker has to stop tracking it: the key exists nowhere, so
// leaving it in the tracker reports a hot key that cannot be read.
TEST_F(EvictEngineTest, LosingTheLastReplicaForgetsTheKey) {
    const std::string key = "evict/sole/forgotten";
    ImmutableBlock original = commit_(*fast_, key, 0x73);
    ASSERT_TRUE(static_cast<bool>(original));
    original = ImmutableBlock();

    ASSERT_TRUE(
        evict_->reclaim_one_round(request_for_(TEST_BLOCK_SIZE)).has_value());
    EXPECT_EQ(get_orphaned_(), std::vector<std::string>{key});
}

// The other half of the same rule: a replica that DOES exist elsewhere is
// dropped just as unconditionally, and the surviving copy is untouched. What
// changed is that the engine never had to ask which case it was in.
TEST_F(EvictEngineTest, ARedundantReplicaIsDroppedAndTheOtherOneIsIntact) {
    const std::string key = "evict/redundant";
    const std::vector<uint8_t> payload = Pattern(TEST_BLOCK_SIZE, 0x74);
    ImmutableBlock fast_block = commit_(*fast_, key, 0x74);
    ASSERT_TRUE(static_cast<bool>(fast_block));
    const BlockRegistrationHandle registration = handle_for_(key);

    // A second replica on the slow tier, sharing the one registration.
    auto allocated = slow_->allocate(payload.size());
    ASSERT_TRUE(allocated.has_value());
    ASSERT_TRUE(allocated->write(0, AsBytes(payload)).has_value());
    auto completed = std::move(allocated.value()).complete(key);
    ASSERT_TRUE(completed.has_value());
    ASSERT_TRUE(
        slow_->register_with_handle(std::move(completed.value()), registration)
            .has_value());
    fast_block = ImmutableBlock();

    ASSERT_TRUE(
        evict_->reclaim_one_round(request_for_(TEST_BLOCK_SIZE)).has_value());

    EXPECT_FALSE(fast_->match(registration).has_value());
    EXPECT_EQ(evict_->stats().victims_sole_replica, 0U)
        << "a redundant drop is not data loss and must not be counted as it";
    EXPECT_TRUE(get_orphaned_().empty())
        << "the key still exists, so the tracker must keep it";

    auto survivor = slow_->match(registration);
    ASSERT_TRUE(survivor.has_value());
    std::vector<uint8_t> readback(TEST_BLOCK_SIZE, 0);
    ASSERT_TRUE(survivor->read(0, AsWritableBytes(readback)).has_value());
    EXPECT_EQ(readback, payload);
}

TEST_F(EvictEngineTest, ExecuteOnAStaleCommandReportsNotFoundAndKeepsTheBlock) {
    const std::string key = "evict/execute/stale";
    ImmutableBlock block = commit_(*fast_, key, 0x61);
    ASSERT_TRUE(static_cast<bool>(block));
    const BlockRegistrationHandle registration = handle_for_(key);

    // An unknown source tier is not a stale victim: nothing was examined.
    auto unknown_tier = evict_->evict_one(
        evict_token_(registration, UNKNOWN_TILER, block.id()));
    ASSERT_FALSE(unknown_tier.has_value());
    EXPECT_EQ(unknown_tier.error(), ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_EQ(evict_->stats().victims_stale, 0U);

    BlockId wrong = block.id();
    wrong.local_id += 1;
    auto stale =
        evict_->evict_one(evict_token_(registration, fast_->id(), wrong));
    ASSERT_FALSE(stale.has_value());
    EXPECT_EQ(stale.error(), ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_EQ(evict_->stats().victims_stale, 1U);
    EXPECT_EQ(evict_->stats().victims_detached, 0U);
    EXPECT_TRUE(fast_->match(registration).has_value());
    EXPECT_TRUE(removed_replicas_().empty());

    // The same command with the right block id is accepted, which proves the
    // refusal above was about the block and not about the key.
    const BlockId correct = block.id();
    block = ImmutableBlock();
    ASSERT_TRUE(
        evict_->evict_one(evict_token_(registration, fast_->id(), correct))
            .has_value());
    EXPECT_FALSE(fast_->match(registration).has_value());
    EXPECT_EQ(removed_replicas_().size(), 1U);
}

// The counters have to add up across rounds, because the caller uses them to
// decide whether reclaiming is working at all. Every examined candidate ends
// up in exactly one of detached or stale, and one call is one round.
TEST_F(EvictEngineTest, StatsCountRoundsVictimsAndDeadlinesConsistently) {
    // The injected backend offers a previously captured candidate first,
    // followed by live candidates up to the requested byte target.
    commit_and_forget_(*fast_, "evict/stats/0", 0);
    const BlockRegistrationHandle stale_handle = handle_for_("evict/stats/0");
    auto stale_block = fast_->match(stale_handle);
    ASSERT_TRUE(stale_block.has_value());
    const BlockId stale_id = stale_block->id();
    stale_block.value() = ImmutableBlock();
    ASSERT_TRUE(fast_->delete_key(stale_handle).has_value());
    inject_stale_token_(*fast_, stale_handle, stale_id, TEST_BLOCK_SIZE);

    for (int i = 1; i < 4; ++i) {
        commit_and_forget_(*fast_, "evict/stats/" + std::to_string(i),
                           static_cast<uint8_t>(i));
    }

    auto first = evict_->reclaim_one_round(request_for_(2 * TEST_BLOCK_SIZE));
    ASSERT_TRUE(first.has_value()) << ToString(first.error());
    EXPECT_EQ(first->candidates_examined, 2U);
    // The shortfall is left to the caller: the round does not go back for
    // another victim to make up for the stale one.
    EXPECT_EQ(first->logically_detached_bytes, TEST_BLOCK_SIZE);

    ReclaimRequest expired = request_for_(2 * TEST_BLOCK_SIZE);
    expired.deadline = clock_->now();
    auto second = evict_->reclaim_one_round(expired);
    ASSERT_TRUE(second.has_value()) << ToString(second.error());
    EXPECT_TRUE(second->deadline_reached);

    auto third = evict_->reclaim_one_round(request_for_(0));
    ASSERT_TRUE(third.has_value()) << ToString(third.error());

    const EvictStats stats = evict_->stats();
    EXPECT_EQ(stats.rounds, 3U);
    EXPECT_EQ(stats.victims_detached, 1U);
    EXPECT_EQ(stats.victims_stale, 1U);
    EXPECT_EQ(stats.deadline_reached, 1U);
    EXPECT_EQ(stats.victims_detached + stats.victims_stale,
              first->candidates_examined + second->candidates_examined +
                  third->candidates_examined);
}

}  // namespace mooncake
