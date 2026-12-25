// Component tests for the two stateless movement consumers.
//
// Commits alone must not count as demand for promotion.

#include "client/data_manager/movement_consumers.h"

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <mutex>
#include <span>
#include <string>
#include <vector>

#include "client/data_manager/block_pool.h"
#include "client/data_manager/migration_engine.h"
#include "client/data_manager/tiler_manager.h"
#include "common/types.h"

namespace mooncake {
namespace {

using namespace std::chrono_literals;

constexpr size_t TEST_BLOCK_SIZE = 64 * 1024;
constexpr size_t FAST_CAPACITY = 512 * 1024;
constexpr size_t SLOW_CAPACITY = 4 * 1024 * 1024;

class ManualClock final : public Clock {
   public:
    time_point now() const override {
        std::lock_guard<std::mutex> lock(mu_);
        return now_;
    }
    void advance(std::chrono::milliseconds delta) {
        std::lock_guard<std::mutex> lock(mu_);
        now_ += delta;
    }

   private:
    mutable std::mutex mu_;
    time_point now_{std::chrono::steady_clock::time_point{} + 1h};
};

/** Records what the consumers decided, without executing anything. */
class RecordingSink final : public MovementSink {
   public:
    bool enqueue(MovementRequest request, MovementLease lease) override {
        std::lock_guard<std::mutex> lock(mu_);
        requests_.push_back(std::move(request));
        // Held, not settled: a queued command is still in flight, and letting
        // it settle here would hide every dedup effect the tests check.
        leases_.push_back(std::move(lease));
        return true;
    }

    std::vector<MovementRequest> requests() const {
        std::lock_guard<std::mutex> lock(mu_);
        return requests_;
    }
    size_t count() const {
        std::lock_guard<std::mutex> lock(mu_);
        return requests_.size();
    }
    void settle_all(bool moved) {
        std::lock_guard<std::mutex> lock(mu_);
        for (auto& lease : leases_) lease.settle(moved);
        leases_.clear();
    }

   private:
    mutable std::mutex mu_;
    std::vector<MovementRequest> requests_;
    std::vector<MovementLease> leases_;
};

class AcceptingSink final : public EventSink {
   public:
    QueuePushResult publish(BlockEvent) override {
        return QueuePushResult::ENQUEUED;
    }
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

}  // namespace

class MovementConsumersTest : public ::testing::Test {
   protected:
    static void SetUpTestSuite() {
        static std::once_flag logging_once;
        std::call_once(logging_once, [] {
            google::InitGoogleLogging("MovementConsumersTest");
            FLAGS_logtostderr = 1;
        });
    }

    void SetUp() override {
        storage_dir_ = std::filesystem::temp_directory_path() /
                       ("mooncake_p2p_consumers_" +
                        std::to_string(reinterpret_cast<uintptr_t>(this)));
        std::filesystem::remove_all(storage_dir_);
        std::filesystem::create_directories(storage_dir_);

        clock_ = std::make_shared<ManualClock>();
        registry_ = BlockRegistry(BlockRegistryConfig{/*shard_count=*/8});
        sink_ = std::make_shared<AcceptingSink>();

        auto fast = make_dram_tiler_(/*priority=*/100, FAST_CAPACITY, 0.5);
        auto slow = make_ssd_tiler_(/*priority=*/10, SLOW_CAPACITY);
        ASSERT_NE(fast, nullptr);
        ASSERT_NE(slow, nullptr);
        fast_ = fast.get();
        slow_ = slow.get();
        tilers_.by_priority.push_back(std::move(fast));
        tilers_.by_priority.push_back(std::move(slow));
        tilers_.rebuild();
        for (auto* tiler : tilers_.all()) {
            tiler->set_event_publisher(EventPublisher(sink_));
        }

        std::vector<TierNode> nodes;
        for (auto* tiler : tilers_.all()) {
            TierNode node;
            node.tiler_id = tiler->id();
            node.priority = tiler->priority();
            node.capacity = tiler->capacity();
            node.addressable = tiler->is_te_addressable();
            node.domain = tiler->capabilities().direct_cpu_access
                              ? CopyDomain::HOST_MEMORY
                              : CopyDomain::FILE_OR_BLOCK;
            nodes.push_back(node);
        }
        auto graph = TierGraph::from_priority_chain(std::move(nodes));
        ASSERT_TRUE(graph.has_value()) << ToString(graph.error());
        graph_ = std::make_shared<const TierGraph>(std::move(graph.value()));

        auto placement =
            CreateTierPlacementPolicy(TierPlacementPolicyConfig{}, graph_);
        ASSERT_TRUE(placement.has_value());
        placement_ = std::move(placement.value());

        frequency_ = std::make_shared<FrequencyTracker>(
            FrequencyTrackerConfig{}, clock_);
        movement_ =
            std::make_unique<MovementTracker>(MovementTrackerConfig{}, clock_);
        commands_ = std::make_shared<RecordingSink>();
        MovementConsumerConfig config;
        build_(config);
    }

    void TearDown() override {
        offload_.reset();
        onboard_.reset();
        tilers_ = MultiTiler{};
        std::filesystem::remove_all(storage_dir_);
    }

    /** Keeps the fixture's relaxed watermark when a test overrides onboard. */
    void build_with_onboard_heat_(double heat) {
        MovementConsumerConfig config;
        config.onboard_min_read_heat = heat;
        build_(config);
    }

    void build_(const MovementConsumerConfig& config) {
        MovementConsumerDeps deps;
        deps.tilers = &tilers_;
        deps.registry = &registry_;
        deps.placement = placement_.get();
        deps.frequency = frequency_.get();
        deps.movement = movement_.get();
        deps.sink = commands_.get();
        deps.clock = clock_;

        auto offload = CreateOffloadConsumer(config, deps);
        CHECK(offload.has_value()) << ToString(offload.error());
        offload_ = std::move(offload.value());
        auto onboard = CreateOnboardConsumer(config, deps);
        CHECK(onboard.has_value()) << ToString(onboard.error());
        onboard_ = std::move(onboard.value());
    }

    std::unique_ptr<TilerManager> make_dram_tiler_(
        int32_t priority, size_t capacity,
        double offload_high_watermark =
            TilerConfig::DEFAULT_OFFLOAD_HIGH_WATERMARK) {
        DramArenaConfig arena;
        arena.capacity_bytes = capacity;
        DramBlockPoolConfig pool_config;
        pool_config.arenas.push_back(arena);
        auto pool = CreateBlockPool(BlockPoolConfig(pool_config),
                                    std::shared_ptr<TransferEngine>{});
        if (!pool) return nullptr;
        LogicalTilerConfig logical;
        logical.tiler_id = GenerateUuid();
        logical.memory_type = MemoryType::DRAM;
        logical.priority = priority;
        auto index = CreateBlockIndex(BlockIndexConfig{}, logical.tiler_id,
                                      (*pool)->capacity());
        if (!index) return nullptr;
        return std::make_unique<TilerManager>(
            logical, std::move(index.value()), std::move(pool.value()),
            registry_, EventPublisher(), offload_high_watermark);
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
        if (!pool) return nullptr;
        LogicalTilerConfig logical;
        logical.tiler_id = GenerateUuid();
        logical.memory_type = MemoryType::NVME;
        logical.priority = priority;
        auto index = CreateBlockIndex(BlockIndexConfig{}, logical.tiler_id,
                                      (*pool)->capacity());
        if (!index) {
            ADD_FAILURE() << "CreateBlockIndex failed: "
                          << ToString(index.error());
            return nullptr;
        }
        return std::make_unique<TilerManager>(logical, std::move(index.value()),
                                              std::move(pool.value()),
                                              registry_, EventPublisher());
    }

    ImmutableBlock commit_(TilerManager& tiler, const std::string& key,
                           uint8_t seed) {
        const std::vector<uint8_t> payload = Pattern(TEST_BLOCK_SIZE, seed);
        auto allocated = tiler.allocate(payload.size());
        CHECK(allocated.has_value());
        CHECK(allocated->write(0, AsBytes(payload)).has_value());
        auto completed = std::move(allocated.value()).complete(key);
        CHECK(completed.has_value());
        auto registered =
            tiler.register_block(key, std::move(completed.value()));
        CHECK(registered.has_value()) << ToString(registered.error());
        // The commit is also a fact the tracker must see, exactly as the data
        // plane records it before publishing.
        auto handle = registry_.match(key);
        CHECK(handle.has_value());
        frequency_->on_commit(handle->id(), key);
        return std::move(registered.value());
    }

    /** The commit fact for a key, as TilerManager would publish it. */
    BlockEvent commit_event_(TilerManager& tiler, const std::string& key,
                             const ImmutableBlock& block) {
        auto handle = registry_.match(key);
        CHECK(handle.has_value());
        BlockEvent event;
        event.type = EventType::COMMIT;
        event.key = key;
        event.tiler_id = tiler.id();
        event.block_id = block.id();
        event.registration = handle->downgrade();
        event.size_bytes = block.size();
        return event;
    }

    BlockEvent access_event_(TilerManager& tiler, const std::string& key,
                             const ImmutableBlock& block) {
        BlockEvent event = commit_event_(tiler, key, block);
        event.type = EventType::ACCESS;
        return event;
    }

    /** A read, recorded the way the data plane records one. */
    void read_(const std::string& key) {
        auto handle = registry_.match(key);
        CHECK(handle.has_value());
        frequency_->record_access(handle->id(), key);
    }

    /** Fill the fast tier so its usage crosses the offload watermark. */
    void fill_fast_tier_(int blocks) {
        for (int i = 0; i < blocks; ++i) {
            commit_(*fast_, "filler/" + std::to_string(i),
                    static_cast<uint8_t>(i));
        }
    }

    std::filesystem::path storage_dir_;
    std::shared_ptr<ManualClock> clock_;
    BlockRegistry registry_{BlockRegistryConfig{}};
    std::shared_ptr<AcceptingSink> sink_;
    MultiTiler tilers_;
    TilerManager* fast_ = nullptr;
    TilerManager* slow_ = nullptr;
    std::shared_ptr<const TierGraph> graph_;
    std::unique_ptr<TierPlacementPolicy> placement_;
    std::shared_ptr<FrequencyTracker> frequency_;
    std::unique_ptr<MovementTracker> movement_;
    std::shared_ptr<RecordingSink> commands_;
    std::unique_ptr<EventConsumer> offload_;
    std::unique_ptr<EventConsumer> onboard_;
};

// ---------------------------------------------------------------------------
// Subscriptions
// ---------------------------------------------------------------------------

// Each consumer reacts to exactly one kind of fact. The monolith subscribed to
// everything, which is why one bug in it could affect every path.
TEST_F(MovementConsumersTest, EachConsumerSubscribesToOneTypeOnly) {
    const Subscription offload = offload_->subscription_info();
    EXPECT_EQ(offload.name, "offload");
    EXPECT_TRUE(offload.wants(EventType::COMMIT));
    EXPECT_FALSE(offload.wants(EventType::ACCESS));

    const Subscription onboard = onboard_->subscription_info();
    EXPECT_EQ(onboard.name, "onboard");
    EXPECT_TRUE(onboard.wants(EventType::ACCESS));
    EXPECT_FALSE(onboard.wants(EventType::COMMIT));
}

// ---------------------------------------------------------------------------
// Offload
// ---------------------------------------------------------------------------

TEST_F(MovementConsumersTest, ACommitBelowTheWatermarkMovesNothing) {
    ImmutableBlock block = commit_(*fast_, "cold", 0x11);
    ASSERT_TRUE(static_cast<bool>(block));
    EXPECT_EQ(offload_->consume(commit_event_(*fast_, "cold", block),
                                DeliveryMode::QUEUED),
              ConsumeResult::IGNORED);
    EXPECT_EQ(commands_->count(), 0U);
}

TEST_F(MovementConsumersTest, ACommitAboveTheWatermarkOffloadsOneBlockDown) {
    fill_fast_tier_(5);  // 5/8 of the fast tier, past the 0.5 watermark
    ImmutableBlock block = commit_(*fast_, "trigger", 0x22);
    ASSERT_TRUE(static_cast<bool>(block));

    EXPECT_EQ(offload_->consume(commit_event_(*fast_, "trigger", block),
                                DeliveryMode::QUEUED),
              ConsumeResult::COMMAND_ENQUEUED);
    const auto requests = commands_->requests();
    ASSERT_EQ(requests.size(), 1U) << "one fact, one decision";
    EXPECT_EQ(requests[0].kind, MovementKind::MIGRATE);
    EXPECT_EQ(requests[0].source_tiler, fast_->id());
    EXPECT_EQ(requests[0].destination_tiler, slow_->id());
    EXPECT_GT(requests[0].length, 0U);
    EXPECT_EQ(requests[0].priority, MovementPriority::BACKGROUND);
    ASSERT_TRUE(requests[0].deadline.has_value());
}

// The block that arrived is not necessarily the one that leaves: what to shed
// is a property of the tier's contents.
TEST_F(MovementConsumersTest, TheVictimComesFromTheTiersOwnOrdering) {
    fill_fast_tier_(5);
    ImmutableBlock block = commit_(*fast_, "trigger", 0x22);
    ASSERT_TRUE(static_cast<bool>(block));

    ASSERT_EQ(offload_->consume(commit_event_(*fast_, "trigger", block),
                                DeliveryMode::QUEUED),
              ConsumeResult::COMMAND_ENQUEUED);
    const auto requests = commands_->requests();
    ASSERT_EQ(requests.size(), 1U);
    EXPECT_NE(requests[0].key, "trigger")
        << "the newest block was chosen, so the ordering was not consulted";
}

TEST_F(MovementConsumersTest, TheSlowestTierHasNowhereToOffloadTo) {
    ImmutableBlock block = commit_(*slow_, "bottom", 0x33);
    ASSERT_TRUE(static_cast<bool>(block));
    // Even above its watermark there is no slower neighbour.
    EXPECT_EQ(offload_->consume(commit_event_(*slow_, "bottom", block),
                                DeliveryMode::QUEUED),
              ConsumeResult::IGNORED);
    EXPECT_EQ(commands_->count(), 0U);
}

TEST_F(MovementConsumersTest,
       InflightColdestCandidateDoesNotBlockItsNeighbours) {
    fill_fast_tier_(5);
    auto block = commit_(*fast_, "trigger-skip", 0x55);
    auto event = commit_event_(*fast_, "trigger-skip", block);
    EXPECT_EQ(offload_->consume(event, DeliveryMode::QUEUED),
              ConsumeResult::COMMAND_ENQUEUED);
    EXPECT_EQ(offload_->consume(event, DeliveryMode::QUEUED),
              ConsumeResult::COMMAND_ENQUEUED);
    auto requests = commands_->requests();
    ASSERT_EQ(requests.size(), 2u);
    EXPECT_NE(requests[0].key, requests[1].key);
    commands_->settle_all(false);
}

// On a writer's thread the consumer applies the fact and produces nothing:
// queueing there would put scheduling into the write path.
TEST_F(MovementConsumersTest, InlineDeliveryProducesNoCommand) {
    fill_fast_tier_(5);
    ImmutableBlock block = commit_(*fast_, "trigger", 0x22);
    ASSERT_TRUE(static_cast<bool>(block));
    EXPECT_EQ(offload_->consume(commit_event_(*fast_, "trigger", block),
                                DeliveryMode::INLINE),
              ConsumeResult::APPLIED);
    EXPECT_EQ(commands_->count(), 0U);
}

// ---------------------------------------------------------------------------
// Onboard
// ---------------------------------------------------------------------------

// The case that could not be written before. The old policy read a sketch that
// commits also incremented, so writing a key eight times looked exactly like
// reading it eight times -- and a key nobody had ever read would be promoted
// to the fast tier.
TEST_F(MovementConsumersTest, WritesDoNotCountAsDemandForOnboarding) {
    build_with_onboard_heat_(3.0);

    // Committed repeatedly, never read. Each commit raises heat but not
    // read_heat.
    ImmutableBlock block = commit_(*slow_, "written_often", 0x44);
    ASSERT_TRUE(static_cast<bool>(block));
    auto handle = registry_.match("written_often");
    ASSERT_TRUE(handle.has_value());
    for (int i = 0; i < 10; ++i) {
        frequency_->on_commit(handle->id(), "written_often");
    }
    ASSERT_GT(frequency_->get(handle->id(), "written_often").heat, 3.0)
        << "the fixture did not actually make the key look busy";

    EXPECT_EQ(onboard_->consume(access_event_(*slow_, "written_often", block),
                                DeliveryMode::QUEUED),
              ConsumeResult::IGNORED);
    EXPECT_EQ(commands_->count(), 0U)
        << "a key nobody has read was promoted to the fast tier";
}

TEST_F(MovementConsumersTest, AFrequentlyReadSlowBlockIsReplicatedUp) {
    build_with_onboard_heat_(3.0);

    ImmutableBlock block = commit_(*slow_, "hot", 0x55);
    ASSERT_TRUE(static_cast<bool>(block));
    for (int i = 0; i < 4; ++i) read_("hot");

    EXPECT_EQ(onboard_->consume(access_event_(*slow_, "hot", block),
                                DeliveryMode::QUEUED),
              ConsumeResult::COMMAND_ENQUEUED);
    const auto requests = commands_->requests();
    ASSERT_EQ(requests.size(), 1U);
    // Replicate, not migrate: the slow copy is the durable one, and with a
    // tier-local reclaim path dropping it would leave the object only where it
    // can be destroyed.
    EXPECT_EQ(requests[0].kind, MovementKind::REPLICATE);
    EXPECT_EQ(requests[0].source_tiler, slow_->id());
    EXPECT_EQ(requests[0].destination_tiler, fast_->id());
}

TEST_F(MovementConsumersTest, AnAccessBelowTheThresholdMovesNothing) {
    build_with_onboard_heat_(10.0);

    ImmutableBlock block = commit_(*slow_, "lukewarm", 0x66);
    ASSERT_TRUE(static_cast<bool>(block));
    read_("lukewarm");
    EXPECT_EQ(onboard_->consume(access_event_(*slow_, "lukewarm", block),
                                DeliveryMode::QUEUED),
              ConsumeResult::IGNORED);
    EXPECT_EQ(commands_->count(), 0U);
}

TEST_F(MovementConsumersTest, ZeroThresholdDisablesOnboarding) {
    build_with_onboard_heat_(0.0);

    ImmutableBlock block = commit_(*slow_, "ignored", 0x77);
    ASSERT_TRUE(static_cast<bool>(block));
    for (int i = 0; i < 20; ++i) read_("ignored");
    EXPECT_EQ(onboard_->consume(access_event_(*slow_, "ignored", block),
                                DeliveryMode::QUEUED),
              ConsumeResult::IGNORED);
    EXPECT_EQ(commands_->count(), 0U);
}

// Only the destination's own index can say whether the block is already there,
// and a proposal to copy it again is pure waste.
TEST_F(MovementConsumersTest, ATargetThatAlreadyHoldsTheBlockIsSkipped) {
    build_with_onboard_heat_(1.0);

    const std::vector<uint8_t> payload = Pattern(TEST_BLOCK_SIZE, 0x88);
    ImmutableBlock block = commit_(*slow_, "both", 0x88);
    ASSERT_TRUE(static_cast<bool>(block));
    auto handle = registry_.match("both");
    ASSERT_TRUE(handle.has_value());

    // The same registration also present on the fast tier.
    auto allocated = fast_->allocate(payload.size());
    ASSERT_TRUE(allocated.has_value());
    ASSERT_TRUE(allocated->write(0, AsBytes(payload)).has_value());
    auto completed = std::move(allocated.value()).complete("both");
    ASSERT_TRUE(completed.has_value());
    ASSERT_TRUE(
        fast_->register_with_handle(std::move(completed.value()), *handle)
            .has_value());

    for (int i = 0; i < 4; ++i) read_("both");
    EXPECT_EQ(onboard_->consume(access_event_(*slow_, "both", block),
                                DeliveryMode::QUEUED),
              ConsumeResult::IGNORED);
    EXPECT_EQ(commands_->count(), 0U);
}

// ---------------------------------------------------------------------------
// Dedup, which the consumers do not implement themselves
// ---------------------------------------------------------------------------

// The second identical decision is refused because the first is still in
// flight -- by the tracker, not by anything the consumer remembers.
TEST_F(MovementConsumersTest, ASecondIdenticalProposalIsRefusedWhileInFlight) {
    build_with_onboard_heat_(1.0);

    ImmutableBlock block = commit_(*slow_, "repeat", 0x99);
    ASSERT_TRUE(static_cast<bool>(block));
    for (int i = 0; i < 4; ++i) read_("repeat");

    const BlockEvent event = access_event_(*slow_, "repeat", block);
    EXPECT_EQ(onboard_->consume(event, DeliveryMode::QUEUED),
              ConsumeResult::COMMAND_ENQUEUED);
    EXPECT_EQ(onboard_->consume(event, DeliveryMode::QUEUED),
              ConsumeResult::IGNORED);
    EXPECT_EQ(commands_->count(), 1U);
    EXPECT_EQ(movement_->stats().rejected_inflight, 1U);
}

// And once it settles, a cooldown -- also the tracker's -- still holds it back
// for a while, so a steady read stream cannot become a replicate storm.
TEST_F(MovementConsumersTest, ASettledMoveIsHeldBackByTheCooldown) {
    build_with_onboard_heat_(1.0);

    ImmutableBlock block = commit_(*slow_, "storm", 0xAA);
    ASSERT_TRUE(static_cast<bool>(block));
    for (int i = 0; i < 4; ++i) read_("storm");

    const BlockEvent event = access_event_(*slow_, "storm", block);
    ASSERT_EQ(onboard_->consume(event, DeliveryMode::QUEUED),
              ConsumeResult::COMMAND_ENQUEUED);
    commands_->settle_all(/*moved=*/true);

    EXPECT_EQ(onboard_->consume(event, DeliveryMode::QUEUED),
              ConsumeResult::IGNORED);
    EXPECT_EQ(movement_->stats().rejected_cooldown, 1U);
}

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------

TEST_F(MovementConsumersTest, ConfigValidationRejectsUnusableValues) {
    EXPECT_TRUE(ValidateMovementConsumerConfig({}).has_value());

    MovementConsumerConfig invalid_watermark;
    invalid_watermark.offload_high_watermark = 1.0;
    EXPECT_FALSE(ValidateMovementConsumerConfig(invalid_watermark).has_value());

    MovementConsumerConfig negative;
    negative.onboard_min_read_heat = -1.0;
    EXPECT_FALSE(ValidateMovementConsumerConfig(negative).has_value());

    MovementConsumerConfig no_deadline;
    no_deadline.movement_deadline = 0ms;
    EXPECT_FALSE(ValidateMovementConsumerConfig(no_deadline).has_value());
}

TEST_F(MovementConsumersTest, MissingDependenciesAreRejected) {
    MovementConsumerDeps empty;
    EXPECT_FALSE(CreateOffloadConsumer({}, empty).has_value());
    EXPECT_FALSE(CreateOnboardConsumer({}, empty).has_value());
}

}  // namespace mooncake
