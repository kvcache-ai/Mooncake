// Component tests for TilerManager and MultiTiler.
//
// The point of a logical tiler is that it knows nothing about hardware. Note
// that no assertion below mentions a NUMA node, a device path or a file
// offset: those appear only where the pool configuration is built, and never
// cross the TilerManager surface. A cross-medium replica is created here
// through the generic Read/Write path, which is exactly why a slow tier can
// hold data without ever exposing an address.

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <cstdint>
#include <filesystem>
#include <memory>
#include <mutex>
#include <span>
#include <string>
#include <vector>

#include "client/data_manager/block_pool.h"
#include "client/data_manager/event_center.h"
#include "client/data_manager/p2p_local_copy_engine.h"
#include "client/data_manager/tiler_manager.h"
#include "common/types.h"

namespace mooncake {
namespace {

constexpr size_t TEST_BLOCK_SIZE = 8192;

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

/**
 * @class RecordingSink
 * @brief Captures the facts a tiler publishes, so a test can assert on them
 *        without any queue or worker being involved.
 */
class RecordingSink final : public EventSink {
   public:
    QueuePushResult publish(BlockEvent event) override {
        std::lock_guard<std::mutex> lock(mu_);
        events_.push_back(std::move(event));
        return QueuePushResult::ENQUEUED;
    }

    std::vector<BlockEvent> snapshot() const {
        std::lock_guard<std::mutex> lock(mu_);
        return events_;
    }

    size_t count_of(EventType type) const {
        std::lock_guard<std::mutex> lock(mu_);
        size_t count = 0;
        for (const auto& event : events_) {
            if (event.type == type) ++count;
        }
        return count;
    }

   private:
    mutable std::mutex mu_;
    std::vector<BlockEvent> events_;
};

}  // namespace

class TilerManagerTest : public ::testing::Test {
   protected:
    static void SetUpTestSuite() {
        static std::once_flag logging_once;
        std::call_once(logging_once, [] {
            google::InitGoogleLogging("TilerManagerTest");
            FLAGS_logtostderr = 1;
        });
    }

    void SetUp() override {
        storage_dir_ = std::filesystem::temp_directory_path() /
                       ("mooncake_p2p_tiler_" +
                        std::to_string(reinterpret_cast<uintptr_t>(this)));
        std::filesystem::remove_all(storage_dir_);
        std::filesystem::create_directories(storage_dir_);

        registry_ = BlockRegistry(BlockRegistryConfig{/*shard_count=*/8});
        sink_ = std::make_shared<RecordingSink>();

        fast_ = make_dram_tiler_(/*priority=*/100, 8ULL * 1024 * 1024);
        slow_ = make_ssd_tiler_(/*priority=*/10, 8ULL * 1024 * 1024);
        ASSERT_NE(fast_, nullptr);
        ASSERT_NE(slow_, nullptr);
    }

    void TearDown() override {
        slow_.reset();
        fast_.reset();
        std::filesystem::remove_all(storage_dir_);
    }

    std::unique_ptr<TilerManager> make_dram_tiler_(int32_t priority,
                                                   size_t capacity) {
        DramArenaConfig arena;
        arena.capacity_bytes = capacity;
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
        return std::make_unique<TilerManager>(logical, std::move(index.value()),
                                              std::move(pool.value()),
                                              registry_, EventPublisher(sink_));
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
        return std::make_unique<TilerManager>(logical, std::move(index.value()),
                                              std::move(pool.value()),
                                              registry_, EventPublisher(sink_));
    }

    /** Allocate, fill and register `key` on `tiler`. */
    ImmutableBlock commit_(TilerManager& tiler, const std::string& key,
                           const std::vector<uint8_t>& payload) {
        auto allocated = tiler.allocate(payload.size());
        EXPECT_TRUE(allocated.has_value());
        if (!allocated) return ImmutableBlock();
        EXPECT_TRUE(allocated->write(0, AsBytes(payload)).has_value());
        auto completed = std::move(allocated.value()).complete(key);
        EXPECT_TRUE(completed.has_value());
        if (!completed) return ImmutableBlock();
        auto registered =
            tiler.register_block(key, std::move(completed.value()));
        EXPECT_TRUE(registered.has_value());
        if (!registered) return ImmutableBlock();
        return std::move(registered.value());
    }

    std::filesystem::path storage_dir_;
    BlockRegistry registry_;
    std::shared_ptr<RecordingSink> sink_;
    std::unique_ptr<TilerManager> fast_;
    std::unique_ptr<TilerManager> slow_;
    P2PLocalCopyEngine copier_{LocalTransferConfig{}};
};

// ---------------------------------------------------------------------------
// Identity and capabilities
// ---------------------------------------------------------------------------

// A tiler's identity is its UUID, not its medium: two tilers of the same type
// are independent layers, and MemoryType is only a label on the view.
TEST_F(TilerManagerTest, IdentityIsTheUuidAndMediumIsOnlyALabel) {
    auto second_dram = make_dram_tiler_(/*priority=*/50, 1024 * 1024);
    ASSERT_NE(second_dram, nullptr);
    EXPECT_NE(fast_->id(), second_dram->id());
    EXPECT_EQ(fast_->medium(), second_dram->medium());

    const TierView view = fast_->get_view();
    EXPECT_EQ(view.id, fast_->id());
    EXPECT_EQ(view.type, MemoryType::DRAM);
    EXPECT_EQ(view.capacity, 8ULL * 1024 * 1024);
    EXPECT_EQ(view.priority, 100);
    EXPECT_EQ(view.get_name(), MakeTierSegmentName(fast_->id()));
    ASSERT_EQ(view.tags.size(), 1U);
    EXPECT_EQ(view.tags[0], "fast");
}

TEST_F(TilerManagerTest, OnlyTheFastTierCanExposeAnAddress) {
    EXPECT_TRUE(fast_->is_te_addressable());
    EXPECT_TRUE(fast_->capabilities().direct_cpu_access);
    EXPECT_FALSE(fast_->capabilities().persistent);

    EXPECT_FALSE(slow_->is_te_addressable());
    EXPECT_FALSE(slow_->capabilities().direct_cpu_access);
    EXPECT_TRUE(slow_->capabilities().persistent);
}

// ---------------------------------------------------------------------------
// Cross-tier replicas under one registration
// ---------------------------------------------------------------------------

// The whole point of RegisterWithHandle: replicas on different tiers share a
// single registration identity, so an async command that names that identity
// refers unambiguously to one logical object.
TEST_F(TilerManagerTest, ReplicasAcrossTiersShareOneRegistration) {
    const std::string key = "tiler_shared_registration";
    const std::vector<uint8_t> payload = Pattern(TEST_BLOCK_SIZE, 0x21);

    ImmutableBlock fast_block = commit_(*fast_, key, payload);
    ASSERT_TRUE(static_cast<bool>(fast_block));

    auto registration = registry_.match(key);
    ASSERT_TRUE(registration.has_value());
    EXPECT_EQ(fast_block.registration(), registration->id());

    // Copy across the medium boundary using only the generic handle
    // interface: the destination never has to be addressable.
    auto slow_allocation = slow_->allocate(payload.size());
    ASSERT_TRUE(slow_allocation.has_value())
        << ToString(slow_allocation.error());
    ASSERT_TRUE(copier_.copy(fast_block, slow_allocation.value()).has_value());
    auto slow_completed = std::move(slow_allocation.value()).complete(key);
    ASSERT_TRUE(slow_completed.has_value());

    auto slow_block = slow_->register_with_handle(
        std::move(slow_completed.value()), *registration);
    ASSERT_TRUE(slow_block.has_value()) << ToString(slow_block.error());

    // One identity, two blocks, two tiers.
    EXPECT_EQ(slow_block->registration(), fast_block.registration());
    EXPECT_NE(slow_block->id(), fast_block.id());
    EXPECT_EQ(slow_block->id().tiler_id, slow_->id());
    EXPECT_EQ(fast_block.id().tiler_id, fast_->id());

    // The bytes really made it across.
    std::vector<uint8_t> readback(payload.size(), 0);
    ASSERT_TRUE(slow_block->read(0, AsWritableBytes(readback)).has_value());
    EXPECT_EQ(readback, payload);

    EXPECT_TRUE(fast_->match(*registration).has_value());
    EXPECT_TRUE(slow_->match(*registration).has_value());
}

TEST_F(TilerManagerTest, DeletingOneReplicaLeavesTheOtherAndTheRegistration) {
    const std::string key = "tiler_partial_delete";
    const std::vector<uint8_t> payload = Pattern(TEST_BLOCK_SIZE, 0x33);

    ImmutableBlock fast_block = commit_(*fast_, key, payload);
    ASSERT_TRUE(static_cast<bool>(fast_block));
    auto registration = registry_.match(key);
    ASSERT_TRUE(registration.has_value());

    auto slow_allocation = slow_->allocate(payload.size());
    ASSERT_TRUE(slow_allocation.has_value());
    ASSERT_TRUE(copier_.copy(fast_block, slow_allocation.value()).has_value());
    auto slow_completed = std::move(slow_allocation.value()).complete(key);
    ASSERT_TRUE(slow_completed.has_value());
    ASSERT_TRUE(slow_
                    ->register_with_handle(std::move(slow_completed.value()),
                                           *registration)
                    .has_value());

    ASSERT_TRUE(fast_->delete_key(*registration).has_value());
    EXPECT_FALSE(fast_->match(*registration).has_value());

    // The registration survives because a replica does, and the surviving copy
    // is still readable.
    ASSERT_TRUE(registry_.match(key).has_value());
    auto surviving = slow_->match(*registration);
    ASSERT_TRUE(surviving.has_value());
    std::vector<uint8_t> readback(payload.size(), 0);
    ASSERT_TRUE(surviving->read(0, AsWritableBytes(readback)).has_value());
    EXPECT_EQ(readback, payload);
}

// A stale policy token names a block that may already have been replaced;
// acting on it would drop live data.
TEST_F(TilerManagerTest, DeleteWithAMismatchedBlockIdIsRefused) {
    const std::string key = "tiler_stale_token";
    ImmutableBlock block = commit_(*fast_, key, Pattern(TEST_BLOCK_SIZE, 0x44));
    ASSERT_TRUE(static_cast<bool>(block));
    auto registration = registry_.match(key);
    ASSERT_TRUE(registration.has_value());

    BlockId wrong = block.id();
    wrong.local_id += 1;
    auto refused = fast_->delete_key(*registration, wrong);
    ASSERT_FALSE(refused.has_value());
    EXPECT_EQ(refused.error(), ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_TRUE(fast_->match(*registration).has_value());

    ASSERT_TRUE(fast_->delete_key(*registration, block.id()).has_value());
    EXPECT_FALSE(fast_->match(*registration).has_value());
}

TEST_F(TilerManagerTest, RegisteringTheSameRegistrationTwiceIsRefused) {
    const std::string key = "tiler_duplicate";
    ImmutableBlock block = commit_(*fast_, key, Pattern(TEST_BLOCK_SIZE, 0x55));
    ASSERT_TRUE(static_cast<bool>(block));
    auto registration = registry_.match(key);
    ASSERT_TRUE(registration.has_value());

    const size_t before = fast_->usage();
    auto allocated = fast_->allocate(TEST_BLOCK_SIZE);
    ASSERT_TRUE(allocated.has_value());
    auto completed = std::move(allocated.value()).complete(key);
    ASSERT_TRUE(completed.has_value());

    auto duplicate = fast_->register_with_handle(std::move(completed.value()),
                                                 *registration);
    ASSERT_FALSE(duplicate.has_value());
    EXPECT_EQ(duplicate.error(), ErrorCode::OBJECT_ALREADY_EXISTS);
    // The rejected block's space went straight back to the pool.
    EXPECT_EQ(fast_->usage(), before);
}

// ---------------------------------------------------------------------------
// Events
// ---------------------------------------------------------------------------

TEST_F(TilerManagerTest, CommitAndDeletePublishFactsNamingTheirTier) {
    const std::string key = "tiler_events";
    ImmutableBlock block = commit_(*fast_, key, Pattern(TEST_BLOCK_SIZE, 0x66));
    ASSERT_TRUE(static_cast<bool>(block));

    EXPECT_EQ(sink_->count_of(EventType::COMMIT), 1U);
    for (const auto& event : sink_->snapshot()) {
        if (event.type != EventType::COMMIT) continue;
        EXPECT_EQ(event.key, key);
        EXPECT_EQ(event.tiler_id, fast_->id());
        EXPECT_EQ(event.size_bytes, TEST_BLOCK_SIZE);
        ASSERT_TRUE(event.block_id.has_value());
        EXPECT_EQ(*event.block_id, block.id());
        ASSERT_TRUE(event.registration.has_value());
        EXPECT_EQ(event.registration->id(), block.registration());
    }

    auto registration = registry_.match(key);
    ASSERT_TRUE(registration.has_value());
    ASSERT_TRUE(fast_->delete_key(*registration).has_value());
    EXPECT_EQ(sink_->count_of(EventType::DELETE), 1U);
}

// Exhaustion is a fact worth reporting, but it must not be turned into a
// different answer: the allocation still fails.
TEST_F(TilerManagerTest, AllocationFailurePublishesAFactAndStillFails) {
    auto tiny = make_dram_tiler_(/*priority=*/1, 1024 * 1024);
    ASSERT_NE(tiny, nullptr);

    auto oversized = tiny->allocate(64ULL * 1024 * 1024);
    ASSERT_FALSE(oversized.has_value());
    EXPECT_EQ(oversized.error(), ErrorCode::NO_AVAILABLE_HANDLE);
    EXPECT_GE(sink_->count_of(EventType::ALLOCATION_FAILURE), 1U);
}

// ---------------------------------------------------------------------------
// Lifecycle
// ---------------------------------------------------------------------------

// stop() rejects new work but keeps serving the committed index: Exist() above
// returns a bool and cannot say "shutting down", so a read that answered
// "absent" here would be a wrong answer, not a rejection.
TEST_F(TilerManagerTest, StopRejectsNewWorkButKeepsServingReads) {
    const std::string key = "tiler_stop";
    const std::vector<uint8_t> payload = Pattern(TEST_BLOCK_SIZE, 0x77);
    ImmutableBlock block = commit_(*fast_, key, payload);
    ASSERT_TRUE(static_cast<bool>(block));
    auto registration = registry_.match(key);
    ASSERT_TRUE(registration.has_value());

    fast_->stop();
    EXPECT_TRUE(fast_->is_stopped());

    auto allocated = fast_->allocate(TEST_BLOCK_SIZE);
    ASSERT_FALSE(allocated.has_value());
    EXPECT_EQ(allocated.error(), ErrorCode::SHUTTING_DOWN);

    auto matched = fast_->match(*registration);
    ASSERT_TRUE(matched.has_value());
    std::vector<uint8_t> readback(payload.size(), 0);
    ASSERT_TRUE(matched->read(0, AsWritableBytes(readback)).has_value());
    EXPECT_EQ(readback, payload);
}

TEST_F(TilerManagerTest, DrainAllEmptiesTheIndexAndReleasesTheSpace) {
    for (int i = 0; i < 8; ++i) {
        ImmutableBlock block =
            commit_(*fast_, "tiler_drain_" + std::to_string(i),
                    Pattern(TEST_BLOCK_SIZE, static_cast<uint8_t>(i)));
        ASSERT_TRUE(static_cast<bool>(block));
    }
    EXPECT_EQ(fast_->index_stats().entry_count, 8U);
    EXPECT_GT(fast_->usage(), 0u);

    auto drained = fast_->drain_all();
    EXPECT_EQ(drained.size(), 8U);
    EXPECT_EQ(fast_->index_stats().entry_count, 0U);
    // Still held by the returned pointers: the caller decides when the space
    // actually goes back.
    EXPECT_GT(fast_->usage(), 0u);
    drained.clear();
    EXPECT_EQ(fast_->usage(), 0u);
}

// Snapshots and victim selection enumerate the same unified membership.
TEST_F(TilerManagerTest, ShardSnapshotsAndVictimsCoverTheSameBlocks) {
    constexpr size_t KEYS = 12;
    for (size_t i = 0; i < KEYS; ++i) {
        ImmutableBlock block =
            commit_(*fast_, "tiler_snapshot_" + std::to_string(i),
                    Pattern(TEST_BLOCK_SIZE, static_cast<uint8_t>(i)));
        ASSERT_TRUE(static_cast<bool>(block));
    }
    ASSERT_EQ(fast_->index_stats().entry_count, KEYS);
    size_t snapshots = 0;
    for (size_t shard = 0; shard < fast_->shard_count(); ++shard) {
        for (const auto& entry : fast_->snapshot_shard(shard)) {
            ++snapshots;
            EXPECT_EQ(fast_->index()->shard_for(entry->block.registration.id()),
                      shard);
        }
    }
    EXPECT_EQ(snapshots, KEYS);
    const auto victims = fast_->index()->select_victims(KEYS * TEST_BLOCK_SIZE);
    ASSERT_EQ(victims.size(), KEYS);
    for (const auto& victim : victims) {
        auto registration = victim.registration.lock();
        ASSERT_TRUE(registration.has_value());
        auto block = fast_->match(*registration);
        ASSERT_TRUE(block.has_value());
        EXPECT_EQ(block->id(), victim.block_id);
    }
    auto detached = fast_->drain_all();
    EXPECT_EQ(detached.size(), KEYS);
    EXPECT_EQ(fast_->index_stats().entry_count, 0U);
    EXPECT_TRUE(fast_->index()->select_victims(KEYS * TEST_BLOCK_SIZE).empty());
}

// ---------------------------------------------------------------------------
// MultiTiler
// ---------------------------------------------------------------------------

TEST_F(TilerManagerTest, MultiTilerOrdersByPriorityAndIndexesByUuid) {
    MultiTiler tilers;
    // Deliberately inserted low-priority first, to prove rebuild() sorts.
    const UUID slow_id = slow_->id();
    const UUID fast_id = fast_->id();
    tilers.by_priority.push_back(std::move(slow_));
    tilers.by_priority.push_back(std::move(fast_));
    tilers.rebuild();

    ASSERT_EQ(tilers.size(), 2U);
    EXPECT_EQ(tilers.by_priority[0]->id(), fast_id);
    EXPECT_EQ(tilers.by_priority[1]->id(), slow_id);

    ASSERT_NE(tilers.find(fast_id), nullptr);
    ASSERT_NE(tilers.find(slow_id), nullptr);
    EXPECT_EQ(tilers.find(UUID{0xdead, 0xbeef}), nullptr);

    // Only the addressable tier may receive a request-path allocation, which
    // is what keeps slow-tier capacity an offload destination rather than a
    // write fallback.
    auto addressable = tilers.te_addressable();
    ASSERT_EQ(addressable.size(), 1U);
    EXPECT_EQ(addressable[0]->id(), fast_id);
    EXPECT_EQ(tilers.all().size(), 2U);
}

}  // namespace mooncake
