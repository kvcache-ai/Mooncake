// Tests for the BlockPool layer: DramBlockPool, the CreateBlockPool
// factory, and the BlockAllocation / MutableBlock / CompletedBlock lifecycle
// wrappers that sit directly on top of a pool.
//
// Everything here is written against the public headers only. Every pool is
// built with a null TransferEngine, so no arena is TE-registered. DRAM still
// exposes a local address; SSD blocks have no TransferAddress. An address
// alone must never be treated as proof of TE registration.
//
// Exhausting a pool must preserve all live allocations.

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <limits>
#include <memory>
#include <mutex>
#include <set>
#include <span>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include "client/data_manager/block.h"
#include "client/data_manager/block_pool.h"
#include "common/types.h"

namespace mooncake {
namespace {

constexpr size_t ARENA_CAPACITY = 1u << 20;  // 1 MiB
constexpr size_t TEST_BLOCK_SIZE = 4096;
constexpr size_t DEFAULT_ALIGNMENT = 64;

DramArenaConfig Arena(size_t capacity_bytes,
                      size_t alignment = DEFAULT_ALIGNMENT) {
    DramArenaConfig arena;
    arena.capacity_bytes = capacity_bytes;
    arena.alignment = alignment;
    return arena;
}

// Every pool in this file is deliberately built without a TransferEngine.
std::unique_ptr<DramBlockPool> MakePool(std::vector<DramArenaConfig> arenas) {
    DramBlockPoolConfig config;
    config.arenas = std::move(arenas);
    auto pool = std::make_unique<DramBlockPool>(
        config, std::shared_ptr<TransferEngine>{});
    if (!pool->init()) return nullptr;
    return pool;
}

ErrorCode InitErrorOf(std::vector<DramArenaConfig> arenas) {
    DramBlockPoolConfig config;
    config.arenas = std::move(arenas);
    DramBlockPool pool(config, std::shared_ptr<TransferEngine>{});
    auto initialized = pool.init();
    return initialized.has_value() ? ErrorCode::OK : initialized.error();
}

// uint8_t payloads keep gtest's failure output readable; the handle API takes
// byte spans.
std::vector<uint8_t> Pattern(size_t length, uint8_t seed) {
    std::vector<uint8_t> data(length);
    for (size_t i = 0; i < length; ++i) {
        data[i] = static_cast<uint8_t>((seed + i) & 0xff);
    }
    return data;
}

std::span<const std::byte> AsBytes(const std::vector<uint8_t>& data) {
    return std::as_bytes(std::span<const uint8_t>(data));
}

std::span<std::byte> AsWritableBytes(std::vector<uint8_t>& data) {
    return std::as_writable_bytes(std::span<uint8_t>(data));
}

class BlockPoolTest : public ::testing::Test {
   protected:
    static void SetUpTestSuite() {
        static std::once_flag logging_once;
        std::call_once(logging_once, [] {
            google::InitGoogleLogging("BlockPoolTest");
            FLAGS_logtostderr = 1;
        });
    }

    // Give each test an independent backing directory.
    void SetUp() override {
        storage_dir_ = std::filesystem::temp_directory_path() /
                       ("mooncake_p2p_pool_" +
                        std::to_string(reinterpret_cast<uintptr_t>(this)));
        std::filesystem::remove_all(storage_dir_);
        std::filesystem::create_directories(storage_dir_);
    }

    void TearDown() override { std::filesystem::remove_all(storage_dir_); }

    std::string storage_path_(const std::string& name) const {
        return (storage_dir_ / name).string();
    }

    SSDDeviceConfig ssd_device_(const std::string& name,
                                size_t capacity) const {
        SSDDeviceConfig device;
        device.file_path = storage_path_(name);
        device.capacity_bytes = capacity;
        return device;
    }

    std::unique_ptr<SSDBlockPool> make_ssd_pool_(
        const std::vector<SSDDeviceConfig>& devices) const {
        SSDBlockPoolConfig config;
        config.devices = devices;
        auto pool = std::make_unique<SSDBlockPool>(config);
        auto initialized = pool->init();
        if (!initialized) {
            ADD_FAILURE() << "SSDBlockPool::Init failed: "
                          << ToString(initialized.error());
            return nullptr;
        }
        return pool;
    }

    std::filesystem::path storage_dir_;
};

// ---------------------------------------------------------------------------
// Allocate / read / write
// ---------------------------------------------------------------------------

TEST_F(BlockPoolTest, AllocatedBlockRoundTripsTheBytesItWasGiven) {
    auto pool = MakePool({Arena(ARENA_CAPACITY)});
    ASSERT_NE(pool, nullptr);

    auto allocated = pool->allocate(TEST_BLOCK_SIZE, 0);
    ASSERT_TRUE(allocated.has_value()) << ToString(allocated.error());
    EXPECT_TRUE(static_cast<bool>(*allocated));
    EXPECT_EQ(allocated->size(), TEST_BLOCK_SIZE);
    EXPECT_EQ(allocated->id().pool_id, pool->id());

    BlockDataHandle& handle = allocated->data();
    EXPECT_EQ(handle.size(), TEST_BLOCK_SIZE);

    const std::vector<uint8_t> payload = Pattern(TEST_BLOCK_SIZE, 0x5a);
    ASSERT_TRUE(handle.write(0, AsBytes(payload)).has_value());

    std::vector<uint8_t> readback(TEST_BLOCK_SIZE, 0);
    ASSERT_TRUE(handle.read(0, AsWritableBytes(readback)).has_value());
    EXPECT_EQ(readback, payload);

    // A partial read must see the same bytes at the same offsets, i.e. the
    // handle addresses its own extent and not the arena base.
    std::vector<uint8_t> tail(16, 0);
    ASSERT_TRUE(
        handle.read(TEST_BLOCK_SIZE - tail.size(), AsWritableBytes(tail))
            .has_value());
    EXPECT_EQ(tail, std::vector<uint8_t>(payload.end() - 16, payload.end()));

    // A partial write must not disturb its neighbours.
    const std::vector<uint8_t> patch = Pattern(8, 0xf0);
    ASSERT_TRUE(handle.write(64, AsBytes(patch)).has_value());
    std::vector<uint8_t> window(10, 0);
    ASSERT_TRUE(handle.read(63, AsWritableBytes(window)).has_value());
    EXPECT_EQ(window[0], payload[63]);
    EXPECT_EQ(window[9], payload[72]);
    for (size_t i = 0; i < patch.size(); ++i) {
        EXPECT_EQ(window[i + 1], patch[i]) << "at patch byte " << i;
    }

    // DRAM has nothing to flush, but the barrier must still succeed so that
    // complete() has a uniform contract across media.
    EXPECT_TRUE(handle.commit().has_value());
}

TEST_F(BlockPoolTest, ReadAndWritePastTheEndOfTheBlockAreRejected) {
    auto pool = MakePool({Arena(ARENA_CAPACITY)});
    ASSERT_NE(pool, nullptr);
    auto allocated = pool->allocate(TEST_BLOCK_SIZE, 0);
    ASSERT_TRUE(allocated.has_value());
    BlockDataHandle& handle = allocated->data();

    std::vector<uint8_t> buffer(8, 0);

    // Offset inside the block but the range runs off the end: the check has to
    // be on offset+length, not on offset alone.
    auto straddling = handle.read(TEST_BLOCK_SIZE - 4, AsWritableBytes(buffer));
    ASSERT_FALSE(straddling.has_value());
    EXPECT_EQ(straddling.error(), ErrorCode::INVALID_PARAMS);

    auto straddling_write = handle.write(TEST_BLOCK_SIZE - 4, AsBytes(buffer));
    ASSERT_FALSE(straddling_write.has_value());
    EXPECT_EQ(straddling_write.error(), ErrorCode::INVALID_PARAMS);

    auto past_end = handle.read(TEST_BLOCK_SIZE, AsWritableBytes(buffer));
    ASSERT_FALSE(past_end.has_value());
    EXPECT_EQ(past_end.error(), ErrorCode::INVALID_PARAMS);

    std::vector<uint8_t> whole_block_plus_one(TEST_BLOCK_SIZE + 1, 0);
    auto too_long = handle.write(0, AsBytes(whole_block_plus_one));
    ASSERT_FALSE(too_long.has_value());
    EXPECT_EQ(too_long.error(), ErrorCode::INVALID_PARAMS);

    // An offset beyond the block is rejected even with nothing to copy, so a
    // caller cannot probe the arena with empty requests.
    std::vector<uint8_t> nothing;
    auto empty_past_end =
        handle.read(TEST_BLOCK_SIZE + 1, AsWritableBytes(nothing));
    ASSERT_FALSE(empty_past_end.has_value());
    EXPECT_EQ(empty_past_end.error(), ErrorCode::INVALID_PARAMS);

    // The one-past-the-end boundary with an empty span is the legal edge.
    EXPECT_TRUE(
        handle.read(TEST_BLOCK_SIZE, AsWritableBytes(nothing)).has_value());
    EXPECT_TRUE(handle.write(TEST_BLOCK_SIZE, AsBytes(nothing)).has_value());
}

TEST_F(BlockPoolTest, OffsetPlusLengthThatOverflowsIsRejected) {
    auto pool = MakePool({Arena(ARENA_CAPACITY)});
    ASSERT_NE(pool, nullptr);
    auto allocated = pool->allocate(TEST_BLOCK_SIZE, 0);
    ASSERT_TRUE(allocated.has_value());
    BlockDataHandle& handle = allocated->data();

    // offset + length wraps around SIZE_MAX; a naive bound check would let
    // this through and memcpy far outside the arena.
    constexpr size_t NEAR_MAX = std::numeric_limits<size_t>::max() - 8;
    std::vector<uint8_t> buffer(16, 0);

    auto overflowing_read = handle.read(NEAR_MAX, AsWritableBytes(buffer));
    ASSERT_FALSE(overflowing_read.has_value());
    EXPECT_EQ(overflowing_read.error(), ErrorCode::INVALID_PARAMS);

    auto overflowing_write = handle.write(NEAR_MAX, AsBytes(buffer));
    ASSERT_FALSE(overflowing_write.has_value());
    EXPECT_EQ(overflowing_write.error(), ErrorCode::INVALID_PARAMS);

    auto at_max = handle.read(std::numeric_limits<size_t>::max(),
                              AsWritableBytes(buffer));
    ASSERT_FALSE(at_max.has_value());
    EXPECT_EQ(at_max.error(), ErrorCode::INVALID_PARAMS);
}

// ---------------------------------------------------------------------------
// Alignment
// ---------------------------------------------------------------------------

TEST_F(BlockPoolTest, StricterAlignmentThanTheArenaIsHonoured) {
    constexpr size_t BUFFER_ALIGNMENT = 4096;
    auto pool = MakePool({Arena(ARENA_CAPACITY, DEFAULT_ALIGNMENT)});
    ASSERT_NE(pool, nullptr);

    auto allocated = pool->allocate(TEST_BLOCK_SIZE, BUFFER_ALIGNMENT);
    ASSERT_TRUE(allocated.has_value()) << ToString(allocated.error());

    auto address = allocated->data().get_transfer_address();
    ASSERT_TRUE(address.has_value());
    EXPECT_EQ(address->addr % BUFFER_ALIGNMENT, 0u)
        << "the requested alignment was not honoured";
    EXPECT_EQ(address->size, TEST_BLOCK_SIZE);
    EXPECT_EQ(allocated->data().size(), TEST_BLOCK_SIZE);
    // The arena is charged for the padding the alignment required.
    EXPECT_GE(pool->usage(), TEST_BLOCK_SIZE + BUFFER_ALIGNMENT - 1);

    const std::vector<uint8_t> payload = Pattern(TEST_BLOCK_SIZE, 0x11);
    ASSERT_TRUE(allocated->data().write(0, AsBytes(payload)).has_value());
    std::vector<uint8_t> readback(TEST_BLOCK_SIZE, 0);
    ASSERT_TRUE(
        allocated->data().read(0, AsWritableBytes(readback)).has_value());
    EXPECT_EQ(readback, payload);
}

TEST_F(BlockPoolTest, ZeroAlignmentMeansThePoolMinimum) {
    constexpr size_t ARENA_ALIGNMENT = 4096;
    auto pool = MakePool({Arena(ARENA_CAPACITY, ARENA_ALIGNMENT)});
    ASSERT_NE(pool, nullptr);
    EXPECT_EQ(pool->capabilities().minimum_alignment, ARENA_ALIGNMENT);

    {
        auto allocated = pool->allocate(TEST_BLOCK_SIZE, 0);
        ASSERT_TRUE(allocated.has_value());
        EXPECT_EQ(allocated->size(), TEST_BLOCK_SIZE);
        // Charged as if the caller had asked for the arena's alignment.
        EXPECT_GE(pool->usage(), TEST_BLOCK_SIZE + ARENA_ALIGNMENT - 1);
    }
    EXPECT_EQ(pool->usage(), 0u);
}

TEST_F(BlockPoolTest, NonPowerOfTwoAlignmentAndZeroSizeAreRejected) {
    auto pool = MakePool({Arena(ARENA_CAPACITY)});
    ASSERT_NE(pool, nullptr);

    for (size_t alignment : {size_t{3}, size_t{48}, size_t{1000}}) {
        auto rejected = pool->allocate(TEST_BLOCK_SIZE, alignment);
        ASSERT_FALSE(rejected.has_value()) << "alignment " << alignment;
        EXPECT_EQ(rejected.error(), ErrorCode::INVALID_PARAMS);
    }

    auto empty = pool->allocate(0, DEFAULT_ALIGNMENT);
    ASSERT_FALSE(empty.has_value());
    EXPECT_EQ(empty.error(), ErrorCode::INVALID_PARAMS);

    auto empty_default_alignment = pool->allocate(0, 0);
    ASSERT_FALSE(empty_default_alignment.has_value());
    EXPECT_EQ(empty_default_alignment.error(), ErrorCode::INVALID_PARAMS);

    // A rejected request must not have consumed anything.
    EXPECT_EQ(pool->usage(), 0u);
}

// te_addressable is a property of the medium, not of this process's wiring:
// DRAM blocks expose an address a TransferEngine can use, and whether the
// arenas were actually registered is a deployment fact (warned about at pool
// init). Modelling it the other way would make a missing TransferEngine
// silently reroute writes to a different tier.
TEST_F(BlockPoolTest, DramReportsAnAddressEvenWithoutATransferEngine) {
    auto pool = MakePool({Arena(ARENA_CAPACITY)});
    ASSERT_NE(pool, nullptr);
    EXPECT_TRUE(pool->capabilities().te_addressable);
    EXPECT_TRUE(pool->capabilities().direct_cpu_access);
    EXPECT_FALSE(pool->capabilities().persistent);

    auto allocated = pool->allocate(TEST_BLOCK_SIZE, 0);
    ASSERT_TRUE(allocated.has_value());
    auto address = allocated->data().get_transfer_address();
    ASSERT_TRUE(address.has_value());
    // Only addressable blocks expose a usable pointer.
    EXPECT_NE(address->addr, 0u);
    EXPECT_EQ(address->size, TEST_BLOCK_SIZE);

    auto block = MutableBlock::make_for_tiler(std::move(*allocated));
    ASSERT_TRUE(block.get_transfer_address().has_value());
    EXPECT_EQ(block.get_transfer_address()->addr, address->addr);
}

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------

TEST_F(BlockPoolTest, DramPoolRejectsAllocationBeforeInit) {
    DramBlockPool pool(DramBlockPoolConfig{{Arena(ARENA_CAPACITY)}}, nullptr);
    auto rejected = pool.allocate(TEST_BLOCK_SIZE, 0);
    ASSERT_FALSE(rejected.has_value());
    EXPECT_EQ(rejected.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);

    ASSERT_TRUE(pool.init().has_value());
    EXPECT_TRUE(pool.allocate(TEST_BLOCK_SIZE, 0).has_value());
}

TEST_F(BlockPoolTest, InvalidArenaConfigurationIsRejectedAtInit) {
    EXPECT_EQ(InitErrorOf({}), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(InitErrorOf({Arena(0)}), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(InitErrorOf({Arena(ARENA_CAPACITY, 0)}),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(InitErrorOf({Arena(ARENA_CAPACITY, 96)}),
              ErrorCode::INVALID_PARAMS);
    // A bad arena anywhere in the list fails the whole pool: a partially
    // built pool would silently under-provision.
    EXPECT_EQ(InitErrorOf({Arena(ARENA_CAPACITY), Arena(0)}),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(InitErrorOf({Arena(ARENA_CAPACITY), Arena(ARENA_CAPACITY)}),
              ErrorCode::OK);
}

TEST_F(BlockPoolTest, CapacityIsTheSumOfTheConfiguredArenas) {
    auto single = MakePool({Arena(ARENA_CAPACITY)});
    ASSERT_NE(single, nullptr);
    EXPECT_EQ(single->capacity(), ARENA_CAPACITY);

    auto multi = MakePool({Arena(ARENA_CAPACITY), Arena(2 * ARENA_CAPACITY),
                           Arena(ARENA_CAPACITY / 2)});
    ASSERT_NE(multi, nullptr);
    EXPECT_EQ(multi->capacity(),
              ARENA_CAPACITY + 2 * ARENA_CAPACITY + ARENA_CAPACITY / 2);
    // Capacity is a static property of the configuration, not of usage.
    auto allocated = multi->allocate(TEST_BLOCK_SIZE, 0);
    ASSERT_TRUE(allocated.has_value());
    EXPECT_EQ(multi->capacity(),
              ARENA_CAPACITY + 2 * ARENA_CAPACITY + ARENA_CAPACITY / 2);
}

// ---------------------------------------------------------------------------
// Usage accounting and the no-self-reclaim invariant
// ---------------------------------------------------------------------------

TEST_F(BlockPoolTest, UsageRisesOnAllocateAndFallsWhenTheLeaseDies) {
    auto pool = MakePool({Arena(ARENA_CAPACITY, DEFAULT_ALIGNMENT)});
    ASSERT_NE(pool, nullptr);
    EXPECT_EQ(pool->usage(), 0u);

    size_t after_first = 0;
    {
        auto first = pool->allocate(TEST_BLOCK_SIZE, 0);
        ASSERT_TRUE(first.has_value());
        after_first = pool->usage();
        // The charge covers the block plus at most alignment-1 of padding,
        // which is the headroom used to slide the base to an aligned address.
        EXPECT_GE(after_first, TEST_BLOCK_SIZE);
        EXPECT_LE(after_first, TEST_BLOCK_SIZE + DEFAULT_ALIGNMENT - 1);
        EXPECT_LE(after_first, pool->capacity());

        {
            auto second = pool->allocate(TEST_BLOCK_SIZE, 0);
            ASSERT_TRUE(second.has_value());
            EXPECT_GE(pool->usage(), 2 * TEST_BLOCK_SIZE);
        }
        // Dropping the second lease returns exactly its own space.
        EXPECT_EQ(pool->usage(), after_first);
    }
    EXPECT_EQ(pool->usage(), 0u);
}

TEST_F(BlockPoolTest, ExhaustedPoolReturnsNoAvailableHandleAndKeepsLiveBlocks) {
    constexpr size_t BIG_BLOCK = 32u << 10;
    constexpr size_t MARKER_BYTES = 32;
    constexpr int SAFETY_BOUND = 4096;
    auto pool = MakePool({Arena(ARENA_CAPACITY)});
    ASSERT_NE(pool, nullptr);

    std::vector<BlockAllocation> live;
    ErrorCode exhaustion = ErrorCode::OK;
    for (int i = 0; i < SAFETY_BOUND; ++i) {
        auto allocated = pool->allocate(BIG_BLOCK, 0);
        if (!allocated.has_value()) {
            exhaustion = allocated.error();
            break;
        }
        const std::vector<uint8_t> marker =
            Pattern(MARKER_BYTES, static_cast<uint8_t>(i));
        ASSERT_TRUE(allocated->data().write(0, AsBytes(marker)).has_value());
        live.push_back(std::move(*allocated));
    }
    ASSERT_EQ(exhaustion, ErrorCode::NO_AVAILABLE_HANDLE);
    ASSERT_FALSE(live.empty());

    const size_t used_at_exhaustion = pool->usage();
    const size_t live_count = live.size();

    // A repeated allocation attempt must preserve all live blocks.
    auto retried = pool->allocate(BIG_BLOCK, 0);
    ASSERT_FALSE(retried.has_value());
    EXPECT_EQ(retried.error(), ErrorCode::NO_AVAILABLE_HANDLE);
    EXPECT_EQ(pool->usage(), used_at_exhaustion);
    EXPECT_EQ(live.size(), live_count);

    // Nothing was recycled behind the holders' backs: every block still has
    // its own bytes, so no extent was handed to somebody else.
    for (size_t i = 0; i < live.size(); ++i) {
        ASSERT_TRUE(static_cast<bool>(live[i]));
        std::vector<uint8_t> readback(MARKER_BYTES, 0);
        ASSERT_TRUE(
            live[i].data().read(0, AsWritableBytes(readback)).has_value());
        EXPECT_EQ(readback, Pattern(MARKER_BYTES, static_cast<uint8_t>(i)))
            << "block " << i << " was recycled under its holder";
        EXPECT_EQ(pool->get(live[i].id()), &live[i].data());
    }

    // Releasing leases is the one and only way space comes back.
    live.clear();
    EXPECT_EQ(pool->usage(), 0u);
    EXPECT_TRUE(pool->allocate(BIG_BLOCK, 0).has_value());
}

// ---------------------------------------------------------------------------
// Multiple arenas (pool-internal placement, invisible above)
// ---------------------------------------------------------------------------

TEST_F(BlockPoolTest, AllocationsSpreadAcrossEveryArena) {
    auto pool = MakePool({Arena(ARENA_CAPACITY), Arena(ARENA_CAPACITY)});
    ASSERT_NE(pool, nullptr);
    EXPECT_EQ(pool->capacity(), 2 * ARENA_CAPACITY);

    std::vector<BlockAllocation> live;
    std::set<uint32_t> targets;
    for (int i = 0; i < 4; ++i) {
        auto allocated = pool->allocate(TEST_BLOCK_SIZE, 0);
        ASSERT_TRUE(allocated.has_value());
        // target_index is opaque above the pool; it is read here only to
        // prove that placement really did use both arenas.
        targets.insert(allocated->id().target_index);
        live.push_back(std::move(*allocated));
    }
    EXPECT_EQ(targets.size(), 2u) << "placement never left the first arena";
    EXPECT_GE(pool->usage(), 4 * TEST_BLOCK_SIZE);

    live.clear();
    EXPECT_EQ(pool->usage(), 0u);
}

TEST_F(BlockPoolTest, AllocationFallsThroughWhenOneArenaCannotServeIt) {
    constexpr size_t SMALL_ARENA = 64u << 10;
    constexpr size_t LARGE_ARENA = 1u << 20;
    constexpr size_t OVERSIZED_FOR_SMALL = 128u << 10;
    auto pool = MakePool({Arena(SMALL_ARENA), Arena(LARGE_ARENA)});
    ASSERT_NE(pool, nullptr);
    EXPECT_EQ(pool->capacity(), SMALL_ARENA + LARGE_ARENA);

    // No request of this size can ever fit the first arena, so success proves
    // the pool failed over internally instead of surfacing the miss.
    std::vector<BlockAllocation> live;
    for (int i = 0; i < 4; ++i) {
        auto allocated = pool->allocate(OVERSIZED_FOR_SMALL, 0);
        ASSERT_TRUE(allocated.has_value()) << "iteration " << i;
        EXPECT_EQ(allocated->id().target_index, 1u);
        live.push_back(std::move(*allocated));
    }
    EXPECT_GE(pool->usage(), 4 * OVERSIZED_FOR_SMALL);

    // A block that no arena can hold is still NO_AVAILABLE_HANDLE, not a
    // partial or split allocation.
    auto impossible = pool->allocate(SMALL_ARENA + LARGE_ARENA, 0);
    ASSERT_FALSE(impossible.has_value());
    EXPECT_EQ(impossible.error(), ErrorCode::NO_AVAILABLE_HANDLE);

    live.clear();
    EXPECT_EQ(pool->usage(), 0u);
}

// ---------------------------------------------------------------------------
// free() guards
// ---------------------------------------------------------------------------

TEST_F(BlockPoolTest, FreeingTheSamePhysicalIdTwiceIsRejected) {
    auto pool = MakePool({Arena(ARENA_CAPACITY)});
    ASSERT_NE(pool, nullptr);

    auto allocated = pool->allocate(TEST_BLOCK_SIZE, 0);
    ASSERT_TRUE(allocated.has_value());
    const PhysicalBlockId id = allocated->id();
    ASSERT_GT(pool->usage(), 0u);

    ASSERT_TRUE(pool->free(id).has_value());
    EXPECT_EQ(pool->usage(), 0u);
    EXPECT_EQ(pool->get(id), nullptr);

    auto second = pool->free(id);
    ASSERT_FALSE(second.has_value());
    EXPECT_EQ(second.error(), ErrorCode::INVALID_PARAMS);
    // The rejected free must not have subtracted a second time, which would
    // let usage underflow and permanently over-report free space.
    EXPECT_EQ(pool->usage(), 0u);

    // The stale lease hits the same guard on destruction and the pool stays
    // usable afterwards.
    allocated->reset();
    EXPECT_EQ(pool->usage(), 0u);

    auto reused = pool->allocate(TEST_BLOCK_SIZE, 0);
    ASSERT_TRUE(reused.has_value());
    const std::vector<uint8_t> payload = Pattern(TEST_BLOCK_SIZE, 0x77);
    ASSERT_TRUE(reused->data().write(0, AsBytes(payload)).has_value());
    std::vector<uint8_t> readback(TEST_BLOCK_SIZE, 0);
    ASSERT_TRUE(reused->data().read(0, AsWritableBytes(readback)).has_value());
    EXPECT_EQ(readback, payload);
}

TEST_F(BlockPoolTest, FreeWithAForeignOrUnknownIdIsRejected) {
    auto pool = MakePool({Arena(ARENA_CAPACITY)});
    auto other = MakePool({Arena(ARENA_CAPACITY)});
    ASSERT_NE(pool, nullptr);
    ASSERT_NE(other, nullptr);
    ASSERT_NE(pool->id(), other->id());

    auto foreign = other->allocate(TEST_BLOCK_SIZE, 0);
    ASSERT_TRUE(foreign.has_value());
    const size_t other_usage = other->usage();

    auto stolen = pool->free(foreign->id());
    ASSERT_FALSE(stolen.has_value());
    EXPECT_EQ(stolen.error(), ErrorCode::INVALID_PARAMS);
    // The other pool's block is untouched: pool_id is what keeps two pools
    // from freeing each other's extents.
    EXPECT_EQ(other->usage(), other_usage);
    EXPECT_NE(other->get(foreign->id()), nullptr);
    EXPECT_EQ(pool->get(foreign->id()), nullptr);

    const PhysicalBlockId unknown_local{.pool_id = pool->id(),
                                        .target_index = 0,
                                        .local_id = 987654321,
                                        .generation = 1};
    auto unknown = pool->free(unknown_local);
    ASSERT_FALSE(unknown.has_value());
    EXPECT_EQ(unknown.error(), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(pool->get(unknown_local), nullptr);

    const PhysicalBlockId bad_target{.pool_id = pool->id(),
                                     .target_index = 7,
                                     .local_id = 1,
                                     .generation = 1};
    auto out_of_range = pool->free(bad_target);
    ASSERT_FALSE(out_of_range.has_value());
    EXPECT_EQ(out_of_range.error(), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(pool->get(bad_target), nullptr);
}

TEST_F(BlockPoolTest, GetReturnsTheBorrowedHandleOnlyWhileTheLeaseIsAlive) {
    auto pool = MakePool({Arena(ARENA_CAPACITY)});
    ASSERT_NE(pool, nullptr);

    PhysicalBlockId id{};
    {
        auto allocated = pool->allocate(TEST_BLOCK_SIZE, 0);
        ASSERT_TRUE(allocated.has_value());
        id = allocated->id();
        BlockDataHandle* borrowed = pool->get(id);
        ASSERT_NE(borrowed, nullptr);
        // The lease and the pool must name the same handle, otherwise the two
        // views of a block could diverge.
        EXPECT_EQ(borrowed, &allocated->data());
        EXPECT_EQ(borrowed->size(), TEST_BLOCK_SIZE);
    }
    EXPECT_EQ(pool->get(id), nullptr);
}

// ---------------------------------------------------------------------------
// BlockAllocation
// ---------------------------------------------------------------------------

TEST_F(BlockPoolTest, BlockAllocationIsMoveOnlyAndMovesDisarmTheSource) {
    static_assert(!std::is_copy_constructible_v<BlockAllocation>,
                  "a copied lease would free the same block twice");
    static_assert(!std::is_copy_assignable_v<BlockAllocation>);
    static_assert(std::is_move_constructible_v<BlockAllocation>);
    static_assert(std::is_move_assignable_v<BlockAllocation>);

    auto pool = MakePool({Arena(ARENA_CAPACITY)});
    ASSERT_NE(pool, nullptr);

    auto first = pool->allocate(TEST_BLOCK_SIZE, 0);
    auto second = pool->allocate(TEST_BLOCK_SIZE, 0);
    ASSERT_TRUE(first.has_value());
    ASSERT_TRUE(second.has_value());
    const PhysicalBlockId first_id = first->id();
    const size_t both_alive = pool->usage();

    BlockAllocation moved(std::move(*first));
    EXPECT_TRUE(static_cast<bool>(moved));
    EXPECT_FALSE(static_cast<bool>(*first));
    EXPECT_EQ(first->size(), 0u);
    EXPECT_EQ(moved.id(), first_id);
    EXPECT_EQ(moved.size(), TEST_BLOCK_SIZE);
    // A move transfers the lease; it does not release anything.
    EXPECT_EQ(pool->usage(), both_alive);
    EXPECT_NE(pool->get(first_id), nullptr);

    // Move-assignment must release whatever the target already held.
    moved = std::move(*second);
    EXPECT_TRUE(static_cast<bool>(moved));
    EXPECT_EQ(pool->get(first_id), nullptr);
    EXPECT_LT(pool->usage(), both_alive);
    EXPECT_GT(pool->usage(), 0u);

    // The disarmed source destructors must not free the moved-to block.
    first->reset();
    second->reset();
    EXPECT_TRUE(static_cast<bool>(moved));
    EXPECT_NE(pool->get(moved.id()), nullptr);
}

TEST_F(BlockPoolTest, BlockAllocationResetIsIdempotentAndFreesExactlyOnce) {
    auto pool = MakePool({Arena(ARENA_CAPACITY)});
    ASSERT_NE(pool, nullptr);

    auto allocated = pool->allocate(TEST_BLOCK_SIZE, 0);
    ASSERT_TRUE(allocated.has_value());
    const PhysicalBlockId id = allocated->id();
    ASSERT_GT(pool->usage(), 0u);

    allocated->reset();
    EXPECT_FALSE(static_cast<bool>(*allocated));
    EXPECT_EQ(pool->usage(), 0u);

    // Repeated reset() (and the destructor that follows) must be silent
    // no-ops, not repeated free() calls against a recycled id.
    allocated->reset();
    allocated->reset();
    EXPECT_EQ(pool->usage(), 0u);

    auto reallocated = pool->allocate(TEST_BLOCK_SIZE, 0);
    ASSERT_TRUE(reallocated.has_value());
    const size_t used = pool->usage();
    allocated->reset();
    EXPECT_EQ(pool->usage(), used) << "a stale lease released a live block";
    EXPECT_NE(pool->get(reallocated->id()), nullptr);

    // A default-constructed lease owns nothing at all.
    BlockAllocation empty;
    EXPECT_FALSE(static_cast<bool>(empty));
    EXPECT_EQ(empty.size(), 0u);
    empty.reset();
    EXPECT_EQ(pool->usage(), used);
    EXPECT_EQ(pool->get(id), nullptr);
}

// ---------------------------------------------------------------------------
// MutableBlock / CompletedBlock
// ---------------------------------------------------------------------------

TEST_F(BlockPoolTest, UnconsumedMutableBlockReturnsItsSpaceOnDestruction) {
    auto pool = MakePool({Arena(ARENA_CAPACITY)});
    ASSERT_NE(pool, nullptr);

    PhysicalBlockId id{};
    {
        auto allocated = pool->allocate(TEST_BLOCK_SIZE, 0);
        ASSERT_TRUE(allocated.has_value());
        auto block = MutableBlock::make_for_tiler(std::move(*allocated));
        EXPECT_TRUE(static_cast<bool>(block));
        EXPECT_EQ(block.size(), TEST_BLOCK_SIZE);
        id = block.physical_id();
        EXPECT_GT(pool->usage(), 0u);

        const std::vector<uint8_t> payload = Pattern(TEST_BLOCK_SIZE, 0x2a);
        EXPECT_TRUE(block.write(0, AsBytes(payload)).has_value());
        // The range guard still applies through the wrapper.
        auto past_end = block.write(TEST_BLOCK_SIZE, AsBytes(payload));
        ASSERT_FALSE(past_end.has_value());
        EXPECT_EQ(past_end.error(), ErrorCode::INVALID_PARAMS);
    }
    // Abandoning a half-written block is a complete rollback: no leak, no
    // half-visible state.
    EXPECT_EQ(pool->usage(), 0u);
    EXPECT_EQ(pool->get(id), nullptr);
}

TEST_F(BlockPoolTest, ExplicitAbortReleasesTheMutableBlockImmediately) {
    auto pool = MakePool({Arena(ARENA_CAPACITY)});
    ASSERT_NE(pool, nullptr);

    auto allocated = pool->allocate(TEST_BLOCK_SIZE, 0);
    ASSERT_TRUE(allocated.has_value());
    auto block = MutableBlock::make_for_tiler(std::move(*allocated));
    const PhysicalBlockId id = block.physical_id();

    block.abort();
    EXPECT_FALSE(static_cast<bool>(block));
    EXPECT_EQ(pool->usage(), 0u);
    EXPECT_EQ(pool->get(id), nullptr);

    // An aborted block can no longer accept writes or be completed.
    const std::vector<uint8_t> payload = Pattern(8, 0x01);
    auto write_after_abort = block.write(0, AsBytes(payload));
    ASSERT_FALSE(write_after_abort.has_value());
    EXPECT_EQ(write_after_abort.error(), ErrorCode::INTERNAL_ERROR);

    auto completed = std::move(block).complete("key");
    ASSERT_FALSE(completed.has_value());
    EXPECT_EQ(completed.error(), ErrorCode::INTERNAL_ERROR);

    block.abort();  // idempotent
    EXPECT_EQ(pool->usage(), 0u);
}

TEST_F(BlockPoolTest, CompleteConsumesTheMutableBlockAndKeepsTheData) {
    auto pool = MakePool({Arena(ARENA_CAPACITY)});
    ASSERT_NE(pool, nullptr);

    const std::vector<uint8_t> payload = Pattern(TEST_BLOCK_SIZE, 0x3c);
    PhysicalBlockId id{};
    {
        auto allocated = pool->allocate(TEST_BLOCK_SIZE, 0);
        ASSERT_TRUE(allocated.has_value());
        auto block = MutableBlock::make_for_tiler(std::move(*allocated));
        id = block.physical_id();
        ASSERT_TRUE(block.write(0, AsBytes(payload)).has_value());
        const size_t used_before = pool->usage();

        auto completed = std::move(block).complete("tiler/key");
        ASSERT_TRUE(completed.has_value()) << ToString(completed.error());
        EXPECT_TRUE(static_cast<bool>(*completed));
        EXPECT_EQ(completed->key(), "tiler/key");
        EXPECT_EQ(completed->size(), TEST_BLOCK_SIZE);
        EXPECT_EQ(completed->physical_id(), id);

        // The source is consumed, so nothing can write to a completed block.
        EXPECT_FALSE(static_cast<bool>(block));
        auto late_write = block.write(0, AsBytes(payload));
        ASSERT_FALSE(late_write.has_value());
        EXPECT_EQ(late_write.error(), ErrorCode::INTERNAL_ERROR);
        EXPECT_FALSE(block.get_transfer_address().has_value());

        // Handing ownership over is not a release, and the bytes survive it.
        EXPECT_EQ(pool->usage(), used_before);
        BlockDataHandle* handle = pool->get(id);
        ASSERT_NE(handle, nullptr);
        std::vector<uint8_t> readback(TEST_BLOCK_SIZE, 0);
        ASSERT_TRUE(handle->read(0, AsWritableBytes(readback)).has_value());
        EXPECT_EQ(readback, payload);
    }
    // An unregistered CompletedBlock is still a rollback when it dies.
    EXPECT_EQ(pool->usage(), 0u);
    EXPECT_EQ(pool->get(id), nullptr);
}

TEST_F(BlockPoolTest, AbortedCompletedBlockReturnsItsSpaceImmediately) {
    auto pool = MakePool({Arena(ARENA_CAPACITY)});
    ASSERT_NE(pool, nullptr);

    auto allocated = pool->allocate(TEST_BLOCK_SIZE, 0);
    ASSERT_TRUE(allocated.has_value());
    auto block = MutableBlock::make_for_tiler(std::move(*allocated));
    auto completed = std::move(block).complete("aborted/key");
    ASSERT_TRUE(completed.has_value());
    const PhysicalBlockId id = completed->physical_id();
    ASSERT_GT(pool->usage(), 0u);

    completed->abort();
    EXPECT_FALSE(static_cast<bool>(*completed));
    EXPECT_EQ(pool->usage(), 0u);
    EXPECT_EQ(pool->get(id), nullptr);

    // The destructor must not free the same extent a second time.
    completed->abort();
    EXPECT_EQ(pool->usage(), 0u);
}

// ---------------------------------------------------------------------------
// CreateBlockPool
// ---------------------------------------------------------------------------

// Free must credit back exactly what Allocate charged. Recomputing the
// padding from the arena's alignment instead of the requested one leaks a few
// bytes of accounting per allocate/free cycle, and a long-running tier
// eventually reports itself full while the allocator sees it as empty.
TEST_F(BlockPoolTest, UsageAccountingIsExactWhenAlignmentsDiffer) {
    DramArenaConfig arena;
    arena.capacity_bytes = 4ULL * 1024 * 1024;
    arena.alignment = 64;
    auto pool = MakePool({arena});
    ASSERT_NE(pool, nullptr);
    ASSERT_EQ(pool->usage(), 0u);

    constexpr size_t TEST_BLOCK_SIZE = 4096;
    for (int i = 0; i < 32; ++i) {
        // Stricter than the arena, so the charged and credited paddings differ
        // if they are derived from different alignments.
        auto block = pool->allocate(TEST_BLOCK_SIZE, 4096);
        ASSERT_TRUE(block.has_value()) << "iteration " << i;
        EXPECT_GT(pool->usage(), 0u);
    }
    EXPECT_EQ(pool->usage(), 0u)
        << "usage drifted after 32 allocate/free cycles";

    // Looser than the arena, which drifts the other way.
    for (int i = 0; i < 32; ++i) {
        auto block = pool->allocate(TEST_BLOCK_SIZE, 1);
        ASSERT_TRUE(block.has_value()) << "iteration " << i;
    }
    EXPECT_EQ(pool->usage(), 0u);
}

TEST_F(BlockPoolTest, CreateBlockPoolBuildsAnInitializedDramPool) {
    DramBlockPoolConfig dram;
    dram.arenas.push_back(Arena(ARENA_CAPACITY));
    dram.arenas.push_back(Arena(2 * ARENA_CAPACITY, 4096));
    const BlockPoolConfig config = dram;

    auto pool = CreateBlockPool(config, std::shared_ptr<TransferEngine>{});
    ASSERT_TRUE(pool.has_value()) << ToString(pool.error());
    ASSERT_NE(pool.value(), nullptr);
    // The factory returns an already-initialized pool: callers above it never
    // see an init() step, only the BlockPool interface.
    EXPECT_EQ(pool.value()->capacity(), 3 * ARENA_CAPACITY);
    EXPECT_EQ(pool.value()->usage(), 0u);

    const BlockPoolCapabilities caps = pool.value()->capabilities();
    EXPECT_TRUE(caps.direct_cpu_access);
    EXPECT_TRUE(caps.te_addressable);
    EXPECT_FALSE(caps.persistent);
    EXPECT_EQ(caps.minimum_alignment, 4096u);

    auto allocated = pool.value()->allocate(TEST_BLOCK_SIZE, 0);
    ASSERT_TRUE(allocated.has_value());
    EXPECT_EQ(allocated->id().pool_id, pool.value()->id());
    const std::vector<uint8_t> payload = Pattern(TEST_BLOCK_SIZE, 0x09);
    ASSERT_TRUE(allocated->data().write(0, AsBytes(payload)).has_value());
    std::vector<uint8_t> readback(TEST_BLOCK_SIZE, 0);
    ASSERT_TRUE(
        allocated->data().read(0, AsWritableBytes(readback)).has_value());
    EXPECT_EQ(readback, payload);
}

TEST_F(BlockPoolTest, CreateBlockPoolPropagatesAnInvalidDramConfiguration) {
    DramBlockPoolConfig dram;
    dram.arenas.push_back(Arena(0));
    const BlockPoolConfig config = dram;

    auto pool = CreateBlockPool(config, std::shared_ptr<TransferEngine>{});
    ASSERT_FALSE(pool.has_value());
    EXPECT_EQ(pool.error(), ErrorCode::INVALID_PARAMS);
}

TEST_F(BlockPoolTest, CreateBlockPoolBuildsAnInitializedSsdPool) {
    SSDBlockPoolConfig ssd;
    SSDDeviceConfig device;
    device.file_path = storage_path_("factory.data");
    device.capacity_bytes = 1024 * 1024;
    ssd.devices.push_back(device);
    const BlockPoolConfig config = ssd;

    auto pool = CreateBlockPool(config, std::shared_ptr<TransferEngine>{});
    ASSERT_TRUE(pool.has_value()) << ToString(pool.error());
    ASSERT_NE(pool.value(), nullptr);
    EXPECT_EQ(pool.value()->capacity(), 1024u * 1024u);

    const BlockPoolCapabilities caps = pool.value()->capabilities();
    EXPECT_FALSE(caps.direct_cpu_access);
    EXPECT_FALSE(caps.te_addressable);
    EXPECT_TRUE(caps.persistent);
}

// ---------------------------------------------------------------------------
// SSDBlockPool
// ---------------------------------------------------------------------------

TEST_F(BlockPoolTest, SsdBlockRoundTripsThroughTheFile) {
    auto pool =
        make_ssd_pool_({ssd_device_("roundtrip.data", 4 * 1024 * 1024)});
    ASSERT_NE(pool, nullptr);

    auto allocated = pool->allocate(TEST_BLOCK_SIZE, 0);
    ASSERT_TRUE(allocated.has_value()) << ToString(allocated.error());

    const std::vector<uint8_t> payload = Pattern(TEST_BLOCK_SIZE, 0x5a);
    ASSERT_TRUE(allocated->data().write(0, AsBytes(payload)).has_value());
    ASSERT_TRUE(allocated->data().commit().has_value());

    std::vector<uint8_t> readback(TEST_BLOCK_SIZE, 0);
    ASSERT_TRUE(
        allocated->data().read(0, AsWritableBytes(readback)).has_value());
    EXPECT_EQ(readback, payload);

    // Partial read at an offset, so the pread loop is exercised with a
    // non-zero start rather than only whole-block IO.
    std::vector<uint8_t> tail(64, 0);
    ASSERT_TRUE(allocated->data()
                    .read(TEST_BLOCK_SIZE - 64, AsWritableBytes(tail))
                    .has_value());
    EXPECT_EQ(tail, std::vector<uint8_t>(payload.end() - 64, payload.end()));
}

// The defining property of a slow tier: it holds data without ever exposing a
// pointer, so nothing above it can publish an address for storage that is not
// memory.
TEST_F(BlockPoolTest, SsdBlocksNeverExposeAnAddress) {
    auto pool = make_ssd_pool_({ssd_device_("noaddr.data", 1024 * 1024)});
    ASSERT_NE(pool, nullptr);

    auto allocated = pool->allocate(TEST_BLOCK_SIZE, 0);
    ASSERT_TRUE(allocated.has_value());
    EXPECT_FALSE(allocated->data().get_transfer_address().has_value());

    auto block = MutableBlock::make_for_tiler(std::move(*allocated));
    EXPECT_FALSE(block.get_transfer_address().has_value());
}

TEST_F(BlockPoolTest, SsdReadAndWriteOutsideTheBlockAreRejected) {
    auto pool = make_ssd_pool_({ssd_device_("range.data", 1024 * 1024)});
    ASSERT_NE(pool, nullptr);
    auto allocated = pool->allocate(TEST_BLOCK_SIZE, 0);
    ASSERT_TRUE(allocated.has_value());

    std::vector<uint8_t> buffer(TEST_BLOCK_SIZE, 0);
    auto past_end = allocated->data().read(1, AsWritableBytes(buffer));
    ASSERT_FALSE(past_end.has_value());
    EXPECT_EQ(past_end.error(), ErrorCode::INVALID_PARAMS);

    auto beyond = allocated->data().write(TEST_BLOCK_SIZE + 1, AsBytes(buffer));
    ASSERT_FALSE(beyond.has_value());
    EXPECT_EQ(beyond.error(), ErrorCode::INVALID_PARAMS);

    // offset + length wraps; the bound check must come after the overflow one.
    std::vector<uint8_t> small(8, 0);
    auto overflowing = allocated->data().read(
        std::numeric_limits<size_t>::max() - 3, AsWritableBytes(small));
    ASSERT_FALSE(overflowing.has_value());
    EXPECT_EQ(overflowing.error(), ErrorCode::INVALID_PARAMS);
}

// One extent must not overlap another: writing through one block cannot be
// visible through a different one.
TEST_F(BlockPoolTest, SsdExtentsDoNotOverlap) {
    auto pool = make_ssd_pool_({ssd_device_("extents.data", 4 * 1024 * 1024)});
    ASSERT_NE(pool, nullptr);

    std::vector<BlockAllocation> blocks;
    for (int i = 0; i < 8; ++i) {
        auto allocated = pool->allocate(TEST_BLOCK_SIZE, 0);
        ASSERT_TRUE(allocated.has_value()) << "block " << i;
        const std::vector<uint8_t> payload =
            Pattern(TEST_BLOCK_SIZE, static_cast<uint8_t>(0x10 + i));
        ASSERT_TRUE(allocated->data().write(0, AsBytes(payload)).has_value());
        blocks.push_back(std::move(*allocated));
    }
    for (int i = 0; i < 8; ++i) {
        std::vector<uint8_t> readback(TEST_BLOCK_SIZE, 0);
        ASSERT_TRUE(
            blocks[i].data().read(0, AsWritableBytes(readback)).has_value());
        EXPECT_EQ(readback,
                  Pattern(TEST_BLOCK_SIZE, static_cast<uint8_t>(0x10 + i)))
            << "block " << i << " was overwritten by a neighbour";
    }
}

TEST_F(BlockPoolTest, SsdExtentsAreReusedAfterRelease) {
    auto pool = make_ssd_pool_({ssd_device_("reuse.data", 256 * 1024)});
    ASSERT_NE(pool, nullptr);

    // Fill the device, drop everything, then fill it again: a pure extent
    // allocator must hand the same space back out.
    size_t first_round = 0;
    {
        std::vector<BlockAllocation> blocks;
        for (;;) {
            auto allocated = pool->allocate(TEST_BLOCK_SIZE, 0);
            if (!allocated.has_value()) {
                EXPECT_EQ(allocated.error(), ErrorCode::NO_AVAILABLE_HANDLE);
                break;
            }
            blocks.push_back(std::move(*allocated));
            ++first_round;
        }
        ASSERT_GT(first_round, 0u);
    }
    EXPECT_EQ(pool->usage(), 0u);

    size_t second_round = 0;
    std::vector<BlockAllocation> blocks;
    for (;;) {
        auto allocated = pool->allocate(TEST_BLOCK_SIZE, 0);
        if (!allocated.has_value()) break;
        blocks.push_back(std::move(*allocated));
        ++second_round;
    }
    EXPECT_EQ(second_round, first_round);
}

// Exhaustion must leave live SSD allocations intact.
TEST_F(BlockPoolTest, ExhaustedSsdPoolKeepsEveryLiveBlock) {
    auto pool = make_ssd_pool_({ssd_device_("exhaust.data", 256 * 1024)});
    ASSERT_NE(pool, nullptr);

    std::vector<BlockAllocation> blocks;
    for (;;) {
        auto allocated = pool->allocate(TEST_BLOCK_SIZE, 0);
        if (!allocated.has_value()) {
            EXPECT_EQ(allocated.error(), ErrorCode::NO_AVAILABLE_HANDLE);
            break;
        }
        const std::vector<uint8_t> payload = Pattern(
            TEST_BLOCK_SIZE, static_cast<uint8_t>(blocks.size() & 0xff));
        ASSERT_TRUE(allocated->data().write(0, AsBytes(payload)).has_value());
        blocks.push_back(std::move(*allocated));
    }
    ASSERT_GT(blocks.size(), 1u);

    const size_t used_at_exhaustion = pool->usage();
    auto retry = pool->allocate(TEST_BLOCK_SIZE, 0);
    ASSERT_FALSE(retry.has_value());
    EXPECT_EQ(pool->usage(), used_at_exhaustion)
        << "the pool reclaimed space on its own";

    for (size_t i = 0; i < blocks.size(); ++i) {
        std::vector<uint8_t> readback(TEST_BLOCK_SIZE, 0);
        ASSERT_TRUE(
            blocks[i].data().read(0, AsWritableBytes(readback)).has_value());
        EXPECT_EQ(readback,
                  Pattern(TEST_BLOCK_SIZE, static_cast<uint8_t>(i & 0xff)))
            << "block " << i << " was evicted underneath its owner";
    }
}

TEST_F(BlockPoolTest, SsdPoolSpreadsAcrossDevicesAndFallsThrough) {
    auto pool =
        make_ssd_pool_({ssd_device_("dev_small.data", 128 * 1024),
                        ssd_device_("dev_large.data", 4 * 1024 * 1024)});
    ASSERT_NE(pool, nullptr);
    EXPECT_EQ(pool->capacity(), 128u * 1024u + 4u * 1024u * 1024u);

    std::vector<BlockAllocation> blocks;
    std::set<uint32_t> devices_used;
    for (int i = 0; i < 16; ++i) {
        auto allocated = pool->allocate(TEST_BLOCK_SIZE, 0);
        ASSERT_TRUE(allocated.has_value()) << "block " << i;
        devices_used.insert(allocated->id().target_index);
        blocks.push_back(std::move(*allocated));
    }
    EXPECT_EQ(devices_used.size(), 2u) << "both devices should have been used";

    // Keep going past the small device's capacity: the pool must fall through
    // to the large one rather than reporting exhaustion.
    for (int i = 0; i < 64; ++i) {
        auto allocated = pool->allocate(TEST_BLOCK_SIZE, 0);
        ASSERT_TRUE(allocated.has_value())
            << "fallthrough failed at block " << i;
        blocks.push_back(std::move(*allocated));
    }
}

TEST_F(BlockPoolTest, SsdFsyncOnCommitIsHonoured) {
    SSDDeviceConfig device = ssd_device_("fsync.data", 1024 * 1024);
    device.fsync_on_commit = true;
    auto pool = make_ssd_pool_({device});
    ASSERT_NE(pool, nullptr);

    auto allocated = pool->allocate(TEST_BLOCK_SIZE, 0);
    ASSERT_TRUE(allocated.has_value());
    const std::vector<uint8_t> payload = Pattern(TEST_BLOCK_SIZE, 0x77);
    ASSERT_TRUE(allocated->data().write(0, AsBytes(payload)).has_value());
    ASSERT_TRUE(allocated->data().commit().has_value());

    std::vector<uint8_t> readback(TEST_BLOCK_SIZE, 0);
    ASSERT_TRUE(
        allocated->data().read(0, AsWritableBytes(readback)).has_value());
    EXPECT_EQ(readback, payload);
}

TEST_F(BlockPoolTest, SsdUsageAccountingIsExactWhenAlignmentsDiffer) {
    SSDDeviceConfig device = ssd_device_("align.data", 4 * 1024 * 1024);
    device.alignment = 512;
    auto pool = make_ssd_pool_({device});
    ASSERT_NE(pool, nullptr);

    for (int i = 0; i < 32; ++i) {
        auto block = pool->allocate(TEST_BLOCK_SIZE, 4096);
        ASSERT_TRUE(block.has_value()) << "iteration " << i;
    }
    EXPECT_EQ(pool->usage(), 0u) << "usage drifted across allocate/free cycles";
}

TEST_F(BlockPoolTest, SsdPoolRejectsAllocationBeforeInit) {
    SSDBlockPool pool(
        SSDBlockPoolConfig{{ssd_device_("init.data", ARENA_CAPACITY)}});
    auto rejected = pool.allocate(TEST_BLOCK_SIZE, 0);
    ASSERT_FALSE(rejected.has_value());
    EXPECT_EQ(rejected.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);

    ASSERT_TRUE(pool.init().has_value());
    EXPECT_TRUE(pool.allocate(TEST_BLOCK_SIZE, 0).has_value());
}

TEST_F(BlockPoolTest, InvalidSsdConfigurationIsRejected) {
    SSDBlockPoolConfig empty;
    EXPECT_EQ(SSDBlockPool(empty).init().error(), ErrorCode::INVALID_PARAMS);

    SSDBlockPoolConfig no_path;
    SSDDeviceConfig missing;
    missing.capacity_bytes = 1024 * 1024;
    no_path.devices.push_back(missing);
    EXPECT_EQ(SSDBlockPool(no_path).init().error(), ErrorCode::INVALID_PARAMS);

    SSDBlockPoolConfig zero_capacity;
    zero_capacity.devices.push_back(ssd_device_("zero.data", 0));
    EXPECT_EQ(SSDBlockPool(zero_capacity).init().error(),
              ErrorCode::INVALID_PARAMS);

    SSDBlockPoolConfig bad_alignment;
    SSDDeviceConfig odd = ssd_device_("odd.data", 1024 * 1024);
    odd.alignment = 3000;
    bad_alignment.devices.push_back(odd);
    EXPECT_EQ(SSDBlockPool(bad_alignment).init().error(),
              ErrorCode::INVALID_PARAMS);
}

// Use a small node budget to exhaust metadata while byte usage is still tiny.
// Repeat with a larger budget: more blocks must fit without changing capacity.
TEST_F(BlockPoolTest, PerTargetNodeBudgetControlsExhaustionAndReuse) {
    for (bool ssd : {false, true}) {
        for (uint32_t max_nodes : {2u, 4u, 8u}) {
            SCOPED_TRACE(::testing::Message()
                         << "ssd=" << ssd << ", max_nodes=" << max_nodes);
            BlockPoolConfig config;
            if (ssd) {
                auto device = ssd_device_("node-budget.data", ARENA_CAPACITY);
                device.allocator_init_capacity = 1;
                device.allocator_max_capacity = max_nodes;
                config = SSDBlockPoolConfig{{device}};
            } else {
                auto arena = Arena(ARENA_CAPACITY);
                arena.allocator_init_capacity = 1;
                arena.allocator_max_capacity = max_nodes;
                config = DramBlockPoolConfig{{arena}};
            }
            auto pool = CreateBlockPool(config, nullptr);
            ASSERT_TRUE(pool.has_value());
            std::vector<BlockAllocation> blocks;
            for (uint32_t i = 0; i < max_nodes - 1; ++i) {
                auto block = (*pool)->allocate(TEST_BLOCK_SIZE, 1);
                ASSERT_TRUE(block.has_value()) << "block " << i;
                const auto payload = Pattern(TEST_BLOCK_SIZE, i);
                ASSERT_TRUE(
                    block->data().write(0, AsBytes(payload)).has_value());
                blocks.push_back(std::move(*block));
            }
            auto full = (*pool)->allocate(TEST_BLOCK_SIZE, 1);
            ASSERT_FALSE(full.has_value());
            EXPECT_EQ(full.error(), ErrorCode::NO_AVAILABLE_HANDLE);
            EXPECT_LT((*pool)->usage(), (*pool)->capacity() / 10);

            // Exhaustion never evicts or corrupts an existing block.
            for (uint32_t i = 0; i < blocks.size(); ++i) {
                std::vector<uint8_t> readback(TEST_BLOCK_SIZE);
                ASSERT_TRUE(blocks[i]
                                .data()
                                .read(0, AsWritableBytes(readback))
                                .has_value());
                EXPECT_EQ(readback, Pattern(TEST_BLOCK_SIZE, i));
            }
            blocks.pop_back();  // merge the last allocation with the free tail
            {
                auto reused = (*pool)->allocate(TEST_BLOCK_SIZE, 1);
                ASSERT_TRUE(reused.has_value());
            }
            blocks.clear();
            EXPECT_EQ((*pool)->usage(), 0u);
        }
    }
}

TEST_F(BlockPoolTest, InvalidNodeBudgetsFailBeforeAllocatingOrOpeningFiles) {
    for (const auto [init, max] :
         {std::pair{0u, 8u}, std::pair{1u, 1u}, std::pair{9u, 8u},
          std::pair{1u, std::numeric_limits<uint32_t>::max()}}) {
        auto arena = Arena(ARENA_CAPACITY);
        arena.allocator_init_capacity = init;
        arena.allocator_max_capacity = max;
        EXPECT_EQ(InitErrorOf({arena}), ErrorCode::INVALID_PARAMS);

        auto device = ssd_device_("invalid-nodes.data", ARENA_CAPACITY);
        device.allocator_init_capacity = init;
        device.allocator_max_capacity = max;
        EXPECT_EQ(SSDBlockPool(SSDBlockPoolConfig{{device}}).init().error(),
                  ErrorCode::INVALID_PARAMS);
        EXPECT_FALSE(std::filesystem::exists(device.file_path));
    }
}

TEST_F(BlockPoolTest, SsdNodeBudgetCanExceedTheLegacyMillionNodeLimit) {
    constexpr uint32_t BLOCKS = (1u << 20) + 1;
    auto device = ssd_device_("million-nodes.data", 2 * BLOCKS);
    device.alignment = 1;
    device.allocator_init_capacity = 2;
    device.allocator_max_capacity = BLOCKS + 1;  // one free tail node
    auto pool = make_ssd_pool_({device});
    ASSERT_NE(pool, nullptr);
    // Tiny extents and a sparse backing file keep this a metadata regression,
    // rather than writing gigabytes just to cross the old allocation limit.
    std::vector<BlockAllocation> blocks;
    blocks.reserve(BLOCKS);
    for (uint32_t i = 0; i < BLOCKS; ++i) {
        auto block = pool->allocate(1, 1);
        ASSERT_TRUE(block.has_value()) << "block " << i;
        blocks.push_back(std::move(*block));
    }
    EXPECT_EQ(pool->usage(), BLOCKS);
    EXPECT_EQ(pool->allocate(1, 1).error(), ErrorCode::NO_AVAILABLE_HANDLE);
    blocks.clear();
    EXPECT_EQ(pool->usage(), 0u);
    EXPECT_TRUE(pool->allocate(1, 1).has_value());
}

TEST_F(BlockPoolTest, DevicesSharingAnInodeAreRejectedBeforeTheSecondResize) {
    auto first = ssd_device_("shared-file.data", ARENA_CAPACITY);
    {
        auto pool = make_ssd_pool_({first});
        ASSERT_NE(pool, nullptr);
    }
    const auto alias = storage_path_("hardlink.data");
    std::filesystem::create_hard_link(first.file_path, alias);
    for (const auto& path : {first.file_path, alias}) {
        auto second = ssd_device_("unused.data", 2 * ARENA_CAPACITY);
        second.file_path = path;
        SSDBlockPool pool(SSDBlockPoolConfig{{first, second}});
        auto initialized = pool.init();
        ASSERT_FALSE(initialized.has_value());
        EXPECT_EQ(initialized.error(), ErrorCode::INVALID_PARAMS);
        EXPECT_EQ(std::filesystem::file_size(first.file_path), ARENA_CAPACITY);
    }
}

}  // namespace
}  // namespace mooncake
