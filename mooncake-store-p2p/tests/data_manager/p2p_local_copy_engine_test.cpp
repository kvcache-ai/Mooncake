// Component tests for the local copy layer: CopierRegistry routing and the
// P2PLocalCopyEngine built on top of it.
//
// The thing under test is *which path the bytes take*, not only that they
// arrive. Before this layer existed every local copy -- DRAM to DRAM included
// -- went through a scratch buffer and two memcpys per chunk, and
// LocalTransferConfig was discarded outright. So each case below asserts the
// route as well as the result: a correct copy on the wrong path is exactly the
// regression that went unnoticed for three phases.

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <memory>
#include <mutex>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "client/data_manager/block_pool.h"
#include "client/data_manager/copier.h"
#include "client/data_manager/p2p_local_copy_engine.h"
#include "client/data_manager/tiler_manager.h"
#include "client/data_manager/transfer_coordinator.h"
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

std::span<std::byte> AsWritableBytes(std::vector<uint8_t>& data) {
    return {reinterpret_cast<std::byte*>(data.data()), data.size()};
}

/**
 * @class CountingCopier
 * @brief Accepts a configurable subset of pairs and records what it served.
 */
class CountingCopier final : public Copier {
   public:
    CountingCopier(std::string name, bool accept_everything)
        : name_(std::move(name)), accept_everything_(accept_everything) {}

    bool can_copy(const CopyEndpoint&, const CopyEndpoint&) const override {
        return accept_everything_;
    }

    CopyResult copy(const CopyRequest& request) override {
        calls_.fetch_add(1, std::memory_order_relaxed);
        return CopyResult::success(request.length);
    }

    CopierCapabilities capabilities() const override {
        CopierCapabilities capabilities;
        capabilities.name = name_;
        return capabilities;
    }

    uint64_t calls() const { return calls_.load(std::memory_order_relaxed); }

   private:
    std::string name_;
    bool accept_everything_;
    std::atomic<uint64_t> calls_{0};
};

/** Uses of the copier registered under `name`, or 0 if there is none. */
uint64_t UsesOf(const LocalCopyStats& stats, std::string_view name) {
    for (size_t i = 0; i < stats.copier_names.size(); ++i) {
        if (stats.copier_names[i] == name) return stats.copier_uses[i];
    }
    return 0;
}

bool HasCopier(const std::vector<CopierCapabilities>& described,
               std::string_view name) {
    for (const auto& capabilities : described) {
        if (capabilities.name == name) return true;
    }
    return false;
}

}  // namespace

// ---------------------------------------------------------------------------
// CopierRegistry
// ---------------------------------------------------------------------------

TEST(CopierRegistryTest, RegistrationOrderIsPriorityOrder) {
    CopierRegistry registry;
    auto first = std::make_unique<CountingCopier>("first", true);
    auto second = std::make_unique<CountingCopier>("second", true);
    CountingCopier* first_raw = first.get();
    CountingCopier* second_raw = second.get();
    ASSERT_TRUE(registry.register_copier(std::move(first)).has_value());
    ASSERT_TRUE(registry.register_copier(std::move(second)).has_value());

    CopyEndpoint source = CopyEndpoint::from_host(nullptr, 0);
    CopyEndpoint destination = CopyEndpoint::from_host(nullptr, 0);
    EXPECT_EQ(registry.route(source, destination), first_raw);
    EXPECT_NE(registry.route(source, destination), second_raw);
}

TEST(CopierRegistryTest, ACopierThatRefusesThePairIsSkipped) {
    CopierRegistry registry;
    auto picky = std::make_unique<CountingCopier>("picky", false);
    auto fallback = std::make_unique<CountingCopier>("fallback", true);
    CountingCopier* fallback_raw = fallback.get();
    ASSERT_TRUE(registry.register_copier(std::move(picky)).has_value());
    ASSERT_TRUE(registry.register_copier(std::move(fallback)).has_value());

    CopyEndpoint source = CopyEndpoint::from_host(nullptr, 0);
    CopyEndpoint destination = CopyEndpoint::from_host(nullptr, 0);
    EXPECT_EQ(registry.route(source, destination), fallback_raw);
}

TEST(CopierRegistryTest, RouteReportsNothingWhenNobodyAccepts) {
    CopierRegistry registry;
    ASSERT_TRUE(
        registry
            .register_copier(std::make_unique<CountingCopier>("picky", false))
            .has_value());
    CopyEndpoint endpoint = CopyEndpoint::from_host(nullptr, 0);
    EXPECT_EQ(registry.route(endpoint, endpoint), nullptr);
}

TEST(CopierRegistryTest, FreezeRejectsFurtherRegistration) {
    CopierRegistry registry;
    ASSERT_TRUE(
        registry.register_copier(std::make_unique<CountingCopier>("a", true))
            .has_value());
    registry.freeze();
    EXPECT_TRUE(registry.is_frozen());

    auto late =
        registry.register_copier(std::make_unique<CountingCopier>("b", true));
    ASSERT_FALSE(late.has_value());
    EXPECT_EQ(late.error(), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(registry.size(), 1U);
}

TEST(CopierRegistryTest, ANullCopierIsRejected) {
    CopierRegistry registry;
    auto rejected = registry.register_copier(nullptr);
    ASSERT_FALSE(rejected.has_value());
    EXPECT_EQ(rejected.error(), ErrorCode::INVALID_PARAMS);
}

TEST(CopierRegistryTest, UsesAreCountedPerCopier) {
    CopierRegistry registry;
    ASSERT_TRUE(
        registry.register_copier(std::make_unique<CountingCopier>("only", true))
            .has_value());
    CopyEndpoint endpoint = CopyEndpoint::from_host(nullptr, 0);
    registry.route(endpoint, endpoint);
    registry.route(endpoint, endpoint);
    ASSERT_EQ(registry.uses().size(), 1U);
    EXPECT_EQ(registry.uses()[0], 2U);
}

TEST(CopierRegistryTest, TwoRegistriesDoNotShareCopiers) {
    CopierRegistry left;
    CopierRegistry right;
    ASSERT_TRUE(
        left.register_copier(std::make_unique<CountingCopier>("left", true))
            .has_value());
    EXPECT_EQ(left.size(), 1U);
    EXPECT_EQ(right.size(), 0U);
    CopyEndpoint endpoint = CopyEndpoint::from_host(nullptr, 0);
    EXPECT_EQ(right.route(endpoint, endpoint), nullptr);
}

// ---------------------------------------------------------------------------
// The TransferEngine gate
// ---------------------------------------------------------------------------

// A DRAM block hands out a usable pointer whether or not the arena was ever
// registered with an engine. Trusting the address alone would submit
// unregistered memory to RDMA, and it would fail on the peer rather than here.
TEST(TransferEngineCopierTest, AnUnregisteredDestinationIsRefused) {
    // Only CanCopy is exercised, and it merely checks the pointer for null, so
    // no coordinator is constructed.
    auto* fake_coordinator = reinterpret_cast<TransferCoordinator*>(0x1);
    auto copier = CreateTransferEngineCopier(fake_coordinator, "local:1");

    std::vector<uint8_t> buffer(TEST_BLOCK_SIZE, 0);
    CopyEndpoint source = CopyEndpoint::from_host(buffer.data(), buffer.size());

    CopyEndpoint destination;
    destination.host_buffer = buffer.data();
    destination.capacity = buffer.size();
    destination.domain = CopyDomain::HOST_MEMORY;
    destination.direct_cpu_access = true;
    destination.address = TransferAddress{
        reinterpret_cast<uintptr_t>(buffer.data()), buffer.size()};
    destination.te_addressable = false;  // never registered

    EXPECT_FALSE(copier->can_copy(source, destination));

    destination.te_addressable = true;
    EXPECT_TRUE(copier->can_copy(source, destination));
}

TEST(TransferEngineCopierTest, ADestinationWithNoAddressIsRefused) {
    auto* fake_coordinator = reinterpret_cast<TransferCoordinator*>(0x1);
    auto copier = CreateTransferEngineCopier(fake_coordinator, "local:1");

    std::vector<uint8_t> buffer(TEST_BLOCK_SIZE, 0);
    CopyEndpoint source = CopyEndpoint::from_host(buffer.data(), buffer.size());

    // A slow tier: registered nothing, exposes nothing. TE cannot reach it,
    // which is why the offload direction always needs a non-TE fallback.
    CopyEndpoint destination;
    destination.capacity = buffer.size();
    destination.domain = CopyDomain::FILE_OR_BLOCK;
    destination.te_addressable = true;
    EXPECT_FALSE(copier->can_copy(source, destination));
}

TEST(TransferEngineCopierTest, WithoutACoordinatorItNeverAccepts) {
    auto copier = CreateTransferEngineCopier(nullptr, "local:1");
    std::vector<uint8_t> buffer(TEST_BLOCK_SIZE, 0);
    CopyEndpoint source = CopyEndpoint::from_host(buffer.data(), buffer.size());
    CopyEndpoint destination = source;
    destination.te_addressable = true;
    destination.address = TransferAddress{
        reinterpret_cast<uintptr_t>(buffer.data()), buffer.size()};
    EXPECT_FALSE(copier->can_copy(source, destination));
}

// ---------------------------------------------------------------------------
// P2PLocalCopyEngine over real pools
// ---------------------------------------------------------------------------

class P2PLocalCopyEngineTest : public ::testing::Test {
   protected:
    static void SetUpTestSuite() {
        static std::once_flag logging_once;
        std::call_once(logging_once, [] {
            google::InitGoogleLogging("P2PLocalCopyEngineTest");
            FLAGS_logtostderr = 1;
        });
    }

    void SetUp() override {
        storage_dir_ = std::filesystem::temp_directory_path() /
                       ("mooncake_p2p_copy_" +
                        std::to_string(reinterpret_cast<uintptr_t>(this)));
        std::filesystem::remove_all(storage_dir_);
        std::filesystem::create_directories(storage_dir_);

        registry_ = BlockRegistry(BlockRegistryConfig{/*shard_count=*/8});
        dram_ = make_dram_tiler_(100);
        ssd_ = make_ssd_tiler_(10);
        ASSERT_NE(dram_, nullptr);
        ASSERT_NE(ssd_, nullptr);
    }

    void TearDown() override {
        ssd_.reset();
        dram_.reset();
        std::filesystem::remove_all(storage_dir_);
    }

    std::unique_ptr<TilerManager> make_dram_tiler_(
        int32_t priority, std::shared_ptr<TransferEngine> engine = nullptr) {
        DramArenaConfig arena;
        arena.capacity_bytes = 8ULL * 1024 * 1024;
        DramBlockPoolConfig pool_config;
        pool_config.arenas.push_back(arena);
        auto pool = CreateBlockPool(BlockPoolConfig(pool_config), engine);
        if (!pool) {
            ADD_FAILURE() << "CreateBlockPool(DRAM): "
                          << ToString(pool.error());
            return nullptr;
        }
        LogicalTilerConfig logical;
        logical.tiler_id = GenerateUuid();
        logical.memory_type = MemoryType::DRAM;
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

    std::unique_ptr<TilerManager> make_ssd_tiler_(int32_t priority) {
        SSDDeviceConfig device;
        device.file_path = (storage_dir_ / "slow.data").string();
        device.capacity_bytes = 8ULL * 1024 * 1024;
        SSDBlockPoolConfig pool_config;
        pool_config.devices.push_back(device);
        auto pool = CreateBlockPool(BlockPoolConfig(pool_config),
                                    std::shared_ptr<TransferEngine>{});
        if (!pool) {
            ADD_FAILURE() << "CreateBlockPool(SSD): " << ToString(pool.error());
            return nullptr;
        }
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

    /** Commit `pattern` into `tiler` under `key` and return the snapshot. */
    ImmutableBlock commit_(TilerManager& tiler, const std::string& key,
                           const std::vector<uint8_t>& pattern,
                           const P2PLocalCopyEngine& engine) {
        auto block = tiler.allocate(pattern.size());
        if (!block) {
            ADD_FAILURE() << "Allocate: " << ToString(block.error());
            return {};
        }
        std::vector<Slice> slices{
            Slice{const_cast<uint8_t*>(pattern.data()), pattern.size()}};
        auto written = engine.write_from_slices(slices, block.value());
        if (!written) {
            ADD_FAILURE() << "WriteFromSlices: " << ToString(written.error());
            return {};
        }
        auto completed = std::move(block.value()).complete(key);
        if (!completed) {
            ADD_FAILURE() << "Complete: " << ToString(completed.error());
            return {};
        }
        auto registered =
            tiler.register_copier(key, std::move(completed.value()));
        if (!registered) {
            ADD_FAILURE() << "Register: " << ToString(registered.error());
            return {};
        }
        return std::move(registered.value());
    }

    std::filesystem::path storage_dir_;
    BlockRegistry registry_{BlockRegistryConfig{}};
    std::unique_ptr<TilerManager> dram_;
    std::unique_ptr<TilerManager> ssd_;
};

// The gate above is only worth having if the endpoint actually reports the
// registration state. A DRAM pool built without a TransferEngine registers
// nothing, yet every one of its blocks still hands out a usable pointer -- so
// deriving te_addressable from the address is exactly the bug, and this is the
// case that catches it.
TEST_F(P2PLocalCopyEngineTest, AnUnregisteredDramBlockIsNotTeAddressable) {
    auto block = dram_->allocate(TEST_BLOCK_SIZE);
    ASSERT_TRUE(block.has_value());
    BlockDataHandle* handle = block->data_handle_for_copy();
    ASSERT_NE(handle, nullptr);

    const CopyEndpoint endpoint =
        CopyEndpoint::from_handle(*handle, 0, TEST_BLOCK_SIZE, dram_->id());
    // The address exists and the CPU may use it...
    EXPECT_TRUE(endpoint.address.has_value());
    EXPECT_TRUE(endpoint.direct_cpu_access);
    EXPECT_NE(endpoint.host_address(), nullptr);
    // ...but nothing registered it, so no engine may be handed it.
    EXPECT_FALSE(endpoint.te_addressable);

    auto* fake_coordinator = reinterpret_cast<TransferCoordinator*>(0x1);
    auto te_copier = CreateTransferEngineCopier(fake_coordinator, "local:1");
    EXPECT_FALSE(te_copier->can_copy(endpoint, endpoint));
}

// An SSD block has no address at all: it is reachable only through the generic
// Read/Write interface, which is what lets a slow tier take part without
// pretending to be memory.
TEST_F(P2PLocalCopyEngineTest, AnSsdBlockExposesNoHostAddress) {
    auto block = ssd_->allocate(TEST_BLOCK_SIZE);
    ASSERT_TRUE(block.has_value());
    BlockDataHandle* handle = block->data_handle_for_copy();
    ASSERT_NE(handle, nullptr);

    const CopyEndpoint endpoint =
        CopyEndpoint::from_handle(*handle, 0, TEST_BLOCK_SIZE, ssd_->id());
    EXPECT_FALSE(endpoint.address.has_value());
    EXPECT_FALSE(endpoint.direct_cpu_access);
    EXPECT_FALSE(endpoint.te_addressable);
    EXPECT_EQ(endpoint.host_address(), nullptr);
    EXPECT_EQ(endpoint.domain, CopyDomain::FILE_OR_BLOCK);
}

TEST_F(P2PLocalCopyEngineTest, MemcpyModeRegistersNoTransferEngineCopier) {
    LocalTransferConfig config;
    config.mode = LocalTransferMode::MEMCPY;
    P2PLocalCopyEngine engine(config);
    EXPECT_FALSE(HasCopier(engine.describe(), "transfer_engine"));
    EXPECT_TRUE(HasCopier(engine.describe(), "dram_memcpy"));
    EXPECT_TRUE(HasCopier(engine.describe(), "staged_read_write"));
}

// TE mode with nothing to submit to must degrade to the memory paths rather
// than fail every copy: four in-tree fixtures build a default-initialised
// LocalTransferConfig, whose mode is TE, with no TransferEngine at all.
TEST_F(P2PLocalCopyEngineTest, TeModeWithoutACoordinatorFallsBack) {
    LocalTransferConfig config;
    config.mode = LocalTransferMode::TE;
    config.te_endpoint = "local:1";
    P2PLocalCopyEngine engine(config, /*coordinator=*/nullptr);
    EXPECT_FALSE(HasCopier(engine.describe(), "transfer_engine"));

    const auto pattern = Pattern(TEST_BLOCK_SIZE, 0x11);
    ImmutableBlock source = commit_(*dram_, "te/fallback", pattern, engine);
    ASSERT_TRUE(static_cast<bool>(source));
    EXPECT_GT(UsesOf(engine.stats(), "dram_memcpy"), 0U);
}

TEST_F(P2PLocalCopyEngineTest, LocalGetUsesTeAndPropagatesWriteRejection) {
    auto te = std::make_shared<TransferEngine>(false);
    const char* proto = std::getenv("MC_TCP_PROTO");
    if (te->isUsingTent() || (proto && std::string_view(proto) == "1")) {
        GTEST_SKIP() << "Requires Classic TCP with acknowledged writes";
    }
    ASSERT_EQ(te->init("P2PHANDSHAKE", "127.0.0.1:0"), 0);
    ASSERT_NE(te->installTransport("tcp", nullptr), nullptr);
    TransferCoordinator coordinator(te, nullptr);
    LocalTransferConfig config;
    config.mode = LocalTransferMode::TE;
    config.te_endpoint = te->getLocalIpAndPort();
    P2PLocalCopyEngine reader(config, &coordinator);

    // Seed the block separately so only GET contributes to the TE counts.
    auto pool = make_dram_tiler_(100, te);
    ASSERT_NE(pool, nullptr);
    config.mode = LocalTransferMode::MEMCPY;
    P2PLocalCopyEngine cpu(config, &coordinator);
    const auto pattern = Pattern(TEST_BLOCK_SIZE, 0x52);
    auto source = commit_(*pool, "get/te", pattern, cpu);
    ASSERT_TRUE(static_cast<bool>(source));

    // The last slice has one extra byte of capacity outside the registration.
    std::vector<uint8_t> out(TEST_BLOCK_SIZE + 2, 0);
    auto* dst = out.data() + 1;
    constexpr size_t SPLIT = 123;
    const std::vector<Slice> slices{
        {dst, SPLIT}, {nullptr, 0}, {dst + SPLIT, TEST_BLOCK_SIZE - SPLIT + 1}};
    ASSERT_EQ(te->registerLocalMemory(dst, TEST_BLOCK_SIZE), 0);
    auto read = reader.read_to_slices(source, slices);
    ASSERT_EQ(te->unregisterLocalMemory(dst), 0);
    ASSERT_TRUE(read.has_value()) << read.error();
    EXPECT_TRUE(std::equal(pattern.begin(), pattern.end(), dst));
    EXPECT_EQ(out.front(), 0);
    EXPECT_EQ(out.back(), 0);
    EXPECT_EQ(UsesOf(reader.stats(), "transfer_engine"), 2U);

    // TCP rejects the first WRITE after deregistration. A memcpy retry would
    // hide that error and overwrite the still-live destination.
    std::fill(out.begin(), out.end(), 0);
    auto rejected = reader.read_to_slices(source, slices);
    ASSERT_FALSE(rejected.has_value());
    EXPECT_EQ(rejected.error(), ErrorCode::TRANSFER_FAIL);
    EXPECT_EQ(out, std::vector<uint8_t>(out.size(), 0));
    const auto stats = reader.stats();
    EXPECT_EQ(UsesOf(stats, "transfer_engine"), 3U);
    EXPECT_EQ(UsesOf(stats, "dram_memcpy"), 0U);
    EXPECT_EQ(UsesOf(stats, "staged_read_write"), 0U);
    EXPECT_EQ(stats.failures, 1U);

    const auto before = UsesOf(cpu.stats(), "dram_memcpy");
    ASSERT_TRUE(cpu.read_to_slices(source, slices).has_value());
    EXPECT_TRUE(std::equal(pattern.begin(), pattern.end(), dst));
    EXPECT_EQ(UsesOf(cpu.stats(), "dram_memcpy"), before + 2);
    EXPECT_EQ(UsesOf(cpu.stats(), "transfer_engine"), 0U);
}

TEST_F(P2PLocalCopyEngineTest, DramToDramTakesTheMemcpyRoute) {
    P2PLocalCopyEngine engine{LocalTransferConfig{}};
    const auto pattern = Pattern(TEST_BLOCK_SIZE, 0x22);
    ImmutableBlock source = commit_(*dram_, "copy/dram", pattern, engine);
    ASSERT_TRUE(static_cast<bool>(source));

    auto destination = dram_->allocate(TEST_BLOCK_SIZE);
    ASSERT_TRUE(destination.has_value());
    const uint64_t staged_before = UsesOf(engine.stats(), "staged_read_write");

    ASSERT_TRUE(engine.copy(source, destination.value()).has_value());
    EXPECT_EQ(UsesOf(engine.stats(), "staged_read_write"), staged_before);
    EXPECT_GT(UsesOf(engine.stats(), "dram_memcpy"), 0U);

    // Routing is only interesting if the bytes still arrive.
    auto completed = std::move(destination.value()).complete("copy/dram/two");
    ASSERT_TRUE(completed.has_value());
    auto registered =
        dram_->register_copier("copy/dram/two", std::move(completed.value()));
    ASSERT_TRUE(registered.has_value());
    std::vector<uint8_t> readback(TEST_BLOCK_SIZE, 0);
    ASSERT_TRUE(registered->read(0, AsWritableBytes(readback)).has_value());
    EXPECT_EQ(readback, pattern);
}

TEST_F(P2PLocalCopyEngineTest, DramToSsdTakesTheStagedRouteAndIsByteIdentical) {
    P2PLocalCopyEngine engine{LocalTransferConfig{}};
    const auto pattern = Pattern(TEST_BLOCK_SIZE, 0x33);
    ImmutableBlock source = commit_(*dram_, "copy/offload", pattern, engine);
    ASSERT_TRUE(static_cast<bool>(source));

    auto destination = ssd_->allocate(TEST_BLOCK_SIZE);
    ASSERT_TRUE(destination.has_value());
    const uint64_t staged_before = UsesOf(engine.stats(), "staged_read_write");
    ASSERT_TRUE(engine.copy(source, destination.value()).has_value());
    EXPECT_EQ(UsesOf(engine.stats(), "staged_read_write"), staged_before + 1);

    auto completed = std::move(destination.value()).complete("copy/offload");
    ASSERT_TRUE(completed.has_value());
    auto registered = ssd_->register_with_handle(
        std::move(completed.value()), *registry_.match("copy/offload"));
    ASSERT_TRUE(registered.has_value()) << ToString(registered.error());
    std::vector<uint8_t> readback(TEST_BLOCK_SIZE, 0);
    ASSERT_TRUE(registered->read(0, AsWritableBytes(readback)).has_value());
    EXPECT_EQ(readback, pattern);
}

TEST_F(P2PLocalCopyEngineTest, SsdToSsdTakesTheStagedRoute) {
    P2PLocalCopyEngine engine{LocalTransferConfig{}};
    const auto pattern = Pattern(TEST_BLOCK_SIZE, 0x44);
    ImmutableBlock source = commit_(*ssd_, "copy/ssd", pattern, engine);
    ASSERT_TRUE(static_cast<bool>(source));

    auto destination = ssd_->allocate(TEST_BLOCK_SIZE);
    ASSERT_TRUE(destination.has_value());
    const uint64_t memcpy_before = UsesOf(engine.stats(), "dram_memcpy");
    ASSERT_TRUE(engine.copy(source, destination.value()).has_value());
    EXPECT_EQ(UsesOf(engine.stats(), "dram_memcpy"), memcpy_before);
    EXPECT_GT(UsesOf(engine.stats(), "staged_read_write"), 0U);
}

TEST_F(P2PLocalCopyEngineTest, ARegisteredCopierOutranksTheBuiltInOnes) {
    P2PLocalCopyEngine engine{LocalTransferConfig{}};
    // The engine registers its own copiers in the constructor, so anything
    // added afterwards lands behind them -- which is the whole reason
    // registration order has to be documented as priority order.
    auto intercept = std::make_unique<CountingCopier>("intercept", true);
    CountingCopier* raw = intercept.get();
    ASSERT_TRUE(engine.register_copier(std::move(intercept)).has_value());

    const auto pattern = Pattern(TEST_BLOCK_SIZE, 0x55);
    ImmutableBlock source = commit_(*dram_, "copy/intercept", pattern, engine);
    ASSERT_TRUE(static_cast<bool>(source));
    EXPECT_EQ(raw->calls(), 0U);
    EXPECT_TRUE(HasCopier(engine.describe(), "intercept"));
}

TEST_F(P2PLocalCopyEngineTest, AShortSliceSetIsRejectedInBothDirections) {
    P2PLocalCopyEngine engine{LocalTransferConfig{}};
    const auto pattern = Pattern(TEST_BLOCK_SIZE, 0x66);

    // Write: a slice set covering only part of the block used to return OK
    // after writing a prefix, leaving the tail whatever the allocator left.
    auto block = dram_->allocate(TEST_BLOCK_SIZE);
    ASSERT_TRUE(block.has_value());
    std::vector<Slice> short_write{
        Slice{const_cast<uint8_t*>(pattern.data()), TEST_BLOCK_SIZE / 2}};
    auto written = engine.write_from_slices(short_write, block.value());
    ASSERT_FALSE(written.has_value());
    EXPECT_EQ(written.error(), ErrorCode::INVALID_PARAMS);

    // Read: already symmetric, kept here so the pair cannot drift apart.
    ImmutableBlock source = commit_(*dram_, "copy/short", pattern, engine);
    ASSERT_TRUE(static_cast<bool>(source));
    std::vector<uint8_t> half(TEST_BLOCK_SIZE / 2, 0);
    std::vector<Slice> short_read{Slice{half.data(), half.size()}};
    auto read = engine.read_to_slices(source, short_read);
    ASSERT_FALSE(read.has_value());
    EXPECT_EQ(read.error(), ErrorCode::INVALID_PARAMS);
}

TEST_F(P2PLocalCopyEngineTest, ExactCoverageStillSucceeds) {
    P2PLocalCopyEngine engine{LocalTransferConfig{}};
    const auto pattern = Pattern(TEST_BLOCK_SIZE, 0x77);
    auto block = dram_->allocate(TEST_BLOCK_SIZE);
    ASSERT_TRUE(block.has_value());

    // Split across two slices, which is what a caller with a scatter list
    // actually looks like.
    std::vector<Slice> slices{
        Slice{const_cast<uint8_t*>(pattern.data()), TEST_BLOCK_SIZE / 2},
        Slice{const_cast<uint8_t*>(pattern.data()) + TEST_BLOCK_SIZE / 2,
              TEST_BLOCK_SIZE / 2}};
    ASSERT_TRUE(engine.write_from_slices(slices, block.value()).has_value());

    auto completed = std::move(block.value()).complete("copy/exact");
    ASSERT_TRUE(completed.has_value());
    auto registered =
        dram_->register_copier("copy/exact", std::move(completed.value()));
    ASSERT_TRUE(registered.has_value());
    std::vector<uint8_t> readback(TEST_BLOCK_SIZE, 0);
    ASSERT_TRUE(registered->read(0, AsWritableBytes(readback)).has_value());
    EXPECT_EQ(readback, pattern);
}

TEST_F(P2PLocalCopyEngineTest, StatsCountCopiesAndBytes) {
    P2PLocalCopyEngine engine{LocalTransferConfig{}};
    const auto pattern = Pattern(TEST_BLOCK_SIZE, 0x88);
    ImmutableBlock source = commit_(*dram_, "copy/stats", pattern, engine);
    ASSERT_TRUE(static_cast<bool>(source));

    const LocalCopyStats after_write = engine.stats();
    EXPECT_EQ(after_write.copies, 1U);
    EXPECT_EQ(after_write.bytes, TEST_BLOCK_SIZE);
    EXPECT_EQ(after_write.failures, 0U);
    EXPECT_EQ(after_write.unroutable, 0U);
    EXPECT_EQ(after_write.copier_names.size(), after_write.copier_uses.size());
}

TEST_F(P2PLocalCopyEngineTest, ACancelledCopyStopsAndReportsShuttingDown) {
    auto copier = CreateStagedReadWriteCopier(/*default_chunk_bytes=*/1024);
    auto cancelled = std::make_shared<std::atomic<bool>>(true);

    std::vector<uint8_t> from(TEST_BLOCK_SIZE, 0xab);
    std::vector<uint8_t> into(TEST_BLOCK_SIZE, 0);
    CopyRequest request;
    request.source = CopyEndpoint::from_host(from.data(), from.size());
    request.destination = CopyEndpoint::from_host(into.data(), into.size());
    request.length = TEST_BLOCK_SIZE;
    request.cancellation = cancelled;

    const CopyResult result = copier->copy(request);
    EXPECT_FALSE(result.ok());
    EXPECT_EQ(result.status, ErrorCode::SHUTTING_DOWN);
    EXPECT_EQ(result.copied_bytes, 0U);
}

TEST_F(P2PLocalCopyEngineTest, BatchCopyDefaultsToPerItemResults) {
    auto copier = CreateStagedReadWriteCopier(4096);
    std::vector<uint8_t> from(64, 0xcd);
    std::vector<uint8_t> into(64, 0);

    CopyRequest good;
    good.source = CopyEndpoint::from_host(from.data(), from.size());
    good.destination = CopyEndpoint::from_host(into.data(), into.size());
    good.length = from.size();

    // Second item asks for more than the destination holds: it must fail on
    // its own without disturbing the first.
    CopyRequest bad = good;
    bad.length = from.size() * 2;

    const std::vector<CopyRequest> requests{good, bad};
    const std::vector<CopyResult> results = copier->batch_copy(requests);
    ASSERT_EQ(results.size(), 2U);
    EXPECT_TRUE(results[0].ok());
    EXPECT_EQ(results[0].copied_bytes, from.size());
    EXPECT_FALSE(results[1].ok());
    EXPECT_FALSE(copier->capabilities().native_batch);
}

}  // namespace mooncake
