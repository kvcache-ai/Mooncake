#include <glog/logging.h>
#include <gtest/gtest.h>
#include <json/json.h>
#include <array>
#include <fstream>
#include <filesystem>
#include <cstdlib>
#include <limits>
#include <memory>

#ifdef USE_ASCEND_DRAM_TIER
#include "acl/acl.h"
#endif

#include "client/p2p_client_metric.h"
#include "client/tiered_cache/tiered_backend.h"
#include "client/tiered_cache/tiers/cache_tier.h"

// Helper function to parse JSON string using thread-safe CharReaderBuilder
static bool parseJsonString(const std::string& json_str, Json::Value& value,
                            std::string* error_msg = nullptr) {
    Json::CharReaderBuilder builder;
    std::unique_ptr<Json::CharReader> reader(builder.newCharReader());
    std::string errs;

    bool success = reader->parse(
        json_str.data(), json_str.data() + json_str.size(), &value, &errs);
    if (!success && error_msg) {
        *error_msg = errs;
    }
    return success;
}

namespace mooncake {

// Test data size constants
static constexpr size_t SMALL_DATA_SIZE = 4 * 1024;          // 4KB
static constexpr size_t MEDIUM_DATA_SIZE = 256 * 1024;       // 256KB
static constexpr size_t LARGE_DATA_SIZE = 10 * 1024 * 1024;  // 10MB

// Test capacity constants
static constexpr size_t BASIC_CAPACITY = 1024 * 1024 * 1024;         // 1GB
static constexpr size_t HIGH_PRIORITY_CAPACITY = 512 * 1024 * 1024;  // 512MB
static constexpr size_t LOW_PRIORITY_CAPACITY = 1024 * 1024 * 1024;  // 1GB
static constexpr size_t SMALL_CAPACITY = 1 * 1024 * 1024;            // 1MB

// A CacheTier whose capacity/usage are fixed at construction. Lets tests drive
// otherwise-unreachable accounting states (e.g. a transient usage > capacity)
// into GetTierViews without depending on a real allocator.
class FixedStatsTier : public CacheTier {
   public:
    FixedStatsTier(UUID id, size_t capacity, size_t usage, MemoryType type)
        : id_(id), capacity_(capacity), usage_(usage), type_(type) {}

    tl::expected<void, ErrorCode> Init(TieredBackend*,
                                       TransferEngine*) override {
        return {};
    }
    tl::expected<void, ErrorCode> Allocate(size_t, DataSource&) override {
        return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
    }
    tl::expected<void, ErrorCode> Free(DataSource) override { return {}; }
    UUID GetTierId() const override { return id_; }
    size_t GetCapacity() const override { return capacity_; }
    size_t GetUsage() const override { return usage_; }
    MemoryType GetMemoryType() const override { return type_; }
    const std::vector<std::string>& GetTags() const override { return tags_; }

   private:
    UUID id_;
    size_t capacity_;
    size_t usage_;
    MemoryType type_;
    std::vector<std::string> tags_;
};

// A CacheTier whose Commit always fails; lets tests drive the failed-commit
// path of TieredBackend::Commit, which leaves a "zombie" entry (indexed,
// without replicas) behind.
class FailingCommitTier : public CacheTier {
   public:
    FailingCommitTier(UUID id, size_t capacity)
        : id_(id), capacity_(capacity) {}

    tl::expected<void, ErrorCode> Init(TieredBackend*,
                                       TransferEngine*) override {
        return {};
    }
    tl::expected<void, ErrorCode> Allocate(size_t size,
                                           DataSource& data_source) override {
        data_source.buffer = std::make_unique<TempDRAMBuffer>(
            std::make_unique<char[]>(size), size);
        data_source.type = MemoryType::DRAM;
        return {};
    }
    tl::expected<void, ErrorCode> Free(DataSource) override { return {}; }
    tl::expected<void, ErrorCode> Commit(std::string_view,
                                         const DataSource&) override {
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    UUID GetTierId() const override { return id_; }
    size_t GetCapacity() const override { return capacity_; }
    size_t GetUsage() const override { return 0; }
    MemoryType GetMemoryType() const override { return MemoryType::DRAM; }
    const std::vector<std::string>& GetTags() const override { return tags_; }

   private:
    UUID id_;
    size_t capacity_;
    std::vector<std::string> tags_;
};

class TieredBackendTest : public ::testing::Test {
   protected:
    void SetUp() override {
#ifdef USE_ASCEND_DRAM_TIER
        aclError ret = aclInit(nullptr);
        if (ret != ACL_SUCCESS && ret != ACL_ERROR_REPEAT_INITIALIZE) {
            GTEST_SKIP() << "ACL init failed (" << ret << "), skipping tests";
        }
        ret = aclrtSetDevice(0);
        if (ret != ACL_SUCCESS) {
            GTEST_SKIP() << "aclrtSetDevice(0) failed (" << ret
                         << "), no NPU device available";
        }
#endif
    }

    void TearDown() override {
#ifdef USE_ASCEND_DRAM_TIER
        aclrtResetDevice(0);
#endif
        std::filesystem::remove_all("/tmp/mooncake_test_storage");
        std::filesystem::remove_all("/tmp/mooncake_test_bucket");
        std::filesystem::remove_all("/tmp/mooncake_test_multitier");
        std::filesystem::remove_all("/tmp/mooncake_test_metric_eviction");
    }

    // Helper: Create test buffer with specified size
    std::unique_ptr<char[]> CreateTestBuffer(size_t size) {
        auto buffer = std::make_unique<char[]>(size);
        // Fill with test pattern
        for (size_t i = 0; i < size; ++i) {
            buffer[i] = static_cast<char>(i % 256);
        }
        return buffer;
    }

    // Helper: Get tier ID by priority from tier views
    std::optional<UUID> GetTierIdByPriority(const TieredBackend& backend,
                                            int priority) {
        auto tier_views = backend.GetTierViews();
        for (const auto& view : tier_views) {
            if (view.priority == priority) {
                return view.id;
            }
        }
        return std::nullopt;
    }

    // Helper: Verify tier usage
    void VerifyTierUsage(const TieredBackend& backend, UUID tier_id,
                         size_t expected_usage) {
        auto tier_views = backend.GetTierViews();
        for (const auto& view : tier_views) {
            if (view.id == tier_id) {
                EXPECT_EQ(view.usage, expected_usage);
                return;
            }
        }
        FAIL() << "Tier not found with id: " << tier_id.first << "-"
               << tier_id.second;
    }

    // Helper: Allocate and write (combined operation)
    tl::expected<AllocationHandle, ErrorCode> AllocateAndWrite(
        TieredBackend& backend, size_t size, const char* data,
        std::optional<UUID> preferred_tier = std::nullopt) {
        auto alloc_result = backend.Allocate(size, preferred_tier);
        if (!alloc_result.has_value()) {
            return alloc_result;
        }

        AllocationHandle handle = alloc_result.value();

        // Prepare DataSource for write
        DataSource source;
        auto buffer = std::make_unique<char[]>(size);
        std::memcpy(buffer.get(), data, size);
        source.buffer =
            std::make_unique<TempDRAMBuffer>(std::move(buffer), size);
        source.type = MemoryType::DRAM;

        auto write_result = backend.Write(source, handle);
        if (!write_result.has_value()) {
            return tl::make_unexpected(write_result.error());
        }

        return handle;
    }

    // Test seam: inject a synthetic tier directly into the backend's tier maps.
    // TieredBackendTest is a friend of TieredBackend, so this can reach the
    // private members (the TEST_F body, living in a derived class, cannot).
    static void InjectTier(TieredBackend& backend,
                           std::shared_ptr<CacheTier> tier, int priority) {
        const UUID id = tier->GetTierId();
        backend.tiers_[id] = std::move(tier);
        backend.tier_info_[id] = TieredBackend::TierInfo{priority, {}};
    }
};

// Usage above capacity must yield zero free space without unsigned underflow.
TEST_F(TieredBackendTest, GetTierViewsClampsFreeSpaceWhenUsageExceedsCapacity) {
    TieredBackend backend;
    InjectTier(
        backend,
        std::make_shared<FixedStatsTier>(UUID{7, 7}, /*capacity=*/1000,
                                         /*usage=*/1500, MemoryType::DRAM),
        /*priority=*/10);

    auto views = backend.GetTierViews();
    ASSERT_EQ(views.size(), 1u);
    EXPECT_EQ(views[0].capacity, 1000u);
    EXPECT_EQ(views[0].usage, 1500u);
    // Saturating free space to zero must reject the allocation.
    EXPECT_EQ(views[0].free_space, 0u);
    EXPECT_NE(views[0].free_space, std::numeric_limits<size_t>::max());
}

// Sanity: the normal usage < capacity path still reports the exact remainder.
TEST_F(TieredBackendTest, GetTierViewsReportsExactFreeSpaceBelowCapacity) {
    TieredBackend backend;
    InjectTier(
        backend,
        std::make_shared<FixedStatsTier>(UUID{8, 8}, /*capacity=*/1000,
                                         /*usage=*/400, MemoryType::DRAM),
        /*priority=*/10);

    auto views = backend.GetTierViews();
    ASSERT_EQ(views.size(), 1u);
    EXPECT_EQ(views[0].free_space, 600u);
}

// Select the highest-priority DRAM tier, ignoring other storage media.
TEST_F(TieredBackendTest, GetDramTierIdPicksHighestPriorityDram) {
    TieredBackend backend;
    InjectTier(
        backend,
        std::make_shared<FixedStatsTier>(UUID{1, 1}, 1000, 0, MemoryType::NVME),
        /*priority=*/100);  // highest priority but NOT DRAM
    InjectTier(
        backend,
        std::make_shared<FixedStatsTier>(UUID{2, 2}, 1000, 0, MemoryType::DRAM),
        /*priority=*/20);
    InjectTier(
        backend,
        std::make_shared<FixedStatsTier>(UUID{3, 3}, 1000, 0, MemoryType::DRAM),
        /*priority=*/50);  // highest-priority DRAM

    auto dram = backend.GetDramTierId();
    ASSERT_TRUE(dram.has_value());
    EXPECT_EQ(*dram, (UUID{3, 3}));  // DRAM@50, not NVME@100 nor DRAM@20
}

TEST_F(TieredBackendTest, GetDramTierIdNulloptWhenNoDram) {
    TieredBackend backend;
    InjectTier(
        backend,
        std::make_shared<FixedStatsTier>(UUID{1, 1}, 1000, 0, MemoryType::NVME),
        /*priority=*/100);
    EXPECT_FALSE(backend.GetDramTierId().has_value());
}

// Test basic DRAM tier initialization
TEST_F(TieredBackendTest, BasicDRAMTierInit) {
    std::string json_config_str = R"({
        "tiers": [
            {
                "type": "DRAM",
                "capacity": 1073741824,
                "priority": 10,
                "tags": ["fast", "local"],
                "allocator_type": "OFFSET"
            }
        ]
    })";
    Json::Value config;
    ASSERT_TRUE(parseJsonString(json_config_str, config));

    TieredBackend backend;
    auto result = backend.Init(config, nullptr, nullptr, nullptr, nullptr);

    EXPECT_TRUE(result.has_value());

    // Verify tier was created
    auto tier_views = backend.GetTierViews();
    EXPECT_EQ(tier_views.size(), 1);

    if (!tier_views.empty()) {
        EXPECT_EQ(tier_views[0].type, MemoryType::DRAM);
        EXPECT_EQ(tier_views[0].capacity, 1073741824);
        EXPECT_EQ(tier_views[0].priority, 10);
        EXPECT_EQ(tier_views[0].tags.size(), 2);
    }
}

// Test DRAM tier with NUMA node
TEST_F(TieredBackendTest, DRAMTierWithNUMA) {
    std::string json_config_str = R"({
        "tiers": [
            {
                "type": "DRAM",
                "capacity": 536870912,
                "priority": 20,
                "numa_node": 0,
                "allocator_type": "OFFSET"
            }
        ]
    })";
    Json::Value config;
    ASSERT_TRUE(parseJsonString(json_config_str, config));

    TieredBackend backend;
    auto result = backend.Init(config, nullptr, nullptr, nullptr, nullptr);

    EXPECT_TRUE(result.has_value());

    auto tier_views = backend.GetTierViews();
    EXPECT_EQ(tier_views.size(), 1);
}

// Test multiple DRAM tiers
TEST_F(TieredBackendTest, MultipleDRAMTiers) {
    std::string json_config_str = R"({
        "tiers": [
            {
                "type": "DRAM",
                "capacity": 536870912,
                "priority": 100,
                "allocator_type": "OFFSET"
            },
            {
                "type": "DRAM",
                "capacity": 1073741824,
                "priority": 50,
                "allocator_type": "OFFSET"
            }
        ]
    })";
    Json::Value config;
    ASSERT_TRUE(parseJsonString(json_config_str, config));

    TieredBackend backend;
    auto result = backend.Init(config, nullptr, nullptr, nullptr, nullptr);

    EXPECT_TRUE(result.has_value());

    auto tier_views = backend.GetTierViews();
    EXPECT_EQ(tier_views.size(), 2);
}

// Test missing required fields
TEST_F(TieredBackendTest, MissingTypeField) {
    std::string json_config_str = R"({
        "tiers": [
            {
                "capacity": 1073741824,
                "priority": 10
            }
        ]
    })";
    Json::Value config;
    ASSERT_TRUE(parseJsonString(json_config_str, config));

    TieredBackend backend;
    auto result = backend.Init(config, nullptr, nullptr, nullptr, nullptr);

    EXPECT_FALSE(result.has_value());
}

// Test missing capacity field
TEST_F(TieredBackendTest, MissingCapacityField) {
    std::string json_config_str = R"({
        "tiers": [
            {
                "type": "DRAM",
                "priority": 10
            }
        ]
    })";
    Json::Value config;
    ASSERT_TRUE(parseJsonString(json_config_str, config));

    TieredBackend backend;
    auto result = backend.Init(config, nullptr, nullptr, nullptr, nullptr);

    EXPECT_FALSE(result.has_value());
}

// Test invalid capacity (zero)
TEST_F(TieredBackendTest, InvalidCapacity) {
    std::string json_config_str = R"({
        "tiers": [
            {
                "type": "DRAM",
                "capacity": 0,
                "priority": 10
            }
        ]
    })";
    Json::Value config;
    ASSERT_TRUE(parseJsonString(json_config_str, config));

    TieredBackend backend;
    auto result = backend.Init(config, nullptr, nullptr, nullptr, nullptr);

    EXPECT_FALSE(result.has_value());
}

// Test unsupported tier type
TEST_F(TieredBackendTest, UnsupportedTierType) {
    std::string json_config_str = R"({
        "tiers": [
            {
                "type": "NVME",
                "capacity": 1073741824,
                "priority": 10
            }
        ]
    })";
    Json::Value config;
    ASSERT_TRUE(parseJsonString(json_config_str, config));

    TieredBackend backend;
    auto result = backend.Init(config, nullptr, nullptr, nullptr, nullptr);

    EXPECT_FALSE(result.has_value());
}

// Test default allocator type
TEST_F(TieredBackendTest, DefaultAllocatorType) {
    std::string json_config_str = R"({
        "tiers": [
            {
                "type": "DRAM",
                "capacity": 1073741824,
                "priority": 10
            }
        ]
    })";
    Json::Value config;
    ASSERT_TRUE(parseJsonString(json_config_str, config));

    TieredBackend backend;
    auto result = backend.Init(config, nullptr, nullptr, nullptr, nullptr);

    EXPECT_TRUE(result.has_value());

    auto tier_views = backend.GetTierViews();
    EXPECT_EQ(tier_views.size(), 1);
}

// Test unknown allocator type
TEST_F(TieredBackendTest, UnknownAllocatorType) {
    std::string json_config_str = R"({
        "tiers": [
            {
                "type": "DRAM",
                "capacity": 1073741824,
                "priority": 10,
                "allocator_type": "UNKNOWN_TYPE"
            }
        ]
    })";
    Json::Value config;
    ASSERT_TRUE(parseJsonString(json_config_str, config));

    TieredBackend backend;
    auto result = backend.Init(config, nullptr, nullptr, nullptr, nullptr);

    // Should succeed and use default OFFSET allocator
    EXPECT_TRUE(result.has_value());

    auto tier_views = backend.GetTierViews();
    EXPECT_EQ(tier_views.size(), 1);
}

// namespace mooncake

// ============================================================================
// Allocate API Tests
// ============================================================================

// Test basic allocation
TEST_F(TieredBackendTest, AllocateBasic) {
    std::string json_config_str = R"({
        "tiers": [
            {
                "type": "DRAM",
                "capacity": 1073741824,
                "priority": 10,
                "allocator_type": "OFFSET"
            }
        ]
    })";
    Json::Value config;
    ASSERT_TRUE(parseJsonString(json_config_str, config));

    TieredBackend backend;
    ASSERT_TRUE(
        backend.Init(config, nullptr, nullptr, nullptr, nullptr).has_value());

    // Allocate space
    auto result = backend.Allocate(SMALL_DATA_SIZE);
    ASSERT_TRUE(result.has_value()) << "Allocation should succeed";

    AllocationHandle handle = result.value();
    EXPECT_TRUE(handle) << "Handle should be valid";

    // Verify tier usage increased
    auto tier_views = backend.GetTierViews();
    ASSERT_EQ(tier_views.size(), 1);
    EXPECT_GT(tier_views[0].usage, 0)
        << "Tier usage should increase after allocation";
}

// Test allocation failure due to insufficient space
TEST_F(TieredBackendTest, AllocateInsufficientSpace) {
    std::string json_config_str = R"({
        "tiers": [
            {
                "type": "DRAM",
                "capacity": 1048576,
                "priority": 10,
                "allocator_type": "OFFSET"
            }
        ]
    })";
    Json::Value config;
    ASSERT_TRUE(parseJsonString(json_config_str, config));

    TieredBackend backend;
    ASSERT_TRUE(
        backend.Init(config, nullptr, nullptr, nullptr, nullptr).has_value());

    // Try to allocate more than capacity
    auto result = backend.Allocate(LARGE_DATA_SIZE);
    EXPECT_FALSE(result.has_value())
        << "Allocation should fail when space insufficient";
    EXPECT_EQ(result.error(), ErrorCode::NO_AVAILABLE_HANDLE);
}

// Test allocation on specified tier
TEST_F(TieredBackendTest, AllocateOnSpecifiedTier) {
    std::string json_config_str = R"({
        "tiers": [
            {
                "type": "DRAM",
                "capacity": 536870912,
                "priority": 100,
                "allocator_type": "OFFSET"
            },
            {
                "type": "DRAM",
                "capacity": 1073741824,
                "priority": 50,
                "allocator_type": "OFFSET"
            }
        ]
    })";
    Json::Value config;
    ASSERT_TRUE(parseJsonString(json_config_str, config));

    TieredBackend backend;
    ASSERT_TRUE(
        backend.Init(config, nullptr, nullptr, nullptr, nullptr).has_value());

    // Get low priority tier ID
    auto low_priority_tier_id = GetTierIdByPriority(backend, 50);
    ASSERT_TRUE(low_priority_tier_id.has_value());

    // Allocate on low priority tier
    auto result =
        backend.Allocate(SMALL_DATA_SIZE, low_priority_tier_id.value());
    ASSERT_TRUE(result.has_value());

    AllocationHandle handle = result.value();
    EXPECT_EQ(handle->loc.tier->GetTierId(), low_priority_tier_id.value());
}

// Test automatic resource release when handle goes out of scope
TEST_F(TieredBackendTest, AllocateAutoRelease) {
    std::string json_config_str = R"({
        "tiers": [
            {
                "type": "DRAM",
                "capacity": 1073741824,
                "priority": 10,
                "allocator_type": "OFFSET"
            }
        ]
    })";
    Json::Value config;
    ASSERT_TRUE(parseJsonString(json_config_str, config));

    TieredBackend backend;
    ASSERT_TRUE(
        backend.Init(config, nullptr, nullptr, nullptr, nullptr).has_value());

    auto tier_views = backend.GetTierViews();
    ASSERT_EQ(tier_views.size(), 1);
    size_t initial_usage = tier_views[0].usage;

    // Allocate in inner scope
    {
        auto result = backend.Allocate(MEDIUM_DATA_SIZE);
        ASSERT_TRUE(result.has_value());

        // Verify usage increased
        tier_views = backend.GetTierViews();
        size_t usage_after_alloc = tier_views[0].usage;
        EXPECT_GT(usage_after_alloc, initial_usage);
    }
    // Handle goes out of scope, should auto-release

    // Verify usage returned to initial value
    tier_views = backend.GetTierViews();
    EXPECT_EQ(tier_views[0].usage, initial_usage)
        << "Usage should return to initial value after auto-release";
}

// ============================================================================
// Write API Tests
// ============================================================================

// Test basic write operation
TEST_F(TieredBackendTest, WriteBasic) {
    std::string json_config_str = R"({
        "tiers": [
            {
                "type": "DRAM",
                "capacity": 1073741824,
                "priority": 10,
                "allocator_type": "OFFSET"
            }
        ]
    })";
    Json::Value config;
    ASSERT_TRUE(parseJsonString(json_config_str, config));

    TieredBackend backend;
    ASSERT_TRUE(
        backend.Init(config, nullptr, nullptr, nullptr, nullptr).has_value());

    // Allocate space
    auto alloc_result = backend.Allocate(SMALL_DATA_SIZE);
    ASSERT_TRUE(alloc_result.has_value());
    AllocationHandle handle = alloc_result.value();

    // Prepare test data
    auto test_buffer = CreateTestBuffer(SMALL_DATA_SIZE);
    DataSource source;
    source.buffer = std::make_unique<TempDRAMBuffer>(std::move(test_buffer),
                                                     SMALL_DATA_SIZE);
    source.type = MemoryType::DRAM;

    // Write data
    auto write_result = backend.Write(source, handle);
    EXPECT_TRUE(write_result.has_value()) << "Write should succeed";
}

// Test write with invalid handle
TEST_F(TieredBackendTest, WriteInvalidHandle) {
    std::string json_config_str = R"({
        "tiers": [
            {
                "type": "DRAM",
                "capacity": 1073741824,
                "priority": 10,
                "allocator_type": "OFFSET"
            }
        ]
    })";
    Json::Value config;
    ASSERT_TRUE(parseJsonString(json_config_str, config));

    TieredBackend backend;
    ASSERT_TRUE(
        backend.Init(config, nullptr, nullptr, nullptr, nullptr).has_value());

    // Create invalid (null) handle
    AllocationHandle invalid_handle;

    // Prepare test data
    auto test_buffer = CreateTestBuffer(SMALL_DATA_SIZE);
    DataSource source;
    source.buffer = std::make_unique<TempDRAMBuffer>(std::move(test_buffer),
                                                     SMALL_DATA_SIZE);
    source.type = MemoryType::DRAM;

    // Try to write with invalid handle
    auto write_result = backend.Write(source, invalid_handle);
    EXPECT_FALSE(write_result.has_value())
        << "Write with invalid handle should fail";
    EXPECT_EQ(write_result.error(), ErrorCode::INVALID_PARAMS);
}

// ============================================================================
// Commit API Tests
// ============================================================================

// Test basic commit operation
TEST_F(TieredBackendTest, CommitBasic) {
    std::string json_config_str = R"({
        "tiers": [
            {
                "type": "DRAM",
                "capacity": 1073741824,
                "priority": 10,
                "allocator_type": "OFFSET"
            }
        ]
    })";
    Json::Value config;
    ASSERT_TRUE(parseJsonString(json_config_str, config));

    TieredBackend backend;
    ASSERT_TRUE(
        backend.Init(config, nullptr, nullptr, nullptr, nullptr).has_value());

    // Allocate and write
    auto test_buffer = CreateTestBuffer(SMALL_DATA_SIZE);
    auto handle_result =
        AllocateAndWrite(backend, SMALL_DATA_SIZE, test_buffer.get());
    ASSERT_TRUE(handle_result.has_value());
    AllocationHandle handle = handle_result.value();

    // Commit
    auto commit_result = backend.Commit("test_key", handle);
    EXPECT_TRUE(commit_result.has_value()) << "Commit should succeed";

    // Verify we can get it back
    auto get_result = backend.Get("test_key");
    EXPECT_TRUE(get_result.has_value())
        << "Should be able to get committed data";
}

// Test commit replaces old data on same tier
TEST_F(TieredBackendTest, CommitReplace) {
    std::string json_config_str = R"({
        "tiers": [
            {
                "type": "DRAM",
                "capacity": 1073741824,
                "priority": 10,
                "allocator_type": "OFFSET"
            }
        ]
    })";
    Json::Value config;
    ASSERT_TRUE(parseJsonString(json_config_str, config));

    TieredBackend backend;
    ASSERT_TRUE(
        backend.Init(config, nullptr, nullptr, nullptr, nullptr).has_value());

    // First commit
    auto test_buffer1 = CreateTestBuffer(SMALL_DATA_SIZE);
    auto handle1_result =
        AllocateAndWrite(backend, SMALL_DATA_SIZE, test_buffer1.get());
    ASSERT_TRUE(handle1_result.has_value());
    auto commit1_result = backend.Commit("key1", handle1_result.value());
    ASSERT_TRUE(commit1_result.has_value());

    UUID first_tier_id = handle1_result.value()->loc.tier->GetTierId();

    // Second commit with same key
    auto test_buffer2 = CreateTestBuffer(MEDIUM_DATA_SIZE);
    auto handle2_result =
        AllocateAndWrite(backend, MEDIUM_DATA_SIZE, test_buffer2.get());
    ASSERT_TRUE(handle2_result.has_value());
    auto commit2_result = backend.Commit("key1", handle2_result.value());
    ASSERT_TRUE(commit2_result.has_value());

    // Get should return the new handle
    auto get_result = backend.Get("key1");
    ASSERT_TRUE(get_result.has_value());
    EXPECT_EQ(get_result.value()->loc.tier->GetTierId(), first_tier_id);
}

// Test commit with invalid handle
TEST_F(TieredBackendTest, CommitInvalidHandle) {
    std::string json_config_str = R"({
        "tiers": [
            {
                "type": "DRAM",
                "capacity": 1073741824,
                "priority": 10,
                "allocator_type": "OFFSET"
            }
        ]
    })";
    Json::Value config;
    ASSERT_TRUE(parseJsonString(json_config_str, config));

    TieredBackend backend;
    ASSERT_TRUE(
        backend.Init(config, nullptr, nullptr, nullptr, nullptr).has_value());

    // Create invalid handle
    AllocationHandle invalid_handle;

    // Try to commit with invalid handle
    auto commit_result = backend.Commit("test_key", invalid_handle);
    EXPECT_FALSE(commit_result.has_value())
        << "Commit with invalid handle should fail";
    EXPECT_EQ(commit_result.error(), ErrorCode::INVALID_PARAMS);
}

// ============================================================================
// Get API Tests
// ============================================================================

// Test basic get operation
TEST_F(TieredBackendTest, GetBasic) {
    std::string json_config_str = R"({
        "tiers": [
            {
                "type": "DRAM",
                "capacity": 1073741824,
                "priority": 10,
                "allocator_type": "OFFSET"
            }
        ]
    })";
    Json::Value config;
    ASSERT_TRUE(parseJsonString(json_config_str, config));

    TieredBackend backend;
    ASSERT_TRUE(
        backend.Init(config, nullptr, nullptr, nullptr, nullptr).has_value());

    // Allocate, write and commit
    auto test_buffer = CreateTestBuffer(SMALL_DATA_SIZE);
    auto handle_result =
        AllocateAndWrite(backend, SMALL_DATA_SIZE, test_buffer.get());
    ASSERT_TRUE(handle_result.has_value());
    auto commit_result = backend.Commit("test_key", handle_result.value());
    ASSERT_TRUE(commit_result.has_value());

    UUID tier_id = handle_result.value()->loc.tier->GetTierId();

    // Get the data
    auto get_result = backend.Get("test_key");
    ASSERT_TRUE(get_result.has_value()) << "Get should succeed";
    EXPECT_EQ(get_result.value()->loc.tier->GetTierId(), tier_id);
}

// Test get with non-existent key
TEST_F(TieredBackendTest, GetNonExistentKey) {
    std::string json_config_str = R"({
        "tiers": [
            {
                "type": "DRAM",
                "capacity": 1073741824,
                "priority": 10,
                "allocator_type": "OFFSET"
            }
        ]
    })";
    Json::Value config;
    ASSERT_TRUE(parseJsonString(json_config_str, config));

    TieredBackend backend;
    ASSERT_TRUE(
        backend.Init(config, nullptr, nullptr, nullptr, nullptr).has_value());

    // Try to get non-existent key
    auto get_result = backend.Get("non_existent_key");
    EXPECT_FALSE(get_result.has_value())
        << "Get should fail for non-existent key";
    EXPECT_EQ(get_result.error(), ErrorCode::OBJECT_NOT_FOUND);
}

// Test get from specified tier
TEST_F(TieredBackendTest, GetFromSpecifiedTier) {
    std::string json_config_str = R"({
        "tiers": [
            {
                "type": "DRAM",
                "capacity": 536870912,
                "priority": 100,
                "allocator_type": "OFFSET"
            },
            {
                "type": "DRAM",
                "capacity": 1073741824,
                "priority": 50,
                "allocator_type": "OFFSET"
            }
        ]
    })";
    Json::Value config;
    ASSERT_TRUE(parseJsonString(json_config_str, config));

    TieredBackend backend;
    ASSERT_TRUE(
        backend.Init(config, nullptr, nullptr, nullptr, nullptr).has_value());

    auto high_tier_id = GetTierIdByPriority(backend, 100);
    auto low_tier_id = GetTierIdByPriority(backend, 50);
    ASSERT_TRUE(high_tier_id.has_value());
    ASSERT_TRUE(low_tier_id.has_value());

    // Commit to high priority tier
    auto test_buffer1 = CreateTestBuffer(SMALL_DATA_SIZE);
    auto handle1 = AllocateAndWrite(backend, SMALL_DATA_SIZE,
                                    test_buffer1.get(), high_tier_id.value());
    ASSERT_TRUE(handle1.has_value());
    backend.Commit("multi_tier_key", handle1.value());

    // Commit to low priority tier with same key
    auto test_buffer2 = CreateTestBuffer(SMALL_DATA_SIZE);
    auto handle2 = AllocateAndWrite(backend, SMALL_DATA_SIZE,
                                    test_buffer2.get(), low_tier_id.value());
    ASSERT_TRUE(handle2.has_value());
    backend.Commit("multi_tier_key", handle2.value());

    // Get from specific tier
    auto get_result = backend.Get("multi_tier_key", low_tier_id.value());
    ASSERT_TRUE(get_result.has_value());
    EXPECT_EQ(get_result.value()->loc.tier->GetTierId(), low_tier_id.value());
}

// Test get returns highest priority tier when tier not specified
TEST_F(TieredBackendTest, GetHighestPriority) {
    std::string json_config_str = R"({
        "tiers": [
            {
                "type": "DRAM",
                "capacity": 536870912,
                "priority": 100,
                "allocator_type": "OFFSET"
            },
            {
                "type": "DRAM",
                "capacity": 1073741824,
                "priority": 50,
                "allocator_type": "OFFSET"
            }
        ]
    })";
    Json::Value config;
    ASSERT_TRUE(parseJsonString(json_config_str, config));

    TieredBackend backend;
    ASSERT_TRUE(
        backend.Init(config, nullptr, nullptr, nullptr, nullptr).has_value());

    auto high_tier_id = GetTierIdByPriority(backend, 100);
    auto low_tier_id = GetTierIdByPriority(backend, 50);
    ASSERT_TRUE(high_tier_id.has_value());
    ASSERT_TRUE(low_tier_id.has_value());

    // Commit to both tiers
    auto test_buffer1 = CreateTestBuffer(SMALL_DATA_SIZE);
    auto handle1 = AllocateAndWrite(backend, SMALL_DATA_SIZE,
                                    test_buffer1.get(), high_tier_id.value());
    ASSERT_TRUE(handle1.has_value());
    backend.Commit("priority_key", handle1.value());

    auto test_buffer2 = CreateTestBuffer(SMALL_DATA_SIZE);
    auto handle2 = AllocateAndWrite(backend, SMALL_DATA_SIZE,
                                    test_buffer2.get(), low_tier_id.value());
    ASSERT_TRUE(handle2.has_value());
    backend.Commit("priority_key", handle2.value());

    // Get without specifying tier should return highest priority
    auto get_result = backend.Get("priority_key");
    ASSERT_TRUE(get_result.has_value());
    EXPECT_EQ(get_result.value()->loc.tier->GetTierId(), high_tier_id.value())
        << "Should return highest priority tier";
}

// Test get from tier that doesn't have the key
TEST_F(TieredBackendTest, GetTierNotFound) {
    std::string json_config_str = R"({
        "tiers": [
            {
                "type": "DRAM",
                "capacity": 536870912,
                "priority": 100,
                "allocator_type": "OFFSET"
            },
            {
                "type": "DRAM",
                "capacity": 1073741824,
                "priority": 50,
                "allocator_type": "OFFSET"
            }
        ]
    })";
    Json::Value config;
    ASSERT_TRUE(parseJsonString(json_config_str, config));

    TieredBackend backend;
    ASSERT_TRUE(
        backend.Init(config, nullptr, nullptr, nullptr, nullptr).has_value());

    auto high_tier_id = GetTierIdByPriority(backend, 100);
    auto low_tier_id = GetTierIdByPriority(backend, 50);
    ASSERT_TRUE(high_tier_id.has_value());
    ASSERT_TRUE(low_tier_id.has_value());

    // Commit only to high priority tier
    auto test_buffer = CreateTestBuffer(SMALL_DATA_SIZE);
    auto handle = AllocateAndWrite(backend, SMALL_DATA_SIZE, test_buffer.get(),
                                   high_tier_id.value());
    ASSERT_TRUE(handle.has_value());
    backend.Commit("tier_specific_key", handle.value());

    // Try to get from low priority tier where it doesn't exist
    auto get_result = backend.Get("tier_specific_key", low_tier_id.value());
    EXPECT_FALSE(get_result.has_value());
    EXPECT_EQ(get_result.error(), ErrorCode::TIER_NOT_FOUND);
}

// ============================================================================
// Delete API Tests
// ============================================================================

// Test delete single replica
TEST_F(TieredBackendTest, DeleteSingleReplica) {
    std::string json_config_str = R"({
        "tiers": [
            {
                "type": "DRAM",
                "capacity": 536870912,
                "priority": 100,
                "allocator_type": "OFFSET"
            },
            {
                "type": "DRAM",
                "capacity": 1073741824,
                "priority": 50,
                "allocator_type": "OFFSET"
            }
        ]
    })";
    Json::Value config;
    ASSERT_TRUE(parseJsonString(json_config_str, config));

    TieredBackend backend;
    ASSERT_TRUE(
        backend.Init(config, nullptr, nullptr, nullptr, nullptr).has_value());

    auto high_tier_id = GetTierIdByPriority(backend, 100);
    auto low_tier_id = GetTierIdByPriority(backend, 50);
    ASSERT_TRUE(high_tier_id.has_value());
    ASSERT_TRUE(low_tier_id.has_value());

    // Commit to both tiers
    auto test_buffer1 = CreateTestBuffer(SMALL_DATA_SIZE);
    auto handle1 = AllocateAndWrite(backend, SMALL_DATA_SIZE,
                                    test_buffer1.get(), high_tier_id.value());
    ASSERT_TRUE(handle1.has_value());
    backend.Commit("delete_test_key", handle1.value());

    auto test_buffer2 = CreateTestBuffer(SMALL_DATA_SIZE);
    auto handle2 = AllocateAndWrite(backend, SMALL_DATA_SIZE,
                                    test_buffer2.get(), low_tier_id.value());
    ASSERT_TRUE(handle2.has_value());
    backend.Commit("delete_test_key", handle2.value());

    // Delete from high priority tier only
    auto delete_result =
        backend.Delete("delete_test_key", high_tier_id.value());
    EXPECT_TRUE(delete_result.has_value()) << "Delete should succeed";

    // Should not be able to get from high tier
    auto get_high = backend.Get("delete_test_key", high_tier_id.value());
    EXPECT_FALSE(get_high.has_value());

    // Should still be able to get from low tier
    auto get_low = backend.Get("delete_test_key", low_tier_id.value());
    EXPECT_TRUE(get_low.has_value());
}

// Test delete all replicas
TEST_F(TieredBackendTest, DeleteAllReplicas) {
    std::string json_config_str = R"({
        "tiers": [
            {
                "type": "DRAM",
                "capacity": 536870912,
                "priority": 100,
                "allocator_type": "OFFSET"
            },
            {
                "type": "DRAM",
                "capacity": 1073741824,
                "priority": 50,
                "allocator_type": "OFFSET"
            }
        ]
    })";
    Json::Value config;
    ASSERT_TRUE(parseJsonString(json_config_str, config));

    TieredBackend backend;
    ASSERT_TRUE(
        backend.Init(config, nullptr, nullptr, nullptr, nullptr).has_value());

    auto high_tier_id = GetTierIdByPriority(backend, 100);
    auto low_tier_id = GetTierIdByPriority(backend, 50);
    ASSERT_TRUE(high_tier_id.has_value());
    ASSERT_TRUE(low_tier_id.has_value());

    // Commit to both tiers
    auto test_buffer1 = CreateTestBuffer(SMALL_DATA_SIZE);
    auto handle1 = AllocateAndWrite(backend, SMALL_DATA_SIZE,
                                    test_buffer1.get(), high_tier_id.value());
    ASSERT_TRUE(handle1.has_value());
    backend.Commit("delete_all_key", handle1.value());

    auto test_buffer2 = CreateTestBuffer(SMALL_DATA_SIZE);
    auto handle2 = AllocateAndWrite(backend, SMALL_DATA_SIZE,
                                    test_buffer2.get(), low_tier_id.value());
    ASSERT_TRUE(handle2.has_value());
    backend.Commit("delete_all_key", handle2.value());

    // Delete all replicas (no tier_id specified)
    auto delete_result = backend.Delete("delete_all_key");
    EXPECT_TRUE(delete_result.has_value()) << "Delete all should succeed";

    // Should not be able to get from any tier
    auto get_result = backend.Get("delete_all_key");
    EXPECT_FALSE(get_result.has_value());
    EXPECT_EQ(get_result.error(), ErrorCode::OBJECT_NOT_FOUND);
}

// Test delete non-existent key
TEST_F(TieredBackendTest, DeleteNonExistentKey) {
    std::string json_config_str = R"({
        "tiers": [
            {
                "type": "DRAM",
                "capacity": 1073741824,
                "priority": 10,
                "allocator_type": "OFFSET"
            }
        ]
    })";
    Json::Value config;
    ASSERT_TRUE(parseJsonString(json_config_str, config));

    TieredBackend backend;
    ASSERT_TRUE(
        backend.Init(config, nullptr, nullptr, nullptr, nullptr).has_value());

    // Try to delete non-existent key
    auto delete_result = backend.Delete("non_existent_key");
    EXPECT_FALSE(delete_result.has_value())
        << "Delete should fail for non-existent key";
    EXPECT_EQ(delete_result.error(), ErrorCode::OBJECT_NOT_FOUND);
}

// ============================================================================
// Integration Tests
// ============================================================================

// Test complete data lifecycle
TEST_F(TieredBackendTest, CompleteDataLifecycle) {
    std::string json_config_str = R"({
        "tiers": [
            {
                "type": "DRAM",
                "capacity": 1073741824,
                "priority": 10,
                "allocator_type": "OFFSET"
            }
        ]
    })";
    Json::Value config;
    ASSERT_TRUE(parseJsonString(json_config_str, config));

    TieredBackend backend;
    ASSERT_TRUE(
        backend.Init(config, nullptr, nullptr, nullptr, nullptr).has_value());

    const std::string key = "lifecycle_key";

    // 1. Allocate
    auto alloc_result = backend.Allocate(SMALL_DATA_SIZE);
    ASSERT_TRUE(alloc_result.has_value());
    AllocationHandle handle = alloc_result.value();

    // 2. Write
    auto test_buffer = CreateTestBuffer(SMALL_DATA_SIZE);
    DataSource source;
    source.buffer = std::make_unique<TempDRAMBuffer>(std::move(test_buffer),
                                                     SMALL_DATA_SIZE);
    source.type = MemoryType::DRAM;
    auto write_result = backend.Write(source, handle);
    ASSERT_TRUE(write_result.has_value());

    // 3. Commit
    auto commit_result = backend.Commit(key, handle);
    ASSERT_TRUE(commit_result.has_value());

    // 4. Get and verify
    auto get_result = backend.Get(key);
    ASSERT_TRUE(get_result.has_value());
    EXPECT_EQ(get_result.value()->loc.tier->GetTierId(),
              handle->loc.tier->GetTierId());

    // 5. Delete
    auto delete_result = backend.Delete(key);
    ASSERT_TRUE(delete_result.has_value());

    // 6. Verify deleted
    auto get_after_delete = backend.Get(key);
    EXPECT_FALSE(get_after_delete.has_value());
    EXPECT_EQ(get_after_delete.error(), ErrorCode::OBJECT_NOT_FOUND);
}

// Test multi-tier data management
TEST_F(TieredBackendTest, MultiTierDataManagement) {
    std::string json_config_str = R"({
        "tiers": [
            {
                "type": "DRAM",
                "capacity": 536870912,
                "priority": 100,
                "allocator_type": "OFFSET"
            },
            {
                "type": "DRAM",
                "capacity": 1073741824,
                "priority": 50,
                "allocator_type": "OFFSET"
            }
        ]
    })";
    Json::Value config;
    ASSERT_TRUE(parseJsonString(json_config_str, config));

    TieredBackend backend;
    ASSERT_TRUE(
        backend.Init(config, nullptr, nullptr, nullptr, nullptr).has_value());

    auto high_tier_id = GetTierIdByPriority(backend, 100);
    auto low_tier_id = GetTierIdByPriority(backend, 50);
    ASSERT_TRUE(high_tier_id.has_value());
    ASSERT_TRUE(low_tier_id.has_value());

    const std::string key = "multi_tier_key";

    // 1. Commit to high priority tier
    auto test_buffer1 = CreateTestBuffer(SMALL_DATA_SIZE);
    auto handle1 = AllocateAndWrite(backend, SMALL_DATA_SIZE,
                                    test_buffer1.get(), high_tier_id.value());
    ASSERT_TRUE(handle1.has_value());
    backend.Commit(key, handle1.value());

    // 2. Commit to low priority tier
    auto test_buffer2 = CreateTestBuffer(SMALL_DATA_SIZE);
    auto handle2 = AllocateAndWrite(backend, SMALL_DATA_SIZE,
                                    test_buffer2.get(), low_tier_id.value());
    ASSERT_TRUE(handle2.has_value());
    backend.Commit(key, handle2.value());

    // 3. Get without specifying tier should return high priority
    auto get_high = backend.Get(key);
    ASSERT_TRUE(get_high.has_value());
    EXPECT_EQ(get_high.value()->loc.tier->GetTierId(), high_tier_id.value());

    // 4. Get from low tier explicitly
    auto get_low = backend.Get(key, low_tier_id.value());
    ASSERT_TRUE(get_low.has_value());
    EXPECT_EQ(get_low.value()->loc.tier->GetTierId(), low_tier_id.value());

    // 5. Delete high priority replica
    auto delete_high = backend.Delete(key, high_tier_id.value());
    ASSERT_TRUE(delete_high.has_value());

    // 6. Get without tier should now return low priority
    auto get_after_delete = backend.Get(key);
    ASSERT_TRUE(get_after_delete.has_value());
    EXPECT_EQ(get_after_delete.value()->loc.tier->GetTierId(),
              low_tier_id.value());
}

// Test concurrent allocations
TEST_F(TieredBackendTest, ConcurrentAllocations) {
    std::string json_config_str = R"({
        "tiers": [
            {
                "type": "DRAM",
                "capacity": 1073741824,
                "priority": 10,
                "allocator_type": "OFFSET"
            }
        ]
    })";
    Json::Value config;
    ASSERT_TRUE(parseJsonString(json_config_str, config));

    TieredBackend backend;
    ASSERT_TRUE(
        backend.Init(config, nullptr, nullptr, nullptr, nullptr).has_value());

    const int num_allocations = 10;
    std::vector<AllocationHandle> handles;

    // Perform multiple allocations
    for (int i = 0; i < num_allocations; ++i) {
        auto result = backend.Allocate(SMALL_DATA_SIZE);
        ASSERT_TRUE(result.has_value()) << "Allocation " << i << " failed";
        handles.push_back(result.value());
    }

    // Verify all handles are valid
    EXPECT_EQ(handles.size(), num_allocations);
    for (const auto& handle : handles) {
        EXPECT_TRUE(handle);
    }

    // Verify total usage
    auto tier_views = backend.GetTierViews();
    ASSERT_EQ(tier_views.size(), 1);
    EXPECT_GT(tier_views[0].usage, 0);
}
// ============================================================================
// Multi-Tier Interaction Tests
// ============================================================================

// Test Interaction between DRAM and Storage Tier
TEST_F(TieredBackendTest, MultiTierInteraction) {
    setenv("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR",
           "bucket_storage_backend", 1);
    setenv("MOONCAKE_OFFLOAD_FILE_STORAGE_PATH", "/tmp/mooncake_test_multitier",
           1);
    std::filesystem::remove_all("/tmp/mooncake_test_multitier");
    std::filesystem::create_directories("/tmp/mooncake_test_multitier");

    std::string json_config_str = R"({
        "tiers": [
            {
                "type": "DRAM",
                "capacity": 104857600,
                "priority": 100,
                "tags": ["dram"]
            },
            {
                "type": "STORAGE",
                "capacity": 1073741824,
                "priority": 10,
                "tags": ["ssd"]
            }
        ]
    })";
    Json::Value config;
    ASSERT_TRUE(parseJsonString(json_config_str, config));

    TieredBackend backend;
    ASSERT_TRUE(
        backend.Init(config, nullptr, nullptr, nullptr, nullptr).has_value());

    auto tier_views = backend.GetTierViews();
    ASSERT_EQ(tier_views.size(), 2);

    UUID dram_id, storage_id;
    for (const auto& t : tier_views) {
        if (t.type == MemoryType::DRAM)
            dram_id = t.id;
        else if (t.type == MemoryType::NVME)
            storage_id = t.id;
    }

    // 1. Write to DRAM (hot data)
    size_t data_size = 1024;
    auto buf1 = CreateTestBuffer(data_size);
    auto h1 = AllocateAndWrite(backend, data_size, buf1.get(), dram_id);
    ASSERT_TRUE(h1.has_value());
    ASSERT_TRUE(backend.Commit("hot_key", h1.value()).has_value());

    // 2. Write to Storage (cold data)
    auto buf2 = CreateTestBuffer(data_size);
    auto h2 = AllocateAndWrite(backend, data_size, buf2.get(), storage_id);
    ASSERT_TRUE(h2.has_value());
    ASSERT_TRUE(backend.Commit("cold_key", h2.value()).has_value());

    // 3. Verify locations
    auto get_hot = backend.Get("hot_key");
    ASSERT_TRUE(get_hot.has_value());
    EXPECT_EQ(get_hot.value()->loc.tier->GetTierId(), dram_id);

    auto get_cold = backend.Get("cold_key");
    ASSERT_TRUE(get_cold.has_value());
    EXPECT_EQ(get_cold.value()->loc.tier->GetTierId(), storage_id);

    // Create a storage replica of hot_key.
    DataSource demote_source;
    demote_source.buffer =
        std::make_unique<TempDRAMBuffer>(std::move(buf1), data_size);
    // Create new buffer
    auto buf_copy = CreateTestBuffer(data_size);
    demote_source.buffer =
        std::make_unique<TempDRAMBuffer>(std::move(buf_copy), data_size);
    demote_source.type = MemoryType::DRAM;

    auto copy_res = backend.CopyData("hot_key", demote_source, storage_id);
    ASSERT_TRUE(copy_res.has_value())
        << "CopyData to Storage failed: " << copy_res.error();

    // Now "hot_key" should have replicas on mismatching tiers.
    // Get() without ID should return highest priority (DRAM).
    auto get_hot_prio = backend.Get("hot_key");
    EXPECT_EQ(get_hot_prio.value()->loc.tier->GetTierId(), dram_id);

    // Get() with Storage ID should return Storage tier.
    auto get_hot_storage = backend.Get("hot_key", storage_id);
    ASSERT_TRUE(get_hot_storage.has_value());
    EXPECT_EQ(get_hot_storage.value()->loc.tier->GetTierId(), storage_id);

    // Flush Storage to verify persistence
    const_cast<CacheTier*>(backend.GetTier(storage_id))->Flush();
    // BucketStorageBackend writes data into bucket files named by bucket ID
    // (e.g. "7281256148992.bucket"), not per-key files.
    // Verify that at least one .bucket file was created, which confirms the
    // flush wrote data to disk.
    bool found = false;
    for (const auto& entry : std::filesystem::recursive_directory_iterator(
             "/tmp/mooncake_test_multitier")) {
        if (entry.path().extension() == ".bucket") {
            found = true;
            break;
        }
    }
    EXPECT_TRUE(found) << "hot_key should be present in storage backend";
}

TEST_F(TieredBackendTest, StoragePrefetch) {
    // 1. Setup tiers
    std::string config_json_str = R"({
        "tiers": [
            {
                "id": "dram_tier",
                "type": "DRAM",
                "capacity": 104857600,
                "priority": 100
            },
            {
                "id": "storage_tier",
                "type": "STORAGE",
                "capacity": 1073741824,
                "priority": 10
            }
        ]
    })";

    Json::Value config;
    ASSERT_TRUE(parseJsonString(config_json_str, config));

    TieredBackend backend;

    setenv("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR",
           "bucket_storage_backend", 1);
    setenv("MOONCAKE_OFFLOAD_FILE_STORAGE_PATH", "/tmp/mooncake_test_prefetch",
           1);
    std::filesystem::create_directories("/tmp/mooncake_test_prefetch");

    ASSERT_TRUE(
        backend.Init(config, nullptr, nullptr, nullptr, nullptr).has_value());

    auto tiers = backend.GetTierViews();
    ASSERT_EQ(tiers.size(), 2);
    UUID dram_id = GetTierIdByPriority(backend, 100).value();
    UUID storage_id = GetTierIdByPriority(backend, 10).value();

    // 2. Write Data directly to Storage
    std::string key = "prefetch_key";
    std::string data = "persistent_data_value";
    size_t size = data.size();

    auto alloc = backend.Allocate(size, storage_id);
    ASSERT_TRUE(alloc.has_value());
    auto handle = alloc.value();

    DataSource source;
    // Use DRAM buffer for initial write.
    // TempDRAMBuffer ctor takes unique_ptr<char[]> and size.
    auto raw_buf = std::make_unique<char[]>(size);
    std::memcpy(raw_buf.get(), data.data(), size);
    source.buffer = std::make_unique<TempDRAMBuffer>(std::move(raw_buf), size);
    source.type = MemoryType::DRAM;

    ASSERT_TRUE(backend.Write(source, handle).has_value());
    ASSERT_TRUE(backend.Commit(key, handle).has_value());

    // 3. Flush to ensure it is on disk and DRAM buffer is freed (logically)
    // Note: Our StorageBuffer logic frees the vector in Persist() called by
    // Flush.
    const_cast<CacheTier*>(backend.GetTier(storage_id))->Flush();

    // 4. Prefetch: Copy to DRAM
    // Need to get the handle from storage to get the source DataSource.
    auto storage_get = backend.Get(key, storage_id);
    ASSERT_TRUE(storage_get.has_value());
    // This will trigger StorageBuffer::ReadTo -> Backend::BatchLoad
    ASSERT_TRUE(backend.CopyData(key, storage_get.value()->loc.data, dram_id)
                    .has_value());

    // 5. Verify Data in DRAM
    auto get_res = backend.Get(key, dram_id);
    ASSERT_TRUE(get_res.has_value());
    EXPECT_EQ(get_res.value()->loc.tier->GetTierId(), dram_id);

    // Check content
    std::vector<char> read_buf(size);
    // reinterpret_cast to void* for memcpy
    std::memcpy(
        read_buf.data(),
        reinterpret_cast<const void*>(get_res.value()->loc.data.buffer->data()),
        size);
    std::string read_str(read_buf.begin(), read_buf.end());
    EXPECT_EQ(read_str, data);

    std::filesystem::remove_all("/tmp/mooncake_test_prefetch");
}

// ---- ParseByteSize: capacity accepts human-readable string ----

TEST_F(TieredBackendTest, CapacityAsHumanReadableString) {
    std::string json_config_str = R"({
        "tiers": [
            {
                "type": "DRAM",
                "capacity": "1GB",
                "priority": 10
            }
        ]
    })";
    Json::Value config;
    ASSERT_TRUE(parseJsonString(json_config_str, config));

    TieredBackend backend;
    auto result = backend.Init(config, nullptr, nullptr, nullptr, nullptr);
    EXPECT_TRUE(result.has_value());

    auto tier_views = backend.GetTierViews();
    ASSERT_EQ(tier_views.size(), 1u);
    EXPECT_EQ(tier_views[0].capacity, 1024ULL * 1024 * 1024);
}

TEST_F(TieredBackendTest, CapacityAsPlainInteger) {
    std::string json_config_str = R"({
        "tiers": [
            {
                "type": "DRAM",
                "capacity": 536870912,
                "priority": 10
            }
        ]
    })";
    Json::Value config;
    ASSERT_TRUE(parseJsonString(json_config_str, config));

    TieredBackend backend;
    auto result = backend.Init(config, nullptr, nullptr, nullptr, nullptr);
    EXPECT_TRUE(result.has_value());

    auto tier_views = backend.GetTierViews();
    ASSERT_EQ(tier_views.size(), 1u);
    EXPECT_EQ(tier_views[0].capacity, 512ULL * 1024 * 1024);
}

// ============================================================================
// TierMetric Integration Tests
// ============================================================================

TEST_F(TieredBackendTest, DramOffsetAllocationAccounting) {
    constexpr size_t capacity = 16 * 1024 * 1024;
    Json::Value config;
    Json::Value tier_config;
    tier_config["type"] = "DRAM";
    tier_config["capacity"] = Json::UInt64(capacity);
    tier_config["priority"] = 10;
    tier_config["allocator_type"] = "OFFSET";
    config["tiers"].append(tier_config);
    auto metrics = std::make_shared<TierMetric>();
    TieredBackend backend;
    ASSERT_TRUE(
        backend.Init(config, nullptr, nullptr, nullptr, nullptr, metrics)
            .has_value());
    const auto views = backend.GetTierViews();
    ASSERT_EQ(views.size(), 1);
    const std::array<std::string, 1> label{
        "tier_" + std::to_string(views[0].id.first) + "_" +
        std::to_string(views[0].id.second)};
    const auto expect_usage = [&](int64_t used) {
        std::string serialized;
        metrics->serialize(serialized);
        EXPECT_EQ(metrics->capacity_bytes.value(label), capacity);
        EXPECT_EQ(metrics->used_bytes.value(label), used);
        EXPECT_EQ(metrics->key_count.value(label), 0);
        EXPECT_EQ(backend.GetTierViews().front().usage, used);
    };
    expect_usage(0);
    auto first = backend.Allocate(477);
    auto second = backend.Allocate(2048);
    ASSERT_TRUE(first.has_value());
    ASSERT_TRUE(second.has_value());
    expect_usage(477 + 2048);

    const auto failed = backend.Allocate(capacity + 1);
    ASSERT_FALSE(failed.has_value());
    EXPECT_EQ(failed.error(), ErrorCode::NO_AVAILABLE_HANDLE);
    expect_usage(477 + 2048);
    first = nullptr;
    expect_usage(2048);
    second = nullptr;
    expect_usage(0);
}

// Init registers every created tier into the TierMetric, and Commit/Delete
// maintain the per-tier key count; usage is refreshed on metrics reads.
TEST_F(TieredBackendTest, TierMetricRegistrationAndKeyCount) {
    std::string json_config_str = R"({
        "tiers": [
            {
                "type": "DRAM",
                "capacity": 1073741824,
                "priority": 10,
                "allocator_type": "OFFSET"
            }
        ]
    })";
    Json::Value config;
    ASSERT_TRUE(parseJsonString(json_config_str, config));

    TieredBackend backend;
    auto tier_metric = std::make_shared<TierMetric>();
    ASSERT_TRUE(backend
                    .Init(config, /*engine=*/nullptr,
                          /*add_replica_callback=*/nullptr,
                          /*remove_replica_callback=*/nullptr,
                          /*segment_sync_callback=*/nullptr,
                          /*tier_metric=*/tier_metric)
                    .has_value());

    // The tier is registered under its segment-name label.
    auto views = backend.GetTierViews();
    ASSERT_EQ(views.size(), 1u);
    const std::string label = "tier_" + std::to_string(views[0].id.first) +
                              "_" + std::to_string(views[0].id.second);
    std::array<std::string, 1> label_array = {label};
    EXPECT_EQ(tier_metric->capacity_bytes.value(label_array),
              static_cast<int64_t>(views[0].capacity));
    EXPECT_EQ(tier_metric->key_count.value(label_array), 0);

    // Commit adds the key to the tier's count.
    auto test_buffer = CreateTestBuffer(SMALL_DATA_SIZE);
    auto handle_result =
        AllocateAndWrite(backend, SMALL_DATA_SIZE, test_buffer.get());
    ASSERT_TRUE(handle_result.has_value());
    ASSERT_TRUE(backend.Commit("key1", handle_result.value()).has_value());
    EXPECT_EQ(tier_metric->key_count.value(label_array), 1);

    // A metrics read refreshes usage from the tier.
    std::string serialized;
    tier_metric->serialize(serialized);
    EXPECT_GE(tier_metric->used_bytes.value(label_array),
              static_cast<int64_t>(SMALL_DATA_SIZE));

    // Re-committing the same key on the same tier replaces the replica and
    // keeps the count unchanged.
    auto handle2_result =
        AllocateAndWrite(backend, SMALL_DATA_SIZE, test_buffer.get());
    ASSERT_TRUE(handle2_result.has_value());
    ASSERT_TRUE(backend.Commit("key1", handle2_result.value()).has_value());
    EXPECT_EQ(tier_metric->key_count.value(label_array), 1);

    // Deleting the key removes it from the tier's count.
    ASSERT_TRUE(backend.Delete("key1").has_value());
    EXPECT_EQ(tier_metric->key_count.value(label_array), 0);
}

// RemoveAll drains every replica and resets all per-tier key counts.
TEST_F(TieredBackendTest, TierMetricRemoveAllResetsKeyCount) {
    std::string json_config_str = R"({
        "tiers": [
            {
                "type": "DRAM",
                "capacity": 1073741824,
                "priority": 10,
                "allocator_type": "OFFSET"
            }
        ]
    })";
    Json::Value config;
    ASSERT_TRUE(parseJsonString(json_config_str, config));

    TieredBackend backend;
    auto tier_metric = std::make_shared<TierMetric>();
    ASSERT_TRUE(backend
                    .Init(config, /*engine=*/nullptr,
                          /*add_replica_callback=*/nullptr,
                          /*remove_replica_callback=*/nullptr,
                          /*segment_sync_callback=*/nullptr,
                          /*tier_metric=*/tier_metric)
                    .has_value());

    auto views = backend.GetTierViews();
    ASSERT_EQ(views.size(), 1u);
    std::array<std::string, 1> label_array = {
        "tier_" + std::to_string(views[0].id.first) + "_" +
        std::to_string(views[0].id.second)};

    auto buffer1 = CreateTestBuffer(SMALL_DATA_SIZE);
    auto handle1 = AllocateAndWrite(backend, SMALL_DATA_SIZE, buffer1.get());
    ASSERT_TRUE(handle1.has_value());
    ASSERT_TRUE(backend.Commit("key1", handle1.value()).has_value());

    auto buffer2 = CreateTestBuffer(MEDIUM_DATA_SIZE);
    auto handle2 = AllocateAndWrite(backend, MEDIUM_DATA_SIZE, buffer2.get());
    ASSERT_TRUE(handle2.has_value());
    ASSERT_TRUE(backend.Commit("key2", handle2.value()).has_value());

    EXPECT_EQ(tier_metric->key_count.value(label_array), 2);

    auto removed = backend.RemoveAll();
    ASSERT_TRUE(removed.has_value());
    EXPECT_EQ(removed.value(), 2);
    EXPECT_EQ(tier_metric->key_count.value(label_array), 0);
}

// Storage-tier capacity self-eviction (bucket eviction triggered inside
// StorageTier::Allocate) also counts toward evicted_keys.
TEST_F(TieredBackendTest, TierMetricCountsStorageSelfEviction) {
    namespace fs = std::filesystem;
    const std::string storage_path = "/tmp/mooncake_test_metric_eviction";
    fs::remove_all(storage_path);
    fs::create_directories(storage_path);
    setenv("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR",
           "bucket_storage_backend", 1);
    setenv("MOONCAKE_OFFLOAD_FILE_STORAGE_PATH", storage_path.c_str(), 1);

    std::string json_config_str = R"({
        "tiers": [
            {
                "type": "STORAGE",
                "capacity": 20480,
                "priority": 5,
                "tags": ["ssd"]
            }
        ]
    })";
    Json::Value config;
    ASSERT_TRUE(parseJsonString(json_config_str, config));

    auto tier_metric = std::make_shared<TierMetric>();
    TieredBackend backend;
    ASSERT_TRUE(backend
                    .Init(config, /*engine=*/nullptr,
                          /*add_replica_callback=*/nullptr,
                          /*remove_replica_callback=*/nullptr,
                          /*segment_sync_callback=*/nullptr, tier_metric)
                    .has_value());

    auto views = backend.GetTierViews();
    ASSERT_EQ(views.size(), 1u);
    std::array<std::string, 1> label_array = {views[0].GetName()};

    // Fill the 20KB tier with twenty committed 1KB keys.
    for (int i = 0; i < 20; ++i) {
        auto test_buffer = CreateTestBuffer(1024);
        auto handle_result = AllocateAndWrite(backend, 1024, test_buffer.get());
        ASSERT_TRUE(handle_result.has_value());
        const std::string key = "key_" + std::to_string(i);
        ASSERT_TRUE(backend.Commit(key, handle_result.value()).has_value());
    }
    ASSERT_EQ(tier_metric->key_count.value(label_array), 20);

    // Persist committed data into buckets so self-eviction has victims.
    auto tier = backend.GetTier(views[0].id);
    ASSERT_NE(tier, nullptr);
    ASSERT_TRUE(const_cast<CacheTier*>(tier)->Flush().has_value());

    // Exceeds capacity -> StorageTier::Allocate triggers bucket eviction.
    auto alloc_result = backend.Allocate(5 * 1024);
    ASSERT_TRUE(alloc_result.has_value())
        << "Should succeed after automatic eviction";

    EXPECT_GE(tier_metric->evicted_keys.value(label_array), 1);
    // Every evicted key leaves the tier key count exactly once.
    EXPECT_EQ(tier_metric->key_count.value(label_array) +
                  tier_metric->evicted_keys.value(label_array),
              20);
}

namespace {

int64_t SumRetentionBuckets(const std::vector<int64_t>& buckets) {
    int64_t sum = 0;
    for (const int64_t count : buckets) {
        sum += count;
    }
    return sum;
}

}  // namespace

// Creation counts once (overwrite does not re-count), reads do not touch
// retention, full-key deletion ends the lifetime and records it.
TEST_F(TieredBackendTest, KeyRetentionCreateDeleteLifecycle) {
    std::string json_config_str = R"({
        "tiers": [
            {
                "type": "DRAM",
                "capacity": 1073741824,
                "priority": 10,
                "allocator_type": "OFFSET"
            }
        ]
    })";
    Json::Value config;
    ASSERT_TRUE(parseJsonString(json_config_str, config));

    TieredBackend backend;
    auto retention = std::make_shared<KeyRetentionMetric>("test_retention");
    ASSERT_TRUE(backend
                    .Init(config, /*engine=*/nullptr,
                          /*add_replica_callback=*/nullptr,
                          /*remove_replica_callback=*/nullptr,
                          /*segment_sync_callback=*/nullptr,
                          /*tier_metric=*/nullptr,
                          /*retention_metric=*/retention)
                    .has_value());

    auto test_buffer = CreateTestBuffer(SMALL_DATA_SIZE);
    auto handle1 =
        AllocateAndWrite(backend, SMALL_DATA_SIZE, test_buffer.get());
    ASSERT_TRUE(handle1.has_value());
    ASSERT_TRUE(backend.Commit("key1", handle1.value()).has_value());

    auto snap = retention->Snapshot();
    EXPECT_EQ(snap.live_count, 1);
    EXPECT_EQ(snap.removed_total, 0);
    EXPECT_EQ(SumRetentionBuckets(snap.live_age_buckets), 1);

    auto handle2 =
        AllocateAndWrite(backend, SMALL_DATA_SIZE, test_buffer.get());
    ASSERT_TRUE(handle2.has_value());
    ASSERT_TRUE(backend.Commit("key1", handle2.value()).has_value());
    snap = retention->Snapshot();
    EXPECT_EQ(snap.live_count, 1);

    ASSERT_TRUE(backend.Get("key1").has_value());
    snap = retention->Snapshot();
    EXPECT_EQ(snap.live_count, 1);
    EXPECT_EQ(snap.removed_total, 0);

    ASSERT_TRUE(backend.Delete("key1").has_value());
    snap = retention->Snapshot();
    EXPECT_EQ(snap.live_count, 0);
    EXPECT_EQ(snap.removed_total, 1);
    EXPECT_EQ(SumRetentionBuckets(snap.removed_buckets), 1);
}

// Every removal path (delete/evict/clear) records the removed lifetime.
TEST_F(TieredBackendTest, KeyRetentionAllRemovalPathsRecord) {
    std::string json_config_str = R"({
        "tiers": [
            {
                "type": "DRAM",
                "capacity": 1073741824,
                "priority": 10,
                "allocator_type": "OFFSET"
            }
        ]
    })";
    Json::Value config;
    ASSERT_TRUE(parseJsonString(json_config_str, config));

    TieredBackend backend;
    auto retention = std::make_shared<KeyRetentionMetric>("test_retention");
    ASSERT_TRUE(backend
                    .Init(config, /*engine=*/nullptr,
                          /*add_replica_callback=*/nullptr,
                          /*remove_replica_callback=*/nullptr,
                          /*segment_sync_callback=*/nullptr,
                          /*tier_metric=*/nullptr,
                          /*retention_metric=*/retention)
                    .has_value());

    auto buffer1 = CreateTestBuffer(SMALL_DATA_SIZE);
    auto handle1 = AllocateAndWrite(backend, SMALL_DATA_SIZE, buffer1.get());
    ASSERT_TRUE(handle1.has_value());
    ASSERT_TRUE(backend.Commit("key1", handle1.value()).has_value());

    auto buffer2 = CreateTestBuffer(SMALL_DATA_SIZE);
    auto handle2 = AllocateAndWrite(backend, SMALL_DATA_SIZE, buffer2.get());
    ASSERT_TRUE(handle2.has_value());
    ASSERT_TRUE(backend.Commit("key2", handle2.value()).has_value());

    auto views = backend.GetTierViews();
    ASSERT_EQ(views.size(), 1u);
    const UUID tier_id = views[0].id;

    EXPECT_EQ(backend.NotifyBucketEviction({"key1"}, tier_id), 1u);
    auto snap = retention->Snapshot();
    EXPECT_EQ(snap.live_count, 1);
    EXPECT_EQ(snap.removed_total, 1);
    EXPECT_EQ(SumRetentionBuckets(snap.removed_buckets), 1);

    // Deletion records too.
    ASSERT_TRUE(backend.Delete("key2").has_value());
    snap = retention->Snapshot();
    EXPECT_EQ(snap.live_count, 0);
    EXPECT_EQ(snap.removed_total, 2);
    EXPECT_EQ(SumRetentionBuckets(snap.removed_buckets), 2);

    // Clear records too.
    auto buffer3 = CreateTestBuffer(SMALL_DATA_SIZE);
    auto handle3 = AllocateAndWrite(backend, SMALL_DATA_SIZE, buffer3.get());
    ASSERT_TRUE(handle3.has_value());
    ASSERT_TRUE(backend.Commit("key3", handle3.value()).has_value());
    auto removed = backend.RemoveAll();
    ASSERT_TRUE(removed.has_value());
    EXPECT_EQ(removed.value(), 1);
    snap = retention->Snapshot();
    EXPECT_EQ(snap.live_count, 0);
    EXPECT_EQ(snap.removed_total, 3);
    EXPECT_EQ(SumRetentionBuckets(snap.removed_buckets), 3);
    EXPECT_EQ(SumRetentionBuckets(snap.live_age_buckets), 0);
}

// A zombie entry (a Commit that failed after indexing the entry leaves it
// without replicas) erased by a tier-specific Delete must still end its
// retention lifetime, even though the call itself reports TIER_NOT_FOUND.
TEST_F(TieredBackendTest, KeyRetentionZombieErasedByTierSpecificDelete) {
    std::string json_config_str = R"({
        "tiers": [
            {
                "type": "DRAM",
                "capacity": 1073741824,
                "priority": 10,
                "allocator_type": "OFFSET"
            }
        ]
    })";
    Json::Value config;
    ASSERT_TRUE(parseJsonString(json_config_str, config));

    TieredBackend backend;
    auto retention = std::make_shared<KeyRetentionMetric>("test_retention");
    ASSERT_TRUE(backend
                    .Init(config, /*engine=*/nullptr,
                          /*add_replica_callback=*/nullptr,
                          /*remove_replica_callback=*/nullptr,
                          /*segment_sync_callback=*/nullptr,
                          /*tier_metric=*/nullptr,
                          /*retention_metric=*/retention)
                    .has_value());

    // Allocate from a tier whose Commit always fails: Commit indexes the
    // entry first and fails afterwards, leaving a zombie behind.
    const UUID failing_tier_id{9, 9};
    InjectTier(backend,
               std::make_shared<FailingCommitTier>(failing_tier_id,
                                                   /*capacity=*/1073741824),
               /*priority=*/1);
    auto handle = backend.Allocate(SMALL_DATA_SIZE, failing_tier_id);
    ASSERT_TRUE(handle.has_value());
    EXPECT_FALSE(backend.Commit("zombie_key", handle.value()).has_value());

    auto snap = retention->Snapshot();
    EXPECT_EQ(snap.live_count, 1);
    EXPECT_EQ(snap.removed_total, 0);
    EXPECT_EQ(SumRetentionBuckets(snap.live_age_buckets), 1);

    // The zombie has no replica on the tier, so the delete reports
    // TIER_NOT_FOUND; the zombie cleanup must still record the lifetime.
    auto result = backend.Delete("zombie_key", failing_tier_id);
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::TIER_NOT_FOUND);

    snap = retention->Snapshot();
    EXPECT_EQ(snap.live_count, 0);
    EXPECT_EQ(snap.removed_total, 1);
    EXPECT_EQ(SumRetentionBuckets(snap.removed_buckets), 1);
    EXPECT_EQ(SumRetentionBuckets(snap.live_age_buckets), 0);
}

}  // namespace mooncake
