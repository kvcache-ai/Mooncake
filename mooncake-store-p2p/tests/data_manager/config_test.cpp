// Configuration parsing and validation for DataManager.
//
// Two things here are load-bearing rather than cosmetic:
//
//  - An ASCEND tier must be a hard error, never a skipped entry. Skipping it
//    would leave an operator believing data lives on the NPU while it silently
//    landed in DRAM.
//  - Every tiers[] entry becomes one independent logical tiler with its own
//    UUID and its own Master segment. Merging entries by type would change the
//    topology reported to Master, so entries that look alike must stay apart.

#include <glog/logging.h>
#include <gtest/gtest.h>
#include <json/json.h>

#include <chrono>
#include <filesystem>
#include <fstream>
#include <limits>
#include <memory>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "client/data_manager/block_index.h"
#include "client/data_manager/common.h"
#include "client/p2p_client_config_builder.h"
#include "common/types.h"
#include "data_manager_test_helper.h"

namespace mooncake {
namespace {

Json::Value ParseJson(const std::string& text) {
    Json::Value value;
    Json::CharReaderBuilder builder;
    std::unique_ptr<Json::CharReader> reader(builder.newCharReader());
    std::string errs;
    EXPECT_TRUE(
        reader->parse(text.data(), text.data() + text.size(), &value, &errs))
        << errs;
    return value;
}

tl::expected<DataManagerOptions, ErrorCode> Parse(const std::string& text) {
    return ParseDataManagerOptions(ParseJson(text));
}

}  // namespace

class DataManagerConfigTest : public ::testing::Test {
   protected:
    static void check_worker_pools_(size_t business_workers,
                                    size_t poll_workers) {
        DataManagerOptions options;
        options.local_transfer.business_coro_worker_num = business_workers;
        options.local_transfer.te_async_poll_worker_num = poll_workers;
        options.local_transfer.local_io_worker_num = 0;
        DataManager manager(options, std::make_shared<TransferEngine>(false),
                            {});
        ASSERT_NE(manager.coro_executor_pool_, nullptr);
        const auto hardware = std::thread::hardware_concurrency();
        const size_t expected =
            business_workers ? business_workers : (hardware ? hardware : 1);
        EXPECT_EQ(manager.coro_executor_pool_->pool_size(), expected);
        if (poll_workers == 0) {
            EXPECT_EQ(manager.te_wait_pool_, nullptr);
        } else {
            ASSERT_NE(manager.te_wait_pool_, nullptr);
            EXPECT_EQ(manager.te_wait_pool_->pool_size(), poll_workers);
        }
    }

    static void SetUpTestSuite() {
        static std::once_flag logging_once;
        std::call_once(logging_once, [] {
            google::InitGoogleLogging("DataManagerConfigTest");
            FLAGS_logtostderr = 1;
        });
    }
};

// ---------------------------------------------------------------------------
// DataManager construction
// ---------------------------------------------------------------------------

TEST_F(DataManagerConfigTest, BusinessWorkersAreIndependentOfTePolling) {
    for (size_t poll_workers : {0u, 2u, 4u}) {
        SCOPED_TRACE(poll_workers);
        check_worker_pools_(3, poll_workers);
    }
}

TEST_F(DataManagerConfigTest, ZeroBusinessWorkersUseHardwareConcurrency) {
    check_worker_pools_(0, 0);
}

TEST_F(DataManagerConfigTest, ShippedDefaultBuildsOneDramTier) {
    const auto path = std::filesystem::path(__FILE__)
                          .parent_path()
                          .parent_path()
                          .parent_path() /
                      P2PClientConfigBuilder::kDefaultTieredBackendConfigPath;
    auto client = P2PClientConfigBuilder::build_p2p_real_client(
        "127.0.0.1", "P2PHANDSHAKE", "tcp", std::nullopt, "127.0.0.1:50051",
        path.string());
    ASSERT_TRUE(client) << path;
    auto options = ParseDataManagerOptions(client->tiered_backend_config);
    ASSERT_TRUE(options);
    ASSERT_EQ(options->tilers.size(), 1u);
    auto& tier = options->tilers.front();
    ASSERT_EQ(tier.logical.memory_type, MemoryType::DRAM);
    // Exercise construction without reserving the deployment's full capacity.
    auto& arenas = std::get<DramBlockPoolConfig>(tier.pool).arenas;
    ASSERT_EQ(arenas.size(), 1u);
    arenas.front().capacity_bytes = 1u << 20;
    options->register_tiers_with_transfer_engine = false;
    options->local_transfer.mode = LocalTransferMode::MEMCPY;
    options->local_transfer.local_io_worker_num = 0;
    options->local_transfer.te_async_poll_worker_num = 0;
    options->local_transfer.business_coro_worker_num = 1;
    auto dm = DataManager::Create(*options,
                                  std::make_shared<TransferEngine>(false), {});
    ASSERT_TRUE(dm);
    ASSERT_EQ((*dm)->GetTierViews().size(), 1u);
    (*dm)->Stop();
}

TEST_F(DataManagerConfigTest, CreatePropagatesStartupErrors) {
    auto options = Parse(R"({"tiers":[{"type":"DRAM","capacity":"1MB"}]})");
    ASSERT_TRUE(options);
    options->register_tiers_with_transfer_engine = false;
    options->local_transfer.local_io_worker_num = 0;
    options->local_transfer.te_async_poll_worker_num = 0;
    options->local_transfer.business_coro_worker_num = 1;

    auto missing_engine = DataManager::Create(*options, nullptr, {});
    ASSERT_FALSE(missing_engine);
    EXPECT_EQ(missing_engine.error(), ErrorCode::INVALID_PARAMS);

    auto engine = std::make_shared<TransferEngine>(false);
    const auto timeout = options->stop_drain_timeout;
    options->stop_drain_timeout = std::chrono::milliseconds::zero();
    auto invalid_override = DataManager::Create(*options, engine, {});
    ASSERT_FALSE(invalid_override);
    EXPECT_EQ(invalid_override.error(), ErrorCode::INVALID_PARAMS);

    options->stop_drain_timeout = timeout;
    options->tilers.clear();
    auto no_tiers = DataManager::Create(*options, engine, {});
    ASSERT_FALSE(no_tiers);
    EXPECT_EQ(no_tiers.error(), ErrorCode::INVALID_PARAMS);
}

// ---------------------------------------------------------------------------
// Tier mapping
// ---------------------------------------------------------------------------

TEST_F(DataManagerConfigTest, EachTierEntryBecomesOneIndependentTiler) {
    auto config = Parse(R"({
        "tiers": [
            {"type": "DRAM", "capacity": 1048576, "priority": 100,
             "tags": ["a"], "numa_node": 0},
            {"type": "DRAM", "capacity": 2097152, "priority": 50,
             "tags": ["b"]},
            {"type": "NVME", "capacity": 4194304, "priority": 10,
             "file_path": "/tmp/mooncake_p2p_config_test.data"}
        ]
    })");
    ASSERT_TRUE(config.has_value()) << toString(config.error());
    ASSERT_EQ(config->tilers.size(), 3U);

    // Same medium, same shape: still two separate layers with distinct ids.
    EXPECT_EQ(config->tilers[0].logical.memory_type, MemoryType::DRAM);
    EXPECT_EQ(config->tilers[1].logical.memory_type, MemoryType::DRAM);
    EXPECT_NE(config->tilers[0].logical.tiler_id,
              config->tilers[1].logical.tiler_id);
    EXPECT_EQ(config->tilers[0].logical.priority, 100);
    EXPECT_EQ(config->tilers[1].logical.priority, 50);
    ASSERT_EQ(config->tilers[0].logical.tags.size(), 1U);
    EXPECT_EQ(config->tilers[0].logical.tags[0], "a");

    ASSERT_TRUE(
        std::holds_alternative<DramBlockPoolConfig>(config->tilers[0].pool));
    const auto& dram = std::get<DramBlockPoolConfig>(config->tilers[0].pool);
    ASSERT_EQ(dram.arenas.size(), 1U);
    EXPECT_EQ(dram.arenas[0].capacity_bytes, 1048576U);
    ASSERT_TRUE(dram.arenas[0].numa_node.has_value());
    EXPECT_EQ(*dram.arenas[0].numa_node, 0);

    EXPECT_EQ(config->tilers[2].logical.memory_type, MemoryType::NVME);
    ASSERT_TRUE(
        std::holds_alternative<SSDBlockPoolConfig>(config->tilers[2].pool));
    const auto& ssd = std::get<SSDBlockPoolConfig>(config->tilers[2].pool);
    ASSERT_EQ(ssd.devices.size(), 1U);
    EXPECT_EQ(ssd.devices[0].capacity_bytes, 4194304U);
    EXPECT_EQ(ssd.devices[0].file_path, "/tmp/mooncake_p2p_config_test.data");
    EXPECT_EQ(dram.arenas[0].allocator_init_capacity, 128u * 1024);
    EXPECT_EQ(dram.arenas[0].allocator_max_capacity, 1u << 20);
    EXPECT_EQ(ssd.devices[0].allocator_init_capacity, 128u * 1024);
    EXPECT_EQ(ssd.devices[0].allocator_max_capacity, 1u << 20);
}

TEST_F(DataManagerConfigTest, AllocatorNodeBudgetsAreIndependentPerTier) {
    auto config = Parse(R"({"tiers": [
        {"type": "DRAM", "capacity": "1MB"},
        {"type": "SSD", "capacity": "8TB", "file_path": "/tmp/ssd.data",
         "allocator_max_capacity": 16777216},
        {"type": "DRAM", "capacity": "1MB",
         "allocator_init_capacity": 1, "allocator_max_capacity": 8}
    ]})");
    ASSERT_TRUE(config.has_value());
    const auto& dram = std::get<DramBlockPoolConfig>(config->tilers[0].pool);
    const auto& ssd = std::get<SSDBlockPoolConfig>(config->tilers[1].pool);
    const auto& small = std::get<DramBlockPoolConfig>(config->tilers[2].pool);
    EXPECT_EQ(dram.arenas[0].allocator_max_capacity, 1u << 20);
    EXPECT_EQ(ssd.devices[0].allocator_init_capacity, 128u * 1024);
    EXPECT_EQ(ssd.devices[0].allocator_max_capacity, 1u << 24);

    // Exercise parser -> pool -> allocator, including growth from init=1.
    auto pool = CreateBlockPool(small, nullptr);
    ASSERT_TRUE(pool.has_value());
    std::vector<BlockAllocation> blocks;
    for (int i = 0; i < 7; ++i) {
        auto block = (*pool)->Allocate(64, 1);
        ASSERT_TRUE(block.has_value()) << "block " << i;
        blocks.push_back(std::move(*block));
    }
    auto full = (*pool)->Allocate(64, 1);
    ASSERT_FALSE(full.has_value());
    EXPECT_EQ(full.error(), ErrorCode::NO_AVAILABLE_HANDLE);
    EXPECT_LT((*pool)->Usage(), (*pool)->Capacity() / 100);
}

TEST_F(DataManagerConfigTest, InvalidAllocatorNodeBudgetsAreRejected) {
    for (const char* type : {"DRAM", "SSD", "NVME"}) {
        for (const char* fields :
             {R"("allocator_init_capacity": 0)",
              R"("allocator_max_capacity": 0)",
              R"("allocator_init_capacity": 1, "allocator_max_capacity": 1)",
              R"("allocator_init_capacity": 9, "allocator_max_capacity": 8)",
              R"("allocator_max_capacity": 8)",           // below default init
              R"("allocator_max_capacity": 4294967295)",  // sentinel
              R"("allocator_max_capacity": 4294967296)",  // overflow
              R"("allocator_init_capacity": 4294967296)",
              R"("allocator_max_capacity": -1)",
              R"("allocator_init_capacity": -1)",
              R"("allocator_max_capacity": 1.5)",
              R"("allocator_init_capacity": 128.0)",
              R"("allocator_max_capacity": "16MB")",
              R"("allocator_init_capacity": "128")",
              R"("allocator_max_capacity": true)",
              R"("allocator_init_capacity": false)",
              R"("allocator_max_capacity": null)",
              R"("allocator_init_capacity": [])"}) {
            auto json =
                ParseJson(std::string(R"({"tiers": [{"capacity": "1MB", )") +
                          fields + "}]}");
            auto& tier = json["tiers"][0];
            tier["type"] = type;
            if (std::string(type) != "DRAM")
                tier["file_path"] = "/tmp/ssd.data";
            auto config = ParseDataManagerOptions(json);
            ASSERT_FALSE(config.has_value()) << type << ": " << fields;
            EXPECT_EQ(config.error(), ErrorCode::INVALID_PARAMS);
        }
    }
}

TEST_F(DataManagerConfigTest,
       AllocatorNodeBudgetValidationAlsoCoversCppConfigs) {
    auto config = Parse(R"({"tiers": [
        {"type": "DRAM", "capacity": "1MB"},
        {"type": "SSD", "capacity": "1MB", "file_path": "/tmp/ssd.data"}
    ]})");
    ASSERT_TRUE(config.has_value());
    auto& dram = std::get<DramBlockPoolConfig>(config->tilers[0].pool);
    dram.arenas[0].allocator_init_capacity = 0;
    EXPECT_EQ(ValidateDataManagerOptions(*config).error(),
              ErrorCode::INVALID_PARAMS);
    dram.arenas[0].allocator_init_capacity = 128 * 1024;
    auto& ssd = std::get<SSDBlockPoolConfig>(config->tilers[1].pool);
    ssd.devices[0].allocator_max_capacity = 4;
    EXPECT_EQ(ValidateDataManagerOptions(*config).error(),
              ErrorCode::INVALID_PARAMS);
}

TEST_F(DataManagerConfigTest,
       AllocatorNodeBudgetBoundariesAreAcceptedWithoutAllocating) {
    for (const char* type : {"DRAM", "SSD"}) {
        for (uint32_t max : {2u, std::numeric_limits<uint32_t>::max() - 1}) {
            Json::Value json;
            auto& tier = json["tiers"][0];
            tier["type"] = type;
            tier["capacity"] = "1MB";
            tier["allocator_init_capacity"] = 1;
            tier["allocator_max_capacity"] = max;
            if (std::string(type) == "SSD") tier["file_path"] = "/tmp/ssd.data";
            auto config = ParseDataManagerOptions(json);
            EXPECT_TRUE(config.has_value()) << type << ": max=" << max;
        }
    }
}

TEST_F(DataManagerConfigTest,
       RuntimeComponentSectionsConfigureAllPreviouslyHiddenFields) {
    auto c = Parse(R"({
      "tiers": [{"type": "DRAM", "capacity": "1MB", "alignment": 256}],
      "events": {"lifecycle_reserve": 12},
      "migration": {"max_batch_items": 7, "max_batch_bytes": "2MB",
        "max_batch_delay_ms": 3, "max_inflight_per_route": 5,
        "max_inflight_per_device": 9, "retry_limit": 4,
        "retry_backoff_ms": 6, "max_queued_requests": 321},
      "movement_tracker": {"shard_count": 3, "cooldown_ms": 11,
        "minimum_residency_ms": 13, "max_tracked_keys": 127},
      "frequency_tracker": {"shard_count": 5, "max_snapshot_keys": 101,
        "default_hot_key_num": 17, "half_life_ms": 19,
        "entry_ttl_ms": 23, "expiry_threshold": 0.125,
        "max_tracked_keys": 257},
      "movement": {"movement_deadline_ms": 29,
        "offload_high_watermark": 0.75, "onboard_min_read_heat": 2.5},
      "register_tiers_with_transfer_engine": false
    })");
    ASSERT_TRUE(c.has_value());
    EXPECT_EQ(c->events.lifecycle_reserve, 12u);
    EXPECT_EQ(c->migration.max_batch_items, 7u);
    EXPECT_EQ(c->migration.max_batch_bytes, 2u * 1024 * 1024);
    EXPECT_EQ(c->migration.max_batch_delay.count(), 3);
    EXPECT_EQ(c->migration.max_inflight_per_route, 5u);
    EXPECT_EQ(c->migration.max_inflight_per_device, 9u);
    EXPECT_EQ(c->migration.retry_limit, 4u);
    EXPECT_EQ(c->migration.retry_backoff.count(), 6);
    EXPECT_EQ(c->migration.max_queued_requests, 321u);
    EXPECT_EQ(c->movement_tracker.shard_count, 3u);
    EXPECT_EQ(c->movement_tracker.cooldown.count(), 11);
    EXPECT_EQ(c->movement_tracker.minimum_residency.count(), 13);
    EXPECT_EQ(c->movement_tracker.max_tracked_keys, 127u);
    EXPECT_EQ(c->frequency_tracker.shard_count, 5u);
    EXPECT_EQ(c->frequency_tracker.max_snapshot_keys, 101u);
    EXPECT_EQ(c->frequency_tracker.default_hot_key_num, 17u);
    EXPECT_EQ(c->frequency_tracker.half_life.count(), 19);
    EXPECT_EQ(c->frequency_tracker.entry_ttl.count(), 23);
    EXPECT_DOUBLE_EQ(c->frequency_tracker.expiry_threshold, 0.125);
    EXPECT_EQ(c->frequency_tracker.max_tracked_keys, 257u);
    EXPECT_EQ(c->movement.movement_deadline.count(), 29);
    EXPECT_DOUBLE_EQ(c->movement.offload_high_watermark, 0.75);
    EXPECT_DOUBLE_EQ(c->movement.onboard_min_read_heat, 2.5);
    EXPECT_DOUBLE_EQ(*c->tilers[0].placement_policy.offload_high_watermark,
                     0.75);
    EXPECT_FALSE(c->register_tiers_with_transfer_engine);
    EXPECT_EQ(
        std::get<DramBlockPoolConfig>(c->tilers[0].pool).arenas[0].alignment,
        256u);
}

TEST_F(DataManagerConfigTest, CreateHonorsEitherRegistrationOptOut) {
    for (bool file_register : {false, true}) {
        auto tiers =
            ParseJson(R"({"tiers":[{"type":"DRAM","capacity":"1MB"}]})");
        tiers["register_tiers_with_transfer_engine"] = file_register;
        auto options = ParseDataManagerOptions(tiers);
        ASSERT_TRUE(options);
        ASSERT_EQ(options->register_tiers_with_transfer_engine, file_register);
        // Exercise the file opt-out unchanged, then an explicit C++ opt-out.
        if (file_register) options->register_tiers_with_transfer_engine = false;
        options->local_transfer.mode = LocalTransferMode::MEMCPY;
        options->local_transfer.local_io_worker_num = 0;
        options->local_transfer.te_async_poll_worker_num = 0;
        options->local_transfer.business_coro_worker_num = 1;
        auto manager = DataManager::Create(
            *options, std::make_shared<TransferEngine>(), {});
        ASSERT_TRUE(manager.has_value());
        (*manager)->Stop();
    }
}

TEST_F(DataManagerConfigTest, InvalidRuntimeFieldsAndSectionsAreRejected) {
    const auto base =
        ParseJson(R"({"tiers": [{"type": "DRAM", "capacity": "1MB"}]})");
    for (const char* section : {"migration", "movement_tracker",
                                "frequency_tracker", "movement", "events"}) {
        for (const char* bad : {"null", "false", "[]", "1", "\"bad\""}) {
            auto node = base;
            node[section] = ParseJson(bad);
            EXPECT_FALSE(ParseDataManagerOptions(node))
                << section << ": " << bad;
        }
    }
    struct InvalidField {
        const char* section;
        const char* field;
        const char* value;
    };
    for (const auto& bad : std::vector<InvalidField>{
             {"migration", "max_batch_items", "0"},
             {"migration", "max_batch_items", "1.0"},
             {"migration", "max_batch_bytes", "\"bad\""},
             {"migration", "max_batch_bytes", "\"-1MB\""},
             {"migration", "max_batch_bytes", "\"1e100TB\""},
             {"migration", "max_batch_bytes", "\"nan\""},
             {"migration", "max_batch_delay_ms", "0"},
             {"migration", "max_batch_delay_ms", "18446744073709551615"},
             {"migration", "max_inflight_per_route", "-1"},
             {"migration", "max_inflight_per_device", "0"},
             {"migration", "retry_limit", "4294967296"},
             {"migration", "retry_backoff_ms", "-1"},
             {"movement_tracker", "shard_count", "0"},
             {"movement_tracker", "minimum_residency_ms", "\"10\""},
             {"movement_tracker", "cooldown_ms", "-1"},
             {"movement_tracker", "max_tracked_keys", "0"},
             {"frequency_tracker", "shard_count", "0"},
             {"frequency_tracker", "half_life_ms", "0"},
             {"frequency_tracker", "entry_ttl_ms", "0"},
             {"frequency_tracker", "expiry_threshold", "false"},
             {"frequency_tracker", "max_tracked_keys", "0"},
             {"movement", "movement_deadline_ms", "0"},
             {"movement", "offload_high_watermark", "1.0"},
             {"events", "lifecycle_reserve", "-1"}}) {
        auto node = base;
        node[bad.section][bad.field] = ParseJson(bad.value);
        EXPECT_FALSE(ParseDataManagerOptions(node))
            << bad.section << "." << bad.field;
    }
    auto node = base;
    node["register_tiers_with_transfer_engine"] = 0;
    EXPECT_FALSE(ParseDataManagerOptions(node));
}

TEST_F(DataManagerConfigTest, ZeroDisablesOptionalGatesAndRetries) {
    auto c = Parse(R"({"tiers": [{"type": "DRAM", "capacity": "1MB"}],
      "migration": {"retry_limit": 0, "retry_backoff_ms": 0, "max_queued_requests": 0},
        "movement_tracker": {"cooldown_ms": 0, "minimum_residency_ms": 0},
        "events": {"lifecycle_reserve": 0},
        "movement": {"onboard_min_read_heat": 0}})");
    ASSERT_TRUE(c.has_value());
    EXPECT_EQ(c->migration.retry_limit, 0u);
    EXPECT_EQ(c->migration.retry_backoff.count(), 0);
    EXPECT_EQ(c->migration.max_queued_requests, 0u);
    EXPECT_EQ(c->movement_tracker.minimum_residency.count(), 0);
    EXPECT_EQ(c->events.lifecycle_reserve, 0u);
}

TEST_F(DataManagerConfigTest,
       PhysicalArraysInheritDefaultsAndRemainOneLogicalTier) {
    auto c = Parse(R"({"tiers": [
      {"type": "DRAM", "capacity": "3MB", "alignment": 128, "numa_node": 0,
        "allocator_init_capacity": 1, "allocator_max_capacity": 8,
        "arenas": [{"capacity": "1MB"}, {"capacity": "2MB", "alignment": 256, "numa_node": null}]},
      {"type": "SSD", "alignment": 8192, "fsync_on_commit": true,
        "allocator_init_capacity": 2, "allocator_max_capacity": 16,
        "devices": [{"capacity": "1MB", "file_path": "/tmp/dm-device-0.data"},
          {"capacity": "2MB", "file_path": "/tmp/dm-device-1.data", "allocator_max_capacity": 32}]}
    ]})");
    ASSERT_TRUE(c.has_value());
    ASSERT_EQ(c->tilers.size(), 2u);
    const auto& dram = std::get<DramBlockPoolConfig>(c->tilers[0].pool).arenas;
    ASSERT_EQ(dram.size(), 2u);
    EXPECT_EQ(dram[0].capacity_bytes, 1u << 20);
    EXPECT_EQ(dram[1].capacity_bytes, 2u << 20);
    EXPECT_EQ(dram[0].alignment, 128u);
    EXPECT_EQ(dram[1].alignment, 256u);
    EXPECT_EQ(dram[0].numa_node, 0);
    EXPECT_FALSE(dram[1].numa_node);
    EXPECT_EQ(dram[1].allocator_max_capacity, 8u);
    const auto& ssd = std::get<SSDBlockPoolConfig>(c->tilers[1].pool).devices;
    ASSERT_EQ(ssd.size(), 2u);
    EXPECT_EQ(ssd[0].alignment, 8192u);
    EXPECT_TRUE(ssd[1].fsync_on_commit);
    EXPECT_EQ(ssd[0].allocator_max_capacity, 16u);
    EXPECT_EQ(ssd[1].allocator_init_capacity, 2u);
    EXPECT_EQ(ssd[1].allocator_max_capacity, 32u);
}

TEST_F(DataManagerConfigTest,
       JsonDevicesFailOverWhenOneAllocatorRunsOutOfNodes) {
    struct TemporaryDirectory {
        std::filesystem::path path;
        ~TemporaryDirectory() { std::filesystem::remove_all(path); }
    };
    const auto id = generate_uuid();
    TemporaryDirectory directory{std::filesystem::temp_directory_path() /
                                 ("dm_json_devices_" +
                                  std::to_string(id.first) + "_" +
                                  std::to_string(id.second))};
    auto json = ParseJson(R"({"tiers": [{"type": "SSD", "alignment": 1,
      "allocator_init_capacity": 1, "allocator_max_capacity": 4,
      "devices": [{"capacity": "1MB", "allocator_max_capacity": 2}, {"capacity": "1MB"}]}]})");
    for (Json::ArrayIndex i = 0; i < 2; ++i) {
        json["tiers"][0]["devices"][i]["file_path"] =
            (directory.path / std::to_string(i)).string();
    }
    auto config = ParseDataManagerOptions(json);
    ASSERT_TRUE(config.has_value());
    auto pool = CreateBlockPool(config->tilers[0].pool, nullptr);
    ASSERT_TRUE(pool.has_value());
    std::vector<BlockAllocation> blocks;
    for (uint32_t i = 0; i < 4; ++i) {
        auto block = (*pool)->Allocate(64, 1);
        ASSERT_TRUE(block.has_value());
        EXPECT_EQ(block->Id().target_index, i == 0 ? 0u : 1u);
        const std::vector<std::byte> payload(64, static_cast<std::byte>(i + 1));
        ASSERT_TRUE(block->Data().Write(0, payload).has_value());
        blocks.push_back(std::move(*block));
    }
    EXPECT_EQ((*pool)->Allocate(64, 1).error(), ErrorCode::NO_AVAILABLE_HANDLE);
    EXPECT_LT((*pool)->Usage(), (*pool)->Capacity() / 100);
    for (uint32_t i = 0; i < blocks.size(); ++i) {
        std::vector<std::byte> readback(64);
        ASSERT_TRUE(blocks[i].Data().Read(0, readback).has_value());
        EXPECT_EQ(readback,
                  std::vector<std::byte>(64, static_cast<std::byte>(i + 1)));
    }
    blocks.clear();
    EXPECT_EQ((*pool)->Usage(), 0u);
    EXPECT_TRUE((*pool)->Allocate(64, 1).has_value());
}

TEST_F(DataManagerConfigTest, InvalidPhysicalArraysAndSharedFilesAreRejected) {
    for (
        const char* tier :
        {R"({"type": "DRAM", "arenas": []})",
         R"({"type": "DRAM", "arenas": {}})",
         R"({"type": "DRAM", "arenas": [null]})",
         R"({"type": "DRAM", "capacity": "1MB", "arenas": [{}]})",
         R"({"type": "DRAM", "capacity": "2MB", "arenas": [{"capacity": "1MB"}]})",
         R"({"type": "DRAM", "capacity": "1MB", "devices": []})",
         R"({"type": "DRAM", "capacity": "1MB", "alignment": 3})",
         R"({"type": "DRAM", "arenas": [{"capacity": 18446744073709551615}, {"capacity": 1}]})",
         R"({"type": "SSD", "devices": [{"capacity": "1MB"}]})",
         R"({"type": "SSD", "file_path": "/tmp/shared.data", "devices": [{"capacity": "1MB", "file_path": "/tmp/other.data"}]})",
         R"({"type": "SSD", "devices": [{"capacity": "1MB", "file_path": "/tmp/shared.data"}, {"capacity": "1MB", "file_path": "/tmp/./shared.data"}]})"}) {
        auto c = Parse(std::string("{\"tiers\": [") + tier + "]}");
        EXPECT_FALSE(c.has_value()) << tier;
    }
    EXPECT_FALSE(Parse(R"({"tiers": [
      {"type": "SSD", "capacity": "1MB", "file_path": "/tmp/shared.data"},
      {"type": "SSD", "capacity": "1MB", "file_path": "/tmp/./shared.data"}
    ]})"));
}

TEST_F(DataManagerConfigTest,
       FullExampleParsesWithAllComponentSectionsAndPhysicalArrays) {
    const auto path = std::filesystem::path(__FILE__)
                          .parent_path()
                          .parent_path()
                          .parent_path() /
                      "conf/data_manager_full_example.json";
    std::ifstream input(path);
    ASSERT_TRUE(input.is_open()) << path;
    std::ostringstream text;
    text << input.rdbuf();
    auto c = Parse(text.str());
    ASSERT_TRUE(c.has_value());
    ASSERT_EQ(c->tilers.size(), 2u);
    EXPECT_EQ(std::get<DramBlockPoolConfig>(c->tilers[0].pool).arenas.size(),
              2u);
    EXPECT_EQ(std::get<SSDBlockPoolConfig>(c->tilers[1].pool).devices.size(),
              2u);
    EXPECT_EQ(c->migration.max_batch_items, 16u);
    EXPECT_EQ(c->movement_tracker.minimum_residency.count(), 1000);
    EXPECT_EQ(c->frequency_tracker.half_life.count(), 30000);
}

// Skipping the tier would be the dangerous outcome: the deployment would look
// healthy while its data quietly landed somewhere else.
TEST_F(DataManagerConfigTest, AscendTiersAreRejectedRatherThanSkipped) {
    for (const char* type : {"ASCEND_NPU", "ASCEND"}) {
        auto config = Parse(std::string(R"({"tiers": [
            {"type": "DRAM", "capacity": 1048576, "priority": 100},
            {"type": ")") + type +
                            R"(", "capacity": 1048576, "priority": 50}
        ]})");
        ASSERT_FALSE(config.has_value()) << type << " was accepted";
        EXPECT_EQ(config.error(), ErrorCode::INVALID_PARAMS);
    }
}

TEST_F(DataManagerConfigTest, MalformedTierEntriesAreRejected) {
    EXPECT_EQ(Parse(R"({})").error(), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(Parse(R"({"tiers": []})").error(), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(Parse(R"({"tiers": [{"type": "DRAM", "priority": 1}]})").error(),
              ErrorCode::INVALID_PARAMS)
        << "a tier with no capacity must be rejected";
    EXPECT_EQ(
        Parse(R"({"tiers": [{"type": "TAPE", "capacity": 1024}]})").error(),
        ErrorCode::INVALID_PARAMS)
        << "an unknown medium must be rejected";
}

TEST_F(DataManagerConfigTest, StorageTierWithoutAPathIsRejected) {
    const char* previous = std::getenv("MOONCAKE_OFFLOAD_FILE_STORAGE_PATH");
    const std::string saved = previous == nullptr ? "" : previous;
    unsetenv("MOONCAKE_OFFLOAD_FILE_STORAGE_PATH");

    auto config = Parse(R"({"tiers": [{"type": "SSD", "capacity": 1048576}]})");
    EXPECT_FALSE(config.has_value());

    setenv("MOONCAKE_OFFLOAD_FILE_STORAGE_PATH", "/tmp/mooncake_p2p_cfg", 1);
    auto derived =
        Parse(R"({"tiers": [{"type": "SSD", "capacity": 1048576}]})");
    ASSERT_TRUE(derived.has_value()) << toString(derived.error());
    const auto& ssd = std::get<SSDBlockPoolConfig>(derived->tilers[0].pool);
    // Keep derived file names isolated from existing bucket files.
    EXPECT_NE(ssd.devices[0].file_path.find("mooncake_p2p_tier_"),
              std::string::npos);

    if (saved.empty()) {
        unsetenv("MOONCAKE_OFFLOAD_FILE_STORAGE_PATH");
    } else {
        setenv("MOONCAKE_OFFLOAD_FILE_STORAGE_PATH", saved.c_str(), 1);
    }
}

// ---------------------------------------------------------------------------
// Global defaults and per-tier overrides
// ---------------------------------------------------------------------------

TEST_F(DataManagerConfigTest, GlobalBlockIndexAndRegistryOverrides) {
    auto defaults =
        Parse(R"({"tiers": [{"type": "DRAM", "capacity": 1048576}]})");
    ASSERT_TRUE(defaults.has_value());
    EXPECT_EQ(defaults->stop_drain_timeout, std::chrono::milliseconds(5000));
    EXPECT_TRUE(defaults->register_tiers_with_transfer_engine);
    EXPECT_EQ(defaults->registry.shard_count, 64U);
    EXPECT_EQ(defaults->block_index.shard_count, 64U);
    EXPECT_EQ(defaults->block_index.type, "tinylfu_lru");
    EXPECT_EQ(defaults->block_index.max_victim_candidates, 256U);
    EXPECT_TRUE(defaults->allocation_failure.try_evict);
    EXPECT_EQ(defaults->allocation_failure.max_evict_rounds, 1U);

    auto tuned = Parse(R"({
        "tiers": [{"type": "DRAM", "capacity": 1048576}],
        "block_index": {"shard_count": 128, "max_load_factor": 0.5},
        "block_registry": {"shard_count": 32},
        "allocation_failure": {
            "try_evict": false, "max_evict_rounds": 3,
            "evict_timeout_ms": 25, "reclaim_margin_bytes": 4096
        }
    })");
    ASSERT_TRUE(tuned.has_value()) << toString(tuned.error());
    EXPECT_EQ(tuned->block_index.shard_count, 128U);
    EXPECT_FLOAT_EQ(tuned->block_index.max_load_factor, 0.5F);
    EXPECT_EQ(tuned->registry.shard_count, 32U);
    EXPECT_FALSE(tuned->allocation_failure.try_evict);
    EXPECT_EQ(tuned->allocation_failure.reclaim_margin_bytes, 4096U);
}

// A per-tier override replaces the global policy wholesale. There is
// deliberately no field-level merge: a half-inherited policy is very hard to
// reason about when you are looking at an eviction storm.
TEST_F(DataManagerConfigTest,
       PerTierAllocationFailureOverrideReplacesTheGlobalOne) {
    auto config = Parse(R"({
        "tiers": [
            {"type": "DRAM", "capacity": 1048576, "priority": 100},
            {"type": "DRAM", "capacity": 1048576, "priority": 50,
             "allocation_failure": {"try_evict": false}}
        ],
        "allocation_failure": {"try_evict": true,
                                      "max_evict_rounds": 2}
    })");
    ASSERT_TRUE(config.has_value()) << toString(config.error());
    EXPECT_FALSE(config->tilers[0].allocation_failure_override.has_value());
    ASSERT_TRUE(config->tilers[1].allocation_failure_override.has_value());
    EXPECT_FALSE(config->tilers[1].allocation_failure_override->try_evict);
    EXPECT_TRUE(config->allocation_failure.try_evict);
    EXPECT_EQ(config->allocation_failure.max_evict_rounds, 2U);
}

TEST_F(DataManagerConfigTest, InvalidShardCountsAndLoadFactorsAreRejected) {
    EXPECT_EQ(Parse(R"({
        "tiers": [{"type": "DRAM", "capacity": 1048576}],
        "block_registry": {"shard_count": 0}
    })")
                  .error(),
              ErrorCode::INVALID_PARAMS);

    EXPECT_EQ(Parse(R"({
        "tiers": [{"type": "DRAM", "capacity": 1048576}],
        "block_index": {"shard_count": 0}
    })")
                  .error(),
              ErrorCode::INVALID_PARAMS);

    EXPECT_EQ(Parse(R"({
        "tiers": [{"type": "DRAM", "capacity": 1048576}],
        "block_index": {"max_load_factor": 0.0}
    })")
                  .error(),
              ErrorCode::INVALID_PARAMS);

    EXPECT_EQ(Parse(R"({
        "tiers": [{"type": "DRAM", "capacity": 1048576}],
        "block_index": {"max_load_factor": 1.5}
    })")
                  .error(),
              ErrorCode::INVALID_PARAMS);
}

// ---------------------------------------------------------------------------
// Allocation-failure policy validation
// ---------------------------------------------------------------------------

TEST_F(DataManagerConfigTest, AllocationFailurePolicyBoundsAreEnforced) {
    AllocationFailurePolicyConfig policy;
    EXPECT_TRUE(ValidateAllocationFailurePolicy(policy).has_value());

    policy.max_evict_rounds = 0;
    EXPECT_EQ(ValidateAllocationFailurePolicy(policy).error(),
              ErrorCode::INVALID_PARAMS)
        << "try_evict with zero rounds would evict nothing and retry nothing";

    policy.max_evict_rounds = 1000;
    EXPECT_EQ(ValidateAllocationFailurePolicy(policy).error(),
              ErrorCode::INVALID_PARAMS)
        << "unbounded rounds turn an allocation failure into a latency cliff";

    policy.max_evict_rounds = 1;
    policy.evict_timeout = std::chrono::milliseconds(0);
    EXPECT_EQ(ValidateAllocationFailurePolicy(policy).error(),
              ErrorCode::INVALID_PARAMS);

    policy.evict_timeout = std::chrono::milliseconds(60000);
    EXPECT_EQ(ValidateAllocationFailurePolicy(policy).error(),
              ErrorCode::INVALID_PARAMS)
        << "a minute of synchronous reclaim on the request path is not a bound";

    // With eviction disabled the remaining fields are unused, so a stale value
    // there cannot change behaviour and must not fail startup.
    AllocationFailurePolicyConfig disabled;
    disabled.try_evict = false;
    disabled.max_evict_rounds = 0;
    disabled.evict_timeout = std::chrono::milliseconds(0);
    EXPECT_TRUE(ValidateAllocationFailurePolicy(disabled).has_value());
}

TEST_F(DataManagerConfigTest,
       BlockIndexConfigValidationMatchesTheDocumentedRange) {
    EXPECT_TRUE(ValidateBlockIndexConfig(BlockIndexConfig{}).has_value());
    EXPECT_TRUE(
        ValidateBlockIndexConfig(BlockIndexConfig{64, 1.0F}).has_value());
    EXPECT_EQ(ValidateBlockIndexConfig(BlockIndexConfig{0, 0.5F}).error(),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(ValidateBlockIndexConfig(BlockIndexConfig{64, -0.1F}).error(),
              ErrorCode::INVALID_PARAMS);
}

// ---------------------------------------------------------------------------
// Shutdown timeout from the tier file
// ---------------------------------------------------------------------------

// An unwaited handle makes the configured drain timeout observable.
TEST_F(DataManagerConfigTest, TheTierFileSetsTheStopDrainTimeout) {
    static constexpr const char* JSON = R"({
  "stop_drain_timeout_ms": 100,
  "tiers": [{"type": "DRAM", "capacity": 4194304, "priority": 10}]
})";

    auto options = Parse(JSON);
    ASSERT_TRUE(options);
    ASSERT_EQ(options->stop_drain_timeout, std::chrono::milliseconds(100));
    options->register_tiers_with_transfer_engine = false;
    // Keep Put deferred until Wait(), so its guard is still held at Stop().
    options->local_transfer.mode = LocalTransferMode::MEMCPY;
    options->local_transfer.local_io_worker_num = 0;
    options->local_transfer.te_async_poll_worker_num = 0;
    auto manager =
        DataManager::Create(*options, std::make_shared<TransferEngine>(), {});
    ASSERT_TRUE(manager.has_value()) << toString(manager.error());

    // An unwaited handle keeps one guard in flight, which is exactly the case
    // the timeout exists for: Stop() cannot wait for a caller that may never
    // call Wait().
    const std::string payload(1024, 'x');
    std::vector<Slice> slices{
        Slice{const_cast<char*>(payload.data()), payload.size()}};
    auto handle = manager.value()->Put("manager/stop", slices);
    ASSERT_TRUE(handle.has_value()) << toString(handle.error());

    const auto started = std::chrono::steady_clock::now();
    manager.value()->Stop();
    const auto elapsed = std::chrono::steady_clock::now() - started;

    EXPECT_LT(elapsed, std::chrono::seconds(2))
        << "Stop waited the built-in default, so the tier file's "
           "stop_drain_timeout_ms was ignored";

    auto cancelled = handle.value()->Wait();
    ASSERT_FALSE(cancelled.has_value());
    EXPECT_EQ(cancelled.error(), ErrorCode::SHUTTING_DOWN);

    // Ordered so the handle is released before the manager it points into.
    handle.value().reset();
    manager.value()->Destroy();
}

// ---------------------------------------------------------------------------
// The copy layer's own knobs
// ---------------------------------------------------------------------------

TEST(DataManagerOptionsTest, TheCopierBlockIsParsed) {
    auto config = Parse(R"({
  "copier": {"staging_buffer_bytes": "8MB", "copy_timeout_ms": 750},
  "tiers": [{"type": "DRAM", "capacity": 1048576, "priority": 10}]
})");
    ASSERT_TRUE(config.has_value()) << toString(config.error());
    EXPECT_EQ(config->copier.staging_buffer_bytes, 8ULL * 1024 * 1024);
    EXPECT_EQ(config->copier.copy_timeout, std::chrono::milliseconds(750));
}

TEST(DataManagerOptionsTest, TheCopierBlockHasWorkingDefaults) {
    auto config = Parse(R"({
  "tiers": [{"type": "DRAM", "capacity": 1048576, "priority": 10}]
})");
    ASSERT_TRUE(config.has_value());
    EXPECT_GT(config->copier.staging_buffer_bytes, 0U);
    // Unbounded by default: a background migration has nobody waiting on it,
    // and inventing a timeout would cancel work the caller never limited.
    EXPECT_EQ(config->copier.copy_timeout, std::chrono::milliseconds(0));
}

TEST(DataManagerOptionsTest, ANegativeCopyTimeoutIsRejected) {
    auto config = Parse(R"({
  "copier": {"copy_timeout_ms": -1},
  "tiers": [{"type": "DRAM", "capacity": 1048576, "priority": 10}]
})");
    ASSERT_FALSE(config.has_value());
    EXPECT_EQ(config.error(), ErrorCode::INVALID_PARAMS);
}

TEST(DataManagerOptionsTest, GlobalBlockIndexDefaultsIncludeTheOrdering) {
    auto config = Parse(R"({
  "block_index": {"type": "lru", "max_victim_candidates": 32},
  "tiers": [
    {"type": "DRAM", "capacity": 1048576, "priority": 10},
    {"type": "DRAM", "capacity": 1048576, "priority": 5}
  ]
})");
    ASSERT_TRUE(config) << toString(config.error());
    EXPECT_EQ(config->block_index.type, "lru");
    EXPECT_EQ(config->block_index.max_victim_candidates, 32u);
    ASSERT_EQ(config->tilers.size(), 2u);
    for (const auto& tiler : config->tilers) {
        EXPECT_FALSE(tiler.block_index_override.has_value());
    }
}

TEST(DataManagerOptionsTest, TierBlockIndexFieldsOverrideMergedGlobalDefaults) {
    auto config = Parse(R"({
  "block_index": {
    "type": "multi_lru", "shard_count": 32, "max_load_factor": 0.5,
    "max_victim_candidates": 17, "sketch_capacity": 2048,
    "band_warm_threshold": 4, "band_hot_threshold": 12,
    "band_veryhot_threshold": 24
  },
  "tiers": [
    {"type": "DRAM", "capacity": 1048576},
    {"type": "DRAM", "capacity": 1048576,
     "block_index": {"type": "lru", "max_victim_candidates": 8}},
    {"type": "DRAM", "capacity": 1048576,
     "block_index": {"shard_count": 8, "sketch_capacity": 4096}}
  ]
})");
    ASSERT_TRUE(config) << toString(config.error());
    ASSERT_EQ(config->tilers.size(), 3u);
    EXPECT_FALSE(config->tilers[0].block_index_override);
    ASSERT_TRUE(config->tilers[1].block_index_override);
    const auto& recency = *config->tilers[1].block_index_override;
    EXPECT_EQ(recency.type, "lru");
    EXPECT_EQ(recency.max_victim_candidates, 8u);
    EXPECT_EQ(recency.shard_count, 32u);
    EXPECT_FLOAT_EQ(recency.max_load_factor, 0.5F);
    EXPECT_EQ(recency.sketch_capacity, 2048u);
    EXPECT_EQ(recency.band_warm_threshold, 4u);
    EXPECT_EQ(recency.band_hot_threshold, 12u);
    EXPECT_EQ(recency.band_veryhot_threshold, 24u);
    ASSERT_TRUE(config->tilers[2].block_index_override);
    const auto& sharded = *config->tilers[2].block_index_override;
    EXPECT_EQ(sharded.type, "multi_lru");
    EXPECT_EQ(sharded.shard_count, 8u);
    EXPECT_EQ(sharded.sketch_capacity, 4096u);
    EXPECT_EQ(sharded.max_victim_candidates, 17u);
    EXPECT_EQ(sharded.band_hot_threshold, 12u);
    EXPECT_EQ(config->block_index.shard_count, 32u);
    EXPECT_EQ(config->block_index.sketch_capacity, 2048u);
}

TEST(DataManagerOptionsTest,
     InvalidBlockIndexFieldsAreRejectedGloballyAndPerTier) {
    for (const char* fields :
         {R"({"type": "random"})", R"({"shard_count": 0})",
          R"({"max_load_factor": 0})", R"({"max_load_factor": 1.5})",
          R"({"max_victim_candidates": 0})", R"({"band_warm_threshold": 12})",
          R"({"band_hot_threshold": 2})", R"({"band_veryhot_threshold": 8})"}) {
        const auto node = ParseJson(fields);
        Json::Value global = ParseJson(R"({
            "tiers": [{"type": "DRAM", "capacity": 1048576}]
        })");
        global["block_index"] = node;
        auto parsed = ParseDataManagerOptions(global);
        ASSERT_FALSE(parsed) << fields;
        EXPECT_EQ(parsed.error(), ErrorCode::INVALID_PARAMS);
        global.removeMember("block_index");
        global["tiers"][0]["block_index"] = node;
        parsed = ParseDataManagerOptions(global);
        ASSERT_FALSE(parsed) << fields;
        EXPECT_EQ(parsed.error(), ErrorCode::INVALID_PARAMS);
    }
}

TEST(DataManagerOptionsTest, MalformedBlockIndexObjectsAndFieldsAreRejected) {
    for (const char* text :
         {"null", "3", "true", R"("lru")", "[]",
          R"({"max_victim_candidates": "32"})", R"({"shard_count": -1})",
          R"({"shard_count": 1.5})", R"({"max_load_factor": "bad"})",
          R"({"type": 3})", R"({"type": null})", R"({"shard_count": null})",
          R"({"max_load_factor": null})", R"({"max_victim_candidates": null})",
          R"({"sketch_capacity": null})", R"({"band_warm_threshold": null})",
          R"({"band_hot_threshold": null})",
          R"({"band_veryhot_threshold": null})"}) {
        Json::Value config = ParseJson(R"({
            "tiers": [{"type": "DRAM", "capacity": 1048576}]
        })");
        const auto malformed = ParseJson(text);
        config["block_index"] = malformed;
        auto parsed = ParseDataManagerOptions(config);
        ASSERT_FALSE(parsed) << "global " << text;
        EXPECT_EQ(parsed.error(), ErrorCode::INVALID_PARAMS);
        config.removeMember("block_index");
        config["tiers"][0]["block_index"] = malformed;
        parsed = ParseDataManagerOptions(config);
        ASSERT_FALSE(parsed) << "tier " << text;
        EXPECT_EQ(parsed.error(), ErrorCode::INVALID_PARAMS);
    }
}

TEST_F(DataManagerConfigTest,
       BlockIndexValidationRejectsInvalidCppConfiguration) {
    for (const char* type : {"lru", "multi_lru", "tinylfu_lru"}) {
        BlockIndexConfig valid;
        valid.type = type;
        EXPECT_TRUE(ValidateBlockIndexConfig(valid));
        EXPECT_TRUE(CreateBlockIndex(valid, UUID{1, 2}, 1024));
    }
    std::vector<BlockIndexConfig> invalid(7);
    invalid[0].type = "arc";
    invalid[1].max_victim_candidates = 0;
    invalid[2].band_hot_threshold = 2;
    invalid[3].band_warm_threshold = 12;
    invalid[4].band_veryhot_threshold = 8;
    invalid[5].max_load_factor = std::numeric_limits<float>::quiet_NaN();
    invalid[6].max_load_factor = std::numeric_limits<float>::infinity();
    for (const auto& config : invalid) {
        auto validated = ValidateBlockIndexConfig(config);
        ASSERT_FALSE(validated);
        EXPECT_EQ(validated.error(), ErrorCode::INVALID_PARAMS);
        auto created = CreateBlockIndex(config, UUID{1, 2}, 1024);
        ASSERT_FALSE(created);
        EXPECT_EQ(created.error(), ErrorCode::INVALID_PARAMS);
    }
    EXPECT_FALSE(CreateBlockIndex(BlockIndexConfig{}, UUID{0, 0}, 1024));
}

TEST(DataManagerOptionsTest, HandBuiltTierBlockIndexOverridesAreValidated) {
    auto parsed = Parse(R"({
        "tiers": [{"type": "DRAM", "capacity": 1048576}]
    })");
    ASSERT_TRUE(parsed);
    parsed->block_index.type = "unknown";
    EXPECT_FALSE(ValidateDataManagerOptions(*parsed));
    parsed->block_index = BlockIndexConfig{};
    BlockIndexConfig invalid;
    invalid.max_victim_candidates = 0;
    parsed->tilers[0].block_index_override = invalid;
    EXPECT_FALSE(ValidateDataManagerOptions(*parsed));
    parsed->register_tiers_with_transfer_engine = false;
    DataManager manager(*parsed, std::make_shared<TransferEngine>(),
                        MetadataCallbacks{});
    auto initialized = manager.Init();
    ASSERT_FALSE(initialized);
    EXPECT_EQ(initialized.error(), ErrorCode::INVALID_PARAMS);
}

// ---------------------------------------------------------------------------
// Validation is not a property of the parser
// ---------------------------------------------------------------------------

// A configuration assembled in C++ used to reach Init completely unchecked --
// only the JSON path was validated. Every component test builds one that way,
// and so would any embedder, so a zero shard count became a division by zero
// at run time rather than a refusal at start-up.
TEST(DataManagerOptionsTest, InitRefusesAConfigTheParserWouldHaveRejected) {
    auto parsed = Parse(R"({
  "tiers": [{"type": "DRAM", "capacity": 4194304, "priority": 10}]
})");
    ASSERT_TRUE(parsed.has_value()) << toString(parsed.error());

    DataManagerOptions broken = parsed.value();
    broken.register_tiers_with_transfer_engine = false;
    broken.registry.shard_count = 0;  // never reachable from JSON
    ASSERT_FALSE(ValidateDataManagerOptions(broken).has_value());

    DataManager manager(broken, std::make_shared<TransferEngine>(),
                        MetadataCallbacks{});
    auto initialized = manager.Init();
    ASSERT_FALSE(initialized.has_value());
    EXPECT_EQ(initialized.error(), ErrorCode::INVALID_PARAMS);
}

// The same config without the corruption still starts, so the case above is
// about the check and not about the fixture being unbuildable.
TEST(DataManagerOptionsTest, AValidHandBuiltConfigStillStarts) {
    auto parsed = Parse(R"({
  "tiers": [{"type": "DRAM", "capacity": 4194304, "priority": 10}]
})");
    ASSERT_TRUE(parsed.has_value());
    DataManagerOptions config = parsed.value();
    config.register_tiers_with_transfer_engine = false;

    DataManager manager(config, std::make_shared<TransferEngine>(),
                        MetadataCallbacks{});
    EXPECT_TRUE(manager.Init().has_value());
    manager.Stop();
    manager.Destroy();
}

}  // namespace mooncake
