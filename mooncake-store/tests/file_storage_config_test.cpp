#include <glog/logging.h>
#include <gtest/gtest.h>

#include <cstdlib>
#include <filesystem>
#include <optional>
#include <string>

#include "config.h"
#include "storage_backend.h"

namespace mooncake {

namespace {

void SetEnv(const std::string& key, const std::string& value) {
    setenv(key.c_str(), value.c_str(), 1);
}

class ScopedEnvVar {
   public:
    explicit ScopedEnvVar(const char* name) : name_(name) {
        const char* value = std::getenv(name);
        if (value != nullptr) {
            original_ = value;
        }
        unsetenv(name);
    }

    ~ScopedEnvVar() {
        if (original_.has_value()) {
            setenv(name_.c_str(), original_->c_str(), 1);
        } else {
            unsetenv(name_.c_str());
        }
    }

    void Set(const char* value) { setenv(name_.c_str(), value, 1); }

   private:
    std::string name_;
    std::optional<std::string> original_;
};

struct FileStorageEnvironment {
    ScopedEnvVar storage_backend_descriptor{
        "MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR"};
    ScopedEnvVar storage_path{"MOONCAKE_OFFLOAD_FILE_STORAGE_PATH"};
    ScopedEnvVar local_buffer_size{"MOONCAKE_OFFLOAD_LOCAL_BUFFER_SIZE_BYTES"};
    ScopedEnvVar staging_use_hugepage{"MOONCAKE_OFFLOAD_STAGING_USE_HUGEPAGE"};
    ScopedEnvVar pinned_restore_arena_size{
        "MC_STORE_PINNED_RESTORE_ARENA_SIZE_BYTES"};
    ScopedEnvVar scanmeta_iterator_keys_limit{
        "MOONCAKE_OFFLOAD_SCANMETA_ITERATOR_KEYS_LIMIT"};
    ScopedEnvVar legacy_scanmeta_iterator_keys_limit{
        "MOONCAKE_SCANMETA_ITERATOR_KEYS_LIMIT"};
    ScopedEnvVar total_keys_limit{"MOONCAKE_OFFLOAD_TOTAL_KEYS_LIMIT"};
    ScopedEnvVar total_size_limit{"MOONCAKE_OFFLOAD_TOTAL_SIZE_LIMIT_BYTES"};
    ScopedEnvVar heartbeat_interval{
        "MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS"};
    ScopedEnvVar busy_poll_interval{"MOONCAKE_OFFLOAD_BUSY_POLL_INTERVAL_MS"};
    ScopedEnvVar client_buffer_gc_interval{
        "MOONCAKE_OFFLOAD_CLIENT_BUFFER_GC_INTERVAL_SECONDS"};
    ScopedEnvVar client_buffer_gc_ttl{
        "MOONCAKE_OFFLOAD_CLIENT_BUFFER_GC_TTL_MS"};
    ScopedEnvVar enable_disk_watermark_eviction{
        "MOONCAKE_OFFLOAD_ENABLE_DISK_WATERMARK_EVICTION"};
    ScopedEnvVar disk_eviction_high_watermark_ratio{
        "MOONCAKE_OFFLOAD_DISK_EVICTION_HIGH_WATERMARK_RATIO"};
    ScopedEnvVar legacy_disk_eviction_high_watermark_ratio{
        "MOONCAKE_DISK_EVICTION_HIGH_WATERMARK_RATIO"};
    ScopedEnvVar disk_eviction_low_watermark_ratio{
        "MOONCAKE_OFFLOAD_DISK_EVICTION_LOW_WATERMARK_RATIO"};
    ScopedEnvVar legacy_disk_eviction_low_watermark_ratio{
        "MOONCAKE_DISK_EVICTION_LOW_WATERMARK_RATIO"};
    ScopedEnvVar use_uring{"MOONCAKE_OFFLOAD_USE_URING"};
    ScopedEnvVar legacy_use_uring{"MOONCAKE_USE_URING"};
    ScopedEnvVar write_workers{"MOONCAKE_OFFLOAD_WRITE_WORKERS"};
    ScopedEnvVar local_streaming_read{"MOONCAKE_OFFLOAD_LOCAL_STREAMING_READ"};
    ScopedEnvVar stream_slot_bytes{"MOONCAKE_OFFLOAD_STREAM_SLOT_BYTES"};
    ScopedEnvVar stream_slots{"MOONCAKE_OFFLOAD_STREAM_SLOTS"};
    ScopedEnvVar stream_read_threads{"MOONCAKE_OFFLOAD_STREAM_READ_THREADS"};
    ScopedEnvVar stream_max_outstanding{
        "MOONCAKE_OFFLOAD_STREAM_MAX_OUTSTANDING"};
};

void ExpectDefaultFileStorageConfig(const FileStorageConfig& config) {
    EXPECT_EQ(config.storage_backend_type, StorageBackendType::kBucket);
    EXPECT_EQ(config.storage_filepath, "/data/file_storage");
    EXPECT_EQ(config.local_buffer_size, 1280 * 1024 * 1024);
    EXPECT_FALSE(config.staging_use_hugepage);
    EXPECT_EQ(config.pinned_restore_arena_size, 0);
    EXPECT_EQ(config.scanmeta_iterator_keys_limit, 20000);
    EXPECT_EQ(config.total_keys_limit, 10'000'000);
    EXPECT_EQ(config.total_size_limit, 2ULL * 1024 * 1024 * 1024 * 1024);
    EXPECT_EQ(config.heartbeat_interval_seconds, 10u);
    EXPECT_EQ(config.heartbeat_busy_poll_interval_ms, 100u);
    EXPECT_EQ(config.client_buffer_gc_interval_seconds, 1u);
    EXPECT_EQ(config.client_buffer_gc_ttl_ms, 5000u);
    EXPECT_FALSE(config.use_uring);
    EXPECT_EQ(config.offload_write_workers, 1u);
    EXPECT_FALSE(config.enable_dfs);
    EXPECT_TRUE(config.enable_disk_watermark_eviction);
    EXPECT_DOUBLE_EQ(config.disk_eviction_high_watermark_ratio, 0.90);
    EXPECT_DOUBLE_EQ(config.disk_eviction_low_watermark_ratio, 0.80);
    EXPECT_FALSE(config.streaming_read.enabled);
    EXPECT_EQ(config.streaming_read.slot_bytes, 1024u * 1024u);
    EXPECT_EQ(config.streaming_read.slots, 4u);
    EXPECT_EQ(config.streaming_read.read_workers, 4u);
    EXPECT_EQ(config.streaming_read.max_outstanding, 64u);
}

class FileStorageConfigTest : public ::testing::Test {
   protected:
    FileStorageEnvironment env;
    std::filesystem::path data_path;

    void SetUp() override {
        google::InitGoogleLogging("FileStorageConfigTest");
        FLAGS_logtostderr = true;
        data_path =
            std::filesystem::current_path() / "file_storage_config_data";
        std::filesystem::create_directories(data_path);
    }

    void TearDown() override {
        google::ShutdownGoogleLogging();
        std::error_code ec;
        std::filesystem::remove_all(data_path, ec);
    }
};

TEST_F(FileStorageConfigTest, DefaultValuesWhenNoEnvSet) {
    const auto config = FileStorageConfig::FromEnvironment();

    ExpectDefaultFileStorageConfig(config);
}

TEST_F(FileStorageConfigTest, FabricMemRoundsDefaultLocalBufferUpToOneGiB) {
    auto& fabric = globalConfig().ascend_use_fabric_mem;
    const bool previous = fabric;
    fabric = true;
    const auto config = FileStorageConfig::FromEnvironment();
    fabric = previous;

    // The ordinary default is 1280 MiB. The next 1GiB boundary is 2 GiB.
    EXPECT_EQ(config.local_buffer_size, int64_t{2} * 1024 * 1024 * 1024);
    EXPECT_EQ(config.local_buffer_size % (1024 * 1024 * 1024), 0);
}

TEST_F(FileStorageConfigTest, FabricMemKeepsAlignedLocalBuffer) {
    auto& fabric = globalConfig().ascend_use_fabric_mem;
    const bool previous = fabric;
    fabric = true;
    env.local_buffer_size.Set("1073741824");
    const auto config = FileStorageConfig::FromEnvironment();
    fabric = previous;

    EXPECT_EQ(config.local_buffer_size, 1073741824);
}

TEST_F(FileStorageConfigTest, FabricMemRoundsUnalignedLocalBufferUp) {
    auto& fabric = globalConfig().ascend_use_fabric_mem;
    const bool previous = fabric;
    fabric = true;
    env.local_buffer_size.Set("1342177280");
    const auto config = FileStorageConfig::FromEnvironment();
    fabric = previous;

    EXPECT_EQ(config.local_buffer_size, int64_t{2} * 1024 * 1024 * 1024);
}

TEST_F(FileStorageConfigTest, ReadsStagingUseHugepage) {
    for (const char* value : {"1", "true", "TRUE", "yes", "on"}) {
        env.staging_use_hugepage.Set(value);
        EXPECT_TRUE(FileStorageConfig::FromEnvironment().staging_use_hugepage)
            << value;
    }
    for (const char* value : {"0", "false", "no", "off"}) {
        env.staging_use_hugepage.Set(value);
        EXPECT_FALSE(FileStorageConfig::FromEnvironment().staging_use_hugepage)
            << value;
    }
}

TEST_F(FileStorageConfigTest, InvalidStagingUseHugepageIsIgnoredWithWarning) {
    env.staging_use_hugepage.Set("not-a-bool");

    ::testing::internal::CaptureStderr();
    const auto config = FileStorageConfig::FromEnvironment();
    const std::string logs = ::testing::internal::GetCapturedStderr();

    EXPECT_FALSE(config.staging_use_hugepage);
    EXPECT_NE(logs.find("Ignoring invalid "
                        "MOONCAKE_OFFLOAD_STAGING_USE_HUGEPAGE='not-a-bool'"),
              std::string::npos)
        << logs;
}

TEST_F(FileStorageConfigTest, ReadsValidValues) {
    env.storage_backend_descriptor.Set("distributed_storage_backend");
    env.storage_path.Set("/tmp/storage");
    env.local_buffer_size.Set("2147483648");
    env.pinned_restore_arena_size.Set("67108864");
    env.scanmeta_iterator_keys_limit.Set("12345");
    env.total_keys_limit.Set("5000000");
    env.total_size_limit.Set("1099511627776");
    env.heartbeat_interval.Set("5");
    env.busy_poll_interval.Set("250");
    env.client_buffer_gc_interval.Set("7");
    env.client_buffer_gc_ttl.Set("9000");
    env.enable_disk_watermark_eviction.Set("0");
    env.disk_eviction_high_watermark_ratio.Set("0.75");
    env.disk_eviction_low_watermark_ratio.Set("0.50");
    env.use_uring.Set("1");

    const auto config = FileStorageConfig::FromEnvironment();
    EXPECT_EQ(config.storage_backend_type, StorageBackendType::kDistributed);
    EXPECT_FALSE(config.enable_dfs);
    EXPECT_EQ(config.storage_filepath, "/tmp/storage");
    EXPECT_EQ(config.local_buffer_size, 2147483648);
    EXPECT_EQ(config.pinned_restore_arena_size, 64 * 1024 * 1024);
    EXPECT_EQ(config.scanmeta_iterator_keys_limit, 12345);
    EXPECT_EQ(config.total_keys_limit, 5000000);
    EXPECT_EQ(config.total_size_limit, 1099511627776);
    EXPECT_EQ(config.heartbeat_interval_seconds, 5u);
    EXPECT_EQ(config.heartbeat_busy_poll_interval_ms, 250u);
    EXPECT_EQ(config.client_buffer_gc_interval_seconds, 7u);
    EXPECT_EQ(config.client_buffer_gc_ttl_ms, 9000u);
    EXPECT_FALSE(config.enable_disk_watermark_eviction);
    EXPECT_DOUBLE_EQ(config.disk_eviction_high_watermark_ratio, 0.75);
    EXPECT_DOUBLE_EQ(config.disk_eviction_low_watermark_ratio, 0.50);
    EXPECT_TRUE(config.use_uring);
}

TEST_F(FileStorageConfigTest, PreservesAliasPrecedence) {
    env.legacy_scanmeta_iterator_keys_limit.Set("111");
    env.legacy_disk_eviction_high_watermark_ratio.Set("0.77");
    env.legacy_disk_eviction_low_watermark_ratio.Set("0.55");
    env.legacy_use_uring.Set("true");

    const auto fallback = FileStorageConfig::FromEnvironment();
    EXPECT_EQ(fallback.scanmeta_iterator_keys_limit, 111);
    EXPECT_DOUBLE_EQ(fallback.disk_eviction_high_watermark_ratio, 0.77);
    EXPECT_DOUBLE_EQ(fallback.disk_eviction_low_watermark_ratio, 0.55);
    EXPECT_TRUE(fallback.use_uring);

    env.scanmeta_iterator_keys_limit.Set("222");
    env.disk_eviction_high_watermark_ratio.Set("0.75");
    env.disk_eviction_low_watermark_ratio.Set("0.50");
    env.use_uring.Set("false");

    const auto preferred = FileStorageConfig::FromEnvironment();
    EXPECT_EQ(preferred.scanmeta_iterator_keys_limit, 222);
    EXPECT_DOUBLE_EQ(preferred.disk_eviction_high_watermark_ratio, 0.75);
    EXPECT_DOUBLE_EQ(preferred.disk_eviction_low_watermark_ratio, 0.50);
    EXPECT_FALSE(preferred.use_uring);
}

TEST_F(FileStorageConfigTest, PreservesEmptyPreferredAliasBehavior) {
    env.legacy_scanmeta_iterator_keys_limit.Set("111");
    env.legacy_disk_eviction_high_watermark_ratio.Set("0.77");
    env.legacy_disk_eviction_low_watermark_ratio.Set("0.55");
    env.legacy_use_uring.Set("true");
    env.scanmeta_iterator_keys_limit.Set("");
    env.disk_eviction_high_watermark_ratio.Set("");
    env.disk_eviction_low_watermark_ratio.Set("");
    env.use_uring.Set("");

    const auto config = FileStorageConfig::FromEnvironment();
    EXPECT_EQ(config.scanmeta_iterator_keys_limit, 111);
    EXPECT_DOUBLE_EQ(config.disk_eviction_high_watermark_ratio, 0.77);
    EXPECT_DOUBLE_EQ(config.disk_eviction_low_watermark_ratio, 0.55);
    EXPECT_FALSE(config.use_uring);
}

TEST_F(FileStorageConfigTest, PreservesInvalidPreferredAliasBehavior) {
    env.legacy_scanmeta_iterator_keys_limit.Set("111");
    env.legacy_disk_eviction_high_watermark_ratio.Set("0.77");
    env.legacy_disk_eviction_low_watermark_ratio.Set("0.55");
    env.legacy_use_uring.Set("true");
    env.scanmeta_iterator_keys_limit.Set("invalid");
    env.disk_eviction_high_watermark_ratio.Set("invalid");
    env.disk_eviction_low_watermark_ratio.Set("invalid");
    env.use_uring.Set("invalid");

    const auto config = FileStorageConfig::FromEnvironment();
    EXPECT_EQ(config.scanmeta_iterator_keys_limit, 111);
    EXPECT_DOUBLE_EQ(config.disk_eviction_high_watermark_ratio, 0.90);
    EXPECT_DOUBLE_EQ(config.disk_eviction_low_watermark_ratio, 0.80);
    EXPECT_FALSE(config.use_uring);
}

TEST_F(FileStorageConfigTest, InvalidValuesUseDefaultsAndPreserveDiagnostics) {
    env.local_buffer_size.Set("invalid");
    env.pinned_restore_arena_size.Set("invalid");
    env.scanmeta_iterator_keys_limit.Set("invalid");
    env.total_keys_limit.Set("invalid");
    env.total_size_limit.Set("invalid");
    env.heartbeat_interval.Set("invalid");
    env.busy_poll_interval.Set("invalid");
    env.client_buffer_gc_interval.Set("invalid");
    env.client_buffer_gc_ttl.Set("invalid");
    env.enable_disk_watermark_eviction.Set("invalid");
    env.disk_eviction_high_watermark_ratio.Set("0.75suffix");
    env.disk_eviction_low_watermark_ratio.Set("nan");
    env.use_uring.Set("invalid");

    ::testing::internal::CaptureStderr();
    const auto config = FileStorageConfig::FromEnvironment();
    const std::string logs = ::testing::internal::GetCapturedStderr();

    ExpectDefaultFileStorageConfig(config);
    for (const char* name : {
             "MOONCAKE_OFFLOAD_LOCAL_BUFFER_SIZE_BYTES",
             "MC_STORE_PINNED_RESTORE_ARENA_SIZE_BYTES",
             "MOONCAKE_OFFLOAD_SCANMETA_ITERATOR_KEYS_LIMIT",
             "MOONCAKE_OFFLOAD_TOTAL_KEYS_LIMIT",
             "MOONCAKE_OFFLOAD_TOTAL_SIZE_LIMIT_BYTES",
             "MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS",
             "MOONCAKE_OFFLOAD_BUSY_POLL_INTERVAL_MS",
             "MOONCAKE_OFFLOAD_CLIENT_BUFFER_GC_INTERVAL_SECONDS",
             "MOONCAKE_OFFLOAD_CLIENT_BUFFER_GC_TTL_MS",
         }) {
        EXPECT_NE(logs.find(name), std::string::npos) << name;
    }
    EXPECT_EQ(logs.find("MOONCAKE_OFFLOAD_ENABLE_DISK_WATERMARK_EVICTION"),
              std::string::npos);
    EXPECT_EQ(logs.find("MOONCAKE_OFFLOAD_DISK_EVICTION_HIGH_WATERMARK_RATIO"),
              std::string::npos);
    EXPECT_EQ(logs.find("MOONCAKE_OFFLOAD_DISK_EVICTION_LOW_WATERMARK_RATIO"),
              std::string::npos);
    EXPECT_EQ(logs.find("MOONCAKE_OFFLOAD_USE_URING"), std::string::npos);
}

TEST_F(FileStorageConfigTest, InvalidIntValueUsesDefault) {
    SetEnv("MOONCAKE_OFFLOAD_TOTAL_SIZE_LIMIT_BYTES", "sdfsdf");
    SetEnv("MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS", "-1");

    const auto config = FileStorageConfig::FromEnvironment();

    EXPECT_EQ(config.total_size_limit, 2ULL * 1024 * 1024 * 1024 * 1024);
    EXPECT_EQ(config.heartbeat_interval_seconds, 10u);
    EXPECT_DOUBLE_EQ(config.disk_eviction_high_watermark_ratio, 0.90);
    EXPECT_DOUBLE_EQ(config.disk_eviction_low_watermark_ratio, 0.80);
}

TEST_F(FileStorageConfigTest, OutOfRangeValueUsesDefault) {
    SetEnv("MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS", "4294967296");
    SetEnv("MOONCAKE_OFFLOAD_BUSY_POLL_INTERVAL_MS", "4294967296");
    const auto too_large = FileStorageConfig::FromEnvironment();
    EXPECT_EQ(too_large.heartbeat_interval_seconds, 10u);
    EXPECT_EQ(too_large.heartbeat_busy_poll_interval_ms, 100u);

    SetEnv("MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS", "-10");
    SetEnv("MOONCAKE_OFFLOAD_BUSY_POLL_INTERVAL_MS", "-10");
    const auto negative = FileStorageConfig::FromEnvironment();
    EXPECT_EQ(negative.heartbeat_interval_seconds, 10u);
    EXPECT_EQ(negative.heartbeat_busy_poll_interval_ms, 100u);

    SetEnv("MOONCAKE_OFFLOAD_BUSY_POLL_INTERVAL_MS", "0");
    const auto zero = FileStorageConfig::FromEnvironment();
    EXPECT_EQ(zero.heartbeat_busy_poll_interval_ms, 100u);
}

TEST_F(FileStorageConfigTest, ValidateRejectsZeroBusyPollInterval) {
    FileStorageConfig config;
    config.storage_filepath = data_path.string();
    config.heartbeat_busy_poll_interval_ms = 0;
    EXPECT_FALSE(config.Validate());
}

TEST_F(FileStorageConfigTest, ValidateSuccessWithValidConfig) {
    FileStorageConfig config;
    config.storage_filepath = data_path.string();
    config.total_keys_limit = 1000000;
    config.total_size_limit = 1073741824;
    config.heartbeat_interval_seconds = 5;

    EXPECT_TRUE(config.Validate());
}

TEST_F(FileStorageConfigTest, ValidateFailsOnInvalidStoragePath) {
    FileStorageConfig config;
    config.storage_filepath = "";
    EXPECT_FALSE(config.Validate());
    config.storage_filepath = "   ";
    EXPECT_FALSE(config.Validate());
    config.storage_filepath = "relative/path";
    EXPECT_FALSE(config.Validate());
    config.storage_filepath = "./data";
    EXPECT_FALSE(config.Validate());
    config.storage_filepath = "../data";
    EXPECT_FALSE(config.Validate());
    config.storage_filepath = "/valid/../invalid";
    EXPECT_FALSE(config.Validate());
    config.storage_filepath = "/path/./sub";
    EXPECT_FALSE(config.Validate());
    config.storage_filepath = "/tmp/this_directory_does_not_exist_12345";
    EXPECT_FALSE(config.Validate());
    config.storage_filepath = data_path.string();
    EXPECT_TRUE(config.Validate());
}

TEST_F(FileStorageConfigTest, ValidateFailsOnInvalidLimits) {
    FileStorageConfig config;
    config.storage_filepath = "/tmp";

    config.total_keys_limit = 0;
    EXPECT_FALSE(config.Validate());

    config.total_keys_limit = 1;
    config.total_size_limit = 0;
    EXPECT_FALSE(config.Validate());

    config.total_size_limit = 1;
    config.pinned_restore_arena_size = -1;
    EXPECT_FALSE(config.Validate());

    config.pinned_restore_arena_size = 0;
    config.heartbeat_interval_seconds = 0;
    EXPECT_FALSE(config.Validate());

    config.heartbeat_interval_seconds = 1;
    config.disk_eviction_low_watermark_ratio = 0.9;
    config.disk_eviction_high_watermark_ratio = 0.8;
    EXPECT_FALSE(config.Validate());

    config.disk_eviction_low_watermark_ratio = 0.0;
    config.disk_eviction_high_watermark_ratio = 0.8;
    EXPECT_FALSE(config.Validate());

    config.disk_eviction_low_watermark_ratio = 0.8;
    config.disk_eviction_high_watermark_ratio = 1.1;
    EXPECT_FALSE(config.Validate());
}

TEST_F(FileStorageConfigTest, StreamingReadEnvAndValidation) {
    env.storage_path.Set(data_path.c_str());
    env.local_buffer_size.Set("16777216");
    env.local_streaming_read.Set("true");
    env.stream_slot_bytes.Set("1048576");
    env.stream_slots.Set("4");
    env.stream_read_threads.Set("2");
    env.stream_max_outstanding.Set("16");

    auto config = FileStorageConfig::FromEnvironment();
    EXPECT_TRUE(config.streaming_read.enabled);
    EXPECT_EQ(config.streaming_read.slot_bytes, 1048576u);
    EXPECT_EQ(config.streaming_read.slots, 4u);
    EXPECT_EQ(config.streaming_read.read_workers, 2u);
    EXPECT_EQ(config.streaming_read.max_outstanding, 16u);
    EXPECT_TRUE(config.Validate());

    config.streaming_read.slots = 32;  // 32 * 1 MiB > 16 MiB arena
    EXPECT_FALSE(config.Validate());

    config.streaming_read.slots = 4;
    config.streaming_read.max_outstanding = 4;
    config.streaming_read.read_workers = 8;  // read_workers > max_outstanding
    EXPECT_FALSE(config.Validate());
    config.storage_backend_type = StorageBackendType::kFilePerKey;
    EXPECT_TRUE(config.Validate());  // non-bucket ignores streaming limits
    config.storage_backend_type = StorageBackendType::kBucket;
    config.streaming_read.read_workers = 2;
    config.streaming_read.max_outstanding = 16;

    // Minimal single-slot / single-reader configuration validates cleanly.
    {
        FileStorageConfig minimal;
        minimal.storage_filepath = data_path;
        minimal.local_buffer_size = 16 * 1024 * 1024;
        minimal.streaming_read.enabled = true;
        minimal.streaming_read.slots = 1;
        minimal.streaming_read.read_workers = 1;
        minimal.streaming_read.max_outstanding = 1;
        EXPECT_TRUE(minimal.Validate());

        // Exhaustive negative boundary checks for streaming_read knobs.
        auto bad = minimal;
        bad.local_buffer_size = 0;
        EXPECT_FALSE(bad.Validate());
        bad = minimal;
        bad.streaming_read.slot_bytes = 0;
        EXPECT_FALSE(bad.Validate());
        bad = minimal;
        bad.streaming_read.slot_bytes = 64ULL * 1024 * 1024 + 1;
        bad.local_buffer_size = 256ULL * 1024 * 1024;
        EXPECT_FALSE(bad.Validate());
        bad = minimal;
        bad.streaming_read.slots = 0;
        EXPECT_FALSE(bad.Validate());
        bad = minimal;
        bad.streaming_read.slots = 65;
        bad.streaming_read.max_outstanding = 128;
        bad.local_buffer_size = 256ULL * 1024 * 1024;
        EXPECT_FALSE(bad.Validate());
        bad = minimal;
        bad.streaming_read.read_workers = 0;
        EXPECT_FALSE(bad.Validate());
        bad = minimal;
        bad.streaming_read.max_outstanding = 0;
        EXPECT_FALSE(bad.Validate());
        bad = minimal;
        bad.streaming_read.max_chunks = 0;
        EXPECT_FALSE(bad.Validate());
        bad = minimal;
        bad.streaming_read.max_fragments = 0;
        EXPECT_FALSE(bad.Validate());
    }

    // Extreme inputs to OffsetAllocatorSlotBudget fail closed without UB.
    EXPECT_EQ(ssd_offload::OffsetAllocatorSlotBudget(0, 4096),
              (std::pair<uint64_t, uint64_t>{0, 0}));
    EXPECT_EQ(ssd_offload::OffsetAllocatorSlotBudget(4096, 0),
              (std::pair<uint64_t, uint64_t>{0, 0}));
    EXPECT_EQ(ssd_offload::OffsetAllocatorSlotBudget(
                  std::numeric_limits<size_t>::max(),
                  std::numeric_limits<uint64_t>::max()),
              (std::pair<uint64_t, uint64_t>{0, 0}));

    // OffsetAllocator rounds non-exact bin sizes up (1150976 -> 1179648) and
    // FileStorageConfig::Validate checks against local_buffer_size directly to
    // match RegisterLocalMemory().
    config.streaming_read.slots = 4;
    config.streaming_read.slot_bytes = 1150976;  // 1 MiB + 100 KiB
    config.local_buffer_size = 4 * 1150976;
    EXPECT_FALSE(config.Validate());
    config.local_buffer_size = 4 * 1179648 - 1024;
    EXPECT_FALSE(config.Validate());
    config.local_buffer_size = 4 * 1179648;
    EXPECT_TRUE(config.Validate());

    // Invalid streaming environment limits (including non-numeric, negative,
    // and >UINT32_MAX values) disable streaming_read gracefully instead of
    // keeping streaming enabled with defaults or failing whole-client setup.
    for (const char* bad_slots : {"32", "-1", "abc", "", "5000000000"}) {
        env.stream_slots.Set(bad_slots);
        auto fallback_cfg = FileStorageConfig::FromEnvironment();
        EXPECT_FALSE(fallback_cfg.streaming_read.enabled) << bad_slots;
        EXPECT_TRUE(fallback_cfg.Validate()) << bad_slots;
    }
    env.stream_slots.Set("4");
    env.local_streaming_read.Set("not_a_bool");
    EXPECT_FALSE(FileStorageConfig::FromEnvironment().streaming_read.enabled);
    env.local_streaming_read.Set("true");

    for (uint64_t arena : {4ULL * 1024 * 1024, 8ULL * 1024 * 1024 * 1024}) {
        auto allocator =
            mooncake::offset_allocator::OffsetAllocator::create(0, arena);
        for (size_t slot : {size_t{4096}, size_t{1048576}, size_t{1150976},
                            size_t{2097151}, size_t{64ULL * 1024 * 1024}}) {
            const auto [normalized, _] =
                ssd_offload::OffsetAllocatorSlotBudget(slot, arena);
            EXPECT_EQ(normalized, allocator->normalizedAllocationSize(slot))
                << "arena=" << arena << " slot=" << slot;
        }
    }
}

}  // namespace

TEST_F(FileStorageConfigTest, OffloadWriteWorkersValidateConfiguration) {
    for (const char* value : {"1", "2", "16"}) {
        env.write_workers.Set(value);
        auto config = FileStorageConfig::FromEnvironment();
        config.storage_filepath = data_path.string();
        EXPECT_EQ(config.offload_write_workers, std::stoul(value));
        EXPECT_TRUE(config.Validate());
    }
    for (const char* value :
         {"", "0", "17", "-1", "+2", " 2", "2 ", "2x", "4294967296"}) {
        env.write_workers.Set(value);
        auto config = FileStorageConfig::FromEnvironment();
        config.storage_filepath = data_path.string();
        EXPECT_FALSE(config.Validate()) << value;
    }
    FileStorageConfig config;
    config.storage_filepath = data_path.string();
    config.offload_write_workers = 2;
    ASSERT_TRUE(config.Validate());
    config.use_uring = true;
    EXPECT_TRUE(config.Validate());
    config.enable_dfs = true;
    EXPECT_FALSE(config.Validate());
    config.enable_dfs = false;
    config.storage_backend_type = StorageBackendType::kFilePerKey;
    EXPECT_FALSE(config.Validate());
    config.offload_write_workers = 1;
    EXPECT_TRUE(config.Validate());
}

}  // namespace mooncake
