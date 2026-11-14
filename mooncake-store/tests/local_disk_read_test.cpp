#include "file_storage.h"

#include <fcntl.h>
#include <gtest/gtest.h>
#include <unistd.h>
#include <sys/stat.h>
#include <filesystem>
#include <fstream>

namespace mooncake {

class LocalDiskReadTest : public ::testing::Test {
   protected:
    void SetUp() override {
        char path[] = "/tmp/mooncake-read-test-XXXXXX";
        ASSERT_NE(mkdtemp(path), nullptr);
        config_.storage_filepath = path;
        config_.storage_backend_type = StorageBackendType::kOffsetAllocator;
        config_.local_buffer_size = 1024 * 1024;
        config_.total_size_limit = 16 * 1024 * 1024;
        config_.total_keys_limit = 1024;
        storage_ =
            std::make_unique<FileStorage>(config_, nullptr, "test-owner");
        ASSERT_TRUE(backend().Init());
    }
    void TearDown() override {
        storage_.reset();
        std::filesystem::remove_all(config_.storage_filepath);
    }
    OffsetAllocatorStorageBackend& backend() {
        return *static_cast<OffsetAllocatorStorageBackend*>(
            storage_->storage_backend_.get());
    }
    void Put(const std::string& key, std::string& value) {
        auto result = backend().BatchOffload(
            {{key, {{value.data(), value.size()}}}}, nullptr);
        ASSERT_TRUE(result);
        ASSERT_EQ(*result, 1);
    }
    std::string ReadPinned(const LocalDiskReadLease& lease) {
        const auto& record = lease.records.front();
        int fd = open(backend().GetDataFilePath().c_str(), O_RDONLY);
        EXPECT_GE(fd, 0);
        std::string result(record.size, '\0');
        EXPECT_EQ(pread(fd, result.data(), result.size(),
                        record.offset + RecordHeader::ValueOffsetInRecord(
                                            record.key.size())),
                  static_cast<ssize_t>(result.size()));
        close(fd);
        return result;
    }
    FileStorageConfig config_;
    std::unique_ptr<FileStorage> storage_;
};

TEST_F(LocalDiskReadTest, PinSurvivesOverwriteUntilExplicitCompletion) {
    std::string old_value(16384, 'a'), new_value(16384, 'b');
    Put("key", old_value);
    auto lease = storage_->AcquireDiskRead({"key"}, {16384});
    ASSERT_TRUE(lease);
    EXPECT_EQ(lease->host_boot_id, LocalHostBootId());
    EXPECT_NE(lease->inode, 0);
    for (int i = 0; i < 8; ++i) Put("key", new_value);
    EXPECT_EQ(ReadPinned(*lease), old_value);
    auto current = storage_->AcquireDiskRead({"key"}, {16384});
    ASSERT_TRUE(current);
    EXPECT_NE(current->records.front().offset, lease->records.front().offset);
    EXPECT_EQ(ReadPinned(*current), new_value);
    EXPECT_TRUE(storage_->CompleteDiskRead(lease->id));
    EXPECT_FALSE(storage_->CompleteDiskRead(lease->id));
    EXPECT_TRUE(storage_->CompleteDiskRead(current->id));
}

TEST_F(LocalDiskReadTest, ResetRejectsStaleCompletion) {
    std::string value(4096, 'r');
    Put("key", value);
    auto lease = storage_->AcquireDiskRead({"key"}, {4096});
    ASSERT_TRUE(lease);
    backend().RemoveAll();
    Put("key", value);
    EXPECT_FALSE(storage_->CompleteDiskRead(lease->id));
    auto current = storage_->AcquireDiskRead({"key"}, {4096});
    ASSERT_TRUE(current);
    EXPECT_TRUE(storage_->CompleteDiskRead(current->id));
}

TEST_F(LocalDiskReadTest, PinRetainsBytesAfterEvictionAndLaterWrites) {
    auto config = config_;
    config.storage_filepath += "/eviction";
    config.total_size_limit = 256 * 1024;
    OffsetAllocatorBackendConfig eviction;
    eviction.eviction_policy = OffsetEvictionPolicy::FIFO;
    eviction.high_ratio = 0.5;
    eviction.low_ratio = 0.25;
    OffsetAllocatorStorageBackend disk(config, eviction);
    ASSERT_TRUE(disk.Init());
    std::string old_value(16384, 'a'), newer(16384, 'b');
    auto put = [&](const std::string& key, std::string& value) {
        return disk.BatchOffload(
            {{key, {{value.data(), value.size()}}}}, nullptr,
            [](const std::vector<std::string>&)
                -> tl::expected<void, ErrorCode> { return {}; });
    };
    ASSERT_TRUE(put("original", old_value));
    auto pin = disk.PinDiskRead({"original"}, {16384});
    ASSERT_TRUE(pin);
    for (int i = 0; i < 32; ++i)
        ASSERT_TRUE(put("new" + std::to_string(i), newer));
    auto exists = disk.IsExist("original");
    ASSERT_TRUE(exists);
    EXPECT_FALSE(*exists);
    int fd = open(disk.GetDataFilePath().c_str(), O_RDONLY);
    ASSERT_GE(fd, 0);
    const auto& record = pin->descriptor.records.front();
    std::string actual(16384, '\0');
    EXPECT_EQ(pread(fd, actual.data(), actual.size(),
                    record.offset +
                        RecordHeader::ValueOffsetInRecord(record.key.size())),
              static_cast<ssize_t>(actual.size()));
    close(fd);
    EXPECT_EQ(actual, old_value);
}

TEST_F(LocalDiskReadTest, RestartRejectsOldReadId) {
    std::string value(4096, 'r');
    Put("key", value);
    auto lease = storage_->AcquireDiskRead({"key"}, {4096});
    ASSERT_TRUE(lease);
    storage_.reset();
    storage_ = std::make_unique<FileStorage>(config_, nullptr, "test-owner");
    ASSERT_TRUE(backend().Init());
    EXPECT_FALSE(storage_->CompleteDiskRead(lease->id));
}

TEST_F(LocalDiskReadTest, LimitsAndInputValidation) {
    std::string value(4096, 'x');
    Put("key", value);
    storage_->config_.gds_read_max_leases = 1;
    auto first = storage_->AcquireDiskRead({"key"}, {4096});
    ASSERT_TRUE(first);
    EXPECT_FALSE(storage_->AcquireDiskRead({"key"}, {4096}));
    EXPECT_TRUE(storage_->CompleteDiskRead(first->id));
    EXPECT_FALSE(storage_->AcquireDiskRead({}, {}));
    EXPECT_FALSE(storage_->AcquireDiskRead({"key"}, {}));
    EXPECT_FALSE(storage_->AcquireDiskRead({"key"}, {-1}));
    EXPECT_FALSE(storage_->AcquireDiskRead({"key"}, {4095}));
    EXPECT_FALSE(storage_->AcquireDiskRead({"missing"}, {4096}));
    storage_->config_.gds_read_max_pinned_bytes = 4096;
    EXPECT_FALSE(
        storage_->AcquireDiskRead({"key"}, {4096}));  // includes header
    storage_->config_.gds_read_max_pinned_bytes = 8192;
    auto next = storage_->AcquireDiskRead({"key"}, {4096});
    ASSERT_TRUE(next);
    EXPECT_TRUE(storage_->CompleteDiskRead(next->id));
}

TEST_F(LocalDiskReadTest, CpuWriterKeepsCrcAndRejectsGpuWriteReservation) {
    std::string value(4096, 'x');
    Put("key", value);
    auto lease = storage_->AcquireDiskRead({"key"}, {4096});
    ASSERT_TRUE(lease);
    int fd = open(backend().GetDataFilePath().c_str(), O_RDONLY);
    ASSERT_GE(fd, 0);
    char bytes[RecordHeader::SIZE];
    ASSERT_EQ(pread(fd, bytes, sizeof(bytes), lease->records.front().offset),
              sizeof(bytes));
    close(fd);
    auto header = RecordHeader::ReadFrom(bytes);
    EXPECT_EQ(header.flags, RecordHeader::kFlagHasCrc);
    EXPECT_NE(header.crc32, 0);
    auto reserve = storage_->BatchReserveOffloadSpace({"gpu-key"}, {4096});
    ASSERT_FALSE(reserve);
    EXPECT_EQ(reserve.error(), ErrorCode::GDS_NOT_AVAILABLE);
    EXPECT_TRUE(storage_->CompleteDiskRead(lease->id));
}

TEST_F(LocalDiskReadTest, ReaderInitAndResetPreserveOwnerFiles) {
    std::string value(4096, 'p');
    Put("key", value);
    std::ofstream(config_.storage_filepath + "/kv_cache.meta") << "sentinel";
    auto read_config = config_;
    read_config.gds_client_only = true;
    // No GPU required: failed/unavailable GDS initialization must also be safe.
    read_config.enable_gds = false;
    OffsetAllocatorStorageBackend reader(read_config);
    ASSERT_TRUE(reader.Init());
    reader.RemoveAll();
    std::ifstream metadata(config_.storage_filepath + "/kv_cache.meta");
    std::string marker;
    metadata >> marker;
    EXPECT_EQ(marker, "sentinel");
    auto lease = storage_->AcquireDiskRead({"key"}, {4096});
    ASSERT_TRUE(lease);
    EXPECT_EQ(ReadPinned(*lease), value);
    EXPECT_TRUE(storage_->CompleteDiskRead(lease->id));
}

TEST_F(LocalDiskReadTest, ReadOnlyRequesterDoesNotNeedDirectoryWriteAccess) {
    auto reader_config = config_;
    reader_config.gds_client_only = true;
    reader_config.enable_gds_write = false;
    ASSERT_EQ(chmod(config_.storage_filepath.c_str(), 0500), 0);
    EXPECT_TRUE(reader_config.Validate());
    if (geteuid() != 0) {
        EXPECT_FALSE(config_.Validate());
    }
    EXPECT_EQ(chmod(config_.storage_filepath.c_str(), 0700), 0);
}

TEST(GdsReadConfigTest, ReadWriteSwitchesAreIndependent) {
    const std::vector<std::string> names = {"MOONCAKE_ENABLE_GDS",
                                            "MOONCAKE_ENABLE_GDS_READ",
                                            "MOONCAKE_ENABLE_GDS_WRITE"};
    struct Restore {
        std::vector<std::pair<std::string, std::optional<std::string>>> values;
        ~Restore() {
            for (const auto& [name, value] : values) {
                if (value)
                    setenv(name.c_str(), value->c_str(), 1);
                else
                    unsetenv(name.c_str());
            }
        }
    } restore;
    for (const auto& name : names) {
        const char* value = getenv(name.c_str());
        restore.values.emplace_back(
            name,
            value ? std::make_optional<std::string>(value) : std::nullopt);
        unsetenv(name.c_str());
    }
    EXPECT_FALSE(FileStorageConfig::FromEnvironment().enable_gds);
    setenv(names[0].c_str(), "1", 1);
    auto config = FileStorageConfig::FromEnvironment();
    EXPECT_TRUE(config.enable_gds_read);
    EXPECT_FALSE(config.enable_gds_write);
    setenv(names[1].c_str(), "0", 1);
    EXPECT_FALSE(FileStorageConfig::FromEnvironment().enable_gds);
    setenv(names[2].c_str(), "1", 1);
    config = FileStorageConfig::FromEnvironment();
    EXPECT_FALSE(config.enable_gds_read);
    EXPECT_TRUE(config.enable_gds_write);
    EXPECT_TRUE(config.enable_gds);
}

}  // namespace mooncake
