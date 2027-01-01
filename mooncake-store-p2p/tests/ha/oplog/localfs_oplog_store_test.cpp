#include <gtest/gtest.h>
#include <glog/logging.h>
#include <filesystem>
#include <fstream>

#include "ha/oplog/localfs_oplog_store.h"
#include "ha/oplog/oplog_store_factory.h"

namespace fs = std::filesystem;

namespace mooncake {
namespace {

class LocalFsOpLogStoreTest : public ::testing::Test {
   protected:
    void SetUp() override {
        test_dir_ = "/tmp/localfs_oplog_test_" + std::to_string(::getpid()) +
                    "_" + std::to_string(test_counter_++);
        fs::create_directories(test_dir_);
        cluster_id_ = "test_cluster";
    }

    void TearDown() override { fs::remove_all(test_dir_); }

    std::unique_ptr<LocalFsOpLogStore> create_writer_() {
        auto store = std::make_unique<LocalFsOpLogStore>(
            cluster_id_, test_dir_, /*enable_batch_write=*/true);
        EXPECT_EQ(ErrorCode::OK, store->init());
        return store;
    }

    std::unique_ptr<LocalFsOpLogStore> create_reader_() {
        auto store = std::make_unique<LocalFsOpLogStore>(
            cluster_id_, test_dir_, /*enable_batch_write=*/false);
        EXPECT_EQ(ErrorCode::OK, store->init());
        return store;
    }

    OpLogEntry make_entry_(uint64_t seq_id,
                           const std::string& key = "test_key") {
        OpLogEntry entry;
        entry.sequence_id = seq_id;
        entry.op_type = OpType::PUT_END;
        entry.object_key = key;
        entry.payload = "payload_" + std::to_string(seq_id);
        return entry;
    }

    std::string test_dir_;
    std::string cluster_id_;
    static inline int test_counter_ = 0;
};

// --- Init tests ---

TEST_F(LocalFsOpLogStoreTest, InitCreatesDirectoryStructure) {
    auto store = create_writer_();
    EXPECT_TRUE(fs::exists(test_dir_ + "/" + cluster_id_ + "/segments"));
    // snapshots dir is created lazily on first RecordSnapshotSequenceId
    EXPECT_FALSE(fs::exists(test_dir_ + "/" + cluster_id_ + "/snapshots"));
    EXPECT_TRUE(fs::exists(test_dir_ + "/" + cluster_id_ + "/latest"));
}

TEST_F(LocalFsOpLogStoreTest, InitWriterCreatesLatestFile) {
    auto store = create_writer_();
    std::string latest_path = test_dir_ + "/" + cluster_id_ + "/latest";
    std::ifstream f(latest_path);
    std::string content;
    f >> content;
    EXPECT_EQ("0", content);
}

TEST_F(LocalFsOpLogStoreTest, InitReaderDoesNotCreateLatestFile) {
    // Remove the test dir so Init starts fresh
    fs::remove_all(test_dir_);
    fs::create_directories(test_dir_);
    auto store = std::make_unique<LocalFsOpLogStore>(
        cluster_id_, test_dir_, /*enable_batch_write=*/false);
    EXPECT_EQ(ErrorCode::OK, store->init());
    // Reader should create dirs but NOT create latest file
    EXPECT_TRUE(fs::exists(test_dir_ + "/" + cluster_id_ + "/segments"));
    EXPECT_FALSE(fs::exists(test_dir_ + "/" + cluster_id_ + "/latest"));
}

TEST_F(LocalFsOpLogStoreTest, InitCleansTmpFiles) {
    // Create directory structure manually
    std::string seg_dir = test_dir_ + "/" + cluster_id_ + "/segments";
    fs::create_directories(seg_dir);
    // Create a stale .tmp file
    std::ofstream(seg_dir +
                  "/seg_00000000000000000001_00000000000000000010.tmp")
        << "stale data";
    EXPECT_TRUE(fs::exists(
        seg_dir + "/seg_00000000000000000001_00000000000000000010.tmp"));

    auto store = create_writer_();
    EXPECT_FALSE(fs::exists(
        seg_dir + "/seg_00000000000000000001_00000000000000000010.tmp"));
}

// --- Write tests ---

TEST_F(LocalFsOpLogStoreTest, WriteSyncEntry) {
    auto store = create_writer_();
    auto entry = make_entry_(1);
    EXPECT_EQ(ErrorCode::OK, store->write_op_log(entry, /*sync=*/true));

    // Verify it was flushed to a segment file
    auto segments_path = test_dir_ + "/" + cluster_id_ + "/segments";
    int file_count = 0;
    for (auto& p : fs::directory_iterator(segments_path)) {
        if (p.path().extension() != ".tmp") file_count++;
    }
    EXPECT_GE(file_count, 1);
}

TEST_F(LocalFsOpLogStoreTest, WriteAsyncBatchFlush) {
    auto store = create_writer_();
    // Write several async entries
    for (uint64_t i = 1; i <= 5; i++) {
        EXPECT_EQ(ErrorCode::OK,
                  store->write_op_log(make_entry_(i), /*sync=*/false));
    }
    // Force flush by writing a sync entry
    EXPECT_EQ(ErrorCode::OK,
              store->write_op_log(make_entry_(6), /*sync=*/true));

    // All entries should be readable
    OpLogEntry read_entry;
    for (uint64_t i = 1; i <= 6; i++) {
        EXPECT_EQ(ErrorCode::OK, store->read_op_log(i, read_entry));
        EXPECT_EQ(i, read_entry.sequence_id);
    }
}

TEST_F(LocalFsOpLogStoreTest, WriteReaderReturnsError) {
    auto store = create_reader_();
    auto entry = make_entry_(1);
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, store->write_op_log(entry, true));
}

TEST_F(LocalFsOpLogStoreTest, WriteUpdatesLatestFile) {
    auto store = create_writer_();
    for (uint64_t i = 1; i <= 3; i++) {
        store->write_op_log(make_entry_(i), /*sync=*/false);
    }
    store->write_op_log(make_entry_(4), /*sync=*/true);

    uint64_t latest = 0;
    EXPECT_EQ(ErrorCode::OK, store->get_latest_sequence_id(latest));
    EXPECT_EQ(4, latest);
}

TEST_F(LocalFsOpLogStoreTest, WriteOutOfOrderBatchStillReadableBySequenceId) {
    auto store = create_writer_();

    EXPECT_EQ(ErrorCode::OK,
              store->write_op_log(make_entry_(2), /*sync=*/false));
    EXPECT_EQ(ErrorCode::OK,
              store->write_op_log(make_entry_(1), /*sync=*/true));

    OpLogEntry entry1;
    OpLogEntry entry2;
    EXPECT_EQ(ErrorCode::OK, store->read_op_log(1, entry1));
    EXPECT_EQ(ErrorCode::OK, store->read_op_log(2, entry2));
    EXPECT_EQ(1u, entry1.sequence_id);
    EXPECT_EQ(2u, entry2.sequence_id);

    std::vector<OpLogEntry> entries;
    EXPECT_EQ(ErrorCode::OK, store->read_op_log_since(0, 10, entries));
    ASSERT_EQ(2u, entries.size());
    EXPECT_EQ(1u, entries[0].sequence_id);
    EXPECT_EQ(2u, entries[1].sequence_id);
}

TEST_F(LocalFsOpLogStoreTest,
       RewritePersistedSequenceWithDifferentPayloadFails) {
    auto store = create_writer_();
    auto entry = make_entry_(1);
    ASSERT_EQ(ErrorCode::OK, store->write_op_log(entry, /*sync=*/true));

    auto conflicting = entry;
    conflicting.payload = "different_payload";
    EXPECT_NE(ErrorCode::OK, store->write_op_log(conflicting, /*sync=*/true));

    OpLogEntry persisted;
    ASSERT_EQ(ErrorCode::OK, store->read_op_log(1, persisted));
    EXPECT_EQ(entry.payload, persisted.payload);
}

TEST_F(LocalFsOpLogStoreTest,
       RewritePersistedSequenceAfterRestartWithDifferentPayloadFails) {
    {
        auto store = create_writer_();
        auto entry = make_entry_(1);
        ASSERT_EQ(ErrorCode::OK, store->write_op_log(entry, /*sync=*/true));
    }

    auto reopened = create_writer_();
    auto conflicting = make_entry_(1);
    conflicting.payload = "payload_after_restart_conflict";
    EXPECT_NE(ErrorCode::OK,
              reopened->write_op_log(conflicting, /*sync=*/true));

    OpLogEntry persisted;
    ASSERT_EQ(ErrorCode::OK, reopened->read_op_log(1, persisted));
    EXPECT_EQ("payload_1", persisted.payload);
}

// --- Read tests ---

TEST_F(LocalFsOpLogStoreTest, ReadOpLogSingleEntry) {
    auto store = create_writer_();
    store->write_op_log(make_entry_(1), true);

    OpLogEntry entry;
    EXPECT_EQ(ErrorCode::OK, store->read_op_log(1, entry));
    EXPECT_EQ(1, entry.sequence_id);
    EXPECT_EQ("test_key", entry.object_key);
}

TEST_F(LocalFsOpLogStoreTest, ReadOpLogNotFound) {
    auto store = create_writer_();
    OpLogEntry entry;
    EXPECT_EQ(ErrorCode::OPLOG_ENTRY_NOT_FOUND, store->read_op_log(999, entry));
}

TEST_F(LocalFsOpLogStoreTest, ReadOpLogSinceBasic) {
    auto store = create_writer_();
    for (uint64_t i = 1; i <= 10; i++) {
        store->write_op_log(make_entry_(i), /*sync=*/(i == 10));
    }

    std::vector<OpLogEntry> entries;
    EXPECT_EQ(ErrorCode::OK, store->read_op_log_since(0, 100, entries));
    EXPECT_EQ(10, entries.size());
    EXPECT_EQ(1, entries.front().sequence_id);
    EXPECT_EQ(10, entries.back().sequence_id);
}

TEST_F(LocalFsOpLogStoreTest, ReadOpLogSinceWithOffset) {
    auto store = create_writer_();
    for (uint64_t i = 1; i <= 10; i++) {
        store->write_op_log(make_entry_(i), /*sync=*/(i == 10));
    }

    std::vector<OpLogEntry> entries;
    EXPECT_EQ(ErrorCode::OK, store->read_op_log_since(5, 100, entries));
    EXPECT_EQ(5, entries.size());
    EXPECT_EQ(6, entries.front().sequence_id);
}

TEST_F(LocalFsOpLogStoreTest, ReadOpLogSinceWithLimit) {
    auto store = create_writer_();
    for (uint64_t i = 1; i <= 10; i++) {
        store->write_op_log(make_entry_(i), /*sync=*/(i == 10));
    }

    std::vector<OpLogEntry> entries;
    EXPECT_EQ(ErrorCode::OK, store->read_op_log_since(0, 3, entries));
    EXPECT_EQ(3, entries.size());
}

TEST_F(LocalFsOpLogStoreTest, ReadOpLogSinceAcrossSegments) {
    auto store = create_writer_();
    // Write entries with sync=true to force separate segments
    for (uint64_t i = 1; i <= 3; i++) {
        store->write_op_log(make_entry_(i), /*sync=*/true);
    }

    std::vector<OpLogEntry> entries;
    EXPECT_EQ(ErrorCode::OK, store->read_op_log_since(0, 100, entries));
    EXPECT_EQ(3, entries.size());
}

TEST_F(LocalFsOpLogStoreTest, GetLatestSequenceIdFirstBoot) {
    auto store = create_writer_();
    uint64_t seq = 999;
    EXPECT_EQ(ErrorCode::OK, store->get_latest_sequence_id(seq));
    EXPECT_EQ(0, seq);
}

TEST_F(LocalFsOpLogStoreTest, GetMaxSequenceIdEmpty) {
    auto store = create_writer_();
    uint64_t seq = 0;
    EXPECT_EQ(ErrorCode::OPLOG_ENTRY_NOT_FOUND,
              store->get_max_sequence_id(seq));
}

TEST_F(LocalFsOpLogStoreTest, GetMaxSequenceIdAfterWrite) {
    auto store = create_writer_();
    for (uint64_t i = 1; i <= 5; i++) {
        store->write_op_log(make_entry_(i), /*sync=*/(i == 5));
    }
    uint64_t seq = 0;
    EXPECT_EQ(ErrorCode::OK, store->get_max_sequence_id(seq));
    EXPECT_EQ(5, seq);
}

// --- Corrupted segment file tests ---

TEST_F(LocalFsOpLogStoreTest, ReadCorruptedSegmentBadMagic) {
    auto store = create_writer_();
    store->write_op_log(make_entry_(1), /*sync=*/true);

    // Corrupt the segment file by overwriting magic bytes
    auto seg_dir = test_dir_ + "/" + cluster_id_ + "/segments";
    for (auto& p : fs::directory_iterator(seg_dir)) {
        if (p.path().extension() != ".tmp") {
            std::fstream f(p.path(),
                           std::ios::in | std::ios::out | std::ios::binary);
            f.write("XXXX", 4);  // corrupt magic
            f.close();
            break;
        }
    }

    OpLogEntry entry;
    EXPECT_EQ(ErrorCode::INTERNAL_ERROR, store->read_op_log(1, entry));
}

TEST_F(LocalFsOpLogStoreTest, ReadCorruptedSegmentWrongVersion) {
    auto store = create_writer_();
    store->write_op_log(make_entry_(1), /*sync=*/true);

    auto seg_dir = test_dir_ + "/" + cluster_id_ + "/segments";
    for (auto& p : fs::directory_iterator(seg_dir)) {
        if (p.path().extension() != ".tmp") {
            std::fstream f(p.path(),
                           std::ios::in | std::ios::out | std::ios::binary);
            f.seekp(4);  // skip magic, write bad version
            uint32_t bad_version = 99;
            f.write(reinterpret_cast<const char*>(&bad_version),
                    sizeof(bad_version));
            f.close();
            break;
        }
    }

    OpLogEntry entry;
    EXPECT_EQ(ErrorCode::INTERNAL_ERROR, store->read_op_log(1, entry));
}

TEST_F(LocalFsOpLogStoreTest, ReadCorruptedSegmentTruncated) {
    auto store = create_writer_();
    store->write_op_log(make_entry_(1), /*sync=*/true);

    auto seg_dir = test_dir_ + "/" + cluster_id_ + "/segments";
    for (auto& p : fs::directory_iterator(seg_dir)) {
        if (p.path().extension() != ".tmp") {
            // Truncate to just 16 bytes (less than header size)
            fs::resize_file(p.path(), 16);
            break;
        }
    }

    OpLogEntry entry;
    EXPECT_EQ(ErrorCode::INTERNAL_ERROR, store->read_op_log(1, entry));
}

// --- Snapshot tests ---

TEST_F(LocalFsOpLogStoreTest, SnapshotRecordAndGet) {
    auto store = create_writer_();
    EXPECT_EQ(ErrorCode::OK, store->record_snapshot_sequence_id("snap1", 42));

    uint64_t seq = 0;
    EXPECT_EQ(ErrorCode::OK, store->get_snapshot_sequence_id("snap1", seq));
    EXPECT_EQ(42, seq);
}

TEST_F(LocalFsOpLogStoreTest, SnapshotNotFound) {
    auto store = create_writer_();
    uint64_t seq = 0;
    EXPECT_NE(ErrorCode::OK,
              store->get_snapshot_sequence_id("nonexistent", seq));
}

TEST_F(LocalFsOpLogStoreTest, SnapshotIdValidation) {
    auto store = create_writer_();
    EXPECT_EQ(ErrorCode::INVALID_PARAMS,
              store->record_snapshot_sequence_id("../escape", 1));
    EXPECT_EQ(ErrorCode::INVALID_PARAMS,
              store->record_snapshot_sequence_id("path/slash", 1));
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, store->record_snapshot_sequence_id(
                                             std::string("null\0byte", 9), 1));
}

// --- Cleanup tests ---

TEST_F(LocalFsOpLogStoreTest, CleanupRemovesOldSegments) {
    auto store = create_writer_();
    // Write entries in separate segments (sync=true each time)
    for (uint64_t i = 1; i <= 5; i++) {
        store->write_op_log(make_entry_(i), /*sync=*/true);
    }

    // Count segments before cleanup
    auto seg_dir = test_dir_ + "/" + cluster_id_ + "/segments";
    int before_count = 0;
    for (auto& p : fs::directory_iterator(seg_dir)) {
        (void)p;
        before_count++;
    }
    EXPECT_EQ(5, before_count);

    // Cleanup entries before seq 4 (should remove segments with max_seq < 4)
    EXPECT_EQ(ErrorCode::OK, store->cleanup_op_log_before(4));

    // Entries 4 and 5 should still be readable
    OpLogEntry entry;
    EXPECT_EQ(ErrorCode::OK, store->read_op_log(4, entry));
    EXPECT_EQ(ErrorCode::OK, store->read_op_log(5, entry));
}

TEST_F(LocalFsOpLogStoreTest, CleanupEmptyDir) {
    auto store = create_writer_();
    EXPECT_EQ(ErrorCode::OK, store->cleanup_op_log_before(100));
}

// --- ChangeNotifier tests ---

TEST_F(LocalFsOpLogStoreTest, ChangeNotifierBasic) {
    auto writer = create_writer_();
    auto reader = create_reader_();

    auto notifier = reader->create_change_notifier(cluster_id_);
    ASSERT_NE(nullptr, notifier);

    std::vector<OpLogEntry> received;
    std::mutex received_mutex;
    std::condition_variable received_cv;

    auto on_entry = [&](const OpLogEntry& entry) {
        std::lock_guard<std::mutex> lock(received_mutex);
        received.push_back(entry);
        received_cv.notify_one();
    };
    auto on_error = [](ErrorCode) {};

    EXPECT_EQ(ErrorCode::OK, notifier->start(0, on_entry, on_error));
    EXPECT_TRUE(notifier->is_healthy());

    // Write an entry from writer
    writer->write_op_log(make_entry_(1), /*sync=*/true);

    // Wait for notifier to deliver it (with timeout)
    {
        std::unique_lock<std::mutex> lock(received_mutex);
        EXPECT_TRUE(received_cv.wait_for(lock, std::chrono::seconds(5),
                                         [&] { return received.size() >= 1; }));
    }
    EXPECT_EQ(1, received.size());
    EXPECT_EQ(1, received[0].sequence_id);

    notifier->stop();
}

TEST_F(LocalFsOpLogStoreTest, ChangeNotifierCatchUp) {
    auto writer = create_writer_();
    // Write entries BEFORE starting notifier
    for (uint64_t i = 1; i <= 5; i++) {
        writer->write_op_log(make_entry_(i), /*sync=*/(i == 5));
    }

    auto reader = create_reader_();
    auto notifier = reader->create_change_notifier(cluster_id_);
    ASSERT_NE(nullptr, notifier);

    std::vector<OpLogEntry> received;
    std::mutex received_mutex;
    std::condition_variable received_cv;

    auto on_entry = [&](const OpLogEntry& entry) {
        std::lock_guard<std::mutex> lock(received_mutex);
        received.push_back(entry);
        received_cv.notify_one();
    };
    auto on_error = [](ErrorCode) {};

    // Start from 0 should catch up with existing entries
    EXPECT_EQ(ErrorCode::OK, notifier->start(0, on_entry, on_error));

    {
        std::unique_lock<std::mutex> lock(received_mutex);
        EXPECT_TRUE(received_cv.wait_for(lock, std::chrono::seconds(5),
                                         [&] { return received.size() >= 5; }));
    }
    EXPECT_EQ(5, received.size());
    EXPECT_EQ(1, received[0].sequence_id);
    EXPECT_EQ(5, received[4].sequence_id);

    notifier->stop();
}

TEST_F(LocalFsOpLogStoreTest, ChangeNotifierStopNoMoreCallbacks) {
    auto writer = create_writer_();
    auto reader = create_reader_();

    auto notifier = reader->create_change_notifier(cluster_id_);
    ASSERT_NE(nullptr, notifier);

    std::atomic<int> callback_count{0};
    auto on_entry = [&](const OpLogEntry&) { callback_count++; };
    auto on_error = [](ErrorCode) {};

    EXPECT_EQ(ErrorCode::OK, notifier->start(0, on_entry, on_error));
    notifier->stop();

    // Write after stop - should not trigger callback
    writer->write_op_log(make_entry_(1), /*sync=*/true);
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    EXPECT_EQ(0, callback_count.load());
}

// --- Factory tests ---

TEST_F(LocalFsOpLogStoreTest, FactoryCreateWriter) {
    auto store =
        OpLogStoreFactory::create(OpLogStoreType::LOCAL_FS, cluster_id_,
                                  OpLogStoreRole::WRITER, test_dir_, 100);
    ASSERT_NE(nullptr, store);

    // Should be able to write
    OpLogEntry entry;
    entry.sequence_id = 1;
    entry.op_type = OpType::PUT_END;
    entry.object_key = "factory_test";
    entry.payload = "data";
    EXPECT_EQ(ErrorCode::OK, store->write_op_log(entry, /*sync=*/true));

    // Should be able to read back
    OpLogEntry read_entry;
    EXPECT_EQ(ErrorCode::OK, store->read_op_log(1, read_entry));
    EXPECT_EQ(1, read_entry.sequence_id);
}

TEST_F(LocalFsOpLogStoreTest, FactoryCreateReader) {
    // First create some data with a writer
    {
        auto writer =
            OpLogStoreFactory::create(OpLogStoreType::LOCAL_FS, cluster_id_,
                                      OpLogStoreRole::WRITER, test_dir_, 100);
        ASSERT_NE(nullptr, writer);
        OpLogEntry entry;
        entry.sequence_id = 1;
        entry.op_type = OpType::PUT_END;
        entry.object_key = "key";
        entry.payload = "data";
        writer->write_op_log(entry, /*sync=*/true);
    }

    // Reader should be able to read but not write
    auto reader =
        OpLogStoreFactory::create(OpLogStoreType::LOCAL_FS, cluster_id_,
                                  OpLogStoreRole::READER, test_dir_, 100);
    ASSERT_NE(nullptr, reader);

    OpLogEntry read_entry;
    EXPECT_EQ(ErrorCode::OK, reader->read_op_log(1, read_entry));
    EXPECT_EQ(1, read_entry.sequence_id);

    // Writer should fail on reader
    OpLogEntry new_entry;
    new_entry.sequence_id = 2;
    new_entry.op_type = OpType::PUT_END;
    new_entry.object_key = "key2";
    new_entry.payload = "data2";
    EXPECT_EQ(ErrorCode::INVALID_PARAMS,
              reader->write_op_log(new_entry, /*sync=*/true));
}

}  // namespace
}  // namespace mooncake
