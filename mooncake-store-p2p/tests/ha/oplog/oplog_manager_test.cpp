#include "ha/oplog/oplog_manager.h"
#include "common/types.h"
#include "mock_oplog_store.h"

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <future>
#include <limits>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

namespace mooncake::test {

class OpLogManagerTest : public ::testing::Test {
   protected:
    void SetUp() override {
        google::InitGoogleLogging("OpLogManagerTest");
        FLAGS_logtostderr = 1;
        manager_ = std::make_unique<OpLogManager>();
    }

    void TearDown() override { google::ShutdownGoogleLogging(); }

    OpLogManager& oplog_manager_() { return *manager_; }

    std::unique_ptr<OpLogManager> manager_;
};

// ========== Basic functionality tests ==========

TEST_F(OpLogManagerTest, TestAppendEntry) {
    uint64_t id = oplog_manager_().append(OpType::PUT_END, "key1", "value1");

    EXPECT_LT(0u, id);
    EXPECT_EQ(id, oplog_manager_().get_last_sequence_id());
    EXPECT_EQ(1u, oplog_manager_().get_entry_count());
}

TEST_F(OpLogManagerTest, TestSequenceIdIncrement) {
    uint64_t id1 = oplog_manager_().append(OpType::PUT_END, "key1", "value1");
    uint64_t id2 = oplog_manager_().append(OpType::PUT_END, "key2", "value2");
    uint64_t id3 = oplog_manager_().append(OpType::REMOVE, "key3", "");

    EXPECT_LT(0u, id1);
    EXPECT_EQ(id1 + 1, id2);
    EXPECT_EQ(id2 + 1, id3);
    EXPECT_EQ(id3, oplog_manager_().get_last_sequence_id());
    EXPECT_EQ(3u, oplog_manager_().get_entry_count());
}

TEST_F(OpLogManagerTest, TestAllocateEntry) {
    OpLogEntry e1 =
        oplog_manager_().allocate_entry(OpType::PUT_END, "key1", "value1");
    OpLogEntry e2 =
        oplog_manager_().allocate_entry(OpType::PUT_END, "key2", "value2");

    EXPECT_LT(0u, e1.sequence_id);
    EXPECT_EQ(e1.sequence_id + 1, e2.sequence_id);
    EXPECT_EQ(e2.sequence_id, oplog_manager_().get_last_sequence_id());
    EXPECT_EQ(2u, oplog_manager_().get_entry_count());

    // Basic field validation
    EXPECT_EQ(OpType::PUT_END, e1.op_type);
    EXPECT_EQ("key1", e1.object_key);
    EXPECT_EQ("value1", e1.payload);
    EXPECT_NE(0u, e1.timestamp_ms);
    EXPECT_NE(0u, e1.checksum);
    EXPECT_NE(0u, e1.prefix_hash);
}

TEST_F(OpLogManagerTest, TestPersistEntry) {
    // Without an OpLogStore configured, PersistEntry should return an
    // error
    OpLogEntry entry =
        oplog_manager_().allocate_entry(OpType::PUT_END, "key", "payload-data");

    ErrorCode err = oplog_manager_().persist_entry(entry);
    EXPECT_EQ(ErrorCode::INTERNAL_ERROR, err);
}

TEST_F(OpLogManagerTest, TestAppendAndPersist) {
    // Without an EtcdOpLogStore configured, AppendAndPersist should return an
    // error
    auto res = oplog_manager_().append_and_persist(OpType::REMOVE, "key", "");
    ASSERT_FALSE(res.has_value());
    EXPECT_EQ(ErrorCode::INTERNAL_ERROR, res.error());
}

// ========== Initial Sequence Id Tests ==========

TEST_F(OpLogManagerTest, SetInitialSequenceIdOnEmptyManager) {
    EXPECT_EQ(0u, oplog_manager_().get_last_sequence_id());
    EXPECT_EQ(0u, oplog_manager_().get_entry_count());

    ASSERT_EQ(oplog_manager_().set_initial_sequence_id(100), ErrorCode::OK);
    EXPECT_EQ(100u, oplog_manager_().get_last_sequence_id());

    // The first appended entry should have sequence_id 101.
    const uint64_t id =
        oplog_manager_().append(OpType::PUT_END, "key", "value");
    EXPECT_EQ(101u, id);
}

TEST_F(OpLogManagerTest, SetInitialSequenceIdRejectsUsedManager) {
    const uint64_t id1 =
        oplog_manager_().append(OpType::PUT_END, "key1", "value1");
    EXPECT_EQ(id1, oplog_manager_().get_last_sequence_id());

    // Reject reinitialization without changing allocated sequence IDs.
    EXPECT_EQ(oplog_manager_().set_initial_sequence_id(500),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(id1, oplog_manager_().get_last_sequence_id());
}

TEST_F(OpLogManagerTest, ReadLatestSequenceIdUsesStoreWatermark) {
    auto store = std::make_shared<MockOpLogStore>();
    oplog_manager_().set_op_log_store(store);

    ASSERT_EQ(store->update_latest_sequence_id(100), ErrorCode::OK);
    const uint64_t assigned_sequence_id =
        oplog_manager_().allocate_entry(OpType::PUT_END, "new-key").sequence_id;
    const auto latest_sequence_id =
        oplog_manager_().read_latest_op_log_sequence_id();

    ASSERT_TRUE(latest_sequence_id.has_value());
    EXPECT_EQ(1u, assigned_sequence_id);
    EXPECT_EQ(100u, *latest_sequence_id);
}

TEST_F(OpLogManagerTest, InitialSequenceUsesBothWatermarks) {
    for (const uint64_t restored : {0, 50, 100, 200}) {
        OpLogManager manager;
        auto store = std::make_shared<MockOpLogStore>();
        ASSERT_EQ(store->update_latest_sequence_id(100), ErrorCode::OK);
        manager.set_op_log_store(store);
        ASSERT_EQ(manager.set_initial_sequence_id(restored), ErrorCode::OK);

        const uint64_t expected = std::max(restored, uint64_t{100}) + 1;
        const auto entry = manager.allocate_entry(OpType::PUT_END, "new-key");
        EXPECT_EQ(entry.sequence_id, expected);
        const auto buffered = manager.get_buffered_entries_after(expected - 1);
        ASSERT_TRUE(buffered.has_value());
        ASSERT_EQ(buffered->size(), 1);
        EXPECT_EQ(buffered->front().sequence_id, expected);
    }
}

TEST_F(OpLogManagerTest, InitialSequenceRejectsExhaustionWithoutMutation) {
    auto store = std::make_shared<MockOpLogStore>();
    oplog_manager_().set_op_log_store(store);
    const auto maximum = std::numeric_limits<uint64_t>::max();
    EXPECT_EQ(oplog_manager_().set_initial_sequence_id(maximum),
              ErrorCode::INVALID_PARAMS);
    ASSERT_EQ(store->update_latest_sequence_id(maximum), ErrorCode::OK);
    EXPECT_EQ(oplog_manager_().set_initial_sequence_id(0),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(oplog_manager_().get_last_sequence_id(), 0);
    EXPECT_EQ(oplog_manager_().get_entry_count(), 0);
    ASSERT_EQ(store->update_latest_sequence_id(100), ErrorCode::OK);
    ASSERT_EQ(oplog_manager_().set_initial_sequence_id(0), ErrorCode::OK);
    EXPECT_EQ(
        oplog_manager_().allocate_entry(OpType::PUT_END, "new-key").sequence_id,
        101);
}

TEST_F(OpLogManagerTest, InitialLatestReadDoesNotBlockStopWriting) {
    class BlockingLatestStore : public MockOpLogStore {
       public:
        std::promise<void> entered_;
        std::promise<void> release_;
        ErrorCode get_local_committed_sequence_id(
            uint64_t& sequence_id) override {
            sequence_id = 200;
            return ErrorCode::OK;
        }
        ErrorCode get_latest_sequence_id(uint64_t& sequence_id) override {
            sequence_id = 200;
            entered_.set_value();
            release_.get_future().wait();
            return ErrorCode::OK;
        }
    };

    auto store = std::make_shared<BlockingLatestStore>();
    auto entered = store->entered_.get_future();
    oplog_manager_().set_op_log_store(store);
    auto initialize = std::async(std::launch::async, [&] {
        return oplog_manager_().set_initial_sequence_id(100);
    });
    // Nonfatal checks keep release reachable before either future is joined.
    EXPECT_EQ(entered.wait_for(std::chrono::seconds(1)),
              std::future_status::ready);
    auto stop = std::async(std::launch::async,
                           [&] { oplog_manager_().request_stop_writing(); });
    EXPECT_EQ(stop.wait_for(std::chrono::milliseconds(200)),
              std::future_status::ready);
    store->release_.set_value();
    stop.get();
    EXPECT_EQ(initialize.get(), ErrorCode::OK);
}

// ========== Checksum tests ==========

TEST_F(OpLogManagerTest, TestChecksumComputation) {
    // Same payload => same checksum; different payload => different checksum
    OpLogEntry e1 =
        oplog_manager_().allocate_entry(OpType::PUT_END, "k1", "payload-X");
    OpLogEntry e2 =
        oplog_manager_().allocate_entry(OpType::PUT_END, "k2", "payload-X");
    OpLogEntry e3 =
        oplog_manager_().allocate_entry(OpType::PUT_END, "k3", "payload-Y");

    EXPECT_EQ(e1.checksum, e2.checksum);
    EXPECT_NE(e1.checksum, e3.checksum);
}

TEST_F(OpLogManagerTest, TestPrefixHashComputation) {
    // Same key => same prefix_hash; different key => (with high probability)
    // different prefix_hash
    OpLogEntry e1 =
        oplog_manager_().allocate_entry(OpType::PUT_END, "same-key", "v1");
    OpLogEntry e2 =
        oplog_manager_().allocate_entry(OpType::PUT_END, "same-key", "v2");
    OpLogEntry e3 =
        oplog_manager_().allocate_entry(OpType::PUT_END, "other-key", "v3");

    EXPECT_EQ(e1.prefix_hash, e2.prefix_hash);
    EXPECT_NE(e1.prefix_hash, e3.prefix_hash);
}

TEST_F(OpLogManagerTest, TestVerifyChecksum) {
    OpLogEntry entry =
        oplog_manager_().allocate_entry(OpType::PUT_END, "key", "payload-data");
    EXPECT_TRUE(OpLogManager::verify_checksum(entry));

    // Verification should fail after tampering with the payload
    entry.payload = "tampered";
    EXPECT_FALSE(OpLogManager::verify_checksum(entry));
}

// ========== Size validation tests ==========

TEST_F(OpLogManagerTest, TestValidateEntrySize_Valid) {
    OpLogEntry entry;
    entry.object_key = "normal-key";
    entry.payload = "small-payload";

    std::string reason;
    EXPECT_TRUE(OpLogManager::validate_entry_size(entry, &reason));
    EXPECT_TRUE(reason.empty());
}

TEST_F(OpLogManagerTest, TestValidateEntrySize_KeyTooLarge) {
    OpLogEntry entry;
    entry.object_key.assign(OpLogManager::MAX_OBJECT_KEY_SIZE + 1, 'k');
    entry.payload = "payload";

    std::string reason;
    EXPECT_FALSE(OpLogManager::validate_entry_size(entry, &reason));
    EXPECT_FALSE(reason.empty());
}

TEST_F(OpLogManagerTest, TestValidateEntrySize_PayloadTooLarge) {
    OpLogEntry entry;
    entry.object_key = "key";
    entry.payload.assign(OpLogManager::MAX_PAYLOAD_SIZE + 1, 'p');

    std::string reason;
    EXPECT_FALSE(OpLogManager::validate_entry_size(entry, &reason));
    EXPECT_FALSE(reason.empty());
}

TEST_F(OpLogManagerTest, TestValidateEntrySize_EmptyKey) {
    // Current implementation only enforces upper bounds; empty keys are
    // accepted
    OpLogEntry entry;
    entry.object_key = "";
    entry.payload = "payload";

    std::string reason;
    EXPECT_TRUE(OpLogManager::validate_entry_size(entry, &reason));
}

// ========== Etcd integration tests (placeholder) ==========

TEST_F(OpLogManagerTest, TestWriteToEtcd_Success) {
#if defined(STORE_USE_ETCD)
    GTEST_SKIP()
        << "TODO: requires real EtcdOpLogStore and running etcd cluster.";
#else
    GTEST_SKIP() << "STORE_USE_ETCD is disabled.";
#endif
}

TEST_F(OpLogManagerTest, TestWriteToEtcd_Failure) {
    OpLogEntry entry =
        oplog_manager_().allocate_entry(OpType::PUT_END, "key", "payload-data");
    ErrorCode err = oplog_manager_().persist_entry(entry);
    EXPECT_EQ(ErrorCode::INTERNAL_ERROR, err);
}

TEST_F(OpLogManagerTest, TestWriteToEtcd_Retry) {
    GTEST_SKIP() << "TODO: retry / idempotent semantics are tested at "
                    "EtcdOpLogStore level.";
}

TEST_F(OpLogManagerTest, TestIdempotentWrite) {
    GTEST_SKIP() << "TODO: idempotent write belongs to "
                    "EtcdOpLogStore::WriteOpLog tests.";
}

// ========== Boundary condition tests ==========

TEST_F(OpLogManagerTest, TestSequenceIdWrapAround) {
    // Theoretical wrap-around test: set initial value near UINT64_MAX and
    // verify wrap-around semantics
    uint64_t near_max = std::numeric_limits<uint64_t>::max() - 2;
    oplog_manager_().set_initial_sequence_id(near_max);

    std::vector<uint64_t> ids;
    ids.push_back(
        oplog_manager_().append(OpType::PUT_END, "k1", "v1"));  // max-1
    ids.push_back(oplog_manager_().append(OpType::PUT_END, "k2", "v2"));  // max
    ids.push_back(
        oplog_manager_().append(OpType::PUT_END, "k3", "v3"));  // 0 (wrap)

    ASSERT_EQ(3u, ids.size());
    // Use wrap-around-safe comparison helpers to verify monotonic increase
    EXPECT_TRUE(IsSequenceNewer(ids[1], ids[0]));
    EXPECT_TRUE(IsSequenceNewer(
        ids[2], ids[1]));  // 0 is considered newer than UINT64_MAX
}

TEST_F(OpLogManagerTest, TestConcurrentAppend) {
    constexpr int THREADS = 8;
    constexpr int PER_THREAD = 1000;

    std::vector<uint64_t> ids;
    ids.reserve(THREADS * PER_THREAD);
    std::mutex m;

    auto worker = [&]() {
        for (int i = 0; i < PER_THREAD; ++i) {
            uint64_t id =
                oplog_manager_().append(OpType::PUT_END, "key", "value");
            std::lock_guard<std::mutex> lock(m);
            ids.push_back(id);
        }
    };

    std::vector<std::thread> threads;
    for (int i = 0; i < THREADS; ++i) {
        threads.emplace_back(worker);
    }
    for (auto& t : threads) {
        t.join();
    }

    EXPECT_EQ(static_cast<size_t>(THREADS * PER_THREAD), ids.size());

    std::sort(ids.begin(), ids.end());
    // Ensure there are no duplicates and sequence IDs are strictly increasing
    for (size_t i = 1; i < ids.size(); ++i) {
        EXPECT_GT(ids[i], ids[i - 1]);
    }
}

TEST_F(OpLogManagerTest, TestLargePayload) {
    // Construct a payload close to the upper limit and verify it passes
    // validation and appends successfully
    std::string key = "large-payload-key";
    std::string payload(OpLogManager::MAX_PAYLOAD_SIZE - 1, 'x');

    OpLogEntry entry;
    entry.object_key = key;
    entry.payload = payload;

    std::string reason;
    EXPECT_TRUE(OpLogManager::validate_entry_size(entry, &reason));

    uint64_t id = oplog_manager_().append(OpType::PUT_END, key, payload);
    EXPECT_LT(0u, id);
    EXPECT_EQ(1u, oplog_manager_().get_entry_count());
}

TEST_F(OpLogManagerTest, TestAppendMultipleTypes) {
    uint64_t id1 = oplog_manager_().append(OpType::PUT_END, "k1", "payload");
    uint64_t id2 = oplog_manager_().append(OpType::PUT_REVOKE, "k2", "");
    uint64_t id3 = oplog_manager_().append(OpType::REMOVE, "k3", "");
    EXPECT_EQ(id1 + 1, id2);
    EXPECT_EQ(id2 + 1, id3);
    EXPECT_EQ(3u, oplog_manager_().get_entry_count());
}

TEST_F(OpLogManagerTest, TestBufferEviction) {
    for (int i = 0; i < 10; ++i) {
        oplog_manager_().append(OpType::PUT_END, "key_" + std::to_string(i),
                                "val");
    }
    EXPECT_EQ(10u, oplog_manager_().get_entry_count());
}

TEST_F(OpLogManagerTest, TestAllocateEntry_ChecksumValid) {
    OpLogEntry e =
        oplog_manager_().allocate_entry(OpType::REMOVE, "del-key", "some-data");
    EXPECT_TRUE(OpLogManager::verify_checksum(e));
}

TEST_F(OpLogManagerTest, TestAllocateEntry_FieldsComplete) {
    OpLogEntry e =
        oplog_manager_().allocate_entry(OpType::REMOVE, "del-key", "");
    EXPECT_EQ(OpType::REMOVE, e.op_type);
    EXPECT_EQ("del-key", e.object_key);
    EXPECT_EQ("", e.payload);
    EXPECT_NE(0u, e.timestamp_ms);
    EXPECT_TRUE(OpLogManager::verify_checksum(e));
    // "del-key" prefix hash
    EXPECT_NE(0u, e.prefix_hash);
}

}  // namespace mooncake::test

int main(int argc, char** argv) {
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
