#include "ha/oplog/oplog_replicator.h"

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include <xxhash.h>

#include "ha/oplog/p2p_oplog_applier.h"
#include "ha/oplog/oplog_change_notifier.h"
#include "ha/oplog/oplog_manager.h"
#include "ha/oplog/oplog_serializer.h"
#include "ha/oplog/polling_oplog_change_notifier.h"
#include "mock_oplog_store.h"
#include "common/types.h"

namespace mooncake::test {

// In-memory MockOpLogChangeNotifier for tests
class MockOpLogChangeNotifier : public OpLogChangeNotifier {
   public:
    ErrorCode Start(uint64_t /*start_seq*/, EntryCallback on_entry,
                    ErrorCallback on_error,
                    MaintenanceCallback on_maintenance = {}) override {
        on_entry_ = std::move(on_entry);
        on_error_ = std::move(on_error);
        on_maintenance_ = std::move(on_maintenance);
        healthy_ = true;
        return ErrorCode::OK;
    }
    void Stop() override { healthy_ = false; }
    bool IsHealthy() const override { return healthy_; }

    // Test helpers
    void InjectEntry(const OpLogEntry& entry) {
        if (on_entry_) on_entry_(entry);
    }
    void InjectError(ErrorCode err) {
        if (on_error_) on_error_(err);
    }
    void RunMaintenance(const std::vector<uint64_t>& missing_sequences = {}) {
        if (on_maintenance_) on_maintenance_(missing_sequences);
    }

   private:
    EntryCallback on_entry_;
    ErrorCallback on_error_;
    MaintenanceCallback on_maintenance_;
    bool healthy_{false};
};

// Helper function to create a valid OpLogEntry with checksum
OpLogEntry MakeEntry(uint64_t seq, OpType type, const std::string& key,
                     const std::string& payload) {
    OpLogEntry e;
    e.sequence_id = seq;
    e.timestamp_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                         std::chrono::steady_clock::now().time_since_epoch())
                         .count();
    e.op_type = type;
    e.object_key = key;
    e.payload = payload;
    e.checksum =
        static_cast<uint32_t>(XXH32(payload.data(), payload.size(), 0));
    e.prefix_hash =
        key.empty() ? 0
                    : static_cast<uint32_t>(XXH32(key.data(), key.size(), 0));
    return e;
}

std::string MakePublishPayload(const std::string& key) {
    PublishRoutePayload payload;
    payload.object_key = key;
    payload.client_id = {1, 2};
    payload.segment_id = {3, 4};
    payload.size = 1024;
    return SerializeP2PPayload(payload);
}

std::string MakeWithdrawPayload(const std::string& key) {
    WithdrawRoutePayload payload;
    payload.object_key = key;
    payload.client_id = {1, 2};
    payload.segment_id = {3, 4};
    return SerializeP2PPayload(payload);
}

class SparseReadOpLogStore : public MockOpLogStore {
   public:
    ErrorCode ReadOpLogSinceWithProgress(uint64_t start_sequence_id,
                                         size_t /*limit*/,
                                         std::vector<OpLogEntry>& entries,
                                         OpLogReadProgress& progress) override {
        entries.clear();
        progress.last_scanned_sequence_id = start_sequence_id;
        if (start_sequence_id == 0) {
            entries.push_back(MakeEntry(1, OP_TYPE_WITHDRAW_ROUTE, "key1",
                                        MakeWithdrawPayload("key1")));
            entries.push_back(MakeEntry(3, OP_TYPE_WITHDRAW_ROUTE, "key3",
                                        MakeWithdrawPayload("key3")));
            progress.last_scanned_sequence_id = 4;
        }
        return ErrorCode::OK;
    }
};

class MissingOnlyProgressOpLogStore : public MockOpLogStore {
   public:
    ErrorCode ReadOpLogSinceWithProgress(uint64_t start_sequence_id,
                                         size_t limit,
                                         std::vector<OpLogEntry>& entries,
                                         OpLogReadProgress& progress) override {
        ++read_count_;
        entries.clear();
        progress.last_scanned_sequence_id = start_sequence_id < 3000
                                                ? start_sequence_id + limit
                                                : start_sequence_id;
        return ErrorCode::OK;
    }

    int ReadCount() const { return read_count_.load(); }

   private:
    std::atomic<int> read_count_{0};
};

class BatchRecordingOpLogStore : public MockOpLogStore {
   public:
    ErrorCode ReadOpLogSinceWithProgress(uint64_t start_sequence_id,
                                         size_t limit,
                                         std::vector<OpLogEntry>& entries,
                                         OpLogReadProgress& progress) override {
        entries.clear();
        ++read_count_;
        last_limit_.store(limit);
        progress.last_scanned_sequence_id = start_sequence_id;
        return ErrorCode::OK;
    }

    int ReadCount() const { return read_count_.load(); }
    size_t LastLimit() const { return last_limit_.load(); }

   private:
    std::atomic<int> read_count_{0};
    std::atomic<size_t> last_limit_{0};
};

class OpLogReplicatorTest : public ::testing::Test {
   protected:
    void SetUp() override {
        google::InitGoogleLogging("OpLogReplicatorTest");
        FLAGS_logtostderr = 1;
        metadata_store_ = std::make_unique<P2PStandbyMetadataStore>();
        applier_ =
            std::make_unique<P2POpLogApplier>(metadata_store_.get(), "test");
        notifier_ = std::make_unique<MockOpLogChangeNotifier>();
        replicator_ =
            std::make_unique<OpLogReplicator>(notifier_.get(), applier_.get());
    }

    void TearDown() override {
        if (replicator_) {
            replicator_->Stop();
        }
        google::ShutdownGoogleLogging();
    }

    MockOpLogChangeNotifier& get_notifier_() { return *notifier_; }

    std::unique_ptr<P2PStandbyMetadataStore> metadata_store_;
    std::unique_ptr<P2POpLogApplier> applier_;
    std::unique_ptr<MockOpLogChangeNotifier> notifier_;
    std::unique_ptr<OpLogReplicator> replicator_;
};

// ========== Start/Stop tests ==========

TEST_F(OpLogReplicatorTest, TestStartStop) {
    EXPECT_TRUE(replicator_->StartFromSequenceId(0));
    EXPECT_TRUE(replicator_->IsHealthy());
    replicator_->Stop();
    EXPECT_FALSE(replicator_->IsHealthy());
}

TEST_F(OpLogReplicatorTest, TestStartFromSequenceId) {
    EXPECT_TRUE(replicator_->StartFromSequenceId(100));
    EXPECT_TRUE(replicator_->IsHealthy());
}

// ========== Entry delivery tests ==========

TEST_F(OpLogReplicatorTest, InjectEntry_Applied) {
    replicator_->StartFromSequenceId(0);

    OpLogEntry entry =
        MakeEntry(1, OP_TYPE_PUBLISH_ROUTE, "key1", MakePublishPayload("key1"));
    get_notifier_().InjectEntry(entry);

    EXPECT_EQ(1u, replicator_->GetLastProcessedSequenceId());
    EXPECT_EQ(2u, applier_->GetExpectedSequenceId());
    EXPECT_TRUE(metadata_store_->RouteExists("key1"));
}

TEST_F(OpLogReplicatorTest, InjectMultipleEntries_SequenceTracking) {
    replicator_->StartFromSequenceId(0);

    get_notifier_().InjectEntry(
        MakeEntry(1, OP_TYPE_PUBLISH_ROUTE, "k1", MakePublishPayload("k1")));
    get_notifier_().InjectEntry(
        MakeEntry(2, OP_TYPE_PUBLISH_ROUTE, "k2", MakePublishPayload("k2")));
    get_notifier_().InjectEntry(
        MakeEntry(3, OP_TYPE_WITHDRAW_ROUTE, "k3", MakeWithdrawPayload("k3")));

    EXPECT_EQ(3u, replicator_->GetLastProcessedSequenceId());
    EXPECT_EQ(4u, applier_->GetExpectedSequenceId());
    EXPECT_TRUE(metadata_store_->RouteExists("k1"));
    EXPECT_TRUE(metadata_store_->RouteExists("k2"));
}

TEST_F(OpLogReplicatorTest, InjectError_NotifiesCallback) {
    bool error_received = false;
    replicator_->SetStateCallback([&](StandbyEvent event) {
        if (event == StandbyEvent::WATCH_BROKEN) {
            error_received = true;
        }
    });

    replicator_->StartFromSequenceId(0);
    get_notifier_().InjectError(ErrorCode::ETCD_OPERATION_ERROR);

    EXPECT_TRUE(error_received);
}

TEST_F(OpLogReplicatorTest, FatalApplyFailureMarksReplicatorUnhealthy) {
    bool fatal_error_received = false;
    replicator_->SetStateCallback([&](StandbyEvent event) {
        if (event == StandbyEvent::FATAL_ERROR) {
            fatal_error_received = true;
        }
    });

    replicator_->StartFromSequenceId(0);
    get_notifier_().InjectEntry(
        MakeEntry(1, static_cast<OpType>(99), "key1", "payload"));

    EXPECT_TRUE(fatal_error_received);
    EXPECT_FALSE(replicator_->IsHealthy());
    EXPECT_EQ(0u, replicator_->GetLastProcessedSequenceId());
    EXPECT_EQ(1u, applier_->GetFailedSequenceId());
}

TEST_F(OpLogReplicatorTest, MaintenanceProcessesFinalGap) {
    replicator_->StartFromSequenceId(0);

    get_notifier_().InjectEntry(MakeEntry(2, OP_TYPE_WITHDRAW_ROUTE, "key2",
                                          MakeWithdrawPayload("key2")));
    EXPECT_EQ(0u, replicator_->GetLastProcessedSequenceId());
    EXPECT_EQ(1u, applier_->GetExpectedSequenceId());

    get_notifier_().RunMaintenance();
    std::this_thread::sleep_for(std::chrono::milliseconds(3100));
    get_notifier_().RunMaintenance();

    EXPECT_EQ(2u, replicator_->GetLastProcessedSequenceId());
    EXPECT_EQ(3u, applier_->GetExpectedSequenceId());
}

TEST_F(OpLogReplicatorTest, ConfirmedGapIsProcessedImmediately) {
    replicator_->StartFromSequenceId(0);

    get_notifier_().InjectEntry(MakeEntry(2, OP_TYPE_WITHDRAW_ROUTE, "key2",
                                          MakeWithdrawPayload("key2")));
    get_notifier_().RunMaintenance({1});

    EXPECT_EQ(2u, replicator_->GetLastProcessedSequenceId());
    EXPECT_EQ(3u, applier_->GetExpectedSequenceId());
}

TEST(PollingOpLogChangeNotifierTest, ReportsMiddleAndTrailingGaps) {
    SparseReadOpLogStore store;
    PollingOpLogChangeNotifier notifier(&store, /*poll_interval_ms=*/10);
    std::atomic<int> maintenance_count{0};
    std::atomic<size_t> max_missing_count{0};

    ASSERT_EQ(
        ErrorCode::OK,
        notifier.Start(/*start_sequence_id=*/0, [](const OpLogEntry&) {},
                       [](ErrorCode) {},
                       [&](const std::vector<uint64_t>& missing) {
                           maintenance_count.fetch_add(1);
                           size_t current = max_missing_count.load();
                           while (current < missing.size() &&
                                  !max_missing_count.compare_exchange_weak(
                                      current, missing.size())) {
                           }
                       }));

    for (int i = 0; i < 50 && maintenance_count.load() == 0; ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    notifier.Stop();

    EXPECT_GT(maintenance_count.load(), 0);
    EXPECT_EQ(2u, max_missing_count.load());
}

TEST(PollingOpLogChangeNotifierTest, DoesNotSleepWhenOnlyMissingRangeAdvances) {
    MissingOnlyProgressOpLogStore store;
    PollingOpLogChangeNotifier notifier(&store, /*poll_interval_ms=*/1000);

    ASSERT_EQ(
        ErrorCode::OK,
        notifier.Start(/*start_sequence_id=*/0, [](const OpLogEntry&) {},
                       [](ErrorCode) {}, [](const std::vector<uint64_t>&) {}));

    for (int i = 0; i < 50 && store.ReadCount() < 2; ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    notifier.Stop();

    EXPECT_GE(store.ReadCount(), 2);
}

TEST(PollingOpLogChangeNotifierTest, UsesConfiguredBatchSize) {
    BatchRecordingOpLogStore store;
    PollingOpLogChangeNotifier notifier(&store, /*poll_interval_ms=*/10,
                                        /*poll_batch_size=*/7);
    ASSERT_EQ(ErrorCode::OK,
              notifier.Start(/*start_sequence_id=*/0, [](const OpLogEntry&) {},
                             [](ErrorCode) {}));
    for (int i = 0; i < 50 && store.ReadCount() == 0; ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    notifier.Stop();

    EXPECT_GT(store.ReadCount(), 0);
    EXPECT_EQ(7u, store.LastLimit());
}

// ========== Utility tests ==========

TEST_F(OpLogReplicatorTest, GetLastProcessedSequenceId_InitiallyZero) {
    EXPECT_EQ(0u, replicator_->GetLastProcessedSequenceId());
}

TEST_F(OpLogReplicatorTest, IsHealthy_FalseBeforeStart) {
    EXPECT_FALSE(replicator_->IsHealthy());
}

}  // namespace mooncake::test

int main(int argc, char** argv) {
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
