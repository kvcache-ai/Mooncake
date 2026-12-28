#include "hot_standby_service.h"

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <utility>

#include <xxhash.h>

#include "ha_metric_manager.h"
#include "master_service.h"
#include "metadata_store.h"
#include "ha/common/advancing_suffix_lag_backend.h"
#include "ha/kv/ha_kv_backend.h"
#include "ha/oplog/oplog_batch_codec.h"
#include "ha/oplog/oplog_batch_storage.h"
#include "ha/oplog/oplog_types.h"
#include "ha/snapshot/batch_oplog/batch_oplog_snapshot_coordinator.h"
#include "ha/snapshot/batch_oplog/batch_oplog_snapshot_provider.h"
#include "ha/snapshot/batch_oplog/metadata.h"
#include "ha/snapshot/object/snapshot_object_store.h"
#include "ha/snapshot/snapshot_maintenance_lease.h"
#include "ha/snapshot/object/backends/local/local_file_snapshot_object_store.h"
#ifdef STORE_USE_ETCD
#include "etcd_helper.h"
#include "ha/kv/etcd_ha_kv_backend.h"
#endif

namespace mooncake::test {

namespace {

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

std::string MakeValidPayload(uint64_t client_id_first = 1,
                             uint64_t client_id_second = 2,
                             uint64_t size = 1024) {
    mooncake::MetadataPayload payload;
    payload.client_id = {client_id_first, client_id_second};
    payload.size = size;
    auto result = struct_pack::serialize(payload);
    return std::string(result.begin(), result.end());
}

class FakeHaKvBackend : public HaKvBackend {
   public:
    ErrorCode DeleteRange(std::string_view, std::string_view) override {
        return ErrorCode::INVALID_PARAMS;
    }

    int get_calls() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return get_calls_;
    }
    ErrorCode Get(std::string_view key, std::string& value) override {
        std::lock_guard<std::mutex> lock(mutex_);
        ++get_calls_;
        if (next_get_error_ != ErrorCode::OK) {
            auto error = next_get_error_;
            next_get_error_ = ErrorCode::OK;
            return error;
        }
        if (get_error_ != ErrorCode::OK) {
            return get_error_;
        }
        auto it = values_.find(std::string(key));
        if (it == values_.end()) {
            return ErrorCode::ETCD_KEY_NOT_EXIST;
        }
        value = it->second;
        return ErrorCode::OK;
    }
    ErrorCode Put(std::string_view key, std::string_view value) override {
        std::lock_guard<std::mutex> lock(mutex_);
        values_[std::string(key)] = std::string(value);
        return ErrorCode::OK;
    }
    ErrorCode Range(std::string_view begin_key, std::string_view end_key,
                    size_t limit, std::vector<KvPair>& kvs) override {
        std::lock_guard<std::mutex> lock(mutex_);
        ++range_calls_;
        if (range_error_ != ErrorCode::OK) {
            return range_error_;
        }
        return RangeLocked(begin_key, end_key, limit, kvs);
    }
    ErrorCode RangeSerializable(std::string_view begin_key,
                                std::string_view end_key, size_t limit,
                                std::vector<KvPair>& kvs) override {
        std::lock_guard<std::mutex> lock(mutex_);
        ++serializable_range_calls_;
        if (stale_serializable_ranges_ > 0) {
            --stale_serializable_ranges_;
            kvs.clear();
            return ErrorCode::OK;
        }
        if (range_error_ != ErrorCode::OK) {
            return range_error_;
        }
        return RangeLocked(begin_key, end_key, limit, kvs);
    }
    bool SupportsTxn() const override { return true; }
    ErrorCode Txn(const KvTxn& txn) override {
        std::lock_guard<std::mutex> lock(mutex_);
        for (const auto& compare : txn.compares) {
            auto it = values_.find(compare.key);
            if (compare.kind == KvCompareKind::kKeyNotExists) {
                if (it != values_.end()) {
                    return ErrorCode::ETCD_TRANSACTION_FAIL;
                }
            } else if (it == values_.end() ||
                       it->second != compare.expected_value) {
                return ErrorCode::ETCD_TRANSACTION_FAIL;
            }
        }
        for (const auto& put : txn.puts) {
            values_[put.key] = put.value;
        }
        return ErrorCode::OK;
    }
    void SetGetError(ErrorCode err) {
        std::lock_guard<std::mutex> lock(mutex_);
        get_error_ = err;
    }
    void SetRangeError(ErrorCode err) {
        std::lock_guard<std::mutex> lock(mutex_);
        range_error_ = err;
    }
    void FailNextGet(ErrorCode err) {
        std::lock_guard<std::mutex> lock(mutex_);
        next_get_error_ = err;
    }
    void StaleNextSerializableRange() {
        std::lock_guard<std::mutex> lock(mutex_);
        ++stale_serializable_ranges_;
    }
    int range_calls() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return range_calls_;
    }
    int serializable_range_calls() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return serializable_range_calls_;
    }

   private:
    ErrorCode RangeLocked(std::string_view begin_key, std::string_view end_key,
                          size_t limit, std::vector<KvPair>& kvs) {
        kvs.clear();
        for (const auto& [key, value] : values_) {
            if (key >= begin_key && key < end_key) {
                kvs.push_back({.key = key, .value = value});
                if (kvs.size() >= limit) break;
            }
        }
        return ErrorCode::OK;
    }

    mutable std::mutex mutex_;
    std::map<std::string, std::string> values_;
    ErrorCode get_error_{ErrorCode::OK};
    ErrorCode range_error_{ErrorCode::OK};
    ErrorCode next_get_error_{ErrorCode::OK};
    size_t stale_serializable_ranges_{0};
    int range_calls_{0};
    int get_calls_{0};
    int serializable_range_calls_{0};
};

OpLogBatchRecord MakeBatch(uint64_t batch_id, uint64_t first_seq,
                           uint64_t last_seq) {
    OpLogBatchRecord batch;
    batch.batch_id = batch_id;
    batch.first_seq = first_seq;
    batch.last_seq = last_seq;
    for (uint64_t seq = first_seq; seq <= last_seq; ++seq) {
        batch.entries.push_back(MakeEntry(seq, OpType::PUT_END,
                                          "batch_key_" + std::to_string(seq),
                                          MakeValidPayload()));
    }
    return batch;
}

OpLogBatchRecord MakeCaptureBatch(uint64_t batch_id, uint64_t sequence_id,
                                  OpType op_type = OpType::REMOVE,
                                  std::string object_key = "key",
                                  std::string payload = {}) {
    OpLogEntry entry;
    entry.sequence_id = sequence_id;
    entry.op_type = op_type;
    entry.tenant_id = "tenant";
    entry.object_key = std::move(object_key);
    entry.payload = std::move(payload);
    entry.checksum = static_cast<uint32_t>(
        XXH32(entry.payload.data(), entry.payload.size(), 0));
    entry.prefix_hash = static_cast<uint32_t>(
        XXH32(entry.object_key.data(), entry.object_key.size(), 0));

    OpLogBatchRecord batch;
    batch.batch_id = batch_id;
    batch.first_seq = sequence_id;
    batch.last_seq = sequence_id;
    batch.entries.push_back(std::move(entry));
    return batch;
}

std::shared_ptr<FakeHaKvBackend> MakeBackendWithBatch(
    const std::string& cluster_id, uint64_t batch_id, uint64_t first_seq,
    uint64_t last_seq) {
    auto backend = std::make_shared<FakeHaKvBackend>();
    EXPECT_EQ(ErrorCode::OK,
              backend->Put(BuildDurablePrefixKey(cluster_id),
                           EncodeDurablePrefix(
                               {.batch_id = batch_id, .last_seq = last_seq})));
    EXPECT_EQ(ErrorCode::OK,
              backend->Put(BuildBatchRecordKey(cluster_id, batch_id),
                           EncodeOpLogBatchRecord(
                               MakeBatch(batch_id, first_seq, last_seq))));
    return backend;
}

bool WaitForAppliedSequence(HotStandbyService& service, uint64_t seq,
                            int max_attempts = 200) {
    for (int i = 0;
         i < max_attempts && service.GetLatestAppliedSequenceId() < seq; ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    return service.GetLatestAppliedSequenceId() >= seq;
}

bool WaitForPhase(HotStandbyService& service, ha::StandbyPhase phase,
                  int max_attempts = 200) {
    for (int i = 0; i < max_attempts && service.GetPhase() != phase; ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    return service.GetPhase() == phase;
}

}  // namespace

class HotStandbyServiceTest : public ::testing::Test {
   protected:
    void SetUp() override {
        google::InitGoogleLogging("HotStandbyServiceTest");
        FLAGS_logtostderr = 1;

        config_.max_replication_lag_entries = 1000;

        service_ = std::make_unique<HotStandbyService>(config_);
        oplog_endpoints_ = "http://localhost:2379";
        cluster_id_ = "test_cluster_001";
    }

    void TearDown() override {
        if (service_) {
            service_->Stop();
        }
        google::ShutdownGoogleLogging();
    }

    HotStandbyConfig config_;
    std::unique_ptr<HotStandbyService> service_;
    std::string oplog_endpoints_;
    std::string cluster_id_;
};

class BootstrapCancellationTest : public HotStandbyServiceTest,
                                  public ::testing::WithParamInterface<bool> {
   protected:
    class LaggingBackend final : public FakeHaKvBackend {
       public:
        ErrorCode RangeSerializable(std::string_view begin,
                                    std::string_view end, size_t limit,
                                    std::vector<KvPair>& output) override {
            {
                std::lock_guard<std::mutex> lock(mutex_);
                if (lagging_) {
                    output.clear();
                    read_observed_ = true;
                    cv_.notify_all();
                    return ErrorCode::OK;
                }
            }
            return FakeHaKvBackend::RangeSerializable(begin, end, limit,
                                                      output);
        }

        bool WaitForLaggingRead() {
            std::unique_lock<std::mutex> lock(mutex_);
            return cv_.wait_for(lock, std::chrono::seconds(2),
                                [this] { return read_observed_; });
        }

        void CatchUp() {
            std::lock_guard<std::mutex> lock(mutex_);
            lagging_ = false;
        }

       private:
        std::mutex mutex_;
        std::condition_variable cv_;
        bool lagging_{true};
        bool read_observed_{false};
    };

    void SetUp() override {
        HotStandbyServiceTest::SetUp();
        char pattern[] = "/tmp/mooncake-bootstrap-cancel-XXXXXX";
        const char* root = mkdtemp(pattern);
        ASSERT_NE(nullptr, root);
        root_ = root;
        objects_ = std::make_unique<LocalFileSnapshotObjectStore>(root_);
        backend_ = std::make_shared<LaggingBackend>();
        ASSERT_EQ(ErrorCode::OK,
                  backend_->Put(BuildBatchRecordKey(cluster_id_, 1),
                                EncodeOpLogBatchRecord(MakeBatch(1, 1, 1))));
        ASSERT_EQ(
            ErrorCode::OK,
            backend_->Put(BuildDurablePrefixKey(cluster_id_),
                          EncodeDurablePrefix({.batch_id = 1, .last_seq = 1})));
        config_.enable_snapshot_bootstrap = true;
        config_.enable_oplog_following = GetParam();
        config_.oplog_poll_interval_ms = 2000;
        config_.batch_oplog_retry_timeout_sec = 2;
        service_ = std::make_unique<HotStandbyService>(config_);
        service_->SetBatchKvBackend(backend_);
        service_->SetBatchOpLogSnapshotProvider(
            std::make_unique<BatchOpLogSnapshotProvider>(
                cluster_id_, *backend_, *objects_, "snapshots", 2,
                std::chrono::seconds(2), std::chrono::seconds(2)));
    }

    void TearDown() override {
        service_.reset();
        objects_.reset();
        if (!root_.empty()) std::filesystem::remove_all(root_);
        HotStandbyServiceTest::TearDown();
    }

    std::shared_ptr<LaggingBackend> backend_;
    std::unique_ptr<LocalFileSnapshotObjectStore> objects_;
    std::string root_;
};

TEST_P(BootstrapCancellationTest, StopCancelsSuffixWaitAndAllowsRestart) {
    auto started = std::async(std::launch::async, [this] {
        return service_->Start("", "", cluster_id_);
    });
    EXPECT_TRUE(backend_->WaitForLaggingRead());
    // Leave the restore inside its long suffix wait before requesting stop.
    EXPECT_EQ(std::future_status::timeout,
              started.wait_for(std::chrono::milliseconds(50)));
    auto stopped = std::async(std::launch::async, [this] { service_->Stop(); });

    EXPECT_EQ(std::future_status::ready,
              stopped.wait_for(std::chrono::milliseconds(500)));
    stopped.get();
    EXPECT_EQ(ErrorCode::ETCD_CTX_CANCELLED, started.get());
    EXPECT_EQ(ha::StandbyPhase::kStopped, service_->GetPhase());
    EXPECT_EQ(0u, service_->GetLatestAppliedSequenceId());
    EXPECT_EQ(0u, service_->GetMetadataCount());

    backend_->CatchUp();
    EXPECT_EQ(ErrorCode::OK, service_->Start("", "", cluster_id_));
    EXPECT_EQ(ha::StandbyPhase::kFollowing, service_->GetPhase());
    EXPECT_EQ(1u, service_->GetLatestAppliedSequenceId());
    service_->Stop();
}

TEST_P(BootstrapCancellationTest,
       ShutdownPredicateCancelsSuffixWaitWithoutStop) {
    std::atomic<bool> shutdown{false};
    auto started = std::async(std::launch::async, [this, &shutdown] {
        return service_->Start("", "", cluster_id_,
                               [&shutdown] { return shutdown.load(); });
    });
    EXPECT_TRUE(backend_->WaitForLaggingRead());
    EXPECT_EQ(std::future_status::timeout,
              started.wait_for(std::chrono::milliseconds(50)));
    shutdown.store(true);

    EXPECT_EQ(std::future_status::ready,
              started.wait_for(std::chrono::milliseconds(500)));
    EXPECT_EQ(ErrorCode::ETCD_CTX_CANCELLED, started.get());
    EXPECT_EQ(ha::StandbyPhase::kStopped, service_->GetPhase());
    EXPECT_EQ(0u, service_->GetLatestAppliedSequenceId());
    EXPECT_EQ(0u, service_->GetMetadataCount());
}

INSTANTIATE_TEST_SUITE_P(OplogFollowing, BootstrapCancellationTest,
                         ::testing::Bool());

#ifdef MOONCAKE_ENABLE_TEST_FAILPOINTS
TEST_P(BootstrapCancellationTest, PendingStopRejectsNewBootstrap) {
    const char* previous = std::getenv("MOONCAKE_TEST_FAILPOINT_DIR");
    const std::optional<std::string> previous_directory =
        previous ? std::optional<std::string>(previous) : std::nullopt;
    setenv("MOONCAKE_TEST_FAILPOINT_DIR", root_.c_str(), 1);
    const auto point = root_ + "/standby_stop_before_lock";
    std::ofstream(point + ".arm");
    auto stopped = std::async(std::launch::async, [this] { service_->Stop(); });
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (!std::filesystem::exists(point + ".hit") &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    EXPECT_TRUE(std::filesystem::exists(point + ".hit"));
    auto started = std::async(std::launch::async, [this] {
        return service_->Start("", "", cluster_id_);
    });
    EXPECT_EQ(std::future_status::ready,
              started.wait_for(std::chrono::milliseconds(500)));
    EXPECT_EQ(ErrorCode::ETCD_CTX_CANCELLED, started.get());
    std::ofstream(point + ".release");
    stopped.get();
    if (previous_directory) {
        setenv("MOONCAKE_TEST_FAILPOINT_DIR", previous_directory->c_str(), 1);
    } else {
        unsetenv("MOONCAKE_TEST_FAILPOINT_DIR");
    }
    EXPECT_EQ(ha::StandbyPhase::kStopped, service_->GetPhase());
    EXPECT_EQ(0u, service_->GetMetadataCount());
}
#endif

namespace {

std::unique_ptr<HotStandbyService> CreateOplogReadyStandby(
    HotStandbyConfig config, const std::string& cluster_id) {
    config.enable_snapshot_bootstrap = false;
    config.enable_oplog_following = true;
    config.oplog_poll_interval_ms = 1;
    auto service = std::make_unique<HotStandbyService>(config);
    auto backend = MakeBackendWithBatch(cluster_id, 1, 1, 1);
    service->SetBatchKvBackend(backend);
    EXPECT_EQ(ErrorCode::OK, service->Start("", "", cluster_id));
    EXPECT_TRUE(WaitForAppliedSequence(*service, 1));
    EXPECT_EQ(ha::StandbyPhase::kFollowing, service->GetPhase());
    return service;
}

std::unique_ptr<HotStandbyService> CreateOplogFollowingStandby(
    HotStandbyConfig config, const std::string& cluster_id,
    std::shared_ptr<HaKvBackend> backend) {
    config.enable_oplog_following = true;
    config.oplog_poll_interval_ms =
        config.oplog_poll_interval_ms > 0 ? config.oplog_poll_interval_ms : 1;
    auto service = std::make_unique<HotStandbyService>(config);
    service->SetBatchKvBackend(std::move(backend));
    return service;
}

}  // namespace

// ========== 6.1.1 Start/Stop tests ==========

TEST_F(HotStandbyServiceTest, TestStart) {
    auto backend = MakeBackendWithBatch(cluster_id_, 1, 1, 1);
    config_.enable_oplog_following = true;
    config_.oplog_poll_interval_ms = 1;
    service_ = CreateOplogFollowingStandby(config_, cluster_id_, backend);

    ASSERT_EQ(ErrorCode::OK,
              service_->Start("primary", oplog_endpoints_, cluster_id_));
    EXPECT_EQ(ha::StandbyPhase::kFollowing, service_->GetPhase());
    ASSERT_TRUE(WaitForAppliedSequence(*service_, 1));
    EXPECT_EQ(1u, service_->GetLatestAppliedSequenceId());
}

TEST_F(HotStandbyServiceTest, TestStart_AlreadyRunning) {
    service_ = CreateOplogReadyStandby(config_, cluster_id_);

    EXPECT_EQ(ErrorCode::OK,
              service_->Start("unused", "unused", "unused-cluster"));
    EXPECT_EQ(ha::StandbyPhase::kFollowing, service_->GetPhase());
}

TEST_F(HotStandbyServiceTest, TestStart_InvalidEtcdEndpoints) {
#ifdef STORE_USE_ETCD
    config_.enable_oplog_following = true;
    service_ = std::make_unique<HotStandbyService>(config_);

    const ErrorCode err = service_->Start("primary", "", cluster_id_);
    EXPECT_NE(ErrorCode::OK, err);
    EXPECT_EQ(ha::StandbyPhase::kFailed, service_->GetPhase());
#else
    GTEST_SKIP() << "Invalid etcd endpoint coverage requires STORE_USE_ETCD";
#endif
}

TEST_F(HotStandbyServiceTest,
       TestStart_OpLogFollowingRequiresEtcdWithoutInjectedBackend) {
#ifdef STORE_USE_ETCD
    GTEST_SKIP() << "Feature-gate coverage applies when STORE_USE_ETCD is OFF";
#else
    config_.enable_oplog_following = true;
    service_ = std::make_unique<HotStandbyService>(config_);

    const ErrorCode err =
        service_->Start("primary", oplog_endpoints_, cluster_id_);
    EXPECT_EQ(ErrorCode::INTERNAL_ERROR, err);
    EXPECT_EQ(ha::StandbyPhase::kFailed, service_->GetPhase());
#endif
}

TEST_F(HotStandbyServiceTest, TestStop_WhenNotRunning) {
    EXPECT_EQ(ha::StandbyPhase::kStopped, service_->GetPhase());
    service_->Stop();
    EXPECT_EQ(ha::StandbyPhase::kStopped, service_->GetPhase());
    service_->Stop();
    EXPECT_EQ(ha::StandbyPhase::kStopped, service_->GetPhase());
}

// ========== 6.1.2 State transition tests ==========

TEST_F(HotStandbyServiceTest, TestStateTransition_ConnectionFailed) {
    auto backend = MakeBackendWithBatch(cluster_id_, 1, 1, 1);
    config_.enable_oplog_following = true;
    config_.oplog_poll_interval_ms = 1;
    config_.batch_oplog_retry_timeout_sec = 0;
    service_ = CreateOplogFollowingStandby(config_, cluster_id_, backend);

    ASSERT_EQ(ErrorCode::OK,
              service_->Start("primary", oplog_endpoints_, cluster_id_));
    ASSERT_TRUE(WaitForAppliedSequence(*service_, 1));
    EXPECT_EQ(ha::StandbyPhase::kFollowing, service_->GetPhase());

    backend->SetGetError(ErrorCode::ETCD_OPERATION_ERROR);
    ASSERT_TRUE(WaitForPhase(*service_, ha::StandbyPhase::kFailed));
    EXPECT_EQ(ha::StandbyPhase::kFailed, service_->GetPhase());
    EXPECT_EQ(ErrorCode::ETCD_OPERATION_ERROR,
              service_->GetSyncStatus().last_error);
}

TEST_F(HotStandbyServiceTest, TestStateTransition_SyncFailed) {
    auto backend = MakeBackendWithBatch(cluster_id_, 1, 1, 1);
    config_.enable_oplog_following = true;
    config_.oplog_poll_interval_ms = 1;
    config_.batch_oplog_retry_timeout_sec = 0;
    service_ = CreateOplogFollowingStandby(config_, cluster_id_, backend);

    ASSERT_EQ(ErrorCode::OK,
              service_->Start("primary", oplog_endpoints_, cluster_id_));
    ASSERT_TRUE(WaitForAppliedSequence(*service_, 1));
    EXPECT_EQ(ha::StandbyPhase::kFollowing, service_->GetPhase());

    ASSERT_EQ(ErrorCode::OK, backend->Put(BuildBatchRecordKey(cluster_id_, 2),
                                          "not-a-valid-batch-record"));
    ASSERT_EQ(
        ErrorCode::OK,
        backend->Put(BuildDurablePrefixKey(cluster_id_),
                     EncodeDurablePrefix({.batch_id = 2, .last_seq = 2})));

    ASSERT_TRUE(WaitForPhase(*service_, ha::StandbyPhase::kFailed));
    EXPECT_NE(ErrorCode::OK, service_->GetSyncStatus().last_error);
}

// ========== 6.1.3 Sync status tests ==========

TEST_F(HotStandbyServiceTest, TestGetSyncStatus_InitialState) {
    StandbySyncStatus status = service_->GetSyncStatus();
    EXPECT_EQ(0u, status.applied_seq_id);
    EXPECT_EQ(0u, status.primary_seq_id);
    EXPECT_EQ(0u, status.lag_entries);
    EXPECT_EQ(ha::StandbyPhase::kStopped, status.phase);
    EXPECT_EQ(ErrorCode::OK, status.last_error);
}

TEST_F(HotStandbyServiceTest, TestGetSyncStatus_AfterSync) {
    auto backend = MakeBackendWithBatch(cluster_id_, 1, 1, 1);
    config_.enable_oplog_following = true;
    config_.oplog_poll_interval_ms = 1;
    service_ = CreateOplogFollowingStandby(config_, cluster_id_, backend);

    ASSERT_EQ(ErrorCode::OK,
              service_->Start("primary", oplog_endpoints_, cluster_id_));
    ASSERT_TRUE(WaitForAppliedSequence(*service_, 1));

    StandbySyncStatus status = service_->GetSyncStatus();
    EXPECT_EQ(ha::StandbyPhase::kFollowing, status.phase);
    EXPECT_EQ(1u, status.applied_seq_id);
    EXPECT_GE(status.primary_seq_id, status.applied_seq_id);
    EXPECT_EQ(ErrorCode::OK, status.last_error);
}

// ========== 6.1.4 Promotion tests ==========

TEST_F(HotStandbyServiceTest, TestPromoteAndDetach_WhenNotReady) {
    auto result = service_->PromoteAndDetach();
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS, result.error());
}

TEST_F(HotStandbyServiceTest, TestPromoteAndDetach_WhenReady) {
    service_ = CreateOplogReadyStandby(config_, cluster_id_);

    auto result = service_->PromoteAndDetach();
    ASSERT_TRUE(result.has_value()) << toString(result.error());
    EXPECT_EQ((DurablePrefix{.batch_id = 1, .last_seq = 1}),
              result->applied_cursor);
    EXPECT_EQ(1u, result->applied_seq_id());
    EXPECT_EQ(std::optional<ReplicaID>(0), result->max_replica_id);
    ASSERT_NE(nullptr, result->metadata_store);
    auto meta = result->metadata_store->GetObject("default", "batch_key_1");
    ASSERT_TRUE(meta.has_value());
    EXPECT_EQ(1024u, meta->size);
    EXPECT_TRUE(
        result->metadata_store->OpenSnapshotReader().Segments().empty());
    EXPECT_EQ(ha::StandbyPhase::kStopped, service_->GetPhase());
    EXPECT_EQ(1u, service_->GetLatestAppliedSequenceId());
}

// ========== 6.1.5 Warm start tests ==========

TEST_F(HotStandbyServiceTest, TestWarmStart_WithLocalState) {
    auto backend = MakeBackendWithBatch(cluster_id_, 1, 1, 1);
    config_.enable_oplog_following = true;
    config_.oplog_poll_interval_ms = 1;
    service_ = CreateOplogFollowingStandby(config_, cluster_id_, backend);

    ASSERT_EQ(ErrorCode::OK,
              service_->Start("primary", oplog_endpoints_, cluster_id_));
    ASSERT_TRUE(WaitForAppliedSequence(*service_, 1));
    EXPECT_GE(service_->GetMetadataCount(), 1u);
    service_->Stop();
    EXPECT_EQ(ha::StandbyPhase::kStopped, service_->GetPhase());
    auto& metrics = HAMetricManager::instance();
    metrics.set_oplog_applied_sequence_id(0);

    ASSERT_EQ(ErrorCode::OK,
              service_->Start("primary", oplog_endpoints_, cluster_id_));
    EXPECT_EQ(ha::StandbyPhase::kFollowing, service_->GetPhase());
    EXPECT_EQ(1u, service_->GetLatestAppliedSequenceId());
    EXPECT_GE(service_->GetMetadataCount(), 1u);
    EXPECT_EQ(1, metrics.get_oplog_applied_sequence_id());
}

TEST_F(HotStandbyServiceTest, TestWarmStart_WithoutLocalState) {
    auto backend = std::make_shared<FakeHaKvBackend>();
    ASSERT_EQ(
        ErrorCode::OK,
        backend->Put(BuildDurablePrefixKey(cluster_id_),
                     EncodeDurablePrefix({.batch_id = 0, .last_seq = 0})));
    config_.enable_oplog_following = true;
    config_.enable_snapshot_bootstrap = false;
    config_.oplog_poll_interval_ms = 1;
    service_ = CreateOplogFollowingStandby(config_, cluster_id_, backend);
    auto& metrics = HAMetricManager::instance();
    metrics.set_oplog_applied_sequence_id(42);

    ASSERT_EQ(ErrorCode::OK,
              service_->Start("primary", oplog_endpoints_, cluster_id_));
    EXPECT_EQ(ha::StandbyPhase::kFollowing, service_->GetPhase());
    EXPECT_EQ(0u, service_->GetLatestAppliedSequenceId());
    EXPECT_EQ(0u, service_->GetMetadataCount());
    EXPECT_EQ(0u, service_->GetSyncStatus().applied_seq_id);
    EXPECT_EQ(0, metrics.get_oplog_applied_sequence_id());
}

namespace {

class TestSnapshotObjectStore final : public SnapshotObjectStore {
   public:
    tl::expected<void, std::string> UploadBuffer(
        const std::string& key, const std::vector<uint8_t>& buffer) override {
        std::function<void(const std::string&)> hook;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            hook = on_upload_buffer_;
        }
        if (hook) hook(key);
        std::lock_guard<std::mutex> lock(mutex_);
        objects_[key] = buffer;
        return {};
    }
    tl::expected<void, std::string> DownloadBuffer(
        const std::string& key, std::vector<uint8_t>& buffer) override {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = objects_.find(key);
        if (it == objects_.end()) return tl::make_unexpected("not found");
        buffer = it->second;
        return {};
    }
    tl::expected<void, std::string> UploadString(
        const std::string& key, const std::string& value) override {
        std::lock_guard<std::mutex> lock(mutex_);
        objects_[key] = std::vector<uint8_t>(value.begin(), value.end());
        return {};
    }
    tl::expected<void, std::string> DownloadString(
        const std::string& key, std::string& value) override {
        std::vector<uint8_t> bytes;
        auto res = DownloadBuffer(key, bytes);
        if (!res) return res;
        value.assign(bytes.begin(), bytes.end());
        return {};
    }
    tl::expected<void, std::string> DeleteObjectsWithPrefix(
        const std::string& prefix) override {
        std::lock_guard<std::mutex> lock(mutex_);
        for (auto it = objects_.begin(); it != objects_.end();) {
            it = it->first.starts_with(prefix) ? objects_.erase(it)
                                               : std::next(it);
        }
        return {};
    }
    tl::expected<void, std::string> ListObjectsWithPrefix(
        const std::string& prefix, std::vector<std::string>& output) override {
        std::lock_guard<std::mutex> lock(mutex_);
        output.clear();
        for (const auto& [k, _] : objects_) {
            if (k.starts_with(prefix)) output.push_back(k);
        }
        return {};
    }
    tl::expected<SnapshotObjectInspection, std::string> InspectObject(
        const std::string& key) override {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = objects_.find(key);
        if (it == objects_.end()) return tl::make_unexpected("not found");
        return SnapshotObjectInspection{.stored_size = it->second.size(),
                                        .crc32c = std::nullopt};
    }
    std::string GetConnectionInfo() const override { return "test"; }
    void SetOnUploadBuffer(std::function<void(const std::string&)> hook) {
        std::lock_guard<std::mutex> lock(mutex_);
        on_upload_buffer_ = std::move(hook);
    }

   private:
    mutable std::mutex mutex_;
    std::map<std::string, std::vector<uint8_t>> objects_;
    std::function<void(const std::string&)> on_upload_buffer_;
};

class SnapshotCapableKvBackend final : public FakeHaKvBackend {
   public:
    bool SupportsTxn() const override { return true; }
    ErrorCode Txn(const KvTxn& txn) override {
        for (const auto& put : txn.puts) {
            Put(put.key, put.value);
        }
        return ErrorCode::OK;
    }
};

}  // namespace

TEST_F(HotStandbyServiceTest,
       BatchSnapshotCoordinatorInvokedAfterConsistentPoll) {
    auto backend = std::make_shared<SnapshotCapableKvBackend>();
    ASSERT_EQ(ErrorCode::OK,
              backend->Put(BuildBatchRecordKey(cluster_id_, 1),
                           EncodeOpLogBatchRecord(MakeCaptureBatch(1, 1))));
    ASSERT_EQ(
        ErrorCode::OK,
        backend->Put(BuildDurablePrefixKey(cluster_id_),
                     EncodeDurablePrefix({.batch_id = 1, .last_seq = 1})));
    ASSERT_EQ(ErrorCode::OK,
              backend->Put(BuildProducerViewKey(cluster_id_), "7"));
    ASSERT_EQ(
        ErrorCode::OK,
        backend->Put(ha::BuildBatchOpLogSnapshotMaintenanceKey(cluster_id_),
                     "101"));

    TestSnapshotObjectStore object_store;
    BatchOpLogSnapshotCoordinatorConfig coord_cfg;
    coord_cfg.snapshot_root = "snapshots";
    coord_cfg.snapshot_interval_seconds = 0;

    config_.enable_oplog_following = true;
    config_.oplog_poll_interval_ms = 5;
    HotStandbyService service(config_);
    service.SetBatchKvBackend(backend);
    service.AttachSnapshotCoordinator(
        std::make_unique<BatchOpLogSnapshotCoordinator>(
            *backend, object_store, cluster_id_, coord_cfg, [&] {
                return SnapshotMaintenanceLease::MakeForTesting(cluster_id_,
                                                                "101", 4);
            }));
    ASSERT_EQ(ErrorCode::OK, service.Start("", "", cluster_id_));

    const auto latest_key = ha::BuildBatchOpLogSnapshotLatestKey(cluster_id_);
    std::string latest_value;
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (backend->Get(latest_key, latest_value) != ErrorCode::OK &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    EXPECT_EQ(ErrorCode::OK, backend->Get(latest_key, latest_value));

    service.Stop();
}

TEST_F(HotStandbyServiceTest, PromotionCancelsInFlightPhase2SnapshotStage) {
    auto backend = std::make_shared<SnapshotCapableKvBackend>();
    MetadataPayload payload;
    payload.size = 64;
    const std::string encoded_payload =
        struct_pack::serialize<std::string>(payload);
    OpLogBatchRecord batch;
    batch.batch_id = 1;
    batch.first_seq = 1;
    batch.last_seq = 3;
    for (uint64_t seq = 1; seq <= 3; ++seq) {
        OpLogEntry entry;
        entry.sequence_id = seq;
        entry.op_type = OpType::PUT_END;
        entry.tenant_id = "tenant";
        entry.object_key = "stage-obj-" + std::to_string(seq);
        entry.payload = encoded_payload;
        entry.checksum = ComputeOpLogChecksum(entry.payload);
        batch.entries.push_back(std::move(entry));
    }
    ASSERT_EQ(ErrorCode::OK, backend->Put(BuildBatchRecordKey(cluster_id_, 1),
                                          EncodeOpLogBatchRecord(batch)));
    ASSERT_EQ(
        ErrorCode::OK,
        backend->Put(BuildDurablePrefixKey(cluster_id_),
                     EncodeDurablePrefix({.batch_id = 1, .last_seq = 3})));
    ASSERT_EQ(ErrorCode::OK,
              backend->Put(BuildProducerViewKey(cluster_id_), "7"));
    ASSERT_EQ(
        ErrorCode::OK,
        backend->Put(ha::BuildBatchOpLogSnapshotMaintenanceKey(cluster_id_),
                     "101"));

    std::mutex gate_mu;
    std::condition_variable gate_cv;
    bool chunk_entered = false;
    bool chunk_released = false;
    std::atomic<size_t> chunk_uploads{0};
    TestSnapshotObjectStore object_store;
    object_store.SetOnUploadBuffer([&](const std::string& key) {
        if (key.find("/objects/") == std::string::npos) return;
        if (chunk_uploads.fetch_add(1) == 0) {
            std::unique_lock<std::mutex> lock(gate_mu);
            chunk_entered = true;
            gate_cv.notify_all();
            gate_cv.wait(lock, [&] { return chunk_released; });
        }
    });

    BatchOpLogSnapshotCoordinatorConfig coord_cfg;
    coord_cfg.snapshot_root = "snapshots";
    coord_cfg.snapshot_interval_seconds = 0;
    coord_cfg.chunk_object_count = 1;

    config_.enable_oplog_following = true;
    config_.oplog_poll_interval_ms = 5;
    HotStandbyService service(config_);
    std::future<tl::expected<ha::PromotionContext, ErrorCode>> promote_future;
    struct GateReleaseGuard {
        std::mutex& mu;
        std::condition_variable& cv;
        bool& released;
        ~GateReleaseGuard() {
            {
                std::lock_guard<std::mutex> lock(mu);
                released = true;
            }
            cv.notify_all();
        }
    } release_gate{gate_mu, gate_cv, chunk_released};

    service.SetBatchKvBackend(backend);
    service.SetBatchOpLogSnapshotProvider(
        std::make_unique<BatchOpLogSnapshotProvider>(
            cluster_id_, *backend, object_store, "snapshots"));
    service.AttachSnapshotCoordinator(
        std::make_unique<BatchOpLogSnapshotCoordinator>(
            *backend, object_store, cluster_id_, coord_cfg, [&] {
                return SnapshotMaintenanceLease::MakeForTesting(cluster_id_,
                                                                "101", 4);
            }));
    ASSERT_EQ(ErrorCode::OK, service.Start("", "", cluster_id_));

    {
        std::unique_lock<std::mutex> lock(gate_mu);
        ASSERT_TRUE(gate_cv.wait_for(lock, std::chrono::seconds(5),
                                     [&] { return chunk_entered; }));
    }

    promote_future = std::async(std::launch::async,
                                [&] { return service.PromoteAndDetach(); });
    const auto state_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (service.GetPhase() != ha::StandbyPhase::kPromoting &&
           std::chrono::steady_clock::now() < state_deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_EQ(ha::StandbyPhase::kPromoting, service.GetPhase());
    {
        std::lock_guard<std::mutex> lock(gate_mu);
        chunk_released = true;
    }
    gate_cv.notify_all();

    ASSERT_EQ(std::future_status::ready,
              promote_future.wait_for(std::chrono::seconds(5)));
    auto handoff = promote_future.get();
    ASSERT_TRUE(handoff.has_value()) << toString(handoff.error());
    EXPECT_EQ(3u, handoff->applied_cursor.last_seq);
    service.Stop();

    EXPECT_EQ(1u, chunk_uploads.load());
    std::string latest_value;
    EXPECT_NE(ErrorCode::OK,
              backend->Get(ha::BuildBatchOpLogSnapshotLatestKey(cluster_id_),
                           latest_value));
}

// ========== 6.1.7 Replication loop tests ==========

TEST_F(HotStandbyServiceTest, TestReplicationLoop_UpdatesMetrics) {
    auto backend = MakeBackendWithBatch(cluster_id_, 1, 1, 1);
    config_.enable_oplog_following = true;
    config_.oplog_poll_interval_ms = 1;
    service_ = CreateOplogFollowingStandby(config_, cluster_id_, backend);

    ASSERT_EQ(ErrorCode::OK,
              service_->Start("primary", oplog_endpoints_, cluster_id_));
    ASSERT_TRUE(WaitForAppliedSequence(*service_, 1));
    EXPECT_EQ(static_cast<int64_t>(ha::StandbyPhase::kFollowing),
              HAMetricManager::instance().get_standby_state());
    EXPECT_GE(service_->GetSyncStatus().applied_seq_id, 1u);
    service_->Stop();
    EXPECT_EQ(ha::StandbyPhase::kStopped, service_->GetPhase());
}

// ========== Issue 2 fail-closed catch-up ==========

TEST_F(HotStandbyServiceTest, BatchRecordRetriesTransientBackendFailure) {
    const std::string cluster_id = "batch-standby-transient-retry";
    auto batch_backend = std::make_shared<FakeHaKvBackend>();
    ASSERT_EQ(ErrorCode::OK,
              batch_backend->Put(
                  BuildDurablePrefixKey(cluster_id),
                  EncodeDurablePrefix({.batch_id = 1, .last_seq = 1})));
    ASSERT_EQ(ErrorCode::OK,
              batch_backend->Put(BuildBatchRecordKey(cluster_id, 1),
                                 EncodeOpLogBatchRecord(MakeBatch(1, 1, 1))));
    batch_backend->FailNextGet(ErrorCode::ETCD_OPERATION_ERROR);

    HotStandbyConfig config = config_;
    config.enable_snapshot_bootstrap = false;
    config.oplog_poll_interval_ms = 1;
    config.batch_oplog_retry_timeout_sec = 1;

    auto service = std::make_unique<HotStandbyService>(config);
    service->SetBatchKvBackend(batch_backend);
    ASSERT_EQ(ErrorCode::OK,
              service->Start("primary_unused", "unused", cluster_id));

    for (int i = 0;
         i < 100 && (service->GetLatestAppliedSequenceId() < 1 ||
                     service->GetSyncStatus().last_error != ErrorCode::OK);
         ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }

    EXPECT_EQ(ha::StandbyPhase::kFollowing, service->GetPhase());
    EXPECT_EQ(1u, service->GetLatestAppliedSequenceId());
    EXPECT_EQ(ErrorCode::OK, service->GetSyncStatus().last_error);
    service->Stop();
}

TEST_F(HotStandbyServiceTest, BatchRecordRetryTimeoutTransitionsToFailed) {
    auto batch_backend = std::make_shared<FakeHaKvBackend>();
    batch_backend->SetGetError(ErrorCode::ETCD_OPERATION_ERROR);

    HotStandbyConfig config = config_;
    config.enable_snapshot_bootstrap = false;
    config.oplog_poll_interval_ms = 1;
    config.batch_oplog_retry_timeout_sec = 0;

    auto service = std::make_unique<HotStandbyService>(config);
    service->SetBatchKvBackend(batch_backend);
    ASSERT_EQ(ErrorCode::OK, service->Start("primary_unused", "unused",
                                            "batch-standby-timeout"));

    for (int i = 0; i < 100 && service->GetPhase() != ha::StandbyPhase::kFailed;
         ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }

    EXPECT_EQ(ha::StandbyPhase::kFailed, service->GetPhase());
    EXPECT_EQ(ErrorCode::ETCD_OPERATION_ERROR,
              service->GetSyncStatus().last_error);
    service->Stop();
}

TEST_F(HotStandbyServiceTest,
       SerializableSuffixLagUsesStrongRevalidationAndContinues) {
    const std::string cluster_id = "batch-standby-lagged-suffix";
    auto batch_backend = std::make_shared<FakeHaKvBackend>();
    ASSERT_EQ(ErrorCode::OK,
              batch_backend->Put(
                  BuildDurablePrefixKey(cluster_id),
                  EncodeDurablePrefix({.batch_id = 2, .last_seq = 2})));
    ASSERT_EQ(ErrorCode::OK,
              batch_backend->Put(BuildBatchRecordKey(cluster_id, 1),
                                 EncodeOpLogBatchRecord(MakeBatch(1, 1, 1))));
    ASSERT_EQ(ErrorCode::OK,
              batch_backend->Put(BuildBatchRecordKey(cluster_id, 2),
                                 EncodeOpLogBatchRecord(MakeBatch(2, 2, 2))));
    batch_backend->StaleNextSerializableRange();

    HotStandbyConfig config = config_;
    config.enable_snapshot_bootstrap = false;
    config.oplog_poll_interval_ms = 1;
    config.batch_oplog_retry_timeout_sec = 0;

    auto service = std::make_unique<HotStandbyService>(config);
    service->SetBatchKvBackend(batch_backend);
    ASSERT_EQ(ErrorCode::OK,
              service->Start("primary_unused", "unused", cluster_id));

    for (int i = 0; i < 100 && service->GetLatestAppliedSequenceId() < 2; ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }

    EXPECT_EQ(ha::StandbyPhase::kFollowing, service->GetPhase());
    EXPECT_EQ(2u, service->GetLatestAppliedSequenceId());
    EXPECT_EQ(1, batch_backend->serializable_range_calls());
    EXPECT_EQ(1, batch_backend->range_calls());
    service->Stop();
}

TEST_F(HotStandbyServiceTest,
       PersistentSuffixGapIsStronglyRevalidatedBeforeFailure) {
    const std::string cluster_id = "batch-standby-missing-suffix";
    auto batch_backend = std::make_shared<FakeHaKvBackend>();
    ASSERT_EQ(ErrorCode::OK,
              batch_backend->Put(
                  BuildDurablePrefixKey(cluster_id),
                  EncodeDurablePrefix({.batch_id = 2, .last_seq = 2})));
    ASSERT_EQ(ErrorCode::OK,
              batch_backend->Put(BuildBatchRecordKey(cluster_id, 1),
                                 EncodeOpLogBatchRecord(MakeBatch(1, 1, 1))));

    HotStandbyConfig config = config_;
    config.enable_snapshot_bootstrap = false;
    config.oplog_poll_interval_ms = 1;
    config.batch_oplog_retry_timeout_sec = 0;

    auto service = std::make_unique<HotStandbyService>(config);
    service->SetBatchKvBackend(batch_backend);
    ASSERT_EQ(ErrorCode::OK,
              service->Start("primary_unused", "unused", cluster_id));

    for (int i = 0; i < 100 && service->GetPhase() != ha::StandbyPhase::kFailed;
         ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }

    EXPECT_EQ(ha::StandbyPhase::kFailed, service->GetPhase());
    EXPECT_EQ(ErrorCode::INCOMPLETE_OPLOG_CATCH_UP,
              service->GetSyncStatus().last_error);
    service->Stop();
}

TEST_F(HotStandbyServiceTest,
       RevalidatesSuffixLagDespiteContinuousBatchProgress) {
    auto backend = std::make_shared<AdvancingSuffixLagBackend>(
        cluster_id_, std::make_shared<FakeHaKvBackend>());
    backend->StartLagging(1, std::chrono::seconds(5), 3);
    config_.enable_snapshot_bootstrap = false;
    config_.enable_oplog_following = true;
    config_.oplog_poll_interval_ms = 1;
    config_.batch_oplog_retry_timeout_sec = 1;
    config_.oplog_standby_max_batches_per_poll = 2;
    service_ = CreateOplogFollowingStandby(config_, cluster_id_, backend);
    ASSERT_EQ(ErrorCode::OK, service_->Start("", "", cluster_id_));

    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(3);
    while ((service_->GetSyncStatus().applied_seq_id < 2 ||
            service_->GetSyncStatus().lag_entries != 0) &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    EXPECT_GE(service_->GetLatestAppliedSequenceId(), 2u);
    EXPECT_EQ(0u, service_->GetSyncStatus().lag_entries);
    EXPECT_EQ(ha::StandbyPhase::kFollowing, service_->GetPhase());
}

TEST_F(HotStandbyServiceTest,
       PromotionRevalidatesSuffixLagDespiteContinuousBatchProgress) {
    auto inner = std::make_shared<FakeHaKvBackend>();
    auto backend =
        std::make_shared<AdvancingSuffixLagBackend>(cluster_id_, inner);
    ASSERT_EQ(
        ErrorCode::OK,
        backend->Put(BuildDurablePrefixKey(cluster_id_),
                     EncodeDurablePrefix({.batch_id = 0, .last_seq = 0})));
    config_.enable_snapshot_bootstrap = false;
    config_.enable_oplog_following = true;
    config_.oplog_poll_interval_ms = 60000;
    config_.batch_oplog_retry_timeout_sec = 1;
    config_.oplog_standby_max_batches_per_poll = 2;
    service_ = CreateOplogFollowingStandby(config_, cluster_id_, backend);
    LocalFileSnapshotObjectStore objects("/tmp/mooncake-suffix-lag-promotion");
    service_->SetBatchOpLogSnapshotProvider(
        std::make_unique<BatchOpLogSnapshotProvider>(cluster_id_, *backend,
                                                     objects, "snapshots"));
    ASSERT_EQ(ErrorCode::OK, service_->Start("", "", cluster_id_));
    // Wait until the initial poll parks in the long poll interval.
    const auto poll_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (inner->get_calls() < 2 &&
           std::chrono::steady_clock::now() < poll_deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    backend->StartLagging(1, std::chrono::seconds(5), 3);

    auto handoff = service_->PromoteAndDetach();

    ASSERT_TRUE(handoff.has_value());
    EXPECT_GE(handoff->applied_cursor.batch_id, 2u);
    EXPECT_EQ(handoff->applied_cursor.batch_id,
              handoff->applied_cursor.last_seq);
}

TEST_F(HotStandbyServiceTest, BatchRecordCanRestartAfterRetryTimeout) {
    auto batch_backend = std::make_shared<FakeHaKvBackend>();
    batch_backend->SetGetError(ErrorCode::ETCD_OPERATION_ERROR);

    HotStandbyConfig config = config_;
    config.enable_snapshot_bootstrap = false;
    config.oplog_poll_interval_ms = 1;
    config.batch_oplog_retry_timeout_sec = 0;

    auto service = std::make_unique<HotStandbyService>(config);
    service->SetBatchKvBackend(batch_backend);
    ASSERT_EQ(ErrorCode::OK, service->Start("primary_unused", "unused",
                                            "batch-standby-restart"));
    for (int i = 0; i < 100 && service->GetPhase() != ha::StandbyPhase::kFailed;
         ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }
    ASSERT_EQ(ha::StandbyPhase::kFailed, service->GetPhase());

    batch_backend->SetGetError(ErrorCode::OK);
    ASSERT_EQ(ErrorCode::OK, service->Start("primary_unused", "unused",
                                            "batch-standby-restart"));

    EXPECT_EQ(ha::StandbyPhase::kFollowing, service->GetPhase());
    EXPECT_EQ(ErrorCode::OK, service->GetSyncStatus().last_error);
    service->Stop();
}

class PromotionCatchUpTest : public HotStandbyServiceTest {
   protected:
    void SetUp() override {
        HotStandbyServiceTest::SetUp();
        config_.enable_oplog_following = true;
        config_.enable_snapshot_bootstrap = false;
        config_.oplog_poll_interval_ms = 1;

        batch_backend_ = std::make_shared<FakeHaKvBackend>();
        service_ = std::make_unique<HotStandbyService>(config_);
        service_->SetBatchKvBackend(batch_backend_);
    }

    std::shared_ptr<FakeHaKvBackend> batch_backend_;
};

#ifdef STORE_USE_ETCD
TEST_F(HotStandbyServiceTest,
       BatchRecordStandbyPollsDurablePrefixInReplicationLoop) {
    const std::string etcd_endpoints = "127.0.0.1:2379";
    auto connect_err =
        EtcdHelper::ConnectToEtcdStoreClient(etcd_endpoints.c_str());
    if (connect_err != ErrorCode::OK) {
        GTEST_SKIP() << "etcd is unavailable: " << toString(connect_err);
    }

    const std::string cluster_id =
        "batch-standby-loop-" + UuidToString(generate_uuid());
    EtcdHaKvBackend backend;
    OpLogBatchStorage storage(cluster_id, backend);
    DurablePrefix prefix;
    auto init_err = storage.InitDurablePrefix(prefix);
    if (init_err != ErrorCode::OK) {
        GTEST_SKIP() << "etcd is unavailable: " << toString(init_err);
    }
    ASSERT_EQ(ErrorCode::OK,
              storage.WriteBatchAndAdvancePrefix(
                  MakeBatch(prefix.batch_id + 1, prefix.last_seq + 1,
                            prefix.last_seq + 1),
                  prefix));

    HotStandbyConfig config = config_;
    config.enable_snapshot_bootstrap = false;
    config.enable_oplog_following = true;
    config.oplog_poll_interval_ms = 10;

    auto service = std::make_unique<HotStandbyService>(config);
    ASSERT_EQ(ErrorCode::OK,
              service->Start("primary_unused", etcd_endpoints, cluster_id));

    const uint64_t expected_seq = prefix.last_seq + 1;
    constexpr int kMaxAttempts = 100;
    for (int i = 0; i < kMaxAttempts &&
                    service->GetLatestAppliedSequenceId() < expected_seq;
         ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }

    EXPECT_GE(service->GetLatestAppliedSequenceId(), expected_seq);
    service->Stop();
}
#endif

TEST_F(PromotionCatchUpTest, UsesDurablePrefixLastSeqAsCatchUpTarget) {
    ASSERT_EQ(ErrorCode::OK,
              batch_backend_->Put(
                  BuildDurablePrefixKey(cluster_id_),
                  EncodeDurablePrefix({.batch_id = 1, .last_seq = 2})));
    ASSERT_EQ(ErrorCode::OK,
              batch_backend_->Put(BuildBatchRecordKey(cluster_id_, 1),
                                  EncodeOpLogBatchRecord(MakeBatch(1, 1, 2))));

    ASSERT_EQ(ErrorCode::OK,
              service_->Start("", oplog_endpoints_, cluster_id_));
    EXPECT_EQ(ha::StandbyPhase::kFollowing, service_->GetPhase());

    auto promoted = service_->PromoteAndDetach();
    ASSERT_TRUE(promoted.has_value()) << toString(promoted.error());
    EXPECT_EQ(2u, promoted->applied_seq_id());
}

TEST_F(PromotionCatchUpTest, RetriesTransientDurablePrefixReadFailure) {
    config_.batch_oplog_retry_timeout_sec = 1;
    auto batch_backend = std::make_shared<FakeHaKvBackend>();
    ASSERT_EQ(ErrorCode::OK,
              batch_backend->Put(
                  BuildDurablePrefixKey(cluster_id_),
                  EncodeDurablePrefix({.batch_id = 1, .last_seq = 1})));
    ASSERT_EQ(ErrorCode::OK,
              batch_backend->Put(BuildBatchRecordKey(cluster_id_, 1),
                                 EncodeOpLogBatchRecord(MakeBatch(1, 1, 1))));
    service_ = std::make_unique<HotStandbyService>(config_);
    service_->SetBatchKvBackend(batch_backend);

    ASSERT_EQ(ErrorCode::OK,
              service_->Start("", oplog_endpoints_, cluster_id_));
    batch_backend->FailNextGet(ErrorCode::ETCD_OPERATION_ERROR);

    auto promoted = service_->PromoteAndDetach();
    ASSERT_TRUE(promoted.has_value()) << toString(promoted.error());
    EXPECT_EQ(1u, promoted->applied_seq_id());
}

TEST_F(PromotionCatchUpTest, MissingDurablePrefixPromotesAtSequenceZero) {
    ASSERT_EQ(ErrorCode::OK,
              service_->Start("", oplog_endpoints_, cluster_id_));
    ASSERT_EQ(ha::StandbyPhase::kFollowing, service_->GetPhase());
    auto promoted = service_->PromoteAndDetach();
    ASSERT_TRUE(promoted.has_value()) << toString(promoted.error());
    EXPECT_EQ(0u, promoted->applied_seq_id());
}

TEST_F(PromotionCatchUpTest, CatchesUpPrefixThatAppearsBeforePromotion) {
    const DurablePrefix initial_prefix{.batch_id = 0, .last_seq = 0};
    ASSERT_EQ(ErrorCode::OK,
              batch_backend_->Put(BuildDurablePrefixKey(cluster_id_),
                                  EncodeDurablePrefix(initial_prefix)));
    ASSERT_EQ(ErrorCode::OK,
              service_->Start("", oplog_endpoints_, cluster_id_));
    ASSERT_EQ(ha::StandbyPhase::kFollowing, service_->GetPhase());

    OpLogBatchStorage storage(cluster_id_, *batch_backend_);
    ASSERT_EQ(ErrorCode::OK, storage.WriteBatchAndAdvancePrefix(
                                 MakeBatch(1, 1, 1), initial_prefix));

    auto promoted = service_->PromoteAndDetach();
    ASSERT_TRUE(promoted.has_value()) << toString(promoted.error());
    EXPECT_EQ(1u, promoted->applied_seq_id());
}

TEST_F(PromotionCatchUpTest, RevalidatesSuffixBeforeLegacyDeadlineAcrossPages) {
    class LaggingBackend final : public FakeHaKvBackend {
       public:
        ErrorCode RangeSerializable(std::string_view begin,
                                    std::string_view end, size_t limit,
                                    std::vector<KvPair>& output) override {
            if (lagging.load()) {
                output.clear();
                return ErrorCode::OK;
            }
            return FakeHaKvBackend::RangeSerializable(begin, end, limit,
                                                      output);
        }
        std::atomic<bool> lagging{false};
    };
    auto backend = std::make_shared<LaggingBackend>();
    ASSERT_EQ(
        ErrorCode::OK,
        backend->Put(BuildDurablePrefixKey(cluster_id_),
                     EncodeDurablePrefix({.batch_id = 0, .last_seq = 0})));
    config_.oplog_standby_max_batches_per_poll = 1;
    config_.oplog_poll_interval_ms = 60000;
    config_.batch_oplog_retry_timeout_sec = 180;
    service_ = std::make_unique<HotStandbyService>(config_);
    service_->SetBatchKvBackend(backend);
    ASSERT_EQ(ErrorCode::OK, service_->Start("", "", cluster_id_));
    const auto poll_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (backend->get_calls() < 2 &&
           std::chrono::steady_clock::now() < poll_deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    for (uint64_t id = 1; id <= 3; ++id) {
        ASSERT_EQ(ErrorCode::OK,
                  backend->Put(BuildBatchRecordKey(cluster_id_, id),
                               EncodeOpLogBatchRecord(MakeBatch(id, id, id))));
    }
    ASSERT_EQ(
        ErrorCode::OK,
        backend->Put(BuildDurablePrefixKey(cluster_id_),
                     EncodeDurablePrefix({.batch_id = 3, .last_seq = 3})));
    backend->lagging.store(true);
    auto promoted = std::async(std::launch::async,
                               [this] { return service_->PromoteAndDetach(); });

    const auto status = promoted.wait_for(std::chrono::seconds(1));
    backend->lagging.store(false);
    auto result = promoted.get();

    EXPECT_EQ(std::future_status::ready, status);
    ASSERT_TRUE(result.has_value()) << toString(result.error());
    EXPECT_EQ(3u, result->applied_seq_id());
    ASSERT_NE(nullptr, result->metadata_store);
    EXPECT_EQ(3u, result->metadata_store->GetKeyCount());
    EXPECT_GE(backend->range_calls(), 3);
}

TEST_F(PromotionCatchUpTest, PaginatesBatchRecords) {
    constexpr uint64_t kBatchCount = 1025;
    auto batch_backend = std::make_shared<FakeHaKvBackend>();
    ASSERT_EQ(
        ErrorCode::OK,
        batch_backend->Put(BuildDurablePrefixKey(cluster_id_),
                           EncodeDurablePrefix({.batch_id = kBatchCount,
                                                .last_seq = kBatchCount})));
    for (uint64_t id = 1; id <= kBatchCount; ++id) {
        ASSERT_EQ(
            ErrorCode::OK,
            batch_backend->Put(BuildBatchRecordKey(cluster_id_, id),
                               EncodeOpLogBatchRecord(MakeBatch(id, id, id))));
    }
    config_.batch_oplog_retry_timeout_sec = 0;
    service_ = std::make_unique<HotStandbyService>(config_);
    service_->SetBatchKvBackend(batch_backend);

    ASSERT_EQ(ErrorCode::OK,
              service_->Start("", oplog_endpoints_, cluster_id_));
    EXPECT_EQ(ha::StandbyPhase::kFollowing, service_->GetPhase());

    auto promoted = service_->PromoteAndDetach();
    ASSERT_TRUE(promoted.has_value()) << toString(promoted.error());
    EXPECT_EQ(kBatchCount, promoted->applied_seq_id());
}

TEST_F(PromotionCatchUpTest, FailsPromotionWhenDurablePrefixUnreadable) {
    ASSERT_EQ(ErrorCode::OK,
              service_->Start("", oplog_endpoints_, cluster_id_));
    batch_backend_->SetGetError(ErrorCode::PERSISTENT_FAIL);

    auto promoted = service_->PromoteAndDetach();
    ASSERT_FALSE(promoted.has_value());
    EXPECT_EQ(ErrorCode::INCOMPLETE_OPLOG_CATCH_UP, promoted.error());
    EXPECT_EQ(ha::StandbyPhase::kFailed, service_->GetPhase());
}

TEST_F(PromotionCatchUpTest, FailsPromotionWhenTargetBatchUnreadable) {
    ASSERT_EQ(ErrorCode::OK,
              service_->Start("", oplog_endpoints_, cluster_id_));
    ASSERT_EQ(ErrorCode::OK,
              batch_backend_->Put(
                  BuildDurablePrefixKey(cluster_id_),
                  EncodeDurablePrefix({.batch_id = 1, .last_seq = 1})));
    batch_backend_->SetRangeError(ErrorCode::PERSISTENT_FAIL);

    auto promoted = service_->PromoteAndDetach();
    ASSERT_FALSE(promoted.has_value());
    EXPECT_EQ(ErrorCode::INCOMPLETE_OPLOG_CATCH_UP, promoted.error());
    EXPECT_EQ(ha::StandbyPhase::kFailed, service_->GetPhase());
}

TEST_F(PromotionCatchUpTest, PersistentSuffixGapEscalatesOnceAndFailsFast) {
    // When a durable prefix points to a genuinely missing batch, promotion
    // catch-up must escalate once from SERIALIZABLE to LINEARIZABLE and fail
    // fast without waiting out batch_oplog_retry_timeout_sec.
    config_.oplog_poll_interval_ms = 60000;
    config_.batch_oplog_retry_timeout_sec = 5;
    service_ = std::make_unique<HotStandbyService>(config_);
    service_->SetBatchKvBackend(batch_backend_);
    ASSERT_EQ(ErrorCode::OK,
              service_->Start("", oplog_endpoints_, cluster_id_));
    const auto poll_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (batch_backend_->get_calls() < 2 &&
           std::chrono::steady_clock::now() < poll_deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_EQ(ErrorCode::OK,
              batch_backend_->Put(
                  BuildDurablePrefixKey(cluster_id_),
                  EncodeDurablePrefix({.batch_id = 1, .last_seq = 1})));

    const int serializable_before = batch_backend_->serializable_range_calls();
    const int linearizable_before = batch_backend_->range_calls();
    const auto started_at = std::chrono::steady_clock::now();
    auto promoted = service_->PromoteAndDetach();
    const auto elapsed = std::chrono::steady_clock::now() - started_at;
    ASSERT_FALSE(promoted.has_value());
    EXPECT_EQ(ErrorCode::INCOMPLETE_OPLOG_CATCH_UP, promoted.error());
    EXPECT_EQ(ha::StandbyPhase::kFailed, service_->GetPhase());
    EXPECT_EQ(1,
              batch_backend_->serializable_range_calls() - serializable_before);
    EXPECT_EQ(1, batch_backend_->range_calls() - linearizable_before);
    EXPECT_LT(elapsed, std::chrono::seconds(2));
}

TEST_F(PromotionCatchUpTest, RetryableCatchUpErrorBacksOffUntilTimeout) {
    // Persistent retryable KV errors during final catch-up must use
    // exponential backoff and terminate at batch_oplog_retry_timeout_sec.
    config_.oplog_poll_interval_ms = 50;
    config_.batch_oplog_retry_timeout_sec = 1;
    service_ = std::make_unique<HotStandbyService>(config_);
    service_->SetBatchKvBackend(batch_backend_);
    ASSERT_EQ(ErrorCode::OK,
              service_->Start("", oplog_endpoints_, cluster_id_));
    const auto poll_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (batch_backend_->get_calls() < 2 &&
           std::chrono::steady_clock::now() < poll_deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }

    batch_backend_->SetGetError(ErrorCode::ETCD_OPERATION_ERROR);
    const int get_calls_before = batch_backend_->get_calls();
    const auto started_at = std::chrono::steady_clock::now();
    auto promoted = service_->PromoteAndDetach();
    const auto elapsed = std::chrono::steady_clock::now() - started_at;
    ASSERT_FALSE(promoted.has_value());
    EXPECT_EQ(ErrorCode::INCOMPLETE_OPLOG_CATCH_UP, promoted.error());
    EXPECT_EQ(ha::StandbyPhase::kFailed, service_->GetPhase());
    const int retry_calls = batch_backend_->get_calls() - get_calls_before;
    EXPECT_GE(retry_calls, 3);
    EXPECT_LE(retry_calls, 12);
    EXPECT_GE(elapsed, std::chrono::milliseconds(800));
}

TEST_F(PromotionCatchUpTest,
       WarmRestartAlignsCursorAcrossPagesBeforePromotion) {
    // After a non-snapshot warm restart, local metadata is already at seq 3
    // while the fresh OpLogBatchStandbyReader starts at batch_id 0. Promotion
    // catch-up must finish aligning (batch_id, last_seq) across pages and
    // suffix-lag escalation instead of returning early on local_seq >= prefix.
    for (uint64_t id = 1; id <= 3; ++id) {
        ASSERT_EQ(
            ErrorCode::OK,
            batch_backend_->Put(BuildBatchRecordKey(cluster_id_, id),
                                EncodeOpLogBatchRecord(MakeBatch(id, id, id))));
    }
    ASSERT_EQ(ErrorCode::OK,
              batch_backend_->Put(
                  BuildDurablePrefixKey(cluster_id_),
                  EncodeDurablePrefix({.batch_id = 3, .last_seq = 3})));

    config_.enable_snapshot_bootstrap = false;
    config_.enable_oplog_following = true;
    config_.oplog_standby_max_batches_per_poll = 1;
    config_.oplog_poll_interval_ms = 60000;
    config_.batch_oplog_retry_timeout_sec = 2;
    service_ = std::make_unique<HotStandbyService>(config_);
    service_->SetBatchKvBackend(batch_backend_);

    ASSERT_EQ(ErrorCode::OK,
              service_->Start("", oplog_endpoints_, cluster_id_));
    ASSERT_TRUE(WaitForAppliedSequence(*service_, 3));
    EXPECT_EQ(3u, service_->GetMetadataCount());
    service_->Stop();

    // Pause the warm-restarted ReplicationLoop on its initial serializable
    // poll (WAITING_FOR_SUFFIX -> sleep 60s) so the fresh reader still has no
    // applied cursor when PromoteAndDetach() begins.
    const int serializable_before = batch_backend_->serializable_range_calls();
    batch_backend_->StaleNextSerializableRange();
    ASSERT_EQ(ErrorCode::OK,
              service_->Start("", oplog_endpoints_, cluster_id_));
    const auto poll_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (batch_backend_->serializable_range_calls() <
               serializable_before + 1 &&
           std::chrono::steady_clock::now() < poll_deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_GE(batch_backend_->serializable_range_calls(),
              serializable_before + 1);

    // Also inject one stale serializable read during FinalCatchUpLocked() so
    // promotion exercises both WAITING_FOR_SUFFIX escalation and multi-page
    // cursor alignment on the warm-started reader.
    batch_backend_->StaleNextSerializableRange();
    const int linearizable_before = batch_backend_->range_calls();
    auto promoted = service_->PromoteAndDetach();
    ASSERT_TRUE(promoted.has_value()) << toString(promoted.error());
    EXPECT_EQ((DurablePrefix{.batch_id = 3, .last_seq = 3}),
              promoted->applied_cursor);
    EXPECT_EQ(3u, promoted->applied_seq_id());
    ASSERT_NE(nullptr, promoted->metadata_store);
    EXPECT_EQ(3u, promoted->metadata_store->GetKeyCount());
    EXPECT_GE(batch_backend_->range_calls() - linearizable_before, 3);
}

TEST_F(PromotionCatchUpTest,
       NonSnapshotPromotionFailureResumesAndClearsPreservedCursor) {
    // Apply PUT + REMOVE so the store has 0 keys at applied_seq=2, then fail
    // promotion catch-up on a missing batch 3. Restart must resume cleanly
    // from the preserved cursor, consume the one-shot flag, and allow a later
    // cold Start() after a successful PromoteAndDetach().
    config_.batch_oplog_retry_timeout_sec = 0;
    service_ = std::make_unique<HotStandbyService>(config_);
    service_->SetBatchKvBackend(batch_backend_);

    ASSERT_EQ(ErrorCode::OK,
              batch_backend_->Put(BuildBatchRecordKey(cluster_id_, 1),
                                  EncodeOpLogBatchRecord(MakeCaptureBatch(
                                      1, 1, OpType::PUT_END, "ephemeral",
                                      MakeValidPayload()))));
    ASSERT_EQ(ErrorCode::OK,
              batch_backend_->Put(BuildBatchRecordKey(cluster_id_, 2),
                                  EncodeOpLogBatchRecord(MakeCaptureBatch(
                                      2, 2, OpType::REMOVE, "ephemeral"))));
    ASSERT_EQ(ErrorCode::OK,
              batch_backend_->Put(
                  BuildDurablePrefixKey(cluster_id_),
                  EncodeDurablePrefix({.batch_id = 2, .last_seq = 2})));

    ASSERT_EQ(ErrorCode::OK,
              service_->Start("", oplog_endpoints_, cluster_id_));
    ASSERT_TRUE(WaitForAppliedSequence(*service_, 2));
    EXPECT_EQ(0u, service_->GetMetadataCount());

    // Advance durable prefix without writing batch 3 so promotion catch-up
    // fails and preserves the applied cursor {batch_id=2, last_seq=2}.
    ASSERT_EQ(ErrorCode::OK,
              batch_backend_->Put(
                  BuildDurablePrefixKey(cluster_id_),
                  EncodeDurablePrefix({.batch_id = 3, .last_seq = 3})));
    auto failed_promote = service_->PromoteAndDetach();
    ASSERT_FALSE(failed_promote.has_value());
    EXPECT_EQ(ErrorCode::INCOMPLETE_OPLOG_CATCH_UP, failed_promote.error());
    EXPECT_EQ(ha::StandbyPhase::kFailed, service_->GetPhase());

    // Publish batch 3 and restart: preserved cursor must resume cleanly even
    // though the store currently has 0 keys.
    ASSERT_EQ(ErrorCode::OK,
              batch_backend_->Put(
                  BuildBatchRecordKey(cluster_id_, 3),
                  EncodeOpLogBatchRecord(MakeCaptureBatch(
                      3, 3, OpType::PUT_END, "live_key", MakeValidPayload()))));
    ASSERT_EQ(ErrorCode::OK,
              service_->Start("", oplog_endpoints_, cluster_id_));
    ASSERT_TRUE(WaitForAppliedSequence(*service_, 3));

    auto promoted = service_->PromoteAndDetach();
    ASSERT_TRUE(promoted.has_value()) << toString(promoted.error());
    EXPECT_EQ((DurablePrefix{.batch_id = 3, .last_seq = 3}),
              promoted->applied_cursor);
    EXPECT_EQ(3u, promoted->applied_seq_id());
    ASSERT_NE(nullptr, promoted->metadata_store);
    EXPECT_TRUE(
        promoted->metadata_store->GetObject("tenant", "live_key").has_value());

    // Re-entering standby after detach must cold-start cleanly without a stale
    // preserved cursor breaking SetBaselineCursor().
    ASSERT_EQ(ErrorCode::OK,
              service_->Start("", oplog_endpoints_, cluster_id_));
    ASSERT_TRUE(WaitForAppliedSequence(*service_, 3));
    EXPECT_EQ(1u, service_->GetMetadataCount());
    service_->Stop();
}

TEST_F(HotStandbyServiceTest,
       StopDuringActiveRebootstrapJoinsCleanlyWithoutDeadlock) {
    TestSnapshotObjectStore object_store;
    std::mutex gate_mu;
    std::condition_variable gate_cv;
    bool rebootstrap_entered = false;
    bool gate_released = false;

    class BlockingRebootstrapBackend final : public FakeHaKvBackend {
       public:
        std::function<void(std::string_view)> on_get;
        ErrorCode Get(std::string_view key, std::string& value) override {
            if (on_get) on_get(key);
            return FakeHaKvBackend::Get(key, value);
        }
    };
    auto blocking_backend = std::make_shared<BlockingRebootstrapBackend>();
    ASSERT_EQ(
        ErrorCode::OK,
        blocking_backend->Put(BuildBatchRecordKey(cluster_id_, 1),
                              EncodeOpLogBatchRecord(MakeCaptureBatch(1, 1))));
    ASSERT_EQ(ErrorCode::OK,
              blocking_backend->Put(
                  BuildDurablePrefixKey(cluster_id_),
                  EncodeDurablePrefix({.batch_id = 1, .last_seq = 1})));

    config_.enable_snapshot_bootstrap = false;
    config_.enable_oplog_following = true;
    config_.oplog_poll_interval_ms = 5;
    config_.batch_oplog_retry_timeout_sec = 1;
    // Reverse destruction order: release_gate unblocks the backend before
    // stop_future and service tear down even on early ASSERT failure.
    const std::string latest_key =
        ha::BuildBatchOpLogSnapshotLatestKey(cluster_id_);
    HotStandbyService service(config_);
    std::future<void> stop_future;
    struct GateGuard {
        std::mutex& mu;
        std::condition_variable& cv;
        bool& released;
        ~GateGuard() {
            {
                std::lock_guard<std::mutex> lock(mu);
                released = true;
            }
            cv.notify_all();
        }
    } release_gate{gate_mu, gate_cv, gate_released};

    // Configure hook before Start() so ReplicationLoop never races an
    // unsynchronized write to on_get; latest_key is only read on rebootstrap.
    blocking_backend->on_get = [&gate_mu, &gate_cv, &rebootstrap_entered,
                                &gate_released,
                                latest_key](std::string_view key) {
        if (key != latest_key) return;
        std::unique_lock<std::mutex> lock(gate_mu);
        if (!rebootstrap_entered) {
            rebootstrap_entered = true;
            gate_cv.notify_all();
            gate_cv.wait(lock, [&] { return gate_released; });
        }
    };
    service.SetBatchKvBackend(blocking_backend);
    service.SetBatchOpLogSnapshotProvider(
        std::make_unique<BatchOpLogSnapshotProvider>(
            cluster_id_, *blocking_backend, object_store, "snapshots"));
    ASSERT_EQ(ErrorCode::OK, service.Start("", "", cluster_id_));
    ASSERT_TRUE(WaitForAppliedSequence(service, 1));

    // Trigger compaction floor jump so ReplicationLoop enters kRebootstrapping.
    ASSERT_EQ(
        ErrorCode::OK,
        blocking_backend->Put(
            ha::BuildBatchOpLogSnapshotCompactionFloorKey(cluster_id_), "3"));
    ASSERT_EQ(ErrorCode::OK,
              blocking_backend->Put(
                  BuildDurablePrefixKey(cluster_id_),
                  EncodeDurablePrefix({.batch_id = 4, .last_seq = 4})));
    {
        std::unique_lock<std::mutex> lock(gate_mu);
        ASSERT_TRUE(gate_cv.wait_for(lock, std::chrono::seconds(5),
                                     [&] { return rebootstrap_entered; }));
    }
    EXPECT_EQ(ha::StandbyPhase::kRebootstrapping, service.GetPhase());
    EXPECT_EQ(ha::MasterRuntimeState::kRecovering,
              service.RuntimeStateCell()->load(std::memory_order_acquire));

    stop_future = std::async(std::launch::async, [&] { service.Stop(); });
    ASSERT_TRUE(WaitForPhase(service, ha::StandbyPhase::kStopped));
    {
        std::lock_guard<std::mutex> lock(gate_mu);
        gate_released = true;
    }
    gate_cv.notify_all();

    ASSERT_EQ(std::future_status::ready,
              stop_future.wait_for(std::chrono::seconds(5)));
    stop_future.get();
    EXPECT_EQ(ha::StandbyPhase::kStopped, service.GetPhase());
    EXPECT_EQ(ha::MasterRuntimeState::kStandby,
              service.RuntimeStateCell()->load(std::memory_order_acquire));
}

TEST(StandbyPhaseMappingTest, MapsFollowingLagWithObservedLeaderToCatchingUp) {
    using ha::MapStandbyPhaseToRuntimeState;
    using ha::MasterRuntimeState;
    using ha::StandbyPhase;

    EXPECT_EQ(MasterRuntimeState::kCatchingUp,
              MapStandbyPhaseToRuntimeState(StandbyPhase::kFollowing,
                                            /*has_lag=*/true,
                                            /*has_observed_leader=*/true,
                                            /*has_oplog_following=*/true));
    EXPECT_EQ(MasterRuntimeState::kStandby,
              MapStandbyPhaseToRuntimeState(StandbyPhase::kFollowing,
                                            /*has_lag=*/false,
                                            /*has_observed_leader=*/true,
                                            /*has_oplog_following=*/true));
    EXPECT_EQ(MasterRuntimeState::kStandby,
              MapStandbyPhaseToRuntimeState(StandbyPhase::kFollowing,
                                            /*has_lag=*/true,
                                            /*has_observed_leader=*/false,
                                            /*has_oplog_following=*/true));
    EXPECT_EQ(MasterRuntimeState::kStandby,
              MapStandbyPhaseToRuntimeState(StandbyPhase::kFollowing,
                                            /*has_lag=*/true,
                                            /*has_observed_leader=*/true,
                                            /*has_oplog_following=*/false));
    EXPECT_EQ(MasterRuntimeState::kRecovering,
              MapStandbyPhaseToRuntimeState(StandbyPhase::kBootstrapping, false,
                                            false, true));
    EXPECT_EQ(MasterRuntimeState::kRecovering,
              MapStandbyPhaseToRuntimeState(StandbyPhase::kRebootstrapping,
                                            false, false, true));
    EXPECT_EQ(MasterRuntimeState::kRecovering,
              MapStandbyPhaseToRuntimeState(StandbyPhase::kFailed, false, false,
                                            true));
    EXPECT_EQ(MasterRuntimeState::kLeaderWarmup,
              MapStandbyPhaseToRuntimeState(StandbyPhase::kPromoting, false,
                                            true, true));
    EXPECT_EQ(MasterRuntimeState::kStandby,
              MapStandbyPhaseToRuntimeState(StandbyPhase::kStopped, true, true,
                                            true));
}

TEST_F(HotStandbyServiceTest,
       PreservePromotionBaselineReapsFailedWorkerAndResumes) {
    auto backend = std::make_shared<FakeHaKvBackend>();
    backend->SetGetError(ErrorCode::ETCD_OPERATION_ERROR);

    config_.enable_snapshot_bootstrap = false;
    config_.enable_oplog_following = true;
    config_.oplog_poll_interval_ms = 1;
    config_.batch_oplog_retry_timeout_sec = 0;

    service_ = CreateOplogFollowingStandby(config_, cluster_id_, backend);
    ASSERT_EQ(ErrorCode::OK,
              service_->Start("", oplog_endpoints_, cluster_id_));
    ASSERT_TRUE(WaitForPhase(*service_, ha::StandbyPhase::kFailed));

    // Reinstall a detached promotion baseline directly from kFailed (without
    // Stop()) to verify the joinable failed worker thread is reaped cleanly.
    auto preserved = std::make_unique<StandbyMetadataStore>();
    StandbyObjectMetadata preserved_meta;
    preserved_meta.size = 512;
    preserved->PutObject("tenant", "preserved_key", preserved_meta);
    ha::PromotionContext preserved_ctx;
    preserved_ctx.metadata_store = std::move(preserved);
    preserved_ctx.applied_cursor = {.batch_id = 2, .last_seq = 2};
    preserved_ctx.producer_view_version = 5;
    ASSERT_EQ(ErrorCode::OK,
              service_->PreservePromotionBaseline(std::move(preserved_ctx)));
    EXPECT_EQ(1u, service_->GetMetadataCount());
    EXPECT_EQ(2u, service_->GetLatestAppliedSequenceId());

    backend->SetGetError(ErrorCode::OK);
    ASSERT_EQ(ErrorCode::OK,
              backend->Put(BuildBatchRecordKey(cluster_id_, 3),
                           EncodeOpLogBatchRecord(MakeCaptureBatch(
                               3, 3, OpType::PUT_END, "after_key",
                               MakeValidPayload()))));
    ASSERT_EQ(
        ErrorCode::OK,
        backend->Put(BuildDurablePrefixKey(cluster_id_),
                     EncodeDurablePrefix({.batch_id = 3, .last_seq = 3})));

    ASSERT_EQ(ErrorCode::OK,
              service_->Start("", oplog_endpoints_, cluster_id_));
    ASSERT_TRUE(WaitForAppliedSequence(*service_, 3));
    auto promoted = service_->PromoteAndDetach();
    ASSERT_TRUE(promoted.has_value()) << toString(promoted.error());
    EXPECT_EQ((DurablePrefix{.batch_id = 3, .last_seq = 3}),
              promoted->applied_cursor);
    EXPECT_TRUE(promoted->metadata_store->GetObject("tenant", "preserved_key")
                    .has_value());
    EXPECT_TRUE(
        promoted->metadata_store->GetObject("tenant", "after_key").has_value());
}

TEST_F(HotStandbyServiceTest,
       PreservedBaselineSurvivesCancelledAndFailedStartRetries) {
    config_.enable_snapshot_bootstrap = false;
    config_.enable_oplog_following = true;
    config_.oplog_poll_interval_ms = 1;
    config_.batch_oplog_retry_timeout_sec = 0;
    service_ = std::make_unique<HotStandbyService>(config_);

    auto preserved = std::make_unique<StandbyMetadataStore>();
    StandbyObjectMetadata preserved_meta;
    preserved_meta.size = 256;
    preserved->PutObject("tenant", "preserved_key", preserved_meta);
    ha::PromotionContext preserved_ctx;
    preserved_ctx.metadata_store = std::move(preserved);
    preserved_ctx.applied_cursor = {.batch_id = 2, .last_seq = 2};
    preserved_ctx.producer_view_version = 5;
    ASSERT_EQ(ErrorCode::OK,
              service_->PreservePromotionBaseline(std::move(preserved_ctx)));

    // 1. Fail Start() while opening KV backend (no injected backend, empty
    //    endpoints): preserve_promotion_baseline_ must remain set for retry.
    const ErrorCode open_err = service_->Start("", "", cluster_id_);
    ASSERT_NE(ErrorCode::OK, open_err);
    EXPECT_EQ(ha::StandbyPhase::kFailed, service_->GetPhase());

    // 2. Inject backend with ONLY batch 3 (batches 1..2 absent) and cancel
    //    after PrepareBootstrapBaselineLocked() runs (2nd predicate call).
    auto backend = std::make_shared<FakeHaKvBackend>();
    ASSERT_EQ(ErrorCode::OK,
              backend->Put(BuildBatchRecordKey(cluster_id_, 3),
                           EncodeOpLogBatchRecord(MakeCaptureBatch(
                               3, 3, OpType::PUT_END, "after_key",
                               MakeValidPayload()))));
    ASSERT_EQ(
        ErrorCode::OK,
        backend->Put(BuildDurablePrefixKey(cluster_id_),
                     EncodeDurablePrefix({.batch_id = 3, .last_seq = 3})));
    service_->SetBatchKvBackend(backend);

    std::atomic<int> cancel_checks{0};
    EXPECT_EQ(ErrorCode::ETCD_CTX_CANCELLED,
              service_->Start("", "", cluster_id_, [&cancel_checks] {
                  return cancel_checks.fetch_add(1) >= 1;
              }));
    EXPECT_GE(cancel_checks.load(), 2);
    EXPECT_EQ(ha::StandbyPhase::kStopped, service_->GetPhase());

    // 3. Clean retry succeeds ONLY if preserve_promotion_baseline_ survived
    //    both the failed open and the post-bootstrap cancellation.
    ASSERT_EQ(ErrorCode::OK, service_->Start("", "", cluster_id_));
    ASSERT_TRUE(WaitForAppliedSequence(*service_, 3));
    auto promoted = service_->PromoteAndDetach();
    ASSERT_TRUE(promoted.has_value()) << toString(promoted.error());
    EXPECT_EQ((DurablePrefix{.batch_id = 3, .last_seq = 3}),
              promoted->applied_cursor);
    EXPECT_TRUE(promoted->metadata_store->GetObject("tenant", "preserved_key")
                    .has_value());
    EXPECT_TRUE(
        promoted->metadata_store->GetObject("tenant", "after_key").has_value());
}

TEST_F(HotStandbyServiceTest,
       ValidateReplicaIdsFailureClearsCorruptStoreBeforeNextStart) {
    auto make_payload_with_replica = [](ReplicaID replica_id) {
        MetadataPayload payload;
        payload.client_id = {1, 2};
        payload.size = 1024;
        payload.replicas.push_back(
            {.id = replica_id,
             .descriptor_variant =
                 DiskDescriptor{.file_path = "disk-path", .object_size = 1024},
             .status = ReplicaStatus::COMPLETE});
        auto bytes = struct_pack::serialize(payload);
        return std::string(bytes.begin(), bytes.end());
    };

    auto backend = std::make_shared<FakeHaKvBackend>();
    ASSERT_EQ(ErrorCode::OK,
              backend->Put(BuildBatchRecordKey(cluster_id_, 1),
                           EncodeOpLogBatchRecord(MakeCaptureBatch(
                               1, 1, OpType::PUT_END, "corrupt_key",
                               make_payload_with_replica(0)))));
    ASSERT_EQ(
        ErrorCode::OK,
        backend->Put(BuildDurablePrefixKey(cluster_id_),
                     EncodeDurablePrefix({.batch_id = 1, .last_seq = 1})));

    config_.enable_snapshot_bootstrap = false;
    config_.enable_oplog_following = true;
    config_.oplog_poll_interval_ms = 1;
    config_.batch_oplog_retry_timeout_sec = 0;
    service_ = CreateOplogFollowingStandby(config_, cluster_id_, backend);
    ASSERT_EQ(ErrorCode::OK, service_->Start("", "", cluster_id_));
    ASSERT_TRUE(WaitForAppliedSequence(*service_, 1));
    EXPECT_EQ(1u, service_->GetMetadataCount());

    auto failed = service_->PromoteAndDetach();
    ASSERT_FALSE(failed.has_value());
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, failed.error());
    EXPECT_EQ(ha::StandbyPhase::kFailed, service_->GetPhase());
    EXPECT_EQ(0u, service_->GetMetadataCount());
    EXPECT_EQ(0u, service_->GetLatestAppliedSequenceId());

    // Replace batch 1 with valid metadata; next Start() must reload cleanly
    // rather than reusing the discarded corrupt store.
    ASSERT_EQ(ErrorCode::OK,
              backend->Put(BuildBatchRecordKey(cluster_id_, 1),
                           EncodeOpLogBatchRecord(MakeCaptureBatch(
                               1, 1, OpType::PUT_END, "clean_key",
                               make_payload_with_replica(42)))));
    ASSERT_EQ(ErrorCode::OK, service_->Start("", "", cluster_id_));
    ASSERT_TRUE(WaitForAppliedSequence(*service_, 1));
    auto promoted = service_->PromoteAndDetach();
    ASSERT_TRUE(promoted.has_value()) << toString(promoted.error());
    EXPECT_EQ(std::optional<ReplicaID>(42), promoted->max_replica_id);
    EXPECT_FALSE(promoted->metadata_store->GetObject("tenant", "corrupt_key")
                     .has_value());
    EXPECT_TRUE(
        promoted->metadata_store->GetObject("tenant", "clean_key").has_value());
}

TEST_F(HotStandbyServiceTest,
       StopInterruptsFinalCatchUpAndPreserveRejectsZeroBatchId) {
    // 1. PreservePromotionBaseline must reject malformed cursors with
    //    batch_id == 0 or last_seq == 0.
    ha::PromotionContext zero_batch;
    zero_batch.metadata_store = std::make_unique<StandbyMetadataStore>();
    zero_batch.applied_cursor = {.batch_id = 0, .last_seq = 5};
    zero_batch.producer_view_version = 1;
    EXPECT_EQ(ErrorCode::INVALID_PARAMS,
              service_->PreservePromotionBaseline(std::move(zero_batch)));
    ha::PromotionContext zero_seq;
    zero_seq.metadata_store = std::make_unique<StandbyMetadataStore>();
    zero_seq.applied_cursor = {.batch_id = 1, .last_seq = 0};
    zero_seq.producer_view_version = 1;
    EXPECT_EQ(ErrorCode::INVALID_PARAMS,
              service_->PreservePromotionBaseline(std::move(zero_seq)));

    // 2. Concurrent Stop() must immediately interrupt FinalCatchUpLocked()
    //    instead of waiting out retry backoff / batch_oplog_retry_timeout_sec.
    std::promise<void> catch_up_entered;
    std::atomic<bool> catch_up_signaled{false};
    class SignallingRetryBackend final : public FakeHaKvBackend {
       public:
        void SetOnGet(std::function<void()> hook) {
            std::lock_guard<std::mutex> lock(hook_mutex_);
            on_get_ = std::move(hook);
        }
        ErrorCode Get(std::string_view key, std::string& value) override {
            std::function<void()> hook;
            {
                std::lock_guard<std::mutex> lock(hook_mutex_);
                hook = on_get_;
            }
            if (hook) {
                hook();
            }
            return FakeHaKvBackend::Get(key, value);
        }

       private:
        std::mutex hook_mutex_;
        std::function<void()> on_get_;
    };
    auto backend = std::make_shared<SignallingRetryBackend>();

    config_.enable_snapshot_bootstrap = false;
    config_.enable_oplog_following = true;
    config_.oplog_poll_interval_ms = 5000;
    config_.batch_oplog_retry_timeout_sec = 60;
    service_ = CreateOplogFollowingStandby(config_, cluster_id_, backend);
    std::future<tl::expected<ha::PromotionContext, ErrorCode>> promote_future;
    // Reverse destruction order: Stop() drains ReplicationLoop and interrupts
    // PromoteAndDetach() before clearing the hook and unwinding promote_future
    // and stack promises even on early ASSERT failure.
    struct StopGuard {
        HotStandbyService& service;
        std::shared_ptr<SignallingRetryBackend> backend;
        ~StopGuard() {
            service.Stop();
            backend->SetOnGet({});
        }
    } stop_guard{*service_, backend};

    backend->SetOnGet([this, &catch_up_entered, &catch_up_signaled] {
        if (service_->GetPhase() == ha::StandbyPhase::kPromoting &&
            !catch_up_signaled.exchange(true, std::memory_order_acq_rel)) {
            catch_up_entered.set_value();
        }
    });
    ASSERT_EQ(ErrorCode::OK, service_->Start("", "", cluster_id_));

    // Wait for ReplicationLoop's initial PollOnce() (ReadCompactionFloor +
    // ReadDurablePrefix = 2 Get calls) before injecting read errors so only
    // FinalCatchUpLocked() observes the retryable failure.
    const auto poll_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (backend->get_calls() < 2 &&
           std::chrono::steady_clock::now() < poll_deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    backend->SetGetError(ErrorCode::ETCD_OPERATION_ERROR);

    const auto started_at = std::chrono::steady_clock::now();
    promote_future = std::async(
        std::launch::async, [this] { return service_->PromoteAndDetach(); });
    ASSERT_EQ(std::future_status::ready,
              catch_up_entered.get_future().wait_for(std::chrono::seconds(5)));
    service_->Stop();

    ASSERT_EQ(std::future_status::ready,
              promote_future.wait_for(std::chrono::seconds(2)));
    const auto elapsed = std::chrono::steady_clock::now() - started_at;
    EXPECT_LT(elapsed, std::chrono::seconds(3));
    auto promoted = promote_future.get();
    ASSERT_FALSE(promoted.has_value());
    EXPECT_EQ(ErrorCode::ETCD_CTX_CANCELLED, promoted.error());
    EXPECT_EQ(ha::StandbyPhase::kStopped, service_->GetPhase());
    backend->SetOnGet({});
}

}  // namespace mooncake::test

int main(int argc, char** argv) {
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
