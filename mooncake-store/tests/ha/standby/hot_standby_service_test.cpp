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
#include <vector>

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
    std::vector<std::string> TakeRangeBeginKeys() {
        std::lock_guard<std::mutex> lock(mutex_);
        return std::exchange(range_begin_keys_, {});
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
        range_begin_keys_.emplace_back(begin_key);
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
    std::vector<std::string> range_begin_keys_;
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

bool WaitForState(HotStandbyService& service, StandbyState state,
                  int max_attempts = 200) {
    for (int i = 0; i < max_attempts && service.GetState() != state; ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    return service.GetState() == state;
}

}  // namespace

class HotStandbyServiceTest : public ::testing::Test {
   protected:
    void SetUp() override {
        google::InitGoogleLogging("HotStandbyServiceTest");
        FLAGS_logtostderr = 1;

        config_.enable_verification = false;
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
        service_->SetCatchUpBatchKvBackendForTesting(backend_);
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
    EXPECT_EQ(StandbyState::STOPPED, service_->GetState());
    EXPECT_EQ(0u, service_->GetLatestAppliedSequenceId());
    EXPECT_EQ(0u, service_->GetMetadataCount());

    backend_->CatchUp();
    EXPECT_EQ(ErrorCode::OK, service_->Start("", "", cluster_id_));
    EXPECT_EQ(StandbyState::WATCHING, service_->GetState());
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
    EXPECT_EQ(StandbyState::STOPPED, service_->GetState());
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
    EXPECT_EQ(StandbyState::STOPPED, service_->GetState());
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
    service->SetCatchUpBatchKvBackendForTesting(backend);
    EXPECT_EQ(ErrorCode::OK, service->Start("", "", cluster_id));
    EXPECT_TRUE(WaitForAppliedSequence(*service, 1));
    EXPECT_EQ(StandbyState::WATCHING, service->GetState());
    return service;
}

std::unique_ptr<HotStandbyService> CreateOplogFollowingStandby(
    HotStandbyConfig config, const std::string& cluster_id,
    std::shared_ptr<HaKvBackend> backend) {
    config.enable_oplog_following = true;
    config.oplog_poll_interval_ms =
        config.oplog_poll_interval_ms > 0 ? config.oplog_poll_interval_ms : 1;
    auto service = std::make_unique<HotStandbyService>(config);
    service->SetCatchUpBatchKvBackendForTesting(std::move(backend));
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
    EXPECT_EQ(StandbyState::WATCHING, service_->GetState());
    ASSERT_TRUE(WaitForAppliedSequence(*service_, 1));
    EXPECT_EQ(1u, service_->GetLatestAppliedSequenceId());
}

TEST_F(HotStandbyServiceTest, TestStart_AlreadyRunning) {
    service_ = CreateOplogReadyStandby(config_, cluster_id_);

    EXPECT_EQ(ErrorCode::OK,
              service_->Start("unused", "unused", "unused-cluster"));
    EXPECT_EQ(StandbyState::WATCHING, service_->GetState());
}

TEST_F(HotStandbyServiceTest, TestStart_InvalidEtcdEndpoints) {
#ifdef STORE_USE_ETCD
    // Empty endpoints fail synchronously in NewStoreEtcdClient (no dial).
    // Unreachable hosts such as 127.0.0.1:1 only fail later on Get/watch.
    config_.enable_oplog_following = true;
    service_ = std::make_unique<HotStandbyService>(config_);

    const ErrorCode err = service_->Start("primary", "", cluster_id_);
    EXPECT_NE(ErrorCode::OK, err);
    EXPECT_EQ(StandbyState::FAILED, service_->GetState());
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
    EXPECT_EQ(StandbyState::FAILED, service_->GetState());
#endif
}

TEST_F(HotStandbyServiceTest, TestStop_WhenNotRunning) {
    EXPECT_EQ(StandbyState::STOPPED, service_->GetState());
    service_->Stop();
    EXPECT_EQ(StandbyState::STOPPED, service_->GetState());
    service_->Stop();
    EXPECT_EQ(StandbyState::STOPPED, service_->GetState());
}

// ========== 6.1.2 State transition tests ==========

TEST_F(HotStandbyServiceTest, TestStateTransition_StartToWatching) {
    auto backend = MakeBackendWithBatch(cluster_id_, 1, 1, 1);
    config_.enable_oplog_following = true;
    config_.oplog_poll_interval_ms = 1;
    service_ = CreateOplogFollowingStandby(config_, cluster_id_, backend);

    ASSERT_EQ(ErrorCode::OK,
              service_->Start("primary", oplog_endpoints_, cluster_id_));
    EXPECT_EQ(StandbyState::WATCHING, service_->GetState());
    ASSERT_TRUE(WaitForAppliedSequence(*service_, 1));
}

TEST_F(HotStandbyServiceTest, TestStateTransition_ConnectionFailed) {
    // Deterministic connection-failure coverage: Start() succeeds with an
    // injected backend, then a later Get error from the replication loop
    // drives WATCHING -> FAILED. Prefer this over a live unreachable-etcd
    // dial so we do not touch the process-global store client or network
    // timeouts.
    auto backend = MakeBackendWithBatch(cluster_id_, 1, 1, 1);
    config_.enable_oplog_following = true;
    config_.oplog_poll_interval_ms = 1;
    config_.batch_oplog_retry_timeout_sec = 0;
    service_ = CreateOplogFollowingStandby(config_, cluster_id_, backend);

    ASSERT_EQ(ErrorCode::OK,
              service_->Start("primary", oplog_endpoints_, cluster_id_));
    ASSERT_TRUE(WaitForAppliedSequence(*service_, 1));
    EXPECT_EQ(StandbyState::WATCHING, service_->GetState());

    backend->SetGetError(ErrorCode::ETCD_OPERATION_ERROR);
    ASSERT_TRUE(WaitForState(*service_, StandbyState::FAILED));
    EXPECT_EQ(StandbyState::FAILED, service_->GetState());
    EXPECT_EQ(ErrorCode::ETCD_OPERATION_ERROR,
              service_->GetSyncStatus().last_error);
}

TEST_F(HotStandbyServiceTest, TestStateTransition_SyncFailed) {
    // Start successfully, then publish an unreadable batch so the replication
    // loop (not snapshot restore) drives the FAILED transition.
    auto backend = MakeBackendWithBatch(cluster_id_, 1, 1, 1);
    config_.enable_oplog_following = true;
    config_.oplog_poll_interval_ms = 1;
    config_.batch_oplog_retry_timeout_sec = 0;
    service_ = CreateOplogFollowingStandby(config_, cluster_id_, backend);

    ASSERT_EQ(ErrorCode::OK,
              service_->Start("primary", oplog_endpoints_, cluster_id_));
    ASSERT_TRUE(WaitForAppliedSequence(*service_, 1));
    EXPECT_EQ(StandbyState::WATCHING, service_->GetState());

    ASSERT_EQ(ErrorCode::OK, backend->Put(BuildBatchRecordKey(cluster_id_, 2),
                                          "not-a-valid-batch-record"));
    ASSERT_EQ(
        ErrorCode::OK,
        backend->Put(BuildDurablePrefixKey(cluster_id_),
                     EncodeDurablePrefix({.batch_id = 2, .last_seq = 2})));

    ASSERT_TRUE(WaitForState(*service_, StandbyState::FAILED));
    EXPECT_NE(ErrorCode::OK, service_->GetSyncStatus().last_error);
}

// ========== 6.1.3 Sync status tests ==========

TEST_F(HotStandbyServiceTest, TestGetSyncStatus_InitialState) {
    StandbySyncStatus status = service_->GetSyncStatus();
    EXPECT_EQ(0u, status.applied_seq_id);
    EXPECT_EQ(0u, status.primary_seq_id);
    EXPECT_EQ(0u, status.lag_entries);
    EXPECT_FALSE(status.is_syncing);
    EXPECT_FALSE(status.is_connected);
    EXPECT_EQ(StandbyState::STOPPED, status.state);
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
    EXPECT_EQ(StandbyState::WATCHING, status.state);
    EXPECT_TRUE(status.is_connected);
    EXPECT_TRUE(status.is_syncing);
    EXPECT_EQ(1u, status.applied_seq_id);
    EXPECT_GE(status.primary_seq_id, status.applied_seq_id);
    EXPECT_EQ(ErrorCode::OK, status.last_error);
}

// ========== 6.1.4 Promotion tests ==========

TEST_F(HotStandbyServiceTest, TestPromote_WhenNotReady) {
    // In the initial state promotion preconditions are not met, so it should
    // return an error code (not OK).
    ErrorCode err = service_->Promote();
    EXPECT_NE(ErrorCode::OK, err);
}

TEST_F(HotStandbyServiceTest, TestPromote_WhenReady) {
    service_ = CreateOplogReadyStandby(config_, cluster_id_);

    ErrorCode err = service_->Promote();
    EXPECT_EQ(ErrorCode::OK, err);
    EXPECT_EQ(StandbyState::STOPPED, service_->GetState());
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
    EXPECT_EQ(StandbyState::STOPPED, service_->GetState());
    auto& metrics = HAMetricManager::instance();
    metrics.set_oplog_applied_sequence_id(0);

    ASSERT_EQ(ErrorCode::OK,
              service_->Start("primary", oplog_endpoints_, cluster_id_));
    EXPECT_EQ(StandbyState::WATCHING, service_->GetState());
    EXPECT_EQ(1u, service_->GetLatestAppliedSequenceId());
    EXPECT_GE(service_->GetMetadataCount(), 1u);
    // No new entries after restart, so only the recovered baseline can have
    // restored the gauge.
    EXPECT_EQ(1, metrics.get_oplog_applied_sequence_id());
}

// A warm start must resume the batch scan after the last applied batch. If
// it scans from batch 1 again, a standby with a long OpLog cannot catch up
// inside the promotion deadline, and a failed promotion restarts the scan.
TEST_F(HotStandbyServiceTest, TestWarmStart_ResumesBatchCursor) {
    auto backend = MakeBackendWithBatch(cluster_id_, 1, 1, 2);
    ASSERT_EQ(ErrorCode::OK,
              backend->Put(BuildBatchRecordKey(cluster_id_, 2),
                           EncodeOpLogBatchRecord(MakeBatch(2, 3, 4))));
    ASSERT_EQ(
        ErrorCode::OK,
        backend->Put(BuildDurablePrefixKey(cluster_id_),
                     EncodeDurablePrefix({.batch_id = 2, .last_seq = 4})));
    config_.enable_oplog_following = true;
    config_.enable_snapshot_bootstrap = false;
    config_.oplog_poll_interval_ms = 1;
    service_ = CreateOplogFollowingStandby(config_, cluster_id_, backend);

    ASSERT_EQ(ErrorCode::OK,
              service_->Start("primary", oplog_endpoints_, cluster_id_));
    ASSERT_TRUE(WaitForAppliedSequence(*service_, 4));
    service_->Stop();
    backend->TakeRangeBeginKeys();

    ASSERT_EQ(ErrorCode::OK,
              backend->Put(BuildBatchRecordKey(cluster_id_, 3),
                           EncodeOpLogBatchRecord(MakeBatch(3, 5, 5))));
    ASSERT_EQ(
        ErrorCode::OK,
        backend->Put(BuildDurablePrefixKey(cluster_id_),
                     EncodeDurablePrefix({.batch_id = 3, .last_seq = 5})));
    ASSERT_EQ(ErrorCode::OK,
              service_->Start("primary", oplog_endpoints_, cluster_id_));
    ASSERT_TRUE(WaitForAppliedSequence(*service_, 5));
    EXPECT_EQ(StandbyState::WATCHING, service_->GetState());

    const auto range_begin_keys = backend->TakeRangeBeginKeys();
    ASSERT_FALSE(range_begin_keys.empty());
    const std::string first_batch_key =
        BuildBatchRecordRange(cluster_id_, 0).begin_key;
    const std::string resume_key =
        BuildBatchRecordRange(cluster_id_, 2).begin_key;
    for (const auto& key : range_begin_keys) {
        EXPECT_NE(first_batch_key, key);
    }
    EXPECT_EQ(resume_key, range_begin_keys.front());
}

// Starts that fail before bootstrap must keep the saved batch cursor for
// the next Start.
TEST_F(HotStandbyServiceTest, TestWarmStart_KeepsBatchCursorAfterFailedStart) {
    auto backend = MakeBackendWithBatch(cluster_id_, 1, 1, 2);
    ASSERT_EQ(ErrorCode::OK,
              backend->Put(BuildBatchRecordKey(cluster_id_, 2),
                           EncodeOpLogBatchRecord(MakeBatch(2, 3, 4))));
    ASSERT_EQ(
        ErrorCode::OK,
        backend->Put(BuildDurablePrefixKey(cluster_id_),
                     EncodeDurablePrefix({.batch_id = 2, .last_seq = 4})));
    config_.enable_oplog_following = true;
    config_.enable_snapshot_bootstrap = false;
    config_.oplog_poll_interval_ms = 1;
    service_ = CreateOplogFollowingStandby(config_, cluster_id_, backend);

    ASSERT_EQ(ErrorCode::OK,
              service_->Start("primary", oplog_endpoints_, cluster_id_));
    ASSERT_TRUE(WaitForAppliedSequence(*service_, 4));
    service_->Stop();

    // Fail the next two Starts when they open the OpLog backend.
    service_->SetCatchUpBatchKvBackendForTesting(nullptr);
    service_->SetOpLogBackendType(ha::HABackendType::UNKNOWN);
    for (int attempt = 0; attempt < 2; ++attempt) {
        EXPECT_NE(ErrorCode::OK,
                  service_->Start("primary", oplog_endpoints_, cluster_id_));
        service_->Stop();
    }
    service_->SetOpLogBackendType(ha::HABackendType::ETCD);
    service_->SetCatchUpBatchKvBackendForTesting(backend);
    backend->TakeRangeBeginKeys();

    ASSERT_EQ(ErrorCode::OK,
              backend->Put(BuildBatchRecordKey(cluster_id_, 3),
                           EncodeOpLogBatchRecord(MakeBatch(3, 5, 5))));
    ASSERT_EQ(
        ErrorCode::OK,
        backend->Put(BuildDurablePrefixKey(cluster_id_),
                     EncodeDurablePrefix({.batch_id = 3, .last_seq = 5})));
    ASSERT_EQ(ErrorCode::OK,
              service_->Start("primary", oplog_endpoints_, cluster_id_));
    ASSERT_TRUE(WaitForAppliedSequence(*service_, 5));

    const auto range_begin_keys = backend->TakeRangeBeginKeys();
    ASSERT_FALSE(range_begin_keys.empty());
    const std::string first_batch_key =
        BuildBatchRecordRange(cluster_id_, 0).begin_key;
    for (const auto& key : range_begin_keys) {
        EXPECT_NE(first_batch_key, key);
    }
    EXPECT_EQ(BuildBatchRecordRange(cluster_id_, 2).begin_key,
              range_begin_keys.front());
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
    EXPECT_EQ(StandbyState::WATCHING, service_->GetState());
    EXPECT_EQ(0u, service_->GetLatestAppliedSequenceId());
    EXPECT_EQ(0u, service_->GetMetadataCount());
    // A zero baseline must overwrite a stale gauge value.
    EXPECT_EQ(0u, service_->GetSyncStatus().applied_seq_id);
    EXPECT_EQ(0, metrics.get_oplog_applied_sequence_id());
}

// ========== 6.1.6 Metadata operation tests ==========

TEST_F(HotStandbyServiceTest, TestGetMetadataCount) {
    EXPECT_EQ(0u, service_->GetMetadataCount());
}

TEST_F(HotStandbyServiceTest, TestExportMetadataSnapshot) {
    std::vector<StandbyObjectEntry> snapshot;
    EXPECT_TRUE(service_->ExportMetadataSnapshot(snapshot));
    EXPECT_TRUE(snapshot.empty());
}

TEST_F(HotStandbyServiceTest, TestGetLatestAppliedSequenceId) {
    uint64_t seq = service_->GetLatestAppliedSequenceId();
    EXPECT_EQ(0u, seq);
}

// ========== 6.1.6a ExportStandbySnapshot tests ==========

TEST_F(HotStandbyServiceTest, TestExportStandbySnapshot_NotRunning) {
    StandbySnapshot snapshot;
    EXPECT_FALSE(service_->ExportStandbySnapshot(snapshot));
}

TEST_F(HotStandbyServiceTest, TestExportStandbySnapshot_OpLogOnly) {
    service_ = CreateOplogReadyStandby(config_, cluster_id_);

    StandbySnapshot snapshot;
    EXPECT_TRUE(service_->ExportStandbySnapshot(snapshot));
    EXPECT_EQ(1u, snapshot.oplog_sequence_id);
    ASSERT_EQ(1u, snapshot.objects.size());
    EXPECT_EQ("batch_key_1", snapshot.objects[0].key);
    EXPECT_EQ(1024u, snapshot.objects[0].metadata.size);
    // The test log contains objects but no mounted segments.
    EXPECT_TRUE(snapshot.segments.empty());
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
    BatchOpLogSnapshotCoordinator coordinator(
        *backend, object_store, cluster_id_, coord_cfg, [&] {
            return SnapshotMaintenanceLease::MakeForTesting(cluster_id_, "101",
                                                            4);
        });
    coordinator.Start();

    config_.enable_oplog_following = true;
    config_.oplog_poll_interval_ms = 5;
    // Declare service after coordinator so reverse destruction always stops
    // ReplicationLoop before coordinator and object_store even on early ASSERT.
    HotStandbyService service(config_);
    service.SetBatchKvBackend(backend);
    service.SetBatchOpLogSnapshotCoordinator(&coordinator);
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
    coordinator.Stop();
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
    BatchOpLogSnapshotCoordinator coordinator(
        *backend, object_store, cluster_id_, coord_cfg, [&] {
            return SnapshotMaintenanceLease::MakeForTesting(cluster_id_, "101",
                                                            4);
        });
    coordinator.Start();

    config_.enable_oplog_following = true;
    config_.oplog_poll_interval_ms = 5;
    // Reverse destruction order guarantees release_gate unblocks the upload
    // callback before promote_future, service, coordinator, and object_store
    // tear down even if an ASSERT_* returns early.
    HotStandbyService service(config_);
    std::future<tl::expected<BatchOpLogPromotionHandoff, ErrorCode>>
        promote_future;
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
    service.SetBatchOpLogSnapshotCoordinator(&coordinator);
    ASSERT_EQ(ErrorCode::OK, service.Start("", "", cluster_id_));

    {
        std::unique_lock<std::mutex> lock(gate_mu);
        ASSERT_TRUE(gate_cv.wait_for(lock, std::chrono::seconds(5),
                                     [&] { return chunk_entered; }));
    }

    coordinator.NotifyPromotion();
    promote_future = std::async(std::launch::async, [&] {
        return service.PromoteAndDetachBatchOpLogStore();
    });
    const auto state_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (service.GetState() != StandbyState::PROMOTING &&
           std::chrono::steady_clock::now() < state_deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_EQ(StandbyState::PROMOTING, service.GetState());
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
    coordinator.Stop();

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
    EXPECT_EQ(static_cast<int64_t>(StandbyState::WATCHING),
              HAMetricManager::instance().get_standby_state());
    EXPECT_GE(service_->GetSyncStatus().applied_seq_id, 1u);
    service_->Stop();
    EXPECT_EQ(StandbyState::STOPPED, service_->GetState());
}

TEST_F(HotStandbyServiceTest, TestReplicationLoop_HandlesDisconnect) {
    auto backend = std::make_shared<FakeHaKvBackend>();
    backend->SetGetError(ErrorCode::ETCD_OPERATION_ERROR);
    config_.enable_oplog_following = true;
    config_.oplog_poll_interval_ms = 1;
    config_.batch_oplog_retry_timeout_sec = 0;
    service_ = CreateOplogFollowingStandby(config_, cluster_id_, backend);

    ASSERT_EQ(ErrorCode::OK,
              service_->Start("primary", oplog_endpoints_, cluster_id_));
    ASSERT_TRUE(WaitForState(*service_, StandbyState::FAILED));
    EXPECT_EQ(ErrorCode::ETCD_OPERATION_ERROR,
              service_->GetSyncStatus().last_error);
}

// ========== 6.1.8 Verification loop tests ==========
// Production verification is not implemented yet (loop only VLOG-skips), so
// these cases stay skipped until checksum comparison has an observable effect.

TEST_F(HotStandbyServiceTest, TestVerificationLoop_WhenEnabled) {
    GTEST_SKIP() << "Verification has no observable effect yet (loop only "
                    "VLOG-skips); re-enable when checksum comparison is "
                    "implemented";
}

TEST_F(HotStandbyServiceTest, TestVerificationLoop_WhenDisabled) {
    GTEST_SKIP() << "Verification has no observable effect yet (loop only "
                    "VLOG-skips); re-enable when checksum comparison is "
                    "implemented";
}

// ========== Issue 2 fail-closed catch-up ==========

TEST_F(HotStandbyServiceTest,
       BatchRecordStandbyPollsInjectedBackendWithoutNotifier) {
    const std::string cluster_id = "batch-standby-injected-backend";
    auto batch_backend = std::make_shared<FakeHaKvBackend>();
    ASSERT_EQ(ErrorCode::OK,
              batch_backend->Put(
                  BuildDurablePrefixKey(cluster_id),
                  EncodeDurablePrefix({.batch_id = 1, .last_seq = 1})));
    ASSERT_EQ(ErrorCode::OK,
              batch_backend->Put(BuildBatchRecordKey(cluster_id, 1),
                                 EncodeOpLogBatchRecord(MakeBatch(1, 1, 1))));

    HotStandbyConfig config = config_;
    config.enable_snapshot_bootstrap = false;
    config.enable_oplog_following = true;
    config.oplog_poll_interval_ms = 1;

    auto service = std::make_unique<HotStandbyService>(config);
    service->SetCatchUpBatchKvBackendForTesting(batch_backend);
    ASSERT_EQ(ErrorCode::OK,
              service->Start("primary_unused", "unused", cluster_id));

    for (int i = 0; i < 100 && service->GetLatestAppliedSequenceId() < 1; ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }

    EXPECT_EQ(StandbyState::WATCHING, service->GetState());
    EXPECT_EQ(1u, service->GetLatestAppliedSequenceId());
    service->Stop();
}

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
    service->SetCatchUpBatchKvBackendForTesting(batch_backend);
    ASSERT_EQ(ErrorCode::OK,
              service->Start("primary_unused", "unused", cluster_id));

    for (int i = 0;
         i < 100 && (service->GetLatestAppliedSequenceId() < 1 ||
                     service->GetSyncStatus().last_error != ErrorCode::OK);
         ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }

    EXPECT_EQ(StandbyState::WATCHING, service->GetState());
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
    service->SetCatchUpBatchKvBackendForTesting(batch_backend);
    ASSERT_EQ(ErrorCode::OK, service->Start("primary_unused", "unused",
                                            "batch-standby-timeout"));

    for (int i = 0; i < 100 && service->GetState() != StandbyState::FAILED;
         ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }

    EXPECT_EQ(StandbyState::FAILED, service->GetState());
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
    service->SetCatchUpBatchKvBackendForTesting(batch_backend);
    ASSERT_EQ(ErrorCode::OK,
              service->Start("primary_unused", "unused", cluster_id));

    for (int i = 0; i < 100 && service->GetLatestAppliedSequenceId() < 2; ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }

    EXPECT_EQ(StandbyState::WATCHING, service->GetState());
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
    service->SetCatchUpBatchKvBackendForTesting(batch_backend);
    ASSERT_EQ(ErrorCode::OK,
              service->Start("primary_unused", "unused", cluster_id));

    for (int i = 0; i < 100 && service->GetState() != StandbyState::FAILED;
         ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }

    EXPECT_EQ(StandbyState::FAILED, service->GetState());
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
    EXPECT_EQ(StandbyState::WATCHING, service_->GetState());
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

    auto handoff = service_->PromoteAndDetachBatchOpLogStore();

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
    service->SetCatchUpBatchKvBackendForTesting(batch_backend);
    ASSERT_EQ(ErrorCode::OK, service->Start("primary_unused", "unused",
                                            "batch-standby-restart"));
    for (int i = 0; i < 100 && service->GetState() != StandbyState::FAILED;
         ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }
    ASSERT_EQ(StandbyState::FAILED, service->GetState());

    batch_backend->SetGetError(ErrorCode::OK);
    ASSERT_EQ(ErrorCode::OK, service->Start("primary_unused", "unused",
                                            "batch-standby-restart"));

    EXPECT_EQ(StandbyState::WATCHING, service->GetState());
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
        service_->SetCatchUpBatchKvBackendForTesting(batch_backend_);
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
    EXPECT_EQ(StandbyState::WATCHING, service_->GetState());

    StandbySnapshot out;
    ErrorCode promote_err = service_->PromoteAndExportSnapshot(out);
    EXPECT_EQ(ErrorCode::OK, promote_err);
    EXPECT_EQ(2u, out.oplog_sequence_id);
}

TEST_F(PromotionCatchUpTest, RetriesTransientDurablePrefixReadFailure) {
    config_.batch_oplog_retry_timeout_sec = 0;
    auto batch_backend = std::make_shared<FakeHaKvBackend>();
    ASSERT_EQ(ErrorCode::OK,
              batch_backend->Put(
                  BuildDurablePrefixKey(cluster_id_),
                  EncodeDurablePrefix({.batch_id = 1, .last_seq = 1})));
    ASSERT_EQ(ErrorCode::OK,
              batch_backend->Put(BuildBatchRecordKey(cluster_id_, 1),
                                 EncodeOpLogBatchRecord(MakeBatch(1, 1, 1))));
    service_ = std::make_unique<HotStandbyService>(config_);
    service_->SetCatchUpBatchKvBackendForTesting(batch_backend);

    ASSERT_EQ(ErrorCode::OK,
              service_->Start("", oplog_endpoints_, cluster_id_));
    batch_backend->FailNextGet(ErrorCode::ETCD_OPERATION_ERROR);

    StandbySnapshot out;
    EXPECT_EQ(ErrorCode::OK, service_->PromoteAndExportSnapshot(out));
    EXPECT_EQ(1u, out.oplog_sequence_id);
}

TEST_F(PromotionCatchUpTest, MissingDurablePrefixPromotesAtSequenceZero) {
    ASSERT_EQ(ErrorCode::OK,
              service_->Start("", oplog_endpoints_, cluster_id_));
    ASSERT_EQ(StandbyState::WATCHING, service_->GetState());
    StandbySnapshot out;
    ASSERT_EQ(ErrorCode::OK, service_->PromoteAndExportSnapshot(out));
    EXPECT_EQ(0u, out.oplog_sequence_id);
}

TEST_F(PromotionCatchUpTest, CatchesUpPrefixThatAppearsBeforePromotion) {
    const DurablePrefix initial_prefix{.batch_id = 0, .last_seq = 0};
    ASSERT_EQ(ErrorCode::OK,
              batch_backend_->Put(BuildDurablePrefixKey(cluster_id_),
                                  EncodeDurablePrefix(initial_prefix)));
    ASSERT_EQ(ErrorCode::OK,
              service_->Start("", oplog_endpoints_, cluster_id_));
    ASSERT_EQ(StandbyState::WATCHING, service_->GetState());

    OpLogBatchStorage storage(cluster_id_, *batch_backend_);
    ASSERT_EQ(ErrorCode::OK, storage.WriteBatchAndAdvancePrefix(
                                 MakeBatch(1, 1, 1), initial_prefix));

    StandbySnapshot out;
    ASSERT_EQ(ErrorCode::OK, service_->PromoteAndExportSnapshot(out));
    EXPECT_EQ(1u, out.oplog_sequence_id);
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
    service_->SetCatchUpBatchKvBackendForTesting(backend);
    ASSERT_EQ(ErrorCode::OK, service_->Start("", "", cluster_id_));
    // Wait until the initial poll parks in the long poll interval so all 3
    // batches remain for promotion catch-up.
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
    StandbySnapshot snapshot;
    auto promoted = std::async(std::launch::async, [this, &snapshot] {
        return service_->PromoteAndExportSnapshot(snapshot);
    });

    const auto status = promoted.wait_for(std::chrono::seconds(1));
    // Release lag on failure so a regression does not stall the test for 30 s.
    backend->lagging.store(false);
    const auto error = promoted.get();

    EXPECT_EQ(std::future_status::ready, status);
    EXPECT_EQ(ErrorCode::OK, error);
    EXPECT_EQ(3u, snapshot.oplog_sequence_id);
    EXPECT_EQ(3u, snapshot.objects.size());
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
    service_->SetCatchUpBatchKvBackendForTesting(batch_backend);

    ASSERT_EQ(ErrorCode::OK,
              service_->Start("", oplog_endpoints_, cluster_id_));
    EXPECT_EQ(StandbyState::WATCHING, service_->GetState());

    StandbySnapshot out;
    ASSERT_EQ(ErrorCode::OK, service_->PromoteAndExportSnapshot(out));
    EXPECT_EQ(kBatchCount, out.oplog_sequence_id);
}

TEST_F(PromotionCatchUpTest, FailsPromotionWhenDurablePrefixUnreadable) {
    ASSERT_EQ(ErrorCode::OK,
              service_->Start("", oplog_endpoints_, cluster_id_));
    batch_backend_->SetGetError(ErrorCode::PERSISTENT_FAIL);

    StandbySnapshot out;
    ErrorCode promote_err = service_->PromoteAndExportSnapshot(out);
    EXPECT_EQ(ErrorCode::INCOMPLETE_OPLOG_CATCH_UP, promote_err);
    EXPECT_EQ(StandbyState::FAILED, service_->GetState());
}

TEST_F(PromotionCatchUpTest, FailsPromotionWhenTargetBatchUnreadable) {
    ASSERT_EQ(ErrorCode::OK,
              service_->Start("", oplog_endpoints_, cluster_id_));
    ASSERT_EQ(ErrorCode::OK,
              batch_backend_->Put(
                  BuildDurablePrefixKey(cluster_id_),
                  EncodeDurablePrefix({.batch_id = 1, .last_seq = 1})));
    batch_backend_->SetRangeError(ErrorCode::PERSISTENT_FAIL);

    StandbySnapshot out;
    ErrorCode promote_err = service_->PromoteAndExportSnapshot(out);
    EXPECT_EQ(ErrorCode::INCOMPLETE_OPLOG_CATCH_UP, promote_err);
    EXPECT_EQ(StandbyState::FAILED, service_->GetState());
}

}  // namespace mooncake::test

int main(int argc, char** argv) {
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
