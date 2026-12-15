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
#include "crc32c.h"
#include "ha/snapshot/batch_oplog/codec.h"
#include "ha/snapshot/batch_oplog/metadata.h"
#include "master_service.h"
#include "metadata_store.h"
#include "ha/common/advancing_suffix_lag_backend.h"
#include "ha/kv/ha_kv_backend.h"
#include "ha/oplog/oplog_batch_codec.h"
#include "ha/oplog/oplog_batch_storage.h"
#include "ha/oplog/oplog_types.h"
#include "ha/snapshot/batch_oplog/batch_oplog_snapshot_provider.h"
#include "ha/snapshot/object/backends/local/local_file_snapshot_object_store.h"
#ifdef STORE_USE_ETCD
#include "etcd_helper.h"
#include "ha/kv/etcd_ha_kv_backend.h"
#endif

namespace mooncake::test {

namespace {

class FakeCaptureHaKvBackend final : public HaKvBackend {
   public:
    ErrorCode DeleteRange(std::string_view, std::string_view) override {
        return ErrorCode::INVALID_PARAMS;
    }

    ErrorCode Get(std::string_view key, std::string& value) override {
        std::lock_guard<std::mutex> lock(mutex_);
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
        kvs.clear();
        for (const auto& [key, value] : values_) {
            if (key >= begin_key && key < end_key) {
                kvs.push_back({.key = key, .value = value});
                if (limit != 0 && kvs.size() >= limit) {
                    break;
                }
            }
        }
        return ErrorCode::OK;
    }

    bool SupportsTxn() const override { return true; }
    ErrorCode Txn(const KvTxn&) override { return ErrorCode::OK; }

   private:
    std::mutex mutex_;
    std::map<std::string, std::string> values_;
};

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

    ErrorCode Get(std::string_view key, std::string& value) override {
        std::lock_guard<std::mutex> lock(mutex_);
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

   protected:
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
    int serializable_range_calls_{0};
};

class NamespaceBackend final : public FakeHaKvBackend {
   public:
    bool RequiresNamespaceGate() const override { return true; }
    KvWriteResult ResetNamespace(std::string_view cluster,
                                 const NamespaceMarkerCompare& expected,
                                 const NamespaceResetCompare& expected_reset,
                                 const std::string& marker) override {
        std::unique_lock<std::mutex> lock(mutex_);
        ++reset_calls;
        const std::string id(cluster);
        const auto owner = values_.find(BuildNamespaceResetKey(id));
        const bool reset_matches =
            expected_reset.kind == NamespaceResetCompare::Kind::kWrongType
                ? false
            : expected_reset.kind == NamespaceResetCompare::Kind::kAbsent
                ? owner == values_.end()
                : owner != values_.end() &&
                      owner->second == expected_reset.value;
        if (!reset_matches ||
            (owner != values_.end() && owner->second == "unconfirmed-owner")) {
            return KvWriteResult::FromError(ErrorCode::ETCD_TRANSACTION_FAIL);
        }
        auto it = values_.find(BuildNamespaceMarkerKey(id));
        if (expected.kind == NamespaceMarkerCompare::Kind::kWrongType ||
            (expected.kind == NamespaceMarkerCompare::Kind::kValue
                 ? it == values_.end() || it->second != expected.value
                 : it != values_.end())) {
            return KvWriteResult::FromError(ErrorCode::ETCD_TRANSACTION_FAIL);
        }
        const auto root = "/oplog/" + id + "/";
        for (auto current = values_.lower_bound(root);
             current != values_.end() && current->first.starts_with(root);) {
            current = values_.erase(current);
        }
        values_[BuildNamespaceMarkerKey(id)] = marker;
        values_[BuildNamespaceResetKey(id)] =
            baseline_ack_unknown ? "unconfirmed-owner" : "initialized";
        values_[BuildDurablePrefixKey(id)] = EncodeDurablePrefix({});
        values_[BuildProducerViewKey(id)] = "0";
        values_[ha::BuildBatchOpLogSnapshotCompactionFloorKey(id)] = "0";
        if (baseline_ack_unknown) {
            return KvWriteResult::FromError(ErrorCode::ETCD_OPERATION_ERROR);
        }
        auto callback = std::move(after_reset);
        lock.unlock();
        if (callback) callback();
        return KvWriteResult::Committed();
    }
    ErrorCode Txn(const KvTxn& txn) override {
        ++txn_calls;
        return FakeHaKvBackend::Txn(txn);
    }
    void EraseMarker(const std::string& cluster) {
        std::lock_guard<std::mutex> lock(mutex_);
        values_.erase(BuildNamespaceMarkerKey(cluster));
    }
    void Erase(const std::string& key) {
        std::lock_guard<std::mutex> lock(mutex_);
        values_.erase(key);
    }
    std::function<void()> after_reset;
    bool baseline_ack_unknown{false};
    std::atomic<int> reset_calls{0};
    std::atomic<int> txn_calls{0};
};

class CountingSnapshotStore final : public SnapshotObjectStore {
   public:
    tl::expected<void, std::string> UploadBuffer(
        const std::string& key, const std::vector<uint8_t>& bytes) override {
        objects[key] = std::string(bytes.begin(), bytes.end());
        return {};
    }
    tl::expected<void, std::string> UploadString(
        const std::string& key, const std::string& value) override {
        objects[key] = value;
        return {};
    }
    tl::expected<void, std::string> DownloadString(
        const std::string& key, std::string& value) override {
        ++read_calls;
        const auto found = objects.find(key);
        if (found == objects.end()) return tl::make_unexpected("missing");
        value = found->second;
        return {};
    }
    tl::expected<void, std::string> DownloadBuffer(
        const std::string& key, std::vector<uint8_t>& bytes) override {
        std::string value;
        auto result = DownloadString(key, value);
        if (result) bytes.assign(value.begin(), value.end());
        return result;
    }
    tl::expected<void, std::string> DeleteObjectsWithPrefix(
        const std::string& prefix) override {
        std::erase_if(objects, [&](const auto& entry) {
            return entry.first.starts_with(prefix);
        });
        return {};
    }
    tl::expected<void, std::string> ListObjectsWithPrefix(
        const std::string& prefix, std::vector<std::string>& keys) override {
        ++read_calls;
        keys.clear();
        for (const auto& [key, value] : objects)
            if (key.starts_with(prefix)) keys.push_back(key);
        return {};
    }
    tl::expected<SnapshotObjectInspection, std::string> InspectObject(
        const std::string& key) override {
        std::string value;
        auto result = DownloadString(key, value);
        if (!result) return tl::make_unexpected(result.error());
        return SnapshotObjectInspection{
            .stored_size = value.size(),
            .crc32c = Crc32cValue(value.data(), value.size())};
    }
    bool IsNotFoundError(const std::string& error) const override {
        return error == "missing";
    }
    std::string GetConnectionInfo() const override { return "memory"; }
    std::map<std::string, std::string> objects;
    std::atomic<int> read_calls{0};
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

class NamespaceGateTest : public HotStandbyServiceTest {
   protected:
    void SetUp() override {
        HotStandbyServiceTest::SetUp();
        config_.enable_snapshot_bootstrap = true;
        config_.oplog_poll_interval_ms = 5;
        config_.batch_oplog_retry_timeout_sec = 0;
        backend_ = std::make_shared<NamespaceBackend>();
        service_ = std::make_unique<HotStandbyService>(config_);
        service_->SetCatchUpBatchKvBackendForTesting(backend_);
        service_->SetBatchOpLogSnapshotProvider(
            std::make_unique<BatchOpLogSnapshotProvider>(
                cluster_id_, *backend_, objects_, "snapshots"));
    }
    void TearDown() override {
        // The provider references objects_, which is owned by this fixture.
        service_.reset();
        HotStandbyServiceTest::TearDown();
    }
    void SeedSnapshot() {
        OpLogBatchStorage storage(cluster_id_, *backend_);
        ASSERT_EQ(ErrorCode::OK, storage.EnsureNamespaceReady().error);
        ASSERT_EQ(ErrorCode::OK, storage.ClaimProducerView(7));
        ASSERT_EQ(ErrorCode::OK, storage.WriteBatchAndAdvancePrefix(
                                     MakeBatch(1, 1, 1), {}, 7));
        StandbyObjectMetadata metadata;
        metadata.client_id = {1, 2};
        metadata.size = 64;
        const auto chunk =
            EncodeBatchOpLogSnapshotObjectChunk(0, {{.tenant_id = "default",
                                                     .key = "old-snapshot",
                                                     .metadata = metadata}});
        const auto segments = EncodeBatchOpLogSnapshotSegments({});
        const std::string snapshot_id = "1-7";
        const auto chunk_key = ha::BuildBatchOpLogSnapshotObjectChunkKey(
            "snapshots", snapshot_id, 0);
        const auto segments_key =
            ha::BuildBatchOpLogSnapshotSegmentsKey("snapshots", snapshot_id);
        ASSERT_TRUE(objects_.UploadBuffer(chunk_key, chunk));
        ASSERT_TRUE(objects_.UploadBuffer(segments_key, segments));
        ha::BatchOpLogSnapshotManifest manifest;
        manifest.snapshot_id = snapshot_id;
        manifest.last_included_batch_id = manifest.last_included_seq = 1;
        manifest.producer_view_version = 7;
        manifest.segments = {
            .key = segments_key,
            .stored_size = segments.size(),
            .crc32c = Crc32cValue(segments.data(), segments.size())};
        manifest.object_chunks = {
            {.chunk_index = 0,
             .key = chunk_key,
             .object_count = 1,
             .stored_size = chunk.size(),
             .crc32c = Crc32cValue(chunk.data(), chunk.size())}};
        const auto manifest_bytes =
            ha::EncodeBatchOpLogSnapshotManifest(manifest);
        const auto manifest_key =
            ha::BuildBatchOpLogSnapshotManifestKey("snapshots", snapshot_id);
        ASSERT_TRUE(objects_.UploadString(manifest_key, manifest_bytes));
        ha::BatchOpLogSnapshotDescriptor descriptor;
        descriptor.snapshot_id = snapshot_id;
        descriptor.last_included_batch_id = descriptor.last_included_seq = 1;
        descriptor.producer_view_version = 7;
        descriptor.manifest_key = manifest_key;
        descriptor.manifest_size = manifest_bytes.size();
        descriptor.manifest_crc32c =
            Crc32cValue(manifest_bytes.data(), manifest_bytes.size());
        const auto bytes = ha::EncodeBatchOpLogSnapshotDescriptor(descriptor);
        ASSERT_TRUE(objects_.UploadString(
            ha::BuildBatchOpLogSnapshotDescriptorKey("snapshots", snapshot_id),
            bytes));
        ASSERT_EQ(
            ErrorCode::OK,
            backend_->Put(ha::BuildBatchOpLogSnapshotLatestKey(cluster_id_),
                          bytes));
    }
    std::shared_ptr<NamespaceBackend> backend_;
    CountingSnapshotStore objects_;
};

TEST_F(NamespaceGateTest, MissingMarkerDiscardsMemoryAndNeverLoadsOldSnapshot) {
    SeedSnapshot();
    ASSERT_EQ(ErrorCode::OK, service_->Start("", "", cluster_id_));
    ASSERT_EQ(1u, service_->GetMetadataCount());
    ASSERT_GT(objects_.read_calls.load(), 0);
    service_->MarkAppliedCursorForRestart();
    service_->Stop();
    backend_->EraseMarker(cluster_id_);
    objects_.read_calls = 0;
    const auto restores = HAMetricManager::instance()
                              .get_snapshot_operation(
                                  HAMetricManager::SnapshotOperation::Bootstrap)
                              .total;
    ASSERT_EQ(ErrorCode::OK, service_->Start("", "", cluster_id_));
    EXPECT_EQ(0, objects_.read_calls.load());
    EXPECT_EQ(restores, HAMetricManager::instance()
                            .get_snapshot_operation(
                                HAMetricManager::SnapshotOperation::Bootstrap)
                            .total);
    EXPECT_EQ(0u, service_->GetMetadataCount());
    EXPECT_EQ(0u, service_->GetLatestAppliedSequenceId());
    StandbySnapshot snapshot;
    ASSERT_EQ(ErrorCode::OK, service_->PromoteAndExportSnapshot(snapshot));
    EXPECT_TRUE(snapshot.objects.empty());
    EXPECT_TRUE(snapshot.segments.empty());
    EXPECT_EQ(0u, snapshot.oplog_sequence_id);
}

TEST_F(NamespaceGateTest, ExistingNamespaceIsReadOnlyAndRestoresSnapshot) {
    SeedSnapshot();
    const auto resets = backend_->reset_calls.load();
    const auto txns = backend_->txn_calls.load();
    std::string marker_before, marker_after, view_before, view_after;
    ASSERT_EQ(ErrorCode::OK, backend_->Get(BuildNamespaceMarkerKey(cluster_id_),
                                           marker_before));
    ASSERT_EQ(ErrorCode::OK,
              backend_->Get(BuildProducerViewKey(cluster_id_), view_before));
    ASSERT_EQ(ErrorCode::OK, service_->Start("", "", cluster_id_));
    EXPECT_EQ(1u, service_->GetMetadataCount());
    service_->Stop();
    EXPECT_EQ(resets, backend_->reset_calls.load());
    EXPECT_EQ(txns, backend_->txn_calls.load());
    ASSERT_EQ(ErrorCode::OK, backend_->Get(BuildNamespaceMarkerKey(cluster_id_),
                                           marker_after));
    ASSERT_EQ(ErrorCode::OK,
              backend_->Get(BuildProducerViewKey(cluster_id_), view_after));
    EXPECT_EQ(marker_before, marker_after);
    EXPECT_EQ(view_before, view_after);
}

TEST_F(NamespaceGateTest, ReadFailureDoesNotResetOrLoadSnapshot) {
    SeedSnapshot();
    const auto resets = backend_->reset_calls.load();
    backend_->SetGetError(ErrorCode::ETCD_OPERATION_ERROR);
    EXPECT_EQ(ErrorCode::ETCD_OPERATION_ERROR,
              service_->Start("", "", cluster_id_));
    EXPECT_EQ(resets, backend_->reset_calls.load());
    EXPECT_EQ(0, objects_.read_calls.load());
    EXPECT_FALSE(service_->IsReadyForPromotion());
}

TEST_F(NamespaceGateTest, LostMarkerBlocksPromotionCallback) {
    ASSERT_EQ(ErrorCode::OK, service_->Start("", "", cluster_id_));
    std::atomic<int> promotions{0};
    service_->SetBatchOpLogSnapshotPromotionCallback([&] { ++promotions; });
    backend_->EraseMarker(cluster_id_);
    EXPECT_NE(ErrorCode::OK, service_->Promote());
    EXPECT_EQ(0, promotions.load());
}

TEST_F(NamespaceGateTest, UnconfirmedBaselineBlocksBothStandbysAndProvider) {
    backend_->baseline_ack_unknown = true;
    const auto restores = HAMetricManager::instance()
                              .get_snapshot_operation(
                                  HAMetricManager::SnapshotOperation::Bootstrap)
                              .total;
    EXPECT_EQ(ErrorCode::ETCD_OPERATION_ERROR,
              service_->Start("", "", cluster_id_));
    EXPECT_FALSE(service_->IsReadyForPromotion());
    HotStandbyService contender(config_);
    contender.SetCatchUpBatchKvBackendForTesting(backend_);
    contender.SetBatchOpLogSnapshotProvider(
        std::make_unique<BatchOpLogSnapshotProvider>(cluster_id_, *backend_,
                                                     objects_, "snapshots"));
    EXPECT_NE(ErrorCode::OK, contender.Start("", "", cluster_id_));
    EXPECT_FALSE(contender.IsReadyForPromotion());
    EXPECT_NE(ErrorCode::OK, contender.Promote());
    OpLogBatchStorage producer(cluster_id_, *backend_);
    EXPECT_NE(ErrorCode::OK, producer.ClaimProducerView(7));
    EXPECT_EQ(0, objects_.read_calls.load());
    EXPECT_EQ(restores, HAMetricManager::instance()
                            .get_snapshot_operation(
                                HAMetricManager::SnapshotOperation::Bootstrap)
                            .total);
    // Expired owner is taken over through a full reset, not by adopting the
    // visible but unconfirmed baseline.
    backend_->Erase(BuildNamespaceResetKey(cluster_id_));
    backend_->baseline_ack_unknown = false;
    ASSERT_EQ(ErrorCode::OK, contender.Start("", "", cluster_id_));
    StandbySnapshot snapshot;
    ASSERT_EQ(ErrorCode::OK, contender.PromoteAndExportSnapshot(snapshot));
    EXPECT_EQ(0u, snapshot.oplog_sequence_id);
    EXPECT_TRUE(snapshot.objects.empty());
}

TEST_F(NamespaceGateTest, ColdDecisionSurvivesReconciliationFailureAndRestart) {
    SeedSnapshot();
    backend_->EraseMarker(cluster_id_);
    backend_->after_reset = [&] {
        OpLogBatchStorage producer(cluster_id_, *backend_);
        ASSERT_EQ(ErrorCode::OK, producer.ClaimProducerView(8));
        ASSERT_EQ(ErrorCode::OK, producer.WriteBatchAndAdvancePrefix(
                                     MakeBatch(1, 1, 1), {}, 8));
        backend_->FailNextGet(ErrorCode::ETCD_OPERATION_ERROR);
    };
    const auto restores = HAMetricManager::instance()
                              .get_snapshot_operation(
                                  HAMetricManager::SnapshotOperation::Bootstrap)
                              .total;
    EXPECT_EQ(ErrorCode::ETCD_OPERATION_ERROR,
              service_->Start("", "", cluster_id_));
    EXPECT_FALSE(service_->IsReadyForPromotion());
    ASSERT_EQ(ErrorCode::OK, service_->Start("", "", cluster_id_));
    StandbySnapshot snapshot;
    ASSERT_EQ(ErrorCode::OK, service_->PromoteAndExportSnapshot(snapshot));
    EXPECT_EQ(1u, snapshot.oplog_sequence_id);
    ASSERT_EQ(1u, snapshot.objects.size());
    EXPECT_EQ("batch_key_1", snapshot.objects.front().key);
    EXPECT_EQ(0, objects_.read_calls.load());
    EXPECT_EQ(restores, HAMetricManager::instance()
                            .get_snapshot_operation(
                                HAMetricManager::SnapshotOperation::Bootstrap)
                            .total);
}

TEST_F(NamespaceGateTest, ColdDecisionSurvivesRetryWithinStart) {
    SeedSnapshot();
    backend_->EraseMarker(cluster_id_);
    config_.batch_oplog_retry_timeout_sec = 1;
    service_ = std::make_unique<HotStandbyService>(config_);
    service_->SetCatchUpBatchKvBackendForTesting(backend_);
    service_->SetBatchOpLogSnapshotProvider(
        std::make_unique<BatchOpLogSnapshotProvider>(cluster_id_, *backend_,
                                                     objects_, "snapshots"));
    backend_->after_reset = [&] {
        OpLogBatchStorage producer(cluster_id_, *backend_);
        ASSERT_EQ(ErrorCode::OK, producer.ClaimProducerView(8));
        ASSERT_EQ(ErrorCode::OK, producer.WriteBatchAndAdvancePrefix(
                                     MakeBatch(1, 1, 1), {}, 8));
        backend_->FailNextGet(ErrorCode::ETCD_OPERATION_ERROR);
    };
    const auto restores = HAMetricManager::instance()
                              .get_snapshot_operation(
                                  HAMetricManager::SnapshotOperation::Bootstrap)
                              .total;
    ASSERT_EQ(ErrorCode::OK, service_->Start("", "", cluster_id_));
    StandbySnapshot snapshot;
    ASSERT_EQ(ErrorCode::OK, service_->PromoteAndExportSnapshot(snapshot));
    EXPECT_EQ(1u, snapshot.oplog_sequence_id);
    EXPECT_EQ(0, objects_.read_calls.load());
    EXPECT_EQ(restores, HAMetricManager::instance()
                            .get_snapshot_operation(
                                HAMetricManager::SnapshotOperation::Bootstrap)
                            .total);
}

TEST_F(NamespaceGateTest, PureOpLogPromotionRejectsMissingRequiredControls) {
    SeedSnapshot();
    config_.enable_snapshot_bootstrap = false;
    const std::vector<std::string> required{
        BuildDurablePrefixKey(cluster_id_), BuildProducerViewKey(cluster_id_),
        ha::BuildBatchOpLogSnapshotCompactionFloorKey(cluster_id_)};
    for (const auto& key : required) {
        SCOPED_TRACE(key);
        service_ = std::make_unique<HotStandbyService>(config_);
        service_->SetCatchUpBatchKvBackendForTesting(backend_);
        ASSERT_EQ(ErrorCode::OK, service_->Start("", "", cluster_id_));
        std::string before;
        ASSERT_EQ(ErrorCode::OK, backend_->Get(key, before));
        backend_->Erase(key);
        std::atomic<int> promotions{0};
        service_->SetBatchOpLogSnapshotPromotionCallback([&] { ++promotions; });
        StandbySnapshot snapshot;
        EXPECT_NE(ErrorCode::OK, service_->PromoteAndExportSnapshot(snapshot));
        EXPECT_EQ(0, promotions.load());
        service_->Stop();
        ASSERT_EQ(ErrorCode::OK, backend_->Put(key, before));
    }
}

TEST_F(NamespaceGateTest,
       FailedPromotionQuiescesReplicationBeforeCursorPreservation) {
    SeedSnapshot();
    ASSERT_EQ(ErrorCode::OK, service_->Start("", "", cluster_id_));

    OpLogBatchStorage producer(cluster_id_, *backend_);
    ASSERT_EQ(ErrorCode::OK, producer.ClaimProducerView(8));
    ASSERT_EQ(ErrorCode::OK, producer.WriteBatchAndAdvancePrefix(
                                 MakeBatch(2, 2, 2), {1, 1}, 8));
    for (int i = 0; i < 100 && service_->GetLatestAppliedSequenceId() < 2;
         ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    ASSERT_EQ(2u, service_->GetLatestAppliedSequenceId());

    // Invalidate the namespace after the standby has applied a later batch.
    std::string durable_prefix;
    ASSERT_EQ(ErrorCode::OK, backend_->Get(BuildDurablePrefixKey(cluster_id_),
                                           durable_prefix));
    backend_->Erase(BuildDurablePrefixKey(cluster_id_));
    StandbySnapshot snapshot;
    EXPECT_NE(ErrorCode::OK, service_->PromoteAndExportSnapshot(snapshot));

    // The controller calls this immediately after a failed promotion. It must
    // join the replication loop before reading the applied cursor.
    service_->MarkAppliedCursorForRestart();
    service_->Stop();

    ASSERT_EQ(ErrorCode::OK, backend_->Put(BuildDurablePrefixKey(cluster_id_),
                                           durable_prefix));
    ASSERT_EQ(ErrorCode::OK, service_->Start("", "", cluster_id_));
    EXPECT_EQ(StandbyState::WATCHING, service_->GetState());
}

TEST_F(NamespaceGateTest, PureOpLogPromotionStillReplaysValidatedHistory) {
    SeedSnapshot();
    config_.enable_snapshot_bootstrap = false;
    service_ = std::make_unique<HotStandbyService>(config_);
    service_->SetCatchUpBatchKvBackendForTesting(backend_);
    ASSERT_EQ(ErrorCode::OK, service_->Start("", "", cluster_id_));
    StandbySnapshot snapshot;
    ASSERT_EQ(ErrorCode::OK, service_->PromoteAndExportSnapshot(snapshot));
    EXPECT_EQ(1u, snapshot.oplog_sequence_id);
    ASSERT_EQ(1u, snapshot.objects.size());
    EXPECT_EQ("batch_key_1", snapshot.objects.front().key);
    EXPECT_EQ(0, objects_.read_calls.load());
}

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
    EXPECT_FALSE(service_->GetLastAppliedBatchOpLogSnapshotPrefix());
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

TEST_F(HotStandbyServiceTest,
       SnapshotCaptureLeaseTransfersAndReleasesOnDestruction) {
    auto backend = std::make_shared<FakeCaptureHaKvBackend>();
    SegmentMountOp mount;
    mount.segment_name = "segment-1";
    mount.transport_endpoint = "127.0.0.1:12345";
    mount.capacity = 4096;
    mount.is_memory_segment = true;
    auto mount_payload = struct_pack::serialize(mount);
    ASSERT_EQ(
        ErrorCode::OK,
        backend->Put(
            BuildBatchRecordKey(cluster_id_, 1),
            EncodeOpLogBatchRecord(MakeCaptureBatch(
                1, 1, OpType::SEGMENT_MOUNT, mount.segment_name,
                std::string(mount_payload.begin(), mount_payload.end())))));
    ASSERT_EQ(
        ErrorCode::OK,
        backend->Put(BuildDurablePrefixKey(cluster_id_),
                     EncodeDurablePrefix({.batch_id = 1, .last_seq = 1})));
    ASSERT_EQ(ErrorCode::OK,
              backend->Put(BuildProducerViewKey(cluster_id_), "7"));
    config_.enable_oplog_following = true;
    config_.oplog_poll_interval_ms = 1;
    service_ = std::make_unique<HotStandbyService>(config_);
    service_->SetCatchUpBatchKvBackendForTesting(backend);
    ASSERT_EQ(ErrorCode::OK, service_->Start("", "", cluster_id_));

    auto capture = service_->BeginBatchOpLogSnapshotCapture();
    ASSERT_TRUE(capture.has_value());
    EXPECT_EQ(1u, capture->last_included_seq);
    EXPECT_EQ(1u, capture->last_included_batch_id);
    EXPECT_EQ(7, capture->producer_view_version);
    ASSERT_EQ(1u, capture->segments.size());
    EXPECT_EQ(mount.segment_name, capture->segments[0].segment_name);
    EXPECT_EQ(mount.transport_endpoint,
              capture->segments[0].transport_endpoint);

    std::optional<BatchOpLogSnapshotCapture> capture_owner(std::move(*capture));
    EXPECT_TRUE(capture->done());
    std::vector<StandbyObjectEntry> moved_from_chunk;
    EXPECT_FALSE(service_->CopyNextBatchOpLogSnapshotChunk(1, *capture,
                                                           moved_from_chunk));
    capture.reset();

    std::vector<StandbyObjectEntry> chunk;
    ASSERT_TRUE(
        service_->CopyNextBatchOpLogSnapshotChunk(2, *capture_owner, chunk));
    EXPECT_TRUE(chunk.empty());
    EXPECT_TRUE(capture_owner->done());

    ASSERT_EQ(ErrorCode::OK,
              backend->Put(BuildBatchRecordKey(cluster_id_, 2),
                           EncodeOpLogBatchRecord(MakeCaptureBatch(2, 2))));
    ASSERT_EQ(
        ErrorCode::OK,
        backend->Put(BuildDurablePrefixKey(cluster_id_),
                     EncodeDurablePrefix({.batch_id = 2, .last_seq = 2})));
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    EXPECT_EQ(1u, service_->GetLatestAppliedSequenceId());

    capture_owner.reset();
    for (int i = 0; i < 100 && service_->GetLatestAppliedSequenceId() != 2;
         ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    EXPECT_EQ(2u, service_->GetLatestAppliedSequenceId());
}

TEST_F(HotStandbyServiceTest, PromotionCancelsActiveSnapshotCapture) {
    auto backend = std::make_shared<FakeCaptureHaKvBackend>();
    ASSERT_EQ(
        ErrorCode::OK,
        backend->Put(BuildDurablePrefixKey(cluster_id_),
                     EncodeDurablePrefix({.batch_id = 0, .last_seq = 0})));
    config_.enable_oplog_following = true;
    config_.oplog_poll_interval_ms = 1;
    service_ = std::make_unique<HotStandbyService>(config_);
    service_->SetCatchUpBatchKvBackendForTesting(backend);
    ASSERT_EQ(ErrorCode::OK, service_->Start("", "", cluster_id_));

    auto capture = service_->BeginBatchOpLogSnapshotCapture();
    ASSERT_TRUE(capture.has_value());
    ASSERT_EQ(ErrorCode::OK, service_->Promote());

    std::vector<StandbyObjectEntry> chunk;
    EXPECT_FALSE(service_->CopyNextBatchOpLogSnapshotChunk(1, *capture, chunk));
}

// ========== 6.1.7 Replication loop tests ==========

TEST_F(HotStandbyServiceTest, TestReplicationLoop_UpdatesMetrics) {
    auto backend = MakeBackendWithBatch(cluster_id_, 1, 1, 1);
    config_.enable_oplog_following = true;
    config_.oplog_poll_interval_ms = 1;
    service_ = CreateOplogFollowingStandby(config_, cluster_id_, backend);

    // Shared so Stop()/TearDown callbacks cannot outlive a stack atomic.
    auto observed_applied = std::make_shared<std::atomic<uint64_t>>(0);
    service_->SetSyncStatusCallback(
        [observed_applied](const StandbySyncStatus& status) {
            observed_applied->store(status.applied_seq_id,
                                    std::memory_order_relaxed);
        });

    ASSERT_EQ(ErrorCode::OK,
              service_->Start("primary", oplog_endpoints_, cluster_id_));
    ASSERT_TRUE(WaitForAppliedSequence(*service_, 1));
    EXPECT_EQ(static_cast<int64_t>(StandbyState::WATCHING),
              HAMetricManager::instance().get_standby_state());
    for (int i = 0; i < 100 && observed_applied->load() < 1; ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    EXPECT_GE(observed_applied->load(), 1u);
    service_->Stop();
    service_->SetSyncStatusCallback({});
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
    auto backend = std::make_shared<AdvancingSuffixLagBackend>(
        cluster_id_, std::make_shared<FakeHaKvBackend>());
    ASSERT_EQ(
        ErrorCode::OK,
        backend->Put(BuildDurablePrefixKey(cluster_id_),
                     EncodeDurablePrefix({.batch_id = 0, .last_seq = 0})));
    config_.enable_snapshot_bootstrap = false;
    config_.enable_oplog_following = true;
    config_.oplog_poll_interval_ms = 1;
    config_.batch_oplog_retry_timeout_sec = 1;
    config_.oplog_standby_max_batches_per_poll = 2;
    service_ = CreateOplogFollowingStandby(config_, cluster_id_, backend);
    LocalFileSnapshotObjectStore objects("/tmp/mooncake-suffix-lag-promotion");
    service_->SetBatchOpLogSnapshotProvider(
        std::make_unique<BatchOpLogSnapshotProvider>(cluster_id_, *backend,
                                                     objects, "snapshots"));
    ASSERT_EQ(ErrorCode::OK, service_->Start("", "", cluster_id_));
    auto capture = service_->BeginBatchOpLogSnapshotCapture();
    ASSERT_TRUE(capture);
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
    config_.batch_oplog_retry_timeout_sec = 180;
    service_ = std::make_unique<HotStandbyService>(config_);
    service_->SetCatchUpBatchKvBackendForTesting(backend);
    ASSERT_EQ(ErrorCode::OK, service_->Start("", "", cluster_id_));
    // Pause background replication before publishing the promotion backlog.
    auto capture = service_->BeginBatchOpLogSnapshotCapture();
    ASSERT_TRUE(capture);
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
