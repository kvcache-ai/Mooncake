#include "ha_metric_manager.h"
#include "hot_standby_service.h"

#include <gtest/gtest.h>
#include <unistd.h>

#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <future>
#include <map>
#include <mutex>
#include <thread>

#include "crc32c.h"
#include "ha/common/advancing_suffix_lag_backend.h"
#include "ha/kv/ha_kv_backend.h"
#include "ha/oplog/oplog_batch_codec.h"
#include "ha/snapshot/batch_oplog/codec.h"
#include "ha/snapshot/batch_oplog/metadata.h"
#include "ha/snapshot/object/backends/local/local_file_snapshot_object_store.h"

namespace mooncake::test {
namespace {

class MemoryBackend final : public HaKvBackend {
   public:
    ErrorCode DeleteRange(std::string_view, std::string_view) override {
        return ErrorCode::INVALID_PARAMS;
    }

    ErrorCode Get(std::string_view key, std::string& value) override {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = values_.find(std::string(key));
        if (it == values_.end()) return ErrorCode::ETCD_KEY_NOT_EXIST;
        value = it->second;
        return ErrorCode::OK;
    }
    ErrorCode Put(std::string_view key, std::string_view value) override {
        std::lock_guard<std::mutex> lock(mutex_);
        values_[std::string(key)] = std::string(value);
        return ErrorCode::OK;
    }
    void PutBatchAtomically(const std::vector<KvPair>& pairs) {
        std::lock_guard<std::mutex> lock(mutex_);
        for (const auto& pair : pairs) {
            values_[pair.key] = pair.value;
        }
    }
    ErrorCode Range(std::string_view begin, std::string_view end, size_t limit,
                    std::vector<KvPair>& output) override {
        std::lock_guard<std::mutex> lock(mutex_);
        return RangeLocked(begin, end, limit, output);
    }
    ErrorCode RangeSerializable(std::string_view begin, std::string_view end,
                                size_t limit,
                                std::vector<KvPair>& output) override {
        std::lock_guard<std::mutex> lock(mutex_);
        serializable_range_times_.push_back(std::chrono::steady_clock::now());
        output.clear();
        if (stale_serializable_ranges_ > 0) {
            --stale_serializable_ranges_;
            return ErrorCode::OK;
        }
        const auto error = RangeLocked(begin, end, limit, output);
        if (error == ErrorCode::OK && !advance_after_batch_key_.empty()) {
            bool found_trigger = false;
            for (const auto& pair : output) {
                if (pair.key == advance_after_batch_key_) {
                    found_trigger = true;
                    break;
                }
            }
            if (found_trigger) {
                values_[advance_batch_.key] = advance_batch_.value;
                values_[advance_prefix_.key] = advance_prefix_.value;
                stale_serializable_ranges_ = stale_ranges_after_advance_;
                advance_after_batch_key_.clear();
            }
        }
        return error;
    }
    void AdvancePrefixAfterRangeContaining(std::string trigger_batch_key,
                                           KvPair batch, KvPair prefix,
                                           size_t stale_ranges) {
        std::lock_guard<std::mutex> lock(mutex_);
        advance_after_batch_key_ = std::move(trigger_batch_key);
        advance_batch_ = std::move(batch);
        advance_prefix_ = std::move(prefix);
        stale_ranges_after_advance_ = stale_ranges;
        serializable_range_times_.clear();
    }
    std::vector<std::chrono::steady_clock::time_point>
    SerializableRangeTimes() {
        std::lock_guard<std::mutex> lock(mutex_);
        return serializable_range_times_;
    }
    bool SupportsTxn() const override { return true; }
    ErrorCode Txn(const KvTxn& txn) override {
        std::lock_guard<std::mutex> lock(mutex_);
        for (const auto& put : txn.puts) values_[put.key] = put.value;
        return ErrorCode::OK;
    }

   private:
    ErrorCode RangeLocked(std::string_view begin, std::string_view end,
                          size_t limit, std::vector<KvPair>& output) {
        output.clear();
        for (auto it = values_.lower_bound(std::string(begin));
             it != values_.end() && it->first < end &&
             (limit == 0 || output.size() < limit);
             ++it) {
            output.push_back({it->first, it->second});
        }
        return ErrorCode::OK;
    }
    std::mutex mutex_;
    std::map<std::string, std::string> values_;
    size_t stale_serializable_ranges_{0};
    std::string advance_after_batch_key_;
    KvPair advance_batch_;
    KvPair advance_prefix_;
    size_t stale_ranges_after_advance_{0};
    std::vector<std::chrono::steady_clock::time_point>
        serializable_range_times_;
};

template <typename Predicate>
bool WaitUntil(Predicate predicate) {
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (!predicate()) {
        if (std::chrono::steady_clock::now() >= deadline) return false;
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return true;
}

class RebootstrapTest : public ::testing::Test {
   protected:
    void SetUp() override {
        char pattern[] = "/tmp/mooncake-n09-XXXXXX";
        const auto* directory = mkdtemp(pattern);
        ASSERT_NE(nullptr, directory);
        root_ = directory;
        objects_ = std::make_unique<LocalFileSnapshotObjectStore>(root_);
        HotStandbyConfig config;
        config.enable_snapshot_bootstrap = true;
        config.enable_verification = false;
        config.oplog_poll_interval_ms = 10;
        config.batch_oplog_retry_timeout_sec = 1;
        config.oplog_standby_max_batches_per_poll = 2;
        service_ = std::make_unique<HotStandbyService>(config);
        lag_backend_ =
            std::make_shared<AdvancingSuffixLagBackend>("n09", backend_);
        service_->SetCatchUpBatchKvBackendForTesting(lag_backend_);
        service_->SetBatchOpLogSnapshotProvider(
            std::make_unique<BatchOpLogSnapshotProvider>(
                "n09", *lag_backend_, *objects_, "snapshots"));
        Publish(1, "old", false);
        OpLogEntry initial;
        initial.sequence_id = 1;
        initial.op_type = OpType::REMOVE;
        initial.object_key = "absent";
        OpLogBatchRecord batch;
        batch.batch_id = batch.first_seq = batch.last_seq = 1;
        batch.entries = {initial};
        backend_->Put(BuildBatchRecordKey("n09", 1),
                      EncodeOpLogBatchRecord(batch));
        Prefix(1);
        ASSERT_EQ(ErrorCode::OK, service_->Start("", "", "n09"));
    }
    void TearDown() override {
        ReleaseSwap();
        service_->Stop();
        if (armed_) unsetenv("MOONCAKE_TEST_FAILPOINT_DIR");
        std::filesystem::remove_all(root_);
    }
    void Prefix(uint64_t id) {
        backend_->Put(BuildDurablePrefixKey("n09"),
                      EncodeDurablePrefix({.batch_id = id, .last_seq = id}));
    }
    void Publish(uint64_t id, const std::string& key, bool fallback) {
        const auto snapshot_id = std::to_string(id) + "-1";
        const auto segments = EncodeBatchOpLogSnapshotSegments(
            {{.segment_name = key,
              .transport_endpoint = key + ":1234",
              .file_path = ""}});
        const auto segment_key =
            ha::BuildBatchOpLogSnapshotSegmentsKey("snapshots", snapshot_id);
        ASSERT_TRUE(objects_->UploadBuffer(segment_key, segments));
        const auto chunk = EncodeBatchOpLogSnapshotObjectChunk(
            0, {{.key = key, .metadata = {}},
                {.key = "remove-me", .metadata = {}}});
        const auto chunk_key = ha::BuildBatchOpLogSnapshotObjectChunkKey(
            "snapshots", snapshot_id, 0);
        ASSERT_TRUE(objects_->UploadBuffer(chunk_key, chunk));
        ha::BatchOpLogSnapshotManifest manifest;
        manifest.snapshot_id = snapshot_id;
        manifest.last_included_batch_id = id;
        manifest.last_included_seq = id;
        manifest.segments = {
            .key = segment_key,
            .stored_size = segments.size(),
            .crc32c = Crc32cValue(segments.data(), segments.size())};
        manifest.object_chunks = {
            {.chunk_index = 0,
             .key = chunk_key,
             .object_count = 2,
             .stored_size = chunk.size(),
             .crc32c = Crc32cValue(chunk.data(), chunk.size())}};
        const auto bytes = ha::EncodeBatchOpLogSnapshotManifest(manifest);
        ha::BatchOpLogSnapshotDescriptor descriptor;
        descriptor.snapshot_id = snapshot_id;
        descriptor.last_included_batch_id = id;
        descriptor.last_included_seq = id;
        descriptor.manifest_key =
            ha::BuildBatchOpLogSnapshotManifestKey("snapshots", snapshot_id);
        descriptor.manifest_size = bytes.size();
        descriptor.manifest_crc32c = Crc32cValue(bytes.data(), bytes.size());
        ASSERT_TRUE(objects_->UploadString(descriptor.manifest_key, bytes));
        const auto encoded = ha::EncodeBatchOpLogSnapshotDescriptor(descriptor);
        ASSERT_TRUE(objects_->UploadString(
            ha::BuildBatchOpLogSnapshotDescriptorKey("snapshots", snapshot_id),
            encoded));
        backend_->Put(fallback ? ha::BuildBatchOpLogSnapshotFallbackKey("n09")
                               : ha::BuildBatchOpLogSnapshotLatestKey("n09"),
                      encoded);
    }
    void Compact() {
        OpLogEntry entry;
        entry.sequence_id = 4;
        entry.op_type = OpType::REMOVE;
        entry.tenant_id = "default";
        entry.object_key = "remove-me";
        OpLogBatchRecord batch;
        batch.batch_id = batch.first_seq = batch.last_seq = 4;
        batch.entries = {entry};
        backend_->PutBatchAtomically({
            {BuildBatchRecordKey("n09", 4), EncodeOpLogBatchRecord(batch)},
            {ha::BuildBatchOpLogSnapshotCompactionFloorKey("n09"), "3"},
            {BuildDurablePrefixKey("n09"),
             EncodeDurablePrefix({.batch_id = 4, .last_seq = 4})},
        });
    }
    void ExpectLiveSuffix(uint64_t id) {
        OpLogBatchRecord batch;
        batch.batch_id = id;
        batch.first_seq = id;
        batch.last_seq = id + 1;
        for (uint64_t seq = batch.first_seq; seq <= batch.last_seq; ++seq) {
            OpLogEntry entry;
            entry.sequence_id = seq;
            entry.op_type = OpType::REMOVE;
            entry.tenant_id = "default";
            entry.object_key = "remove-me";
            batch.entries.push_back(entry);
        }
        backend_->PutBatchAtomically({
            {BuildBatchRecordKey("n09", id), EncodeOpLogBatchRecord(batch)},
            {BuildDurablePrefixKey("n09"),
             EncodeDurablePrefix({.batch_id = id, .last_seq = batch.last_seq})},
        });

        ASSERT_TRUE(WaitUntil([&] {
            return service_->GetSyncStatus().applied_seq_id == batch.last_seq;
        }));
        EXPECT_EQ(batch.last_seq, service_->GetLatestAppliedSequenceId());
        EXPECT_EQ(0u, service_->GetSyncStatus().lag_entries);
        auto& metrics = HAMetricManager::instance();
        EXPECT_EQ(id, metrics.get_snapshot_runtime().applied_batch);
        EXPECT_EQ(static_cast<int64_t>(batch.last_seq),
                  metrics.get_oplog_applied_sequence_id());
    }
    void ExpectOldState() {
        StandbySnapshot snapshot;
        ASSERT_TRUE(service_->ExportStandbySnapshot(snapshot));
        EXPECT_EQ(1u, snapshot.oplog_sequence_id);
        EXPECT_EQ(1u, service_->GetSyncStatus().applied_seq_id);
        auto& metrics = HAMetricManager::instance();
        EXPECT_EQ(1, metrics.get_oplog_applied_sequence_id());
        EXPECT_NE(std::string::npos, metrics.serialize_metrics().find(
                                         "\nha_oplog_applied_sequence_id 1\n"));
        ASSERT_EQ(2u, snapshot.objects.size());
        ASSERT_EQ(1u, snapshot.segments.size());
        EXPECT_EQ("old", snapshot.segments[0].segment_name);
        EXPECT_FALSE(service_->IsReadyForPromotion());
        EXPECT_EQ(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS,
                  service_->Promote());
    }
    void ExpectRecovered() {
        ASSERT_TRUE(WaitUntil([&] {
            return service_->GetLatestAppliedSequenceId() == 4 &&
                   !service_->GetSyncStatus().is_recovering;
        }));
        EXPECT_EQ(4,
                  HAMetricManager::instance().get_oplog_applied_sequence_id());
        EXPECT_TRUE(service_->IsReadyForPromotion());
        auto handoff = service_->PromoteAndDetachBatchOpLogStore();
        ASSERT_TRUE(handoff);
        EXPECT_EQ(4u, handoff->applied_cursor.batch_id);
        EXPECT_EQ(4u, handoff->applied_cursor.last_seq);
        EXPECT_EQ(1u, handoff->metadata_store->GetKeyCount());
        EXPECT_TRUE(handoff->metadata_store->Exists("new"));
        ASSERT_EQ(1u, handoff->segments.size());
        EXPECT_EQ("new", handoff->segments[0].segment_name);
    }
    void ArmSwap() {
        setenv("MOONCAKE_TEST_FAILPOINT_DIR", root_.c_str(), 1);
        armed_ = true;
        std::ofstream(root_ + "/standby_rebootstrap_before_swap.arm");
    }
    void ReleaseSwap() {
        if (armed_)
            std::ofstream(root_ + "/standby_rebootstrap_before_swap.release");
    }
    std::string root_;
    bool armed_{false};
    std::shared_ptr<MemoryBackend> backend_{std::make_shared<MemoryBackend>()};
    std::unique_ptr<LocalFileSnapshotObjectStore> objects_;
    std::unique_ptr<HotStandbyService> service_;
    std::shared_ptr<AdvancingSuffixLagBackend> lag_backend_;
};

TEST_F(RebootstrapTest, SnapshotBootstrapWithoutSuffixSetsAppliedMetric) {
    // SetUp publishes a snapshot covering seq 1 with no OpLog suffix beyond it.
    service_->Stop();
    auto& metrics = HAMetricManager::instance();
    metrics.set_oplog_applied_sequence_id(0);
    metrics.update_snapshot_runtime(
        [](auto& runtime) { runtime.applied_batch = 0; });
    HotStandbyConfig config;
    config.enable_snapshot_bootstrap = true;
    config.enable_verification = false;
    config.oplog_poll_interval_ms = 1;
    service_ = std::make_unique<HotStandbyService>(config);
    service_->SetCatchUpBatchKvBackendForTesting(backend_);
    service_->SetBatchOpLogSnapshotProvider(
        std::make_unique<BatchOpLogSnapshotProvider>("n09", *backend_,
                                                     *objects_, "snapshots"));
    ASSERT_EQ(ErrorCode::OK, service_->Start("", "", "n09"));
    const auto status = service_->GetSyncStatus();
    EXPECT_EQ(1u, status.applied_seq_id);
    EXPECT_EQ(0u, status.lag_entries);
    EXPECT_EQ(1, metrics.get_oplog_applied_sequence_id());
    EXPECT_EQ(1u, metrics.get_snapshot_runtime().applied_batch);
}

TEST_F(RebootstrapTest, AppliedMetricAdvancesWithLiveSuffixAfterBootstrap) {
    ExpectLiveSuffix(2);
}

TEST_F(RebootstrapTest, AppliedMetricAdvancesWithLiveSuffixAfterSwap) {
    Publish(3, "new", false);
    Compact();
    ASSERT_TRUE(WaitUntil([&] {
        const auto status = service_->GetSyncStatus();
        return status.applied_seq_id == 4 && !status.is_recovering;
    }));
    ExpectLiveSuffix(5);
}

TEST_F(RebootstrapTest, RejectedSuffixDoesNotPublishCandidateSequence) {
    auto& metrics = HAMetricManager::instance();
    const auto operation = HAMetricManager::SnapshotOperation::Rebootstrap;
    const auto before = metrics.get_snapshot_operation(operation);
    Publish(3, "new", false);
    // The candidate replays batch 4, then discovers a corrupt batch 5
    // during catch-up. The live standby still owns sequence 1.
    backend_->AdvancePrefixAfterRangeContaining(
        BuildBatchRecordKey("n09", 4),
        {.key = BuildBatchRecordKey("n09", 5), .value = "corrupt"},
        {.key = BuildDurablePrefixKey("n09"),
         .value = EncodeDurablePrefix({.batch_id = 5, .last_seq = 5})},
        0);
    Compact();

    ASSERT_TRUE(WaitUntil([&] {
        return metrics.get_snapshot_operation(operation).errors > before.errors;
    }));
    ExpectOldState();
    EXPECT_EQ(1u, metrics.get_snapshot_runtime().applied_batch);
}

TEST_F(RebootstrapTest, RebootstrapWithoutSuffixSetsAppliedMetric) {
    // The snapshot covers batch 4, so the swap installs it with no suffix to
    // replay and ApplyOpLogEntry never runs on the candidate.
    auto& metrics = HAMetricManager::instance();
    Publish(4, "new", false);
    metrics.set_oplog_applied_sequence_id(0);
    Compact();
    ASSERT_TRUE(WaitUntil([&] {
        return service_->GetLatestAppliedSequenceId() == 4 &&
               !service_->GetSyncStatus().is_recovering;
    }));
    EXPECT_EQ(0u, metrics.get_snapshot_runtime().suffix_batches);
    EXPECT_EQ(4u, metrics.get_snapshot_runtime().applied_batch);
    EXPECT_EQ(4, metrics.get_oplog_applied_sequence_id());
    EXPECT_EQ(4u, service_->GetSyncStatus().applied_seq_id);
    EXPECT_TRUE(service_->IsReadyForPromotion());
    auto handoff = service_->PromoteAndDetachBatchOpLogStore();
    ASSERT_TRUE(handoff);
    EXPECT_EQ(4u, handoff->applied_cursor.last_seq);
    ASSERT_EQ(1u, handoff->segments.size());
    EXPECT_EQ("new", handoff->segments[0].segment_name);
}

TEST_F(RebootstrapTest, CorruptLatestUsesFallbackAndReplaysSuffix) {
    auto& metrics = HAMetricManager::instance();
    const auto before = metrics.get_snapshot_operation(
        HAMetricManager::SnapshotOperation::Rebootstrap);
    Publish(3, "new", true);
    backend_->Put(ha::BuildBatchOpLogSnapshotLatestKey("n09"), "{}");
    Compact();
    ExpectRecovered();
    ASSERT_TRUE(WaitUntil([&] {
        return metrics
                   .get_snapshot_operation(
                       HAMetricManager::SnapshotOperation::Rebootstrap)
                   .total > before.total;
    }));
    EXPECT_EQ(before.errors,
              metrics
                  .get_snapshot_operation(
                      HAMetricManager::SnapshotOperation::Rebootstrap)
                  .errors);
    EXPECT_EQ(1u, metrics.get_snapshot_runtime().suffix_batches);
    EXPECT_EQ(3u, metrics.get_snapshot_runtime().compaction_floor);
}

TEST_F(RebootstrapTest, WaitsBetweenPagesWhileSerializableRangeLags) {
    Publish(3, "new", false);
    OpLogEntry entry;
    entry.sequence_id = 5;
    entry.op_type = OpType::REMOVE;
    entry.tenant_id = "default";
    entry.object_key = "remove-me";
    OpLogBatchRecord batch;
    batch.batch_id = batch.first_seq = batch.last_seq = 5;
    batch.entries = {entry};
    backend_->AdvancePrefixAfterRangeContaining(
        BuildBatchRecordKey("n09", 4),
        {.key = BuildBatchRecordKey("n09", 5),
         .value = EncodeOpLogBatchRecord(batch)},
        {.key = BuildDurablePrefixKey("n09"),
         .value = EncodeDurablePrefix({.batch_id = 5, .last_seq = 5})},
        3);
    Compact();

    ASSERT_TRUE(WaitUntil([&] {
        return service_->GetLatestAppliedSequenceId() == 5 &&
               !service_->GetSyncStatus().is_recovering;
    }));
    const auto range_times = backend_->SerializableRangeTimes();
    ASSERT_GE(range_times.size(), 5u);
    EXPECT_GE(range_times[4] - range_times[1], std::chrono::milliseconds(20));
}

TEST_F(RebootstrapTest,
       RevalidatesPostRestoreSuffixDespiteContinuousBatchProgress) {
    Publish(3, "new", false);
    lag_backend_->LagAfterRangeContaining(BuildBatchRecordKey("n09", 4), 5, 3);
    Compact();

    ASSERT_TRUE(WaitUntil([&] {
        return service_->GetLatestAppliedSequenceId() >= 6 &&
               !service_->GetSyncStatus().is_recovering;
    }));
    EXPECT_TRUE(service_->IsReadyForPromotion());
    StandbySnapshot snapshot;
    ASSERT_TRUE(service_->ExportStandbySnapshot(snapshot));
    ASSERT_EQ(1u, snapshot.segments.size());
    EXPECT_EQ("new", snapshot.segments[0].segment_name);
}

TEST_F(RebootstrapTest, NoEligibleSnapshotPreservesStateAndRetriesOnline) {
    Compact();
    ASSERT_TRUE(
        WaitUntil([&] { return service_->GetSyncStatus().is_recovering; }));
    ExpectOldState();
    Publish(3, "new", false);
    ExpectRecovered();
}

TEST_F(RebootstrapTest, CorruptCandidatePreservesOldStateUntilRepaired) {
    Publish(3, "new", false);
    ASSERT_TRUE(objects_->UploadString(
        ha::BuildBatchOpLogSnapshotObjectChunkKey("snapshots", "3-1", 0),
        "corrupt"));
    Compact();
    ASSERT_TRUE(
        WaitUntil([&] { return service_->GetSyncStatus().is_recovering; }));
    ExpectOldState();
    Publish(3, "new", false);
    ExpectRecovered();
}

#ifdef MOONCAKE_ENABLE_TEST_FAILPOINTS
TEST_F(RebootstrapTest, PromotionDuringSwapFailsClosedThenSucceeds) {
    ArmSwap();
    Publish(3, "new", false);
    Compact();
    ASSERT_TRUE(WaitUntil([&] {
        return std::filesystem::exists(root_ +
                                       "/standby_rebootstrap_before_swap.hit");
    }));
    ExpectOldState();
    EXPECT_EQ(1u,
              HAMetricManager::instance().get_snapshot_runtime().applied_batch);
    EXPECT_EQ(
        3u,
        HAMetricManager::instance().get_snapshot_runtime().compaction_floor);
    ReleaseSwap();
    ExpectRecovered();
}

TEST_F(RebootstrapTest, StopDuringSwapDoesNotDeadlockOrInstallCandidate) {
    ArmSwap();
    Publish(3, "new", false);
    Compact();
    ASSERT_TRUE(WaitUntil([&] {
        return std::filesystem::exists(root_ +
                                       "/standby_rebootstrap_before_swap.hit");
    }));
    auto stopped = std::async(std::launch::async, [&] { service_->Stop(); });
    EXPECT_TRUE(WaitUntil(
        [&] { return service_->GetState() == StandbyState::STOPPED; }));
    ReleaseSwap();
    ASSERT_EQ(std::future_status::ready,
              stopped.wait_for(std::chrono::seconds(5)));
    EXPECT_EQ(1u, service_->GetLatestAppliedSequenceId());
    EXPECT_EQ(1, HAMetricManager::instance().get_oplog_applied_sequence_id());
    EXPECT_EQ(2u, service_->GetMetadataCount());
    EXPECT_EQ(1u,
              HAMetricManager::instance().get_snapshot_runtime().applied_batch);
}

TEST_F(RebootstrapTest, FloorAdvancingBeforeSwapRejectsCandidate) {
    ArmSwap();
    Publish(3, "new", false);
    Compact();
    ASSERT_TRUE(WaitUntil([&] {
        return std::filesystem::exists(root_ +
                                       "/standby_rebootstrap_before_swap.hit");
    }));
    backend_->Put(ha::BuildBatchOpLogSnapshotCompactionFloorKey("n09"), "4");
    ReleaseSwap();
    ASSERT_TRUE(WaitUntil([&] {
        return !std::filesystem::exists(root_ +
                                        "/standby_rebootstrap_before_swap.hit");
    }));
    ExpectOldState();
    Publish(4, "new", false);
    ASSERT_TRUE(WaitUntil([&] {
        return service_->GetLatestAppliedSequenceId() == 4 &&
               !service_->GetSyncStatus().is_recovering;
    }));
    EXPECT_TRUE(service_->IsReadyForPromotion());
}
#endif

TEST_F(RebootstrapTest, RestartResumesPreservedPromotionCursor) {
    service_->Stop();
    auto metadata = std::make_unique<StandbyMetadataStore>();
    ASSERT_TRUE(metadata->RestoreMetadata("default", "advanced", {}));
    DurablePrefix cursor{.batch_id = 50, .last_seq = 50};
    ASSERT_EQ(ErrorCode::OK, service_->PreservePromotionBaseline(
                                 std::move(metadata), cursor,
                                 /*producer_view_version=*/7, {}));
    EXPECT_EQ(50u, service_->GetSyncStatus().applied_seq_id);
    EXPECT_EQ(50, HAMetricManager::instance().get_oplog_applied_sequence_id());
    Prefix(50);
    HAMetricManager::instance().set_oplog_applied_sequence_id(0);
    ASSERT_EQ(ErrorCode::OK, service_->Start("", "", "n09"));
    EXPECT_EQ(50u, service_->GetLatestAppliedSequenceId());
    EXPECT_EQ(50, HAMetricManager::instance().get_oplog_applied_sequence_id());
    EXPECT_EQ(1u, service_->GetMetadataCount());
    EXPECT_EQ(50u, service_->GetSyncStatus().applied_seq_id);
}

TEST_F(RebootstrapTest,
       MarkAppliedCursorForRestartSkipsStaleCursorWhileRecovering) {
    // Trigger compaction without publishing a replacement snapshot yet so the
    // standby stays in recovering_ with stale pre-compaction state at seq 1.
    Compact();
    ASSERT_TRUE(
        WaitUntil([&] { return service_->GetSyncStatus().is_recovering; }));
    EXPECT_EQ(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS, service_->Promote());

    // Stop() joins ReplicationLoop while recovering_ remains true; calling
    // MarkAppliedCursorForRestart() must NOT preserve the stale seq-1 cursor.
    service_->Stop();
    service_->MarkAppliedCursorForRestart();

    // Publish a snapshot covering seq 3 and restart: Start() must synchronously
    // load the snapshot baseline and replay suffix batch 4 without relying on
    // background Rebootstrap.
    Publish(3, "new", false);
    const auto rebootstrap_before =
        HAMetricManager::instance()
            .get_snapshot_operation(
                HAMetricManager::SnapshotOperation::Rebootstrap)
            .total;
    ASSERT_EQ(ErrorCode::OK, service_->Start("", "", "n09"));
    EXPECT_EQ(4u, service_->GetLatestAppliedSequenceId());
    EXPECT_FALSE(service_->GetSyncStatus().is_recovering);
    ExpectRecovered();
    EXPECT_EQ(rebootstrap_before,
              HAMetricManager::instance()
                  .get_snapshot_operation(
                      HAMetricManager::SnapshotOperation::Rebootstrap)
                  .total);
}

}  // namespace
}  // namespace mooncake::test
