#include "ha/snapshot/batch_oplog/batch_oplog_snapshot_coordinator.h"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <map>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "ha/kv/ha_kv_backend.h"
#include "ha/oplog/oplog_batch_codec.h"
#include "ha/oplog/oplog_types.h"
#include "ha/snapshot/batch_oplog/metadata.h"
#include "ha/snapshot/object/snapshot_object_store.h"
#include "ha/snapshot/snapshot_maintenance_lease.h"
#include "ha_metric_manager.h"
#include "metadata_store.h"

namespace mooncake::test {
namespace {

class EmptyBackend final : public HaKvBackend {
   public:
    ErrorCode DeleteRange(std::string_view, std::string_view) override {
        return ErrorCode::INVALID_PARAMS;
    }

    ErrorCode Get(std::string_view key, std::string& value) override {
        if (get_error != ErrorCode::OK) return get_error;
        auto it = values.find(std::string(key));
        if (it == values.end()) {
            return ErrorCode::ETCD_KEY_NOT_EXIST;
        }
        value = it->second;
        return ErrorCode::OK;
    }

    ErrorCode Put(std::string_view key, std::string_view value) override {
        values[std::string(key)] = std::string(value);
        return ErrorCode::OK;
    }

    ErrorCode Range(std::string_view, std::string_view, size_t,
                    std::vector<KvPair>& output) override {
        output.clear();
        return ErrorCode::OK;
    }

    bool SupportsTxn() const override { return true; }
    ErrorCode Txn(const KvTxn&) override { return ErrorCode::OK; }

    ErrorCode get_error{ErrorCode::OK};
    std::map<std::string, std::string> values;
};

class UnusedObjectStore final : public SnapshotObjectStore {
   public:
    tl::expected<void, std::string> UploadBytes(const std::string&,
                                                std::string_view) override {
        return {};
    }
    tl::expected<void, std::string> DownloadString(const std::string&,
                                                   std::string&) override {
        return tl::make_unexpected("unused");
    }
    tl::expected<void, std::string> DeleteObject(const std::string&) override {
        return {};
    }
    tl::expected<void, std::string> DeleteObjectsWithPrefix(
        const std::string&) override {
        return {};
    }
    tl::expected<void, std::string> ListObjectsWithPrefix(
        const std::string&, std::vector<std::string>& output) override {
        output.clear();
        return {};
    }
    std::string GetConnectionInfo() const override { return "unused"; }
};

class RecordingBackend final : public HaKvBackend {
   public:
    ErrorCode DeleteRange(std::string_view begin,
                          std::string_view end) override {
        std::lock_guard<std::mutex> lock(mutex_);
        EXPECT_EQ(
            "1",
            values_[ha::BuildBatchOpLogSnapshotCompactionFloorKey("cluster")]);
        ++delete_count;
        values_.erase(values_.lower_bound(std::string(begin)),
                      values_.lower_bound(std::string(end)));
        return ErrorCode::OK;
    }
    size_t delete_count{0};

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
        const std::string key_str(key);
        values_[key_str] = std::string(value);
        if (create_revisions_.find(key_str) == create_revisions_.end()) {
            create_revisions_[key_str] = next_revision_++;
        }
        return ErrorCode::OK;
    }

    ErrorCode Range(std::string_view begin_key, std::string_view end_key,
                    size_t limit, std::vector<KvPair>& output) override {
        std::lock_guard<std::mutex> lock(mutex_);
        output.clear();
        for (const auto& [key, value] : values_) {
            if (key >= begin_key && key < end_key) {
                output.push_back({key, value});
                if (limit != 0 && output.size() == limit) {
                    break;
                }
            }
        }
        return ErrorCode::OK;
    }

    bool SupportsTxn() const override { return true; }

    ErrorCode Txn(const KvTxn& txn) override {
        std::lock_guard<std::mutex> lock(mutex_);
        for (const auto& compare : txn.compares) {
            const auto it = values_.find(compare.key);
            if (compare.kind == KvCompareKind::kKeyNotExists) {
                if (it != values_.end()) {
                    return ErrorCode::ETCD_TRANSACTION_FAIL;
                }
            } else if (compare.kind == KvCompareKind::kValueEquals) {
                if (it == values_.end() ||
                    it->second != compare.expected_value) {
                    return ErrorCode::ETCD_TRANSACTION_FAIL;
                }
            } else if (compare.kind == KvCompareKind::kCreateRevisionEquals) {
                const auto rev = create_revisions_.find(compare.key);
                if (rev == create_revisions_.end() ||
                    rev->second != compare.expected_revision) {
                    return ErrorCode::ETCD_TRANSACTION_FAIL;
                }
            }
        }
        for (const auto& put : txn.puts) {
            values_[put.key] = put.value;
            if (create_revisions_.find(put.key) == create_revisions_.end()) {
                create_revisions_[put.key] = next_revision_++;
            }
        }
        return ErrorCode::OK;
    }

    bool Contains(const std::string& key) const {
        std::lock_guard<std::mutex> lock(mutex_);
        return values_.find(key) != values_.end();
    }

   private:
    mutable std::mutex mutex_;
    std::map<std::string, std::string> values_;
    std::map<std::string, EtcdRevisionId> create_revisions_;
    EtcdRevisionId next_revision_{1};
};

class RecordingObjectStore final : public SnapshotObjectStore {
   public:
    tl::expected<void, std::string> UploadBytes(
        const std::string& key, std::string_view data) override {
        const auto* begin = reinterpret_cast<const uint8_t*>(data.data());
        objects_[key].assign(begin, begin + data.size());
        return {};
    }
    tl::expected<void, std::string> UploadBuffer(
        const std::string& key, const std::vector<uint8_t>& buffer) override {
        if (on_upload) on_upload();
        objects_[key] = buffer;
        return {};
    }
    tl::expected<void, std::string> DownloadBuffer(
        const std::string& key, std::vector<uint8_t>& buffer) override {
        auto it = objects_.find(key);
        if (it == objects_.end()) return tl::make_unexpected("not found");
        buffer = it->second;
        return {};
    }
    tl::expected<void, std::string> UploadString(
        const std::string& key, const std::string& value) override {
        objects_[key] = std::vector<uint8_t>(value.begin(), value.end());
        return {};
    }
    tl::expected<void, std::string> DownloadString(
        const std::string& key, std::string& value) override {
        std::vector<uint8_t> bytes;
        auto result = DownloadBuffer(key, bytes);
        if (!result) return result;
        value.assign(bytes.begin(), bytes.end());
        return {};
    }
    tl::expected<void, std::string> DeleteObject(
        const std::string& key) override {
        objects_.erase(key);
        return {};
    }
    tl::expected<void, std::string> DeleteObjectsWithPrefix(
        const std::string& prefix) override {
        for (auto it = objects_.begin(); it != objects_.end();) {
            if (it->first.starts_with(prefix))
                it = objects_.erase(it);
            else
                ++it;
        }
        return {};
    }
    tl::expected<void, std::string> ListObjectsWithPrefix(
        const std::string& prefix, std::vector<std::string>& output) override {
        if (prefix == "snapshots/batch-oplog/") {
            if (gc_failure == 1) return tl::make_unexpected("GC list failed");
            if (gc_failure == 2) throw std::runtime_error("GC list threw");
        }
        output.clear();
        for (const auto& [key, value] : objects_) {
            (void)value;
            if (key.starts_with(prefix)) output.push_back(key);
        }
        return {};
    }
    tl::expected<SnapshotObjectInspection, std::string> InspectObject(
        const std::string& key) override {
        auto it = objects_.find(key);
        if (it == objects_.end()) return tl::make_unexpected("not found");
        return SnapshotObjectInspection{.stored_size = it->second.size(),
                                        .crc32c = std::nullopt};
    }
    std::string GetConnectionInfo() const override { return "recording"; }
    int gc_failure{0};
    std::function<void()> on_upload;

   private:
    std::map<std::string, std::vector<uint8_t>> objects_;
};

OpLogBatchRecord MakeBatch(uint64_t id) {
    OpLogEntry entry;
    entry.sequence_id = id;
    entry.op_type = OpType::REMOVE;
    entry.tenant_id = "tenant";
    entry.object_key = "key";
    entry.checksum = ComputeOpLogChecksum(entry.payload);
    OpLogBatchRecord batch;
    batch.batch_id = id;
    batch.first_seq = id;
    batch.last_seq = id;
    batch.entries.push_back(std::move(entry));
    return batch;
}

}  // namespace

TEST(BatchOpLogSnapshotCoordinatorTest, EmptyStandbySkipsWithoutLease) {
    StandbyMetadataStore store;
    StandbySegmentRegistry segments;
    EmptyBackend backend;
    UnusedObjectStore object_store;
    size_t lease_factory_calls = 0;
    BatchOpLogSnapshotCoordinatorConfig config;
    config.snapshot_root = "snapshots";
    config.clock = [] { return std::chrono::steady_clock::now(); };
    BatchOpLogSnapshotCoordinator coordinator(
        backend, object_store, "cluster", std::move(config), [&] {
            ++lease_factory_calls;
            return std::unique_ptr<SnapshotMaintenanceLease>();
        });
    const StandbySnapshotView empty_view{
        .applied_prefix = DurablePrefix{.batch_id = 0, .last_seq = 0},
        .metadata_store = store,
        .segment_registry = segments,
    };

    EXPECT_EQ(ErrorCode::OK, coordinator.RunOnce(empty_view));
    EXPECT_EQ(0u, lease_factory_calls);
    EXPECT_FALSE(coordinator.IsAttemptInFlight());
    EXPECT_EQ(0u, coordinator.GetStatus().attempts);
    EXPECT_EQ(HAMetricManager::SnapshotSkipReason::NoNewBatch,
              HAMetricManager::instance().get_snapshot_runtime().skip_reason);

    auto& metrics = HAMetricManager::instance();
    const auto before = metrics.get_snapshot_operation(
        HAMetricManager::SnapshotOperation::Schedule);
    backend.get_error = ErrorCode::ETCD_OPERATION_ERROR;
    EXPECT_EQ(ErrorCode::ETCD_OPERATION_ERROR, coordinator.RunOnce(empty_view));
    EXPECT_EQ(before.errors + 1,
              metrics
                  .get_snapshot_operation(
                      HAMetricManager::SnapshotOperation::Schedule)
                  .errors);
    EXPECT_EQ(0u, lease_factory_calls);
    backend.get_error = ErrorCode::OK;
    coordinator.Start();
    EXPECT_TRUE(coordinator.IsRunning());
    coordinator.Stop();
    EXPECT_FALSE(coordinator.IsRunning());
}

TEST(BatchOpLogSnapshotCoordinatorTest,
     LeaseLossAndCatchUpAreNotPublicationSuccess) {
    RecordingBackend backend;
    StandbyMetadataStore store;
    StandbySegmentRegistry segments;
    const auto add_batch = [&](uint64_t id) {
        backend.Put(BuildBatchRecordKey("cluster", id),
                    EncodeOpLogBatchRecord(MakeBatch(id)));
        backend.Put(BuildDurablePrefixKey("cluster"),
                    EncodeDurablePrefix({.batch_id = id, .last_seq = id}));
    };
    add_batch(1);
    backend.Put(BuildProducerViewKey("cluster"), "7");
    backend.Put(ha::BuildBatchOpLogSnapshotMaintenanceKey("cluster"), "101");

    const auto make_view = [&](uint64_t id) {
        return StandbySnapshotView{
            .applied_prefix = DurablePrefix{.batch_id = id, .last_seq = id},
            .metadata_store = store,
            .segment_registry = segments,
        };
    };

    RecordingObjectStore objects;
    SnapshotMaintenanceLease* active_lease = nullptr;
    BatchOpLogSnapshotCoordinatorConfig coordinator_config;
    coordinator_config.snapshot_root = "snapshots";
    coordinator_config.snapshot_interval_seconds = 0;
    BatchOpLogSnapshotCoordinator coordinator(
        backend, objects, "cluster", coordinator_config, [&] {
            auto lease =
                SnapshotMaintenanceLease::MakeForTesting("cluster", "101", 4);
            active_lease = lease.get();
            return lease;
        });
    auto& metrics = HAMetricManager::instance();
    using Operation = HAMetricManager::SnapshotOperation;
    const auto before = metrics.get_snapshot_operation(Operation::Publish);
    const auto lost = metrics.get_snapshot_runtime().lease_lost_total;
    objects.on_upload = [] {
        throw std::runtime_error("upload failed with held lease");
    };
    EXPECT_EQ(ErrorCode::INTERNAL_ERROR, coordinator.RunOnce(make_view(1)));
    EXPECT_EQ(lost, metrics.get_snapshot_runtime().lease_lost_total);
    objects.on_upload = [&] {
        active_lease->Release();
        throw std::runtime_error("upload failed after lease loss");
    };
    EXPECT_EQ(ErrorCode::INTERNAL_ERROR, coordinator.RunOnce(make_view(1)));
    EXPECT_EQ(lost + 1, metrics.get_snapshot_runtime().lease_lost_total);

    objects.on_upload = [&] {
        add_batch(2);
        active_lease->Release();
    };
    EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL,
              coordinator.RunOnce(make_view(1)));
    EXPECT_EQ(lost + 2, metrics.get_snapshot_runtime().lease_lost_total);
    EXPECT_EQ(before.errors + 1,
              metrics.get_snapshot_operation(Operation::Publish).errors);
    EXPECT_EQ(2u, metrics.get_snapshot_runtime().catch_up_target_batch);
    EXPECT_FALSE(
        backend.Contains(ha::BuildBatchOpLogSnapshotLatestKey("cluster")));
    EXPECT_EQ(ErrorCode::OK, coordinator.RunOnce(make_view(1)));
    EXPECT_EQ(HAMetricManager::SnapshotSkipReason::CatchUp,
              metrics.get_snapshot_runtime().skip_reason);
    EXPECT_EQ(before.total + 1,
              metrics.get_snapshot_operation(Operation::Publish).total);
    objects.on_upload = {};
    EXPECT_EQ(ErrorCode::OK, coordinator.RunOnce(make_view(2)));
    EXPECT_TRUE(
        backend.Contains(ha::BuildBatchOpLogSnapshotLatestKey("cluster")));
    EXPECT_EQ(before.total + 2,
              metrics.get_snapshot_operation(Operation::Publish).total);
    EXPECT_EQ(before.errors + 1,
              metrics.get_snapshot_operation(Operation::Publish).errors);
}

class SnapshotMaintenanceTest : public ::testing::TestWithParam<int> {};

TEST_P(SnapshotMaintenanceTest, PublishesFloorAndAdvancesDespiteGcFailure) {
    RecordingBackend backend;
    StandbyMetadataStore store;
    StandbySegmentRegistry segments;
    ASSERT_EQ(ErrorCode::OK, backend.Put(BuildBatchRecordKey("cluster", 1),
                                         EncodeOpLogBatchRecord(MakeBatch(1))));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildDurablePrefixKey("cluster"),
                          EncodeDurablePrefix({.batch_id = 1, .last_seq = 1})));
    ASSERT_EQ(ErrorCode::OK, backend.Put(BuildProducerViewKey("cluster"), "7"));
    const auto maintenance_key =
        ha::BuildBatchOpLogSnapshotMaintenanceKey("cluster");
    ASSERT_EQ(ErrorCode::OK, backend.Put(maintenance_key, "101"));

    const auto make_view = [&](uint64_t id) {
        return StandbySnapshotView{
            .applied_prefix = DurablePrefix{.batch_id = id, .last_seq = id},
            .metadata_store = store,
            .segment_registry = segments,
        };
    };

    RecordingObjectStore object_store;
    object_store.gc_failure = GetParam();
    BatchOpLogSnapshotCoordinatorConfig config;
    config.snapshot_root = "snapshots";
    config.snapshot_interval_seconds = 0;
    bool lease_busy = true;
    BatchOpLogSnapshotCoordinator coordinator(
        backend, object_store, "cluster", std::move(config), [&] {
            return lease_busy ? nullptr
                              : SnapshotMaintenanceLease::MakeForTesting(
                                    "cluster", "101", 4);
        });
    auto& metrics = HAMetricManager::instance();
    using Operation = HAMetricManager::SnapshotOperation;
    const auto gc_before = metrics.get_snapshot_operation(Operation::Gc);
    const auto publish_before =
        metrics.get_snapshot_operation(Operation::Publish);
    const auto prune_before = metrics.get_snapshot_operation(Operation::Prune);
    EXPECT_EQ(ErrorCode::OK, coordinator.RunOnce(make_view(1)));
    EXPECT_EQ(HAMetricManager::SnapshotSkipReason::LeaseBusy,
              metrics.get_snapshot_runtime().skip_reason);
    EXPECT_EQ(publish_before.total,
              metrics.get_snapshot_operation(Operation::Publish).total);
    lease_busy = false;

    EXPECT_EQ(ErrorCode::OK, coordinator.RunOnce(make_view(1)));
    EXPECT_TRUE(
        backend.Contains(ha::BuildBatchOpLogSnapshotLatestKey("cluster")));
    EXPECT_EQ(1u, coordinator.GetStatus().attempts);
    EXPECT_TRUE(coordinator.GetStatus().catch_up_target.has_value());
    EXPECT_FALSE(backend.Contains(
        ha::BuildBatchOpLogSnapshotCompactionFloorKey("cluster")));

    ASSERT_EQ(ErrorCode::OK, backend.Put(BuildBatchRecordKey("cluster", 2),
                                         EncodeOpLogBatchRecord(MakeBatch(2))));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildDurablePrefixKey("cluster"),
                          EncodeDurablePrefix({.batch_id = 2, .last_seq = 2})));
    ASSERT_EQ(ErrorCode::OK, coordinator.RunOnce(make_view(2)));
    EXPECT_EQ(2u, coordinator.GetStatus().attempts);
    EXPECT_EQ(0u, backend.delete_count);
    const auto runtime = metrics.get_snapshot_runtime();
    EXPECT_TRUE(runtime.latest_created_at_ms.has_value());
    EXPECT_TRUE(runtime.fallback_created_at_ms.has_value());
    EXPECT_EQ(1u, runtime.compaction_floor);
    EXPECT_EQ(1u, runtime.candidate_floor);
    EXPECT_GT(runtime.snapshot_bytes, 0u);
    EXPECT_EQ(publish_before.total + 2,
              metrics.get_snapshot_operation(Operation::Publish).total);
    EXPECT_EQ(publish_before.errors,
              metrics.get_snapshot_operation(Operation::Publish).errors);
    EXPECT_EQ(gc_before.total + 2,
              metrics.get_snapshot_operation(Operation::Gc).total);
    EXPECT_EQ(gc_before.errors + (GetParam() == 0 ? 0 : 2),
              metrics.get_snapshot_operation(Operation::Gc).errors);
    EXPECT_EQ(prune_before.errors,
              metrics.get_snapshot_operation(Operation::Prune).errors);
    EXPECT_TRUE(backend.Contains(BuildBatchRecordKey("cluster", 1)));
    EXPECT_TRUE(backend.Contains(BuildBatchRecordKey("cluster", 2)));
}

INSTANTIATE_TEST_SUITE_P(GcOutcomes, SnapshotMaintenanceTest,
                         ::testing::Values(0, 1, 2));

TEST(BatchOpLogSnapshotCoordinatorTest,
     MaybeTakeSnapshotAsyncDoesNotRecordScheduleErrorsOrSpamSkips) {
    RecordingBackend backend;
    StandbyMetadataStore store;
    StandbySegmentRegistry segments;
    ASSERT_EQ(ErrorCode::OK, backend.Put(BuildBatchRecordKey("cluster", 1),
                                         EncodeOpLogBatchRecord(MakeBatch(1))));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildDurablePrefixKey("cluster"),
                          EncodeDurablePrefix({.batch_id = 1, .last_seq = 1})));
    ASSERT_EQ(ErrorCode::OK, backend.Put(BuildProducerViewKey("cluster"), "7"));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(ha::BuildBatchOpLogSnapshotMaintenanceKey("cluster"),
                          "101"));

    RecordingObjectStore object_store;
    BatchOpLogSnapshotCoordinatorConfig config;
    config.snapshot_root = "snapshots";
    config.snapshot_interval_seconds = 60;
    auto fake_now = std::chrono::steady_clock::now();
    config.clock = [&] { return fake_now; };
    BatchOpLogSnapshotCoordinator coordinator(
        backend, object_store, "cluster", std::move(config), [] {
            return SnapshotMaintenanceLease::MakeForTesting("cluster", "101",
                                                            4);
        });
    const StandbySnapshotView view{
        .applied_prefix = DurablePrefix{.batch_id = 1, .last_seq = 1},
        .metadata_store = store,
        .segment_registry = segments,
    };

    auto& metrics = HAMetricManager::instance();
    using Operation = HAMetricManager::SnapshotOperation;
    const auto sched_before =
        metrics.get_snapshot_operation(Operation::Schedule);

    coordinator.Start();
    std::atomic<bool> cancelled{false};
    for (int i = 0; i < 5; ++i) {
        EXPECT_EQ(ErrorCode::OK,
                  coordinator.MaybeTakeSnapshot(view, cancelled));
    }
    EXPECT_EQ(sched_before.total,
              metrics.get_snapshot_operation(Operation::Schedule).total);
    EXPECT_EQ(sched_before.errors,
              metrics.get_snapshot_operation(Operation::Schedule).errors);

    fake_now += std::chrono::seconds(61);
    EXPECT_EQ(ErrorCode::OK, coordinator.MaybeTakeSnapshot(view, cancelled));

    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (coordinator.IsAttemptInFlight() &&
           std::chrono::steady_clock::now() < deadline) {
        EXPECT_EQ(ErrorCode::OK,
                  coordinator.MaybeTakeSnapshot(view, cancelled));
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_FALSE(coordinator.IsAttemptInFlight());
    for (int i = 0; i < 5; ++i) {
        EXPECT_EQ(ErrorCode::OK,
                  coordinator.MaybeTakeSnapshot(view, cancelled));
    }
    coordinator.Stop();

    EXPECT_TRUE(
        backend.Contains(ha::BuildBatchOpLogSnapshotLatestKey("cluster")));
    EXPECT_EQ(1u, coordinator.GetStatus().attempts);
    const auto sched_after =
        metrics.get_snapshot_operation(Operation::Schedule);
    EXPECT_EQ(sched_before.total + 1, sched_after.total);
    EXPECT_EQ(sched_before.errors, sched_after.errors);
    EXPECT_EQ(HAMetricManager::SnapshotSkipReason::NoFallback,
              metrics.get_snapshot_runtime().skip_reason);
}

}  // namespace mooncake::test
