#include "ha/standby_controller.h"
#include "ha_metric_manager.h"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <functional>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include <xxhash.h>

#include "ha/kv/ha_kv_backend.h"
#include "ha/oplog/oplog_batch_codec.h"
#include "ha/oplog/oplog_types.h"
#include "ha/snapshot/batch_oplog/metadata.h"
#include "ha/snapshot/object/snapshot_object_store.h"
#include "ha/snapshot/snapshot_maintenance_lease.h"
#include "metadata_store.h"

namespace mooncake::test {

namespace {

constexpr char kSnapshotLocalPathEnv[] = "MOONCAKE_SNAPSHOT_LOCAL_PATH";

std::string MakeTempDir(const std::string& prefix) {
    std::string templ =
        (std::filesystem::temp_directory_path() / (prefix + "XXXXXX")).string();
    if (::mkdtemp(templ.data()) == nullptr) {
        throw std::runtime_error("failed to create temp directory");
    }
    return templ;
}

// Points MOONCAKE_SNAPSHOT_LOCAL_PATH at a fresh directory for one test and
// restores the environment afterwards.
class ScopedSnapshotLocalPath {
   public:
    explicit ScopedSnapshotLocalPath(const std::string& prefix)
        : path_(MakeTempDir(prefix)) {
        if (const char* previous = std::getenv(kSnapshotLocalPathEnv)) {
            previous_ = previous;
        }
        ::setenv(kSnapshotLocalPathEnv, path_.c_str(), 1);
    }

    ~ScopedSnapshotLocalPath() {
        if (previous_) {
            ::setenv(kSnapshotLocalPathEnv, previous_->c_str(), 1);
        } else {
            ::unsetenv(kSnapshotLocalPathEnv);
        }
        std::error_code ec;
        std::filesystem::remove_all(path_, ec);
    }

   private:
    std::string path_;
    std::optional<std::string> previous_;
};

class InMemoryKvBackend final : public HaKvBackend {
   public:
    ErrorCode DeleteRange(std::string_view begin,
                          std::string_view end) override {
        std::lock_guard<std::mutex> lock(mutex_);
        values_.erase(values_.lower_bound(std::string(begin)),
                      values_.lower_bound(std::string(end)));
        return ErrorCode::OK;
    }

    ErrorCode Get(std::string_view key, std::string& value) override {
        std::lock_guard<std::mutex> lock(mutex_);
        if (fail_reads_) return read_error_;
        auto it = values_.find(std::string(key));
        if (it == values_.end()) return ErrorCode::ETCD_KEY_NOT_EXIST;
        value = it->second;
        return ErrorCode::OK;
    }

    ErrorCode Put(std::string_view key, std::string_view value) override {
        std::lock_guard<std::mutex> lock(mutex_);
        const std::string owned(key);
        values_[owned] = std::string(value);
        create_revisions_.try_emplace(owned, next_revision_++);
        return ErrorCode::OK;
    }

    ErrorCode Range(std::string_view begin, std::string_view end, size_t limit,
                    std::vector<KvPair>& output) override {
        std::function<void()> hook;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (fail_reads_) return read_error_;
            hook = on_range_;
        }
        if (hook) hook();
        std::lock_guard<std::mutex> lock(mutex_);
        if (fail_reads_) return read_error_;
        output.clear();
        for (const auto& [key, value] : values_) {
            if (key >= begin && key < end &&
                (limit == 0 || output.size() < limit)) {
                output.push_back({key, value});
            }
        }
        return ErrorCode::OK;
    }

    bool SupportsTxn() const override { return true; }

    ErrorCode Txn(const KvTxn& txn) override {
        std::function<void()> hook;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            hook = on_txn_;
        }
        if (hook) hook();
        std::lock_guard<std::mutex> lock(mutex_);
        for (const auto& cmp : txn.compares) {
            auto it = values_.find(cmp.key);
            if (cmp.kind == KvCompareKind::kKeyNotExists) {
                if (it != values_.end())
                    return ErrorCode::ETCD_TRANSACTION_FAIL;
            } else if (cmp.kind == KvCompareKind::kCreateRevisionEquals) {
                auto rev = create_revisions_.find(cmp.key);
                if (rev == create_revisions_.end() ||
                    rev->second != cmp.expected_revision) {
                    return ErrorCode::ETCD_TRANSACTION_FAIL;
                }
            } else if (it == values_.end() ||
                       it->second != cmp.expected_value) {
                return ErrorCode::ETCD_TRANSACTION_FAIL;
            }
        }
        for (const auto& put : txn.puts) {
            values_[put.key] = put.value;
            create_revisions_.try_emplace(put.key, next_revision_++);
        }
        return ErrorCode::OK;
    }

    bool Contains(std::string_view key) const {
        std::lock_guard<std::mutex> lock(mutex_);
        return values_.contains(std::string(key));
    }

    void SetReadFailure(bool fail,
                        ErrorCode err = ErrorCode::ETCD_OPERATION_ERROR) {
        std::lock_guard<std::mutex> lock(mutex_);
        fail_reads_ = fail;
        read_error_ = err;
    }

    void SetOnRange(std::function<void()> hook) {
        std::lock_guard<std::mutex> lock(mutex_);
        on_range_ = std::move(hook);
    }

    void SetOnTxn(std::function<void()> hook) {
        std::lock_guard<std::mutex> lock(mutex_);
        on_txn_ = std::move(hook);
    }

   private:
    mutable std::mutex mutex_;
    std::map<std::string, std::string> values_;
    std::map<std::string, EtcdRevisionId> create_revisions_;
    EtcdRevisionId next_revision_{1};
    bool fail_reads_{false};
    ErrorCode read_error_{ErrorCode::ETCD_OPERATION_ERROR};
    std::function<void()> on_range_;
    std::function<void()> on_txn_;
};

class InMemoryObjectStore final : public SnapshotObjectStore {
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
    size_t ObjectCount() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return objects_.size();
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
        for (const auto& [key, _] : objects_) {
            if (key.starts_with(prefix)) output.push_back(key);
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

    std::string GetConnectionInfo() const override { return "in-memory"; }

    void SetOnUploadBuffer(std::function<void(const std::string&)> hook) {
        std::lock_guard<std::mutex> lock(mutex_);
        on_upload_buffer_ = std::move(hook);
    }

   private:
    mutable std::mutex mutex_;
    std::map<std::string, std::vector<uint8_t>> objects_;
    std::function<void(const std::string&)> on_upload_buffer_;
};

// One-shot barrier pair used by tests to pause an injected hook
// deterministically and release it before futures/controllers unwind on
// assertion failure.
struct OneShotBarrier {
    std::promise<void> entered;
    std::promise<void> allow;
    std::shared_future<void> allow_future{allow.get_future().share()};
    std::atomic<bool> entered_once{false};
    std::atomic<bool> released{false};

    void BlockOnce() {
        if (!entered_once.exchange(true)) {
            entered.set_value();
            allow_future.wait();
        }
    }

    void WaitEntered() {
        ASSERT_EQ(std::future_status::ready,
                  entered.get_future().wait_for(std::chrono::seconds(5)));
    }

    void Release() {
        if (!released.exchange(true)) allow.set_value();
    }
};

struct BarrierReleaseGuard {
    OneShotBarrier& barrier;
    ~BarrierReleaseGuard() { barrier.Release(); }
};

struct BatchSnapshotHarness {
    std::string cluster_id;
    std::shared_ptr<InMemoryKvBackend> backend{
        std::make_shared<InMemoryKvBackend>()};
    std::shared_ptr<InMemoryObjectStore> object_store{
        std::make_shared<InMemoryObjectStore>()};
    ha::HABackendSpec spec{};
    MasterServiceSupervisorConfig config;

    explicit BatchSnapshotHarness(std::string id, uint64_t initial_last_seq = 2)
        : cluster_id(std::move(id)) {
        spec.type = ha::HABackendType::ETCD;
        config.cluster_id = cluster_id;
        config.enable_oplog = true;
        config.enable_oplog_snapshot = true;
        config.snapshot_object_store_type = "local";
        config.snapshot_interval_seconds = 1;
        config.snapshot_chunk_object_count = 1;
        config.oplog_poll_interval_ms = 5;
        config.batch_oplog_retry_timeout_sec = 1;
        Seed(1, 1, initial_last_seq);
        EXPECT_EQ(ErrorCode::OK,
                  backend->Put(BuildProducerViewKey(cluster_id), "7"));
        EXPECT_EQ(
            ErrorCode::OK,
            backend->Put(ha::BuildBatchOpLogSnapshotMaintenanceKey(cluster_id),
                         "101"));
    }

    void Seed(uint64_t batch_id, uint64_t first_seq, uint64_t last_seq) {
        MetadataPayload payload;
        payload.size = 64;
        const std::string serialized =
            struct_pack::serialize<std::string>(payload);
        OpLogBatchRecord batch;
        batch.batch_id = batch_id;
        batch.first_seq = first_seq;
        batch.last_seq = last_seq;
        for (uint64_t seq = first_seq; seq <= last_seq; ++seq) {
            OpLogEntry entry;
            entry.sequence_id = seq;
            entry.op_type = OpType::PUT_END;
            entry.tenant_id = "tenant";
            entry.object_key = "ctrl-obj-" + std::to_string(seq);
            entry.payload = serialized;
            entry.checksum = static_cast<uint32_t>(
                XXH32(entry.payload.data(), entry.payload.size(), 0));
            entry.prefix_hash = static_cast<uint32_t>(
                XXH32(entry.object_key.data(), entry.object_key.size(), 0));
            batch.entries.push_back(std::move(entry));
        }
        ASSERT_EQ(ErrorCode::OK,
                  backend->Put(BuildBatchRecordKey(cluster_id, batch_id),
                               EncodeOpLogBatchRecord(batch)));
        ASSERT_EQ(ErrorCode::OK,
                  backend->Put(BuildDurablePrefixKey(cluster_id),
                               EncodeDurablePrefix({.batch_id = batch_id,
                                                    .last_seq = last_seq})));
    }

    std::unique_ptr<ha::StandbyController> MakeController() const {
        ha::StandbyControllerDependencies deps{
            .kv_backend = backend,
            .snapshot_object_store = object_store,
            .snapshot_lease_factory =
                [id = cluster_id] {
                    return SnapshotMaintenanceLease::MakeForTesting(id, "101",
                                                                    4);
                },
        };
        return ha::CreateStandbyController(spec, config, {}, std::move(deps));
    }

    bool HasLatestSnapshot() const {
        return backend->Contains(
            ha::BuildBatchOpLogSnapshotLatestKey(cluster_id));
    }
};

}  // namespace

TEST(StandbyControllerTest, OplogEnablementControlsReaderController) {
    ha::HABackendSpec spec{
        .type = ha::HABackendType::ETCD,
        .connstring = "http://localhost:2379",
        .cluster_namespace = "oplog-reader-gate-test",
    };
    MasterServiceSupervisorConfig config;

    auto disabled = ha::CreateStandbyController(spec, config);
    ASSERT_NE(disabled, nullptr);
    EXPECT_TRUE(disabled->PromoteStandbyAndExport().has_value());

    config.enable_oplog = true;
    auto enabled = ha::CreateStandbyController(spec, config);
    ASSERT_NE(enabled, nullptr);
    auto enabled_res = enabled->PromoteStandbyAndExport();
    ASSERT_FALSE(enabled_res.has_value());
    EXPECT_EQ(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS, enabled_res.error());

    spec.type = ha::HABackendType::REDIS;
    auto redis = ha::CreateStandbyController(spec, config);
    ASSERT_NE(redis, nullptr);
    auto redis_res = redis->PromoteStandbyAndExport();
    ASSERT_FALSE(redis_res.has_value());
    EXPECT_EQ(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS, redis_res.error());

    spec.type = ha::HABackendType::K8S;
    auto unsupported = ha::CreateStandbyController(spec, config);
    ASSERT_NE(unsupported, nullptr);
    EXPECT_TRUE(unsupported->PromoteStandbyAndExport().has_value());
}

TEST(StandbyControllerTest, PromotionReportsStandbyStartFailure) {
    // Inject a failing KV backend so startup fails synchronously and
    // deterministically regardless of whether etcd is built or running.
    BatchSnapshotHarness h("promotion-start-failure-test", 1);
    h.config.batch_oplog_retry_timeout_sec = 0;
    h.backend->SetReadFailure(true, ErrorCode::ETCD_OPERATION_ERROR);

    auto controller = h.MakeController();
    ASSERT_NE(controller, nullptr);

    auto not_started = controller->PromoteStandbyAndExport();
    ASSERT_FALSE(not_started.has_value());
    EXPECT_EQ(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS, not_started.error());

    const ErrorCode start_error = controller->StartStandby(std::nullopt);
    ASSERT_EQ(ErrorCode::ETCD_OPERATION_ERROR, start_error);
    auto failed = controller->PromoteStandbyAndExport();
    ASSERT_FALSE(failed.has_value());
    EXPECT_EQ(start_error, failed.error());
}

TEST(StandbyControllerTest, ShutdownPredicatePreventsStandbyStartup) {
    ha::HABackendSpec spec{};
    spec.type = ha::HABackendType::ETCD;
    MasterServiceSupervisorConfig config;
    config.enable_oplog = true;
    config.cluster_id = "cancelled-standby-start";
    auto controller =
        ha::CreateStandbyController(spec, config, [] { return true; });
    ASSERT_NE(nullptr, controller);
    EXPECT_EQ(ErrorCode::ETCD_CTX_CANCELLED,
              controller->StartStandby(std::nullopt));
    EXPECT_EQ(ha::MasterRuntimeState::kStandby,
              controller->GetStandbyRuntimeState());
    controller->StopStandby();
}

TEST(StandbyControllerTest, BatchSnapshotDependencyFailureThrowsBeforeStart) {
    ha::HABackendSpec spec{};
    spec.type = ha::HABackendType::ETCD;
    MasterServiceSupervisorConfig config;
    config.enable_oplog = true;
    config.enable_oplog_snapshot = true;
    config.snapshot_object_store_type = "invalid";
    EXPECT_THROW(ha::CreateStandbyController(spec, config), std::runtime_error);

    // The same unused snapshot setting must not prevent pure OpLog startup.
    config.enable_oplog_snapshot = false;
    EXPECT_NO_THROW(ha::CreateStandbyController(spec, config));
}

TEST(StandbyControllerTest, BatchSnapshotRepeatedStartStopAndPromotion) {
    const char* endpoints = std::getenv("MOONCAKE_TEST_ETCD_ENDPOINTS");
    if (!endpoints) GTEST_SKIP() << "Run with the real-etcd snapshot smoke";
    ScopedSnapshotLocalPath local_path("batch-lifecycle-");
    MasterServiceSupervisorConfig config;
    config.cluster_id = "batch-lifecycle-" + UuidToString(generate_uuid());
    config.enable_oplog = true;
    config.enable_oplog_snapshot = true;
    config.snapshot_object_store_type = "local";
    config.ha_backend_connstring = endpoints;
    config.snapshot_interval_seconds = 1;
    ha::HABackendSpec spec{};
    spec.type = ha::HABackendType::ETCD;
    auto controller = ha::CreateStandbyController(spec, config);
    for (int cycle = 0; cycle < 2; ++cycle) {
        ASSERT_EQ(ErrorCode::OK, controller->StartStandby(std::nullopt));
        ASSERT_EQ(ErrorCode::OK, controller->StartStandby(std::nullopt));
        controller->StopStandby();
        controller->StopStandby();
    }
    ASSERT_EQ(ErrorCode::OK, controller->StartStandby(std::nullopt));
    auto promoted = controller->PromoteStandbyAndExport();
    ASSERT_TRUE(promoted.has_value());
    EXPECT_NE(nullptr, promoted->metadata_store);
    ASSERT_EQ(ErrorCode::OK, controller->StartStandby(std::nullopt));
    controller.reset();  // Destruction while both workers are running.
}

TEST(StandbyControllerTest, HaWithoutOplogPromotesWithEmptyContext) {
    ha::HABackendSpec spec{
        .type = ha::HABackendType::ETCD,
        .connstring = "http://localhost:2379",
        .cluster_namespace = "ha-without-oplog-test",
    };
    MasterServiceSupervisorConfig config;
    config.enable_oplog = false;

    auto controller = ha::CreateStandbyController(spec, config);
    ASSERT_EQ(ErrorCode::OK, controller->StartStandby(std::nullopt));

    auto result = controller->PromoteStandbyAndExport();
    ASSERT_TRUE(result.has_value());
    EXPECT_EQ(0u, result->applied_seq_id());
    EXPECT_EQ(DurablePrefix(), result->applied_cursor);
    EXPECT_FALSE(result->max_replica_id.has_value());
    EXPECT_EQ(nullptr, result->metadata_store);
}

TEST(StandbyControllerTest,
     BatchSnapshotPromoteDuringActiveStageCancelsAndSkipsPublish) {
    BatchSnapshotHarness h("ctrl-promote-during-stage", 3);
    OneShotBarrier upload_gate;
    std::atomic<size_t> chunk_uploads{0};
    h.object_store->SetOnUploadBuffer([&](const std::string& key) {
        if (key.find("/objects/") == std::string::npos) return;
        if (chunk_uploads.fetch_add(1) == 0) {
            upload_gate.BlockOnce();
        }
    });

    auto controller = h.MakeController();
    std::future<tl::expected<ha::PromotionContext, ErrorCode>> promote_future;
    BarrierReleaseGuard release_upload{upload_gate};
    ASSERT_EQ(ErrorCode::OK, controller->StartStandby(std::nullopt));
    upload_gate.WaitEntered();

    h.Seed(2, 4, 4);
    promote_future = std::async(std::launch::async, [&] {
        return controller->PromoteStandbyAndExport();
    });
    const auto state_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (controller->GetStandbyRuntimeState() !=
               ha::MasterRuntimeState::kLeaderWarmup &&
           std::chrono::steady_clock::now() < state_deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_EQ(ha::MasterRuntimeState::kLeaderWarmup,
              controller->GetStandbyRuntimeState());
    upload_gate.Release();

    ASSERT_EQ(std::future_status::ready,
              promote_future.wait_for(std::chrono::seconds(5)));
    auto promoted = promote_future.get();
    ASSERT_TRUE(promoted.has_value()) << toString(promoted.error());
    EXPECT_EQ(4u, promoted->applied_seq_id());
    EXPECT_EQ(1u, chunk_uploads.load());
    EXPECT_FALSE(h.HasLatestSnapshot());
    EXPECT_EQ(0u, h.object_store->ObjectCount());
}

TEST(StandbyControllerTest,
     BatchSnapshotPromoteDuringPhase3AllowsPublishToComplete) {
    BatchSnapshotHarness h("ctrl-promote-during-publish");
    OneShotBarrier publish_gate;
    h.backend->SetOnTxn([&] { publish_gate.BlockOnce(); });

    auto controller = h.MakeController();
    std::future<tl::expected<ha::PromotionContext, ErrorCode>> promote_future;
    BarrierReleaseGuard release_publish{publish_gate};
    ASSERT_EQ(ErrorCode::OK, controller->StartStandby(std::nullopt));
    // Txn() runs in the coordinator Phase 3 worker after Stage() has finished.
    publish_gate.WaitEntered();

    promote_future = std::async(std::launch::async, [&] {
        return controller->PromoteStandbyAndExport();
    });
    // Confirm NotifyPromotion() returned without waiting for Phase 3 and
    // HotStandbyService completed promotion while Txn() is still held.
    const auto stopped_val = static_cast<int64_t>(ha::StandbyPhase::kStopped);
    const auto state_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (HAMetricManager::instance().get_standby_state() != stopped_val &&
           std::chrono::steady_clock::now() < state_deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_EQ(stopped_val, HAMetricManager::instance().get_standby_state());
    publish_gate.Release();

    ASSERT_EQ(std::future_status::ready,
              promote_future.wait_for(std::chrono::seconds(5)));
    auto promoted = promote_future.get();
    ASSERT_TRUE(promoted.has_value()) << toString(promoted.error());
    EXPECT_EQ(2u, promoted->applied_seq_id());
    EXPECT_TRUE(h.HasLatestSnapshot());
}

TEST(StandbyControllerTest, BatchSnapshotStopAndDestroyDuringInFlightAttempt) {
    auto run_phase2_teardown = [](const std::string& id,
                                  bool destroy_directly) {
        BatchSnapshotHarness h(id, 3);
        OneShotBarrier upload_gate;
        std::atomic<size_t> chunk_uploads{0};
        h.object_store->SetOnUploadBuffer([&](const std::string& key) {
            if (key.find("/objects/") == std::string::npos) return;
            if (chunk_uploads.fetch_add(1) == 0) {
                upload_gate.BlockOnce();
            }
        });

        auto controller = h.MakeController();
        std::future<void> stop_future;
        BarrierReleaseGuard release_upload{upload_gate};
        ASSERT_EQ(ErrorCode::OK, controller->StartStandby(std::nullopt));
        upload_gate.WaitEntered();

        stop_future = std::async(std::launch::async, [&] {
            if (destroy_directly) {
                controller.reset();
            } else {
                controller->StopStandby();
            }
        });
        const auto stopped_val =
            static_cast<int64_t>(ha::StandbyPhase::kStopped);
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (HAMetricManager::instance().get_standby_state() != stopped_val &&
               std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        ASSERT_EQ(stopped_val, HAMetricManager::instance().get_standby_state());
        upload_gate.Release();

        ASSERT_EQ(std::future_status::ready,
                  stop_future.wait_for(std::chrono::seconds(5)));
        stop_future.get();
        if (!destroy_directly) {
            EXPECT_EQ(ha::MasterRuntimeState::kStandby,
                      controller->GetStandbyRuntimeState());
        }
        EXPECT_EQ(1u, chunk_uploads.load());
        EXPECT_FALSE(h.HasLatestSnapshot());
        EXPECT_EQ(0u, h.object_store->ObjectCount());
    };

    run_phase2_teardown("ctrl-stop-phase2", /*destroy_directly=*/false);
    run_phase2_teardown("ctrl-destroy-phase2", /*destroy_directly=*/true);

    // Stopping during Phase 3 publish stops HotStandbyService first and then
    // drains the coordinator worker without deadlock.
    BatchSnapshotHarness h("ctrl-stop-phase3");
    OneShotBarrier publish_gate;
    h.backend->SetOnTxn([&] { publish_gate.BlockOnce(); });
    auto controller = h.MakeController();
    std::future<void> stop_future;
    BarrierReleaseGuard release_publish{publish_gate};
    ASSERT_EQ(ErrorCode::OK, controller->StartStandby(std::nullopt));
    publish_gate.WaitEntered();

    stop_future =
        std::async(std::launch::async, [&] { controller->StopStandby(); });
    const auto stopped_val = static_cast<int64_t>(ha::StandbyPhase::kStopped);
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (HAMetricManager::instance().get_standby_state() != stopped_val &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_EQ(stopped_val, HAMetricManager::instance().get_standby_state());
    publish_gate.Release();

    ASSERT_EQ(std::future_status::ready,
              stop_future.wait_for(std::chrono::seconds(5)));
    stop_future.get();
    EXPECT_EQ(ha::MasterRuntimeState::kStandby,
              controller->GetStandbyRuntimeState());
    EXPECT_TRUE(h.HasLatestSnapshot());
}

TEST(StandbyControllerTest, BatchSnapshotPromoteFailureStopsCoordinator) {
    BatchSnapshotHarness h("ctrl-promote-failure-stops-coordinator", 1);
    std::promise<void> batch_applied;
    std::promise<void> snapshot_published;
    std::atomic<bool> saw_range{false};
    std::atomic<bool> published{false};
    h.backend->SetOnRange([&] {
        if (!saw_range.exchange(true)) batch_applied.set_value();
    });

    auto controller = h.MakeController();
    ASSERT_EQ(ErrorCode::OK, controller->StartStandby(std::nullopt));
    ASSERT_EQ(std::future_status::ready,
              batch_applied.get_future().wait_for(std::chrono::seconds(5)));

    h.backend->SetReadFailure(true, ErrorCode::ETCD_OPERATION_ERROR);
    auto failed = controller->PromoteStandbyAndExport();
    ASSERT_FALSE(failed.has_value());
    EXPECT_NE(ErrorCode::OK, failed.error());

    // Recover KV backend and restart standby. Publish succeeds only because
    // promotion failure stopped the coordinator so StartStandby() restarted it.
    h.backend->SetOnTxn([&] {
        if (!published.exchange(true)) snapshot_published.set_value();
    });
    h.backend->SetReadFailure(false);
    ASSERT_EQ(ErrorCode::OK, controller->StartStandby(std::nullopt));
    ASSERT_EQ(
        std::future_status::ready,
        snapshot_published.get_future().wait_for(std::chrono::seconds(5)));
    controller->StopStandby();
    EXPECT_TRUE(h.HasLatestSnapshot());
}

TEST(StandbyControllerTest,
     BatchSnapshotStartFailureRollsBackCoordinatorAndPreservesCancelError) {
    BatchSnapshotHarness h("ctrl-start-rollback-and-cancel", 1);
    h.config.batch_oplog_retry_timeout_sec = 0;
    // Cancel on the Nth predicate call (0 = never cancel) so step 2 passes the
    // pre-start check in StandbyController::StartStandby(), starts the
    // coordinator, and cancels inside HotStandbyService::Start().
    std::atomic<int> cancel_on_call{0};
    std::atomic<int> cancel_calls{0};
    auto make_controller = [&] {
        ha::StandbyControllerDependencies deps;
        deps.kv_backend = h.backend;
        deps.snapshot_object_store = h.object_store;
        deps.snapshot_lease_factory = [id = h.cluster_id] {
            return SnapshotMaintenanceLease::MakeForTesting(id, "101", 4);
        };
        return ha::CreateStandbyController(
            h.spec, h.config,
            [&] {
                const int target = cancel_on_call.load();
                if (target <= 0) return false;
                return cancel_calls.fetch_add(1) + 1 >= target;
            },
            std::move(deps));
    };

    auto controller = make_controller();
    // 1. Trigger background ReplicationLoop failure after initial start so
    //    HotStandbyService records last_error_ = ETCD_OPERATION_ERROR.
    ASSERT_EQ(ErrorCode::OK, controller->StartStandby(std::nullopt));
    h.backend->SetReadFailure(true, ErrorCode::ETCD_OPERATION_ERROR);
    const auto failed_val = static_cast<int64_t>(ha::StandbyPhase::kFailed);
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (HAMetricManager::instance().get_standby_state() != failed_val &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_EQ(failed_val, HAMetricManager::instance().get_standby_state());
    controller->StopStandby();

    // 2. Restarting and cancelling inside HotStandbyService::Start() must roll
    //    back the started coordinator and return ETCD_CTX_CANCELLED rather than
    //    being masked by the prior run's stale last_error_.
    h.backend->SetReadFailure(false);
    cancel_calls.store(0);
    cancel_on_call.store(2);
    EXPECT_EQ(ErrorCode::ETCD_CTX_CANCELLED,
              controller->StartStandby(std::nullopt));
    EXPECT_GE(cancel_calls.load(), 2);
    EXPECT_EQ(ha::MasterRuntimeState::kStandby,
              controller->GetStandbyRuntimeState());

    // 3. Clearing cancellation restarts cleanly and publishes a snapshot,
    //    confirming failed StartStandby() rolled back the coordinator cleanly.
    cancel_on_call.store(0);
    std::promise<void> published;
    std::atomic<bool> saw_txn{false};
    h.backend->SetOnTxn([&] {
        if (!saw_txn.exchange(true)) published.set_value();
    });
    ASSERT_EQ(ErrorCode::OK, controller->StartStandby(std::nullopt));
    ASSERT_EQ(std::future_status::ready,
              published.get_future().wait_for(std::chrono::seconds(5)));
    controller->StopStandby();
    EXPECT_TRUE(h.HasLatestSnapshot());
}

TEST(StandbyControllerTest,
     RuntimeStateCellPublishesTransitionsAndOutlivesController) {
    BatchSnapshotHarness h("ctrl-runtime-state-cell", 2);
    auto controller = h.MakeController();
    auto cell = controller->RuntimeStateCell();
    ASSERT_NE(nullptr, cell);
    EXPECT_EQ(ha::MasterRuntimeState::kStandby,
              cell->load(std::memory_order_acquire));

    ha::MasterView leader{.leader_address = "127.0.0.1:50051",
                          .view_version = 1};
    ASSERT_EQ(ErrorCode::OK, controller->StartStandby(leader));
    EXPECT_EQ(ha::MasterRuntimeState::kStandby,
              cell->load(std::memory_order_acquire));

    // Trigger background failure and verify cell switches to kRecovering.
    h.backend->SetReadFailure(true, ErrorCode::ETCD_OPERATION_ERROR);
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (cell->load(std::memory_order_acquire) !=
               ha::MasterRuntimeState::kRecovering &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    EXPECT_EQ(ha::MasterRuntimeState::kRecovering,
              cell->load(std::memory_order_acquire));
    EXPECT_EQ(ha::MasterRuntimeState::kRecovering,
              controller->GetStandbyRuntimeState());

    // Destroy controller while observer still holds cell shared_ptr.
    controller.reset();
    EXPECT_EQ(ha::MasterRuntimeState::kStandby,
              cell->load(std::memory_order_acquire));
}

TEST(StandbyControllerTest,
     PromoteDuringRebootstrapRejectsWithoutStoppingBackgroundRecovery) {
    BatchSnapshotHarness h("ctrl-promote-during-rebootstrap", 1);
    auto controller = h.MakeController();
    ASSERT_EQ(ErrorCode::OK, controller->StartStandby(std::nullopt));

    // Jump compaction floor ahead of batch 1 with no replacement snapshot yet
    // so ReplicationLoop enters kRebootstrapping. Write the floor before
    // seeding batch 4 so a concurrent poll cannot classify the 1->4 gap as
    // FATAL before the floor is visible.
    ASSERT_EQ(
        ErrorCode::OK,
        h.backend->Put(
            ha::BuildBatchOpLogSnapshotCompactionFloorKey(h.cluster_id), "3"));
    h.Seed(4, 4, 4);
    const auto recovering_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (controller->GetStandbyRuntimeState() !=
               ha::MasterRuntimeState::kRecovering &&
           std::chrono::steady_clock::now() < recovering_deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_EQ(ha::MasterRuntimeState::kRecovering,
              controller->GetStandbyRuntimeState());

    auto rejected = controller->PromoteStandbyAndExport();
    ASSERT_FALSE(rejected.has_value());
    EXPECT_EQ(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS, rejected.error());
    // Must stay in kRecovering (rebootstrap still running) rather than stopping
    // the standby service to kStandby.
    EXPECT_EQ(ha::MasterRuntimeState::kRecovering,
              controller->GetStandbyRuntimeState());
    controller->StopStandby();
}

TEST(StandbyControllerTest,
     NonSnapshotPromotePopulatesCursorAndResumesWarmAcrossRestart) {
    BatchSnapshotHarness h("ctrl-non-snapshot-warm-resume", 2);
    h.config.enable_oplog_snapshot = false;

    ha::StandbyControllerDependencies deps{.kv_backend = h.backend};
    auto controller =
        ha::CreateStandbyController(h.spec, h.config, {}, std::move(deps));
    ASSERT_EQ(ErrorCode::OK, controller->StartStandby(std::nullopt));

    auto promoted = controller->PromoteStandbyAndExport();
    ASSERT_TRUE(promoted.has_value()) << toString(promoted.error());
    EXPECT_EQ(2u, promoted->applied_seq_id());
    EXPECT_EQ((DurablePrefix{.batch_id = 1, .last_seq = 2}),
              promoted->applied_cursor);
    EXPECT_EQ(7, promoted->producer_view_version);
    EXPECT_EQ(std::optional<ReplicaID>(0), promoted->max_replica_id);
    ASSERT_NE(nullptr, promoted->metadata_store);

    // Return the detached handoff to standby (simulating restore failure or
    // lease loss before serving) and delete batch 1 from KV so restart can
    // succeed only by resuming from the preserved cursor {1, 2}.
    ASSERT_EQ(ErrorCode::OK,
              controller->RestorePromotionBaseline(std::move(*promoted)));
    const std::string batch1_key = BuildBatchRecordKey(h.cluster_id, 1);
    ASSERT_EQ(ErrorCode::OK,
              h.backend->DeleteRange(batch1_key, batch1_key + '\0'));
    h.Seed(2, 3, 3);

    ASSERT_EQ(ErrorCode::OK, controller->StartStandby(std::nullopt));
    auto re_promoted = controller->PromoteStandbyAndExport();
    ASSERT_TRUE(re_promoted.has_value()) << toString(re_promoted.error());
    EXPECT_EQ((DurablePrefix{.batch_id = 2, .last_seq = 3}),
              re_promoted->applied_cursor);
    ASSERT_NE(nullptr, re_promoted->metadata_store);
    EXPECT_TRUE(re_promoted->metadata_store->GetObject("tenant", "ctrl-obj-1")
                    .has_value());
    EXPECT_TRUE(re_promoted->metadata_store->GetObject("tenant", "ctrl-obj-3")
                    .has_value());
}

TEST(StandbyControllerTest,
     SnapshotModeBackendOpenFailurePublishesRecoveringAndPropagatesError) {
    ha::HABackendSpec spec{};
    spec.type = ha::HABackendType::ETCD;
    spec.connstring = "";
    MasterServiceSupervisorConfig config;
    config.cluster_id = "ctrl-snapshot-backend-open-failure";
    config.enable_oplog = true;
    config.enable_oplog_snapshot = true;
    config.snapshot_chunk_object_count = 1;

    ha::StandbyControllerDependencies deps{
        .snapshot_object_store = std::make_shared<InMemoryObjectStore>(),
    };
    auto controller =
        ha::CreateStandbyController(spec, config, {}, std::move(deps));
    ASSERT_NE(nullptr, controller);

    const ErrorCode start_err = controller->StartStandby(std::nullopt);
    ASSERT_NE(ErrorCode::OK, start_err);
    EXPECT_NE(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS, start_err);
    EXPECT_EQ(ha::MasterRuntimeState::kRecovering,
              controller->GetStandbyRuntimeState());
    EXPECT_EQ(ha::MasterRuntimeState::kRecovering,
              controller->RuntimeStateCell()->load(std::memory_order_acquire));

    auto promoted = controller->PromoteStandbyAndExport();
    ASSERT_FALSE(promoted.has_value());
    EXPECT_EQ(start_err, promoted.error());
}

}  // namespace mooncake::test
