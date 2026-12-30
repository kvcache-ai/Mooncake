#include "ha/standby_controller.h"

#include <algorithm>
#include <chrono>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <utility>

#include <glog/logging.h>

#include "ha/kv/ha_kv_backend_factory.h"
#include "ha/snapshot/batch_oplog/batch_oplog_snapshot_coordinator.h"
#include "ha/snapshot/batch_oplog/batch_oplog_snapshot_provider.h"
#include "ha/snapshot/batch_oplog/metadata.h"
#include "ha/snapshot/object/snapshot_object_store.h"
#include "ha/snapshot/snapshot_maintenance_lease.h"
#include "hot_standby_service.h"

namespace mooncake {
namespace ha {

namespace {

struct StandbyRuntimeCapabilities {
    bool has_snapshot_bootstrap{false};
    bool has_oplog_following{false};
};

std::unique_ptr<HotStandbyService> CreateStandbyService(
    const MasterServiceSupervisorConfig& config,
    const StandbyRuntimeCapabilities& capabilities) {
    return std::make_unique<HotStandbyService>(HotStandbyConfig{
        .standby_id = config.local_hostname,
        .primary_address = "",
        .verification_interval_sec = 30,
        .max_replication_lag_entries = 1000,
        .enable_verification = false,
        .enable_snapshot_bootstrap = config.enable_oplog_snapshot,
        .enable_oplog_following = capabilities.has_oplog_following,
        .oplog_poll_interval_ms = config.oplog_poll_interval_ms,
        .oplog_standby_max_batches_per_poll =
            config.oplog_standby_max_batches_per_poll,
        .batch_oplog_retry_timeout_sec = config.batch_oplog_retry_timeout_sec,
        .ha_redis_expected_replicas_per_shard =
            config.ha_redis_expected_replicas_per_shard,
    });
}

StandbyRuntimeCapabilities BuildStandbyRuntimeCapabilities(
    const HABackendSpec& spec, const MasterServiceSupervisorConfig& config) {
    StandbyRuntimeCapabilities capabilities;
    capabilities.has_snapshot_bootstrap = config.enable_oplog_snapshot;
    capabilities.has_oplog_following =
        config.enable_oplog && HaBackendSupportsOpLog(spec.type);
    return capabilities;
}

MasterRuntimeState MapStandbyRuntimeState(
    const StandbySyncStatus& status,
    const std::optional<MasterView>& observed_leader,
    const StandbyRuntimeCapabilities& capabilities) {
    switch (status.state) {
        case StandbyState::STOPPED:
            return MasterRuntimeState::kStandby;
        case StandbyState::CONNECTING:
        case StandbyState::SYNCING:
        case StandbyState::RECOVERING:
        case StandbyState::RECONNECTING:
        case StandbyState::FAILED:
            return MasterRuntimeState::kRecovering;
        case StandbyState::WATCHING:
            if (capabilities.has_oplog_following &&
                observed_leader.has_value() && status.lag_entries > 0) {
                return MasterRuntimeState::kCatchingUp;
            }
            return MasterRuntimeState::kStandby;
        case StandbyState::PROMOTING:
        case StandbyState::PROMOTED:
            return MasterRuntimeState::kLeaderWarmup;
    }
    return MasterRuntimeState::kStandby;
}

class NoopStandbyController final : public StandbyController {
   public:
    ErrorCode StartStandby(const std::optional<MasterView>&) override {
        return ErrorCode::OK;
    }

    void StopStandby() override {}

    ErrorCode PromoteStandby() override { return ErrorCode::OK; }

    tl::expected<PromotionContext, ErrorCode> PromoteStandbyAndExport()
        override {
        return PromotionContext{};
    }

    void UpdateObservedLeader(const std::optional<MasterView>&) override {}

    MasterRuntimeState GetStandbyRuntimeState() const override {
        return MasterRuntimeState::kStandby;
    }
};

class CapabilityDrivenStandbyController final : public StandbyController {
   public:
    CapabilityDrivenStandbyController(
        const HABackendSpec& spec, const MasterServiceSupervisorConfig& config,
        std::function<bool()> startup_cancelled,
        StandbyControllerDependencies dependencies)
        : spec_(spec),
          config_(config),
          capabilities_(BuildStandbyRuntimeCapabilities(spec, config)),
          startup_cancelled_(std::move(startup_cancelled)),
          snapshot_lease_factory_(
              std::move(dependencies.snapshot_lease_factory)),
          batch_backend_(std::move(dependencies.kv_backend)),
          snapshot_object_store_(std::move(dependencies.snapshot_object_store)),
          standby_service_(CreateStandbyService(config, capabilities_)) {
        if (capabilities_.has_oplog_following) {
            standby_service_->SetOpLogBackendType(spec_.type);
            oplog_connstring_ = config_.ha_backend_connstring.empty()
                                    ? config_.etcd_endpoints
                                    : config_.ha_backend_connstring;
        }
        if (batch_backend_) {
            standby_service_->SetBatchKvBackend(batch_backend_);
        }

        if (config_.enable_oplog_snapshot) {
            try {
                if (spec_.type != HABackendType::ETCD ||
                    !capabilities_.has_oplog_following ||
                    config_.snapshot_chunk_object_count == 0) {
                    throw std::invalid_argument(
                        "batch snapshot requires etcd OpLog and positive chunk "
                        "count");
                }
                if (!snapshot_object_store_) {
                    auto type = ParseSnapshotObjectStoreType(
                        config_.snapshot_object_store_type);
                    snapshot_object_store_ = SnapshotObjectStore::Create(type);
                }
                snapshot_root_ =
                    BuildBatchOpLogSnapshotRoot(config_.cluster_id);
                if (snapshot_root_.empty()) {
                    throw std::invalid_argument(
                        "batch OpLog snapshot requires a valid cluster_id");
                }
                if (batch_backend_) {
                    WireBatchSnapshotPipeline();
                }
            } catch (const std::exception& e) {
                throw std::runtime_error(
                    std::string("Failed to initialize batch OpLog snapshot: ") +
                    e.what());
            }
        } else if (config_.enable_oplog_external_body) {
            try {
                if (!capabilities_.has_oplog_following) {
                    throw std::invalid_argument(
                        "enable_oplog_external_body requires OpLog following");
                }
                if (!snapshot_object_store_) {
                    auto type = ParseSnapshotObjectStoreType(
                        config_.snapshot_object_store_type);
                    snapshot_object_store_ = SnapshotObjectStore::Create(type);
                }
            } catch (const std::exception& e) {
                throw std::runtime_error(
                    std::string("Failed to initialize OpLog external body "
                                "store: ") +
                    e.what());
            }
        } else if (capabilities_.has_oplog_following &&
                   !snapshot_object_store_ &&
                   !config_.snapshot_object_store_type.empty()) {
            // Keep read-side external body access wired during rollback when
            // both snapshot and external-body writes are disabled, so standbys
            // can still decode historical MCOP pointers. Ignore invalid or
            // unconfigured store types when neither feature is enabled so
            // unused settings do not break pure-OpLog startup.
            try {
                auto type = ParseSnapshotObjectStoreType(
                    config_.snapshot_object_store_type);
                snapshot_object_store_ = SnapshotObjectStore::Create(type);
            } catch (const std::exception& e) {
                LOG(WARNING)
                    << "Ignoring unavailable snapshot_object_store_type='"
                    << config_.snapshot_object_store_type
                    << "' while enable_oplog_snapshot and "
                       "enable_oplog_external_body are both disabled: "
                    << e.what();
            }
        }
        if (snapshot_object_store_) {
            standby_service_->SetBatchOpLogObjectStore(snapshot_object_store_);
        }
    }

    ~CapabilityDrivenStandbyController() override {
        // Stop producer before consumer so ReplicationLoop cannot invoke
        // coordinator_->MaybeTakeSnapshot() during teardown.
        standby_service_->Stop();
        StopSnapshotCoordinator();
    }

    ErrorCode StartStandby(
        const std::optional<MasterView>& observed_leader) override {
        {
            std::lock_guard<std::mutex> lock(state_mutex_);
            observed_leader_ = observed_leader;
            if (IsStandbyRunningLocked()) {
                return ErrorCode::OK;
            }
        }

        if (startup_cancelled_ && startup_cancelled_()) {
            std::lock_guard<std::mutex> lock(state_mutex_);
            standby_started_ = false;
            last_standby_error_ = ErrorCode::ETCD_CTX_CANCELLED;
            return ErrorCode::ETCD_CTX_CANCELLED;
        }

        if (config_.enable_oplog_snapshot &&
            !batch_oplog_snapshot_coordinator_) {
            const ErrorCode init_err = EnsureBatchSnapshotPipelineInitialized();
            if (init_err != ErrorCode::OK) {
                std::lock_guard<std::mutex> lock(state_mutex_);
                standby_started_ = false;
                last_standby_error_ = init_err;
                return init_err;
            }
        }

        // Start consumer (Phase 3 worker) before producer (ReplicationLoop).
        if (batch_oplog_snapshot_coordinator_) {
            try {
                batch_oplog_snapshot_coordinator_->Start();
            } catch (const std::exception& error) {
                LOG(ERROR) << "Snapshot worker start failed: " << error.what();
                StopStandby();
                {
                    std::lock_guard<std::mutex> lock(state_mutex_);
                    last_standby_error_ = ErrorCode::INTERNAL_ERROR;
                }
                return ErrorCode::INTERNAL_ERROR;
            }
        }

        ErrorCode err = standby_service_->Start(
            observed_leader.has_value() ? observed_leader->leader_address : "",
            oplog_connstring_, config_.cluster_id, startup_cancelled_);

        const StandbySyncStatus status = standby_service_->GetSyncStatus();
        const bool started = err == ErrorCode::OK &&
                             status.state != StandbyState::FAILED &&
                             status.state != StandbyState::STOPPED;
        ErrorCode result_error = ErrorCode::OK;
        if (!started) {
            if (err != ErrorCode::OK) {
                result_error = err;
            } else if (status.last_error != ErrorCode::OK) {
                result_error = status.last_error;
            } else {
                result_error = ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
            }
            standby_service_->Stop();
            StopSnapshotCoordinator();
        }
        {
            std::lock_guard<std::mutex> lock(state_mutex_);
            standby_started_ = started;
            last_standby_error_ = result_error;
        }
        return result_error;
    }

    void StopStandby() override {
        // Stop producer before consumer so no further MaybeTakeSnapshot() calls
        // can start while the Phase 3 worker drains.
        standby_service_->Stop();
        StopSnapshotCoordinator();
        {
            std::lock_guard<std::mutex> lock(state_mutex_);
            standby_started_ = false;
            last_standby_error_ = ErrorCode::OK;
        }
    }

    ErrorCode PromoteStandby() override {
        const ErrorCode gate_error = CheckReadyToPromote();
        if (gate_error != ErrorCode::OK) {
            return gate_error;
        }

        if (batch_oplog_snapshot_coordinator_) {
            batch_oplog_snapshot_coordinator_->NotifyPromotion();
        }
        ErrorCode err = standby_service_->Promote();
        FinishPromotion(err);
        return err;
    }

    tl::expected<PromotionContext, ErrorCode> PromoteStandbyAndExport()
        override {
        const ErrorCode gate_error = CheckReadyToPromote();
        if (gate_error != ErrorCode::OK) {
            return tl::unexpected(gate_error);
        }

        if (batch_oplog_snapshot_coordinator_) {
            batch_oplog_snapshot_coordinator_->NotifyPromotion();
        }

        if (standby_service_->IsBatchOpLogSnapshotMode()) {
            auto handoff = standby_service_->PromoteAndDetachBatchOpLogStore();
            FinishPromotion(handoff ? ErrorCode::OK : handoff.error());
            if (!handoff) {
                return tl::unexpected(handoff.error());
            }

            PromotionContext ctx;
            ctx.applied_seq_id = handoff->applied_cursor.last_seq;
            ctx.metadata_store = std::move(handoff->metadata_store);
            ctx.segments = std::move(handoff->segments);
            ctx.applied_cursor = handoff->applied_cursor;
            ctx.producer_view_version = handoff->producer_view_version;
            ctx.max_replica_id = handoff->max_replica_id;
            return ctx;
        }

        // Export the in-memory OpLog state when snapshot production is
        // disabled.
        StandbySnapshot snapshot;
        ErrorCode err = standby_service_->PromoteAndExportSnapshot(snapshot);
        FinishPromotion(err);
        if (err != ErrorCode::OK) {
            return tl::unexpected(err);
        }

        PromotionContext ctx;
        ctx.applied_seq_id = snapshot.oplog_sequence_id;
        ctx.objects = std::move(snapshot.objects);
        ctx.segments = std::move(snapshot.segments);
        ctx.weight_metadata =
            snapshot.weight_metadata.value_or(WeightMetadataSnapshot{});
        ctx.object_storage =
            snapshot.object_storage.value_or(ObjectReplicaSnapshot{});
        return ctx;
    }

    void UpdateObservedLeader(
        const std::optional<MasterView>& observed_leader) override {
        std::lock_guard<std::mutex> lock(state_mutex_);
        observed_leader_ = observed_leader;
    }

    MasterRuntimeState GetStandbyRuntimeState() const override {
        std::optional<MasterView> observed_leader;
        bool standby_started = false;
        {
            std::lock_guard<std::mutex> lock(state_mutex_);
            observed_leader = observed_leader_;
            standby_started = standby_started_;
        }
        if (!standby_started) {
            return MasterRuntimeState::kStandby;
        }
        return MapStandbyRuntimeState(standby_service_->GetSyncStatus(),
                                      observed_leader, capabilities_);
    }

    ErrorCode RestorePromotionBaseline(PromotionContext context) override {
        if (!context.metadata_store) {
            return ErrorCode::OK;
        }
        return standby_service_->PreservePromotionBaseline(
            std::move(context.metadata_store), context.applied_cursor,
            context.producer_view_version, std::move(context.segments));
    }

   private:
    bool IsStandbyRunningLocked() const {
        if (!standby_started_) {
            return false;
        }
        const StandbyState state = standby_service_->GetState();
        return state != StandbyState::FAILED && state != StandbyState::STOPPED;
    }

    ErrorCode CheckReadyToPromote() {
        std::lock_guard<std::mutex> lock(state_mutex_);
        if (!standby_started_) {
            return last_standby_error_ != ErrorCode::OK
                       ? last_standby_error_
                       : ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
        }
        const StandbySyncStatus status = standby_service_->GetSyncStatus();
        if (status.state == StandbyState::FAILED ||
            status.state == StandbyState::STOPPED) {
            standby_started_ = false;
            last_standby_error_ = status.last_error;
            return last_standby_error_ != ErrorCode::OK
                       ? last_standby_error_
                       : ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
        }
        return ErrorCode::OK;
    }

    void StopSnapshotCoordinator() {
        if (batch_oplog_snapshot_coordinator_) {
            batch_oplog_snapshot_coordinator_->Stop();
        }
    }

    void FinishPromotion(ErrorCode err) {
        if (err != ErrorCode::OK) {
            standby_service_->Stop();
            standby_service_->MarkAppliedCursorForRestart();
        }
        // Always drain Phase 3 worker after standby_service_ has stopped its
        // replay thread (on both success and failure).
        StopSnapshotCoordinator();
        {
            std::lock_guard<std::mutex> lock(state_mutex_);
            standby_started_ = false;
            last_standby_error_ = err;
        }
    }

    ErrorCode EnsureBatchSnapshotPipelineInitialized() {
        if (!batch_backend_) {
            HABackendSpec kv_spec = spec_;
            if (kv_spec.connstring.empty()) {
                kv_spec.connstring = oplog_connstring_;
            }
            if (kv_spec.cluster_namespace.empty()) {
                kv_spec.cluster_namespace = config_.cluster_id;
            }
            kv_spec.ha_redis_expected_replicas_per_shard =
                config_.ha_redis_expected_replicas_per_shard;
            auto backend = CreateHaKvBackend(kv_spec);
            if (!backend) {
                LOG(ERROR) << "Failed to open batch OpLog KV backend: "
                           << toString(backend.error());
                return backend.error();
            }
            batch_backend_ = std::move(*backend);
            standby_service_->SetBatchKvBackend(batch_backend_);
        }
        WireBatchSnapshotPipeline();
        return ErrorCode::OK;
    }

    void WireBatchSnapshotPipeline() {
        standby_service_->SetBatchOpLogSnapshotProvider(
            std::make_unique<BatchOpLogSnapshotProvider>(
                config_.cluster_id, *batch_backend_, *snapshot_object_store_,
                snapshot_root_, config_.oplog_standby_max_batches_per_poll,
                std::chrono::milliseconds(
                    std::max(config_.oplog_poll_interval_ms, 1)),
                std::chrono::seconds(config_.batch_oplog_retry_timeout_sec)));
        batch_oplog_snapshot_coordinator_ =
            std::make_unique<BatchOpLogSnapshotCoordinator>(
                *batch_backend_, *snapshot_object_store_, config_.cluster_id,
                BatchOpLogSnapshotCoordinatorConfig{
                    .snapshot_interval_seconds =
                        config_.snapshot_interval_seconds,
                    .chunk_object_count = config_.snapshot_chunk_object_count,
                    .snapshot_root = snapshot_root_,
                    .clock = {},
                },
                snapshot_lease_factory_);
        standby_service_->SetBatchOpLogSnapshotCoordinator(
            batch_oplog_snapshot_coordinator_.get());
    }

    HABackendSpec spec_;
    MasterServiceSupervisorConfig config_;
    StandbyRuntimeCapabilities capabilities_;
    std::function<bool()> startup_cancelled_;
    std::string oplog_connstring_;
    std::string snapshot_root_;
    std::function<std::unique_ptr<SnapshotMaintenanceLease>()>
        snapshot_lease_factory_;
    // Owned leaves-first: reverse destruction tears down standby_service_
    // (producer) before batch_oplog_snapshot_coordinator_ (consumer) before
    // shared storage/KV backends.
    std::shared_ptr<HaKvBackend> batch_backend_;
    std::shared_ptr<SnapshotObjectStore> snapshot_object_store_;
    std::unique_ptr<BatchOpLogSnapshotCoordinator>
        batch_oplog_snapshot_coordinator_;
    std::unique_ptr<HotStandbyService> standby_service_;

    mutable std::mutex state_mutex_;
    std::optional<MasterView> observed_leader_;
    bool standby_started_ = false;
    ErrorCode last_standby_error_{ErrorCode::OK};
};

}  // namespace

std::unique_ptr<StandbyController> CreateStandbyController(
    const HABackendSpec& spec, const MasterServiceSupervisorConfig& config,
    std::function<bool()> startup_cancelled,
    StandbyControllerDependencies dependencies) {
    const auto capabilities = BuildStandbyRuntimeCapabilities(spec, config);
    if (capabilities.has_snapshot_bootstrap ||
        capabilities.has_oplog_following) {
        return std::make_unique<CapabilityDrivenStandbyController>(
            spec, config, std::move(startup_cancelled),
            std::move(dependencies));
    }

    LOG(INFO) << "HA standby controller falls back to noop, backend_type="
              << HABackendTypeToString(spec.type);
    return std::make_unique<NoopStandbyController>();
}

}  // namespace ha
}  // namespace mooncake
