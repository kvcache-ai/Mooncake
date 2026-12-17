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
        .max_replication_lag_entries = 1000,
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

class NoopStandbyController final : public StandbyController {
   public:
    ErrorCode StartStandby(const std::optional<MasterView>&) override {
        return ErrorCode::OK;
    }

    void StopStandby() override {}

    tl::expected<PromotionContext, ErrorCode> PromoteStandbyAndExport()
        override {
        return PromotionContext{};
    }

    void UpdateObservedLeader(const std::optional<MasterView>&) override {}

    MasterRuntimeState GetStandbyRuntimeState() const override {
        return runtime_state_cell_->load(std::memory_order_acquire);
    }

    std::shared_ptr<const std::atomic<MasterRuntimeState>> RuntimeStateCell()
        const override {
        return runtime_state_cell_;
    }

   private:
    std::shared_ptr<std::atomic<MasterRuntimeState>> runtime_state_cell_{
        std::make_shared<std::atomic<MasterRuntimeState>>(
            MasterRuntimeState::kStandby)};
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
                    WireBatchSnapshotPipelineLocked();
                }
            } catch (const std::exception& e) {
                throw std::runtime_error(
                    std::string("Failed to initialize batch OpLog snapshot: ") +
                    e.what());
            }
        }
    }

    ~CapabilityDrivenStandbyController() override { standby_service_->Stop(); }

    ErrorCode StartStandby(
        const std::optional<MasterView>& observed_leader) override {
        standby_service_->SetObservedLeaderPresent(observed_leader.has_value());
        const StandbyPhase phase = standby_service_->GetPhase();
        if (IsStandbyPhaseActive(phase) || phase == StandbyPhase::kPromoting) {
            return ErrorCode::OK;
        }
        if (startup_cancelled_ && startup_cancelled_()) {
            return ErrorCode::ETCD_CTX_CANCELLED;
        }

        const ErrorCode init_err = EnsureKvBackendAndSnapshotPipeline();
        if (init_err != ErrorCode::OK) {
            return init_err;
        }

        return standby_service_->Start(
            observed_leader.has_value() ? observed_leader->leader_address : "",
            oplog_connstring_, config_.cluster_id, startup_cancelled_);
    }

    void StopStandby() override { standby_service_->Stop(); }

    tl::expected<PromotionContext, ErrorCode> PromoteStandbyAndExport()
        override {
        return standby_service_->PromoteAndDetach();
    }

    void UpdateObservedLeader(
        const std::optional<MasterView>& observed_leader) override {
        standby_service_->SetObservedLeaderPresent(observed_leader.has_value());
    }

    MasterRuntimeState GetStandbyRuntimeState() const override {
        return standby_service_->RuntimeStateCell()->load(
            std::memory_order_acquire);
    }

    std::shared_ptr<const std::atomic<MasterRuntimeState>> RuntimeStateCell()
        const override {
        return standby_service_->RuntimeStateCell();
    }

    ErrorCode RestorePromotionBaseline(PromotionContext context) override {
        if (!context.metadata_store || !context.is_batch_oplog) {
            return ErrorCode::OK;
        }
        return standby_service_->PreservePromotionBaseline(
            std::move(context.metadata_store), context.applied_cursor,
            context.producer_view_version);
    }

   private:
    ErrorCode EnsureKvBackendAndSnapshotPipeline() {
        std::lock_guard<std::mutex> lock(init_mutex_);
        if (capabilities_.has_oplog_following && !batch_backend_) {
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
        if (config_.enable_oplog_snapshot && !snapshot_pipeline_wired_) {
            WireBatchSnapshotPipelineLocked();
        }
        return ErrorCode::OK;
    }

    void WireBatchSnapshotPipelineLocked() {
        standby_service_->SetBatchOpLogSnapshotProvider(
            std::make_unique<BatchOpLogSnapshotProvider>(
                config_.cluster_id, *batch_backend_, *snapshot_object_store_,
                snapshot_root_, config_.oplog_standby_max_batches_per_poll,
                std::chrono::milliseconds(
                    std::max(config_.oplog_poll_interval_ms, 1)),
                std::chrono::seconds(config_.batch_oplog_retry_timeout_sec)));
        standby_service_->AttachSnapshotCoordinator(
            std::make_unique<BatchOpLogSnapshotCoordinator>(
                *batch_backend_, *snapshot_object_store_, config_.cluster_id,
                BatchOpLogSnapshotCoordinatorConfig{
                    .snapshot_interval_seconds =
                        config_.snapshot_interval_seconds,
                    .chunk_object_count = config_.snapshot_chunk_object_count,
                    .snapshot_root = snapshot_root_,
                    .clock = {},
                },
                snapshot_lease_factory_));
        snapshot_pipeline_wired_ = true;
    }

    HABackendSpec spec_;
    MasterServiceSupervisorConfig config_;
    StandbyRuntimeCapabilities capabilities_;
    std::function<bool()> startup_cancelled_;
    std::string oplog_connstring_;
    std::string snapshot_root_;
    std::function<std::unique_ptr<SnapshotMaintenanceLease>()>
        snapshot_lease_factory_;
    // Owned leaves-first: reverse destruction stops and tears down
    // standby_service_ (including its owned provider and snapshot coordinator)
    // before the shared storage and KV backends.
    std::shared_ptr<HaKvBackend> batch_backend_;
    std::shared_ptr<SnapshotObjectStore> snapshot_object_store_;
    std::unique_ptr<HotStandbyService> standby_service_;
    std::mutex init_mutex_;
    bool snapshot_pipeline_wired_{false};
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
