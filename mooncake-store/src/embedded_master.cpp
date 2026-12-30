#include "embedded_master.h"

#include <chrono>
#include <cstdlib>
#include <exception>
#include <string_view>

#include <glog/logging.h>
#include <ylt/coro_rpc/coro_rpc_server.hpp>

#include "default_config.h"
#include "http_metadata_server.h"
#include "master_admin_service.h"
#include "types.h"

namespace mooncake {

bool EmbeddedMaster::Start(InProcMasterConfig config) {
    if (server_) {
        LOG(ERROR) << "Embedded master is already running on port "
                   << rpc_port_;
        return false;
    }
    try {
        // The first YLT log initialization replaces the default appender.
        // Do this before any listener can start a worker that logs to it.
        init_ylt_log_level();

        // Let each listener bind port zero so the kernel allocates and holds
        // its port atomically. Probing free ports before binding races with
        // other clients and processes.
        rpc_port_ = config.rpc_port.value_or(0);
        http_metrics_port_ = config.http_metrics_port.value_or(0);
        http_metadata_port_ = config.http_metadata_port.value_or(0);

        // An explicit metadata port of zero disables this optional listener.
        if (!config.http_metadata_port || http_metadata_port_ > 0) {
            meta_server_ = std::make_unique<HttpMetadataServer>(
                static_cast<uint16_t>(http_metadata_port_), "127.0.0.1");
            if (!meta_server_->start()) {
                LOG(ERROR) << "Failed to start embedded HTTP metadata server "
                              "on port "
                           << http_metadata_port_;
                Stop();
                return false;
            }
            http_metadata_port_ = meta_server_->port();
        }

        server_ = std::make_unique<coro_rpc::coro_rpc_server>(
            /*thread_num=*/4, /*port=*/rpc_port_, /*address=*/"127.0.0.1",
            std::chrono::seconds(0), /*tcp_no_delay=*/true);
        const char* value = std::getenv("MC_RPC_PROTOCOL");
        if (value && std::string_view(value) == "rdma") {
#ifdef YLT_ENABLE_IBV
            server_->init_ibv();
#else
            LOG(WARNING)
                << "RDMA RPC is disabled at compile time; using TCP RPC";
#endif
        }

        uint64_t default_kv_lease_ttl = DEFAULT_DEFAULT_KV_LEASE_TTL;
        if (config.default_kv_lease_ttl.has_value()) {
            default_kv_lease_ttl = config.default_kv_lease_ttl.value();
        } else if (const char* ttl_env = std::getenv("DEFAULT_KV_LEASE_TTL")) {
            char* endptr = nullptr;
            unsigned long parsed = std::strtoul(ttl_env, &endptr, 10);
            if (endptr != ttl_env && endptr && *endptr == '\0') {
                default_kv_lease_ttl = static_cast<uint64_t>(parsed);
            }
        }

        admin_server_ = std::make_unique<MasterAdminServer>(
            static_cast<uint16_t>(http_metrics_port_),
            /*enable_metric_reporting=*/false, /*http_host=*/"127.0.0.1");
        if (!admin_server_->Start()) {
            LOG(ERROR) << "Failed to start embedded master admin server on "
                          "port "
                       << http_metrics_port_;
            Stop();
            return false;
        }
        http_metrics_port_ = admin_server_->port();

        WrappedMasterServiceConfig wms_cfg;
        wms_cfg.default_kv_lease_ttl = default_kv_lease_ttl;
        wms_cfg.default_kv_soft_pin_ttl = DEFAULT_KV_SOFT_PIN_TTL_MS;
        wms_cfg.allow_evict_soft_pinned_objects = true;
        wms_cfg.enable_metric_reporting = false;
        wms_cfg.enable_offload = config.enable_offload.has_value()
                                     ? config.enable_offload.value()
                                     : false;
        if (config.offload_on_evict.has_value()) {
            wms_cfg.offload_on_evict = config.offload_on_evict.value();
        }
        if (config.offload_on_evict_async.has_value()) {
            wms_cfg.offload_on_evict_async =
                config.offload_on_evict_async.value();
        }
        if (config.offload_ordered_buckets.has_value()) {
            wms_cfg.offload_ordered_buckets =
                config.offload_ordered_buckets.value();
        }
        if (config.direct_ssd_mode.has_value()) {
            wms_cfg.direct_ssd_mode = config.direct_ssd_mode.value();
        }
        wms_cfg.eviction_ratio = DEFAULT_EVICTION_RATIO;
        wms_cfg.eviction_high_watermark_ratio =
            config.eviction_high_watermark_ratio.has_value()
                ? config.eviction_high_watermark_ratio.value()
                : DEFAULT_EVICTION_HIGH_WATERMARK_RATIO;
        wms_cfg.view_version = 0;
        wms_cfg.enable_ha = false;
        wms_cfg.http_port = static_cast<uint16_t>(http_metrics_port_);
        wms_cfg.cluster_id = DEFAULT_CLUSTER_ID;
        wms_cfg.root_fs_dir = config.root_fs_dir.has_value()
                                  ? config.root_fs_dir.value()
                                  : DEFAULT_ROOT_FS_DIR;
        wms_cfg.memory_allocator = BufferAllocatorType::OFFSET;
        if (config.enable_disk_eviction.has_value()) {
            wms_cfg.enable_disk_eviction = config.enable_disk_eviction.value();
        }
        if (config.quota_bytes.has_value()) {
            wms_cfg.quota_bytes = config.quota_bytes.value();
        }
        if (config.enable_multi_tenants.has_value()) {
            wms_cfg.enable_multi_tenants = config.enable_multi_tenants.value();
        }
        if (config.tenant_quota_connector_uri.has_value()) {
            wms_cfg.tenant_quota_connector_uri =
                config.tenant_quota_connector_uri.value();
        }
        if (config.weight_reconciliation_interval_ms.has_value()) {
            wms_cfg.weight_reconciliation_interval_ms =
                config.weight_reconciliation_interval_ms.value();
        }

        wms_cfg.enable_cxl =
            config.enable_cxl.has_value() ? config.enable_cxl.value() : false;
        if (config.cxl_path.has_value()) {
            wms_cfg.cxl_path = config.cxl_path.value();
        } else if (const char* cxl_path_env = std::getenv("MC_CXL_DEV_PATH")) {
            wms_cfg.cxl_path = cxl_path_env;
        }

        if (config.cxl_size.has_value()) {
            wms_cfg.cxl_size = config.cxl_size.value();
        } else if (const char* cxl_size_env = std::getenv("MC_CXL_DEV_SIZE")) {
            char* endptr = nullptr;
            unsigned long long val = std::strtoull(cxl_size_env, &endptr, 10);
            if (endptr != cxl_size_env && *endptr == '\0') {
                wms_cfg.cxl_size = static_cast<size_t>(val);
            }
        }

        wrapped_ = std::make_shared<WrappedMasterService>(wms_cfg);

        // Resolve KV publishing and launch background workers before exposing
        // the service to admin/RPC ingress.
        if (const ErrorCode start_err = wrapped_->Start();
            start_err != ErrorCode::OK) {
            LOG(ERROR) << "EmbeddedMaster WrappedMasterService::Start failed "
                          "to launch workers: "
                       << toString(start_err);
            Stop();
            return false;
        }

        admin_server_->SetRuntimeState(ha::MasterRuntimeState::kServing);
        admin_server_->SetServiceDelegate(wrapped_);
        admin_server_->SetServiceAvailable(true);

        sibling_services_ = std::make_unique<SiblingRpcServices>();
        RegisterRpcService(*server_, *wrapped_);
        RegisterSiblingRpcServices(*server_, *sibling_services_);

        auto ec = server_->async_start();
        if (ec.hasResult()) {
            LOG(ERROR) << "Failed to start embedded master RPC server on port "
                       << rpc_port_;
            Stop();
            return false;
        }
        rpc_port_ = server_->port();
        LOG(INFO) << "Embedded master started on " << master_address()
                  << ", metrics_port=" << http_metrics_port_
                  << ", metadata_port=" << http_metadata_port_;
        return true;
    } catch (const std::exception& e) {
        LOG(ERROR) << "Failed to start embedded master: " << e.what();
        Stop();
        return false;
    } catch (...) {
        LOG(ERROR) << "Failed to start embedded master";
        Stop();
        return false;
    }
}

void EmbeddedMaster::Stop() {
    if (admin_server_) {
        admin_server_->SetServiceAvailable(false);
    }
    if (wrapped_) {
        wrapped_->RequestStop();
    }
    if (server_) {
        server_->stop();
        server_.reset();
    }
    if (admin_server_) {
        admin_server_->Stop();
        admin_server_.reset();
    }
    if (wrapped_) {
        wrapped_->Stop();
        wrapped_.reset();
    }
    sibling_services_.reset();
    if (meta_server_) {
        meta_server_->stop();
        meta_server_.reset();
    }
    // Preserve the last bound addresses: InProcMaster callers use these
    // accessors after Stop() to restart on the same ports for reconnection.
}

}  // namespace mooncake
