#include "config/master_config_stage.h"

#include <algorithm>
#include <fstream>
#include <limits>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#if __has_include(<jsoncpp/json/json.h>)
#include <jsoncpp/json/json.h>
#else
#include <json/json.h>
#endif

#include "common/network.h"
#include "config/dfs_enablement_config.h"
#include "config/master_metadata_config.h"
#include "environ.h"
#include "environment_variables.h"
#include "ha/ha_types.h"
#include "ha/snapshot/batch_oplog/config.h"
#include "master_metric_manager.h"

namespace mooncake::master_config_internal {
namespace {

constexpr EnumChoice<BufferAllocatorType> kAllocatorChoices[] = {
    {"cachelib", BufferAllocatorType::CACHELIB},
    {"offset", BufferAllocatorType::OFFSET},
};

constexpr EnumChoice<AllocationStrategyType> kStrategyChoices[] = {
    {"random", AllocationStrategyType::RANDOM},
    {"free_ratio_first", AllocationStrategyType::FREE_RATIO_FIRST},
    {"cxl", AllocationStrategyType::CXL},
    {"ssd_free_ratio_first", AllocationStrategyType::SSD_FREE_RATIO_FIRST},
    {"local_first", AllocationStrategyType::LOCAL_FIRST},
};

const char* AllocatorName(BufferAllocatorType t) {
    return t == BufferAllocatorType::CACHELIB ? "cachelib" : "offset";
}

const char* StrategyName(AllocationStrategyType t) {
    for (const auto& c : kStrategyChoices) {
        if (c.value == t) return c.name.data();
    }
    return "random";
}

std::string FormatHaConnstringForLog(std::string_view backend_type,
                                     std::string_view connstring) {
    if (connstring.empty()) return {};
    if (backend_type == "redis") return "<Redis endpoints>";
    return RedactUriListCredentials(connstring);
}

uint32_t SizeRpcThreadsFromMaxThreads(int32_t max_threads,
                                      uint32_t hw_concurrency) {
    const int hw =
        hw_concurrency > 0 ? static_cast<int>(hw_concurrency) : max_threads;
    return static_cast<uint32_t>(std::max(1, std::min(max_threads, hw)));
}

bool IsValidTenantQuotaEtcdClusterId(const std::string& cluster_id) {
    std::string normalized =
        cluster_id.empty() ? std::string(DEFAULT_CLUSTER_ID) : cluster_id;
    while (!normalized.empty() && normalized.back() == '/') {
        normalized.pop_back();
    }
    if (normalized.empty()) normalized = DEFAULT_CLUSTER_ID;
    return IsValidClusterIdComponent(normalized);
}

// ---------------------------------------------------------------------------
// Domain 1: [rpc]
// ---------------------------------------------------------------------------
void DescribeRpc(ConfigSchema& schema, MasterRpcConfig& c,
                 uint32_t hw_concurrency) {
    auto s = schema.SectionScope("rpc");

    s.Option("rpc_address", c.address)
        .File()
        .Cli()
        .Help("Address for RPC server to bind to, required in HA mode");
    s.Option("rpc_interface", c.interface_name)
        .File()
        .Cli()
        .Help(
            "Network interface name whose IPv4 address overrides rpc_address");

    s.Option("rpc_port", c.port)
        .File()
        .Cli()
        .CliType(CliValueKind::kInt32)
        .LegacyCli("port", CliValueKind::kInt32)
        .Port()
        .CustomResolve([&c](const ConfigSourceContext& ctx,
                            ConfigOriginMap& origins,
                            std::vector<ConfigDiagnostic>& warnings)
                           -> tl::expected<void, ConfigDiagnostic> {
            auto r =
                config_detail::ReadFileUInt32(ctx.file, "rpc_port", c.port);
            if (!r) return tl::make_unexpected(r.error());
            if (*r) SetConfigOrigin(origins, "rpc_port", ConfigOrigin::kFile);

            std::optional<int32_t> cli_port;
            std::optional<int32_t> cli_rpc_port;
            if (ctx.cli != nullptr) {
                auto rp = ctx.cli->GetAs<int32_t>("port", "port");
                if (!rp) return tl::make_unexpected(rp.error());
                cli_port = *rp;
                auto rrp = ctx.cli->GetAs<int32_t>("rpc_port", "rpc_port");
                if (!rrp) return tl::make_unexpected(rrp.error());
                cli_rpc_port = *rrp;
            }
            if (cli_port.has_value()) {
                if (*cli_port < 0 ||
                    *cli_port > std::numeric_limits<uint16_t>::max()) {
                    return ConfigFail("port",
                                      "port must be in the range 0..65535");
                }
                if (*cli_port != kDefaultMasterLegacyPort) {
                    ConfigWarn(warnings, "port",
                               "port is deprecated, use rpc_port instead");
                }
            }
            if (cli_rpc_port.has_value()) {
                if (*cli_rpc_port < 0 ||
                    *cli_rpc_port > std::numeric_limits<uint16_t>::max()) {
                    return ConfigFail("rpc_port",
                                      "rpc_port must be in the range 0..65535");
                }
                if (*cli_rpc_port > 0) {
                    if (cli_port.has_value() &&
                        *cli_port != kDefaultMasterLegacyPort) {
                        ConfigWarn(
                            warnings, "rpc_port",
                            "Both rpc_port and port are set. Using rpc_port=" +
                                std::to_string(*cli_rpc_port) +
                                ". Please migrate to use rpc_port only.");
                    }
                    c.port = static_cast<uint32_t>(*cli_rpc_port);
                    SetConfigOrigin(origins, "rpc_port", ConfigOrigin::kCli);
                } else if (cli_port.has_value()) {
                    c.port = static_cast<uint32_t>(*cli_port);
                    SetConfigOrigin(origins, "rpc_port", ConfigOrigin::kCli,
                                    "--port");
                }
            } else if (cli_port.has_value()) {
                c.port = static_cast<uint32_t>(*cli_port);
                SetConfigOrigin(origins, "rpc_port", ConfigOrigin::kCli,
                                "--port");
            }
            return {};
        })
        .Help(
            "Port for RPC server to listen on (0 = fall back to --port/file)");

    s.Custom("rpc_protocol")
        .EnvSource(RpcProtocolEnvironmentVariables::MC_RPC_PROTOCOL.name)
        .Help("RPC transport protocol (tcp or rdma)")
        .Resolve([&c](const ConfigSourceContext& ctx, ConfigOriginMap& origins,
                      std::vector<ConfigDiagnostic>& warnings)
                     -> tl::expected<void, ConfigDiagnostic> {
            const Environ& env =
                ctx.env != nullptr ? *ctx.env : Environ::Process();
            c.protocol = RpcProtocolConfig::FromEnvironment(env);
            if (env.Get(RpcProtocolEnvironmentVariables::MC_RPC_PROTOCOL.name)
                    .has_value()) {
                SetConfigOrigin(
                    origins, "rpc_protocol", ConfigOrigin::kEnv,
                    RpcProtocolEnvironmentVariables::MC_RPC_PROTOCOL.name);
            }
#ifndef YLT_ENABLE_IBV
            if (c.protocol.use_rdma) {
                ConfigWarn(warnings, "rpc.protocol",
                           "RDMA RPC is disabled at compile time; using TCP "
                           "RPC");
                c.protocol.use_rdma = false;
                SetConfigOrigin(origins, "rpc_protocol",
                                ConfigOrigin::kNormalized, "ibv_disabled");
            }
#else
            (void)warnings;
#endif
            return {};
        })
        .FormatWith([&c]() {
            return std::string(c.protocol.use_rdma ? "rdma" : "tcp");
        });

    s.Option("rpc_thread_num", c.thread_num)
        .File()
        .Cli()
        .CliType(CliValueKind::kInt32)
        .LegacyCli("max_threads", CliValueKind::kInt32)
        .Positive()
        .CustomResolve([&c, hw_concurrency](
                           const ConfigSourceContext& ctx,
                           ConfigOriginMap& origins,
                           std::vector<ConfigDiagnostic>& warnings)
                           -> tl::expected<void, ConfigDiagnostic> {
            auto r = config_detail::ReadFileUInt32(ctx.file, "rpc_thread_num",
                                                   c.thread_num);
            if (!r) return tl::make_unexpected(r.error());
            if (*r && c.thread_num > 0) {
                SetConfigOrigin(origins, "rpc_thread_num", ConfigOrigin::kFile);
            }

            std::optional<int32_t> cli_max;
            std::optional<int32_t> cli_rpc;
            if (ctx.cli != nullptr) {
                auto rm = ctx.cli->GetAs<int32_t>("max_threads", "max_threads");
                if (!rm) return tl::make_unexpected(rm.error());
                cli_max = *rm;
                auto rr =
                    ctx.cli->GetAs<int32_t>("rpc_thread_num", "rpc_thread_num");
                if (!rr) return tl::make_unexpected(rr.error());
                cli_rpc = *rr;
            }
            if (cli_max.has_value()) {
                if (*cli_max <= 0) {
                    return ConfigFail("max_threads",
                                      "max_threads must be positive");
                }
                if (*cli_max != kDefaultMasterLegacyMaxThreads) {
                    ConfigWarn(warnings, "max_threads",
                               "max_threads is deprecated, use rpc_thread_num "
                               "instead");
                }
            }
            if (cli_rpc.has_value()) {
                if (*cli_rpc < 0) {
                    return ConfigFail("rpc_thread_num",
                                      "rpc_thread_num must not be negative");
                }
                if (*cli_rpc > 0) {
                    if (cli_max.has_value() &&
                        *cli_max != kDefaultMasterLegacyMaxThreads) {
                        ConfigWarn(
                            warnings, "rpc_thread_num",
                            "Both rpc_thread_num and max_threads are set. "
                            "Using rpc_thread_num=" +
                                std::to_string(*cli_rpc) +
                                ". Please migrate to use rpc_thread_num only.");
                    }
                    c.thread_num = static_cast<uint32_t>(*cli_rpc);
                    SetConfigOrigin(origins, "rpc_thread_num",
                                    ConfigOrigin::kCli);
                } else if (cli_max.has_value()) {
                    c.thread_num =
                        SizeRpcThreadsFromMaxThreads(*cli_max, hw_concurrency);
                    SetConfigOrigin(origins, "rpc_thread_num",
                                    ConfigOrigin::kCli, "--max_threads");
                }
            } else if (cli_max.has_value()) {
                c.thread_num =
                    SizeRpcThreadsFromMaxThreads(*cli_max, hw_concurrency);
                SetConfigOrigin(origins, "rpc_thread_num", ConfigOrigin::kCli,
                                "--max_threads");
            }
            if (c.thread_num == 0) {
                c.thread_num = SizeRpcThreadsFromMaxThreads(
                    kDefaultMasterLegacyMaxThreads, hw_concurrency);
                SetConfigOrigin(origins, "rpc_thread_num",
                                ConfigOrigin::kDerived, "hw_concurrency");
            }
            return {};
        })
        .Help(
            "Number of IO threads for RPC server (0 = use --max_threads / "
            "CPU cores)");

    s.Custom("max_threads").DisplayOnly().FormatWith([&c]() {
        return std::to_string(c.thread_num);
    });

    s.Option("handler_worker_thread_num", c.handler_worker_thread_num)
        .File()
        .Cli()
        .CliType(CliValueKind::kInt32)
        .Positive()
        .CustomResolve([&c](const ConfigSourceContext& ctx,
                            ConfigOriginMap& origins,
                            std::vector<ConfigDiagnostic>&)
                           -> tl::expected<void, ConfigDiagnostic> {
            auto r = config_detail::ReadFileUInt32(ctx.file,
                                                   "handler_worker_thread_num",
                                                   c.handler_worker_thread_num);
            if (!r) return tl::make_unexpected(r.error());
            if (*r && c.handler_worker_thread_num > 0) {
                SetConfigOrigin(origins, "handler_worker_thread_num",
                                ConfigOrigin::kFile);
            }
            if (ctx.cli != nullptr) {
                auto v = ctx.cli->GetAs<int32_t>("handler_worker_thread_num",
                                                 "handler_worker_thread_num");
                if (!v) return tl::make_unexpected(v.error());
                if (v->has_value()) {
                    if (**v < 0) {
                        return ConfigFail(
                            "handler_worker_thread_num",
                            "handler_worker_thread_num must not be negative");
                    }
                    c.handler_worker_thread_num = static_cast<uint32_t>(**v);
                    if (c.handler_worker_thread_num > 0) {
                        SetConfigOrigin(origins, "handler_worker_thread_num",
                                        ConfigOrigin::kCli);
                    }
                }
            }
            if (c.handler_worker_thread_num == 0) {
                c.handler_worker_thread_num = c.thread_num;
                SetConfigOrigin(origins, "handler_worker_thread_num",
                                ConfigOrigin::kDerived, "rpc_thread_num");
            }
            return {};
        })
        .Help(
            "Worker threads for RPC handlers separate from IO threads (0 = "
            "rpc_thread_num)");

    s.Option("rpc_conn_timeout_seconds", c.conn_timeout_seconds)
        .File()
        .Cli()
        .NonNegative()
        .Help("RPC connection timeout in seconds (0 = no timeout)");
    s.Option("rpc_enable_tcp_no_delay", c.enable_tcp_no_delay)
        .File()
        .Cli()
        .Help("Enable TCP_NODELAY for RPC connections");
}

// ---------------------------------------------------------------------------
// Domain 2: [metrics]
// ---------------------------------------------------------------------------
void DescribeMetrics(ConfigSchema& schema, MasterMetricsConfig& c) {
    auto s = schema.SectionScope("metrics");
    s.Option("enable_metric_reporting", c.bootstrap.enabled)
        .File()
        .Cli()
        .Help("Enable periodic metric reporting");
    s.Option("metrics_host", c.bootstrap.host)
        .File()
        .Cli()
        .Help(
            "Address for HTTP metrics/admin server (use \"::\" for "
            "dual-stack IPv6)");
    s.Option("metrics_port", c.bootstrap.port)
        .File()
        .Cli()
        .CliType(CliValueKind::kInt32)
        .Port()
        .Help("Port for HTTP metrics server to listen on");
    s.Option("metrics_key_groups", c.key_groups)
        .File()
        .Cli()
        .Check(
            [](const std::string& spec) -> std::optional<std::string> {
                return spec.empty()
                           ? std::nullopt
                           : MasterMetricManager::ValidateKeyGroupsSpec(spec);
            },
            "key_groups spec")
        .Help(
            "Break key count/bytes down by key, e.g. "
            "\"kv:suffix:_k,state:prefix:state_\"");
}

// ---------------------------------------------------------------------------
// Domain 3: [ha]
// ---------------------------------------------------------------------------
void DescribeHa(ConfigSchema& schema, MasterHaConfig& c) {
    auto s = schema.SectionScope("ha");
    s.Option("enable_ha", c.enable_ha)
        .File()
        .Cli()
        .Help("Enable high availability using the configured HA backend");
    s.Option("ha_backend_type", c.backend_type)
        .File()
        .Cli()
        .Help("HA backend type: etcd | redis | k8s");
    s.Option("ha_backend_connstring", c.backend_connstring)
        .File()
        .Cli()
        .FormatWith([&c]() {
            return FormatHaConnstringForLog(c.backend_type,
                                            c.backend_connstring);
        })
        .Help(
            "HA backend connection string (etcd may fall back to "
            "etcd_endpoints)");
    s.Option("ha_leader_lease_ttl_sec", c.leader_lease_ttl_sec)
        .File()
        .Cli()
        .Range(kMinHaLeaderLeaseTtlSec, kMaxHaLeaderLeaseTtlSec)
        .Help("Leadership lease TTL in seconds for HA backend");
    s.Option("ha_redis_expected_replicas_per_shard",
             c.redis_expected_replicas_per_shard)
        .File()
        .Cli()
        .Help(
            "Expected replica membership per Redis shard (must be > 0 for "
            "redis HA)");
    s.Option("etcd_endpoints", c.etcd_endpoints)
        .File()
        .Cli()
        .RedactUriList()
        .Help("Endpoints of ETCD server separated by semicolon");
    s.Option("etcd_max_send_message_bytes", c.etcd_max_send_message_bytes)
        .File()
        .Cli()
        .Positive()
        .Help("Maximum outgoing gRPC message size in bytes for HA etcd client");
    s.Option("cluster_id", c.cluster_id)
        .File()
        .Cli()
        .Help("Cluster ID for master service metadata/persistence");
    s.Option("pod_name", c.pod_name)
        .File()
        .Cli()
        .Env("POD_NAME")
        .Help("Pod name for K8s label-based routing");
    s.Option("pod_namespace", c.pod_namespace)
        .File()
        .Cli()
        .Env("POD_NAMESPACE")
        .Help("Pod namespace for K8s label-based routing");
}

// ---------------------------------------------------------------------------
// Domain 4: [oplog]
// ---------------------------------------------------------------------------
void DescribeOpLog(ConfigSchema& schema, MasterConfig& cfg) {
    MasterOpLogConfig& c = cfg.oplog;
    auto s = schema.SectionScope("oplog");
    s.Option("enable_oplog", c.enable_oplog)
        .File()
        .Cli()
        .Help("Enable HA metadata replication through batch-record OpLog");
    s.Custom("effective_enable_oplog").DisplayOnly().FormatWith([&cfg]() {
        return std::string(cfg.EffectiveEnableOpLog() ? "true" : "false");
    });
    s.Option("weight_management_oplog_capability_confirmed",
             c.weight_management_capability_confirmed)
        .File()
        .Cli()
        .Help(
            "Confirm every OpLog standby supports weight metadata entry "
            "types");
    s.Option("enable_oplog_snapshot", c.enable_snapshot)
        .File()
        .Cli()
        .Help("Enable standby batch OpLog snapshot production");
    s.Option("snapshot_chunk_object_count", c.snapshot_chunk_object_count)
        .File()
        .Cli()
        .Help("Maximum objects per standby batch OpLog snapshot chunk");
    s.Option("snapshot_interval_seconds", c.snapshot_interval_seconds)
        .File()
        .Cli()
        .Help("Interval between standby batch OpLog snapshots in seconds");
    s.Option("snapshot_object_store_type", c.snapshot_object_store_type)
        .File()
        .Cli()
        .Help("Batch OpLog snapshot object store type: local or s3");
    s.Option("oplog_poll_interval_ms", c.poll_interval_ms)
        .File()
        .Cli()
        .Help("Batch-record standby poll interval in milliseconds");
    s.Option("oplog_batch_max_entries", c.batch_max_entries)
        .File()
        .Cli()
        .Help("Maximum committed/reserved entries in open OpLog waiting batch");
    s.Option("oplog_standby_max_batches_per_poll",
             c.standby_max_batches_per_poll)
        .File()
        .Cli()
        .Positive()
        .Help("Maximum durable OpLog batch records fetched per standby poll");
    s.Option("batch_oplog_retry_timeout_sec", c.batch_retry_timeout_sec)
        .File()
        .Cli()
        .Help(
            "Maximum time in seconds to retry transient batch OpLog standby "
            "errors");
    s.Option("oplog_prune_chunk_batch_count", c.prune_chunk_batch_count)
        .File()
        .Cli()
        .Help("Maximum historical OpLog batches deleted per pruning request");
    s.Option("oplog_prune_max_batches_per_second",
             c.prune_max_batches_per_second)
        .File()
        .Cli()
        .Help("Maximum historical OpLog batch IDs deleted per second");
}

// ---------------------------------------------------------------------------
// Domain 5: [http_metadata]
// ---------------------------------------------------------------------------
struct MetadataCleanupSource {
    std::string url;
    const char* env_var = nullptr;
};

MetadataCleanupSource LookupMetadataServerForCleanup(
    const Environ& env, std::vector<ConfigDiagnostic>& warnings) {
    if (auto value = env.Get("MOONCAKE_TE_META_DATA_SERVER")) {
        if (!value->empty() && *value != "P2PHANDSHAKE") {
            return {*value, "MOONCAKE_TE_META_DATA_SERVER"};
        }
    }
    if (auto cfg = env.Get("MOONCAKE_CONFIG_PATH");
        cfg.has_value() && !cfg->empty()) {
        try {
            std::ifstream fin(*cfg);
            if (fin) {
                Json::CharReaderBuilder builder;
                Json::Value root;
                std::string errs;
                if (Json::parseFromStream(builder, fin, &root, &errs) &&
                    root.isMember("metadata_server") &&
                    root["metadata_server"].isString()) {
                    return {root["metadata_server"].asString(),
                            "MOONCAKE_CONFIG_PATH"};
                }
                if (!errs.empty()) {
                    ConfigWarn(warnings, "http_metadata.cleanup",
                               "Failed to parse MOONCAKE_CONFIG_PATH (" + *cfg +
                                   "): " + errs);
                }
            } else {
                ConfigWarn(warnings, "http_metadata.cleanup",
                           "Cannot open MOONCAKE_CONFIG_PATH (" + *cfg +
                               "): file does not exist or is not readable");
            }
        } catch (const std::exception& e) {
            ConfigWarn(warnings, "http_metadata.cleanup",
                       "Error reading MOONCAKE_CONFIG_PATH (" + *cfg +
                           "): " + e.what());
        }
    }
    return {};
}

void DescribeHttpMetadata(ConfigSchema& schema, MasterHttpMetadataConfig& c) {
    auto s = schema.SectionScope("http_metadata");
    s.Option("enable_http_metadata_server", c.enable_server)
        .File()
        .Cli()
        .Help("Enable co-located HTTP metadata server");
    s.Option("http_metadata_server_host", c.host)
        .File()
        .Cli()
        .Help("Host for HTTP metadata server to bind to");
    s.Option("http_metadata_server_port", c.port)
        .File()
        .Cli()
        .CliType(CliValueKind::kInt32)
        .Port()
        .Help("Port for HTTP metadata server to listen on");
    s.Option("enable_metadata_cleanup_on_timeout", c.enable_cleanup_on_timeout)
        .File()
        .Cli()
        .Help("Clean up HTTP metadata entries when client heartbeat times out");

    s.Custom("http_metadata_remote_url")
        .EnvSource("MOONCAKE_TE_META_DATA_SERVER, MOONCAKE_CONFIG_PATH")
        .Help("Derived remote HTTP metadata server URL for timeout cleanup")
        .Resolve([&c](const ConfigSourceContext& ctx, ConfigOriginMap& origins,
                      std::vector<ConfigDiagnostic>& warnings)
                     -> tl::expected<void, ConfigDiagnostic> {
            if (!c.enable_cleanup_on_timeout || c.enable_server) return {};
            const Environ& env =
                ctx.env != nullptr ? *ctx.env : Environ::Process();
            auto derived = LookupMetadataServerForCleanup(env, warnings);
            if (derived.url.rfind("http://", 0) == 0 ||
                derived.url.rfind("https://", 0) == 0) {
                c.remote_url = std::move(derived.url);
                SetConfigOrigin(
                    origins, "http_metadata_remote_url", ConfigOrigin::kEnv,
                    derived.env_var != nullptr ? derived.env_var : "");
            } else {
                ConfigWarn(
                    warnings, "enable_metadata_cleanup_on_timeout",
                    "enable_metadata_cleanup_on_timeout is set to true but "
                    "enable_http_metadata_server is false and no HTTP metadata "
                    "server address could be derived from the cluster config "
                    "(set MOONCAKE_TE_META_DATA_SERVER=http://host:port/"
                    "metadata or MOONCAKE_CONFIG_PATH). Disabling metadata "
                    "cleanup on timeout.");
                c.enable_cleanup_on_timeout = false;
                SetConfigOrigin(origins, "enable_metadata_cleanup_on_timeout",
                                ConfigOrigin::kNormalized,
                                "no_metadata_server");
            }
            return {};
        })
        .FormatWith(
            [&c]() { return RedactSingleUriCredentials(c.remote_url); });

    s.Custom("http_metadata_prefix")
        .EnvSource(
            MasterMetadataEnvironmentVariables::MC_METADATA_CLUSTER_ID.name)
        .Help("Key prefix for HTTP metadata entries")
        .Resolve([&c](const ConfigSourceContext& ctx, ConfigOriginMap& origins,
                      std::vector<ConfigDiagnostic>&)
                     -> tl::expected<void, ConfigDiagnostic> {
            const Environ& env =
                ctx.env != nullptr ? *ctx.env : Environ::Process();
            const auto meta_cfg = MasterMetadataConfig::FromEnvironment(env);
            c.prefix = meta_cfg.HttpMetadataPrefix();
            if (!meta_cfg.cluster_id.empty()) {
                SetConfigOrigin(
                    origins, "http_metadata_prefix", ConfigOrigin::kEnv,
                    MasterMetadataEnvironmentVariables::MC_METADATA_CLUSTER_ID
                        .name);
            }
            return {};
        })
        .FormatWith([&c]() { return c.prefix; });
}

// ---------------------------------------------------------------------------
// Domain 6: [client_and_lease]
// ---------------------------------------------------------------------------
void DescribeLease(ConfigSchema& schema, MasterLeaseConfig& c) {
    auto s = schema.SectionScope("client_and_lease");

    auto read_opt_i64 = [](const DefaultConfig* file, const std::string& key)
        -> tl::expected<std::optional<int64_t>, ConfigDiagnostic> {
        int64_t v = 0;
        auto r = config_detail::ReadFileInt64(file, key, v);
        if (!r) return tl::make_unexpected(r.error());
        return *r ? std::optional<int64_t>{v} : std::nullopt;
    };

    s.Option("client_active_ttl_sec", c.client_active_ttl_sec)
        .File()
        .LegacyFile("client_live_ttl_sec")
        .Cli()
        .LegacyCli("client_ttl")
        .CustomResolve([&c, read_opt_i64](
                           const ConfigSourceContext& ctx,
                           ConfigOriginMap& origins,
                           std::vector<ConfigDiagnostic>& warnings)
                           -> tl::expected<void, ConfigDiagnostic> {
            auto fa = read_opt_i64(ctx.file, "client_active_ttl_sec");
            if (!fa) return tl::make_unexpected(fa.error());
            auto fl = read_opt_i64(ctx.file, "client_live_ttl_sec");
            if (!fl) return tl::make_unexpected(fl.error());
            auto fs = read_opt_i64(ctx.file, "client_suspicion_ttl_sec");
            if (!fs) return tl::make_unexpected(fs.error());

            ClientLivenessConfigSource cli_src;
            if (ctx.cli != nullptr) {
                auto ca = ctx.cli->GetAs<int64_t>("client_active_ttl_sec",
                                                  "client_active_ttl_sec");
                if (!ca) return tl::make_unexpected(ca.error());
                auto cl = ctx.cli->GetAs<int64_t>("client_ttl", "client_ttl");
                if (!cl) return tl::make_unexpected(cl.error());
                auto cs = ctx.cli->GetAs<int64_t>("client_suspicion_ttl_sec",
                                                  "client_suspicion_ttl_sec");
                if (!cs) return tl::make_unexpected(cs.error());
                cli_src = {*ca, *cl, *cs};
            }
            const ClientLivenessConfigSource file_src{*fa, *fl, *fs};
            try {
                const auto liveness = ResolveClientLivenessConfig(
                    file_src, cli_src, DEFAULT_CLIENT_LIVE_TTL_SEC,
                    DEFAULT_CLIENT_SUSPICION_TTL_SEC);
                if (liveness.config_active_conflict) {
                    ConfigWarn(
                        warnings, "client_active_ttl_sec",
                        "Both client_active_ttl_sec and deprecated "
                        "client_live_ttl_sec are configured with different "
                        "values; using client_active_ttl_sec=" +
                            std::to_string(*file_src.active_ttl_sec));
                }
                if (liveness.command_line_active_conflict) {
                    ConfigWarn(
                        warnings, "client_active_ttl_sec",
                        "Both --client_active_ttl_sec and deprecated "
                        "--client_ttl are set with different values; using "
                        "--client_active_ttl_sec=" +
                            std::to_string(*cli_src.active_ttl_sec));
                }
                c.client_active_ttl_sec = liveness.active_ttl_sec;
                c.client_suspicion_ttl_sec = liveness.suspicion_ttl_sec;

                if (cli_src.active_ttl_sec.has_value()) {
                    SetConfigOrigin(origins, "client_active_ttl_sec",
                                    ConfigOrigin::kCli);
                } else if (cli_src.legacy_ttl_sec.has_value()) {
                    SetConfigOrigin(origins, "client_active_ttl_sec",
                                    ConfigOrigin::kCli, "--client_ttl");
                } else if (file_src.active_ttl_sec.has_value()) {
                    SetConfigOrigin(origins, "client_active_ttl_sec",
                                    ConfigOrigin::kFile);
                } else if (file_src.legacy_ttl_sec.has_value()) {
                    SetConfigOrigin(origins, "client_active_ttl_sec",
                                    ConfigOrigin::kFile, "client_live_ttl_sec");
                }
                const bool active_explicit =
                    cli_src.active_ttl_sec.has_value() ||
                    cli_src.legacy_ttl_sec.has_value() ||
                    file_src.active_ttl_sec.has_value() ||
                    file_src.legacy_ttl_sec.has_value();
                if (cli_src.suspicion_ttl_sec.has_value()) {
                    SetConfigOrigin(origins, "client_suspicion_ttl_sec",
                                    ConfigOrigin::kCli);
                } else if (file_src.suspicion_ttl_sec.has_value()) {
                    SetConfigOrigin(origins, "client_suspicion_ttl_sec",
                                    ConfigOrigin::kFile);
                } else if (active_explicit) {
                    SetConfigOrigin(origins, "client_suspicion_ttl_sec",
                                    ConfigOrigin::kDerived,
                                    "client_active_ttl_sec");
                }
            } catch (const std::exception& e) {
                return ConfigFail("client_liveness", e.what());
            }
            return {};
        })
        .Help(
            "Seconds a client remains active after its last liveness "
            "observation");

    s.Option("client_suspicion_ttl_sec", c.client_suspicion_ttl_sec)
        .File()
        .Cli()
        .NoAutoResolve()
        .Help("Seconds a suspected client may recover before going offline");
    s.Option("default_kv_lease_ttl", c.default_kv_lease_ttl)
        .File()
        .Cli()
        .DurationMs()
        .Help("Default lease TTL for KV objects (raw ms or ms/s/m/h suffix)");
    s.Option("default_kv_soft_pin_ttl", c.default_kv_soft_pin_ttl)
        .File()
        .Cli()
        .DurationMs()
        .Help(
            "Default soft-pin TTL for KV objects (raw ms or ms/s/m/h suffix)");
    s.Option("max_kv_soft_pin_ttl", c.max_kv_soft_pin_ttl)
        .File()
        .Cli()
        .DurationMs()
        .Help("Maximum request-level soft-pin TTL for KV objects");
    s.Option("put_start_discard_timeout_sec", c.put_start_discard_timeout_sec)
        .File()
        .Cli()
        .Help(
            "Timeout in seconds for discarding uncompleted PutStart "
            "operations");
    s.Option("put_start_release_timeout_sec", c.put_start_release_timeout_sec)
        .File()
        .Cli()
        .Help(
            "Timeout in seconds for releasing space of uncompleted PutStart "
            "operations");
}

// ---------------------------------------------------------------------------
// Domain 7: [storage_and_alloc] + [dfs]
// ---------------------------------------------------------------------------
void DescribeStorage(ConfigSchema& schema, MasterStorageConfig& c) {
    auto s = schema.SectionScope("storage_and_alloc");
    s.Enum("memory_allocator", c.memory_allocator, kAllocatorChoices)
        .File()
        .Cli()
        .Help("Memory allocator for global segments: cachelib | offset");
    s.Enum("allocation_strategy", c.allocation_strategy, kStrategyChoices)
        .File()
        .Cli()
        .Fallback(AllocationStrategyType::RANDOM)
        .Help("Segment allocation strategy");
    s.Option("enable_cxl", c.enable_cxl)
        .File()
        .Cli()
        .Help(
            "Enable CXL memory support (overrides allocator/strategy to "
            "cachelib/cxl)");
    s.Option("cxl_path", c.cxl_path)
        .File()
        .Cli()
        .Help("DAX device path for CXL memory");
    s.Option("cxl_size", c.cxl_size)
        .File()
        .Cli()
        .Help("CXL memory size in bytes");
    s.Option("root_fs_dir", c.root_fs_dir)
        .File()
        .Cli()
        .Help("Root directory for storage backend");
    s.Option("global_file_segment_size", c.global_file_segment_size)
        .File()
        .Cli()
        .Help("Size of global NFS/3FS segment in bytes");
    s.Option("enable_disk_eviction", c.enable_disk_eviction)
        .File()
        .Cli()
        .Help("Enable disk eviction feature for storage backend");
    s.Option("quota_bytes", c.quota_bytes)
        .File()
        .Cli()
        .Help(
            "Quota for storage backend in bytes (0 = default 90% of "
            "capacity)");
    s.Option("enable_multi_tenants", c.enable_multi_tenants)
        .File()
        .Cli()
        .Help("Enable strict multi-tenant namespace and quota admission");
    s.Option("tenant_quota_connector_type", c.tenant_quota_connector_type)
        .File()
        .Cli()
        .Help("Tenant quota policy connector type: file | etcd");
    s.Option("tenant_quota_connector_uri", c.tenant_quota_connector_uri)
        .File()
        .Cli()
        .RedactUriList()
        .Help("Tenant quota policy connector URI");
}

void DescribeDfs(ConfigSchema& schema, MasterStorageConfig& c) {
    auto s = schema.SectionScope("dfs");
    s.Custom("dfs_enabled")
        .EnvSource(
            "MOONCAKE_ENABLE_DFS, MOONCAKE_DFS_ENABLED, "
            "MOONCAKE_DFS_FS_ADAPTER")
        .Help("Enable distributed storage / DFS backend")
        .Resolve([&c](const ConfigSourceContext& ctx, ConfigOriginMap& origins,
                      std::vector<ConfigDiagnostic>&)
                     -> tl::expected<void, ConfigDiagnostic> {
            const Environ& env =
                ctx.env != nullptr ? *ctx.env : Environ::Process();
            c.distributed_storage =
                DistributedStorageConfig::FromEnvironment(env);
            const bool env_dfs =
                DfsEnablementConfig::FromEnvironment(env).enabled;
            c.dfs_enabled = env_dfs || c.distributed_storage.UsesKvcs();
            if (env.Get(DfsEnablementEnvironmentVariables::MOONCAKE_ENABLE_DFS
                            .name)
                    .has_value()) {
                SetConfigOrigin(
                    origins, "dfs_enabled", ConfigOrigin::kEnv,
                    DfsEnablementEnvironmentVariables::MOONCAKE_ENABLE_DFS
                        .name);
            } else if (env.Get(DfsEnablementEnvironmentVariables::
                                   MOONCAKE_DFS_ENABLED.name)
                           .has_value()) {
                SetConfigOrigin(
                    origins, "dfs_enabled", ConfigOrigin::kEnv,
                    DfsEnablementEnvironmentVariables::MOONCAKE_DFS_ENABLED
                        .name);
            } else if (c.distributed_storage.UsesKvcs()) {
                SetConfigOrigin(origins, "dfs_enabled", ConfigOrigin::kEnv,
                                DistributedStorageEnvironmentVariables::
                                    MOONCAKE_DFS_FS_ADAPTER.name);
            }
            return {};
        })
        .FormatWith(
            [&c]() { return std::string(c.dfs_enabled ? "true" : "false"); });

    s.Custom("distributed_storage")
        .EnvSource(
            "MOONCAKE_DFS_*, MOONCAKE_DISTRIBUTED_*, "
            "MOONCAKE_KVCS_EFC_CONFIG")
        .Help("Distributed storage backend parameters loaded from environment")
        .RawFormatWith([&c]() -> std::optional<std::string> {
            if (!c.dfs_enabled) return std::nullopt;
            return c.distributed_storage.FormatStr();
        });
}

// ---------------------------------------------------------------------------
// Domain 8–13: [eviction], [offload_and_promotion], [dynamic_replication],
//              [weight], [kv_events], [tasks]
// ---------------------------------------------------------------------------
void DescribeEviction(ConfigSchema& schema, MasterEvictionConfig& c) {
    auto s = schema.SectionScope("eviction");
    s.Option("allow_evict_soft_pinned_objects",
             c.allow_evict_soft_pinned_objects)
        .File()
        .Cli()
        .Help("Allow evicting soft-pinned objects during eviction");
    s.Option("kv_cache_kind_evict", c.kv_cache_kind_evict)
        .File()
        .Cli()
        .Help(
            "Per-kind KV cache eviction control, for example "
            "\"MAMBA=PROTECT,INDEXER=DEFER,SWA=DEFER\". "
            "Kinds: UNSPECIFIED, FULL, SWA, DSA, INDEXER, MLA, MAMBA, LINEAR. "
            "Controls: NORMAL, DEFER, PROTECT. Empty keeps every kind on "
            "NORMAL.");
    s.Option("eviction_ratio", c.eviction_ratio)
        .File()
        .Cli()
        .Ratio()
        .Help("Ratio of objects to evict when memory space is full");
    s.Option("eviction_high_watermark_ratio", c.eviction_high_watermark_ratio)
        .File()
        .Cli()
        .Ratio()
        .Help("High watermark ratio triggering background memory eviction");
    s.Option("tenant_eviction_high_watermark_ratio",
             c.tenant_eviction_high_watermark_ratio)
        .File()
        .Cli()
        .Ratio()
        .Help(
            "Per-tenant high watermark ratio triggering background eviction "
            "(0 disables)");
    s.Option("eviction_worker_threads", c.eviction_worker_threads)
        .File()
        .Cli()
        .Range(0u, MAX_EVICTION_WORKER_THREADS)
        .Help("Worker threads per memory eviction pass (0 = auto)");
    s.Option("nof_eviction_ratio", c.nof_eviction_ratio)
        .File()
        .Cli()
        .Ratio()
        .Help("Ratio of objects to evict when NoF SSD space is full");
    s.Option("nof_eviction_high_watermark_ratio",
             c.nof_eviction_high_watermark_ratio)
        .File()
        .Cli()
        .Ratio()
        .Help("High watermark ratio triggering NoF SSD eviction");

    auto hb_interval =
        s.Option("nof_heartbeat_interval_sec", c.nof_heartbeat_interval_sec);
    hb_interval.File().Cli().Help(
        "How often master probes each mounted NoF segment (seconds)");
    auto hb_timeout = s.Option("nof_heartbeat_probe_timeout_ms",
                               c.nof_heartbeat_probe_timeout_ms);
    hb_timeout.File().Cli().Help(
        "Timeout in milliseconds for a single NoF heartbeat probe");
    auto hb_failures = s.Option("nof_heartbeat_failures_threshold",
                                c.nof_heartbeat_failures_threshold);
    hb_failures.File().Cli().Help(
        "Consecutive NoF heartbeat failures before unmounting a segment");
#ifdef USE_NOF
    hb_interval.Positive();
    hb_timeout.Positive();
    hb_failures.Positive();
#endif
}

void DescribeOffloadAndPromotion(ConfigSchema& schema,
                                 MasterOffloadAndPromotionConfig& c) {
    auto s = schema.SectionScope("offload_and_promotion");
    s.Option("enable_offload", c.offload.enable_offload)
        .File()
        .Cli()
        .Help("Enable local disk offload");
    s.Option("offload_on_evict", c.offload.offload_on_evict)
        .File()
        .Cli()
        .Help("Defer LOCAL_DISK offload to eviction time instead of PutEnd");
    s.Option("offload_force_evict", c.offload.offload_force_evict)
        .File()
        .Cli()
        .Help("Force-evict objects exceeding offload cap without disk offload");
    s.Option("offloading_queue_limit", c.offload.offloading_queue_limit)
        .File()
        .Cli()
        .Range(size_t{1}, OffloadConfig::kMaxOffloadingQueueLimit)
        .Help("Max objects in offloading queue per local disk segment");
    s.Option("offload_cap_ratio", c.offload.offload_cap_ratio)
        .File()
        .Cli()
        .Ratio()
        .Help("Per-cycle offload cap as a fraction of offloading_queue_limit");
    s.Option("promotion_on_hit", c.promotion_on_hit)
        .File()
        .Cli()
        .Help("Promote LOCAL_DISK-only keys to MEMORY on read access");
    s.Custom("effective_promotion_on_hit").DisplayOnly().FormatWith([&c]() {
        return std::string(c.EffectivePromotionOnHit() ? "true" : "false");
    });
    s.Option("promotion_admission_threshold", c.promotion_admission_threshold)
        .File()
        .Cli()
        .Clamp(1u, 255u, "exceeds the CountMinSketch counter max (255)")
        .Help(
            "Min CountMinSketch count before promotion fires (1 disables "
            "second-touch)");
    s.Option("promotion_queue_limit", c.promotion_queue_limit)
        .File()
        .Cli()
        .Help("Max in-flight promotion tasks across all shards");
    s.Option("promotion_max_per_heartbeat", c.promotion_max_per_heartbeat)
        .File()
        .Cli()
        .ClampMin(1u)
        .Help("Max promotion tasks returned per client heartbeat");
}

void DescribeDynamicReplication(ConfigSchema& schema,
                                MasterDynamicReplicationConfig& c) {
    auto s = schema.SectionScope("dynamic_replication");
    s.Option("dynamic_replication_mode", c.mode)
        .File()
        .Cli()
        .OneOf({"off", "observe", "enforce"})
        .Help("Dynamic MEMORY replica fanout mode: off, observe, or enforce");
    s.Option("dynamic_replication_heat_window_seconds", c.heat_window_seconds)
        .File()
        .Cli()
        .ClampMin(1u)
        .Help("Heat observation window in seconds for dynamic replication");
    s.Option("dynamic_replication_admission_qps_threshold",
             c.admission_qps_threshold)
        .File()
        .Cli()
        .FinitePositive()
        .Help("Per-key access QPS threshold for dynamic replication");
    s.Option("dynamic_replication_max_memory_replicas", c.max_memory_replicas)
        .File()
        .Cli()
        .ClampMin(size_t{1})
        .Help(
            "Maximum MEMORY replicas allowed for one dynamically replicated "
            "key");
}

void DescribeWeight(ConfigSchema& schema, MasterWeightConfig& c) {
    auto s = schema.SectionScope("weight");
    s.Option("weight_migration_max_members_per_round",
             c.migration_max_members_per_round)
        .File()
        .Cli()
        .Positive()
        .Help("Maximum managed weight members migrated per revision round");
    s.Option("weight_migration_max_bytes_per_round",
             c.migration_max_bytes_per_round)
        .File()
        .Cli()
        .Positive()
        .Help(
            "Maximum managed weight logical bytes migrated per revision "
            "round");
    s.Option("weight_import_idle_timeout_ms", c.import_idle_timeout_ms)
        .File()
        .Cli()
        .Positive()
        .Help(
            "Abort managed weight imports after idle timeout in "
            "milliseconds");
}

void DescribeKvEvents(ConfigSchema& schema, MasterKvEventsConfig& c) {
    auto s = schema.SectionScope("kv_events");
    s.Option("enable_kv_events", c.enable)
        .File()
        .Cli()
        .Help("Enable RFC #1527 KV cache event publisher over ZMQ");
    s.Option("kv_events_bind_endpoint", c.bind_endpoint)
        .File()
        .Cli()
        .Help("ZMQ PUB bind endpoint for KV events, e.g. tcp://0.0.0.0:5557");
    s.Option("kv_events_backend_id", c.backend_id)
        .File()
        .Cli()
        .Help("backend_id for published KV events");
    s.Option("kv_events_model_name", c.model_name)
        .File()
        .Cli()
        .Help("Fixed model name fallback for published KV events");
    s.Option("kv_events_tenant_id", c.tenant_id)
        .File()
        .Cli()
        .Help("Default tenant_id fallback for KV events");
    s.Option("kv_events_additional_salt", c.additional_salt)
        .File()
        .Cli()
        .Hidden()
        .Help(
            "Fixed hash namespace salt for published KV events (omitted from "
            "logs)");
    s.Option("kv_events_lora_name", c.lora_name)
        .File()
        .Cli()
        .Help(
            "Fixed LoRA name for published KV events; empty means base "
            "model");
    s.Option("kv_events_block_size", c.block_size)
        .File()
        .Cli()
        .Help("Fixed KV block size for published events (0 = unknown)");
    s.Option("kv_events_dp_rank", c.dp_rank)
        .File()
        .Cli()
        .Help("Fixed data-parallel rank for published KV events");
    s.Option("kv_events_emit_legacy_compat", c.emit_legacy_compat)
        .File()
        .Cli()
        .Help("Include vLLM/SGLang-compatible type/block_hashes fields");
    s.Option("kv_events_emit_object_key", c.emit_object_key)
        .File()
        .Cli()
        .Help("Include Mooncake object_key in published KV events");
    s.Option("kv_events_queue_capacity", c.queue_capacity)
        .File()
        .Cli()
        .Help("Max pending KV events before dropping oldest (0 = unbounded)");
}

void DescribeTasks(ConfigSchema& schema, TaskManagerConfig& c) {
    auto s = schema.SectionScope("tasks");
    s.Option("max_total_finished_tasks", c.max_total_finished_tasks)
        .File()
        .Cli()
        .Help("Maximum number of finished tasks to keep in memory");
    s.Option("max_total_pending_tasks", c.max_total_pending_tasks)
        .File()
        .Cli()
        .Help("Maximum number of pending tasks to keep in memory");
    s.Option("max_total_processing_tasks", c.max_total_processing_tasks)
        .File()
        .Cli()
        .Help("Maximum number of processing tasks to keep in memory");
    s.Option("pending_task_timeout_sec", c.pending_task_timeout_sec)
        .File()
        .Cli()
        .Help("Timeout in seconds for pending tasks (0 = no timeout)");
    s.Option("processing_task_timeout_sec", c.processing_task_timeout_sec)
        .File()
        .Cli()
        .Help("Timeout in seconds for processing tasks (0 = no timeout)");
    s.Option("max_retry_attempts", c.max_retry_attempts)
        .File()
        .Cli()
        .Help("Maximum number of retry attempts for failed tasks");
}

}  // namespace

void DescribeMasterConfig(ConfigSchema& schema, MasterConfig& cfg,
                          uint32_t hardware_concurrency) {
    DescribeRpc(schema, cfg.rpc, hardware_concurrency);
    DescribeMetrics(schema, cfg.metrics);
    DescribeHa(schema, cfg.ha);
    DescribeOpLog(schema, cfg);
    DescribeHttpMetadata(schema, cfg.http_metadata);
    DescribeLease(schema, cfg.lease);
    DescribeStorage(schema, cfg.storage);
    DescribeEviction(schema, cfg.eviction);
    DescribeOffloadAndPromotion(schema, cfg.offload_and_promotion);
    DescribeDynamicReplication(schema, cfg.dynamic_replication);
    DescribeWeight(schema, cfg.weight);
    DescribeKvEvents(schema, cfg.kv_events);
    DescribeTasks(schema, cfg.tasks);
    DescribeDfs(schema, cfg.storage);
}

tl::expected<void, ConfigDiagnostic> ValidateMasterCrossFieldRules(
    const MasterConfigInput& input, MasterConfig& cfg, ConfigOriginMap& origins,
    std::vector<ConfigDiagnostic>& warnings) {
    // 1. rpc_interface overrides rpc_address.
    if (!cfg.rpc.interface_name.empty()) {
        if (!cfg.rpc.address.empty() && cfg.rpc.address != "0.0.0.0") {
            ConfigWarn(warnings, "rpc_interface",
                       "rpc_interface is set. Overriding rpc_address=" +
                           cfg.rpc.address);
        }
        const auto resolved_addr =
            input.interface_resolver
                ? input.interface_resolver(cfg.rpc.interface_name)
                : GetInterfaceIPv4Address(cfg.rpc.interface_name);
        if (!resolved_addr) {
            return ConfigFail(
                "rpc_interface",
                "Failed to resolve rpc_interface=" + cfg.rpc.interface_name +
                    ": " + resolved_addr.error());
        }
        cfg.rpc.address = resolved_addr.value();
        SetConfigOrigin(origins, "rpc_address", ConfigOrigin::kDerived,
                        "rpc_interface=" + cfg.rpc.interface_name);
    }

    // 2. Lease & PutStart cross-field ordering.
    if (cfg.lease.default_kv_soft_pin_ttl > cfg.lease.max_kv_soft_pin_ttl) {
        return ConfigFail(
            "default_kv_soft_pin_ttl",
            "Invalid soft-pin TTL configuration: default=" +
                std::to_string(cfg.lease.default_kv_soft_pin_ttl) +
                ", max=" + std::to_string(cfg.lease.max_kv_soft_pin_ttl));
    }
    if (cfg.lease.put_start_release_timeout_sec <=
        cfg.lease.put_start_discard_timeout_sec) {
        return ConfigFail(
            "put_start_release_timeout_sec",
            "put_start_release_timeout_sec=" +
                std::to_string(cfg.lease.put_start_release_timeout_sec) +
                " must be larger than put_start_discard_timeout_sec=" +
                std::to_string(cfg.lease.put_start_discard_timeout_sec));
    }

    // 3. Promotion requires offload.
    if (cfg.offload_and_promotion.promotion_on_hit &&
        !cfg.offload_and_promotion.offload.enable_offload) {
        ConfigWarn(warnings, "promotion_on_hit",
                   "promotion_on_hit=true was requested but "
                   "enable_offload=false; promotion is disabled because it "
                   "requires offload to produce LOCAL_DISK replicas. Set "
                   "enable_offload=true to use this feature.");
    }

    // 4. HA backend, connstring fallback, and OpLog / Snapshot invariants.
    if (!cfg.ha.backend_connstring.empty() && !cfg.ha.etcd_endpoints.empty() &&
        cfg.ha.backend_connstring != cfg.ha.etcd_endpoints) {
        ConfigWarn(warnings, "ha_backend_connstring",
                   "Both ha_backend_connstring and etcd_endpoints are set. "
                   "Using ha_backend_connstring=" +
                       FormatHaConnstringForLog(cfg.ha.backend_type,
                                                cfg.ha.backend_connstring) +
                       " for HA coordinator setup");
    }
    if (cfg.ha.backend_connstring.empty()) {
        std::string derived = ResolveConfiguredHABackendConnstring(
            cfg.ha.backend_type, cfg.ha.backend_connstring,
            cfg.ha.etcd_endpoints);
        if (!derived.empty()) {
            cfg.ha.backend_connstring = std::move(derived);
            SetConfigOrigin(origins, "ha_backend_connstring",
                            ConfigOrigin::kDerived, "etcd_endpoints");
        }
    }
    if (cfg.ha.enable_ha) {
        if (!ha::ParseHABackendType(cfg.ha.backend_type).has_value()) {
            return ConfigFail(
                "ha_backend_type",
                "Invalid ha_backend_type: " + cfg.ha.backend_type +
                    ", must be 'etcd', 'redis', or 'k8s'");
        }
        if (cfg.ha.backend_type == "redis" &&
            cfg.ha.redis_expected_replicas_per_shard == 0) {
            return ConfigFail("ha_redis_expected_replicas_per_shard",
                              "ha_redis_expected_replicas_per_shard must be "
                              "positive");
        }
        if (cfg.ha.backend_connstring.empty()) {
            return ConfigFail(
                "ha_backend_connstring",
                "HA backend connection string must be set when enable_ha is "
                "true, backend_type=" +
                    cfg.ha.backend_type +
                    ". Only backend_type=etcd may fall back to etcd_endpoints");
        }
    } else if (!cfg.ha.backend_connstring.empty() ||
               !cfg.ha.etcd_endpoints.empty()) {
        ConfigWarn(warnings, "ha_backend_connstring",
                   "HA backend connection string is set but will not be used "
                   "in non-HA mode");
    }
    if (cfg.oplog.enable_oplog && !cfg.ha.enable_ha) {
        return ConfigFail("enable_oplog",
                          "enable_oplog requires enable_ha=true");
    }
    if (cfg.oplog.enable_oplog &&
        !ha::HaBackendSupportsOpLog(cfg.ha.backend_type)) {
        return ConfigFail("enable_oplog",
                          "enable_oplog requires ha_backend_type=etcd or "
                          "redis");
    }
    if (auto err = ValidateBatchOpLogSnapshotConfig(cfg)) {
        return ConfigFail("enable_oplog_snapshot", *err);
    }

    // 5. Multi-tenant quota connector invariants.
    if (cfg.storage.enable_multi_tenants) {
        if (cfg.storage.tenant_quota_connector_type != "file" &&
            cfg.storage.tenant_quota_connector_type != "etcd") {
            return ConfigFail("tenant_quota_connector_type",
                              "unsupported tenant quota connector type '" +
                                  cfg.storage.tenant_quota_connector_type +
                                  "'");
        }
        if (cfg.storage.tenant_quota_connector_uri.empty()) {
            return ConfigFail("tenant_quota_connector_uri",
                              "tenant quota " +
                                  cfg.storage.tenant_quota_connector_type +
                                  " connector requires a non-empty uri");
        }
        if (cfg.storage.tenant_quota_connector_type == "etcd" &&
            !IsValidTenantQuotaEtcdClusterId(cfg.ha.cluster_id)) {
            return ConfigFail("cluster_id",
                              "invalid tenant quota etcd cluster_id '" +
                                  cfg.ha.cluster_id + "'");
        }
    }

    // 6. CXL overrides allocator and strategy in-place.
    if (cfg.storage.enable_cxl) {
        if (cfg.storage.memory_allocator != BufferAllocatorType::CACHELIB) {
            ConfigWarn(
                warnings, "memory_allocator",
                std::string("enable_cxl=true overrides memory_allocator=") +
                    AllocatorName(cfg.storage.memory_allocator) +
                    " with cachelib");
            cfg.storage.memory_allocator = BufferAllocatorType::CACHELIB;
            SetConfigOrigin(origins, "memory_allocator",
                            ConfigOrigin::kNormalized, "enable_cxl");
        }
        if (cfg.storage.allocation_strategy != AllocationStrategyType::CXL) {
            ConfigWarn(
                warnings, "allocation_strategy",
                std::string("enable_cxl=true overrides allocation_strategy=") +
                    StrategyName(cfg.storage.allocation_strategy) +
                    " with cxl");
            cfg.storage.allocation_strategy = AllocationStrategyType::CXL;
            SetConfigOrigin(origins, "allocation_strategy",
                            ConfigOrigin::kNormalized, "enable_cxl");
        }
    }

    // 7. DFS / distributed storage compatibility.
    if (cfg.storage.dfs_enabled) {
        const bool effective_oplog = cfg.EffectiveEnableOpLog();
        if (!cfg.storage.distributed_storage.Validate()) {
            if (effective_oplog) {
                return ConfigFail(
                    "dfs",
                    "Invalid distributed storage config in recovery mode: {" +
                        cfg.storage.distributed_storage.FormatStr() + "}");
            }
            ConfigWarn(warnings, "dfs",
                       "Invalid distributed storage config: {" +
                           cfg.storage.distributed_storage.FormatStr() +
                           "}; disabling DFS");
            cfg.storage.dfs_enabled = false;
            SetConfigOrigin(origins, "dfs_enabled", ConfigOrigin::kNormalized,
                            "disabled_invalid");
        } else if (!cfg.storage.distributed_storage.single_tenant) {
            if (effective_oplog) {
                return ConfigFail("dfs",
                                  "Distributed storage recovery requires "
                                  "single-tenant mode");
            }
            ConfigWarn(warnings, "dfs",
                       "Currently, DFS backend is not supported in "
                       "multi-tenant mode; disabling DFS");
            cfg.storage.dfs_enabled = false;
            SetConfigOrigin(origins, "dfs_enabled", ConfigOrigin::kNormalized,
                            "disabled_multi_tenant");
        } else if (effective_oplog &&
                   !cfg.storage.distributed_storage.UsesKvcs()) {
            return ConfigFail("dfs",
                              "Filesystem DFS is incompatible with "
                              "snapshot/oplog recovery");
        }
    }

    return {};
}

}  // namespace mooncake::master_config_internal
