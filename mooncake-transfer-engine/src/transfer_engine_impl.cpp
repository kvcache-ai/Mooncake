// Copyright 2024 KVCache.AI
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "transfer_engine_impl.h"

#include <algorithm>
#include <cctype>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <limits>
#include <netdb.h>
#include <set>
#include <string>
#include <sys/resource.h>
#include <unistd.h>
#ifdef WITH_METRICS
#include <iomanip>
#include <sstream>
#include "transfer_engine_metrics.h"
#endif

#include "transfer_metadata_plugin.h"
#include "common.h"
#include "error.h"
#include "transport/transport.h"
#include "transport/rdma_twosided/rdma_twosided_transport.h"
#include "transport/shm_transport/shm_transport.h"
#if defined(USE_HYLINK) && defined(ENABLE_MULTI_PROTOCOL)
#include "transport/rdma_transport/rdma_transport.h"
#endif
#ifdef USE_BAREX
#include "transport/barex_transport/barex_transport.h"
#endif

namespace mooncake {

TransferEngineConfig TransferEngineConfig::FromEnvironment() {
    const GlobalConfig& global = globalConfig();
    TransferEngineConfig config;
    config.rdma_notify_enabled = global.rdma_notify_enabled;
    config.rdma_notify_recv_count = global.rdma_notify_recv_count;
    config.rdma_notify_buffer_size = global.rdma_notify_buffer_size;
    config.rdma_notify_max_pending_sends = global.rdma_notify_max_pending_sends;
    config.rdma_notify_oob_fallback = global.rdma_notify_oob_fallback;
    config.rdma_notify_connect_timeout_ms =
        global.rdma_notify_connect_timeout_ms;
    return config;
}

namespace {
struct RpcSocketGuard {
    explicit RpcSocketGuard(int& fd) : fd(fd) {}
    RpcSocketGuard(const RpcSocketGuard&) = delete;
    RpcSocketGuard& operator=(const RpcSocketGuard&) = delete;

    int& fd;
    ~RpcSocketGuard() {
        if (fd >= 0) close(fd);
    }
};

bool overlapWithRegion(uintptr_t addr, uint64_t length, void* region_addr,
                       uint64_t region_length) {
    return overlap(reinterpret_cast<void*>(addr), length, region_addr,
                   region_length);
}

Transport* tryInstallShmTransport(MultiTransport* multi_transports,
                                  std::shared_ptr<Topology> topology) {
    if (!multi_transports) return nullptr;
    if (Transport* existing = multi_transports->getTransport("shm")) {
        return existing;
    }
    return multi_transports->installTransport("shm", topology);
}

int maybeInstallShmTransport(MultiTransport* multi_transports,
                             std::shared_ptr<Topology> topology) {
#ifdef ENABLE_MULTI_PROTOCOL
    if (!multi_transports || !envFlagEnabled("MC_FORCE_SHM")) return 0;
    Transport* shm = tryInstallShmTransport(multi_transports, topology);
    if (!shm) {
        LOG(WARNING) << "MC_FORCE_SHM is set but failed to install SHM "
                        "transport; continuing without it";
        return 0;
    }
    LOG(INFO) << "SHM transport installed for same-host DRAM copies";
    return 0;
#else
    (void)multi_transports;
    (void)topology;
    return 0;
#endif
}
}  // namespace

static bool setFilesLimit() {
    struct rlimit filesLimit;
    if (getrlimit(RLIMIT_NOFILE, &filesLimit) != 0) {
        LOG(ERROR) << "getrlimit failed: " << strerror(errno);
        return false;
    }
    rlim_t target_limit = filesLimit.rlim_max;
    // Skip if already sufficient
    if (filesLimit.rlim_cur >= target_limit) {
        return true;
    }
    filesLimit.rlim_cur = target_limit;
    if (setrlimit(RLIMIT_NOFILE, &filesLimit) != 0) {
        LOG(ERROR) << "setrlimit failed: " << strerror(errno);
        return false;
    }
    return true;
}

static std::string loadTopologyJsonFile(const std::string& path) {
    std::ifstream file(path);
    if (!file.is_open()) {
        return "";
    }
    std::stringstream buffer;
    buffer << file.rdbuf();
    std::string content = buffer.str();
    file.close();
    return content;
}

std::shared_ptr<const TransferEngineConfig> TransferEngineImpl::legacyConfig(
    bool auto_discover, const std::vector<std::string>& filter) {
    TransferEngineConfig config;
    config.auto_discover = {.enabled = auto_discover, .protocol = ""};
    config.whitelist_filters = filter;
    return std::make_shared<const TransferEngineConfig>(std::move(config));
}

TransferEngineConfig TransferEngineImpl::configForInit() const {
    TransferEngineConfig config = *pending_;
    if (settings_from_environment_) {
        TransferEngineConfig env = TransferEngineConfig::FromEnvironment();
        env.auto_discover = std::move(config.auto_discover);
        env.whitelist_filters = std::move(config.whitelist_filters);
        config = std::move(env);
    }
    if (rdma_notify_enabled_)
        config.rdma_notify_enabled = *rdma_notify_enabled_;
#ifdef USE_UBSHMEM
    // init() installs the ubshmem transport instead of discovering devices.
    config.auto_discover.enabled = false;
#endif
    return config;
}

namespace {

// The four notification sizes must lie in the ranges TransferEngineConfig
// defines, the same as for the MC_RDMA_NOTIFY_* environment variables: the
// RDMA transports narrow the queue depths to uint32_t and size the send
// buffers from them. Logs the first value outside its range.
template <typename T>
bool notifySettingInRange(const char* name, T value, T min_value, T max_value) {
    if (value >= min_value && value <= max_value) return true;
    LOG(ERROR) << "TransferEngineConfig::" << name << " = " << value
               << " is outside the allowed range [" << min_value << ", "
               << max_value << "]";
    return false;
}

int checkNotifySettings(const TransferEngineConfig& config) {
    using C = TransferEngineConfig;
    const bool valid =
        notifySettingInRange(
            "rdma_notify_recv_count", config.rdma_notify_recv_count,
            C::kMinRdmaNotifyRecvCount, C::kMaxRdmaNotifyRecvCount) &&
        notifySettingInRange(
            "rdma_notify_buffer_size", config.rdma_notify_buffer_size,
            C::kMinRdmaNotifyBufferSize, C::kMaxRdmaNotifyBufferSize) &&
        notifySettingInRange("rdma_notify_max_pending_sends",
                             config.rdma_notify_max_pending_sends,
                             C::kMinRdmaNotifyMaxPendingSends,
                             C::kMaxRdmaNotifyMaxPendingSends) &&
        notifySettingInRange("rdma_notify_connect_timeout_ms",
                             config.rdma_notify_connect_timeout_ms,
                             C::kMinRdmaNotifyConnectTimeoutMs,
                             C::kMaxRdmaNotifyConnectTimeoutMs);
    return valid ? 0 : ERR_INVALID_ARGUMENT;
}

}  // namespace

int TransferEngineImpl::init(const std::string& metadata_conn_string,
                             const std::string& local_server_name,
                             const std::string& ip_or_host_name,
                             uint64_t rpc_port) {
    // Fix the engine's configuration first (#6048): initWithConfig() takes
    // auto-discovery, the protocol hint and the whitelist from this object,
    // and the transports get the same one. An engine from a constructor that
    // takes no TransferEngineConfig reads globalConfig() here only through
    // TransferEngineConfig::FromEnvironment(), whose fields no code outside
    // tests changes once globalConfig() is loaded (unlike the device limits
    // another engine lowers when it opens an RDMA device). If init() fails,
    // by an exception as well, the configuration is dropped again, so
    // config() and a retry see what the setters changed in between.
    // Notification sizes outside the ranges of TransferEngineConfig fail
    // init() with ERR_INVALID_ARGUMENT before anything is fixed.
    TransferEngineConfig to_freeze = configForInit();
    const int invalid = checkNotifySettings(to_freeze);
    if (invalid != 0) return invalid;
    frozen_ =
        std::make_shared<const TransferEngineConfig>(std::move(to_freeze));
    struct ClearOnFailure {
        std::shared_ptr<const TransferEngineConfig>& frozen;
        bool succeeded = false;
        ~ClearOnFailure() {
            if (!succeeded) frozen.reset();
        }
    } clear_on_failure{frozen_};
    const int ret =
        initWithConfig(frozen_, metadata_conn_string, local_server_name,
                       ip_or_host_name, rpc_port);
    clear_on_failure.succeeded = ret == 0;
    return ret;
}

int TransferEngineImpl::initWithConfig(
    std::shared_ptr<const TransferEngineConfig> config,
    const std::string& metadata_conn_string,
    const std::string& local_server_name, const std::string& ip_or_host_name,
    uint64_t rpc_port) {
    rpc_meta_entry_conflict_ = false;
    TransferMetadata::RpcMetaDesc desc;
    RpcSocketGuard rpc_socket_guard{desc.sockfd};
    std::string rpc_binding_method;

    if (!setFilesLimit()) {
        LOG(WARNING) << "Failed to set file descriptor limit. Continuing "
                        "initialization, but this may cause issues if too many "
                        "files are opened.";
    }
    // Set resources to the maximum value
#ifdef USE_BAREX
    const char* use_barex_env = std::getenv("USE_BAREX");
    if (use_barex_env) {
        int val = atoi(use_barex_env);
        if (val != 0) {
            use_barex_ = true;
        }
    }
#endif

#if defined(USE_ASCEND) || defined(USE_ASCEND_DIRECT)
    // Ascend builds also accept the legacy `ip:port:npu_x` local_server_name
    // form. The NPU id is only informational now (the Ascend Direct transport
    // selects devices through ACL/adxl); the segment name stored in the
    // metadata stays in the `ip:port` form.
    int devicePhyId = -1;
    auto [host_name, port] =
        parseHostNameWithPortAscend(local_server_name, &devicePhyId);
    LOG(INFO) << "Transfer Engine parseHostNameWithPortAscend. server_name: "
              << host_name << " port: " << port
              << " devicePhyId: " << devicePhyId;
    local_server_name_ = host_name + ":" + std::to_string(port);
#else
    auto [host_name, port] = parseHostNameWithPort(local_server_name);
    LOG(INFO) << "Transfer Engine parseHostNameWithPort. server_name: "
              << host_name << " port: " << port;
    local_server_name_ = local_server_name;
#endif

    if (getenv("MC_LEGACY_RPC_PORT_BINDING") ||
        metadata_conn_string == P2PHANDSHAKE) {
        rpc_binding_method = "legacy/P2P";
        desc.ip_or_host_name = host_name;
        // Record a resolvable IP rather than the local hostname: peers cannot
        // look up a name like a K8s pod id, and BarexTransport's TCP connector
        // only accepts numeric addresses. Only barex needs this, so every other
        // transport keeps publishing the name the caller supplied.
        if (use_barex_) {
            struct in_addr tmp_addr;
            struct in6_addr tmp_addr6;
            bool is_ip =
                inet_pton(AF_INET, host_name.c_str(), &tmp_addr) == 1 ||
                inet_pton(AF_INET6, host_name.c_str(), &tmp_addr6) == 1;
            if (!is_ip) {
                struct addrinfo hints, *res = nullptr;
                memset(&hints, 0, sizeof(hints));
                hints.ai_family = AF_UNSPEC;
                hints.ai_socktype = SOCK_STREAM;
                bool resolved = false;
                if (getaddrinfo(host_name.c_str(), nullptr, &hints, &res) ==
                        0 &&
                    res) {
                    // Prefer IPv4, then fall back to IPv6.
                    const struct addrinfo* pick = nullptr;
                    for (auto* p = res; p && !pick; p = p->ai_next)
                        if (p->ai_family == AF_INET) pick = p;
                    for (auto* p = res; p && !pick; p = p->ai_next)
                        if (p->ai_family == AF_INET6) pick = p;
                    char ipstr[INET6_ADDRSTRLEN];
                    if (pick) {
                        const void* src =
                            pick->ai_family == AF_INET
                                ? (const void*)&(
                                      (struct sockaddr_in*)pick->ai_addr)
                                      ->sin_addr
                                : (const void*)&(
                                      (struct sockaddr_in6*)pick->ai_addr)
                                      ->sin6_addr;
                        if (inet_ntop(pick->ai_family, src, ipstr,
                                      sizeof(ipstr))) {
                            desc.ip_or_host_name = ipstr;
                            resolved = true;
                        }
                    }
                    freeaddrinfo(res);
                }
                if (resolved) {
                    LOG(INFO) << "Resolved hostname " << host_name << " to IP "
                              << desc.ip_or_host_name;
                } else {
                    auto ip_list = findLocalIpAddresses();
                    if (!ip_list.empty()) {
                        desc.ip_or_host_name = ip_list[0];
                        LOG(INFO)
                            << "Cannot resolve hostname " << host_name
                            << ", using local IP " << desc.ip_or_host_name;
                    } else {
                        LOG(WARNING) << "Cannot resolve hostname " << host_name
                                     << " and no local IP found";
                    }
                }
            }
        }
        desc.rpc_port = port;
        desc.sockfd = -1;
        if (metadata_conn_string == P2PHANDSHAKE) {
            rpc_binding_method = "P2P handshake";
            desc.rpc_port = findAvailableTcpPort(desc.sockfd);
            if (desc.rpc_port == 0) {
                LOG(ERROR) << "P2P: No valid port found for local TCP service.";
                return -1;
            }
            local_server_name_ = maybeWrapIpV6(desc.ip_or_host_name) + ":" +
                                 std::to_string(desc.rpc_port);
        }
    } else {
        rpc_binding_method = "new RPC mapping";
        (void)(ip_or_host_name);
        auto* ip_address = getenv("MC_TCP_BIND_ADDRESS");
        if (ip_address)
            desc.ip_or_host_name = ip_address;
        else {
            auto ip_list = findLocalIpAddresses();
            if (ip_list.empty()) {
                LOG(ERROR) << "not valid LAN address found";
                return -1;
            } else {
                desc.ip_or_host_name = ip_list[0];
            }
        }

        // In the new rpc port mapping, it is randomly selected to prevent
        // port conflict
        (void)(rpc_port);
        desc.rpc_port = findAvailableTcpPort(desc.sockfd);
        if (desc.rpc_port == 0) {
            LOG(ERROR) << "not valid port for serving local TCP service";
            return -1;
        }
    }

#ifdef USE_BAREX
    if (use_barex_) {
        // Allocate Barex listener port across both legacy/P2P and default
        // new RPC mapping paths. Running after desc.rpc_port reservation
        // avoids colliding with desc.rpc_port whenever desc.sockfd is held.
        // The probe socket stays bound so the port cannot be taken while the
        // RDMA resources are being set up: BarexTransport releases it just
        // before XListener binds that port, and TmpFdGuard below releases it
        // on every failure exit from init().
        desc.tmp_sockfd = -1;
        desc.barex_port = findAvailableTcpPort(desc.tmp_sockfd, true);
        if (desc.barex_port == 0) {
            LOG(ERROR) << "Barex: No valid port found for local barex service.";
            return -1;
        }
    }
#endif

    LOG(INFO) << "Transfer Engine RPC using " << rpc_binding_method
              << ", listening on " << desc.ip_or_host_name << ":"
              << desc.rpc_port
#ifdef USE_BAREX
              << (use_barex_
                      ? ", barex use port:" + std::to_string(desc.barex_port)
                      : "")
#endif
              << "";

    metadata_ = std::make_shared<TransferMetadata>(metadata_conn_string);
    // init() has many failure exits, and barex may never start at all, so
    // release the reserved port on every path out of here. When barex does
    // start, startHandshakeDaemon() has already closed the fd before binding
    // it, and closeTmpFd() is idempotent, so this is then a no-op.
    struct TmpFdGuard {
        std::shared_ptr<TransferMetadata> metadata;
        ~TmpFdGuard() { metadata->closeTmpFd(); }
    } tmp_fd_guard{metadata_};
    multi_transports_ =
        std::make_unique<MultiTransport>(metadata_, local_server_name_, config);
    int ret = metadata_->addRpcMetaEntry(local_server_name_, desc);
    if (ret) {
        rpc_meta_entry_conflict_ = ret == ERR_RPC_META_CONFLICT;
        return ret;
    }

    // Universal TCP force mechanism: if MC_FORCE_TCP is set, skip all other
    // transport installation logic and use TCP transport only. This allows
    // running metadata-only instances without requiring specialized hardware
    // (e.g., NPU for Ascend Direct, RDMA HCAs, etc.).
    if (getenv("MC_FORCE_TCP")) {
#ifdef USE_TCP
        Transport* tcp_transport =
            multi_transports_->installTransport("tcp", nullptr);
        if (!tcp_transport) {
            LOG(ERROR)
                << "MC_FORCE_TCP is set but failed to install TCP transport";
            return -1;
        }
        LOG(INFO) << "MC_FORCE_TCP is set, using TCP transport only";
        return 0;
#else
        LOG(ERROR) << "MC_FORCE_TCP is set but USE_TCP is not compiled in";
        return -1;
#endif
    }

    // MC_FORCE_SHM:
    // - Without ENABLE_MULTI_PROTOCOL: SHM-only (skip RDMA/TCP), like
    //   MC_FORCE_TCP.
    // - With ENABLE_MULTI_PROTOCOL: fall through so auto-discover still
    //   installs RDMA/TCP, then maybeInstallShmTransport appends SHM.
#ifndef ENABLE_MULTI_PROTOCOL
    if (envFlagEnabled("MC_FORCE_SHM")) {
        Transport* shm_transport =
            tryInstallShmTransport(multi_transports_.get(), local_topology_);
        if (!shm_transport) {
            LOG(ERROR)
                << "MC_FORCE_SHM is set but failed to install SHM transport";
            return -1;
        }
        LOG(INFO) << "MC_FORCE_SHM is set, using SHM transport only";
        return 0;
    }
#endif

#if defined(USE_ASCEND) || defined(USE_ASCEND_DIRECT)
    if (shouldInstallAscendTransport(config->auto_discover.protocol)) {
        Transport* ascend_transport =
            multi_transports_->installTransport("ascend", local_topology_);
        if (!ascend_transport) {
            LOG(ERROR) << "Failed to install Ascend transport";
            return -1;
        }
        maybeInstallShmTransport(multi_transports_.get(), local_topology_);
        return 0;
    }
    // The hint asked for a host transport. Discovery installs it below when
    // enabled; with discovery off the caller installs it explicitly, the way
    // Store and the Python binding do.
    LOG(INFO) << "protocol=" << config->auto_discover.protocol
              << ", skipping Ascend Direct for the host transports";
#endif

#ifdef USE_UBSHMEM
    Transport* ubshmem_transport =
        multi_transports_->installTransport("ubshmem", local_topology_);
    if (!ubshmem_transport) {
        LOG(ERROR) << "Failed to install UBShmem transport";
        return -1;
    }
    // Auto-discovery stays off: configForInit() turns it off in this build.
#endif

#if defined(USE_CXL) && !defined(USE_ASCEND_HETEROGENEOUS)
    if (std::getenv("MC_CXL_DEV_PATH") != nullptr) {
        Transport* cxl_transport =
            multi_transports_->installTransport("cxl", local_topology_);
        if (!cxl_transport) {
            LOG(ERROR) << "Failed to install CXL transport";
            return -1;
        }
    }
#endif

    if (config->auto_discover.enabled) {
        LOG(INFO) << "Auto-discovering topology...";
        // RDMA discovery drops EFA NICs (they expose SRD only, not the RC QPs
        // the RDMA transport needs), but EFA discovery must keep them.
        const bool use_efa = autoDiscoverUsesEfa(config->auto_discover);
        if (getenv("MC_CUSTOM_TOPO_JSON")) {
            auto path = getenv("MC_CUSTOM_TOPO_JSON");
            LOG(INFO) << "Using custom topology from: " << path;
            auto topo_json = loadTopologyJsonFile(path);
            if (!topo_json.empty()) {
                ret = local_topology_->parse(topo_json,
                                             config->whitelist_filters);
                if (ret == 0 && !config->whitelist_filters.empty() &&
                    local_topology_->getHcaList().empty()) {
                    std::string names;
                    for (const auto& name : config->whitelist_filters)
                        names += (names.empty() ? "" : ",") + name;
                    LOG(ERROR) << "No HCA in " << path
                               << " matches device filter [" << names << "]";
                    return ERR_DEVICE_NOT_FOUND;
                }
            } else {
                LOG(WARNING) << "Failed to load custom topology from " << path
                             << ", falling back to auto-detect.";
                local_topology_->discover(config->whitelist_filters,
                                          /*exclude_efa=*/!use_efa);
            }
        } else {
            local_topology_->discover(config->whitelist_filters,
                                      /*exclude_efa=*/!use_efa);
        }
        LOG(INFO) << "Topology discovery complete. Found "
                  << local_topology_->getHcaList().size() << " HCAs.";

#ifdef USE_EFA
        // Install EFA before the per-build transport selection below. The
        // NVLink/MNNVL branch never installs EFA, so builds that combine
        // USE_EFA with it (the default CUDA wheels) would otherwise fall back
        // to TCP, or to RDMA on the host's non-EFA NICs.
        if (use_efa) {
            Transport* efa_transport =
                multi_transports_->installTransport("efa", local_topology_);
            if (!efa_transport) {
                LOG(ERROR) << "Failed to install EFA transport";
                return -1;
            }
            LOG(INFO) << "installTransport, type=efa";
            maybeInstallShmTransport(multi_transports_.get(), local_topology_);
            return 0;
        }
#endif

#ifdef USE_UB
        Transport* ub_transport =
            multi_transports_->installTransport("ub", local_topology_);
        if (!ub_transport) {
            LOG(ERROR) << "Failed to install ub transport";
            return -1;
        }
#endif

#ifdef USE_ASCEND_HETEROGENEOUS
        Transport* ascend_transport =
            multi_transports_->installTransport("ascend", local_topology_);
        if (!ascend_transport) {
            LOG(ERROR) << "Failed to install Ascend transport";
            return -1;
        }
#elif defined(USE_MACA)

        if (globalConfig().maca_host_transport) {
            if ((local_topology_->getHcaList().size() > 0 &&
                 !getenv("MC_FORCE_TCP")) ||
                getenv("MC_FORCE_HCA")) {
                Transport* t = multi_transports_->installTransport(
                    "rdma", local_topology_);
                if (!t) {
                    LOG(ERROR) << "Failed to install RDMA transport for MACA";
                    return -1;
                }
                LOG(INFO) << "Using RDMA host transport for MACA";
            } else {
#ifdef USE_TCP
                Transport* t =
                    multi_transports_->installTransport("tcp", nullptr);
                if (!t) {
                    LOG(ERROR) << "Failed to install TCP transport for MACA";
                    return -1;
                }
                LOG(INFO) << "Using TCP host transport for MACA";
#else
                LOG(ERROR)
                    << "MC_MACA_HOST_TRANSPORT requires RDMA HCAs or USE_TCP";
                return -1;
#endif
            }
        } else {
            Transport* t = multi_transports_->installTransport("maca", nullptr);
            if (!t) {
                LOG(ERROR) << "Failed to install MACA transport";
                return -1;
            }
            LOG(INFO) << "Using MACA transport";
        }

#elif defined(USE_MNNVL) || defined(USE_INTRA_NVLINK) || defined(USE_MUSA)

        const char* force_mnnvl = getenv("MC_FORCE_MNNVL");
        const char* intra_env = getenv("MC_INTRANODE_NVLINK");
#ifdef USE_MUSA
        const char* gpu_p2p_protocol = "musa";
        const char* gpu_p2p_name = "MUSA";
        const bool force_gpu_p2p = force_mnnvl || getenv("MC_FORCE_MUSA");
#else
        const char* gpu_p2p_protocol = "nvlink";
        const char* gpu_p2p_name = "NVLink";
        const bool force_gpu_p2p = force_mnnvl;
#endif
        // The cross-node GPU P2P transport is only constructible when its own
        // build flag is set, so a build that enables USE_INTRA_NVLINK alone
        // must keep the RDMA/TCP fallback instead of requesting a protocol
        // MultiTransport cannot create.
#if defined(USE_MNNVL) || defined(USE_MUSA)
        constexpr bool kGpuP2PCompiled = true;
#else
        constexpr bool kGpuP2PCompiled = false;
#endif
        const bool no_hca = local_topology_->getHcaList().empty();
        // MC_FORCE_HCA keeps the same meaning as on the non-NVLink path:
        // install RDMA even when topology discovery found no HCA.
        const bool force_hca = getenv("MC_FORCE_HCA") != nullptr;
        if (force_gpu_p2p && !kGpuP2PCompiled) {
            LOG(WARNING) << gpu_p2p_name
                         << " transport was requested but is not compiled in, "
                            "falling back to RDMA/TCP";
        }
        // Explicit env var overrides take priority over HCA auto-detection
        if (intra_env) {
            Transport* t =
                multi_transports_->installTransport("nvlink_intra", nullptr);
            if (!t) {
                LOG(ERROR) << "Failed to install Intra-Node NVLink transport";
                return -1;
            }
            LOG(INFO) << "Using Intra-Node NVLink transport "
                         "(MC_INTRANODE_NVLINK set)";
        } else if (kGpuP2PCompiled &&
                   (force_gpu_p2p || (no_hca && !force_hca))) {
            // MC_FORCE_HCA suppresses automatic no-HCA fallback, but keeps
            // explicitly requested GPU P2P transport precedence unchanged.
            Transport* t =
                multi_transports_->installTransport(gpu_p2p_protocol, nullptr);
            if (!t) {
                LOG(ERROR) << "Failed to install " << gpu_p2p_name
                           << " transport";
                return -1;
            }
            LOG(INFO) << "Using " << gpu_p2p_name << " transport "
                      << "(forced or no HCA detected)";
        } else if (!no_hca || force_hca) {
            const char* rdma_protocol =
                globalConfig().use_rdma_twosided ? "rdma_twosided" : "rdma";
            Transport* t = multi_transports_->installTransport(rdma_protocol,
                                                               local_topology_);
            if (!t) {
                LOG(ERROR) << "Failed to install RDMA transport";
                return -1;
            }
            LOG(INFO) << "Using RDMA transport, type=" << rdma_protocol;
        } else {
#ifdef USE_TCP
            Transport* t = multi_transports_->installTransport("tcp", nullptr);
            if (!t) {
                LOG(ERROR) << "Failed to install TCP transport";
                return -1;
            }
            LOG(INFO) << "Using TCP transport (no HCA detected)";
#else
            LOG(ERROR) << "No HCA detected and neither " << gpu_p2p_name
                       << " nor TCP transport is compiled in";
            return -1;
#endif
        }

#elif !defined(USE_SUNRISE)
        // Sunrise classic installs its transport explicitly from tebench after
        // benchmark-specific setup, so it skips the default auto transport
        // path.
        if ((local_topology_->getHcaList().size() > 0 &&
             !getenv("MC_FORCE_TCP")) ||
            getenv("MC_FORCE_HCA")) {
            const std::string transport_type =
                autoDiscoverTransport(config->auto_discover);
            Transport* transport = nullptr;
            if (transport_type == "barex") {
#ifdef USE_BAREX
                transport = multi_transports_->installTransport(
                    "barex", local_topology_);
#else
                LOG(ERROR) << "Set USE BAREX while barex not compiled";
                return -1;
#endif
            } else {
                transport = multi_transports_->installTransport(
                    transport_type, local_topology_);
            }
            if (transport == nullptr) {
                LOG(ERROR) << "Failed to install transport, type="
                           << transport_type;
                return -1;
            } else {
                LOG(INFO) << "installTransport, type=" << transport_type;
            }
        } else {
            Transport* tcp_transport =
                multi_transports_->installTransport("tcp", nullptr);
            if (!tcp_transport) {
                LOG(ERROR) << "Failed to install TCP transport";
                return -1;
            }
        }
#endif
        // TODO: install other transports automatically

#if defined(USE_HYLINK) && defined(ENABLE_MULTI_PROTOCOL)
        // Opt-in: MC_ENABLE_HYLINK=1 (default off). After RDMA/TCP so the
        // segment protocol becomes "rdma,hylink" or "tcp,hylink". Install
        // HipTransport below only if HyLink was not installed.
        if (envFlagEnabled("MC_ENABLE_HYLINK")) {
            Transport* hylink_transport =
                multi_transports_->installTransport("hylink", nullptr);
            if (!hylink_transport) {
                LOG(WARNING) << "MC_ENABLE_HYLINK is set but failed to install "
                                "HyLink transport (HSL unavailable)";
            } else {
                LOG(INFO) << "MC_ENABLE_HYLINK is set, HyLink transport "
                             "installed";
            }
        }
#endif

#ifdef USE_HIP
        if (!multi_transports_->getTransport("hylink")) {
            Transport* hip_transport =
                multi_transports_->installTransport("hip", nullptr);
            if (!hip_transport) {
                LOG(WARNING) << "Failed to install HIP transport "
                                "(intra-node GPU P2P unavailable)";
            } else {
                LOG(INFO) << "HIP transport installed for intra-node GPU P2P";
            }
        }
#endif
    }

    maybeInstallShmTransport(multi_transports_.get(), local_topology_);
    return 0;
}

int TransferEngineImpl::freeEngine() {
    if (metadata_) {
        if (rpc_meta_entry_conflict_) {
            LOG(WARNING) << "Preserving existing RPC metadata entry after a "
                            "duplicate-key conflict for "
                         << local_server_name_;
        } else {
            metadata_->removeRpcMetaEntry(local_server_name_);
        }
    }
    rpc_meta_entry_conflict_ = false;
    multi_transports_.reset();
    metadata_.reset();
    return 0;
}

static bool supportsRegistrationReuse(const std::string& proto) {
    return proto != "nvmeof" && proto != "barex";
}

// Only for testing
Transport* TransferEngineImpl::installTransport(const std::string& proto,
                                                void** args) {
    Transport* transport = multi_transports_->getTransport(proto);
    if (transport) {
        LOG(WARNING) << "Transport " << proto << " already installed";
        return transport;
    }
    if (memory_registration_reuse_ && !supportsRegistrationReuse(proto)) {
        LOG(ERROR) << "Transport " << proto
                   << " does not support memory registration reuse";
        return nullptr;
    }
#ifdef USE_NCCL_HOST
    if (proto == "nccl" && !local_memory_regions_.empty()) {
        LOG(ERROR) << "Install NCCL before registering local memory so peer "
                      "buffer order remains deterministic";
        return nullptr;
    }
#endif

    if (args != nullptr && args[0] != nullptr) {
        const std::string nic_priority_matrix = static_cast<char*>(args[0]);
        int ret = local_topology_->parse(nic_priority_matrix);
        if (ret) {
            LOG(ERROR) << "Failed to parse NIC priority matrix";
            return nullptr;
        }
    }

    transport = multi_transports_->installTransport(proto, local_topology_);
    if (!transport) return nullptr;

    // Since installTransport() is only called once during initialization
    // and is not expected to be executed concurrently, we do not acquire a
    // shared lock here. If future modifications allow installTransport() to be
    // invoked concurrently, a std::shared_lock<std::shared_mutex> should be
    // added to ensure thread safety.
    for (auto& [_, entry] : local_memory_regions_) {
        int ret = transport->registerLocalMemory(
            entry.addr, entry.length, entry.location, entry.remote_accessible);
        if (ret < 0) return nullptr;
    }
    return transport;
}

int TransferEngineImpl::uninstallTransport(const std::string& proto) {
    return 0;
}

void* TransferEngineImpl::allocateSharedMemory(size_t length) {
    return allocateSharedMemory(length, SharedMemoryOptions{});
}

void* TransferEngineImpl::allocateSharedMemory(size_t length,
                                               const SharedMemoryOptions& opt) {
    auto* shm =
        dynamic_cast<ShmTransport*>(multi_transports_->getTransport("shm"));
    if (!shm) {
        LOG(ERROR) << "allocateSharedMemory requires ShmTransport "
                      "(set MC_FORCE_SHM=1 or installTransport(\"shm\"))";
        return nullptr;
    }
    return shm->allocateSharedMemory(length, opt);
}

int TransferEngineImpl::freeSharedMemory(void* addr) {
    if (!addr) return ERR_INVALID_ARGUMENT;
    auto* shm =
        dynamic_cast<ShmTransport*>(multi_transports_->getTransport("shm"));
    if (!shm) return ERR_INVALID_ARGUMENT;
    std::string shm_name;
    if (!shm->getShmName(addr, &shm_name)) return ERR_INVALID_ARGUMENT;
    int uret = unregisterLocalMemory(addr, true);
    if (uret && uret != ERR_ADDRESS_NOT_REGISTERED) {
        LOG(WARNING) << "unregisterLocalMemory failed before freeSharedMemory, "
                        "ret="
                     << uret;
    }
    return shm->freeSharedMemory(addr);
}

#if (defined(USE_CUDA) || defined(USE_MUSA) || defined(USE_MACA)) && \
    !defined(USE_CXI)
device::P2pTransport* TransferEngineImpl::getOrCreateP2pTransport(
    int num_ranks) {
    if (!p2p_transport_) {
        p2p_transport_ = device::createP2pDeviceTransport(num_ranks);
    }
    return p2p_transport_.get();
}

device::RdmaTransport* TransferEngineImpl::getOrCreateRdmaTransport(
    const std::vector<std::string>& device_filter) {
    if (!rdma_transport_) {
        rdma_transport_ = device::createIbgdaDeviceTransport(device_filter);
    }
    return rdma_transport_.get();
}
#endif

#ifdef USE_NCCL_DEVICE
device::NcclTransport* TransferEngineImpl::getOrCreateNcclTransport() {
    if (!nccl_transport_) {
        nccl_transport_ = device::createNcclDeviceTransport();
    }
    return nccl_transport_.get();
}
#endif

int TransferEngineImpl::getRpcPort() {
    return metadata_->localRpcMeta().rpc_port;
}

std::string TransferEngineImpl::getLocalIpAndPort() {
    return metadata_->localRpcMeta().ip_or_host_name + ":" +
           std::to_string(metadata_->localRpcMeta().rpc_port);
}

int TransferEngineImpl::getNotifies(
    std::vector<TransferMetadata::NotifyDesc>& notifies) {
    return metadata_->getNotifies(notifies);
}

int TransferEngineImpl::sendNotifyByID(
    SegmentID target_id, TransferMetadata::NotifyDesc notify_msg) {
    auto desc = metadata_->getSegmentDescByID(target_id);
    if (!desc) {
        LOG(ERROR) << "sendNotifyByID: invalid segment ID " << target_id;
        return ERR_METADATA;
    }
    return sendNotifyByName(desc->name, std::move(notify_msg));
}

int TransferEngineImpl::sendNotifyByName(
    std::string remote_agent, TransferMetadata::NotifyDesc notify_msg) {
    if (rdmaNotifyEnabled()) {
        Transport* transport = getTransport("rdma_twosided");
        if (!transport) transport = getTransport("rdma");
        auto* rdma_twosided = dynamic_cast<RdmaTwoSidedTransport*>(transport);
        if (rdma_twosided) {
            int ret = rdma_twosided->sendRdmaNotify(remote_agent, notify_msg);
            if (ret == 0) return 0;
            if (!rdmaNotifyOobFallback()) {
                LOG(ERROR) << "sendNotifyByName: RDMA notify failed for "
                           << remote_agent << " ret=" << ret
                           << " (OOB fallback disabled)";
                return ret;
            }
            VLOG(1) << "sendNotifyByName: RDMA notify unavailable for "
                    << remote_agent << ", falling back to OOB";
        } else if (auto* rdma = dynamic_cast<RdmaTransport*>(transport)) {
            int ret = rdma->sendNativeNotify(remote_agent, notify_msg);
            if (ret == 0) return 0;
            // Only unsupported peers/oversized payloads may use OOB. A QP
            // failure must remain visible, and accepted SENDs are never
            // replayed.
            if (ret != ERR_NOT_IMPLEMENTED || !rdmaNotifyOobFallback())
                return ret;
        }
    }
    Transport::NotifyDesc peer_desc;
    return metadata_->sendNotify(remote_agent, notify_msg, peer_desc);
}

int TransferEngineImpl::probePeerAliveByID(SegmentID target_id) {
    auto desc = metadata_->getSegmentDescByID(target_id);
    if (!desc) {
        return ERR_METADATA;
    }
    return metadata_->sendProbe(desc->name);
}

Transport::SegmentHandle TransferEngineImpl::openSegment(
    const std::string& segment_name) {
    if (segment_name.empty()) return ERR_INVALID_ARGUMENT;
    std::string trimmed_segment_name = segment_name;
    while (!trimmed_segment_name.empty() && trimmed_segment_name[0] == '/')
        trimmed_segment_name.erase(0, 1);
    if (trimmed_segment_name.empty()) return ERR_INVALID_ARGUMENT;
    SegmentID sid = metadata_->getSegmentID(trimmed_segment_name);
#ifdef USE_BAREX
    if (use_barex_) {
        Transport* transport = multi_transports_->getTransport("barex");
        if (!transport) {
            LOG(ERROR) << "Barex proto not installed";
            return (Transport::SegmentHandle)-1;
        }
        Status s = transport->OpenChannel(segment_name, sid);
        if (!s.ok()) {
            LOG(ERROR) << "openSegment, OpenChannel failed";
            return (Transport::SegmentHandle)-1;
        }
    }
#endif
    return sid;
}

Status TransferEngineImpl::CheckSegmentStatus(SegmentID sid) {
#ifdef USE_BAREX
    if (use_barex_) {
        Transport* transport = multi_transports_->getTransport("barex");
        BarexTransport* barex_transport =
            dynamic_cast<BarexTransport*>(transport);
        return barex_transport->CheckStatus(sid);
    } else {
        return Status::OK();
    }
#else
    return Status::OK();
#endif
}

int TransferEngineImpl::closeSegment(Transport::SegmentHandle handle) {
    return 0;
}

int TransferEngineImpl::removeLocalSegment(const std::string& segment_name) {
    if (segment_name.empty()) return ERR_INVALID_ARGUMENT;
    std::string trimmed_segment_name = segment_name;
    while (!trimmed_segment_name.empty() && trimmed_segment_name[0] == '/')
        trimmed_segment_name.erase(0, 1);
    if (trimmed_segment_name.empty()) return ERR_INVALID_ARGUMENT;
    return metadata_->removeLocalSegment(trimmed_segment_name);
}

bool TransferEngineImpl::checkOverlap(void* addr, uint64_t length) {
    std::shared_lock<std::shared_mutex> lock(mutex_);
    return hasOverlapLocked(reinterpret_cast<uintptr_t>(addr), length);
}

int TransferEngineImpl::enableMemoryRegistrationReuse() {
    std::lock_guard<std::mutex> transaction(registration_reuse_mutex_);
    std::unique_lock<std::shared_mutex> lock(mutex_);
    if (memory_registration_reuse_) return 0;
    if (!registering_memory_regions_.empty()) return ERR_INVALID_ARGUMENT;
    for (auto transport : multi_transports_->listTransports())
        if (!supportsRegistrationReuse(transport->getName()))
            return ERR_NOT_IMPLEMENTED;
    for (auto& [base, region] : local_memory_regions_) {
        region.users = 1;
        ++registration_users_[base];
    }
    memory_registration_reuse_ = true;
    return 0;
}

int TransferEngineImpl::registerReusableMemory(
    const std::vector<BufferEntry>& buffers, const std::string& location) {
    std::lock_guard<std::mutex> transaction(registration_reuse_mutex_);
    retryFailedRollbacks();
    std::vector<BufferEntry> new_buffers;
    std::vector<uintptr_t> bases;
    std::set<uintptr_t> addresses;
    {
        std::shared_lock<std::shared_mutex> lock(mutex_);
        for (const auto& buffer : buffers) {
            auto addr = reinterpret_cast<uintptr_t>(buffer.addr);
            if (!buffer.length ||
                buffer.length > std::numeric_limits<uintptr_t>::max() - addr ||
                !addresses.insert(addr).second)
                return ERR_INVALID_ARGUMENT;
            auto next = local_memory_regions_.upper_bound(addr);
            if (next != local_memory_regions_.begin()) {
                const auto& [base, region] = *std::prev(next);
                if (addr - base < region.length &&
                    buffer.length <= region.length - (addr - base)) {
                    if (region.releasing) return ERR_CONTEXT;
                    if (region.location != location)
                        return ERR_INVALID_ARGUMENT;
                    if (!region.remote_accessible)
                        return ERR_ADDRESS_OVERLAPPED;
                    bases.push_back(base);
                    continue;
                }
            }
            new_buffers.push_back(buffer);
            bases.push_back(addr);
        }
    }
    if (!new_buffers.empty()) {
        int ret = registerLocalMemoryBatchImpl(new_buffers, location);
        if (ret) return ret;
    }
    std::unique_lock<std::shared_mutex> lock(mutex_);
    for (size_t i = 0; i < buffers.size(); ++i) {
        ++local_memory_regions_.at(bases[i]).users;
        ++registration_users_[reinterpret_cast<uintptr_t>(buffers[i].addr)];
    }
    return 0;
}

int TransferEngineImpl::unregisterReusableMemory(
    const std::vector<void*>& addresses) {
    std::lock_guard<std::mutex> transaction(registration_reuse_mutex_);
    retryFailedRollbacks();
    std::map<uintptr_t, size_t> releases;
    std::set<uintptr_t> unique;
    std::vector<void*> expired;
    {
        std::unique_lock<std::shared_mutex> lock(mutex_);
        for (auto ptr : addresses) {
            auto addr = reinterpret_cast<uintptr_t>(ptr);
            if (!unique.insert(addr).second) return ERR_INVALID_ARGUMENT;
            if (!registration_users_.count(addr))
                return ERR_ADDRESS_NOT_REGISTERED;
            auto region = std::prev(local_memory_regions_.upper_bound(addr));
            ++releases[region->first];
        }
        for (const auto& [base, count] : releases) {
            auto& region = local_memory_regions_.at(base);
            if (region.users == count) {
                region.releasing = true;
                expired.push_back(reinterpret_cast<void*>(base));
            }
        }
    }
    if (!expired.empty()) {
        int ret = releaseReusableRegions(expired);
        if (ret) return ret;
    }
    std::unique_lock<std::shared_mutex> lock(mutex_);
    for (const auto& [base, count] : releases) {
        auto region = local_memory_regions_.find(base);
        if (region != local_memory_regions_.end())
            region->second.users -= count;
    }
    for (auto ptr : addresses) {
        auto user = registration_users_.find(reinterpret_cast<uintptr_t>(ptr));
        if (user != registration_users_.end() && --user->second == 0)
            registration_users_.erase(user);
    }
    return 0;
}

int TransferEngineImpl::releaseReusableRegions(
    const std::vector<void*>& regions) {
    // On retry, some transports may have already unregistered the region.
    auto transports = multi_transports_->listTransports();
    int first_error = 0;
    for (auto transport : transports) {
        for (auto addr : regions) {
            int ret = transport->unregisterLocalMemory(addr, false);
            if (ret && ret != ERR_ADDRESS_NOT_REGISTERED && !first_error)
                first_error = ret;
        }
    }
    if (!transports.empty()) {
        int metadata_ret = metadata_->updateLocalSegmentDesc();
        if (!first_error) first_error = metadata_ret;
    }
    if (first_error) return first_error;
    std::unique_lock<std::shared_mutex> lock(mutex_);
    for (auto addr : regions) {
        clearSkipRegistrationLocked(addr);
        eraseMemoryRegionLocked(addr);
    }
    return 0;
}

void TransferEngineImpl::releaseFailedRegistrationBuffer(
    TransferEngine::OwnedBuffer buffer) {
    std::lock_guard<std::mutex> transaction(registration_reuse_mutex_);
    if (std::find(failed_rollbacks_.begin(), failed_rollbacks_.end(),
                  buffer.get()) != failed_rollbacks_.end()) {
        failed_rollback_buffers_.push_back(std::move(buffer));
    }
}

void TransferEngineImpl::retryFailedRollbacks() {
    if (failed_rollbacks_.empty()) return;
    if (releaseReusableRegions(failed_rollbacks_) == 0) {
        failed_rollbacks_.clear();
        failed_rollback_buffers_.clear();
    }
}

int TransferEngineImpl::registerLocalMemory(void* addr, size_t length,
                                            const std::string& location,
                                            bool remote_accessible,
                                            bool update_metadata) {
    if (memory_registration_reuse_)
        return registerReusableMemory({{addr, length}}, location);
    if (length == 0) {
        LOG(ERROR)
            << "Transfer Engine does not support zero length memory region";
        return ERR_INVALID_ARGUMENT;
    }

    std::vector<MemoryRegion> regions = {
        {addr, length, location, remote_accessible}};
    if (!tryReserveMemoryRegions(regions)) {
        LOG(ERROR)
            << "Transfer Engine does not support overlapped memory region";
        return ERR_ADDRESS_OVERLAPPED;
    }

    std::vector<Transport*> attempted_transports;
    for (auto transport : multi_transports_->listTransports()) {
        attempted_transports.push_back(transport);
        int ret = transport->registerLocalMemory(
            addr, length, location, remote_accessible, update_metadata);
        if (ret < 0) {
            // Roll back the transports that already registered so a partial
            // failure doesn't leave the region registered on some of them.
            // Mirrors registerLocalMemoryBatch (#2869).
            for (auto it = attempted_transports.rbegin();
                 it != attempted_transports.rend(); ++it) {
                int rollback_ret =
                    (*it)->unregisterLocalMemory(addr, update_metadata);
                if (rollback_ret != 0 &&
                    rollback_ret != ERR_ADDRESS_NOT_REGISTERED) {
                    LOG(WARNING)
                        << "Failed to roll back registration for "
                        << (*it)->getName() << ", ret=" << rollback_ret;
                }
            }
            releaseMemoryRegions(regions);
            return ret;
        }
    }

    commitMemoryRegions(regions);
    return 0;
}

int TransferEngineImpl::unregisterLocalMemory(void* addr,
                                              bool update_metadata) {
    if (memory_registration_reuse_) return unregisterReusableMemory({addr});
    // Best-effort: try every transport so one failure can't leave the region
    // registered on the others; mirrors unregisterLocalMemoryBatch (#2869).
    int first_error = 0;
    for (auto& transport : multi_transports_->listTransports()) {
        int ret = transport->unregisterLocalMemory(addr, update_metadata);
        if (ret && !first_error) first_error = ret;
    }
    if (first_error) return first_error;

    std::unique_lock<std::shared_mutex> lock(mutex_);
    clearSkipRegistrationLocked(addr);
    eraseMemoryRegionLocked(addr);
    return 0;
}

#ifdef ENABLE_MULTI_PROTOCOL
// Multi-protocol API (only available when ENABLE_MULTI_PROTOCOL is defined)
// Supports registering memory for multiple protocols (CXL, TCP / RDMA)
int TransferEngineImpl::mp_registerLocalMemory(
    std::unordered_map<std::string, std::vector<RegisteredBuffer>>&
        buffer_map) {
    if (memory_registration_reuse_) return ERR_NOT_IMPLEMENTED;
    // ========== Phase 1: Pre-check ==========
    for (const auto& entry : buffer_map) {
        for (const auto& buffer : entry.second) {
            if (checkOverlap(buffer.addr, buffer.length)) {
                LOG(ERROR) << "Transfer Engine does not support overlapped "
                              "memory region";
                return ERR_ADDRESS_OVERLAPPED;
            }
            if (buffer.length == 0) {
                LOG(ERROR) << "Transfer Engine does not support zero length "
                              "memory region";
                return ERR_INVALID_ARGUMENT;
            }
        }
    }

    // ========== Phase 2: Prepare rollback records ==========
    std::vector<TransferEngineImpl::RegisteredRecord> success_records;

    // Reserve space to reduce reallocations
    size_t total_buffers = 0;
    for (const auto& entry : buffer_map) {
        total_buffers += entry.second.size();
    }
    success_records.reserve(total_buffers);

    // ========== Phase 3: Execute registration ==========
    for (const auto& entry : buffer_map) {
        const std::string& protocol = entry.first;
        const auto& buffer_list = entry.second;

        auto transport = multi_transports_->getTransport(protocol);
        if (!transport) {
            LOG(ERROR) << "Transport " << protocol << " not found";
            rollbackAllRegistrations(success_records);
            return -1;
        }

        for (const auto& buffer : buffer_list) {
            int ret = transport->registerLocalMemory(
                buffer.addr, buffer.length, buffer.location,
                buffer.remote_accessible, buffer.update_metadata);

            if (ret < 0) {
                LOG(ERROR) << "Failed to register memory with transport "
                           << protocol << " addr=" << buffer.addr
                           << " length=" << buffer.length;

                // ========== Phase 4: Rollback on failure ==========
                rollbackAllRegistrations(success_records);
                return ret;
            }

            // Record successful registration for potential rollback
            success_records.push_back(TransferEngineImpl::RegisteredRecord{
                transport, buffer.addr, buffer.length, buffer.location,
                buffer.remote_accessible});
        }
    }

    // ========== Phase 5: Commit to system state ==========
    {
        std::unique_lock<std::shared_mutex> lock(mutex_);
        for (const auto& record : success_records) {
            insertMemoryRegionLocked({record.addr, record.length,
                                      record.location,
                                      record.remote_accessible});
        }
    }

    return 0;
}

void TransferEngineImpl::rollbackAllRegistrations(
    const std::vector<RegisteredRecord>& records) {
    LOG(INFO) << "Rolling back " << records.size() << " registered regions";

    for (const auto& record : records) {
        if (record.transport) {
            record.transport->unregisterLocalMemory(record.addr, true);
        }
    }
    std::unique_lock<std::shared_mutex> lock(mutex_);
    for (const auto& record : records) {
        clearSkipRegistrationLocked(record.addr);
    }
}

int TransferEngineImpl::mp_unregisterLocalMemory(
    std::unordered_map<std::string, std::vector<RegisteredBuffer>>&
        buffer_map) {
    if (memory_registration_reuse_) return ERR_NOT_IMPLEMENTED;
    for (const auto& buffer_entry : buffer_map) {
        const std::string& protocol = buffer_entry.first;
        const std::vector<RegisteredBuffer>& buffer_list = buffer_entry.second;

        auto transport = multi_transports_->getTransport(protocol);
        if (!transport) {
            LOG(ERROR) << "Transport " << protocol << " not found";
            return -1;
        }

        for (const auto& buffer : buffer_list) {
            int ret = transport->unregisterLocalMemory(buffer.addr,
                                                       buffer.update_metadata);
            if (ret) {
                return ret;
            }
        }

        std::unique_lock<std::shared_mutex> lock(mutex_);
        for (const auto& buffer : buffer_list) {
            if (protocol == "rdma") clearSkipRegistrationLocked(buffer.addr);
            eraseMemoryRegionLocked(buffer.addr);
        }
    }
    return 0;
}
#endif

int TransferEngineImpl::registerLocalMemoryBatch(
    const std::vector<BufferEntry>& buffer_list, const std::string& location) {
    if (memory_registration_reuse_)
        return registerReusableMemory(buffer_list, location);
    return registerLocalMemoryBatchImpl(buffer_list, location);
}

int TransferEngineImpl::registerLocalMemoryBatchImpl(
    const std::vector<BufferEntry>& buffer_list, const std::string& location) {
    std::vector<BufferEntry> sorted_buffers = buffer_list;
    std::sort(sorted_buffers.begin(), sorted_buffers.end(),
              [](const BufferEntry& lhs, const BufferEntry& rhs) {
                  return reinterpret_cast<uintptr_t>(lhs.addr) <
                         reinterpret_cast<uintptr_t>(rhs.addr);
              });

    for (size_t i = 0; i < sorted_buffers.size(); ++i) {
        const auto& buffer = sorted_buffers[i];
        if (buffer.length == 0) {
            LOG(ERROR)
                << "Transfer Engine does not support zero length memory region";
            return ERR_INVALID_ARGUMENT;
        }

        if (i > 0) {
            const auto& previous = sorted_buffers[i - 1];
            auto address = reinterpret_cast<uintptr_t>(buffer.addr);
            auto previous_address = reinterpret_cast<uintptr_t>(previous.addr);
            if (address - previous_address < previous.length) {
                LOG(ERROR) << "Transfer Engine does not support overlapped "
                              "memory region";
                return ERR_ADDRESS_OVERLAPPED;
            }
        }
    }

    std::vector<MemoryRegion> regions;
    std::vector<void*> addr_list;
    regions.reserve(buffer_list.size());
    addr_list.reserve(buffer_list.size());
    for (const auto& buffer : buffer_list) {
        regions.push_back({buffer.addr, buffer.length, location, true});
        addr_list.push_back(buffer.addr);
    }
    if (!tryReserveMemoryRegions(regions)) {
        LOG(ERROR)
            << "Transfer Engine does not support overlapped memory region";
        return ERR_ADDRESS_OVERLAPPED;
    }

    std::vector<Transport*> attempted_transports;
    for (auto transport : multi_transports_->listTransports()) {
        attempted_transports.push_back(transport);
        int ret = transport->registerLocalMemoryBatch(buffer_list, location);
        if (ret) {
            // The transport only reports the regions that failed. The ones
            // that did register are released below too, so say so here.
            LOG(ERROR) << "Failed to register a batch of " << buffer_list.size()
                       << " memory region(s) with transport "
                       << transport->getName() << " (ret=" << ret
                       << "); unregistering the whole batch, so none of its "
                          "regions stays registered";
            bool rollback_failed = false;
            for (auto it = attempted_transports.rbegin();
                 it != attempted_transports.rend(); ++it) {
                int rollback_ret = (*it)->unregisterLocalMemoryBatch(addr_list);
                if (rollback_ret != 0 &&
                    rollback_ret != ERR_ADDRESS_NOT_REGISTERED) {
                    rollback_failed = true;
                    LOG(WARNING)
                        << "Failed to roll back batch registration for "
                        << (*it)->getName() << ", ret=" << rollback_ret;
                }
            }
            if (rollback_failed && memory_registration_reuse_) {
                for (auto& region : regions) {
                    region.releasing = true;
                    failed_rollbacks_.push_back(region.addr);
                }
                commitMemoryRegions(regions);
            } else {
                releaseMemoryRegions(regions);
            }
            return ret;
        }
    }

    commitMemoryRegions(regions);
    return 0;
}

int TransferEngineImpl::unregisterLocalMemoryBatch(
    const std::vector<void*>& addr_list) {
    if (memory_registration_reuse_) return unregisterReusableMemory(addr_list);
    return unregisterLocalMemoryBatchImpl(addr_list);
}

int TransferEngineImpl::unregisterLocalMemoryBatchImpl(
    const std::vector<void*>& addr_list) {
    int first_error = 0;
    for (auto transport : multi_transports_->listTransports()) {
        int ret = transport->unregisterLocalMemoryBatch(addr_list);
        if (ret && !first_error) first_error = ret;
    }
    if (first_error) return first_error;

    std::unique_lock<std::shared_mutex> lock(mutex_);
    for (auto& addr : addr_list) {
        clearSkipRegistrationLocked(addr);
        eraseMemoryRegionLocked(addr);
    }
    return 0;
}

bool TransferEngineImpl::hasOverlapLocked(uintptr_t addr,
                                          uint64_t length) const {
    return hasOverlapInMapLocked(local_memory_regions_, addr, length) ||
           hasOverlapInMapLocked(registering_memory_regions_, addr, length);
}

bool TransferEngineImpl::hasOverlapInMapLocked(const MemoryRegionMap& regions,
                                               uintptr_t addr,
                                               uint64_t length) const {
    if (length == 0) {
        return false;
    }

    auto next = regions.lower_bound(addr);
    if (next != regions.end() &&
        overlapWithRegion(addr, length, next->second.addr,
                          next->second.length)) {
        return true;
    }

    if (next != regions.begin()) {
        auto prev = std::prev(next);
        if (overlapWithRegion(addr, length, prev->second.addr,
                              prev->second.length)) {
            return true;
        }
    }

    return false;
}

bool TransferEngineImpl::tryReserveMemoryRegions(
    const std::vector<MemoryRegion>& regions) {
    std::unique_lock<std::shared_mutex> lock(mutex_);
    std::vector<uintptr_t> reserved;
    reserved.reserve(regions.size());

    for (const auto& region : regions) {
        auto addr = reinterpret_cast<uintptr_t>(region.addr);
        if (hasOverlapLocked(addr, region.length)) {
            for (auto reserved_addr : reserved) {
                registering_memory_regions_.erase(reserved_addr);
            }
            return false;
        }
        registering_memory_regions_[addr] = region;
        reserved.push_back(addr);
    }
    return true;
}

void TransferEngineImpl::commitMemoryRegions(
    const std::vector<MemoryRegion>& regions) {
    std::unique_lock<std::shared_mutex> lock(mutex_);
    for (const auto& region : regions) {
        registering_memory_regions_.erase(
            reinterpret_cast<uintptr_t>(region.addr));
        insertMemoryRegionLocked(region);
    }
}

void TransferEngineImpl::releaseMemoryRegions(
    const std::vector<MemoryRegion>& regions) {
    std::unique_lock<std::shared_mutex> lock(mutex_);
    for (const auto& region : regions) {
        clearSkipRegistrationLocked(region.addr);
        registering_memory_regions_.erase(
            reinterpret_cast<uintptr_t>(region.addr));
    }
}

void TransferEngineImpl::insertMemoryRegionLocked(const MemoryRegion& region) {
    local_memory_regions_[reinterpret_cast<uintptr_t>(region.addr)] = region;
}

void TransferEngineImpl::eraseMemoryRegionLocked(void* addr) {
    local_memory_regions_.erase(reinterpret_cast<uintptr_t>(addr));
}

void TransferEngineImpl::clearSkipRegistrationLocked(void* addr) {
#if defined(USE_HYLINK) && defined(ENABLE_MULTI_PROTOCOL)
    // Clear the skip record before releasing mutex_ and allowing address reuse.
    auto* rdma =
        dynamic_cast<RdmaTransport*>(multi_transports_->getTransport("rdma"));
    if (rdma) rdma->clearSkipRegistration(addr);
#endif
}

#ifdef WITH_METRICS
// Helper function to convert string to lowercase for case-insensitive
// comparison
static std::string toLower(const std::string& s) {
    std::string result = s;
    std::transform(result.begin(), result.end(), result.begin(),
                   [](unsigned char c) { return std::tolower(c); });
    return result;
}

void TransferEngineImpl::InitializeMetricsConfig() {
    // Check if metrics reporting is enabled via environment variable
    const char* metric_env = getenv("MC_TE_METRIC");
    if (metric_env) {
        std::string value = toLower(metric_env);
        metrics_enabled_ = (value == "1" || value == "true" || value == "yes" ||
                            value == "on");
    }

    // Check for custom reporting interval
    const char* interval_env = getenv("MC_TE_METRIC_INTERVAL_SECONDS");
    if (interval_env) {
        try {
            int interval = std::stoi(interval_env);
            if (interval > 0) {
                metrics_interval_seconds_ = static_cast<uint64_t>(interval);
                LOG(INFO) << "Metrics reporting interval set to "
                          << metrics_interval_seconds_ << " seconds";
            } else {
                LOG(WARNING)
                    << "Invalid MC_TE_METRIC_INTERVAL_SECONDS value: "
                    << interval_env << ", must be positive. Using default: "
                    << metrics_interval_seconds_;
            }
        } catch (const std::exception& e) {
            LOG(WARNING) << "Failed to parse MC_TE_METRIC_INTERVAL_SECONDS: "
                         << interval_env
                         << ", using default: " << metrics_interval_seconds_;
        }
    }

    if (metrics_enabled_) {
        TransferEngineMetrics::enable();
        TransferEngineMetrics::instance().initializeFromEnv();
    }
}

void TransferEngineImpl::StartMetricsReportingThread() {
    // Only start the metrics thread if metrics are enabled
    if (!metrics_enabled_) {
        LOG(INFO)
            << "Metrics reporting is disabled (set MC_TE_METRIC=1 to enable)";
        return;
    }

    // Initialize previous bucket counts
    {
        std::lock_guard<std::mutex> lock(metrics_snapshot_mutex_);
        auto bucket_counts = task_completion_latency_us_.get_bucket_counts();
        prev_bucket_counts_.resize(bucket_counts.size(), 0);
    }

    LOG(INFO) << "Metrics reporting thread started (interval: "
              << metrics_interval_seconds_ << "s)";
    const auto interval =
        TimerScheduler::ClampSeconds(metrics_interval_seconds_);
    metrics_reporting_scheduler_.Stop();
    metrics_reporting_timer_ = metrics_reporting_scheduler_.CreateTimer(
        [this, interval](TimerScheduler::Timer& self) {
            constexpr double kBytesPerMegabyte = 1024.0 * 1024.0;
            auto bytes_transferred_in_interval =
                transferred_bytes_counter_.value();
            transferred_bytes_counter_
                .reset();  // Reset counter for the next interval

            // Calculate throughput
            bool has_throughput = (bytes_transferred_in_interval > 0);
            double throughput_megabytes_per_second = 0.0;
            if (has_throughput) {
                throughput_megabytes_per_second =
                    static_cast<double>(bytes_transferred_in_interval) /
                    (metrics_interval_seconds_ * kBytesPerMegabyte);
            }

            // Calculate task completion latency statistics for this interval
            auto bucket_counts =
                task_completion_latency_us_.get_bucket_counts();

            // Compute interval counts (delta from previous snapshot)
            std::vector<int64_t> interval_counts;
            int64_t total_task_count = 0;
            {
                std::lock_guard<std::mutex> lock(metrics_snapshot_mutex_);
                interval_counts.resize(bucket_counts.size());

                for (size_t i = 0; i < bucket_counts.size(); ++i) {
                    int64_t current_count = bucket_counts[i]->value();
                    interval_counts[i] = current_count - prev_bucket_counts_[i];
                    total_task_count += interval_counts[i];
                    prev_bucket_counts_[i] = current_count;
                }
            }

            bool has_latency = (total_task_count > 0);

            // Skip if no data to report
            if (!has_throughput && !has_latency) {
                self.Enable(interval);
                return;
            }

            // Build metrics log message
            std::stringstream log_msg;
            log_msg << "[Metrics] Transfer Engine Stats (over last "
                    << metrics_interval_seconds_ << "s):";

            if (has_throughput) {
                log_msg << " Throughput: " << std::fixed << std::setprecision(2)
                        << throughput_megabytes_per_second << " MB/s";
            }

            if (!has_latency) {
                LOG(INFO) << log_msg.str();
                self.Enable(interval);
                return;
            }

            // Append latency distribution
            log_msg << " | Latency Distribution (count=" << total_task_count
                    << "): ";

            bool first = true;
            for (size_t i = 0; i < interval_counts.size(); ++i) {
                int64_t count = interval_counts[i];
                if (count <= 0) continue;

                double percentage = (count * 100.0) / total_task_count;
                constexpr double kMinPercentageThreshold = 0.1;
                if (percentage < kMinPercentageThreshold) continue;

                // Add separator between entries
                if (!first) {
                    log_msg << ", ";
                }
                first = false;

                // Format and append bucket range with percentage
                bool is_overflow_bucket = (i >= kTaskLatencyBuckets.size());
                if (is_overflow_bucket) {
                    int threshold =
                        static_cast<int>(kTaskLatencyBuckets.back());
                    log_msg << ">" << threshold << "μs";
                } else {
                    int lower = 0;
                    if (i > 0) {
                        lower = static_cast<int>(kTaskLatencyBuckets[i - 1]);
                    }
                    int upper = static_cast<int>(kTaskLatencyBuckets[i]);
                    log_msg << lower << "-" << upper << "μs";
                }

                log_msg << ":" << std::fixed << std::setprecision(1)
                        << percentage << "%";
            }

            LOG(INFO) << log_msg.str();
            self.Enable(interval);
        });
    metrics_reporting_timer_->Enable(interval);
    metrics_reporting_scheduler_.Start();
}

void TransferEngineImpl::StopMetricsReportingThread() {
    if (metrics_reporting_scheduler_.IsRunning()) {
        LOG(INFO) << "Waiting for metrics reporting thread to join...";
        metrics_reporting_scheduler_.Stop();
        metrics_reporting_timer_.reset();
        LOG(INFO) << "Metrics reporting thread joined";
    }
}
#endif

}  // namespace mooncake
