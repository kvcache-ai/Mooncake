// Copyright 2025 KVCache.AI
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

#include "tent/transport/rdma/rdma_transport.h"
#include "tent/transport/rdma/ibv_loader.h"
#include "tent/transport/rdma/quota.h"

#include <glog/logging.h>
#include <poll.h>
#include <sys/eventfd.h>
#include <sys/mman.h>
#include <sys/time.h>
#include <unistd.h>

#include <algorithm>
#include <cassert>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <climits>
#include <cstdlib>
#include <cstring>
#include <future>
#include <limits>
#include <sstream>

#include "tent/common/config_lifecycle.h"
#include "tent/common/status.h"
#include "tent/common/utils/ip.h"
#include "tent/transport/rdma/buffers.h"
#include "tent/transport/rdma/endpoint_store.h"
#include "tent/transport/rdma/workers.h"
#include "tent/common/utils/string_builder.h"
#include "tent/runtime/platform.h"
#ifdef USE_CUDA
#include "tent/platform/cuda_utils.h"
#endif
#include "tent/runtime/topology.h"
#include "tent/common/utils/random.h"
#include "tent/thirdparty/nlohmann/json.h"

namespace mooncake {
namespace tent {

namespace {

constexpr uint64_t kDefaultRdmaQuiesceTimeoutNs = 10000000000ull;

// EFA devices are listed by ibverbs but have no RC QPs; they are served by
// the fabric transport instead.
bool isEfaDevice(const std::string& name) {
    const std::string link = "/sys/class/infiniband/" + name + "/device/driver";
    char target[PATH_MAX];
    ssize_t len = readlink(link.c_str(), target, sizeof(target) - 1);
    if (len <= 0) return false;
    target[len] = '\0';
    const char* base = strrchr(target, '/');
    return strcmp(base ? base + 1 : target, "efa") == 0;
}

uint16_t getRdmaBindDefaultPort(const Config& config) {
    constexpr const char* kKey = "rpc_server_port";
    if (!config.contains(kKey)) return 0;

    json raw_value = config.get<json>(kKey, json());
    if (raw_value.is_number_integer() || raw_value.is_number_unsigned()) {
        long long value = raw_value.get<long long>();
        if (value >= 0 && value <= static_cast<long long>(
                                       std::numeric_limits<uint16_t>::max())) {
            return static_cast<uint16_t>(value);
        }
        return 0;
    }

    if (raw_value.is_string()) {
        const std::string string_value = raw_value.get<std::string>();
        char* end = nullptr;
        errno = 0;
        unsigned long value = std::strtoul(string_value.c_str(), &end, 10);
        if (errno == 0 && end != string_value.c_str() && *end == '\0' &&
            value <= std::numeric_limits<uint16_t>::max()) {
            return static_cast<uint16_t>(value);
        }
    }

    return 0;
}

std::optional<size_t> mtuBytes(ibv_mtu mtu) {
    switch (mtu) {
        case IBV_MTU_256:
            return 256;
        case IBV_MTU_512:
            return 512;
        case IBV_MTU_1024:
            return 1024;
        case IBV_MTU_2048:
            return 2048;
        case IBV_MTU_4096:
            return 4096;
        default:
            return std::nullopt;
    }
}

// Each data CQ keeps its creation-time limit, even when a later NIC
// reduces the shared max_cqe. Never include the notification CQ.
std::optional<int> dataCqLimit(RdmaContext& context) {
    std::optional<int> limit;
    for (int i = 0; i < context.cqCount(); ++i) {
        const auto* cq = context.cq(i);
        if (!cq || cq->maxCqe() < 0 || (limit && *limit != cq->maxCqe()))
            return std::nullopt;
        limit = cq->maxCqe();
    }
    return limit;
}

}  // namespace

Status RdmaTransport::configureLaneCount(const BootstrapConfig& config,
                                         ConfigResolver& resolver) {
    const auto& keys = TentConfigKeys::all();
    const auto lanes = resolver.tryGet(config, keys.rdma_num_lanes);
    const auto cq = resolver.tryGet(config, keys.rdma_num_cq_list);
    const auto qp = resolver.tryGet(config, keys.rdma_qp_mul_factor);
    const auto workers = resolver.tryGet(config, keys.rdma_num_workers);
    constexpr int kUnset = -1;
    const int num_lanes = lanes.value_or(kUnset);
    const int num_cq_list = cq.value_or(kUnset);
    const int qp_mul_factor = qp.value_or(kUnset);
    const int num_workers = workers.value_or(kUnset);

    auto validate_positive = [](int value, const char* name) -> Status {
        if (value == kUnset || value > 0) return Status::OK();
        std::stringstream ss;
        ss << "Invalid RDMA " << name << ": " << value
           << ", expected a positive integer";
        return Status::InvalidArgument(ss.str() + LOC_MARK);
    };

    auto status = validate_positive(num_lanes, "num_lanes");
    if (!status.ok()) return status;
    status = validate_positive(num_cq_list, "device.num_cq_list");
    if (!status.ok()) return status;
    status = validate_positive(qp_mul_factor, "endpoint.qp_mul_factor");
    if (!status.ok()) return status;
    status = validate_positive(num_workers, "workers.num_workers");
    if (!status.ok()) return status;

    int lane_count = params_->num_lanes;
    if (num_lanes != kUnset) {
        lane_count = num_lanes;
    } else if (num_cq_list != kUnset) {
        lane_count = num_cq_list;
    } else if (qp_mul_factor != kUnset) {
        lane_count = qp_mul_factor;
    } else if (num_workers != kUnset) {
        lane_count = num_workers;
    }

    auto validate_match = [lane_count](int value, const char* name) -> Status {
        if (value == kUnset || value == lane_count) return Status::OK();
        std::stringstream ss;
        ss << "Inconsistent RDMA lane configuration: " << name << "=" << value
           << " but expected lane count " << lane_count
           << " so worker/QP/CQ counts stay aligned";
        return Status::InvalidArgument(ss.str() + LOC_MARK);
    };

    status = validate_match(num_cq_list, "device.num_cq_list");
    if (!status.ok()) return status;
    status = validate_match(qp_mul_factor, "endpoint.qp_mul_factor");
    if (!status.ok()) return status;
    status = validate_match(num_workers, "workers.num_workers");
    if (!status.ok()) return status;

    const bool has_legacy = num_cq_list != kUnset || qp_mul_factor != kUnset ||
                            num_workers != kUnset;
    if (has_legacy) {
        LOG(WARNING) << "Legacy RDMA parallelism knobs "
                     << "(device.num_cq_list, endpoint.qp_mul_factor, "
                     << "workers.num_workers) are deprecated; prefer "
                     << "transports/rdma/num_lanes";
    }

    // Commit the four inputs only once the whole group is valid.
    if (!lanes && !has_legacy)
        resolver.selectDefault(keys.rdma_num_lanes);
    else if (num_lanes == kUnset)
        resolver.select(keys.rdma_num_lanes,
                        has_legacy ? "derived" : "native_default");
    resolver.resolve(keys.rdma_num_lanes, lane_count, params_->num_lanes);
    resolver.resolve(keys.rdma_num_cq_list, cq, std::nullopt);
    resolver.resolve(keys.rdma_qp_mul_factor, qp, std::nullopt);
    resolver.resolve(keys.rdma_num_workers, workers, std::nullopt);

    params_->num_lanes = lane_count;
    params_->device.num_cq_list = lane_count;
    params_->endpoint.qp_mul_factor = lane_count;
    params_->workers.num_workers = lane_count;
    return Status::OK();
}

Status RdmaTransport::convertConfToRdmaParams(const TentConfigBundle& bundle,
                                              ConfigResolver& resolver) {
    const auto& bootstrap = *bundle.bootstrap;
    const auto& keys = TentConfigKeys::all();
    auto status = configureLaneCount(bootstrap, resolver);
    if (!status.ok()) return status;

    auto& device = params_->device;
    device.num_comp_channels = conf_->get(
        "transports/rdma/device/num_comp_channels", device.num_comp_channels);
    device.port = resolver.get(bootstrap, keys.rdma_port, device.port);
    device.gid_index =
        resolver.get(bootstrap, keys.rdma_gid_index, device.gid_index);
    device.max_cqe = resolver.get(bootstrap, keys.rdma_max_cqe, device.max_cqe);

    auto& endpoint = params_->endpoint;
    endpoint.endpoint_store_cap =
        conf_->get("transports/rdma/endpoint/endpoint_store_cap",
                   endpoint.endpoint_store_cap);
    endpoint.max_sge =
        resolver.get(bootstrap, keys.rdma_max_sge, endpoint.max_sge);
    endpoint.max_qp_wr =
        resolver.get(bootstrap, keys.rdma_max_qp_wr, endpoint.max_qp_wr);
    endpoint.max_inline_bytes = conf_->get(
        "transports/rdma/endpoint/max_inline_bytes", endpoint.max_inline_bytes);
    endpoint.enable_notifications =
        resolver.get(bootstrap, keys.rdma_enable_notifications);
    endpoint.pkey_index =
        conf_->get("transports/rdma/endpoint/pkey_index", endpoint.pkey_index);
    endpoint.hop_limit =
        conf_->get("transports/rdma/endpoint/hop_limit", endpoint.hop_limit);
    endpoint.flow_label =
        conf_->get("transports/rdma/endpoint/flow_label", endpoint.flow_label);
    endpoint.traffic_class = conf_->get(
        "transports/rdma/endpoint/traffic_class", endpoint.traffic_class);
    endpoint.service_level = conf_->get(
        "transports/rdma/endpoint/service_level", endpoint.service_level);
    endpoint.src_path_bits = conf_->get(
        "transports/rdma/endpoint/src_path_bits", endpoint.src_path_bits);
    endpoint.static_rate = conf_->get("transports/rdma/endpoint/static_rate",
                                      endpoint.static_rate);
    endpoint.rq_psn =
        conf_->get("transports/rdma/endpoint/rq_psn", endpoint.rq_psn);
    endpoint.max_dest_rd_atomic =
        conf_->get("transports/rdma/endpoint/max_dest_rd_atomic",
                   endpoint.max_dest_rd_atomic);
    endpoint.min_rnr_timer = conf_->get(
        "transports/rdma/endpoint/min_rnr_timer", endpoint.min_rnr_timer);
    endpoint.sq_psn =
        conf_->get("transports/rdma/endpoint/sq_psn", endpoint.sq_psn);
    endpoint.send_timeout = conf_->get("transports/rdma/endpoint/send_timeout",
                                       endpoint.send_timeout);
    endpoint.send_retry_count = conf_->get(
        "transports/rdma/endpoint/send_retry_count", endpoint.send_retry_count);
    endpoint.send_rnr_count = conf_->get(
        "transports/rdma/endpoint/send_rnr_count", endpoint.send_rnr_count);
    endpoint.max_rd_atomic = conf_->get(
        "transports/rdma/endpoint/max_rd_atomic", endpoint.max_rd_atomic);

    const auto interval = resolver.tryGet(bootstrap, keys.rdma_signal_interval);
    if (interval && *interval <= 0) {
        std::stringstream ss;
        ss << "Invalid RDMA endpoint.signal_interval: " << *interval
           << ", expected a positive integer";
        return Status::InvalidArgument(ss.str() + LOC_MARK);
    }

    const int default_interval = endpoint.signal_interval;
    if (!interval) resolver.selectDefault(keys.rdma_signal_interval);
    endpoint.signal_interval = interval.value_or(default_interval);
    resolver.resolve(keys.rdma_signal_interval, endpoint.signal_interval,
                     default_interval);

    const auto default_mtu = mtuBytes(endpoint.path_mtu).value();
    const auto mtu = resolver.tryGet(bootstrap, keys.rdma_path_mtu);
    if (!mtu) resolver.selectDefault(keys.rdma_path_mtu);
    const size_t mtu_val = mtu.value_or(default_mtu);
    if (mtu_val == 4096)
        endpoint.path_mtu = IBV_MTU_4096;
    else if (mtu_val == 2048)
        endpoint.path_mtu = IBV_MTU_2048;
    else if (mtu_val == 1024)
        endpoint.path_mtu = IBV_MTU_1024;
    else
        endpoint.path_mtu = IBV_MTU_512;
    resolver.resolve(keys.rdma_path_mtu, mtuBytes(endpoint.path_mtu).value(),
                     default_mtu);

    // Optional per-pool QP layout (RFC #2568 step 2). Each entry defines a
    // named pool with its own QP count and link-layer SL/TC;
    // SelectionPolicy.qp_pool references these by name. Absent/empty => single
    // default pool (unchanged). The pool SL/TC live here in the RDMA config,
    // not in SelectionPolicy, to keep the link-layer QoS definition in the
    // transport layer; policies only reference a pool by name.
    endpoint.qp_pools.clear();
    const auto qp_pools_json = resolver.get(bootstrap, keys.rdma_qp_pools);
    for (const auto& pool_json : qp_pools_json) {
        if (!pool_json.is_object()) {
            LOG(WARNING) << "Ignore non-object entry in qp_pools";
            continue;
        }
        if (!pool_json.contains("name") || !pool_json["name"].is_string()) {
            LOG(WARNING) << "Ignore qp_pool entry without a string 'name'";
            continue;
        }
        QpPoolSegment seg;
        seg.name = pool_json["name"].get<std::string>();
        seg.num_qp = pool_json.value("num_qp", 0);
        if (seg.num_qp <= 0) {
            LOG(WARNING) << "Ignore qp_pool '" << seg.name
                         << "' with non-positive num_qp " << seg.num_qp;
            continue;
        }
        seg.service_level = pool_json.value("service_level", -1);
        seg.traffic_class = pool_json.value("traffic_class", -1);
        endpoint.qp_pools.push_back(std::move(seg));
    }
    if (!endpoint.qp_pools.empty()) {
        LOG(INFO) << "Configured " << endpoint.qp_pools.size()
                  << " QP pool(s) for per-class link-layer isolation";
    }

    auto& workers = params_->workers;
    workers.max_retry_count = conf_->get(
        "transports/rdma/workers/max_retry_count", workers.max_retry_count);
    workers.grace_period_ns = conf_->get(
        "transports/rdma/workers/grace_period_ns", workers.grace_period_ns);
    workers.rail_topo_path = conf_->get(
        "transports/rdma/workers/rail_topo_path", workers.rail_topo_path);

    const int default_block = workers.block_size;
    const auto block = resolver.tryGet(bootstrap, keys.rdma_block_size);
    if (!block) resolver.selectDefault(keys.rdma_block_size);
    workers.block_size = block.value_or(default_block);
    // planRdmaSlices treats a zero base block as one byte.
    resolver.resolve(keys.rdma_block_size,
                     workers.block_size == 0 ? 1 : workers.block_size,
                     default_block);
    workers.enable_smart_scheduling =
        resolver.get(*bundle.runtime->config, keys.rdma_smart_scheduling);

    params_->verbose = conf_->get("verbose", false);
    params_->log_slice_affinity =
        conf_->get("transports/rdma/log_slice_affinity", false);
    return Status::OK();
}

static bool isGpuDirectRdmaSupported(std::shared_ptr<Config> conf) {
    auto disable_gpu_direct =
        conf->get("transports/rdma/disable_gpu_direct_rdma", false);
    if (disable_gpu_direct) {
        return false;
    }
    // Intel XPU, Cambricon MLU, and modern NVIDIA CUDA drivers (when
    // nvidia_peermem is absent) export device buffers as dma-bufs. Buffers
    // that fail export or registration are not offered on RDMA and get staged.
    const auto platform_type = Platform::getLoader().type();
    if (platform_type == "xpu" || platform_type == "mlu" ||
        platform_type == "cuda") {
        auto& loader = IbvLoader::Instance();
        if (loader.available() && loader.sym().ibv_reg_dmabuf_mr != nullptr) {
            return true;
        }
    }
#ifdef USE_CUDA
    // Without DMA-BUF verbs, CUDA device memory needs the same peer-memory
    // path that RdmaContext::registerMemReg uses for this buffer.
    if (platform_type == "cuda")
        return useCudaPeerMemoryModule(/*dmabuf_unavailable=*/true);
#endif
    // Detect vendor GPUDirect/peer-memory drivers from /proc/modules.
    // NVIDIA: nvidia_peermem. AMD: peermem is built into amdgpu (linked with
    // ib_core), so the amdgpu module itself is the presence signal.
    // Hygon: the hycu driver provides the same peer-memory support.
    std::ifstream modules("/proc/modules");
    std::string line;
    while (std::getline(modules, line)) {
        const auto name_end = line.find(' ');
        const auto name =
            name_end == std::string::npos ? line : line.substr(0, name_end);
        if (name == "nvidia_peermem" || name == "amdgpu" || name == "hycu") {
            return true;
        }
    }
    return false;
}

RdmaTransport::RdmaTransport()
    : installed_(false),
      notify_worker_running_(false),
      notify_poll_interval_us_(10) {}  // Start at 10us

RdmaTransport::~RdmaTransport() { uninstall(); }

size_t RdmaTransport::initializeContexts() {
    context_set_.clear();
    context_name_lookup_.clear();
    // One slot per NicID: dev_id arrives as a NicID and subscripts both this
    // and BufferDesc::lkey, so a compacted layout would name the wrong RNIC.
    // Skipped NICs keep an inert context, which consumers reject via status().
    context_set_.reserve(local_topology_->getNicCount());
    size_t context_count = 0;
    for (size_t i = 0; i < local_topology_->getNicCount(); ++i) {
        auto entry = local_topology_->getNicEntry(i);
        if (entry->type == Topology::NIC_RDMA && isEfaDevice(entry->name)) {
            LOG(INFO) << "Skip EFA device " << entry->name
                      << " (not RC capable; use the fabric transport)";
        } else if (entry->type == Topology::NIC_RDMA) {
            auto context = std::make_shared<RdmaContext>(*this);
            if (context->construct(entry->name, params_) == 0) {
                context_name_lookup_[entry->name] = i;
                ++context_count;
                local_buffer_manager_.addDevice(context.get());
                context_set_.push_back(std::move(context));
                continue;
            }
            LOG(WARNING) << "Disable RDMA device " << entry->name << " because "
                         << "of initialization failure";
        }
        // A never-constructed context, not the one whose construct() failed:
        // the slot only has to stand in for the NicID, so it should not carry
        // a device name or an endpoint store it will never use.
        context_set_.push_back(std::make_shared<RdmaContext>(*this));
    }
    return context_count;
}

Status RdmaTransport::install(std::string& local_segment_name,
                              std::shared_ptr<ControlService> metadata,
                              std::shared_ptr<Topology> local_topology,
                              std::shared_ptr<Config> conf) {
    if (!conf) conf = std::make_shared<Config>();
    ConfigResolver resolver;
    const auto bundle = buildTentConfigBundle(*conf);
    return installWithConfig(local_segment_name, metadata, local_topology, conf,
                             bundle, resolver);
}

Status RdmaTransport::installWithConfig(
    std::string& local_segment_name, std::shared_ptr<ControlService> metadata,
    std::shared_ptr<Topology> local_topology, std::shared_ptr<Config> conf,
    const TentConfigBundle& bundle, ConfigResolver& resolver) {
    if (installed_) {
        return Status::InvalidArgument(
            "RDMA transport has been installed" LOC_MARK);
    }

    if (!IbvLoader::Instance().available()) {
        return Status::InvalidArgument("RDMA transport not available" LOC_MARK);
    }

    if (local_topology == nullptr ||
        !local_topology->getNicCount(Topology::NIC_RDMA)) {
        return Status::DeviceNotFound(
            "No RDMA device found in topology" LOC_MARK);
    }

    conf_ = conf;
    params_ = std::make_shared<RdmaParams>();
    auto param_status = convertConfToRdmaParams(bundle, resolver);
    if (!param_status.ok()) return param_status;
    metadata_ = metadata;
    local_segment_name_ = local_segment_name;
    local_topology_ = local_topology;

    // In dual-NIC environments (e.g. separate TCP and RDMA interfaces),
    // transports/rdma/bind_address allows NIC paths to use an
    // RDMA-reachable IP while local_segment_name_ keeps the
    // TCP-reachable address for P2P.
    const auto rdma_bind_addr = conf_->get("transports/rdma/bind_address", "");
    if (!rdma_bind_addr.empty()) {
        const uint16_t default_port = getRdmaBindDefaultPort(*conf_);
        auto [host_name, port] =
            parseHostNameWithPort(local_segment_name, default_port);
        rdma_server_name_ = rdma_bind_addr + ":" + std::to_string(port);
        LOG(INFO) << "RdmaTransport(TENT): using RDMA bind address "
                  << rdma_server_name_
                  << " (TCP address: " << local_segment_name_ << ")";
    } else {
        rdma_server_name_ = local_segment_name_;
    }

    local_buffer_manager_.setTopology(local_topology);
    const bool context_empty = initializeContexts() == 0;
    const bool topology_empty = local_topology_->empty();
    if (context_empty || topology_empty) {
        const char* error_message = "No RDMA device initialized successfully";
        uninstall();
        return Status::DeviceNotFound(std::string(error_message) + LOC_MARK);
    }

    // Capture before the worker monitor can refresh GIDs or link state.
    observeDeviceSettings(resolver);
    if (conf_->get("verbose", false)) {
        local_topology_->print();
    }
    setupLocalSegment();

    metadata_->setBootstrapRdmaCallback(
        std::bind(&RdmaTransport::onSetupRdmaConnections, this,
                  std::placeholders::_1, std::placeholders::_2));

    workers_ = std::make_unique<Workers>(this);
    workers_->start();

    // Start notification worker thread
    if (params_->endpoint.enable_notifications) {
        notify_wakeup_fd_ = eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK);
        if (notify_wakeup_fd_ < 0)
            PLOG(WARNING) << "eventfd for the notification worker, polling the "
                             "notification CQs";
        notify_worker_running_ = true;
        notify_worker_ = std::thread(&RdmaTransport::notifyWorkerThread, this);
    }

    installed_ = true;
    caps.dram_to_dram = true;
    if (isGpuDirectRdmaSupported(conf_)) {
        caps.dram_to_gpu = true;
        caps.gpu_to_dram = true;
        caps.gpu_to_gpu = true;
    }
    recordSettings(resolver);
    return Status::OK();
}

void RdmaTransport::observeDeviceSettings(ConfigResolver& resolver) const {
    const auto& keys = TentConfigKeys::all();
    const auto requested_gid = resolver.resolved(keys.rdma_gid_index);
    const auto requested_cqe = resolver.resolved(keys.rdma_max_cqe);
    for (const auto& context : context_set_) {
        const auto status = context->status();
        if (status != RdmaContext::DEVICE_ENABLED &&
            status != RdmaContext::DEVICE_PAUSED)
            continue;
        const auto name = context->name();
        const char* state = status == RdmaContext::DEVICE_PAUSED
                                ? "DEVICE_PAUSED"
                                : "DEVICE_ENABLED";
        const int gid = context->gidIndex();
        resolver.observeDevice(
            keys.rdma_gid_index, name,
            gid >= 0 ? std::optional<int>(gid) : std::nullopt,
            requested_gid && *requested_gid < 0 ? "auto_selected" : nullptr,
            state);
        const auto limit = dataCqLimit(*context);
        resolver.observeDevice(keys.rdma_max_cqe, name, limit,
                               limit && requested_cqe && *limit < *requested_cqe
                                   ? "device_limit"
                                   : nullptr,
                               state);
    }
}

void RdmaTransport::recordSettings(ConfigResolver& resolver) const {
    const auto& keys = TentConfigKeys::all();
    const auto& endpoint = params_->endpoint;
    resolver.record(keys.rdma_num_lanes, params_->num_lanes);
    for (const auto* key : {&keys.rdma_num_cq_list, &keys.rdma_qp_mul_factor,
                            &keys.rdma_num_workers}) {
        if (!resolver.configured(*key)) continue;
        const auto value = resolver.resolved(*key);
        if (value && *value > 0)
            resolver.record(*key, params_->num_lanes);
        else
            resolver.record(*key, nullptr, "inactive");
    }

    // Endpoint QPs are lazy. Report the software layout and shared limits,
    // not a claim about how many QPs the hardware has allocated.
    const auto layout =
        computeQpPoolSegments(endpoint.qp_pools, endpoint.qp_mul_factor);
    if (layout.valid) resolver.record(keys.rdma_data_qp_count, layout.total_qp);
    resolver.record(keys.rdma_port, params_->device.port);
    resolver.record(keys.rdma_max_qp_wr, endpoint.max_qp_wr, "device_limit");
    resolver.record(keys.rdma_max_sge, endpoint.max_sge, "device_limit");
    if (auto mtu = mtuBytes(endpoint.path_mtu))
        resolver.record(keys.rdma_path_mtu, *mtu, "device_limit");
    else
        resolver.record(keys.rdma_path_mtu, nullptr, "unavailable");
    resolver.record(keys.rdma_signal_interval,
                    endpoint.effectiveSignalInterval(), "qp_depth_limit");
    const auto block = params_->workers.block_size;
    if (block < 0)
        resolver.record(keys.rdma_block_size, nullptr, "unavailable");
    else
        resolver.record(keys.rdma_block_size, std::max(1, block));
    resolver.record(keys.rdma_enable_notifications,
                    notify_worker_running_.load());
    resolver.record(keys.rdma_smart_scheduling,
                    workers_->getDeviceSelector()->getSmartSelection());
}

Status RdmaTransport::quiesce() {
    uint64_t timeout_ns = kDefaultRdmaQuiesceTimeoutNs;
    if (conf_) {
        timeout_ns = conf_->get("transports/rdma/max_timeout_ns", timeout_ns);
    }
    Status drain = Status::OK();
    if (workers_) {
        drain = workers_->quiesce(timeout_ns);
        if (!drain.ok()) {
            LOG(ERROR) << "RDMA workers quiesce failed: " << drain.ToString();
        }
    }
    const Status sync =
        Platform::getLoader().synchronizeDevices(local_topology_.get());
    if (!sync.ok()) {
        LOG(WARNING) << "RDMA dest-GPU sync during quiesce failed: "
                     << sync.ToString();
    }
    return drain;
}

Status RdmaTransport::uninstall() {
    // ControlService may still receive BootstrapRdma RPCs while uninstall is
    // running. Unregister and drain the callback before destroying workers,
    // contexts, and other state used by onSetupRdmaConnections(). Keep this
    // outside installed_ so partially-installed transports are covered too.
    if (metadata_) metadata_->setBootstrapRdmaCallback(nullptr);

    // Drain CQ and dest-GPU visibility while MRs and QPs are still alive.
    // Idempotent when deconstruct() already called quiesce().
    (void)quiesce();

    if (installed_) {
        // Stop notification worker thread
        notify_worker_running_ = false;
        if (notify_wakeup_fd_ >= 0) {
            const uint64_t wake = 1;
            if (write(notify_wakeup_fd_, &wake, sizeof(wake)) < 0)
                PLOG(WARNING) << "write to the notification worker eventfd";
        }
        if (notify_worker_.joinable()) {
            notify_worker_.join();
        }
        drainNotifyEvents();
        if (notify_wakeup_fd_ >= 0) {
            close(notify_wakeup_fd_);
            notify_wakeup_fd_ = -1;
        }

        workers_.reset();
        // Workers joined: nothing can name an orphan any more.
        {
            std::lock_guard<std::mutex> guard(orphan_slice_mutex_);
            for (auto& orphan : orphan_slices_)
                RdmaSliceStorage::Get().deallocate(orphan.slice);
            orphan_slices_.clear();
            orphans_pending_.store(false, std::memory_order_release);
        }
        metadata_.reset();
        local_buffer_manager_.clear();
        context_set_.clear();
        context_name_lookup_.clear();
        installed_ = false;
    }
    return Status::OK();
}

Status RdmaTransport::allocateSubBatch(SubBatchRef& batch, size_t max_size) {
    auto rdma_batch = Slab<RdmaSubBatch>::Get().allocate();
    if (!rdma_batch)
        return Status::InternalError(
            "Unable to allocate RDMA sub-batch" LOC_MARK);
    batch = rdma_batch;
    rdma_batch->task_list.reserve(max_size);
    rdma_batch->slices.reserve(max_size);
    rdma_batch->max_size = max_size;
    return Status::OK();
}

bool RdmaSubBatch::drainedForReuse(bool) const {
    for (auto* task : task_list)
        if (__atomic_load_n(&task->status_word, __ATOMIC_ACQUIRE) == PENDING)
            return false;
    // Workers may have relinked the submission chains. Use the same
    // ownership list as recycleSubBatch, including slices no longer linked.
    if (!slices.empty()) {
        for (auto* slice : slices)
            if (slice->completions_owed.load(std::memory_order_acquire) != 0)
                return false;
        return true;
    }
    for (auto* head : slice_chain)
        for (auto* slice = head; slice; slice = slice->next)
            if (slice->completions_owed.load(std::memory_order_acquire) != 0)
                return false;
    return true;
}

Status RdmaTransport::recycleSubBatch(SubBatchRef& batch) {
    auto rdma_batch = dynamic_cast<RdmaSubBatch*>(batch);
    if (!rdma_batch)
        return Status::InvalidArgument("Invalid RDMA sub-batch" LOC_MARK);
    // Settle what an earlier free left behind before adding to it: an orphan
    // whose handler has since finished is freed here rather than waiting for
    // the monitor's next second.
    if (orphans_pending_.load(std::memory_order_acquire))
        reapOrphanSlices(/*on_tick=*/false);
    // The tasks and slices of a large batch are no longer in cache. Fetch a
    // few ahead so their misses overlap instead of following one another.
    constexpr size_t kPrefetchAhead = 8;
    auto& tasks = rdma_batch->task_list;
    auto task_storage = RdmaTaskStorage::Get().local();
    for (size_t i = 0; i < tasks.size(); ++i) {
        auto* task = tasks[i];
        if (i + kPrefetchAhead < tasks.size())
            __builtin_prefetch(tasks[i + kPrefetchAhead], 1);
        // Release the batch's reference. Once the batch is terminal it is
        // usually the last one; only a holder can add or drop a reference,
        // so seeing 1 means no other thread can still touch the task, and it
        // goes back without a locked read-modify-write per task, which would
        // keep this loop's cache misses from overlapping.
        if (task->ref_count.load(std::memory_order_acquire) == 1)
            task_storage.deallocate(task);
        else
            task->deref();
    }
    rdma_batch->task_list.clear();
    // A slice still owed a completion cannot go back to the slab: its
    // address is a live work-request id, and the next transfer would get
    // that storage, so the stale completion would resolve somebody else's
    // slice and report bytes that never moved. The batch being terminal
    // does not rule this out -- a timeout resolves a slice while its work
    // request is live. Hand those over; the batch itself is freed now.
    std::vector<OrphanSlice> orphans;
    auto slice_storage = RdmaSliceStorage::Get().local();
    auto release_slice = [&](RdmaSlice* slice) {
        if (slice->completions_owed.load(std::memory_order_acquire) > 0) {
            slice->next = nullptr;  // it leaves the chain behind
            orphans.push_back({slice, 0});
        } else {
            slice_storage.deallocate(slice);
        }
    };
    if (!rdma_batch->slices.empty()) {
        auto& slices = rdma_batch->slices;
        for (size_t i = 0; i < slices.size(); ++i) {
            if (i + kPrefetchAhead < slices.size()) {
                const char* ahead =
                    reinterpret_cast<const char*>(slices[i + kPrefetchAhead]);
                for (size_t line = 0; line < sizeof(RdmaSlice); line += 64)
                    __builtin_prefetch(ahead + line, 1);
            }
            release_slice(slices[i]);
        }
    } else {
        // A sub-batch whose chains were not built by submitTransferTasks().
        for (auto slice : rdma_batch->slice_chain) {
            while (slice) {
                auto next = slice->next;
                release_slice(slice);
                slice = next;
            }
        }
    }
    rdma_batch->slices.clear();
    rdma_batch->slice_chain.clear();
    if (!orphans.empty()) {
        std::lock_guard<std::mutex> guard(orphan_slice_mutex_);
        orphan_slices_.insert(orphan_slices_.end(), orphans.begin(),
                              orphans.end());
        orphans_pending_.store(true, std::memory_order_release);
    }
    return Status::OK();
}

Status RdmaTransport::freeSubBatch(SubBatchRef& batch) {
    CHECK_STATUS(recycleSubBatch(batch));
    Slab<RdmaSubBatch>::Get().deallocate(static_cast<RdmaSubBatch*>(batch));
    batch = nullptr;
    return Status::OK();
}

static constexpr uint64_t kSmallSliceBytes = 64 * 1024;

static int leastBusyWorker(const Workers& workers,
                           const std::vector<RdmaSliceList>& unsent,
                           int first_worker) {
    const int num_workers = static_cast<int>(unsent.size());
    int least_busy = 0;
    int64_t fewest_slices = std::numeric_limits<int64_t>::max();
    for (int i = 0; i < num_workers; ++i) {
        const int worker = (first_worker + i) % num_workers;
        const int64_t slices =
            unsent[worker].num_slices + workers.inflightSlices(worker);
        if (slices < fewest_slices) {
            least_busy = worker;
            fewest_slices = slices;
        }
    }
    return least_busy;
}

Status RdmaTransport::submitTransferTasks(
    SubBatchRef batch, const std::vector<Request>& request_list) {
    return submitTransferRange(batch, request_list);
}

Status RdmaTransport::submitTransferRange(
    SubBatchRef batch, std::span<const Request> request_list) {
    auto rdma_batch = dynamic_cast<RdmaSubBatch*>(batch);
    if (!rdma_batch)
        return Status::InvalidArgument("Invalid RDMA sub-batch" LOC_MARK);
    if (request_list.size() + rdma_batch->task_list.size() >
        rdma_batch->max_size)
        return Status::TooManyRequests("Exceed batch capacity" LOC_MARK);

    const size_t default_block_size = params_->workers.block_size;
    const int num_workers = params_->workers.num_workers;
    const size_t steady_watermark = params_->endpoint.max_qp_wr;
    // Lower first-flush watermark to reduce worker first-post latency
    const size_t first_watermark =
        steady_watermark / num_workers + (steady_watermark % num_workers != 0);
    std::vector<size_t> watermarks(num_workers, first_watermark);
    std::vector<RdmaSliceList> slice_lists(num_workers);
    std::vector<RdmaSlice*> slice_tails(num_workers, nullptr);
    auto enqueue_ts = getCurrentTimeInNano();

    auto flush_lane = [&](int lane) {
        auto& list = slice_lists[lane];
        if (!list.first) return;
        rdma_batch->slice_chain.push_back(list.first);
        auto status = workers_->submit(list, lane);
        if (status.ok()) {
            watermarks[lane] = steady_watermark;
        } else {
            // Earlier chunks may already be posted. Resolve only this rejected
            // chunk. Otherwise, a synchronous group failure would resubmit that
            // prefix.
            LOG(ERROR) << "Unable to enqueue RDMA slices: "
                       << status.ToString();
            for (auto* slice = list.first; slice; slice = slice->next) {
                const int dev = slice->charged_dev.exchange(-1);
                if (dev >= 0)
                    workers_->getDeviceSelector()->release(dev, slice->length,
                                                           0.0);
                updateSliceStatus(slice, FAILED);
            }
        }
        list = {};
        slice_tails[lane] = nullptr;
    };

    // Distribute starting worker across threads to avoid contention
    static std::atomic<int> g_caller_threads(0);
    thread_local int tl_caller_id = g_caller_threads.fetch_add(1);
    int next_worker_idx = tl_caller_id;
    // Consecutive single-slice requests go to one worker in runs. Their
    // tasks and slices are a few cache lines each and lie next to each other
    // in memory, so a worker then walks straight through its own lines
    // instead of sharing every one of them with the next worker. A short
    // list still spreads over all workers.
    const size_t run_length = std::clamp<size_t>(
        request_list.size() / (2 * num_workers), 1, first_watermark);
    size_t in_run = 0;
    auto task_storage = RdmaTaskStorage::Get().local();
    auto slice_storage = RdmaSliceStorage::Get().local();
    for (auto& request : request_list) {
        bool flush_ready = false;
        auto opcode = request.opcode;
        // A write takes at most 32 slices whatever the memory; only a read
        // asks the platform, which on a GPU platform is a driver call.
        size_t max_slice_count = 64;
        if (opcode == Request::WRITE ||
            Platform::getLoader().getMemoryType(request.source) == MTYPE_CUDA)
            max_slice_count = 32;
        auto* task = task_storage.allocate();
        rdma_batch->task_list.push_back(task);
        task->request = request;
        task->device_mask = rdma_batch->device_mask;
        if (!rdma_batch->qp_pool.empty())
            task->qp_pool = rdma_batch->qp_pool;  // RFC #2568 step 3
        task->num_slices = 0;
        task->status_word = PENDING;
        task->transferred_bytes = 0;
        task->success_slices.store(0, std::memory_order_relaxed);
        task->resolved_slices.store(0, std::memory_order_relaxed);
        task->first_error = PENDING;
        task->cancel_requested.store(false, std::memory_order_relaxed);

        const auto plan =
            planRdmaSlices(request.length, default_block_size, max_slice_count);
        const uint64_t block_size = plan.block_size;
        const uint64_t num_slices = plan.count;
        // One reference for the batch and one for each slice. No other
        // thread can reach the task before its slices are handed to a worker
        // below, and that hand-off publishes this plain store. An atomic add
        // per reference is a locked instruction, which also waits for the
        // stores to the newly allocated task and slices to complete.
        task->ref_count.store(static_cast<int>(1 + num_slices),
                              std::memory_order_relaxed);

        std::vector<int> slice_dev_ids;
        // Only if a single request is enough, we perform aggregated allocation
        if (num_slices >= max_slice_count / 2) {
            auto status = workers_->allocateDevices(
                request, static_cast<uint32_t>(num_slices), block_size,
                task->device_mask, slice_dev_ids);
            if (!status.ok()) {
                LOG(WARNING)
                    << "Device quota allocation failed: " << status.message();
            }
        }

        const bool large_single_slice =
            num_slices == 1 && request.length > kSmallSliceBytes;
        const bool in_runs = num_slices == 1 && !large_single_slice;
        if (large_single_slice)
            next_worker_idx =
                leastBusyWorker(*workers_, slice_lists, tl_caller_id);

        uint64_t offset = 0;
        for (uint64_t slice_idx = 0; slice_idx < num_slices; ++slice_idx) {
            // The last slice takes what is left, which is a block plus a
            // folded-in tail when the plan folded one; every other slice is
            // exactly a block. See planRdmaSlices().
            uint64_t length = (slice_idx + 1 == num_slices)
                                  ? request.length - offset
                                  : block_size;
            // The slab hands out a newly constructed slice: no retries, no
            // device charged or posted, no lane, no endpoint, not linked.
            // Only what differs from that is written, with plain stores, as
            // nothing else can see the slice before the hand-off.
            auto slice = slice_storage.allocate();
            rdma_batch->slices.push_back(slice);
            slice->source_addr = (char*)request.source + offset;
            slice->target_addr = request.target_offset + offset;
            slice->length = length;
            slice->task = task;
            slice->word = PENDING;
            slice->enqueue_ts = enqueue_ts;
            slice->priority = request.priority;  // Copy priority from request
            task->num_slices++;
            if (slice_idx < slice_dev_ids.size()) {
                slice->source_dev_id = slice_dev_ids[slice_idx];
                slice->charged_dev.store(slice->source_dev_id,
                                         std::memory_order_relaxed);
            }
            offset += length;
            int part_id = next_worker_idx % num_workers;
            auto& list = slice_lists[part_id];
            auto& tail = slice_tails[part_id];
            list.num_slices++;
            if (static_cast<size_t>(list.num_slices) >= watermarks[part_id])
                flush_ready = true;
            if (!in_runs || ++in_run == run_length) {
                next_worker_idx++;
                in_run = 0;
            }
            if (list.first) {
                tail->next = slice;
                tail = slice;
            } else {
                list.first = tail = slice;
            }
        }
        // Flush a chunk to pipeline task slice submission and worker posting
        // Publish only after this task's slice count and references are
        // finalized
        if (flush_ready) {
            for (int i = 0; i < num_workers; ++i) {
                if (static_cast<size_t>(slice_lists[i].num_slices) >=
                    watermarks[i])
                    flush_lane(i);
            }
        }
    }

    for (int i = 0; i < num_workers; ++i) flush_lane(i);
    return Status::OK();
}

void RdmaTransport::reapOrphanSlices(bool on_tick) {
    // Taken whole so the scan runs outside the lock: expired() reaches the
    // endpoint's control block, which is a cache miss per slice once a spell
    // of timeouts has filled this up. Survivors are compacted in place and
    // the same buffer goes back, so a tick allocates nothing. A batch freed
    // meanwhile appends to the emptied vector; those are kept too, and
    // nothing here reads the order.
    std::vector<OrphanSlice> taken;
    {
        std::lock_guard<std::mutex> guard(orphan_slice_mutex_);
        taken.swap(orphan_slices_);
    }
    if (taken.empty()) return;

    size_t kept = 0;
    size_t warned = 0;
    for (auto& orphan : taken) {
        auto* slice = orphan.slice;
        // The completion has been handled, or its endpoint is gone -- a
        // provider clears a queue pair's completions when it is destroyed
        // (mlx5 and mlx4 do), so none can name this slice afterwards.
        // Exactly zero: a handler pays on its way out and submitSlices()
        // counts the post under the queue pair lock that handler needs, so
        // the count never goes negative; if it ever did, holding on is the
        // safe way to be wrong.
        const int owed =
            slice->completions_owed.load(std::memory_order_acquire);
        if (owed == 0 || slice->ep_weak_ptr.expired()) {
            RdmaSliceStorage::Get().deallocate(slice);
            continue;
        }
        // Still held, so its endpoint is still alive: a queue pair the
        // teardown has not destroyed. Say so once, then keep holding -- an
        // age cap would free a slice the completion queue may yet name.
        if (on_tick && ++orphan.passes == orphan_warn_after_passes_) {
            ++warned;
            LOG(WARNING) << "Orphaned slice " << slice << " still owes " << owed
                         << " completion(s) after " << orphan.passes
                         << " reap passes and its endpoint is still alive; "
                            "held until the queue pair is destroyed -- see "
                            "the endpoint teardown log for why it is not";
        }
        taken[kept++] = orphan;
    }
    taken.resize(kept);

    std::lock_guard<std::mutex> guard(orphan_slice_mutex_);
    orphan_warnings_ += warned;
    if (!orphan_slices_.empty())
        taken.insert(taken.end(), orphan_slices_.begin(), orphan_slices_.end());
    orphan_slices_.swap(taken);
    orphans_pending_.store(!orphan_slices_.empty(), std::memory_order_release);
}

Status RdmaTransport::getTransferStatus(SubBatchRef batch, int task_id,
                                        TransferStatus& status) {
    // Runs for every task of every poll, so without a checked cast.
    auto rdma_batch = static_cast<RdmaSubBatch*>(batch);
    if (task_id < 0 || task_id >= (int)rdma_batch->task_list.size()) {
        return Status::InvalidArgument("Invalid task ID" LOC_MARK);
    }
    auto* task = rdma_batch->task_list[task_id];
    status = TransferStatus{task->status_word, task->transferred_bytes};
    return Status::OK();
}

Status RdmaTransport::cancelTransferTask(SubBatchRef batch, int task_id) {
    auto* rdma_batch = dynamic_cast<RdmaSubBatch*>(batch);
    if (!rdma_batch) {
        return Status::InvalidArgument("Invalid RDMA sub-batch" LOC_MARK);
    }
    if (task_id < 0 || task_id >= (int)rdma_batch->task_list.size()) {
        return Status::InvalidArgument("Invalid task ID" LOC_MARK);
    }
    auto* task = rdma_batch->task_list[task_id];
    if (task->status_word != PENDING) return Status::OK();
    return workers_->cancel(task);
}

Status RdmaTransport::getNicLoadStats(std::vector<NicLoadStats>& stats) const {
    return workers_->getDeviceSelector()->getNicLoadStats(stats);
}

bool RdmaTransport::warmupMemory(void* addr, size_t length) {
    if (length < kMrWarmupMinBytes) return false;
    // Warm-up is a plain ibv_reg_mr; device memory has no host pages.
    const auto memory_type = Platform::getLoader().getMemoryType(addr);
    if (memory_type == MTYPE_XPU || memory_type == MTYPE_MLU ||
        memory_type == MTYPE_CUDA || memory_type == MTYPE_TPU)
        return false;
    unsigned hwc = std::thread::hardware_concurrency();
    if (hwc < 4) return false;
    RdmaContext* warmup_ctx = nullptr;
    for (auto& ctx : context_set_) {
        if (ctx && ctx->status() == RdmaContext::DEVICE_ENABLED) {
            warmup_ctx = ctx.get();
            break;
        }
    }
    if (!warmup_ctx) return false;
    int ret = warmupMrRegistrationParallel(warmup_ctx, addr, length);
    if (ret != 0) {
        LOG(WARNING) << "MR warm-up failed (rc=" << ret
                     << "), falling back to cold registration";
        return false;
    }
    VLOG(1) << "MR warm-up succeeded for " << length << " bytes";
    return true;
}

Status RdmaTransport::addMemoryBuffer(BufferDesc& desc,
                                      const MemoryOptions& options) {
    CHECK_STATUS(local_buffer_manager_.addBuffer(desc, options));
    desc.transports.push_back(TransportType::RDMA);
    return Status::OK();
}

Status RdmaTransport::addMemoryBuffer(std::vector<BufferDesc>& desc_list,
                                      const MemoryOptions& options) {
    CHECK_STATUS(local_buffer_manager_.addBuffer(desc_list, options));
    for (auto& desc : desc_list) {
        desc.transports.push_back(TransportType::RDMA);
    }
    return Status::OK();
}

Status RdmaTransport::removeMemoryBuffer(BufferDesc& desc) {
    return local_buffer_manager_.removeBuffer(desc);
}

Status RdmaTransport::refreshLocalDeviceDesc(const std::string& device_name,
                                             uint32_t lid,
                                             const std::string& gid) {
    if (!metadata_)
        return Status::InvalidArgument(
            "RDMA metadata is not initialized" LOC_MARK);

    auto& manager = metadata_->segmentManager();
    bool existed = false;
    uint32_t previous_lid = 0;
    std::string previous_gid;
    CHECK_STATUS(manager.updateLocal([&](SegmentDesc& segment) -> Status {
        if (segment.type != SegmentType::Memory)
            return Status::InvalidArgument(
                "Local segment is not a memory segment" LOC_MARK);
        auto* device = segment.findDevice(device_name);
        if (!device) {
            auto& detail = std::get<MemorySegmentDesc>(segment.detail);
            DeviceDesc added;
            added.name = device_name;
            added.lid = lid;
            added.gid = gid;
            detail.devices.push_back(std::move(added));
            return Status::OK();
        }
        existed = true;
        previous_lid = device->lid;
        previous_gid = device->gid;
        device->lid = lid;
        device->gid = gid;
        return Status::OK();
    }));

    auto status = manager.synchronizeLocal();
    if (status.ok()) return status;

    auto rollback = manager.updateLocal([&](SegmentDesc& segment) -> Status {
        if (segment.type != SegmentType::Memory)
            return Status::InvalidArgument(
                "Local segment is not a memory segment" LOC_MARK);
        auto& devices = std::get<MemorySegmentDesc>(segment.detail).devices;
        auto it = std::find_if(devices.begin(), devices.end(),
                               [&](const DeviceDesc& device) {
                                   return device.name == device_name;
                               });
        if (it == devices.end()) return Status::OK();
        if (!existed) {
            devices.erase(it);
        } else {
            it->lid = previous_lid;
            it->gid = previous_gid;
        }
        return Status::OK();
    });
    if (!rollback.ok()) {
        LOG(ERROR) << "Failed to roll back RDMA address metadata for "
                   << device_name << ": " << rollback.ToString();
    }
    return status;
}

Status RdmaTransport::setupLocalSegment() {
    auto& manager = metadata_->segmentManager();
    CHECK_STATUS(manager.updateLocal([&](SegmentDesc& segment) -> Status {
        // Store RDMA server name for dual-NIC setups; when it differs from
        // local_segment_name_ the peer will use it for NIC path construction.
        if (rdma_server_name_ != local_segment_name_) {
            segment.rdma_server_name = rdma_server_name_;
        }
        auto& detail = std::get<MemorySegmentDesc>(segment.detail);
        for (auto& context : context_set_) {
            if (context->status() != RdmaContext::DEVICE_ENABLED) continue;
            DeviceDesc device_desc;
            device_desc.name = context->name();
            const auto address = context->address();
            device_desc.lid = address.lid;
            device_desc.gid = address.gid;
            detail.devices.push_back(device_desc);
        }
        return Status::OK();
    }));
    return manager.synchronizeLocal();
}

int RdmaTransport::onSetupRdmaConnections(const BootstrapDesc& peer_desc,
                                          BootstrapDesc& local_desc) {
    auto local_nic_name = getNicNameFromNicPath(peer_desc.peer_nic_path);
    if (local_nic_name.empty() || !context_name_lookup_.count(local_nic_name)) {
        std::stringstream ss;
        ss << "No device found in local segment: " << local_nic_name;
        LOG(ERROR) << ss.str();
        local_desc.reply_msg = ss.str();
        return -1;
    }
    auto index = context_name_lookup_[local_nic_name];
    auto context = context_set_[index];
    auto ctx_status = context->status();
    if (ctx_status != RdmaContext::DEVICE_ENABLED) {
        std::stringstream ss;
        ss << "Device is not ready: " << peer_desc.local_nic_path;
        LOG(ERROR) << ss.str();
        local_desc.reply_msg = ss.str();
        return -1;
    }
    // Endpoints are never reset. A peer process that reused the same nic path
    // (same IP:port after a restart) hits an EP_READY endpoint whose QPs no
    // longer exist. accept() retires it and the next getOrInsert() creates a
    // fresh one. Do that retry inside this RPC so the initiator receives a
    // valid GID instead of an empty bootstrap reply.
    auto store = context->endpointStore();
    constexpr int kMaxAcceptAttempts = 2;
    for (int attempt = 0; attempt < kMaxAcceptAttempts; ++attempt) {
        auto endpoint = store->getOrInsert(peer_desc.local_nic_path);
        if (!endpoint) {
            std::stringstream ss;
            ss << "Cannot allocate endpoint: " << peer_desc.local_nic_path;
            LOG(ERROR) << ss.str();
            local_desc.reply_msg = ss.str();
            return -1;
        }
        local_desc = BootstrapDesc();
        auto status = endpoint->accept(peer_desc, local_desc);
        if (status.ok()) {
            local_desc.reply_msg.clear();
            return 0;
        }
        const auto ep_status = endpoint->status();
        const bool retired = ep_status == RdmaEndPoint::EP_DESTROYING ||
                             ep_status == RdmaEndPoint::EP_DESTROYED;
        if (retired) {
            store->remove(endpoint.get());
            if (attempt + 1 < kMaxAcceptAttempts) {
                LOG(INFO) << "Retrying RDMA bootstrap after retiring stale "
                             "endpoint for "
                          << peer_desc.local_nic_path;
                continue;
            }
        }
        LOG(ERROR) << status.ToString();
        local_desc.reply_msg = status.ToString();
        return -1;
    }

    return -1;
}

std::shared_ptr<RdmaEndPoint> RdmaTransport::getEndpoint(SegmentID target_id,
                                                         int device_id,
                                                         Status* failure) {
    std::string rpc_server_addr, target_seg_name, target_dev_name,
        target_nic_path_name;

    auto status = metadata_->segmentManager().withCachedSegment(
        target_id, [&](SegmentDesc* segment) {
            if (segment->type != SegmentType::Memory) {
                return Status::NeedsRefreshCache(
                    "Segment type is not Memory" LOC_MARK);
            }

            if (target_id != LOCAL_SEGMENT_ID) {
                rpc_server_addr = segment->rpc_server_addr;
            }

            auto topo = &std::get<MemorySegmentDesc>(segment->detail).topology;
            target_seg_name = segment->name;
            target_nic_path_name = segment->nicPathServerName();
            target_dev_name = topo->getNicName(device_id);
            if (target_seg_name.empty() || target_dev_name.empty()) {
                return Status::NeedsRefreshCache(
                    "Empty target segment or device name" LOC_MARK);
            }
            return Status::OK();
        });

    if (!status.ok()) {
        LOG(ERROR) << status.ToString();
        if (failure) *failure = status;
        return nullptr;
    }

    // context_set_ is NicID-indexed, so slot 0 may be inert; take the first
    // enabled context instead.
    RdmaContext* context = nullptr;
    for (auto& ctx : context_set_) {
        if (ctx->status() == RdmaContext::DEVICE_ENABLED) {
            context = ctx.get();
            break;
        }
    }
    if (!context) {
        if (failure) {
            *failure =
                Status::DeviceNotFound("No enabled RDMA context" LOC_MARK);
        }
        return nullptr;
    }
    std::shared_ptr<RdmaEndPoint> endpoint;
    std::string peer_name = MakeNicPath(target_nic_path_name, target_dev_name);
    endpoint = context->endpointStore()->getOrInsert(peer_name);
    if (!endpoint) {
        LOG(ERROR) << "Cannot allocate endpoint " << peer_name;
        if (failure) {
            *failure =
                Status::InternalError("Cannot allocate endpoint" LOC_MARK);
        }
        return nullptr;
    }
    if (endpoint->status() != RdmaEndPoint::EP_READY) {
        auto status = endpoint->connect(target_seg_name, target_dev_name,
                                        rpc_server_addr);
        if (!status.ok()) {
            thread_local uint64_t tl_last_output_ts = 0;
            uint64_t current_ts = getCurrentTimeInNano();
            if (current_ts - tl_last_output_ts > 10000000000ull) {
                tl_last_output_ts = current_ts;
                LOG(ERROR) << "Unable to connect endpoint " << peer_name << ": "
                           << status.ToString();
            }
            if (failure) *failure = status;
            return nullptr;
        }
    }
    return endpoint;
}

Status RdmaTransport::notifyStatusForEndpointFailure(const Status& failure) {
    if (failure.IsRpcServiceError()) {
        return Status::RpcServiceError(
            "RDMA notification endpoint bootstrap failed; peer control "
            "plane unreachable, not falling back to RPC: " +
            std::string{failure.message()} + LOC_MARK);
    }
    return Status::DeviceNotFound("RDMA notification endpoint unavailable: " +
                                  std::string{failure.message()} + LOC_MARK);
}

Status RdmaTransport::sendNotification(SegmentID target_id,
                                       const Notification& notify) {
    // Both failures below mean nothing left this host. Unless the bootstrap
    // RPC itself failed (see notifyStatusForEndpointFailure), the engine may
    // still reach the peer over the control plane, so they are reported with
    // codes TransferEngineImpl::sendNotification() recognizes as "channel
    // unavailable" rather than as a generic internal error.
    if (!params_->endpoint.enable_notifications)
        return Status::RdmaError("RDMA notifications are disabled" LOC_MARK);
    Status failure;
    auto endpoint = getEndpoint(target_id, LOCAL_SEGMENT_ID, &failure);
    if (!endpoint) return notifyStatusForEndpointFailure(failure);
    // Notify QP not connected (the peer has none, or it was disabled after a
    // fault), or the post itself was refused.
    if (!endpoint->sendNotification(notify.name, notify.msg)) {
        return Status::RdmaError(
            "RDMA notification channel unavailable" LOC_MARK);
    }
    return Status::OK();
}

Status RdmaTransport::receiveNotification(
    std::vector<Notification>& notify_list) {
    std::lock_guard<std::mutex> lock(notify_mutex_);
    if (notify_list_.empty()) {
        return Status::OK();
    }
    notify_list = std::move(notify_list_);
    notify_list_.clear();
    return Status::OK();
}

void RdmaTransport::addNotificationToQueue(const std::string& name,
                                           const std::string& msg) {
    std::lock_guard<std::mutex> lock(notify_mutex_);
    notify_list_.emplace_back(name, msg);
}

namespace {
// The notify QP carries its own host-memory send/recv buffers, so a local
// length/protection/WQE fault is confined to notification state. The data QPs
// of the same endpoint use separate WRs and MRs.
bool isNotifyLocalFault(ibv_wc_status status) {
    switch (status) {
        case IBV_WC_LOC_LEN_ERR:
        case IBV_WC_LOC_QP_OP_ERR:
        case IBV_WC_LOC_PROT_ERR:
        case IBV_WC_LOC_ACCESS_ERR:
        case IBV_WC_MW_BIND_ERR:
            return true;
        default:
            return false;
    }
}
}  // namespace

RdmaTransport::NotifyCompletionAction RdmaTransport::classifyNotifyCompletion(
    ibv_wc_status status, bool endpoint_alive, bool endpoint_ready) {
    // Every WR still posted on a retiring endpoint's notify QP flushes, which
    // is expected and must stay quiet.
    if (status == IBV_WC_WR_FLUSH_ERR && !endpoint_ready) {
        return NotifyCompletionAction::SkipSilently;
    }
    if (!endpoint_alive) return NotifyCompletionAction::ReportOnly;
    if (isNotifyLocalFault(status)) {
        return NotifyCompletionAction::DisableNotification;
    }
    return NotifyCompletionAction::RetireEndpoint;
}

int RdmaTransport::processNotifyCompletions() {
    int total_completions = 0;

    // Poll notification CQ from all contexts
    for (auto& context : context_set_) {
        auto notify_cq = context->notifyCq();
        if (!notify_cq) continue;

        ibv_wc wc[16];
        int completed = ibv_poll_cq(notify_cq->cq(), 16, wc);

        if (completed < 0) {
            PLOG(ERROR) << "Failed to poll notification CQ";
            continue;
        }

        if (completed == 0) continue;
        total_completions += completed;

        // Process each completion
        for (int i = 0; i < completed; ++i) {
            // Find endpoint by QP number before interpreting errors. The QP
            // stays published while the endpoint retires, so notifications
            // that landed before the retirement are still handed out; the
            // flushes that follow are told apart by the endpoint's state.
            std::shared_ptr<RdmaEndPoint> endpoint;
            {
                RWSpinlock::ReadGuard guard(notify_endpoint_map_lock_);
                auto it = notify_qp_to_endpoint_.find(wc[i].qp_num);
                if (it != notify_qp_to_endpoint_.end()) {
                    endpoint = it->second.lock();
                }
            }

            // Released only once this completion has been consumed: the
            // recv payload copied out of its slot, or the send / error path
            // finished. finishDestroy() waits for this count and
            // deconstructUnlocked() then frees the recv MR, so releasing it
            // earlier would let the buffers go while the CQE is still in
            // this batch. The ring depth and the CQ's completion order keep
            // that from happening today; this makes it hold by construction,
            // the way acknowledge() releases wr_depth on the data QPs only
            // after the completion is handled.
            struct NotifyInflightRelease {
                RdmaEndPoint* ep;
                ~NotifyInflightRelease() {
                    if (ep) ep->noteNotifyCompletion();
                }
            } inflight_release{endpoint.get()};

            if (wc[i].status != IBV_WC_SUCCESS) {
                // A failed completion leaves this notify QP unusable for good
                // and only the endpoint lifecycle builds a new one, so left
                // alone the endpoint stays EP_READY and every later
                // sendNotification() silently flushes. Retiring it also moves
                // the data QPs to ERR, so that is reserved for faults which may
                // mean the peer restarted or the path died. A notify QP that
                // is retiring or already disabled only flushes from here on,
                // and those completions stay quiet.
                const bool endpoint_ready =
                    endpoint && endpoint->status() == RdmaEndPoint::EP_READY &&
                    endpoint->notifyConnected();
                auto action = classifyNotifyCompletion(
                    wc[i].status, endpoint != nullptr, endpoint_ready);
                if (action == NotifyCompletionAction::SkipSilently) continue;

                LOG(ERROR) << "Notification completion failed: " << wc[i].status
                           << ", qp_num=" << wc[i].qp_num;
                if (action == NotifyCompletionAction::DisableNotification) {
                    endpoint->disableNotification(
                        "notify QP local completion error");
                } else if (action == NotifyCompletionAction::RetireEndpoint) {
                    endpoint->resetConnection("notify QP completion error");
                }
                continue;
            }

            if (!endpoint) {
                LOG(WARNING) << "Received notification from unknown QP: "
                             << wc[i].qp_num;
                continue;
            }

            // Handle RECV completions: parse and add to transport queue
            if (wc[i].opcode == IBV_WC_RECV) {
                endpoint->handleNotifyRecv(wc[i].wr_id, wc[i].byte_len);
            } else if (wc[i].opcode == IBV_WC_SEND) {
                // Handle SEND completions: cleanup pending sends
                endpoint->handleNotifySendComplete(wc[i].wr_id);
            }
        }
    }

    return total_completions;
}

void RdmaTransport::registerNotifyQp(
    uint32_t qp_num, const std::shared_ptr<RdmaEndPoint>& endpoint) {
    RWSpinlock::WriteGuard guard(notify_endpoint_map_lock_);
    notify_qp_to_endpoint_[qp_num] = endpoint;
}

void RdmaTransport::unregisterNotifyQp(uint32_t qp_num) {
    RWSpinlock::WriteGuard guard(notify_endpoint_map_lock_);
    notify_qp_to_endpoint_.erase(qp_num);
}

void RdmaTransport::notifyWorkerThread() {
    notify_sleep_on_events_ = canSleepOnNotifyEvents();
    auto last_completion = std::chrono::steady_clock::now();
    while (notify_worker_running_) {
        if (processNotifyCompletions() > 0) {
            last_completion = std::chrono::steady_clock::now();
        } else if (notify_sleep_on_events_ &&
                   std::chrono::steady_clock::now() - last_completion >=
                       kNotifyIdleSpin) {
            if (waitForNotifyCompletions())
                last_completion = std::chrono::steady_clock::now();
            continue;
        }
        usleep(notify_poll_interval_us_);
    }
}

bool RdmaTransport::canSleepOnNotifyEvents() {
    if (notify_wakeup_fd_ < 0) {
        LOG(WARNING) << "No notification worker eventfd, polling the "
                        "notification CQs";
        return false;
    }
    for (auto& context : context_set_) {
        if (!context || !context->notifyCq()) continue;
        if (context->notifyEventFd() < 0) {
            LOG(WARNING) << "No notification completion channel on "
                         << context->name() << ", polling the notification CQs";
            return false;
        }
    }
    return true;
}

bool RdmaTransport::waitForNotifyCompletions() {
    std::vector<pollfd> fds;
    for (auto& context : context_set_) {
        if (!context || !context->notifyCq()) continue;
        if (!context->armNotifyCq()) {
            fallBackToNotifyPolling("a notification CQ could not be armed");
            return false;
        }
        fds.push_back({context->notifyEventFd(), POLLIN, 0});
    }
    fds.push_back({notify_wakeup_fd_, POLLIN, 0});
    if (processNotifyCompletions() > 0) {
        drainNotifyEvents();
        return true;
    }
    const int ready = poll(fds.data(), fds.size(), kNotifyWaitTimeoutMs);
    if (ready < 0 && errno != EINTR) {
        fallBackToNotifyPolling(std::string("poll failed: ") + strerror(errno));
        return false;
    }
    if (ready <= 0) return false;
    const bool fd_failed =
        std::any_of(fds.begin(), fds.end(),
                    [](const pollfd& fd) { return fd.revents & ~POLLIN; });
    if (fd_failed) {
        fallBackToNotifyPolling("poll reported an error on a notification fd");
        return false;
    }
    drainNotifyEvents();
    return false;
}

void RdmaTransport::fallBackToNotifyPolling(const std::string& reason) {
    LOG(WARNING) << reason << ", polling the notification CQs from now on";
    drainNotifyEvents();
    notify_sleep_on_events_ = false;
}

void RdmaTransport::drainNotifyEvents() {
    for (auto& context : context_set_)
        if (context) context->consumeNotifyEvents();
    if (notify_wakeup_fd_ >= 0) {
        uint64_t wakeups = 0;
        while (read(notify_wakeup_fd_, &wakeups, sizeof(wakeups)) > 0) {
        }
    }
}

double RdmaTransport::getEstimatedBandwidth() const {
    if (!workers_) return -1.0;
    auto* sel = workers_->getDeviceSelector();
    if (!sel) return -1.0;
    // The transmit estimate, not the selection EWMA: the admission queue
    // asks "how fast do bytes move once they are sent", and adds the wait
    // behind earlier work itself (DeadlineMlu's bytes_ahead), so the rate
    // must not fold that wait in the way the selection sample does.
    return sel->getAggregateTransmitBandwidth();
}

}  // namespace tent
}  // namespace mooncake
