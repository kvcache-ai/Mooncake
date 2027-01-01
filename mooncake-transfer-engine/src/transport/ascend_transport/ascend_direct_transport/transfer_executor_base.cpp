// Copyright 2025 Huawei Technologies Co., Ltd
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

#include "transport/ascend_transport/ascend_direct_transport/transfer_executor_base.h"
#include "transport/ascend_transport/ascend_direct_transport/async_transfer_executor.h"
#include "transport/ascend_transport/ascend_direct_transport/local_copy_engine.h"
#include "transport/ascend_transport/ascend_direct_transport/shared_host_mapper.h"
#include "transport/ascend_transport/ascend_direct_transport/sync_transfer_executor.h"
#include "transport/ascend_transport/ascend_direct_transport/utils.h"

#include <glog/logging.h>

#include <algorithm>
#include <cctype>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <map>
#include <optional>
#include <thread>
#include <unistd.h>

#include "common.h"
#include "config.h"
#include "transfer_metadata.h"

namespace mooncake {

namespace {

bool EnvFlagEnabled(const char* primary, const char* fallback = nullptr) {
    const char* value = getEnvWithFallback(primary, fallback);
    if (value == nullptr || *value == '\0') {
        return false;
    }
    std::string text(value);
    std::transform(text.begin(), text.end(), text.begin(),
                   [](unsigned char c) { return std::tolower(c); });
    return text == "1" || text == "true" || text == "yes" || text == "on";
}

}  // namespace
namespace {
constexpr const char* kAutoConnect = "AutoConnect";
constexpr const char* kEnabled = "1";
constexpr const char* kDisabled = "0";
constexpr int32_t kTransferRetryTimes = 2;
constexpr int kMaxAdxlInitAttempts = 4;
// Bit 63 of transfer_lifecycle_state_. The low 63 bits are the active count.
constexpr uint64_t kQuiescedBit = uint64_t{1} << 63;
constexpr uint64_t kActiveSyncMask = kQuiescedBit - 1;

// local_copy_poll_state_ bit layout:
// bit 0: maybe_pending, bits 1..31: active Copy() count, bits 32..63: epoch.
constexpr uint64_t kLocalCopyPendingBit = uint64_t{1};
constexpr uint64_t kLocalCopyActiveInc = uint64_t{1} << 1;
constexpr uint64_t kLocalCopyActiveMask = (uint64_t{1} << 32) - uint64_t{2};
constexpr uint64_t kLocalCopyEpochInc = uint64_t{1} << 32;

void markSlicesFailed(const std::vector<Transport::Slice*>& slice_list) {
    for (auto* slice : slice_list) {
        slice->markFailed();
    }
}

std::vector<size_t> EngineIndicesForDestAddr(
    const std::vector<TransferMetadata::BufferDesc>& buffers,
    const std::vector<std::string>& endpoints, uint64_t dest_addr,
    size_t length) {
    std::vector<size_t> candidates;
    candidates.reserve(endpoints.size());
    for (const auto& buf : buffers) {
        if (!bufferCoversRange(buf.addr, buf.length, dest_addr, length)) {
            continue;
        }
        if (buf.device_id < 0) {
            LOG(WARNING) << "Dest buffer at " << dest_addr
                         << " has device_id=" << buf.device_id
                         << ", falling back to " << endpoints.front();
            return {0};
        }
        const auto idx = static_cast<size_t>(buf.device_id);
        if (idx < endpoints.size()) {
            if (std::find(candidates.begin(), candidates.end(), idx) ==
                candidates.end()) {
                candidates.push_back(idx);
            }
            continue;
        }
        LOG(WARNING) << "Dest buffer device_id=" << buf.device_id
                     << " >= endpoint count " << endpoints.size()
                     << ", falling back to " << endpoints.front();
        return {0};
    }
    if (!candidates.empty()) {
        return candidates;
    }
    LOG(WARNING) << "Dest addr " << dest_addr
                 << " matches no buffer, falling back to " << endpoints.front();
    return {0};
}

bool HasPartialBufferOverlap(
    const std::vector<TransferMetadata::BufferDesc>& buffers) {
    if (buffers.size() <= 1) {
        return false;
    }
    struct Interval {
        uint64_t start;
        uint64_t end;
    };
    std::vector<Interval> intervals;
    intervals.reserve(buffers.size());
    for (const auto& buf : buffers) {
        if (buf.length == 0 ||
            buf.addr > std::numeric_limits<uint64_t>::max() - buf.length) {
            return true;
        }
        intervals.push_back(Interval{buf.addr, buf.addr + buf.length});
    }
    std::sort(intervals.begin(), intervals.end(),
              [](const Interval& a, const Interval& b) {
                  return a.start != b.start ? a.start < b.start : a.end < b.end;
              });
    for (size_t i = 1; i < intervals.size(); ++i) {
        const auto& prev = intervals[i - 1];
        const auto& cur = intervals[i];
        if (prev.start == cur.start && prev.end == cur.end) {
            continue;
        }
        if (cur.start < prev.end) {
            return true;
        }
    }
    return false;
}

int CurrentEngineIndex(size_t engine_count, size_t& engine_idx) {
    if (engine_count == 1) {
        engine_idx = 0;
        return 0;
    }
    int32_t current_device_id = 0;
    CHECK_ACL(aclrtGetDevice(&current_device_id));
    engine_idx = static_cast<size_t>(current_device_id);
    if (engine_idx >= engine_count) {
        LOG(ERROR) << "Invalid device id:" << current_device_id;
        return -1;
    }
    return 0;
}

int ResolveEngineIndices(size_t engine_count,
                         const std::vector<size_t>& target_engine_indices,
                         std::vector<size_t>& engine_indices) {
    if (target_engine_indices.empty()) {
        size_t engine_idx = 0;
        if (CurrentEngineIndex(engine_count, engine_idx) != 0) {
            return -1;
        }
        engine_indices = {engine_idx};
        return 0;
    }
    for (size_t idx : target_engine_indices) {
        if (idx >= engine_count) {
            LOG(ERROR) << "Engine idx " << idx << " exceeds adxl_engines size "
                       << engine_count;
            return -1;
        }
    }
    engine_indices = target_engine_indices;
    return 0;
}
}  // namespace

TransferExecutorBase::TransferExecutorBase(const InitParams& params)
    : params_(params),
      local_engine_contexts_(params.local_engine_contexts),
      metadata_(params.metadata) {
    use_shmem_ = EnvFlagEnabled("MC_ASCEND_USE_SHMEM", "ASCEND_USE_SHMEM");
}

TransferExecutorBase::~TransferExecutorBase() { releaseAllHostPins(); }

std::unique_ptr<TransferExecutorBase> TransferExecutorBase::Create(
    const InitParams& params) {
    InitParams parsed = params;
    ParseExecutorEnvIntoInitParams(parsed);
    if (parsed.use_async_transfer) {
        return std::make_unique<AsyncTransferExecutor>(parsed);
    }
    return std::make_unique<SyncTransferExecutor>(parsed);
}

void TransferExecutorBase::ParseExecutorEnvIntoInitParams(InitParams& params) {
    const char* connect_timeout_str = getEnvWithFallback(
        "MC_ASCEND_CONNECT_TIMEOUT", "ASCEND_CONNECT_TIMEOUT");
    if (connect_timeout_str) {
        auto connect_timeout = parseFromString<int32_t>(connect_timeout_str);
        if (connect_timeout.has_value()) {
            params.connect_timeout = connect_timeout.value();
            LOG(INFO) << "Set connection timeout to:" << params.connect_timeout;
        }
    }
    const char* transfer_timeout_str = getEnvWithFallback(
        "MC_ASCEND_TRANSFER_TIMEOUT", "ASCEND_TRANSFER_TIMEOUT");
    if (transfer_timeout_str) {
        auto transfer_timeout = parseFromString<int32_t>(transfer_timeout_str);
        if (transfer_timeout.has_value()) {
            params.transfer_timeout = transfer_timeout.value();
            LOG(INFO) << "Set transfer timeout to:" << params.transfer_timeout;
        }
    }
    // A transfer that hits the timeout above is retried, so the inner budget
    // can be spent kTransferRetryTimes times. The Python wrapper returns once
    // its own MC_TRANSFER_TIMEOUT elapses, so if that deadline does not cover
    // every attempt it can return while a later attempt is still writing the
    // target buffer and the caller cannot tell that it has to keep that buffer.
    {
        constexpr int64_t kMillisPerSecond = 1000;
        constexpr int64_t kTransferTimeoutFloorSeconds = 5;
        constexpr int64_t kDefaultTransferTimeoutSeconds = 30;
        int64_t outer_timeout_sec = kDefaultTransferTimeoutSeconds;
        if (char* outer_timeout_str = std::getenv("MC_TRANSFER_TIMEOUT")) {
            // Mirrors how the Python wrapper reads this variable (parse then
            // clamp to the floor), so the value compared here is the deadline
            // that wrapper actually uses.
            const int parsed = std::atoi(outer_timeout_str);
            outer_timeout_sec = parsed > kTransferTimeoutFloorSeconds
                                    ? parsed
                                    : kTransferTimeoutFloorSeconds;
        }
        // int64 so a large ASCEND_TRANSFER_TIMEOUT cannot overflow the
        // multiplication and wrap the bound negative.
        const int64_t required_outer_timeout_sec =
            (static_cast<int64_t>(kTransferRetryTimes) *
                 params.transfer_timeout +
             kMillisPerSecond - 1) /
            kMillisPerSecond;
        if (outer_timeout_sec <= required_outer_timeout_sec) {
            LOG_FIRST_N(WARNING, 1)
                << "MC_TRANSFER_TIMEOUT (" << outer_timeout_sec
                << "s) does not cover the Ascend transfer budget: a transfer "
                   "that hits ASCEND_TRANSFER_TIMEOUT ("
                << params.transfer_timeout << "ms) is retried up to "
                << kTransferRetryTimes
                << " times, so the outer deadline must be greater than "
                << required_outer_timeout_sec
                << "s, or a batch transfer can return while the Ascend "
                   "transport is still writing the target buffer. Raise "
                   "MC_TRANSFER_TIMEOUT or lower ASCEND_TRANSFER_TIMEOUT.";
        }
    }
    const char* use_short_connection_str = getEnvWithFallback(
        "MC_ASCEND_USE_SHORT_CONNECTION", "ASCEND_USE_SHORT_CONNECTION");
    if (use_short_connection_str) {
        auto use_short_connection =
            parseFromString<int32_t>(use_short_connection_str);
        if (use_short_connection.has_value()) {
            params.use_short_connection =
                static_cast<bool>(use_short_connection.value());
            LOG(INFO) << "Set use short connection to:"
                      << params.use_short_connection;
        }
    }
    const char* use_async = getEnvWithFallback("MC_ASCEND_USE_ASYNC_TRANSFER",
                                               "ASCEND_USE_ASYNC_TRANSFER");
    if (use_async) {
        std::string text(use_async);
        std::transform(text.begin(), text.end(), text.begin(),
                       [](unsigned char c) { return std::tolower(c); });
        if (text != "0" && text != "false" && text != "off" && text != "no") {
            params.use_async_transfer = true;
        }
    }
    const char* auto_connect =
        getEnvWithFallback("MC_ASCEND_AUTO_CONNECT", "ASCEND_AUTO_CONNECT");
    if (auto_connect) {
        auto auto_connect_opt = parseFromString<int32_t>(auto_connect);
        if (!auto_connect_opt.has_value()) {
            LOG(WARNING) << "MC_ASCEND_AUTO_CONNECT/ASCEND_AUTO_CONNECT is not "
                            "valid, value:"
                         << auto_connect << ", defaulting to disabled";
            params.auto_connect = false;
        } else {
            params.auto_connect = (*auto_connect_opt == 1);
            LOG(INFO) << "Set auto_connect from "
                         "MC_ASCEND_AUTO_CONNECT/ASCEND_AUTO_CONNECT to: "
                      << *auto_connect_opt;
        }
    } else if (hixl::IsHixlFeatureSupported(hixl::AUTO_CONNECT)) {
        params.auto_connect = true;
        LOG(INFO) << "AutoConnect enabled by capability probe";
    }
    params.client_server_mode =
        hixl::IsHixlFeatureSupported(hixl::CLIENT_SERVER_COMM);
    const char* buffer_pool =
        getEnvWithFallback("MC_ASCEND_BUFFER_POOL", "ASCEND_BUFFER_POOL");
    if (buffer_pool && std::strcmp(buffer_pool, "0:0") != 0) {
        params.use_buffer_pool = true;
    }
}

int TransferExecutorBase::initEngines() {
    if (params_.use_buffer_pool && params_.use_async_transfer) {
        LOG(ERROR) << "Buffer pool mode does not support async transfer.";
        return -1;
    }
    if (params_.use_buffer_pool && params_.client_server_mode) {
        LOG(ERROR) << "Client-Server mode only supports BufferPool=0:0, got "
                   << "a nonzero ASCEND_BUFFER_POOL. Unset ASCEND_BUFFER_POOL "
                   << "or disable Client-Server mode.";
        return -1;
    }
    local_copy_engines_.reserve(local_engine_contexts_.size());
    for (size_t idx = 0; idx < local_engine_contexts_.size(); ++idx) {
        auto engine = std::make_unique<LocalCopyEngine>();
        const int32_t dev_id = idx < params_.local_engine_device_ids.size()
                                   ? params_.local_engine_device_ids[idx]
                                   : -1;
        int ret = engine->Initialize(local_engine_contexts_[idx],
                                     params_.transfer_timeout,
                                     local_engine_contexts_.size(), dev_id);
        if (ret != 0) {
            LOG(ERROR) << "Failed to initialize LocalCopyEngine, ret: " << ret;
            return ret;
        }
        local_copy_engines_.push_back(std::move(engine));
    }
    // Whether a destination can be copied locally is decided per buffer, from
    // the memfd handle in shm_name. Install the mapper for every non-fabric
    // engine so that check can run; a buffer without a handle stays on adxl.
    if (!params_.use_fabric_mem && use_shmem_) {
        shared_host_mapper_ = std::make_unique<SharedHostMapper>();
    }
    aclrtContext saved_ctx = nullptr;
    if (aclrtGetCurrentContext(&saved_ctx) != ACL_ERROR_NONE) {
        LOG(ERROR) << "aclrtGetCurrentContext failed, errmsg: "
                   << aclGetRecentErrMsg();
        return -1;
    }
    MAKE_GUARD(ctx_restore,
               [saved_ctx]() { (void)aclrtSetCurrentContext(saved_ctx); });

    auto local_segment_desc = metadata_->getSegmentDescByID(LOCAL_SEGMENT_ID);
    if (!local_segment_desc) {
        LOG(ERROR) << "Cannot get local segment descriptor";
        return -1;
    }

    std::map<hixl::AscendString, hixl::AscendString> options;
    const char* rdma_tc =
        getEnvWithFallback("MC_ASCEND_RDMA_TC", "ASCEND_RDMA_TC");
    if (!rdma_tc) {
        rdma_tc = std::getenv("HCCL_RDMA_TC");
    }
    if (rdma_tc) {
        options["RdmaTrafficClass"] = rdma_tc;
        LOG(INFO) << "Set RdmaTrafficClass to:" << rdma_tc;
    }
    const char* rdma_sl =
        getEnvWithFallback("MC_ASCEND_RDMA_SL", "ASCEND_RDMA_SL");
    if (!rdma_sl) {
        rdma_sl = std::getenv("HCCL_RDMA_SL");
    }
    if (rdma_sl) {
        options["RdmaServiceLevel"] = rdma_sl;
        LOG(INFO) << "Set RdmaServiceLevel to:" << rdma_sl;
    }
    const char* local_comm_res =
        getEnvWithFallback("MC_ASCEND_LOCAL_COMM_RES", "ASCEND_LOCAL_COMM_RES");
    if (local_comm_res) {
        options["LocalCommRes"] = local_comm_res;
        LOG(INFO) << "Set LocalCommRes to:" << local_comm_res;
    } else if (params_.client_server_mode) {
        options["LocalCommRes"] = R"({"version":"1.3"})";
    }

    options[kAutoConnect] = params_.auto_connect ? kEnabled : kDisabled;

    options["BufferPool"] = "0:0";
    const char* buffer_pool =
        getEnvWithFallback("MC_ASCEND_BUFFER_POOL", "ASCEND_BUFFER_POOL");
    if (buffer_pool) {
        options["BufferPool"] = buffer_pool;
        if (std::strcmp(buffer_pool, "0:0") != 0) {
            LOG(INFO) << "Set BufferPool to:" << buffer_pool;
            if (params_.use_async_transfer) {
                LOG(ERROR) << "Buffer pool mode do not support async transfer.";
                return -1;
            }
        }
    }

    if (params_.use_fabric_mem) {
        options["EnableUseFabricMem"] = "1";
        LOG(INFO) << "Fabric mem mode is enabled.";
    }

    const char* store_te =
        globalConfig().ascend_store_te_init ? "true" : "false";
    const char* global_resource_config = getEnvWithFallback(
        "MC_ASCEND_GLOBAL_RESOURCE_CONFIG", "ASCEND_GLOBAL_RESOURCE_CONFIG");
    std::string resolved_resource_config =
        ResolveAscendGlobalResourceConfig(global_resource_config);
    // TE support for configuring HIXL's nic_topo_path from MC_CUSTOM_TOPO_JSON
    // (if set). HIXL decides whether to consume it based on protocol_desc.
    resolved_resource_config =
        InjectNicTopoPathFromCustomTopoEnvTe(resolved_resource_config);
    if (!resolved_resource_config.empty()) {
        options["GlobalResourceConfig"] = resolved_resource_config.c_str();
        LOG(INFO) << "[AscendTE] init adxl, te is created for store="
                  << store_te
                  << ", GlobalResourceConfig: " << resolved_resource_config;
    } else {
        LOG(INFO) << "[AscendTE] init adxl, te is created for store="
                  << store_te << ", GlobalResourceConfig unset.";
    }

    if (params_.use_async_transfer) {
        LOG(INFO) << "Use async transfer";
    }

    auto& endpoints = local_segment_desc->rank_info.endpoints;
    local_boot_id_ = local_segment_desc->rank_info.boot_id;
    local_host_ip_ = local_segment_desc->rank_info.hostIp;
    local_engine_physical_ids_.clear();
    local_segment_desc->rank_info.endpoint_physical_ids.clear();
    const bool isolate_init_thread = endpoints.size() > 1;
    for (size_t idx = 0; idx < endpoints.size(); ++idx) {
        if (idx >= local_engine_contexts_.size() ||
            idx >= params_.local_engine_device_ids.size()) {
            LOG(ERROR) << "Endpoint count exceeds local engine state, "
                       << "idx: " << idx << ", endpoints: " << endpoints.size()
                       << ", local_engine_contexts: "
                       << local_engine_contexts_.size()
                       << ", local_engine_device_ids: "
                       << params_.local_engine_device_ids.size();
            return -1;
        }
        int32_t physical_id = -1;
        if (aclrtGetPhyDevIdByLogicDevId(params_.local_engine_device_ids[idx],
                                         &physical_id) != ACL_ERROR_NONE) {
            physical_id = -1;
            LOG(WARNING) << "Cannot resolve physical device id for engine "
                         << idx;
        }
        local_engine_physical_ids_.push_back(physical_id);
        local_segment_desc->rank_info.endpoint_physical_ids.push_back(
            physical_id);
        // In standalone multi-device mode, initialize each device's HIXL engine
        // on a fresh thread so HCOMM's thread-local hrtGetDevice() cache (not
        // refreshed for ENDPOINT_LOC_TYPE_HOST) binds to this device instead of
        // staying pinned to device 0.
        int init_ret = 0;
        auto init_one_engine = [&]() {
            if (aclrtSetCurrentContext(local_engine_contexts_[idx]) !=
                ACL_ERROR_NONE) {
                LOG(ERROR) << "aclrtSetCurrentContext failed for engine " << idx
                           << ", errmsg: " << aclGetRecentErrMsg();
                init_ret = -1;
                return;
            }
            std::vector<uint16_t> excluded_ports;
            for (int attempt = 0; attempt < kMaxAdxlInitAttempts; ++attempt) {
                if (attempt > 0) {
                    // The probe and ADXL's listener bind are separate
                    // operations. Retry with a fresh candidate if another
                    // initializer won that race after the probe released the
                    // port.
                    const auto port = FindAdxlListenPort(
                        params_.base_port, params_.local_engine_device_ids[idx],
                        excluded_ports);
                    if (port == 0) {
                        LOG(ERROR) << "Find available port failed for device: "
                                   << params_.local_engine_device_ids[idx];
                        init_ret = -1;
                        return;
                    }
                    endpoints[idx] = GenAdxlEngineName(
                        local_segment_desc->rank_info.hostIp, port);
                }
                const auto& adxl_engine_name = endpoints[idx];
                auto engine = std::make_shared<hixl::Hixl>();
                if (!engine) {
                    init_ret = ERR_MEMORY;
                    return;
                }
                auto engine_options = options;
                std::string engine_resource_config;
                if (params_.roce_mode) {
                    const auto parsed_name =
                        parseHostNameWithPort(adxl_engine_name);
                    if (parsed_name.second > 0 && parsed_name.second <= 65535) {
                        const uint16_t roce_listen = AdxlRoceListenPort(
                            static_cast<uint16_t>(parsed_name.second));
                        engine_resource_config = InjectRoceListenPortIfMissing(
                            resolved_resource_config, roce_listen);
                        engine_options["GlobalResourceConfig"] =
                            engine_resource_config.c_str();
                    }
                }
                auto status = engine->Initialize(adxl_engine_name.c_str(),
                                                 engine_options);
                if (status == hixl::SUCCESS) {
                    params_.local_adxl_engine_names.push_back(adxl_engine_name);
                    adxl_engines_.emplace_back(std::move(engine));
                    LOG(INFO) << "Success to initialize adxl engine:"
                              << adxl_engine_name << ", pid:" << getpid();
                    return;
                }
                const auto parsed_name =
                    parseHostNameWithPort(adxl_engine_name);
                excluded_ports.push_back(
                    static_cast<uint16_t>(parsed_name.second));
                if (attempt + 1 == kMaxAdxlInitAttempts) {
                    LOG(ERROR) << "Failed to initialize AdxlEngine after "
                               << kMaxAdxlInitAttempts
                               << " attempts, status: " << status
                               << ", errmsg: " << aclGetRecentErrMsg();
                    init_ret = -1;
                    return;
                }
                LOG(WARNING) << "ADXL initialization failed for "
                             << adxl_engine_name << ", status: " << status
                             << "; retrying with a different listen port";
            }
        };
        if (isolate_init_thread) {
            std::thread(init_one_engine).join();
        } else {
            init_one_engine();
        }
        if (init_ret != 0) {
            return init_ret;
        }
    }
    return 0;
}

void TransferExecutorBase::finalizeEngines() {
    for (auto& engine : local_copy_engines_) {
        if (engine) {
            engine->Finalize();
        }
    }
    local_copy_engines_.clear();
    local_copy_poll_state_.store(0, std::memory_order_release);
    // Released after the copy engine, so no copy can still be reading through
    // one of the imported mappings when it is unmapped/unpinned.
    shared_host_mapper_.reset();
    // Finalize HIXL engines before unpinning registered host buffers so no
    // active HIXL registration or DMA handle outlives its host pin.
    for (auto& engine : adxl_engines_) {
        if (engine != nullptr) {
            engine->Finalize();
        }
    }
    adxl_engines_.clear();
    releaseAllHostPins();
    {
        std::lock_guard<std::mutex> lock(mem_handle_mutex_);
        addr_to_mem_handles_.clear();
        addr_to_mem_lengths_.clear();
        local_ranges_snapshot_.reset();
    }
}

int TransferExecutorBase::checkAndConnect(
    size_t engine_idx, const std::string& target_adxl_engine_name) {
    std::lock_guard<std::mutex> lock(connection_mutex_);
    auto& engine_connections = connected_segments_[engine_idx];
    auto it = engine_connections.find(target_adxl_engine_name);
    if (it != engine_connections.end()) {
        VLOG(1) << "Already connected to target adxl engine: "
                << target_adxl_engine_name;
        return 0;
    }
    auto status = adxl_engines_[engine_idx]->Connect(
        target_adxl_engine_name.c_str(), params_.connect_timeout);
    if (status == hixl::TIMEOUT) {
        LOG(ERROR) << "Connect timeout to: " << target_adxl_engine_name
                   << ", errmsg: " << aclGetRecentErrMsg();
        return -1;
    }
    if (status != hixl::SUCCESS) {
        LOG(ERROR) << "Failed to connect to target: " << target_adxl_engine_name
                   << ", status: " << status
                   << ", errmsg: " << aclGetRecentErrMsg();
        return -1;
    }
    engine_connections.emplace(target_adxl_engine_name);
    LOG(INFO) << "Connected to segment: " << target_adxl_engine_name;
    return 0;
}

void TransferExecutorBase::recordConnectedSegment(size_t engine_idx,
                                                  const std::string& remote) {
    if (!params_.auto_connect) {
        return;
    }
    std::lock_guard<std::mutex> lock(connection_mutex_);
    connected_segments_[engine_idx].insert(remote);
}

void TransferExecutorBase::forgetConnectedSegment(size_t engine_idx,
                                                  const std::string& remote) {
    std::lock_guard<std::mutex> lock(connection_mutex_);
    auto it = connected_segments_.find(engine_idx);
    if (it == connected_segments_.end()) {
        return;
    }
    it->second.erase(remote);
    if (it->second.empty()) {
        connected_segments_.erase(it);
    }
}

int TransferExecutorBase::disconnect(size_t engine_idx,
                                     const std::string& target_adxl_engine_name,
                                     int32_t timeout_in_millis) {
    if (params_.auto_connect) {
        auto status = adxl_engines_[engine_idx]->Disconnect(
            target_adxl_engine_name.c_str(), timeout_in_millis);
        if (status != hixl::SUCCESS && status != hixl::NOT_CONNECTED) {
            LOG(ERROR) << "Failed to disconnect to: " << target_adxl_engine_name
                       << ", status: " << status
                       << ", errmsg: " << aclGetRecentErrMsg();
            return -1;
        }
        std::lock_guard<std::mutex> lock(connection_mutex_);
        auto it = connected_segments_.find(engine_idx);
        if (it != connected_segments_.end()) {
            it->second.erase(target_adxl_engine_name);
            if (it->second.empty()) {
                connected_segments_.erase(it);
            }
        }
        return 0;
    }
    std::lock_guard<std::mutex> lock(connection_mutex_);
    auto& engine_connections = connected_segments_[engine_idx];
    auto it = engine_connections.find(target_adxl_engine_name);
    if (it == engine_connections.end()) {
        LOG(INFO) << "Target adxl engine: " << target_adxl_engine_name
                  << " is not connected.";
        return 0;
    }
    auto status = adxl_engines_[engine_idx]->Disconnect(
        target_adxl_engine_name.c_str(), timeout_in_millis);
    engine_connections.erase(it);
    if (status != hixl::SUCCESS) {
        LOG(ERROR) << "Failed to disconnect to: " << target_adxl_engine_name
                   << ", status: " << status
                   << ", errmsg: " << aclGetRecentErrMsg();
        return -1;
    }
    return 0;
}

bool TransferExecutorBase::beginSyncTransfer() {
    uint64_t state = transfer_lifecycle_state_.load(std::memory_order_acquire);
    while ((state & kQuiescedBit) == 0) {
        if (transfer_lifecycle_state_.compare_exchange_weak(
                state, state + 1, std::memory_order_acq_rel,
                std::memory_order_acquire)) {
            return true;
        }
    }
    return false;
}

void TransferExecutorBase::endSyncTransfer() {
    const uint64_t previous =
        transfer_lifecycle_state_.fetch_sub(1, std::memory_order_acq_rel);
    // The common path is not quiesced. Notify only the disconnect call, and
    // only once the last in-flight transfer has left. Taking the mutex here
    // closes the gap between that call's predicate check and its wait.
    if ((previous & kQuiescedBit) == 0 || (previous & kActiveSyncMask) != 1) {
        return;
    }
    std::lock_guard<std::mutex> lock(transfer_lifecycle_cv_mutex_);
    transfer_lifecycle_cv_.notify_one();
}

void TransferExecutorBase::quiesceSyncTransfers() {
    uint64_t state = transfer_lifecycle_state_.load(std::memory_order_acquire);
    while (!transfer_lifecycle_state_.compare_exchange_weak(
        state, state | kQuiescedBit, std::memory_order_acq_rel,
        std::memory_order_acquire)) {
    }
    std::unique_lock<std::mutex> lock(transfer_lifecycle_cv_mutex_);
    transfer_lifecycle_cv_.wait(lock, [this] {
        return (transfer_lifecycle_state_.load(std::memory_order_acquire) &
                kActiveSyncMask) == 0;
    });
}

void TransferExecutorBase::resumeSyncTransfers() {
    transfer_lifecycle_state_.fetch_and(~kQuiescedBit,
                                        std::memory_order_release);
}

void TransferExecutorBase::drainLocalCopies() {
    // Device copies keep running until Poll() sees their completion flags or
    // their deadline. New copies stay rejected while the quiesce bit is set.
    while (true) {
        bool pending = false;
        for (const auto& engine : local_copy_engines_) {
            if (engine && engine->HasPending()) {
                pending = true;
                break;
            }
        }
        if (!pending) {
            return;
        }
        pollLocalCopies();
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
}

int TransferExecutorBase::disconnectAllPeers() {
    // Held for the whole call. execute() and local Copy() are counted in
    // transfer_lifecycle_state_ until they return. connection_mutex_ is
    // taken only for the peer walk.
    std::lock_guard<std::mutex> disconnect_all(disconnect_all_mutex_);

    // The caller may keep using this thread after the call, and the next
    // unregister saves whatever context it finds. Put the caller's context
    // back even though Disconnect below binds each engine's own context.
    aclrtContext saved_ctx = nullptr;
    if (aclrtGetCurrentContext(&saved_ctx) != ACL_ERROR_NONE) {
        saved_ctx = nullptr;
    }
    MAKE_GUARD(ctx_restore, [saved_ctx]() {
        if (saved_ctx != nullptr) {
            (void)aclrtSetCurrentContext(saved_ctx);
        }
    });

    quiesceSyncTransfers();

    // Query-thread Disconnect runs before active_async_tasks_ drops to 0, so
    // this returns only after those Adxl calls have finished. Do not hold
    // connection_mutex_ across the wait: the query thread needs it.
    drainInFlightTransfers();
    drainLocalCopies();

    int result = 0;
    {
        std::lock_guard<std::mutex> lock(connection_mutex_);
        for (auto engine_it = connected_segments_.begin();
             engine_it != connected_segments_.end();) {
            const size_t engine_idx = engine_it->first;
            if (engine_idx >= adxl_engines_.size() ||
                engine_idx >= local_engine_contexts_.size() ||
                adxl_engines_[engine_idx] == nullptr) {
                LOG(ERROR)
                    << "disconnectAllPeers skipped invalid engine index: "
                    << engine_idx;
                result = -1;
                ++engine_it;
                continue;
            }
            (void)aclrtSetCurrentContext(local_engine_contexts_[engine_idx]);
            auto& peers = engine_it->second;
            for (auto peer_it = peers.begin(); peer_it != peers.end();) {
                const auto status = adxl_engines_[engine_idx]->Disconnect(
                    peer_it->c_str(), params_.connect_timeout);
                if (status != hixl::SUCCESS && status != hixl::NOT_CONNECTED) {
                    LOG(ERROR)
                        << "Failed to disconnect AdxlEngine: " << *peer_it
                        << ", status: " << status
                        << ", errmsg: " << aclGetRecentErrMsg();
                    result = -1;
                    ++peer_it;
                } else {
                    peer_it = peers.erase(peer_it);
                }
            }
            if (peers.empty()) {
                engine_it = connected_segments_.erase(engine_it);
            } else {
                ++engine_it;
            }
        }
    }

    resumeSyncTransfers();
    return result;
}

void TransferExecutorBase::disconnectAllForEngine(size_t engine_idx) {
    if (engine_idx >= adxl_engines_.size() ||
        engine_idx >= local_engine_contexts_.size() ||
        adxl_engines_[engine_idx] == nullptr) {
        return;
    }
    std::lock_guard<std::mutex> lock(connection_mutex_);
    auto it = connected_segments_.find(engine_idx);
    if (it == connected_segments_.end()) {
        return;
    }
    (void)aclrtSetCurrentContext(local_engine_contexts_[engine_idx]);
    for (const auto& connected_segment : it->second) {
        auto status = adxl_engines_[engine_idx]->Disconnect(
            connected_segment.c_str(), params_.connect_timeout);
        if (status != hixl::SUCCESS && status != hixl::NOT_CONNECTED) {
            LOG(ERROR) << "Failed to disconnect AdxlEngine: "
                       << connected_segment
                       << ", errmsg: " << aclGetRecentErrMsg();
        } else {
            VLOG(1) << "Success to disconnect AdxlEngine:" << connected_segment;
        }
    }
    connected_segments_.erase(it);
}

void TransferExecutorBase::cleanupConnections() {
    std::lock_guard<std::mutex> lock(connection_mutex_);
    if (!connected_segments_.empty()) {
        for (auto& [engine_idx, endpoint_set] : connected_segments_) {
            if (engine_idx >= adxl_engines_.size() ||
                adxl_engines_[engine_idx] == nullptr) {
                continue;
            }
            (void)aclrtSetCurrentContext(local_engine_contexts_[engine_idx]);
            for (const auto& connected_segment : endpoint_set) {
                auto status = adxl_engines_[engine_idx]->Disconnect(
                    connected_segment.c_str(), params_.connect_timeout);
                if (status != hixl::SUCCESS) {
                    LOG(ERROR) << "Failed to disconnect AdxlEngine: "
                               << connected_segment
                               << ", errmsg: " << aclGetRecentErrMsg();
                } else {
                    VLOG(1) << "Success to disconnect AdxlEngine:"
                            << connected_segment;
                }
            }
        }
        connected_segments_.clear();
    }
}

void TransferExecutorBase::rollbackRegisteredMem(
    void* addr, const std::vector<EngineMemHandle>& registered_mem_handles) {
    std::vector<EngineMemHandle> retained_handles;
    for (const auto& [engine_idx, mem_handle] : registered_mem_handles) {
        if (engine_idx >= adxl_engines_.size() ||
            engine_idx >= local_engine_contexts_.size()) {
            retained_handles.emplace_back(engine_idx, mem_handle);
            continue;
        }
        if (aclrtSetCurrentContext(local_engine_contexts_[engine_idx]) !=
            ACL_ERROR_NONE) {
            LOG(ERROR) << "Failed to restore context for rollback, engine_idx: "
                       << engine_idx << ", errmsg: " << aclGetRecentErrMsg();
            retained_handles.emplace_back(engine_idx, mem_handle);
            continue;
        }
        auto status = adxl_engines_[engine_idx]->DeregisterMem(mem_handle);
        if (status != hixl::SUCCESS) {
            LOG(ERROR) << "Rollback deregister failed, engine_idx: "
                       << engine_idx << ", errmsg: " << aclGetRecentErrMsg();
            retained_handles.emplace_back(engine_idx, mem_handle);
        }
    }
    if (!retained_handles.empty()) {
        std::lock_guard<std::mutex> lock(mem_handle_mutex_);
        auto& entry = addr_to_mem_handles_[addr];
        entry.insert(entry.end(), retained_handles.begin(),
                     retained_handles.end());
    }
}

void TransferExecutorBase::pinHostMemoryForAddrLocked(void* addr, size_t length,
                                                      void* acl_context) {
    if (params_.use_fabric_mem || addr == nullptr || length == 0U) {
        return;
    }
    if (addr_to_host_pins_.find(addr) != addr_to_host_pins_.end()) {
        return;
    }
    HostPinHandle pin;
    if (EnsureHostMemoryPinned(addr, length, acl_context, &pin) && pin.owned) {
        addr_to_host_pins_[addr] = pin;
    }
}

void TransferExecutorBase::releaseHostPinLocked(void* addr) {
    auto pin_it = addr_to_host_pins_.find(addr);
    if (pin_it == addr_to_host_pins_.end()) {
        return;
    }
    ReleaseHostMemoryPin(pin_it->second);
    addr_to_host_pins_.erase(pin_it);
}

void TransferExecutorBase::releaseAllHostPins() {
    std::lock_guard<std::mutex> lock(mem_handle_mutex_);
    for (const auto& [addr, pin] : addr_to_host_pins_) {
        (void)addr;
        ReleaseHostMemoryPin(pin);
    }
    addr_to_host_pins_.clear();
}

void TransferExecutorBase::rebuildLocalRangesSnapshotLocked() {
    if (addr_to_mem_lengths_.empty()) {
        local_ranges_snapshot_.reset();
        return;
    }
    auto snap = std::make_shared<std::vector<std::pair<uint64_t, uint64_t>>>();
    snap->reserve(addr_to_mem_lengths_.size());
    for (const auto& [addr, length] : addr_to_mem_lengths_) {
        snap->emplace_back(reinterpret_cast<uintptr_t>(addr), length);
    }
    local_ranges_snapshot_ = std::move(snap);
}

int TransferExecutorBase::registerMem(
    void* addr, size_t length, hixl::MemType mem_type, bool use_buffer_pool,
    bool remote_accessible, const std::vector<size_t>& target_engine_indices) {
    if (mem_type == hixl::MEM_HOST && use_buffer_pool) {
        LOG(INFO) << "Ignore register host mem:" << addr
                  << " when buffer pool is enabled.";
        if (!local_engine_contexts_.empty()) {
            aclrtContext ctx = local_engine_contexts_.front();
            if (!target_engine_indices.empty() &&
                target_engine_indices.front() < local_engine_contexts_.size()) {
                ctx = local_engine_contexts_[target_engine_indices.front()];
            }
            std::lock_guard<std::mutex> lock(mem_handle_mutex_);
            releaseHostPinLocked(addr);
            pinHostMemoryForAddrLocked(addr, length, ctx);
        }
        return 0;
    }
    if (adxl_engines_.empty()) {
        LOG(ERROR) << "Adxl engine is not available.";
        return -1;
    }

    bool has_retained = false;
    {
        std::lock_guard<std::mutex> lock(mem_handle_mutex_);
        has_retained =
            addr_to_mem_handles_.find(addr) != addr_to_mem_handles_.end() ||
            addr_to_host_pins_.find(addr) != addr_to_host_pins_.end();
    }
    if (has_retained && deregisterMem(addr) != 0) {
        LOG(ERROR) << "Failed to clean up retained handles before "
                      "re-registering addr: "
                   << addr;
        return -1;
    }

    aclrtContext saved_ctx = nullptr;
    if (aclrtGetCurrentContext(&saved_ctx) != ACL_ERROR_NONE) {
        LOG(ERROR) << "aclrtGetCurrentContext failed, errmsg: "
                   << aclGetRecentErrMsg();
        return -1;
    }
    MAKE_GUARD(ctx_restore,
               [saved_ctx]() { (void)aclrtSetCurrentContext(saved_ctx); });

    std::vector<size_t> engine_indices;
    if (ResolveEngineIndices(adxl_engines_.size(), target_engine_indices,
                             engine_indices) != 0) {
        return -1;
    }

    hixl::MemDesc mem_desc{};
    mem_desc.addr = reinterpret_cast<uintptr_t>(addr);
    mem_desc.len = length;
    // HIXL MemDesc.local_only is the inverse of TransferEngine
    // remote_accessible.
    mem_desc.local_only = !remote_accessible;

    std::vector<EngineMemHandle> registered_mem_handles;
    registered_mem_handles.reserve(engine_indices.size());
    for (size_t engine_idx : engine_indices) {
        if (engine_idx >= local_engine_contexts_.size()) {
            LOG(ERROR) << "Engine idx " << engine_idx
                       << " exceeds local_engine_contexts size";
            rollbackRegisteredMem(addr, registered_mem_handles);
            return -1;
        }
        auto ctx_ret =
            aclrtSetCurrentContext(local_engine_contexts_[engine_idx]);
        if (ctx_ret != ACL_ERROR_NONE) {
            LOG(ERROR) << "aclrtSetCurrentContext failed, engine_idx: "
                       << engine_idx << ", errmsg: " << aclGetRecentErrMsg();
            rollbackRegisteredMem(addr, registered_mem_handles);
            return -1;
        }
        hixl::MemHandle mem_handle = nullptr;
        auto adxl_ret = adxl_engines_[engine_idx]->RegisterMem(
            mem_desc, mem_type, mem_handle);
        if (adxl_ret != hixl::SUCCESS) {
            LOG(ERROR) << "Register mem ret: " << adxl_ret << ", addr: " << addr
                       << ", length: " << length
                       << ", engine index: " << engine_idx
                       << ", errmsg: " << aclGetRecentErrMsg();
            rollbackRegisteredMem(addr, registered_mem_handles);
            return -1;
        }
        registered_mem_handles.emplace_back(engine_idx, mem_handle);
        LOG(INFO) << "TransferExecutor register mem addr:" << addr
                  << ", length:" << length << ", mem type:"
                  << (mem_type == hixl::MEM_HOST ? "host" : "device")
                  << ", local_only:" << mem_desc.local_only
                  << ", engine index:" << engine_idx;
    }
    {
        std::lock_guard<std::mutex> lock(mem_handle_mutex_);
        addr_to_mem_handles_[addr] = std::move(registered_mem_handles);
        addr_to_mem_lengths_[addr] = static_cast<uint64_t>(length);
        rebuildLocalRangesSnapshotLocked();
        if (mem_type == hixl::MEM_HOST) {
            pinHostMemoryForAddrLocked(
                addr, length, local_engine_contexts_[engine_indices.front()]);
        }
    }
    return 0;
}

int TransferExecutorBase::deregisterMem(void* addr) {
    // A caller tearing the client down may hold no context at all; each handle
    // is deregistered under the engine context it was registered with below, so
    // the only thing a missing context costs is having nothing to restore.
    aclrtContext saved_ctx = nullptr;
    if (aclrtGetCurrentContext(&saved_ctx) != ACL_ERROR_NONE) {
        LOG_FIRST_N(WARNING, 1)
            << "aclrtGetCurrentContext failed while deregistering memory (no "
               "ACL context on this thread), errmsg: "
            << aclGetRecentErrMsg();
        saved_ctx = nullptr;
    }
    MAKE_GUARD(ctx_restore, [saved_ctx]() {
        if (saved_ctx != nullptr) {
            (void)aclrtSetCurrentContext(saved_ctx);
        }
    });

    std::lock_guard<std::mutex> lock(mem_handle_mutex_);
    auto it = addr_to_mem_handles_.find(addr);
    if (it == addr_to_mem_handles_.end()) {
        releaseHostPinLocked(addr);
        return 0;
    }

    std::set<size_t> engine_indices;
    for (const auto& [engine_idx, mem_handle] : it->second) {
        (void)mem_handle;
        engine_indices.insert(engine_idx);
    }
    for (size_t engine_idx : engine_indices) {
        disconnectAllForEngine(engine_idx);
    }

    bool deregister_failed = false;
    for (auto handle = it->second.begin(); handle != it->second.end();) {
        const auto [engine_idx, mem_handle] = *handle;
        if (engine_idx >= adxl_engines_.size() ||
            engine_idx >= local_engine_contexts_.size() ||
            adxl_engines_[engine_idx] == nullptr) {
            deregister_failed = true;
            ++handle;
            continue;
        }
        CHECK_ACL(aclrtSetCurrentContext(local_engine_contexts_[engine_idx]));
        auto status = adxl_engines_[engine_idx]->DeregisterMem(mem_handle);
        if (status != hixl::SUCCESS) {
            LOG(ERROR) << "DeregisterMem failed, engine_idx: " << engine_idx
                       << ", status: " << status
                       << ", errmsg: " << aclGetRecentErrMsg();
            deregister_failed = true;
            ++handle;
        } else {
            // A later retry must not deregister a successful handle twice.
            handle = it->second.erase(handle);
        }
    }
    if (deregister_failed) {
        return -1;
    }
    addr_to_mem_handles_.erase(it);
    addr_to_mem_lengths_.erase(addr);
    rebuildLocalRangesSnapshotLocked();
    releaseHostPinLocked(addr);
    return 0;
}

std::optional<size_t> TransferExecutorBase::resolveTargetEndpointIndex(
    const std::shared_ptr<TransferMetadata::SegmentDesc>& segment_desc,
    uint64_t dest_addr, size_t length, size_t local_engine_idx) const {
    const auto& endpoints = segment_desc->rank_info.endpoints;
    if (endpoints.empty()) return std::nullopt;
    // A single-engine peer's logical device id need not be endpoint index 0.
    if (endpoints.size() == 1) return size_t{0};
    auto candidates = EngineIndicesForDestAddr(segment_desc->buffers, endpoints,
                                               dest_addr, length);
    if (candidates.size() == 1) return candidates.front();
    if (local_engine_idx >= local_engine_physical_ids_.size()) {
        return std::nullopt;
    }
    const int32_t physical_id = local_engine_physical_ids_[local_engine_idx];
    if (physical_id < 0) {
        LOG(ERROR) << "Physical device id unavailable for multi-engine route";
        return std::nullopt;
    }
    const auto& remote_phy_ids = segment_desc->rank_info.endpoint_physical_ids;
    const bool have_remote_phy_ids = remote_phy_ids.size() == endpoints.size();
    const bool prefer_primary =
        candidates.size() == 2 && candidates.size() < endpoints.size();
    if (!prefer_primary) {
        std::sort(candidates.begin(), candidates.end());
    }
    const bool same_host =
        IsSamePhysicalHost(local_boot_id_, segment_desc->rank_info.boot_id,
                           local_host_ip_, segment_desc->rank_info.hostIp);
    const auto selected = SelectRemoteCandidateIndex(
        candidates, static_cast<uint32_t>(physical_id),
        [&](size_t endpoint_idx) -> int32_t {
            if (have_remote_phy_ids && endpoint_idx < remote_phy_ids.size()) {
                return remote_phy_ids[endpoint_idx];
            }
            return -1;
        },
        prefer_primary, same_host);
    if (!selected) return std::nullopt;
    VLOG(1) << "ACL multi-engine route physical=" << physical_id
            << " same_host=" << same_host << " S=" << candidates.size()
            << " selected_idx=" << *selected
            << " endpoint=" << endpoints[*selected];
    return selected;
}

std::string TransferExecutorBase::resolveTargetAdxlEngineName(
    const std::shared_ptr<TransferMetadata::SegmentDesc>& segment_desc,
    uint64_t dest_addr, size_t length, size_t local_engine_idx) const {
    const auto selected = resolveTargetEndpointIndex(segment_desc, dest_addr,
                                                     length, local_engine_idx);
    if (!selected) return {};
    return segment_desc->rank_info.endpoints[*selected];
}

std::vector<hixl::TransferOpDesc> TransferExecutorBase::buildMergedOpDescs(
    const std::vector<Transport::Slice*>& slice_list,
    const std::shared_ptr<TransferMetadata::SegmentDesc>& target_segment_desc)
    const {
    std::vector<hixl::TransferOpDesc> op_descs;
    op_descs.reserve(slice_list.size());
    if (slice_list.empty()) {
        return op_descs;
    }

    // Snapshot registered local/remote buffer intervals so coalescing never
    // spans across two distinct HIXL RegisterMem / MR boundaries.
    std::shared_ptr<const std::vector<std::pair<uint64_t, uint64_t>>>
        local_ranges_snap;
    {
        std::lock_guard<std::mutex> lock(mem_handle_mutex_);
        local_ranges_snap = local_ranges_snapshot_;
    }
    std::shared_ptr<TransferMetadata::SegmentDesc> remote_desc =
        target_segment_desc;
    if (!remote_desc && metadata_) {
        remote_desc = metadata_->getSegmentDescByID(slice_list[0]->target_id);
    }

    auto find_local_range = [&](uint64_t addr, uint64_t len,
                                size_t& hint) -> size_t {
        if (!local_ranges_snap || local_ranges_snap->empty()) {
            return 0;
        }
        const auto& local_ranges = *local_ranges_snap;
        if (hint < local_ranges.size() &&
            bufferCoversRange(local_ranges[hint].first,
                              local_ranges[hint].second, addr, len)) {
            return hint;
        }
        for (size_t i = 0; i < local_ranges.size(); ++i) {
            if (bufferCoversRange(local_ranges[i].first, local_ranges[i].second,
                                  addr, len)) {
                hint = i;
                return i;
            }
        }
        return std::numeric_limits<size_t>::max();
    };

    auto find_remote_range = [&](uint64_t addr, uint64_t len,
                                 size_t& hint) -> size_t {
        if (!remote_desc || remote_desc->buffers.empty()) {
            return 0;
        }
        const auto& buffers = remote_desc->buffers;
        if (hint < buffers.size() &&
            bufferCoversRange(buffers[hint].addr, buffers[hint].length, addr,
                              len)) {
            return hint;
        }
        for (size_t i = 0; i < buffers.size(); ++i) {
            if (bufferCoversRange(buffers[i].addr, buffers[i].length, addr,
                                  len)) {
                hint = i;
                return i;
            }
        }
        return std::numeric_limits<size_t>::max();
    };

    size_t local_hint = 0;
    size_t remote_hint = 0;
    size_t prev_local_range = std::numeric_limits<size_t>::max();
    size_t prev_remote_range = std::numeric_limits<size_t>::max();
    const bool check_local = local_ranges_snap && !local_ranges_snap->empty();
    const bool check_remote = remote_desc && !remote_desc->buffers.empty();

    for (const auto* slice : slice_list) {
        const uint64_t local_addr =
            reinterpret_cast<uintptr_t>(slice->source_addr);
        const uint64_t remote_addr =
            reinterpret_cast<uintptr_t>(slice->ascend_direct.dest_addr);
        const uint64_t len = slice->length;
        const size_t cur_local_range =
            check_local ? find_local_range(local_addr, len, local_hint) : 0;
        const size_t cur_remote_range =
            check_remote ? find_remote_range(remote_addr, len, remote_hint) : 0;
        // Disallow coalescing across distinct registered MR boundaries (or
        // between a registered MR and an unregistered buffer), while still
        // allowing adjacent slices within the same unregistered region (e.g.,
        // fabric_mem / HCCS unregistered device tensors when host segments are
        // registered in local_ranges).
        const bool same_mr =
            (!check_local || cur_local_range == prev_local_range) &&
            (!check_remote || cur_remote_range == prev_remote_range);
        if (!op_descs.empty() && len > 0 && same_mr) {
            auto& prev = op_descs.back();
            if (prev.len <= std::numeric_limits<uint64_t>::max() - len &&
                prev.local_addr <=
                    std::numeric_limits<uint64_t>::max() - prev.len &&
                prev.remote_addr <=
                    std::numeric_limits<uint64_t>::max() - prev.len &&
                prev.local_addr + prev.len == local_addr &&
                prev.remote_addr + prev.len == remote_addr) {
                prev.len += len;
                continue;
            }
        }
        hixl::TransferOpDesc op_desc{};
        op_desc.local_addr = local_addr;
        op_desc.remote_addr = remote_addr;
        op_desc.len = len;
        op_descs.emplace_back(op_desc);
        prev_local_range = cur_local_range;
        prev_remote_range = cur_remote_range;
    }
    return op_descs;
}

bool TransferExecutorBase::resolveLocalCopyDestinations(
    const std::shared_ptr<TransferMetadata::SegmentDesc>& segment_desc,
    const std::vector<Transport::Slice*>& slice_list,
    std::vector<void*>& dest_addrs, void* acl_context) {
    if (!shared_host_mapper_ || slice_list.empty()) {
        return false;
    }
    dest_addrs.clear();
    dest_addrs.reserve(slice_list.size());
    uint64_t cached_buf_addr = 0;
    uint64_t cached_buf_length = 0;
    void* cached_region_base = nullptr;
    for (auto* slice : slice_list) {
        const uint64_t dest_addr = slice->ascend_direct.dest_addr;
        const size_t length = slice->length;
        if (cached_region_base != nullptr && length > 0 &&
            dest_addr >= cached_buf_addr &&
            dest_addr - cached_buf_addr <= cached_buf_length &&
            length <= cached_buf_length - (dest_addr - cached_buf_addr)) {
            dest_addrs.push_back(static_cast<char*>(cached_region_base) +
                                 (dest_addr - cached_buf_addr));
            continue;
        }
        void* local_addr = nullptr;
        uint64_t mapped_buf_addr = 0;
        uint64_t mapped_buf_length = 0;
        void* mapped_region_base = nullptr;
        if (!shared_host_mapper_->Translate(
                segment_desc, dest_addr, length, &local_addr, acl_context,
                &mapped_buf_addr, &mapped_buf_length, &mapped_region_base)) {
            size_t shm_buffers = 0;
            for (const auto& buffer : segment_desc->buffers) {
                if (!buffer.shm_name.empty()) {
                    ++shm_buffers;
                }
            }
            VLOG(1) << "classic local-copy miss target_segment="
                    << slice->target_id << " dest=" << dest_addr
                    << " len=" << length
                    << " buffers=" << segment_desc->buffers.size()
                    << " shm_buffers=" << shm_buffers
                    << " opcode=" << static_cast<int>(slice->opcode);
            dest_addrs.clear();
            return false;
        }
        cached_buf_addr = mapped_buf_addr;
        cached_buf_length = mapped_buf_length;
        cached_region_base = mapped_region_base;
        dest_addrs.push_back(local_addr);
    }
    return true;
}

void TransferExecutorBase::setLocalCopyTaskRunner(
    std::function<void(std::function<void()>)> runner,
    size_t worker_concurrency) {
    for (auto& engine : local_copy_engines_) {
        if (engine) {
            engine->SetTaskRunner(runner, worker_concurrency);
        }
    }
}

void TransferExecutorBase::beginLocalCopyPollTrack() {
    uint64_t state = local_copy_poll_state_.load(std::memory_order_relaxed);
    while (!local_copy_poll_state_.compare_exchange_weak(
        state,
        (state + kLocalCopyActiveInc + kLocalCopyEpochInc) |
            kLocalCopyPendingBit,
        std::memory_order_acq_rel, std::memory_order_relaxed)) {
    }
}

void TransferExecutorBase::endLocalCopyPollTrack() {
    local_copy_poll_state_.fetch_sub(kLocalCopyActiveInc,
                                     std::memory_order_release);
}

bool TransferExecutorBase::pollLocalCopies() {
    uint64_t snap = local_copy_poll_state_.load(std::memory_order_acquire);
    if ((snap & kLocalCopyPendingBit) == 0) {
        return false;
    }
    bool polled_any = false;
    bool any_still_pending = false;
    for (auto& engine : local_copy_engines_) {
        if (engine && engine->HasPending()) {
            polled_any = true;
            engine->Poll();
            if (engine->HasPending()) {
                any_still_pending = true;
            }
        }
    }
    if (!any_still_pending && (snap & kLocalCopyActiveMask) == 0) {
        local_copy_poll_state_.compare_exchange_strong(
            snap, snap & ~kLocalCopyPendingBit, std::memory_order_acq_rel,
            std::memory_order_relaxed);
    }
    return polled_any;
}

std::vector<std::vector<Transport::Slice*>>
TransferExecutorBase::splitByTargetEngine(
    std::vector<Transport::Slice*> slice_list) {
    if (slice_list.empty()) {
        return {};
    }
    if (slice_list.size() == 1) {
        std::vector<std::vector<Transport::Slice*>> out;
        out.push_back(std::move(slice_list));
        return out;
    }
    auto target_segment_desc =
        metadata_->getSegmentDescByID(slice_list[0]->target_id);
    if (!target_segment_desc) {
        LOG(ERROR) << "Cannot find segment descriptor for target_id: "
                   << slice_list[0]->target_id;
        markSlicesFailed(slice_list);
        return {};
    }

    const auto& endpoints = target_segment_desc->rank_info.endpoints;
    if (endpoints.size() <= 1) {
        std::vector<std::vector<Transport::Slice*>> out;
        out.push_back(std::move(slice_list));
        return out;
    }

    const auto& buffers = target_segment_desc->buffers;
    const size_t primary_local_engine =
        params_.agent_mode ? slice_list[0]->ascend_direct.engine_id : 0;

    struct ResolvedRange {
        uint64_t addr;
        uint64_t length;
        std::optional<size_t> endpoint_idx;
    };
    std::vector<ResolvedRange> fast_ranges;
    const bool use_fast_ranges = slice_list.size() > 4 && !buffers.empty() &&
                                 !HasPartialBufferOverlap(buffers);
    if (use_fast_ranges) {
        std::vector<std::pair<uint64_t, uint64_t>> unique_ranges;
        unique_ranges.reserve(buffers.size());
        for (const auto& buf : buffers) {
            unique_ranges.emplace_back(buf.addr, buf.length);
        }
        std::sort(unique_ranges.begin(), unique_ranges.end());
        unique_ranges.erase(
            std::unique(unique_ranges.begin(), unique_ranges.end()),
            unique_ranges.end());
        fast_ranges.reserve(unique_ranges.size());
        for (const auto& [addr, length] : unique_ranges) {
            fast_ranges.push_back(ResolvedRange{
                addr, length,
                resolveTargetEndpointIndex(target_segment_desc, addr, length,
                                           primary_local_engine)});
        }
    }

    // Fast path: when every slice resolves to the same target endpoint (the
    // common case for per-buffer standalone sub-batches), move `slice_list`
    // through directly without allocating or copying per-endpoint buckets.
    bool split_needed = false;
    std::optional<size_t> first_ep;
    std::vector<std::vector<Transport::Slice*>> groups_by_ep;
    std::vector<Transport::Slice*> unresolved;

    auto materialize_buckets = [&](size_t prefix_count) {
        groups_by_ep.resize(endpoints.size());
        if (first_ep && *first_ep < groups_by_ep.size()) {
            auto& bucket = groups_by_ep[*first_ep];
            bucket.reserve(slice_list.size());
            bucket.insert(bucket.end(), slice_list.begin(),
                          slice_list.begin() + prefix_count);
        } else {
            unresolved.reserve(prefix_count);
            unresolved.insert(unresolved.end(), slice_list.begin(),
                              slice_list.begin() + prefix_count);
        }
        split_needed = true;
    };

    size_t last_range = 0;
    for (size_t idx = 0; idx < slice_list.size(); ++idx) {
        auto* slice = slice_list[idx];
        const size_t local_engine_idx =
            params_.agent_mode ? slice->ascend_direct.engine_id : 0;
        std::optional<size_t> selected;
        bool matched_fast = false;
        if (use_fast_ranges && local_engine_idx == primary_local_engine) {
            if (last_range < fast_ranges.size() &&
                bufferCoversRange(fast_ranges[last_range].addr,
                                  fast_ranges[last_range].length,
                                  slice->ascend_direct.dest_addr,
                                  slice->length)) {
                selected = fast_ranges[last_range].endpoint_idx;
                matched_fast = true;
            } else {
                for (size_t i = 0; i < fast_ranges.size(); ++i) {
                    if (bufferCoversRange(
                            fast_ranges[i].addr, fast_ranges[i].length,
                            slice->ascend_direct.dest_addr, slice->length)) {
                        last_range = i;
                        selected = fast_ranges[i].endpoint_idx;
                        matched_fast = true;
                        break;
                    }
                }
            }
        }
        if (!matched_fast) {
            selected = resolveTargetEndpointIndex(
                target_segment_desc, slice->ascend_direct.dest_addr,
                slice->length, local_engine_idx);
        }
        if (!split_needed) {
            if (idx == 0) {
                first_ep = selected;
                continue;
            }
            if (selected == first_ep) {
                continue;
            }
            materialize_buckets(idx);
        }
        if (selected && *selected < groups_by_ep.size()) {
            groups_by_ep[*selected].push_back(slice);
        } else {
            unresolved.push_back(slice);
        }
    }

    if (!split_needed) {
        std::vector<std::vector<Transport::Slice*>> out;
        out.push_back(std::move(slice_list));
        return out;
    }

    std::vector<std::vector<Transport::Slice*>> result;
    result.reserve(groups_by_ep.size() + (unresolved.empty() ? 0 : 1));
    if (!unresolved.empty()) {
        result.push_back(std::move(unresolved));
    }
    for (auto& group : groups_by_ep) {
        if (!group.empty()) {
            result.push_back(std::move(group));
        }
    }
    return result;
}

void TransferExecutorBase::extractLocalCopyBatches(
    std::vector<Transport::Slice*>&& slice_list,
    std::vector<LocalCopyBatch>& local_batches,
    std::vector<Transport::Slice*>& remote_slices) {
    local_batches.clear();
    remote_slices.clear();
    if (slice_list.empty()) {
        return;
    }
    if (params_.use_fabric_mem || local_copy_engines_.empty() || !metadata_) {
        remote_slices = std::move(slice_list);
        return;
    }
    auto local_segment_desc = metadata_->getSegmentDescByID(LOCAL_SEGMENT_ID);
    if (!local_segment_desc ||
        local_segment_desc->rank_info.endpoints.empty()) {
        remote_slices = std::move(slice_list);
        return;
    }
    const auto& local_endpoints = local_segment_desc->rank_info.endpoints;

    auto desc_has_local_ep = [&](const TransferMetadata::SegmentDesc& desc) {
        for (const auto& ep : desc.rank_info.endpoints) {
            for (const auto& local_ep : local_endpoints) {
                if (ep == local_ep) {
                    return true;
                }
            }
        }
        return false;
    };
    auto desc_has_shm_buf = [&](const TransferMetadata::SegmentDesc& desc) {
        if (!shared_host_mapper_) {
            return false;
        }
        for (const auto& buf : desc.buffers) {
            if (!buf.shm_name.empty()) {
                return true;
            }
        }
        return false;
    };

    // Fast path for homogeneous remote batches (e.g. standalone dual-engine or
    // remote Normal peers): if the target segment shares neither an endpoint
    // nor a memfd buffer with this process and every slice targets it, move
    // `slice_list` through without allocating maps or scanning buffers.
    if (slice_list[0] != nullptr) {
        const Transport::SegmentID first_tid = slice_list[0]->target_id;
        auto first_desc = metadata_->getSegmentDescByID(first_tid);
        if (first_desc && !desc_has_local_ep(*first_desc) &&
            !desc_has_shm_buf(*first_desc)) {
            bool all_same_target = true;
            for (size_t i = 1; i < slice_list.size(); ++i) {
                if (slice_list[i] == nullptr ||
                    slice_list[i]->target_id != first_tid) {
                    all_same_target = false;
                    break;
                }
            }
            if (all_same_target) {
                remote_slices = std::move(slice_list);
                return;
            }
        }
    }

    struct CachedShmBuf {
        uint64_t buf_addr = 0;
        uint64_t buf_length = 0;
        void* local_base = nullptr;
    };
    struct TargetCacheEntry {
        std::shared_ptr<TransferMetadata::SegmentDesc> desc;
        bool has_shm_buffers = false;
        bool has_local_endpoint = false;
        bool single_endpoint = false;
        std::string single_ep_name;
        std::vector<CachedShmBuf> shm_bufs;
        size_t last_shm_idx = 0;
    };

    std::unordered_map<Transport::SegmentID, TargetCacheEntry> target_cache;
    Transport::SegmentID last_target_id = 0;
    TargetCacheEntry* last_target_entry = nullptr;

    using BatchKey =
        std::tuple<size_t, Transport::TransferRequest::OpCode, bool>;
    std::map<BatchKey, size_t> batch_index;
    BatchKey last_batch_key{};
    size_t last_batch_idx = std::numeric_limits<size_t>::max();

    auto append_local =
        [&](size_t engine_idx, Transport::TransferRequest::OpCode opcode,
            bool is_mapped_shm, Transport::Slice* slice, void* dest_addr) {
            const BatchKey key{engine_idx, opcode, is_mapped_shm};
            size_t idx = last_batch_idx;
            if (idx == std::numeric_limits<size_t>::max() ||
                key != last_batch_key) {
                auto it = batch_index.find(key);
                if (it == batch_index.end()) {
                    idx = local_batches.size();
                    batch_index.emplace(key, idx);
                    local_batches.emplace_back();
                    auto& created = local_batches.back();
                    created.local_engine_idx = engine_idx;
                    created.opcode = opcode;
                    if (idx == 0) {
                        created.slices.reserve(slice_list.size());
                        created.dest_addrs.reserve(slice_list.size());
                    }
                } else {
                    idx = it->second;
                }
                last_batch_key = key;
                last_batch_idx = idx;
            }
            auto& batch = local_batches[idx];
            batch.slices.push_back(slice);
            batch.dest_addrs.push_back(dest_addr);
        };

    for (auto* slice : slice_list) {
        if (slice == nullptr || (slice->opcode != TransferRequest::READ &&
                                 slice->opcode != TransferRequest::WRITE)) {
            remote_slices.push_back(slice);
            continue;
        }
        const int32_t raw_engine =
            params_.agent_mode ? slice->ascend_direct.engine_id : 0;
        if (raw_engine < 0 ||
            static_cast<size_t>(raw_engine) >= local_copy_engines_.size() ||
            static_cast<size_t>(raw_engine) >= local_endpoints.size() ||
            !local_copy_engines_[static_cast<size_t>(raw_engine)]) {
            remote_slices.push_back(slice);
            continue;
        }
        const size_t local_engine_idx = static_cast<size_t>(raw_engine);
        const std::string& local_engine_name =
            local_endpoints[local_engine_idx];

        TargetCacheEntry* entry = nullptr;
        if (last_target_entry != nullptr &&
            slice->target_id == last_target_id) {
            entry = last_target_entry;
        } else {
            auto it = target_cache.find(slice->target_id);
            if (it == target_cache.end()) {
                TargetCacheEntry created;
                created.desc = metadata_->getSegmentDescByID(slice->target_id);
                if (created.desc) {
                    const auto& eps = created.desc->rank_info.endpoints;
                    if (eps.size() == 1) {
                        created.single_endpoint = true;
                        created.single_ep_name = eps[0];
                    }
                    created.has_local_endpoint =
                        desc_has_local_ep(*created.desc);
                    created.has_shm_buffers = desc_has_shm_buf(*created.desc);
                }
                it = target_cache.emplace(slice->target_id, std::move(created))
                         .first;
            }
            entry = &it->second;
            last_target_id = slice->target_id;
            last_target_entry = entry;
        }

        if (!entry->desc) {
            remote_slices.push_back(slice);
            continue;
        }

        // Case 1: Same-process local route (addresses already belong to us).
        bool same_process_local = false;
        if (entry->has_local_endpoint) {
            if (entry->single_endpoint) {
                same_process_local =
                    (entry->single_ep_name == local_engine_name);
            } else if (!entry->has_shm_buffers) {
                const std::string ep = resolveTargetAdxlEngineName(
                    entry->desc, slice->ascend_direct.dest_addr, slice->length,
                    local_engine_idx);
                same_process_local = (!ep.empty() && ep == local_engine_name);
            }
        }
        if (same_process_local) {
            append_local(
                local_engine_idx, slice->opcode,
                /*is_mapped_shm=*/false, slice,
                reinterpret_cast<void*>(slice->ascend_direct.dest_addr));
            continue;
        }

        // Case 2: Peer process on this host sharing a memfd host segment.
        if (shared_host_mapper_ && entry->has_shm_buffers &&
            slice->length > 0) {
            const uint64_t dest_addr = slice->ascend_direct.dest_addr;
            const size_t length = slice->length;
            void* mapped_ptr = nullptr;
            if (!entry->shm_bufs.empty()) {
                auto check_buf = [&](size_t idx) -> void* {
                    const auto& b = entry->shm_bufs[idx];
                    if (dest_addr >= b.buf_addr &&
                        dest_addr - b.buf_addr <= b.buf_length &&
                        length <= b.buf_length - (dest_addr - b.buf_addr)) {
                        return static_cast<char*>(b.local_base) +
                               (dest_addr - b.buf_addr);
                    }
                    return nullptr;
                };
                if (entry->last_shm_idx < entry->shm_bufs.size()) {
                    mapped_ptr = check_buf(entry->last_shm_idx);
                }
                if (mapped_ptr == nullptr) {
                    for (size_t i = 0; i < entry->shm_bufs.size(); ++i) {
                        mapped_ptr = check_buf(i);
                        if (mapped_ptr != nullptr) {
                            entry->last_shm_idx = i;
                            break;
                        }
                    }
                }
            }
            if (mapped_ptr == nullptr) {
                aclrtContext copy_ctx =
                    local_engine_idx < local_engine_contexts_.size()
                        ? local_engine_contexts_[local_engine_idx]
                        : nullptr;
                uint64_t mapped_buf_addr = 0;
                uint64_t mapped_buf_length = 0;
                void* mapped_region_base = nullptr;
                if (shared_host_mapper_->Translate(
                        entry->desc, dest_addr, length, &mapped_ptr, copy_ctx,
                        &mapped_buf_addr, &mapped_buf_length,
                        &mapped_region_base) &&
                    mapped_ptr != nullptr) {
                    if (mapped_region_base != nullptr &&
                        mapped_buf_length > 0) {
                        entry->last_shm_idx = entry->shm_bufs.size();
                        entry->shm_bufs.push_back(
                            CachedShmBuf{mapped_buf_addr, mapped_buf_length,
                                         mapped_region_base});
                    }
                } else {
                    mapped_ptr = nullptr;
                }
            }
            if (mapped_ptr != nullptr) {
                append_local(local_engine_idx, slice->opcode,
                             /*is_mapped_shm=*/true, slice, mapped_ptr);
                continue;
            }
            // Fallback check for multi-endpoint same-process slice inside a
            // segment that also had shm buffers.
            if (entry->has_local_endpoint && !entry->single_endpoint) {
                const std::string ep = resolveTargetAdxlEngineName(
                    entry->desc, dest_addr, length, local_engine_idx);
                if (!ep.empty() && ep == local_engine_name) {
                    append_local(local_engine_idx, slice->opcode,
                                 /*is_mapped_shm=*/false, slice,
                                 reinterpret_cast<void*>(dest_addr));
                    continue;
                }
            }
        }

        remote_slices.push_back(slice);
    }
}

void TransferExecutorBase::executeLocalCopyBatch(const LocalCopyBatch& batch) {
    if (batch.slices.empty()) {
        return;
    }
    auto* local_copy_engine =
        batch.local_engine_idx < local_copy_engines_.size()
            ? local_copy_engines_[batch.local_engine_idx].get()
            : nullptr;
    if (local_copy_engine == nullptr) {
        markSlicesFailed(batch.slices);
        return;
    }
    if (!beginSyncTransfer()) {
        markSlicesFailed(batch.slices);
        return;
    }
    if (VLOG_IS_ON(1)) {
        size_t copy_bytes = 0;
        for (auto* slice : batch.slices) {
            copy_bytes += slice->length;
        }
        VLOG(1) << "classic merged local_copy=1 opcode="
                << static_cast<int>(batch.opcode)
                << " slices=" << batch.slices.size() << " bytes=" << copy_bytes
                << " engine=" << batch.local_engine_idx;
    }
    auto start = std::chrono::steady_clock::now();
    beginLocalCopyPollTrack();
    MAKE_GUARD(local_copy_poll_guard, [this]() { endLocalCopyPollTrack(); });
    local_copy_engine->Copy(batch.opcode, batch.slices, batch.dest_addrs);
    VLOG(1) << "Merged local copy time: "
            << std::chrono::duration_cast<std::chrono::microseconds>(
                   std::chrono::steady_clock::now() - start)
                   .count()
            << "us";
    endSyncTransfer();
}

void TransferExecutorBase::processGroupedSliceList(
    std::vector<Transport::Slice*> slice_list, bool skip_local_copy_check) {
    if (slice_list.empty()) {
        return;
    }
    const int32_t raw_engine_idx =
        params_.agent_mode ? slice_list[0]->ascend_direct.engine_id : 0;
    if (raw_engine_idx < 0) {
        LOG(ERROR) << "Invalid local engine idx: " << raw_engine_idx;
        markSlicesFailed(slice_list);
        return;
    }
    const size_t local_engine_idx = static_cast<size_t>(raw_engine_idx);
    VLOG(1) << "processGroupedSliceList for dev:" << local_engine_idx;
    std::string local_engine_name;
    if (!skip_local_copy_check) {
        auto local_segment_desc =
            metadata_->getSegmentDescByID(LOCAL_SEGMENT_ID);
        if (!local_segment_desc ||
            local_engine_idx >=
                local_segment_desc->rank_info.endpoints.size()) {
            LOG(ERROR) << "Invalid local segment or engine idx: "
                       << local_engine_idx;
            markSlicesFailed(slice_list);
            return;
        }
        local_engine_name =
            local_segment_desc->rank_info.endpoints[local_engine_idx];
    }
    hixl::TransferOp operation;
    if (slice_list[0]->opcode == TransferRequest::WRITE) {
        operation = hixl::WRITE;
    } else if (slice_list[0]->opcode == TransferRequest::READ) {
        operation = hixl::READ;
    } else {
        LOG(ERROR) << "Unsupported opcode: " << slice_list[0]->opcode;
        markSlicesFailed(slice_list);
        return;
    }

    ExecuteResult result;
    std::string target_adxl_engine_name;
    bool force_update = false;
    for (int32_t retry = 0; retry < kTransferRetryTimes; ++retry) {
        auto target_segment_desc = metadata_->getSegmentDescByID(
            slice_list[0]->target_id, force_update);
        if (!target_segment_desc) {
            LOG(ERROR) << "Cannot find segment descriptor for target_id: "
                       << slice_list[0]->target_id;
            markSlicesFailed(slice_list);
            return;
        }
        target_adxl_engine_name = resolveTargetAdxlEngineName(
            target_segment_desc, slice_list[0]->ascend_direct.dest_addr,
            slice_list[0]->length, local_engine_idx);
        if (target_adxl_engine_name.empty()) {
            LOG(ERROR) << "Invalid local_engine_idx: " << local_engine_idx
                       << " target endpoint size:"
                       << target_segment_desc->rank_info.endpoints.size();
            markSlicesFailed(slice_list);
            return;
        }

        // Two ways a transfer stays on this machine. The engine names matching
        // means the target is this very process, so its addresses are already
        // ours. Otherwise the target may still be a peer process here that
        // shared its host segment, in which case the mapper gives us local
        // addresses for the same physical pages. Either way we memcpy instead
        // of going out through adxl.
        if (!skip_local_copy_check) {
            aclrtContext copy_ctx =
                local_engine_idx < local_engine_contexts_.size()
                    ? local_engine_contexts_[local_engine_idx]
                    : nullptr;
            std::vector<void*> local_dest_addrs;
            bool need_local_copy =
                !params_.use_fabric_mem &&
                (target_adxl_engine_name == local_engine_name ||
                 resolveLocalCopyDestinations(target_segment_desc, slice_list,
                                              local_dest_addrs, copy_ctx));
            auto* local_copy_engine =
                local_engine_idx < local_copy_engines_.size()
                    ? local_copy_engines_[local_engine_idx].get()
                    : nullptr;
            if (need_local_copy && local_copy_engine != nullptr) {
                if (!beginSyncTransfer()) {
                    markSlicesFailed(slice_list);
                    return;
                }
                if (VLOG_IS_ON(1)) {
                    size_t copy_bytes = 0;
                    for (auto* slice : slice_list) {
                        copy_bytes += slice->length;
                    }
                    VLOG(1) << "classic route local_copy=1 opcode="
                            << static_cast<int>(slice_list[0]->opcode)
                            << " slices=" << slice_list.size()
                            << " bytes=" << copy_bytes
                            << " target_engine=" << target_adxl_engine_name
                            << " local_engine=" << local_engine_name;
                }
                auto start = std::chrono::steady_clock::now();
                beginLocalCopyPollTrack();
                MAKE_GUARD(local_copy_poll_guard,
                           [this]() { endLocalCopyPollTrack(); });
                local_copy_engine->Copy(slice_list[0]->opcode, slice_list,
                                        local_dest_addrs);
                VLOG(1)
                    << "Local copy time: "
                    << std::chrono::duration_cast<std::chrono::microseconds>(
                           std::chrono::steady_clock::now() - start)
                           .count()
                    << "us";
                endSyncTransfer();
                return;
            }
        }

        if (!beginSyncTransfer()) {
            markSlicesFailed(slice_list);
            return;
        }
        result = execute(local_engine_idx, target_adxl_engine_name, operation,
                         slice_list, target_segment_desc);
        endSyncTransfer();
        if (result.ret == 0 || !result.retryable ||
            retry + 1 >= kTransferRetryTimes) {
            break;
        }
        force_update = true;
        LOG(INFO) << "Retry transfer to:" << target_adxl_engine_name;
    }

    if (result.ret == 0) {
        return;
    }
    if (result.status == hixl::TIMEOUT) {
        LOG(ERROR) << "Transfer timeout to: " << target_adxl_engine_name
                   << ", errmsg: " << aclGetRecentErrMsg();
    } else {
        LOG(ERROR) << "Transfer failed to: " << target_adxl_engine_name
                   << ", errmsg: " << aclGetRecentErrMsg();
    }
    markSlicesFailed(slice_list);
}
}  // namespace mooncake
